package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/saturncloud/phoebe/internal/config"
	"github.com/saturncloud/phoebe/internal/identity"
	"github.com/saturncloud/phoebe/internal/logging"
)

// Many short requests in flight at once reuse the upstream connections instead
// of opening a new one per request (issue #66: with Go's default transport,
// which keeps 2 idle connections per host, an embedding endpoint served about
// 900 queries/s through phoebe against 11,609 directly).
func TestConcurrentShortForwardsReuseUpstreamConnections(t *testing.T) {
	const inFlight = 32
	const rounds = 20

	var opened atomic.Int64
	upstream := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		_, _ = w.Write([]byte(`{"data":[{"embedding":[0.1]}]}`))
	}))
	upstream.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			opened.Add(1)
		}
	}
	upstream.Start()
	defer upstream.Close()

	target, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	front := httptest.NewServer(newUpstreamProxy(target))
	defer front.Close()

	// The client side keeps its own connections open, as a load client does,
	// so only the proxy's upstream connections are measured.
	client := &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: inFlight}}
	for round := 0; round < rounds; round++ {
		var wg sync.WaitGroup
		for i := 0; i < inFlight; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, front.URL+"/v1/embeddings", nil)
				if err != nil {
					t.Error(err)
					return
				}
				resp, err := client.Do(req)
				if err != nil {
					t.Error(err)
					return
				}
				_, _ = io.Copy(io.Discard, resp.Body)
				_ = resp.Body.Close()
			}()
		}
		wg.Wait()
	}

	// Reuse keeps it near inFlight; one new connection per request would be
	// close to inFlight*rounds (640).
	if got := opened.Load(); got > 2*inFlight {
		t.Fatalf("the proxy opened %d upstream connections for %d requests, %d in flight; want at most %d",
			got, inFlight*rounds, inFlight, 2*inFlight)
	}
}

func TestUpstreamProxyUsesTheSharedPooledTransport(t *testing.T) {
	rp := newUpstreamProxy(&url.URL{Scheme: "http", Host: "engine:8000"})
	if rp.Transport != upstreamTransport {
		t.Fatalf("newUpstreamProxy transport = %v, want the shared upstreamTransport", rp.Transport)
	}
	if upstreamTransport.MaxIdleConnsPerHost < 256 {
		t.Fatalf("MaxIdleConnsPerHost = %d, want at least 256", upstreamTransport.MaxIdleConnsPerHost)
	}
}

// recordingRoundTripper records that a request went through it and forwards
// it to next.
type recordingRoundTripper struct {
	next http.RoundTripper
	used atomic.Bool
}

func (r *recordingRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	r.used.Store(true)
	return r.next.RoundTrip(req)
}

// A request on a wake route goes through wakeUpstreamTransport, which keeps
// the short dial timeout (phoebe#171), not through the shared upstreamTransport
// with Go's 30 s dial. If the proxy passed its own transport instead, a
// frontend that drops connections would hold the first call 30 s before the
// wake started.
func TestWakeRoutesForwardThroughTheWakeTransportWithItsShortDialTimeout(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"model":"m","choices":[{"finish_reason":"stop"}],"usage":{"prompt_tokens":1,"completion_tokens":1}}`))
	}))
	defer backend.Close()
	up, _ := url.Parse(backend.URL)

	saved := wakeUpstreamTransport
	recorder := &recordingRoundTripper{next: saved}
	wakeUpstreamTransport = recorder
	defer func() { wakeUpstreamTransport = saved }()

	s := New(&config.Settings{}, logging.New(logging.ERROR), &recordingEmitter{}).
		WithWaker(&fakeWaker{}, 5*time.Second)
	rr := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	setUpstream(req, up)
	req.Header.Set(identity.HeaderAuthID, "auth-1")
	req.Header.Set(identity.HeaderResourceID, "r1")
	req.Header.Set(identity.HeaderServedModel, "m")
	req.Header.Set(identity.HeaderServingMode, "shared")
	s.Handler().ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rr.Code)
	}
	if !recorder.used.Load() {
		t.Fatal("the wake route did not forward through wakeUpstreamTransport")
	}
}

// The wake transport keeps connections open like every other forward and
// bounds the dial at wakeDialTimeout.
func TestWakeUpstreamTransportIsPooledAndDialsWithTheWakeTimeout(t *testing.T) {
	wt, ok := wakeUpstreamTransport.(*http.Transport)
	if !ok {
		t.Fatalf("wakeUpstreamTransport is %T, want *http.Transport", wakeUpstreamTransport)
	}
	if wt == upstreamTransport {
		t.Fatal("wakeUpstreamTransport is the shared upstreamTransport, which dials with Go's 30 s default")
	}
	if wt.MaxIdleConnsPerHost != upstreamTransport.MaxIdleConnsPerHost {
		t.Fatalf("wake MaxIdleConnsPerHost = %d, want %d", wt.MaxIdleConnsPerHost, upstreamTransport.MaxIdleConnsPerHost)
	}
	// A dial to an address that never answers ends at wakeDialTimeout. Dial
	// a non-routable address; skip if the network refuses it at once.
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	conn, err := wt.DialContext(ctx, "tcp", "10.255.255.1:81")
	elapsed := time.Since(start)
	if err == nil {
		_ = conn.Close()
		t.Skip("10.255.255.1:81 answered on this network")
	}
	if elapsed < time.Second {
		t.Skipf("the network rejected the dial at once (%v), so the timeout is not observable here", err)
	}
	if elapsed > wakeDialTimeout+2*time.Second {
		t.Fatalf("the wake dial took %v, want about %v", elapsed, wakeDialTimeout)
	}
}
