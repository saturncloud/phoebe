package proxy

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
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
