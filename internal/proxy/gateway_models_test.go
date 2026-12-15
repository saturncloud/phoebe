package proxy

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sfake "k8s.io/client-go/kubernetes/fake"

	"github.com/saturncloud/phoebe/internal/config"
	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/logging"
)

// Shared host GET /v1/models (issue #109): answered by phoebe from the
// served-model registry, never forwarded.

const gatewayModelsNS = "tf-shared"

// sharedRegistryCM is a shared-tier registry row for org/name.
func sharedRegistryCM(cmName, org, name, resource string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: cmName, Namespace: gatewayModelsNS,
			Labels: map[string]string{gateway.RegistryLabel: "true"},
		},
		Data: map[string]string{
			"org_id": org, "served_model_name": name, "resource_id": resource,
			"base_model": "Qwen/Qwen3-8B", "serving_mode": "shared",
			"graph_k8s_name": "graph-qwen", "port": "8000", "ready": "true",
		},
	}
}

// dedicatedRegistryCM is a dedicated endpoint row (#71) for org/name.
func dedicatedRegistryCM(cmName, org, name, resource string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: cmName, Namespace: gatewayModelsNS,
			Labels: map[string]string{gateway.RegistryLabel: "true", gateway.DedicatedEndpointLabel: "true"},
		},
		Data: map[string]string{
			"org_id": org, "served_model_name": name, "resource_id": resource,
			"base_model": "Qwen/Qwen3-8B", "serving_mode": "dedicated",
			"upstream": "x.org-ns.svc.cluster.local:8000", "state": "running",
		},
	}
}

// syncedRegistry is a real RegistryResolver over a fake clientset seeded with
// objs, synced.
func syncedRegistry(t *testing.T, objs ...*corev1.ConfigMap) *gateway.RegistryResolver {
	t.Helper()
	client := k8sfake.NewSimpleClientset()
	for _, cm := range objs {
		if _, err := client.CoreV1().ConfigMaps(gatewayModelsNS).Create(context.Background(), cm, metav1.CreateOptions{}); err != nil {
			t.Fatalf("seed ConfigMap %s: %v", cm.Name, err)
		}
	}
	r := gateway.NewRegistryResolver(client, gatewayModelsNS, logging.New(logging.ERROR))
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go r.Run(ctx)
	if !r.WaitSynced(5 * time.Second) {
		t.Fatal("registry never synced")
	}
	return r
}

// modelsEngine records every request that reaches the engine.
func modelsEngine(t *testing.T) (*int32, *url.URL) {
	t.Helper()
	var hits int32
	be := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		atomic.AddInt32(&hits, 1)
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"graph-wide-leak"}]}`))
	}))
	t.Cleanup(be.Close)
	u, _ := url.Parse(be.URL)
	return &hits, u
}

// gatewayModelsServer is a shared-host phoebe over resolver whose upstreams
// and waker count every use.
func gatewayModelsServer(t *testing.T, resolver gateway.Resolver) (*Server, *recordingEmitter, *int32, *fakeWaker) {
	t.Helper()
	hits, beURL := modelsEngine(t)
	em := &recordingEmitter{}
	waker := &fakeWaker{}
	srv := newGatewayTestServer(t, em, resolver, beURL).WithWaker(waker, time.Second)
	return srv, em, hits, waker
}

func serveGateway(srv *Server, method, path, org string) *httptest.ResponseRecorder {
	rr := httptest.NewRecorder()
	srv.Handler().ServeHTTP(rr, gatewayRequestFor(method, path, org, ""))
	return rr
}

func TestGatewayModelsListsOnlyTheOrgsSharedEndpoints(t *testing.T) {
	r := syncedRegistry(t,
		sharedRegistryCM("tf-model-1", "org-1", "zeta-chat", "tfm-1"),
		sharedRegistryCM("tf-model-2", "org-1", "alpha-ft", "tfm-2"),
		sharedRegistryCM("tf-model-3", "org-2", "theirs", "tfm-3"),
		dedicatedRegistryCM("tf-endpoint-dep-1", "org-1", "my-dedicated", "dep-1"),
	)
	srv, em, hits, waker := gatewayModelsServer(t, r)
	rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1")
	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200: %s", rr.Code, rr.Body)
	}
	if got := strings.Join(modelIDs(t, rr.Body.Bytes()), ","); got != "alpha-ft,zeta-chat" {
		t.Fatalf("models = %q, want alpha-ft,zeta-chat (sorted; no other org, no dedicated)", got)
	}
	if atomic.LoadInt32(hits) != 0 || em.count() != 0 || atomic.LoadInt32(&waker.calls) != 0 {
		t.Fatalf("list must not forward, meter or wake: forwards=%d events=%d wakes=%d",
			atomic.LoadInt32(hits), em.count(), atomic.LoadInt32(&waker.calls))
	}
}

// The body and headers are the org host's, byte for byte.
func TestGatewayModelsHasTheOrgHostShape(t *testing.T) {
	r := syncedRegistry(t, sharedRegistryCM("tf-model-1", "org-1", "qwen-shared", "tfm-1"))
	srv, _, _, _ := gatewayModelsServer(t, r)
	rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1")
	const want = `{"data":[{"id":"qwen-shared","object":"model","created":0,"owned_by":"organization"}],"object":"list"}`
	if rr.Code != http.StatusOK || rr.Body.String() != want {
		t.Fatalf("status=%d body=%s, want 200 %s", rr.Code, rr.Body, want)
	}
	h := rr.Header()
	if h.Get("Content-Type") != "application/json" || h.Get("X-Content-Type-Options") != "nosniff" ||
		h.Get("Content-Length") != strconv.Itoa(len(want)) {
		t.Fatalf("headers = %v", h)
	}

	org := newOrgHostTestServer(t, nil, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{
		dedicatedRow("org-1", "qwen-shared", "dep-1", "x:1"),
	}}, nil)
	orr := httptest.NewRecorder()
	org.Handler().ServeHTTP(orr, orgHostRequest(http.MethodGet, "/v1/models", "org-1", ""))
	if orr.Body.String() != rr.Body.String() {
		t.Fatalf("shared host body %s differs from org host body %s", rr.Body, orr.Body)
	}
}

func TestGatewayModelsEmptyListIs200(t *testing.T) {
	r := syncedRegistry(t, sharedRegistryCM("tf-model-1", "org-2", "theirs", "tfm-1"))
	srv, _, _, _ := gatewayModelsServer(t, r)
	rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1")
	if rr.Code != http.StatusOK || rr.Body.String() != `{"data":[],"object":"list"}` {
		t.Fatalf("status=%d body=%s, want 200 empty list", rr.Code, rr.Body)
	}
}

func TestGatewayModelsPreflightIs204(t *testing.T) {
	srv, _, hits, _ := gatewayModelsServer(t, syncedRegistry(t))
	if rr := serveGateway(srv, http.MethodOptions, "/v1/models", "org-1"); rr.Code != http.StatusNoContent {
		t.Fatalf("OPTIONS status = %d, want 204", rr.Code)
	}
	if rr := serveGateway(srv, http.MethodOptions, "/v1/models", ""); rr.Code != http.StatusForbidden {
		t.Fatalf("OPTIONS without org status = %d, want 403", rr.Code)
	}
	if atomic.LoadInt32(hits) != 0 {
		t.Fatal("preflight forwarded")
	}
}

// Every other method on /v1/models, /v1/models/<id> and a non-canonical
// spelling keep the 404 the shared host answered before this route existed.
func TestGatewayModelsOtherMethodsAndPathsStay404(t *testing.T) {
	r := syncedRegistry(t, sharedRegistryCM("tf-model-1", "org-1", "qwen-shared", "tfm-1"))
	srv, em, hits, _ := gatewayModelsServer(t, r)
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/v1/models"},
		{http.MethodDelete, "/v1/models"},
		{http.MethodPut, "/v1/models"},
		{http.MethodHead, "/v1/models"},
		{http.MethodGet, "/v1/models/qwen-shared"},
		{http.MethodDelete, "/v1/models/qwen-shared"},
		{http.MethodGet, "/v1/models/"},
		{http.MethodGet, "/v1/%6Dodels"},
	} {
		rr := serveGateway(srv, tc.method, tc.path, "org-1")
		if rr.Code != http.StatusNotFound {
			t.Fatalf("%s %s status = %d, want 404", tc.method, tc.path, rr.Code)
		}
		if tc.method != http.MethodHead && !strings.Contains(rr.Body.String(), gatewayUnknownPath.Message) {
			t.Fatalf("%s %s body = %s, want the unknown-path error", tc.method, tc.path, rr.Body)
		}
	}
	if atomic.LoadInt32(hits) != 0 || em.count() != 0 {
		t.Fatalf("refused routes forwarded %d / metered %d", atomic.LoadInt32(hits), em.count())
	}
}

func TestGatewayModelsRegistryNotSyncedIs503(t *testing.T) {
	r := gateway.NewRegistryResolver(k8sfake.NewSimpleClientset(), gatewayModelsNS, logging.New(logging.ERROR)) // never Run
	srv, _, hits, _ := gatewayModelsServer(t, r)
	rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1")
	if rr.Code != http.StatusServiceUnavailable || !strings.Contains(rr.Body.String(), gatewayUnavailable.Message) {
		t.Fatalf("status=%d body=%s, want 503 gateway unavailable", rr.Code, rr.Body)
	}
	if atomic.LoadInt32(hits) != 0 {
		t.Fatal("unsynced list forwarded")
	}
}

func TestGatewayModelsMissingOrgIs403(t *testing.T) {
	srv, _, hits, _ := gatewayModelsServer(t, syncedRegistry(t, sharedRegistryCM("tf-model-1", "org-1", "m", "tfm-1")))
	rr := serveGateway(srv, http.MethodGet, "/v1/models", "")
	if rr.Code != http.StatusForbidden || !strings.Contains(rr.Body.String(), gatewayForbidden.Message) {
		t.Fatalf("status=%d body=%s, want 403 forbidden", rr.Code, rr.Body)
	}
	if atomic.LoadInt32(hits) != 0 {
		t.Fatal("org-less list forwarded")
	}
}

// A resolver that cannot list (the deprecated Postgres resolver) fails
// closed rather than forwarding to an engine.
func TestGatewayModelsResolverWithoutListerIs503(t *testing.T) {
	srv, _, hits, _ := gatewayModelsServer(t, &mapResolver{})
	rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1")
	if rr.Code != http.StatusServiceUnavailable || atomic.LoadInt32(hits) != 0 {
		t.Fatalf("status=%d forwards=%d, want 503 and none", rr.Code, atomic.LoadInt32(hits))
	}
}

type failingLister struct{ mapResolver }

func (failingLister) ListShared(context.Context, string) ([]string, error) {
	return nil, errors.New("boom")
}

func TestGatewayModelsListErrorIs503(t *testing.T) {
	srv, _, _, _ := gatewayModelsServer(t, &failingLister{})
	if rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1"); rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want 503", rr.Code)
	}
}

func TestGatewayModelsUnconfiguredIs503(t *testing.T) {
	srv := New(&config.Settings{ListenAddr: ":0"}, logging.New(logging.ERROR), &recordingEmitter{})
	if rr := serveGateway(srv, http.MethodGet, "/v1/models", "org-1"); rr.Code != http.StatusServiceUnavailable {
		t.Fatalf("status=%d, want 503", rr.Code)
	}
}
