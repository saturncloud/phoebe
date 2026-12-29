package proxy

// POST /v1/rerank (#66 part 2): open only on the org host, for a dedicated
// endpoint whose registry row says task "rerank"; refused on every other
// endpoint, on the shared gateway and on every per-resource route.

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/identity"
)

// vllmRerankResponse is a vLLM /v1/rerank response body (bge-reranker-v2-m3
// on vllm serve --runner pooling): top-level usage with prompt_tokens and
// total_tokens only, no completion_tokens.
const vllmRerankResponse = `{"id":"rerank-8c1f0a2b9d6e4f3a","model":"my-reranker",` +
	`"usage":{"prompt_tokens":37,"total_tokens":37},` +
	`"results":[{"index":1,"document":{"text":"Paris is the capital of France."},"relevance_score":0.9921875},` +
	`{"index":0,"document":{"text":"Berlin is in Germany."},"relevance_score":0.0001239776611328125}]}`

func rerankBody(model string) string {
	return `{"model":"` + model + `","query":"What is the capital of France?",` +
		`"documents":["Berlin is in Germany.","Paris is the capital of France."],"top_n":2}`
}

func rerankRow(org, name, resource, upstream string) gateway.DedicatedEndpoint {
	row := dedicatedRow(org, name, resource, upstream)
	row.Task = gateway.TaskRerank
	row.ServingProfile = "" // a vllm-serve Deployment, not a Dynamo graph
	row.BaseModel = "BAAI/bge-reranker-v2-m3"
	return row
}

func rerankEngine(t *testing.T) (*orgEngine, string) {
	t.Helper()
	be := &orgEngine{body: vllmRerankResponse}
	srv := httptest.NewServer(be)
	t.Cleanup(srv.Close)
	up, _ := url.Parse(srv.URL)
	return be, up.Host
}

func TestTaskInferencePathAllowed(t *testing.T) {
	cases := []struct {
		task, path string
		want       bool
		reason     string
	}{
		{gateway.TaskRerank, "/v1/rerank", true, "a rerank endpoint serves rerank"},
		{gateway.TaskRerank, "/v1/chat/completions", false, "a rerank endpoint serves its own path only"},
		{gateway.TaskRerank, "/v1/completions", false, "a rerank endpoint serves its own path only"},
		{gateway.TaskRerank, "/v1/embeddings", false, "a rerank endpoint serves its own path only"},
		{gateway.TaskRerank, "/v1/rerank/", false, "exact path only"},
		{gateway.TaskRerank, "/v2/rerank", false, "Cohere v2 is not opened"},
		{gateway.TaskUnspecified, "/v1/rerank", false, "a row without task (and every non-org-host request) never serves rerank"},
		{gateway.TaskChat, "/v1/rerank", false, "a chat endpoint does not serve rerank"},
		{gateway.TaskEmbedding, "/v1/rerank", false, "an embedding endpoint does not serve rerank"},
		{gateway.TaskVideoGeneration, "/v1/rerank", false, "a video endpoint does not serve rerank"},
		{gateway.TaskUnspecified, "/v1/chat/completions", true, "no task keeps today's surface"},
		{gateway.TaskUnspecified, "/v1/completions", true, "no task keeps today's surface"},
		{gateway.TaskUnspecified, "/v1/embeddings", true, "no task keeps today's surface"},
		{gateway.TaskChat, "/v1/embeddings", true, "chat and embedding rows keep today's surface"},
		{gateway.TaskEmbedding, "/v1/chat/completions", true, "chat and embedding rows keep today's surface"},
	}
	for _, c := range cases {
		if got := taskInferencePathAllowed(c.task, c.path); got != c.want {
			t.Errorf("taskInferencePathAllowed(%q, %q) = %v, want %v: %s", c.task, c.path, got, c.want, c.reason)
		}
	}
	// The shared surfaces' gate is not widened.
	if inferenceRequestPathAllowed("/v1/rerank") {
		t.Fatal("inferenceRequestPathAllowed must not include /v1/rerank: it gates the shared gateway, shared routes, unbound routes and shared admission")
	}
}

func TestBoundRequestAllowedRerankFollowsTask(t *testing.T) {
	for _, method := range []string{"POST", "OPTIONS"} {
		if !boundRequestAllowed(method, "/v1/rerank", "m", gateway.TaskRerank) {
			t.Fatalf("%s /v1/rerank must be allowed for a rerank endpoint", method)
		}
		if boundRequestAllowed(method, "/v1/rerank", "m", "") {
			t.Fatalf("%s /v1/rerank must be refused without the rerank task", method)
		}
		if boundRequestAllowed(method, "/v1/chat/completions", "m", gateway.TaskRerank) {
			t.Fatalf("%s /v1/chat/completions must be refused for a rerank endpoint", method)
		}
	}
	if boundRequestAllowed("GET", "/v1/rerank", "m", gateway.TaskRerank) {
		t.Fatal("GET /v1/rerank must be refused")
	}
}

// TestOrgHostServesRerankOnRerankEndpoint: the request reaches the row's
// upstream on /v1/rerank unchanged and without the caller's key, the engine's
// body comes back, and it is metered once as a dedicated request of that
// endpoint, from the response's top-level usage (completion 0).
func TestOrgHostServesRerankOnRerankEndpoint(t *testing.T) {
	be, host := rerankEngine(t)
	row := rerankRow("org-1", "my-reranker", "dep-rr", host)
	em := &recordingEmitter{}
	s := newOrgHostTestServer(t, em, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{row}}, nil)
	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, "/v1/rerank", "org-1", rerankBody("my-reranker")))
	if rr.Code != http.StatusOK || be.hits.Load() != 1 {
		t.Fatalf("status %d hits %d body %s", rr.Code, be.hits.Load(), rr.Body.String())
	}
	if rr.Body.String() != vllmRerankResponse {
		t.Fatalf("body %s, want the engine's response unchanged", rr.Body.String())
	}
	if be.paths[0] != "/v1/rerank" || be.headers[0].Get("Authorization") != "" {
		t.Fatalf("engine got path %q authorization %q", be.paths[0], be.headers[0].Get("Authorization"))
	}
	if string(be.bodies[0]) != rerankBody("my-reranker") {
		t.Fatalf("engine got body %s, want the request unchanged", be.bodies[0])
	}
	evs := em.waitForEvents(1, 2*time.Second)
	if len(evs) != 1 {
		t.Fatalf("events %+v, want one", evs)
	}
	ev := evs[0]
	if ev.ResourceID != "dep-rr" || ev.ServingMode != identity.ServingModeDedicated || ev.OrgID != "org-1" ||
		ev.BaseModel != row.BaseModel || !ev.UsageFound || ev.PromptTokens != 37 || ev.CompletionTokens != 0 ||
		ev.CachedTokens != 0 || ev.StatusCode != http.StatusOK {
		t.Fatalf("event %+v, want dedicated dep-rr with 37 prompt and 0 completion tokens", ev)
	}
}

// TestOrgHostRerankRefusedOnOtherEndpoints: /v1/rerank naming a chat or
// embedding endpoint, or one whose row predates the task key, is 404
// not_found and never reaches the engine or the meter.
func TestOrgHostRerankRefusedOnOtherEndpoints(t *testing.T) {
	for _, task := range []string{gateway.TaskUnspecified, gateway.TaskChat, gateway.TaskEmbedding} {
		t.Run("task="+task, func(t *testing.T) {
			be, host := rerankEngine(t)
			row := dedicatedRow("org-1", "ep", "dep-1", host)
			row.Task = task
			em := &recordingEmitter{}
			s := newOrgHostTestServer(t, em, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{row}}, nil)
			rr := httptest.NewRecorder()
			s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, "/v1/rerank", "org-1", rerankBody("ep")))
			if rr.Code != http.StatusNotFound || errorCode(t, rr.Body.Bytes()) != "not_found" || be.hits.Load() != 0 {
				t.Fatalf("status %d body %s hits %d", rr.Code, rr.Body.String(), be.hits.Load())
			}
			time.Sleep(50 * time.Millisecond)
			if em.count() != 0 {
				t.Fatalf("refused request emitted %d events", em.count())
			}
		})
	}
}

// TestOrgHostRerankRefusedOnVideoEndpoint: a video endpoint keeps its own
// refusal (video_endpoint) for /v1/rerank as for every inference path.
func TestOrgHostRerankRefusedOnVideoEndpoint(t *testing.T) {
	row := dedicatedRow("org-1", "vid", "dep-1", "x:1")
	row.VideoLimits = `{"sizes":["1280x720"]}`
	row.Task = gateway.TaskVideoGeneration
	s := newOrgHostTestServer(t, nil, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{row}}, nil)
	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, "/v1/rerank", "org-1", rerankBody("vid")))
	if rr.Code != http.StatusNotFound || errorCode(t, rr.Body.Bytes()) != "video_endpoint" {
		t.Fatalf("status %d body %s", rr.Code, rr.Body.String())
	}
}

// TestOrgHostRerankEndpointRefusesOtherInferencePaths: a rerank endpoint
// serves its own path only.
func TestOrgHostRerankEndpointRefusesOtherInferencePaths(t *testing.T) {
	for path, body := range map[string]string{
		"/v1/chat/completions": chat("my-reranker"),
		"/v1/completions":      `{"model":"my-reranker","prompt":"hi"}`,
		"/v1/embeddings":       `{"model":"my-reranker","input":"hi"}`,
	} {
		t.Run(path, func(t *testing.T) {
			be, host := rerankEngine(t)
			em := &recordingEmitter{}
			s := newOrgHostTestServer(t, em, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{rerankRow("org-1", "my-reranker", "dep-rr", host)}}, nil)
			rr := httptest.NewRecorder()
			s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, path, "org-1", body))
			if rr.Code != http.StatusNotFound || errorCode(t, rr.Body.Bytes()) != "not_found" || be.hits.Load() != 0 {
				t.Fatalf("status %d body %s hits %d", rr.Code, rr.Body.String(), be.hits.Load())
			}
			time.Sleep(50 * time.Millisecond)
			if em.count() != 0 {
				t.Fatalf("refused request emitted %d events", em.count())
			}
		})
	}
}

// TestOrgHostRowWithoutTaskKeepsTodaysPaths: a row written before the task
// key existed serves chat, completions and embeddings exactly as before.
func TestOrgHostRowWithoutTaskKeepsTodaysPaths(t *testing.T) {
	for path, body := range map[string]string{
		"/v1/chat/completions": chat("ep"),
		"/v1/completions":      `{"model":"ep","prompt":"hi"}`,
		"/v1/embeddings":       `{"model":"ep","input":"hi"}`,
	} {
		t.Run(path, func(t *testing.T) {
			be := &orgEngine{}
			srv := httptest.NewServer(be)
			defer srv.Close()
			up, _ := url.Parse(srv.URL)
			em := &recordingEmitter{}
			s := newOrgHostTestServer(t, em, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{dedicatedRow("org-1", "ep", "dep-1", up.Host)}}, nil)
			rr := httptest.NewRecorder()
			s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, path, "org-1", body))
			if rr.Code != http.StatusOK || be.hits.Load() != 1 || be.paths[0] != path {
				t.Fatalf("status %d hits %d body %s", rr.Code, be.hits.Load(), rr.Body.String())
			}
			if evs := em.waitForEvents(1, 2*time.Second); len(evs) != 1 {
				t.Fatalf("events %+v, want one", evs)
			}
		})
	}
}

// TestOrgHostRerankModelBinding: the body's model is bound on the org host as
// for embeddings: it must name a dedicated endpoint of this org, the key's
// endpoint scope applies, and a missing model is refused.
func TestOrgHostRerankModelBinding(t *testing.T) {
	be, host := rerankEngine(t)
	res := &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{
		rerankRow("org-1", "my-reranker", "dep-rr", host),
		rerankRow("org-2", "their-reranker", "dep-other", host),
	}}
	s := newOrgHostTestServer(t, nil, res, nil)
	cases := []struct {
		name, body, scope string
		status            int
		code              string
	}{
		{"another org's endpoint", rerankBody("their-reranker"), "", http.StatusNotFound, "model_not_found"},
		{"unknown endpoint", rerankBody("nope"), "", http.StatusNotFound, "model_not_found"},
		{"no model", `{"query":"q","documents":["a"]}`, "", http.StatusBadRequest, "model_required"},
		{"not JSON", `query=q`, "", http.StatusBadRequest, "invalid_json"},
		{"key narrowed to another endpoint", rerankBody("my-reranker"), "dep-chat", http.StatusForbidden, "model_not_authorized"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			req := orgHostRequest(http.MethodPost, "/v1/rerank", "org-1", c.body)
			if c.scope != "" {
				req.Header.Set(identity.HeaderEndpointScope, c.scope)
			}
			rr := httptest.NewRecorder()
			s.Handler().ServeHTTP(rr, req)
			if rr.Code != c.status || errorCode(t, rr.Body.Bytes()) != c.code {
				t.Fatalf("status %d body %s, want %d %s", rr.Code, rr.Body.String(), c.status, c.code)
			}
		})
	}
	if be.hits.Load() != 0 {
		t.Fatalf("engine got %d requests, want 0", be.hits.Load())
	}
}

// TestSharedGatewayRefusesRerank: the shared host never serves rerank, even
// for a model the org has on the shared tier.
func TestSharedGatewayRefusesRerank(t *testing.T) {
	be, host := rerankEngine(t)
	up, _ := url.Parse("http://" + host)
	res := &fakeTierResolver{shared: map[[2]string]gateway.Resolution{
		{"org-1", "shared-model"}: {ResourceID: "tfm-1", BaseModel: "b", ServingMode: "shared", GraphK8sName: "g"},
	}}
	em := &recordingEmitter{}
	s := newOrgHostTestServer(t, em, res, up)
	for _, method := range []string{http.MethodPost, http.MethodOptions} {
		rr := httptest.NewRecorder()
		s.Handler().ServeHTTP(rr, gatewayRequestFor(method, "/v1/rerank", "org-1", rerankBody("shared-model")))
		if rr.Code != http.StatusNotFound || errorCode(t, rr.Body.Bytes()) != "not_found" {
			t.Fatalf("%s: status %d body %s", method, rr.Code, rr.Body.String())
		}
	}
	if be.hits.Load() != 0 || em.count() != 0 {
		t.Fatalf("engine hits %d events %d, want 0", be.hits.Load(), em.count())
	}
}

// TestPerResourceRoutesRefuseRerank: no per-resource route carries a task, so
// /v1/rerank is the route gate's 404 on a shared route, a bound dedicated
// route and an unbound dedicated route alike.
func TestPerResourceRoutesRefuseRerank(t *testing.T) {
	be, host := rerankEngine(t)
	up, _ := url.Parse("http://" + host)
	cases := map[string]func(*http.Request){
		"shared route": func(r *http.Request) {
			r.Header.Set(identity.HeaderServingMode, identity.ServingModeShared)
			r.Header.Set(identity.HeaderServedModel, "my-reranker")
			for _, h := range identity.ScopedRateLimitHeaders {
				r.Header.Set(h, "1000000")
			}
		},
		"bound dedicated route": func(r *http.Request) {
			r.Header.Set(identity.HeaderServingMode, identity.ServingModeDedicated)
			r.Header.Set(identity.HeaderServedModel, "my-reranker")
		},
		"unbound dedicated route": func(r *http.Request) {
			r.Header.Set(identity.HeaderServingMode, identity.ServingModeDedicated)
		},
	}
	em := &recordingEmitter{}
	s := newTestServerE(t, up, em)
	for name, stamp := range cases {
		t.Run(name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/v1/rerank", strings.NewReader(rerankBody("my-reranker")))
			stamp(req)
			setUpstream(req, up)
			req.Header.Set(identity.HeaderAuthID, "auth-1")
			req.Header.Set(identity.HeaderOwnerID, "owner-1")
			req.Header.Set(identity.HeaderOrgID, "org-1")
			req.Header.Set(identity.HeaderResourceID, "dep-rr")
			rr := httptest.NewRecorder()
			s.Handler().ServeHTTP(rr, req)
			if rr.Code != http.StatusNotFound {
				t.Fatalf("status %d body %s, want 404", rr.Code, rr.Body.String())
			}
		})
	}
	if be.hits.Load() != 0 || em.count() != 0 {
		t.Fatalf("engine hits %d events %d, want 0", be.hits.Load(), em.count())
	}
}

// TestOrgHostRerankForwardFollowsTheEntryRow: an entry cluster forwards
// /v1/rerank only for a rerank row, and refuses it for any other row without
// sending anything to the serving cluster.
func TestOrgHostRerankForwardFollowsTheEntryRow(t *testing.T) {
	be := &orgEngine{body: vllmRerankResponse}
	serving, base := tlsServing(t, be)
	rerankCopy := forwardRow("org-1", "remote-rr", "dep-rr", base, "spoke")
	rerankCopy.Task = gateway.TaskRerank
	chatCopy := forwardRow("org-1", "remote-chat", "dep-chat", base, "spoke")
	chatCopy.Task = gateway.TaskChat
	s := forwardingServer(t, nil, serving, rerankCopy, chatCopy)

	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, "/v1/rerank", "org-1", rerankBody("remote-chat")))
	if rr.Code != http.StatusNotFound || errorCode(t, rr.Body.Bytes()) != "not_found" || be.hits.Load() != 0 {
		t.Fatalf("chat copy: status %d body %s hits %d", rr.Code, rr.Body.String(), be.hits.Load())
	}
	rr = httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, "/v1/chat/completions", "org-1", chat("remote-rr")))
	if rr.Code != http.StatusNotFound || be.hits.Load() != 0 {
		t.Fatalf("rerank copy, chat path: status %d body %s hits %d", rr.Code, rr.Body.String(), be.hits.Load())
	}
	rr = httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, orgHostRequest(http.MethodPost, "/v1/rerank", "org-1", rerankBody("remote-rr")))
	if rr.Code != http.StatusOK || be.hits.Load() != 1 || be.paths[0] != "/v1/rerank" {
		t.Fatalf("rerank copy: status %d body %s hits %d", rr.Code, rr.Body.String(), be.hits.Load())
	}
}

// TestRerankTaskIsNeverReadFromARequest: identity.Task comes from the row
// only; no request header sets it.
func TestRerankTaskIsNeverReadFromARequest(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/v1/rerank", nil)
	for _, h := range []string{"X-Saturn-Task", "X-Saturn-Endpoint-Task"} {
		req.Header.Set(h, "rerank")
	}
	if id := identity.FromRequest(req); id.Task != "" {
		t.Fatalf("FromRequest set Task %q from a header", id.Task)
	}
}
