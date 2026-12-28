package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/saturncloud/phoebe/internal/config"
	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/identity"
	"github.com/saturncloud/phoebe/internal/logging"
)

// sessionEngine is an upstream that keeps the last request it received.
type sessionEngine struct {
	header http.Header
	body   string
	hits   int
}

func (e *sessionEngine) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	e.header, e.body = r.Header.Clone(), string(body)
	e.hits++
	_, _ = io.WriteString(w, `{"model":"m","usage":{"prompt_tokens":1,"completion_tokens":1}}`)
}

type sessionRequest struct {
	path     string // default /v1/chat/completions
	mode     string // default shared
	org      string // default org-a; "-" stamps none
	resource string // default resource-a
	headers  map[string]string
	body     string
}

// forwardSession sends one request through the real handler and returns the
// session header the engine received ("" when it received none).
func forwardSession(t *testing.T, sr sessionRequest) (string, *sessionEngine) {
	t.Helper()
	engine := &sessionEngine{}
	backend := httptest.NewServer(engine)
	defer backend.Close()
	up, _ := url.Parse(backend.URL)
	or := func(v, def string) string {
		if v == "" {
			return def
		}
		return v
	}
	req := httptest.NewRequest(http.MethodPost, or(sr.path, "/v1/chat/completions"), strings.NewReader(sr.body))
	setUpstream(req, up)
	req.Header.Set(identity.HeaderAuthID, "auth-a")
	req.Header.Set(identity.HeaderResourceID, or(sr.resource, "resource-a"))
	req.Header.Set(identity.HeaderServingMode, or(sr.mode, identity.ServingModeShared))
	if or(sr.mode, identity.ServingModeShared) == identity.ServingModeShared {
		req.Header.Set(identity.HeaderServedModel, "m")
	}
	if org := or(sr.org, "org-a"); org != "-" {
		req.Header.Set(identity.HeaderOrgID, org)
	}
	for name, value := range sr.headers {
		req.Header.Set(name, value)
	}
	s := New(&config.Settings{}, logging.New(logging.ERROR), &recordingEmitter{})
	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, req)
	if rr.Code != http.StatusOK || engine.hits != 1 {
		t.Fatalf("status=%d engine hits=%d, want 200 and 1 (body %.200q)", rr.Code, engine.hits, sr.body)
	}
	return engine.header.Get(dynamoSessionHeader), engine
}

func conversationBody(messages string) string { return `{"model":"m","messages":[` + messages + `]}` }

func chatKey(t *testing.T, messages string) string {
	t.Helper()
	got, _ := forwardSession(t, sessionRequest{body: conversationBody(messages)})
	return got
}

const (
	sysMsg   = `{"role":"system","content":"You are\na café helper"}`
	userMsg  = `{"role":"user","content":"hi"}`
	replyMsg = `{"role":"assistant","content":"hello"}`
)

func TestFirstTurnHasNoSessionKey(t *testing.T) {
	for _, mode := range []string{identity.ServingModeShared, identity.ServingModeDedicated} {
		got, engine := forwardSession(t, sessionRequest{mode: mode, body: conversationBody(sysMsg + "," + userMsg)})
		if _, present := engine.header[http.CanonicalHeaderKey(dynamoSessionHeader)]; present {
			t.Errorf("%s: first turn forwarded %s=%q, want no header", mode, dynamoSessionHeader, got)
		}
	}
}

func TestSameOpeningDifferentFirstReplyGetsDifferentKeys(t *testing.T) {
	opening := sysMsg + "," + userMsg + ","
	call := func(id, args string) string {
		return `{"role":"assistant","content":null,"tool_calls":[{"id":"` + id + `","type":"function","function":{"name":"sh","arguments":` + args + `}}]}`
	}
	seen := map[string]string{}
	for _, reply := range []string{
		replyMsg,
		`{"role":"assistant","content":"hello!"}`,
		`{"role":"assistant","content":null}`,
		call("c1", `"{\"cmd\":\"ls\"}"`),
		call("c1", `"{\"cmd\":\"pwd\"}"`),
		call("c2", `"{\"cmd\":\"ls\"}"`),
	} {
		key := chatKey(t, opening+reply)
		if key == "" {
			t.Fatalf("no key for %s", reply)
		}
		if other, dup := seen[key]; dup {
			t.Errorf("%s and %s got the same key", reply, other)
		}
		seen[key] = reply
	}
}

func TestEveryLaterTurnOfAConversationGetsTheSameKey(t *testing.T) {
	calls := `"tool_calls":[{"id":"c1","function":{"name":"a","arguments":"{}"}},{"id":"c2","function":{"name":"b","arguments":"{}"}}]`
	results := `,{"role":"tool","tool_call_id":"c1","content":"1"},{"role":"tool","tool_call_id":"c2","content":"2"}`
	for name, second := range map[string]string{ // the whole message list of turn 2
		"plain chat":            sysMsg + "," + userMsg + "," + replyMsg + `,{"role":"user","content":"2"}`,
		"parallel tool results": userMsg + `,{"role":"assistant",` + calls + `}` + results,
		"one turn split into two assistant messages": userMsg + "," + replyMsg + `,{"role":"assistant",` + calls + `}` + results,
		"one fixed example":                          sysMsg + "," + userMsg + "," + replyMsg + `,{"role":"user","content":"real"},{"role":"assistant","content":"r"},{"role":"user","content":"2"}`,
	} {
		t.Run(name, func(t *testing.T) {
			want := chatKey(t, second)
			if want == "" {
				t.Fatal("second turn has no key")
			}
			turns := second
			for i := 0; i < 4; i++ {
				turns += fmt.Sprintf(`,{"role":"assistant","content":"a%d"}`, i)
				if got := chatKey(t, turns); got != want { // ends in a prefill
					t.Fatalf("turn %d with a prefill: key=%q, want %q", i, got, want)
				}
				turns += fmt.Sprintf(`,{"role":"user","content":"q%d"}`, i)
				if got := chatKey(t, turns); got != want {
					t.Fatalf("turn %d: key=%q, want %q", i, got, want)
				}
			}
			// Model, sampling and tools may change mid-conversation.
			got, _ := forwardSession(t, sessionRequest{body: `{"tools":[],"temperature":1,"messages":[` + turns + `],"model":"m"}`})
			if got != want {
				t.Fatalf("key=%q after other fields changed, want %q", got, want)
			}
		})
	}
}

func TestOneFixedExampleDoesNotShareAKey(t *testing.T) {
	example := sysMsg + "," + userMsg + "," + replyMsg
	if chatKey(t, example+`,{"role":"user","content":"a"}`) == chatKey(t, example+`,{"role":"user","content":"b"}`) {
		t.Fatal("two conversations with the same example reply got the same key")
	}
}

// Each case is one conversation as a real client may write it on two
// different turns.
func TestSessionKeySurvivesReserialisation(t *testing.T) {
	toolTurn := func(extra, args string) string {
		return `{"role":"assistant",` + extra + `"tool_calls":[{"id":"c1","type":"function","function":{"name":"edit","arguments":` + args + `}}]}`
	}
	image := `{"type":"image_url","image_url":{"url":"data:image/png;base64,AA/BB","detail":"low"}}`
	for _, tc := range []struct{ name, a, b string }{
		{"key order, whitespace and escapes",
			sysMsg + "," + userMsg + "," + replyMsg,
			"\n { \"content\" : \"You are\\u000aa caf\\u00e9 helper\" , \"role\":\"system\" } , {\"content\":\"hi\",\"role\":\"user\"},\t{\"content\":\"hello\", \"\\u0072ole\":\"assistant\"}"},
		{"tool-call arguments re-encoded",
			userMsg + "," + toolTurn(`"content":null,`, `"{\"path\":\"a\",\"edits\":[{\"x\":1,\"y\":[true,null]}]}"`),
			userMsg + "," + toolTurn(`"content":null,`, `"{ \"edits\": [ {\"y\": [true, null], \"x\": 1} ], \"path\": \"a\" }"`)},
		{"null, empty, absent and empty-array content on a tool-call turn",
			userMsg + "," + toolTurn(`"content":null,`, `"{}"`),
			userMsg + "," + toolTurn(``, `"{}"`)},
		{"empty string content on a tool-call turn",
			userMsg + "," + toolTurn(`"content":"",`, `"{}"`),
			userMsg + "," + toolTurn(`"content":[],`, `"{}"`)},
		{"reasoning dropped from older turns",
			userMsg + `,{"role":"assistant","reasoning_content":"hmm","reasoning":"hmm","content":"hello"}`,
			userMsg + "," + replyMsg},
		{"thinking part dropped from older turns",
			userMsg + `,{"role":"assistant","content":[{"type":"thinking","thinking":"hmm"},{"type":"text","text":"hello"}]}`,
			userMsg + "," + replyMsg},
		{"cache marker moves on, content goes back to a string",
			`{"role":"user","content":[{"type":"text","text":"hi","cache_control":{"type":"ephemeral"}}]},` + replyMsg,
			userMsg + "," + replyMsg},
		{"multimodal content array",
			`{"role":"user","content":[{"type":"text","text":"see"},` + image + `]},` + replyMsg,
			`{"role":"user","content":[{"text":"see","type":"text"},{"cache_control":{"type":"ephemeral"},"image_url":{"detail":"low","url":"data:image\/png;base64,AA\/BB"},"type":"image_url"}]},` + replyMsg},
	} {
		t.Run(tc.name, func(t *testing.T) {
			a, b := chatKey(t, tc.a), chatKey(t, tc.b)
			if a == "" || a != b {
				t.Fatalf("keys differ or are empty:\n%q\n%q", a, b)
			}
		})
	}
}

// Content that differs must not hash alike, in particular when the same text
// is split differently between messages, parts or fields.
func TestOpeningDigestFramingIsUnambiguous(t *testing.T) {
	image := func(url string) string {
		return `{"role":"user","content":[{"type":"image_url","image_url":{"url":"` + url + `"}}]},` + replyMsg
	}
	seen := map[[32]byte]string{}
	for _, messages := range []string{
		`{"role":"user","content":"ab"},` + replyMsg,
		`{"role":"user","content":"a"},{"role":"user","content":"b"},` + replyMsg,
		`{"role":"user","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]},` + replyMsg,
		`{"role":"system","content":"ab"},` + replyMsg,
		`{"role":"user","content":""},` + replyMsg,
		replyMsg,
		image("x"), image("y"),
		`{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":"{\"a\":{\"b\":1}}"}}]}`,
		`{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":"{\"a\":{},\"b\":1}"}}]}`,
		`{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":"{\"a\":[1,2]}"}}]}`,
		`{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":"{\"a\":[12]}"}}]}`,
		`{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":"{\"a\":\"1\"}"}}]}`,
		`{"role":"assistant","tool_calls":[{"id":"x","function":{"name":"f","arguments":"{\"a\":1}"}}]}`,
		`{"role":"assistant","tool_calls":[{"function":{"name":"f","arguments":"{\"a\":1}"}}]}`,
		`{"role":"assistant","function_call":{"name":"g","arguments":"{\"a\":1}"}}`,
	} {
		digest, ok := openingDigest([]byte("[" + messages + "]"))
		if !ok {
			t.Fatalf("no digest for %s", messages)
		}
		if other, dup := seen[digest]; dup {
			t.Errorf("same digest for\n%s\n%s", messages, other)
		}
		seen[digest] = messages
	}
}

func TestClientSessionHeaderIsNeverForwardedRaw(t *testing.T) {
	const raw = "client-raw-id"
	// Every name Dynamo v1.8.0 reads, plus unknown members of its two open
	// families.
	names := []string{
		"X-Dynamo-Session-ID", "X-Dynamo-Parent-Session-ID", "X-Dynamo-Session-Final",
		"X-Claude-Code-Session-Id", "X-Claude-Code-Agent-Id", "X-Claude-Code-Parent-Agent-Id", "X-Claude-Code-Future",
		"Thread-Id", "Session-Id", "X-Codex-Parent-Thread-Id", "X-Codex-Future",
		"X-Session-Id", "X-Parent-Session-Id", "X-Openai-Subagent", "X-Openai-Memgen-Request",
	}
	sources := map[string]bool{}
	for _, name := range clientSessionHeaders {
		sources[strings.ToLower(name)] = true
	}
	for _, mode := range []string{identity.ServingModeShared, identity.ServingModeDedicated} {
		for _, path := range []string{"/v1/chat/completions", "/v1/completions"} {
			for _, name := range names {
				got, engine := forwardSession(t, sessionRequest{path: path, mode: mode,
					headers: map[string]string{name: raw, "X-Other": "kept"}, body: `{"model":"m"}`})
				if want := sources[strings.ToLower(name)]; (got != "") != want {
					t.Errorf("%s %s %s: derived header=%q, want one: %t", mode, path, name, got, want)
				}
				for header, values := range engine.header {
					if strings.Contains(strings.Join(values, ","), raw) {
						t.Errorf("%s %s: raw client id reached the engine in %s", mode, path, header)
					}
					if isAgentSessionHeader(header) && !strings.EqualFold(header, dynamoSessionHeader) {
						t.Errorf("%s %s: %s reached the engine", mode, path, header)
					}
				}
				if engine.header.Get("X-Other") != "kept" {
					t.Error("an unrelated header was dropped")
				}
			}
		}
	}
}

func TestSessionKeyPrecedence(t *testing.T) {
	key := func(headers map[string]string, body string) string {
		got, _ := forwardSession(t, sessionRequest{headers: headers, body: body})
		return got
	}
	const convo = `"messages":[` + userMsg + `,` + replyMsg + `]`
	cacheKey := `{"model":"m",` + convo + `,"prompt_cache_key":"k"}`

	// Headers, highest first: adding lower-priority sources changes nothing.
	headers := map[string]string{}
	for i := len(clientSessionHeaders) - 1; i >= 0; i-- {
		name := clientSessionHeaders[i]
		alone := key(map[string]string{name: "k"}, `{"model":"m"}`)
		headers[name] = " k "
		if got := key(headers, cacheKey); got == "" || got != alone {
			t.Errorf("%s did not win over lower sources: %q, want %q", name, got, alone)
		}
	}

	fromCacheKey := key(nil, `{"model":"m","prompt_cache_key":"k"}`)
	fromMessages := key(nil, `{"model":"m",`+convo+`}`)
	if fromCacheKey == "" || key(nil, cacheKey) != fromCacheKey {
		t.Error("prompt_cache_key did not win over the messages")
	}
	if key(map[string]string{"X-Session-Id": "  "}, cacheKey) != fromCacheKey {
		t.Error("a blank header was used as a key")
	}
	for _, unusable := range []string{`""`, `null`, `7`, `{"a":"k"}`, `["k"]`} {
		if got := key(nil, `{"model":"m",`+convo+`,"prompt_cache_key":`+unusable+`}`); got != fromMessages {
			t.Errorf("prompt_cache_key %s: key=%q, want the messages key", unusable, got)
		}
	}

	// The same text from two sources is two keys.
	seen := map[string]string{fromCacheKey: "prompt_cache_key"}
	for _, name := range clientSessionHeaders {
		got := key(map[string]string{name: "k"}, `{"model":"m"}`)
		if other, dup := seen[got]; dup {
			t.Errorf("%s and %s collide", name, other)
		}
		seen[got] = name
	}
}

func TestTextCompletionsKeyOnlyFromHeaderOrCacheKey(t *testing.T) {
	key := func(body string) string {
		got, _ := forwardSession(t, sessionRequest{path: "/v1/completions", body: body})
		return got
	}
	if got := key(`{"model":"m","prompt":"x","messages":[` + userMsg + `,` + replyMsg + `]}`); got != "" {
		t.Errorf("key=%q from messages on a text completion, want none", got)
	}
	if key(`{"model":"m","prompt":"x","prompt_cache_key":"k"}`) == "" {
		t.Error("prompt_cache_key ignored on a text completion")
	}
}

func TestEmbeddingsAreNotGivenASessionKey(t *testing.T) {
	if got, _ := forwardSession(t, sessionRequest{path: "/v1/embeddings",
		body: `{"model":"m","input":"x","prompt_cache_key":"k"}`}); got != "" {
		t.Errorf("key=%q on embeddings, want none", got)
	}
}

func TestDedicatedEndpointGetsASessionKey(t *testing.T) {
	for _, org := range []string{"org-a", "-"} {
		sr := sessionRequest{mode: identity.ServingModeDedicated, org: org, body: conversationBody(userMsg + "," + replyMsg)}
		got, engine := forwardSession(t, sr)
		if got == "" {
			t.Errorf("org %s: a dedicated conversation has no key", org)
		}
		// Nothing else of the shared policy runs for a dedicated endpoint.
		if engine.header.Get("X-Tenant-ID") != "" || engine.header.Get("X-Dynamo-Request-Priority") != "" {
			t.Errorf("org %s: shared headers on a dedicated request: %v", org, engine.header)
		}
		if engine.body != sr.body {
			t.Errorf("org %s: body changed to %s", org, engine.body)
		}
	}
}

func TestTenantsNeverShareASessionKey(t *testing.T) {
	key := func(org, resource string) string {
		got, _ := forwardSession(t, sessionRequest{org: org, resource: resource,
			headers: map[string]string{"X-Session-Id": "same"}, body: `{"model":"m"}`})
		return got
	}
	if key("org-a", "r1") == key("org-b", "r1") {
		t.Error("two organizations share a value")
	}
	if key("-", "r1") == key("-", "r2") {
		t.Error("two routes without an organization share a value")
	}
	if key("org-a", "r1") != key("org-a", "r2") {
		t.Error("one organization's value depends on the route")
	}

	// Over many ids: the two tenants' whole sets of values are disjoint.
	a := sessionValues(identity.Identity{OrgID: "org-a", ServingMode: identity.ServingModeShared}, 40000)
	b := sessionValues(identity.Identity{OrgID: "org-b", ServingMode: identity.ServingModeShared}, 40000)
	for value := range a {
		if b[value] {
			t.Fatalf("both tenants produced %s", value)
		}
	}
}

func sessionValues(id identity.Identity, ids int) map[string]bool {
	values := map[string]bool{}
	for i := 0; i < ids; i++ {
		key, _ := conversationKey(http.Header{"X-Session-Id": {fmt.Sprint(i)}}, "/v1/completions", nil)
		values[dynamoSessionValue(id, key)] = true
	}
	return values
}

func TestOneTenantCannotExceedItsSessionValues(t *testing.T) {
	for _, tc := range []struct {
		mode string
		ids  int
		max  int
	}{
		{identity.ServingModeShared, 100000, 4096},
		{identity.ServingModeDedicated, 200000, 65536},
	} {
		got := len(sessionValues(identity.Identity{OrgID: "org-a", ServingMode: tc.mode}, tc.ids))
		// Close to the limit too, or conversations would pile onto few engines.
		if got > tc.max || got < tc.max*9/10 {
			t.Errorf("%s: %d ids gave %d values, want just under or at %d", tc.mode, tc.ids, got, tc.max)
		}
	}
}

// Whatever the body holds, the request is forwarded as it would be without a
// key. An unbound dedicated route forwards bodies phoebe cannot parse.
func TestMalformedBodyStillForwards(t *testing.T) {
	deep := strings.Repeat("[", 20000) + strings.Repeat("]", 20000)
	for name, body := range map[string]string{
		"empty":                  ``,
		"not json":               `{"model":"m","messages":[`,
		"trailing bytes":         conversationBody(userMsg+","+replyMsg) + `}`,
		"not an object":          `[1,2]`,
		"messages not an array":  `{"model":"m","messages":{"role":"assistant"}}`,
		"messages of odd types":  `{"model":"m","messages":[1,null,"assistant",[],{"role":7},{"role":["assistant"]}]}`,
		"nested past json limit": `{"model":"m","messages":` + deep + `}`,
		"too many argument values": conversationBody(`{"role":"assistant","tool_calls":[{"function":{"arguments":{"a":[0` +
			strings.Repeat(",0", maxCanonicalValues) + `]}}}]}`),
	} {
		t.Run(name, func(t *testing.T) {
			got, engine := forwardSession(t, sessionRequest{mode: identity.ServingModeDedicated, body: body})
			if got != "" {
				t.Errorf("key=%q, want none", got)
			}
			if engine.body != body {
				t.Error("body changed")
			}
			// A client id is still replaced when the body is unusable.
			if got, _ := forwardSession(t, sessionRequest{mode: identity.ServingModeDedicated, body: body,
				headers: map[string]string{"Thread-Id": "t"}}); !strings.HasPrefix(got, "saturn-") {
				t.Errorf("header key=%q", got)
			}
		})
	}
	// Odd values inside an otherwise usable conversation do not lose its key.
	for _, odd := range []string{
		`{"role":"user","content":7}`, `{"role":"user","content":[null,1,[],"x",{}]}`,
		`{"role":"user","tool_calls":[null,{"function":"f"},{"id":1}]}`, `null`,
	} {
		if chatKey(t, odd+","+replyMsg) == "" {
			t.Errorf("no key after %s", odd)
		}
	}
}

// Working out a key must not copy a large body: a long prompt with no escapes
// is hashed where it lies, and a list of tiny elements does not allocate per
// element.
func TestConversationKeyDoesNotCopyTheBody(t *testing.T) {
	for name, body := range map[string]string{
		"one large image": conversationBody(`{"role":"user","content":[{"type":"image_url","image_url":{"url":"` +
			strings.Repeat("A", 8<<20) + `"}}]},` + replyMsg),
		"many elements": conversationBody(strings.Repeat("0,", 4<<20) + replyMsg),
	} {
		raw := []byte(body)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, ok := conversationKey(nil, "/v1/chat/completions", raw)
		runtime.ReadMemStats(&after)
		if !ok {
			t.Fatalf("%s: no key", name)
		}
		if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
			t.Errorf("%s: allocated %d bytes for a %d-byte body", name, got, len(raw))
		}
	}
}

func FuzzConversationKey(f *testing.F) {
	f.Add(conversationBody(sysMsg + "," + userMsg + "," + replyMsg))
	f.Add(conversationBody(`{"role":"assistant","content":[{"type":"image_url","image_url":{"url":"x"}}],"tool_calls":[{"id":"a","function":{"name":"f","arguments":"{\"a\":[1,{\"b\":null}]}"}}]}`))
	f.Add(`{"prompt_cache_key":"\ud800\\"}`)
	f.Fuzz(func(t *testing.T, body string) {
		if !utf8.ValidString(body) {
			t.Skip("encoding/json rewrites invalid UTF-8 in keys; phoebe hashes the client's bytes")
		}
		key, ok := conversationKey(nil, "/v1/chat/completions", []byte(body))
		// The splitter must agree with encoding/json on every value.
		var want map[string]json.RawMessage
		if json.Unmarshal([]byte(body), &want) != nil {
			if ok && !json.Valid([]byte(body)) {
				t.Fatal("key from an invalid body")
			}
			return
		}
		got := map[string]string{}
		for name, value := range jsonMembers([]byte(body)) {
			got[name] = string(value)
		}
		if len(got) != len(want) {
			t.Fatalf("members %q, want %q", got, want)
		}
		for name, value := range want {
			if got[name] != string(value) {
				t.Fatalf("%q = %q, want %q", name, got[name], value)
			}
		}
		// Re-encoding with sorted keys, no spaces and HTML escapes keeps the key.
		if again, err := json.Marshal(want); err == nil {
			if key2, ok2 := conversationKey(nil, "/v1/chat/completions", again); ok2 != ok || key2 != key {
				t.Fatalf("key changed after re-encoding %q to %q", body, again)
			}
		}
	})
}

func sessionHolds(s *Server) map[string]int64 {
	s.sessionsInFlight.mu.Lock()
	defer s.sessionsInFlight.mu.Unlock()
	return maps.Clone(s.sessionsInFlight.held)
}

// dedicatedSessionRequest always has the same key.
func dedicatedSessionRequest(up *url.URL, stream bool) *http.Request {
	return dedicatedBoundRequest(up, fmt.Sprintf(`{"model":"m","messages":[],"prompt_cache_key":"constant","stream":%t}`, stream))
}

// An app that sends one constant key keeps at most 8 requests at a time on
// that key; the rest reach the engine with no session and do not count.
func TestBusySessionValueIsNotSentPastTheInFlightLimit(t *testing.T) {
	const extra = 5
	arrived := make(chan string, maxInFlightPerSessionValue+extra)
	unblock := make(chan struct{})
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- r.Header.Get(dynamoSessionHeader)
		<-unblock
		usageHandler().ServeHTTP(w, r)
	}))
	defer backend.Close()
	up, _ := url.Parse(backend.URL)
	s := newProtectedServer(config.ProtectionSettings{}, &recordingEmitter{})

	var wg sync.WaitGroup
	send := func(n int) (withKey int) {
		for i := 0; i < n; i++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				rr := httptest.NewRecorder()
				s.Handler().ServeHTTP(rr, dedicatedSessionRequest(up, false))
				if rr.Code != http.StatusOK {
					t.Errorf("status=%d", rr.Code)
				}
			}()
		}
		for i := 0; i < n; i++ {
			if <-arrived != "" {
				withKey++
			}
		}
		return withKey
	}
	if got := send(maxInFlightPerSessionValue + extra); got != maxInFlightPerSessionValue {
		t.Errorf("%d requests carried the key, want %d", got, maxInFlightPerSessionValue)
	}
	for _, held := range sessionHolds(s) {
		if held != maxInFlightPerSessionValue {
			t.Errorf("held=%d, want %d: a request without a key counted", held, maxInFlightPerSessionValue)
		}
	}
	close(unblock)
	wg.Wait()
	if held := sessionHolds(s); len(held) != 0 {
		t.Fatalf("not released: %v", held)
	}
	if got := send(1); got != 1 {
		t.Error("the key did not come back once the value was idle")
	}
	wg.Wait()
}

// Every way a request can end returns its hold, and the empty entry is
// removed. A leak would turn affinity off for that value for good.
func TestSessionHoldIsReleasedHoweverTheRequestEnds(t *testing.T) {
	held := func(t *testing.T, s *Server, want int) {
		t.Helper()
		if got := sessionHolds(s); len(got) != want {
			t.Errorf("held=%v, want %d values", got, want) // also called off the test goroutine
		}
	}
	serve := func(s *Server, req *http.Request) int {
		rr := httptest.NewRecorder()
		s.Handler().ServeHTTP(rr, req)
		return rr.Code
	}
	backend := func(t *testing.T, h http.HandlerFunc) *url.URL {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		up, _ := url.Parse(srv.URL)
		return up
	}
	newServer := func() *Server { return newProtectedServer(config.ProtectionSettings{}, &recordingEmitter{}) }

	for _, status := range []int{http.StatusOK, http.StatusInternalServerError} {
		t.Run(fmt.Sprint("completed with ", status), func(t *testing.T) {
			s := newServer()
			up := backend(t, func(w http.ResponseWriter, _ *http.Request) {
				held(t, s, 1)
				w.WriteHeader(status)
			})
			if code := serve(s, dedicatedSessionRequest(up, false)); code != status {
				t.Fatalf("status=%d", code)
			}
			held(t, s, 0)
		})
	}

	// A stream holds until its last byte, not until its headers.
	stream := func(t *testing.T, s *Server, end func(cancel func(), finish chan<- struct{})) {
		finish := make(chan struct{})
		up := backend(t, func(w http.ResponseWriter, r *http.Request) {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = io.WriteString(w, "data: {}\n\n")
			_ = http.NewResponseController(w).Flush()
			select {
			case <-finish:
			case <-r.Context().Done():
			}
		})
		front := httptest.NewServer(s.Handler())
		defer front.Close()
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		in := dedicatedSessionRequest(up, true)
		req, _ := http.NewRequestWithContext(ctx, http.MethodPost, front.URL+"/v1/chat/completions", in.Body)
		req.Header = in.Header
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := io.ReadFull(resp.Body, make([]byte, len("data: {}"))); err != nil {
			t.Fatal(err)
		}
		held(t, s, 1)
		end(cancel, finish)
		_, _ = io.Copy(io.Discard, resp.Body)
		// The handler returns just after the client sees the end.
		for deadline := time.Now().Add(5 * time.Second); len(sessionHolds(s)) != 0 && time.Now().Before(deadline); {
			time.Sleep(time.Millisecond)
		}
		held(t, s, 0)
	}
	t.Run("streamed to the end", func(t *testing.T) {
		stream(t, newServer(), func(_ func(), finish chan<- struct{}) { close(finish) })
	})
	t.Run("client aborts mid-stream", func(t *testing.T) {
		stream(t, newServer(), func(cancel func(), _ chan<- struct{}) { cancel() })
	})

	t.Run("upstream cannot be dialed", func(t *testing.T) {
		s := newServer()
		srv := httptest.NewServer(http.NotFoundHandler())
		up, _ := url.Parse(srv.URL)
		srv.Close()
		if code := serve(s, dedicatedSessionRequest(up, false)); code != http.StatusBadGateway {
			t.Fatalf("status=%d, want 502", code)
		}
		held(t, s, 0)
	})

	t.Run("cold, woken and retried", func(t *testing.T) {
		engine := &coldToWarmBackend{warmBody: `{"model":"m","usage":{"prompt_tokens":1,"completion_tokens":1}}`}
		up := backend(t, engine.ServeHTTP)
		s := newServer()
		s.WithWaker(&fakeWaker{backend: engine, onWake: func() { held(t, s, 1) }}, 5*time.Second)
		req := dedicatedColdRequest(up, "r")
		req.Header.Set("X-Session-Id", "x")
		if code := serve(s, req); code != http.StatusOK || engine.requests.Load() < 2 {
			t.Fatalf("status=%d engine requests=%d, want a served retry", code, engine.requests.Load())
		}
		held(t, s, 0)
	})

	t.Run("panic while the response is written", func(t *testing.T) {
		s := newServer()
		up := backend(t, usageHandler().ServeHTTP)
		func() {
			defer func() {
				if recover() == nil {
					t.Error("the writer's panic did not reach the handler")
				}
			}()
			s.Handler().ServeHTTP(panickingWriter{httptest.NewRecorder(), func() { held(t, s, 1) }}, dedicatedSessionRequest(up, false))
		}()
		held(t, s, 0)
	})
}

// panickingWriter panics on the first body write.
type panickingWriter struct {
	http.ResponseWriter
	before func()
}

func (w panickingWriter) Write([]byte) (int, error) {
	w.before()
	panic("write failed")
}

func TestGatewayRouteGetsASessionKey(t *testing.T) {
	engine := &sessionEngine{}
	backend := httptest.NewServer(engine)
	defer backend.Close()
	up, _ := url.Parse(backend.URL)
	s := newGatewayTestServer(t, &recordingEmitter{}, &mapResolver{m: map[[2]string]gateway.Resolution{
		{"org-a", "m"}: {ResourceID: "tfm-1", BaseModel: "b", ServingMode: "shared", GraphK8sName: "g"},
	}}, up)
	req := gatewayRequest("org-a", conversationBody(userMsg+","+replyMsg))
	req.Header.Set("X-Codex-Parent-Thread-Id", "raw")
	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, req)
	// The same tenant and conversation on a per-resource route: same value.
	want := chatKey(t, userMsg+","+replyMsg)
	if got := engine.header.Get(dynamoSessionHeader); rr.Code != http.StatusOK || got == "" || got != want {
		t.Fatalf("status=%d key=%q, want %q", rr.Code, got, want)
	}
	if engine.header.Get("X-Codex-Parent-Thread-Id") != "" {
		t.Error("a raw client id reached the engine")
	}
}

func TestOrgHostRouteGetsASessionKey(t *testing.T) {
	engine := &sessionEngine{}
	backend := httptest.NewServer(engine)
	defer backend.Close()
	up, _ := url.Parse(backend.URL)
	s := newOrgHostTestServer(t, nil, &fakeTierResolver{
		dedicated: []gateway.DedicatedEndpoint{dedicatedRow("org-a", "m", "dep-1", up.Host)},
	}, nil)
	req := orgHostRequest(http.MethodPost, "/v1/chat/completions", "org-a", conversationBody(userMsg+","+replyMsg))
	req.Header.Set("X-Codex-Parent-Thread-Id", "raw")
	rr := httptest.NewRecorder()
	s.Handler().ServeHTTP(rr, req)
	want, _ := forwardSession(t, sessionRequest{mode: identity.ServingModeDedicated, body: conversationBody(userMsg + "," + replyMsg)})
	if got := engine.header.Get(dynamoSessionHeader); rr.Code != http.StatusOK || got == "" || got != want {
		t.Fatalf("status=%d key=%q, want %q", rr.Code, got, want)
	}
	if engine.header.Get("X-Codex-Parent-Thread-Id") != "" {
		t.Error("a raw client id reached the engine")
	}
}
