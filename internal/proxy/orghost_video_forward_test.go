package proxy

import (
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/videos"
)

// localVideoStore stands in for this cluster's phoebe-videos: it holds the
// ids in have and answers its own 404 for anything else. A list answers the
// ids in list (see fakeVideoList); the handoffs of the lists it answered are
// kept in lists.
type localVideoStore struct {
	mu    sync.Mutex
	have  map[string]bool
	hits  int
	list  []string
	lists []videos.Handoff
}

const localVideo404 = `{"error":{"message":"video not found","type":"invalid_request_error","code":"not_found","param":null}}`

func (l *localVideoStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	l.mu.Lock()
	l.hits++
	l.mu.Unlock()
	if r.URL.Path == "/v1/videos" {
		var h videos.Handoff
		raw, _ := base64.RawURLEncoding.DecodeString(r.Header.Get(videos.HeaderHandoff))
		_ = json.Unmarshal(raw, &h)
		l.mu.Lock()
		l.lists = append(l.lists, h)
		l.mu.Unlock()
		list := l.list
		if h.NoMatch {
			list = nil
		}
		fakeVideoList(w, r, list, h.ForeignCursor)
		return
	}
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/videos/"), "/content")
	w.Header().Set("Content-Type", "application/json")
	if !l.have[id] {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(localVideo404))
		return
	}
	_, _ = w.Write([]byte(`{"object":"video","id":"` + id + `","where":"local"}`))
}

func (l *localVideoStore) hitCount() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.hits
}

// listHandoffs returns the handoffs of the lists answered so far.
func (l *localVideoStore) listHandoffs() []videos.Handoff {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.lists)
}

func (l *localVideoStore) lastList() videos.Handoff {
	all := l.listHandoffs()
	if len(all) == 0 {
		return videos.Handoff{}
	}
	return all[len(all)-1]
}

// remoteCluster stands in for another cluster's org host. A list answers
// the ids in list, accepting a foreign after only on a forwarded request
// without model= (as orghost_video_list.go does); listStatus, when set, is
// the status of every list answer instead, with a body that is not a list.
type remoteCluster struct {
	name       string
	have       map[string]bool
	mu         sync.Mutex
	reqs       []*http.Request
	content    string
	list       []string
	listStatus int
}

func (c *remoteCluster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	c.mu.Lock()
	c.reqs = append(c.reqs, r.Clone(r.Context()))
	c.mu.Unlock()
	if r.URL.Path == "/v1/videos" {
		if c.listStatus != 0 {
			w.WriteHeader(c.listStatus)
			_, _ = w.Write([]byte(`{"error":{"message":"broken","code":"internal_error"}}`))
			return
		}
		foreign := r.Header.Get(orgHostForwardedHeader) != "" && !r.URL.Query().Has("model")
		fakeVideoList(w, r, c.list, foreign)
		return
	}
	id := strings.TrimSuffix(strings.TrimPrefix(r.URL.Path, "/v1/videos/"), "/content")
	if !c.have[id] {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":{"message":"remote 404","code":"not_found"}}`))
		return
	}
	if r.Method == http.MethodDelete {
		_, _ = w.Write([]byte(`{"id":"` + id + `","deleted":true}`))
		return
	}
	if strings.HasSuffix(r.URL.Path, "/content") {
		w.Header().Set("Content-Type", "video/mp4")
		_, _ = w.Write([]byte(c.content))
		return
	}
	_, _ = w.Write([]byte(`{"object":"video","id":"` + id + `","where":"` + c.name + `"}`))
}

// fakeVideoList answers a list as phoebe-videos does: ids ordered by id,
// after a cursor that must be one of ids unless foreign is set, cut to limit.
func fakeVideoList(w http.ResponseWriter, r *http.Request, ids []string, foreign bool) {
	q := r.URL.Query()
	lq, apiErr := videos.ParseListQuery(q, true)
	if apiErr != nil {
		videos.WriteAPIError(w, apiErr)
		return
	}
	sorted := append([]string(nil), ids...)
	sort.Strings(sorted)
	if !lq.Asc {
		sort.Sort(sort.Reverse(sort.StringSlice(sorted)))
	}
	if lq.After != "" && !foreign && !slices.Contains(ids, lq.After) {
		videos.WriteAPIError(w, videos.ErrAfterNotInList(true))
		return
	}
	var page []json.RawMessage
	for _, id := range sorted {
		if lq.After != "" && ((lq.Asc && id <= lq.After) || (!lq.Asc && id >= lq.After)) {
			continue
		}
		page = append(page, json.RawMessage(`{"object":"video","id":"`+id+`"}`))
	}
	hasMore := len(page) > lq.Limit
	if hasMore {
		page = page[:lq.Limit]
	}
	if page == nil {
		page = []json.RawMessage{}
	}
	body := map[string]any{"object": "list", "data": page, "has_more": hasMore}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(body)
}

func (c *remoteCluster) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.reqs)
}

// videoForwardSetup: local store, two other clusters each serving one of
// org-1's video endpoints, one local video endpoint and one of org-2.
func videoForwardSetup(t *testing.T, local *localVideoStore, a, b *remoteCluster) *Server {
	t.Helper()
	ts := httptest.NewServer(local)
	t.Cleanup(ts.Close)
	srvA := httptest.NewTLSServer(a)
	t.Cleanup(srvA.Close)
	srvB := httptest.NewTLSServer(b)
	t.Cleanup(srvB.Close)
	rowA := videoRow("wan-a", "res-a", "")
	rowA.ForwardURL, rowA.Cluster = srvA.URL, "spoke-a"
	rowB := videoRow("wan-b", "res-b", "")
	rowB.ForwardURL, rowB.Cluster = srvB.URL, "spoke-b"
	rowB2 := videoRow("wan-b2", "res-b2", "") // same cluster as wan-b: asked once
	rowB2.ForwardURL, rowB2.Cluster = srvB.URL, "spoke-b"
	chatA := dedicatedRow("org-1", "chat-a", "res-c", "")
	chatA.ForwardURL, chatA.Cluster = srvA.URL+"/chat", "spoke-a" // not a video endpoint: never asked
	localRow := videoRow("wan-local", "res-l", "pd-wan.ns.svc.cluster.local:8000")
	other := videoRow("their-wan", "res-9", "")
	other.OrgID, other.ForwardURL = "org-2", srvA.URL
	rows := []gateway.DedicatedEndpoint{rowA, rowB, rowB2, chatA, localRow, other}
	srv, err := newOrgHostTestServer(t, nil, &fakeTierResolver{dedicated: rows}, nil).WithVideos(ts.URL, "shared-token")
	if err != nil {
		t.Fatal(err)
	}
	// Both fake clusters use httptest's one test certificate.
	srv.orgHosts.forward.transport = srvA.Client().Transport
	return srv
}

func TestOrgHostVideoRetrievalForwardsToTheClusterThatHasIt(t *testing.T) {
	local := &localVideoStore{have: map[string]bool{"video_local": true}}
	a := &remoteCluster{name: "a", have: map[string]bool{}}
	b := &remoteCluster{name: "b", have: map[string]bool{"video_b": true}, content: "MP4BYTES"}
	srv := videoForwardSetup(t, local, a, b)

	rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos/video_b", ""))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"where":"b"`) {
		t.Fatalf("retrieve: %d %s", rr.Code, rr.Body)
	}
	if a.count() > 1 || b.count() != 1 {
		t.Fatalf("each other cluster asked at most once: a=%d b=%d", a.count(), b.count())
	}
	got := b.reqs[0]
	if got.Header.Get("Authorization") != "Bearer sk-test" || got.Header.Get(orgHostForwardedHeader) == "" {
		t.Fatalf("forward must carry the key and the forwarded marker: %v", got.Header)
	}
	for name := range got.Header {
		if strings.HasPrefix(name, "X-Saturn-") || strings.HasPrefix(name, "X-Phoebe-") {
			t.Fatalf("forward carried %s", name)
		}
	}
	rr = serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos/video_b/content", ""))
	if rr.Code != http.StatusOK || rr.Body.String() != "MP4BYTES" || rr.Header().Get("Content-Type") != "video/mp4" {
		t.Fatalf("content: %d %q %v", rr.Code, rr.Body, rr.Header())
	}
	// A local video is served locally; no other cluster is asked.
	before := a.count() + b.count()
	rr = serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos/video_local", ""))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"where":"local"`) || a.count()+b.count() != before {
		t.Fatalf("local: %d %s", rr.Code, rr.Body)
	}
}

func TestOrgHostVideoDeleteIsForwarded(t *testing.T) {
	local := &localVideoStore{have: map[string]bool{}}
	a := &remoteCluster{name: "a", have: map[string]bool{"video_a": true}}
	b := &remoteCluster{name: "b", have: map[string]bool{}}
	srv := videoForwardSetup(t, local, a, b)
	rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodDelete, "/v1/videos/video_a", ""))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"deleted":true`) {
		t.Fatalf("delete: %d %s", rr.Code, rr.Body)
	}
	if a.reqs[0].Method != http.MethodDelete {
		t.Fatalf("forwarded method %s", a.reqs[0].Method)
	}
}

func TestOrgHostVideoAllMissesGiveTheIdenticalLocal404(t *testing.T) {
	local := &localVideoStore{have: map[string]bool{}}
	a := &remoteCluster{name: "a", have: map[string]bool{}}
	b := &remoteCluster{name: "b", have: map[string]bool{}}
	srv := videoForwardSetup(t, local, a, b)
	rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos/video_nowhere", ""))
	if rr.Code != http.StatusNotFound || rr.Body.String() != localVideo404 {
		t.Fatalf("all misses must give this cluster's own 404: %d %q", rr.Code, rr.Body)
	}
	if a.count() != 1 || b.count() != 1 {
		t.Fatalf("each distinct cluster asked once: a=%d b=%d", a.count(), b.count())
	}
	// Exactly the same bytes as a cluster with no other cluster to ask.
	solo := &localVideoStore{have: map[string]bool{}}
	ts := httptest.NewServer(solo)
	defer ts.Close()
	alone, err := newOrgHostTestServer(t, nil, &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{videoRow("wan-local", "res-l", "pd:8000")}}, nil).WithVideos(ts.URL, "shared-token")
	if err != nil {
		t.Fatal(err)
	}
	rr2 := serveOrgHost(alone, orgHostVideoRequest(http.MethodGet, "/v1/videos/video_nowhere", ""))
	if rr2.Code != rr.Code || rr2.Body.String() != rr.Body.String() {
		t.Fatalf("bodies differ: %q vs %q", rr2.Body, rr.Body)
	}
}

func TestOrgHostVideoRetrievalIsNeverForwardedTwice(t *testing.T) {
	local := &localVideoStore{have: map[string]bool{}}
	a := &remoteCluster{name: "a", have: map[string]bool{"video_a": true}}
	b := &remoteCluster{name: "b", have: map[string]bool{}}
	srv := videoForwardSetup(t, local, a, b)
	req := orgHostVideoRequest(http.MethodGet, "/v1/videos/video_a", "")
	req.Header.Set(orgHostForwardedHeader, "1")
	rr := serveOrgHost(srv, req)
	if rr.Code != http.StatusNotFound || rr.Body.String() != localVideo404 {
		t.Fatalf("a forwarded miss is the local 404: %d %s", rr.Code, rr.Body)
	}
	if a.count()+b.count() != 0 {
		t.Fatalf("a forwarded request was forwarded again: a=%d b=%d", a.count(), b.count())
	}
}

func TestOrgHostVideoScopedKeyReachesOnlyItsEndpointsCluster(t *testing.T) {
	local := &localVideoStore{have: map[string]bool{}}
	a := &remoteCluster{name: "a", have: map[string]bool{"video_x": true}}
	b := &remoteCluster{name: "b", have: map[string]bool{"video_x": true}}
	srv := videoForwardSetup(t, local, a, b)
	rr := serveOrgHost(srv, scoped(orgHostVideoRequest(http.MethodGet, "/v1/videos/video_x", ""), "res-b"))
	if rr.Code != http.StatusOK || !strings.Contains(rr.Body.String(), `"where":"b"`) || a.count() != 0 {
		t.Fatalf("scoped to res-b: %d %s a=%d", rr.Code, rr.Body, a.count())
	}
	// A key scoped to a local endpoint asks no other cluster.
	rr = serveOrgHost(srv, scoped(orgHostVideoRequest(http.MethodGet, "/v1/videos/video_x", ""), "res-l"))
	if rr.Code != http.StatusNotFound || a.count() != 0 || b.count() != 1 {
		t.Fatalf("scoped to a local endpoint: %d a=%d b=%d", rr.Code, a.count(), b.count())
	}
}

// TestOrgHostVideoOfADeletedEndpointOnAnotherClusterIs404 pins the one gap in
// issue #13 decision 2 (stated in Contracts): the other clusters to ask are
// found from the org's registry rows, so once an endpoint served on another
// cluster is deleted, a key narrowed to it gets 404 for its videos there, and
// no other cluster is asked. (An org-wide key still finds them while another
// of the org's video endpoints runs on that cluster; with none left, it gets
// 404 too.)
func TestOrgHostVideoOfADeletedEndpointOnAnotherClusterIs404(t *testing.T) {
	local := &localVideoStore{have: map[string]bool{}}
	a := &remoteCluster{name: "a", have: map[string]bool{"video_gone": true}}
	b := &remoteCluster{name: "b", have: map[string]bool{"video_gone": true}}
	srv := videoForwardSetup(t, local, a, b)
	// "res-deleted" has no row: it ran on another cluster and was deleted.
	rr := serveOrgHost(srv, scoped(orgHostVideoRequest(http.MethodGet, "/v1/videos/video_gone", ""), "res-deleted"))
	if rr.Code != http.StatusNotFound || a.count()+b.count() != 0 {
		t.Fatalf("scoped to a deleted remote endpoint: %d %s a=%d b=%d", rr.Code, rr.Body, a.count(), b.count())
	}
}
