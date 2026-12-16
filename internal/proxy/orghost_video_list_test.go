package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/saturncloud/phoebe/internal/config"
	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/logging"
	"github.com/saturncloud/phoebe/internal/videos"
)

// testVideoIDs returns n video ids created one millisecond apart, oldest
// first.
func testVideoIDs(t *testing.T, n int) []string {
	t.Helper()
	base := time.Date(2026, 12, 15, 0, 0, 0, 0, time.UTC)
	ids := make([]string, n)
	for i := range ids {
		id, err := videos.NewID(base.Add(time.Duration(i) * time.Millisecond))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = id
	}
	return ids
}

type testListPage struct {
	Object  string `json:"object"`
	Data    []struct{ ID string }
	HasMore bool    `json:"has_more"`
	FirstID *string `json:"first_id"`
	LastID  *string `json:"last_id"`
}

func decodeListPage(t *testing.T, rr *httptest.ResponseRecorder) testListPage {
	t.Helper()
	if rr.Code != http.StatusOK {
		t.Fatalf("list: %d %s", rr.Code, rr.Body)
	}
	var p testListPage
	if err := json.Unmarshal(rr.Body.Bytes(), &p); err != nil || p.Object != "list" {
		t.Fatalf("list body %s: %v", rr.Body, err)
	}
	return p
}

// walkList pages through the org host's list and returns every id.
func walkList(t *testing.T, srv *Server, limit int, order string) []string {
	t.Helper()
	var ids []string
	after := ""
	for pages := 0; ; pages++ {
		target := fmt.Sprintf("/v1/videos?limit=%d&order=%s", limit, order)
		if after != "" {
			target += "&after=" + after
		}
		p := decodeListPage(t, serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, target, "")))
		for _, d := range p.Data {
			ids = append(ids, d.ID)
		}
		if len(p.Data) > 0 && (*p.FirstID != p.Data[0].ID || *p.LastID != p.Data[len(p.Data)-1].ID) {
			t.Fatalf("first_id/last_id %v %v do not match the page", *p.FirstID, *p.LastID)
		}
		if !p.HasMore {
			return ids
		}
		if p.LastID == nil || pages > 100 {
			t.Fatalf("has_more without last_id, or no end")
		}
		after = *p.LastID
	}
}

func forwardedLists(c *remoteCluster) []*http.Request {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*http.Request
	for _, r := range c.reqs {
		if r.URL.Path == "/v1/videos" {
			out = append(out, r)
		}
	}
	return out
}

// TestOrgHostVideoListWithModelForwardsToTheServingCluster: a list filtered
// to an endpoint served on another cluster is forwarded to that cluster
// alone, with the key, the forward marker and the query, and its answer is
// passed through. This is the playground's list relay, which always sends
// model=.
func TestOrgHostVideoListWithModelForwardsToTheServingCluster(t *testing.T) {
	ids := testVideoIDs(t, 3)
	local := &localVideoStore{have: map[string]bool{}, list: []string{ids[0]}}
	a := &remoteCluster{name: "a", have: map[string]bool{}, list: []string{ids[1]}}
	b := &remoteCluster{name: "b", have: map[string]bool{}, list: []string{ids[2]}}
	srv := videoForwardSetup(t, local, a, b)

	rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos?model=wan-b&limit=5", ""))
	p := decodeListPage(t, rr)
	if len(p.Data) != 1 || p.Data[0].ID != ids[2] {
		t.Fatalf("model=wan-b: %s", rr.Body)
	}
	if a.count() != 0 || b.count() != 1 || local.hitCount() != 0 {
		t.Fatalf("only the serving cluster is asked: a=%d b=%d local=%d", a.count(), b.count(), local.hitCount())
	}
	got := b.reqs[0]
	if got.URL.RawQuery != "model=wan-b&limit=5" || got.Header.Get(orgHostForwardedHeader) == "" ||
		got.Header.Get("Authorization") != "Bearer sk-test" {
		t.Fatalf("forwarded list: %s %v", got.URL, got.Header)
	}
	// A model of this cluster is answered here, strictly, with no forward.
	rr = serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos?model=wan-local", ""))
	if p := decodeListPage(t, rr); len(p.Data) != 1 || p.Data[0].ID != ids[0] || a.count()+b.count() != 1 {
		t.Fatalf("model=wan-local: %s a=%d b=%d", rr.Body, a.count(), b.count())
	}
	if h := local.lastList(); h.ResourceID != "res-l" || h.ForeignCursor {
		t.Fatalf("local filtered list handoff %+v", h)
	}
	// A key narrowed to another endpoint lists nothing, and nothing is forwarded.
	rr = serveOrgHost(srv, scoped(orgHostVideoRequest(http.MethodGet, "/v1/videos?model=wan-b", ""), "res-a"))
	if p := decodeListPage(t, rr); len(p.Data) != 0 || b.count() != 1 {
		t.Fatalf("scoped to res-a, model=wan-b: %s b=%d", rr.Body, b.count())
	}
	// A forwarded list with model= naming a forwarding copy is never
	// forwarded again.
	req := orgHostVideoRequest(http.MethodGet, "/v1/videos?model=wan-b", "")
	req.Header.Set(orgHostForwardedHeader, "1")
	if rr := serveOrgHost(srv, req); rr.Code != http.StatusLoopDetected || b.count() != 1 {
		t.Fatalf("forwarded twice: %d b=%d", rr.Code, b.count())
	}
}

// TestOrgHostVideoListMergesAndPagesAcrossTwoClusters: with no model=, the
// list is the org's videos on this cluster and on both other clusters,
// merged by id and paged with cursors that come from any cluster, in both
// orders and at every page size, with no video skipped or repeated.
func TestOrgHostVideoListMergesAndPagesAcrossTwoClusters(t *testing.T) {
	ids := testVideoIDs(t, 10)
	local := &localVideoStore{have: map[string]bool{}, list: []string{ids[0], ids[4], ids[9]}}
	a := &remoteCluster{name: "a", have: map[string]bool{}, list: []string{ids[1], ids[2], ids[7]}}
	b := &remoteCluster{name: "b", have: map[string]bool{}, list: []string{ids[3], ids[5], ids[6], ids[8]}}
	for _, c := range []*remoteCluster{a, b} {
		for _, id := range c.list {
			c.have[id] = true
		}
	}
	for _, id := range local.list {
		local.have[id] = true
	}
	srv := videoForwardSetup(t, local, a, b)
	desc := slices.Clone(ids)
	sort.Sort(sort.Reverse(sort.StringSlice(desc)))
	for _, limit := range []int{1, 2, 3, 4, 20} {
		if got := walkList(t, srv, limit, "desc"); !slices.Equal(got, desc) {
			t.Fatalf("desc limit %d: %v\nwant %v", limit, got, desc)
		}
		if got := walkList(t, srv, limit, "asc"); !slices.Equal(got, ids) {
			t.Fatalf("asc limit %d: %v\nwant %v", limit, got, ids)
		}
	}
	// Every forwarded part carries the marker and the caller's query, and
	// never a model; this cluster's part may start from a foreign cursor.
	for _, c := range []*remoteCluster{a, b} {
		for _, r := range forwardedLists(c) {
			if r.Header.Get(orgHostForwardedHeader) == "" || r.URL.Query().Has("model") ||
				r.Header.Get("Authorization") != "Bearer sk-test" {
				t.Fatalf("forwarded part to %s: %s %v", c.name, r.URL, r.Header)
			}
		}
	}
	for _, h := range local.listHandoffs() {
		if !h.OrgHost || !h.ForeignCursor || h.ResourceID != "" || h.OrgID != "org-1" {
			t.Fatalf("local part handoff %+v", h)
		}
	}
	// The default page.
	p := decodeListPage(t, serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos", "")))
	if len(p.Data) != 10 || p.HasMore || *p.FirstID != ids[9] || *p.LastID != ids[0] {
		t.Fatalf("default page: %+v", p)
	}
}

// TestOrgHostVideoListOnAnEntryWithoutPhoebeVideosAnswersFromTheOtherClusters:
// a cluster that runs no phoebe-videos (the hub when video runs only on
// remote clusters) answers the list from the other clusters alone.
func TestOrgHostVideoListOnAnEntryWithoutPhoebeVideosAnswersFromTheOtherClusters(t *testing.T) {
	ids := testVideoIDs(t, 4)
	a := &remoteCluster{name: "a", have: map[string]bool{ids[0]: true, ids[3]: true}, list: []string{ids[0], ids[3]}}
	b := &remoteCluster{name: "b", have: map[string]bool{ids[1]: true, ids[2]: true}, list: []string{ids[1], ids[2]}}
	srv := videoForwardSetup(t, &localVideoStore{}, a, b)
	srv.videos = nil
	want := []string{ids[3], ids[2], ids[1], ids[0]}
	if got := walkList(t, srv, 3, "desc"); !slices.Equal(got, want) {
		t.Fatalf("list without phoebe-videos: %v want %v", got, want)
	}
	// A forwarded part on a cluster without phoebe-videos is an empty page.
	req := orgHostVideoRequest(http.MethodGet, "/v1/videos", "")
	req.Header.Set(orgHostForwardedHeader, "1")
	before := a.count() + b.count()
	if p := decodeListPage(t, serveOrgHost(srv, req)); len(p.Data) != 0 || p.HasMore || a.count()+b.count() != before {
		t.Fatalf("forwarded part without phoebe-videos: %+v", p)
	}
}

// TestOrgHostVideoListForeignCursor: an after held by another cluster is
// accepted at the entry (it is one of the caller's videos), and every part
// pages from it. An after that no cluster holds for this caller is the same
// 400 a single cluster gives. A forwarded list (the marker) is answered from
// this cluster alone from any position; a forwarded list with model= keeps
// the strict check.
func TestOrgHostVideoListForeignCursor(t *testing.T) {
	ids := testVideoIDs(t, 6)
	local := &localVideoStore{have: map[string]bool{ids[0]: true}, list: []string{ids[0], ids[5]}}
	a := &remoteCluster{name: "a", have: map[string]bool{ids[2]: true}, list: []string{ids[2], ids[4]}}
	b := &remoteCluster{name: "b", have: map[string]bool{ids[1]: true}, list: []string{ids[1], ids[3]}}
	srv := videoForwardSetup(t, local, a, b)

	rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos?after="+ids[2], ""))
	p := decodeListPage(t, rr)
	if len(p.Data) != 2 || p.Data[0].ID != ids[1] || p.Data[1].ID != ids[0] {
		t.Fatalf("after a video of cluster a: %s", rr.Body)
	}
	// Not one of the caller's videos anywhere: 400, the same body as one
	// cluster's phoebe-videos gives.
	unknown := testVideoIDs(t, 7)[6]
	before := len(forwardedLists(a)) + len(forwardedLists(b))
	rr = serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos?after="+unknown, ""))
	single := httptest.NewRecorder()
	videos.WriteAPIError(single, videos.ErrAfterNotInList(true))
	if rr.Code != http.StatusBadRequest || rr.Body.String() != single.Body.String() {
		t.Fatalf("unknown after: %d %s", rr.Code, rr.Body)
	}
	if len(forwardedLists(a))+len(forwardedLists(b)) != before {
		t.Fatal("an unknown after still sent the list to other clusters")
	}
	// A forwarded list: this cluster only, from a position it does not hold.
	req := orgHostVideoRequest(http.MethodGet, "/v1/videos?after="+ids[3], "")
	req.Header.Set(orgHostForwardedHeader, "1")
	before = a.count() + b.count()
	p = decodeListPage(t, serveOrgHost(srv, req))
	if len(p.Data) != 1 || p.Data[0].ID != ids[0] || a.count()+b.count() != before {
		t.Fatalf("forwarded list after a foreign id: %+v", p)
	}
	if h := local.lastList(); !h.ForeignCursor {
		t.Fatalf("forwarded part handoff %+v", h)
	}
	// A forwarded list with model= names one endpoint, whose videos are all
	// here: the cursor must be one of them.
	req = orgHostVideoRequest(http.MethodGet, "/v1/videos?model=wan-local&after="+ids[3], "")
	req.Header.Set(orgHostForwardedHeader, "1")
	if rr := serveOrgHost(srv, req); rr.Code != http.StatusBadRequest {
		t.Fatalf("forwarded model= list with a foreign after: %d %s", rr.Code, rr.Body)
	}
	if h := local.lastList(); h.ForeignCursor || h.ResourceID != "res-l" {
		t.Fatalf("forwarded model= list handoff %+v", h)
	}
}

// TestOrgHostVideoListFailsWholeWhenOneClusterFails: if any cluster's part
// fails (an error status, a body that is not a list, or no answer), the whole
// list is a 502 and no partial page is sent.
func TestOrgHostVideoListFailsWholeWhenOneClusterFails(t *testing.T) {
	ids := testVideoIDs(t, 3)
	for _, status := range []int{http.StatusInternalServerError, http.StatusNotFound, http.StatusOK} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			local := &localVideoStore{have: map[string]bool{}, list: []string{ids[0]}}
			a := &remoteCluster{name: "a", have: map[string]bool{}, list: []string{ids[1]}}
			b := &remoteCluster{name: "b", have: map[string]bool{}, list: []string{ids[2]}, listStatus: status}
			srv := videoForwardSetup(t, local, a, b)
			rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos", ""))
			if rr.Code != http.StatusBadGateway || strings.Contains(rr.Body.String(), `"object":"list"`) {
				t.Fatalf("one cluster failing (%d): %d %s", status, rr.Code, rr.Body)
			}
		})
	}
	t.Run("unreachable", func(t *testing.T) {
		local := &localVideoStore{have: map[string]bool{}, list: []string{ids[0]}}
		a := &remoteCluster{name: "a", have: map[string]bool{}, list: []string{ids[1]}}
		b := &remoteCluster{name: "b", have: map[string]bool{}, list: []string{ids[2]}}
		srv := videoForwardSetup(t, local, a, b)
		gone := httptest.NewTLSServer(http.NotFoundHandler())
		gone.Close()
		rows, _ := srv.orgHosts.resolver.ListDedicated(context.Background(), "org-1")
		for i := range rows {
			if rows[i].Name == "wan-a" {
				rows[i].ForwardURL = gone.URL
			}
		}
		srv.orgHosts.resolver = &fakeTierResolver{dedicated: rows}
		rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos", ""))
		if rr.Code != http.StatusBadGateway || strings.Contains(rr.Body.String(), `"object":"list"`) {
			t.Fatalf("one cluster unreachable: %d %s", rr.Code, rr.Body)
		}
	})
	t.Run("after check", func(t *testing.T) {
		local := &localVideoStore{have: map[string]bool{}, list: []string{ids[0]}}
		a := &remoteCluster{name: "a", have: map[string]bool{}, list: []string{ids[1]}}
		srvB := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.WriteHeader(http.StatusInternalServerError)
		}))
		defer srvB.Close()
		srv := videoForwardSetup(t, local, a, &remoteCluster{name: "b"})
		rows, _ := srv.orgHosts.resolver.ListDedicated(context.Background(), "org-1")
		for i := range rows {
			if rows[i].Cluster == "spoke-b" {
				rows[i].ForwardURL = srvB.URL
			}
		}
		srv.orgHosts.resolver = &fakeTierResolver{dedicated: rows}
		rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos?after="+ids[2], ""))
		if rr.Code != http.StatusBadGateway {
			t.Fatalf("a cluster failing the after check: %d %s", rr.Code, rr.Body)
		}
	})
}

// TestOrgHostVideoContentForwardedFromAnEntryWithoutPhoebeVideosOutlivesMaxStreamDuration:
// a download forwarded from a cluster that runs no phoebe-videos (so
// handOffVideo never exempted it) is exempt from protection.maxStreamDuration
// too, and arrives whole. Other forwarded reads keep the bound.
func TestOrgHostVideoContentForwardedFromAnEntryWithoutPhoebeVideosOutlivesMaxStreamDuration(t *testing.T) {
	const limit = 100 * time.Millisecond
	slow, want := slowVideosBackend(t, 5, limit)
	remote := httptest.NewTLSServer(slow.Config.Handler)
	t.Cleanup(remote.Close)
	row := videoRow("wan-remote", "res-r", "")
	row.ForwardURL, row.Cluster = remote.URL, "spoke-r"
	res := &fakeTierResolver{dedicated: []gateway.DedicatedEndpoint{row}}
	srv := New(&config.Settings{Protection: config.ProtectionSettings{MaxStreamDuration: limit}}, logging.New(logging.ERROR), &recordingEmitter{}).
		WithGateway(res, "tf-shared", 8000).
		WithOrgHosts(res, testSharedBaseURL)
	srv.orgHosts.forward.transport = remote.Client().Transport
	if srv.videos != nil {
		t.Fatal("the entry must run no phoebe-videos")
	}
	start := time.Now()
	rr := serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos/"+testVideoID+"/content", ""))
	if rr.Code != http.StatusOK || rr.Body.Len() != len(want) {
		t.Fatalf("forwarded download: %d, %d of %d bytes", rr.Code, rr.Body.Len(), len(want))
	}
	if elapsed := time.Since(start); elapsed < 3*limit {
		t.Fatalf("download took %v; the test needs it to outlive the %v limit", elapsed, limit)
	}
	start = time.Now()
	rr = serveOrgHost(srv, orgHostVideoRequest(http.MethodGet, "/v1/videos/"+testVideoID, ""))
	if rr.Code == http.StatusOK && time.Since(start) >= 3*limit {
		t.Fatalf("a forwarded read outlived maxStreamDuration: %d after %v", rr.Code, time.Since(start))
	}
}

// truncatedListServer answers every request with a 200 that promises more
// body than it sends, then drops the connection, so the reverse proxy's copy
// of the body fails.
func truncatedListServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		conn, buf, err := w.(http.Hijacker).Hijack()
		if err != nil {
			t.Error(err)
			return
		}
		defer conn.Close()
		_, _ = buf.WriteString("HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 1000\r\n\r\n{\"object\":\"list\",\"data\":[")
		_ = buf.Flush()
	}))
	t.Cleanup(srv.Close)
	return srv
}

// TestOrgHostVideoListPartWhoseBodyBreaksOffIsA502NotACrash: when a part's
// upstream drops the connection mid-body, httputil.ReverseProxy panics with
// http.ErrAbortHandler inside the merged list's goroutine (the request
// context carries http.ServerContextKey, as on a real server). The panic is
// recovered there and the whole list is a 502, for a remote cluster's part
// and for this cluster's phoebe-videos part alike; the process survives.
func TestOrgHostVideoListPartWhoseBodyBreaksOffIsA502NotACrash(t *testing.T) {
	ids := testVideoIDs(t, 3)
	for _, broken := range []string{"remote cluster", "this cluster"} {
		t.Run(broken, func(t *testing.T) {
			local := &localVideoStore{have: map[string]bool{}, list: []string{ids[0]}}
			a := &remoteCluster{name: "a", have: map[string]bool{}, list: []string{ids[1]}}
			b := &remoteCluster{name: "b", have: map[string]bool{}, list: []string{ids[2]}}
			srv := videoForwardSetup(t, local, a, b)
			bad := truncatedListServer(t)
			if broken == "remote cluster" {
				rows, _ := srv.orgHosts.resolver.ListDedicated(context.Background(), "org-1")
				for i := range rows {
					if rows[i].Cluster == "spoke-b" {
						rows[i].ForwardURL = bad.URL
					}
				}
				srv.orgHosts.resolver = &fakeTierResolver{dedicated: rows}
			} else {
				plain := httptest.NewServer(bad.Config.Handler)
				t.Cleanup(plain.Close)
				var err error
				if srv, err = srv.WithVideos(plain.URL, "shared-token"); err != nil {
					t.Fatal(err)
				}
			}
			// Serve through a real http.Server so the request context carries
			// http.ServerContextKey, which makes ReverseProxy panic on a copy
			// error.
			front := httptest.NewServer(srv.Handler())
			t.Cleanup(front.Close)
			req := orgHostVideoRequest(http.MethodGet, "/v1/videos", "")
			out, err := http.NewRequestWithContext(context.Background(), http.MethodGet, front.URL+"/v1/videos", nil)
			if err != nil {
				t.Fatal(err)
			}
			out.Header = req.Header.Clone()
			out.Host = req.Host
			resp, err := front.Client().Do(out)
			if err != nil {
				t.Fatalf("list with a broken part: %v", err)
			}
			defer resp.Body.Close()
			body, _ := io.ReadAll(resp.Body)
			if resp.StatusCode != http.StatusBadGateway || strings.Contains(string(body), `"object":"list"`) {
				t.Fatalf("list with a broken part (%s): %d %s", broken, resp.StatusCode, body)
			}
		})
	}
}
