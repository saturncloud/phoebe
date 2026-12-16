package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"sort"
	"sync"

	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/identity"
	"github.com/saturncloud/phoebe/internal/videos"
)

// THE ORG-WIDE VIDEO LIST ACROSS CLUSTERS (issue #13, video generation on
// remote clusters; Hugo 2026-12-14). Each cluster that runs phoebe-videos
// keeps its own jobs in its own Postgres, so GET /v1/videos on the org host
// is answered like this:
//
//   - model= naming an endpoint served on another cluster: the list is
//     forwarded to that cluster's org host and its answer passed through.
//     All of one endpoint's videos are on the cluster that serves it.
//   - model= naming an endpoint served here, or nothing the caller may see:
//     this cluster's phoebe-videos answers (an empty page for the latter).
//   - no model=: the list is sent, with the same after, limit and order, to
//     every other cluster that may hold the org's videos
//     (videoClusterTargets), and to this cluster's phoebe-videos when there is
//     one. The answers are merged by id, cut to limit, and has_more, first_id
//     and last_id are set from the merged page. If any cluster fails, the
//     whole list is a 502: a page that is silently incomplete would make a
//     script stop paging early.
//
// Ids are ULIDs (time first), and every cluster orders and pages by id
// (migration 0017_video_jobs), so an id held by one cluster is a valid
// position on every other. A cluster accepts such a foreign after only on a
// request another cluster forwarded to it (the forward marker), or for its
// own part of a list it merges itself; the cluster the caller reached
// checks first that after is one of the caller's videos on some cluster, and
// otherwise answers the same 400 as a single cluster does.
//
// A forwarded list is answered from this cluster's store alone and never
// forwarded again. A cluster without phoebe-videos answers it with an empty
// page.

// maxVideoListCapture bounds one cluster's answer to a merged list: at most
// 100 video objects (limit), each a few kilobytes at most.
const maxVideoListCapture = 4 << 20

// serveOrgHostVideoList answers GET /v1/videos on the org host. h is the
// org-host handoff with the scope of an endpoint-scoped key already set.
func (s *Server) serveOrgHostVideoList(w http.ResponseWriter, r *http.Request, id identity.Identity, requestID, scope string, h videos.Handoff, alreadyForwarded bool) {
	q := r.URL.Query()
	models := q["model"]
	if len(models) > 1 {
		writeClientError(w, requestID, http.StatusBadRequest, orgHostVideoModelTwice)
		return
	}
	lq, apiErr := videos.ParseListQuery(q, true)
	if apiErr != nil {
		w.Header().Set(requestIDHeader, requestID)
		videos.WriteAPIError(w, apiErr)
		return
	}
	if len(models) == 1 {
		// The filter reveals nothing: a name no dedicated endpoint of the
		// org has, and another endpoint's name for an endpoint-scoped key,
		// both list nothing, exactly like an endpoint with no videos.
		ep, err := s.orgHosts.resolver.ResolveDedicated(r.Context(), id.OrgID, models[0])
		switch {
		case errors.Is(err, gateway.ErrNotFound) || (err == nil && (ep.OrgID != id.OrgID || ep.ResourceID == "")):
			h.ResourceID, h.NoMatch = "", true
		case err != nil:
			s.log.Error.Printf("videos: org-host list filter request_id=%s org_id=%s: %v", requestID, id.OrgID, err)
			writeClientError(w, requestID, http.StatusServiceUnavailable, orgHostUnavailable)
			return
		case scope != "" && ep.ResourceID != scope:
			h.ResourceID, h.NoMatch = "", true
		case ep.Forwards():
			// Every video of the endpoint is on the cluster that serves it.
			// The forwarded list carries model=, so that cluster checks the
			// after as a single cluster does. A list that was already
			// forwarded here is refused with 508 (forwardOrgHost).
			s.forwardOrgHost(w, r, id, ep, alreadyForwarded)
			return
		default:
			h.ResourceID = ep.ResourceID
		}
		s.videoListLocal(w, r, requestID, h)
		return
	}
	if alreadyForwarded {
		// One part of a list another cluster merges: this cluster's
		// videos only, from any position (see the file comment).
		h.ForeignCursor = true
		s.videoListLocal(w, r, requestID, h)
		return
	}
	targets, err := s.videoClusterTargets(r, id, scope)
	if err != nil {
		// Without the other clusters the list could be incomplete.
		s.log.Error.Printf("videos: org-host list targets request_id=%s org_id=%s: %v", requestID, id.OrgID, err)
		writeClientError(w, requestID, http.StatusServiceUnavailable, orgHostUnavailable)
		return
	}
	if len(targets) == 0 {
		s.videoListLocal(w, r, requestID, h)
		return
	}
	s.videoListMerged(w, r, id, requestID, h, lq, targets)
}

// videoListLocal answers a list from this cluster's phoebe-videos, or with an
// empty page when video generation is off here (no video of the org can be
// stored on this cluster then).
func (s *Server) videoListLocal(w http.ResponseWriter, r *http.Request, requestID string, h videos.Handoff) {
	if s.videos == nil {
		writeVideoListPage(w, requestID, nil, false)
		return
	}
	s.handOffVideo(w, r, requestID, h)
}

// videoListAnswer is one cluster's part of a merged list.
type videoListAnswer struct {
	where   string
	status  int
	failed  string // why the answer cannot be merged; "" when it can
	data    []json.RawMessage
	ids     []string
	hasMore bool
}

// videoListMerged sends the list to this cluster's phoebe-videos (if any) and
// to every target, and merges the answers (see the file comment).
func (s *Server) videoListMerged(w http.ResponseWriter, r *http.Request, id identity.Identity, requestID string, h videos.Handoff, lq videos.ListQuery, targets []gateway.DedicatedEndpoint) {
	// handOffVideo removes the caller's credential from the request it is
	// given and every forward needs it, so each part gets its own copy.
	if lq.After != "" {
		held, err := s.videoHeldSomewhere(r, id, requestID, h, targets, lq.After)
		if err != nil {
			s.log.Error.Printf("videos: org-host list request_id=%s org_id=%s: checking after: %v", requestID, id.OrgID, err)
			writeClientError(w, requestID, http.StatusBadGateway, orgHostForwardFailed)
			return
		}
		if !held {
			w.Header().Set(requestIDHeader, requestID)
			videos.WriteAPIError(w, videos.ErrAfterNotInList(true))
			return
		}
	}
	h.ForeignCursor = true
	parts := len(targets)
	if s.videos != nil {
		parts++
	}
	answers := make([]videoListAnswer, parts)
	var wg sync.WaitGroup
	for i, ep := range targets {
		wg.Add(1)
		go func(i int, ep gateway.DedicatedEndpoint) {
			defer wg.Done()
			// httputil.ReverseProxy panics with http.ErrAbortHandler when
			// the upstream body breaks off, and net/http recovers panics
			// only in its own handler goroutines: unrecovered here, it
			// would end the process. The part fails and the list is a 502.
			defer func() {
				if rec := recover(); rec != nil {
					answers[i] = videoListAnswer{where: "cluster " + ep.Cluster, failed: fmt.Sprintf("panic: %v", rec)}
				}
			}()
			c := newBodyCapture(maxVideoListCapture)
			s.forwardOrgHost(c, videoSubRequest(r, r.URL.Path, r.URL.RawQuery), id, ep, false)
			answers[i] = c.listAnswer("cluster " + ep.Cluster)
		}(i, ep)
	}
	if s.videos != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { // as for the targets above
				if rec := recover(); rec != nil {
					answers[parts-1] = videoListAnswer{where: "this cluster", failed: fmt.Sprintf("panic: %v", rec)}
				}
			}()
			c := newBodyCapture(maxVideoListCapture)
			s.handOffVideo(c, videoSubRequest(r, r.URL.Path, r.URL.RawQuery), requestID, h)
			answers[parts-1] = c.listAnswer("this cluster")
		}()
	}
	wg.Wait()

	type item struct {
		id   string
		data json.RawMessage
	}
	var all []item
	seen := map[string]bool{}
	hasMore := false
	for _, a := range answers {
		if a.failed != "" {
			s.log.Error.Printf("videos: org-host list request_id=%s org_id=%s: %s answered status %d: %s; the whole list fails",
				requestID, id.OrgID, a.where, a.status, a.failed)
			writeClientError(w, requestID, http.StatusBadGateway, orgHostForwardFailed)
			return
		}
		hasMore = hasMore || a.hasMore
		for i, vid := range a.ids {
			if seen[vid] {
				continue
			}
			seen[vid] = true
			all = append(all, item{vid, a.data[i]})
		}
	}
	sort.Slice(all, func(i, j int) bool {
		if lq.Asc {
			return all[i].id < all[j].id
		}
		return all[i].id > all[j].id
	})
	if len(all) > lq.Limit {
		all, hasMore = all[:lq.Limit], true
	}
	page := make([]json.RawMessage, len(all))
	ids := make([]string, len(all))
	for i, it := range all {
		page[i], ids[i] = it.data, it.id
	}
	writeVideoListPage(w, requestID, page, hasMore, ids...)
}

// videoHeldSomewhere reports whether after is one of the caller's videos on
// this cluster or on one of targets: a GET of that one video answers 200.
// The serving cluster applies the caller's org and endpoint scope as for any
// read. Any answer other than 200 or 404 is an error.
func (s *Server) videoHeldSomewhere(r *http.Request, id identity.Identity, requestID string, h videos.Handoff, targets []gateway.DedicatedEndpoint, after string) (bool, error) {
	path := "/v1/videos/" + after
	check := func(c *bodyCapture, where string) (bool, error) {
		switch c.status {
		case http.StatusOK:
			return true, nil
		case http.StatusNotFound:
			return false, nil
		default:
			return false, errors.New(where + " answered status " + http.StatusText(c.status))
		}
	}
	if s.videos != nil {
		c := newBodyCapture(maxVideoBodyCapture)
		s.handOffVideo(c, videoSubRequest(r, path, ""), requestID, h)
		if held, err := check(c, "this cluster"); held || err != nil {
			return held, err
		}
	}
	for _, ep := range targets {
		c := newBodyCapture(maxVideoBodyCapture)
		s.forwardOrgHost(c, videoSubRequest(r, path, ""), id, ep, false)
		if held, err := check(c, "cluster "+ep.Cluster); held || err != nil {
			return held, err
		}
	}
	return false, nil
}

// videoSubRequest is a GET copy of r for one part of a merged list, with its
// own headers (so the caller's credential survives handOffVideo on another
// part) and no body.
func videoSubRequest(r *http.Request, path, rawQuery string) *http.Request {
	sub := r.Clone(r.Context())
	sub.Method = http.MethodGet
	sub.URL.Path, sub.URL.RawPath, sub.URL.RawQuery = path, "", rawQuery
	sub.RequestURI = ""
	sub.Body, sub.ContentLength = http.NoBody, 0
	return sub
}

// writeVideoListPage writes an OpenAI list page.
func writeVideoListPage(w http.ResponseWriter, requestID string, data []json.RawMessage, hasMore bool, ids ...string) {
	if data == nil {
		data = []json.RawMessage{}
	}
	body := map[string]any{"object": "list", "data": data, "has_more": hasMore, "first_id": nil, "last_id": nil}
	if len(ids) > 0 {
		body["first_id"], body["last_id"] = ids[0], ids[len(ids)-1]
	}
	w.Header().Set(requestIDHeader, requestID)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_ = json.NewEncoder(w).Encode(body)
}

// bodyCapture holds a whole answer (status, headers and up to limit bytes of
// body) so it can be checked before anything reaches the caller.
type bodyCapture struct {
	header   http.Header
	status   int
	body     bytes.Buffer
	limit    int
	overflow bool
}

func newBodyCapture(limit int) *bodyCapture {
	return &bodyCapture{header: http.Header{}, limit: limit}
}

func (c *bodyCapture) Header() http.Header { return c.header }

func (c *bodyCapture) WriteHeader(status int) {
	if c.status == 0 {
		c.status = status
	}
}

func (c *bodyCapture) Write(b []byte) (int, error) {
	if c.status == 0 {
		c.status = http.StatusOK
	}
	if room := c.limit - c.body.Len(); len(b) > room {
		c.body.Write(b[:max(room, 0)])
		c.overflow = true
		return len(b), nil
	}
	return c.body.Write(b)
}

// Flush is a no-op: nothing is sent until the whole answer is checked.
func (c *bodyCapture) Flush() {}

// listAnswer checks a captured list answer and reads its ids.
func (c *bodyCapture) listAnswer(where string) videoListAnswer {
	a := videoListAnswer{where: where, status: c.status}
	switch {
	case c.status != http.StatusOK:
		a.failed = "not a list"
		return a
	case c.overflow:
		a.failed = "answer larger than the merge bound"
		return a
	}
	var page struct {
		Object  string            `json:"object"`
		Data    []json.RawMessage `json:"data"`
		HasMore bool              `json:"has_more"`
	}
	if err := json.Unmarshal(c.body.Bytes(), &page); err != nil || page.Object != "list" {
		a.failed = "not a list"
		return a
	}
	for _, raw := range page.Data {
		var obj struct {
			ID string `json:"id"`
		}
		if err := json.Unmarshal(raw, &obj); err != nil || !videos.ValidID(obj.ID) {
			a.failed = "an item without a valid video id"
			return a
		}
		a.ids = append(a.ids, obj.ID)
	}
	a.data, a.hasMore = page.Data, page.HasMore
	return a
}
