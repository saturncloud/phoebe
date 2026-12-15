package proxy

import (
	"bytes"
	"net/http"
	"sort"
	"strings"

	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/identity"
)

// RETRIEVING A VIDEO MADE ON ANOTHER CLUSTER (issue #71, tenant-domains design
// section 6: "A retrieval for a video made on another cluster is forwarded to
// that cluster's org host, as in section 5"; battery round 3, R3-1).
//
// A create for a video endpoint served elsewhere is forwarded, so its job is
// stored by that cluster's phoebe-videos. Read, download and delete of one
// video by id therefore first ask this cluster's phoebe-videos (under the
// host's org, as always); when it has no such video they are forwarded, with
// forwardOrgHost, to the org host of each other cluster that serves one of
// this org's video endpoints, and the first answer that is not a 404 is
// returned. When every cluster answers 404 the caller gets this cluster's own
// 404, byte for byte, so the answer does not depend on where a video might
// be. The serving cluster checks the key and the org again, so another org's
// id is a 404 there too. A request that was already forwarded here is never
// forwarded again. An endpoint-scoped key reaches only its own endpoint's
// cluster. The list is answered across clusters too (orghost_video_list.go).
//
// The other clusters are found from this org's live endpoint rows and its
// video-clusters entry (videoClusterTargets), so a video whose endpoint was
// deleted is still found on the cluster that holds it, until its files
// expire.

// maxVideoBodyCapture bounds how much of a 404 answer is kept to replay it.
const maxVideoBodyCapture = 64 << 10

// missCapture lets a 404 answer be held back while other clusters are asked.
// Any other status is passed through to the real writer as it arrives
// (headers, body and flushes), so a download still streams.
type missCapture struct {
	w         http.ResponseWriter
	header    http.Header
	status    int
	passed    bool
	body      bytes.Buffer
	truncated bool
}

func newMissCapture(w http.ResponseWriter) *missCapture {
	return &missCapture{w: w, header: http.Header{}}
}

func (c *missCapture) Header() http.Header {
	if c.passed {
		return c.w.Header()
	}
	return c.header
}

func (c *missCapture) WriteHeader(status int) {
	if c.status != 0 {
		return
	}
	c.status = status
	if status == http.StatusNotFound {
		return
	}
	c.passed = true
	dst := c.w.Header()
	for k, v := range c.header {
		dst[k] = v
	}
	c.w.WriteHeader(status)
}

func (c *missCapture) Write(b []byte) (int, error) {
	if c.status == 0 {
		c.WriteHeader(http.StatusOK)
	}
	if c.passed {
		return c.w.Write(b)
	}
	room := maxVideoBodyCapture - c.body.Len()
	if room > 0 {
		if len(b) > room {
			c.body.Write(b[:room])
			c.truncated = true
		} else {
			c.body.Write(b)
		}
	} else if len(b) > 0 {
		c.truncated = true
	}
	return len(b), nil
}

// Flush passes through only once the answer is committed (not a 404).
func (c *missCapture) Flush() {
	if c.passed {
		if f, ok := c.w.(http.Flusher); ok {
			f.Flush()
		}
	}
}

// Unwrap lets http.ResponseController reach the real writer (deadlines).
// Flushing goes through Flush above, which holds a 404 back.
func (c *missCapture) Unwrap() http.ResponseWriter { return c.w }

// missed reports that the answer was a 404 that has not been written.
func (c *missCapture) missed() bool { return c.status == http.StatusNotFound && !c.passed }

// replay writes a held-back 404 to the real writer.
func (c *missCapture) replay() {
	dst := c.w.Header()
	for k, v := range c.header {
		dst[k] = v
	}
	if c.truncated {
		dst.Del("Content-Length")
	}
	c.w.WriteHeader(http.StatusNotFound)
	_, _ = c.w.Write(c.body.Bytes())
}

// videoClusterTargets returns the other clusters to ask for the org's videos,
// one per distinct forward_url, in a fixed order, as rows forwardOrgHost
// takes. scope is the endpoint a narrowed key is limited to ("" for none).
//
// They come from two places (issue #13, video generation on remote
// clusters, Revision F4):
//   - the org's live endpoint rows: the forward_url of each dedicated video
//     endpoint (non-empty video_limits) served on another cluster;
//   - the org's video-clusters entry (gateway/videoclusters.go): the other
//     clusters that may still hold the org's video files, whether or not
//     the endpoint that made them still exists.
//
// A key narrowed to an endpoint that still has a row reaches only that
// endpoint's cluster (none when it is served here): all of the endpoint's
// videos are there. A key narrowed to an endpoint with no row (deleted) is
// sent to every cluster in the entry; each checks the key's scope again, so
// it still reads only its own endpoint's videos. An org key is sent only to
// clusters that serve or recently served the org's video endpoints, never to
// every cluster of the install.
func (s *Server) videoClusterTargets(r *http.Request, id identity.Identity, scope string) ([]gateway.DedicatedEndpoint, error) {
	rows, err := s.orgHosts.resolver.ListDedicated(r.Context(), id.OrgID)
	if err != nil {
		return nil, err
	}
	seen := map[string]bool{}
	var out []gateway.DedicatedEndpoint
	scopeHasRow := false
	for _, row := range rows {
		if row.OrgID != id.OrgID {
			continue
		}
		if scope != "" && row.ResourceID == scope {
			scopeHasRow = true
		}
		if row.VideoLimits == "" || !row.Forwards() {
			continue
		}
		if scope != "" && row.ResourceID != scope {
			continue
		}
		if seen[row.ForwardURL] {
			continue
		}
		seen[row.ForwardURL] = true
		out = append(out, row)
	}
	if !scopeHasRow {
		clusters, err := s.orgHosts.resolver.ListVideoClusters(r.Context(), id.OrgID)
		if err != nil {
			return nil, err
		}
		for _, c := range clusters {
			if seen[c.ForwardURL] {
				continue
			}
			seen[c.ForwardURL] = true
			out = append(out, gateway.DedicatedEndpoint{OrgID: id.OrgID, ForwardURL: c.ForwardURL, Cluster: c.Cluster})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ForwardURL < out[j].ForwardURL })
	return out, nil
}

// serveOrgHostVideoByID answers GET /v1/videos/{id}, GET .../content and
// DELETE /v1/videos/{id}: this cluster first, then the other clusters that
// serve the org's video endpoints (see the file comment).
func (s *Server) serveOrgHostVideoByID(w http.ResponseWriter, r *http.Request, id identity.Identity, requestID, scope string, local func(http.ResponseWriter, *http.Request), alreadyForwarded bool) {
	// handOffVideo removes the caller's credential before phoebe-videos; a
	// forward needs it, so keep it for the retry.
	auth := r.Header.Values("Authorization")
	var held *missCapture
	if local != nil {
		held = newMissCapture(w)
		local(held, r)
		if !held.missed() {
			return
		}
	}
	notFound := func() {
		if held != nil {
			held.replay()
			return
		}
		writeClientError(w, requestID, http.StatusNotFound, orgHostVideoNotFound)
	}
	if alreadyForwarded {
		// Served or refused where it lands: never forwarded again.
		notFound()
		return
	}
	targets, err := s.videoClusterTargets(r, id, scope)
	if err != nil {
		s.log.Error.Printf("videos: org-host retrieval targets request_id=%s org_id=%s: %v", requestID, id.OrgID, err)
		notFound()
		return
	}
	if len(targets) == 0 {
		notFound()
		return
	}
	s.log.Info.Printf("videos: org-host retrieval request_id=%s org_id=%s not on this cluster; asking %d other cluster(s)", requestID, id.OrgID, len(targets))
	r.Header.Del("Authorization")
	for _, v := range auth {
		r.Header.Add("Authorization", v)
	}
	r.Body = http.NoBody
	r.ContentLength = 0
	if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/content") {
		// A download of a stored file is the one request exempt from
		// protection.maxStreamDuration (handOffVideo). When this cluster has
		// no phoebe-videos, handOffVideo never ran, so the forwarded
		// download is exempted here; otherwise a large file served from
		// another cluster would be cut on this one.
		exemptFromMaxStreamDuration(r.Context())
	}
	for _, ep := range targets {
		attempt := newMissCapture(w)
		s.forwardOrgHost(attempt, r, id, ep, false)
		if !attempt.missed() {
			return
		}
	}
	notFound()
}
