package proxy

import (
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strings"

	"github.com/saturncloud/phoebe/internal/videos"
)

// videosRoute hands the org host's /v1/videos requests to the phoebe-videos
// service, which owns the jobs (video models design 5.1). The interceptor
// keeps what it is for: it checks the trusted identity of the request at its
// gates, then passes that identity on; it holds no job state.
//
// Video is served on the org host only (issue #13, decision 1,
// orghost_videos.go). No per-endpoint route serves /v1/videos: phoebe trusts
// no X-Saturn-Video-Limits header, and a video endpoint's limits come only
// from its registry row (video_limits).
type videosRoute struct {
	proxy *httputil.ReverseProxy
	token string
}

// WithVideos enables the video route. serviceURL is the phoebe-videos
// Service (http://host:port); token is the shared PHOEBE_VIDEOS_TOKEN. With
// either missing, video requests served from this cluster answer 404 (video
// generation off here).
func (s *Server) WithVideos(serviceURL, token string) (*Server, error) {
	if serviceURL == "" || token == "" {
		return s, nil
	}
	u, err := url.Parse(serviceURL)
	if err != nil || u.Host == "" || u.Scheme != "http" || (u.Path != "" && u.Path != "/") {
		return s, fmt.Errorf("videos.serviceUrl %q must be http://host:port", serviceURL)
	}
	s.videos = &videosRoute{proxy: newUpstreamProxy(u), token: token}
	return s, nil
}

// videoRequestAllowed is the whole public video surface (design 3.3).
func videoRequestAllowed(method, path string) bool {
	if path == "/v1/videos" {
		return method == http.MethodPost || method == http.MethodGet
	}
	rest, ok := strings.CutPrefix(path, "/v1/videos/")
	if !ok || rest == "" {
		return false
	}
	id, sub, hasSub := strings.Cut(rest, "/")
	if id == "" || strings.Contains(sub, "/") {
		return false
	}
	if !hasSub {
		return method == http.MethodGet || method == http.MethodDelete
	}
	return sub == "content" && method == http.MethodGet
}

// handOffVideo passes a checked request to phoebe-videos with the trusted
// identity and the shared token, replacing any client copy of either.
func (s *Server) handOffVideo(w http.ResponseWriter, r *http.Request, requestID string, h videos.Handoff) {
	handoff, err := videos.EncodeHandoff(h)
	if err != nil {
		s.log.Error.Printf("videos: encode identity: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	// A client cannot set the internal headers: they are replaced here.
	for name := range r.Header {
		if strings.HasPrefix(http.CanonicalHeaderKey(name), "X-Phoebe-") {
			r.Header.Del(name)
		}
	}
	// phoebe-videos authenticates by the shared token; the caller's
	// credentials never go past the interceptor.
	r.Header.Del("Authorization")
	r.Header.Del("Cookie")
	r.Header.Set(videos.HeaderHandoff, handoff)
	r.Header.Set(videos.HeaderToken, s.videos.token)
	// Replace, never preserve, the client correlation id, as the endpoint
	// path does before it reaches here.
	r.Header.Set(requestIDHeader, requestID)
	w.Header().Set(requestIDHeader, requestID)
	// Every caller has checked the path against its surface, so a GET
	// ending in /content is a download of a stored file: the one request
	// exempt from protection.maxStreamDuration (stall guards still apply).
	if r.Method == http.MethodGet && strings.HasSuffix(r.URL.Path, "/content") {
		exemptFromMaxStreamDuration(r.Context())
	}
	s.videos.proxy.ServeHTTP(w, r)
}
