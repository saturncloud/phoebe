package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/saturncloud/phoebe/internal/admission"
	"github.com/saturncloud/phoebe/internal/identity"
)

// WakeTarget identifies what a wake actuates. The proxy resolves it once so
// the actuator never re-parses strings the proxy composed.
type WakeTarget struct {
	// UpstreamHost is the trusted upstream host:port the cold response came
	// from. The waker also uses it for readiness checks.
	UpstreamHost string
	// GraphK8sName is the Dynamo graph (DGD) k8s name, for logs. On the
	// gateway path it is the tf_model row's
	// graph_k8s_name, threaded through resolution verbatim; on header-routed
	// requests it is derived once from the upstream host (see
	// graphFromUpstreamHost). Never empty for a target the proxy hands to a
	// waker.
	GraphK8sName string
	// ResourceID is the atlas-authorized resource id (authorization proof at
	// wake time + audit).
	ResourceID string
	// ServedModel is the trusted deployment-scoped model name Atlas stamped on
	// the route. A wake does not report ready until this model appears in
	// frontend discovery.
	ServedModel string
	// ServingMode is the route's serving mode. Shared and dedicated wakes
	// both go to Atlas; the proxy uses the mode for the dedicated cold-hold cap.
	ServingMode string
	// AdapterNotReady marks a held request for a shared fine-tune whose
	// adapter Atlas has not seen ready (Q69). It changes only the answer when
	// the request is not served: 503 adapter_not_loaded with Retry-After,
	// the body callers already script against, instead of the generic
	// "starting" or status-unknown answer or the upstream's cold 404.
	AdapterNotReady bool
}

// Waker wakes a graph scaled to zero and blocks until its worker is ready to
// serve (or the context/deadline is exceeded). The actuator is
// internal/waker.AtlasWaker: Atlas brings the workers to one and then the
// Planner (ruling 2026-10-12); phoebe needs no Kubernetes access.
//
// Wake returns nil once the worker is ready, or an error if wake could not
// complete. The caller never hangs forever; what the client then receives
// depends on WHY the wake did not complete:
//
//   - The scale-up was triggered (or was already in progress) but the worker
//     was not ready before ctx expired: Wake returns an error wrapping
//     ErrWakeNotReady. The caller answers 503 Service Unavailable with a
//     Retry-After header and a JSON error body saying the model is starting.
//     The scale-up keeps going after the hold expires, so a retry is served
//     once the worker is ready.
//   - The wake request may have reached its actuator, but the response does not
//     prove whether scale-up began: Wake wraps ErrWakeStatusUnknown. The caller
//     answers a neutral retryable 503 without claiming that workers are starting.
//   - The actuator could not be reached at all for the whole hold (Atlas
//     restarting during a deploy): Wake wraps ErrWakeUnavailable. Nothing was
//     dispatched, so nothing is starting, but the model exists: the caller
//     answers a retryable 503 saying the wake service is unavailable, never
//     the cold upstream 404 "Model not found".
//   - Any other failure (Atlas refused the first wake call with a 4xx, or a
//     malformed target): Wake returns an error that wraps none of
//     ErrWakeNotReady, ErrWakeStatusUnknown or ErrWakeUnavailable. Nothing is
//     starting, so telling the client to retry would be false; the caller
//     returns the original cold upstream response unchanged.
//
// A not-ready adapter (Q69) answers 503 adapter_not_loaded for every one of
// these outcomes; that check comes before the wake sentinels.
type Waker interface {
	Wake(ctx context.Context, target WakeTarget) error
}

// wakeTargetSupporter lets a composite waker report that one serving mode has
// no actuator. The check happens before admission starts a cold hold. Simple
// wakers need not implement it because they support every target handed to
// them.
type wakeTargetSupporter interface {
	SupportsWake(target WakeTarget) bool
}

// ErrWakeNotReady is the error a Waker wraps when it triggered the 0->1
// scale-up (or found the graph already scaled up) but the worker did not
// become ready before the context expired. It is the only wake error that
// turns the held cold response into a 503 + Retry-After (see Waker).
var ErrWakeNotReady = errors.New("wake triggered but the worker was not ready before the deadline")

// ErrWakeStatusUnknown marks a wake request whose result is indeterminate. It
// remains retryable, but unlike ErrWakeNotReady it does not prove that worker
// restoration began.
var ErrWakeStatusUnknown = errors.New("wake status is unknown")

// ErrWakeUnavailable marks a wake whose actuator could not be reached for the
// whole hold: every call failed before connecting, so nothing was dispatched.
// It is retryable (the actuator is usually restarting) and does not claim
// that workers are starting.
var ErrWakeUnavailable = errors.New("wake service unavailable")

// wakeRetryAfterSeconds is the Retry-After value (in seconds) phoebe sends on
// the 503 it returns when a scale-up from zero is in progress but the worker
// was not ready within the wake hold (wake.timeout). Long enough not to hammer
// a graph that is still pulling its image or loading weights, short enough
// that a client retrying on it is served soon after the worker becomes ready.
const wakeRetryAfterSeconds = 30

// wakeNeverServedHeader is reserved so an upstream cannot expose the obsolete
// marker to clients. Settlement uses private wakeRoundTripper state instead.
const wakeNeverServedHeader = "X-Phoebe-Wake-Never-Served"

// writeWakeStarting answers a held cold request whose scale-up was triggered
// but whose worker was not ready before the hold expired: 503 + Retry-After +
// a JSON error body (writeRetryLater: phoebe's {"error": "..."} shape, or on
// an org host the OpenAI error object with code endpoint_starting) whose
// message is wakeStartingMessage(phase). The cold upstream
// response (a Dynamo 404 "Model not found", or the not-ready 503) is NOT
// passed through: a 404 tells API clients the model does not exist and they
// do not retry it, which is wrong while the model is starting.
func writeWakeStarting(ctx context.Context, w http.ResponseWriter, requestID, phase string) {
	writeRetryLater(ctx, w, requestID, wakeStartingMessage(phase))
}

// The startup phases Atlas reports on its wake_starting answer (saturn
// pdc/tf_wake_phase.py WakePhase), issue #111.
const (
	StartupPhaseWaitingForGPUNode = "waiting_for_gpu_node"
	StartupPhasePullingImage      = "pulling_image"
	StartupPhaseLoadingModel      = "loading_model"
)

// wakeStartingMessage is the client's message for a wake whose workers are
// starting. A known phase says what they wait on; any other phase (none, or
// Atlas's generic "starting") keeps the message clients already saw.
func wakeStartingMessage(phase string) string {
	retry := "; retry in about " + strconv.Itoa(wakeRetryAfterSeconds) + " seconds."
	switch phase {
	case StartupPhaseWaitingForGPUNode:
		return "The model is starting: waiting for a GPU node" + retry
	case StartupPhasePullingImage:
		return "The model is starting: pulling its container image" + retry
	case StartupPhaseLoadingModel:
		return "The model is starting: loading the model" + retry
	default:
		return "The model is starting from zero" + retry
	}
}

// StartupPhaseError carries the startup phase Atlas last reported for a wake
// whose workers are starting. A Waker joins it to ErrWakeNotReady;
// wakeStartingPhase reads it back for the client's message.
type StartupPhaseError struct {
	Phase string
}

func (e *StartupPhaseError) Error() string { return "startup phase " + e.Phase }

// wakeStartingPhase is the phase a wake error carries, or "".
func wakeStartingPhase(err error) string {
	var phaseErr *StartupPhaseError
	if errors.As(err, &phaseErr) {
		return phaseErr.Phase
	}
	return ""
}

func writeWakeUnavailable(ctx context.Context, w http.ResponseWriter, requestID string) {
	writeRetryLater(ctx, w, requestID, "The wake service is unavailable; retry in about "+
		strconv.Itoa(wakeRetryAfterSeconds)+" seconds.")
}

func writeWakeStatusUnknown(ctx context.Context, w http.ResponseWriter, requestID string) {
	writeRetryLater(ctx, w, requestID, "The wake service could not confirm whether startup began; retry in about "+
		strconv.Itoa(wakeRetryAfterSeconds)+" seconds.")
}

// writeRetryLater is phoebe's one retryable 503 answer: Retry-After
// (wakeRetryAfterSeconds), the request id, and a JSON error body. The wake
// writers, the dedicated cold-hold overflow (D4) and, through
// writeRetryLaterAfter, the request-buffer-full refusal (D43) all answer
// through it so the shape cannot drift between them. On an org-host request
// (ctx marked by withOrgHostErrors) the body is the OpenAI error object with
// type server_error and code endpoint_starting (tenant-domains design 3.2);
// everywhere else it keeps the {"error": msg} shape.
func writeRetryLater(ctx context.Context, w http.ResponseWriter, requestID, msg string) {
	writeRetryLaterAfter(ctx, w, requestID, msg, orgHostCodeEndpointStarting, wakeRetryAfterSeconds)
}

// writeRetryLaterAfter is writeRetryLater with its own org-host error code
// and Retry-After seconds.
func writeRetryLaterAfter(ctx context.Context, w http.ResponseWriter, requestID, msg, orgHostCode string, retryAfterSeconds int) {
	h := w.Header()
	h.Set("Retry-After", strconv.Itoa(retryAfterSeconds))
	if orgHostErrors(ctx) {
		writeClientError(w, requestID, http.StatusServiceUnavailable,
			clientError{Message: msg, Type: "server_error", Code: orgHostCode})
		return
	}
	body, _ := json.Marshal(map[string]string{"error": msg})
	if requestID != "" {
		// A refusal before the attempt id is minted (the request-buffer
		// budget at body admission) has none to echo.
		h.Set(requestIDHeader, requestID)
	}
	h.Set("Content-Type", "application/json")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write(body)
}

// Shared-mode wake-from-zero (the 0->1 leg). Dynamo has NO wake-from-zero: when
// a shared base graph's worker is scaled to 0 (by the Atlas reaper), the
// frontend drops the model and a request for it returns a COLD response. Phoebe
// — the only actor in the request path — supplies the external wake signal:
// detect the cold response, ask Atlas to wake the graph (0->1), hold the
// request, and retry once the worker is back.
//
// THE COLD SIGNAL (verified against Dynamo v1.4.0): a scaled-to-0 base returns
// EITHER a 404 "Model not found" (the model object is fully removed from
// discovery) OR, transiently on the way down/up, a 503 whose body carries the
// fixed "not ready to serve requests yet" phrase. Both are treated as cold.
// A 404 alone is AMBIGUOUS (a genuinely-nonexistent model 404s identically), so
// phoebe never wakes on the response ALONE — it wakes only when the request also
// carries a valid, atlas-authorized X-Saturn-Resource-Id (proof this is a real
// deployed endpoint) AND the route is a shared-mode route (a served-model
// allow-list is present). A cold response without those is returned to the
// client unchanged.

// the fixed substring Dynamo's frontend puts in the 503 body when a model is
// registered but has zero ready workers (v1.4.0). Machine-distinguishable from a
// generic overload 503 (which comes via a separate queue-rejection path).
const dynamoNotReadyBodyMarker = "is not ready to serve requests yet"

// isWakeable reports whether a request is eligible for wake-from-zero. Shared
// routes are eligible under the established behavior. A dedicated route is
// eligible when Atlas explicitly stamps its serving profile: "disaggregated",
// or "aggregated" now that Atlas also parks aggregated dedicated graphs
// (saturn-architecture-docs #63, Hugo 2026-12-14). A dedicated route with no
// stamped profile stays ineligible (a route rendered before the stamp, which
// Atlas never parks). Both paths also require the Atlas-authorized resource id
// and served-model binding that distinguish a parked graph from a model that
// does not exist.
func isWakeable(id identity.Identity) bool {
	dedicatedWakeable := id.ServingProfile == "disaggregated" || id.ServingProfile == "aggregated"
	modeWakeable := id.ServingMode == identity.ServingModeShared ||
		(id.ServingMode == identity.ServingModeDedicated && dedicatedWakeable)
	return modeWakeable && id.ResourceID != "" && id.ServedModel != ""
}

// graphFromUpstreamHost derives the Dynamo graph (DGD) k8s name from a
// trusted upstream host for HEADER-ROUTED wakes (the gateway path threads the
// graph name from resolution instead). The upstream's
// first DNS label names the graph's Service: for a Dynamo frontend Service
// that is `<graph>-frontend` (exactly what the gateway's upstreamFor
// composes, and what Atlas injects for Dynamo-served deployments), so the
// `-frontend` suffix is stripped; a label without the suffix IS the k8s name.
func graphFromUpstreamHost(host string) string {
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	first, _, _ := strings.Cut(host, ".")
	return strings.TrimSuffix(first, "-frontend")
}

// bodyLooksNotReady reports whether a 503 body carries Dynamo's fixed
// zero-worker "not ready" marker — distinguishing a cold-worker 503 from a
// generic overload/queue-rejection 503 (which must NOT trigger a wake+hold).
func bodyLooksNotReady(body []byte) bool {
	return strings.Contains(string(body), dynamoNotReadyBodyMarker)
}

// bufferingResponseWriter constructs local admission and starting responses
// that the wake transport returns through the normal reverse proxy path.
type bufferingResponseWriter struct {
	header http.Header
	status int
	body   []byte
	wrote  bool
}

func newBufferingResponseWriter() *bufferingResponseWriter {
	return &bufferingResponseWriter{header: http.Header{}, status: http.StatusOK}
}

func (b *bufferingResponseWriter) Header() http.Header { return b.header }

func (b *bufferingResponseWriter) WriteHeader(status int) {
	if b.wrote {
		return
	}
	b.status = status
	b.wrote = true
}

func (b *bufferingResponseWriter) Write(p []byte) (int, error) {
	if !b.wrote {
		b.WriteHeader(http.StatusOK)
	}
	b.body = append(b.body, p...)
	return len(p), nil
}

// isColdWakeable reports whether the captured response is a wakeable cold signal:
// a 404 (model removed from discovery at 0 workers), or a 503 carrying Dynamo's
// fixed "not ready" marker (registered-but-zero-workers). A generic overload 503
// (no marker) is NOT wakeable.
func (b *bufferingResponseWriter) isColdWakeable() bool {
	switch b.status {
	case http.StatusNotFound:
		return true
	case http.StatusServiceUnavailable:
		return bodyLooksNotReady(b.body)
	default:
		return false
	}
}

// wakeEnabled reports whether this request should go through the wake path: a
// waker is configured and the route is eligible for one of the supported wake
// modes. Everything else streams directly with zero wake overhead.
func (s *Server) wakeEnabled(id identity.Identity) bool {
	return s.waker != nil && isWakeable(id)
}

type wakeRoundTripper struct {
	server    *Server
	base      http.RoundTripper
	target    WakeTarget
	requestID string
	lease     *admission.Lease
	// neverServed is private per-request state. It must not come from a response
	// header because the upstream controls those headers.
	neverServed bool
}

func (t *wakeRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if supporter, ok := t.server.waker.(wakeTargetSupporter); ok && !supporter.SupportsWake(t.target) {
		return t.base.RoundTrip(req)
	}
	resp, err := t.base.RoundTrip(req)
	// refusedErr is set when the first forward was refused. On a wakeable
	// route that means the frontend is out of its Service: restarting, or its
	// readiness check failing. Grove recreates a graph's whole replica, frontend
	// included, when its worker has sat at zero for terminationDelay (demo-qa,
	// GB300: every 4 h at zero). The request is then treated like a cold
	// response: it takes a cold hold, the wake brings the graph up, and the
	// post-wake forward retries refusals until the hold's deadline. resp is an
	// empty stand-in so the hold and wake paths below are unchanged; when the
	// wake definitely fails, the refusal itself is returned, as before.
	var refusedErr error
	if err != nil {
		if !isDialFailure(req.Context(), err) {
			return nil, err
		}
		refusedErr = err
		resp = &http.Response{StatusCode: http.StatusBadGateway, Header: http.Header{}, Body: http.NoBody, Request: req}
		t.server.log.Info.Printf(
			"wake: could not connect to the upstream on the first forward; holding for a wake request_id=%s resource_id=%s: %v",
			t.requestID, t.target.ResourceID, err,
		)
	} else {
		cold, noBackend, err := classifyWakeCandidate(req.Context(), resp, t.candidateReadTimeout())
		if err != nil {
			return nil, err
		}
		if noBackend {
			// The graph has a worker but none can take the request now (it
			// just died or the frontend is draining). That is not a graph at
			// zero, so there is no wake, but the client gets the retryable 503
			// instead of Dynamo's 503 without Retry-After.
			return t.noBackendResponse(req, resp), nil
		}
		if !cold {
			return resp, nil
		}
	}
	if t.lease != nil {
		if err := t.lease.BeginColdHold(req.Context()); err != nil {
			_ = resp.Body.Close()
			t.neverServed = true
			buf := newBufferingResponseWriter()
			t.server.writeAdmissionError(buf, t.requestID, err)
			return bufferedHTTPResponse(req, buf, true), nil
		}
	}

	// releaseHold ends this request's dedicated cold hold. It runs as soon as
	// the wake finishes, so the hold covers only the time the endpoint is
	// starting and not the retried request's wait for headers; the defer is a
	// backstop for the early returns.
	releaseHold := func() {}
	if t.target.ServingMode == identity.ServingModeDedicated {
		// Dedicated endpoints have no admission lease, so the shared tier's
		// maxColdHolds never applies to them; this per-endpoint cap bounds how
		// many requests one cold endpoint can park in this replica.
		release, ok := t.server.dedicatedHolds.acquire(t.target.ResourceID, t.server.protection().MaxDedicatedColdHoldsPerEndpoint)
		if !ok {
			_ = resp.Body.Close()
			t.neverServed = true
			t.server.log.Warn.Printf("wake: dedicated cold-hold limit reached request_id=%s resource_id=%s",
				t.requestID, t.target.ResourceID)
			buf := newBufferingResponseWriter()
			writeDedicatedColdHoldsFull(req.Context(), buf, t.requestID)
			return bufferedHTTPResponse(req, buf, true), nil
		}
		releaseHold = release // idempotent (acquire), so the explicit call and the defer are both safe
		defer releaseHold()
	}

	ctx := req.Context()
	// The wake hold's deadline also bounds forwardAfterWake's retries.
	var holdDeadline time.Time
	if t.server.wakeTimeout > 0 {
		holdDeadline = time.Now().Add(t.server.wakeTimeout)
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, t.server.wakeTimeout)
		defer cancel()
	}
	wakeStart := time.Now()
	wakeErr := t.server.waker.Wake(ctx, t.target)
	recordFrom(req.Context()).observeWake(time.Since(wakeStart), wakeOutcome(ctx, wakeErr))
	releaseHold()
	if t.lease != nil {
		if err := t.lease.EndColdHold(context.WithoutCancel(req.Context())); err != nil {
			t.server.admissionColdHoldReleaseLog.logf(
				t.server.log, "admission: cold-hold release failed: %v", err,
			)
		}
	}
	if wakeErr != nil {
		t.server.log.Warn.Printf(
			"wake: could not warm base for request_id=%s resource_id=%s: %v",
			t.requestID, t.target.ResourceID, wakeErr,
		)
		if t.target.AdapterNotReady {
			_ = resp.Body.Close()
			t.neverServed = true
			return adapterNotLoadedResponse(req, t.requestID), nil
		}
		if errors.Is(wakeErr, ErrWakeUnavailable) {
			_ = resp.Body.Close()
			t.neverServed = true
			return wakeUnavailableResponse(req, t.requestID), nil
		}
		if errors.Is(wakeErr, ErrWakeStatusUnknown) {
			_ = resp.Body.Close()
			t.neverServed = true
			return wakeStatusUnknownResponse(req, t.requestID), nil
		}
		if errors.Is(wakeErr, ErrWakeNotReady) {
			_ = resp.Body.Close()
			t.neverServed = true
			return wakeStartingResponse(req, t.requestID, wakeStartingPhase(wakeErr)), nil
		}
		t.neverServed = true
		if refusedErr != nil {
			return nil, refusedErr
		}
		return resp, nil
	}

	_ = resp.Body.Close()
	resp, err = t.forwardAfterWake(req, holdDeadline)
	if err != nil {
		return nil, err
	}
	cold, noBackend, err := classifyWakeCandidate(req.Context(), resp, t.candidateReadTimeout())
	if err != nil {
		return nil, err
	}
	if cold {
		_ = resp.Body.Close()
		t.neverServed = true
		if t.target.AdapterNotReady {
			return adapterNotLoadedResponse(req, t.requestID), nil
		}
		return wakeStartingResponse(req, t.requestID, ""), nil
	}
	if noBackend {
		return t.noBackendResponse(req, resp), nil
	}
	return resp, nil
}

// noBackendResponse answers a request whose upstream 503 was one of Dynamo's
// no-backend answers (bodyLooksNoBackend) with phoebe's retryable 503, the
// same answer a dedicated route without a wake path gives
// (coldUnavailableRoundTripper). The attempt is marked never-served.
func (t *wakeRoundTripper) noBackendResponse(req *http.Request, resp *http.Response) *http.Response {
	_ = resp.Body.Close()
	t.neverServed = true
	buf := newBufferingResponseWriter()
	writeRetryLater(req.Context(), buf, t.requestID, coldUnavailableMessage)
	return bufferedHTTPResponse(req, buf, true)
}

// classifyWakeCandidate buffers a 404 or 503 body (bufferCandidateBody) and
// reports whether it is a wake signal (cold: a 404, or the zero-worker "not
// ready" 503) or one of Dynamo's no-backend 503s (noBackend). Any other
// response, and a body that is too large or incomplete, is neither and is
// returned unchanged by the caller.
func classifyWakeCandidate(ctx context.Context, resp *http.Response, timeout time.Duration) (cold, noBackend bool, err error) {
	if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusServiceUnavailable {
		return false, false, nil
	}
	body, complete, err := bufferCandidateBody(ctx, resp, timeout)
	if err != nil || !complete {
		return false, false, err
	}
	if resp.StatusCode == http.StatusNotFound || bodyLooksNotReady(body) {
		return true, false, nil
	}
	return false, bodyLooksNoBackend(body), nil
}

// isDialFailure reports whether a forward failed before any connection to the
// upstream was made: refused, a dial timeout, no route. No request bytes left
// phoebe, so the request can be sent again, and on a wakeable route it means
// the graph's frontend is not reachable yet (restarting, still pulling its
// image, or its Service has no ready endpoint). Which of these phoebe sees
// depends on the network: kube-proxy refuses a Service with no ready
// endpoint, while on uk2 (Nebius, 2026-11-23) the dial timed out after 30 s,
// and that first request got a 502 and started no wake (issue #111). A failure
// after the client went away is not one.
func isDialFailure(ctx context.Context, err error) bool {
	if ctx.Err() != nil {
		return false
	}
	if errors.Is(err, syscall.ECONNREFUSED) {
		return true
	}
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}

// wakeDialTimeout bounds connecting to a wakeable graph's frontend. In the
// cluster a connection is made in milliseconds; a frontend that has not
// answered in this time is not up, and every second spent dialling delays the
// wake (net/http's default is 30 s).
const wakeDialTimeout = 5 * time.Second

// wakeUpstreamTransport is the upstream transport of wakeable routes: the
// pooled upstream transport (newUpstreamTransport, which keeps connections to
// the frontend open for reuse) with wakeDialTimeout. It is its own pool, apart
// from upstreamTransport, because only it has the short dial timeout.
var wakeUpstreamTransport http.RoundTripper = func() *http.Transport {
	t := newUpstreamTransport()
	t.DialContext = (&net.Dialer{Timeout: wakeDialTimeout, KeepAlive: 30 * time.Second}).DialContext
	return t
}()

// wakeRefusedRetryInterval is the pause between resends of a held request
// whose upstream refused the connection right after a wake.
const wakeRefusedRetryInterval = 500 * time.Millisecond

// forwardAfterWake sends the held request again once the wake has finished. A
// refused connection is retried every wakeRefusedRetryInterval until the wake
// hold's deadline: right after a wake the frontend can briefly leave its
// Service (its readiness check fails while the woken worker registers, or the
// frontend restarts), and kube-proxy then refuses the connection. A refused
// connection carries no request bytes, so resending is safe for any method
// (demo-qa, GB300 build 9: a cold wake returned 502 on one refusal and the next
// try was a 200). Every other error, and a refusal past the deadline or after
// the client went away, is returned as before. A zero deadline means no hold
// limit is configured, and nothing is retried.
func (t *wakeRoundTripper) forwardAfterWake(req *http.Request, deadline time.Time) (*http.Response, error) {
	for {
		retry := req.Clone(req.Context())
		if req.GetBody != nil {
			body, err := req.GetBody()
			if err != nil {
				return nil, fmt.Errorf("wake: restore request body: %w", err)
			}
			retry.Body = body
		}
		resp, err := t.base.RoundTrip(retry)
		if err == nil || !isDialFailure(req.Context(), err) {
			return resp, err
		}
		if deadline.IsZero() || time.Until(deadline) < wakeRefusedRetryInterval {
			return nil, err
		}
		t.server.log.Info.Printf(
			"wake: could not connect to the upstream after the wake; retrying request_id=%s resource_id=%s: %v",
			t.requestID, t.target.ResourceID, err,
		)
		select {
		case <-req.Context().Done():
			return nil, err
		case <-time.After(wakeRefusedRetryInterval):
		}
	}
}

const (
	coldCandidatePrefixLimit = 64 << 10
	coldCandidateReadTimeout = 5 * time.Second
)

func (t *wakeRoundTripper) candidateReadTimeout() time.Duration {
	if t.server.wakeTimeout > 0 && t.server.wakeTimeout < coldCandidateReadTimeout {
		return t.server.wakeTimeout
	}
	return coldCandidateReadTimeout
}

type replayReadCloser struct {
	io.Reader
	closer io.Closer
}

func (r *replayReadCloser) Close() error { return r.closer.Close() }

type terminalErrorReader struct {
	err error
}

func (r *terminalErrorReader) Read([]byte) (int, error) {
	err := r.err
	r.err = nil
	if err == nil {
		return 0, io.EOF
	}
	return 0, err
}

type candidateReadResult struct {
	data []byte
	err  error
}

// candidateBody keeps exactly one goroutine reading the network body. During
// classification, reads can be abandoned at the inspection deadline without
// abandoning the in-flight network read. The response consumer then receives
// that result and all later bytes through the same reader.
type candidateBody struct {
	body     io.ReadCloser
	requests chan int
	results  chan candidateReadResult
	done     chan struct{}

	readMu      sync.Mutex
	pending     bool
	terminal    bool
	buffered    []byte
	bufferedErr error
	closeOnce   sync.Once
	closeResult error
}

func newCandidateBody(body io.ReadCloser) *candidateBody {
	b := &candidateBody{
		body:     body,
		requests: make(chan int),
		results:  make(chan candidateReadResult, 1),
		done:     make(chan struct{}),
	}
	go b.readNetworkBody()
	return b
}

func (b *candidateBody) readNetworkBody() {
	for {
		var size int
		select {
		case size = <-b.requests:
		case <-b.done:
			return
		}
		buf := make([]byte, size)
		n, err := b.body.Read(buf)
		result := candidateReadResult{data: buf[:n], err: err}
		select {
		case b.results <- result:
		case <-b.done:
			return
		}
		if err != nil {
			return
		}
	}
}

func (b *candidateBody) Read(p []byte) (int, error) {
	return b.readWithin(context.Background(), p)
}

func (b *candidateBody) readWithin(ctx context.Context, p []byte) (int, error) {
	if len(p) == 0 {
		return 0, nil
	}
	b.readMu.Lock()
	defer b.readMu.Unlock()
	if len(b.buffered) > 0 {
		n := copy(p, b.buffered)
		b.buffered = b.buffered[n:]
		if len(b.buffered) > 0 {
			return n, nil
		}
		err := b.bufferedErr
		b.bufferedErr = nil
		if err != nil {
			b.terminal = true
		}
		return n, err
	}
	if b.terminal {
		return 0, io.EOF
	}
	if !b.pending {
		select {
		case b.requests <- len(p):
			b.pending = true
		case <-ctx.Done():
			return 0, ctx.Err()
		case <-b.done:
			return 0, io.ErrClosedPipe
		}
	}
	select {
	case result := <-b.results:
		b.pending = false
		n := copy(p, result.data)
		if n < len(result.data) {
			b.buffered = result.data[n:]
			b.bufferedErr = result.err
			return n, nil
		}
		if result.err != nil {
			b.terminal = true
		}
		return n, result.err
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-b.done:
		return 0, io.ErrClosedPipe
	}
}

func (b *candidateBody) Close() error {
	b.closeOnce.Do(func() {
		close(b.done)
		b.closeResult = b.body.Close()
	})
	return b.closeResult
}

// bufferColdCandidate inspects only statuses that can be cold. A response may
// enter a long wake hold only when its complete body fits within the fixed
// bound. Then the network body is closed and replaced with an in-memory replay
// before Wake starts. Oversized candidates are restored and returned as
// non-cold without waiting. If the inspection deadline expires before the
// body is complete, the bytes received so far and the still-live body reader
// are handed to the response consumer. An incomplete candidate is not enough
// evidence to wake, and the inspection deadline must not truncate or rewrite
// the upstream response.
func bufferColdCandidate(resp *http.Response) (bool, error) {
	return bufferColdCandidateWithin(context.Background(), resp, coldCandidateReadTimeout)
}

func bufferColdCandidateWithin(ctx context.Context, resp *http.Response, timeout time.Duration) (bool, error) {
	if resp.StatusCode != http.StatusNotFound && resp.StatusCode != http.StatusServiceUnavailable {
		return false, nil
	}
	prefix, complete, err := bufferCandidateBody(ctx, resp, timeout)
	if err != nil || !complete {
		return false, err
	}
	return resp.StatusCode == http.StatusNotFound || bodyLooksNotReady(prefix), nil
}

// bufferCandidateBody reads up to coldCandidatePrefixLimit bytes of resp's body
// within timeout and replaces resp.Body with a replay, so the response can
// still be returned unchanged. complete is true only when the whole body was
// read within the bound and the deadline; only then is prefix the full body.
func bufferCandidateBody(ctx context.Context, resp *http.Response, timeout time.Duration) (prefix []byte, complete bool, err error) {
	body := newCandidateBody(resp.Body)
	readCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	prefix = make([]byte, 0, coldCandidatePrefixLimit+1)
	var readErr error
	for len(prefix) <= coldCandidatePrefixLimit && readErr == nil {
		remaining := coldCandidatePrefixLimit + 1 - len(prefix)
		buf := make([]byte, remaining)
		var n int
		n, readErr = body.readWithin(readCtx, buf)
		prefix = append(prefix, buf[:n]...)
	}
	if readCtx.Err() != nil {
		if ctx.Err() != nil {
			_ = body.Close()
			return nil, false, fmt.Errorf("wake: read cold-candidate response body: %w", ctx.Err())
		}
		resp.Body = &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(prefix), body), closer: body}
		return prefix, false, nil
	}
	if len(prefix) > coldCandidatePrefixLimit {
		if readErr != nil {
			_ = body.Close()
			resp.Body = &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(prefix), &terminalErrorReader{err: readErr}), closer: body}
			return prefix, false, nil
		}
		resp.Body = &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(prefix), body), closer: body}
		return prefix, false, nil
	}
	_ = body.Close()
	if readErr != nil {
		resp.Body = &replayReadCloser{Reader: io.MultiReader(bytes.NewReader(prefix), &terminalErrorReader{err: readErr}), closer: body}
	} else {
		resp.Body = &replayReadCloser{Reader: bytes.NewReader(prefix), closer: body}
	}
	return prefix, true, nil
}

func bufferedHTTPResponse(req *http.Request, buf *bufferingResponseWriter, neverServed bool) *http.Response {
	header := buf.header.Clone()
	if neverServed {
		header.Del(wakeNeverServedHeader)
	}
	return &http.Response{
		StatusCode:    buf.status,
		Status:        strconv.Itoa(buf.status) + " " + http.StatusText(buf.status),
		Header:        header,
		Body:          io.NopCloser(bytes.NewReader(buf.body)),
		ContentLength: int64(len(buf.body)),
		Request:       req,
	}
}

func wakeStartingResponse(req *http.Request, requestID, phase string) *http.Response {
	buf := newBufferingResponseWriter()
	writeWakeStarting(req.Context(), buf, requestID, phase)
	return bufferedHTTPResponse(req, buf, true)
}

// adapterNotLoadedResponse is the answer to a held request for a not-ready
// adapter that was not served (Q69): 503 with the OpenAI-shaped
// adapter_not_loaded error (code "adapter_not_loaded"; plain text before
// issue #71), plus Retry-After and the request id.
func adapterNotLoadedResponse(req *http.Request, requestID string) *http.Response {
	buf := newBufferingResponseWriter()
	buf.Header().Set("Retry-After", strconv.Itoa(wakeRetryAfterSeconds))
	writeClientError(buf, requestID, http.StatusServiceUnavailable, gatewayAdapterNotLoaded)
	return bufferedHTTPResponse(req, buf, true)
}

func wakeUnavailableResponse(req *http.Request, requestID string) *http.Response {
	buf := newBufferingResponseWriter()
	writeWakeUnavailable(req.Context(), buf, requestID)
	return bufferedHTTPResponse(req, buf, true)
}

func wakeStatusUnknownResponse(req *http.Request, requestID string) *http.Response {
	buf := newBufferingResponseWriter()
	writeWakeStatusUnknown(req.Context(), buf, requestID)
	return bufferedHTTPResponse(req, buf, true)
}

func (s *Server) newWakeTransport(
	base http.RoundTripper,
	upstream *url.URL,
	id identity.Identity,
	servedModel string,
	requestID string,
	lease *admission.Lease,
) *wakeRoundTripper {
	if base == nil {
		base = wakeUpstreamTransport
	}
	target := WakeTarget{
		UpstreamHost: upstream.Host,
		GraphK8sName: id.GraphK8sName,
		ResourceID:   id.ResourceID,
		ServedModel:  servedModel,
		ServingMode:  id.ServingMode,
		// Q69: a held request for a not-ready adapter answers 503
		// adapter_not_loaded on every outcome other than a served response.
		AdapterNotReady: id.AdapterNotReady,
	}
	if target.GraphK8sName == "" {
		target.GraphK8sName = graphFromUpstreamHost(upstream.Host)
	}
	return &wakeRoundTripper{
		server: s, base: base, target: target, requestID: requestID, lease: lease,
	}
}

// wakeOutcome maps a Wake result to phoebe_wake_hold_seconds' outcome label.
// Only the hold's own context counts as a timeout or a cancellation; a stray
// deadline or cancel error from an inner call with the hold still live is an
// error. A Wake error carrying an ErrWake* sentinel keeps that sentinel's
// outcome even if the hold has ended.
func wakeOutcome(ctx context.Context, err error) string {
	switch {
	case err == nil:
		return wakeOutcomeOK
	case errors.Is(err, ErrWakeUnavailable):
		return wakeOutcomeUnavailable
	case errors.Is(err, ErrWakeStatusUnknown):
		return wakeOutcomeStatusUnknown
	case errors.Is(err, ErrWakeNotReady):
		return wakeOutcomeNotReady
	case errors.Is(err, context.Canceled) && ctx.Err() != nil && !errors.Is(ctx.Err(), context.DeadlineExceeded):
		return wakeOutcomeCanceled
	case errors.Is(ctx.Err(), context.DeadlineExceeded):
		return wakeOutcomeTimeout
	default:
		return wakeOutcomeError
	}
}
