// Package proxy is the core of the interceptor: a thin, tenant-aware reverse
// proxy that sits behind Traefik and in front of the inference router/engine.
//
// M1 implemented the forward-then-inspect streaming tee. M3 (this milestone)
// wires client-abort detection and its billing contract:
//   - read trusted identity headers (does NOT authenticate)
//   - forward to the Atlas-injected X-Saturn-Upstream backend (the routing
//     authority; fail closed when absent/malformed — phoebe never guesses)
//   - force stream_options.include_usage=true on every streaming request
//   - stream each SSE chunk to the client immediately (per-chunk flush, never
//     buffer-then-forward), capturing the trailing usage block and finish_reason
//     as the bytes pass through
//   - detect client disconnect by reading the request context at finalization
//     (captureReader.finish reads ctx.Err()), so the emitted event has
//     Aborted=true without a separate watcher goroutine racing the body Close
//   - capture the engine-reported model name from the response body as the
//     stable price key (Event.Model), distinct from the routing resource id
//   - always bill authoritative engine usage even when the client aborted;
//     without usage, retain a zero-charge raw attempt for reconciliation
package proxy

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"mime"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/saturncloud/phoebe/internal/admission"
	"github.com/saturncloud/phoebe/internal/capture"
	"github.com/saturncloud/phoebe/internal/config"
	"github.com/saturncloud/phoebe/internal/identity"
	"github.com/saturncloud/phoebe/internal/iolog"
	"github.com/saturncloud/phoebe/internal/logging"
	"github.com/saturncloud/phoebe/internal/metering"
)

const (
	// requestIDHeader is the public request-correlation header. It is never trusted
	// as billing_event's idempotency key: clients can choose and replay it.
	requestIDHeader = "X-Request-Id"

	// clientRequestIDLimit is an exclusive byte bound. The persisted column is
	// VARCHAR(255), so rejecting 255-byte and larger caller values before any
	// upstream work makes the storage constraint unreachable from untrusted input.
	clientRequestIDLimit = 255
)

// validClientRequestID accepts the conventional HTTP identifier alphabet:
// printable ASCII, strictly shorter than clientRequestIDLimit bytes. Empty is
// valid because Phoebe generates the trusted attempt id when the caller omits
// this optional correlation value.
func validClientRequestID(value string) bool {
	if len(value) >= clientRequestIDLimit {
		return false
	}
	for i := 0; i < len(value); i++ {
		if value[i] < 0x20 || value[i] > 0x7e {
			return false
		}
	}
	return true
}

func identityEncodingAllowed(value string) bool {
	identitySeen := false
	wildcardExcluded := false
	for _, item := range strings.Split(value, ",") {
		parts := strings.Split(item, ";")
		coding := strings.ToLower(strings.TrimSpace(parts[0]))
		quality := 1.0
		for _, parameter := range parts[1:] {
			keyValue := strings.SplitN(strings.TrimSpace(parameter), "=", 2)
			if len(keyValue) == 2 && strings.EqualFold(strings.TrimSpace(keyValue[0]), "q") {
				parsed, err := strconv.ParseFloat(strings.TrimSpace(keyValue[1]), 64)
				if err != nil || parsed < 0 || parsed > 1 {
					quality = 0
				} else {
					quality = parsed
				}
			}
		}
		switch coding {
		case "identity":
			identitySeen = true
			if quality <= 0 {
				return false
			}
		case "*":
			wildcardExcluded = quality <= 0
		}
	}
	return identitySeen || !wildcardExcluded
}

func hasOnlyIdentityContentEncoding(values []string) bool {
	for _, value := range values {
		for _, coding := range strings.Split(value, ",") {
			coding = strings.TrimSpace(coding)
			if coding != "" && !strings.EqualFold(coding, "identity") {
				return false
			}
		}
	}
	return true
}

// generateRequestID mints the internal billing-attempt id at Phoebe ingress.
// It is called exactly once per inbound inference request; retries and durable
// emitter redeliveries retain the resulting value on the same metering event.
func generateRequestID() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", err
	}
	return "phoebe-" + hex.EncodeToString(b[:]), nil
}

// Server is the interceptor HTTP server.
type Server struct {
	settings *config.Settings
	log      *logging.Logger
	emitter  metering.Emitter

	// ioPolicy gates M5 body capture (opt-in + sampling). ioSink receives the
	// captured Records. Both default to the inert pair (deny-all policy +
	// NopSink) when not supplied, so the hot path is unchanged unless I/O
	// logging is explicitly wired in main.go.
	ioPolicy     iolog.Policy
	ioSink       iolog.Sink
	ioMaxBodyLen int

	// waker triggers a shared base graph's 0->1 scale-up on a cold response,
	// for the shared serverless mode. nil (the default) = wake disabled: a cold
	// response passes straight through to the client, exactly as before. Set via
	// WithWaker when shared serving is enabled.
	waker       Waker
	wakeTimeout time.Duration

	// gateway wires the TF gateway resolution path ((org, body model=) →
	// tf_model → identity + upstream). nil (the default) = gateway disabled:
	// gateway-marked requests fail closed with 503. Set via WithGateway.
	gateway *gatewayRoute

	// orgHosts wires the org-host path (orghost.go, issue #71). nil = org
	// hosts off: org-host-marked requests fail closed with 503.
	orgHosts *orgHostRoute

	// videos hands the org host's /v1/videos requests to phoebe-videos.
	// nil = video generation off on this cluster: local video requests
	// answer 404 (a create for an endpoint on another cluster is still
	// forwarded). Set via WithVideos.
	videos *videosRoute

	// admitter is the distributed shared-inference physical-capacity gate. nil means
	// the feature is disabled. It runs only after trusted org/model resolution
	// and model binding, and before any engine request.
	admitter admission.Admitter

	// These sampledErrorLog samplers aggregate the recurring per-request
	// admission error logs — gate-unavailable bypasses, lease renewals, and
	// the settlement/cold-hold release failures — so a store outage cannot
	// flood one ERROR per request (see sampledErrorLog).
	admissionBypassLog, leaseRenewalLog                        sampledErrorLog
	admissionOOMBypassLog                                      sampledErrorLog
	admissionReleaseFallbackLog, admissionCompletionReleaseLog sampledErrorLog
	admissionPrefillReleaseLog, admissionUpstreamReleaseLog    sampledErrorLog
	admissionColdHoldReleaseLog                                sampledErrorLog
	// requestBufferFullLog samples the WARN logged when a request is refused
	// because the replica request-buffer budget is full (D43), so a
	// saturated replica does not also flood its logs.
	requestBufferFullLog sampledErrorLog

	// graphCapacity supplies the per-graph admission capacity Atlas publishes
	// (B8). nil = none published (no registry resolver wired).
	graphCapacity graphCapacitySource
	// graphCapacityPair supplies both capacities from one registry read, so
	// one request never pairs values from two registry states. nil falls
	// back to graphCapacity's two separate reads.
	graphCapacityPair graphCapacityPairSource

	// requestBuffers is the replica-wide request-body budget (Q6).
	requestBuffers requestBufferBudget

	// responseBuffers and dedicatedHolds are the replica-wide state behind the
	// gateway protection bounds (see protection.go).
	responseBuffers responseBufferBudget
	// dedicatedHolds counts, per dedicated endpoint, the requests this replica
	// is holding while that endpoint starts from zero
	// (protection.maxDedicatedColdHoldsPerEndpoint). Per replica is the right
	// scope: what the cap protects is this process's goroutines and buffered
	// request bodies. Per endpoint keeps one tenant's burst at a cold endpoint
	// from using up every other dedicated endpoint's holds.
	dedicatedHolds keyedHolds

	// sessionsInFlight counts the requests in flight per Dynamo session value
	// (maxInFlightPerSessionValue).
	sessionsInFlight keyedHolds

	// topology annotates usage events with the graph's published topology
	// revision and region (WithTopology). nil = not annotated.
	topology TopologyLookup

	// metrics is non-nil only when settings.MetricsAddr is set (metrics.go).
	metrics *metrics
}

func (s *Server) WithAdmitter(a admission.Admitter) *Server { s.admitter = a; return s }

// WithMeteringHealth adds the metering buffer metrics. A no-op with metrics off.
func (s *Server) WithMeteringHealth(h MeteringHealth) *Server {
	if s.metrics != nil {
		s.metrics.registry.MustRegister(newMeteringCollector(h))
	}
	return s
}

// New constructs a Server from its dependencies. I/O logging is OFF: the policy
// denies every request and the sink is a NopSink, so no bodies are buffered.
// Use NewWithIOLog to enable M5 body capture.
func New(s *config.Settings, log *logging.Logger, emitter metering.Emitter) *Server {
	var m *metrics
	if s.MetricsAddr != "" {
		m = newMetrics()
	}
	return &Server{
		metrics:  m,
		settings: s,
		log:      log,
		emitter:  emitter,
		// denyAllPolicy + NopSink = logging fully inert; ShouldLog is never true
		// so no request ever buffers a body. This is the fail-closed default.
		ioPolicy:     denyAllPolicy{},
		ioSink:       iolog.NopSink{},
		ioMaxBodyLen: iolog.DefaultMaxBodyBytes,
	}
}

// NewWithIOLog constructs a Server with M5 I/O logging wired in. policy decides
// per request whether to capture bodies; sink receives the Records. maxBodyLen
// caps the buffered response-body copy (<=0 uses the default). When logging is
// disabled, callers pass denyAllPolicy/NopSink via New instead.
func NewWithIOLog(s *config.Settings, log *logging.Logger, emitter metering.Emitter,
	policy iolog.Policy, sink iolog.Sink, maxBodyLen int) *Server {
	srv := New(s, log, emitter)
	if policy != nil {
		srv.ioPolicy = policy
	}
	if sink != nil {
		srv.ioSink = sink
	}
	if maxBodyLen > 0 {
		srv.ioMaxBodyLen = maxBodyLen
	}
	return srv
}

// defaultWakeTimeout is used when a waker is wired without an explicit
// timeout (see config.DefaultWakeTimeout for why it is 300s).
const defaultWakeTimeout = config.DefaultWakeTimeout

// WithWaker enables wake-from-zero. The normal proxy transport sends one
// metered request. If and only if that response proves the endpoint is cold,
// the transport suppresses it, wakes the endpoint, and retries once. Every
// non-cold first response is returned without replay. A timeout <= 0 uses the
// default.
func (s *Server) WithWaker(waker Waker, timeout time.Duration) *Server {
	s.waker = waker
	s.wakeTimeout = timeout
	if s.wakeTimeout <= 0 {
		s.wakeTimeout = defaultWakeTimeout
	}
	return s
}

// denyAllPolicy is the default Policy when I/O logging is off: ShouldLog is
// always false, so the proxy never buffers a request or response body. Keeping
// this as a real Policy (rather than a nil check on the hot path) means the
// gate is a single uniform call site.
type denyAllPolicy struct{}

func (denyAllPolicy) ShouldLog(identity.Identity, string) bool { return false }

// Handler returns the http.Handler for the interceptor.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/healthz", s.handleHealth)
	if s.metrics != nil {
		mux.HandleFunc("/", s.metrics.instrument(s.handleProxy))
	} else {
		mux.HandleFunc("/", s.handleProxy)
	}
	return mux
}

func (s *Server) handleHealth(w http.ResponseWriter, _ *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte("ok\n"))
}

// handleProxy is the single capture point: identity → X-Saturn-Upstream target,
// with the streaming tee capturing usage as the response flows to the client.
//
// Abort detection (M3): the captureReader reads r.Context().Err() at
// finalization (finish()) to decide Aborted — no separate watcher goroutine.
// ReverseProxy cancels the upstream request context on client disconnect, which
// fails the body reads and triggers Close(); by the time finish() runs, ctx.Err()
// is non-nil, so onDone sees Aborted=true. The once-guard in finish() ensures
// onDone fires exactly once regardless of whether EOF or Close reaches it first.
func (s *Server) handleProxy(w http.ResponseWriter, r *http.Request) {
	r = r.WithContext(withRequestStart(r.Context(), time.Now()))
	id := identity.FromRequest(r)
	if id.OrgHost {
		// Org-host requests answer every retryable 503 (wake, cold holds,
		// request-buffer budget) with the full OpenAI error object. Set
		// before any context is derived, so every later one inherits it.
		r = r.WithContext(withOrgHostErrors(r.Context()))
	}
	// The legacy quota headers feed only a log diagnostic on the admission path
	// (R8 cutover); record their presence now, because the strip below removes
	// them. Without an admitter the diagnostic can never fire, so skip the
	// lookups.
	legacyEnvelope := s.admitter != nil && legacyQuotaHeadersPresent(r.Header)
	// X-SATURN-* STRIP (ruling Q-R8STRIP2): no X-Saturn-* header reaches the
	// upstream. Identity is parsed above; below this point the handler decides
	// only on that parsed identity, never on a raw X-Saturn-* header. The strip
	// removes every X-Saturn-* request header (trusted, edge-contract, retired
	// or unknown) from the request every forward is cloned from: the gateway
	// route, the header-routed shared and dedicated routes, and both attempts on
	// a cold wake path. Traefik strips the same namespace first
	// (an enumerated list rendered by saturn-k8s); this is phoebe's backstop.
	//
	// Trailers need a different mechanism. The net/http server fills in
	// r.Trailer only when the body is read to EOF, which happens after this
	// point, so an entry-time strip of r.Trailer would be undone.
	// wrapTrailerStrip makes the body reader strip r.Trailer at EOF, and every
	// upstream proxy strips the outbound request's Trailer map again before it
	// is sent (newUpstreamProxy).
	//
	// Before the strip, count the X-Saturn-* names that are neither trusted
	// nor edge-contract identity headers. The edge should already have removed
	// them, so a non-zero count means its strip may be incomplete. Only the
	// count is logged; client-chosen names and values are not.
	if n := identity.CountUnexpectedSaturnHeaders(r.Header); n > 0 {
		s.log.Debug.Printf("%d untrusted X-Saturn-* header name(s) present at proxy entry (edge strip may be incomplete)", n)
	}
	identity.StripSaturnHeaders(r.Header)
	wrapTrailerStrip(r)
	clientRequestID := r.Header.Get(requestIDHeader)
	if !validClientRequestID(clientRequestID) {
		// Do not log or echo the untrusted value: it can be large or contain
		// terminal-confusing bytes. Most importantly, reject before gateway
		// resolution, waking, or forwarding so an invalid correlation field can
		// never produce served-but-unpersistable usage.
		s.log.Warn.Printf("rejecting invalid %s (must be printable ASCII and fewer than %d bytes)",
			requestIDHeader, clientRequestIDLimit)
		http.Error(w, "invalid X-Request-Id", http.StatusBadRequest)
		return
	}
	// GATEWAY PROTECTION: per-request resource bounds for EVERY route (see
	// protection.go). The request context is replaced by one this handler can
	// cancel with a cause: maxStreamDuration ends the request outright, and
	// the stall guard ends it when the client stops reading. Every consumer
	// below — the upstream forward, wake holds, admission lease renewal and
	// the capture reader's abort detection — reads this context.
	prot := s.protection()
	ctx, cancel := context.WithCancelCause(r.Context())
	defer cancel(nil)
	// rawW is the connection's own ResponseWriter. http.MaxBytesReader needs
	// it (not the guard) to reach net/http's unexported requestTooLarge hook,
	// which marks the connection to close after an oversize body's 413.
	rawW := w
	// When maxStreamDuration fires, cancelling the context is not enough on
	// its own: a request-body read (io.ReadAll of a trickled body) blocks in a
	// connection read that never observes the context. Setting the
	// connection's read deadline to now fails that read, so the handler
	// returns within the bound. The cause is set first, so the failed read is
	// answered as a max-duration expiry (writeRequestBodyError). The deadline
	// is set only while this handler runs (handlerDone), so it can never reach
	// the next request on a keep-alive connection; net/http also resets the
	// read deadline before reading each request. A writer that cannot set
	// deadlines (http.ErrNotSupported, e.g. a test recorder) is ignored.
	var maxDurationMu sync.Mutex
	handlerDone := false
	maxDuration := time.AfterFunc(prot.MaxStreamDuration, func() {
		maxDurationMu.Lock()
		defer maxDurationMu.Unlock()
		if handlerDone {
			return
		}
		cancel(errMaxStreamDuration)
		_ = http.NewResponseController(rawW).SetReadDeadline(time.Now())
	})
	defer func() {
		maxDuration.Stop()
		maxDurationMu.Lock()
		handlerDone = true
		maxDurationMu.Unlock()
	}()
	// A video content download stops the timer once it is checked (the one
	// exemption, exemptFromMaxStreamDuration).
	ctx = withMaxStreamDurationExempt(ctx, func() { maxDuration.Stop() })
	r = r.WithContext(ctx)
	stallGuard := newStallGuardWriter(w, prot.StreamStallTimeout, cancel)
	w = stallGuard
	// Re-arm once more when the handler returns (deferred, so it also runs on
	// early returns and on ReverseProxy's abort panic). net/http writes the
	// final chunk, the chunked terminator and the last flush in finishRequest,
	// after the handler, through no guarded method; without this they would
	// run on the deadline the last guarded write armed, which may already
	// have expired during a long upstream idle. net/http clears the write
	// deadline right after finishRequest (conn.serve), so this never reaches
	// the next request on a keep-alive connection.
	defer stallGuard.arm()

	// One body ceiling for EVERY route — shared,
	// gateway, header-routed dedicated and control routes alike — installed
	// before anything reads the body (gateway resolution, model binding, the
	// usage-preference read and the include_usage rewrite all buffer it
	// whole). Gateway-wide by ruling: it protects phoebe's own memory, which
	// every tenant shares.
	//
	// The one exception keeps the existing fail-closed answers on the gateway
	// path: a gateway-marked request when gateway resolution is not
	// configured (503) or when the trusted org is missing (403) gets that
	// answer, not a 413, so a broken gateway or ForwardAuth is reported as
	// what it is. resolveGateway (and the route and preflight checks before
	// it) never read the body in either case, so leaving it unbounded there
	// is safe. Every other request is bounded here before anything reads it.
	gatewayFailsClosed := id.Gateway && (s.gateway == nil || id.OrgID == "")
	if !gatewayFailsClosed && !boundRequestBody(w, rawW, r, prot.MaxRequestBodyBytes) {
		return
	}
	// Every body byte counts against the replica-wide request-buffer budget
	// until this request finishes (Q6, the request-side twin of the
	// response-buffer total): a declared Content-Length is reserved up front,
	// a chunked body as it arrives. A full budget is answered 503 +
	// Retry-After.
	if !gatewayFailsClosed && r.Body != nil && r.Body != http.NoBody {
		budgeted, err := s.requestBuffers.wrap(r.Body, prot.MaxRequestBufferBytesTotal, r.ContentLength)
		if err != nil {
			// Refused before the attempt id is minted below: mint one for the
			// response so this 503 carries X-Request-Id like every other
			// retryable refusal. Nothing is forwarded or metered.
			refusalID, _ := generateRequestID()
			s.logRequestBodyError("request-buffer budget", refusalID, err)
			writeRequestBodyError(w, r, refusalID, err)
			return
		}
		r.Body = budgeted
		defer budgeted.release()
	}

	// GATEWAY RESOLUTION (TF single-host gateway): a request the trusted
	// middleware marked X-Saturn-Gateway carries NO per-resource routing
	// headers — phoebe itself resolves the (org, body model=) pair to the
	// tf_model row and fills in ResourceID / BaseModel / Adapter / ServingMode
	// / ServedModel / Upstream on the identity, after which this handler runs
	// UNCHANGED: the billing gate, upstream parse, wake, and metering treat the
	// request exactly like a header-routed one. resolveGateway fails closed
	// (403/400/404/503, generic bodies) and has then already written the
	// response. Non-gateway requests skip this entirely — today's header-routed
	// behavior, byte for byte.
	// Authorize on a CANONICAL path only. The gates below decide on the decoded
	// path while the reverse proxy forwards the raw target, so a request whose
	// raw target is not byte-identical to its decoded form is refused outright
	// rather than authorized as one string and forwarded as another (see
	// canonicalRequestPath).
	routePath, pathCanonical := canonicalRequestPath(r.URL)
	// ORG HOST (issue #71): <label>-inference.<domain>, one org's dedicated
	// endpoints. Checked FIRST, so an org-host mark together with any other
	// route's mark is refused rather than handled as the other route.
	// serveOrgHost resolves the endpoint from the registry and fills id from
	// the row; on true the request continues down the dedicated path below
	// exactly like a per-endpoint route.
	if id.OrgHost {
		if !s.serveOrgHost(w, r, &id, routePath, pathCanonical) {
			return
		}
	} else if id.EndpointScopePresent {
		// The endpoint scope is stamped only by the org-host ForwardAuth and
		// blanked on every other route; anywhere else the edge is broken.
		s.log.Error.Printf("refusing %s on a request that is not an org-host request (edge contract broken)", identity.HeaderEndpointScope)
		writeClientError(w, "", http.StatusForbidden, orgHostConflictingRoute)
		return
	}
	// Only an inference request does engine work that can be billed. Control
	// routes (GET/HEAD /health, /live, /v1/models[/<id>]) and OPTIONS
	// preflights are forwarded but write no billing row: a successful one
	// carries no usage block, and the rater rightly reads a successful
	// attempt without usage as unbilled work (UNEXPLAINED MISSING-USAGE).
	// Computed after the org-host step, which is the only place id.Task is
	// set: a rerank endpoint's POST /v1/rerank is metered like embeddings.
	metered := r.Method == http.MethodPost && taskInferencePathAllowed(id.Task, routePath)

	if id.Gateway {
		// GET /v1/models (issue #109) is answered here, from the registry,
		// before the inference-only gate below; every other method on it
		// keeps that gate's 404 (serveGatewayModels).
		if pathCanonical && routePath == "/v1/models" {
			s.serveGatewayModels(w, r, id)
			return
		}
		if !pathCanonical || !gatewayRequestAllowed(r.Method, routePath) {
			s.log.Warn.Printf("gateway: refusing route outside public inference surface method=%s raw_path=%q canonical=%v org_id=%q",
				r.Method, r.URL.RawPath, pathCanonical, id.OrgID)
			writeClientError(w, "", http.StatusNotFound, gatewayUnknownPath)
			return
		}
		// Preflight is answered LOCALLY: phoebe writes 204 and no OPTIONS is
		// ever forwarded, so no Dynamo response data (Allow enumeration, body,
		// extension headers) can reach the caller through this method.
		//
		// Phoebe deliberately emits NO Access-Control-* headers here. Browser-
		// origin clients are NOT a supported gateway client — Atlas proxies
		// them server-side (pdc/managers/token_factory.py proxy_inference_chat)
		// — so the 204 exists only so a preflight does not 404. Emitting a
		// permissive allow-origin would be a security-posture change and is
		// deliberately not made here. TestGatewayPreflightEmitsNoCORSHeaders
		// pins the non-support so it stays a decision rather than an accident.
		if r.Method == http.MethodOptions {
			if id.OrgID == "" {
				writeClientError(w, "", http.StatusForbidden, gatewayForbidden)
				return
			}
			w.WriteHeader(http.StatusNoContent)
			return
		}
		if !s.resolveGateway(w, r, &id) {
			return
		}
	}

	// Serving-metadata coherence is enforced by the model-binding route gate
	// below (phoebe#50), which is the single checker: it validates the mode,
	// binds the body to the injected allow-list, fails malformed modes and
	// allow-list-less shared routes closed with 404, and restricts unbound
	// dedicated routes to the inference POST surface. The earlier standalone
	// coherence gate was removed in the #50×#51 merge because it predated
	// bound dedicated routes (mode ""|"dedicated" WITH a served model is the
	// legitimate #50 shape, not an inconsistency).

	// Billing-identity gate: fail closed if we lack what we need to attribute
	// consumption. A billing product must not serve traffic it can't bill — a
	// missing identity header means the edge contract is broken (auth-server
	// not emitting it, or Traefik not allowlisting it), not a normal request.
	// Report every missing field at once so the misconfiguration is obvious.
	if missing := missingBillingFields(id); len(missing) > 0 {
		s.log.Warn.Printf("rejecting unbillable request: missing %s (request_id=%s)",
			strings.Join(missing, ", "), r.Header.Get(requestIDHeader))
		http.Error(w, "missing required billing identity: "+strings.Join(missing, ", "),
			http.StatusBadRequest)
		return
	}
	// The identity is now complete and trusted (header-routed: stamped by Atlas
	// and the edge; gateway: resolved above), so its resource id and serving
	// mode are safe metric labels. Nothing earlier is.
	recordFrom(r.Context()).bind(id)

	// Never use the public X-Request-Id as billing_event's primary key: clients
	// can replay it. Mint a fresh attempt id after the billing identity gate and
	// before any forwarding. The one value is then captured by all retries and
	// by the metering event's at-least-once delivery path.
	requestID, err := generateRequestID()
	if err != nil {
		// crypto/rand failing means we cannot mint the billing key; fail closed
		// rather than serve an unbillable request.
		s.log.Error.Printf("generate request id: %v", err)
		http.Error(w, "internal error", http.StatusInternalServerError)
		return
	}
	// Replace, never preserve, the client correlation id on the engine-facing
	// request. The response echoes this authoritative id for support/billing
	// correlation, retaining the existing API shape.
	r.Header.Set(requestIDHeader, requestID)

	// The forward target comes ONLY from the X-Saturn-Upstream header that Atlas
	// injected on this deployment's per-subdomain route (see identity.HeaderUpstream).
	// phoebe makes no routing decision of its own — it forwards to the address on
	// the envelope. FAIL CLOSED: an absent or unparseable upstream is refused, never
	// forwarded to a default or a guess. There is no other source of a target, so
	// misrouting authenticated traffic is structurally impossible, not just avoided.
	upstream, err := parseUpstreamHeader(id.Upstream)
	if err != nil {
		// No usable upstream on a request that passed auth. Either the route wasn't
		// built for phoebe (misconfiguration) or the header was stripped — refuse,
		// don't invent a target. Log loudly with the resource for diagnosis.
		s.log.Error.Printf("refusing %q: %v (resource_id=%q)", identity.HeaderUpstream, err, id.ResourceID)
		http.Error(w, "no upstream for this request", http.StatusBadGateway)
		return
	}

	// Resolve the serving graph ONCE, here, so every downstream consumer (the wake
	// target and the metering event) reads one value rather than deriving its own.
	// The gateway path already set it from tf_model.graph_k8s_name; the header path
	// has no such header, so it is derived from the upstream host the middleware
	// stamped (<graph>-frontend.<ns>.svc...). Best-effort: an underivable graph
	// leaves this empty, which is valid and never affects billing.
	if id.GraphK8sName == "" {
		id.GraphK8sName = graphFromUpstreamHost(upstream.Host)
	}
	// Snapshot the serving graph's topology now, at request time: the usage
	// event records the topology that served the request, even if Atlas
	// publishes a new revision or tears the graph down before it completes.
	if s.topology != nil {
		topo, ok := s.topology.Lookup(id.GraphK8sName)
		r = r.WithContext(withTopologySnapshot(r.Context(), id.GraphK8sName, topo, ok))
	}

	// M5 I/O-logging gate — computed ONCE. Everything that adds hot-path cost
	// (capturing the request body, buffering the response) is guarded by this
	// single boolean. When false (the default, and the common case), the proxy
	// behaves exactly as it did before M5: no extra read, no extra allocation.
	shouldLog := s.ioPolicy.ShouldLog(id, requestID)

	// Capture the ORIGINAL client request body for fidelity — BEFORE
	// forceIncludeUsage rewrites it. We log what the tenant actually sent, not
	// phoebe's internal include_usage injection: when a tenant is debugging a
	// bad response, "what did my client send?" is the useful question, and the
	// rewrite is an implementation detail they never wrote. captureRequestBody
	// reads the body once and restores it so forceIncludeUsage re-reads the
	// same bytes (no double-read). Only runs when shouldLog is true.
	var reqBody string
	var reqTruncated bool
	var startTime time.Time
	if shouldLog {
		startTime = time.Now()
		// Cap the LOGGED request-body copy at the same bound as the response copy
		// (s.ioMaxBodyLen) — an uncapped body flows into to_tsvector and fails the
		// INSERT past ~1 MiB. The forwarded request keeps the full body.
		var reqOrigLen int
		reqBody, reqTruncated, reqOrigLen, err = captureRequestBody(r, s.ioMaxBodyLen)
		if err != nil {
			s.logRequestBodyError("capture request body", requestID, err)
			writeRequestBodyError(w, r, requestID, err)
			return
		}
		// Hard truncation is intentional (an uncapped body fails the to_tsvector
		// INSERT), but make it OBSERVABLE: an operator should be able to see that
		// a captured body was cut, and by how much.
		if reqTruncated {
			s.log.Warn.Printf("iolog: request body truncated for capture request_id=%s (%d → %d bytes)",
				requestID, reqOrigLen, s.ioMaxBodyLen)
		}
	}

	// SUBDOMAIN ROUTE AND MODEL BINDING: first restrict the resource URL to the
	// explicit public inference surface, then assert the request-body `model=`
	// is one the subdomain-authorized resource may serve, fail closed on mismatch.
	// atlas-auth authorized the caller for this subdomain/resource; Dynamo routes
	// on the body `model=` and both shared and dedicated graphs can front several
	// served names behind one upstream. The route gate runs for EVERY
	// header-routed request — an allow-listed route gets the full bound surface
	// (boundRequestAllowed), a route with NO injected allow-list gets only the
	// meterable inference POST surface (unboundRequestAllowed), and a shared
	// route with no allow-list is refused outright (nothing binds model=, so any
	// model on the shared graph would be reachable), and a route whose trusted
	// serving mode is absent or anything but "dedicated" or "shared" (a
	// producer-side bug; Atlas stamps it on every Token Factory route, ruling
	// #19, and identity.FromRequest reads it verbatim) is likewise refused
	// outright — no branch below may guess what a malformed
	// mode meant. Runs BEFORE
	// forwarding so a bad route never reaches the engine. Reads the body once and
	// restores it for forceIncludeUsage.
	//
	// GATEWAY requests skip this check — THE PATHS DIVERGE HERE: on the
	// subdomain path Atlas authorizes a resource and injects its allow-list,
	// and this check binds the body to it; on the gateway path there is no
	// injected allow-list — resolveGateway looked the body's model= up UNDER
	// THE ORG, so resolution IS the binding (id.ServedModel was set FROM the
	// resolved request model; re-checking it against itself would be a
	// tautology).
	wakeServedModel := id.ServedModel
	if !id.Gateway {
		allowed := pathCanonical
		switch {
		case !identity.ValidServingMode(id.ServingMode):
			// Malformed serving mode (an Atlas producer bug — a present header is
			// read verbatim, never normalized). Refuse with the same generic 404 as
			// every other unauthorized route: falling through to the dedicated
			// branch would forward the inference POST surface to a possibly
			// shared graph with no model binding, and with an allow-list present
			// the shared policy below would still be skipped. Guessing the
			// intended mode from a malformed value is exactly the fail-open this
			// gate exists to prevent. An absent header is also refused, because
			// identity.FromRequest applies no default (ruling #19) and the empty
			// string is not a serving mode.
			//
			// This branch logs its own ERROR (not the generic WARN below) so the
			// most likely cutover failure — a route Atlas never stamped, or a
			// PHOEBE_TRUSTED_HEADERS rendering that omits the header — is visible
			// as itself rather than as an ordinary unauthorized path. The client
			// still gets the same generic 404.
			if id.ServingMode == "" {
				s.log.Error.Printf("model-binding: refused request_id=%s resource_id=%s: %s absent or untrusted (ruling #19: Atlas must stamp it on every route; check the restamp_dedicated_serving_mode script run and that PHOEBE_TRUSTED_HEADERS includes it)",
					requestID, id.ResourceID, identity.HeaderServingMode)
			} else {
				s.log.Error.Printf("model-binding: refused request_id=%s resource_id=%s: malformed %s=%q (Atlas producer bug)",
					requestID, id.ResourceID, identity.HeaderServingMode, id.ServingMode)
			}
			http.Error(w, "not found", http.StatusNotFound)
			return
		case id.ServedModel != "":
			allowed = allowed && boundRequestAllowed(r.Method, routePath, id.ServedModel, id.Task)
		case id.ServingMode == identity.ServingModeShared:
			// Shared route with no injected allow-list: there is nothing to
			// bind the request-body model= against, so model= could select any
			// tenant's model on the shared graph. A real shared route always
			// carries the header (identity.HeaderServedModel) — absent means
			// misconfiguration, and misconfiguration fails closed.
			allowed = false
		default:
			// Dedicated route with no injected allow-list (legacy/unconfigured).
			// Escalation 4 (PR #50): it must not forward Dynamo's graph-wide
			// surfaces — the unfiltered model list, graph-wide readiness,
			// metrics, docs — which is exactly the disclosure the bound-route
			// machinery closes. Only the inference POST surface (and the local
			// preflight that precedes it) stays reachable; Atlas's middleware
			// injecting the header restores the full bound surface.
			allowed = allowed && unboundRequestAllowed(r.Method, routePath)
		}
		if !allowed {
			s.log.Warn.Printf("model-binding: refused request_id=%s resource_id=%s raw_path=%q canonical=%v serving_mode=%q (route not authorized for resource)",
				requestID, id.ResourceID, r.URL.RawPath, pathCanonical, id.ServingMode)
			http.Error(w, "not found", http.StatusNotFound)
			return
		}
	}
	// Bound-route preflight is answered LOCALLY, mirroring the gateway branch
	// above: OPTIONS is never forwarded, so Dynamo's graph-wide admin surface
	// cannot answer a preflight with an Allow enumeration or a body. This sits
	// AFTER the route gate, so an unauthorized path still 404s rather than
	// getting a 204. It is NOT gated on ServedModel != "" — a route with no
	// injected allow-list must not forward OPTIONS either.
	if !id.Gateway && r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if id.ServedModel != "" && !id.Gateway && r.Method == "POST" {
		body, rerr := readAndRestoreBody(r)
		if rerr != nil {
			s.logRequestBodyError("model-binding: read request body", requestID, rerr)
			writeRequestBodyError(w, r, requestID, rerr)
			return
		}
		switch result := checkModelBinding(body, id.ServedModel); result {
		case bindingMismatch, bindingUnparseable:
			// Fail closed: the request names a model this resource is not
			// authorized to serve (or one we cannot verify). Log with the
			// resource for forensics; do NOT echo the attempted model to the
			// caller (no oracle for probing which models exist on the graph).
			// A body that is not valid JSON at all is answered 400 (it says
			// nothing about models); every other refusal stays 403 with a
			// message that names no model (Hugo, gateway-admission Q64).
			if result == bindingUnparseable && !validJSON(body) {
				s.log.Warn.Printf("model-binding: refused request_id=%s resource_id=%s (body is not valid JSON)",
					requestID, id.ResourceID)
				writeClientError(w, requestID, http.StatusBadRequest, bindingInvalidJSON)
				return
			}
			s.log.Warn.Printf("model-binding: refused request_id=%s resource_id=%s (model not authorized for resource)",
				requestID, id.ResourceID)
			writeClientError(w, requestID, http.StatusForbidden, bindingModelNotAuthorized)
			return
		case bindingOK:
			wakeServedModel, _ = extractRequestModel(body)
		}
	}
	// Capture the original response preference only for an authorized inference
	// request, before shared-request preparation or the billing rewrite changes
	// stream_options. Control routes and rejected requests never need their body
	// read for this purpose.
	var clientUsage streamUsagePreference
	if r.Method == http.MethodPost && taskInferencePathAllowed(id.Task, routePath) {
		clientUsage, err = clientRequestedStreamUsage(r)
		if err != nil {
			s.logRequestBodyError("read streaming usage preference", requestID, err)
			writeRequestBodyError(w, r, requestID, err)
			return
		}
	}
	// SHARED REQUEST POLICY + DISTRIBUTED ADMISSION. Trusted Dynamo hints and
	// cache isolation are enforced for every shared request ON THE MODEL-BEARING
	// INFERENCE SURFACE — the block reserves output tokens against a body model=
	// and rewrites the body, both meaningless for a GET/HEAD. Shared GET/HEAD
	// control routes (/health, /live, /v1/models[/<id>], authorized by the route
	// gate above) fall through to the normal forward, where the readiness
	// sanitizer and model-list filters below apply. Scoping is fail-safe even
	// during an admission rollout with the distributed gate disabled: a client
	// could not self-promote precisely while the rollout switch is off, because
	// every model-bearing shared route still passes through here. Dedicated
	// endpoints own their engine and bypass both shared-pool mechanisms.
	var admitted *admission.Lease
	var responseCaptureInstalled atomic.Bool
	responseCaptureDone := make(chan struct{})
	// The shared surface only: id.Task is never set on a shared request, and
	// rerank is not in inferenceRequestPathAllowed, so it never reaches here.
	if id.ServingMode == identity.ServingModeShared && inferenceRequestPathAllowed(routePath) {
		sharedLane := admissionLaneForIdentity(s.settings.Admission, id)
		// Admission's fail-closed checks run whenever an admitter exists (an
		// admission store is configured) and either admission.enabled requires
		// the envelope on every shared request, or this request carries any
		// part of the trusted envelope (the owner-id anchor or a limit header).
		// Contract limits therefore engage whenever Atlas stamped them, with or
		// without operator tiers (ruling R12 clarification). Under
		// admission.enabled=false the store itself is consulted only when a
		// contract limit header is present (the Admit call below; a group
		// envelope engages it only when a group scope carries a rate limit);
		// a limit
		// header without the owner-id anchor still fails closed in
		// parseTrustedRateLimits. Only a shared request with NO envelope at all,
		// under admission.enabled=false, skips admission entirely: the
		// historical per-resource routes that never carried the policy contract.
		// Per-graph capacity Atlas published (B8) engages admission whenever an
		// admission store exists, like a contract limit — there is no
		// enablement gate (R12 clarification). It needs the trusted org (the
		// admitter keys every scope set on it), so a historical route that
		// does not stamp one keeps its old behavior rather than starting to 503.
		graphCapacity, graphRequestCapacity := s.publishedGraphCapacities(id.GraphK8sName)
		enforceAdmission := s.admitter != nil && (s.settings.Admission.Enabled || trustedPolicyEnvelopePresent(id) ||
			(graphCapacity.Any() && id.OrgID != ""))
		if id.OrgID == "" && enforceAdmission {
			// A missing organization is a broken trusted identity contract, not
			// a Valkey outage. Reject before deriving cache/scheduler tenancy so
			// it can never enter the admission fail-open path.
			s.log.Error.Printf("admission: missing trusted organization identity request_id=%s", requestID)
			http.Error(w, "shared inference identity unavailable", http.StatusServiceUnavailable)
			return
		}
		// During the admission-disabled compatibility window, historical
		// per-resource routes may not yet stamp OrgID. Preserve availability by
		// falling back to the resource (trustedTenant). The fallback applies
		// only when admission is not enforced: either admission.enabled=false
		// and no part of the trusted envelope is present, or no admission store
		// is configured. A request carrying any part of the envelope without an
		// OrgID is refused above (503).
		tenantIdentity := trustedTenant(id)
		var organizationLimits, ownerLimits admission.RateLimits
		var groupScopes []admission.GroupScope
		var graph string
		if enforceAdmission {
			// A structurally broken policy — limit headers without their
			// identity anchor, a malformed present value — fails closed, while
			// absent limit headers parse as unlimited (R4). Under
			// admission.enabled=true a request with no envelope at all also
			// fails closed here (errNoTrustedRateLimitPolicy).
			//
			// Published graph capacity alone (admission.enabled=false, no
			// envelope) needs no contract policy: the request is unlimited in
			// every contract scope, as it would be with no admission at all.
			if s.settings.Admission.Enabled || trustedPolicyEnvelopePresent(id) {
				var policyErr error
				organizationLimits, ownerLimits, policyErr = parseTrustedRateLimits(id)
				if policyErr != nil {
					s.log.Error.Printf("admission: invalid trusted rate-limit policy: %v", policyErr)
					if errors.Is(policyErr, errNoTrustedRateLimitPolicy) && legacyEnvelope {
						// Log-only diagnostic for the R8 cutover: the legacy headers
						// decide nothing, but their presence names the root cause.
						s.log.Warn.Printf("admission: legacy single-scope quota headers present without %s (removed by R8); legacy_envelope_present=true (pre-R8 producer; upgrade Atlas/Traefik) request_id=%s", identity.HeaderOwnerID, requestID)
					}
					http.Error(w, "shared inference policy unavailable", http.StatusServiceUnavailable)
					return
				}
			}
			// The group quota envelope is a separate fail-closed parse:
			// malformed, oversized, or over-count is a 503 with a loud log —
			// the fail-visible default (the system never silently drops one
			// group of a multi-group caller). Absent header → nil scopes.
			var groupErr error
			groupScopes, groupErr = parseTrustedGroupScopes(id)
			if groupErr != nil {
				s.log.Error.Printf("admission: invalid trusted group scope policy: %v request_id=%s", groupErr, requestID)
				http.Error(w, "shared inference policy unavailable", http.StatusServiceUnavailable)
				return
			}
			graph = id.GraphK8sName
			if graph == "" {
				graph = graphFromUpstreamHost(upstream.Host)
			}
			if graph == "" {
				// A degenerate upstream host (e.g. ":8000") cannot be bound to a
				// graph scope. Like a missing organization, this is a broken
				// trusted identity contract, not a Valkey outage: reject before
				// Admit so it can never enter the fail-open bypass below.
				s.log.Error.Printf("admission: cannot derive graph scope from upstream host %q request_id=%s", upstream.Host, requestID)
				http.Error(w, "shared inference identity unavailable", http.StatusServiceUnavailable)
				return
			}
		}
		body, rerr := readAndRestoreBody(r)
		if rerr != nil {
			writeRequestBodyError(w, r, requestID, rerr)
			return
		}
		if enforceAdmission {
			// The scaled graph capacity depends on how many workers are ready
			// (D54/D59). The body read above can take up to the stream
			// deadline, so read the limit again after it: the limit Admit
			// enforces is then as stale as the informer, not as old as the
			// body upload. If nothing is published now, keep the earlier
			// snapshot so the check stays tight. The per-request (per-worker)
			// capacity does not depend on ready workers (Q24); it is re-read
			// with the scaled one only so both still come from one registry
			// state.
			if fresh, freshRequest := s.publishedGraphCapacities(id.GraphK8sName); fresh.Any() {
				graphCapacity, graphRequestCapacity = fresh, freshRequest
			}
		}
		// The prompt-token estimate is taken from the client's original body
		// (admissionWork, below), before phoebe adds its cache-isolation and
		// scheduler metadata, which is forwarding overhead, not prompt text.
		// config.parse sets the R10 default (config.DefaultMaxOutputTokens);
		// this guard covers only hand-built Settings.
		defaultOutput := s.settings.Admission.DefaultMaxOutputTokens
		if defaultOutput <= 0 {
			defaultOutput = config.DefaultMaxOutputTokens
		}
		if routePath == "/v1/embeddings" {
			// Embeddings generate no tokens, so they reserve none beyond the
			// minimum of one that admission requires.
			defaultOutput = 1
		}
		estimate, ok := admissionWork(body, defaultOutput, routePath)
		if !ok {
			http.Error(w, "invalid shared inference request", http.StatusBadRequest)
			return
		}
		if routePath != "/v1/embeddings" && !estimate.OutputDeclared {
			// An undeclared max_tokens reserves no more than the tightest
			// contract generated-token limit divided by the output sequences
			// (admission charges output x sequences), so it is never rejected
			// for a default the client did not choose. The reservation is
			// clamped before prepareSharedDynamoRequest so the Dynamo output
			// hint still equals the reservation.
			contractLimits := []admission.RateLimits{organizationLimits, ownerLimits}
			for _, gs := range groupScopes {
				contractLimits = append(contractLimits, gs.Limits)
			}
			estimate.OutputTokens = undeclaredOutputReservation(estimate.OutputTokens, estimate.OutputSequences, contractLimits...)
		}
		// One admission-settings snapshot per request: the undeclared clamp
		// below and Admit both use it, so a live policy Replace between the
		// two cannot leave the clamped default over a newly lowered cap.
		admSettings := s.admitterSettings()
		if routePath != "/v1/embeddings" && enforceAdmission && !estimate.OutputDeclared {
			// The undeclared reservation must also fit every positive
			// reserved-KV and reserved-output cap admission will check
			// (operator tiers, the weighted lane share, published graph
			// capacity), or a client that sent no max_tokens could be
			// refused, or told to retry forever, for the default.
			// The graph's own cap here is the per-request (per-worker) one
			// (Q24): one request runs on one worker, so its default must fit
			// that, not the graph total.
			caps := admission.TightestReservedCaps(admSettings, admission.Request{
				Graph: graph, Organization: id.OrgID, Model: estimate.Model, GraphCapacity: graphRequestCapacity.Limits(),
			})
			estimate.OutputTokens = undeclaredOutputWithinCaps(estimate.OutputTokens, estimate.InputTokens, estimate.OutputSequences, caps.KV, caps.Output)
		}
		// An undeclared max_tokens is capped on the engine at the reservation
		// (R10: the documented default is both the user-visible cap and the
		// admission reservation). Embeddings generate nothing.
		capOutput := routePath != "/v1/embeddings" && !estimate.OutputDeclared
		body, tenant, rerr := prepareSharedDynamoRequest(body, tenantIdentity, estimate.OutputTokens, capOutput, sharedLane)
		if rerr != nil {
			http.Error(w, "invalid shared inference request", http.StatusBadRequest)
			return
		}
		replaceRequestBody(r, body)
		// Replace a client-supplied tenant header. Dynamo gives this header
		// precedence over every body salt, so it must come from trusted identity.
		r.Header.Set("X-Tenant-ID", tenant)
		r.Header.Set("X-Dynamo-Request-Priority", strconv.FormatInt(sharedLane.DynamoPriority, 10))
		r.Header.Set("X-Dynamo-Request-Strict-Priority", strconv.FormatInt(sharedLane.DynamoStrictPriority, 10))
		for _, header := range []string{
			"X-Dynamo-Worker-Instance-ID", "X-Dynamo-Prefill-Instance-ID",
			"X-Dynamo-DP-Rank", "X-Dynamo-Prefill-DP-Rank",
			// Dynamo 1.4 retains these aliases for compatibility.
			"X-Worker-Instance-ID", "X-Prefill-Instance-ID",
			"X-DP-Rank", "X-Data-Parallel-Rank", "X-Prefill-DP-Rank",
		} {
			r.Header.Del(header)
		}
		// Under admission.enabled=false a request whose envelope carries no
		// limit is unlimited in every scope, so it does not touch the store: no
		// Admit, no lease renewal, no completion. A group envelope engages the
		// store only when at least one group scope carries a rate limit; an
		// all-unlimited envelope enforces
		// nothing. Every fail-closed check above has already run.
		if enforceAdmission && graphCapacity.Any() {
			// Q24: the only "can never fit" (413) check, one request's KV
			// against one worker's, made before the shared counters so it does
			// not depend on how many workers are up right now.
			if rejected := graphFitRejection(graphRequestCapacity, estimate); rejected != nil {
				s.writeAdmissionErrorOutput(w, requestID, rejected, outputShape{
					hasOutput: routePath != "/v1/embeddings",
					declared:  routePath != "/v1/embeddings" && estimate.OutputDeclared,
					sequences: estimate.OutputSequences,
				})
				return
			}
		}
		if enforceAdmission && (s.settings.Admission.Enabled || organizationLimits.Any() || ownerLimits.Any() ||
			anyGroupScopeEnforced(groupScopes) || graphCapacity.Any()) {
			admitted, err = s.admitter.Admit(r.Context(), admission.Request{
				Graph: graph, Organization: id.OrgID, Owner: id.OwnerID, Model: estimate.Model,
				PrefillTokens: estimate.InputTokens, EstimatedInputTokens: estimate.InputTokens,
				ReservedOutputTokens: estimate.OutputTokens, OutputSequences: estimate.OutputSequences,
				Adapter: id.Adapter != "", OrganizationLimits: organizationLimits, OwnerLimits: ownerLimits,
				GroupScopes:   groupScopes,
				GraphCapacity: graphCapacity.Limits(),
				Settings:      &admSettings,
			})
			if err != nil {
				if errors.Is(err, admission.ErrInvalidIdentity) {
					// A broken trusted identity contract fails closed; only a
					// genuinely unavailable admission store may bypass.
					s.log.Error.Printf("admission: broken trusted identity request_id=%s: %v", requestID, err)
					http.Error(w, "shared inference identity unavailable", http.StatusServiceUnavailable)
					return
				}
				if errors.Is(err, admission.ErrUnavailable) {
					if admission.IsStoreOutOfMemory(err) {
						// Labelled apart from network unavailability: a full
						// shared Valkey (metering backlog) is a capacity
						// problem an operator fixes differently.
						s.admissionOOMBypassLog.logf(s.log, "admission: admission store out of memory (Valkey OOM); bypassing distributed gate for otherwise valid request_id=%s: %v", requestID, err)
					} else {
						s.admissionBypassLog.logf(s.log, "admission: distributed gate unavailable; bypassing for otherwise valid request_id=%s: %v", requestID, err)
					}
					admitted = nil
				} else {
					s.writeAdmissionErrorOutput(w, requestID, err, outputShape{
						hasOutput: routePath != "/v1/embeddings",
						declared:  routePath != "/v1/embeddings" && estimate.OutputDeclared,
						sequences: estimate.OutputSequences,
					})
					return
				}
			}
			if admitted != nil {
				// Losing the fairness store must not terminate otherwise authorized
				// inference. Metering is independent and still records actual usage.
				go admitted.KeepAlive(r.Context(), func(e error) {
					s.leaseRenewalLog.logf(s.log, "admission: lease renewal failed; bypassing distributed gate for running request_id=%s: %v", requestID, e)
				})
				// Safety net only for exits before an upstream response is attached.
				// Once ModifyResponse installs capture, its completion callback owns
				// settlement; racing it with Complete(0) could turn unknown usage into a
				// free request because lease settlement is first-writer-wins.
				defer func() {
					if responseCaptureInstalled.Load() {
						return
					}
					if e := admitted.Complete(context.WithoutCancel(r.Context()), 0); e != nil {
						s.admissionReleaseFallbackLog.logf(s.log, "admission: release fallback failed: %v", e)
					}
				}()
			}
		}
	}
	if clientUsage.stream && !identityEncodingAllowed(strings.Join(r.Header.Values("Accept-Encoding"), ",")) {
		http.Error(w, "identity response encoding is required for streaming inference", http.StatusNotAcceptable)
		return
	}
	// Shared and dedicated alike: tell Dynamo which conversation this is, so
	// its next turn reaches the engine that holds its cache.
	if r.Method == http.MethodPost && (routePath == "/v1/chat/completions" || routePath == "/v1/completions") {
		// The deferred release runs once the response has ended however it
		// ended: rp.ServeHTTP below returns, or panics on an abort, only when
		// the body is finished, and wake retries happen inside it.
		defer s.setDynamoSession(r, routePath, id)()
	}
	// Force streaming usage so we never under-bill a streamed response.
	if err := forceIncludeUsage(r); err != nil {
		s.logRequestBodyError("rewrite request body", requestID, err)
		writeRequestBodyError(w, r, requestID, err)
		return
	}
	if clientUsage.stream {
		// Phoebe must inspect the authoritative SSE bytes before forwarding them.
		// Force an identity upstream representation so capture and response
		// filtering cannot be bypassed by a client-controlled Accept-Encoding.
		r.Header.Set("Accept-Encoding", "identity")
	}

	rp := newUpstreamProxy(upstream)
	var wakeTransport *wakeRoundTripper
	// Wake is an interception around the normal metered proxy attempt. The first
	// non-cold response is returned directly and never replayed. Only a
	// recognized cold response is suppressed; after a bounded wake, the request
	// is retried once. Successful responses remain streaming because the
	// transport buffers only candidate 404/503 responses.
	if s.wakeEnabled(id) && taskInferencePathAllowed(id.Task, routePath) {
		// A wake route forwards through wakeUpstreamTransport, not the
		// upstreamTransport newUpstreamProxy set: it has the same connection
		// pool and also the short dial timeout, so a frontend that drops the
		// connection starts the wake after wakeDialTimeout, not after 30 s.
		wakeTransport = s.newWakeTransport(wakeUpstreamTransport, upstream, id, wakeServedModel, requestID, admitted)
		rp.Transport = wakeTransport
	}
	// A bound dedicated route with no wake path answers its cold response as
	// a retryable 503 instead of Dynamo's 404 (coldunavailable.go). The model
	// binding above has already accepted the request's model.
	var coldTransport *coldUnavailableRoundTripper
	if wakeTransport == nil && s.coldUnavailableEligible(id, r.Method) && taskInferencePathAllowed(id.Task, routePath) {
		base := rp.Transport
		if base == nil {
			base = http.DefaultTransport
		}
		coldTransport = &coldUnavailableRoundTripper{base: base, requestID: requestID}
		rp.Transport = coldTransport
	}

	// FlushInterval=-1 flushes every write immediately — per-chunk SSE
	// delivery with no buffering. This is the streaming-correctness linchpin.
	// No WriteTimeout is set on the http.Server (see server.go) — long streams
	// must not be cut by a write deadline.
	rp.FlushInterval = -1

	rp.ModifyResponse = func(resp *http.Response) error {
		wakeNeverServed := (wakeTransport != nil && wakeTransport.neverServed) ||
			(coldTransport != nil && coldTransport.neverServed)
		resp.Header.Del(wakeNeverServedHeader)
		// Dynamo's model-list endpoint is graph-wide. A dedicated subdomain is
		// deployment-scoped, so expose only the served name Atlas authorized for
		// this route; otherwise endpoint A could enumerate attached endpoint B.
		// The authorized /v1/models/<id> subtree gets the same treatment per
		// object: the route gate already authorized <id> against the allow-list,
		// and the response is rebuilt as that single model — a graph-wide list,
		// a sibling object, or an ambiguous body fails the response closed
		// (ErrorHandler's raw reconciliation row) rather than disclose siblings.
		if id.ServedModel != "" && !id.Gateway {
			switch {
			case routePath == "/v1/models":
				switch r.Method {
				case http.MethodGet:
					if err := filterModelListResponse(resp, id.ServedModel); err != nil {
						return fmt.Errorf("filter model list: %w", err)
					}
				case http.MethodHead:
					sanitizeModelListHeadResponse(resp)
				}
			case strings.HasPrefix(routePath, "/v1/models/"):
				switch r.Method {
				case http.MethodGet:
					if err := filterSingleModelResponse(resp, strings.TrimPrefix(routePath, "/v1/models/"), id.ServedModel); err != nil {
						return fmt.Errorf("filter model metadata: %w", err)
					}
				case http.MethodHead:
					sanitizeModelListHeadResponse(resp)
				}
			}
		}

		// Dynamo's readiness endpoints are graph-wide too: they enumerate the
		// component/worker/model instances of the WHOLE graph, i.e. sibling
		// tenants' attached adapters. Allowlisting /health and /live for a
		// deployment-scoped subdomain would re-open through readiness exactly
		// the enumeration the model-list filter above closes, so their payload
		// is replaced with a status-only document. The status CODE is preserved,
		// so liveness stays truthful.
		if id.ServedModel != "" && !id.Gateway &&
			(routePath == "/health" || routePath == "/live") &&
			(r.Method == http.MethodGet || r.Method == http.MethodHead) {
			if err := sanitizeReadinessResponse(resp, r.Method == http.MethodHead); err != nil {
				return fmt.Errorf("sanitize readiness: %w", err)
			}
		}

		// Echo the request id to the client (Set, not Add, so an upstream echo
		// can't duplicate it) — with a generated id this is the client's only
		// handle for correlating a support question to its billing record.
		resp.Header.Set(requestIDHeader, requestID)

		streamed := isEventStream(resp)
		if streamed && !hasOnlyIdentityContentEncoding(resp.Header.Values("Content-Encoding")) {
			return fmt.Errorf("unsupported encoded event stream: %s", strings.Join(resp.Header.Values("Content-Encoding"), ","))
		}
		statusCode := resp.StatusCode

		// Declared before onDone so the callback can capture it by reference
		// (the closure reads cr.capturedBody() for M5 logging).
		var cr *captureReader

		onDone := func(res capture.Result) {
			defer close(responseCaptureDone)
			// D22/Q7/D44: a non-streamed body past its buffer allowance is
			// metered from its retained head and tail. A successful body laid
			// out so that no usage object sits in what was kept is recorded
			// as an unmetered attempt; log it with a fixed marker so that
			// billing tail risk is countable. The marker counts only 2xx
			// bodies whose head and tail missed part of the body: error
			// responses never carry usage, and a body the head and tail
			// covered whole (an early overflow forced by replica-total
			// pressure) had nothing to miss, so neither is the D22 risk.
			// onDone runs inside finish, which holds the reader's lock.
			if cr.droppedBytes() && statusCode >= 200 && statusCode < 300 && !res.UsageFound && !res.Aborted {
				s.log.Warn.Printf("metering anomaly: overflowed non-streamed response had no usage in its retained tail (unmetered attempt) request_id=%s resource_id=%s status=%d",
					requestID, id.ResourceID, statusCode)
			}
			// Everything downstream of onDone gets a context DECOUPLED from the
			// client request: onDone runs on the abort path precisely BECAUSE
			// r.Context() was cancelled (that is how Aborted is detected), and
			// an aborted request is the one we most need to durably bill — and
			// whose bodies we most want logged. A cancelled context must never
			// be able to drop the emit OR the I/O-log record (a sink that
			// honours ctx would otherwise lose every aborted request).
			ctx := context.WithoutCancel(r.Context())
			// The stall guard's flag covers the usual stall path, where
			// net/http has already cancelled the parent context (cause
			// context.Canceled) before the guard could record its cause.
			cause := protectionCause(r.Context())
			if cause == nil {
				cause = stallGuard.stallCause()
			}
			if cause != nil {
				s.log.Warn.Printf("protection: ended response request_id=%s resource_id=%s: %v", requestID, id.ResourceID, cause)
			}
			if admitted != nil {
				kind := classifyCaptureSettlement(res)
				if wakeNeverServed {
					kind = settlementZeroNeverServed
				}
				e := settleAdmissionLease(ctx, admitted, kind, admission.Usage{
					TotalPromptTokens:  int64(res.Usage.PromptTokens),
					CachedPromptTokens: int64(res.Usage.CachedTokens()),
					GeneratedTokens:    int64(res.Usage.CompletionTokens),
				})
				if e != nil {
					s.admissionCompletionReleaseLog.logf(s.log, "admission: completion release failed: %v", e)
				}
			}
			// Metering (durable) fires for every inference attempt.
			if metered {
				s.emit(ctx, id, requestID, clientRequestID, statusCode, res)
			}
			// M5 I/O logging (best-effort) only when this request opted in.
			if shouldLog {
				respBody, truncated := cr.capturedBody()
				rec := iolog.Record{
					RequestID:    requestID,
					AuthID:       id.AuthID,
					UserID:       id.UserID,
					GroupID:      id.GroupID,
					ResourceID:   id.ResourceID,
					ResourceType: id.ResourceType,
					// Engine-reported model name, not the routing resource id.
					Model:             res.Model,
					RequestBody:       reqBody,
					RequestTruncated:  reqTruncated,
					ResponseBody:      respBody,
					ResponseTruncated: truncated,
					StatusCode:        statusCode,
					Streamed:          res.Streamed,
					LatencyMs:         time.Since(startTime).Milliseconds(),
					Timestamp:         time.Now(),
				}
				// Sink.Log is async/non-blocking and best-effort — it never
				// blocks this completion callback or the client response.
				s.ioSink.Log(ctx, rec)
			}
		}

		// The captureReader reads r.Context() to decide Aborted at finalisation
		// time — so a client disconnect is detected without a separate watcher
		// goroutine racing the body's Close(). On abort, ReverseProxy cancels
		// this context, so by the time finish() runs ctx.Err() is non-nil.
		cr = newCaptureReader(r.Context(), resp.Body, streamed, onDone)
		buffers := s.responseBuffers.newAccount(prot, cancel)
		cr.buffers = buffers
		if admitted != nil {
			// The first response body byte is the observable prefill→decode
			// boundary. Headers alone can arrive before an engine finishes prefill,
			// so releasing there would under-protect prefill bursts. The release
			// itself is a Valkey round-trip, so it must not sit inline in the Read
			// that forwards the first byte: hand it off a goroutine (the same
			// pattern KeepAlive uses). Settlement ordering is unaffected — the
			// transition is idempotent, a finish that beats it releases the
			// prefill reservation itself (release_record), and a transition that
			// lands after settlement is a no-op on the missing lease.
			cr.setOnFirstRead(func() {
				go func() {
					if e := admitted.PrefillDone(context.WithoutCancel(r.Context())); e != nil {
						s.admissionPrefillReleaseLog.logf(s.log, "admission: prefill release failed: %v", e)
					}
				}()
			})
		}
		// Enable bounded response-body capture ONLY for opted-in requests (M5).
		// For everything else logBuf stays nil and Read pays no extra cost.
		if shouldLog {
			cr.enableBodyLog(s.ioMaxBodyLen)
		}
		if streamed && !clientUsage.continuousUsage {
			invalidBodyMetadata := []string{
				"Content-Length", "Content-MD5", "Digest", "Content-Digest", "Repr-Digest", "ETag",
			}
			// The filter outlives cr's EOF while it holds the final line,
			// so it, not cr, closes the buffer account.
			cr.deferBufferClose = true
			resp.Body = &trailerClearingReadCloser{
				src:     newUsageFilterReader(cr, clientUsage.includeUsage, buffers),
				trailer: resp.Trailer,
				names:   invalidBodyMetadata,
			}
			resp.ContentLength = -1
			for _, header := range invalidBodyMetadata {
				resp.Header.Del(header)
				resp.Trailer.Del(header)
			}
		} else {
			resp.Body = cr
		}
		responseCaptureInstalled.Store(true)
		return nil
	}

	rp.ErrorHandler = s.errorHandler(upstream.String(), id, requestID, clientRequestID, metered, admitted, &responseCaptureInstalled)

	rp.ServeHTTP(w, r)
	if responseCaptureInstalled.Load() {
		// ReverseProxy can return on a client abort while the response body's
		// deferred Close is still finalizing in its copy goroutine. Wait for the
		// capture callback so the pre-response zero fallback cannot race or the
		// next request cannot observe an unsettled physical reservation.
		<-responseCaptureDone
	}
}

// errorHandler builds the ReverseProxy ErrorHandler for one request. The handler
// fires for BOTH RoundTrip errors and ModifyResponse-returned errors, but only
// CLIENT ABORTS (disconnect / deadline) are special-cased: an abort is logged at
// debug and must not 502 a connection that is already gone, while a genuine
// upstream/transport fault is logged at error and 502'd. The single isClientAbort
// predicate decides which.
//
// THE ABORT-EMIT (Fix A) — money-path observability. ModifyResponse installs the
// captureReader whose onDone emits the metering event; but a client that aborts
// BEFORE the upstream writes its response headers fails RoundTrip, so
// ModifyResponse never runs and onDone never fires — the request would pass the
// billing-identity gate yet emit NOTHING, leaving served-or-attempted traffic
// completely invisible to billing/reconciliation. So on an abort we emit exactly
// ONE zero-token, attributable event (Aborted=true, no usage) with the already-
// resolved identity, via the SAME s.emit path the completion path uses — so the
// pre-header abort uses the same always-record contract as every other abort.
//
// Invariant: every request past the billing-identity gate emits exactly one
// attributable event — real usage on completion, a zero-token Aborted event on
// disconnect (pre- OR post-header), or a zero-token raw row (UsageFound=false)
// on any other failure: a RoundTrip/ModifyResponse fault (502) or a mid-flight
// admission lease-renewal loss that cancelled the upstream attempt (503, the
// admission-cause branch above).
//
// NO double-emit. ErrorHandler fires on TWO paths, not one:
//
//	(a) a RoundTrip error — pre-header, no response was ever received;
//	(b) a ModifyResponse error — filterModelListResponse /
//	    filterSingleModelResponse / sanitizeReadinessResponse can fail on a
//	    malformed, oversized, duplicate-id or unsupported-encoding upstream
//	    response.
//
// Neither can double-emit or double-release, for a structural reason: every
// ModifyResponse error return happens BEFORE `resp.Body = cr` installs the
// captureReader, so onDone is never registered on those paths and cannot fire.
// Exactly one row is written on every exit: the abort branch emits
// Aborted=true, the admission-cause branch emits the raw row at 503, and any
// other fault (RoundTrip OR ModifyResponse) falls through to the raw
// reconciliation row below (Aborted=false, UsageFound=false, StatusCode=502) —
// the merged billing contract (#48): every forwarded attempt is recorded
// exactly once, failures included, at $0. httputil also calls ErrorHandler
// before any response header reaches the client on both paths, so the
// w.Header().Set(requestIDHeader, ...) + http.Error below is still a
// pre-header write.
//
// WARNING: any future ModifyResponse error return placed AFTER the captureReader
// is installed would break this — onDone would then be armed and would emit a
// second event. Such a change must disarm onDone first.
//
// LEASE SETTLEMENT: the RoundTrip error is classified once, at the point the
// failure becomes known, into a closed settlementKind (see settlement.go):
// aborts and indeterminate non-abort failures settle CompleteUnknownUsage —
// the conservative token reservation is retained, because consumed engine work
// must not vanish from the contract windows — while a verified pre-write dial
// failure (the request provably never left the process) settles Complete(0).
// Both kinds keep the requests-window +1 charged at Admit time: that window
// measures demand, not work. The context is decoupled from the cancelled
// client ctx (WithoutCancel) — the abort is precisely WHY we are here, so a
// cancelled ctx must not be able to drop the emit or the settlement (mirrors
// onDone).
//
// errorHandler takes BOTH the untrusted client correlation id and the
// responseCaptureInstalled guard, because the branches that merged here each
// owned one of them: clientRequestID must reach the pre-header abort's
// metering event (it is the caller's only handle on a failed attempt), and
// settlement must be skipped once ModifyResponse installed the capture reader
// (its completion callback owns settlement; lease settlement is first-writer-
// wins). Dropping either silently loses a guarantee the other branch's tests
// do not cover.
func (s *Server) errorHandler(upstream string, id identity.Identity, requestID, clientRequestID string, metered bool, admitted *admission.Lease, responseCaptureInstalled *atomic.Bool) func(http.ResponseWriter, *http.Request, error) {
	return func(w http.ResponseWriter, r *http.Request, err error) {
		// Only inference attempts write billing rows (see metered in handleProxy).
		emitAttempt := func(ctx context.Context, statusCode int, res capture.Result) {
			if metered {
				s.emit(ctx, id, requestID, clientRequestID, statusCode, res)
			}
		}
		if admitted != nil && (responseCaptureInstalled == nil || !responseCaptureInstalled.Load()) {
			ctx := context.WithoutCancel(r.Context())
			// classifyRoundTripSettlement decides the settlement kind at the
			// point the failure becomes known: conservative settlement is
			// retained for genuinely indeterminate failures (abort, mid-
			// flight fault); a verified pre-write dial failure (the request
			// provably never left the process) settles zero.
			kind := classifyRoundTripSettlement(err)
			if settlementErr := settleAdmissionLease(ctx, admitted, kind, admission.Usage{}); settlementErr != nil {
				s.admissionUpstreamReleaseLog.logf(s.log, "admission: upstream-failure release failed: %v", settlementErr)
			}
		}
		if cause := context.Cause(r.Context()); errors.Is(cause, admission.ErrUnavailable) {
			// Mid-flight lease-renewal loss: the distributed authority can no
			// longer prove this request owns capacity, so the proxy cancelled the
			// in-flight upstream attempt. ModifyResponse never ran, so onDone was
			// never armed — without an emit here this attempt would be the one
			// ErrorHandler exit with NO metering row. Record exactly one raw
			// reconciliation row (Aborted=false, UsageFound=false) at the actual
			// terminal status (503 — the cause is always ErrUnavailable-flavoured
			// here, never a contractual Rejected), matching the 502 branch below:
			// every forwarded attempt is visible to billing exactly once.
			w.Header().Set("X-Request-Id", requestID)
			emitAttempt(context.WithoutCancel(r.Context()), http.StatusServiceUnavailable, capture.Result{UsageFound: false})
			s.writeAdmissionError(w, requestID, cause)
			return
		}
		if errors.Is(context.Cause(r.Context()), errMaxStreamDuration) {
			// protection.maxStreamDuration expired before the upstream sent
			// response headers. The client is still connected and owed an
			// answer: this is a gateway timeout, recorded like any other
			// upstream failure (a zero-token raw row, never an abort).
			s.log.Warn.Printf("upstream %s sent no response within protection.maxStreamDuration (request_id=%s)", upstream, requestID)
			w.Header().Set("X-Request-Id", requestID)
			emitAttempt(context.WithoutCancel(r.Context()), http.StatusGatewayTimeout, capture.Result{UpstreamFault: true, UsageFound: false})
			http.Error(w, "upstream did not respond in time", http.StatusGatewayTimeout)
			return
		}
		if errors.Is(err, errRequestBufferFull) {
			// Defensive (D43): the replica's request-buffer budget filled
			// while the body was being forwarded, so nothing complete reached
			// the upstream. Unreachable today: forceIncludeUsage runs for
			// every request that reaches the forward, whatever its method or
			// path, and reads the whole budgeted body and restores it as a
			// buffered copy before rp.ServeHTTP, so the budget can only trip
			// on a pre-forward read
			// (TestRequestBufferBudgetFullMidReadChunkedIsRetryable503 covers
			// a non-inference route).
			// The branch exists so a future change that forwards the budgeted
			// body without buffering it still answers 503 + Retry-After, with
			// one 503 row and a zero settlement (settlement.go), instead of an
			// upstream-fault 502.
			s.logRequestBodyError("forward request body", requestID, err)
			w.Header().Set("X-Request-Id", requestID)
			emitAttempt(context.WithoutCancel(r.Context()), http.StatusServiceUnavailable, capture.Result{UsageFound: false})
			writeRequestBodyError(w, r, requestID, err)
			return
		}
		if tooLarge := (*http.MaxBytesError)(nil); errors.As(err, &tooLarge) {
			// The gateway-wide body ceiling (boundRequestBody) tripped while
			// the body was being forwarded rather than read by phoebe (a
			// chunked body on a route phoebe does not buffer). The fault is
			// the client's, not the upstream's: answer 413 like every other
			// oversize body, and record the attempt without UpstreamFault.
			w.Header().Set("X-Request-Id", requestID)
			emitAttempt(context.WithoutCancel(r.Context()), http.StatusRequestEntityTooLarge, capture.Result{UsageFound: false})
			writeRequestBodyError(w, r, requestID, err)
			return
		}
		if isClientAbort(err) {
			s.log.Debug.Printf("client disconnected for %s", upstream)
			// Pre-header abort: ModifyResponse never ran, so onDone will not emit.
			// Emit a zero-token attributable event so the request is not invisible
			// to billing. Best-effort, non-blocking — like onDone's emit.
			ctx := context.WithoutCancel(r.Context())
			emitAttempt(ctx, 499, capture.Result{Aborted: true, UsageFound: false})
			return
		}
		s.log.Error.Printf("upstream %s error: %v (request_id=%s)", upstream, err, requestID)
		// A transport failure is still a real execution attempt. Persist a zero-
		// token raw row with UsageFound=false so reconciliation can distinguish it
		// from a legitimate zero-token completion. Rating naturally charges $0.
		// The row is classified UpstreamFault (never Aborted): the client did not
		// disconnect, and billing_event.aborted must say so. Every transport
		// failure emits — including a verified pre-write dial failure, whose row
		// is reconciliation-visible under the always-record policy even though its
		// settlement is zero (no engine work was possible; see settlement.go).
		// Return the same trusted attempt id carried by the raw row so the client
		// can correlate this terminal failure without relying on its untrusted id.
		w.Header().Set("X-Request-Id", requestID)
		emitAttempt(context.WithoutCancel(r.Context()), http.StatusBadGateway, capture.Result{UpstreamFault: true, UsageFound: false})
		http.Error(w, "upstream error", http.StatusBadGateway)
	}
}

// emit builds the metering event from the captured result and hands it to the
// emitter. It must not block the client response — the emitter is responsible
// for async/durable delivery.
//
// Every forwarded execution attempt is emitted exactly once. Usage-bearing
// attempts carry the engine counts; failed/aborted attempts without usage carry
// explicit UsageFound=false and zero counts, so they are visible to reconciliation
// without fabricating a charge.
func (s *Server) emit(ctx context.Context, id identity.Identity, requestID, clientRequestID string, statusCode int, res capture.Result) {
	if res.Aborted && !res.UsageFound {
		// A missing usage block is never guessed or tokenized locally. The raw
		// zero-token attempt is nevertheless durable for reconciliation.
		s.log.Warn.Printf("aborted, no usage, recording unmetered attempt resource=%s request_id=%s streamed=%t",
			id.ResourceID, requestID, res.Streamed)
	}

	if !res.UsageFound && !res.Aborted {
		// Persist the attempt rather than making failed/non-conforming responses
		// invisible. With zero authoritative counts it contributes no charge.
		s.log.Warn.Printf("no usage captured; recording unmetered attempt resource=%s request_id=%s streamed=%t",
			id.ResourceID, requestID, res.Streamed)
	}

	e := metering.Event{
		RequestID:       requestID,
		ClientRequestID: clientRequestID,
		// Identity captured verbatim — attribution resolved downstream.
		AuthID:       id.AuthID,
		UserID:       id.UserID,
		GroupID:      id.GroupID,
		ResourceID:   id.ResourceID,
		ResourceType: id.ResourceType,
		// OrgID is the deployment-owning org (E2), stamped from the trusted
		// X-Saturn-Org-Id header. Captured here so the org rides the event to push;
		// empty is tolerated (a missing org is held + screamed at push, never gated
		// on the hot path — see missingBillingFields).
		OrgID: id.OrgID,
		// Model is the ENGINE-REPORTED name (rating's stable price key),
		// captured from the response body — NOT id.ResourceID, which is the
		// ephemeral deployment id and prices nothing. Empty when the upstream
		// emitted no parseable model; rating then fails the event loud rather
		// than billing it wrong.
		Model: res.Model,
		// BaseModel is the HF base id — the CATALOG PRICE KEY (C4), injected per
		// deployment by the Atlas-rendered Traefik middleware and carried verbatim.
		// Present on all Token Factory inference deployments; the rater needs it
		// because Model is the ENDPOINT NAME, which the price file never names.
		// Stamped from the trusted identity header, never from the engine response
		// (the engine doesn't know the deployment's base).
		BaseModel: id.BaseModel,
		// Adapter is the fine-tune checkpoint artifact id, present ONLY on
		// fine-tune checkpoint deployments (same trusted middleware injection).
		// Its presence triggers the fine-tune premium at rating; its value is
		// forensic. Empty for a base-model endpoint.
		Adapter: id.Adapter,
		// ServingMode is the serving-mode SKU axis ("shared" | "dedicated"),
		// validated by the route gate (header path) or resolveGateway (gateway
		// path) above, so it is never empty or malformed here.
		// Shared traffic prices from the distinct shared:<base> rate row.
		ServingMode: id.ServingMode,
		// GraphK8sName is the serving graph (the cost centre), resolved once on the
		// request path: from tf_model on the gateway route, derived from the upstream
		// host on a dedicated route. Evidence only — it never affects the charge, and
		// empty is valid. Carried because in SHARED mode the graph is the only handle
		// on the hardware: many orgs ride one platform graph that has no database row.
		GraphK8sName: id.GraphK8sName,

		PromptTokens:     res.Usage.PromptTokens,
		CachedTokens:     res.Usage.CachedTokens(),
		CompletionTokens: res.Usage.CompletionTokens,
		FinishReason:     res.FinishReason,
		Aborted:          res.Aborted,
		UsageFound:       res.UsageFound,
		StatusCode:       statusCode,
		Streamed:         res.Streamed,
	}
	s.stampServing(ctx, &e)
	s.emitter.Emit(ctx, e)
}

// missingBillingFields returns the names of the identity headers required to
// bill a request that are absent. Empty result means the request is billable.
//
// AuthID (token / API-key id) is the attribution key; ResourceID identifies
// the model being billed. Both are mandatory. UserID/GroupID are resolved
// downstream from AuthID and are NOT required here.
//
// OrgID is intentionally NOT gated here yet. It is captured best-effort onto the
// event and fail-closed DOWNSTREAM (a NULL-org rollup is held + counted + screamed
// at push, never billed to a guessed org). Gating it on the hot path would
// black-hole inference on any install whose Atlas isn't yet injecting
// X-Saturn-Org-Id — the same per-install producer-rollout fragility that applies to
// X-Saturn-Auth-Id and X-Saturn-Base-Model. Once the producer header is universal,
// promoting org_id to a hard gate here is a one-line follow-up; until then the
// fail-closed lives at the layer that can afford it.
func missingBillingFields(id identity.Identity) []string {
	var missing []string
	if id.AuthID == "" {
		missing = append(missing, identity.HeaderAuthID)
	}
	if id.ResourceID == "" {
		missing = append(missing, identity.HeaderResourceID)
	}
	return missing
}

// parseUpstreamHeader turns Atlas's X-Saturn-Upstream value into a forwarding URL.
// Atlas sends a bare `host:port` (the deployment's k8s Service DNS, e.g.
// `pd-x.main-namespace.svc.cluster.local:8000`) with NO scheme — in-cluster east-west
// traffic to a vLLM engine is plain HTTP, so we prepend http://. An explicit http://
// scheme (defensive) is honored; ANY OTHER scheme is rejected (battery-confirmed
// SSRF-surface finding: an https/ftp/gopher:// value would be forwarded with that
// transport — e.g. https:// makes phoebe attempt a TLS handshake to a plaintext vLLM
// Service — so a non-http scheme means the edge contract is broken, fail closed).
//
// GRAMMAR IS STRICTLY host:port (fail closed on anything more). The producer side
// (Atlas's `_phoebe_inference_upstream` Middleware) emits host-only upstreams, so
// the contract is host:port. A value carrying a PATH is rejected: NewSingleHostReverseProxy
// PREPENDS the target's path to every forwarded request, so honoring `host:8000/v1` would
// silently rewrite `/v1/chat/completions` → `/v1/v1/chat/completions` — a per-request 404
// for the whole deployment, surfaced as a healthy 200-route by phoebe. A query/fragment/
// userinfo is likewise not part of the contract. On a trusted routing seam, a value that
// deviates from the grammar means the edge contract is broken (Atlas emitted something
// wrong), not a normal request — reject it so the caller fails closed (502) rather than
// misroute. Empty/absent is refused for the same reason: phoebe must never forward to
// a default when the routing authority is missing.
func parseUpstreamHeader(v string) (*url.URL, error) {
	raw := strings.TrimSpace(v)
	if raw == "" {
		return nil, fmt.Errorf("empty upstream header")
	}
	if !strings.Contains(raw, "://") {
		raw = "http://" + raw
	}
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("unparseable upstream %q: %w", raw, err)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("upstream header %q has no host", v)
	}
	if u.Scheme != "http" {
		return nil, fmt.Errorf("upstream header %q has unsupported scheme %q (only http)", v, u.Scheme)
	}
	if (u.Path != "" && u.Path != "/") || u.RawQuery != "" || u.Fragment != "" || u.User != nil {
		return nil, fmt.Errorf("upstream header %q must be a bare host:port (no path/query/fragment/userinfo)", v)
	}
	return u, nil
}

// isEventStream reports whether the response is an SSE stream.
func isEventStream(resp *http.Response) bool {
	mediaType, _, err := mime.ParseMediaType(resp.Header.Get("Content-Type"))
	return err == nil && strings.EqualFold(mediaType, "text/event-stream")
}

// isClientAbort reports whether a ReverseProxy error is a client-side abort (the
// client disconnected → context.Canceled) as opposed to an upstream/transport
// fault. errors.Is (never ==) because the transport delivers the sentinel WRAPPED
// on the common mid-flight paths (a *url.Error or *net.OpError around it), so an
// identity compare would misclassify a real abort as an upstream error.
//
// DELIBERATELY context.Canceled ONLY — NOT context.DeadlineExceeded. In this
// proxy's config a DeadlineExceeded is ALWAYS an upstream/transport fault, never
// a client one: the request context carries no client deadline (the only
// WithTimeout is the server's graceful-shutdown ctx), and DeadlineExceeded is
// exactly what an upstream dial timeout (the transport's built-in 30s dial
// Timeout) or a response-header timeout returns. Treating it as an abort would
// SILENTLY downgrade an upstream outage to a debug "client disconnected" log,
// drop the 502 the client should get, and emit a spurious zero-token Aborted
// billing row attributing the outage to the tenant. (A prior change widened this
// to include DeadlineExceeded; that was a regression — see TestIsClientAbort.)
//
// This is the SINGLE predicate that decides both ErrorHandler branches: an abort
// is logged at debug + emits a zero-token attributable event (see handleProxy's
// ErrorHandler), while a genuine upstream fault is logged at error + 502'd. The
// two must agree on what "abort" means, hence one helper.
func isClientAbort(err error) bool {
	return errors.Is(err, context.Canceled)
}

// isPreWriteDialFailure reports whether err proves the request never left the
// process: the transport failed while dialing (connection refused, DNS, dial
// timeout), before a single request byte could be written. Only such failures
// may settle an admission lease with zero usage; every other non-abort
// RoundTrip error is indeterminate — the upstream may have read the request
// and consumed engine work — and is charged conservatively.
func isPreWriteDialFailure(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) && opErr.Op == "dial"
}
