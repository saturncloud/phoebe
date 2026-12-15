package proxy

import (
	"errors"
	"fmt"
	"net/http"

	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/identity"
)

// gatewayRoute is the proxy's gateway-resolution wiring: the (org, model) →
// tf_model resolver plus the upstream composer for resolved graphs. nil on a
// Server means the gateway is not configured — gateway-marked requests then
// FAIL CLOSED with 503 (never fall through to header routing, which they
// cannot satisfy, and never guess).
type gatewayRoute struct {
	resolver gateway.Resolver
	// upstreamFor composes the forward target for a resolved graph. In
	// production this is always <graph>-frontend.<namespace>.svc.cluster.local
	// :<port> over the configured gateway namespace — the port is the
	// RESOLUTION's port when it carries one (the registry ConfigMaps do;
	// multi-backend graphs may serve on different ports) and the configured
	// gateway.port otherwise. A func field so tests can point resolved
	// requests at a live httptest backend.
	upstreamFor func(graphK8sName string, port int) string
	// shared lists the org's shared models for the shared host's
	// GET /v1/models (serveGatewayModels). nil when the resolver does not
	// implement gateway.SharedLister (the deprecated Postgres resolver): the
	// list then answers 503.
	shared gateway.SharedLister
}

// graphCapacitySource is the per-graph admission capacity Atlas publishes in
// the served-model registry (gateway.RegistryResolver implements it; the
// deprecated Postgres resolver does not, so it publishes no limits).
// GraphCapacity is the scaled capacity admission enforces; GraphRequestCapacity
// is the capacity ONE request is checked against to decide that it can never
// fit (Q24): the published values, unscaled by ready workers. Both are
// required, so a resolver that publishes capacity can never leave the 413
// fit check to fall back to the looser scaled value.
type graphCapacitySource interface {
	GraphCapacity(graph string) gateway.GraphCapacity
	GraphRequestCapacity(graph string) gateway.GraphCapacity
}

// graphCapacityPairSource returns GraphCapacity and GraphRequestCapacity from
// one consistent registry read (gateway.RegistryResolver implements it).
type graphCapacityPairSource interface {
	GraphCapacities(graph string) (gateway.GraphCapacity, gateway.GraphCapacity)
}

// WithGateway enables gateway resolution: requests carrying the trusted
// X-Saturn-Gateway marker resolve their (org, body model=) against Atlas's
// tf_model via resolver, and forward to the resolved graph's frontend Service
// in namespace on port (<=0 uses 8000, matching vLLM's serve port).
//
// FAIL CLOSED on partial wiring: a nil resolver or empty namespace leaves the
// gateway unconfigured (gateway requests 503) rather than composing upstreams
// into a guessed namespace. config.GatewaySettings validation makes that
// unreachable from main; this is the last line.
func (s *Server) WithGateway(resolver gateway.Resolver, namespace string, port int) *Server {
	if resolver == nil || namespace == "" {
		return s
	}
	if port <= 0 {
		port = 8000
	}
	if source, ok := resolver.(graphCapacitySource); ok {
		s.graphCapacity = source
	}
	if source, ok := resolver.(graphCapacityPairSource); ok {
		s.graphCapacityPair = source
	}
	shared, _ := resolver.(gateway.SharedLister)
	s.gateway = &gatewayRoute{
		resolver: resolver,
		shared:   shared,
		upstreamFor: func(graphK8sName string, resolvedPort int) string {
			p := resolvedPort
			if p <= 0 {
				p = port // resolution carried no port: the configured default
			}
			return fmt.Sprintf("%s-frontend.%s.svc.cluster.local:%d", graphK8sName, namespace, p)
		},
	}
	return s
}

// resolveGateway performs gateway model resolution for a request the trusted
// middleware marked with X-Saturn-Gateway (id.Gateway). On success it mutates
// id in place so the rest of handleProxy — the billing gate, upstream parse,
// wake, metering — runs EXACTLY as it would for a header-routed request:
//
//	ResourceID / BaseModel / Adapter / ServingMode ← the tf_model row (the
//	    billing event is indistinguishable from a header-injected one)
//	Upstream    ← <graph>-frontend.<ns>.svc.cluster.local:<port>
//	ServedModel ← the resolved request model (the route is a shared-style
//	    single-model binding, which also makes it wake-eligible: resolution
//	    succeeded == the route is wakeable)
//
// It returns false after writing the client response when the request must not
// proceed. Every refusal fails closed and echoes NOTHING the caller could use
// as an oracle for which models exist (same discipline as checkModelBinding):
//
//	503 gateway not configured — the marker arrived but this phoebe has no
//	    resolver/namespace; serving would mean guessing a route.
//	403 missing org — the gateway middleware contract guarantees
//	    X-Saturn-Org-Id; its absence means the edge contract is broken, and
//	    without an org, resolution (the tenancy boundary) is impossible.
//	400 unreadable model — no parseable body model=, including DUPLICATE
//	    top-level "model" keys (same ambiguity rejection as the model-binding
//	    path: phoebe must not resolve one duplicate while Dynamo routes the
//	    other).
//	404 unknown model — no tf_model row for (org, model): generic body.
//	503 resolver failure — the DB couldn't answer; phoebe never serves
//	    traffic it can't attribute.
func (s *Server) resolveGateway(w http.ResponseWriter, r *http.Request, id *identity.Identity) bool {
	requestID := r.Header.Get(requestIDHeader)

	if s.gateway == nil {
		s.log.Error.Printf("gateway: refusing gateway-marked request: gateway resolution is not configured on this interceptor (set gateway.enabled/namespace/databaseUrl) org_id=%q request_id=%q",
			id.OrgID, requestID)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayNotConfigured)
		return false
	}

	// The gateway middleware injects the org alongside the marker; a marked
	// request without one means the edge contract is broken. The org is the
	// tenancy boundary of the lookup, so there is nothing safe to resolve —
	// fail closed, generic body.
	if id.OrgID == "" {
		s.log.Warn.Printf("gateway: refusing gateway-marked request with no %s (edge contract broken) request_id=%q",
			identity.HeaderOrgID, requestID)
		writeClientError(w, "", http.StatusForbidden, gatewayForbidden)
		return false
	}

	body, err := readAndRestoreBody(r)
	if err != nil {
		s.logRequestBodyError("gateway: read request body", requestID, err)
		writeRequestBodyError(w, r, requestID, err)
		return false
	}
	model, ok := extractRequestModel(body)
	if !ok {
		// No body, not a JSON object, no/empty model, or duplicate top-level
		// "model" keys (see extractRequestModel — the same duplicate-key
		// rejection the binding check applies, for the same reason: phoebe must
		// not validate one key while the downstream router honors another).
		s.log.Warn.Printf("gateway: refusing request with no unambiguous body model= org_id=%s request_id=%q",
			id.OrgID, requestID)
		if len(body) > 0 && !validJSON(body) {
			writeClientError(w, "", http.StatusBadRequest, bindingInvalidJSON)
			return false
		}
		writeClientError(w, "", http.StatusBadRequest, modelFieldRequired)
		return false
	}

	res, err := s.gateway.resolver.Resolve(r.Context(), id.OrgID, model)
	switch {
	case errors.Is(err, gateway.ErrNotFound):
		// Unknown (org, model) — the org has no such addressable model. The
		// body is GENERIC: no model echo, exactly like the model-binding 403
		// (no oracle for probing which models exist). Server-side the model is
		// logged for ops (a customer's "my model 404s" is undebuggable without
		// it); logs are not client-visible.
		//
		// Tier rule (issue #71, design 3.2): when the name is one of the
		// CALLER'S OWN org's dedicated endpoints, say so and name the org
		// host from that endpoint's own row (wrong_endpoint_host). The
		// lookup is keyed by the caller's org, so another org's endpoint is
		// never found and answers the same model_not_found as a typo.
		if url, own := s.ownDedicatedEndpoint(r, id.OrgID, model); own {
			s.log.Info.Printf("gateway: dedicated endpoint sent to the shared host org_id=%s model=%q request_id=%q", id.OrgID, model, requestID)
			writeClientError(w, "", http.StatusNotFound, gatewayWrongEndpointHost(url))
			return false
		}
		s.log.Warn.Printf("gateway: no model for org_id=%s model=%q request_id=%q", id.OrgID, model, requestID)
		writeClientError(w, "", http.StatusNotFound, gatewayModelNotFound)
		return false
	case err != nil:
		// Resolver (DB) failure: fail closed — phoebe must never forward
		// traffic it cannot attribute, and must never guess a route.
		s.log.Error.Printf("gateway: resolve failed org_id=%s request_id=%q: %v", id.OrgID, requestID, err)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayUnavailable)
		return false
	}
	if identity.ValidServingMode(res.ServingMode) && res.ServingMode != identity.ServingModeShared {
		// The gateway is exclusively the shared-inference entry point: only
		// shared rows can be served here (issue #71, design 4.4). A
		// non-shared tf-model row is a producer bug; it is logged loudly and
		// answered like a miss, so it never skips tenant isolation, scheduler
		// sanitization or quota admission.
		s.log.Error.Printf("gateway: resolved non-shared model org_id=%s model=%q serving_mode=%q request_id=%q",
			id.OrgID, model, res.ServingMode, requestID)
		writeClientError(w, "", http.StatusNotFound, gatewayModelNotFound)
		return false
	}

	id.ResourceID = res.ResourceID
	id.BaseModel = res.BaseModel
	id.Adapter = res.Adapter
	id.ServingMode = res.ServingMode
	// Defense in depth at the seam: Resolver is an exported interface and
	// WithGateway accepts any implementation, so the mode is validated HERE in
	// code, not only asserted below. A resolver returning a value outside the
	// closed enum would otherwise silently disable the shared-policy block and
	// wake on what may be a genuinely shared graph — the same fail-open the
	// header-routed gate refuses. Both shipped resolvers (parseRegistryConfigMap,
	// PGResolver.Resolve) already reject such rows; this makes the proxy fail
	// closed even for a non-conforming in-process impl, and rejects "" too: a
	// resolved row must name its mode explicitly.
	if !identity.ValidServingMode(res.ServingMode) {
		s.log.Error.Printf("gateway: resolver returned invalid serving_mode %q org_id=%s request_id=%q",
			res.ServingMode, id.OrgID, requestID)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayUnavailable)
		return false
	}
	// The resolved model is definitionally the single model this request is
	// bound to — recorded on the identity both as documentation-of-binding and
	// because wake eligibility (isWakeable) keys on
	// ServingMode+ResourceID+ServedModel. Resolution alone is NOT sufficient:
	// a dedicated row resolves and is deliberately not wakeable (dedicated
	// capacity never scales to zero through this path). The serving-mode
	// check above enforces the closed enum (shipped resolvers reject bad rows
	// themselves — the registry parser and PGResolver.Resolve — the proxy
	// check covers a non-conforming Resolver impl), so the shared case is
	// never silently lost.
	id.ServedModel = model
	// The graph name rides the identity to the wake target verbatim, so a wake
	// on this route actuates exactly the resolved graph — never a re-parse of
	// the upstream host composed from it one line below.
	id.GraphK8sName = res.GraphK8sName
	id.Upstream = s.gateway.upstreamFor(res.GraphK8sName, res.Port)
	if res.Adapter != "" && !res.Ready {
		// Atlas has registered the endpoint but has not observed its
		// DynamoModel ready: after a reconcile, a new adapter, or a load
		// failure. On a parked shared graph the adapter cannot load until a
		// worker runs, and refusing here kept every request away from the
		// wake path, so the endpoint stayed stuck (gateway-admission Q69).
		// A wakeable shared route therefore goes down the cold-wake path like
		// a base-model request: the frontend answers a model it does not list
		// as cold, the graph is woken, and the waker holds the request until
		// the upstream's /v1/models lists this endpoint's served name (the
		// adapter), then forwards it; at the hold deadline the caller gets the
		// usual retryable "starting" 503. Atlas publishes ready=true at its
		// next registry sweep. Atlas publishes no separate "failed" state, so
		// a failed adapter also takes this path, bounded by the wake hold.
		// Every outcome other than a served response (hold expiry, a failed
		// wake, a still-unlisted adapter) answers 503 adapter_not_loaded with
		// Retry-After, as before (wake.go, AdapterNotReady), so callers that
		// script against that body keep seeing it.
		if id.ServingMode == identity.ServingModeShared && s.wakeEnabled(*id) && s.wakerSupports(*id) {
			s.log.Info.Printf("gateway: adapter not ready; holding for a wake org_id=%s model=%q request_id=%q",
				id.OrgID, model, requestID)
			id.AdapterNotReady = true
			return true
		}
		// The graph cannot be woken here (wake disabled, or the waker does not
		// support this target). Keep this distinct from 404: the model exists
		// and the caller may retry. A dedicated row never reaches this point:
		// the non-shared check above refuses it; the ServingMode test in the
		// condition is defense in depth.
		s.log.Warn.Printf("gateway: adapter not loaded org_id=%s model=%q request_id=%q",
			id.OrgID, model, requestID)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayAdapterNotLoaded)
		return false
	}
	return true
}

// ownDedicatedEndpoint reports whether model names one of org's own dedicated
// endpoints, and that endpoint's org host URL. Only a resolver that indexes
// dedicated rows (the registry) can answer; any other reads as "no".
func (s *Server) ownDedicatedEndpoint(r *http.Request, orgID, model string) (string, bool) {
	dedicated, ok := s.gateway.resolver.(gateway.DedicatedResolver)
	if !ok {
		return "", false
	}
	ep, err := dedicated.ResolveDedicated(r.Context(), orgID, model)
	if err != nil || ep.OrgID != orgID {
		return "", false
	}
	return ep.OrgHostURL, true
}

// wakerSupports reports whether the configured waker can wake the graph id
// resolves to: a waker that declares support per target (SupportsWake) is
// asked; any other waker supports every target.
func (s *Server) wakerSupports(id identity.Identity) bool {
	supporter, ok := s.waker.(wakeTargetSupporter)
	if !ok {
		return true
	}
	return supporter.SupportsWake(WakeTarget{
		UpstreamHost: id.Upstream,
		GraphK8sName: id.GraphK8sName,
		ResourceID:   id.ResourceID,
		ServedModel:  id.ServedModel,
		ServingMode:  id.ServingMode,
	})
}

// serveGatewayModels answers /v1/models on the shared host (issue #109)
// from the served-model registry: the served names of the caller org's
// shared endpoints, one entry each, sorted, in the org host's list shape.
// These are exactly the models a shared request of this org resolves; a
// model the org has no shared endpoint for, another org's endpoint, and
// every dedicated endpoint (those are listed on the org host) are left out.
// Nothing is forwarded, so no engine's graph-wide list can leak, no graph
// is woken, and nothing is metered.
//
//	GET     200 list; 503 gateway not configured, registry not synced or
//	        no lister; 403 no org (edge contract broken).
//	OPTIONS 204, answered locally like every gateway preflight; 403 no org.
//	other   404 Unknown path, as before this route existed.
func (s *Server) serveGatewayModels(w http.ResponseWriter, r *http.Request, id identity.Identity) {
	requestID := r.Header.Get(requestIDHeader)
	switch r.Method {
	case http.MethodGet:
	case http.MethodOptions:
		if id.OrgID == "" {
			writeClientError(w, "", http.StatusForbidden, gatewayForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	default:
		s.log.Warn.Printf("gateway: refusing route outside public inference surface method=%s raw_path=%q org_id=%q",
			r.Method, r.URL.RawPath, id.OrgID)
		writeClientError(w, "", http.StatusNotFound, gatewayUnknownPath)
		return
	}
	if s.gateway == nil {
		s.log.Error.Printf("gateway: refusing model list: gateway resolution is not configured on this interceptor org_id=%q request_id=%q",
			id.OrgID, requestID)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayNotConfigured)
		return
	}
	if id.OrgID == "" {
		s.log.Warn.Printf("gateway: refusing model list with no %s (edge contract broken) request_id=%q",
			identity.HeaderOrgID, requestID)
		writeClientError(w, "", http.StatusForbidden, gatewayForbidden)
		return
	}
	if s.gateway.shared == nil {
		s.log.Error.Printf("gateway: refusing model list: the gateway resolver cannot list shared models org_id=%s request_id=%q",
			id.OrgID, requestID)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayUnavailable)
		return
	}
	names, err := s.gateway.shared.ListShared(r.Context(), id.OrgID)
	if err != nil {
		s.log.Error.Printf("gateway: model list failed org_id=%s request_id=%q: %v", id.OrgID, requestID, err)
		writeClientError(w, "", http.StatusServiceUnavailable, gatewayUnavailable)
		return
	}
	data := make([]listedModel, 0, len(names))
	for _, name := range names {
		data = append(data, listedModel{ID: name, Object: "model", OwnedBy: "organization"})
	}
	writeModelList(w, data)
}
