package proxy

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/saturncloud/phoebe/internal/gateway"
)

// authorizedModelDiscoveryPath validates Dynamo's graph-wide per-model GET
// subtree against the endpoint's served-model allow-list. The wildcard model id
// may contain slashes. Bound routes authorize exact model ids only: Dynamo gives
// an exact sibling named <allowed>/ready precedence over the readiness
// subresource, so suffix-based authorization would be ambiguous and fail open.
func authorizedModelDiscoveryPath(path, servedModelAllowList string) (discovery, authorized bool) {
	const prefix = "/v1/models/"
	if !strings.HasPrefix(path, prefix) {
		return false, false
	}
	requested := strings.TrimPrefix(path, prefix)
	allow := parseServedModelAllowList(servedModelAllowList)
	if _, ok := allow[requested]; ok {
		return true, true
	}
	return true, false
}

// boundRequestAllowed is the complete public surface for a deployment-scoped
// endpoint. Dynamo's frontend also exposes graph-wide admin, metrics,
// documentation, batch storage, and future extension routes; those must not
// become customer APIs merely because the reverse proxy can reach them.
//
// OPTIONS is scoped to the inference POST surface — the only surface a browser
// preflights — and is answered LOCALLY by phoebe (handleProxy writes 204), never
// forwarded. An unconditional OPTIONS allowance would have let `OPTIONS /metrics`
// reach the Dynamo frontend, whose framework answers preflight with an Allow
// header enumerating a graph-wide admin route's methods: the exact disclosure
// the GET/HEAD gates below close, re-opened by one method.
//
// task is the identity's Task: empty on every per-resource route (no route
// stamps it), set only on the org host from the endpoint's registry row.
func boundRequestAllowed(method, path, servedModelAllowList, task string) bool {
	if method == "OPTIONS" || method == "POST" {
		return taskInferencePathAllowed(task, path)
	}
	if method != "GET" && method != "HEAD" {
		return false
	}
	switch path {
	case "/health", "/live":
		// Routable unconditionally — they carry no per-model data ONCE
		// sanitized. proxy.go rewrites their body to a status-only document
		// (sanitizeReadinessResponse), because Dynamo's readiness is
		// graph-wide and would otherwise enumerate sibling adapters.
		return true
	case "/v1/models":
		// Requires a non-empty PARSED allow-list. A present-but-empty header
		// (whitespace, ",,") authorizes no model at all, so listing must fail
		// CLOSED here — at the route gate, before the request reaches Dynamo —
		// matching checkModelBinding's decision for the same input. Allowing it
		// through only to have filterModelListResponse error made the request
		// hit the graph and surfaced as an opaque 502.
		return len(parseServedModelAllowList(servedModelAllowList)) > 0
	default:
		discovery, authorized := authorizedModelDiscoveryPath(path, servedModelAllowList)
		return discovery && authorized
	}
}

// unboundRequestAllowed is the surface for a deployment route with NO injected
// allow-list (legacy/unconfigured). Escalation 4 (PR #50): such a route must
// not forward Dynamo's graph-wide surfaces — the unfiltered /v1/models list,
// graph-wide readiness, metrics, docs — so only the meterable inference POST
// surface is reachable, plus OPTIONS on that same surface, which handleProxy
// answers locally (never forwarded). Anything else 404s at this gate.
//
// The rationale that used to keep unbound routes fully open ("one subdomain ==
// one model") was never an architectural guarantee — a dedicated graph can
// host a base model plus sibling adapters — and graph-wide routes disclose
// them. The inference POST surface stays open for backward compatibility;
// Atlas's middleware injecting X-Saturn-Served-Model restores the full bound
// surface (including the filtered model list and sanitized readiness).
func unboundRequestAllowed(method, path string) bool {
	return (method == "OPTIONS" || method == "POST") && inferenceRequestPathAllowed(path)
}

// canonicalRequestPath returns the path to authorize on, reporting ok=false
// when the raw request target is not byte-identical to its decoded form.
//
// The authorization gates decide on the percent-DECODED r.URL.Path, but the
// reverse proxy forwards the RAW target: `GET /v1/models/%6dine` decodes to
// "/v1/models/mine" (authorized when "mine" is the served name) while the
// forwarded RequestURI stays "/v1/models/%6dine", and `POST
// /v1%2Fchat/completions` decodes to an allowlisted path while forwarding one
// that is not. Any upstream router that normalizes percent-encoding differently
// from net/url then resolves a path the allow-list never approved. Go populates
// URL.RawPath only when the escaped form differs from the decoded form, so
// RawPath != "" is exactly the "encoded path" signal; phoebe refuses those
// rather than guessing which form the upstream will honour.
func canonicalRequestPath(u *url.URL) (string, bool) {
	if u.RawPath != "" && u.RawPath != u.Path {
		return "", false
	}
	return u.Path, true
}

// inferenceRequestPathAllowed lists the model-bearing APIs whose response
// usage schema Phoebe can meter. Responses API uses different token field names
// and remains closed until its billing parser is implemented.
func inferenceRequestPathAllowed(path string) bool {
	switch path {
	case "/v1/chat/completions", "/v1/completions", "/v1/embeddings":
		return true
	default:
		return false
	}
}

// rerankPath is the rerank API (#66 part 2; route name approved 11-28). It is
// deliberately NOT in inferenceRequestPathAllowed: that function is also the
// gate of the shared gateway, shared routes, unbound routes and shared
// admission, and rerank is served on dedicated endpoints only. It opens only
// through taskInferencePathAllowed, for an org-host request whose registry
// row says task "rerank". The response's top-level usage (prompt_tokens,
// total_tokens) is the same block embeddings carry, so metering is unchanged.
const rerankPath = "/v1/rerank"

// taskInferencePathAllowed is the inference surface of a request whose
// endpoint serves task (identity.Task). An endpoint serves its own task's
// path only where that is known: a rerank endpoint serves POST /v1/rerank and
// nothing else, and no other task serves /v1/rerank. Every other task,
// including the empty task of a row written before the task key existed and
// of every non-org-host request, keeps the chat, completions and embeddings
// surface it had before (a video endpoint is refused before this, by its
// video_limits).
func taskInferencePathAllowed(task, path string) bool {
	if task == gateway.TaskRerank {
		return path == rerankPath
	}
	return inferenceRequestPathAllowed(path)
}

// orgHostInferencePath is the org host's path gate BEFORE the endpoint is
// resolved: any path some task may serve. serveOrgHost checks the resolved
// row's task against the path (taskInferencePathAllowed) before forwarding
// or proxying, so this only decides "unknown path" versus "resolve the model
// first".
func orgHostInferencePath(path string) bool {
	return path == rerankPath || inferenceRequestPathAllowed(path)
}

// gatewayRequestAllowed is narrower than the bound-resource surface because a
// shared gateway URL does not identify one model for health or discovery. The
// request body supplies that identity only on model-bearing POST requests.
//
// OPTIONS is scoped to the same inference surface as POST. handleProxy already
// answers gateway preflight locally with a 204 before any forward, so this is
// defense in depth rather than a behaviour change — but it keeps the two route
// gates saying the same thing, so a future refactor that drops the
// short-circuit cannot silently open every path to OPTIONS.
func gatewayRequestAllowed(method, path string) bool {
	return (method == "OPTIONS" || method == "POST") && inferenceRequestPathAllowed(path)
}

var errNotObject = errors.New("request body is not a JSON object")

// modelBindingResult is the outcome of the request-body model= binding check.
type modelBindingResult int

const (
	// bindingOK: the request model matches an authorized served-model (or the
	// binding is not enforced for this route).
	bindingOK modelBindingResult = iota
	// bindingMismatch: the request names a model NOT in the authorized allow-list.
	// Fail closed (403) — the caller is trying to escape the subdomain-authorized
	// resource (the shared-mode cross-model attack).
	bindingMismatch
	// bindingUnparseable: the request body is present but its model= could not be
	// read (not JSON, or no model field). Fail closed when the binding is enforced:
	// a request whose model we cannot verify must not reach a shared upstream where
	// Dynamo would route it by an unverified name.
	bindingUnparseable
)

// checkModelBinding enforces the shared-mode security crux: the request-body
// `model=` must be one the subdomain-authorized resource is allowed to serve.
//
// atlas-auth authorized the caller for a SUBDOMAIN → resource, and injected the
// resource's allowed served-model name(s) as `servedModelAllowList` (a
// comma-separated header). Dynamo, however, routes on the request-body `model=`,
// and a shared graph fronts many tenants' models behind ONE upstream — so
// without this check a caller authorized for model-A could send `model=B` and be
// served B. This binds the two: request model ∈ allow-list, else fail closed.
//
// An ABSENT allow-list means Atlas did not mark this route as bound. Phoebe
// then enforces no body binding here — but the ROUTE GATE still applies
// (proxy.go): unbound routes get only the meterable inference POST surface
// (unboundRequestAllowed), never Dynamo's graph-wide model list, readiness,
// metrics or docs, and a shared route with no allow-list is refused outright.
// The header is injected and anti-spoof overwritten server-side by the
// Atlas-rendered Traefik middleware (identity.HeaderServedModel), so a client
// cannot cause its absence; a real route always carries it.
//
// Atlas decides access; this only guarantees the body can't escape the
// Atlas-authorized resource.
func checkModelBinding(body []byte, servedModelAllowList string) modelBindingResult {
	// An ABSENT header (empty string) = binding not enforced. But a PRESENT
	// header that parses to an EMPTY set
	// (e.g. a whitespace-only served name, or all-empty CSV parts) must fail
	// CLOSED, not open: an empty allow-list on a shared route would let ANY
	// model= through, defeating the binding. The caller only reaches here when
	// the header is non-empty, so "present but empty set" is the attack/bug case.
	if servedModelAllowList == "" {
		return bindingOK // truly absent (empty header) -> not a shared-binding route
	}
	allow := parseServedModelAllowList(servedModelAllowList)
	if len(allow) == 0 {
		// Present (non-empty header) but parsed to nothing — whitespace-only or
		// all-empty CSV parts. Fail CLOSED: an empty allow-list on a route that
		// DID inject the header would let any model= through.
		return bindingMismatch
	}
	model, ok := extractRequestModel(body)
	if !ok {
		// Enforced but the model is unreadable — fail closed.
		return bindingUnparseable
	}
	if _, authorized := allow[model]; authorized {
		return bindingOK
	}
	return bindingMismatch
}

// parseServedModelAllowList splits the comma-separated header into a set,
// trimming spaces and dropping empties. Case-sensitive: model ids are exact
// (the served-name is claimed verbatim and Dynamo routes on it verbatim).
func parseServedModelAllowList(h string) map[string]struct{} {
	if h == "" {
		return nil
	}
	set := map[string]struct{}{}
	for _, part := range strings.Split(h, ",") {
		if p := strings.TrimSpace(part); p != "" {
			set[p] = struct{}{}
		}
	}
	return set
}

// extractRequestModel pulls the top-level "model" string from an OpenAI-shaped
// request body. Returns ("", false) if the body is not a JSON object, has no
// model field, model is not a non-empty string, OR the top-level "model" key is
// ambiguous: given twice, or given in another letter case ("Model", "MODEL").
//
// The ambiguity check is a security guard. encoding/json matches struct keys
// case-insensitively and keeps the LAST match, while the Dynamo/vLLM frontends
// match keys exactly and may resolve duplicates differently. If phoebe read one
// value and the engine served another, `{"model":"victim","Model":"mine"}`
// would resolve, authorize and bill "mine" while the engine serves "victim"
// (battery round 2, issue #71). So every key equal to "model" ignoring case is
// refused unless it is the one exact key, and the value is read from that
// exact key only (a map lookup, never a case-insensitive struct match). A
// nested "model" (inside another object or array) is not a top-level key and
// is allowed. A well-formed request has exactly one top-level "model".
func extractRequestModel(body []byte) (string, bool) {
	if len(body) == 0 {
		return "", false
	}
	counts, err := checkTopLevelKeyAmbiguity(body, []string{"model"})
	if err != nil || counts["model"] != 1 {
		return "", false
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(body, &fields); err != nil {
		return "", false
	}
	var model string
	if err := json.Unmarshal(fields["model"], &model); err != nil || model == "" {
		return "", false
	}
	return model, true
}

// scanTopLevelKeys walks the keys of the top-level JSON object in body, in
// order and including duplicates, calling visit for each one. It is the one
// scanner behind countTopLevelKeys and checkTopLevelKeyAmbiguity: it opens
// the object, skips every value (so nested keys are never visited) and
// requires the closing token. A non-object body returns errNotObject; an
// error from visit stops the scan and is returned unchanged.
func scanTopLevelKeys(body []byte, visit func(key string) error) error {
	dec := json.NewDecoder(bytes.NewReader(body))
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	if d, ok := tok.(json.Delim); !ok || d != '{' {
		return errNotObject
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return err
		}
		key, ok := tok.(string)
		if !ok {
			return errNotObject
		}
		if err := visit(key); err != nil {
			return err
		}
		if err := skipValue(dec); err != nil {
			return err
		}
	}
	_, err = dec.Token() // closing top-level object
	return err
}

// countTopLevelKeys rejects ambiguity in fields whose interpretation affects
// authorization or capacity. Downstream JSON stacks do not universally agree
// on first-vs-last duplicate-key handling, so Phoebe must never validate or
// reserve against one value while Dynamo/vLLM consumes another.
func countTopLevelKeys(body []byte, wanted map[string]struct{}) (map[string]int, error) {
	counts := make(map[string]int, len(wanted))
	err := scanTopLevelKeys(body, func(key string) error {
		if _, ok := wanted[key]; ok {
			counts[key]++
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return counts, nil
}

// errAmbiguousKey reports a top-level key that is a duplicate, or a case
// variant, of a field phoebe interprets.
var errAmbiguousKey = errors.New("ambiguous top-level key")

// checkTopLevelKeyAmbiguity counts the top-level keys in fields and rejects
// any ambiguity in them: an exact duplicate, or a key that differs from one
// of them only in letter case. encoding/json matches keys case-insensitively
// and keeps the last match, while the engine frontend matches exactly, so a
// case variant ("Messages" next to "messages") would let phoebe estimate one
// value while the engine processes another.
func checkTopLevelKeyAmbiguity(body []byte, fields []string) (map[string]int, error) {
	counts := make(map[string]int, len(fields))
	err := scanTopLevelKeys(body, func(key string) error {
		for _, f := range fields {
			if !strings.EqualFold(key, f) {
				continue
			}
			if key != f {
				return fmt.Errorf("%w: %q is a case variant of %q", errAmbiguousKey, key, f)
			}
			if counts[f]++; counts[f] > 1 {
				return fmt.Errorf("%w: duplicate %q", errAmbiguousKey, f)
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return counts, nil
}

// skipValue consumes exactly one JSON value from the decoder (scalar, object, or
// array), leaving the decoder positioned after it.
func skipValue(dec *json.Decoder) error {
	tok, err := dec.Token()
	if err != nil {
		return err
	}
	d, ok := tok.(json.Delim)
	if !ok {
		return nil // a scalar value — done
	}
	if d != '{' && d != '[' {
		return nil
	}
	// Recurse through the nested container to its matching close.
	depth := 1
	for depth > 0 {
		t, err := dec.Token()
		if err != nil {
			return err
		}
		if dd, ok := t.(json.Delim); ok {
			switch dd {
			case '{', '[':
				depth++
			case '}', ']':
				depth--
			}
		}
	}
	return nil
}

// clientError is an OpenAI-style error object, the shape OpenAI clients
// parse: {"error": {"message", "type", "code", "param"}}. Param is null
// unless a refusal names the request field at fault.
type clientError struct {
	Message string  `json:"message"`
	Type    string  `json:"type"`
	Code    string  `json:"code"`
	Param   *string `json:"param"`
}

// The model-binding refusals (gateway-admission Q64, approved by Hugo
// 2026-10-19). Neither message names a model: the attempted one is never
// echoed and the bound one is never revealed, so a refusal is no oracle for
// which models exist.
var (
	bindingInvalidJSON = clientError{
		Message: "The request body is not valid JSON.",
		Type:    "invalid_request_error",
		Code:    "invalid_json",
	}
	bindingModelNotAuthorized = clientError{
		Message: "The requested model is not served by this endpoint. Set model to this endpoint's model name.",
		Type:    "permission_error",
		Code:    "model_not_authorized",
	}
)

// writeClientError answers a refusal with a JSON error body and the request id.
func writeClientError(w http.ResponseWriter, requestID string, status int, e clientError) {
	body, _ := json.Marshal(map[string]clientError{"error": e})
	h := w.Header()
	if requestID != "" {
		h.Set(requestIDHeader, requestID)
	}
	h.Set("Content-Type", "application/json")
	h.Set("X-Content-Type-Options", "nosniff")
	h.Set("Content-Length", strconv.Itoa(len(body)))
	w.WriteHeader(status)
	_, _ = w.Write(body)
}

// validJSON reports whether body is one well-formed JSON value.
func validJSON(body []byte) bool { return json.Valid(body) }
