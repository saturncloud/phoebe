package gateway

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/cache"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/saturncloud/phoebe/internal/identity"
	"github.com/saturncloud/phoebe/internal/logging"
)

// restConfig loads the Kubernetes client config: in-cluster config in
// production, a kubeconfig path for dev/tests. It mirrors the waker's config
// loading (internal/waker), which predates it and is left as is.
func restConfig(kubeconfig string) (*rest.Config, error) {
	var (
		rc  *rest.Config
		err error
	)
	if kubeconfig != "" {
		rc, err = clientcmd.BuildConfigFromFlags("", kubeconfig)
	} else {
		rc, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("gateway: kubernetes config: %w", err)
	}
	return rc, nil
}

// NewKubeClient builds the typed clientset the registry resolver watches
// with (see restConfig).
func NewKubeClient(kubeconfig string) (kubernetes.Interface, error) {
	rc, err := restConfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	return kubernetes.NewForConfig(rc)
}

// NewDynamicClient is NewKubeClient's dynamic client, for the custom
// resources phoebe reads (the DynamoGraphDeployments' ready workers).
func NewDynamicClient(kubeconfig string) (dynamic.Interface, error) {
	rc, err := restConfig(kubeconfig)
	if err != nil {
		return nil, err
	}
	return dynamic.NewForConfig(rc)
}

// THE REGISTRY CONTRACT (contract of record, coordinated with the Atlas side
// on saturn branch hugo/tf-served-model-registry — Atlas renders these
// objects; phoebe only watches them):
//
//	Kind:      ConfigMap, in the WORKLOAD namespace (gateway.namespace)
//	Label:     saturncloud.io/tf-served-model: "true"
//	Name:      tf-model-<model_id>
//	Data keys: org_id            — tenant org (the tenancy boundary)
//	           served_model_name — the request-body model= string, matched
//	                               BYTE-EXACT like every other binding
//	           resource_id       — the tf_model row id (billing resource id)
//	           base_model        — HF base id (the catalog price key)
//	           adapter           — fine-tune checkpoint id; MAY BE EMPTY
//	                               (base-model endpoint)
//	           ready             — "true" only after Atlas observes an
//	                               adapter DynamoModel ready; missing or any
//	                               other value fails closed for adapters
//	           serving_mode      — REQUIRED, exactly "shared" | "dedicated"
//	                               (SKU axis). It is load-bearing at request
//	                               time — it selects the shared price row, the
//	                               shared admission gate, and wake-from-zero
//	                               eligibility (proxy.isWakeable) — so an
//	                               empty or unrecognized value is REJECTED,
//	                               never defaulted.
//	           graph_k8s_name    — the serving DGD k8s name
//	           port              — the graph's OpenAI-compatible serve port
//	           admission_max_workers, admission_worker_capacity
//	                             — OPTIONAL room to grow (Q63, D65), per pool
//	                               (_prefill / _decode suffixes on a
//	                               disaggregated graph; unsuffixed keys are
//	                               ignored there): the Planner maximum
//	                               (integer >= 1) and whether one more worker
//	                               can be placed now (yes / no). Headroom is 0
//	                               at or above the maximum or with capacity
//	                               no, even when the other key is unknown; 1
//	                               at zero ready workers and otherwise,
//	                               including absent, empty or malformed keys.
//	           admission_max_active_requests,
//	           admission_max_reserved_kv_tokens,
//	           admission_max_prefill_tokens
//	                             — OPTIONAL admission capacity (B8):
//	                               non-negative integers, empty or absent =
//	                               no limit. With admission_capacity_unit:
//	                               per_worker (Q22) they are per-worker and
//	                               phoebe enforces each graph at the value
//	                               times (ready workers + headroom), the
//	                               headroom being one worker while the
//	                               graph can grow (Q63, below); without the
//	                               marker they are graph-level and enforced
//	                               as published; see
//	                               GraphCapacity and ReadyWorkers. The
//	                               ready workers are read only from the
//	                               DynamoGraphDeployments labelled
//	                               saturncloud.io/managed-by=Atlas
//	                               (atlasManagedSelector)
//
// Atlas guarantees (org_id, served_model_name) uniqueness across live
// registrations; the resolver still tolerates duplicates deterministically
// (see resolveClaimants) because a watch cache must never panic on data it
// didn't author.
const (
	// RegistryLabel selects the served-model registry ConfigMaps.
	RegistryLabel = "saturncloud.io/tf-served-model"
	// registryLabelSelector is the informer's server-side filter.
	registryLabelSelector = RegistryLabel + "=true"
)

// ErrNotSynced reports that the registry informer has not completed its
// initial list yet. The proxy fails CLOSED on it (503, like any resolver
// failure): before the first sync phoebe cannot distinguish "model doesn't
// exist" from "haven't loaded the registry", and a 404 would be a lie.
var ErrNotSynced = errors.New("gateway: served-model registry not synced yet")

// RegistryResolver resolves gateway (org, model) pairs from a client-go
// informer over the served-model registry ConfigMaps: a label-selected,
// namespace-scoped watch feeding an in-memory index keyed byte-exactly on
// (org_id, served_model_name). Lookups are PURE MEMORY READS — no per-request
// I/O, so no TTL cache in front (the informer IS the cache, kept fresh by the
// watch instead of by expiry).
//
// AVAILABILITY TRADEOFF (deliberate, data-plane autonomy): before the FIRST
// sync the resolver fails closed (ErrNotSynced → 503) — it has no state worth
// trusting. AFTER the first sync it never un-syncs: if the API server / hub
// connection is lost, the resolver KEEPS SERVING the last-known state while
// client-go's reflector retries in the background (each failed re-list/watch
// logs loudly via the watch error handler). A hub or API-server flap
// therefore cannot kill warm serving; the cost is that registrations made
// DURING an outage are invisible until the watch reconnects (new models 404,
// deleted models keep resolving) — bounded staleness, never a dead data
// plane.
type RegistryResolver struct {
	log      *logging.Logger
	informer cache.SharedIndexInformer
	synced   atomic.Bool

	mu sync.RWMutex
	// byKey holds every live claimant of an (org, served name) key, indexed by
	// ConfigMap name — a map, not a single row, so a transient duplicate
	// claim and its later deletion both resolve correctly (delete the winner
	// and the survivor takes over).
	byKey map[cacheKey]map[string]Resolution
	// cmKey remembers which key each ConfigMap currently claims, so an UPDATE
	// that moves a ConfigMap to a different (org, name) — or breaks it — also
	// removes the old claim.
	cmKey map[string]cacheKey
	// byGraph holds each graph's published capacity per ConfigMap, and
	// cmGraph which graph each ConfigMap last published for, so an update or
	// delete withdraws exactly that entry's contribution.
	byGraph map[string]map[string]GraphCapacity
	cmGraph map[string]string
	// workers, when set, holds each graph's ready workers: Atlas publishes
	// PER-WORKER limits and GraphCapacity multiplies them by (ready workers +
	// the headroom the entry's room to grow allows, growthInfo.headroom: one
	// worker by default, none at max workers or capacity no) (Q4(b), Q63).
	workers readyWorkerSource
	// dedicated holds the dedicated endpoint rows (dedicated.go), indexed
	// apart from the shared rows above so neither tier's lookup can return
	// the other's row.
	dedicated dedicatedIndex
	// videoClusters holds the per-org video-clusters entries by ConfigMap
	// name (videoclusters.go), from their own informer; they never enter the
	// indexes above.
	videoClustersInformer cache.SharedIndexInformer
	videoClustersSynced   atomic.Bool
	videoClusters         map[string]videoClustersEntry
}

// WithReadyWorkers makes GraphCapacity scale the published per-worker limits
// by each graph's ready workers plus the headroom its room to grow allows
// (growthInfo.headroom, Q63).
func (r *RegistryResolver) WithReadyWorkers(w readyWorkerSource) *RegistryResolver {
	r.workers = w
	return r
}

// compile-time: the registry implements the same seam the PG resolver does.
var _ Resolver = (*RegistryResolver)(nil)

// NewRegistryResolver builds the resolver and its informer over client. Call
// Run to start watching; Resolve fails closed (ErrNotSynced) until the
// initial sync completes.
func NewRegistryResolver(client kubernetes.Interface, namespace string, log *logging.Logger) *RegistryResolver {
	factory := informers.NewSharedInformerFactoryWithOptions(
		client,
		0, // no forced resync: the watch keeps the index fresh; re-lists happen on reconnect
		informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = registryLabelSelector
		}),
	)
	r := &RegistryResolver{
		log:       log,
		informer:  factory.Core().V1().ConfigMaps().Informer(),
		byKey:     map[cacheKey]map[string]Resolution{},
		cmKey:     map[string]cacheKey{},
		byGraph:   map[string]map[string]GraphCapacity{},
		cmGraph:   map[string]string{},
		dedicated: newDedicatedIndex(),

		videoClustersInformer: newVideoClustersInformer(client, namespace),
		videoClusters:         map[string]videoClustersEntry{},
	}
	_ = r.videoClustersInformer.SetWatchErrorHandler(func(_ *cache.Reflector, err error) {
		r.log.Error.Printf("gateway: video-clusters entry watch failed (%v) — the org-wide video list serves the last-known entries (or 503 before the first sync)", err)
	})
	_, _ = r.videoClustersInformer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { r.upsertVideoClusters(obj) },
		UpdateFunc: func(_, obj any) { r.upsertVideoClusters(obj) },
		DeleteFunc: func(obj any) { r.removeVideoClusters(obj) },
	})

	// Loud, periodic connectivity logging: client-go invokes this on every
	// failed list/watch (with its own backoff cadence), so an API-server
	// outage is visible in the logs for as long as it lasts — while the
	// index above keeps serving last-known state (see the type comment).
	_ = r.informer.SetWatchErrorHandler(func(_ *cache.Reflector, err error) {
		if r.synced.Load() {
			r.log.Error.Printf("gateway: served-model registry watch failed (%v) — SERVING LAST-KNOWN registrations until the watch reconnects (new/deleted models invisible)", err)
		} else {
			r.log.Error.Printf("gateway: served-model registry initial sync failing (%v) — gateway requests 503 until the first sync completes", err)
		}
	})

	_, _ = r.informer.AddEventHandler(cache.ResourceEventHandlerFuncs{
		AddFunc:    func(obj any) { r.upsert(obj) },
		UpdateFunc: func(_, obj any) { r.upsert(obj) },
		DeleteFunc: func(obj any) { r.remove(obj) },
	})
	return r
}

// Run starts the informer and flips the resolver to synced once the initial
// list completes. It does NOT block on the sync (serving must start — gateway
// requests 503 until sync); it returns when ctx is cancelled.
func (r *RegistryResolver) Run(ctx context.Context) {
	go func() {
		if cache.WaitForCacheSync(ctx.Done(), r.videoClustersInformer.HasSynced) {
			r.videoClustersSynced.Store(true)
		}
	}()
	go r.videoClustersInformer.Run(ctx.Done())
	go func() {
		if cache.WaitForCacheSync(ctx.Done(), r.informer.HasSynced) {
			r.synced.Store(true)
			r.log.Info.Printf("gateway: served-model registry synced (%d registrations)", r.size())
		}
	}()
	r.informer.Run(ctx.Done())
}

// Resolve implements Resolver from the in-memory index. No I/O.
func (r *RegistryResolver) Resolve(_ context.Context, orgID, model string) (Resolution, error) {
	if !r.synced.Load() {
		return Resolution{}, ErrNotSynced
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	claimants := r.byKey[cacheKey{org: orgID, model: model}]
	if len(claimants) == 0 {
		return Resolution{}, ErrNotFound
	}
	return r.resolveClaimants(orgID, model, claimants), nil
}

// SharedLister lists the shared models an org can call on the shared host.
// The RegistryResolver implements it; the deprecated Postgres resolver does
// not, and a shared host whose resolver does not implement it answers
// GET /v1/models with 503 (fail closed).
type SharedLister interface {
	// ListShared returns the served model names of the org's shared
	// registrations: one per (org, served name) key, sorted, no duplicates.
	// It never returns a dedicated row. ErrNotSynced before the first sync.
	ListShared(ctx context.Context, orgID string) ([]string, error)
}

var _ SharedLister = (*RegistryResolver)(nil)

// ListShared implements SharedLister from memory. A name is listed when the
// claimant Resolve would pick for its key (the lowest resource_id) is a
// shared row, so the list holds exactly the names a shared request of this
// org resolves and serves. Dedicated endpoint rows live in r.dedicated and
// are never in byKey; a legacy byKey row with serving_mode "dedicated" is
// refused by the shared host, so it is left out too (the same shared-only
// filter as the proxy's resolveGateway and orgHostSharedModelExists).
//
// A fine-tuned adapter whose ready flag is not true is still listed, like a
// base model on a parked graph: a request for it wakes the graph and is held
// until the adapter loads, or gets the retryable 503 adapter_not_loaded.
//
// byKey is keyed by (org, name), not by org, so this walks every shared
// registration under the read lock. That is a few thousand map entries at
// most, on a discovery call clients make once per session, not per
// inference request; a second per-org index kept in step with byKey would
// cost more than it saves.
func (r *RegistryResolver) ListShared(_ context.Context, orgID string) ([]string, error) {
	if !r.synced.Load() {
		return nil, ErrNotSynced
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := []string{}
	for key, claimants := range r.byKey {
		if key.org != orgID || len(claimants) == 0 {
			continue
		}
		var winner Resolution
		first := true
		for _, res := range claimants {
			if first || res.ResourceID < winner.ResourceID {
				winner, first = res, false
			}
		}
		if winner.ServingMode == identity.ServingModeShared {
			out = append(out, key.model)
		}
	}
	sort.Strings(out)
	return out, nil
}

// resolveClaimants picks the winner among ConfigMaps claiming one (org, name)
// key: the lexicographically-lowest resource_id — DETERMINISTIC, so every
// request (and every phoebe replica) agrees, and a duplicate can never make
// resolution flap between two resources per-request. More than one claimant
// should be impossible (Atlas enforces uniqueness on live registrations) —
// it is logged loudly as the Atlas-side bug it would be, but the resolver
// must not panic or fail serving over data it didn't author.
func (r *RegistryResolver) resolveClaimants(orgID, model string, claimants map[string]Resolution) Resolution {
	if len(claimants) == 1 {
		for _, res := range claimants {
			return res
		}
	}
	winner := Resolution{}
	names := make([]string, 0, len(claimants))
	for name, res := range claimants {
		names = append(names, name)
		if winner.ResourceID == "" || res.ResourceID < winner.ResourceID {
			winner = res
		}
	}
	sort.Strings(names)
	r.log.Error.Printf("gateway: %d registry ConfigMaps claim (org=%s, model=%q): %v — Atlas uniqueness violated; deterministically serving resource_id=%s (lowest)",
		len(claimants), orgID, model, names, winner.ResourceID)
	return winner
}

// upsert indexes a ConfigMap (add or update). A row that fails validation is
// logged and DE-indexed (an update can break a previously-valid row; leaving
// the stale claim would serve a registration Atlas no longer asserts).
func (r *RegistryResolver) upsert(obj any) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if old, had := r.cmKey[cm.Name]; had {
		r.dropClaimLocked(cm.Name, old)
	}
	if isDedicatedEndpointConfigMap(cm) {
		// A dedicated endpoint row (issue #71) is indexed only in the
		// dedicated index: the shared-tier Resolve never sees it.
		r.upsertDedicatedLocked(cm)
		return
	}
	r.dedicated.drop(cm.Name)
	res, key, err := parseRegistryConfigMap(cm)
	if err != nil {
		r.log.Error.Printf("gateway: ignoring registry ConfigMap %s/%s: %v", cm.Namespace, cm.Name, err)
		return
	}
	capacity, badValues, badUnit, badGrowth := parseGraphCapacity(cm.Data)
	if len(badValues) > 0 {
		r.log.Error.Printf("gateway: registry ConfigMap %s/%s publishes malformed admission capacity %v — ignoring those limits (no limit)", cm.Namespace, cm.Name, badValues)
	}
	if len(badGrowth) > 0 {
		r.log.Error.Printf("gateway: registry ConfigMap %s/%s publishes malformed admission growth keys %v — room to grow unknown, keeping one worker of headroom (limits still enforced)", cm.Namespace, cm.Name, badGrowth)
	}
	if badUnit != "" {
		r.log.Error.Printf("gateway: registry ConfigMap %s/%s publishes unknown %s — enforcing its admission limits as published, as graph-level values (not multiplied by ready workers)", cm.Namespace, cm.Name, badUnit)
	}
	if capacity.Any() {
		if r.byGraph[res.GraphK8sName] == nil {
			r.byGraph[res.GraphK8sName] = map[string]GraphCapacity{}
		}
		r.byGraph[res.GraphK8sName][cm.Name] = capacity
		r.cmGraph[cm.Name] = res.GraphK8sName
	}
	if r.byKey[key] == nil {
		r.byKey[key] = map[string]Resolution{}
	}
	r.byKey[key][cm.Name] = res
	if n := len(r.byKey[key]); n > 1 {
		r.log.Error.Printf("gateway: registry ConfigMap %s joins %d existing claim(s) on (org=%s, model=%q) — Atlas uniqueness violated", cm.Name, n-1, key.org, key.model)
	}
	r.cmKey[cm.Name] = key
}

// remove de-indexes a deleted ConfigMap (handles the tombstone the informer
// delivers when a delete was observed late).
func (r *RegistryResolver) remove(obj any) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		tomb, ok := obj.(cache.DeletedFinalStateUnknown)
		if !ok {
			return
		}
		if cm, ok = tomb.Obj.(*corev1.ConfigMap); !ok {
			return
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if key, had := r.cmKey[cm.Name]; had {
		r.dropClaimLocked(cm.Name, key)
	}
	r.dedicated.drop(cm.Name)
}

// dropClaimLocked removes one ConfigMap's claim and its published capacity.
// Caller holds mu.
func (r *RegistryResolver) dropClaimLocked(cmName string, key cacheKey) {
	if claims := r.byKey[key]; claims != nil {
		delete(claims, cmName)
		if len(claims) == 0 {
			delete(r.byKey, key)
		}
	}
	delete(r.cmKey, cmName)
	if graph, had := r.cmGraph[cmName]; had {
		if caps := r.byGraph[graph]; caps != nil {
			delete(caps, cmName)
			if len(caps) == 0 {
				delete(r.byGraph, graph)
			}
		}
		delete(r.cmGraph, cmName)
	}
}

// GraphCapacity returns the admission capacity phoebe enforces for graph.
// Each registry entry that wins its (org, served name) key is read in its own
// unit first. An entry marked admission_capacity_unit: per_worker is
// multiplied by the graph's (or, when disaggregated, the bounding pool's)
// ready workers plus the headroom its room to grow allows
// (growthInfo.headroom, Q63), or by GraphLimitHeadroomWorkers alone when no
// ReadyWorkers source is attached.
// An unmarked or unknown-unit entry is a graph-level value and is used as
// published. The tightest value per limit across these entries is returned
// (Q22, D55a). A ConfigMap that loses a duplicate claim (see
// resolveClaimants) does not serve traffic, so its capacity values do not
// count either: a stale duplicate must not cap the graph for as long as it
// lives. Before the first sync, or for a graph with nothing published, it
// returns no limits: "no profile and no override" means no capacity limit
// (ruling 2026-10-12). Pure memory read.
func (r *RegistryResolver) GraphCapacity(graph string) GraphCapacity {
	scaled, _ := r.GraphCapacities(graph)
	return scaled
}

// GraphRequestCapacity is the capacity ONE request is checked against to
// decide that it can never fit (Q24): the tightest value per limit across the
// graph's claim-winning entries, NOT scaled by ready workers. A single request
// runs on a single worker, so a per-worker entry's own value is the most any
// one request can use; a graph-level entry (no unit marker) is its published
// value, as before. Pure memory read.
func (r *RegistryResolver) GraphRequestCapacity(graph string) GraphCapacity {
	_, perRequest := r.GraphCapacities(graph)
	return perRequest
}

// GraphCapacities returns GraphCapacity and GraphRequestCapacity for graph
// from ONE locked read of the registry, so a ConfigMap update cannot land
// between them and pair a scaled capacity from one registry state with a
// per-request capacity from another. Pure memory read.
func (r *RegistryResolver) GraphCapacities(graph string) (scaled, perRequest GraphCapacity) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	caps := r.byGraph[graph]
	scaledWinners := make(map[string]GraphCapacity, len(caps))
	perRequestWinners := make(map[string]GraphCapacity, len(caps))
	// One ready-worker read per call, shared by every aggregated entry of the
	// graph, so the entries are scaled against one count.
	ready := int64(-1)
	for cmName, c := range caps {
		if !r.winsClaimLocked(cmName) {
			continue
		}
		perRequestWinners[cmName] = c
		switch {
		case c.PerWorker && c.Disaggregated:
			// Each value scales with the pool that bounds it (Q50), and the
			// headroom follows that pool's room to grow (Q63).
			entry := c
			c = c.ScaledByPool(func(pool string) int64 {
				return r.poolMultiplierLocked(graph, pool, entry.growthFor(pool))
			})
		case c.PerWorker:
			if r.workers == nil {
				c = c.Scaled(GraphLimitHeadroomWorkers)
				break
			}
			if ready < 0 {
				ready = r.workers.Ready(graph)
				if ready < 0 {
					ready = 0
				}
			}
			c = c.Scaled(withHeadroom(ready, c.WorkerGrowth))
		}
		scaledWinners[cmName] = c
	}
	return tightest(scaledWinners), tightest(perRequestWinners)
}

// poolMultiplierLocked is what a per-worker value of one pool of a
// disaggregated graph is multiplied by: that pool's ready workers plus the
// headroom its room to grow allows (Q4(b) applied per pool, Q50, Q63).
// Without a ready-worker source it is the headroom alone (one worker's
// worth), the same fail-tight reading.
func (r *RegistryResolver) poolMultiplierLocked(graph, pool string, growth growthInfo) int64 {
	if r.workers == nil {
		return GraphLimitHeadroomWorkers
	}
	return withHeadroom(r.workers.ReadyPool(graph, pool), growth)
}

// withHeadroom is ready workers (negative read as 0) plus the headroom
// growth allows, saturating at the int64 maximum.
func withHeadroom(ready int64, growth growthInfo) int64 {
	if ready < 0 {
		ready = 0
	}
	h := growth.headroom(ready)
	if ready > math.MaxInt64-h {
		return math.MaxInt64
	}
	return ready + h
}

// winsClaimLocked reports whether cmName is the claimant resolveClaimants
// serves for its (org, served name) key: no other claimant on that key has a
// lower resource_id. Claimants that tie on the lowest resource_id all count
// as winners, so the answer never depends on map iteration order. Caller
// holds mu (read or write).
func (r *RegistryResolver) winsClaimLocked(cmName string) bool {
	key, ok := r.cmKey[cmName]
	if !ok {
		return false
	}
	claims := r.byKey[key]
	mine, ok := claims[cmName]
	if !ok {
		return false
	}
	for _, other := range claims {
		if other.ResourceID < mine.ResourceID {
			return false
		}
	}
	return true
}

func (r *RegistryResolver) size() int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.byKey)
}

// parseRegistryConfigMap validates a registry ConfigMap against the contract
// above. org_id, served_model_name, resource_id, base_model, and
// graph_k8s_name are REQUIRED (a row missing any of them cannot be routed
// AND billed correctly — indexing it would serve unbillable or unroutable
// traffic); serving_mode is REQUIRED and must be exactly "shared" or
// "dedicated", because phoebe derives the SKU price row, the shared admission
// gate, and wake-from-zero eligibility (proxy.isWakeable) from it — a row
// phoebe cannot attribute to an SKU must not serve traffic, so the fail-closed
// choice is to reject the ConfigMap (upsert logs it and de-indexes the row)
// rather than to silently default. Only adapter may be empty (a base-model
// endpoint). An unparseable port is tolerated as 0 (the proxy falls back to
// the configured gateway.port) — wrong-but-recoverable, unlike the identity
// fields.
func parseRegistryConfigMap(cm *corev1.ConfigMap) (Resolution, cacheKey, error) {
	d := cm.Data
	for _, req := range []string{"org_id", "served_model_name", "resource_id", "base_model", "graph_k8s_name"} {
		if d[req] == "" {
			return Resolution{}, cacheKey{}, fmt.Errorf("missing required data key %q", req)
		}
	}
	if !identity.ValidServingMode(d["serving_mode"]) {
		return Resolution{}, cacheKey{}, fmt.Errorf("invalid serving_mode %q (must be %q or %q)",
			d["serving_mode"], identity.ServingModeShared, identity.ServingModeDedicated)
	}
	res := Resolution{
		ResourceID:   d["resource_id"],
		BaseModel:    d["base_model"],
		Adapter:      d["adapter"],
		Ready:        d["adapter"] == "" || d["ready"] == "true",
		ServingMode:  d["serving_mode"],
		GraphK8sName: d["graph_k8s_name"],
	}
	if p := d["port"]; p != "" {
		port, err := strconv.Atoi(p)
		if err != nil || port < 1 || port > 65535 {
			// Recoverable: route on the configured default port instead.
			res.Port = 0
		} else {
			res.Port = port
		}
	}
	return res, cacheKey{org: d["org_id"], model: d["served_model_name"]}, nil
}

// WaitSynced blocks until the initial sync completes or the timeout elapses,
// reporting whether it synced. For startup logging/tests only — Resolve does
// its own fail-closed check and never blocks.
func (r *RegistryResolver) WaitSynced(timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if r.synced.Load() && r.videoClustersSynced.Load() {
			return true
		}
		time.Sleep(5 * time.Millisecond)
	}
	return r.synced.Load() && r.videoClustersSynced.Load()
}
