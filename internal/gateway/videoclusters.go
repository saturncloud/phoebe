package gateway

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/cache"
)

// THE PER-ORG VIDEO-CLUSTERS ENTRY (issue #13, video generation on remote
// clusters, Revision F4; contract of record: saturn-architecture-docs
// agent-wip/evidence/video-13-rebuild/video-clusters-entry-shape.md, defined
// in Atlas's pdc/tf_endpoint_registry.py). Video generation runs on whichever
// cluster serves the endpoint, and each cluster keeps its own jobs, so after
// an endpoint is deleted no endpoint row points at the cluster that still
// holds its videos. Atlas therefore writes, to every cluster that serves org
// hosts, one ConfigMap per org listing the OTHER clusters that may still hold
// that org's video files:
//
//	Name:      tf-video-clusters-<org_id>
//	Labels:    saturncloud.io/tf-video-clusters: "true" (this informer's selector)
//	           (never saturncloud.io/tf-served-model or tf-endpoint, so the
//	           served-model informer and the (org, name) index never see it)
//	Data keys: org_id    — the org (must equal the name's suffix)
//	           clusters  — compact JSON array of
//	                       {"cluster": "<name>", "forward_url": "https://<label>-inference.<domain>"}
//
// phoebe uses it, together with the org's live endpoint rows, as the clusters
// to ask for the org-wide video list and for a by-id read, download or delete
// this cluster does not hold (internal/proxy). It carries no endpoint name and
// is kept apart from the dedicated index, so ResolveDedicated, ListDedicated
// and the (org, name) uniqueness they rely on are untouched.
//
// Fail closed: an entry that does not parse is not dropped silently, it makes
// ListVideoClusters fail for its org, so the list answers 503 rather than a
// page that may be missing that org's videos.

// VideoClustersLabel selects the video-clusters entries.
const VideoClustersLabel = "saturncloud.io/tf-video-clusters"

// VideoClustersEntryPrefix is the name of an org's entry without the org id.
const VideoClustersEntryPrefix = "tf-video-clusters-"

// VideoCluster is one other cluster that may hold an org's videos.
type VideoCluster struct {
	Cluster    string `json:"cluster"`
	ForwardURL string `json:"forward_url"`
}

// videoClustersEntry is one parsed entry, or why it did not parse.
type videoClustersEntry struct {
	clusters []VideoCluster
	err      error
}

// parseVideoClustersConfigMap validates an entry.
func parseVideoClustersConfigMap(cm *corev1.ConfigMap) ([]VideoCluster, error) {
	org, ok := strings.CutPrefix(cm.Name, VideoClustersEntryPrefix)
	if !ok || org == "" {
		return nil, fmt.Errorf("name %q does not start with %q", cm.Name, VideoClustersEntryPrefix)
	}
	if cm.Data["org_id"] != org {
		return nil, fmt.Errorf("org_id %q does not match the name's org %q", cm.Data["org_id"], org)
	}
	var clusters []VideoCluster
	if err := json.Unmarshal([]byte(cm.Data["clusters"]), &clusters); err != nil {
		return nil, fmt.Errorf("clusters is not a JSON array of {cluster, forward_url}: %w", err)
	}
	for i, c := range clusters {
		if err := ValidForwardURL(c.ForwardURL); err != nil {
			return nil, fmt.Errorf("clusters[%d] (%q): %w", i, c.Cluster, err)
		}
		clusters[i].ForwardURL = strings.TrimRight(c.ForwardURL, "/")
	}
	return clusters, nil
}

// newVideoClustersInformer is the informer over the entries, in the same
// namespace as the served-model registry.
func newVideoClustersInformer(client kubernetes.Interface, namespace string) cache.SharedIndexInformer {
	factory := informers.NewSharedInformerFactoryWithOptions(
		client, 0,
		informers.WithNamespace(namespace),
		informers.WithTweakListOptions(func(o *metav1.ListOptions) {
			o.LabelSelector = VideoClustersLabel + "=true"
		}),
	)
	return factory.Core().V1().ConfigMaps().Informer()
}

func (r *RegistryResolver) upsertVideoClusters(obj any) {
	cm, ok := obj.(*corev1.ConfigMap)
	if !ok {
		return
	}
	clusters, err := parseVideoClustersConfigMap(cm)
	if err != nil {
		r.log.Error.Printf("gateway: video-clusters entry %s/%s is invalid (%v); the org-wide video list of its org answers 503 until Atlas rewrites it", cm.Namespace, cm.Name, err)
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.videoClusters == nil {
		r.videoClusters = map[string]videoClustersEntry{}
	}
	r.videoClusters[cm.Name] = videoClustersEntry{clusters: clusters, err: err}
}

func (r *RegistryResolver) removeVideoClusters(obj any) {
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
	delete(r.videoClusters, cm.Name)
}

// errVideoClustersEntryInvalid reports an org whose entry does not parse.
var errVideoClustersEntryInvalid = errors.New("gateway: the org's video-clusters entry is invalid")

// ListVideoClusters implements DedicatedResolver: the other clusters that
// may hold the org's videos, from its video-clusters entry (none when it has
// no entry). ErrNotSynced before the entries' first sync; an error when the
// org's entry is invalid. Pure memory read.
func (r *RegistryResolver) ListVideoClusters(_ context.Context, orgID string) ([]VideoCluster, error) {
	if !r.videoClustersSynced.Load() {
		return nil, ErrNotSynced
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	e, ok := r.videoClusters[VideoClustersEntryPrefix+orgID]
	if !ok {
		return nil, nil
	}
	if e.err != nil {
		return nil, fmt.Errorf("%w: %v", errVideoClustersEntryInvalid, e.err)
	}
	return append([]VideoCluster(nil), e.clusters...), nil
}
