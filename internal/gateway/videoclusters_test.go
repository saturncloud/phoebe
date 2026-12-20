package gateway

import (
	"context"
	"errors"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// videoClustersCM builds an org's video-clusters entry per the Atlas contract
// (videoclusters.go).
func videoClustersCM(org, clusters string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      VideoClustersEntryPrefix + org,
			Namespace: registryNS,
			Labels:    map[string]string{VideoClustersLabel: "true", "saturncloud.io/managed-by": "Atlas"},
		},
		Data: map[string]string{"org_id": org, "clusters": clusters},
	}
}

func waitVideoClusters(t *testing.T, r *RegistryResolver, org string, ok func([]VideoCluster, error) bool) ([]VideoCluster, error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		got, err := r.ListVideoClusters(context.Background(), org)
		if ok(got, err) || time.Now().After(deadline) {
			return got, err
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// TestVideoClustersEntryIsReadAndNeverIndexedAsAnEndpoint: an org's entry
// gives its clusters; it never becomes an endpoint (ResolveDedicated and
// ListDedicated do not see it, so the (org, name) index is untouched); an
// update and a delete are followed.
func TestVideoClustersEntryIsReadAndNeverIndexedAsAnEndpoint(t *testing.T) {
	r, client, _ := startedRegistry(t,
		videoClustersCM("org-1", `[{"cluster":"shadeform-kc","forward_url":"https://acme-inference.kc.example.com/"}]`),
		dedicatedCM("tf-endpoint-dep-1", nil))
	got, err := r.ListVideoClusters(context.Background(), "org-1")
	if err != nil || len(got) != 1 || got[0] != (VideoCluster{Cluster: "shadeform-kc", ForwardURL: "https://acme-inference.kc.example.com"}) {
		t.Fatalf("entry: %+v %v", got, err)
	}
	if got, err := r.ListVideoClusters(context.Background(), "org-2"); err != nil || len(got) != 0 {
		t.Fatalf("an org without an entry: %+v %v", got, err)
	}
	rows, err := r.ListDedicated(context.Background(), "org-1")
	if err != nil || len(rows) != 1 || rows[0].ResourceID != "dep-1" {
		t.Fatalf("the entry reached the dedicated index: %+v %v", rows, err)
	}
	if _, err := r.ResolveDedicated(context.Background(), "org-1", VideoClustersEntryPrefix+"org-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the entry resolves as an endpoint: %v", err)
	}
	if _, err := r.Resolve(context.Background(), "org-1", VideoClustersEntryPrefix+"org-1"); !errors.Is(err, ErrNotFound) {
		t.Fatalf("the entry resolves as a shared model: %v", err)
	}

	cm := videoClustersCM("org-1", `[{"cluster":"a","forward_url":"https://x-inference.a.example.com"},{"cluster":"b","forward_url":"https://x-inference.b.example.com:8443"}]`)
	if _, err := client.CoreV1().ConfigMaps(registryNS).Update(context.Background(), cm, metav1.UpdateOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, _ := waitVideoClusters(t, r, "org-1", func(c []VideoCluster, _ error) bool { return len(c) == 2 }); len(got) != 2 {
		t.Fatalf("update not followed: %+v", got)
	}
	if err := client.CoreV1().ConfigMaps(registryNS).Delete(context.Background(), cm.Name, metav1.DeleteOptions{}); err != nil {
		t.Fatal(err)
	}
	if got, err := waitVideoClusters(t, r, "org-1", func(c []VideoCluster, err error) bool { return err == nil && len(c) == 0 }); err != nil || len(got) != 0 {
		t.Fatalf("delete not followed: %+v %v", got, err)
	}
}

// TestVideoClustersEntryInvalidFailsClosed: an entry whose org_id does not
// match its name, whose clusters do not parse, or that names a forward_url
// that is not https://host[:port] makes ListVideoClusters fail for that org
// (the list then answers 503), instead of being dropped silently.
func TestVideoClustersEntryInvalidFailsClosed(t *testing.T) {
	mismatched := videoClustersCM("org-1", `[]`)
	mismatched.Data["org_id"] = "org-2"
	for name, cm := range map[string]*corev1.ConfigMap{
		"org_id does not match the name": mismatched,
		"clusters not JSON":              videoClustersCM("org-1", `shadeform-kc`),
		"clusters not an array":          videoClustersCM("org-1", `{"cluster":"a"}`),
		"http forward_url":               videoClustersCM("org-1", `[{"cluster":"a","forward_url":"http://x-inference.a.example.com"}]`),
		"forward_url with a path":        videoClustersCM("org-1", `[{"cluster":"a","forward_url":"https://x-inference.a.example.com/v1"}]`),
		"empty forward_url":              videoClustersCM("org-1", `[{"cluster":"a","forward_url":""}]`),
	} {
		t.Run(name, func(t *testing.T) {
			r, _, _ := startedRegistry(t, cm)
			if got, err := r.ListVideoClusters(context.Background(), "org-1"); err == nil {
				t.Fatalf("accepted: %+v", got)
			}
		})
	}
}

// TestVideoClustersNotSyncedFailsClosed: before the entries' first sync
// ListVideoClusters is ErrNotSynced, never "no clusters".
func TestVideoClustersNotSyncedFailsClosed(t *testing.T) {
	r := &RegistryResolver{dedicated: newDedicatedIndex()}
	if _, err := r.ListVideoClusters(context.Background(), "org-1"); !errors.Is(err, ErrNotSynced) {
		t.Fatalf("before sync: %v", err)
	}
}
