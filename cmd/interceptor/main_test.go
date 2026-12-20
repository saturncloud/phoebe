package main

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/saturncloud/phoebe/internal/admission"
	"github.com/saturncloud/phoebe/internal/atlastoken"
	"github.com/saturncloud/phoebe/internal/config"
	"github.com/saturncloud/phoebe/internal/emit"
	"github.com/saturncloud/phoebe/internal/gateway"
	"github.com/saturncloud/phoebe/internal/identity"
	"github.com/saturncloud/phoebe/internal/logging"
	"github.com/saturncloud/phoebe/internal/metering"
	"github.com/saturncloud/phoebe/internal/proxy"
)

func loadTestSettings(t *testing.T, yaml string) *config.Settings {
	t.Helper()
	path := filepath.Join(t.TempDir(), "settings.yaml")
	if err := os.WriteFile(path, []byte(yaml), 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := config.Load(path)
	if err != nil {
		t.Fatalf("load settings: %v", err)
	}
	return s
}

// The 2026-10-06 QA fix: with admission.enabled=false and only the metering
// Valkey configured, the interceptor still builds an admitter, so contract
// limits are enforced.
func TestBuildAdmissionContractOnlyFromMeteringStore(t *testing.T) {
	mr := miniredis.RunT(t)
	admitter, closeAdmission := buildAdmission(loadTestSettings(t, "emit:\n  valkeyAddr: "+mr.Addr()+"\n"), logging.New(logging.ERROR))
	defer closeAdmission()
	if admitter == nil {
		t.Fatal("no admitter with admission.enabled=false and emit.valkeyAddr set: contract limits would not be enforced")
	}
}

func TestBuildAdmissionWithoutStoreReturnsNil(t *testing.T) {
	admitter, closeAdmission := buildAdmission(loadTestSettings(t, "admission:\n  enabled: false\n"), logging.New(logging.ERROR))
	defer closeAdmission()
	if admitter != nil {
		t.Fatalf("admitter=%v with no store configured, want nil", admitter)
	}
}

func TestBuildAdmissionEnabledFalseDropsOperatorTiers(t *testing.T) {
	mr := miniredis.RunT(t)
	s := loadTestSettings(t, "emit:\n  valkeyAddr: "+mr.Addr()+"\nadmission:\n  enabled: false\n"+
		"  platform:\n    requestsPerWindow: 1\n    maxActiveRequests: 1\n    window: 1m\n")
	admitter, closeAdmission := buildAdmission(s, logging.New(logging.ERROR))
	defer closeAdmission()
	if admitter == nil {
		t.Fatal("no admitter built")
	}
	for i := 0; i < 3; i++ {
		_, err := admitter.Admit(context.Background(), admission.Request{
			Graph: "graph-a", Organization: "org-a", Owner: "owner-a", Model: "m",
			PrefillTokens: 10, EstimatedInputTokens: 10, ReservedOutputTokens: 20,
		})
		if err != nil {
			t.Fatalf("request %d: %v, want admitted (operator tiers are off under admission.enabled=false)", i+1, err)
		}
	}
}

// When admission.valkeyAddr is empty the admission store falls back to the
// metering Valkey, which couples admission to the metering stream's memory
// cap. Startup must say so, naming both settings.
func TestBuildAdmissionLogsMeteringStoreFallback(t *testing.T) {
	mr := miniredis.RunT(t)
	logs := func(yaml string) string {
		var buf bytes.Buffer
		logger := &logging.Logger{Debug: log.New(io.Discard, "", 0), Info: log.New(&buf, "", 0), Warn: log.New(&buf, "", 0), Error: log.New(&buf, "", 0)}
		_, closeAdmission := buildAdmission(loadTestSettings(t, yaml), logger)
		closeAdmission()
		return buf.String()
	}
	fallback := logs("emit:\n  valkeyAddr: " + mr.Addr() + "\n")
	if !strings.Contains(fallback, "admission.valkeyAddr is empty") || !strings.Contains(fallback, "emit.valkeyAddr ("+mr.Addr()+")") {
		t.Fatalf("metering-store fallback not logged with both settings named: %q", fallback)
	}
	explicit := logs("emit:\n  valkeyAddr: " + mr.Addr() + "\nadmission:\n  valkeyAddr: " + mr.Addr() + "\n")
	if strings.Contains(explicit, "admission.valkeyAddr is empty") {
		t.Fatalf("fallback logged although admission.valkeyAddr is set: %q", explicit)
	}
}

// serviceToken is a JWT-shaped token that expires in 2100 (atlastoken reads
// only its exp).
var serviceToken = "e30." + base64.RawURLEncoding.EncodeToString([]byte(`{"exp":4102444800}`)) + ".sig"

func TestBuildWakerConnectsBothModesToAtlas(t *testing.T) {
	var wakeCalls int
	// Atlas over https only (atlastoken.CheckAtlasURL); the graph frontend
	// phoebe probes after the wake stays plain http.
	atlas := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/internal/token-factory/inference-endpoints/wake" {
			http.NotFound(w, r)
			return
		}
		wakeCalls++
		if got := r.Header.Get("Authorization"); got != "token "+serviceToken {
			t.Fatalf("Authorization = %q, want the service token", got)
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer atlas.Close()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/models" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write([]byte(`{"object":"list","data":[{"id":"model-a"}]}`))
	}))
	defer upstream.Close()
	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatal(err)
	}
	// The waker clones http.DefaultTransport: let it trust the test server.
	defaultTransport := http.DefaultTransport
	http.DefaultTransport = atlas.Client().Transport
	defer func() { http.DefaultTransport = defaultTransport }()
	t.Setenv(internalWakeTokenEnv, "")
	tokenFile := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(tokenFile, []byte(serviceToken), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv(atlastoken.EnvFile, tokenFile)

	s := &config.Settings{}
	s.Wake.Enabled = true
	s.Wake.AtlasURL = atlas.URL
	built := buildWaker(s, logging.New(logging.ERROR))
	if built == nil {
		t.Fatal("buildWaker returned nil for a valid Atlas configuration")
	}
	err = built.Wake(context.Background(), proxy.WakeTarget{
		ResourceID: "dep-1", UpstreamHost: upstreamURL.Host, ServedModel: "model-a",
		ServingMode: identity.ServingModeDedicated,
	})
	if err != nil {
		t.Fatalf("dedicated Wake: %v", err)
	}
	if wakeCalls != 1 {
		t.Fatalf("Atlas wake calls = %d, want 1", wakeCalls)
	}
	err = built.Wake(context.Background(), proxy.WakeTarget{
		ResourceID: "model-1", UpstreamHost: upstreamURL.Host, ServedModel: "model-a",
		ServingMode: identity.ServingModeShared,
	})
	if err != nil {
		t.Fatalf("shared Wake: %v", err)
	}
	if wakeCalls != 2 {
		t.Fatalf("Atlas wake calls = %d, want 2", wakeCalls)
	}
}

func TestBuildWakerLogsMissingDedicatedToken(t *testing.T) {
	t.Setenv(internalWakeTokenEnv, "")
	t.Setenv(atlastoken.EnvFile, "")
	var buf bytes.Buffer
	logger := &logging.Logger{
		Debug: log.New(io.Discard, "", 0),
		Info:  log.New(io.Discard, "", 0),
		Warn:  log.New(&buf, "", 0),
		Error: log.New(&buf, "", 0),
	}
	s := &config.Settings{}
	s.Wake.Enabled = true
	s.Wake.AtlasURL = "https://app.example.com"
	if built := buildWaker(s, logger); built != nil {
		t.Fatalf("buildWaker returned %T without %s, want nil", built, internalWakeTokenEnv)
	}
	if got := buf.String(); !strings.Contains(got, "Atlas actuator unavailable") || !strings.Contains(got, "no Atlas service token file") {
		t.Fatalf("missing-token startup log = %q", got)
	}
}

// TestBuildTopologyDisabledLogsTheReason: wherever the topology index cannot
// run, buildTopology returns nil (serving continues) and logs a warning that
// names the setting responsible, so revision-0 rollups have an operator signal.
func TestBuildTopologyDisabledLogsTheReason(t *testing.T) {
	cases := []struct {
		name   string
		gw     config.GatewaySettings
		reason string
	}{
		{"gateway disabled", config.GatewaySettings{Enabled: false, Namespace: "ns"}, "gateway.enabled=false"},
		{"legacy resolver", config.GatewaySettings{Enabled: true, LegacyPostgresResolver: true, Namespace: "ns"}, "gateway.legacyPostgresResolver=true"},
		{"empty namespace", config.GatewaySettings{Enabled: true}, "gateway.namespace is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			logger := &logging.Logger{Debug: log.New(io.Discard, "", 0), Info: log.New(io.Discard, "", 0), Warn: log.New(&buf, "", 0), Error: log.New(io.Discard, "", 0)}
			s := &config.Settings{Gateway: tc.gw}
			idx, closeTopology := buildTopology(s, logger)
			closeTopology()
			if idx != nil {
				t.Fatalf("buildTopology returned an index although %s", tc.reason)
			}
			out := buf.String()
			if !strings.Contains(out, "graph topology index disabled ("+tc.reason+")") || !strings.Contains(out, "including dedicated traffic") {
				t.Fatalf("warning does not name %q: %q", tc.reason, out)
			}
		})
	}
}

func warnCaptureLogger(buf *bytes.Buffer) *logging.Logger {
	return &logging.Logger{Debug: log.New(io.Discard, "", 0), Info: log.New(io.Discard, "", 0), Warn: log.New(buf, "", 0), Error: log.New(io.Discard, "", 0)}
}

// TestBuildTopologyKubeClientErrorDisablesAndWarns: when the kubernetes
// client cannot be built, buildTopology returns nil (serving continues, no
// Fatalf) and logs a warning that the index is disabled.
func TestBuildTopologyKubeClientErrorDisablesAndWarns(t *testing.T) {
	var buf bytes.Buffer
	s := &config.Settings{Gateway: config.GatewaySettings{Enabled: true, Namespace: "ns", Kubeconfig: "/nonexistent/kubeconfig"}}
	done := make(chan struct{})
	var idx *gateway.TopologyIndex
	go func() {
		defer close(done)
		var closeTopology func()
		idx, closeTopology = buildTopology(s, warnCaptureLogger(&buf))
		closeTopology()
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("buildTopology blocked on a kube client error")
	}
	if idx != nil {
		t.Fatalf("buildTopology returned an index although the kube client failed: %v", idx)
	}
	if out := buf.String(); !strings.Contains(out, "graph topology index disabled") {
		t.Fatalf("kube client error not logged as a disabled index: %q", out)
	}
}

// TestBuildTopologySyncTimeoutKeepsServing: when the ConfigMap list never
// completes, buildTopology gives up after topologySyncWait, returns the
// (non-nil, still running) index so serving starts, and warns naming the wait.
func TestBuildTopologySyncTimeoutKeepsServing(t *testing.T) {
	block := make(chan struct{})
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-block
		return false, nil, nil
	})
	prevWait, prevClient := topologySyncWait, newTopologyKubeClient
	topologySyncWait = 200 * time.Millisecond
	newTopologyKubeClient = func(string) (kubernetes.Interface, error) { return client, nil }
	t.Cleanup(func() { topologySyncWait, newTopologyKubeClient = prevWait, prevClient })

	var buf bytes.Buffer
	s := &config.Settings{Gateway: config.GatewaySettings{Enabled: true, Namespace: "ns"}}
	start := time.Now()
	idx, closeTopology := buildTopology(s, warnCaptureLogger(&buf))
	elapsed := time.Since(start)
	closeTopology()
	close(block)

	if elapsed > 2*time.Second {
		t.Fatalf("buildTopology took %s with a 200ms sync wait: the wait is not bounded", elapsed)
	}
	if idx == nil {
		t.Fatal("buildTopology returned nil on a sync timeout; serving must continue with the running index")
	}
	if out := buf.String(); !strings.Contains(out, "not synced within 200ms") {
		t.Fatalf("sync timeout warning does not name the wait: %q", out)
	}
}

// policyTestAdmitter builds an admitter with the operator tiers on, over a
// throwaway Valkey, and settings whose gateway section the caller sets.
func policyTestAdmitter(t *testing.T) (*config.Settings, *admission.RedisAdmitter) {
	t.Helper()
	mr := miniredis.RunT(t)
	s := loadTestSettings(t, "admission:\n  enabled: true\n  valkeyAddr: "+mr.Addr()+"\n"+
		"  organization:\n    maxActiveRequests: 20\n    window: 1m\n")
	client := admission.NewValkeyClient(mr.Addr())
	t.Cleanup(func() { _ = client.Close() })
	return s, admission.New(client, s.Admission)
}

func captureAllLogger(buf *bytes.Buffer) *logging.Logger {
	return &logging.Logger{Debug: log.New(io.Discard, "", 0), Info: log.New(buf, "", 0), Warn: log.New(buf, "", 0), Error: log.New(buf, "", 0)}
}

// TestBuildAdmissionPolicyNotWatchedWarnsNamingTheReason: with the operator
// tiers on, every gateway setting that keeps the policy watcher off is logged
// at Warn with its name, since Atlas still publishes caps this replica ignores.
func TestBuildAdmissionPolicyNotWatchedWarnsNamingTheReason(t *testing.T) {
	cases := []struct {
		name   string
		gw     config.GatewaySettings
		reason string
	}{
		{"gateway disabled", config.GatewaySettings{Enabled: false, Namespace: "ns"}, "gateway.enabled=false"},
		{"legacy resolver", config.GatewaySettings{Enabled: true, LegacyPostgresResolver: true, Namespace: "ns"}, "gateway.legacyPostgresResolver=true"},
		{"empty namespace", config.GatewaySettings{Enabled: true}, "gateway.namespace is empty"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			s, admitter := policyTestAdmitter(t)
			s.Gateway = tc.gw
			var buf bytes.Buffer
			closePolicy := buildAdmissionPolicy(s, admitter, warnCaptureLogger(&buf))
			closePolicy()
			want := "admission policy: not watching ConfigMap " + gateway.AdmissionPolicyConfigMap + " (" + tc.reason + ")"
			if out := buf.String(); !strings.Contains(out, want) || !strings.Contains(out, "Helm admission values stay in force") {
				t.Fatalf("warning does not name %q: %q", tc.reason, out)
			}
		})
	}
}

// TestBuildAdmissionPolicyQuietWhenOperatorTiersOff: admission.enabled=false
// (and no admitter) are logged by buildAdmission; the policy builder adds
// nothing.
func TestBuildAdmissionPolicyQuietWhenOperatorTiersOff(t *testing.T) {
	s, admitter := policyTestAdmitter(t)
	s.Admission.Enabled = false
	var buf bytes.Buffer
	buildAdmissionPolicy(s, admitter, captureAllLogger(&buf))()
	buildAdmissionPolicy(s, nil, captureAllLogger(&buf))()
	if buf.Len() != 0 {
		t.Fatalf("unexpected log with operator tiers off: %q", buf.String())
	}
}

// TestBuildAdmissionPolicyAppliesThePublishedPolicyBeforeServing: the
// ConfigMap that exists at startup is applied before buildAdmissionPolicy
// returns, so a restarted replica never serves on the looser Helm values.
func TestBuildAdmissionPolicyAppliesThePublishedPolicyBeforeServing(t *testing.T) {
	s, admitter := policyTestAdmitter(t)
	s.Gateway = config.GatewaySettings{Enabled: true, Namespace: "ns"}
	client := fake.NewSimpleClientset(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name: gateway.AdmissionPolicyConfigMap, Namespace: "ns",
			Labels: map[string]string{gateway.AdmissionPolicyLabel: "true"},
		},
		Data: map[string]string{"revision": "r3", "organization.maxActiveRequests": "4"},
	})
	prev := newAdmissionPolicyKubeClient
	newAdmissionPolicyKubeClient = func(string) (kubernetes.Interface, error) { return client, nil }
	t.Cleanup(func() { newAdmissionPolicyKubeClient = prev })

	var buf bytes.Buffer
	closePolicy := buildAdmissionPolicy(s, admitter, captureAllLogger(&buf))
	defer closePolicy()
	got := admitter.Settings().Organization.MaxActiveRequests
	if got == nil || *got != 4 {
		t.Fatalf("org maxActiveRequests=%v on return, want the published 4", got)
	}
	if out := buf.String(); !strings.Contains(out, `revision "r3" in force`) {
		t.Fatalf("startup log does not name the revision in force: %q", out)
	}
}

// TestBuildAdmissionPolicySyncTimeoutLogsErrorAndKeepsServing: when the first
// read never completes, startup waits only admissionPolicySyncWait, keeps
// serving on the Helm values and logs an error saying the admin limits are not
// enforced.
func TestBuildAdmissionPolicySyncTimeoutLogsErrorAndKeepsServing(t *testing.T) {
	s, admitter := policyTestAdmitter(t)
	s.Gateway = config.GatewaySettings{Enabled: true, Namespace: "ns"}
	block := make(chan struct{})
	client := fake.NewSimpleClientset()
	client.PrependReactor("list", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		<-block
		return false, nil, nil
	})
	prevWait, prevClient := admissionPolicySyncWait, newAdmissionPolicyKubeClient
	admissionPolicySyncWait = 200 * time.Millisecond
	newAdmissionPolicyKubeClient = func(string) (kubernetes.Interface, error) { return client, nil }
	t.Cleanup(func() { admissionPolicySyncWait, newAdmissionPolicyKubeClient = prevWait, prevClient })

	var buf bytes.Buffer
	start := time.Now()
	closePolicy := buildAdmissionPolicy(s, admitter, captureAllLogger(&buf))
	elapsed := time.Since(start)
	closePolicy()
	close(block)

	if elapsed > 2*time.Second {
		t.Fatalf("buildAdmissionPolicy took %s with a 200ms wait: the wait is not bounded", elapsed)
	}
	if got := admitter.Settings().Organization.MaxActiveRequests; got == nil || *got != 20 {
		t.Fatalf("org maxActiveRequests=%v, want the Helm 20 while unsynced", got)
	}
	if out := buf.String(); !strings.Contains(out, "not read within 200ms") || !strings.Contains(out, "NOT enforced until it syncs") {
		t.Fatalf("sync timeout not logged as an error naming the wait: %q", out)
	}
}

// walPathThatFailsNew returns a WAL path that emit.New refuses, even as root. A
// transient open error no longer fails New (the wal starts poisoned and retries), so
// this uses a case that still does: a legacy WAL file whose staging rename is blocked
// by a non-empty directory at "<path>.importing".
func walPathThatFailsNew(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "wal")
	if err := os.WriteFile(path, []byte("{}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(path+".importing", "blocker"), 0o755); err != nil {
		t.Fatal(err)
	}
	return path
}

// TestBuildEmitterFailedWALClosesValkeyClient: when the WAL cannot open, the
// fallback floor emitter never uses Valkey, so the client built for the durable
// emitter must be closed instead of holding its connection pool open for the
// life of the process. The serving fallback itself must stay in place.
func TestBuildEmitterFailedWALClosesValkeyClient(t *testing.T) {
	mr := miniredis.RunT(t)
	s := &config.Settings{}
	s.Emit.ValkeyAddr = mr.Addr()
	s.Emit.WALPath = walPathThatFailsNew(t)

	var client *redis.Client
	var buf bytes.Buffer
	emitter, closeEmitter := buildEmitterWithClient(s, captureAllLogger(&buf), func(addr string) *redis.Client {
		client = redis.NewClient(&redis.Options{Addr: addr})
		return client
	})
	defer closeEmitter()

	if client == nil {
		t.Fatal("the Valkey client constructor was not called, so this test proves nothing")
	}
	if err := client.Ping(context.Background()).Err(); !errors.Is(err, redis.ErrClosed) {
		t.Errorf("Ping on the client after the fallback = %v, want redis.ErrClosed", err)
	}
	if _, ok := emitter.(*emit.FloorEmitter); !ok {
		t.Errorf("fallback emitter is %T, want *emit.FloorEmitter so serving continues", emitter)
	}
}

// TestBuildEmitterHealthyWALKeepsValkeyClientOpen: only the failure path may
// close the client, because the durable emitter ships through it.
func TestBuildEmitterHealthyWALKeepsValkeyClientOpen(t *testing.T) {
	mr := miniredis.RunT(t)
	s := &config.Settings{}
	s.Emit.ValkeyAddr = mr.Addr()
	s.Emit.WALPath = filepath.Join(t.TempDir(), "wal")

	var client *redis.Client
	var buf bytes.Buffer
	_, closeEmitter := buildEmitterWithClient(s, captureAllLogger(&buf), func(addr string) *redis.Client {
		client = redis.NewClient(&redis.Options{Addr: addr})
		return client
	})
	defer closeEmitter()
	t.Cleanup(func() { _ = client.Close() })

	if err := client.Ping(context.Background()).Err(); err != nil {
		t.Errorf("Ping on the durable emitter's client = %v, want it open", err)
	}
}

// TestBuildEmitterFailedWALKeepsMeteringHealthAndFloorFormat: when the WAL cannot
// open, the emitter buildEmitter falls back to must still reach the metrics through
// main's type assertion, and its events must be in the format recovery parses.
func TestBuildEmitterFailedWALKeepsMeteringHealthAndFloorFormat(t *testing.T) {
	s := &config.Settings{}
	s.Emit.WALPath = walPathThatFailsNew(t)

	var buf bytes.Buffer
	emitter, closeEmitter := buildEmitter(s, captureAllLogger(&buf))
	defer closeEmitter()

	health, ok := emitter.(proxy.MeteringHealth)
	if !ok {
		t.Fatalf("fallback emitter %T does not implement proxy.MeteringHealth, so every metering metric would vanish", emitter)
	}
	if _, err := health.Probe(context.Background()); err == nil {
		t.Error("Probe succeeded on the fallback emitter, want an error so metering_valkey_up reads 0")
	}

	emitter.Emit(context.Background(), metering.Event{RequestID: "phoebe-floor"})
	if got := health.FloorEvents(); got != 1 {
		t.Errorf("FloorEvents = %d, want 1", got)
	}
	if out := buf.String(); !strings.Contains(out, "METERING_FLOOR request_id=phoebe-floor event={") {
		t.Errorf("no METERING_FLOOR line for the event: %q", out)
	}
}
