// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package controller

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"golang.org/x/oauth2"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type fakeGKEClusterResolver struct {
	mu              sync.Mutex
	endpointsByName map[string]string
	resolveErr      error
}

func (resolver *fakeGKEClusterResolver) ResolveClusterEndpoint(_ context.Context, cluster GKEClusterPoolEntry) (string, error) {
	resolver.mu.Lock()
	defer resolver.mu.Unlock()
	if resolver.resolveErr != nil {
		return "", resolver.resolveErr
	}
	if endpoint, ok := resolver.endpointsByName[cluster.ResourceName]; ok {
		return endpoint, nil
	}
	return "https://gke-" + cluster.Cluster + "." + cluster.Location + ".gke.goog", nil
}

type recordedAsyncStart struct {
	command []string
	env     map[string]string
}

type pooledResourceTestHarness struct {
	kubeClient   client.Client
	reconciler   *RunReconciler
	provisioner  *fakeGCPProjectProvisioner
	minter       *fakeGCPAccessTokenMinter
	gcpResolver  *fakeGCPProjectResolver
	resolver     *fakeGKEClusterResolver
	portalClient *fakeServicePortalClient
	now          time.Time
	mu           sync.Mutex
	starts       []recordedAsyncStart
}

func newPendingTestRun(name, namespace string, taskIDs ...string) *v1alpha1.Run {
	tasks := make([]v1alpha1.EvalStatus, 0, len(taskIDs))
	for _, taskID := range taskIDs {
		tasks = append(tasks, v1alpha1.EvalStatus{ID: taskID, Phase: v1alpha1.EvalPhasePending})
	}
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       name,
			Namespace:  namespace,
			UID:        types.UID(name + "-uid"),
			Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/kube-agents", Commit: "abcdef123456"},
			Model: "mock/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: tasks,
		},
	}
}

func newPooledResourceTestHarness(
	t *testing.T,
	config ClusterConfig,
	manifest *v1alpha1.Manifest,
	runs ...*v1alpha1.Run,
) *pooledResourceTestHarness {
	t.Helper()
	scheme := setupScheme(t)
	objects := make([]client.Object, 0, len(runs))
	for _, run := range runs {
		objects = append(objects, run)
	}
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.PooledResource{}, &sandboxv1beta1.Sandbox{}).
		WithObjects(objects...).
		Build()

	harness := &pooledResourceTestHarness{
		kubeClient:   kubeClient,
		provisioner:  &fakeGCPProjectProvisioner{},
		minter:       &fakeGCPAccessTokenMinter{tokensByProject: map[string]string{}},
		gcpResolver:  &fakeGCPProjectResolver{},
		resolver:     &fakeGKEClusterResolver{endpointsByName: map[string]string{}},
		portalClient: &fakeServicePortalClient{},
		now:          time.Date(2026, 12, 4, 15, 0, 0, 0, time.UTC),
	}

	fakeSandboxClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(_ context.Context, _ string, processConfig sandboxclient.ProcessConfig) error {
			harness.mu.Lock()
			copiedEnv := make(map[string]string, len(processConfig.Env))
			for key, value := range processConfig.Env {
				copiedEnv[key] = value
			}
			harness.starts = append(harness.starts, recordedAsyncStart{
				command: append([]string(nil), processConfig.Command...),
				env:     copiedEnv,
			})
			harness.mu.Unlock()
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
		},
		ReadFileFn: func(_ context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/results.json" {
				return []byte(`{"schemaVersion":1,"samples":[{"id":"s1","passed":true,"score":1.0}]}`), nil
			}
			return nil, errors.New("not found")
		},
	}

	harness.reconciler = &RunReconciler{
		Client:                kubeClient,
		APIReader:             kubeClient,
		Scheme:                scheme,
		Config:                config,
		ArtifactSink:          &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		SandboxClient:         fakeSandboxClient,
		ServicePortalClient:   harness.portalClient,
		GCPProjectProvisioner: harness.provisioner,
		GCPAccessTokenMinter:  harness.minter,
		GCPProjectResolver:    harness.gcpResolver,
		GKEClusterResolver:    harness.resolver,
		SandboxNamespace:      "eval-runner-sandbox",
		InstanceID:            "controller-test",
		Now:                   func() time.Time { return harness.now },
	}
	for _, run := range runs {
		harness.reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	}
	return harness
}

func (harness *pooledResourceTestHarness) createReadyPod(t *testing.T, sandboxName, podUID, podIP string) *sandboxv1beta1.Sandbox {
	t.Helper()
	var sandbox sandboxv1beta1.Sandbox
	if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}, &sandbox); err != nil {
		t.Fatalf("get sandbox %q: %v", sandboxName, err)
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandbox.Name,
			Namespace: sandbox.Namespace,
			UID:       types.UID(podUID),
			Labels:    sandbox.Spec.PodTemplate.ObjectMeta.Labels,
		},
		Spec: corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      podIP,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	if err := harness.kubeClient.Create(t.Context(), pod); err != nil {
		t.Fatalf("create pod %q: %v", sandboxName, err)
	}
	return &sandbox
}

func (harness *pooledResourceTestHarness) reconcileUntil(
	t *testing.T,
	key types.NamespacedName,
	maxSteps int,
	done func(*v1alpha1.Run) bool,
) *v1alpha1.Run {
	t.Helper()
	var current v1alpha1.Run
	for step := 0; step < maxSteps; step++ {
		if _, err := harness.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatalf("reconcile %s step %d: %v", key.Name, step, err)
		}
		if err := harness.kubeClient.Get(t.Context(), key, &current); err != nil {
			t.Fatalf("get run %s: %v", key.Name, err)
		}
		if done(&current) {
			return &current
		}
	}
	return &current
}

func (harness *pooledResourceTestHarness) recordedStarts() []recordedAsyncStart {
	harness.mu.Lock()
	defer harness.mu.Unlock()
	return append([]recordedAsyncStart(nil), harness.starts...)
}

func TestParseGKEClusterPoolEntry(t *testing.T) {
	tests := []struct {
		name      string
		input     string
		want      GKEClusterPoolEntry
		wantError bool
	}{
		{
			name:  "canonical resource name",
			input: "projects/eval-fleet/locations/us-central1/clusters/seeded-1",
			want: GKEClusterPoolEntry{
				ResourceName: "projects/eval-fleet/locations/us-central1/clusters/seeded-1",
				Project:      "eval-fleet",
				Location:     "us-central1",
				Cluster:      "seeded-1",
			},
		},
		{
			name:  "with explicit GKE DNS endpoint",
			input: "projects/eval-fleet/locations/us-central1/clusters/seeded-1=https://gke-abc123.us-central1.gke.goog/",
			want: GKEClusterPoolEntry{
				ResourceName: "projects/eval-fleet/locations/us-central1/clusters/seeded-1",
				Project:      "eval-fleet",
				Location:     "us-central1",
				Cluster:      "seeded-1",
				Endpoint:     "https://gke-abc123.us-central1.gke.goog",
			},
		},
		{
			name:  "with Connect Gateway URL",
			input: "projects/eval-fleet/locations/us-central1/clusters/seeded-1=https://connectgateway.googleapis.com/v1/projects/123456/locations/us-central1/gkeMemberships/seeded-1",
			want: GKEClusterPoolEntry{
				ResourceName: "projects/eval-fleet/locations/us-central1/clusters/seeded-1",
				Project:      "eval-fleet",
				Location:     "us-central1",
				Cluster:      "seeded-1",
				Endpoint:     "https://connectgateway.googleapis.com/v1/projects/123456/locations/us-central1/gkeMemberships/seeded-1",
			},
		},
		{
			name:      "rejects bare IP address endpoint",
			input:     "projects/eval-fleet/locations/us-central1/clusters/seeded-1=https://34.120.1.2",
			wantError: true,
		},
		{
			name:      "rejects http scheme endpoint",
			input:     "projects/eval-fleet/locations/us-central1/clusters/seeded-1=http://gke-abc.us-central1.gke.goog",
			wantError: true,
		},
		{
			name:      "rejects malformed resource path",
			input:     "eval-fleet/us-central1/seeded-1",
			wantError: true,
		},
		{
			name:      "rejects uppercase project",
			input:     "projects/Eval-Fleet/locations/us-central1/clusters/seeded-1",
			wantError: true,
		},
		{
			name:      "rejects query string on endpoint",
			input:     "projects/eval-fleet/locations/us-central1/clusters/seeded-1=https://gke-abc.us-central1.gke.goog?foo=bar",
			wantError: true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := ParseGKEClusterPoolEntry(testCase.input)
			if testCase.wantError {
				if err == nil {
					t.Fatalf("expected error for %q, got %+v", testCase.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error for %q: %v", testCase.input, err)
			}
			if got != testCase.want {
				t.Errorf("got %+v, want %+v", got, testCase.want)
			}
		})
	}
}

func TestParseGKEClusterPool_RejectsDuplicateResourceNames(t *testing.T) {
	_, err := ParseGKEClusterPool([]string{
		"projects/eval-fleet/locations/us-central1/clusters/seeded-1",
		"projects/eval-fleet/locations/us-central1/clusters/seeded-1=https://gke-1.us-central1.gke.goog",
	})
	if err == nil {
		t.Fatal("expected duplicate resource name error, got nil")
	}
}

func TestRESTGKEClusterResolver_ResolveClusterEndpoint(t *testing.T) {
	t.Run("extracts DNS control plane endpoint", func(t *testing.T) {
		var gotAuth, gotPath string
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
			gotAuth = request.Header.Get("Authorization")
			gotPath = request.URL.Path
			_ = json.NewEncoder(writer).Encode(map[string]any{
				"name":     "seeded-1",
				"endpoint": "34.120.1.2",
				"controlPlaneEndpointsConfig": map[string]any{
					"dnsEndpointConfig": map[string]any{
						"endpoint": "gke-abc1234567890.us-central1.gke.goog",
					},
				},
			})
		}))
		defer server.Close()

		resolver := &RESTGKEClusterResolver{
			TokenSource:      oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "ya29.controller-token"}),
			HTTPClient:       server.Client(),
			ContainerBaseURL: server.URL,
		}
		entry, err := ParseGKEClusterPoolEntry("projects/eval-fleet/locations/us-central1/clusters/seeded-1")
		if err != nil {
			t.Fatalf("parse entry: %v", err)
		}

		endpoint, err := resolver.ResolveClusterEndpoint(t.Context(), entry)
		if err != nil {
			t.Fatalf("ResolveClusterEndpoint failed: %v", err)
		}
		if endpoint != "https://gke-abc1234567890.us-central1.gke.goog" {
			t.Errorf("endpoint = %q, want https://gke-abc1234567890.us-central1.gke.goog", endpoint)
		}
		if gotAuth != "Bearer ya29.controller-token" || gotPath != "/v1/projects/eval-fleet/locations/us-central1/clusters/seeded-1" {
			t.Errorf("unexpected request auth=%q path=%q", gotAuth, gotPath)
		}
	})

	t.Run("returns actionable error when DNS endpoint is disabled", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			_ = json.NewEncoder(writer).Encode(map[string]any{"name": "seeded-1", "endpoint": "34.120.1.2"})
		}))
		defer server.Close()

		resolver := &RESTGKEClusterResolver{
			TokenSource:      oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "ya29.controller-token"}),
			HTTPClient:       server.Client(),
			ContainerBaseURL: server.URL,
		}
		entry, _ := ParseGKEClusterPoolEntry("projects/eval-fleet/locations/us-central1/clusters/seeded-1")
		_, err := resolver.ResolveClusterEndpoint(t.Context(), entry)
		if err == nil || !strings.Contains(err.Error(), "--enable-dns-access") {
			t.Fatalf("expected --enable-dns-access guidance error, got %v", err)
		}
	})

	t.Run("redacts tokens on HTTP failure", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
			writer.WriteHeader(http.StatusForbidden)
			_, _ = writer.Write([]byte("denied for token ya29.secret-leaked-value"))
		}))
		defer server.Close()

		resolver := &RESTGKEClusterResolver{
			TokenSource:      oauth2.StaticTokenSource(&oauth2.Token{AccessToken: "ya29.controller-token"}),
			HTTPClient:       server.Client(),
			ContainerBaseURL: server.URL,
		}
		entry, _ := ParseGKEClusterPoolEntry("projects/eval-fleet/locations/us-central1/clusters/seeded-1")
		_, err := resolver.ResolveClusterEndpoint(t.Context(), entry)
		if err == nil {
			t.Fatal("expected HTTP error")
		}
		if strings.Contains(err.Error(), "secret-leaked-value") {
			t.Errorf("error leaked raw token: %v", err)
		}
	})
}

func TestBuildServicePortalEgressPolicy_GKECluster(t *testing.T) {
	options := ServicePortalOptions{
		AllowedHosts: []string{"github.com", "*.googleapis.com", "gke-seeded-1.us-central1.gke.goog"},
	}
	modelCredential := &ServicePortalModelCredential{
		Host:           "generativelanguage.googleapis.com",
		Header:         "x-goog-api-key",
		CredentialName: "gemini-api-key",
	}

	policy := buildServicePortalEgressPolicy(options, nil, modelCredential, &leasedSandboxResources{
		gcpProject:         "eval-proj-1",
		gkeClusterEndpoint: "https://gke-seeded-1.us-central1.gke.goog",
	})
	if err := policy.Validate(); err != nil {
		t.Fatalf("policy.Validate() failed: %v", err)
	}

	var foundGKERule *portalsv1.HttpsRule
	for _, rule := range policy.Rules {
		httpsRule := rule.GetHttps()
		if httpsRule == nil {
			continue
		}
		if reflect.DeepEqual(httpsRule.Hostnames, []string{"gke-seeded-1.us-central1.gke.goog"}) {
			foundGKERule = httpsRule
		}
		if httpsRule.Effects == nil && slices.Contains(httpsRule.Hostnames, "gke-seeded-1.us-central1.gke.goog") {
			t.Errorf("plain allow-list rule still contains gke endpoint host")
		}
	}
	if foundGKERule == nil {
		t.Fatalf("expected dedicated HttpsRule for GKE DNS endpoint, got %+v", policy.Rules)
	}
	headers := foundGKERule.GetEffects().GetReplaceHeaders()
	if len(headers) != 1 || headers[0].Header != "Authorization" || headers[0].Prefix != "Bearer " || headers[0].CredentialUri != "secret://gke-access-token" {
		t.Errorf("unexpected GKE ReplaceHeaders: %+v", headers)
	}

	connectPolicy := buildServicePortalEgressPolicy(options, nil, modelCredential, &leasedSandboxResources{
		gcpProject:         "eval-proj-1",
		gkeClusterEndpoint: "https://connectgateway.googleapis.com/v1/projects/123456/locations/us-central1/gkeMemberships/seeded-1",
	})
	if err := connectPolicy.Validate(); err != nil {
		t.Fatalf("Connect Gateway policy.Validate() failed: %v", err)
	}
}

func TestRunReconciler_GKEClusterStandaloneTaskLifecycle(t *testing.T) {
	const (
		clusterResourceName = "projects/eval-fleet-1/locations/us-central1/clusters/seeded-1"
		clusterEndpoint     = "https://gke-seeded-1.us-central1.gke.goog"
	)

	gkeResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGKECluster},
	}
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "gke-task-1", Spec: "gke.py@eval1", Image: "kube-agents-eval:v1", Command: []string{"/bin/sh", "-c", "kubectl get ns"}, Resources: gkeResources},
			{ID: "gke-task-2", Spec: "gke.py@eval2", Image: "kube-agents-eval:v1", Command: []string{"/bin/sh", "-c", "kubectl get pods"}, Resources: gkeResources},
		},
	}

	run := newPendingTestRun("run-gke-standalone", "eval-runner", "gke-task-1", "gke-task-2")
	config := DefaultClusterConfig()
	config.MaxParallelEvals = 2
	config.GKEClusterPool = []string{clusterResourceName}
	config.ServicePortal.AllowedHosts = []string{"github.com"}

	harness := newPooledResourceTestHarness(t, config, manifest, run)
	harness.resolver.endpointsByName[clusterResourceName] = clusterEndpoint
	harness.minter.tokensByProject["eval-fleet-1"] = "ya29.gke-impersonated-secret"

	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}

	// Reconcile 1: gke-task-1 leases the single cluster; gke-task-2 stays Pending.
	currentRun := harness.reconcileUntil(t, key, 1, func(r *v1alpha1.Run) bool { return true })
	if currentRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || currentRun.Status.Evals[0].GKECluster != clusterResourceName || currentRun.Status.Evals[0].GKEClusterEndpoint != clusterEndpoint {
		t.Fatalf("expected gke-task-1 Running with leased GKE cluster, got %+v", currentRun.Status.Evals[0])
	}
	if currentRun.Status.Evals[1].Phase != v1alpha1.EvalPhasePending || currentRun.Status.Evals[1].GKECluster != "" {
		t.Fatalf("expected gke-task-2 Pending while single cluster is leased, got %+v", currentRun.Status.Evals[1])
	}

	sandboxName1 := discovery.EvalSandboxNameForRun(run.Name, "gke-task-1")
	sandbox1 := harness.createReadyPod(t, sandboxName1, "pod-gke-1-uid", "10.0.0.11")
	sandboxJSON, _ := json.Marshal(sandbox1)
	if strings.Contains(string(sandboxJSON), "ya29.gke-impersonated-secret") {
		t.Fatal("raw GKE token leaked into Sandbox object")
	}

	currentRun = harness.reconcileUntil(t, key, 5, func(r *v1alpha1.Run) bool {
		return r.Status.Evals[0].Phase == v1alpha1.EvalPhaseCompleted
	})
	if currentRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted || currentRun.Status.Evals[0].GKECluster != "" || currentRun.Status.Evals[0].GKEClusterEndpoint != "" {
		t.Fatalf("expected gke-task-1 Completed with cleared GKE lease, got %+v", currentRun.Status.Evals[0])
	}

	harness.portalClient.mu.Lock()
	if len(harness.portalClient.binds) == 0 {
		harness.portalClient.mu.Unlock()
		t.Fatal("expected service portal Bind call for pod-gke-1-uid")
	}
	bindCall := harness.portalClient.binds[0]
	harness.portalClient.mu.Unlock()
	if bindCall.podUID != "pod-gke-1-uid" || string(bindCall.secrets[gkeAccessTokenCredentialName]) != "ya29.gke-impersonated-secret" {
		t.Errorf("unexpected bind call: podUID=%q secret=%q", bindCall.podUID, string(bindCall.secrets[gkeAccessTokenCredentialName]))
	}
	if err := bindCall.policy.Validate(); err != nil {
		t.Errorf("bound policy failed Validate(): %v", err)
	}

	starts := harness.recordedStarts()
	if len(starts) != 1 || starts[0].env["KUBECONFIG"] != discovery.GKEKubeconfigPath || starts[0].env["GKE_CLUSTER_NAME"] != "seeded-1" || starts[0].env["GKE_CLUSTER_PROJECT"] != "eval-fleet-1" || starts[0].env["GKE_CLUSTER_ENDPOINT"] != clusterEndpoint {
		t.Errorf("unexpected StartAsync env: %+v", starts)
	}

	// Released cluster is immediately leased by gke-task-2.
	if currentRun.Status.Evals[1].Phase != v1alpha1.EvalPhaseRunning {
		currentRun = harness.reconcileUntil(t, key, 1, func(r *v1alpha1.Run) bool { return true })
	}
	if currentRun.Status.Evals[1].Phase != v1alpha1.EvalPhaseRunning || currentRun.Status.Evals[1].GKECluster != clusterResourceName {
		t.Fatalf("expected gke-task-2 to lease released GKE cluster, got %+v", currentRun.Status.Evals[1])
	}
}

func TestRunReconciler_GKEClusterConfigErrorsAndDeadlineRelease(t *testing.T) {
	const (
		clusterResourceName = "projects/eval-fleet/locations/us-central1/clusters/seeded-1"
		clusterEndpoint     = "https://gke-seeded-1.us-central1.gke.goog"
	)

	gkeResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGKECluster},
	}

	t.Run("discovery-time fast-fail when gkeClusterPool or service portal is missing", func(t *testing.T) {
		task := v1alpha1.ManifestEval{ID: "t1", Spec: "e@1", Image: "eval:v1", Command: []string{"true"}, Resources: gkeResources}

		reconcilerNoPortal := &RunReconciler{Config: DefaultClusterConfig()}
		reconcilerNoPortal.Config.GKEClusterPool = []string{clusterResourceName}
		statusNoPortal := reconcilerNoPortal.initializeTaskStatus(t.Context(), task, nil, 0)
		if statusNoPortal.Phase != v1alpha1.EvalPhaseFailed || !strings.Contains(statusNoPortal.Message, "service portal") {
			t.Fatalf("expected discovery-time failure mentioning service portal, got %+v", statusNoPortal)
		}

		reconcilerNoPool := &RunReconciler{Config: DefaultClusterConfig(), ServicePortalClient: &fakeServicePortalClient{}}
		statusNoPool := reconcilerNoPool.initializeTaskStatus(t.Context(), task, nil, 0)
		if statusNoPool.Phase != v1alpha1.EvalPhaseFailed || !strings.Contains(statusNoPool.Message, "gkeClusterPool") {
			t.Fatalf("expected discovery-time failure mentioning gkeClusterPool, got %+v", statusNoPool)
		}
	})

	t.Run("taskSet fails cleanly when gkeClusterPool is empty", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{{Name: "seeded", Image: "eval:v1", Resources: gkeResources}},
			Evals:    []v1alpha1.ManifestEval{{ID: "t1", Spec: "e@1", Image: "eval:v1", Command: []string{"true"}, Resources: gkeResources, EvalSet: "seeded"}},
		}
		run := newPendingTestRun("run-gke-no-pool", "eval-runner", "t1")
		harness := newPooledResourceTestHarness(t, DefaultClusterConfig(), manifest, run)
		updated := harness.reconcileUntil(t, types.NamespacedName{Namespace: run.Namespace, Name: run.Name}, 1, func(*v1alpha1.Run) bool { return true })
		if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed || !strings.Contains(updated.Status.Evals[0].Message, "gkeClusterPool") {
			t.Fatalf("expected task t1 Failed mentioning gkeClusterPool, got %+v", updated.Status.Evals[0])
		}
	})

	t.Run("execution deadline releases leased GKE cluster for another Run", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "t1", Spec: "e@1", Image: "eval:v1", Command: []string{"true"}, Resources: gkeResources},
			},
		}
		run1 := newPendingTestRun("run-deadline-1", "eval-runner", "t1")
		run2 := newPendingTestRun("run-deadline-2", "eval-runner", "t1")

		config := DefaultClusterConfig()
		config.GKEClusterPool = []string{clusterResourceName}
		config.ServicePortal.AllowedHosts = []string{"github.com"}

		harness := newPooledResourceTestHarness(t, config, manifest, run1, run2)
		harness.resolver.endpointsByName[clusterResourceName] = clusterEndpoint
		deadline := metav1.NewTime(harness.now.Add(5 * time.Minute))
		run1.Status.ExecutionDeadline = &deadline
		if err := harness.kubeClient.Status().Update(t.Context(), run1); err != nil {
			t.Fatalf("set deadline: %v", err)
		}

		key1 := types.NamespacedName{Namespace: run1.Namespace, Name: run1.Name}
		key2 := types.NamespacedName{Namespace: run2.Namespace, Name: run2.Name}

		// Run1 leases the cluster; Run2 must wait while the single pooled cluster is held.
		currentRun1 := harness.reconcileUntil(t, key1, 1, func(*v1alpha1.Run) bool { return true })
		if currentRun1.Status.Evals[0].GKECluster != clusterResourceName {
			t.Fatalf("expected run1 to lease cluster, got %+v", currentRun1.Status.Evals[0])
		}
		currentRun2 := harness.reconcileUntil(t, key2, 1, func(*v1alpha1.Run) bool { return true })
		if currentRun2.Status.Evals[0].Phase != v1alpha1.EvalPhasePending || currentRun2.Status.Evals[0].GKECluster != "" {
			t.Fatalf("expected run2 to stay Pending while cluster is leased, got %+v", currentRun2.Status.Evals[0])
		}

		// Advance clock past Run1's execution deadline: Run1 fails and clears GKECluster/GKEClusterEndpoint.
		harness.now = harness.now.Add(10 * time.Minute)
		currentRun1 = harness.reconcileUntil(t, key1, 1, func(*v1alpha1.Run) bool { return true })
		if currentRun1.Status.Phase != v1alpha1.RunPhaseFailed || currentRun1.Status.Evals[0].GKECluster != "" || currentRun1.Status.Evals[0].GKEClusterEndpoint != "" {
			t.Fatalf("expected run1 cut off with cleared GKE lease, got phase=%s task=%+v", currentRun1.Status.Phase, currentRun1.Status.Evals[0])
		}

		// Run2 can now immediately lease the released cluster!
		currentRun2 = harness.reconcileUntil(t, key2, 1, func(*v1alpha1.Run) bool { return true })
		if currentRun2.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || currentRun2.Status.Evals[0].GKECluster != clusterResourceName {
			t.Fatalf("expected run2 to lease cluster after run1 deadline cutoff, got %+v", currentRun2.Status.Evals[0])
		}
	})

	t.Run("failRun deletes ephemeral GCP project held by warm taskSet sandbox before clearing status", func(t *testing.T) {
		run := newPendingTestRun("run-fail-cleanup", "eval-runner", "t1")
		run.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{
			{
				Name: "tofu-ephemeral",
				Sandboxes: []v1alpha1.EvalSetSandboxStatus{
					{
						SandboxID:   "1",
						SandboxName: "eval-taskset-run-fail-cleanup-tofu-ephemeral-1",
						State:       v1alpha1.EvalSetSandboxStateSettingUp,
						GCPProject:  "eval-ephemeral-9999",
					},
				},
			},
		}
		config := DefaultClusterConfig()
		config.GCPProjectParentFolderID = "1234567890"
		config.GCPProjectBillingAccountID = "01ABCD-23EFGH-45IJKL"

		harness := newPooledResourceTestHarness(t, config, &v1alpha1.Manifest{}, run)
		if _, err := harness.reconciler.failRun(t.Context(), run, nil, "forced failure"); err != nil {
			t.Fatalf("failRun: %v", err)
		}

		harness.provisioner.mu.Lock()
		deleted := append([]string(nil), harness.provisioner.deleted...)
		harness.provisioner.mu.Unlock()
		if !slices.Contains(deleted, "eval-ephemeral-9999") {
			t.Errorf("expected failRun to delete ephemeral warm sandbox project, deleted=%v", deleted)
		}
	})
}
