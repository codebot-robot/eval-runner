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
	"errors"
	"fmt"
	"net/http"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type sequencedGCPAccessTokenMinter struct {
	mu                sync.Mutex
	counts            map[string]int
	lifetimeByProject map[string]time.Duration
	now               func() time.Time
	mintErr           error
}

func (minter *sequencedGCPAccessTokenMinter) MintAccessToken(_ context.Context, projectID string) (GCPAccessToken, error) {
	minter.mu.Lock()
	defer minter.mu.Unlock()
	if minter.mintErr != nil {
		return GCPAccessToken{}, minter.mintErr
	}
	if minter.counts == nil {
		minter.counts = make(map[string]int)
	}
	minter.counts[projectID]++
	var expiresAt time.Time
	if lifetime, ok := minter.lifetimeByProject[projectID]; ok && lifetime > 0 && minter.now != nil {
		expiresAt = minter.now().Add(lifetime)
	}
	return GCPAccessToken{
		AccessToken: fmt.Sprintf("ya29.%s-v%d", projectID, minter.counts[projectID]),
		ExpiresAt:   expiresAt,
	}, nil
}

func (minter *sequencedGCPAccessTokenMinter) setError(err error) {
	minter.mu.Lock()
	defer minter.mu.Unlock()
	minter.mintErr = err
}

func (minter *sequencedGCPAccessTokenMinter) setLifetime(projectID string, lifetime time.Duration) {
	minter.mu.Lock()
	defer minter.mu.Unlock()
	if minter.lifetimeByProject == nil {
		minter.lifetimeByProject = make(map[string]time.Duration)
	}
	if lifetime <= 0 {
		delete(minter.lifetimeByProject, projectID)
		return
	}
	minter.lifetimeByProject[projectID] = lifetime
}

type tokenRefreshTestHarness struct {
	t            *testing.T
	now          time.Time
	scheme       *runtime.Scheme
	kubeClient   client.Client
	run          *v1alpha1.Run
	manifest     *v1alpha1.Manifest
	minter       *sequencedGCPAccessTokenMinter
	portalClient *fakeServicePortalClient
	gcpResolver  *fakeGCPProjectResolver
	resolver     *fakeGKEClusterResolver
	sandbox      *sandboxclient.FakeClient
	config       ClusterConfig
	request      ctrl.Request
}

func newTokenRefreshTestHarness(
	t *testing.T,
	now time.Time,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	extraObjects ...client.Object,
) *tokenRefreshTestHarness {
	t.Helper()
	scheme := setupScheme(t)
	objects := append([]client.Object{run}, extraObjects...)
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.PooledResource{}, &sandboxv1beta1.Sandbox{}, &corev1.Pod{}).
		WithObjects(objects...).
		Build()

	harness := &tokenRefreshTestHarness{
		t:            t,
		now:          now,
		scheme:       scheme,
		kubeClient:   kubeClient,
		run:          run,
		manifest:     manifest,
		portalClient: &fakeServicePortalClient{},
		gcpResolver:  &fakeGCPProjectResolver{defaultNumber: "415104041262"},
		resolver:     &fakeGKEClusterResolver{endpointsByName: map[string]string{}},
		sandbox:      newRunningAsyncFakeSandboxClient(),
		config: ClusterConfig{
			MaxParallelEvals:  4,
			ExecutionDeadline: 3 * time.Hour,
			ServicePortal:     ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
		request: ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}},
	}
	harness.minter = &sequencedGCPAccessTokenMinter{
		now: func() time.Time { return harness.now },
	}
	return harness
}

func (harness *tokenRefreshTestHarness) newReconciler(instanceID string) *RunReconciler {
	reconciler := &RunReconciler{
		Client:               harness.kubeClient,
		Scheme:               harness.scheme,
		InstanceID:           instanceID,
		ControllerNamespace:  "eval-runner",
		SandboxNamespace:     "eval-runner-sandbox",
		ArtifactSink:         &artifacts.LocalDirStore{BaseDir: harness.t.TempDir()},
		SandboxClient:        harness.sandbox,
		ServicePortalClient:  harness.portalClient,
		GCPAccessTokenMinter: harness.minter,
		GCPProjectResolver:   harness.gcpResolver,
		GKEClusterResolver:   harness.resolver,
		Now:                  func() time.Time { return harness.now },
		Config:               harness.config,
	}
	reconciler.SetCachedManifest(harness.run.Namespace, harness.run.Name, harness.manifest)
	return reconciler
}

func (harness *tokenRefreshTestHarness) getRun() v1alpha1.Run {
	harness.t.Helper()
	var updated v1alpha1.Run
	if err := harness.kubeClient.Get(harness.t.Context(), harness.request.NamespacedName, &updated); err != nil {
		harness.t.Fatalf("get run: %v", err)
	}
	return updated
}

func assertBoundSecretExpiry(t *testing.T, bind recordedServicePortalBind, secretName string, want time.Time) {
	t.Helper()
	meta := bind.secretMetadata[secretName]
	if meta == nil || meta.GetExpiresAt() == nil {
		t.Fatalf("expected secret %q metadata.ExpiresAt=%v, got nil", secretName, want)
	}
	if got := meta.GetExpiresAt().AsTime(); !got.Equal(want) {
		t.Fatalf("secret %q metadata.ExpiresAt = %v, want %v", secretName, got, want)
	}
}

func TestServicePortalTokenRefresh_TaskSetWarmSandbox_GCPAndGKE(t *testing.T) {
	startTime := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	maxSandboxes := 1
	twoHours := 7200
	gcpAndGKEResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGCPProject},
		{Type: v1alpha1.ResourceTypeGKECluster},
	}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{Name: "gcp-gke-suite", Image: "runner:v1", MaxSandboxes: &maxSandboxes, Resources: gcpAndGKEResources},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID: "task-1", Spec: "eval.py@task1", EvalSet: "gcp-gke-suite",
				Image: "runner:v1", Command: []string{"./run-task.sh", "1"},
				TimeoutSeconds: &twoHours, Resources: gcpAndGKEResources,
			},
		},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-ts-refresh", Namespace: "eval-runner", Generation: 1},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "task-1", Phase: v1alpha1.EvalPhasePending}}},
	}

	clusterName := "projects/gke-proj-1/locations/us-central1/clusters/cluster-1"
	harness := newTokenRefreshTestHarness(t, startTime, run, manifest)
	harness.config.GCPProjectPool = []string{"gcp-proj-1"}
	harness.config.GKEClusterPool = []string{clusterName}
	harness.resolver.endpointsByName[clusterName] = "https://gke-cluster-1.us-central1.gke.goog"
	// Give the GCP token a shorter 30m lifetime than the 60m GKE token to verify earliest ExpiresAt drives refresh.
	harness.minter.setLifetime("gcp-proj-1", 30*time.Minute)
	harness.minter.setLifetime("gke-proj-1", 60*time.Minute)
	reconciler := harness.newReconciler("controller-1")

	// Turn 1: boots warm taskSet sandbox.
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createScheduledReadySandboxPod(t, harness.kubeClient, discovery.EvalSetSandboxNameForRun(run.Name, "gcp-gke-suite", "1"), "pod-ts-1", "10.0.1.1")

	// Turn 2: initial bind sets ServicePortalBoundPodUID and persists SecretMetadata.ExpiresAt on both tokens.
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(harness.portalClient.binds) != 1 {
		t.Fatalf("expected 1 initial Bind call, got %d", len(harness.portalClient.binds))
	}
	if got := string(harness.portalClient.binds[0].secrets[gcpAccessTokenCredentialName]); got != "ya29.gcp-proj-1-v1" {
		t.Fatalf("initial gcp token = %q, want ya29.gcp-proj-1-v1", got)
	}
	if got := string(harness.portalClient.binds[0].secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-1-v1" {
		t.Fatalf("initial gke token = %q, want ya29.gke-proj-1-v1", got)
	}
	assertBoundSecretExpiry(t, harness.portalClient.binds[0], gcpAccessTokenCredentialName, startTime.Add(30*time.Minute))
	assertBoundSecretExpiry(t, harness.portalClient.binds[0], gkeAccessTokenCredentialName, startTime.Add(60*time.Minute))
	warmStatus := harness.getRun().Status.EvalSetPools[0].Sandboxes[0]
	if warmStatus.ServicePortalBoundPodUID != "pod-ts-1" || warmStatus.GCPProjectNumber != "415104041262" {
		t.Fatalf("expected ServicePortalBoundPodUID=pod-ts-1 and GCPProjectNumber=415104041262, got %+v", warmStatus)
	}

	// Advance 14m59s (1s before the 30m GCP token reaches the 15m lead time) and simulate controller restart:
	// restarted controller queries service-portals Get, must NOT re-bind yet, and caps RequeueAfter to 1s.
	harness.now = harness.now.Add(14*time.Minute + 59*time.Second)
	reconcilerRestarted := harness.newReconciler("controller-2")
	result, err := reconcilerRestarted.Reconcile(t.Context(), harness.request)
	if err != nil {
		t.Fatalf("turn 3 (before refresh lead time) error: %v", err)
	}
	if len(harness.portalClient.binds) != 1 {
		t.Fatalf("expected no re-bind before refresh lead time, got %d binds", len(harness.portalClient.binds))
	}
	if len(harness.portalClient.gets) == 0 {
		t.Fatalf("expected controller to inspect persisted SecretMetadata via ServicePortalClient.Get")
	}
	if result.RequeueAfter != time.Second {
		t.Fatalf("expected RequeueAfter capped to remaining refresh delay (1s), got %v", result.RequeueAfter)
	}

	// At 15m with transient Get error: returns error and preserves healthy Busy pod.
	harness.now = harness.now.Add(time.Second)
	harness.portalClient.getErr = errors.New("transient service portal get timeout")
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err == nil {
		t.Fatalf("expected transient get error at 15m")
	}
	updated := harness.getRun()
	if len(updated.Status.EvalSetPools[0].Sandboxes) != 1 || updated.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateBusy {
		t.Fatalf("expected healthy Busy warm sandbox preserved after transient get failure, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
	}

	// Transient Bind error: returns error, preserves healthy Busy pod and persisted original ExpiresAt.
	harness.portalClient.getErr = nil
	harness.portalClient.bindErr = errors.New("transient service portal timeout")
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err == nil {
		t.Fatalf("expected transient bind error at 15m")
	}
	updated = harness.getRun()
	if len(updated.Status.EvalSetPools[0].Sandboxes) != 1 || updated.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateBusy {
		t.Fatalf("expected healthy Busy warm sandbox preserved after transient bind failure, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
	}

	// Transient mint error: also preserves healthy pod.
	harness.portalClient.bindErr = nil
	harness.minter.setError(errors.New("transient iamcredentials 503"))
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err == nil {
		t.Fatalf("expected transient mint error")
	}
	updated = harness.getRun()
	if len(updated.Status.EvalSetPools[0].Sandboxes) != 1 || updated.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateBusy {
		t.Fatalf("expected healthy Busy warm sandbox preserved after transient mint failure, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
	}

	// Clear transient error and omit explicit expiry on GCP token (falls back to 1h lifetime):
	// refresh succeeds with freshly minted tokens and updated Metadata.ExpiresAt.
	harness.minter.setError(nil)
	harness.minter.setLifetime("gcp-proj-1", 0)
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("refresh reconcile failed: %v", err)
	}
	latestBind := harness.portalClient.binds[len(harness.portalClient.binds)-1]
	if latestBind.podUID != "pod-ts-1" {
		t.Fatalf("refresh bound unexpected podUID %q", latestBind.podUID)
	}
	if got := string(latestBind.secrets[gcpAccessTokenCredentialName]); got != "ya29.gcp-proj-1-v3" {
		t.Fatalf("refreshed gcp token = %q, want ya29.gcp-proj-1-v3", got)
	}
	if got := string(latestBind.secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-1-v3" {
		t.Fatalf("refreshed gke token = %q, want ya29.gke-proj-1-v3", got)
	}
	assertBoundSecretExpiry(t, latestBind, gcpAccessTokenCredentialName, harness.now.Add(defaultGCPAccessTokenLifetime))
	assertBoundSecretExpiry(t, latestBind, gkeAccessTokenCredentialName, harness.now.Add(60*time.Minute))
	metadataHeaders := http.Header{}
	if rule := latestBind.policy.Match(portalsv1.ProtocolHTTP, "metadata.google.internal", 80); rule == nil || rule.ApplyEffects(metadataHeaders, nil) != nil || metadataHeaders.Get("X-Service-Portal-Numeric-Project-ID") != "415104041262" {
		t.Fatalf("refreshed warm sandbox numeric project ID = %q, want 415104041262", metadataHeaders.Get("X-Service-Portal-Numeric-Project-ID"))
	}
	if !reflect.DeepEqual(harness.gcpResolver.requestedProjects, []string{"gcp-proj-1"}) {
		t.Fatalf("expected single CRM resolve across boot/bind/restart/refresh, got %v", harness.gcpResolver.requestedProjects)
	}

	// Subsequent reconcile 10m later must NOT re-bind again.
	bindCountAfterRefresh := len(harness.portalClient.binds)
	harness.now = harness.now.Add(10 * time.Minute)
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("post-refresh reconcile error: %v", err)
	}
	if len(harness.portalClient.binds) != bindCountAfterRefresh {
		t.Fatalf("expected no re-bind 10m after refresh, got %d -> %d binds", bindCountAfterRefresh, len(harness.portalClient.binds))
	}
}

func TestServicePortalTokenRefresh_StandaloneTask_GCPAndGKE(t *testing.T) {
	startTime := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)
	twoHours := 7200
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{
				ID: "task-gcp-gke", Spec: "eval.py@gcp-gke", Image: "runner:v1",
				Command: []string{"./run.sh"}, TimeoutSeconds: &twoHours,
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
					{Type: v1alpha1.ResourceTypeGKECluster},
				},
			},
		},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-standalone-refresh", Namespace: "eval-runner", Generation: 1},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "task-gcp-gke", Phase: v1alpha1.EvalPhasePending}}},
	}

	clusterName := "projects/gke-proj-2/locations/us-east1/clusters/cluster-2"
	harness := newTokenRefreshTestHarness(t, startTime, run, manifest)
	harness.config.PollProgressInterval = 30 * time.Second
	harness.config.GCPProjectPool = []string{"proj-standalone"}
	harness.config.GKEClusterPool = []string{clusterName}
	harness.resolver.endpointsByName[clusterName] = "https://gke-cluster-2.us-east1.gke.goog"

	taskCompleted := false
	harness.sandbox.PollAsyncFn = func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
		if taskCompleted {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
		}
		return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
	}
	harness.sandbox.ReadFileFn = func(_ context.Context, path string) ([]byte, error) {
		if path == "/out/results.json" {
			return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
		}
		return nil, errors.New("not found")
	}

	reconciler := harness.newReconciler("controller-1")
	reconciler.ServicePortalTokenRefreshLeadTime = 15 * time.Minute

	// Turn 1: creates sandbox.
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createScheduledReadySandboxPod(t, harness.kubeClient, discovery.EvalSandboxNameForRun(run.Name, "task-gcp-gke"), "pod-standalone-gcp-gke", "10.0.2.1")

	// Turn 2: initial bind populates fallback 1h Metadata.ExpiresAt on both GCP and GKE tokens.
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(harness.portalClient.binds) != 1 {
		t.Fatalf("expected 1 initial bind, got %d", len(harness.portalClient.binds))
	}
	if got := string(harness.portalClient.binds[0].secrets[gcpAccessTokenCredentialName]); got != "ya29.proj-standalone-v1" {
		t.Fatalf("initial gcp token = %q, want ya29.proj-standalone-v1", got)
	}
	if got := string(harness.portalClient.binds[0].secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-2-v1" {
		t.Fatalf("initial gke token = %q, want ya29.gke-proj-2-v1", got)
	}
	assertBoundSecretExpiry(t, harness.portalClient.binds[0], gcpAccessTokenCredentialName, startTime.Add(defaultGCPAccessTokenLifetime))
	assertBoundSecretExpiry(t, harness.portalClient.binds[0], gkeAccessTokenCredentialName, startTime.Add(defaultGCPAccessTokenLifetime))

	// Advance 44m55s (5s before refresh deadline, less than 30s PollProgressInterval): no re-bind yet, RequeueAfter capped to 5s.
	harness.now = harness.now.Add(44*time.Minute + 55*time.Second)
	result, err := reconciler.Reconcile(t.Context(), harness.request)
	if err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if len(harness.portalClient.binds) != 1 {
		t.Fatalf("expected no re-bind before refresh lead time, got %d binds", len(harness.portalClient.binds))
	}
	if result.RequeueAfter != 5*time.Second {
		t.Fatalf("expected RequeueAfter capped to 5s remaining before refresh, got %v", result.RequeueAfter)
	}

	// At 45m, transient mint error keeps task Running with 0 restarts.
	harness.now = harness.now.Add(5 * time.Second)
	harness.minter.setError(errors.New("transient token mint failure"))
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err == nil {
		t.Fatalf("expected transient mint error during refresh")
	}
	updated := harness.getRun()
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || updated.Status.Evals[0].Restarts != 0 {
		t.Fatalf("expected task Running with 0 restarts on transient refresh failure, got phase=%s restarts=%d",
			updated.Status.Evals[0].Phase, updated.Status.Evals[0].Restarts)
	}

	// Clear error: refresh succeeds with updated GCP and GKE tokens and updated Metadata.ExpiresAt.
	harness.minter.setError(nil)
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("refresh reconcile error: %v", err)
	}
	if len(harness.portalClient.binds) != 2 {
		t.Fatalf("expected 2 total binds after refresh, got %d", len(harness.portalClient.binds))
	}
	if got := string(harness.portalClient.binds[1].secrets[gcpAccessTokenCredentialName]); got != "ya29.proj-standalone-v2" {
		t.Fatalf("refreshed gcp token = %q, want ya29.proj-standalone-v2", got)
	}
	if got := string(harness.portalClient.binds[1].secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-2-v2" {
		t.Fatalf("refreshed gke token = %q, want ya29.gke-proj-2-v2", got)
	}
	assertBoundSecretExpiry(t, harness.portalClient.binds[1], gcpAccessTokenCredentialName, harness.now.Add(defaultGCPAccessTokenLifetime))
	assertBoundSecretExpiry(t, harness.portalClient.binds[1], gkeAccessTokenCredentialName, harness.now.Add(defaultGCPAccessTokenLifetime))

	// If service-portals loses the binding (e.g., node agent restart returning Bound=false), a restarted controller re-binds immediately without re-querying CRM.
	delete(harness.portalClient.bindings, "pod-standalone-gcp-gke")
	harness.now = harness.now.Add(time.Minute)
	reconcilerRestarted := harness.newReconciler("controller-2")
	reconcilerRestarted.ServicePortalTokenRefreshLeadTime = 15 * time.Minute
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("re-bind after lost portal binding error: %v", err)
	}
	if len(harness.portalClient.binds) != 3 {
		t.Fatalf("expected re-bind when service-portals reports Bound=false, got %d binds", len(harness.portalClient.binds))
	}
	metadataHeaders := http.Header{}
	if rule := harness.portalClient.binds[2].policy.Match(portalsv1.ProtocolHTTP, "metadata.google.internal", 80); rule == nil || rule.ApplyEffects(metadataHeaders, nil) != nil || metadataHeaders.Get("X-Service-Portal-Numeric-Project-ID") != "415104041262" {
		t.Fatalf("re-bound standalone numeric project ID = %q, want 415104041262", metadataHeaders.Get("X-Service-Portal-Numeric-Project-ID"))
	}
	if !reflect.DeepEqual(harness.gcpResolver.requestedProjects, []string{"proj-standalone"}) {
		t.Fatalf("expected single CRM resolve for standalone eval across start/bind/refresh/restart, got %v", harness.gcpResolver.requestedProjects)
	}

	// Complete task cleanly.
	taskCompleted = true
	harness.now = harness.now.Add(time.Minute)
	if _, err := reconcilerRestarted.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("completion reconcile error: %v", err)
	}
	updated = harness.getRun()
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted || updated.Status.Evals[0].GCPProjectNumber != "" {
		t.Fatalf("expected Completed task with cleared GCPProjectNumber, got %+v", updated.Status.Evals[0])
	}
}

func TestServicePortalTokenRefresh_NonGCPGKEPodsNotRebound(t *testing.T) {
	startTime := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	maxSandboxes := 1
	twoHours := 7200
	sandboxOnly := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{Name: "plain-suite", Image: "runner:v1", MaxSandboxes: &maxSandboxes, Resources: sandboxOnly},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "task-standalone", Spec: "eval.py@standalone", Image: "runner:v1", Command: []string{"./run.sh"}, TimeoutSeconds: &twoHours, Resources: sandboxOnly},
			{ID: "task-pooled", Spec: "eval.py@pooled", EvalSet: "plain-suite", Image: "runner:v1", Command: []string{"./run.sh"}, TimeoutSeconds: &twoHours, Resources: sandboxOnly},
		},
	}
	modelSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultModelCredentialsSecretName, Namespace: "eval-runner"},
		Data:       map[string][]byte{"GEMINI_API_KEY": []byte("static-gemini-key")},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-static-creds-no-refresh", Namespace: "eval-runner", Generation: 1},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-standalone", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-pooled", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	harness := newTokenRefreshTestHarness(t, startTime, run, manifest, modelSecret)
	reconciler := harness.newReconciler("controller-1")

	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createScheduledReadySandboxPod(t, harness.kubeClient, discovery.EvalSandboxNameForRun(run.Name, "task-standalone"), "pod-standalone-static", "10.0.3.1")
	createScheduledReadySandboxPod(t, harness.kubeClient, discovery.EvalSetSandboxNameForRun(run.Name, "plain-suite", "1"), "pod-pooled-static", "10.0.3.2")

	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(harness.portalClient.binds) != 2 {
		t.Fatalf("expected 2 initial binds (standalone + warm sandbox), got %d", len(harness.portalClient.binds))
	}
	for _, bind := range harness.portalClient.binds {
		if len(bind.secretMetadata) != 0 {
			t.Fatalf("expected no SecretMetadata on static model credentials, got %+v", bind.secretMetadata)
		}
	}

	// Advance 90m: neither pod calls Get or re-binds, and both tasks remain Running.
	harness.now = harness.now.Add(90 * time.Minute)
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 3 (after 90m) error: %v", err)
	}
	if len(harness.portalClient.binds) != 2 {
		t.Fatalf("expected non-GCP/GKE pods not to be re-bound after 90m, got %d binds", len(harness.portalClient.binds))
	}
	if len(harness.portalClient.gets) != 0 {
		t.Fatalf("expected no ServicePortalClient.Get calls for non-GCP/GKE pods, got %v", harness.portalClient.gets)
	}
	for _, task := range harness.getRun().Status.Evals {
		if task.Phase != v1alpha1.EvalPhaseRunning {
			t.Fatalf("expected task %s to remain Running after 90m, got %s", task.ID, task.Phase)
		}
	}
}

func TestServicePortalTokenRefresh_IdleTaskSetSandbox_GatesLeaseUntilRefreshed(t *testing.T) {
	now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC)
	createdAt := metav1.NewTime(now.Add(-51 * time.Minute))
	maxSandboxes := 1
	gcpResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGCPProject},
	}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{Name: "gcp-idle-suite", Image: "runner:v1", MaxSandboxes: &maxSandboxes, Resources: gcpResources},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "task-next", Spec: "eval.py@next", EvalSet: "gcp-idle-suite", Image: "runner:v1", Command: []string{"./run.sh"}, Resources: gcpResources},
		},
	}

	sandboxName := discovery.EvalSetSandboxNameForRun("run-idle-refresh", "gcp-idle-suite", "1")
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-idle-refresh", Namespace: "eval-runner", Generation: 1},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"}, Model: "mockllm/model"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{{ID: "task-next", Phase: v1alpha1.EvalPhasePending}},
			EvalSetPools: []v1alpha1.EvalSetPoolStatus{
				{
					Name: "gcp-idle-suite", NextSandboxSequence: 1,
					Sandboxes: []v1alpha1.EvalSetSandboxStatus{
						{
							SandboxID: "1", SandboxName: sandboxName, State: v1alpha1.EvalSetSandboxStateIdle,
							CreatedAt: &createdAt, ServicePortalBoundPodUID: "pod-idle-gcp",
							GCPProject: "gcp-proj-idle",
						},
					},
				},
			},
		},
	}
	warmSandboxCR := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: sandboxName, Namespace: "eval-runner-sandbox",
			Labels: map[string]string{
				discovery.LabelRunName:      run.Name,
				discovery.LabelRunNamespace: run.Namespace,
				discovery.LabelRole:         discovery.RoleEvalSet,
			},
			Annotations: map[string]string{
				discovery.AnnotationControllerInstance: "controller-1",
				discovery.AnnotationEvalSetName:        "gcp-idle-suite",
				discovery.AnnotationEvalSetSandboxID:   "1",
			},
		},
		Status: sandboxv1beta1.SandboxStatus{
			Conditions: []metav1.Condition{{Type: string(sandboxv1beta1.SandboxConditionReady), Status: metav1.ConditionTrue}},
		},
	}

	harness := newTokenRefreshTestHarness(t, now, run, manifest, warmSandboxCR)
	harness.config.GCPProjectPool = []string{"gcp-proj-idle"}
	// Persist an expiring token (10m remaining, within the 15m lead time) in service-portals.
	harness.portalClient.bindings = map[string]map[string]*portalsv1.SecretMetadata{
		"pod-idle-gcp": {
			gcpAccessTokenCredentialName: {
				ExpiresAt: timestamppb.New(now.Add(10 * time.Minute)),
			},
		},
	}
	createScheduledReadySandboxPod(t, harness.kubeClient, sandboxName, "pod-idle-gcp", "10.0.5.1")
	reconciler := harness.newReconciler("controller-1")

	// Turn 1: transient Get error -> healthy Idle sandbox preserved and task-next stays Pending.
	harness.portalClient.getErr = errors.New("transient get error")
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err == nil {
		t.Fatalf("expected transient get error")
	}
	updated := harness.getRun()
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("expected task-next Pending while idle sandbox token expiry check fails, got %s", updated.Status.Evals[0].Phase)
	}
	if len(updated.Status.EvalSetPools[0].Sandboxes) != 1 || updated.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateIdle {
		t.Fatalf("expected healthy Idle sandbox preserved after failed get, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
	}

	// Turn 2: transient Bind error -> healthy Idle sandbox preserved and task-next stays Pending.
	harness.portalClient.getErr = nil
	harness.portalClient.bindErr = errors.New("transient bind error")
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err == nil {
		t.Fatalf("expected transient bind error")
	}
	updated = harness.getRun()
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("expected task-next Pending while idle sandbox token refresh fails, got %s", updated.Status.Evals[0].Phase)
	}
	if len(updated.Status.EvalSetPools[0].Sandboxes) != 1 || updated.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateIdle {
		t.Fatalf("expected healthy Idle sandbox preserved after failed refresh, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
	}

	// Turn 3: clear error -> refresh succeeds with fresh ExpiresAt and task-next is leased immediately.
	harness.portalClient.bindErr = nil
	if _, err := reconciler.Reconcile(t.Context(), harness.request); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	updated = harness.getRun()
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected task-next Running after refresh succeeds, got %s", updated.Status.Evals[0].Phase)
	}
	warmStatus := updated.Status.EvalSetPools[0].Sandboxes[0]
	if warmStatus.State != v1alpha1.EvalSetSandboxStateBusy {
		t.Fatalf("expected warm sandbox Busy after leasing task-next, got %s", warmStatus.State)
	}
	latestBind := harness.portalClient.binds[len(harness.portalClient.binds)-1]
	if got := string(latestBind.secrets[gcpAccessTokenCredentialName]); got != "ya29.gcp-proj-idle-v2" {
		t.Fatalf("refreshed gcp token = %q, want ya29.gcp-proj-idle-v2", got)
	}
	assertBoundSecretExpiry(t, latestBind, gcpAccessTokenCredentialName, now.Add(defaultGCPAccessTokenLifetime))
}
