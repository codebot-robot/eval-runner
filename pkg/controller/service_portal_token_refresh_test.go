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
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type sequencedGCPAccessTokenMinter struct {
	mu      sync.Mutex
	counts  map[string]int
	mintErr error
}

func (minter *sequencedGCPAccessTokenMinter) MintAccessToken(_ context.Context, projectID string) (string, error) {
	minter.mu.Lock()
	defer minter.mu.Unlock()
	if minter.mintErr != nil {
		return "", minter.mintErr
	}
	if minter.counts == nil {
		minter.counts = make(map[string]int)
	}
	minter.counts[projectID]++
	return fmt.Sprintf("ya29.%s-v%d", projectID, minter.counts[projectID]), nil
}

func (minter *sequencedGCPAccessTokenMinter) setError(err error) {
	minter.mu.Lock()
	defer minter.mu.Unlock()
	minter.mintErr = err
}

func TestServicePortalTokenRefresh_TaskSetWarmSandbox_GCPAndGKE(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	maxSandboxes := 1
	twoHours := 7200
	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "gcp-gke-suite",
				Image:        "runner:v1",
				MaxSandboxes: &maxSandboxes,
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
					{Type: v1alpha1.ResourceTypeGKECluster},
				},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:             "task-1",
				Spec:           "eval.py@task1",
				TaskSet:        "gcp-gke-suite",
				Image:          "runner:v1",
				Command:        []string{"./run-task.sh", "1"},
				TimeoutSeconds: &twoHours,
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
					{Type: v1alpha1.ResourceTypeGKECluster},
				},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-ts-refresh",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-1", Phase: v1alpha1.TaskPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &sandboxv1beta1.Sandbox{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	minter := &sequencedGCPAccessTokenMinter{}
	portalClient := &fakeServicePortalClient{}
	resolver := &fakeGKEClusterResolver{
		endpointsByName: map[string]string{
			"projects/gke-proj-1/locations/us-central1/clusters/cluster-1": "https://gke-cluster-1.us-central1.gke.goog",
		},
	}
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(_ context.Context, _ string, _ sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}

	newReconciler := func(instanceID string) *RunReconciler {
		reconciler := &RunReconciler{
			Client:               kubeClient,
			Scheme:               scheme,
			InstanceID:           instanceID,
			ControllerNamespace:  "eval-runner",
			SandboxNamespace:     "eval-runner-sandbox",
			ArtifactSink:         artifacts.NewInMemorySink(),
			SandboxClient:        fakeSandbox,
			ServicePortalClient:  portalClient,
			GCPAccessTokenMinter: minter,
			GKEClusterResolver:   resolver,
			Now:                  func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:  4,
				ExecutionDeadline: 3 * time.Hour,
				GCPProjectPool:    []string{"gcp-proj-1"},
				GKEClusterPool:    []string{"projects/gke-proj-1/locations/us-central1/clusters/cluster-1"},
				ServicePortal:     ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		return reconciler
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler := newReconciler("controller-1")

	// Turn 1: boots warm taskSet sandbox.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	sandboxName := discovery.TaskSetSandboxNameForRun(run.Name, "gcp-gke-suite", "1")
	createScheduledReadySandboxPod(t, kubeClient, sandboxName, "pod-ts-1", "10.0.1.1")

	// Turn 2: initial bind sets ServicePortalBoundPodUID + ServicePortalTokenBoundAt, moves to Idle and leases task-1.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(portalClient.binds) != 1 {
		t.Fatalf("expected 1 initial Bind call, got %d", len(portalClient.binds))
	}
	if got := string(portalClient.binds[0].secrets[gcpAccessTokenCredentialName]); got != "ya29.gcp-proj-1-v1" {
		t.Fatalf("initial gcp token = %q, want ya29.gcp-proj-1-v1", got)
	}
	if got := string(portalClient.binds[0].secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-1-v1" {
		t.Fatalf("initial gke token = %q, want ya29.gke-proj-1-v1", got)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	warmStatus := updated.Status.TaskSetPools[0].Sandboxes[0]
	if warmStatus.ServicePortalBoundPodUID != "pod-ts-1" {
		t.Fatalf("expected ServicePortalBoundPodUID=pod-ts-1, got %q", warmStatus.ServicePortalBoundPodUID)
	}
	if warmStatus.ServicePortalTokenBoundAt == nil || !warmStatus.ServicePortalTokenBoundAt.Time.Equal(now) {
		t.Fatalf("expected ServicePortalTokenBoundAt=%v, got %v", now, warmStatus.ServicePortalTokenBoundAt)
	}

	// Advance 44m59s (before 45m refresh interval) and also simulate controller restart: must NOT re-bind.
	now = now.Add(44*time.Minute + 59*time.Second)
	reconcilerRestarted := newReconciler("controller-2")
	res, err := reconcilerRestarted.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 (before refresh interval) error: %v", err)
	}
	if len(portalClient.binds) != 1 {
		t.Fatalf("expected no re-bind before refresh interval, got %d binds", len(portalClient.binds))
	}
	if res.RequeueAfter != time.Second {
		t.Fatalf("expected RequeueAfter capped to remaining refresh delay (1s), got %v", res.RequeueAfter)
	}

	// Advance 1s (now at exactly 45m) with a transient Bind error: must log/return error, NOT tear down pod, and preserve boundAt.
	now = now.Add(time.Second)
	portalClient.bindErr = errors.New("transient service portal timeout")
	if _, err := reconcilerRestarted.Reconcile(t.Context(), req); err == nil {
		t.Fatalf("expected transient bind error at 45m")
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after transient bind error: %v", err)
	}
	if len(updated.Status.TaskSetPools[0].Sandboxes) != 1 || updated.Status.TaskSetPools[0].Sandboxes[0].State != v1alpha1.TaskSetSandboxStateBusy {
		t.Fatalf("expected healthy Busy warm sandbox preserved after transient refresh failure, got %+v", updated.Status.TaskSetPools[0].Sandboxes)
	}
	if !updated.Status.TaskSetPools[0].Sandboxes[0].ServicePortalTokenBoundAt.Time.Equal(time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)) {
		t.Fatalf("expected original ServicePortalTokenBoundAt preserved after failed refresh, got %v", updated.Status.TaskSetPools[0].Sandboxes[0].ServicePortalTokenBoundAt)
	}

	// Transient mint error: must also preserve healthy pod and retry next reconcile.
	portalClient.bindErr = nil
	minter.setError(errors.New("transient iamcredentials 503"))
	if _, err := reconcilerRestarted.Reconcile(t.Context(), req); err == nil {
		t.Fatalf("expected transient mint error")
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after transient mint error: %v", err)
	}
	if len(updated.Status.TaskSetPools[0].Sandboxes) != 1 || updated.Status.TaskSetPools[0].Sandboxes[0].State != v1alpha1.TaskSetSandboxStateBusy {
		t.Fatalf("expected healthy Busy warm sandbox preserved after transient mint failure, got %+v", updated.Status.TaskSetPools[0].Sandboxes)
	}

	// Clear transient error: refresh succeeds with freshly minted tokens and updates ServicePortalTokenBoundAt.
	minter.setError(nil)
	if _, err := reconcilerRestarted.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn after clearing transient error failed: %v", err)
	}
	latestBind := portalClient.binds[len(portalClient.binds)-1]
	if latestBind.podUID != "pod-ts-1" {
		t.Fatalf("refresh bound unexpected podUID %q", latestBind.podUID)
	}
	if got := string(latestBind.secrets[gcpAccessTokenCredentialName]); got != "ya29.gcp-proj-1-v3" {
		t.Fatalf("refreshed gcp token = %q, want ya29.gcp-proj-1-v3", got)
	}
	if got := string(latestBind.secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-1-v3" {
		t.Fatalf("refreshed gke token = %q, want ya29.gke-proj-1-v3", got)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after refresh: %v", err)
	}
	refreshedBoundAt := updated.Status.TaskSetPools[0].Sandboxes[0].ServicePortalTokenBoundAt
	if refreshedBoundAt == nil || !refreshedBoundAt.Time.Equal(now) {
		t.Fatalf("expected updated ServicePortalTokenBoundAt=%v, got %v", now, refreshedBoundAt)
	}

	// Subsequent reconcile 10m later must NOT re-bind again.
	bindCountAfterRefresh := len(portalClient.binds)
	now = now.Add(10 * time.Minute)
	if _, err := reconcilerRestarted.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("post-refresh reconcile error: %v", err)
	}
	if len(portalClient.binds) != bindCountAfterRefresh {
		t.Fatalf("expected no re-bind 10m after refresh, got %d -> %d binds", bindCountAfterRefresh, len(portalClient.binds))
	}
}

func TestServicePortalTokenRefresh_StandaloneTask_GCPProject(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 5, 11, 0, 0, 0, time.UTC)

	twoHours := 7200
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:             "task-gcp",
				Spec:           "eval.py@gcp",
				Image:          "runner:v1",
				Command:        []string{"./run.sh"},
				TimeoutSeconds: &twoHours,
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
				},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-standalone-gcp-refresh",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-gcp", Phase: v1alpha1.TaskPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &sandboxv1beta1.Sandbox{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	minter := &sequencedGCPAccessTokenMinter{}
	portalClient := &fakeServicePortalClient{}
	taskCompleted := false
	fakeSandbox := &sandboxclient.FakeClient{
		StartAsyncFn: func(_ context.Context, _ string, _ sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			if taskCompleted {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
		ReadFileFn: func(_ context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, errors.New("not found")
		},
	}

	reconciler := &RunReconciler{
		Client:                            kubeClient,
		Scheme:                            scheme,
		InstanceID:                        "controller-1",
		ControllerNamespace:               "eval-runner",
		SandboxNamespace:                  "eval-runner-sandbox",
		ArtifactSink:                      artifacts.NewInMemorySink(),
		SandboxClient:                     fakeSandbox,
		ServicePortalClient:               portalClient,
		GCPAccessTokenMinter:              minter,
		ServicePortalTokenRefreshInterval: 45 * time.Minute,
		Now:                               func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks:     4,
			ExecutionDeadline:    3 * time.Hour,
			PollProgressInterval: 30 * time.Second,
			GCPProjectPool:       []string{"proj-standalone"},
			ServicePortal:        ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: creates sandbox for task-gcp.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	sandboxName := discovery.TaskSandboxNameForRun(run.Name, "task-gcp")
	createScheduledReadySandboxPod(t, kubeClient, sandboxName, "pod-standalone-gcp", "10.0.2.1")

	// Turn 2: initial bind sets ServicePortalBoundPodUID + ServicePortalTokenBoundAt and starts async command.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(portalClient.binds) != 1 {
		t.Fatalf("expected 1 initial bind, got %d", len(portalClient.binds))
	}
	if got := string(portalClient.binds[0].secrets[gcpAccessTokenCredentialName]); got != "ya29.proj-standalone-v1" {
		t.Fatalf("initial token = %q, want ya29.proj-standalone-v1", got)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	initialBoundAt := updated.Status.Tasks[0].ServicePortalTokenBoundAt
	if initialBoundAt == nil || !initialBoundAt.Time.Equal(now) {
		t.Fatalf("expected initial ServicePortalTokenBoundAt=%v, got %v", now, initialBoundAt)
	}

	// Advance 44m55s (5s before refresh deadline, less than 30s PollProgressInterval): no re-bind yet, RequeueAfter capped to 5s.
	now = now.Add(44*time.Minute + 55*time.Second)
	res, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if len(portalClient.binds) != 1 {
		t.Fatalf("expected no re-bind before refresh interval, got %d binds", len(portalClient.binds))
	}
	if res.RequeueAfter != 5*time.Second {
		t.Fatalf("expected RequeueAfter capped to 5s remaining before refresh, got %v", res.RequeueAfter)
	}

	// Advance 5s to reach 45m; simulate transient mint error -> task stays Running and pod is NOT restarted.
	now = now.Add(5 * time.Second)
	minter.setError(errors.New("transient token mint failure"))
	if _, err := reconciler.Reconcile(t.Context(), req); err == nil {
		t.Fatalf("expected transient mint error during refresh")
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after transient error: %v", err)
	}
	if updated.Status.Tasks[0].Phase != v1alpha1.TaskPhaseRunning || updated.Status.Tasks[0].Restarts != 0 {
		t.Fatalf("expected task to remain Running with 0 restarts on transient refresh failure, got phase=%s restarts=%d",
			updated.Status.Tasks[0].Phase, updated.Status.Tasks[0].Restarts)
	}
	if !updated.Status.Tasks[0].ServicePortalTokenBoundAt.Time.Equal(initialBoundAt.Time) {
		t.Fatalf("expected ServicePortalTokenBoundAt unchanged after transient failure, got %v", updated.Status.Tasks[0].ServicePortalTokenBoundAt)
	}

	// Clear error -> refresh succeeds with updated token and updated ServicePortalTokenBoundAt.
	minter.setError(nil)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("refresh reconcile error: %v", err)
	}
	if len(portalClient.binds) != 2 {
		t.Fatalf("expected 2 total binds after refresh, got %d", len(portalClient.binds))
	}
	if got := string(portalClient.binds[1].secrets[gcpAccessTokenCredentialName]); got != "ya29.proj-standalone-v2" {
		t.Fatalf("refreshed token = %q, want ya29.proj-standalone-v2", got)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after refresh: %v", err)
	}
	if updated.Status.Tasks[0].ServicePortalTokenBoundAt == nil || !updated.Status.Tasks[0].ServicePortalTokenBoundAt.Time.Equal(now) {
		t.Fatalf("expected updated ServicePortalTokenBoundAt=%v, got %v", now, updated.Status.Tasks[0].ServicePortalTokenBoundAt)
	}

	// Complete task -> ServicePortalTokenBoundAt must be cleared.
	taskCompleted = true
	now = now.Add(time.Minute)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("completion reconcile error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after completion: %v", err)
	}
	if updated.Status.Tasks[0].Phase != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected Completed task, got %s", updated.Status.Tasks[0].Phase)
	}
	if updated.Status.Tasks[0].ServicePortalTokenBoundAt != nil {
		t.Fatalf("expected ServicePortalTokenBoundAt cleared on completion, got %v", updated.Status.Tasks[0].ServicePortalTokenBoundAt)
	}
}

func TestServicePortalTokenRefresh_NonGCPGKEPodsNotRebound(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

	maxSandboxes := 1
	twoHours := 7200
	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "plain-suite",
				Image:        "runner:v1",
				MaxSandboxes: &maxSandboxes,
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:             "task-standalone",
				Spec:           "eval.py@standalone",
				Image:          "runner:v1",
				Command:        []string{"./run.sh"},
				TimeoutSeconds: &twoHours,
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:             "task-pooled",
				Spec:           "eval.py@pooled",
				TaskSet:        "plain-suite",
				Image:          "runner:v1",
				Command:        []string{"./run.sh"},
				TimeoutSeconds: &twoHours,
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	// Include a static model API key secret to verify static credentials do not trigger periodic re-binds.
	modelSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte("static-gemini-key"),
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-static-creds-no-refresh",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-standalone", Phase: v1alpha1.TaskPhasePending},
				{ID: "task-pooled", Phase: v1alpha1.TaskPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &sandboxv1beta1.Sandbox{}, &corev1.Pod{}).
		WithObjects(run, modelSecret).
		Build()

	portalClient := &fakeServicePortalClient{}
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(_ context.Context, _ string, _ sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		ControllerNamespace: "eval-runner",
		SandboxNamespace:    "eval-runner-sandbox",
		ArtifactSink:        artifacts.NewInMemorySink(),
		SandboxClient:       fakeSandbox,
		ServicePortalClient: portalClient,
		Now:                 func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks:  4,
			ExecutionDeadline: 3 * time.Hour,
			ServicePortal:     ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: creates standalone sandbox and boots warm taskSet sandbox.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createScheduledReadySandboxPod(t, kubeClient, discovery.TaskSandboxNameForRun(run.Name, "task-standalone"), "pod-standalone-static", "10.0.3.1")
	createScheduledReadySandboxPod(t, kubeClient, discovery.TaskSetSandboxNameForRun(run.Name, "plain-suite", "1"), "pod-pooled-static", "10.0.3.2")

	// Turn 2: initial bind for both pods (with static GEMINI_API_KEY).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(portalClient.binds) != 2 {
		t.Fatalf("expected 2 initial binds (standalone + warm sandbox), got %d", len(portalClient.binds))
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Tasks[0].ServicePortalTokenBoundAt != nil {
		t.Fatalf("expected nil ServicePortalTokenBoundAt for non-GCP/GKE standalone task, got %v", updated.Status.Tasks[0].ServicePortalTokenBoundAt)
	}
	if updated.Status.TaskSetPools[0].Sandboxes[0].ServicePortalTokenBoundAt != nil {
		t.Fatalf("expected nil ServicePortalTokenBoundAt for non-GCP/GKE warm sandbox, got %v", updated.Status.TaskSetPools[0].Sandboxes[0].ServicePortalTokenBoundAt)
	}

	// Advance 90m (well past 45m refresh interval): neither pod should be re-bound and both tasks remain Running.
	now = now.Add(90 * time.Minute)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 (after 90m) error: %v", err)
	}
	if len(portalClient.binds) != 2 {
		t.Fatalf("expected non-GCP/GKE pods not to be re-bound after 90m, got %d binds", len(portalClient.binds))
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after 90m: %v", err)
	}
	for _, task := range updated.Status.Tasks {
		if task.Phase != v1alpha1.TaskPhaseRunning {
			t.Fatalf("expected task %s to remain Running after 90m, got %s", task.ID, task.Phase)
		}
	}
}

func TestDecideRunningTask_ServicePortalTokenRefresh(t *testing.T) {
	now := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	readySandbox := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "run-task", UID: "sandbox-uid"},
		Status: sandboxv1beta1.SandboxStatus{
			Conditions: []metav1.Condition{
				{Type: string(sandboxv1beta1.SandboxConditionReady), Status: metav1.ConditionTrue},
			},
		},
	}
	readyPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "run-task", UID: "pod-uid"},
		Spec:       corev1.PodSpec{NodeName: "node-1"},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.0.0.2",
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}

	decision := decideRunningTask(v1alpha1.TaskStatus{ID: "task-1"}, runningTaskObservation{
		sandbox:                         readySandbox,
		pod:                             readyPod,
		podUsable:                       true,
		servicePortalEnabled:            true,
		servicePortalBound:              true,
		servicePortalTokenRefreshNeeded: true,
	}, now, 30*time.Second, discovery.MaxMessageBytes)
	if decision.action != runningTaskActionBindServicePortal {
		t.Fatalf("action = %q, want %q", decision.action, runningTaskActionBindServicePortal)
	}
}

func TestServicePortalTokenRefresh_StandaloneTask_GKECluster(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 5, 13, 0, 0, 0, time.UTC)

	twoHours := 7200
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:             "task-gke",
				Spec:           "eval.py@gke",
				Image:          "runner:v1",
				Command:        []string{"./run.sh"},
				TimeoutSeconds: &twoHours,
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGKECluster},
				},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-standalone-gke-refresh",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-gke", Phase: v1alpha1.TaskPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &sandboxv1beta1.Sandbox{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	minter := &sequencedGCPAccessTokenMinter{}
	portalClient := &fakeServicePortalClient{}
	resolver := &fakeGKEClusterResolver{
		endpointsByName: map[string]string{
			"projects/gke-proj-2/locations/us-east1/clusters/cluster-2": "https://gke-cluster-2.us-east1.gke.goog",
		},
	}
	fakeSandbox := newRunningAsyncFakeSandboxClient()

	reconciler := &RunReconciler{
		Client:                            kubeClient,
		Scheme:                            scheme,
		InstanceID:                        "controller-1",
		ControllerNamespace:               "eval-runner",
		SandboxNamespace:                  "eval-runner-sandbox",
		ArtifactSink:                      artifacts.NewInMemorySink(),
		SandboxClient:                     fakeSandbox,
		ServicePortalClient:               portalClient,
		GCPAccessTokenMinter:              minter,
		GKEClusterResolver:                resolver,
		ServicePortalTokenRefreshInterval: 45 * time.Minute,
		Now:                               func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks:  4,
			ExecutionDeadline: 3 * time.Hour,
			GKEClusterPool:    []string{"projects/gke-proj-2/locations/us-east1/clusters/cluster-2"},
			ServicePortal:     ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createScheduledReadySandboxPod(t, kubeClient, discovery.TaskSandboxNameForRun(run.Name, "task-gke"), "pod-standalone-gke", "10.0.4.1")

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(portalClient.binds) != 1 {
		t.Fatalf("expected 1 initial bind, got %d", len(portalClient.binds))
	}
	if got := string(portalClient.binds[0].secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-2-v1" {
		t.Fatalf("initial gke token = %q, want ya29.gke-proj-2-v1", got)
	}

	now = now.Add(45 * time.Minute)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 (refresh) error: %v", err)
	}
	if len(portalClient.binds) != 2 {
		t.Fatalf("expected 2 binds after 45m refresh, got %d", len(portalClient.binds))
	}
	if got := string(portalClient.binds[1].secrets[gkeAccessTokenCredentialName]); got != "ya29.gke-proj-2-v2" {
		t.Fatalf("refreshed gke token = %q, want ya29.gke-proj-2-v2", got)
	}
}

func TestServicePortalTokenRefresh_IdleTaskSetSandbox_GatesLeaseUntilRefreshed(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC)
	boundAt := metav1.NewTime(now.Add(-50 * time.Minute))
	createdAt := metav1.NewTime(now.Add(-51 * time.Minute))

	maxSandboxes := 1
	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "gcp-idle-suite",
				Image:        "runner:v1",
				MaxSandboxes: &maxSandboxes,
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
				},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:      "task-next",
				Spec:    "eval.py@next",
				TaskSet: "gcp-idle-suite",
				Image:   "runner:v1",
				Command: []string{"./run.sh"},
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
				},
			},
		},
	}

	sandboxName := discovery.TaskSetSandboxNameForRun("run-idle-refresh", "gcp-idle-suite", "1")
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-idle-refresh",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-next", Phase: v1alpha1.TaskPhasePending},
			},
			TaskSetPools: []v1alpha1.TaskSetPoolStatus{
				{
					Name:                "gcp-idle-suite",
					NextSandboxSequence: 1,
					Sandboxes: []v1alpha1.TaskSetSandboxStatus{
						{
							SandboxID:                 "1",
							SandboxName:               sandboxName,
							State:                     v1alpha1.TaskSetSandboxStateIdle,
							CreatedAt:                 &createdAt,
							ServicePortalBoundPodUID:  "pod-idle-gcp",
							ServicePortalTokenBoundAt: &boundAt,
							GCPProject:                "gcp-proj-idle",
						},
					},
				},
			},
		},
	}

	warmSandboxCR := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandboxName,
			Namespace: "eval-runner-sandbox",
			Labels: map[string]string{
				discovery.LabelRunName:      run.Name,
				discovery.LabelRunNamespace: run.Namespace,
				discovery.LabelRole:         discovery.RoleTaskSet,
			},
			Annotations: map[string]string{
				discovery.AnnotationControllerInstance: "controller-1",
				discovery.AnnotationTaskSetName:        "gcp-idle-suite",
				discovery.AnnotationTaskSetSandboxID:   "1",
			},
		},
		Status: sandboxv1beta1.SandboxStatus{
			Conditions: []metav1.Condition{
				{Type: string(sandboxv1beta1.SandboxConditionReady), Status: metav1.ConditionTrue},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &sandboxv1beta1.Sandbox{}, &corev1.Pod{}).
		WithObjects(run, warmSandboxCR).
		Build()
	createScheduledReadySandboxPod(t, kubeClient, sandboxName, "pod-idle-gcp", "10.0.5.1")

	minter := &sequencedGCPAccessTokenMinter{}
	portalClient := &fakeServicePortalClient{bindErr: errors.New("transient bind error")}
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(_ context.Context, _ string, _ sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}

	reconciler := &RunReconciler{
		Client:               kubeClient,
		Scheme:               scheme,
		InstanceID:           "controller-1",
		ControllerNamespace:  "eval-runner",
		SandboxNamespace:     "eval-runner-sandbox",
		ArtifactSink:         artifacts.NewInMemorySink(),
		SandboxClient:        fakeSandbox,
		ServicePortalClient:  portalClient,
		GCPAccessTokenMinter: minter,
		Now:                  func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks:  4,
			ExecutionDeadline: 3 * time.Hour,
			GCPProjectPool:    []string{"gcp-proj-idle"},
			ServicePortal:     ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: refresh fails transiently -> healthy Idle sandbox is NOT torn down and task-next is NOT leased yet.
	if _, err := reconciler.Reconcile(t.Context(), req); err == nil {
		t.Fatalf("expected transient bind error")
	}
	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Tasks[0].Phase != v1alpha1.TaskPhasePending {
		t.Fatalf("expected task-next to remain Pending while idle sandbox token refresh fails, got %s", updated.Status.Tasks[0].Phase)
	}
	if len(updated.Status.TaskSetPools[0].Sandboxes) != 1 || updated.Status.TaskSetPools[0].Sandboxes[0].State != v1alpha1.TaskSetSandboxStateIdle {
		t.Fatalf("expected healthy Idle sandbox preserved after failed refresh, got %+v", updated.Status.TaskSetPools[0].Sandboxes)
	}

	// Turn 2: clear error -> refresh succeeds and task-next is immediately leased onto the warm sandbox.
	portalClient.bindErr = nil
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after refresh: %v", err)
	}
	if updated.Status.Tasks[0].Phase != v1alpha1.TaskPhaseRunning {
		t.Fatalf("expected task-next Running after refresh succeeds, got %s", updated.Status.Tasks[0].Phase)
	}
	warmStatus := updated.Status.TaskSetPools[0].Sandboxes[0]
	if warmStatus.State != v1alpha1.TaskSetSandboxStateBusy {
		t.Fatalf("expected warm sandbox Busy after leasing task-next, got %s", warmStatus.State)
	}
	if warmStatus.ServicePortalTokenBoundAt == nil || !warmStatus.ServicePortalTokenBoundAt.Time.Equal(now) {
		t.Fatalf("expected refreshed ServicePortalTokenBoundAt=%v, got %v", now, warmStatus.ServicePortalTokenBoundAt)
	}
	latestBind := portalClient.binds[len(portalClient.binds)-1]
	if got := string(latestBind.secrets[gcpAccessTokenCredentialName]); got != "ya29.gcp-proj-idle-v2" {
		t.Fatalf("refreshed gcp token = %q, want ya29.gcp-proj-idle-v2", got)
	}
}
