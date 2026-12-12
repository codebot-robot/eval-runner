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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type funcServicePortalClient struct {
	mu     sync.Mutex
	binds  []string
	bindFn func(ctx context.Context, request *portalsv1.BindRequest) error
	getFn  func(ctx context.Context, podUID string) (*portalsv1.GetResponse, error)
}

func (portal *funcServicePortalClient) Bind(
	ctx context.Context,
	request *portalsv1.BindRequest,
) error {
	portal.mu.Lock()
	portal.binds = append(portal.binds, request.GetPodUid())
	fn := portal.bindFn
	portal.mu.Unlock()
	if fn != nil {
		return fn(ctx, request)
	}
	return nil
}

func (portal *funcServicePortalClient) Get(
	ctx context.Context,
	podUID string,
) (*portalsv1.GetResponse, error) {
	portal.mu.Lock()
	fn := portal.getFn
	portal.mu.Unlock()
	if fn != nil {
		return fn(ctx, podUID)
	}
	return &portalsv1.GetResponse{PodUid: podUID, Bound: false}, nil
}

func (portal *funcServicePortalClient) bindCount() int {
	portal.mu.Lock()
	defer portal.mu.Unlock()
	return len(portal.binds)
}

func newRunningAsyncFakeSandboxClient() *sandboxclient.FakeClient {
	return &sandboxclient.FakeClient{
		StartAsyncFn: func(_ context.Context, _ string, _ sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}
}

func createScheduledSandboxPodWithoutIP(t *testing.T, kubeClient client.Client, sandboxName, podUID, nodeName string) *corev1.Pod {
	t.Helper()
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandboxName,
			Namespace: "eval-runner-sandbox",
			UID:       types.UID(podUID),
		},
		Spec: corev1.PodSpec{
			NodeName: nodeName,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodPending,
		},
	}
	if err := kubeClient.Create(t.Context(), pod); err != nil {
		t.Fatalf("create pod %s: %v", sandboxName, err)
	}
	return pod
}

func setSandboxPodNodeName(t *testing.T, kubeClient client.Client, sandboxName, nodeName string) {
	t.Helper()
	var pod corev1.Pod
	key := types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}
	if err := kubeClient.Get(t.Context(), key, &pod); err != nil {
		t.Fatalf("get pod %s: %v", sandboxName, err)
	}
	pod.Spec.NodeName = nodeName
	if err := kubeClient.Update(t.Context(), &pod); err != nil {
		t.Fatalf("update pod nodeName %s: %v", sandboxName, err)
	}
}

func setSandboxPodIP(t *testing.T, kubeClient client.Client, sandboxName, podIP string, ready bool) {
	t.Helper()
	var pod corev1.Pod
	key := types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}
	if err := kubeClient.Get(t.Context(), key, &pod); err != nil {
		t.Fatalf("get pod %s: %v", sandboxName, err)
	}
	pod.Status.PodIP = podIP
	if ready {
		pod.Status.Phase = corev1.PodRunning
		pod.Status.Conditions = []corev1.PodCondition{
			{Type: corev1.PodReady, Status: corev1.ConditionTrue},
		}
	}
	if err := kubeClient.Status().Update(t.Context(), &pod); err != nil {
		t.Fatalf("update pod status %s: %v", sandboxName, err)
	}
}

func TestServicePortal_StandaloneTask_SchedulingGateAndCRDStateSurvivesRestart(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@task1",
				Image:     "runner:v1",
				Command:   []string{"./run.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-standalone-portal",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	var observedDeadline time.Time
	portalClient := &funcServicePortalClient{
		bindFn: func(ctx context.Context, _ *portalsv1.BindRequest) error {
			if deadline, ok := ctx.Deadline(); ok {
				observedDeadline = deadline
			}
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()

	newReconciler := func(instanceID string) *RunReconciler {
		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			InstanceID:          instanceID,
			ControllerNamespace: "eval-runner",
			SandboxNamespace:    "eval-runner-sandbox",
			ArtifactSink:        artifacts.NewInMemorySink(),
			SandboxClient:       fakeSandbox,
			ServicePortalClient: portalClient,
			Now:                 func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals: 4,
				ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		return reconciler
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler1 := newReconciler("controller-1")

	// Turn 1: creates sandbox for task-1.
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	sandboxName := discovery.EvalSandboxNameForRun(run.Name, "task-1")
	createScheduledSandboxPodWithoutIP(t, kubeClient, sandboxName, "pod-standalone-uid", "")

	// Turn 2: Unscheduled pod (NodeName == "") -> waits without calling Bind.
	res, err := reconciler1.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if res.RequeueAfter == 0 {
		t.Errorf("expected RequeueAfter > 0 while waiting for pod scheduling, got %+v", res)
	}
	if portalClient.bindCount() != 0 {
		t.Fatalf("expected 0 Bind calls while NodeName is empty, got %d", portalClient.bindCount())
	}

	// Schedule pod to a node (still empty PodIP, before RunPodSandbox / checkout-repo starts) ->
	// Bind must run immediately with bounded timeout and persist ServicePortalBoundPodUID.
	setSandboxPodNodeName(t, kubeClient, sandboxName, "node-1")
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if portalClient.bindCount() != 1 {
		t.Fatalf("expected 1 Bind call after NodeName assigned (before PodIP), got %d", portalClient.bindCount())
	}
	if observedDeadline.IsZero() {
		t.Fatalf("expected Bind context to have a deadline")
	}
	if remaining := time.Until(observedDeadline); remaining > DefaultServicePortalBindTimeout+time.Second {
		t.Errorf("expected Bind timeout bounded by %s, got remaining %s", DefaultServicePortalBindTimeout, remaining)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updatedRun.Status.Evals[0].ServicePortalBoundPodUID != "pod-standalone-uid" {
		t.Fatalf("expected persisted ServicePortalBoundPodUID=pod-standalone-uid, got %q", updatedRun.Status.Evals[0].ServicePortalBoundPodUID)
	}
	if updatedRun.Status.Evals[0].ExecutionID != "" {
		t.Fatalf("expected task command not to start before pod is Ready with PodIP, got ExecutionID=%q", updatedRun.Status.Evals[0].ExecutionID)
	}

	// Mark pod Ready with PodIP and start async execution on reconciler1.
	setSandboxPodIP(t, kubeClient, sandboxName, "10.0.1.10", true)
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if portalClient.bindCount() != 1 {
		t.Fatalf("expected Bind not called again on same reconciler, got %d", portalClient.bindCount())
	}

	// Controller restart: fresh RunReconciler instance with empty in-memory state must NOT re-bind.
	reconciler2 := newReconciler("controller-2")
	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5 (after restart) error: %v", err)
	}
	if portalClient.bindCount() != 1 {
		t.Fatalf("expected Bind NOT called again after controller restart, got %d", portalClient.bindCount())
	}
}

func TestServicePortal_TaskSetPool_SchedulingGateTransientBindRetryAndRestartPersistence(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "suite",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@task1",
				EvalSet:   "suite",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-taskset-portal-retry",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	var failBind bool
	portalClient := &funcServicePortalClient{
		bindFn: func(_ context.Context, _ *portalsv1.BindRequest) error {
			if failBind {
				return errors.New("DeadlineExceeded: timed out waiting for node acceptance")
			}
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()

	newReconciler := func(instanceID string) *RunReconciler {
		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			InstanceID:          instanceID,
			ControllerNamespace: "eval-runner",
			SandboxNamespace:    "eval-runner-sandbox",
			ArtifactSink:        artifacts.NewInMemorySink(),
			SandboxClient:       fakeSandbox,
			ServicePortalClient: portalClient,
			Now:                 func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals: 2,
				ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		return reconciler
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler1 := newReconciler("controller-1")

	// Turn 1: boots warm sandbox.
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxes, client.InNamespace("eval-runner-sandbox")); err != nil {
		t.Fatalf("list sandboxes: %v", err)
	}
	if len(sandboxes.Items) != 1 {
		t.Fatalf("expected 1 warm sandbox, got %d", len(sandboxes.Items))
	}
	sandboxName := sandboxes.Items[0].Name
	createScheduledSandboxPodWithoutIP(t, kubeClient, sandboxName, "pod-ts-uid", "")

	// Turn 2: Unscheduled pod (NodeName == "") -> waits without calling Bind.
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if portalClient.bindCount() != 0 {
		t.Fatalf("expected 0 Bind calls while NodeName is empty, got %d", portalClient.bindCount())
	}

	// Schedule pod (still empty PodIP), and fail Bind 5 times in a row (> DefaultMaxEvalSetSetupFailures).
	setSandboxPodNodeName(t, kubeClient, sandboxName, "node-1")
	failBind = true
	for attempt := 1; attempt <= DefaultMaxEvalSetSetupFailures+2; attempt++ {
		_, err := reconciler1.Reconcile(t.Context(), req)
		if err == nil {
			t.Fatalf("attempt %d: expected reconcile error on transient Bind failure", attempt)
		}
		var updated v1alpha1.Run
		if getErr := kubeClient.Get(t.Context(), req.NamespacedName, &updated); getErr != nil {
			t.Fatalf("get run: %v", getErr)
		}
		if len(updated.Status.EvalSetPools) != 1 {
			t.Fatalf("attempt %d: expected 1 taskSet pool, got %d", attempt, len(updated.Status.EvalSetPools))
		}
		pool := updated.Status.EvalSetPools[0]
		if pool.ConsecutiveSetupFailures != 0 {
			t.Fatalf("attempt %d: expected ConsecutiveSetupFailures=0, got %d", attempt, pool.ConsecutiveSetupFailures)
		}
		if len(pool.Sandboxes) != 1 || pool.Sandboxes[0].State != v1alpha1.EvalSetSandboxStateBooting {
			t.Fatalf("attempt %d: expected warm sandbox preserved in Booting state, got %+v", attempt, pool.Sandboxes)
		}
		if pool.Sandboxes[0].ServicePortalBoundPodUID != "" {
			t.Fatalf("attempt %d: expected empty ServicePortalBoundPodUID on bind error, got %q", attempt, pool.Sandboxes[0].ServicePortalBoundPodUID)
		}
		// Sandbox CR must NOT have been deleted.
		var checkSandbox sandboxv1beta1.Sandbox
		if getErr := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}, &checkSandbox); getErr != nil {
			t.Fatalf("attempt %d: expected warm sandbox CR preserved, got error: %v", attempt, getErr)
		}
	}

	// Clear transient failure while PodIP is still empty -> Bind succeeds and persists ServicePortalBoundPodUID,
	// while warm sandbox remains Booting until Ready with PodIP.
	failBind = false
	bindsBeforeRecovery := portalClient.bindCount()
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("recovery reconcile error: %v", err)
	}
	if portalClient.bindCount() != bindsBeforeRecovery+1 {
		t.Fatalf("expected 1 successful Bind call on recovery, got %d", portalClient.bindCount()-bindsBeforeRecovery)
	}
	var afterBindRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &afterBindRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	warmStatus := afterBindRun.Status.EvalSetPools[0].Sandboxes[0]
	if warmStatus.State != v1alpha1.EvalSetSandboxStateBooting {
		t.Fatalf("expected Booting while PodIP is still empty, got %s", warmStatus.State)
	}
	if warmStatus.ServicePortalBoundPodUID != "pod-ts-uid" {
		t.Fatalf("expected ServicePortalBoundPodUID=pod-ts-uid, got %q", warmStatus.ServicePortalBoundPodUID)
	}

	// Assign PodIP and Ready -> setupCommand starts without re-binding.
	setSandboxPodIP(t, kubeClient, sandboxName, "10.0.2.10", true)
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("setup start reconcile error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &afterBindRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if afterBindRun.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateSettingUp {
		t.Fatalf("expected SettingUp after pod Ready, got %s", afterBindRun.Status.EvalSetPools[0].Sandboxes[0].State)
	}

	// Fresh RunReconciler instance (controller restart) must NOT re-bind the already-bound warm sandbox.
	reconciler2 := newReconciler("controller-2")
	bindsBeforeRestart := portalClient.bindCount()
	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("post-restart reconcile error: %v", err)
	}
	if portalClient.bindCount() != bindsBeforeRestart {
		t.Fatalf("expected 0 Bind calls after restart for CRD-persisted bound pod, got %d", portalClient.bindCount()-bindsBeforeRestart)
	}
}

func TestServicePortal_Prebuild_SchedulingGateTransientBindRetryAndRestartPersistence(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"build-stack": {
				Image:   "builder:v1",
				Command: []string{"./build.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@task1",
				Image:     "runner:v1",
				Prebuild:  "build-stack",
				Command:   []string{"./run.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-prebuild-portal",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	failBind := true
	portalClient := &funcServicePortalClient{
		bindFn: func(_ context.Context, _ *portalsv1.BindRequest) error {
			if failBind {
				return errors.New("transient prebuild portal rpc error")
			}
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()

	newReconciler := func(instanceID string) *RunReconciler {
		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			InstanceID:          instanceID,
			ControllerNamespace: "eval-runner",
			SandboxNamespace:    "eval-runner-sandbox",
			ArtifactSink:        artifacts.NewInMemorySink(),
			SandboxClient:       fakeSandbox,
			ServicePortalClient: portalClient,
			Now:                 func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals: 2,
				ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		return reconciler
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler1 := newReconciler("controller-1")

	// Turn 1: creates prebuild sandbox.
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	sandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "build-stack")
	createScheduledSandboxPodWithoutIP(t, kubeClient, sandboxName, "pod-prebuild-uid", "")

	// Turn 2: Unscheduled pod (NodeName == "") -> waits without calling Bind.
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if portalClient.bindCount() != 0 {
		t.Fatalf("expected 0 Bind calls while prebuild NodeName is empty, got %d", portalClient.bindCount())
	}

	// Turn 3: Pod is scheduled (still empty PodIP), transient Bind error -> returns reconcile error without failing or deleting prebuild.
	setSandboxPodNodeName(t, kubeClient, sandboxName, "node-1")
	_, err := reconciler1.Reconcile(t.Context(), req)
	if err == nil {
		t.Fatalf("expected reconcile error on transient prebuild Bind error")
	}
	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("expected prebuild to remain Running on transient Bind error, got %+v", updated.Status.Prebuilds[0])
	}
	var checkSandbox sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}, &checkSandbox); err != nil {
		t.Fatalf("expected prebuild sandbox NOT deleted on transient Bind error: %v", err)
	}

	// Turn 4: Bind succeeds before PodIP -> persists ServicePortalBoundPodUID without starting prebuild command yet.
	failBind = false
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Prebuilds[0].ServicePortalBoundPodUID != "pod-prebuild-uid" {
		t.Fatalf("expected persisted ServicePortalBoundPodUID=pod-prebuild-uid, got %q", updated.Status.Prebuilds[0].ServicePortalBoundPodUID)
	}
	if updated.Status.Prebuilds[0].ExecutionID != "" {
		t.Fatalf("expected prebuild command not started before PodIP/Ready, got ExecutionID=%q", updated.Status.Prebuilds[0].ExecutionID)
	}

	// Turn 5: Pod gets PodIP and Ready -> starts prebuild async command without re-binding.
	setSandboxPodIP(t, kubeClient, sandboxName, "10.0.3.10", true)
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Prebuilds[0].ExecutionID == "" {
		t.Fatalf("expected prebuild ExecutionID to be recorded after pod Ready")
	}

	// Turn 6: fresh RunReconciler instance must NOT re-bind.
	reconciler2 := newReconciler("controller-2")
	bindsBeforeRestart := portalClient.bindCount()
	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5 (restart) error: %v", err)
	}
	if portalClient.bindCount() != bindsBeforeRestart {
		t.Fatalf("expected 0 Bind calls after restart for CRD-persisted bound prebuild pod, got %d", portalClient.bindCount()-bindsBeforeRestart)
	}
}

func TestServicePortal_ParallelChildAdvancement_TaskSetWarmSandboxes(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "suite",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@task1",
				EvalSet:   "suite",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@task2",
				EvalSet:   "suite",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-3",
				Spec:      "eval.py@task3",
				EvalSet:   "suite",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "3"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-4",
				Spec:      "eval.py@task4",
				EvalSet:   "suite",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "4"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-parallel-ts",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-2", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-3", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-4", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	// Barrier proves both booting sandboxes call Bind concurrently:
	// pod-ts-1 blocks in Bind until pod-ts-2 enters Bind, then pod-ts-1 returns a transient error while pod-ts-2 succeeds.
	secondEntered := make(chan struct{})
	var closeOnce sync.Once
	portalClient := &funcServicePortalClient{
		bindFn: func(ctx context.Context, request *portalsv1.BindRequest) error {
			if request.GetPodUid() == "pod-ts-1" {
				select {
				case <-secondEntered:
					return errors.New("transient bind timeout on pod-ts-1")
				case <-time.After(3 * time.Second):
					return errors.New("timed out waiting for parallel Bind on pod-ts-2 (binds ran sequentially!)")
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			closeOnce.Do(func() { close(secondEntered) })
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()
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
			MaxParallelEvals: 2,
			ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Turn 1: boots 2 warm sandboxes.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if len(updated.Status.EvalSetPools) != 1 || len(updated.Status.EvalSetPools[0].Sandboxes) != 2 {
		t.Fatalf("expected 2 booting warm sandboxes, got %+v", updated.Status.EvalSetPools)
	}
	sb1 := updated.Status.EvalSetPools[0].Sandboxes[0].SandboxName
	sb2 := updated.Status.EvalSetPools[0].Sandboxes[1].SandboxName
	createReadySandboxPodWithNode(t, kubeClient, sb1, "pod-ts-1", "node-1", "10.0.4.1")
	createReadySandboxPodWithNode(t, kubeClient, sb2, "pod-ts-2", "node-2", "10.0.4.2")

	// Turn 2: both advance in parallel; pod-ts-1 fails Bind while pod-ts-2 succeeds and transitions to SettingUp.
	_, err := reconciler.Reconcile(t.Context(), req)
	if err == nil {
		t.Fatalf("expected aggregated reconcile error for pod-ts-1 bind failure")
	}
	if !strings.Contains(err.Error(), "transient bind timeout on pod-ts-1") {
		t.Fatalf("unexpected reconcile error: %v", err)
	}

	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	pool := updated.Status.EvalSetPools[0]
	if pool.ConsecutiveSetupFailures != 0 {
		t.Fatalf("expected ConsecutiveSetupFailures=0, got %d", pool.ConsecutiveSetupFailures)
	}
	if len(pool.Sandboxes) != 2 {
		t.Fatalf("expected both warm sandboxes preserved, got %+v", pool.Sandboxes)
	}
	// Sandbox 1 remains Booting and unbound; Sandbox 2 persisted bound UID and SettingUp.
	if pool.Sandboxes[0].State != v1alpha1.EvalSetSandboxStateBooting || pool.Sandboxes[0].ServicePortalBoundPodUID != "" {
		t.Errorf("expected sandbox 0 Booting and unbound, got %+v", pool.Sandboxes[0])
	}
	if pool.Sandboxes[1].State != v1alpha1.EvalSetSandboxStateSettingUp || pool.Sandboxes[1].ServicePortalBoundPodUID != "pod-ts-2" {
		t.Errorf("expected sandbox 1 SettingUp with ServicePortalBoundPodUID=pod-ts-2, got %+v", pool.Sandboxes[1])
	}
}

func TestServicePortal_ParallelChildAdvancement_StandaloneTasks(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@task1",
				Image:     "runner:v1",
				Command:   []string{"./run.sh", "1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@task2",
				Image:     "runner:v1",
				Command:   []string{"./run.sh", "2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-parallel-standalone",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-2", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	secondEntered := make(chan struct{})
	var closeOnce sync.Once
	portalClient := &funcServicePortalClient{
		bindFn: func(ctx context.Context, request *portalsv1.BindRequest) error {
			if request.GetPodUid() == "pod-task-1" {
				select {
				case <-secondEntered:
					return errors.New("transient bind error on pod-task-1")
				case <-time.After(3 * time.Second):
					return errors.New("timed out waiting for parallel Bind on pod-task-2 (binds ran sequentially!)")
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			closeOnce.Do(func() { close(secondEntered) })
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()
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
			MaxParallelEvals: 2,
			ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Turn 1: creates sandboxes for task-1 and task-2.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	sb1 := discovery.EvalSandboxNameForRun(run.Name, "task-1")
	sb2 := discovery.EvalSandboxNameForRun(run.Name, "task-2")
	createReadySandboxPodWithNode(t, kubeClient, sb1, "pod-task-1", "node-1", "10.0.5.1")
	createReadySandboxPodWithNode(t, kubeClient, sb2, "pod-task-2", "node-2", "10.0.5.2")

	// Turn 2: both tasks bind in parallel; task-1 fails Bind while task-2 binds and starts async execution.
	_, err := reconciler.Reconcile(t.Context(), req)
	if err == nil {
		t.Fatalf("expected reconcile error for task-1 bind failure")
	}
	if !strings.Contains(err.Error(), "transient bind error on pod-task-1") {
		t.Fatalf("unexpected reconcile error: %v", err)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	task1 := updated.Status.Evals[0]
	task2 := updated.Status.Evals[1]
	if task1.Phase != v1alpha1.EvalPhaseRunning || task1.FailureAttempts != 0 || task1.ServicePortalBoundPodUID != "" {
		t.Errorf("expected task-1 Running with FailureAttempts=0 and unbound, got %+v", task1)
	}
	if task2.Phase != v1alpha1.EvalPhaseRunning || task2.ServicePortalBoundPodUID != "pod-task-2" || task2.ExecutionID == "" {
		t.Errorf("expected task-2 Running with ServicePortalBoundPodUID=pod-task-2 and ExecutionID set, got %+v", task2)
	}
}

func TestServicePortal_ParallelChildAdvancement_Prebuilds(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"build-a": {
				Image:   "builder:v1",
				Command: []string{"./build-a.sh"},
			},
			"build-b": {
				Image:   "builder:v1",
				Command: []string{"./build-b.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "runner:v1",
				Prebuild:  "build-a",
				Command:   []string{"./run.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "runner:v1",
				Prebuild:  "build-b",
				Command:   []string{"./run.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-parallel-prebuilds",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-a", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-b", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run).
		Build()

	secondEntered := make(chan struct{})
	var closeOnce sync.Once
	portalClient := &funcServicePortalClient{
		bindFn: func(ctx context.Context, request *portalsv1.BindRequest) error {
			if request.GetPodUid() == "pod-prebuild-a" {
				select {
				case <-secondEntered:
					return errors.New("transient bind error on pod-prebuild-a")
				case <-time.After(3 * time.Second):
					return errors.New("timed out waiting for parallel Bind on pod-prebuild-b (binds ran sequentially!)")
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			closeOnce.Do(func() { close(secondEntered) })
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()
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
			MaxParallelEvals: 2,
			ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Turn 1: creates sandboxes for build-a and build-b.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	sbA := discovery.PrebuildSandboxNameForRun(run.Name, "build-a")
	sbB := discovery.PrebuildSandboxNameForRun(run.Name, "build-b")
	createReadySandboxPodWithNode(t, kubeClient, sbA, "pod-prebuild-a", "node-1", "10.0.6.1")
	createReadySandboxPodWithNode(t, kubeClient, sbB, "pod-prebuild-b", "node-2", "10.0.6.2")

	// Turn 2: both prebuilds bind in parallel; build-a fails Bind while build-b binds and starts async execution.
	_, err := reconciler.Reconcile(t.Context(), req)
	if err == nil {
		t.Fatalf("expected reconcile error for build-a bind failure")
	}
	if !strings.Contains(err.Error(), "transient bind error on pod-prebuild-a") {
		t.Fatalf("unexpected reconcile error: %v", err)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	prebuildsByName := make(map[string]v1alpha1.PrebuildStatus, len(updated.Status.Prebuilds))
	for _, prebuild := range updated.Status.Prebuilds {
		prebuildsByName[prebuild.Name] = prebuild
	}
	buildA := prebuildsByName["build-a"]
	buildB := prebuildsByName["build-b"]
	if buildA.Phase != v1alpha1.PrebuildPhaseRunning || buildA.ServicePortalBoundPodUID != "" || buildA.ExecutionID != "" {
		t.Errorf("expected build-a Running, unbound, no ExecutionID; got %+v", buildA)
	}
	if buildB.Phase != v1alpha1.PrebuildPhaseRunning || buildB.ServicePortalBoundPodUID != "pod-prebuild-b" || buildB.ExecutionID == "" {
		t.Errorf("expected build-b Running with ServicePortalBoundPodUID=pod-prebuild-b and ExecutionID set; got %+v", buildB)
	}
}

func TestServicePortal_IdleWarmSandbox_SkipsLeasingUntilBound(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	createdAt := metav1.NewTime(now)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:      "suite",
				Image:     "suite-runner:v1",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@task1",
				EvalSet:   "suite",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	sandboxName := discovery.EvalSetSandboxNameForRun("run-idle-bind-retry", "suite", "1")
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-idle-bind-retry",
			Namespace:  "eval-runner",
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
			},
			EvalSetPools: []v1alpha1.EvalSetPoolStatus{
				{
					Name:                "suite",
					NextSandboxSequence: 1,
					Sandboxes: []v1alpha1.EvalSetSandboxStatus{
						{
							SandboxID:   "1",
							SandboxName: sandboxName,
							State:       v1alpha1.EvalSetSandboxStateIdle,
							CreatedAt:   &createdAt,
						},
					},
				},
			},
		},
	}

	sandboxObj := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandboxName,
			Namespace: "eval-runner-sandbox",
			Labels: map[string]string{
				discovery.LabelRunName:      run.Name,
				discovery.LabelRunNamespace: run.Namespace,
				discovery.LabelRole:         discovery.RoleEvalSet,
			},
			Annotations: map[string]string{
				discovery.AnnotationEvalSetName:      "suite",
				discovery.AnnotationEvalSetSandboxID: "1",
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}).
		WithObjects(run, sandboxObj).
		Build()
	createReadySandboxPodWithNode(t, kubeClient, sandboxName, "pod-idle-uid", "node-1", "10.0.7.1")

	failBind := true
	portalClient := &funcServicePortalClient{
		bindFn: func(_ context.Context, _ *portalsv1.BindRequest) error {
			if failBind {
				return errors.New("transient idle bind error")
			}
			return nil
		},
	}

	fakeSandbox := newRunningAsyncFakeSandboxClient()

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
			MaxParallelEvals: 1,
			ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Turn 1: Idle sandbox Bind fails transiently -> returns error, preserves sandbox in Idle, does NOT lease task-1.
	_, err := reconciler.Reconcile(t.Context(), req)
	if err == nil {
		t.Fatalf("expected reconcile error when Idle sandbox Bind fails")
	}
	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("expected task-1 to remain Pending while Idle sandbox is unbound, got %s", updated.Status.Evals[0].Phase)
	}
	if len(updated.Status.EvalSetPools) != 1 || len(updated.Status.EvalSetPools[0].Sandboxes) != 1 {
		t.Fatalf("expected Idle sandbox preserved, got %+v", updated.Status.EvalSetPools)
	}
	if updated.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateIdle {
		t.Fatalf("expected Idle state preserved, got %s", updated.Status.EvalSetPools[0].Sandboxes[0].State)
	}

	// Turn 2: Bind succeeds -> persists ServicePortalBoundPodUID and leases task-1.
	failBind = false
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected task-1 leased to Running after Bind succeeded, got %s", updated.Status.Evals[0].Phase)
	}
	if updated.Status.EvalSetPools[0].Sandboxes[0].ServicePortalBoundPodUID != "pod-idle-uid" {
		t.Fatalf("expected ServicePortalBoundPodUID=pod-idle-uid persisted, got %q", updated.Status.EvalSetPools[0].Sandboxes[0].ServicePortalBoundPodUID)
	}
}

func TestServicePortal_AgentSession_AsyncPrepareAndVerifyDoNotBlockSiblingBind(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	currentTime := baseTime
	verifyTimeout := 120
	agentTimeout := 600

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{
				ID:             "task-1",
				Spec:           "tb@task1",
				Image:          "tb-image:v1",
				Command:        []string{"verify.sh"},
				TimeoutSeconds: &verifyTimeout,
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestEvalAgent{
					PrepareCommand:  []string{"prepare.sh"},
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &agentTimeout,
				},
			},
			{
				ID:             "task-2",
				Spec:           "tb@task2",
				Image:          "tb-image:v1",
				Command:        []string{"verify.sh"},
				TimeoutSeconds: &verifyTimeout,
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestEvalAgent{
					PrepareCommand:  []string{"prepare.sh"},
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &agentTimeout,
				},
			},
			{
				ID:             "task-3",
				Spec:           "tb@task3",
				Image:          "tb-image:v1",
				Command:        []string{"verify.sh"},
				TimeoutSeconds: &verifyTimeout,
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestEvalAgent{
					PrepareCommand:  []string{"prepare.sh"},
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &agentTimeout,
				},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-agent-portal-concurrency",
			Namespace:  "eval-runner",
			UID:        types.UID("run-uid-agent-portal"),
			Generation: 1,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-2", Phase: v1alpha1.EvalPhasePending},
				{ID: "task-3", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &corev1.Pod{}, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		WithObjects(run).
		Build()

	portalClient := &funcServicePortalClient{}

	var mu sync.Mutex
	pollStateByExecID := map[string]sandboxclient.AsyncTaskState{}
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if (len(cfg.Command) > 0 && cfg.Command[0] == "mkdir") || isListTaskLogFilesCommand(cfg.Command) {
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			}
			t.Errorf("unexpected synchronous Execute call during agent prepare/verify: %v", cfg.Command)
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(_ context.Context, executionID string, _ sandboxclient.ProcessConfig) error {
			mu.Lock()
			if _, exists := pollStateByExecID[executionID]; !exists {
				pollStateByExecID[executionID] = sandboxclient.AsyncTaskRunning
			}
			mu.Unlock()
			return nil
		},
		PollAsyncFn: func(_ context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			mu.Lock()
			state := pollStateByExecID[executionID]
			mu.Unlock()
			if state == "" {
				state = sandboxclient.AsyncTaskRunning
			}
			return &sandboxclient.AsyncTaskStatus{State: state, ExitCode: 0}, nil
		},
		ReadFileFn: func(_ context.Context, path string) ([]byte, error) {
			if path == "/out/inst.md" || path == "out/inst.md" {
				return []byte("```scripted-bash\ntrue\n```"), nil
			}
			return nil, errors.New("not found: " + path)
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
		AgentModel:          agent.NewScriptedModel(),
		Now:                 func() time.Time { return currentTime },
		Config: ClusterConfig{
			MaxParallelEvals: 3,
			ServicePortal:    ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: starts sandboxes for task-1, task-2, task-3.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}

	sb1 := discovery.EvalSandboxNameForRun(run.Name, "task-1")
	sb2 := discovery.EvalSandboxNameForRun(run.Name, "task-2")
	sb3 := discovery.EvalSandboxNameForRun(run.Name, "task-3")

	// task-1 pod is scheduled, bound, and Ready; starts async prepareCommand which stays Running.
	createScheduledSandboxPodWithoutIP(t, kubeClient, sb1, "pod-agent-1", "node-1")
	setSandboxPodIP(t, kubeClient, sb1, "10.0.5.1", true)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	prepareExecID := updated.Status.Evals[0].ExecutionID
	if !strings.HasSuffix(prepareExecID, "-prepare") {
		t.Fatalf("expected task-1 prepare ExecutionID to be recorded, got %q", prepareExecID)
	}

	// While task-1's prepareCommand is still Running, task-2 pod gets scheduled (empty PodIP, before checkout-repo).
	createScheduledSandboxPodWithoutIP(t, kubeClient, sb2, "pod-agent-2", "node-2")
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Evals[1].ServicePortalBoundPodUID != "pod-agent-2" {
		t.Fatalf("expected task-2 pre-bound while task-1 prepare is in flight, got %q", updated.Status.Evals[1].ServicePortalBoundPodUID)
	}

	// Complete task-1 prepareCommand -> Session created; advance Session to terminal Succeeded.
	mu.Lock()
	pollStateByExecID[prepareExecID] = sandboxclient.AsyncTaskCompleted
	mu.Unlock()
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	sessionName := updated.Status.Evals[0].SessionName
	if sessionName == "" {
		t.Fatalf("expected task-1 SessionName to be recorded after prepare completed")
	}

	var session v1alpha1.Session
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &session); err != nil {
		t.Fatalf("get session: %v", err)
	}
	sessionFinishedAt := metav1.NewTime(baseTime.Add(10 * time.Minute))
	currentTime = sessionFinishedAt.Time
	session.Status.Phase = v1alpha1.SessionPhaseSucceeded
	session.Status.Outcome = v1alpha1.SessionOutcomeCompleted
	session.Status.FinishedAt = &sessionFinishedAt
	if err := kubeClient.Status().Update(t.Context(), &session); err != nil {
		t.Fatalf("update session status: %v", err)
	}

	// Turn 5: task-1 starts async verify command (stays Running).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	verifyExecID := updated.Status.Evals[0].ExecutionID
	if !strings.HasSuffix(verifyExecID, "-verify") {
		t.Fatalf("expected task-1 verify ExecutionID to be recorded, got %q", verifyExecID)
	}

	// While task-1's verify command is still Running, task-3 pod gets scheduled (empty PodIP, before checkout-repo).
	createScheduledSandboxPodWithoutIP(t, kubeClient, sb3, "pod-agent-3", "node-3")
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 6 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Evals[2].ServicePortalBoundPodUID != "pod-agent-3" {
		t.Fatalf("expected task-3 pre-bound while task-1 verify is in flight, got %q", updated.Status.Evals[2].ServicePortalBoundPodUID)
	}

	// Verify timeout is measured from Session.Status.FinishedAt (not task.StartedAt, which was 10m ago).
	currentTime = sessionFinishedAt.Time.Add(time.Duration(verifyTimeout-1) * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 7 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected task-1 verify still Running at FinishedAt+119s, got %s (%s)", updated.Status.Evals[0].Phase, updated.Status.Evals[0].Message)
	}

	// At FinishedAt + verifyTimeout, task-1 fails with timeout message.
	currentTime = sessionFinishedAt.Time.Add(time.Duration(verifyTimeout) * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 8 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("expected task-1 Failed at verify timeout, got %s", updated.Status.Evals[0].Phase)
	}
	if !strings.Contains(updated.Status.Evals[0].Message, "step task command failed: sandbox did not report completion") {
		t.Errorf("expected verify timeout message, got %q", updated.Status.Evals[0].Message)
	}
}
