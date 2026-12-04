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
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func createReadySandboxPodWithNode(t *testing.T, kubeClient client.Client, sandboxName, podUID, nodeName, podIP string) {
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
			Phase: corev1.PodRunning,
			PodIP: podIP,
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
	if err := kubeClient.Create(t.Context(), pod); err != nil {
		t.Fatalf("create ready sandbox pod %s: %v", sandboxName, err)
	}
}

func TestInitializePrebuilds_DeduplicatesAndRespectsTaskFilter(t *testing.T) {
	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images-a": {
				Image:   "builder:v1",
				Command: []string{"./build-a.sh"},
			},
			"images-b": {
				Image:   "builder:v1",
				Command: []string{"./build-b.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{ID: "task-1", Spec: "eval.py@t1", Prebuild: "images-a"},
			{ID: "task-2", Spec: "eval.py@t2", Prebuild: "images-a"},
			{ID: "task-3", Spec: "eval.py@t3", Prebuild: "images-b"},
			{ID: "task-4", Spec: "eval.py@t4"},
		},
	}

	reconciler := &RunReconciler{}
	filteredTasks := reconciler.initializeTasks(v1alpha1.RunSpec{
		Model: "mockllm/model",
		Tasks: []string{"task-1", "task-2", "task-4"},
	}, manifest)

	prebuilds := initializePrebuilds(filteredTasks, manifest)
	if len(prebuilds) != 1 {
		t.Fatalf("len(prebuilds) = %d, want 1 (%+v)", len(prebuilds), prebuilds)
	}
	if prebuilds[0].Name != "images-a" || prebuilds[0].Phase != v1alpha1.PrebuildPhasePending {
		t.Errorf("prebuilds[0] = %+v, want Name=images-a Phase=Pending", prebuilds[0])
	}
}

func TestPrebuild_RunsOnceForMultipleDependentTasksAndGatesUntilComplete(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"kind-images": {
				Image:          "builder:v1",
				Command:        []string{"./scripts/build-images.sh"},
				TimeoutSeconds: 600,
				Resources: []v1alpha1.ManifestResource{
					{
						Type: v1alpha1.ResourceTypeSandbox,
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("2"),
							corev1.ResourceMemory: resource.MustParse("4Gi"),
						},
					},
					{
						Type: v1alpha1.ResourceTypeKindCluster,
						Limits: corev1.ResourceList{
							corev1.ResourceCPU:    resource.MustParse("4"),
							corev1.ResourceMemory: resource.MustParse("8Gi"),
						},
					},
				},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "a"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "b"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-gate", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-abc123"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	prebuildPollState := sandboxclient.AsyncTaskRunning
	prebuildExitCode := 0
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{
				State:    prebuildPollState,
				ExitCode: prebuildExitCode,
			}, nil
		},
	}

	servicePortalClient := &fakeServicePortalClient{}
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		SandboxNamespace:    "eval-runner-sandbox",
		SandboxClient:       fakeSandboxClient,
		ServicePortalClient: servicePortalClient,
		ArtifactSink:        sink,
		Now:                 func() time.Time { return now },
		Config:              ClusterConfig{PollProgressInterval: 5 * time.Second},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: initialize prebuilds & tasks, create exactly one prebuild sandbox, and gate dependent tasks.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 reconcile error: %v", err)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 1 {
		t.Fatalf("expected 1 prebuild sandbox, got %d", len(prebuildSandboxes.Items))
	}
	prebuildSandbox := prebuildSandboxes.Items[0]
	if prebuildSandbox.Annotations[discovery.AnnotationPrebuildName] != "kind-images" {
		t.Errorf("AnnotationPrebuildName = %q, want kind-images", prebuildSandbox.Annotations[discovery.AnnotationPrebuildName])
	}
	if prebuildSandbox.Labels[discovery.LabelServicePortalIntercept] != "true" {
		t.Errorf("expected service portal intercept label on prebuild sandbox")
	}
	if len(prebuildSandbox.Spec.PodTemplate.Spec.Containers) != 2 || prebuildSandbox.Spec.PodTemplate.Spec.Containers[1].Name != discovery.DockerInDockerContainerName {
		t.Errorf("expected kind-cluster DinD sidecar on prebuild sandbox, got %d containers", len(prebuildSandbox.Spec.PodTemplate.Spec.Containers))
	}
	if len(prebuildSandbox.Spec.PodTemplate.Spec.InitContainers) != 2 || prebuildSandbox.Spec.PodTemplate.Spec.InitContainers[1].Name != discovery.RepoCheckoutInitContainerName {
		t.Errorf("expected repo checkout init container on prebuild sandbox")
	}

	var taskSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes: %v", err)
	}
	if len(taskSandboxes.Items) != 0 {
		t.Fatalf("expected 0 task sandboxes while prebuild is running, got %d", len(taskSandboxes.Items))
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after turn 1: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("expected prebuild Running after turn 1, got %+v", updatedRun.Status.Prebuilds)
	}
	for _, task := range updatedRun.Status.Tasks {
		if task.Phase != v1alpha1.TaskPhasePending {
			t.Errorf("task %q should remain Pending while prebuild runs, got %s", task.ID, task.Phase)
		}
	}

	// Make prebuild pod Ready with NodeName and PodIP.
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandbox.Name, "prebuild-pod-uid-1", "node-1", "10.244.0.20")

	// Turn 2: bind service portal policy and start async prebuild command; tasks stay gated.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 reconcile error: %v", err)
	}
	if len(servicePortalClient.binds) != 1 || servicePortalClient.binds[0].podUID != "prebuild-pod-uid-1" {
		t.Errorf("expected 1 service portal bind call for prebuild pod, got %+v", servicePortalClient.binds)
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call for prebuild, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}
	if strings.Join(fakeSandboxClient.StartAsyncCalls[0].Config.Command, " ") != "./scripts/build-images.sh" {
		t.Errorf("unexpected prebuild command: %v", fakeSandboxClient.StartAsyncCalls[0].Config.Command)
	}
	if fakeSandboxClient.StartAsyncCalls[0].Config.Cwd != "repo" {
		t.Errorf("prebuild Cwd = %q, want repo", fakeSandboxClient.StartAsyncCalls[0].Config.Cwd)
	}

	// Turn 3: PollAsync returns Running -> prebuild keeps running and tasks stay gated.
	turn3Result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 3 reconcile error: %v", err)
	}
	if turn3Result.RequeueAfter != 5*time.Second {
		t.Errorf("turn 3 RequeueAfter = %v, want 5s", turn3Result.RequeueAfter)
	}
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes after turn 3: %v", err)
	}
	if len(taskSandboxes.Items) != 0 {
		t.Fatalf("expected 0 task sandboxes while prebuild is still polling, got %d", len(taskSandboxes.Items))
	}

	// Turn 4: Prebuild exits 0 -> writes completion marker, cleans up prebuild sandbox, unblocks both dependent tasks!
	prebuildPollState = sandboxclient.AsyncTaskCompleted
	prebuildExitCode = 0
	now = now.Add(30 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 reconcile error: %v", err)
	}

	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after turn 4: %v", err)
	}
	if updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected prebuild Completed, got %+v", updatedRun.Status.Prebuilds[0])
	}
	if updatedRun.Status.Prebuilds[0].FinishedAt == nil {
		t.Errorf("expected prebuild FinishedAt to be set")
	}
	if updatedRun.Status.Prebuilds[0].ExecutionID != "" {
		t.Errorf("expected prebuild ExecutionID to be cleared, got %q", updatedRun.Status.Prebuilds[0].ExecutionID)
	}

	// Verify prebuild sandbox was cleaned up.
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes after turn 4: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Errorf("expected prebuild sandbox to be deleted after completion, got %d", len(prebuildSandboxes.Items))
	}

	// Verify completion marker was written to artifact store.
	markerTarget := artifacts.PrebuildMarkerTarget(sink, "commit-abc123", "kind-images")
	markerBytes, err := sink.Load(t.Context(), markerTarget)
	if err != nil {
		t.Fatalf("expected completion marker at %s, got err: %v", markerTarget, err)
	}
	var marker artifacts.PrebuildCompletionMarker
	if err := json.Unmarshal(markerBytes, &marker); err != nil {
		t.Fatalf("unmarshal marker: %v", err)
	}
	if marker.Commit != "commit-abc123" || marker.PrebuildName != "kind-images" || marker.CompletedAt.IsZero() {
		t.Errorf("unexpected completion marker contents: %+v", marker)
	}

	// Verify BOTH dependent tasks were unblocked and started!
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes after turn 4: %v", err)
	}
	if len(taskSandboxes.Items) != 2 {
		t.Fatalf("expected 2 task sandboxes after prebuild completed, got %d", len(taskSandboxes.Items))
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 1 {
		t.Errorf("expected prebuild StartAsync to be called exactly once, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}

	// Verify a subsequent Run for the same commit hits the marker written by Run 1 without creating a prebuild sandbox.
	secondRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-second", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-abc123"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	if err := kubeClient.Create(t.Context(), secondRun); err != nil {
		t.Fatalf("create secondRun: %v", err)
	}
	reconciler.SetCachedManifest(secondRun.Namespace, secondRun.Name, manifest)
	secondReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: secondRun.Namespace, Name: secondRun.Name}}
	if _, err := reconciler.Reconcile(t.Context(), secondReq); err != nil {
		t.Fatalf("secondRun reconcile error: %v", err)
	}

	var updatedSecondRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), secondReq.NamespacedName, &updatedSecondRun); err != nil {
		t.Fatalf("get secondRun: %v", err)
	}
	if len(updatedSecondRun.Status.Prebuilds) != 1 || updatedSecondRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected secondRun prebuild Completed via cache hit, got %+v", updatedSecondRun.Status.Prebuilds)
	}
	var secondRunPrebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &secondRunPrebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: secondRun.Name,
		discovery.LabelRole:    discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list secondRun prebuild sandboxes: %v", err)
	}
	if len(secondRunPrebuildSandboxes.Items) != 0 {
		t.Errorf("expected 0 prebuild sandboxes for secondRun on cache hit, got %d", len(secondRunPrebuildSandboxes.Items))
	}
}

func TestPrebuild_CacheHitSkipsSandboxAndUnblocksTasksImmediately(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 13, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"kind-images": {
				Image:   "builder:v1",
				Command: []string{"./scripts/build-images.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "a"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "b"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	// Pre-populate cache marker in artifact store for this commit & prebuild.
	sink := artifacts.NewInMemorySink()
	markerData, err := json.Marshal(artifacts.PrebuildCompletionMarker{
		Commit:       "commit-cached-999",
		PrebuildName: "kind-images",
		CompletedAt:  now.Add(-10 * time.Minute),
	})
	if err != nil {
		t.Fatalf("marshal marker: %v", err)
	}
	if _, err := sink.StorePrebuildMarker(t.Context(), "commit-cached-999", "kind-images", markerData); err != nil {
		t.Fatalf("StorePrebuildMarker: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-cache-hit", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-cached-999"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeSandboxClient := &sandboxclient.FakeClient{}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Single reconcile: cache hit marks prebuild Completed with zero prebuild sandboxes and starts both tasks immediately!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Fatalf("expected 0 prebuild sandboxes on cache hit, got %d", len(prebuildSandboxes.Items))
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected prebuild Completed on cache hit, got %+v", updatedRun.Status.Prebuilds)
	}
	if !strings.Contains(updatedRun.Status.Prebuilds[0].Message, "cached") {
		t.Errorf("expected cache hit message, got %q", updatedRun.Status.Prebuilds[0].Message)
	}

	var taskSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes: %v", err)
	}
	if len(taskSandboxes.Items) != 2 {
		t.Fatalf("expected 2 task sandboxes started immediately on cache hit, got %d", len(taskSandboxes.Items))
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 0 {
		t.Errorf("expected 0 StartAsync calls on cache hit, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}
}

func TestPrebuild_FailureFailsDependentTasksWhileIndependentTasksRun(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 14, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images": {
				Image:   "builder:v1",
				Command: []string{"./scripts/build-images.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-dep-1",
				Spec:      "eval.py@dep1",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "dep1"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-dep-2",
				Spec:      "eval.py@dep2",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "dep2"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "task-independent",
				Spec:      "eval.py@indep",
				Image:     "task-image:v1",
				Command:   []string{"run-task", "indep"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-fail-mixed", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-fail-1"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	prebuildExecutionIdentifier := prebuildExecutionID(run.Name, "images")
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if executionID == prebuildExecutionIdentifier {
				return &sandboxclient.AsyncTaskStatus{
					State:    sandboxclient.AsyncTaskCompleted,
					ExitCode: 2,
					Stderr:   "docker build failed: missing Dockerfile",
				}, nil
			}
			return &sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 0,
			}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("unexpected file %q", path)
		},
	}

	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: prebuild sandbox AND independent task sandbox are created; dependent tasks stay Pending.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}

	var taskSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &taskSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list task sandboxes: %v", err)
	}
	if len(taskSandboxes.Items) != 1 || taskSandboxes.Items[0].Annotations[discovery.AnnotationTaskID] != "task-independent" {
		t.Fatalf("expected only task-independent sandbox on turn 1, got %+v", taskSandboxes.Items)
	}

	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "images")
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxName, "prebuild-fail-uid", "node-1", "10.244.0.30")
	createReadySandboxPodWithNode(t, kubeClient, taskSandboxes.Items[0].Name, "indep-task-uid", "node-1", "10.244.0.31")

	// Turn 2: StartAsync called for prebuild and task-independent.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	// Turn 3: prebuild fails (exit 2), dependent tasks fail immediately, independent task completes.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	// Turn 4: Run reaches terminal phase cleanly.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}

	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected Run Completed (with 1 completed independent task and 2 failed dependent tasks), got %s (%s)", finalRun.Status.Phase, finalRun.Status.Message)
	}
	if len(finalRun.Status.Prebuilds) != 1 || finalRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
		t.Fatalf("expected prebuild Failed, got %+v", finalRun.Status.Prebuilds)
	}
	if !strings.Contains(finalRun.Status.Prebuilds[0].Message, "exited with code 2") || !strings.Contains(finalRun.Status.Prebuilds[0].Message, "missing Dockerfile") {
		t.Errorf("unexpected prebuild failure message: %q", finalRun.Status.Prebuilds[0].Message)
	}

	tasksByID := make(map[string]v1alpha1.TaskStatus, len(finalRun.Status.Tasks))
	for _, task := range finalRun.Status.Tasks {
		tasksByID[task.ID] = task
	}
	for _, dependentTaskID := range []string{"task-dep-1", "task-dep-2"} {
		dependentTask := tasksByID[dependentTaskID]
		if dependentTask.Phase != v1alpha1.TaskPhaseFailed {
			t.Errorf("dependent task %q phase = %s, want Failed", dependentTaskID, dependentTask.Phase)
		}
		if !strings.Contains(dependentTask.Message, `prebuild "images" failed`) {
			t.Errorf("dependent task %q message = %q, expected reference to failed prebuild", dependentTaskID, dependentTask.Message)
		}
	}
	if tasksByID["task-independent"].Phase != v1alpha1.TaskPhaseCompleted {
		t.Errorf("independent task phase = %s, want Completed", tasksByID["task-independent"].Phase)
	}

	// Verify no completion marker was written for the failed prebuild.
	markerTarget := artifacts.PrebuildMarkerTarget(sink, "commit-fail-1", "images")
	if _, err := sink.Load(t.Context(), markerTarget); !artifacts.IsNotFound(err) {
		t.Errorf("expected no completion marker for failed prebuild, got err=%v", err)
	}

	// Verify prebuild sandbox was cleaned up.
	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Errorf("expected failed prebuild sandbox to be deleted, got %d", len(prebuildSandboxes.Items))
	}
}

func TestPrebuild_AllDependentTasksFailRunCleanly(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 28, 15, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"images": {
				Image:          "builder:v1",
				Command:        []string{"./build.sh"},
				TimeoutSeconds: 60,
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-only",
				Spec:      "eval.py@only",
				Image:     "task-image:v1",
				Command:   []string{"run-task"},
				Prebuild:  "images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-prebuild-timeout", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-timeout"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: launch prebuild sandbox.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "images")
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxName, "prebuild-timeout-uid", "node-1", "10.244.0.40")

	// Turn 2: StartAsync.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	// Advance clock past prebuild TimeoutSeconds (60s).
	now = now.Add(65 * time.Second)

	// Turn 3: prebuild times out, cleans up sandbox, fails dependent task.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	// Turn 4: Run transitions cleanly to Failed.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("expected Run Failed, got %s (%s)", finalRun.Status.Phase, finalRun.Status.Message)
	}
	if finalRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
		t.Errorf("expected prebuild Failed, got %+v", finalRun.Status.Prebuilds[0])
	}
	if finalRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseFailed {
		t.Errorf("expected task-only Failed, got %+v", finalRun.Status.Tasks[0])
	}
	if !strings.Contains(finalRun.Status.Tasks[0].Message, `prebuild "images" failed`) {
		t.Errorf("expected task message to reference prebuild failure, got %q", finalRun.Status.Tasks[0].Message)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Errorf("expected timed-out prebuild sandbox to be deleted, got %d", len(prebuildSandboxes.Items))
	}
}

func TestBuildPrebuildSandbox_RegistryServicePortal(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-prebuild-registry",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/kube-agents.git",
				Commit: "abcdef123456",
			},
		},
	}
	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/build-images.sh"},
		Resources: []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeKindCluster},
		},
	}

	t.Run("injects EVAL_IMAGE_REGISTRY when RegistryServicePortalEnabled is true", func(t *testing.T) {
		reconciler := &RunReconciler{
			Config: ClusterConfig{
				ServicePortal: ServicePortalOptions{
					RegistryServicePortalEnabled: true,
					ServicePortalsNamespace:      "custom-service-portals",
				},
			},
		}

		wantHost := "registry-service-portal.custom-service-portals.svc"
		sandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "kind-images")
		registryHost, buildKitCacheScope := reconciler.resolvePrebuildRegistryAndCache(run, "kind-images", true)
		sandbox := reconciler.buildPrebuildSandbox(run, "kind-images", prebuild, sandboxName, "token-prebuild-registry", registryHost, buildKitCacheScope)

		podSpec := sandbox.Spec.PodTemplate.Spec
		if len(podSpec.Containers) != 2 {
			t.Fatalf("expected 2 containers (agent + dind), got %d", len(podSpec.Containers))
		}
		foundRegistryEnvironmentVariable := false
		for _, environmentVariable := range podSpec.Containers[0].Env {
			if environmentVariable.Name == discovery.EvalImageRegistryEnvironmentVariable && environmentVariable.Value == wantHost {
				foundRegistryEnvironmentVariable = true
			}
		}
		if !foundRegistryEnvironmentVariable {
			t.Errorf("expected %s=%q in prebuild container env, got %+v", discovery.EvalImageRegistryEnvironmentVariable, wantHost, podSpec.Containers[0].Env)
		}
		if len(podSpec.Containers[1].Args) != 0 {
			t.Errorf("expected empty dind sidecar Args, got %v", podSpec.Containers[1].Args)
		}
	})

	t.Run("omits EVAL_IMAGE_REGISTRY when RegistryServicePortalEnabled is false", func(t *testing.T) {
		reconciler := &RunReconciler{
			Config: ClusterConfig{
				ServicePortal: ServicePortalOptions{
					RegistryServicePortalEnabled: false,
				},
			},
		}

		sandboxName := discovery.PrebuildSandboxNameForRun(run.Name, "kind-images")
		registryHost, buildKitCacheScope := reconciler.resolvePrebuildRegistryAndCache(run, "kind-images", true)
		sandbox := reconciler.buildPrebuildSandbox(run, "kind-images", prebuild, sandboxName, "token-prebuild-no-registry", registryHost, buildKitCacheScope)

		for _, environmentVariable := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
			if environmentVariable.Name == discovery.EvalImageRegistryEnvironmentVariable {
				t.Errorf("expected %s to be absent when RegistryServicePortalEnabled is false, got %+v", discovery.EvalImageRegistryEnvironmentVariable, environmentVariable)
			}
		}
	})
}

func TestPrebuild_BuildKitCacheReconcilesKindBootstrapAndScoping(t *testing.T) {
	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/build-images.sh"},
		Resources: []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeKindCluster},
		},
	}
	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"kind-images": prebuild},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "kind-smoke",
				Command:   []string{"echo", "ok"},
				Image:     "task-image:v1",
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	scheme := setupScheme(t)
	baselineRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-kube-agents-abc1234",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_kube-agents",
				consumer.LabelBranch:     "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abc1234567890"},
			Model: "gemini-2.5-flash",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baselineRun).WithStatusSubresource(baselineRun).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		ArtifactSink:     artifacts.NewInMemorySink(),
		Config: ClusterConfig{
			ServicePortal: ServicePortalOptions{RegistryServicePortalEnabled: true},
		},
	}
	reconciler.SetCachedManifest(baselineRun.Namespace, baselineRun.Name, manifest)

	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: baselineRun.Namespace, Name: baselineRun.Name},
	}); err != nil {
		t.Fatalf("Reconcile failed: %v", err)
	}

	var bootstrapConfigMap corev1.ConfigMap
	if err := kubeClient.Get(t.Context(), types.NamespacedName{
		Namespace: "eval-runner-sandbox",
		Name:      kindbootstrap.ConfigMapName,
	}, &bootstrapConfigMap); err != nil {
		t.Fatalf("expected %s ConfigMap to be reconciled: %v", kindbootstrap.ConfigMapName, err)
	}
	if bootstrapConfigMap.Data[kindbootstrap.DockerDaemonConfigKey] != kindbootstrap.DockerDaemonConfigJSON() {
		t.Errorf("expected %s in %s ConfigMap", kindbootstrap.DockerDaemonConfigKey, kindbootstrap.ConfigMapName)
	}

	var createdSandbox sandboxv1beta1.Sandbox
	sandboxName := discovery.PrebuildSandboxNameForRun(baselineRun.Name, "kind-images")
	if err := kubeClient.Get(t.Context(), types.NamespacedName{
		Namespace: "eval-runner-sandbox",
		Name:      sandboxName,
	}, &createdSandbox); err != nil {
		t.Fatalf("expected prebuild sandbox %s: %v", sandboxName, err)
	}

	forkPRRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-99-def5678",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelPR:         "99",
				consumer.LabelTargetRepo: "gke-labs_kube-agents",
				consumer.LabelRepo:       "contributor_kube-agents",
			},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/contributor/kube-agents.git", Commit: "def5678901234"}},
	}
	forkRegistryHost, forkCacheScope := reconciler.resolvePrebuildRegistryAndCache(forkPRRun, "kind-images", true)
	forkSandbox := reconciler.buildPrebuildSandbox(forkPRRun, "kind-images", prebuild, "sb-fork", "tok-1", forkRegistryHost, forkCacheScope)

	envLookup := func(sandbox *sandboxv1beta1.Sandbox, name string) string {
		for _, envVar := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
			if envVar.Name == name {
				return envVar.Value
			}
		}
		return ""
	}
	wantRepo := "registry-service-portal.eval-runner-service-portals.svc/buildkit-cache/gke-labs_kube-agents/kind-images"
	if got := envLookup(&createdSandbox, buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable); got != wantRepo {
		t.Errorf("baseline EVAL_BUILDKIT_CACHE_REPO = %q, want %q", got, wantRepo)
	}
	if got := envLookup(&createdSandbox, buildkitcache.EvalBuildKitCacheModeEnvironmentVariable); got != string(buildkitcache.ModeReadWrite) {
		t.Errorf("baseline EVAL_BUILDKIT_CACHE_MODE = %q, want read-write", got)
	}
	if got := envLookup(forkSandbox, buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable); got != wantRepo {
		t.Errorf("fork PR EVAL_BUILDKIT_CACHE_REPO = %q, want %q", got, wantRepo)
	}
	if got := envLookup(forkSandbox, buildkitcache.EvalBuildKitCacheModeEnvironmentVariable); got != string(buildkitcache.ModeReadOnly) {
		t.Errorf("fork PR EVAL_BUILDKIT_CACHE_MODE = %q, want read-only", got)
	}
}

func environmentVariableValue(container corev1.Container, name string) (string, bool) {
	for _, environmentVariable := range container.Env {
		if environmentVariable.Name == name {
			return environmentVariable.Value, true
		}
	}
	return "", false
}

func formatGitLsTreeOutput(entries []gitTreeEntry) string {
	var builder strings.Builder
	for _, entry := range entries {
		builder.WriteString(entry.Mode)
		builder.WriteByte(' ')
		builder.WriteString(entry.Type)
		builder.WriteByte(' ')
		builder.WriteString(entry.Object)
		builder.WriteByte('\t')
		builder.WriteString(entry.Path)
		builder.WriteByte(0)
	}
	return builder.String()
}

func TestParseGitTreeEntries(t *testing.T) {
	t.Run("parses blobs, executables, symlinks, submodules, and spaced paths", func(t *testing.T) {
		raw := formatGitLsTreeOutput([]gitTreeEntry{
			{Mode: "100644", Type: "blob", Object: "1111111111111111111111111111111111111111", Path: "Dockerfile"},
			{Mode: "100755", Type: "blob", Object: "2222222222222222222222222222222222222222", Path: "hack/build images.sh"},
			{Mode: "120000", Type: "blob", Object: "3333333333333333333333333333333333333333", Path: "pkg/link"},
			{Mode: "160000", Type: "commit", Object: "4444444444444444444444444444444444444444", Path: "vendor/submod"},
		})
		entries, err := parseGitTreeEntries([]byte(raw))
		if err != nil {
			t.Fatalf("parseGitTreeEntries failed: %v", err)
		}
		if len(entries) != 4 {
			t.Fatalf("expected 4 entries, got %d: %+v", len(entries), entries)
		}
		if entries[1].Mode != "100755" || entries[1].Path != "hack/build images.sh" {
			t.Errorf("unexpected executable entry: %+v", entries[1])
		}
		if entries[3].Type != "commit" || entries[3].Path != "vendor/submod" {
			t.Errorf("unexpected submodule entry: %+v", entries[3])
		}
	})

	t.Run("empty input returns nil", func(t *testing.T) {
		entries, err := parseGitTreeEntries(nil)
		if err != nil || len(entries) != 0 {
			t.Fatalf("parseGitTreeEntries(nil) = (%+v, %v), want (nil, nil)", entries, err)
		}
	})

	t.Run("rejects malformed records", func(t *testing.T) {
		for _, bad := range []string{
			"100644 blob 1111 missing-tab\x00",
			"100644 blob\tDockerfile\x00",
			"100644 blob 1111\t\x00",
		} {
			if _, err := parseGitTreeEntries([]byte(bad)); err == nil {
				t.Errorf("expected error for malformed record %q, got nil", bad)
			}
		}
	})
}

func TestComputePrebuildCacheKey(t *testing.T) {
	basePrebuild := v1alpha1.ManifestPrebuild{
		Image:          "builder:v1",
		Command:        []string{"bash", "hack/prebuild.sh"},
		TimeoutSeconds: 900,
		Paths:          []string{"Dockerfile", "pkg/**", "hack/prebuild.sh"},
		Resources: []v1alpha1.ManifestResource{
			{
				Type: v1alpha1.ResourceTypeSandbox,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
			{
				Type: v1alpha1.ResourceTypeKindCluster,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("8Gi"),
				},
			},
		},
	}

	baseEntries := []gitTreeEntry{
		{Mode: "100644", Type: "blob", Object: "aaaa1111", Path: "Dockerfile"},
		{Mode: "100755", Type: "blob", Object: "bbbb2222", Path: "hack/prebuild.sh"},
		{Mode: "100644", Type: "blob", Object: "cccc3333", Path: "pkg/server/main.go"},
		{Mode: "100644", Type: "blob", Object: "dddd4444", Path: ".evals/format_results.py"},
		{Mode: "100644", Type: "blob", Object: "eeee5555", Path: "bench/tasks/t1.yaml"},
		{Mode: "100644", Type: "blob", Object: "ffff6666", Path: "README.md"},
	}

	const baseRepoURL = "https://github.com/example/repo.git"
	baseKey, err := computePrebuildCacheKey(baseRepoURL, "kind-images", basePrebuild, baseEntries)
	if err != nil {
		t.Fatalf("computePrebuildCacheKey failed: %v", err)
	}
	if len(baseKey) != 64 || strings.Contains(baseKey, ":") {
		t.Fatalf("expected 64-char hex OCI-tag-safe cache key, got %q", baseKey)
	}

	t.Run("empty paths or zero matched files returns empty string", func(t *testing.T) {
		noPaths := basePrebuild
		noPaths.Paths = nil
		if key, err := computePrebuildCacheKey(baseRepoURL, "kind-images", noPaths, baseEntries); err != nil || key != "" {
			t.Fatalf("expected empty key for empty paths, got (%q, %v)", key, err)
		}

		unmatchedPaths := basePrebuild
		unmatchedPaths.Paths = []string{"nonexistent/**"}
		if key, err := computePrebuildCacheKey(baseRepoURL, "kind-images", unmatchedPaths, baseEntries); err != nil || key != "" {
			t.Fatalf("expected empty key when paths match zero files, got (%q, %v)", key, err)
		}
	})

	t.Run("normalizes repo URL formatting and isolates different repositories", func(t *testing.T) {
		for _, equivalentURL := range []string{
			"https://github.com/example/repo",
			"https://github.com/example/repo/",
			"  https://github.com/example/repo.git/  ",
		} {
			key, err := computePrebuildCacheKey(equivalentURL, "kind-images", basePrebuild, baseEntries)
			if err != nil {
				t.Fatalf("computePrebuildCacheKey(%q) failed: %v", equivalentURL, err)
			}
			if key != baseKey {
				t.Errorf("expected equivalent repo URL %q to produce same key: got %q, want %q", equivalentURL, key, baseKey)
			}
		}

		otherRepoKey, err := computePrebuildCacheKey("https://github.com/example/other-repo.git", "kind-images", basePrebuild, baseEntries)
		if err != nil {
			t.Fatalf("computePrebuildCacheKey(other-repo) failed: %v", err)
		}
		if otherRepoKey == baseKey {
			t.Errorf("expected distinct cache key for different repository URL, still got %q", otherRepoKey)
		}
	})

	t.Run("unchanged when unrelated files change", func(t *testing.T) {
		modifiedEntries := append([]gitTreeEntry(nil), baseEntries...)
		modifiedEntries[3].Object = "99999999" // .evals/format_results.py
		modifiedEntries[4].Object = "88888888" // bench/tasks/t1.yaml
		modifiedEntries[5].Object = "77777777" // README.md
		modifiedEntries = append(modifiedEntries, gitTreeEntry{
			Mode: "100644", Type: "blob", Object: "66666666", Path: "docs/new-doc.md",
		})
		key, err := computePrebuildCacheKey(baseRepoURL, "kind-images", basePrebuild, modifiedEntries)
		if err != nil {
			t.Fatalf("computePrebuildCacheKey failed: %v", err)
		}
		if key != baseKey {
			t.Errorf("expected identical cache key when only non-matching files changed: got %q, want %q", key, baseKey)
		}
	})

	t.Run("unchanged when paths/resources reordered, timeoutSeconds changed, or equivalent quantities used", func(t *testing.T) {
		reordered := basePrebuild
		reordered.TimeoutSeconds = 1800
		reordered.Paths = []string{"./pkg/**", "hack/prebuild.sh", "Dockerfile"}
		reordered.Resources = []v1alpha1.ManifestResource{
			{
				Type: v1alpha1.ResourceTypeKindCluster,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4000m"),
					corev1.ResourceMemory: resource.MustParse("8192Mi"),
				},
			},
			{
				Type: v1alpha1.ResourceTypeSandbox,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2000m"),
					corev1.ResourceMemory: resource.MustParse("4096Mi"),
				},
			},
		}
		key, err := computePrebuildCacheKey(baseRepoURL, "kind-images", reordered, baseEntries)
		if err != nil {
			t.Fatalf("computePrebuildCacheKey failed: %v", err)
		}
		if key != baseKey {
			t.Errorf("expected identical cache key for normalized equivalent spec: got %q, want %q", key, baseKey)
		}
	})

	t.Run("changes when any matching file content, mode, path, or existence changes", func(t *testing.T) {
		mutations := map[string][]gitTreeEntry{
			"blob content changed": func() []gitTreeEntry {
				copyEntries := append([]gitTreeEntry(nil), baseEntries...)
				copyEntries[2].Object = "cccc9999"
				return copyEntries
			}(),
			"executable bit changed": func() []gitTreeEntry {
				copyEntries := append([]gitTreeEntry(nil), baseEntries...)
				copyEntries[1].Mode = "100644"
				return copyEntries
			}(),
			"matching file added": append(append([]gitTreeEntry(nil), baseEntries...), gitTreeEntry{
				Mode: "100644", Type: "blob", Object: "12345678", Path: "pkg/server/helper.go",
			}),
			"matching file removed": baseEntries[1:],
			"matching file renamed": func() []gitTreeEntry {
				copyEntries := append([]gitTreeEntry(nil), baseEntries...)
				copyEntries[2].Path = "pkg/server/server.go"
				return copyEntries
			}(),
		}
		for name, entries := range mutations {
			t.Run(name, func(t *testing.T) {
				key, err := computePrebuildCacheKey(baseRepoURL, "kind-images", basePrebuild, entries)
				if err != nil {
					t.Fatalf("computePrebuildCacheKey failed: %v", err)
				}
				if key == baseKey {
					t.Errorf("expected cache key to change on %s, still got %q", name, key)
				}
			})
		}
	})

	t.Run("changes when prebuild name, image, command, or resources change", func(t *testing.T) {
		changedImage := basePrebuild
		changedImage.Image = "builder:v2"

		changedCommand := basePrebuild
		changedCommand.Command = []string{"bash", "hack/prebuild.sh", "--fast"}

		changedResources := basePrebuild
		changedResources.Resources = []v1alpha1.ManifestResource{
			{
				Type: v1alpha1.ResourceTypeSandbox,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("4"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
			basePrebuild.Resources[1],
		}

		cases := []struct {
			label        string
			prebuildName string
			prebuild     v1alpha1.ManifestPrebuild
		}{
			{label: "name", prebuildName: "other-images", prebuild: basePrebuild},
			{label: "image", prebuildName: "kind-images", prebuild: changedImage},
			{label: "command", prebuildName: "kind-images", prebuild: changedCommand},
			{label: "resources", prebuildName: "kind-images", prebuild: changedResources},
		}
		for _, testCase := range cases {
			t.Run(testCase.label, func(t *testing.T) {
				key, err := computePrebuildCacheKey(baseRepoURL, testCase.prebuildName, testCase.prebuild, baseEntries)
				if err != nil {
					t.Fatalf("computePrebuildCacheKey failed: %v", err)
				}
				if key == baseKey {
					t.Errorf("expected cache key to change when %s changes, still got %q", testCase.label, key)
				}
			})
		}
	})
}

func runDiscoveryToRunningForTest(
	t *testing.T,
	kubeClient client.Client,
	reconciler *RunReconciler,
	run *v1alpha1.Run,
) v1alpha1.Run {
	t.Helper()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Pending -> Discovering (creates discovery sandbox).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile Pending->Discovering: %v", err)
	}
	discoverySandboxName := discovery.SandboxNameForRun(run.Name)
	createReadySandboxPodWithNode(t, kubeClient, discoverySandboxName, "pod-discovery-"+run.Name, "node-1", "10.0.0.10")

	// Discovering -> Running (clones, runs ./.evals/list, reads git ls-tree, persists status.Prebuilds).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile Discovering->Running: %v", err)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run after discovery: %v", err)
	}
	if updated.Status.Phase != v1alpha1.RunPhaseRunning {
		t.Fatalf("expected Run phase Running after discovery, got %q (message=%q)", updated.Status.Phase, updated.Status.Message)
	}
	return updated
}

func TestPrebuild_ContentAddressedCacheHitAcrossDifferentCommits(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

	manifest := v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"kind-images": {
				Image:   "builder:v1",
				Command: []string{"bash", "hack/prebuild.sh"},
				Paths:   []string{"Dockerfile", "pkg/**", "hack/prebuild.sh"},
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
				},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "suite/dependent",
				Spec:      "suite.py@dependent",
				Image:     "runner:v1",
				Command:   []string{"./run-dependent.sh"},
				Prebuild:  "kind-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "suite/independent",
				Spec:      "suite.py@independent",
				Image:     "runner:v1",
				Command:   []string{"./run-independent.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	commitATree := []gitTreeEntry{
		{Mode: "100644", Type: "blob", Object: "aaaa1111", Path: "Dockerfile"},
		{Mode: "100755", Type: "blob", Object: "bbbb2222", Path: "hack/prebuild.sh"},
		{Mode: "100644", Type: "blob", Object: "cccc3333", Path: "pkg/controller/app.go"},
		{Mode: "100644", Type: "blob", Object: "dddd1111", Path: ".evals/format_results.py"},
		{Mode: "100644", Type: "blob", Object: "eeee1111", Path: "bench/tasks/t1.yaml"},
	}
	commitBTree := []gitTreeEntry{
		{Mode: "100644", Type: "blob", Object: "aaaa1111", Path: "Dockerfile"},
		{Mode: "100755", Type: "blob", Object: "bbbb2222", Path: "hack/prebuild.sh"},
		{Mode: "100644", Type: "blob", Object: "cccc3333", Path: "pkg/controller/app.go"},
		// Only unrelated files changed in commit B:
		{Mode: "100644", Type: "blob", Object: "dddd9999", Path: ".evals/format_results.py"},
		{Mode: "100644", Type: "blob", Object: "eeee9999", Path: "bench/tasks/t1.yaml"},
		{Mode: "100644", Type: "blob", Object: "ffff9999", Path: "README.md"},
	}

	expectedCacheKey, err := computePrebuildCacheKey("https://github.com/example/repo.git", "kind-images", manifest.Prebuilds["kind-images"], commitATree)
	if err != nil {
		t.Fatalf("computePrebuildCacheKey: %v", err)
	}

	sink := artifacts.NewInMemorySink()

	// --- Run 1 on commit-a: cache miss, runs prebuild, writes content-addressed marker ---
	runA := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-content-a",
			Namespace: "eval-runner",
			UID:       types.UID("uid-content-a"),
		},
		Spec: v1alpha1.RunSpec{
			Model: "gemini-2.5-pro",
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/repo.git",
				Commit: "commit-a-1111111",
			},
		},
	}
	fakeClientA := sandboxclient.NewFakeClient()
	fakeClientA.ManifestBytes = manifestBytes
	fakeClientA.LsTreeStdout = formatGitLsTreeOutput(commitATree)

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runA).WithStatusSubresource(runA).Build()
	reconcilerA := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		ControllerNamespace: "eval-runner",
		SandboxNamespace:    "eval-runner-sandbox",
		ClientFactory:       fakeClientA,
		SandboxClient:       fakeClientA,
		ArtifactSink:        sink,
		Now:                 func() time.Time { return now },
		Config:              ClusterConfig{MaxParallelTasks: 4},
	}

	discoveredRunA := runDiscoveryToRunningForTest(t, kubeClient, reconcilerA, runA)
	if len(discoveredRunA.Status.Prebuilds) != 1 {
		t.Fatalf("expected 1 prebuild after discovery, got %+v", discoveredRunA.Status.Prebuilds)
	}
	if discoveredRunA.Status.Prebuilds[0].CacheKey != expectedCacheKey {
		t.Fatalf("runA CacheKey = %q, want %q", discoveredRunA.Status.Prebuilds[0].CacheKey, expectedCacheKey)
	}

	reqA := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: runA.Namespace, Name: runA.Name}}
	// Turn 1 (Running): launches prebuild sandbox and independent task sandbox (dependent gated).
	if _, err := reconcilerA.Reconcile(t.Context(), reqA); err != nil {
		t.Fatalf("runA turn 1: %v", err)
	}

	prebuildSandboxNameA := discovery.PrebuildSandboxNameForRun(runA.Name, "kind-images")
	var prebuildSandboxA sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: prebuildSandboxNameA}, &prebuildSandboxA); err != nil {
		t.Fatalf("expected prebuild sandbox created for runA: %v", err)
	}
	gotPrebuildKey, foundPrebuildKey := environmentVariableValue(prebuildSandboxA.Spec.PodTemplate.Spec.Containers[0], discovery.EvalPrebuildKeyEnvironmentVariable)
	if !foundPrebuildKey || gotPrebuildKey != expectedCacheKey {
		t.Errorf("prebuild sandbox %s = (%q, %v), want (%q, true)", discovery.EvalPrebuildKeyEnvironmentVariable, gotPrebuildKey, foundPrebuildKey, expectedCacheKey)
	}

	independentSandboxNameA := discovery.TaskSandboxNameForRun(runA.Name, "suite/independent")
	var independentSandboxA sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: independentSandboxNameA}, &independentSandboxA); err != nil {
		t.Fatalf("expected independent task sandbox created for runA: %v", err)
	}
	if gotKey, found := environmentVariableValue(independentSandboxA.Spec.PodTemplate.Spec.Containers[0], discovery.EvalPrebuildKeyEnvironmentVariable); found {
		t.Errorf("independent task sandbox should omit %s, got %q", discovery.EvalPrebuildKeyEnvironmentVariable, gotKey)
	}

	// Complete prebuild for Run A.
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxNameA, "pod-prebuild-a", "node-1", "10.0.1.1")
	if _, err := reconcilerA.Reconcile(t.Context(), reqA); err != nil {
		t.Fatalf("runA turn 2 (start prebuild async): %v", err)
	}
	var runningRunA v1alpha1.Run
	if err := kubeClient.Get(t.Context(), reqA.NamespacedName, &runningRunA); err != nil {
		t.Fatalf("get runA: %v", err)
	}
	fakeClientA.SetAsyncTaskStatus(runningRunA.Status.Prebuilds[0].ExecutionID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	if _, err := reconcilerA.Reconcile(t.Context(), reqA); err != nil {
		t.Fatalf("runA turn 3 (complete prebuild and launch dependent task): %v", err)
	}

	// Verify marker stored under expectedCacheKey (not commit-a).
	markerTarget := artifacts.PrebuildMarkerTarget(sink, expectedCacheKey, "kind-images")
	markerBytes, err := sink.Load(t.Context(), markerTarget)
	if err != nil {
		t.Fatalf("expected content-addressed prebuild marker at %s: %v", markerTarget, err)
	}
	var storedMarker artifacts.PrebuildCompletionMarker
	if err := json.Unmarshal(markerBytes, &storedMarker); err != nil {
		t.Fatalf("unmarshal stored marker: %v", err)
	}
	if storedMarker.Commit != runA.Spec.Repo.Commit || storedMarker.CacheKey != expectedCacheKey || storedMarker.PrebuildName != "kind-images" {
		t.Errorf("stored marker = %+v, want Commit=%q CacheKey=%q PrebuildName=kind-images", storedMarker, runA.Spec.Repo.Commit, expectedCacheKey)
	}
	if _, err := sink.Load(t.Context(), artifacts.PrebuildMarkerTarget(sink, runA.Spec.Repo.Commit, "kind-images")); !artifacts.IsNotFound(err) {
		t.Errorf("expected no marker under raw commit %s, got err=%v", runA.Spec.Repo.Commit, err)
	}

	// Verify dependent task sandbox receives EVAL_PREBUILD_KEY=<expectedCacheKey>.
	dependentSandboxNameA := discovery.TaskSandboxNameForRun(runA.Name, "suite/dependent")
	var dependentSandboxA sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: dependentSandboxNameA}, &dependentSandboxA); err != nil {
		t.Fatalf("expected dependent task sandbox created for runA: %v", err)
	}
	gotTaskKey, foundTaskKey := environmentVariableValue(dependentSandboxA.Spec.PodTemplate.Spec.Containers[0], discovery.EvalPrebuildKeyEnvironmentVariable)
	if !foundTaskKey || gotTaskKey != expectedCacheKey {
		t.Errorf("dependent task sandbox %s = (%q, %v), want (%q, true)", discovery.EvalPrebuildKeyEnvironmentVariable, gotTaskKey, foundTaskKey, expectedCacheKey)
	}

	// --- Run 2 on commit-b (different commit, identical prebuild.paths files): 0s cache hit! ---
	runB := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-content-b",
			Namespace: "eval-runner",
			UID:       types.UID("uid-content-b"),
		},
		Spec: v1alpha1.RunSpec{
			Model: "gemini-2.5-pro",
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/repo.git",
				Commit: "commit-b-2222222",
			},
		},
	}
	if err := kubeClient.Create(t.Context(), runB); err != nil {
		t.Fatalf("create runB: %v", err)
	}
	fakeClientB := sandboxclient.NewFakeClient()
	fakeClientB.ManifestBytes = manifestBytes
	fakeClientB.LsTreeStdout = formatGitLsTreeOutput(commitBTree)

	reconcilerB := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		ControllerNamespace: "eval-runner",
		SandboxNamespace:    "eval-runner-sandbox",
		ClientFactory:       fakeClientB,
		SandboxClient:       fakeClientB,
		ArtifactSink:        sink,
		Now:                 func() time.Time { return now.Add(time.Minute) },
		Config:              ClusterConfig{MaxParallelTasks: 4},
	}

	discoveredRunB := runDiscoveryToRunningForTest(t, kubeClient, reconcilerB, runB)
	if len(discoveredRunB.Status.Prebuilds) != 1 || discoveredRunB.Status.Prebuilds[0].CacheKey != expectedCacheKey {
		t.Fatalf("runB CacheKey = %+v, want %q", discoveredRunB.Status.Prebuilds, expectedCacheKey)
	}

	reqB := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: runB.Namespace, Name: runB.Name}}
	if _, err := reconcilerB.Reconcile(t.Context(), reqB); err != nil {
		t.Fatalf("runB Running reconcile: %v", err)
	}

	var updatedRunB v1alpha1.Run
	if err := kubeClient.Get(t.Context(), reqB.NamespacedName, &updatedRunB); err != nil {
		t.Fatalf("get runB: %v", err)
	}
	if len(updatedRunB.Status.Prebuilds) != 1 || updatedRunB.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected runB prebuild Completed via cache hit, got %+v", updatedRunB.Status.Prebuilds)
	}
	if !strings.Contains(updatedRunB.Status.Prebuilds[0].Message, "cached") {
		t.Errorf("expected cached message on runB prebuild, got %q", updatedRunB.Status.Prebuilds[0].Message)
	}

	// Verify 0 prebuild sandboxes were launched for runB.
	var prebuildSandboxesB sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxesB, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: runB.Name,
		discovery.LabelRole:    discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list runB prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxesB.Items) != 0 {
		t.Fatalf("expected 0 prebuild sandboxes for runB on content-addressed cache hit, got %d", len(prebuildSandboxesB.Items))
	}

	// Dependent task on runB launches immediately with EVAL_PREBUILD_KEY=<expectedCacheKey>.
	dependentSandboxNameB := discovery.TaskSandboxNameForRun(runB.Name, "suite/dependent")
	var dependentSandboxB sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: dependentSandboxNameB}, &dependentSandboxB); err != nil {
		t.Fatalf("expected dependent task sandbox launched immediately on runB cache hit: %v", err)
	}
	gotTaskKeyB, foundTaskKeyB := environmentVariableValue(dependentSandboxB.Spec.PodTemplate.Spec.Containers[0], discovery.EvalPrebuildKeyEnvironmentVariable)
	if !foundTaskKeyB || gotTaskKeyB != expectedCacheKey {
		t.Errorf("runB dependent task sandbox %s = (%q, %v), want (%q, true)", discovery.EvalPrebuildKeyEnvironmentVariable, gotTaskKeyB, foundTaskKeyB, expectedCacheKey)
	}
}

func TestPopulatePrebuildCacheKeys_Fallbacks(t *testing.T) {
	reconciler := &RunReconciler{}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-fallback", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-abc"},
		},
	}

	t.Run("empty paths falls back to commit SHA without calling git ls-tree", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Prebuilds: map[string]v1alpha1.ManifestPrebuild{
				"legacy": {Image: "builder:v1", Command: []string{"./build.sh"}},
			},
		}
		prebuilds := []v1alpha1.PrebuildStatus{{Name: "legacy", Phase: v1alpha1.PrebuildPhasePending}}
		fakeClient := sandboxclient.NewFakeClient()
		fakeClient.LsTreeErr = fmt.Errorf("git ls-tree must not be called")

		reconciler.populatePrebuildCacheKeys(t.Context(), run, manifest, prebuilds, fakeClient)
		if prebuilds[0].CacheKey != "commit-abc" || fakeClient.CallCount != 0 {
			t.Fatalf("got CacheKey=%q calls=%d, want commit-abc and 0 calls", prebuilds[0].CacheKey, fakeClient.CallCount)
		}
	})

	t.Run("zero matched files or git ls-tree error falls back to commit SHA", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Prebuilds: map[string]v1alpha1.ManifestPrebuild{
				"images": {Image: "builder:v1", Command: []string{"./build.sh"}, Paths: []string{"nonexistent/**"}},
			},
		}

		// Zero matched files:
		zeroClient := sandboxclient.NewFakeClient()
		zeroClient.LsTreeStdout = formatGitLsTreeOutput([]gitTreeEntry{
			{Mode: "100644", Type: "blob", Object: "aaaa1111", Path: "Dockerfile"},
		})
		zeroPrebuilds := []v1alpha1.PrebuildStatus{{Name: "images", Phase: v1alpha1.PrebuildPhasePending}}
		reconciler.populatePrebuildCacheKeys(t.Context(), run, manifest, zeroPrebuilds, zeroClient)
		if zeroPrebuilds[0].CacheKey != "commit-abc" {
			t.Errorf("zero matched files CacheKey = %q, want commit-abc", zeroPrebuilds[0].CacheKey)
		}

		// git ls-tree failure:
		errClient := sandboxclient.NewFakeClient()
		errClient.LsTreeExit = 128
		errClient.LsTreeStderr = "fatal: not a valid object name HEAD"
		errPrebuilds := []v1alpha1.PrebuildStatus{{Name: "images", Phase: v1alpha1.PrebuildPhasePending}}
		reconciler.populatePrebuildCacheKeys(t.Context(), run, manifest, errPrebuilds, errClient)
		if errPrebuilds[0].CacheKey != "commit-abc" {
			t.Errorf("git ls-tree error CacheKey = %q, want commit-abc", errPrebuilds[0].CacheKey)
		}
	})
}

func TestHasPrebuildCompletionMarker_LegacyAndContentKeyCompatibility(t *testing.T) {
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	sink := artifacts.NewInMemorySink()
	reconciler := &RunReconciler{ArtifactSink: sink}

	// Legacy marker without CacheKey field stored under commit SHA.
	legacyBytes, _ := json.Marshal(artifacts.PrebuildCompletionMarker{
		Commit:       "commit-legacy",
		PrebuildName: "legacy-images",
		CompletedAt:  now,
	})
	if _, err := sink.StorePrebuildMarker(t.Context(), "commit-legacy", "legacy-images", legacyBytes); err != nil {
		t.Fatalf("StorePrebuildMarker(legacy): %v", err)
	}

	runLegacy := &v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "commit-legacy"}}}
	hit, err := reconciler.hasPrebuildCompletionMarker(t.Context(), runLegacy, v1alpha1.PrebuildStatus{Name: "legacy-images"})
	if err != nil || !hit {
		t.Fatalf("legacy marker lookup = (%v, %v), want (true, nil)", hit, err)
	}

	// Different commit with empty CacheKey misses legacy commit marker.
	runOtherCommit := &v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "commit-other"}}}
	miss, err := reconciler.hasPrebuildCompletionMarker(t.Context(), runOtherCommit, v1alpha1.PrebuildStatus{Name: "legacy-images"})
	if err != nil || miss {
		t.Fatalf("other commit lookup = (%v, %v), want (false, nil)", miss, err)
	}
}

func TestPrebuild_TaskSetInjectsEvalPrebuildKey(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

	setCacheKey := "1111111111111111111111111111111111111111111111111111111111111111"
	overrideCacheKey := "2222222222222222222222222222222222222222222222222222222222222222"

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"set-images": {
				Image:     "builder:v1",
				Command:   []string{"./build-set.sh"},
				Paths:     []string{"pkg/**"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			"override-images": {
				Image:     "builder:v2",
				Command:   []string{"./build-override.sh"},
				Paths:     []string{"cmd/**"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "warm-suite",
				Image:        "runner:v1",
				Prebuild:     "set-images",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "warm-suite/override-task",
				TaskSet:   "warm-suite",
				Image:     "runner:v1",
				Command:   []string{"./run-override.sh"},
				Prebuild:  "override-images",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-taskset-prebuild-key", Namespace: "eval-runner", UID: types.UID("uid-ts-key")},
		Spec: v1alpha1.RunSpec{
			Model: "gemini-2.5-pro",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-ts"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{
				{Name: "set-images", Phase: v1alpha1.PrebuildPhaseCompleted, CacheKey: setCacheKey},
				{Name: "override-images", Phase: v1alpha1.PrebuildPhaseCompleted, CacheKey: overrideCacheKey},
			},
			Tasks: []v1alpha1.TaskStatus{
				{ID: "warm-suite/override-task", Phase: v1alpha1.TaskPhasePending},
			},
		},
	}

	fakeClient := sandboxclient.NewFakeClient()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		ControllerNamespace: "eval-runner",
		SandboxNamespace:    "eval-runner-sandbox",
		ClientFactory:       fakeClient,
		SandboxClient:       fakeClient,
		ArtifactSink:        artifacts.NewInMemorySink(),
		Now:                 func() time.Time { return now },
		Config:              ClusterConfig{MaxParallelTasks: 2},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	// Turn 1: creates warm taskSet sandbox with EVAL_PREBUILD_KEY=setCacheKey.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	var warmSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &warmSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: run.Name,
		discovery.LabelRole:    discovery.RoleTaskSet,
	}); err != nil {
		t.Fatalf("list warm sandboxes: %v", err)
	}
	if len(warmSandboxes.Items) != 1 {
		t.Fatalf("expected 1 warm taskSet sandbox, got %d", len(warmSandboxes.Items))
	}
	gotWarmKey, foundWarmKey := environmentVariableValue(warmSandboxes.Items[0].Spec.PodTemplate.Spec.Containers[0], discovery.EvalPrebuildKeyEnvironmentVariable)
	if !foundWarmKey || gotWarmKey != setCacheKey {
		t.Fatalf("warm taskSet sandbox %s = (%q, %v), want (%q, true)", discovery.EvalPrebuildKeyEnvironmentVariable, gotWarmKey, foundWarmKey, setCacheKey)
	}

	// Make warm pod ready, complete setupCommand, and dispatch override-task.
	createReadySandboxPodWithNode(t, kubeClient, warmSandboxes.Items[0].Name, "pod-warm-1", "node-1", "10.0.2.1")
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 (start setup): %v", err)
	}
	if len(fakeClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call for setupCommand, got %d", len(fakeClient.StartAsyncCalls))
	}
	fakeClient.SetAsyncTaskStatus(fakeClient.StartAsyncCalls[0].ExecutionID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 (complete setup and dispatch override task): %v", err)
	}
	if len(fakeClient.StartAsyncCalls) < 2 {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 4 (dispatch override task): %v", err)
		}
	}
	if len(fakeClient.StartAsyncCalls) != 2 {
		t.Fatalf("expected 2 StartAsync calls (setup + override task), got %d", len(fakeClient.StartAsyncCalls))
	}
	taskCall := fakeClient.StartAsyncCalls[1]
	if got := taskCall.Config.Env[discovery.EvalPrebuildKeyEnvironmentVariable]; got != overrideCacheKey {
		t.Errorf("override task StartAsync Env[%s] = %q, want %q", discovery.EvalPrebuildKeyEnvironmentVariable, got, overrideCacheKey)
	}
}
