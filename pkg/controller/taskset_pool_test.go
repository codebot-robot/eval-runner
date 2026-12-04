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
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

type perPodSandboxClientFactory struct {
	mu      sync.Mutex
	clients map[string]*sandboxclient.FakeClient
	onNew   func(podIP string) *sandboxclient.FakeClient
}

func (factory *perPodSandboxClientFactory) NewClient(podIP string, _ ...sandboxclient.Option) (sandboxclient.Client, error) {
	factory.mu.Lock()
	defer factory.mu.Unlock()
	if factory.clients == nil {
		factory.clients = make(map[string]*sandboxclient.FakeClient)
	}
	existing, ok := factory.clients[podIP]
	if ok {
		return existing, nil
	}
	created := factory.onNew(podIP)
	factory.clients[podIP] = created
	return created, nil
}

func listTaskSetSandboxes(t *testing.T, kubeClient client.Client) []sandboxv1beta1.Sandbox {
	t.Helper()
	var list sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &list, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleTaskSet,
	}); err != nil {
		t.Fatalf("list taskSet sandboxes: %v", err)
	}
	return list.Items
}

func listSampleSandboxes(t *testing.T, kubeClient client.Client) []sandboxv1beta1.Sandbox {
	t.Helper()
	var list sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &list, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list sample sandboxes: %v", err)
	}
	return list.Items
}

func TestTaskSetPool_ReusesWarmSandboxAcrossMultipleTasksWithCleanOutAndReset(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:                "kind-suite",
				Image:               "suite-runner:v1",
				Workdir:             "evals/suite",
				Resources:           []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand:        []string{"./setup.sh"},
				SetupTimeoutSeconds: ptr.To(120),
				ResetCommand:        []string{"./reset.sh"},
				ResetTimeoutSeconds: ptr.To(60),
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@t1",
				Image:     "suite-runner:v1",
				Workdir:   "evals/suite",
				Command:   []string{"./run-task.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "kind-suite",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@t2",
				Image:     "suite-runner:v1",
				Workdir:   "evals/suite",
				Command:   []string{"./run-task.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "kind-suite",
			},
			{
				ID:        "task-3",
				Spec:      "eval.py@t3",
				Image:     "suite-runner:v1",
				Workdir:   "evals/suite",
				Command:   []string{"./run-task.sh", "task-3"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "kind-suite",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-taskset-reuse",
			Namespace: "eval-runner",
			UID:       "uid-reuse",
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-reuse"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	// Simulate an in-sandbox /workspace/out filesystem to prove clearing /workspace/out
	// prevents results.json and /workspace/out/logs/ from leaking between tasks.
	var mu sync.Mutex
	outFiles := map[string][]byte{
		"/out/results.json":   []byte(`{"schemaVersion": 1, "samples": [{"id": "stale", "passed": false, "score": 0.0}]}`),
		"/out/logs/stale.log": []byte("stale-log-from-setup"),
	}
	var setupRuns int
	var resetRuns int
	var cleanRuns int
	var taskOrder []string

	podClient := &sandboxclient.FakeClient{}
	podClient.ExecFn = func(_ int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
		mu.Lock()
		defer mu.Unlock()
		if len(cfg.Command) >= 3 && cfg.Command[0] == "/bin/sh" && cfg.Command[1] == "-c" {
			if cfg.Command[2] == clearWorkspaceOutScript {
				cleanRuns++
				outFiles = make(map[string][]byte)
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			}
			if cfg.Command[2] == listTaskLogFilesScript {
				var names []string
				for filePath := range outFiles {
					if strings.HasPrefix(filePath, "/out/logs/") {
						names = append(names, strings.TrimPrefix(filePath, "/out/logs/"))
					}
				}
				slices.Sort(names)
				stdout := ""
				if len(names) > 0 {
					stdout = strings.Join(names, "\n") + "\n"
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: stdout}, nil
			}
		}
		return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
	}
	podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
		mu.Lock()
		defer mu.Unlock()
		if cfg.Cwd != "repo/evals/suite" {
			return fmt.Errorf("unexpected cwd %q, want repo/evals/suite", cfg.Cwd)
		}
		switch {
		case slices.Equal(cfg.Command, []string{"./setup.sh"}):
			setupRuns++
		case slices.Equal(cfg.Command, []string{"./reset.sh"}):
			resetRuns++
		case len(cfg.Command) == 2 && cfg.Command[0] == "./run-task.sh":
			taskID := cfg.Command[1]
			// Assert /workspace/out was cleaned right before starting the task.
			if len(outFiles) != 0 {
				return fmt.Errorf("expected /workspace/out to be empty before %s, found %v", taskID, outFiles)
			}
			taskOrder = append(taskOrder, taskID)
			outFiles["/out/results.json"] = []byte(fmt.Sprintf(`{"schemaVersion": 1, "samples": [{"id": "%s-s1", "passed": true, "score": 1.0}]}`, taskID))
			outFiles[fmt.Sprintf("/out/logs/%s.log", taskID)] = []byte("log-for-" + taskID)
		}
		podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		return nil
	}
	podClient.ReadFileFn = func(ctx context.Context, filePath string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		data, ok := outFiles[filePath]
		if !ok {
			return nil, fmt.Errorf("file not found: %s", filePath)
		}
		return slices.Clone(data), nil
	}

	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    podClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks:     1,
			PollProgressInterval: 2 * time.Second,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: initializes tasks and boots exactly 1 warm sandbox (maxParallelTasks=1).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 reconcile: %v", err)
	}
	sandboxes := listTaskSetSandboxes(t, kubeClient)
	if len(sandboxes) != 1 {
		t.Fatalf("expected 1 warm taskSet sandbox, got %d", len(sandboxes))
	}
	if len(listSampleSandboxes(t, kubeClient)) != 0 {
		t.Fatalf("expected 0 standalone sample sandboxes for pooled taskSet")
	}
	warmSandboxName := sandboxes[0].Name
	createReadySandboxPodWithNode(t, kubeClient, warmSandboxName, "pod-uid-1", "node-1", "10.0.0.10")

	// Drive reconciliation until Run completes.
	for turn := 2; turn <= 20; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d reconcile: %v", turn, err)
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run on turn %d: %v", turn, err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Tasks)
	}
	if setupRuns != 1 {
		t.Errorf("setupCommand ran %d times, want 1", setupRuns)
	}
	if resetRuns != 2 {
		t.Errorf("resetCommand ran %d times (between 3 tasks), want 2", resetRuns)
	}
	if cleanRuns != 3 {
		t.Errorf("/workspace/out cleaned %d times (before each of 3 tasks), want 3", cleanRuns)
	}
	if !slices.Equal(taskOrder, []string{"task-1", "task-2", "task-3"}) {
		t.Errorf("taskOrder = %v, want [task-1 task-2 task-3]", taskOrder)
	}

	// Verify each task completed and captured ONLY its own log artifact (no leaks).
	for _, taskStatus := range finalRun.Status.Tasks {
		if taskStatus.Phase != v1alpha1.TaskPhaseCompleted {
			t.Errorf("task %s phase = %s, want Completed (msg: %s)", taskStatus.ID, taskStatus.Phase, taskStatus.Message)
		}
		if len(taskStatus.Artifacts) != 1 || taskStatus.Artifacts[0].Name != taskStatus.ID+".log" {
			t.Errorf("task %s artifacts = %+v, want single isolated artifact %s.log", taskStatus.ID, taskStatus.Artifacts, taskStatus.ID)
		}
	}

	// Verify warm sandbox and auth secret were cleaned up on drain/completion.
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected 0 remaining warm sandboxes after drain, got %d", len(remaining))
	}
	var authSecret corev1.Secret
	authSecretKey := types.NamespacedName{
		Namespace: run.Namespace,
		Name:      discovery.TaskSetAuthSecretNameForRun(run.Name, "kind-suite", "1"),
	}
	if err := kubeClient.Get(t.Context(), authSecretKey, &authSecret); err == nil {
		t.Errorf("expected taskSet auth secret %s to be deleted after drain", authSecretKey.Name)
	}
}

func TestTaskSetPool_SetupFailureBoundedRetriesAndFailsRemainingTasks(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "broken-setup",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup-fail.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-a.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "broken-setup",
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-b.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "broken-setup",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-setup-fail", Namespace: "eval-runner", UID: "uid-setup-fail"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	setupAttempts := 0
	taskAttempts := 0
	podClient := &sandboxclient.FakeClient{
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			if slices.Equal(cfg.Command, []string{"./setup-fail.sh"}) {
				setupAttempts++
				return nil
			}
			taskAttempts++
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 2,
				Stderr:   "kind cluster bootstrap exploded\n",
			}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:                  kubeClient,
		Scheme:                  scheme,
		InstanceID:              "controller-1",
		SandboxNamespace:        "eval-runner-sandbox",
		SandboxClient:           podClient,
		ArtifactSink:            artifacts.NewInMemorySink(),
		MaxTaskSetSetupFailures: 2,
		Now:                     func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks:     1,
			PollProgressInterval: 2 * time.Second,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	createdPods := map[string]bool{}
	for turn := 1; turn <= 15; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d reconcile: %v", turn, err)
		}
		for i, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			if !createdPods[sandbox.Name] {
				createdPods[sandbox.Name] = true
				createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-uid-%d-%d", turn, i), "node-1", fmt.Sprintf("10.0.1.%d", len(createdPods)))
			}
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseFailed {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("Run phase = %s, want Failed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Tasks)
	}
	if setupAttempts != 2 {
		t.Errorf("setupAttempts = %d, want 2 (bounded by MaxTaskSetSetupFailures)", setupAttempts)
	}
	if taskAttempts != 0 {
		t.Errorf("taskAttempts = %d, want 0 (tasks should never run after setup failure)", taskAttempts)
	}
	for _, taskStatus := range finalRun.Status.Tasks {
		if taskStatus.Phase != v1alpha1.TaskPhaseFailed {
			t.Errorf("task %s phase = %s, want Failed", taskStatus.ID, taskStatus.Phase)
		}
		if !strings.Contains(taskStatus.Message, "kind cluster bootstrap exploded") {
			t.Errorf("task %s message = %q, want it to include setup failure stderr", taskStatus.ID, taskStatus.Message)
		}
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected 0 remaining warm sandboxes after setup failure exhaustion, got %d", len(remaining))
	}
	if len(finalRun.Status.TaskSetPools) != 1 {
		t.Fatalf("expected 1 TaskSetPoolStatus entry, got %+v", finalRun.Status.TaskSetPools)
	}
	poolStatus := finalRun.Status.TaskSetPools[0]
	if poolStatus.ConsecutiveSetupFailures != 2 || poolStatus.NextSandboxSequence != 2 || len(poolStatus.Sandboxes) != 0 {
		t.Errorf("unexpected TaskSetPoolStatus after setup exhaustion: %+v", poolStatus)
	}
	if !strings.Contains(poolStatus.LastSetupFailureMessage, "kind cluster bootstrap exploded") {
		t.Errorf("LastSetupFailureMessage = %q, want setup failure stderr", poolStatus.LastSetupFailureMessage)
	}
}

func TestTaskSetPool_SetupTimeoutTriggersTeardownAndReplacement(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:                "slow-setup",
				Image:               "suite-runner:v1",
				Resources:           []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand:        []string{"./slow-setup.sh"},
				SetupTimeoutSeconds: ptr.To(30),
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "slow-setup",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-setup-timeout", Namespace: "eval-runner", UID: "uid-setup-timeout"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	podClient := &sandboxclient.FakeClient{
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:                  kubeClient,
		Scheme:                  scheme,
		InstanceID:              "controller-1",
		SandboxNamespace:        "eval-runner-sandbox",
		SandboxClient:           podClient,
		ArtifactSink:            artifacts.NewInMemorySink(),
		MaxTaskSetSetupFailures: 1,
		Now:                     func() time.Time { return now },
		Config:                  ClusterConfig{MaxParallelTasks: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create sandbox 1.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	sandboxes := listTaskSetSandboxes(t, kubeClient)
	if len(sandboxes) != 1 {
		t.Fatalf("expected 1 sandbox, got %d", len(sandboxes))
	}
	createReadySandboxPodWithNode(t, kubeClient, sandboxes[0].Name, "pod-uid-slow", "node-1", "10.0.2.1")

	// Turn 2: starts setupCommand.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2: %v", err)
	}

	// Advance clock past SetupTimeoutSeconds (30s).
	now = now.Add(31 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updated.Status.Tasks[0].Phase != v1alpha1.TaskPhaseFailed {
		t.Fatalf("task phase = %s, want Failed", updated.Status.Tasks[0].Phase)
	}
	if !strings.Contains(updated.Status.Tasks[0].Message, "setupCommand timed out") {
		t.Errorf("task message = %q, want setupCommand timed out", updated.Status.Tasks[0].Message)
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected timed-out warm sandbox to be deleted, found %d", len(remaining))
	}
}

func TestTaskSetPool_ResetFailureReplacesUnhealthySandbox(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "reset-suite",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
				ResetCommand: []string{"./reset.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "reset-suite",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@2",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "reset-suite",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-reset-replace", Namespace: "eval-runner", UID: "uid-reset-replace"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var mu sync.Mutex
	taskPodByTaskID := map[string]string{}
	setupCountByPodIP := map[string]int{}

	factory := &perPodSandboxClientFactory{
		onNew: func(podIP string) *sandboxclient.FakeClient {
			clientInstance := &sandboxclient.FakeClient{}
			clientInstance.ReadFileFn = func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/results.json" {
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				}
				return nil, fmt.Errorf("not found: %s", filePath)
			}
			clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
				mu.Lock()
				defer mu.Unlock()
				switch {
				case slices.Equal(cfg.Command, []string{"./setup.sh"}):
					setupCountByPodIP[podIP]++
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
				case slices.Equal(cfg.Command, []string{"./reset.sh"}):
					// First pod fails resetCommand -> must be torn down and replaced!
					exitCode := 0
					stderr := ""
					if podIP == "10.0.3.1" {
						exitCode = 1
						stderr = "namespace stuck in Terminating"
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: exitCode,
						Stderr:   stderr,
					})
				case len(cfg.Command) == 2 && cfg.Command[0] == "./run.sh":
					taskID := cfg.Command[1]
					taskPodByTaskID[taskID] = podIP
					// Even if task-1 failed (non-zero exit), resetCommand must still run!
					exitCode := 0
					if taskID == "task-1" {
						exitCode = 1
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: exitCode,
						Stderr:   "task-1 assertion failed",
					})
				}
				return nil
			}
			return clientInstance
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		ClientFactory:    factory,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	seenSandboxes := map[string]string{}
	nextIP := 1
	for turn := 1; turn <= 20; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d reconcile: %v", turn, err)
		}
		for _, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			if _, exists := seenSandboxes[sandbox.Name]; !exists {
				podIP := fmt.Sprintf("10.0.3.%d", nextIP)
				nextIP++
				seenSandboxes[sandbox.Name] = podIP
				createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-uid-%d", nextIP), "node-1", podIP)
			}
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted || updated.Status.Phase == v1alpha1.RunPhaseFailed {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed (task-2 passed, task-1 failed)", finalRun.Status.Phase)
	}
	if finalRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseFailed {
		t.Errorf("task-1 phase = %s, want Failed", finalRun.Status.Tasks[0].Phase)
	}
	if finalRun.Status.Tasks[1].Phase != v1alpha1.TaskPhaseCompleted {
		t.Errorf("task-2 phase = %s, want Completed", finalRun.Status.Tasks[1].Phase)
	}
	if taskPodByTaskID["task-1"] != "10.0.3.1" {
		t.Errorf("task-1 ran on %q, want 10.0.3.1", taskPodByTaskID["task-1"])
	}
	if taskPodByTaskID["task-2"] != "10.0.3.2" {
		t.Errorf("task-2 ran on %q, want fresh replacement pod 10.0.3.2", taskPodByTaskID["task-2"])
	}
	if setupCountByPodIP["10.0.3.1"] != 1 || setupCountByPodIP["10.0.3.2"] != 1 {
		t.Errorf("expected setupCommand once on each sandbox, got %v", setupCountByPodIP)
	}
	if len(seenSandboxes) != 2 {
		t.Errorf("expected 2 total warm sandboxes created (original + replacement), got %d", len(seenSandboxes))
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected 0 remaining warm sandboxes after completion, got %d", len(remaining))
	}
}

func TestTaskSetPool_DrainEarlyWhileStandaloneRunningAndParallelPoolScaling(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:      "fast-set",
				Image:     "suite-runner:v1",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "set-task-1",
				Spec:      "eval.py@set1",
				Image:     "suite-runner:v1",
				Command:   []string{"./set-task.sh", "1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "fast-set",
			},
			{
				ID:        "standalone-task",
				Spec:      "eval.py@standalone",
				Image:     "standalone-image:v1",
				Command:   []string{"./standalone.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mixed", Namespace: "eval-runner", UID: "uid-mixed"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	standaloneComplete := false
	podClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("not found: %s", filePath)
		},
	}
	podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
		if slices.Equal(cfg.Command, []string{"./standalone.sh"}) {
			podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
			return nil
		}
		podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		return nil
	}
	podClient.PollAsyncFn = func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
		if strings.Contains(executionID, "standalone-task") && !standaloneComplete {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		}
		return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    podClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 3},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: should boot 1 warm sandbox for fast-set (only 1 pending task in set, even though maxParallel=3)
	// AND start 1 standalone sandbox for standalone-task!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	taskSetSandboxes := listTaskSetSandboxes(t, kubeClient)
	sampleSandboxes := listSampleSandboxes(t, kubeClient)
	if len(taskSetSandboxes) != 1 {
		t.Fatalf("expected 1 warm taskSet sandbox (capped by len(pendingTasksInSet)=1), got %d", len(taskSetSandboxes))
	}
	if len(sampleSandboxes) != 1 {
		t.Fatalf("expected 1 standalone sample sandbox, got %d", len(sampleSandboxes))
	}

	createReadySandboxPodWithNode(t, kubeClient, taskSetSandboxes[0].Name, "pod-set-1", "node-1", "10.0.4.1")
	createReadySandboxPodWithNode(t, kubeClient, sampleSandboxes[0].Name, "pod-standalone-1", "node-1", "10.0.4.2")

	// Turn 2: fast-set sandbox skips empty setupCommand -> leases set-task-1; standalone starts async.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	// Turn 3: set-task-1 completes and fast-set warm sandbox drains IMMEDIATELY while standalone-task is still Running!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}

	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected fast-set warm sandbox to drain immediately while standalone task is still running, found %d", len(remaining))
	}
	if remainingSample := listSampleSandboxes(t, kubeClient); len(remainingSample) != 1 {
		t.Errorf("expected standalone sample sandbox to remain running, found %d", len(remainingSample))
	}

	// Now let standalone task finish.
	standaloneComplete = true
	for turn := 4; turn <= 8; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d: %v", turn, err)
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
	}
	if len(listSampleSandboxes(t, kubeClient)) != 0 || len(listTaskSetSandboxes(t, kubeClient)) != 0 {
		t.Errorf("expected all sandboxes deleted after completion")
	}
}

func TestTaskSetPool_CleanupOnExecutionDeadlineAndRunDeletion(t *testing.T) {
	t.Run("execution deadline exceeded cleans up warm sandboxes", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
		deadline := metav1.NewTime(now.Add(5 * time.Minute))

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "deadline-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "deadline-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-deadline", Namespace: "eval-runner", UID: "uid-deadline"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, ExecutionDeadline: &deadline},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		if len(listTaskSetSandboxes(t, kubeClient)) != 1 {
			t.Fatalf("expected 1 warm sandbox booting")
		}

		// Exceed execution deadline.
		now = now.Add(6 * time.Minute)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("deadline reconcile: %v", err)
		}

		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 warm sandboxes after execution deadline, got %d", len(remaining))
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != v1alpha1.RunPhaseFailed {
			t.Errorf("Run phase = %s, want Failed", updated.Status.Phase)
		}
		if len(updated.Status.TaskSetPools) != 1 {
			t.Fatalf("expected 1 TaskSetPoolStatus entry, got %+v", updated.Status.TaskSetPools)
		}
		if len(updated.Status.TaskSetPools[0].Sandboxes) != 0 {
			t.Errorf("expected TaskSetPools[0].Sandboxes cleared on execution deadline, got %+v", updated.Status.TaskSetPools[0].Sandboxes)
		}
	})

	t.Run("run deletion cleans up warm sandboxes and secrets", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "delete-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "delete-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "run-delete",
				Namespace:  "eval-runner",
				UID:        "uid-delete",
				Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
			},
			Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		if len(listTaskSetSandboxes(t, kubeClient)) != 1 {
			t.Fatalf("expected 1 warm sandbox before deletion")
		}

		// Delete Run (sets DeletionTimestamp because finalizer is present).
		var currentRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &currentRun); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if err := kubeClient.Delete(t.Context(), &currentRun); err != nil {
			t.Fatalf("delete run: %v", err)
		}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("deletion reconcile: %v", err)
		}

		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 warm sandboxes after Run deletion, got %d", len(remaining))
		}
		var authSecret corev1.Secret
		authSecretKey := types.NamespacedName{
			Namespace: run.Namespace,
			Name:      discovery.TaskSetAuthSecretNameForRun(run.Name, "delete-set", "1"),
		}
		if err := kubeClient.Get(t.Context(), authSecretKey, &authSecret); err == nil {
			t.Errorf("expected taskSet auth secret %s deleted on Run deletion", authSecretKey.Name)
		}
	})
}

func TestTaskSetPool_ServicePortalKindBootstrapAndImageRegistry(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:  "kind-portal-set",
				Image: "kind-runner:v1",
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
				SetupCommand: []string{"./create-kind.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:      "kind-task-1",
				Spec:    "eval.py@k1",
				Image:   "kind-runner:v1",
				Command: []string{"./eval-kind.sh"},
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
				TaskSet: "kind-portal-set",
			},
		},
	}

	modelCredentialSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"OPENAI_API_KEY": []byte("test-openai-secret"),
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-portal-kind", Namespace: "eval-runner", UID: "uid-portal-kind"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "openai/gpt-4o"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	servicePortalClient := &fakeServicePortalClient{}
	podClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("not found: %s", filePath)
		},
	}
	podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
		podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		return nil
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, modelCredentialSecret).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		ControllerNamespace: "eval-runner",
		SandboxNamespace:    "eval-runner-sandbox",
		SandboxClient:       podClient,
		ServicePortalClient: servicePortalClient,
		ArtifactSink:        artifacts.NewInMemorySink(),
		Now:                 func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelTasks: 1,
			ServicePortal: ServicePortalOptions{
				AllowedHosts:                 []string{"api.openai.com"},
				ServicePortalsNamespace:      "service-portals",
				RegistryServicePortalEnabled: true,
			},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: boots warm kind-cluster sandbox + ensures kindbootstrap ConfigMap.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	sandboxes := listTaskSetSandboxes(t, kubeClient)
	if len(sandboxes) != 1 {
		t.Fatalf("expected 1 warm sandbox, got %d", len(sandboxes))
	}
	if sandboxes[0].Labels[discovery.LabelServicePortalIntercept] != "true" {
		t.Errorf("expected ServicePortalIntercept label on warm sandbox")
	}

	// Verify kindbootstrap ConfigMap was created in sandbox namespace.
	var bootstrapConfigMap corev1.ConfigMap
	if err := kubeClient.Get(t.Context(), types.NamespacedName{
		Namespace: "eval-runner-sandbox",
		Name:      kindbootstrap.ConfigMapName,
	}, &bootstrapConfigMap); err != nil {
		t.Fatalf("expected kindbootstrap ConfigMap created: %v", err)
	}

	// Verify EVAL_IMAGE_REGISTRY env var on sandbox container.
	foundRegistryEnv := false
	for _, envVar := range sandboxes[0].Spec.PodTemplate.Spec.Containers[0].Env {
		if envVar.Name == discovery.EvalImageRegistryEnvironmentVariable && envVar.Value != "" {
			foundRegistryEnv = true
		}
	}
	if !foundRegistryEnv {
		t.Errorf("expected %s env var on warm sandbox", discovery.EvalImageRegistryEnvironmentVariable)
	}

	createReadySandboxPodWithNode(t, kubeClient, sandboxes[0].Name, "pod-portal-uid", "node-1", "10.0.5.1")

	for turn := 2; turn <= 10; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d: %v", turn, err)
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
			break
		}
	}

	if len(servicePortalClient.binds) != 1 || servicePortalClient.binds[0].podUID != "pod-portal-uid" {
		t.Errorf("expected service portal Bind called once for pod-portal-uid, got %+v", servicePortalClient.binds)
	}
	if len(servicePortalClient.binds) == 1 && string(servicePortalClient.binds[0].secrets["openai-api-key"]) != "test-openai-secret" {
		t.Errorf("expected model credential secret bound to warm sandbox, got %v", servicePortalClient.binds[0].secrets)
	}
}

func TestTaskSetPool_WaitsForPrebuildAndRecoversAfterControllerRestart(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"build-stack": {
				Image:   "builder:v1",
				Command: []string{"./build.sh"},
			},
		},
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "prebuilt-set",
				Image:        "suite-runner:v1",
				Prebuild:     "build-stack",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Prebuild:  "build-stack",
				Command:   []string{"./run-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "prebuilt-set",
			},
		},
	}

	// Simulate Run already past prebuild completion, interrupted mid-task by a controller restart
	// with a stale RoleTaskSet sandbox from old-controller-instance.
	staleSandbox := discovery.BuildTaskSetSandbox(
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart", Namespace: "eval-runner", UID: "uid-restart"},
		},
		"prebuilt-set",
		"9",
		discovery.TaskSandboxConfig{
			Namespace:          "eval-runner-sandbox",
			ControllerInstance: "old-controller-instance",
			Image:              "suite-runner:v1",
			AuthTokenDigest:    discovery.AuthTokenDigest("old-token"),
			ServerCertSecret:   "sb-tls-old",
			CAConfigMap:        "sandbox-ca",
		},
	)

	startedAt := metav1.NewTime(now.Add(-1 * time.Minute))
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-restart", Namespace: "eval-runner", UID: "uid-restart"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{
				{Name: "build-stack", Phase: v1alpha1.PrebuildPhaseRunning},
			},
			Tasks: []v1alpha1.TaskStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.TaskPhaseRunning,
					StartedAt:   &startedAt,
					ExecutionID: "old-exec-id",
				},
			},
		},
	}

	podClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("not found: %s", filePath)
		},
	}
	podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
		podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		return nil
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, staleSandbox).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "new-controller-instance",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    podClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: should delete staleSandbox, restart task-1 back to Pending (controller restart),
	// and NOT boot a warm sandbox yet because prebuild "build-stack" is still Running!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}

	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected stale sandbox deleted and 0 new sandboxes booted while prebuild is running, got %d", len(remaining))
	}

	var afterRestart v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &afterRestart); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if afterRestart.Status.Tasks[0].Phase != v1alpha1.TaskPhasePending {
		t.Fatalf("task-1 phase = %s, want Pending after controller restart", afterRestart.Status.Tasks[0].Phase)
	}
	if afterRestart.Status.Tasks[0].Restarts != 1 || afterRestart.Status.Tasks[0].FailureAttempts != 0 {
		t.Errorf("expected Restarts=1 FailureAttempts=0 after controller restart, got Restarts=%d FailureAttempts=%d",
			afterRestart.Status.Tasks[0].Restarts, afterRestart.Status.Tasks[0].FailureAttempts)
	}

	// Mark prebuild Completed; warm sandbox should now boot and finish task-1.
	afterRestart.Status.Prebuilds[0].Phase = v1alpha1.PrebuildPhaseCompleted
	if err := kubeClient.Status().Update(t.Context(), &afterRestart); err != nil {
		t.Fatalf("update prebuild status: %v", err)
	}

	createdPods := map[string]bool{}
	for turn := 2; turn <= 10; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d: %v", turn, err)
		}
		for _, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			if !createdPods[sandbox.Name] {
				createdPods[sandbox.Name] = true
				createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, "pod-recovered", "node-1", "10.0.6.1")
			}
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
	}
}

func TestTaskSetPool_BusyPodDeathRetriesTaskOnFreshSandbox(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "crash-set",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "crash-set",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-pod-crash", Namespace: "eval-runner", UID: "uid-pod-crash"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	factory := &perPodSandboxClientFactory{
		onNew: func(podIP string) *sandboxclient.FakeClient {
			clientInstance := &sandboxclient.FakeClient{
				ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
					if filePath == "/out/results.json" {
						return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
					}
					return nil, fmt.Errorf("not found: %s", filePath)
				},
			}
			clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
				if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
					return nil
				}
				if podIP == "10.0.7.1" {
					// Stay running so we can kill the pod mid-task.
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State: sandboxclient.AsyncTaskRunning,
					})
					return nil
				}
				clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
					State:    sandboxclient.AsyncTaskCompleted,
					ExitCode: 0,
				})
				return nil
			}
			return clientInstance
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		ClientFactory:    factory,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: boot sandbox 1.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	firstSandbox := listTaskSetSandboxes(t, kubeClient)[0]
	createReadySandboxPodWithNode(t, kubeClient, firstSandbox.Name, "pod-crash-1", "node-1", "10.0.7.1")

	// Turn 2: starts setupCommand.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	// Turn 3: completes setupCommand -> leases task-1 (Running on sandbox 1).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}

	// Kill pod 1 while task-1 is Busy!
	var pod1 corev1.Pod
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: firstSandbox.Name}, &pod1); err != nil {
		t.Fatalf("get pod1: %v", err)
	}
	pod1.Status.Phase = corev1.PodFailed
	pod1.Status.Message = "OOMKilled"
	if err := kubeClient.Status().Update(t.Context(), &pod1); err != nil {
		t.Fatalf("fail pod1: %v", err)
	}

	// Turn 4: detects pod1 death -> tears down sandbox 1, restarts task-1 -> boots sandbox 2!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4: %v", err)
	}
	sandboxesAfterCrash := listTaskSetSandboxes(t, kubeClient)
	if len(sandboxesAfterCrash) != 1 || sandboxesAfterCrash[0].Name == firstSandbox.Name {
		t.Fatalf("expected fresh replacement sandbox, got %+v", sandboxesAfterCrash)
	}
	createReadySandboxPodWithNode(t, kubeClient, sandboxesAfterCrash[0].Name, "pod-crash-2", "node-1", "10.0.7.2")

	for turn := 5; turn <= 12; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d: %v", turn, err)
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
	}
	if finalRun.Status.Tasks[0].Restarts != 1 || finalRun.Status.Tasks[0].FailureAttempts != 1 {
		t.Errorf("expected Restarts=1 FailureAttempts=1 after pod crash, got Restarts=%d FailureAttempts=%d",
			finalRun.Status.Tasks[0].Restarts, finalRun.Status.Tasks[0].FailureAttempts)
	}
}

func TestTaskSetPool_ParallelPoolScalesUpToMaxParallelAndSpecTaskSubset(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "parallel-set",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{ID: "t1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "t1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-set"},
			{ID: "t2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "t2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-set"},
			{ID: "t3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "t3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-set"},
			{ID: "t4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "t4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-set"},
		},
	}

	t.Run("caps warm pool at maxParallelTasks and reuses both sandboxes", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-parallel-2", Namespace: "eval-runner", UID: "uid-parallel-2"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var mu sync.Mutex
		setupByPod := map[string]int{}
		tasksByPod := map[string][]string{}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{
					ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
						if filePath == "/out/results.json" {
							return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
						}
						return nil, fmt.Errorf("not found: %s", filePath)
					},
				}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					mu.Lock()
					defer mu.Unlock()
					if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
						setupByPod[podIP]++
					} else if len(cfg.Command) == 2 && cfg.Command[0] == "./run.sh" {
						tasksByPod[podIP] = append(tasksByPod[podIP], cfg.Command[1])
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
					return nil
				}
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			ClientFactory:    factory,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 2},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: should boot min(maxParallel=2, pending=4) = 2 warm sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 2 {
			t.Fatalf("expected 2 warm sandboxes for maxParallelTasks=2, got %d", len(sandboxes))
		}
		for i, sandbox := range sandboxes {
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-par-%d", i), "node-1", fmt.Sprintf("10.0.8.%d", i+1))
		}

		for turn := 2; turn <= 15; turn++ {
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if len(setupByPod) != 2 || setupByPod["10.0.8.1"] != 1 || setupByPod["10.0.8.2"] != 1 {
			t.Errorf("expected setupCommand once per warm sandbox (2 total), got %v", setupByPod)
		}
		totalExecuted := len(tasksByPod["10.0.8.1"]) + len(tasksByPod["10.0.8.2"])
		if totalExecuted != 4 {
			t.Errorf("expected all 4 tasks executed across the 2 warm sandboxes, got %v", tasksByPod)
		}
		if len(listTaskSetSandboxes(t, kubeClient)) != 0 {
			t.Errorf("expected 0 remaining warm sandboxes after drain")
		}
	})

	t.Run("spec.tasks subset boots at most len(selectedTasks) warm sandboxes", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-subset", Namespace: "eval-runner", UID: "uid-subset"},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"},
				Model: "mockllm/model",
				Tasks: []string{"t2"},
			},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 4},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 1 {
			t.Fatalf("expected 1 warm sandbox for 1 selected task with maxParallelTasks=4, got %d", len(sandboxes))
		}
	})
}

func TestTaskSetPool_TaskTimeoutTearsDownWarmSandboxInsteadOfReusing(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "timeout-set",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:             "task-timeout",
				Spec:           "eval.py@timeout",
				Image:          "suite-runner:v1",
				Command:        []string{"./run.sh", "task-timeout"},
				TimeoutSeconds: ptr.To(20),
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:        "timeout-set",
			},
			{
				ID:        "task-next",
				Spec:      "eval.py@next",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-next"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "timeout-set",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-task-timeout", Namespace: "eval-runner", UID: "uid-task-timeout"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var mu sync.Mutex
	taskPodByID := map[string]string{}

	factory := &perPodSandboxClientFactory{
		onNew: func(podIP string) *sandboxclient.FakeClient {
			clientInstance := &sandboxclient.FakeClient{
				ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
					if filePath == "/out/results.json" {
						return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
					}
					return nil, fmt.Errorf("not found: %s", filePath)
				},
			}
			clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
				mu.Lock()
				defer mu.Unlock()
				if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
					return nil
				}
				if len(cfg.Command) == 2 && cfg.Command[0] == "./run.sh" {
					taskID := cfg.Command[1]
					taskPodByID[taskID] = podIP
					if taskID == "task-timeout" {
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State: sandboxclient.AsyncTaskRunning,
						})
						return nil
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
				}
				return nil
			}
			return clientInstance
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		ClientFactory:    factory,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: boot sandbox 1.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	firstSandbox := listTaskSetSandboxes(t, kubeClient)[0]
	createReadySandboxPodWithNode(t, kubeClient, firstSandbox.Name, "pod-to-1", "node-1", "10.0.9.1")

	// Turn 2: start setupCommand.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	// Turn 3: complete setupCommand -> lease task-timeout.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}

	// Advance clock past task-timeout's 20s timeout.
	now = now.Add(25 * time.Second)
	// Turn 4: task-timeout fails with timeout -> sandbox 1 torn down -> sandbox 2 booted!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4: %v", err)
	}

	sandboxesAfterTimeout := listTaskSetSandboxes(t, kubeClient)
	if len(sandboxesAfterTimeout) != 1 || sandboxesAfterTimeout[0].Name == firstSandbox.Name {
		t.Fatalf("expected timed-out warm sandbox replaced by a fresh sandbox, got %+v", sandboxesAfterTimeout)
	}
	createReadySandboxPodWithNode(t, kubeClient, sandboxesAfterTimeout[0].Name, "pod-to-2", "node-1", "10.0.9.2")

	for turn := 5; turn <= 12; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn %d: %v", turn, err)
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
	}
	if finalRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseFailed {
		t.Errorf("task-timeout phase = %s, want Failed", finalRun.Status.Tasks[0].Phase)
	}
	if finalRun.Status.Tasks[1].Phase != v1alpha1.TaskPhaseCompleted {
		t.Errorf("task-next phase = %s, want Completed", finalRun.Status.Tasks[1].Phase)
	}
	if taskPodByID["task-timeout"] != "10.0.9.1" || taskPodByID["task-next"] != "10.0.9.2" {
		t.Errorf("expected task-next to run on fresh sandbox 10.0.9.2, got %v", taskPodByID)
	}
}

func TestTaskSetPool_PersistsPoolStateInRunStatusAcrossLifecycle(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:                "lifecycle-set",
				Image:               "suite-runner:v1",
				Resources:           []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand:        []string{"./setup.sh"},
				SetupTimeoutSeconds: ptr.To(120),
				ResetCommand:        []string{"./reset.sh"},
				ResetTimeoutSeconds: ptr.To(60),
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "lifecycle-set",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@2",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "lifecycle-set",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-status-lifecycle", Namespace: "eval-runner", UID: "uid-status-lifecycle"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var setupExecutionID string
	var task1ExecutionID string
	var resetExecutionID string
	var task2ExecutionID string

	podClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("not found: %s", filePath)
		},
	}
	podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
		switch {
		case slices.Equal(cfg.Command, []string{"./setup.sh"}):
			setupExecutionID = executionID
		case slices.Equal(cfg.Command, []string{"./reset.sh"}):
			resetExecutionID = executionID
		case slices.Equal(cfg.Command, []string{"./run.sh", "task-1"}):
			task1ExecutionID = executionID
		case slices.Equal(cfg.Command, []string{"./run.sh", "task-2"}):
			task2ExecutionID = executionID
		}
		// Keep every async step Running until the test explicitly completes it.
		podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
			State: sandboxclient.AsyncTaskRunning,
		})
		return nil
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    podClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	getRun := func(t *testing.T) v1alpha1.Run {
		t.Helper()
		var current v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &current); err != nil {
			t.Fatalf("get run: %v", err)
		}
		return current
	}

	// Turn 1: boots sandbox 1 -> persisted as Booting in Run.Status.TaskSetPools.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	current := getRun(t)
	if len(current.Status.TaskSetPools) != 1 {
		t.Fatalf("turn 1: TaskSetPools = %+v, want 1 pool", current.Status.TaskSetPools)
	}
	pool := current.Status.TaskSetPools[0]
	if pool.Name != "lifecycle-set" || pool.NextSandboxSequence != 1 || len(pool.Sandboxes) != 1 {
		t.Fatalf("turn 1: unexpected pool status %+v", pool)
	}
	sandboxStatus := pool.Sandboxes[0]
	if sandboxStatus.SandboxID != "1" || sandboxStatus.State != v1alpha1.TaskSetSandboxStateBooting || sandboxStatus.CreatedAt == nil {
		t.Fatalf("turn 1: unexpected sandbox status %+v", sandboxStatus)
	}

	// Make pod ready and advance clock.
	createReadySandboxPodWithNode(t, kubeClient, sandboxStatus.SandboxName, "pod-lifecycle-1", "node-1", "10.0.10.1")
	now = now.Add(5 * time.Second)

	// Turn 2: starts setupCommand -> persisted as SettingUp with executionID and stepStartedAt.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.TaskSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.TaskSetSandboxStateSettingUp || sandboxStatus.ExecutionID != setupExecutionID || sandboxStatus.StepStartedAt == nil {
		t.Fatalf("turn 2: expected SettingUp with executionID=%q and stepStartedAt, got %+v", setupExecutionID, sandboxStatus)
	}

	// Complete setupCommand -> Turn 3 transitions SettingUp -> Idle -> Busy(task-1).
	podClient.SetAsyncTaskStatus(setupExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.TaskSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.TaskSetSandboxStateBusy || sandboxStatus.CurrentTaskID != "task-1" || sandboxStatus.ExecutionID != task1ExecutionID || sandboxStatus.StepStartedAt == nil {
		t.Fatalf("turn 3: expected Busy(task-1, exec=%q), got %+v", task1ExecutionID, sandboxStatus)
	}

	// Complete task-1 -> Turn 4 transitions Busy -> Resetting with ResetCount=1.
	podClient.SetAsyncTaskStatus(task1ExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.TaskSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.TaskSetSandboxStateResetting || sandboxStatus.CurrentTaskID != "" || sandboxStatus.ExecutionID != resetExecutionID || sandboxStatus.ResetCount != 1 || sandboxStatus.StepStartedAt == nil {
		t.Fatalf("turn 4: expected Resetting(exec=%q, resetCount=1), got %+v", resetExecutionID, sandboxStatus)
	}

	// Complete resetCommand -> Turn 5 transitions Resetting -> Idle -> Busy(task-2).
	podClient.SetAsyncTaskStatus(resetExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.TaskSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.TaskSetSandboxStateBusy || sandboxStatus.CurrentTaskID != "task-2" || sandboxStatus.ExecutionID != task2ExecutionID || sandboxStatus.ResetCount != 1 {
		t.Fatalf("turn 5: expected Busy(task-2, exec=%q, resetCount=1), got %+v", task2ExecutionID, sandboxStatus)
	}

	// Complete task-2 -> Turn 6 drains warm sandbox; Turn 7 marks Run Completed.
	podClient.SetAsyncTaskStatus(task2ExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 6: %v", err)
	}
	current = getRun(t)
	if len(current.Status.TaskSetPools) != 1 || len(current.Status.TaskSetPools[0].Sandboxes) != 0 || current.Status.TaskSetPools[0].NextSandboxSequence != 1 {
		t.Fatalf("turn 6: expected drained pool with nextSandboxSequence=1 and 0 sandboxes, got %+v", current.Status.TaskSetPools)
	}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 7: %v", err)
	}
	current = getRun(t)
	if current.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("turn 7: Run phase = %s, want Completed", current.Status.Phase)
	}
	if len(current.Status.TaskSetPools[0].Sandboxes) != 0 {
		t.Errorf("expected 0 sandboxes in completed Run.Status.TaskSetPools, got %+v", current.Status.TaskSetPools[0].Sandboxes)
	}
}

func TestTaskSetPool_ControllerRestartResumesWarmSandboxFromRunStatus(t *testing.T) {
	t.Run("resumes in-flight SettingUp warm sandbox without deleting or re-running setupCommand", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "restart-setup-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-setup-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-setup-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart-setup", Namespace: "eval-runner", UID: "uid-restart-setup"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var setupRuns int
		var setupExecutionID string
		podClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/results.json" {
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				}
				return nil, fmt.Errorf("not found: %s", filePath)
			},
		}
		podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
				setupRuns++
				setupExecutionID = executionID
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
				return nil
			}
			podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			return nil
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		firstReconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-instance-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    podClient,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
		}
		firstReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Controller 1 boots sandbox 1 and starts setupCommand.
		if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("controller 1 turn 1: %v", err)
		}
		originalSandbox := listTaskSetSandboxes(t, kubeClient)[0]
		createReadySandboxPodWithNode(t, kubeClient, originalSandbox.Name, "pod-restart-setup", "node-1", "10.0.11.1")

		if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("controller 1 turn 2: %v", err)
		}
		if setupRuns != 1 || setupExecutionID == "" {
			t.Fatalf("expected setupCommand started once, got setupRuns=%d executionID=%q", setupRuns, setupExecutionID)
		}

		// Simulate controller restart with a brand-new RunReconciler (different InstanceID, empty in-memory state).
		restartedReconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-instance-2",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    podClient,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
		}
		restartedReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		// Poll while setup is still Running -> original sandbox must NOT be deleted.
		now = now.Add(2 * time.Second)
		if _, err := restartedReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("restarted controller turn 1: %v", err)
		}
		sandboxesAfterRestart := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxesAfterRestart) != 1 || sandboxesAfterRestart[0].Name != originalSandbox.Name {
			t.Fatalf("expected original sandbox %q preserved across restart, got %+v", originalSandbox.Name, sandboxesAfterRestart)
		}

		// Complete setupCommand and drive to Run completion on the restarted controller.
		podClient.SetAsyncTaskStatus(setupExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
		for turn := 2; turn <= 12; turn++ {
			now = now.Add(2 * time.Second)
			if _, err := restartedReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("restarted controller turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if setupRuns != 1 {
			t.Errorf("setupCommand ran %d times across restart, want 1", setupRuns)
		}
		if finalRun.Status.TaskSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1 (no replacement sandbox created)", finalRun.Status.TaskSetPools[0].NextSandboxSequence)
		}
	})

	t.Run("resumes Idle warm sandbox and rebinds service portal policy without re-running setupCommand", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
		createdAt := metav1.NewTime(now.Add(-30 * time.Second))

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "restart-idle-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-idle-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart-idle", Namespace: "eval-runner", UID: "uid-restart-idle"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseRunning,
				Tasks: []v1alpha1.TaskStatus{
					{ID: "task-1", Phase: v1alpha1.TaskPhasePending},
				},
			},
		}

		existingSandbox := discovery.BuildTaskSetSandbox(run, "restart-idle-set", "1", discovery.TaskSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			ControllerInstance:     "controller-instance-1",
			Image:                  "suite-runner:v1",
			AuthTokenDigest:        discovery.AuthTokenDigest("persisted-token"),
			ServerCertSecret:       "sb-tls-idle",
			CAConfigMap:            "sandbox-ca",
			ServicePortalIntercept: true,
		})
		run.Status.TaskSetPools = []v1alpha1.TaskSetPoolStatus{
			{
				Name:                "restart-idle-set",
				NextSandboxSequence: 1,
				Sandboxes: []v1alpha1.TaskSetSandboxStatus{
					{
						SandboxID:   "1",
						SandboxName: existingSandbox.Name,
						State:       v1alpha1.TaskSetSandboxStateIdle,
						CreatedAt:   &createdAt,
					},
				},
			},
		}

		authSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      discovery.TaskSetAuthSecretNameForRun(run.Name, "restart-idle-set", "1"),
				Namespace: run.Namespace,
			},
			Data: map[string][]byte{"token": []byte("persisted-token")},
		}

		var setupRuns int
		var taskRuns int
		podClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/results.json" {
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				}
				return nil, fmt.Errorf("not found: %s", filePath)
			},
		}
		podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
				setupRuns++
			}
			if slices.Equal(cfg.Command, []string{"./run.sh", "task-1"}) {
				taskRuns++
			}
			podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			return nil
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, existingSandbox, authSecret).WithStatusSubresource(run).Build()
		createReadySandboxPodWithNode(t, kubeClient, existingSandbox.Name, "pod-restart-idle-uid", "node-1", "10.0.11.2")

		servicePortalClient := &fakeServicePortalClient{}
		restartedReconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			InstanceID:          "controller-instance-2",
			ControllerNamespace: "eval-runner",
			SandboxNamespace:    "eval-runner-sandbox",
			SandboxClient:       podClient,
			ServicePortalClient: servicePortalClient,
			ArtifactSink:        artifacts.NewInMemorySink(),
			Now:                 func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:     1,
				PollProgressInterval: 2 * time.Second,
			},
		}
		restartedReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		for turn := 1; turn <= 8; turn++ {
			if _, err := restartedReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if setupRuns != 0 {
			t.Errorf("setupCommand ran %d times on already-Idle sandbox, want 0", setupRuns)
		}
		if taskRuns != 1 {
			t.Errorf("task-1 ran %d times, want 1", taskRuns)
		}
		if finalRun.Status.TaskSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1", finalRun.Status.TaskSetPools[0].NextSandboxSequence)
		}
		if len(servicePortalClient.binds) != 1 || servicePortalClient.binds[0].podUID != "pod-restart-idle-uid" {
			t.Errorf("expected service portal policy re-bound once for pod-restart-idle-uid, got %+v", servicePortalClient.binds)
		}
	})

	t.Run("resumes in-flight Busy warm sandbox without restarting task or re-running setupCommand", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "restart-busy-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-busy-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-busy-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart-busy", Namespace: "eval-runner", UID: "uid-restart-busy"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var setupRuns int
		var resetRuns int
		var task1ExecutionID string
		var task1Starts int
		var task2Starts int

		podClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/results.json" {
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				}
				return nil, fmt.Errorf("not found: %s", filePath)
			},
		}
		podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			switch {
			case slices.Equal(cfg.Command, []string{"./setup.sh"}):
				setupRuns++
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			case slices.Equal(cfg.Command, []string{"./reset.sh"}):
				resetRuns++
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			case slices.Equal(cfg.Command, []string{"./run.sh", "task-1"}):
				task1Starts++
				task1ExecutionID = executionID
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
			case slices.Equal(cfg.Command, []string{"./run.sh", "task-2"}):
				task2Starts++
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			}
			return nil
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		firstReconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-instance-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    podClient,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
		}
		firstReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: boot sandbox 1.
		if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("controller 1 turn 1: %v", err)
		}
		originalSandbox := listTaskSetSandboxes(t, kubeClient)[0]
		createReadySandboxPodWithNode(t, kubeClient, originalSandbox.Name, "pod-restart-busy", "node-1", "10.0.11.3")

		// Turn 2: start setupCommand; Turn 3: complete setupCommand and start task-1 (Running).
		if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("controller 1 turn 2: %v", err)
		}
		if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("controller 1 turn 3: %v", err)
		}
		if task1ExecutionID == "" || task1Starts != 1 {
			t.Fatalf("expected task-1 started once, got starts=%d executionID=%q", task1Starts, task1ExecutionID)
		}

		// Simulate controller restart mid-task with a brand-new RunReconciler instance.
		restartedReconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-instance-2",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    podClient,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
		}
		restartedReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		// Poll while task-1 is still Running: sandbox must survive and task-1 must stay Running without restart.
		now = now.Add(2 * time.Second)
		if _, err := restartedReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("restarted controller turn 1: %v", err)
		}
		var midRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
			t.Fatalf("get mid run: %v", err)
		}
		if midRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseRunning || midRun.Status.Tasks[0].Restarts != 0 {
			t.Fatalf("expected task-1 still Running with Restarts=0 across restart, got %+v", midRun.Status.Tasks[0])
		}
		sandboxesAfterRestart := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxesAfterRestart) != 1 || sandboxesAfterRestart[0].Name != originalSandbox.Name {
			t.Fatalf("expected original sandbox %q preserved while Busy, got %+v", originalSandbox.Name, sandboxesAfterRestart)
		}

		// Complete task-1 and drive to Run completion on the restarted controller.
		podClient.SetAsyncTaskStatus(task1ExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
		for turn := 2; turn <= 12; turn++ {
			now = now.Add(2 * time.Second)
			if _, err := restartedReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("restarted controller turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if setupRuns != 1 || resetRuns != 1 || task1Starts != 1 || task2Starts != 1 {
			t.Errorf("unexpected execution counts: setup=%d reset=%d task1=%d task2=%d (want 1 each)", setupRuns, resetRuns, task1Starts, task2Starts)
		}
		if finalRun.Status.Tasks[0].Restarts != 0 {
			t.Errorf("task-1 Restarts = %d, want 0", finalRun.Status.Tasks[0].Restarts)
		}
		if finalRun.Status.TaskSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1", finalRun.Status.TaskSetPools[0].NextSandboxSequence)
		}
	})

	t.Run("resumes in-flight Resetting warm sandbox and preserves ResetCount", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "restart-reset-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-reset-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-reset-set",
				},
				{
					ID:        "task-3",
					Spec:      "eval.py@3",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-3"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "restart-reset-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart-reset", Namespace: "eval-runner", UID: "uid-restart-reset"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var setupRuns int
		var resetExecutionIDs []string
		podClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/results.json" {
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				}
				return nil, fmt.Errorf("not found: %s", filePath)
			},
		}
		podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			switch {
			case slices.Equal(cfg.Command, []string{"./setup.sh"}):
				setupRuns++
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			case slices.Equal(cfg.Command, []string{"./reset.sh"}):
				resetExecutionIDs = append(resetExecutionIDs, executionID)
				if len(resetExecutionIDs) == 1 {
					podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
				} else {
					podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
				}
			default:
				podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
			}
			return nil
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		firstReconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-instance-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    podClient,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
		}
		firstReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Boot sandbox 1 -> setup -> task-1 -> enter Resetting (reset-1 Running).
		if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		originalSandbox := listTaskSetSandboxes(t, kubeClient)[0]
		createReadySandboxPodWithNode(t, kubeClient, originalSandbox.Name, "pod-restart-reset", "node-1", "10.0.11.4")

		for turn := 2; turn <= 4; turn++ {
			if _, err := firstReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
		}
		if len(resetExecutionIDs) != 1 {
			t.Fatalf("expected first reset started before restart, got %v", resetExecutionIDs)
		}

		// Restart controller mid-reset with a brand-new RunReconciler instance.
		restartedReconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-instance-2",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    podClient,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 1, PollProgressInterval: 2 * time.Second},
		}
		restartedReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		// Complete first reset and drive remaining tasks (task-2, reset-2, task-3) to completion.
		podClient.SetAsyncTaskStatus(resetExecutionIDs[0], sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
		for turn := 1; turn <= 12; turn++ {
			now = now.Add(2 * time.Second)
			if _, err := restartedReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("restarted turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if setupRuns != 1 {
			t.Errorf("setupCommand ran %d times across restart, want 1", setupRuns)
		}
		wantResets := []string{originalSandbox.Name + "-reset-1", originalSandbox.Name + "-reset-2"}
		if !slices.Equal(resetExecutionIDs, wantResets) {
			t.Errorf("resetExecutionIDs = %v, want %v", resetExecutionIDs, wantResets)
		}
		if finalRun.Status.TaskSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1", finalRun.Status.TaskSetPools[0].NextSandboxSequence)
		}
	})
}

func TestTaskSetPool_WriteAheadPersistBeforeSandboxCreate(t *testing.T) {
	t.Run("persists Booting sandboxes in Run.Status.TaskSetPools before creating Sandbox CRs", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "write-ahead-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "write-ahead-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "write-ahead-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-write-ahead", Namespace: "eval-runner", UID: "uid-write-ahead"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		runKey := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}

		var createdSandboxNames []string
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, underlyingClient client.WithWatch, object client.Object, options ...client.CreateOption) error {
					if sandbox, ok := object.(*sandboxv1beta1.Sandbox); ok && sandbox.Labels[discovery.LabelRole] == discovery.RoleTaskSet {
						var persistedRun v1alpha1.Run
						if err := underlyingClient.Get(ctx, runKey, &persistedRun); err != nil {
							t.Fatalf("get persisted run before sandbox create: %v", err)
						}
						if len(persistedRun.Status.TaskSetPools) != 1 || len(persistedRun.Status.TaskSetPools[0].Sandboxes) != 2 {
							t.Errorf("expected both Booting sandboxes persisted in Run.Status.TaskSetPools before creating %q, got %+v",
								sandbox.Name, persistedRun.Status.TaskSetPools)
						}
						found := false
						for _, poolStatus := range persistedRun.Status.TaskSetPools {
							for _, sandboxStatus := range poolStatus.Sandboxes {
								if sandboxStatus.SandboxName == sandbox.Name && sandboxStatus.State == v1alpha1.TaskSetSandboxStateBooting {
									found = true
								}
							}
						}
						if !found {
							t.Errorf("sandbox %q not persisted as Booting in Run.Status.TaskSetPools before Create", sandbox.Name)
						}
						createdSandboxNames = append(createdSandboxNames, sandbox.Name)
					}
					return underlyingClient.Create(ctx, object, options...)
				},
			}).
			Build()

		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-write-ahead",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 2},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: runKey}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		if len(createdSandboxNames) != 2 {
			t.Fatalf("created %d taskSet sandboxes, want 2", len(createdSandboxNames))
		}
	})

	t.Run("rolls back reserved sandboxes and records setup failure when Sandbox creation fails", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "rollback-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "rollback-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					TaskSet:   "rollback-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-rollback", Namespace: "eval-runner", UID: "uid-rollback"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		runKey := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}

		createAttempts := 0
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run).
			WithInterceptorFuncs(interceptor.Funcs{
				Create: func(ctx context.Context, underlyingClient client.WithWatch, object client.Object, options ...client.CreateOption) error {
					if sandbox, ok := object.(*sandboxv1beta1.Sandbox); ok && sandbox.Labels[discovery.LabelRole] == discovery.RoleTaskSet {
						createAttempts++
						var persistedRun v1alpha1.Run
						if err := underlyingClient.Get(ctx, runKey, &persistedRun); err != nil {
							t.Fatalf("get persisted run before failed sandbox create: %v", err)
						}
						if len(persistedRun.Status.TaskSetPools) != 1 || len(persistedRun.Status.TaskSetPools[0].Sandboxes) != 2 {
							t.Errorf("expected 2 reserved sandboxes persisted before create failure, got %+v", persistedRun.Status.TaskSetPools)
						}
						return errors.New("injected sandbox create error")
					}
					return underlyingClient.Create(ctx, object, options...)
				},
			}).
			Build()

		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-rollback",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 2},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: runKey}); err != nil {
			t.Fatalf("reconcile: %v", err)
		}
		if createAttempts != 1 {
			t.Errorf("sandbox create attempts = %d, want 1 (stop creating remaining sandboxes for failed taskSet)", createAttempts)
		}
		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 RoleTaskSet sandboxes in cluster, got %d", len(remaining))
		}

		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), runKey, &updatedRun); err != nil {
			t.Fatalf("get updated run: %v", err)
		}
		if len(updatedRun.Status.TaskSetPools) != 1 {
			t.Fatalf("expected 1 taskSetPool status entry, got %+v", updatedRun.Status.TaskSetPools)
		}
		poolStatus := updatedRun.Status.TaskSetPools[0]
		if len(poolStatus.Sandboxes) != 0 {
			t.Errorf("expected failed reserved sandboxes rolled back from pool, got %+v", poolStatus.Sandboxes)
		}
		if poolStatus.ConsecutiveSetupFailures != 1 {
			t.Errorf("ConsecutiveSetupFailures = %d, want 1", poolStatus.ConsecutiveSetupFailures)
		}
		if !strings.Contains(poolStatus.LastSetupFailureMessage, "failed to create taskSet sandbox") {
			t.Errorf("LastSetupFailureMessage = %q, want substring %q", poolStatus.LastSetupFailureMessage, "failed to create taskSet sandbox")
		}

		for _, sandboxID := range []string{"1", "2"} {
			var authSecret corev1.Secret
			err := kubeClient.Get(t.Context(), types.NamespacedName{
				Namespace: run.Namespace,
				Name:      discovery.TaskSetAuthSecretNameForRun(run.Name, "rollback-set", sandboxID),
			}, &authSecret)
			if err == nil {
				t.Errorf("expected reserved auth secret for sandbox %s cleaned up on rollback", sandboxID)
			}
		}
	})
}

func TestTaskSetPool_UntrackedSandboxRespectsTaskGracePeriod(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"build-stack": {
				Image:   "builder:v1",
				Command: []string{"./build.sh"},
			},
		},
		TaskSets: []v1alpha1.ManifestTaskSet{
			{
				Name:         "grace-set",
				Image:        "suite-runner:v1",
				Prebuild:     "build-stack",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Prebuild:  "build-stack",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				TaskSet:   "grace-set",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-orphan-grace", Namespace: "eval-runner", UID: "uid-orphan-grace"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{
				{Name: "build-stack", Phase: v1alpha1.PrebuildPhaseRunning},
			},
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-1", Phase: v1alpha1.TaskPhasePending},
			},
		},
	}

	prebuildSandbox := discovery.BuildPrebuildSandbox(run, "build-stack", discovery.TaskSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		ControllerInstance: "controller-instance-1",
		Image:              "builder:v1",
		AuthTokenDigest:    discovery.AuthTokenDigest("prebuild-token"),
		ServerCertSecret:   "sb-tls-prebuild",
		CAConfigMap:        "sandbox-ca",
	})

	// Untracked RoleTaskSet sandbox created 10 seconds ago (within the 30s taskGracePeriod).
	untrackedSandbox := discovery.BuildTaskSetSandbox(run, "grace-set", "7", discovery.TaskSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		ControllerInstance: "controller-instance-1",
		Image:              "suite-runner:v1",
		AuthTokenDigest:    discovery.AuthTokenDigest("orphan-token"),
		ServerCertSecret:   "sb-tls-orphan",
		CAConfigMap:        "sandbox-ca",
	})
	untrackedSandbox.CreationTimestamp = metav1.NewTime(now.Add(-10 * time.Second))

	orphanAuthSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      discovery.TaskSetAuthSecretNameForRun(run.Name, "grace-set", "7"),
			Namespace: run.Namespace,
		},
		Data: map[string][]byte{"token": []byte("orphan-token")},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run, prebuildSandbox, untrackedSandbox, orphanAuthSecret).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-instance-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    &sandboxclient.FakeClient{},
		ArtifactSink:     artifacts.NewInMemorySink(),
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelTasks: 1, TaskGracePeriod: 30 * time.Second},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: sandbox age is 10s (< 30s grace period) -> must NOT be deleted.
	turn1Result, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if !turn1Result.Requeue && turn1Result.RequeueAfter <= 0 {
		t.Errorf("turn 1: expected requeue while waiting for untracked sandbox grace period, got %+v", turn1Result)
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 1 || remaining[0].Name != untrackedSandbox.Name {
		t.Fatalf("turn 1: expected untracked sandbox preserved within grace period, got %+v", remaining)
	}

	// Turn 2: advance 15s (age = 25s < 30s) -> still must NOT be deleted.
	now = now.Add(15 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 1 || remaining[0].Name != untrackedSandbox.Name {
		t.Fatalf("turn 2: expected untracked sandbox still preserved at 25s age, got %+v", remaining)
	}

	// Turn 3: advance 5s (age = 30s >= 30s) -> genuine orphan MUST be deleted and auth secret cleaned up.
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Fatalf("turn 3: expected untracked orphan deleted after grace period, got %+v", remaining)
	}

	var remainingSecrets corev1.SecretList
	if err := kubeClient.List(t.Context(), &remainingSecrets, client.InNamespace(run.Namespace)); err != nil {
		t.Fatalf("list secrets: %v", err)
	}
	if len(remainingSecrets.Items) != 0 {
		t.Errorf("turn 3: expected orphan auth secret deleted, got %d secrets", len(remainingSecrets.Items))
	}
}

func TestTaskSetPool_FailExhaustedTaskSetsRespectsLiveSandboxes(t *testing.T) {
	testCases := []struct {
		name              string
		sandboxState      v1alpha1.TaskSetSandboxState
		includeSandbox    bool
		wantTasksFailed   bool
		wantSandboxExists bool
	}{
		{
			name:              "Booting sandbox blocks exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateBooting,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "SettingUp sandbox blocks exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateSettingUp,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Idle sandbox blocks exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateIdle,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Busy sandbox blocks exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateBusy,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Resetting sandbox blocks exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateResetting,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Unhealthy sandbox does not block exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateUnhealthy,
			includeSandbox:    true,
			wantTasksFailed:   true,
			wantSandboxExists: false,
		},
		{
			name:              "Deleting sandbox does not block exhaustion",
			sandboxState:      v1alpha1.TaskSetSandboxStateDeleting,
			includeSandbox:    true,
			wantTasksFailed:   true,
			wantSandboxExists: false,
		},
		{
			name:              "empty pool exhausts immediately",
			includeSandbox:    false,
			wantTasksFailed:   true,
			wantSandboxExists: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

			manifest := &v1alpha1.Manifest{
				TaskSets: []v1alpha1.ManifestTaskSet{
					{
						Name:         "pool-set",
						Image:        "suite-runner:v1",
						Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
						SetupCommand: []string{"./setup.sh"},
					},
				},
				Tasks: []v1alpha1.ManifestTask{
					{
						ID:        "task-1",
						Spec:      "eval.py@1",
						Image:     "suite-runner:v1",
						Command:   []string{"./run.sh", "task-1"},
						Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
						TaskSet:   "pool-set",
					},
				},
			}

			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-exhaust-states", Namespace: "eval-runner", UID: "uid-exhaust-states"},
				Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Tasks: []v1alpha1.TaskStatus{
						{ID: "task-1", Phase: v1alpha1.TaskPhasePending},
					},
				},
			}

			objects := []client.Object{run}
			sandboxesByName := map[string]sandboxv1beta1.Sandbox{}
			pool := &taskSetPool{
				taskSetName:              "pool-set",
				nextSandboxSequence:      4,
				consecutiveSetupFailures: 3,
				lastSetupFailureMessage:  "setupCommand exited 2",
				sandboxes:                map[string]*warmSandbox{},
			}

			if testCase.includeSandbox {
				sandboxObject := discovery.BuildTaskSetSandbox(run, "pool-set", "4", discovery.TaskSandboxConfig{
					Namespace:          "eval-runner-sandbox",
					ControllerInstance: "controller-1",
					Image:              "suite-runner:v1",
					AuthTokenDigest:    discovery.AuthTokenDigest("token-4"),
					ServerCertSecret:   "sb-tls-4",
					CAConfigMap:        "sandbox-ca",
				})
				objects = append(objects, sandboxObject)
				sandboxesByName[sandboxObject.Name] = *sandboxObject
				pool.sandboxes["4"] = &warmSandbox{
					sandboxID:   "4",
					sandboxName: sandboxObject.Name,
					state:       testCase.sandboxState,
				}
			}

			runPools := &runTaskSetPools{
				pools: map[string]*taskSetPool{"pool-set": pool},
			}
			run.Status.TaskSetPools = runPools.toStatus()

			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(run).Build()
			reconciler := &RunReconciler{
				Client:                  kubeClient,
				Scheme:                  scheme,
				InstanceID:              "controller-1",
				SandboxNamespace:        "eval-runner-sandbox",
				MaxTaskSetSetupFailures: 3,
				Now:                     func() time.Time { return now },
			}

			plan := buildTaskSetPlan(manifest)
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
			var result taskSetReconcileResult
			if err := reconciler.failExhaustedTaskSets(t.Context(), req, run, runPools, plan, sandboxesByName, reconciler.maxMessageBytes(), &result); err != nil {
				t.Fatalf("failExhaustedTaskSets: %v", err)
			}

			var updatedRun v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
				t.Fatalf("get updated run: %v", err)
			}

			if testCase.wantTasksFailed {
				if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseFailed {
					t.Errorf("task-1 phase = %s, want Failed", updatedRun.Status.Tasks[0].Phase)
				}
				if !strings.Contains(updatedRun.Status.Tasks[0].Message, "setupCommand exited 2") {
					t.Errorf("task-1 message = %q, want substring %q", updatedRun.Status.Tasks[0].Message, "setupCommand exited 2")
				}
				if !result.hasStatusUpdates {
					t.Errorf("expected result.hasStatusUpdates = true")
				}
			} else {
				if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhasePending {
					t.Errorf("task-1 phase = %s, want Pending", updatedRun.Status.Tasks[0].Phase)
				}
				if result.hasStatusUpdates {
					t.Errorf("expected result.hasStatusUpdates = false")
				}
			}

			remainingSandboxes := listTaskSetSandboxes(t, kubeClient)
			if testCase.wantSandboxExists {
				if len(remainingSandboxes) != 1 {
					t.Errorf("remaining sandboxes = %d, want 1", len(remainingSandboxes))
				}
				if len(pool.sandboxes) != 1 {
					t.Errorf("pool sandboxes = %d, want 1", len(pool.sandboxes))
				}
			} else {
				if len(remainingSandboxes) != 0 {
					t.Errorf("remaining sandboxes = %d, want 0", len(remainingSandboxes))
				}
				if len(pool.sandboxes) != 0 {
					t.Errorf("pool sandboxes = %d, want 0", len(pool.sandboxes))
				}
			}
		})
	}
}

func TestTaskSetPool_ParallelSetupFailuresDoNotExhaustWhileLiveSandboxesRemain(t *testing.T) {
	t.Run("preserves Booting and SettingUp sandboxes and recovers when setup succeeds", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "parallel-transient-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{ID: "task-1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-transient-set"},
				{ID: "task-2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-transient-set"},
				{ID: "task-3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-transient-set"},
				{ID: "task-4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-transient-set"},
				{ID: "task-5", Spec: "eval.py@5", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-5"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-transient-set"},
				{ID: "task-6", Spec: "eval.py@6", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-6"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "parallel-transient-set"},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-parallel-transient", Namespace: "eval-runner", UID: "uid-parallel-transient"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var mutex sync.Mutex
		sandbox4SetupExecutionID := ""
		clientsByPodIP := map[string]*sandboxclient.FakeClient{}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{
					ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
						if filePath == "/out/results.json" {
							return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
						}
						return nil, fmt.Errorf("not found: %s", filePath)
					},
				}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					mutex.Lock()
					defer mutex.Unlock()
					if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
						switch podIP {
						case "10.0.12.1", "10.0.12.2", "10.0.12.3":
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State:    sandboxclient.AsyncTaskCompleted,
								ExitCode: 2,
								Stderr:   "transient setup error\n",
							})
						case "10.0.12.4":
							sandbox4SetupExecutionID = executionID
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State: sandboxclient.AsyncTaskRunning,
							})
						default:
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State:    sandboxclient.AsyncTaskCompleted,
								ExitCode: 0,
							})
						}
						return nil
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
					return nil
				}
				mutex.Lock()
				clientsByPodIP[podIP] = clientInstance
				mutex.Unlock()
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:                  kubeClient,
			Scheme:                  scheme,
			InstanceID:              "controller-1",
			SandboxNamespace:        "eval-runner-sandbox",
			ClientFactory:           factory,
			ArtifactSink:            artifacts.NewInMemorySink(),
			MaxTaskSetSetupFailures: 3,
			Now:                     func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:     5,
				PollProgressInterval: 2 * time.Second,
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: boot 5 warm sandboxes in parallel.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		initialSandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(initialSandboxes) != 5 {
			t.Fatalf("turn 1: expected 5 warm sandboxes, got %d", len(initialSandboxes))
		}
		sandboxByID := map[string]sandboxv1beta1.Sandbox{}
		for _, sandbox := range initialSandboxes {
			sandboxByID[sandbox.Annotations[discovery.AnnotationTaskSetSandboxID]] = sandbox
		}

		// Make pods 1..4 ready; leave sandbox 5 without a pod so it stays Booting.
		for index := 1; index <= 4; index++ {
			sandbox := sandboxByID[strconv.Itoa(index)]
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-transient-%d", index), "node-1", fmt.Sprintf("10.0.12.%d", index))
		}

		// Turn 2: start setupCommand on sandboxes 1..4; sandbox 5 remains Booting.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2: %v", err)
		}

		// Turn 3: sandboxes 1, 2, 3 fail setupCommand (consecutiveSetupFailures == 3 == MaxTaskSetSetupFailures),
		// while sandbox 4 is still SettingUp and sandbox 5 is still Booting.
		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3: %v", err)
		}

		var midRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
			t.Fatalf("get mid run: %v", err)
		}
		for _, taskStatus := range midRun.Status.Tasks {
			if taskStatus.Phase != v1alpha1.TaskPhasePending {
				t.Errorf("turn 3: task %s phase = %s, want Pending while sandboxes 4 and 5 are still alive", taskStatus.ID, taskStatus.Phase)
			}
		}
		if len(midRun.Status.TaskSetPools) != 1 {
			t.Fatalf("turn 3: expected 1 pool status, got %+v", midRun.Status.TaskSetPools)
		}
		midPool := midRun.Status.TaskSetPools[0]
		if midPool.ConsecutiveSetupFailures != 3 {
			t.Errorf("turn 3: ConsecutiveSetupFailures = %d, want 3", midPool.ConsecutiveSetupFailures)
		}
		if midPool.NextSandboxSequence != 5 {
			t.Errorf("turn 3: NextSandboxSequence = %d, want 5 (no replacement booted while consecutiveSetupFailures >= max)", midPool.NextSandboxSequence)
		}
		if len(midPool.Sandboxes) != 2 {
			t.Fatalf("turn 3: expected 2 live sandboxes (4 SettingUp, 5 Booting), got %+v", midPool.Sandboxes)
		}
		liveSandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(liveSandboxes) != 2 {
			t.Fatalf("turn 3: expected 2 live sandbox CRs preserved in cluster, got %d", len(liveSandboxes))
		}

		// Now let sandbox 4 succeed setupCommand and make sandbox 5 ready.
		mutex.Lock()
		clientsByPodIP["10.0.12.4"].SetAsyncTaskStatus(sandbox4SetupExecutionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		mutex.Unlock()
		createReadySandboxPodWithNode(t, kubeClient, sandboxByID["5"].Name, "pod-transient-5", "node-1", "10.0.12.5")

		// Turn 4: sandbox 4 finishes setup -> resets ConsecutiveSetupFailures to 0 and starts running tasks.
		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 4: %v", err)
		}
		var recoveredRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &recoveredRun); err != nil {
			t.Fatalf("get recovered run: %v", err)
		}
		if recoveredRun.Status.TaskSetPools[0].ConsecutiveSetupFailures != 0 {
			t.Errorf("turn 4: ConsecutiveSetupFailures = %d, want 0 after sandbox 4 setup succeeded", recoveredRun.Status.TaskSetPools[0].ConsecutiveSetupFailures)
		}

		// Drive remaining turns to Run completion.
		createdPods := map[string]bool{
			sandboxByID["1"].Name: true,
			sandboxByID["2"].Name: true,
			sandboxByID["3"].Name: true,
			sandboxByID["4"].Name: true,
			sandboxByID["5"].Name: true,
		}
		nextIP := 6
		for turn := 5; turn <= 20; turn++ {
			now = now.Add(2 * time.Second)
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			for _, sandbox := range listTaskSetSandboxes(t, kubeClient) {
				if !createdPods[sandbox.Name] {
					createdPods[sandbox.Name] = true
					createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-transient-%d", nextIP), "node-1", fmt.Sprintf("10.0.12.%d", nextIP))
					nextIP++
				}
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Tasks)
		}
		for _, taskStatus := range finalRun.Status.Tasks {
			if taskStatus.Phase != v1alpha1.TaskPhaseCompleted {
				t.Errorf("task %s phase = %s, want Completed", taskStatus.ID, taskStatus.Phase)
			}
		}
		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 remaining sandboxes after completion, got %d", len(remaining))
		}
	})

	t.Run("preserves Busy, Resetting, and Idle sandboxes while draining remaining tasks", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "busy-reset-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{ID: "task-1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "busy-reset-set"},
				{ID: "task-2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "busy-reset-set"},
				{ID: "task-3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "busy-reset-set"},
				{ID: "task-4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "busy-reset-set"},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-busy-reset-live", Namespace: "eval-runner", UID: "uid-busy-reset-live"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var mutex sync.Mutex
		setupExecutionIDsByPodIP := map[string]string{}
		task1ExecutionID := ""
		firstResetExecutionID := ""
		clientsByPodIP := map[string]*sandboxclient.FakeClient{}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{
					ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
						if filePath == "/out/results.json" {
							return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
						}
						return nil, fmt.Errorf("not found: %s", filePath)
					},
				}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					mutex.Lock()
					defer mutex.Unlock()
					switch {
					case slices.Equal(cfg.Command, []string{"./setup.sh"}):
						setupExecutionIDsByPodIP[podIP] = executionID
						if podIP == "10.0.13.4" {
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State:    sandboxclient.AsyncTaskCompleted,
								ExitCode: 0,
							})
						} else {
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State: sandboxclient.AsyncTaskRunning,
							})
						}
					case slices.Equal(cfg.Command, []string{"./run.sh", "task-1"}):
						task1ExecutionID = executionID
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State: sandboxclient.AsyncTaskRunning,
						})
					case slices.Equal(cfg.Command, []string{"./reset.sh"}):
						if firstResetExecutionID == "" {
							firstResetExecutionID = executionID
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State: sandboxclient.AsyncTaskRunning,
							})
						} else {
							clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
								State:    sandboxclient.AsyncTaskCompleted,
								ExitCode: 0,
							})
						}
					default:
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State:    sandboxclient.AsyncTaskCompleted,
							ExitCode: 0,
						})
					}
					return nil
				}
				mutex.Lock()
				clientsByPodIP[podIP] = clientInstance
				mutex.Unlock()
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:                  kubeClient,
			Scheme:                  scheme,
			InstanceID:              "controller-1",
			SandboxNamespace:        "eval-runner-sandbox",
			ClientFactory:           factory,
			ArtifactSink:            artifacts.NewInMemorySink(),
			MaxTaskSetSetupFailures: 3,
			Now:                     func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:     4,
				PollProgressInterval: 2 * time.Second,
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: boot 4 warm sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		initialSandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(initialSandboxes) != 4 {
			t.Fatalf("turn 1: expected 4 warm sandboxes, got %d", len(initialSandboxes))
		}
		for _, sandbox := range initialSandboxes {
			sandboxID := sandbox.Annotations[discovery.AnnotationTaskSetSandboxID]
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, "pod-busy-reset-"+sandboxID, "node-1", "10.0.13."+sandboxID)
		}

		// Turn 2: start setupCommand on all 4 sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2: %v", err)
		}

		// Turn 3: sandbox 4 finishes setup and starts task-1 (Busy); sandboxes 1, 2, 3 still SettingUp.
		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3: %v", err)
		}
		if task1ExecutionID == "" {
			t.Fatalf("turn 3: expected task-1 started on sandbox 4")
		}

		// Now fail setupCommand on sandboxes 1, 2, 3 while sandbox 4 is Busy on task-1.
		mutex.Lock()
		for _, podIP := range []string{"10.0.13.1", "10.0.13.2", "10.0.13.3"} {
			clientsByPodIP[podIP].SetAsyncTaskStatus(setupExecutionIDsByPodIP[podIP], sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 2,
				Stderr:   "late setup failure\n",
			})
		}
		mutex.Unlock()

		// Turn 4: consecutiveSetupFailures reaches 3 while sandbox 4 is Busy.
		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 4: %v", err)
		}
		var turn4Run v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &turn4Run); err != nil {
			t.Fatalf("get turn 4 run: %v", err)
		}
		if turn4Run.Status.TaskSetPools[0].ConsecutiveSetupFailures != 3 {
			t.Fatalf("turn 4: ConsecutiveSetupFailures = %d, want 3", turn4Run.Status.TaskSetPools[0].ConsecutiveSetupFailures)
		}
		if turn4Run.Status.Tasks[0].Phase != v1alpha1.TaskPhaseRunning {
			t.Errorf("turn 4: task-1 phase = %s, want Running", turn4Run.Status.Tasks[0].Phase)
		}
		for _, taskStatus := range turn4Run.Status.Tasks[1:] {
			if taskStatus.Phase != v1alpha1.TaskPhasePending {
				t.Errorf("turn 4: task %s phase = %s, want Pending while sandbox 4 is Busy", taskStatus.ID, taskStatus.Phase)
			}
		}

		// Complete task-1 -> Turn 5 transitions sandbox 4 into Resetting while consecutiveSetupFailures is still 3.
		mutex.Lock()
		clientsByPodIP["10.0.13.4"].SetAsyncTaskStatus(task1ExecutionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		mutex.Unlock()

		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 5: %v", err)
		}
		var turn5Run v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &turn5Run); err != nil {
			t.Fatalf("get turn 5 run: %v", err)
		}
		if len(turn5Run.Status.TaskSetPools[0].Sandboxes) != 1 || turn5Run.Status.TaskSetPools[0].Sandboxes[0].State != v1alpha1.TaskSetSandboxStateResetting {
			t.Fatalf("turn 5: expected sandbox 4 preserved in Resetting state, got %+v", turn5Run.Status.TaskSetPools[0].Sandboxes)
		}
		for _, taskStatus := range turn5Run.Status.Tasks[1:] {
			if taskStatus.Phase != v1alpha1.TaskPhasePending {
				t.Errorf("turn 5: task %s phase = %s, want Pending while sandbox 4 is Resetting", taskStatus.ID, taskStatus.Phase)
			}
		}

		// Complete reset -> sandbox 4 becomes Idle, leases remaining tasks, and completes the entire Run.
		mutex.Lock()
		clientsByPodIP["10.0.13.4"].SetAsyncTaskStatus(firstResetExecutionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})
		mutex.Unlock()

		for turn := 6; turn <= 20; turn++ {
			now = now.Add(2 * time.Second)
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Tasks)
		}
		for _, taskStatus := range finalRun.Status.Tasks {
			if taskStatus.Phase != v1alpha1.TaskPhaseCompleted {
				t.Errorf("task %s phase = %s, want Completed", taskStatus.ID, taskStatus.Phase)
			}
		}
		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 remaining sandboxes after completion, got %d", len(remaining))
		}
	})

	t.Run("fails remaining pending tasks once all parallel sandboxes fail setup", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "persistent-fail-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup-broken.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{ID: "task-1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "persistent-fail-set"},
				{ID: "task-2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "persistent-fail-set"},
				{ID: "task-3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "persistent-fail-set"},
				{ID: "task-4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "persistent-fail-set"},
				{ID: "task-5", Spec: "eval.py@5", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-5"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "persistent-fail-set"},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-parallel-persistent", Namespace: "eval-runner", UID: "uid-parallel-persistent"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var mutex sync.Mutex
		sandbox4SetupExecutionID := ""
		clientsByPodIP := map[string]*sandboxclient.FakeClient{}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					mutex.Lock()
					defer mutex.Unlock()
					if podIP == "10.0.14.4" {
						sandbox4SetupExecutionID = executionID
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State: sandboxclient.AsyncTaskRunning,
						})
					} else {
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State:    sandboxclient.AsyncTaskCompleted,
							ExitCode: 1,
							Stderr:   "persistent setup failure\n",
						})
					}
					return nil
				}
				mutex.Lock()
				clientsByPodIP[podIP] = clientInstance
				mutex.Unlock()
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:                  kubeClient,
			Scheme:                  scheme,
			InstanceID:              "controller-1",
			SandboxNamespace:        "eval-runner-sandbox",
			ClientFactory:           factory,
			ArtifactSink:            artifacts.NewInMemorySink(),
			MaxTaskSetSetupFailures: 3,
			Now:                     func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:     4,
				PollProgressInterval: 2 * time.Second,
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: boot 4 warm sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		for _, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			sandboxID := sandbox.Annotations[discovery.AnnotationTaskSetSandboxID]
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, "pod-persist-"+sandboxID, "node-1", "10.0.14."+sandboxID)
		}

		// Turn 2: start setupCommand on all 4 sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2: %v", err)
		}

		// Turn 3: sandboxes 1, 2, 3 fail setup while sandbox 4 is still SettingUp -> tasks must remain Pending.
		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3: %v", err)
		}
		var midRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
			t.Fatalf("get mid run: %v", err)
		}
		for _, taskStatus := range midRun.Status.Tasks {
			if taskStatus.Phase != v1alpha1.TaskPhasePending {
				t.Errorf("turn 3: task %s phase = %s, want Pending while sandbox 4 is still SettingUp", taskStatus.ID, taskStatus.Phase)
			}
		}
		if len(listTaskSetSandboxes(t, kubeClient)) != 1 {
			t.Fatalf("turn 3: expected sandbox 4 still alive in cluster")
		}

		// Now sandbox 4 also fails setup -> no live sandboxes remain, so all pending tasks must fail cleanly.
		mutex.Lock()
		clientsByPodIP["10.0.14.4"].SetAsyncTaskStatus(sandbox4SetupExecutionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 1,
			Stderr:   "persistent setup failure\n",
		})
		mutex.Unlock()

		for turn := 4; turn <= 6; turn++ {
			now = now.Add(2 * time.Second)
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseFailed {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseFailed {
			t.Fatalf("Run phase = %s, want Failed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Tasks)
		}
		for _, taskStatus := range finalRun.Status.Tasks {
			if taskStatus.Phase != v1alpha1.TaskPhaseFailed {
				t.Errorf("task %s phase = %s, want Failed", taskStatus.ID, taskStatus.Phase)
			}
			if !strings.Contains(taskStatus.Message, "persistent setup failure") {
				t.Errorf("task %s message = %q, want substring %q", taskStatus.ID, taskStatus.Message, "persistent setup failure")
			}
		}
		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 remaining sandboxes after exhaustion, got %d", len(remaining))
		}
		if len(finalRun.Status.TaskSetPools) != 1 || finalRun.Status.TaskSetPools[0].ConsecutiveSetupFailures != 4 {
			t.Errorf("expected ConsecutiveSetupFailures=4, got %+v", finalRun.Status.TaskSetPools)
		}
	})
}

func TestTaskSetPool_MaxSandboxesCapsWarmPoolAndReusesSequentially(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

	intPtr := func(value int) *int { return &value }

	buildManifest := func(maxSandboxes *int) *v1alpha1.Manifest {
		return &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "capped-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					MaxSandboxes: maxSandboxes,
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{ID: "t1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "t1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "capped-set"},
				{ID: "t2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "t2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "capped-set"},
				{ID: "t3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "t3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "capped-set"},
				{ID: "t4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "t4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "capped-set"},
				{ID: "t5", Spec: "eval.py@5", Image: "suite-runner:v1", Command: []string{"./run.sh", "t5"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "capped-set"},
				{ID: "t6", Spec: "eval.py@6", Image: "suite-runner:v1", Command: []string{"./run.sh", "t6"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, TaskSet: "capped-set"},
			},
		}
	}

	t.Run("caps warm pool below maxParallelTasks and reuses warm sandboxes across all tasks", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-max-sandboxes-2", Namespace: "eval-runner", UID: "uid-max-sb-2"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var mutex sync.Mutex
		setupByPod := map[string]int{}
		tasksByPod := map[string][]string{}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{
					ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
						if filePath == "/out/results.json" {
							return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
						}
						return nil, fmt.Errorf("not found: %s", filePath)
					},
				}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					mutex.Lock()
					defer mutex.Unlock()
					if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
						setupByPod[podIP]++
					} else if len(cfg.Command) == 2 && cfg.Command[0] == "./run.sh" {
						tasksByPod[podIP] = append(tasksByPod[podIP], cfg.Command[1])
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
					return nil
				}
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			ClientFactory:    factory,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 8},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, buildManifest(intPtr(2)))
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: should boot min(maxSandboxes=2, maxParallel=8, pending=6) = 2 warm sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 2 {
			t.Fatalf("expected 2 warm sandboxes for maxSandboxes=2 (maxParallelTasks=8), got %d", len(sandboxes))
		}
		for i, sandbox := range sandboxes {
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-cap-%d", i), "node-1", fmt.Sprintf("10.0.20.%d", i+1))
		}

		for turn := 2; turn <= 25; turn++ {
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			if activeCount := len(listTaskSetSandboxes(t, kubeClient)); activeCount > 2 {
				t.Fatalf("turn %d: active warm sandboxes = %d, exceeded maxSandboxes=2", turn, activeCount)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if len(setupByPod) != 2 || setupByPod["10.0.20.1"] != 1 || setupByPod["10.0.20.2"] != 1 {
			t.Errorf("expected setupCommand once per warm sandbox (2 total), got %v", setupByPod)
		}
		totalExecuted := len(tasksByPod["10.0.20.1"]) + len(tasksByPod["10.0.20.2"])
		if totalExecuted != 6 {
			t.Errorf("expected all 6 tasks executed across the 2 warm sandboxes, got %v", tasksByPod)
		}
		if len(listTaskSetSandboxes(t, kubeClient)) != 0 {
			t.Errorf("expected 0 remaining warm sandboxes after drain")
		}
	})

	t.Run("maxSandboxes larger than maxParallelTasks is still capped by maxParallelTasks", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-max-sandboxes-10", Namespace: "eval-runner", UID: "uid-max-sb-10"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 3},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, buildManifest(intPtr(10)))
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 3 {
			t.Fatalf("expected 3 warm sandboxes (capped by maxParallelTasks=3), got %d", len(sandboxes))
		}
	})

	t.Run("replaces torn-down warm sandbox without exceeding maxSandboxes", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-max-sandboxes-replace", Namespace: "eval-runner", UID: "uid-max-sb-replace"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					if slices.Equal(cfg.Command, []string{"./setup.sh"}) {
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State:    sandboxclient.AsyncTaskCompleted,
							ExitCode: 0,
						})
					} else {
						clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
							State: sandboxclient.AsyncTaskRunning,
						})
					}
					return nil
				}
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			ClientFactory:    factory,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelTasks: 8},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, buildManifest(intPtr(2)))
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: boot 2 warm sandboxes up to maxSandboxes=2.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 2 {
			t.Fatalf("turn 1: expected 2 warm sandboxes, got %d", len(sandboxes))
		}
		for i, sandbox := range sandboxes {
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-rep-%d", i), "node-1", fmt.Sprintf("10.0.22.%d", i+1))
		}

		// Turns 2-3: both warm sandboxes complete setup and lease tasks (Busy).
		for turn := 2; turn <= 3; turn++ {
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
		}

		// Simulate one Busy sandbox disappearing externally and advance past grace period.
		if err := kubeClient.Delete(t.Context(), &sandboxes[0]); err != nil {
			t.Fatalf("delete sandbox: %v", err)
		}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 4 (record missing): %v", err)
		}
		now = now.Add(2 * time.Minute)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 5 (teardown and replace): %v", err)
		}
		sandboxesAfter := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxesAfter) != 2 {
			t.Fatalf("turn 5: expected 2 warm sandboxes after replacement (never exceeding maxSandboxes=2), got %d", len(sandboxesAfter))
		}
	})
}

func TestTaskSetPool_MaxParallelKindSandboxes(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)

	intPtr := func(value int) *int { return &value }
	kindResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeKindCluster},
	}
	plainResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
	}

	buildKindManifest := func(maxSandboxes *int) *v1alpha1.Manifest {
		return &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "kind-set",
					Image:        "kube-agents:v1",
					Resources:    kindResources,
					SetupCommand: []string{"./setup-kind.sh"},
					MaxSandboxes: maxSandboxes,
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{ID: "k1", Spec: "eval.py@1", Image: "kube-agents:v1", Command: []string{"./run.sh", "k1"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "k2", Spec: "eval.py@2", Image: "kube-agents:v1", Command: []string{"./run.sh", "k2"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "k3", Spec: "eval.py@3", Image: "kube-agents:v1", Command: []string{"./run.sh", "k3"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "k4", Spec: "eval.py@4", Image: "kube-agents:v1", Command: []string{"./run.sh", "k4"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "k5", Spec: "eval.py@5", Image: "kube-agents:v1", Command: []string{"./run.sh", "k5"}, Resources: kindResources, TaskSet: "kind-set"},
			},
		}
	}

	t.Run("caps kind-cluster taskSet without maxSandboxes and reuses warm sandboxes until completion", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-kind-cap", Namespace: "eval-runner", UID: "uid-kind-cap"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		var mutex sync.Mutex
		setupByPod := map[string]int{}
		tasksByPod := map[string][]string{}

		factory := &perPodSandboxClientFactory{
			onNew: func(podIP string) *sandboxclient.FakeClient {
				clientInstance := &sandboxclient.FakeClient{
					ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
						if filePath == "/out/results.json" {
							return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
						}
						return nil, fmt.Errorf("not found: %s", filePath)
					},
				}
				clientInstance.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					mutex.Lock()
					defer mutex.Unlock()
					if slices.Equal(cfg.Command, []string{"./setup-kind.sh"}) {
						setupByPod[podIP]++
					} else if len(cfg.Command) == 2 && cfg.Command[0] == "./run.sh" {
						tasksByPod[podIP] = append(tasksByPod[podIP], cfg.Command[1])
					}
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 0,
					})
					return nil
				}
				return clientInstance
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			ClientFactory:    factory,
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:         8,
				MaxParallelKindSandboxes: 2,
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, buildKindManifest(nil))
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 2 {
			t.Fatalf("expected 2 warm kind sandboxes for maxParallelKindSandboxes=2, got %d", len(sandboxes))
		}
		for i, sandbox := range sandboxes {
			createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-kind-%d", i), "node-kind-1", fmt.Sprintf("10.0.21.%d", i+1))
		}

		for turn := 2; turn <= 25; turn++ {
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn %d: %v", turn, err)
			}
			if activeCount := len(listTaskSetSandboxes(t, kubeClient)); activeCount > 2 {
				t.Fatalf("turn %d: active kind warm sandboxes = %d, exceeded maxParallelKindSandboxes=2", turn, activeCount)
			}
			var updated v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
				t.Fatalf("get run: %v", err)
			}
			if updated.Status.Phase == v1alpha1.RunPhaseCompleted {
				break
			}
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("get final run: %v", err)
		}
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}
		if len(setupByPod) != 2 || setupByPod["10.0.21.1"] != 1 || setupByPod["10.0.21.2"] != 1 {
			t.Errorf("expected setupCommand once per warm kind sandbox (2 total), got %v", setupByPod)
		}
		totalExecuted := len(tasksByPod["10.0.21.1"]) + len(tasksByPod["10.0.21.2"])
		if totalExecuted != 5 {
			t.Errorf("expected all 5 kind tasks executed across the 2 warm sandboxes, got %v", tasksByPod)
		}
		if len(listTaskSetSandboxes(t, kubeClient)) != 0 {
			t.Errorf("expected 0 remaining warm kind sandboxes after drain")
		}
	})

	t.Run("stricter of maxSandboxes and maxParallelKindSandboxes wins", func(t *testing.T) {
		testCases := []struct {
			name                     string
			maxSandboxes             *int
			maxParallelKindSandboxes int
			wantBooted               int
		}{
			{
				name:                     "manifest maxSandboxes stricter than cluster kind cap",
				maxSandboxes:             intPtr(1),
				maxParallelKindSandboxes: 4,
				wantBooted:               1,
			},
			{
				name:                     "cluster kind cap stricter than manifest maxSandboxes",
				maxSandboxes:             intPtr(5),
				maxParallelKindSandboxes: 2,
				wantBooted:               2,
			},
		}

		for _, tc := range testCases {
			t.Run(tc.name, func(t *testing.T) {
				run := &v1alpha1.Run{
					ObjectMeta: metav1.ObjectMeta{Name: "run-kind-strict", Namespace: "eval-runner", UID: "uid-kind-strict"},
					Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
					Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
				}
				kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
				reconciler := &RunReconciler{
					Client:           kubeClient,
					Scheme:           scheme,
					InstanceID:       "controller-1",
					SandboxNamespace: "eval-runner-sandbox",
					SandboxClient:    &sandboxclient.FakeClient{},
					ArtifactSink:     artifacts.NewInMemorySink(),
					Now:              func() time.Time { return now },
					Config: ClusterConfig{
						MaxParallelTasks:         8,
						MaxParallelKindSandboxes: tc.maxParallelKindSandboxes,
					},
				}
				reconciler.SetCachedManifest(run.Namespace, run.Name, buildKindManifest(tc.maxSandboxes))
				req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

				if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
					t.Fatalf("reconcile: %v", err)
				}
				sandboxes := listTaskSetSandboxes(t, kubeClient)
				if len(sandboxes) != tc.wantBooted {
					t.Fatalf("booted warm sandboxes = %d, want %d", len(sandboxes), tc.wantBooted)
				}
			})
		}
	})

	t.Run("non-kind taskSets and standalone tasks use remaining slots when kind cap is reached", func(t *testing.T) {
		mixedManifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name:         "kind-set",
					Image:        "kube-agents:v1",
					Resources:    kindResources,
					SetupCommand: []string{"./setup-kind.sh"},
				},
				{
					Name:         "plain-set",
					Image:        "plain-runner:v1",
					Resources:    plainResources,
					SetupCommand: []string{"./setup-plain.sh"},
				},
			},
			Tasks: []v1alpha1.ManifestTask{
				{ID: "k1", Spec: "eval.py@k1", Image: "kube-agents:v1", Command: []string{"./run.sh", "k1"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "k2", Spec: "eval.py@k2", Image: "kube-agents:v1", Command: []string{"./run.sh", "k2"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "k3", Spec: "eval.py@k3", Image: "kube-agents:v1", Command: []string{"./run.sh", "k3"}, Resources: kindResources, TaskSet: "kind-set"},
				{ID: "p1", Spec: "eval.py@p1", Image: "plain-runner:v1", Command: []string{"./run.sh", "p1"}, Resources: plainResources, TaskSet: "plain-set"},
				{ID: "p2", Spec: "eval.py@p2", Image: "plain-runner:v1", Command: []string{"./run.sh", "p2"}, Resources: plainResources, TaskSet: "plain-set"},
				{ID: "standalone-kind", Spec: "eval.py@sk", Image: "kube-agents:v1", Command: []string{"./run.sh", "sk"}, Resources: kindResources},
				{ID: "standalone-plain", Spec: "eval.py@sp", Image: "plain-runner:v1", Command: []string{"./run.sh", "sp"}, Resources: plainResources},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-mixed-kind-cap", Namespace: "eval-runner", UID: "uid-mixed-kind-cap"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:         4,
				MaxParallelKindSandboxes: 1,
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, mixedManifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("reconcile: %v", err)
		}

		// Expect: 1 kind-set warm sandbox + 2 plain-set warm sandboxes + 1 standalone-plain sandbox = 4 total (and standalone-kind stays Pending).
		taskSetSandboxes := listTaskSetSandboxes(t, kubeClient)
		byTaskSet := map[string]int{}
		for _, sandbox := range taskSetSandboxes {
			byTaskSet[sandbox.Annotations[discovery.AnnotationTaskSetName]]++
		}
		if byTaskSet["kind-set"] != 1 {
			t.Errorf("kind-set warm sandboxes = %d, want 1", byTaskSet["kind-set"])
		}
		if byTaskSet["plain-set"] != 2 {
			t.Errorf("plain-set warm sandboxes = %d, want 2", byTaskSet["plain-set"])
		}

		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("get run: %v", err)
		}
		phaseByTask := map[string]v1alpha1.TaskPhase{}
		for _, taskStatus := range updatedRun.Status.Tasks {
			phaseByTask[taskStatus.ID] = taskStatus.Phase
		}
		if phaseByTask["standalone-kind"] != v1alpha1.TaskPhasePending {
			t.Errorf("standalone-kind phase = %s, want Pending (kind cap exhausted)", phaseByTask["standalone-kind"])
		}
		if phaseByTask["standalone-plain"] != v1alpha1.TaskPhaseRunning {
			t.Errorf("standalone-plain phase = %s, want Running", phaseByTask["standalone-plain"])
		}
	})

	t.Run("accounts for active kind-cluster sandboxes owned by other Runs in the sandbox namespace", func(t *testing.T) {
		otherRunKindSandbox1 := &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "other-run-kind-1",
				Namespace: "eval-runner-sandbox",
				Labels: map[string]string{
					discovery.LabelRunName:      "other-run",
					discovery.LabelRunNamespace: "eval-runner",
					discovery.LabelRole:         discovery.RoleTaskSet,
				},
			},
			Spec: sandboxv1beta1.SandboxSpec{
				SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
					PodTemplate: sandboxv1beta1.PodTemplate{
						Spec: corev1.PodSpec{
							NodeSelector: map[string]string{
								discovery.KindNodeSelectorLabel: "true",
							},
						},
					},
				},
			},
		}
		otherRunKindSandbox2 := otherRunKindSandbox1.DeepCopy()
		otherRunKindSandbox2.Name = "other-run-kind-2"

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-second-kind", Namespace: "eval-runner", UID: "uid-second-kind"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run, otherRunKindSandbox1, otherRunKindSandbox2).
			WithStatusSubresource(run).
			Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     artifacts.NewInMemorySink(),
			Now:              func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelTasks:         8,
				MaxParallelKindSandboxes: 3,
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, buildKindManifest(nil))
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}

		// Other run holds 2 kind sandboxes out of cap 3, so this run should boot only 1.
		var ownSandboxes sandboxv1beta1.SandboxList
		if err := kubeClient.List(t.Context(), &ownSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
			discovery.LabelRunName:      run.Name,
			discovery.LabelRunNamespace: run.Namespace,
			discovery.LabelRole:         discovery.RoleTaskSet,
		}); err != nil {
			t.Fatalf("list own sandboxes: %v", err)
		}
		if len(ownSandboxes.Items) != 1 {
			t.Fatalf("own warm kind sandboxes = %d, want 1 (cap=3, otherRun=2)", len(ownSandboxes.Items))
		}

		// Once other-run finishes and deletes its 2 kind sandboxes, this run can scale up to 3.
		if err := kubeClient.Delete(t.Context(), otherRunKindSandbox1); err != nil {
			t.Fatalf("delete other sandbox 1: %v", err)
		}
		if err := kubeClient.Delete(t.Context(), otherRunKindSandbox2); err != nil {
			t.Fatalf("delete other sandbox 2: %v", err)
		}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2: %v", err)
		}
		ownSandboxes = sandboxv1beta1.SandboxList{}
		if err := kubeClient.List(t.Context(), &ownSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
			discovery.LabelRunName:      run.Name,
			discovery.LabelRunNamespace: run.Namespace,
			discovery.LabelRole:         discovery.RoleTaskSet,
		}); err != nil {
			t.Fatalf("list own sandboxes after release: %v", err)
		}
		if len(ownSandboxes.Items) != 3 {
			t.Fatalf("own warm kind sandboxes after release = %d, want 3", len(ownSandboxes.Items))
		}
	})
}
