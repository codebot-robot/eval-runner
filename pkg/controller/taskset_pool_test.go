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
	"fmt"
	"slices"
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
	if reconciler.isServicePortalPodBound(types.UID("pod-portal-uid")) {
		t.Errorf("expected pod-portal-uid unmarked after warm sandbox teardown")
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
