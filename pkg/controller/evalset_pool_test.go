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
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-logr/logr/funcr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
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
		discovery.LabelRole: discovery.RoleEvalSet,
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
		EvalSets: []v1alpha1.ManifestEvalSet{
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
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@t1",
				Image:     "suite-runner:v1",
				Workdir:   "evals/suite",
				Command:   []string{"./run-task.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "kind-suite",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@t2",
				Image:     "suite-runner:v1",
				Workdir:   "evals/suite",
				Command:   []string{"./run-task.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "kind-suite",
			},
			{
				ID:        "task-3",
				Spec:      "eval.py@t3",
				Image:     "suite-runner:v1",
				Workdir:   "evals/suite",
				Command:   []string{"./run-task.sh", "task-3"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "kind-suite",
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

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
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
			MaxParallelEvals:     1,
			PollProgressInterval: 2 * time.Second,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: initializes tasks and boots exactly 1 warm sandbox (maxParallelEvals=1).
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
	if sandboxes[0].Annotations[discovery.AnnotationEvalSetFingerprint] == "" {
		t.Fatalf("expected %s annotation on warm evalSet sandbox", discovery.AnnotationEvalSetFingerprint)
	}
	authSecretKey := types.NamespacedName{
		Namespace: run.Namespace,
		Name:      discovery.EvalSetAuthSecretNameForSandbox(warmSandboxName),
	}
	var liveAuthSecret corev1.Secret
	if err := kubeClient.Get(t.Context(), authSecretKey, &liveAuthSecret); err != nil {
		t.Fatalf("expected sandbox-keyed auth secret %s to exist: %v", authSecretKey.Name, err)
	}
	if len(liveAuthSecret.OwnerReferences) != 0 {
		t.Errorf("expected warm evalSet auth secret to omit Run OwnerReferences, got %+v", liveAuthSecret.OwnerReferences)
	}
	tlsSecretKey := types.NamespacedName{
		Namespace: "eval-runner-sandbox",
		Name:      pki.ServerSecretName(warmSandboxName),
	}
	if err := kubeClient.Get(t.Context(), tlsSecretKey, &corev1.Secret{}); err != nil {
		t.Fatalf("expected server TLS secret %s to exist: %v", tlsSecretKey.Name, err)
	}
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
		t.Fatalf("Run phase = %s, want Completed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Evals)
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
	for _, taskStatus := range finalRun.Status.Evals {
		if taskStatus.Phase != v1alpha1.EvalPhaseCompleted {
			t.Errorf("task %s phase = %s, want Completed (msg: %s)", taskStatus.ID, taskStatus.Phase, taskStatus.Message)
		}
		if len(taskStatus.Artifacts) != 1 || taskStatus.Artifacts[0].Name != taskStatus.ID+".log" {
			t.Errorf("task %s artifacts = %+v, want single isolated artifact %s.log", taskStatus.ID, taskStatus.Artifacts, taskStatus.ID)
		}
	}

	// Verify warm sandbox, auth secret, and TLS cert secret were cleaned up on drain/completion.
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected 0 remaining warm sandboxes after drain, got %d", len(remaining))
	}
	var authSecret corev1.Secret
	if err := kubeClient.Get(t.Context(), authSecretKey, &authSecret); err == nil {
		t.Errorf("expected evalSet auth secret %s to be deleted after drain", authSecretKey.Name)
	}
	if err := kubeClient.Get(t.Context(), tlsSecretKey, &corev1.Secret{}); err == nil {
		t.Errorf("expected evalSet TLS cert secret %s to be deleted after drain", tlsSecretKey.Name)
	}
}

func TestTaskSetPool_SetupFailureBoundedRetriesAndFailsRemainingTasks(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "broken-setup",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup-fail.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-a.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "broken-setup",
			},
			{
				ID:        "task-b",
				Spec:      "eval.py@b",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-b.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "broken-setup",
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
		ArtifactSink:            &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		MaxEvalSetSetupFailures: 2,
		Now:                     func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelEvals:     1,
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
		t.Fatalf("Run phase = %s, want Failed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Evals)
	}
	if setupAttempts != 2 {
		t.Errorf("setupAttempts = %d, want 2 (bounded by MaxEvalSetSetupFailures)", setupAttempts)
	}
	if taskAttempts != 0 {
		t.Errorf("taskAttempts = %d, want 0 (tasks should never run after setup failure)", taskAttempts)
	}
	for _, taskStatus := range finalRun.Status.Evals {
		if taskStatus.Phase != v1alpha1.EvalPhaseFailed {
			t.Errorf("task %s phase = %s, want Failed", taskStatus.ID, taskStatus.Phase)
		}
		if !strings.Contains(taskStatus.Message, "kind cluster bootstrap exploded") {
			t.Errorf("task %s message = %q, want it to include setup failure stderr", taskStatus.ID, taskStatus.Message)
		}
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected 0 remaining warm sandboxes after setup failure exhaustion, got %d", len(remaining))
	}
	if len(finalRun.Status.EvalSetPools) != 1 {
		t.Fatalf("expected 1 TaskSetPoolStatus entry, got %+v", finalRun.Status.EvalSetPools)
	}
	poolStatus := finalRun.Status.EvalSetPools[0]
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
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:                "slow-setup",
				Image:               "suite-runner:v1",
				Resources:           []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand:        []string{"./slow-setup.sh"},
				SetupTimeoutSeconds: ptr.To(30),
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "slow-setup",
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
		ArtifactSink:            &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		MaxEvalSetSetupFailures: 1,
		Now:                     func() time.Time { return now },
		Config:                  ClusterConfig{MaxParallelEvals: 1},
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
	if updated.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("task phase = %s, want Failed", updated.Status.Evals[0].Phase)
	}
	if !strings.Contains(updated.Status.Evals[0].Message, "setupCommand timed out") {
		t.Errorf("task message = %q, want setupCommand timed out", updated.Status.Evals[0].Message)
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected timed-out warm sandbox to be deleted, found %d", len(remaining))
	}
}

func TestTaskSetPool_ResetFailureReplacesUnhealthySandbox(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "reset-suite",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
				ResetCommand: []string{"./reset.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "reset-suite",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@2",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "reset-suite",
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
					var exitCode int32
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
					var exitCode int32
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1},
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
	if finalRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
		t.Errorf("task-1 phase = %s, want Failed", finalRun.Status.Evals[0].Phase)
	}
	if finalRun.Status.Evals[1].Phase != v1alpha1.EvalPhaseCompleted {
		t.Errorf("task-2 phase = %s, want Completed", finalRun.Status.Evals[1].Phase)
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
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:      "fast-set",
				Image:     "suite-runner:v1",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "set-task-1",
				Spec:      "eval.py@set1",
				Image:     "suite-runner:v1",
				Command:   []string{"./set-task.sh", "1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "fast-set",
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 3},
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
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "deadline-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "deadline-set",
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1},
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
		if len(updated.Status.EvalSetPools) != 1 {
			t.Fatalf("expected 1 TaskSetPoolStatus entry, got %+v", updated.Status.EvalSetPools)
		}
		if len(updated.Status.EvalSetPools[0].Sandboxes) != 0 {
			t.Errorf("expected TaskSetPools[0].Sandboxes cleared on execution deadline, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
		}
	})

	t.Run("run deletion cleans up warm sandboxes and secrets", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "delete-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "delete-set",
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1},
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
		deletedSandboxName := discovery.EvalSetSandboxNameForRun(run.Name, "delete-set", "1")
		var authSecret corev1.Secret
		authSecretKey := types.NamespacedName{
			Namespace: run.Namespace,
			Name:      discovery.EvalSetAuthSecretNameForSandbox(deletedSandboxName),
		}
		if err := kubeClient.Get(t.Context(), authSecretKey, &authSecret); err == nil {
			t.Errorf("expected evalSet auth secret %s deleted on Run deletion", authSecretKey.Name)
		}
		tlsSecretKey := types.NamespacedName{
			Namespace: "eval-runner-sandbox",
			Name:      pki.ServerSecretName(deletedSandboxName),
		}
		if err := kubeClient.Get(t.Context(), tlsSecretKey, &corev1.Secret{}); err == nil {
			t.Errorf("expected evalSet TLS cert secret %s deleted on Run deletion", tlsSecretKey.Name)
		}
	})
}

func TestTaskSetPool_ServicePortalKindBootstrapAndImageRegistry(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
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
		Evals: []v1alpha1.ManifestEval{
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
				EvalSet: "kind-portal-set",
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

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, modelCredentialSecret).WithStatusSubresource(run, &appsv1.Deployment{}).Build()
	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		ControllerNamespace: "eval-runner",
		SandboxNamespace:    "eval-runner-sandbox",
		SandboxClient:       podClient,
		ServicePortalClient: servicePortalClient,
		ArtifactSink:        &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:                 func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelEvals: 1,
			ServicePortal: ServicePortalOptions{
				AllowedHosts:                 []string{"api.openai.com"},
				ServicePortalsNamespace:      "service-portals",
				RegistryServicePortalEnabled: true,
			},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Cold start: reconciles per-repo registry Deployment and defers warm sandbox boot until ready.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("cold start turn: %v", err)
	}
	if sandboxes := listTaskSetSandboxes(t, kubeClient); len(sandboxes) != 0 {
		t.Fatalf("expected 0 warm sandboxes while registry Deployment is unready, got %d", len(sandboxes))
	}
	var registryDeployments appsv1.DeploymentList
	if err := kubeClient.List(t.Context(), &registryDeployments, client.InNamespace("service-portals")); err != nil || len(registryDeployments.Items) != 1 {
		t.Fatalf("expected 1 registry Deployment in service-portals, got %d (err=%v)", len(registryDeployments.Items), err)
	}
	registryDeployments.Items[0].Status.ReadyReplicas = 1
	if err := kubeClient.Status().Update(t.Context(), &registryDeployments.Items[0]); err != nil {
		t.Fatalf("mark registry Deployment ready: %v", err)
	}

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
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "prebuilt-set",
				Image:        "suite-runner:v1",
				Prebuild:     "build-stack",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Prebuild:  "build-stack",
				Command:   []string{"./run-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "prebuilt-set",
			},
		},
	}

	// Simulate Run already past prebuild completion, interrupted mid-task by a controller restart
	// with a stale RoleTaskSet sandbox from old-controller-instance.
	staleSandbox := discovery.BuildEvalSetSandbox(
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart", Namespace: "eval-runner", UID: "uid-restart"},
		},
		"prebuilt-set",
		"9",
		discovery.EvalSandboxConfig{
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
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseRunning,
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1},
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
	if afterRestart.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("task-1 phase = %s, want Pending after controller restart", afterRestart.Status.Evals[0].Phase)
	}
	if afterRestart.Status.Evals[0].Restarts != 1 || afterRestart.Status.Evals[0].FailureAttempts != 0 {
		t.Errorf("expected Restarts=1 FailureAttempts=0 after controller restart, got Restarts=%d FailureAttempts=%d",
			afterRestart.Status.Evals[0].Restarts, afterRestart.Status.Evals[0].FailureAttempts)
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
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "crash-set",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "crash-set",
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1},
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
	if finalRun.Status.Evals[0].Restarts != 1 || finalRun.Status.Evals[0].FailureAttempts != 1 {
		t.Errorf("expected Restarts=1 FailureAttempts=1 after pod crash, got Restarts=%d FailureAttempts=%d",
			finalRun.Status.Evals[0].Restarts, finalRun.Status.Evals[0].FailureAttempts)
	}
}

func TestTaskSetPool_ParallelPoolScalesUpToMaxParallelAndSpecTaskSubset(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "parallel-set",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "t1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "t1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-set"},
			{ID: "t2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "t2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-set"},
			{ID: "t3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "t3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-set"},
			{ID: "t4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "t4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-set"},
		},
	}

	t.Run("caps warm pool at maxParallelEvals and reuses both sandboxes", func(t *testing.T) {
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 2},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: should boot min(maxParallel=2, pending=4) = 2 warm sandboxes.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 2 {
			t.Fatalf("expected 2 warm sandboxes for maxParallelEvals=2, got %d", len(sandboxes))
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
				Evals: []string{"t2"},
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 4},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1: %v", err)
		}
		sandboxes := listTaskSetSandboxes(t, kubeClient)
		if len(sandboxes) != 1 {
			t.Fatalf("expected 1 warm sandbox for 1 selected task with maxParallelEvals=4, got %d", len(sandboxes))
		}
	})
}

func TestTaskSetPool_TaskTimeoutTearsDownWarmSandboxInsteadOfReusing(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "timeout-set",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:             "task-timeout",
				Spec:           "eval.py@timeout",
				Image:          "suite-runner:v1",
				Command:        []string{"./run.sh", "task-timeout"},
				TimeoutSeconds: ptr.To(20),
				Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:        "timeout-set",
			},
			{
				ID:        "task-next",
				Spec:      "eval.py@next",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-next"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "timeout-set",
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1},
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
	if finalRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
		t.Errorf("task-timeout phase = %s, want Failed", finalRun.Status.Evals[0].Phase)
	}
	if finalRun.Status.Evals[1].Phase != v1alpha1.EvalPhaseCompleted {
		t.Errorf("task-next phase = %s, want Completed", finalRun.Status.Evals[1].Phase)
	}
	if taskPodByID["task-timeout"] != "10.0.9.1" || taskPodByID["task-next"] != "10.0.9.2" {
		t.Errorf("expected task-next to run on fresh sandbox 10.0.9.2, got %v", taskPodByID)
	}
}

func TestTaskSetPool_PersistsPoolStateInRunStatusAcrossLifecycle(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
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
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "lifecycle-set",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@2",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "lifecycle-set",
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
	if len(current.Status.EvalSetPools) != 1 {
		t.Fatalf("turn 1: TaskSetPools = %+v, want 1 pool", current.Status.EvalSetPools)
	}
	pool := current.Status.EvalSetPools[0]
	if pool.Name != "lifecycle-set" || pool.NextSandboxSequence != 1 || len(pool.Sandboxes) != 1 {
		t.Fatalf("turn 1: unexpected pool status %+v", pool)
	}
	sandboxStatus := pool.Sandboxes[0]
	if sandboxStatus.SandboxID != "1" || sandboxStatus.State != v1alpha1.EvalSetSandboxStateBooting || sandboxStatus.CreatedAt == nil {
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
	sandboxStatus = current.Status.EvalSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.EvalSetSandboxStateSettingUp || sandboxStatus.ExecutionID != setupExecutionID || sandboxStatus.StepStartedAt == nil {
		t.Fatalf("turn 2: expected SettingUp with executionID=%q and stepStartedAt, got %+v", setupExecutionID, sandboxStatus)
	}

	// Complete setupCommand -> Turn 3 transitions SettingUp -> Idle -> Busy(task-1).
	podClient.SetAsyncTaskStatus(setupExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.EvalSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.EvalSetSandboxStateBusy || sandboxStatus.CurrentEvalID != "task-1" || sandboxStatus.ExecutionID != task1ExecutionID || sandboxStatus.StepStartedAt == nil {
		t.Fatalf("turn 3: expected Busy(task-1, exec=%q), got %+v", task1ExecutionID, sandboxStatus)
	}

	// Complete task-1 -> Turn 4 transitions Busy -> Resetting with ResetCount=1.
	podClient.SetAsyncTaskStatus(task1ExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.EvalSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.EvalSetSandboxStateResetting || sandboxStatus.CurrentEvalID != "" || sandboxStatus.ExecutionID != resetExecutionID || sandboxStatus.ResetCount != 1 || sandboxStatus.StepStartedAt == nil {
		t.Fatalf("turn 4: expected Resetting(exec=%q, resetCount=1), got %+v", resetExecutionID, sandboxStatus)
	}

	// Complete resetCommand -> Turn 5 transitions Resetting -> Idle -> Busy(task-2).
	podClient.SetAsyncTaskStatus(resetExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5: %v", err)
	}
	current = getRun(t)
	sandboxStatus = current.Status.EvalSetPools[0].Sandboxes[0]
	if sandboxStatus.State != v1alpha1.EvalSetSandboxStateBusy || sandboxStatus.CurrentEvalID != "task-2" || sandboxStatus.ExecutionID != task2ExecutionID || sandboxStatus.ResetCount != 1 {
		t.Fatalf("turn 5: expected Busy(task-2, exec=%q, resetCount=1), got %+v", task2ExecutionID, sandboxStatus)
	}

	// Complete task-2 -> Turn 6 drains warm sandbox; Turn 7 marks Run Completed.
	podClient.SetAsyncTaskStatus(task2ExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	now = now.Add(5 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 6: %v", err)
	}
	current = getRun(t)
	if len(current.Status.EvalSetPools) != 1 || len(current.Status.EvalSetPools[0].Sandboxes) != 0 || current.Status.EvalSetPools[0].NextSandboxSequence != 1 {
		t.Fatalf("turn 6: expected drained pool with nextSandboxSequence=1 and 0 sandboxes, got %+v", current.Status.EvalSetPools)
	}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 7: %v", err)
	}
	current = getRun(t)
	if current.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("turn 7: Run phase = %s, want Completed", current.Status.Phase)
	}
	if len(current.Status.EvalSetPools[0].Sandboxes) != 0 {
		t.Errorf("expected 0 sandboxes in completed Run.Status.TaskSetPools, got %+v", current.Status.EvalSetPools[0].Sandboxes)
	}
	for _, taskStatus := range current.Status.Evals {
		if taskStatus.EvalSet != "lifecycle-set" {
			t.Errorf("task %s TaskSet = %q, want %q", taskStatus.ID, taskStatus.EvalSet, "lifecycle-set")
		}
	}
	timing := current.Status.EvalSetPools[0].Timing
	if timing == nil || timing.Setup == nil || timing.Reset == nil || timing.Teardown == nil {
		t.Fatalf("expected persisted Setup/Reset/Teardown timing summaries after completion, got %+v", timing)
	}
	if timing.Setup.CompletedCount != 1 || timing.Setup.FailedCount != 0 || timing.Setup.TotalDurationMilliseconds != 10000 {
		t.Errorf("Setup timing = %+v, want completed=1 failed=0 total=10000ms", timing.Setup)
	}
	if timing.Reset.CompletedCount != 1 || timing.Reset.FailedCount != 0 || timing.Reset.TotalDurationMilliseconds != 5000 {
		t.Errorf("Reset timing = %+v, want completed=1 failed=0 total=5000ms", timing.Reset)
	}
	if timing.Teardown.CompletedCount != 1 || timing.Teardown.FailedCount != 0 {
		t.Errorf("Teardown timing = %+v, want completed=1 failed=0", timing.Teardown)
	}
}

func TestTaskSetPool_ControllerRestartResumesWarmSandboxFromRunStatus(t *testing.T) {
	t.Run("resumes in-flight SettingUp warm sandbox without deleting or re-running setupCommand", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "restart-setup-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-setup-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-setup-set",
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
		if finalRun.Status.EvalSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1 (no replacement sandbox created)", finalRun.Status.EvalSetPools[0].NextSandboxSequence)
		}
		timing := finalRun.Status.EvalSetPools[0].Timing
		if timing == nil || timing.Setup == nil || timing.Reset == nil || timing.Teardown == nil {
			t.Fatalf("expected persisted Setup/Reset/Teardown timing after controller restart, got %+v", timing)
		}
		if timing.Setup.CompletedCount != 1 || timing.Setup.FailedCount != 0 || timing.Setup.TotalDurationMilliseconds != 4000 {
			t.Errorf("Timing.Setup = %+v, want completed=1 failed=0 total=4000ms", timing.Setup)
		}
		if timing.Reset.CompletedCount != 1 || timing.Reset.FailedCount != 0 || timing.Reset.TotalDurationMilliseconds != 2000 {
			t.Errorf("Timing.Reset = %+v, want completed=1 failed=0 total=2000ms", timing.Reset)
		}
		if timing.Teardown.CompletedCount != 1 || timing.Teardown.FailedCount != 0 {
			t.Errorf("Timing.Teardown = %+v, want completed=1 failed=0", timing.Teardown)
		}
	})

	t.Run("resumes Idle warm sandbox and rebinds service portal policy without re-running setupCommand", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
		createdAt := metav1.NewTime(now.Add(-30 * time.Second))

		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "restart-idle-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-idle-set",
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-restart-idle", Namespace: "eval-runner", UID: "uid-restart-idle"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseRunning,
				Evals: []v1alpha1.EvalStatus{
					{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
				},
			},
		}

		existingSandbox := discovery.BuildEvalSetSandbox(run, "restart-idle-set", "1", discovery.EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			ControllerInstance:     "controller-instance-1",
			Image:                  "suite-runner:v1",
			AuthTokenDigest:        discovery.AuthTokenDigest("persisted-token"),
			ServerCertSecret:       "sb-tls-idle",
			CAConfigMap:            "sandbox-ca",
			ServicePortalIntercept: true,
		})
		run.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{
			{
				Name:                "restart-idle-set",
				NextSandboxSequence: 1,
				Sandboxes: []v1alpha1.EvalSetSandboxStatus{
					{
						SandboxID:   "1",
						SandboxName: existingSandbox.Name,
						State:       v1alpha1.EvalSetSandboxStateIdle,
						CreatedAt:   &createdAt,
					},
				},
			},
		}

		authSecret := &corev1.Secret{
			ObjectMeta: metav1.ObjectMeta{
				Name:      discovery.EvalSetAuthSecretNameForRun(run.Name, "restart-idle-set", "1"),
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
			ArtifactSink:        &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:                 func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals:     1,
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
		if finalRun.Status.EvalSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1", finalRun.Status.EvalSetPools[0].NextSandboxSequence)
		}
		if len(servicePortalClient.binds) != 1 || servicePortalClient.binds[0].podUID != "pod-restart-idle-uid" {
			t.Errorf("expected service portal policy re-bound once for pod-restart-idle-uid, got %+v", servicePortalClient.binds)
		}
		if err := kubeClient.Get(t.Context(), types.NamespacedName{
			Namespace: run.Namespace,
			Name:      discovery.EvalSetAuthSecretNameForRun(run.Name, "restart-idle-set", "1"),
		}, &corev1.Secret{}); err == nil {
			t.Errorf("expected legacy run-named auth secret to be cleaned up when warm sandbox is deleted")
		}
		if err := kubeClient.Get(t.Context(), types.NamespacedName{
			Namespace: run.Namespace,
			Name:      discovery.EvalSetAuthSecretNameForSandbox(existingSandbox.Name),
		}, &corev1.Secret{}); err == nil {
			t.Errorf("expected no duplicate sandbox-keyed auth secret to be created when legacy secret exists")
		}
	})

	t.Run("resumes in-flight Busy warm sandbox without restarting task or re-running setupCommand", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "restart-busy-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-busy-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-busy-set",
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
		if midRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || midRun.Status.Evals[0].Restarts != 0 {
			t.Fatalf("expected task-1 still Running with Restarts=0 across restart, got %+v", midRun.Status.Evals[0])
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
		if finalRun.Status.Evals[0].Restarts != 0 {
			t.Errorf("task-1 Restarts = %d, want 0", finalRun.Status.Evals[0].Restarts)
		}
		if finalRun.Status.EvalSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1", finalRun.Status.EvalSetPools[0].NextSandboxSequence)
		}
	})

	t.Run("resumes in-flight Resetting warm sandbox and preserves ResetCount", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "restart-reset-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-reset-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-reset-set",
				},
				{
					ID:        "task-3",
					Spec:      "eval.py@3",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-3"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "restart-reset-set",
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1, PollProgressInterval: 2 * time.Second},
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
		if finalRun.Status.EvalSetPools[0].NextSandboxSequence != 1 {
			t.Errorf("NextSandboxSequence = %d, want 1", finalRun.Status.EvalSetPools[0].NextSandboxSequence)
		}
	})
}

func TestTaskSetPool_WriteAheadPersistBeforeSandboxCreate(t *testing.T) {
	t.Run("persists Booting sandboxes in Run.Status.TaskSetPools before creating Sandbox CRs", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "write-ahead-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "write-ahead-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "write-ahead-set",
				},
				{
					ID:        "task-3",
					Spec:      "eval.py@3",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-3"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "write-ahead-set",
				},
				{
					ID:        "task-4",
					Spec:      "eval.py@4",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-4"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "write-ahead-set",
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
					if sandbox, ok := object.(*sandboxv1beta1.Sandbox); ok && sandbox.Labels[discovery.LabelRole] == discovery.RoleEvalSet {
						var persistedRun v1alpha1.Run
						if err := underlyingClient.Get(ctx, runKey, &persistedRun); err != nil {
							t.Fatalf("get persisted run before sandbox create: %v", err)
						}
						if len(persistedRun.Status.EvalSetPools) != 1 || len(persistedRun.Status.EvalSetPools[0].Sandboxes) != 2 {
							t.Errorf("expected both Booting sandboxes persisted in Run.Status.TaskSetPools before creating %q, got %+v",
								sandbox.Name, persistedRun.Status.EvalSetPools)
						}
						found := false
						for _, poolStatus := range persistedRun.Status.EvalSetPools {
							for _, sandboxStatus := range poolStatus.Sandboxes {
								if sandboxStatus.SandboxName == sandbox.Name && sandboxStatus.State == v1alpha1.EvalSetSandboxStateBooting {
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 2},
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
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "rollback-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "task-1",
					Spec:      "eval.py@1",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-1"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "rollback-set",
				},
				{
					ID:        "task-2",
					Spec:      "eval.py@2",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-2"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "rollback-set",
				},
				{
					ID:        "task-3",
					Spec:      "eval.py@3",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-3"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "rollback-set",
				},
				{
					ID:        "task-4",
					Spec:      "eval.py@4",
					Image:     "suite-runner:v1",
					Command:   []string{"./run.sh", "task-4"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					EvalSet:   "rollback-set",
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
					if sandbox, ok := object.(*sandboxv1beta1.Sandbox); ok && sandbox.Labels[discovery.LabelRole] == discovery.RoleEvalSet {
						createAttempts++
						var persistedRun v1alpha1.Run
						if err := underlyingClient.Get(ctx, runKey, &persistedRun); err != nil {
							t.Fatalf("get persisted run before failed sandbox create: %v", err)
						}
						if len(persistedRun.Status.EvalSetPools) != 1 || len(persistedRun.Status.EvalSetPools[0].Sandboxes) != 2 {
							t.Errorf("expected 2 reserved sandboxes persisted before create failure, got %+v", persistedRun.Status.EvalSetPools)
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
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 2},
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
		if len(updatedRun.Status.EvalSetPools) != 1 {
			t.Fatalf("expected 1 evalSetPool status entry, got %+v", updatedRun.Status.EvalSetPools)
		}
		poolStatus := updatedRun.Status.EvalSetPools[0]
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
			sandboxName := discovery.EvalSetSandboxNameForRun(run.Name, "rollback-set", sandboxID)
			var authSecret corev1.Secret
			err := kubeClient.Get(t.Context(), types.NamespacedName{
				Namespace: run.Namespace,
				Name:      discovery.EvalSetAuthSecretNameForSandbox(sandboxName),
			}, &authSecret)
			if err == nil {
				t.Errorf("expected reserved auth secret for sandbox %s cleaned up on rollback", sandboxID)
			}
		}
	})
}

func TestTaskSetPool_UntrackedSandboxRespectsEvalGracePeriod(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"build-stack": {
				Image:   "builder:v1",
				Command: []string{"./build.sh"},
			},
		},
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "grace-set",
				Image:        "suite-runner:v1",
				Prebuild:     "build-stack",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Prebuild:  "build-stack",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "grace-set",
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
			Evals: []v1alpha1.EvalStatus{
				{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}

	prebuildSandbox := discovery.BuildPrebuildSandbox(run, "build-stack", discovery.EvalSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		ControllerInstance: "controller-instance-1",
		Image:              "builder:v1",
		AuthTokenDigest:    discovery.AuthTokenDigest("prebuild-token"),
		ServerCertSecret:   "sb-tls-prebuild",
		CAConfigMap:        "sandbox-ca",
	})

	// Untracked RoleTaskSet sandbox created 10 seconds ago (within the 30s evalGracePeriod).
	untrackedSandbox := discovery.BuildEvalSetSandbox(run, "grace-set", "7", discovery.EvalSandboxConfig{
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
			Name:      discovery.EvalSetAuthSecretNameForRun(run.Name, "grace-set", "7"),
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
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1, EvalGracePeriod: 30 * time.Second},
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
		sandboxState      v1alpha1.EvalSetSandboxState
		includeSandbox    bool
		wantTasksFailed   bool
		wantSandboxExists bool
	}{
		{
			name:              "Booting sandbox blocks exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateBooting,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "SettingUp sandbox blocks exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateSettingUp,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Idle sandbox blocks exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateIdle,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Busy sandbox blocks exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateBusy,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Resetting sandbox blocks exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateResetting,
			includeSandbox:    true,
			wantTasksFailed:   false,
			wantSandboxExists: true,
		},
		{
			name:              "Unhealthy sandbox does not block exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateUnhealthy,
			includeSandbox:    true,
			wantTasksFailed:   true,
			wantSandboxExists: false,
		},
		{
			name:              "Deleting sandbox does not block exhaustion",
			sandboxState:      v1alpha1.EvalSetSandboxStateDeleting,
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
				EvalSets: []v1alpha1.ManifestEvalSet{
					{
						Name:         "pool-set",
						Image:        "suite-runner:v1",
						Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
						SetupCommand: []string{"./setup.sh"},
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "task-1",
						Spec:      "eval.py@1",
						Image:     "suite-runner:v1",
						Command:   []string{"./run.sh", "task-1"},
						Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
						EvalSet:   "pool-set",
					},
				},
			}

			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-exhaust-states", Namespace: "eval-runner", UID: "uid-exhaust-states"},
				Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{
						{ID: "task-1", Phase: v1alpha1.EvalPhasePending},
					},
				},
			}

			objects := []client.Object{run}
			sandboxesByName := map[string]sandboxv1beta1.Sandbox{}
			pool := &evalSetPool{
				taskSetName:              "pool-set",
				nextSandboxSequence:      4,
				consecutiveSetupFailures: 3,
				lastSetupFailureMessage:  "setupCommand exited 2",
				sandboxes:                map[string]*warmSandbox{},
			}

			if testCase.includeSandbox {
				sandboxObject := discovery.BuildEvalSetSandbox(run, "pool-set", "4", discovery.EvalSandboxConfig{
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

			runPools := &runEvalSetPools{
				pools: map[string]*evalSetPool{"pool-set": pool},
			}
			run.Status.EvalSetPools = runPools.toStatus()

			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(run).Build()
			reconciler := &RunReconciler{
				Client:                  kubeClient,
				Scheme:                  scheme,
				InstanceID:              "controller-1",
				SandboxNamespace:        "eval-runner-sandbox",
				MaxEvalSetSetupFailures: 3,
				Now:                     func() time.Time { return now },
			}

			plan := buildEvalSetPlan(manifest)
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
			var result evalSetReconcileResult
			if err := reconciler.failExhaustedTaskSets(t.Context(), req, run, runPools, plan, sandboxesByName, reconciler.maxMessageBytes(), &result); err != nil {
				t.Fatalf("failExhaustedTaskSets: %v", err)
			}

			var updatedRun v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
				t.Fatalf("get updated run: %v", err)
			}

			if testCase.wantTasksFailed {
				if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
					t.Errorf("task-1 phase = %s, want Failed", updatedRun.Status.Evals[0].Phase)
				}
				if !strings.Contains(updatedRun.Status.Evals[0].Message, "setupCommand exited 2") {
					t.Errorf("task-1 message = %q, want substring %q", updatedRun.Status.Evals[0].Message, "setupCommand exited 2")
				}
				if !result.hasStatusUpdates {
					t.Errorf("expected result.hasStatusUpdates = true")
				}
			} else {
				if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
					t.Errorf("task-1 phase = %s, want Pending", updatedRun.Status.Evals[0].Phase)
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
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "parallel-transient-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{ID: "task-1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-5", Spec: "eval.py@5", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-5"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-6", Spec: "eval.py@6", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-6"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-7", Spec: "eval.py@7", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-7"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-8", Spec: "eval.py@8", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-8"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-9", Spec: "eval.py@9", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-9"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
				{ID: "task-10", Spec: "eval.py@10", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-10"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "parallel-transient-set"},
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
			ArtifactSink:            &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			MaxEvalSetSetupFailures: 3,
			Now:                     func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals:     5,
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
			sandboxByID[sandbox.Annotations[discovery.AnnotationEvalSetSandboxID]] = sandbox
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

		// Turn 3: sandboxes 1, 2, 3 fail setupCommand (consecutiveSetupFailures == 3 == MaxEvalSetSetupFailures),
		// while sandbox 4 is still SettingUp and sandbox 5 is still Booting.
		now = now.Add(2 * time.Second)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3: %v", err)
		}

		var midRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
			t.Fatalf("get mid run: %v", err)
		}
		for _, taskStatus := range midRun.Status.Evals {
			if taskStatus.Phase != v1alpha1.EvalPhasePending {
				t.Errorf("turn 3: task %s phase = %s, want Pending while sandboxes 4 and 5 are still alive", taskStatus.ID, taskStatus.Phase)
			}
		}
		if len(midRun.Status.EvalSetPools) != 1 {
			t.Fatalf("turn 3: expected 1 pool status, got %+v", midRun.Status.EvalSetPools)
		}
		midPool := midRun.Status.EvalSetPools[0]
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
		if recoveredRun.Status.EvalSetPools[0].ConsecutiveSetupFailures != 0 {
			t.Errorf("turn 4: ConsecutiveSetupFailures = %d, want 0 after sandbox 4 setup succeeded", recoveredRun.Status.EvalSetPools[0].ConsecutiveSetupFailures)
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
			t.Fatalf("Run phase = %s, want Completed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Evals)
		}
		for _, taskStatus := range finalRun.Status.Evals {
			if taskStatus.Phase != v1alpha1.EvalPhaseCompleted {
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
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "busy-reset-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup.sh"},
					ResetCommand: []string{"./reset.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{ID: "task-1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-5", Spec: "eval.py@5", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-5"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-6", Spec: "eval.py@6", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-6"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-7", Spec: "eval.py@7", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-7"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
				{ID: "task-8", Spec: "eval.py@8", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-8"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "busy-reset-set"},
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
			ArtifactSink:            &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			MaxEvalSetSetupFailures: 3,
			Now:                     func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals:     4,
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
			sandboxID := sandbox.Annotations[discovery.AnnotationEvalSetSandboxID]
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
		if turn4Run.Status.EvalSetPools[0].ConsecutiveSetupFailures != 3 {
			t.Fatalf("turn 4: ConsecutiveSetupFailures = %d, want 3", turn4Run.Status.EvalSetPools[0].ConsecutiveSetupFailures)
		}
		if turn4Run.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
			t.Errorf("turn 4: task-1 phase = %s, want Running", turn4Run.Status.Evals[0].Phase)
		}
		for _, taskStatus := range turn4Run.Status.Evals[1:] {
			if taskStatus.Phase != v1alpha1.EvalPhasePending {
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
		if len(turn5Run.Status.EvalSetPools[0].Sandboxes) != 1 || turn5Run.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateResetting {
			t.Fatalf("turn 5: expected sandbox 4 preserved in Resetting state, got %+v", turn5Run.Status.EvalSetPools[0].Sandboxes)
		}
		for _, taskStatus := range turn5Run.Status.Evals[1:] {
			if taskStatus.Phase != v1alpha1.EvalPhasePending {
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

		for turn := 6; turn <= 30; turn++ {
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
			t.Fatalf("Run phase = %s, want Completed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Evals)
		}
		for _, taskStatus := range finalRun.Status.Evals {
			if taskStatus.Phase != v1alpha1.EvalPhaseCompleted {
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
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:         "persistent-fail-set",
					Image:        "suite-runner:v1",
					Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
					SetupCommand: []string{"./setup-broken.sh"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{ID: "task-1", Spec: "eval.py@1", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-1"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-2", Spec: "eval.py@2", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-2"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-3", Spec: "eval.py@3", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-3"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-4", Spec: "eval.py@4", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-4"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-5", Spec: "eval.py@5", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-5"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-6", Spec: "eval.py@6", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-6"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-7", Spec: "eval.py@7", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-7"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
				{ID: "task-8", Spec: "eval.py@8", Image: "suite-runner:v1", Command: []string{"./run.sh", "task-8"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: "persistent-fail-set"},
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
			ArtifactSink:            &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			MaxEvalSetSetupFailures: 3,
			Now:                     func() time.Time { return now },
			Config: ClusterConfig{
				MaxParallelEvals:     4,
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
			sandboxID := sandbox.Annotations[discovery.AnnotationEvalSetSandboxID]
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
		for _, taskStatus := range midRun.Status.Evals {
			if taskStatus.Phase != v1alpha1.EvalPhasePending {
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
			t.Fatalf("Run phase = %s, want Failed (tasks: %+v)", finalRun.Status.Phase, finalRun.Status.Evals)
		}
		for _, taskStatus := range finalRun.Status.Evals {
			if taskStatus.Phase != v1alpha1.EvalPhaseFailed {
				t.Errorf("task %s phase = %s, want Failed", taskStatus.ID, taskStatus.Phase)
			}
			if !strings.Contains(taskStatus.Message, "persistent setup failure") {
				t.Errorf("task %s message = %q, want substring %q", taskStatus.ID, taskStatus.Message, "persistent setup failure")
			}
		}
		if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
			t.Errorf("expected 0 remaining sandboxes after exhaustion, got %d", len(remaining))
		}
		if len(finalRun.Status.EvalSetPools) != 1 || finalRun.Status.EvalSetPools[0].ConsecutiveSetupFailures != 4 {
			t.Errorf("expected ConsecutiveSetupFailures=4, got %+v", finalRun.Status.EvalSetPools)
		}
	})
}

func TestPlanSlotAllocations_ConcurrencyCaps(t *testing.T) {
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	reconciler := &RunReconciler{}

	testCases := []struct {
		name               string
		kindMaxSandboxes   *int
		existingKindActive int
		availableSlots     int
		availableKindSlots int
		includeMixed       bool
		wantKindBoots      int
		wantPlainBoots     int
		wantStandalone     int
		wantStandaloneKind int
	}{
		{
			name:               "maxSandboxes caps below availableSlots",
			kindMaxSandboxes:   ptr.To(2),
			availableSlots:     8,
			availableKindSlots: 8,
			wantKindBoots:      2,
		},
		{
			name:               "maxSandboxes subtracts existing active warm sandboxes",
			kindMaxSandboxes:   ptr.To(2),
			existingKindActive: 1,
			availableSlots:     8,
			availableKindSlots: 8,
			wantKindBoots:      1,
		},
		{
			name:               "maxSandboxes above availableSlots is capped by availableSlots",
			kindMaxSandboxes:   ptr.To(10),
			availableSlots:     3,
			availableKindSlots: 3,
			wantKindBoots:      3,
		},
		{
			name:               "availableKindSlots caps kind taskSet without maxSandboxes",
			availableSlots:     8,
			availableKindSlots: 2,
			wantKindBoots:      2,
		},
		{
			name:               "stricter maxSandboxes beats availableKindSlots",
			kindMaxSandboxes:   ptr.To(1),
			availableSlots:     8,
			availableKindSlots: 4,
			wantKindBoots:      1,
		},
		{
			name:               "stricter availableKindSlots beats maxSandboxes",
			kindMaxSandboxes:   ptr.To(5),
			availableSlots:     8,
			availableKindSlots: 2,
			wantKindBoots:      2,
		},
		{
			name:               "mixed kind and plain pools plus standalone tasks do not starve plain slots",
			availableSlots:     4,
			availableKindSlots: 1,
			includeMixed:       true,
			wantKindBoots:      1,
			wantPlainBoots:     2,
			wantStandalone:     1,
			wantStandaloneKind: 0,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			manifest := &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{
					{Name: "kind-set", Image: "kind:v1", Resources: kindResources, MaxSandboxes: testCase.kindMaxSandboxes},
				},
				Evals: []v1alpha1.ManifestEval{
					{ID: "k1", Spec: "e@1", Image: "kind:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
					{ID: "k2", Spec: "e@2", Image: "kind:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
					{ID: "k3", Spec: "e@3", Image: "kind:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
					{ID: "k4", Spec: "e@4", Image: "kind:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
				},
			}
			if testCase.includeMixed {
				manifest.EvalSets = append(manifest.EvalSets, v1alpha1.ManifestEvalSet{
					Name: "plain-set", Image: "plain:v1", Resources: plainResources,
				})
				manifest.Evals = append(manifest.Evals,
					v1alpha1.ManifestEval{ID: "p1", Spec: "e@p1", Image: "plain:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "plain-set"},
					v1alpha1.ManifestEval{ID: "p2", Spec: "e@p2", Image: "plain:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "plain-set"},
					v1alpha1.ManifestEval{ID: "standalone-kind", Spec: "e@sk", Image: "kind:v1", Command: []string{"./run"}, Resources: kindResources},
					v1alpha1.ManifestEval{ID: "standalone-plain", Spec: "e@sp", Image: "plain:v1", Command: []string{"./run"}, Resources: plainResources},
				)
			}

			run := &v1alpha1.Run{}
			for _, task := range manifest.Evals {
				run.Status.Evals = append(run.Status.Evals, v1alpha1.EvalStatus{ID: task.ID, Phase: v1alpha1.EvalPhasePending})
			}
			if testCase.existingKindActive > 0 {
				var sandboxes []v1alpha1.EvalSetSandboxStatus
				for i := 0; i < testCase.existingKindActive; i++ {
					sandboxes = append(sandboxes, v1alpha1.EvalSetSandboxStatus{
						SandboxID: strconv.Itoa(i + 1),
						State:     v1alpha1.EvalSetSandboxStateBusy,
					})
				}
				run.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{{Name: "kind-set", Sandboxes: sandboxes}}
			}

			allocations := reconciler.planSlotAllocations(run, buildEvalSetPlan(manifest), evalSlotBudget{totalSlots: testCase.availableSlots, plainSlots: testCase.availableSlots, kindSlots: testCase.availableKindSlots}, nil, nil)
			bootCounts := make(map[string]int)
			for _, taskSetName := range allocations.taskSetBootOrder {
				bootCounts[taskSetName]++
			}
			if bootCounts["kind-set"] != testCase.wantKindBoots ||
				bootCounts["plain-set"] != testCase.wantPlainBoots ||
				allocations.standaloneSlots != testCase.wantStandalone ||
				allocations.standaloneKindSlots != testCase.wantStandaloneKind {
				t.Fatalf("allocations = %+v (counts=%v), want kindBoots=%d plainBoots=%d standalone=%d standaloneKind=%d",
					allocations, bootCounts, testCase.wantKindBoots, testCase.wantPlainBoots, testCase.wantStandalone, testCase.wantStandaloneKind)
			}
		})
	}
}

func TestTaskSetPool_MaxParallelKindSandboxesAcrossRuns(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 4, 12, 0, 0, 0, time.UTC)
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}

	otherKindSandbox := func(name string) *sandboxv1beta1.Sandbox {
		return &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:      name,
				Namespace: "eval-runner-sandbox",
				Labels:    map[string]string{discovery.LabelRunName: "other-run", discovery.LabelRunNamespace: "eval-runner", discovery.LabelRole: discovery.RoleEvalSet},
			},
			Spec: sandboxv1beta1.SandboxSpec{
				SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
					PodTemplate: sandboxv1beta1.PodTemplate{
						Spec: corev1.PodSpec{NodeSelector: map[string]string{discovery.KindNodeSelectorLabel: "true"}},
					},
				},
			},
		}
	}

	other1, other2 := otherKindSandbox("other-kind-1"), otherKindSandbox("other-kind-2")
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-kind-cross", Namespace: "eval-runner", UID: "uid-kind-cross"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, other1, other2).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    &sandboxclient.FakeClient{},
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 8, MaxParallelKindSandboxes: 3},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "kube-agents:v1", Resources: kindResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "k1", Spec: "e@1", Image: "kube-agents:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "k2", Spec: "e@2", Image: "kube-agents:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "k3", Spec: "e@3", Image: "kube-agents:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "k4", Spec: "e@4", Image: "kube-agents:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
		},
	})
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	countOwnWarmSandboxes := func() int {
		var list sandboxv1beta1.SandboxList
		if err := kubeClient.List(t.Context(), &list, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
			discovery.LabelRunName: run.Name, discovery.LabelRunNamespace: run.Namespace, discovery.LabelRole: discovery.RoleEvalSet,
		}); err != nil {
			t.Fatalf("list own sandboxes: %v", err)
		}
		return len(list.Items)
	}

	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 1: %v", err)
	}
	if got := countOwnWarmSandboxes(); got != 1 {
		t.Fatalf("own warm kind sandboxes = %d, want 1 (cap=3, otherRun=2)", got)
	}

	if err := kubeClient.Delete(t.Context(), other1); err != nil {
		t.Fatalf("delete other1: %v", err)
	}
	if err := kubeClient.Delete(t.Context(), other2); err != nil {
		t.Fatalf("delete other2: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 2: %v", err)
	}
	if got := countOwnWarmSandboxes(); got != 3 {
		t.Fatalf("own warm kind sandboxes after release = %d, want 3", got)
	}

	// Verify standalone docker evalSets are subject to the same DinD slot cap.
	dockerResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeDocker}}
	dockerManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "docker-set", Image: "docker-eval:v1", Resources: dockerResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "d1", Spec: "e@d1", Image: "docker-eval:v1", Command: []string{"./run"}, Resources: dockerResources, EvalSet: "docker-set"},
			{ID: "d2", Spec: "e@d2", Image: "docker-eval:v1", Command: []string{"./run"}, Resources: dockerResources, EvalSet: "docker-set"},
			{ID: "d3", Spec: "e@d3", Image: "docker-eval:v1", Command: []string{"./run"}, Resources: dockerResources, EvalSet: "docker-set"},
		},
	}
	dockerRun := &v1alpha1.Run{}
	for _, eval := range dockerManifest.Evals {
		dockerRun.Status.Evals = append(dockerRun.Status.Evals, v1alpha1.EvalStatus{ID: eval.ID, Phase: v1alpha1.EvalPhasePending})
	}
	if got := countMatchingPendingEvals(dockerRun.Status.Evals, buildEvalSetPlan(dockerManifest).manifestTasksByID, taskRequiresDinD); got != 3 {
		t.Fatalf("countMatchingPendingEvals for pending docker evals = %d, want 3", got)
	}
	dockerAllocations := reconciler.planSlotAllocations(dockerRun, buildEvalSetPlan(dockerManifest), evalSlotBudget{totalSlots: 8, plainSlots: 8, kindSlots: 1}, nil, nil)
	if len(dockerAllocations.taskSetBootOrder) != 1 || dockerAllocations.taskSetBootOrder[0] != "docker-set" {
		t.Fatalf("docker evalSet allocations = %+v, want 1 boot capped by availableKindSlots=1", dockerAllocations)
	}
}

func TestRunReconciler_ReserveGlobalEvalSlots(t *testing.T) {
	scheme := setupScheme(t)
	deletionTime := metav1.NewTime(time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC))
	makeSandbox := func(name, role string, deleting bool) *sandboxv1beta1.Sandbox {
		meta := metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: map[string]string{discovery.LabelRole: role}}
		if deleting {
			meta.Finalizers = []string{"test.eval-runner/finalizer"}
			meta.DeletionTimestamp = &deletionTime
		}
		return &sandboxv1beta1.Sandbox{ObjectMeta: meta}
	}

	// APIReader holds 2 active eval sandboxes (sample + evalSet) plus 3 ignored ones; cached Client is empty.
	reconciler := &RunReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).Build(),
		APIReader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			makeSandbox("active-sample", discovery.RoleSample, false),
			makeSandbox("active-evalset", discovery.RoleEvalSet, false),
			makeSandbox("discovery", discovery.RoleDiscovery, false),
			makeSandbox("prebuild", discovery.RolePrebuild, false),
			makeSandbox("deleting-sample", discovery.RoleSample, true),
		).Build(),
		SandboxNamespace: "eval-runner-sandbox",
	}

	const workerCount = 8
	startBarrier := make(chan struct{})
	grantedCounts, releases := make([]int, workerCount), make([]func(), workerCount)
	var waitGroup sync.WaitGroup
	for workerIndex := range workerCount {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			<-startBarrier
			granted, active, release, err := reconciler.reserveGlobalSlots(t.Context(), &reconciler.reservedEvalSlots, reconciler.countActiveEvalSandboxes, 3, 5, nil)
			if err != nil || active != 2 {
				t.Errorf("worker %d: active=%d, err=%v; want active=2, err=nil", index, active, err)
				return
			}
			grantedCounts[index], releases[index] = granted, release
		}(workerIndex)
	}
	close(startBarrier)
	waitGroup.Wait()

	totalGranted := 0
	for _, granted := range grantedCounts {
		totalGranted += granted
	}
	if totalGranted != 3 {
		t.Fatalf("total granted across concurrent workers = %d, want 3 (cap=5, active=2)", totalGranted)
	}
	for _, release := range releases {
		release()
		release()
	}
	grantedAfter, _, releaseAfter, err := reconciler.reserveGlobalSlots(t.Context(), &reconciler.reservedEvalSlots, reconciler.countActiveEvalSandboxes, 4, 5, nil)
	if err != nil || grantedAfter != 3 {
		t.Fatalf("after release: granted=%d, err=%v; want granted=3, err=nil", grantedAfter, err)
	}
	releaseAfter()
}

func TestRunReconciler_ReserveGlobalKindSlots(t *testing.T) {
	scheme := setupScheme(t)
	deletionTime := metav1.NewTime(time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC))
	makeSandbox := func(name, role string, kindNode, deleting bool) *sandboxv1beta1.Sandbox {
		meta := metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: map[string]string{discovery.LabelRole: role}}
		if deleting {
			meta.Finalizers = []string{"test.eval-runner/finalizer"}
			meta.DeletionTimestamp = &deletionTime
		}
		var nodeSelector map[string]string
		if kindNode {
			nodeSelector = map[string]string{discovery.KindNodeSelectorLabel: "true"}
		}
		return &sandboxv1beta1.Sandbox{
			ObjectMeta: meta,
			Spec: sandboxv1beta1.SandboxSpec{
				SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
					PodTemplate: sandboxv1beta1.PodTemplate{
						Spec: corev1.PodSpec{NodeSelector: nodeSelector},
					},
				},
			},
		}
	}

	// APIReader holds 2 active kind sandboxes plus 2 ignored ones (non-kind and deleting); cached Client is empty.
	reconciler := &RunReconciler{
		Client: fake.NewClientBuilder().WithScheme(scheme).Build(),
		APIReader: fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			makeSandbox("active-kind-sample", discovery.RoleSample, true, false),
			makeSandbox("active-kind-evalset", discovery.RoleEvalSet, true, false),
			makeSandbox("active-non-kind", discovery.RoleSample, false, false),
			makeSandbox("deleting-kind", discovery.RoleSample, true, true),
		).Build(),
		SandboxNamespace: "eval-runner-sandbox",
	}

	const workerCount = 8
	startBarrier := make(chan struct{})
	grantedCounts, releases := make([]int, workerCount), make([]func(), workerCount)
	var waitGroup sync.WaitGroup
	for workerIndex := range workerCount {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			<-startBarrier
			granted, active, release, err := reconciler.reserveGlobalSlots(t.Context(), &reconciler.reservedKindSlots, reconciler.countActiveKindSandboxes, 3, 5, nil)
			if err != nil || active != 2 {
				t.Errorf("worker %d: active=%d, err=%v; want active=2, err=nil", index, active, err)
				return
			}
			grantedCounts[index], releases[index] = granted, release
		}(workerIndex)
	}
	close(startBarrier)
	waitGroup.Wait()

	totalGranted := 0
	for _, granted := range grantedCounts {
		totalGranted += granted
	}
	if totalGranted != 3 {
		t.Fatalf("total granted across concurrent workers = %d, want 3 (cap=5, active=2)", totalGranted)
	}

	// Eval slot reservations remain independent while kind slots are saturated.
	evalGranted, evalActive, releaseEval, err := reconciler.reserveGlobalSlots(t.Context(), &reconciler.reservedEvalSlots, reconciler.countActiveEvalSandboxes, 2, 5, nil)
	if err != nil || evalActive != 3 || evalGranted != 2 {
		t.Fatalf("reserveGlobalSlots (eval) while kind slots full: granted=%d, active=%d, err=%v; want granted=2, active=3, err=nil", evalGranted, evalActive, err)
	}
	releaseEval()

	for _, release := range releases {
		release()
		release()
	}
	grantedAfter, _, releaseAfter, err := reconciler.reserveGlobalSlots(t.Context(), &reconciler.reservedKindSlots, reconciler.countActiveKindSandboxes, 4, 5, nil)
	if err != nil || grantedAfter != 3 {
		t.Fatalf("after release: granted=%d, err=%v; want granted=3, err=nil", grantedAfter, err)
	}
	releaseAfter()
}

func TestTaskSetPool_GCPProjectTofuReuse(t *testing.T) {
	tofuResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGCPProject},
	}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "tofu-gke-stack",
				Image:        "kube-agents-tofu:v1",
				Resources:    tofuResources,
				SetupCommand: []string{"tofu", "apply", "-auto-approve"},
				ResetCommand: []string{"./reset-stack.sh"},
				MaxSandboxes: ptr.To(1),
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "tofu-task-1", Spec: "tofu.py@t1", Image: "kube-agents-tofu:v1", Command: []string{"./eval-task.sh", "t1"}, Resources: tofuResources, EvalSet: "tofu-gke-stack"},
			{ID: "tofu-task-2", Spec: "tofu.py@t2", Image: "kube-agents-tofu:v1", Command: []string{"./eval-task.sh", "t2"}, Resources: tofuResources, EvalSet: "tofu-gke-stack"},
		},
	}

	run1 := newPendingTestRun("run-tofu-1", "eval-runner", "tofu-task-1", "tofu-task-2")
	run2 := newPendingTestRun("run-tofu-2", "eval-runner", "tofu-task-1")
	config := DefaultClusterConfig()
	config.MaxParallelEvals = 4
	config.GCPProjectPool = []string{"eval-tofu-proj-1"}
	config.ServicePortal.AllowedHosts = []string{"github.com"}

	harness := newPooledResourceTestHarness(t, config, manifest, run1, run2)
	harness.minter.tokensByProject["eval-tofu-proj-1"] = "ya29.tofu-project-token"

	key1 := types.NamespacedName{Namespace: run1.Namespace, Name: run1.Name}
	key2 := types.NamespacedName{Namespace: run2.Namespace, Name: run2.Name}

	currentRun1 := harness.reconcileUntil(t, key1, 1, func(*v1alpha1.Run) bool { return true })
	warmStatus := currentRun1.Status.EvalSetPools[0].Sandboxes[0]
	if warmStatus.GCPProject != "eval-tofu-proj-1" {
		t.Fatalf("warm sandbox GCPProject = %q, want eval-tofu-proj-1", warmStatus.GCPProject)
	}

	// Run2 defers cleanly while pool is busy without recording setup failures.
	result2, err := harness.reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key2})
	if err != nil {
		t.Fatalf("reconcile run2 contention: %v", err)
	}
	if result2.RequeueAfter == 0 {
		t.Errorf("expected run2 to requeue while waiting for pooled gcp-project, got %+v", result2)
	}
	var currentRun2 v1alpha1.Run
	if err := harness.kubeClient.Get(t.Context(), key2, &currentRun2); err != nil {
		t.Fatalf("get run2: %v", err)
	}
	if len(currentRun2.Status.EvalSetPools) != 0 || currentRun2.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("expected run2 deferred while pool is busy, got pools=%+v task=%+v", currentRun2.Status.EvalSetPools, currentRun2.Status.Evals[0])
	}

	harness.createReadyPod(t, warmStatus.SandboxName, "pod-tofu-warm-1", "10.0.0.21")
	currentRun1 = harness.reconcileUntil(t, key1, 20, func(r *v1alpha1.Run) bool { return r.Status.Phase == v1alpha1.RunPhaseCompleted })
	if currentRun1.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected run1 Completed, got %s", currentRun1.Status.Phase)
	}

	harness.portalClient.mu.Lock()
	if len(harness.portalClient.binds) != 1 || string(harness.portalClient.binds[0].secrets[gcpAccessTokenCredentialName]) != "ya29.tofu-project-token" {
		harness.portalClient.mu.Unlock()
		t.Fatalf("expected 1 Service Portal bind with ya29.tofu-project-token, got %d binds", len(harness.portalClient.binds))
	}
	harness.portalClient.mu.Unlock()

	starts := harness.recordedStarts()
	if len(starts) != 4 {
		t.Fatalf("expected 4 StartAsync calls (setup, task-1, reset, task-2), got %d", len(starts))
	}
	wantFirstArgs := []string{"tofu", "./eval-task.sh", "./reset-stack.sh", "./eval-task.sh"}
	for idx, wantArg0 := range wantFirstArgs {
		if len(starts[idx].command) == 0 || starts[idx].command[0] != wantArg0 {
			t.Errorf("start[%d] command = %v, want %q first", idx, starts[idx].command, wantArg0)
		}
		if starts[idx].env["GOOGLE_CLOUD_PROJECT"] != "eval-tofu-proj-1" || starts[idx].env["GOOGLE_OAUTH_ACCESS_TOKEN"] != gcpAccessTokenPlaceholder {
			t.Errorf("start[%d] missing GCP project env: %+v", idx, starts[idx].env)
		}
	}

	harness.provisioner.mu.Lock()
	deletedCount := len(harness.provisioner.deleted)
	harness.provisioner.mu.Unlock()
	if deletedCount != 0 {
		t.Errorf("pooled gcp-project must not be deleted, got %d deletions", deletedCount)
	}

	// Released project is immediately leased by run2.
	reconciledRun2 := harness.reconcileUntil(t, key2, 1, func(*v1alpha1.Run) bool { return true })
	if len(reconciledRun2.Status.EvalSetPools) != 1 || reconciledRun2.Status.EvalSetPools[0].Sandboxes[0].GCPProject != "eval-tofu-proj-1" {
		t.Fatalf("expected run2 to lease released eval-tofu-proj-1, got %+v", reconciledRun2.Status.EvalSetPools)
	}
}

func TestTaskSetPool_GCPProjectEphemeralCreateAndCleanup(t *testing.T) {
	gcpResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGCPProject},
	}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{Name: "tofu-ephemeral", Image: "kube-agents-tofu:v1", Resources: gcpResources, SetupCommand: []string{"tofu", "apply", "-auto-approve"}, MaxSandboxes: ptr.To(1)},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "ephemeral-task-1", Spec: "tofu.py@e1", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh"}, Resources: gcpResources, EvalSet: "tofu-ephemeral"},
		},
	}

	run := newPendingTestRun("run-tofu-ephemeral", "eval-runner", "ephemeral-task-1")
	config := DefaultClusterConfig()
	config.GCPProjectParentFolderID = "1234567890"
	config.GCPProjectBillingAccountID = "01ABCD-23EFGH-45IJKL"
	config.ServicePortal.AllowedHosts = []string{"github.com"}

	harness := newPooledResourceTestHarness(t, config, manifest, run)
	key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}

	currentRun := harness.reconcileUntil(t, key, 1, func(*v1alpha1.Run) bool { return true })
	harness.provisioner.mu.Lock()
	if len(harness.provisioner.created) != 1 {
		harness.provisioner.mu.Unlock()
		t.Fatalf("expected 1 ephemeral project created, got %d", len(harness.provisioner.created))
	}
	createdProjectID := harness.provisioner.created[0].projectID
	harness.provisioner.mu.Unlock()

	harness.createReadyPod(t, currentRun.Status.EvalSetPools[0].Sandboxes[0].SandboxName, "pod-ephemeral-1", "10.0.0.22")
	currentRun = harness.reconcileUntil(t, key, 15, func(r *v1alpha1.Run) bool { return r.Status.Phase == v1alpha1.RunPhaseCompleted })
	if currentRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected Completed, got %s", currentRun.Status.Phase)
	}

	harness.provisioner.mu.Lock()
	deleted := append([]string(nil), harness.provisioner.deleted...)
	harness.provisioner.mu.Unlock()
	if !slices.Contains(deleted, createdProjectID) {
		t.Errorf("expected ephemeral project %q deleted on warm sandbox drain, deleted=%v", createdProjectID, deleted)
	}
}

func TestTaskSetPool_GKEClusterReuseAndContention(t *testing.T) {
	const (
		clusterResourceName = "projects/eval-fleet-1/locations/us-central1/clusters/seeded-1"
		clusterEndpoint     = "https://gke-seeded-1.us-central1.gke.goog"
	)

	gkeResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGKECluster},
	}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "gke-seeded-fleet",
				Image:        "kube-agents-gke:v1",
				Resources:    gkeResources,
				SetupCommand: []string{"./seed-fixtures.sh"},
				ResetCommand: []string{"./reset-fixtures.sh"},
				MaxSandboxes: ptr.To(1),
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "gke-set-task-1", Spec: "gke.py@s1", Image: "kube-agents-gke:v1", Command: []string{"./eval.sh", "s1"}, Resources: gkeResources, EvalSet: "gke-seeded-fleet"},
			{ID: "gke-set-task-2", Spec: "gke.py@s2", Image: "kube-agents-gke:v1", Command: []string{"./eval.sh", "s2"}, Resources: gkeResources, EvalSet: "gke-seeded-fleet"},
		},
	}

	run1 := newPendingTestRun("run-gke-set-1", "eval-runner", "gke-set-task-1", "gke-set-task-2")
	run2 := newPendingTestRun("run-gke-set-2", "eval-runner", "gke-set-task-1")
	config := DefaultClusterConfig()
	config.MaxParallelEvals = 4
	config.GKEClusterPool = []string{clusterResourceName}
	config.ServicePortal.AllowedHosts = []string{"github.com"}

	harness := newPooledResourceTestHarness(t, config, manifest, run1, run2)
	harness.resolver.endpointsByName[clusterResourceName] = clusterEndpoint
	harness.minter.tokensByProject["eval-fleet-1"] = "ya29.gke-set-token"

	key1 := types.NamespacedName{Namespace: run1.Namespace, Name: run1.Name}
	key2 := types.NamespacedName{Namespace: run2.Namespace, Name: run2.Name}

	currentRun1 := harness.reconcileUntil(t, key1, 1, func(*v1alpha1.Run) bool { return true })
	warmStatus := currentRun1.Status.EvalSetPools[0].Sandboxes[0]
	if warmStatus.GKECluster != clusterResourceName || warmStatus.GKEClusterEndpoint != clusterEndpoint {
		t.Fatalf("unexpected warm sandbox GKE lease: %+v", warmStatus)
	}

	currentRun2 := harness.reconcileUntil(t, key2, 1, func(*v1alpha1.Run) bool { return true })
	if len(currentRun2.Status.EvalSetPools) != 0 {
		t.Fatalf("expected run2 to defer while gke cluster is busy, got %+v", currentRun2.Status.EvalSetPools)
	}

	sandbox := harness.createReadyPod(t, warmStatus.SandboxName, "pod-gke-set-1", "10.0.0.31")
	if len(sandbox.Spec.PodTemplate.Spec.InitContainers) == 0 || !strings.Contains(sandbox.Spec.PodTemplate.Spec.InitContainers[0].Command[2], discovery.GKEKubeconfigPath) {
		t.Fatalf("expected sandboxd-init to write GKE kubeconfig, got %+v", sandbox.Spec.PodTemplate.Spec.InitContainers)
	}

	currentRun1 = harness.reconcileUntil(t, key1, 20, func(r *v1alpha1.Run) bool { return r.Status.Phase == v1alpha1.RunPhaseCompleted })
	if currentRun1.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected run1 Completed, got phase=%s pools=%+v", currentRun1.Status.Phase, currentRun1.Status.EvalSetPools)
	}

	starts := harness.recordedStarts()
	if len(starts) != 4 {
		t.Fatalf("expected 4 StartAsync calls (setup, task-1, reset, task-2), got %d", len(starts))
	}
	for idx, start := range starts {
		if start.env["KUBECONFIG"] != discovery.GKEKubeconfigPath || start.env["GKE_CLUSTER_NAME"] != "seeded-1" || start.env["GKE_CLUSTER_ENDPOINT"] != clusterEndpoint {
			t.Errorf("start[%d] missing GKE env: %+v", idx, start.env)
		}
	}

	reconciledRun2 := harness.reconcileUntil(t, key2, 1, func(*v1alpha1.Run) bool { return true })
	if len(reconciledRun2.Status.EvalSetPools) != 1 || reconciledRun2.Status.EvalSetPools[0].Sandboxes[0].GKECluster != clusterResourceName {
		t.Fatalf("expected run2 to lease released GKE cluster, got %+v", reconciledRun2.Status.EvalSetPools)
	}
}

func TestExtractFailureOutputTail(t *testing.T) {
	tests := []struct {
		name     string
		stderr   string
		stdout   string
		maxLines int
		maxBytes int
		want     string
	}{
		{
			name:     "prefers stderr when both are present",
			stderr:   "stderr error\n",
			stdout:   "stdout details\n",
			maxLines: 10,
			maxBytes: 1024,
			want:     "stderr error",
		},
		{
			name:     "falls back to stdout when stderr is empty",
			stderr:   "",
			stdout:   "stdout error\n",
			maxLines: 10,
			maxBytes: 1024,
			want:     "stdout error",
		},
		{
			name:     "falls back to stdout when stderr is whitespace only",
			stderr:   "   \n\t ",
			stdout:   "line1\nline2\nline3\n",
			maxLines: 2,
			maxBytes: 1024,
			want:     "line2\nline3",
		},
		{
			name:     "applies byte bound to stdout fallback",
			stderr:   "",
			stdout:   "first-long-line\nsecond-line\nlast\n",
			maxLines: 10,
			maxBytes: 16,
			want:     "last",
		},
		{
			name:     "returns empty when both streams are empty",
			stderr:   " \n ",
			stdout:   " \t ",
			maxLines: 10,
			maxBytes: 1024,
			want:     "",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			got := extractFailureOutputTail(testCase.stderr, testCase.stdout, testCase.maxLines, testCase.maxBytes)
			if got != testCase.want {
				t.Errorf("extractFailureOutputTail() = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestTaskSetPool_SetupCommandFailureFallsBackToStdoutAndLogsTail(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "stdout-setup",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-a",
				Spec:      "eval.py@a",
				Image:     "suite-runner:v1",
				Command:   []string{"./run-a.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "stdout-setup",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-setup-stdout-fallback", Namespace: "eval-runner", UID: "uid-setup-stdout"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var stdoutLines []string
	for i := 1; i <= discovery.MaxStderrLines+4; i++ {
		stdoutLines = append(stdoutLines, fmt.Sprintf("setup-stdout-line-%02d", i))
	}
	stdoutLines = append(stdoutLines, "bootstrap failed on stdout")
	fullStdout := strings.Join(stdoutLines, "\n") + "\n"

	podClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: 1,
				Stdout:   fullStdout,
				Stderr:   "",
			}, nil
		},
	}

	var logMu sync.Mutex
	var logLines []string
	captureLogger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})
	ctx := log.IntoContext(t.Context(), captureLogger)

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:                  kubeClient,
		Scheme:                  scheme,
		InstanceID:              "controller-1",
		SandboxNamespace:        "eval-runner-sandbox",
		SandboxClient:           podClient,
		ArtifactSink:            &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		MaxEvalSetSetupFailures: 1,
		Now:                     func() time.Time { return now },
		Config:                  ClusterConfig{MaxParallelEvals: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	createdPods := map[string]bool{}
	for turn := 1; turn <= 10; turn++ {
		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatalf("turn %d reconcile: %v", turn, err)
		}
		for i, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			if !createdPods[sandbox.Name] {
				createdPods[sandbox.Name] = true
				createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-uid-%d-%d", turn, i), "node-1", fmt.Sprintf("10.0.10.%d", len(createdPods)))
			}
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(ctx, req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseFailed {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(ctx, req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("Run phase = %s, want Failed", finalRun.Status.Phase)
	}
	if len(finalRun.Status.EvalSetPools) != 1 {
		t.Fatalf("expected 1 TaskSetPoolStatus, got %+v", finalRun.Status.EvalSetPools)
	}
	poolMessage := finalRun.Status.EvalSetPools[0].LastSetupFailureMessage
	if !strings.Contains(poolMessage, "bootstrap failed on stdout") {
		t.Errorf("LastSetupFailureMessage = %q, want stdout fallback tail", poolMessage)
	}
	if strings.Contains(poolMessage, "setup-stdout-line-01") {
		t.Errorf("LastSetupFailureMessage = %q, expected early stdout line to be truncated", poolMessage)
	}
	taskMessage := finalRun.Status.Evals[0].Message
	if !strings.Contains(taskMessage, "bootstrap failed on stdout") {
		t.Errorf("task message = %q, want stdout fallback tail", taskMessage)
	}

	foundSetupLog := false
	for _, line := range logLines {
		if strings.Contains(line, "Warm taskSet sandbox setupCommand failed") && strings.Contains(line, "bootstrap failed on stdout") {
			foundSetupLog = true
			if strings.Contains(line, "setup-stdout-line-01") {
				t.Errorf("setup failure log line = %q, expected bounded tail", line)
			}
			break
		}
	}
	if !foundSetupLog {
		t.Errorf("expected controller log line for setupCommand failure with stdout tail; got logs: %v", logLines)
	}
}

func TestTaskSetPool_ResetCommandFailureFallsBackToStdoutAndLogsTail(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "stdout-reset",
				Image:        "suite-runner:v1",
				Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				SetupCommand: []string{"./setup.sh"},
				ResetCommand: []string{"./reset.sh"},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "task-1",
				Spec:      "eval.py@1",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-1"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "stdout-reset",
			},
			{
				ID:        "task-2",
				Spec:      "eval.py@2",
				Image:     "suite-runner:v1",
				Command:   []string{"./run.sh", "task-2"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				EvalSet:   "stdout-reset",
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-reset-stdout-fallback", Namespace: "eval-runner", UID: "uid-reset-stdout"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	var stdoutLines []string
	for i := 1; i <= discovery.MaxStderrLines+4; i++ {
		stdoutLines = append(stdoutLines, fmt.Sprintf("reset-stdout-line-%02d", i))
	}
	stdoutLines = append(stdoutLines, "reset failed on stdout")
	fullResetStdout := strings.Join(stdoutLines, "\n") + "\n"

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
				switch {
				case slices.Equal(cfg.Command, []string{"./reset.sh"}) && podIP == "10.0.11.1":
					clientInstance.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
						State:    sandboxclient.AsyncTaskCompleted,
						ExitCode: 1,
						Stdout:   fullResetStdout,
						Stderr:   "",
					})
				default:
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

	var logMu sync.Mutex
	var logLines []string
	captureLogger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})
	ctx := log.IntoContext(t.Context(), captureLogger)

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		ClientFactory:    factory,
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{MaxParallelEvals: 1},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	seenSandboxes := map[string]bool{}
	nextIP := 1
	for turn := 1; turn <= 20; turn++ {
		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatalf("turn %d reconcile: %v", turn, err)
		}
		for _, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			if !seenSandboxes[sandbox.Name] {
				seenSandboxes[sandbox.Name] = true
				podIP := fmt.Sprintf("10.0.11.%d", nextIP)
				nextIP++
				createReadySandboxPodWithNode(t, kubeClient, sandbox.Name, fmt.Sprintf("pod-uid-reset-%d", nextIP), "node-1", podIP)
			}
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(ctx, req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase == v1alpha1.RunPhaseCompleted || updated.Status.Phase == v1alpha1.RunPhaseFailed {
			break
		}
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(ctx, req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
	}
	if len(seenSandboxes) != 2 {
		t.Errorf("expected 2 warm sandboxes (original + replacement), got %d", len(seenSandboxes))
	}

	foundResetLog := false
	for _, line := range logLines {
		if strings.Contains(line, "Warm taskSet sandbox resetCommand failed; tearing down for replacement") && strings.Contains(line, "reset failed on stdout") {
			foundResetLog = true
			if strings.Contains(line, "reset-stdout-line-01") {
				t.Errorf("reset failure log line = %q, expected bounded tail", line)
			}
			break
		}
	}
	if !foundResetLog {
		t.Errorf("expected controller log line for resetCommand failure with stdout tail; got logs: %v", logLines)
	}
}

func TestPlanSlotAllocations_WaterFillingAndStandaloneFairness(t *testing.T) {
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	reconciler := &RunReconciler{}

	makeTasks := func(taskSetName string, resources []v1alpha1.ManifestResource, count int) []v1alpha1.ManifestEval {
		tasks := make([]v1alpha1.ManifestEval, 0, count)
		for i := 1; i <= count; i++ {
			tasks = append(tasks, v1alpha1.ManifestEval{
				ID:        fmt.Sprintf("%s-task-%d", taskSetName, i),
				Spec:      fmt.Sprintf("e@%s-%d", taskSetName, i),
				Image:     "eval:v1",
				Command:   []string{"./run"},
				Resources: resources,
				EvalSet:   taskSetName,
			})
		}
		return tasks
	}

	t.Run("gives 0-active taskSets first slot then standalone tasks then water-fills catch-up", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{Name: "set-a", Image: "eval:v1", Resources: plainResources, SetupCommand: []string{"./setup.sh"}},
				{Name: "set-b", Image: "eval:v1", Resources: plainResources, SetupCommand: []string{"./setup.sh"}},
			},
		}
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{
			ID: "standalone-1", Spec: "e@s1", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources,
		})
		manifest.Evals = append(manifest.Evals, makeTasks("set-a", plainResources, 10)...)
		manifest.Evals = append(manifest.Evals, makeTasks("set-b", plainResources, 10)...)

		run := &v1alpha1.Run{
			Status: v1alpha1.RunStatus{
				EvalSetPools: []v1alpha1.EvalSetPoolStatus{
					{
						Name: "set-a",
						Sandboxes: []v1alpha1.EvalSetSandboxStatus{
							{SandboxID: "1", State: v1alpha1.EvalSetSandboxStateBusy},
							{SandboxID: "2", State: v1alpha1.EvalSetSandboxStateBusy},
						},
					},
				},
			},
		}
		for _, task := range manifest.Evals {
			run.Status.Evals = append(run.Status.Evals, v1alpha1.EvalStatus{ID: task.ID, Phase: v1alpha1.EvalPhasePending})
		}

		// Phase 1 gives 0-active set-b its 1st slot, Phase 2 gives standalone-1 a slot,
		// Phase 3 water-fills set-b (1 -> 2) before scaling set-a (2 -> 3).
		allocations := reconciler.planSlotAllocations(run, buildEvalSetPlan(manifest), fullEvalSlotBudget(4), nil, nil)
		wantOrder := []string{"set-b", "set-b", "set-a"}
		if !slices.Equal(allocations.taskSetBootOrder, wantOrder) {
			t.Fatalf("bootOrder = %v, want %v", allocations.taskSetBootOrder, wantOrder)
		}
		if allocations.standaloneSlots != 1 || allocations.standaloneKindSlots != 0 {
			t.Fatalf("standalone allocations = (%d, kind=%d), want (1, kind=0)", allocations.standaloneSlots, allocations.standaloneKindSlots)
		}
	})

	t.Run("shares kind slots across kind taskSets and standalone kind tasks before scaling taskSets past one", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{Name: "kind-a", Image: "eval:v1", Resources: kindResources},
				{Name: "kind-b", Image: "eval:v1", Resources: kindResources},
				{Name: "plain-c", Image: "eval:v1", Resources: plainResources, MaxSandboxes: ptr.To(1)},
			},
		}
		manifest.Evals = append(manifest.Evals, makeTasks("kind-a", kindResources, 5)...)
		manifest.Evals = append(manifest.Evals, makeTasks("kind-b", kindResources, 5)...)
		manifest.Evals = append(manifest.Evals, makeTasks("plain-c", plainResources, 5)...)
		manifest.Evals = append(manifest.Evals,
			v1alpha1.ManifestEval{ID: "standalone-kind", Spec: "e@sk", Image: "eval:v1", Command: []string{"./run"}, Resources: kindResources},
			v1alpha1.ManifestEval{ID: "standalone-plain", Spec: "e@sp", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources},
		)

		run := &v1alpha1.Run{}
		for _, task := range manifest.Evals {
			run.Status.Evals = append(run.Status.Evals, v1alpha1.EvalStatus{ID: task.ID, Phase: v1alpha1.EvalPhasePending})
		}

		// 3 kind slots: kind-a (1st), kind-b (1st), then standalone-kind (not starved by kind-a scaling to 2).
		allocations := reconciler.planSlotAllocations(run, buildEvalSetPlan(manifest), evalSlotBudget{totalSlots: 5, plainSlots: 5, kindSlots: 3}, nil, nil)
		wantOrder := []string{"kind-a", "kind-b", "plain-c"}
		if !slices.Equal(allocations.taskSetBootOrder, wantOrder) {
			t.Fatalf("bootOrder = %v, want %v", allocations.taskSetBootOrder, wantOrder)
		}
		if allocations.standaloneSlots != 2 || allocations.standaloneKindSlots != 1 {
			t.Fatalf("standalone allocations = (%d, kind=%d), want (2, kind=1)", allocations.standaloneSlots, allocations.standaloneKindSlots)
		}
	})
}

func TestTaskSetPool_RoundRobinAcrossTaskSetsWithBoundedSlotsAndPooledResources(t *testing.T) {
	gcpResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeGCPProject},
	}

	t.Run("bounded gcp-project pool gives each ready taskSet one project before scaling within one", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:      "gcp-fleet-noop",
					Image:     "kube-agents:v1",
					Resources: gcpResources,
				},
				{
					Name:         "gcp-fleet-tofu",
					Image:        "kube-agents-tofu:v1",
					Resources:    gcpResources,
					SetupCommand: []string{"tofu", "apply", "-auto-approve"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{ID: "noop-1", Spec: "noop@1", Image: "kube-agents:v1", Command: []string{"./eval.sh", "noop-1"}, Resources: gcpResources, EvalSet: "gcp-fleet-noop"},
				{ID: "noop-2", Spec: "noop@2", Image: "kube-agents:v1", Command: []string{"./eval.sh", "noop-2"}, Resources: gcpResources, EvalSet: "gcp-fleet-noop"},
				{ID: "noop-3", Spec: "noop@3", Image: "kube-agents:v1", Command: []string{"./eval.sh", "noop-3"}, Resources: gcpResources, EvalSet: "gcp-fleet-noop"},
				{ID: "noop-4", Spec: "noop@4", Image: "kube-agents:v1", Command: []string{"./eval.sh", "noop-4"}, Resources: gcpResources, EvalSet: "gcp-fleet-noop"},
				{ID: "tofu-1", Spec: "tofu@1", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-1"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
				{ID: "tofu-2", Spec: "tofu@2", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-2"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
				{ID: "tofu-3", Spec: "tofu@3", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-3"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
				{ID: "tofu-4", Spec: "tofu@4", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-4"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
			},
		}

		run := newPendingTestRun("run-multi-pool", "eval-runner", "noop-1", "noop-2", "noop-3", "noop-4", "tofu-1", "tofu-2", "tofu-3", "tofu-4")
		config := DefaultClusterConfig()
		config.MaxParallelEvals = 8
		config.GCPProjectPool = []string{"eval-pool-proj-1", "eval-pool-proj-2"}
		config.ServicePortal.AllowedHosts = []string{"github.com"}

		harness := newPooledResourceTestHarness(t, config, manifest, run)
		harness.minter.tokensByProject["eval-pool-proj-1"] = "ya29.proj-1"
		harness.minter.tokensByProject["eval-pool-proj-2"] = "ya29.proj-2"

		key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}
		current := harness.reconcileUntil(t, key, 1, func(*v1alpha1.Run) bool { return true })

		sandboxesByTaskSet := make(map[string][]v1alpha1.EvalSetSandboxStatus, len(current.Status.EvalSetPools))
		leasedProjects := make(map[string]string)
		for _, poolStatus := range current.Status.EvalSetPools {
			sandboxesByTaskSet[poolStatus.Name] = poolStatus.Sandboxes
			for _, sandboxStatus := range poolStatus.Sandboxes {
				if sandboxStatus.GCPProject != "" {
					leasedProjects[sandboxStatus.GCPProject] = poolStatus.Name
				}
			}
		}

		if len(sandboxesByTaskSet["gcp-fleet-noop"]) != 1 {
			t.Fatalf("gcp-fleet-noop sandboxes = %d, want 1 (%+v)", len(sandboxesByTaskSet["gcp-fleet-noop"]), current.Status.EvalSetPools)
		}
		if len(sandboxesByTaskSet["gcp-fleet-tofu"]) != 1 {
			t.Fatalf("gcp-fleet-tofu sandboxes = %d, want 1 (%+v)", len(sandboxesByTaskSet["gcp-fleet-tofu"]), current.Status.EvalSetPools)
		}
		if len(leasedProjects) != 2 {
			t.Fatalf("expected 2 distinct leased GCP projects across both taskSets, got %v", leasedProjects)
		}
	})

	t.Run("avoids booting extra cold sandbox for small setupCommand taskSet initially and during tail drain", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name:      "gcp-fleet-noop",
					Image:     "kube-agents:v1",
					Resources: gcpResources,
				},
				{
					Name:         "gcp-fleet-tofu",
					Image:        "kube-agents-tofu:v1",
					Resources:    gcpResources,
					SetupCommand: []string{"tofu", "apply", "-auto-approve"},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{ID: "noop-1", Spec: "noop@1", Image: "kube-agents:v1", Command: []string{"./eval.sh", "noop-1"}, Resources: gcpResources, EvalSet: "gcp-fleet-noop"},
				{ID: "noop-2", Spec: "noop@2", Image: "kube-agents:v1", Command: []string{"./eval.sh", "noop-2"}, Resources: gcpResources, EvalSet: "gcp-fleet-noop"},
				{ID: "tofu-1", Spec: "tofu@1", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-1"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
				{ID: "tofu-2", Spec: "tofu@2", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-2"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
				{ID: "tofu-3", Spec: "tofu@3", Image: "kube-agents-tofu:v1", Command: []string{"./eval.sh", "tofu-3"}, Resources: gcpResources, EvalSet: "gcp-fleet-tofu"},
			},
		}

		run := newPendingTestRun("run-tail-guard", "eval-runner", "noop-1", "noop-2", "tofu-1", "tofu-2", "tofu-3")
		config := DefaultClusterConfig()
		config.MaxParallelEvals = 8
		config.GCPProjectPool = []string{"eval-tail-proj-1", "eval-tail-proj-2", "eval-tail-proj-3", "eval-tail-proj-4"}
		config.ServicePortal.AllowedHosts = []string{"github.com"}

		harness := newPooledResourceTestHarness(t, config, manifest, run)
		harness.minter.tokensByProject["eval-tail-proj-1"] = "ya29.tail-1"
		harness.minter.tokensByProject["eval-tail-proj-2"] = "ya29.tail-2"
		harness.minter.tokensByProject["eval-tail-proj-3"] = "ya29.tail-3"
		harness.minter.tokensByProject["eval-tail-proj-4"] = "ya29.tail-4"

		// Hold tofu-1 Running until gcp-fleet-noop has completely drained and freed its 2 projects.
		var tofuTask1ExecutionID string
		var holdMu sync.Mutex
		releaseTofu1 := false
		fakeClient := harness.reconciler.SandboxClient.(*sandboxclient.FakeClient)
		originalStart := fakeClient.StartAsyncFn
		fakeClient.StartAsyncFn = func(ctx context.Context, executionID string, processConfig sandboxclient.ProcessConfig) error {
			if err := originalStart(ctx, executionID, processConfig); err != nil {
				return err
			}
			if slices.Equal(processConfig.Command, []string{"./eval.sh", "tofu-1"}) {
				holdMu.Lock()
				tofuTask1ExecutionID = executionID
				if !releaseTofu1 {
					fakeClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
				}
				holdMu.Unlock()
			}
			return nil
		}

		key := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}

		// Turn 1: even with 4 projects and 8 slots available, fresh gcp-fleet-tofu (activeCount=0,
		// 3 tasks, setupCommand set) boots only 1 sandbox while gcp-fleet-noop (no setupCommand) boots 2.
		current := harness.reconcileUntil(t, key, 1, func(*v1alpha1.Run) bool { return true })
		for _, poolStatus := range current.Status.EvalSetPools {
			switch poolStatus.Name {
			case "gcp-fleet-noop":
				if len(poolStatus.Sandboxes) != 2 {
					t.Fatalf("turn 1: gcp-fleet-noop sandboxes = %d, want 2", len(poolStatus.Sandboxes))
				}
			case "gcp-fleet-tofu":
				if len(poolStatus.Sandboxes) != 1 {
					t.Fatalf("turn 1: gcp-fleet-tofu sandboxes = %d, want 1 (amortization guard on initial boot)", len(poolStatus.Sandboxes))
				}
			}
		}

		podIndex := 1
		createdPods := make(map[string]bool)
		ensurePods := func(r *v1alpha1.Run) {
			for _, poolStatus := range r.Status.EvalSetPools {
				for _, sandboxStatus := range poolStatus.Sandboxes {
					if !createdPods[sandboxStatus.SandboxName] {
						createdPods[sandboxStatus.SandboxName] = true
						harness.createReadyPod(t, sandboxStatus.SandboxName, fmt.Sprintf("pod-tail-%d", podIndex), fmt.Sprintf("10.0.20.%d", podIndex))
						podIndex++
					}
				}
			}
		}
		ensurePods(current)

		// Advance until noop-1 and noop-2 are Completed (both noop sandboxes drained, 3 projects free)
		// while tofu-1 is still Running and tofu-2/tofu-3 (2-task tail) remain Pending.
		current = harness.reconcileUntil(t, key, 10, func(r *v1alpha1.Run) bool {
			ensurePods(r)
			noopDone := 0
			tofuRunning := false
			for _, taskStatus := range r.Status.Evals {
				if strings.HasPrefix(taskStatus.ID, "noop-") && taskStatus.Phase == v1alpha1.EvalPhaseCompleted {
					noopDone++
				}
				if taskStatus.ID == "tofu-1" && taskStatus.Phase == v1alpha1.EvalPhaseRunning {
					tofuRunning = true
				}
			}
			return noopDone == 2 && tofuRunning
		})

		// Run one more reconcile after projects are free to confirm tofu does not scale out for its 2-task tail.
		current = harness.reconcileUntil(t, key, 1, func(*v1alpha1.Run) bool { return true })
		for _, poolStatus := range current.Status.EvalSetPools {
			if poolStatus.Name == "gcp-fleet-tofu" {
				if poolStatus.NextSandboxSequence != 1 || len(poolStatus.Sandboxes) != 1 {
					t.Fatalf("expected gcp-fleet-tofu to keep 1 warm sandbox for 2-task tail, got %+v", poolStatus)
				}
			}
		}

		// Release tofu-1 and drive the Run to completion.
		holdMu.Lock()
		releaseTofu1 = true
		fakeClient.SetAsyncTaskStatus(tofuTask1ExecutionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
		holdMu.Unlock()

		finalRun := harness.reconcileUntil(t, key, 20, func(r *v1alpha1.Run) bool {
			ensurePods(r)
			return r.Status.Phase == v1alpha1.RunPhaseCompleted
		})
		if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Fatalf("Run phase = %s, want Completed", finalRun.Status.Phase)
		}

		tofuSetupRuns := 0
		for _, started := range harness.recordedStarts() {
			if slices.Equal(started.command, []string{"tofu", "apply", "-auto-approve"}) {
				tofuSetupRuns++
			}
		}
		if tofuSetupRuns != 1 {
			t.Errorf("expected tofu setupCommand to run exactly once, ran %d times", tofuSetupRuns)
		}
	})

	t.Run("bounded maxParallelEvals gives each ready taskSet one slot before scaling within one", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
		plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{Name: "set-alpha", Image: "eval:v1", Resources: plainResources, SetupCommand: []string{"./setup.sh"}},
				{Name: "set-beta", Image: "eval:v1", Resources: plainResources, SetupCommand: []string{"./setup.sh"}},
			},
			Evals: []v1alpha1.ManifestEval{
				{ID: "a1", Spec: "e@a1", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-alpha"},
				{ID: "a2", Spec: "e@a2", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-alpha"},
				{ID: "a3", Spec: "e@a3", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-alpha"},
				{ID: "a4", Spec: "e@a4", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-alpha"},
				{ID: "b1", Spec: "e@b1", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-beta"},
				{ID: "b2", Spec: "e@b2", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-beta"},
				{ID: "b3", Spec: "e@b3", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-beta"},
				{ID: "b4", Spec: "e@b4", Image: "eval:v1", Command: []string{"./run"}, Resources: plainResources, EvalSet: "set-beta"},
			},
		}
		run := newPendingTestRun("run-slot-rr", "eval-runner", "a1", "a2", "a3", "a4", "b1", "b2", "b3", "b4")
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 2},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("reconcile: %v", err)
		}

		countsByTaskSet := make(map[string]int)
		for _, sandbox := range listTaskSetSandboxes(t, kubeClient) {
			countsByTaskSet[sandbox.Annotations[discovery.AnnotationEvalSetName]]++
		}
		if countsByTaskSet["set-alpha"] != 1 || countsByTaskSet["set-beta"] != 1 {
			t.Fatalf("booted sandboxes by taskSet = %v, want set-alpha=1 set-beta=1", countsByTaskSet)
		}
	})
}

func TestTaskSetPool_RetainsTaskSetMembershipAndTimingSummariesAfterCompletion(t *testing.T) {
	scheme := setupScheme(t)
	var clockMu sync.Mutex
	now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
	getNow := func() time.Time {
		clockMu.Lock()
		defer clockMu.Unlock()
		return now
	}
	advanceNow := func(delta time.Duration) {
		clockMu.Lock()
		defer clockMu.Unlock()
		now = now.Add(delta)
	}

	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "suite-alpha",
				Image:        "suite-runner:v1",
				Resources:    plainResources,
				SetupCommand: []string{"./setup.sh"},
				ResetCommand: []string{"./reset.sh"},
				MaxSandboxes: ptr.To(1),
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "standalone/basic", Spec: "eval.py@standalone", Image: "suite-runner:v1", Command: []string{"./run-standalone.sh"}, Resources: plainResources},
			{ID: "alpha/task-1", Spec: "eval.py@t1", Image: "suite-runner:v1", Command: []string{"./run-task.sh", "1"}, Resources: plainResources, EvalSet: "suite-alpha"},
			{ID: "alpha/task-2", Spec: "eval.py@t2", Image: "suite-runner:v1", Command: []string{"./run-task.sh", "2"}, Resources: plainResources, EvalSet: "suite-alpha"},
			{ID: "alpha/task-3", Spec: "eval.py@t3", Image: "suite-runner:v1", Command: []string{"./run-task.sh", "3"}, Resources: plainResources, EvalSet: "suite-alpha"},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-timing-summary", Namespace: "eval-runner", UID: "uid-timing-summary"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	sandbox1Name := discovery.EvalSetSandboxNameForRun(run.Name, "suite-alpha", "1")
	sandbox2Name := discovery.EvalSetSandboxNameForRun(run.Name, "suite-alpha", "2")
	sandbox3Name := discovery.EvalSetSandboxNameForRun(run.Name, "suite-alpha", "3")
	standaloneSandboxName := discovery.EvalSandboxNameForRun(run.Name, "standalone/basic")

	var deleteMu sync.Mutex
	failSandbox3Delete := true
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		WithInterceptorFuncs(interceptor.Funcs{
			Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				if sandbox, ok := obj.(*sandboxv1beta1.Sandbox); ok {
					deleteMu.Lock()
					switch sandbox.Name {
					case sandbox1Name:
						deleteMu.Unlock()
						advanceNow(1 * time.Second)
						return c.Delete(ctx, obj, opts...)
					case sandbox2Name:
						deleteMu.Unlock()
						advanceNow(2 * time.Second)
						return c.Delete(ctx, obj, opts...)
					case sandbox3Name:
						shouldFail := failSandbox3Delete
						deleteMu.Unlock()
						if shouldFail {
							return errors.New("transient apiserver delete timeout")
						}
						advanceNow(250 * time.Millisecond)
						return c.Delete(ctx, obj, opts...)
					default:
						deleteMu.Unlock()
					}
				}
				return c.Delete(ctx, obj, opts...)
			},
		}).
		Build()

	setup1ID := fmt.Sprintf("%s-setup", sandbox1Name)
	setup2ID := fmt.Sprintf("%s-setup", sandbox2Name)
	setup3ID := fmt.Sprintf("%s-setup", sandbox3Name)
	reset2ID := fmt.Sprintf("%s-reset-1", sandbox2Name)
	reset3ID := fmt.Sprintf("%s-reset-1", sandbox3Name)

	podClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/results.json" {
				return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
			}
			return nil, fmt.Errorf("not found: %s", filePath)
		},
	}
	podClient.StartAsyncFn = func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
		podClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
		return nil
	}

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		SandboxClient:    podClient,
		Now:              getNow,
		Config:           ClusterConfig{MaxParallelEvals: 2, PollProgressInterval: 2 * time.Second},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	reconcileStep := func(step string) *v1alpha1.Run {
		t.Helper()
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("%s reconcile: %v", step, err)
		}
		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("%s get run: %v", step, err)
		}
		return &updated
	}

	// Step 1: initializes all 4 tasks, boots standalone/basic sandbox and warm sandbox 1 for suite-alpha.
	reconcileStep("init+boot-standalone-and-sandbox-1")
	createReadySandboxPodWithNode(t, kubeClient, standaloneSandboxName, "pod-standalone-1", "node-1", "10.0.10.10")
	createReadySandboxPodWithNode(t, kubeClient, sandbox1Name, "pod-timing-1", "node-1", "10.0.10.1")
	advanceNow(4 * time.Second)
	reconcileStep("dispatch-standalone-and-sandbox-1-setup")

	// Step 2: standalone/basic completes; warm sandbox 1 setupCommand fails at +11s total (11000ms), teardown +1s, boots sandbox 2.
	advanceNow(7 * time.Second)
	podClient.SetAsyncTaskStatus(
		asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "standalone/basic"}),
		sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0},
	)
	podClient.SetAsyncTaskStatus(setup1ID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 1,
		Stderr:   "bootstrap failed",
	})
	reconcileStep("standalone-complete-and-sandbox-1-setup-fail-boot-2")

	// Step 3: sandbox 2 boots, pod ready at +4s -> starts setupCommand, succeeds at +20s total (20000ms).
	createReadySandboxPodWithNode(t, kubeClient, sandbox2Name, "pod-timing-2", "node-1", "10.0.10.2")
	advanceNow(4 * time.Second)
	reconcileStep("sandbox-2-start-setup")
	advanceNow(16 * time.Second)
	podClient.SetAsyncTaskStatus(setup2ID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	reconcileStep("sandbox-2-setup-ok-and-lease-task-1")

	// Step 4: alpha/task-1 completes -> starts resetCommand, fails after 6s (6000ms), teardown +2s, boots sandbox 3.
	advanceNow(5 * time.Second)
	podClient.SetAsyncTaskStatus(
		asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "alpha/task-1"}),
		sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0},
	)
	reconcileStep("task-1-complete-and-start-reset-2")
	advanceNow(6 * time.Second)
	podClient.SetAsyncTaskStatus(reset2ID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 2,
		Stderr:   "reset failed",
	})
	reconcileStep("reset-2-fail-and-boot-3")

	// Step 5: sandbox 3 boots, setupCommand succeeds after 14s total (14000ms), runs alpha/task-2, resetCommand succeeds in 3s (3000ms).
	createReadySandboxPodWithNode(t, kubeClient, sandbox3Name, "pod-timing-3", "node-1", "10.0.10.3")
	advanceNow(4 * time.Second)
	reconcileStep("sandbox-3-start-setup")
	advanceNow(10 * time.Second)
	podClient.SetAsyncTaskStatus(setup3ID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	reconcileStep("sandbox-3-setup-ok-and-lease-task-2")

	advanceNow(4 * time.Second)
	podClient.SetAsyncTaskStatus(
		asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "alpha/task-2"}),
		sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0},
	)
	reconcileStep("task-2-complete-and-start-reset-3")

	advanceNow(3 * time.Second)
	podClient.SetAsyncTaskStatus(reset3ID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
	})
	reconcileStep("reset-3-ok-and-lease-task-3")

	// Step 6: alpha/task-3 completes -> sandbox 3 drain fails Delete once (persists Deleting), then succeeds 2s later (+250ms in interceptor = 2250ms).
	advanceNow(4 * time.Second)
	podClient.SetAsyncTaskStatus(
		asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "alpha/task-3"}),
		sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0},
	)
	deletingRun := reconcileStep("task-3-complete-first-delete-fails")
	if len(deletingRun.Status.EvalSetPools) != 1 || len(deletingRun.Status.EvalSetPools[0].Sandboxes) != 1 ||
		deletingRun.Status.EvalSetPools[0].Sandboxes[0].State != v1alpha1.EvalSetSandboxStateDeleting {
		t.Fatalf("expected sandbox 3 persisted in Deleting state after transient delete error, got %+v", deletingRun.Status.EvalSetPools)
	}

	deleteMu.Lock()
	failSandbox3Delete = false
	deleteMu.Unlock()
	advanceNow(2 * time.Second)
	// Final reconcile sees all tasks finished, deletes leftover sandbox 3 (or retries Deleting -> completes Run).
	finalRun := reconcileStep("retry-delete-and-complete-run")
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		finalRun = reconcileStep("finalize-run")
	}

	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("final Run phase = %s, want Completed", finalRun.Status.Phase)
	}
	if remaining := listTaskSetSandboxes(t, kubeClient); len(remaining) != 0 {
		t.Errorf("expected 0 remaining warm sandboxes, got %d", len(remaining))
	}

	// Verify TaskSet membership on Run.status.tasks[] (present for TaskSet tasks, omitted for standalone tasks).
	tasksByID := make(map[string]v1alpha1.EvalStatus, len(finalRun.Status.Evals))
	for _, taskStatus := range finalRun.Status.Evals {
		tasksByID[taskStatus.ID] = taskStatus
	}
	for _, taskID := range []string{"alpha/task-1", "alpha/task-2", "alpha/task-3"} {
		taskStatus := tasksByID[taskID]
		if taskStatus.Phase != v1alpha1.EvalPhaseCompleted {
			t.Errorf("task %s phase = %s, want Completed", taskID, taskStatus.Phase)
		}
		if taskStatus.EvalSet != "suite-alpha" {
			t.Errorf("task %s TaskSet = %q, want %q", taskID, taskStatus.EvalSet, "suite-alpha")
		}
	}
	standaloneStatus := tasksByID["standalone/basic"]
	if standaloneStatus.Phase != v1alpha1.EvalPhaseCompleted {
		t.Errorf("standalone/basic phase = %s, want Completed", standaloneStatus.Phase)
	}
	if standaloneStatus.EvalSet != "" {
		t.Errorf("standalone/basic TaskSet = %q, want empty", standaloneStatus.EvalSet)
	}

	// Verify TaskSetPoolStatus retains compact timing summaries with 0 active sandboxes.
	if len(finalRun.Status.EvalSetPools) != 1 {
		t.Fatalf("len(TaskSetPools) = %d, want 1 (%+v)", len(finalRun.Status.EvalSetPools), finalRun.Status.EvalSetPools)
	}
	poolStatus := finalRun.Status.EvalSetPools[0]
	if poolStatus.Name != "suite-alpha" {
		t.Errorf("pool Name = %q, want %q", poolStatus.Name, "suite-alpha")
	}
	if len(poolStatus.Sandboxes) != 0 {
		t.Errorf("expected 0 active sandboxes after completion, got %+v", poolStatus.Sandboxes)
	}
	if poolStatus.Timing == nil {
		t.Fatalf("expected non-nil Timing summary on completed TaskSetPoolStatus")
	}

	wantSetup := v1alpha1.EvalSetStepTiming{
		CompletedCount:            2,
		FailedCount:               1,
		TotalDurationMilliseconds: 45000,
		MinDurationMilliseconds:   11000,
		MaxDurationMilliseconds:   20000,
	}
	if poolStatus.Timing.Setup == nil || *poolStatus.Timing.Setup != wantSetup {
		t.Errorf("Timing.Setup = %+v, want %+v", poolStatus.Timing.Setup, wantSetup)
	}

	wantReset := v1alpha1.EvalSetStepTiming{
		CompletedCount:            1,
		FailedCount:               1,
		TotalDurationMilliseconds: 9000,
		MinDurationMilliseconds:   3000,
		MaxDurationMilliseconds:   6000,
	}
	if poolStatus.Timing.Reset == nil || *poolStatus.Timing.Reset != wantReset {
		t.Errorf("Timing.Reset = %+v, want %+v", poolStatus.Timing.Reset, wantReset)
	}

	wantTeardown := v1alpha1.EvalSetStepTiming{
		CompletedCount:            3,
		FailedCount:               0,
		TotalDurationMilliseconds: 5250,
		MinDurationMilliseconds:   1000,
		MaxDurationMilliseconds:   2250,
	}
	if poolStatus.Timing.Teardown == nil || *poolStatus.Timing.Teardown != wantTeardown {
		t.Errorf("Timing.Teardown = %+v, want %+v", poolStatus.Timing.Teardown, wantTeardown)
	}
}

func TestTaskSetPool_FailedBulkTeardownAndPreResetPodFailureDoNotFabricateTiming(t *testing.T) {
	t.Run("failed bulk teardown on execution deadline records failed teardown without clobbering completed count", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
		deadline := metav1.NewTime(now.Add(-1 * time.Second))
		createdAt := metav1.NewTime(now.Add(-30 * time.Second))
		sandboxName := discovery.EvalSetSandboxNameForRun("run-deadline-delete-fail", "deadline-set", "2")

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-deadline-delete-fail", Namespace: "eval-runner", UID: "uid-deadline-delete-fail"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status: v1alpha1.RunStatus{
				Phase:             v1alpha1.RunPhaseRunning,
				ExecutionDeadline: &deadline,
				Evals: []v1alpha1.EvalStatus{
					{ID: "task-1", EvalSet: "deadline-set", Phase: v1alpha1.EvalPhasePending},
				},
				EvalSetPools: []v1alpha1.EvalSetPoolStatus{
					{
						Name:                "deadline-set",
						NextSandboxSequence: 2,
						Timing: &v1alpha1.EvalSetTimingSummary{
							Teardown: &v1alpha1.EvalSetStepTiming{
								CompletedCount:            1,
								TotalDurationMilliseconds: 1500,
								MinDurationMilliseconds:   1500,
								MaxDurationMilliseconds:   1500,
							},
						},
						Sandboxes: []v1alpha1.EvalSetSandboxStatus{
							{
								SandboxID:   "2",
								SandboxName: sandboxName,
								State:       v1alpha1.EvalSetSandboxStateBooting,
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
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run, sandboxObj).
			WithStatusSubresource(run).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if sandbox, ok := obj.(*sandboxv1beta1.Sandbox); ok && sandbox.Name == sandboxName {
						now = now.Add(800 * time.Millisecond)
						return errors.New("apiserver delete failed")
					}
					return c.Delete(ctx, obj, opts...)
				},
			}).
			Build()

		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    &sandboxclient.FakeClient{},
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{MaxParallelEvals: 1},
		}

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("deadline reconcile: %v", err)
		}

		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if updated.Status.Phase != v1alpha1.RunPhaseFailed {
			t.Fatalf("Run phase = %s, want Failed", updated.Status.Phase)
		}
		if len(updated.Status.EvalSetPools[0].Sandboxes) != 0 {
			t.Errorf("expected Sandboxes cleared, got %+v", updated.Status.EvalSetPools[0].Sandboxes)
		}
		wantTeardown := v1alpha1.EvalSetStepTiming{
			CompletedCount:            1,
			FailedCount:               1,
			TotalDurationMilliseconds: 2300,
			MinDurationMilliseconds:   800,
			MaxDurationMilliseconds:   1500,
		}
		if got := updated.Status.EvalSetPools[0].Timing.Teardown; got == nil || *got != wantTeardown {
			t.Errorf("Timing.Teardown = %+v, want %+v", got, wantTeardown)
		}
	})

	t.Run("unhealthy pod before reset tears down without fabricating a 0ms failed reset", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 7, 12, 0, 0, 0, time.UTC)
		sandboxName := discovery.EvalSetSandboxNameForRun("run-unhealthy-before-reset", "reset-set", "1")
		sandboxObj := &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: sandboxName, Namespace: "eval-runner-sandbox"},
		}
		failedPod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "pod-failed", Namespace: "eval-runner-sandbox"},
			Status:     corev1.PodStatus{Phase: corev1.PodFailed, Message: "OOMKilled"},
		}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(sandboxObj).
			WithInterceptorFuncs(interceptor.Funcs{
				Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
					if sandbox, ok := obj.(*sandboxv1beta1.Sandbox); ok && sandbox.Name == sandboxName {
						now = now.Add(400 * time.Millisecond)
					}
					return c.Delete(ctx, obj, opts...)
				},
			}).
			Build()

		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			Now:              func() time.Time { return now },
		}
		run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "run-unhealthy-before-reset", Namespace: "eval-runner"}}
		pool := &evalSetPool{taskSetName: "reset-set", sandboxes: map[string]*warmSandbox{}}
		warm := &warmSandbox{sandboxID: "1", sandboxName: sandboxName, state: v1alpha1.EvalSetSandboxStateIdle}
		taskSet := v1alpha1.ManifestEvalSet{Name: "reset-set", ResetCommand: []string{"./reset.sh"}}

		outcome := reconciler.startWarmSandboxReset(t.Context(), run, pool, warm, taskSet, sandboxObj, failedPod)
		applyWarmSandboxTimingOutcome(outcome)

		if !outcome.removeFromPool {
			t.Fatalf("expected unhealthy sandbox removed from pool")
		}
		if pool.timing == nil || pool.timing.Reset != nil {
			t.Errorf("expected no Reset timing recorded when pod already failed before reset, got %+v", pool.timing)
		}
		wantTeardown := v1alpha1.EvalSetStepTiming{
			CompletedCount:            1,
			TotalDurationMilliseconds: 400,
			MinDurationMilliseconds:   400,
			MaxDurationMilliseconds:   400,
		}
		if pool.timing == nil || pool.timing.Teardown == nil || *pool.timing.Teardown != wantTeardown {
			t.Errorf("Timing.Teardown = %+v, want %+v", pool.timing.Teardown, wantTeardown)
		}
	})
}

func TestEvalSetPool_PropagatesEvalModelEnv(t *testing.T) {
	const targetModel = "google/gemini-2.5-pro"

	sandboxResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
	}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:         "model-suite",
				Image:        "kube-agents-eval:v1",
				Resources:    sandboxResources,
				SetupCommand: []string{"./setup.sh"},
				ResetCommand: []string{"./reset.sh"},
				MaxSandboxes: ptr.To(1),
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "suite/eval-1", Image: "kube-agents-eval:v1", Command: []string{"./eval.sh", "1"}, Resources: sandboxResources, EvalSet: "model-suite"},
			{ID: "suite/eval-2", Image: "kube-agents-eval:v1", Command: []string{"./eval.sh", "2"}, Resources: sandboxResources, EvalSet: "model-suite"},
		},
	}

	run := newPendingTestRun("run-evalset-model", "eval-runner", "suite/eval-1", "suite/eval-2")
	run.Spec.Model = targetModel

	config := DefaultClusterConfig()
	config.MaxParallelEvals = 4
	harness := newPooledResourceTestHarness(t, config, manifest, run)
	runKey := types.NamespacedName{Namespace: run.Namespace, Name: run.Name}

	currentRun := harness.reconcileUntil(t, runKey, 1, func(*v1alpha1.Run) bool { return true })
	if len(currentRun.Status.EvalSetPools) != 1 || len(currentRun.Status.EvalSetPools[0].Sandboxes) != 1 {
		t.Fatalf("expected 1 warm sandbox created, got pools=%+v", currentRun.Status.EvalSetPools)
	}
	warmStatus := currentRun.Status.EvalSetPools[0].Sandboxes[0]
	sandbox := harness.createReadyPod(t, warmStatus.SandboxName, "pod-evalset-model-1", "10.0.0.41")

	var foundContainerModelEnv bool
	var foundContainerOutDirectoryEnv bool
	for _, envVar := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
		if envVar.Name == discovery.EvalModelEnvironmentVariable {
			foundContainerModelEnv = true
			if envVar.Value != targetModel {
				t.Errorf("container env %s = %q, want %q", discovery.EvalModelEnvironmentVariable, envVar.Value, targetModel)
			}
		}
		if envVar.Name == discovery.EvalOutDirectoryEnvironmentVariable {
			foundContainerOutDirectoryEnv = true
			if envVar.Value != discovery.SandboxOutMountPath {
				t.Errorf("container env %s = %q, want %q", discovery.EvalOutDirectoryEnvironmentVariable, envVar.Value, discovery.SandboxOutMountPath)
			}
		}
	}
	if !foundContainerModelEnv {
		t.Errorf("expected container env %s=%q on warm evalSet sandbox, got %+v", discovery.EvalModelEnvironmentVariable, targetModel, sandbox.Spec.PodTemplate.Spec.Containers[0].Env)
	}
	if !foundContainerOutDirectoryEnv {
		t.Errorf("expected container env %s=%q on warm evalSet sandbox, got %+v", discovery.EvalOutDirectoryEnvironmentVariable, discovery.SandboxOutMountPath, sandbox.Spec.PodTemplate.Spec.Containers[0].Env)
	}

	currentRun = harness.reconcileUntil(t, runKey, 20, func(r *v1alpha1.Run) bool { return r.Status.Phase == v1alpha1.RunPhaseCompleted })
	if currentRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected run Completed, got phase=%s pools=%+v", currentRun.Status.Phase, currentRun.Status.EvalSetPools)
	}

	starts := harness.recordedStarts()
	if len(starts) != 4 {
		t.Fatalf("expected 4 StartAsync calls (setup, eval-1, reset, eval-2), got %d", len(starts))
	}
	for i, start := range starts {
		if got := start.env[discovery.EvalModelEnvironmentVariable]; got != targetModel {
			t.Errorf("start[%d] (%v) env[%s] = %q, want %q", i, start.command, discovery.EvalModelEnvironmentVariable, got, targetModel)
		}
		if got := start.env[discovery.EvalOutDirectoryEnvironmentVariable]; got != discovery.SandboxOutMountPath {
			t.Errorf("start[%d] (%v) env[%s] = %q, want %q", i, start.command, discovery.EvalOutDirectoryEnvironmentVariable, got, discovery.SandboxOutMountPath)
		}
	}
}

func TestEvalSetPool_DockerResource(t *testing.T) {
	dockerResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeDocker, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("3"), corev1.ResourceMemory: resource.MustParse("6Gi")}},
	}
	evalSet := v1alpha1.ManifestEvalSet{
		Name:         "compose-suite",
		Image:        "compose-eval:v1",
		Resources:    dockerResources,
		SetupCommand: []string{"./setup.sh"},
		MaxSandboxes: ptr.To(1),
	}

	matchingEval := v1alpha1.ManifestEval{
		ID:        "compose/matching",
		Image:     "compose-eval:v1",
		Command:   []string{"./eval.sh"},
		Resources: dockerResources,
		EvalSet:   "compose-suite",
	}
	if !isEvalEligibleForEvalSetPool(matchingEval, evalSet, nil) {
		t.Fatalf("expected matching docker eval to be eligible for docker evalSet pool")
	}

	mismatchedLimitsEval := v1alpha1.ManifestEval{
		ID:      "compose/bigger-docker",
		Image:   "compose-eval:v1",
		Command: []string{"./eval.sh"},
		Resources: []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeDocker, Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("6")}},
		},
		EvalSet: "compose-suite",
	}
	if isEvalEligibleForEvalSetPool(mismatchedLimitsEval, evalSet, nil) {
		t.Errorf("expected eval with different docker limits to be ineligible for evalSet pool")
	}

	noDockerEval := v1alpha1.ManifestEval{
		ID:        "compose/no-docker",
		Image:     "compose-eval:v1",
		Command:   []string{"./eval.sh"},
		Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		EvalSet:   "compose-suite",
	}
	if isEvalEligibleForEvalSetPool(noDockerEval, evalSet, nil) {
		t.Errorf("expected eval without docker resource to be ineligible for docker evalSet pool")
	}
}

func TestEvalSetPool_ParkAndReclaim(t *testing.T) {
	ctx, scheme := t.Context(), setupScheme(t)
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	evalSet := v1alpha1.ManifestEvalSet{
		Name:         "kind-suite",
		SetupCommand: []string{"./setup.sh"},
		ResetCommand: []string{"./reset.sh"},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-park", Namespace: "eval-runner", UID: "uid-park"},
		Spec:       v1alpha1.RunSpec{Model: "mock/model"},
	}
	sandboxName := discovery.EvalSetSandboxNameForRun(run.Name, evalSet.Name, "s1")
	sandbox := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: sandboxName, Namespace: "eval-runner-sandbox", UID: "sb-uid-1",
			Labels: map[string]string{
				discovery.LabelRole:         discovery.RoleEvalSet,
				discovery.LabelRunName:      run.Name,
				discovery.LabelRunNamespace: run.Namespace,
				discovery.LabelRunUID:       string(run.UID),
			},
			Annotations: map[string]string{
				discovery.AnnotationEvalSetName:        evalSet.Name,
				discovery.AnnotationEvalSetSandboxID:   "s1",
				discovery.AnnotationEvalSetFingerprint: "fp-abc",
			},
		},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: sandboxName, Namespace: "eval-runner-sandbox",
			OwnerReferences: []metav1.OwnerReference{{UID: sandbox.UID, Controller: ptr.To(true)}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.9.1"},
	}
	authSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetAuthSecretNameForSandbox(sandboxName), Namespace: "eval-runner"},
		Data:       map[string][]byte{"token": []byte("test-token")},
	}
	tlsSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: pki.ServerSecretName(sandboxName), Namespace: "eval-runner-sandbox"}}

	var preParkResets int
	podClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if slices.Equal(cfg.Command, evalSet.ResetCommand) {
				preParkResets++
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, sandbox, pod, authSecret, tlsSecret).Build()
	reconciler := &RunReconciler{
		Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox", SandboxClient: podClient,
		Now:    func() time.Time { return now },
		Config: ClusterConfig{WarmEvalSetIdleTTL: 10 * time.Minute},
	}

	// Eligibility guards: missing setupCommand, exclusive pooled leases, and draining runs are never parked.
	if reconciler.isWarmSandboxParkEligible(run, v1alpha1.ManifestEvalSet{Name: "no-setup"}, &warmSandbox{}, false) ||
		reconciler.isWarmSandboxParkEligible(run, v1alpha1.ManifestEvalSet{Name: "gcp", SetupCommand: []string{"s"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeGCPProject}}}, &warmSandbox{}, false) ||
		reconciler.isWarmSandboxParkEligible(run, v1alpha1.ManifestEvalSet{Name: "gke", SetupCommand: []string{"s"}}, &warmSandbox{gkeCluster: "c1"}, false) ||
		reconciler.isWarmSandboxParkEligible(run, evalSet, &warmSandbox{}, true) {
		t.Fatalf("expected ineligible warm sandboxes to return false")
	}

	// Park runs pre-park resetCommand once, clears Run ownership, stamps parked/idleSince, preserves secrets, and survives deleteAllSandboxesForRun.
	warm := &warmSandbox{sandboxID: "s1", sandboxName: sandboxName, state: v1alpha1.EvalSetSandboxStateIdle}
	pool := &evalSetPool{taskSetName: evalSet.Name, sandboxes: map[string]*warmSandbox{"s1": warm}}
	if !reconciler.parkOrTeardownWarmSandbox(ctx, run, pool, warm, evalSet, sandbox, pod, true, false) || len(pool.sandboxes) != 0 {
		t.Fatalf("expected warm sandbox parked and removed from pool, remaining=%d", len(pool.sandboxes))
	}
	var parked sandboxv1beta1.Sandbox
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(sandbox), &parked); err != nil {
		t.Fatalf("get parked sandbox: %v", err)
	}
	// Retry on already-parked sandbox is idempotent and does not re-run resetCommand.
	if alreadyParked, _ := reconciler.parkWarmSandbox(ctx, run, evalSet, warm, &parked, pod, true); !alreadyParked || preParkResets != 1 {
		t.Fatalf("idempotent park = (%v, resets=%d), want (true, 1)", alreadyParked, preParkResets)
	}
	if err := reconciler.deleteAllSandboxesForRun(ctx, run.Namespace, run.Name); err != nil {
		t.Fatalf("deleteAllSandboxesForRun: %v", err)
	}
	if !discovery.IsParkedEvalSetSandbox(&parked) || parked.Labels[discovery.LabelRunName] != "" || parked.Labels[discovery.LabelRunNamespace] != "" || parked.Labels[discovery.LabelRunUID] != "" ||
		parkedSandboxIdleSince(&parked).IsZero() {
		t.Fatalf("unexpected parked metadata: labels=%+v annotations=%+v", parked.Labels, parked.Annotations)
	}
	for _, secret := range []client.Object{authSecret, tlsSecret} {
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(secret), &corev1.Secret{}); err != nil {
			t.Fatalf("expected secret %s preserved while parked: %v", secret.GetName(), err)
		}
	}

	// Within TTL: healthy parked sandbox is kept; past TTL: sandbox and secrets are reclaimed.
	if reclaimed, err := reconciler.ReclaimParkedWarmSandboxes(ctx); err != nil || reclaimed != 0 {
		t.Fatalf("within TTL reclaim = (%d, %v), want (0, nil)", reclaimed, err)
	}
	now = now.Add(10 * time.Minute)
	if reclaimed, err := reconciler.ReclaimParkedWarmSandboxes(ctx); err != nil || reclaimed != 1 {
		t.Fatalf("expired TTL reclaim = (%d, %v), want (1, nil)", reclaimed, err)
	}
	for _, key := range []client.Object{sandbox, authSecret, tlsSecret} {
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(key), key.DeepCopyObject().(client.Object)); !apierrors.IsNotFound(err) {
			t.Fatalf("expected expired %s deleted, err=%v", key.GetName(), err)
		}
	}

	// Unhealthy pod: reclaimed immediately even before TTL expiry.
	unhealthy := parked.DeepCopy()
	unhealthy.ResourceVersion, unhealthy.Name, unhealthy.UID = "", "sb-unhealthy-parked", "sb-uid-2"
	unhealthy.Annotations[discovery.AnnotationEvalSetIdleSince] = now.UTC().Format(time.RFC3339Nano)
	failedPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: unhealthy.Name, Namespace: "eval-runner-sandbox",
			OwnerReferences: []metav1.OwnerReference{{UID: unhealthy.UID, Controller: ptr.To(true)}},
		},
		Status: corev1.PodStatus{Phase: corev1.PodFailed},
	}
	unhealthyAuth := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetAuthSecretNameForSandbox(unhealthy.Name), Namespace: "eval-runner"}}
	unhealthyTLS := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: pki.ServerSecretName(unhealthy.Name), Namespace: "eval-runner-sandbox"}}
	for _, obj := range []client.Object{unhealthy, failedPod, unhealthyAuth, unhealthyTLS} {
		if err := kubeClient.Create(ctx, obj); err != nil {
			t.Fatalf("create %s: %v", obj.GetName(), err)
		}
	}
	if reclaimed, err := reconciler.ReclaimParkedWarmSandboxes(ctx); err != nil || reclaimed != 1 {
		t.Fatalf("unhealthy pod reclaim = (%d, %v), want (1, nil)", reclaimed, err)
	}
	for _, key := range []client.Object{unhealthy, unhealthyAuth, unhealthyTLS} {
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(key), key.DeepCopyObject().(client.Object)); !apierrors.IsNotFound(err) {
			t.Fatalf("expected unhealthy %s deleted, err=%v", key.GetName(), err)
		}
	}
}

func TestEvalSetPool_AdoptParkedWarmSandbox(t *testing.T) {
	ctx, scheme := t.Context(), setupScheme(t)
	now := time.Date(2026, 12, 23, 18, 0, 0, 0, time.UTC)
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	manifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-suite", Image: "suite:v1", Resources: kindResources, SetupCommand: []string{"./setup.sh"}, ResetCommand: []string{"./reset.sh"}}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "eval-1", Spec: "e@1", Image: "suite:v1", Command: []string{"./run.sh", "1"}, Resources: kindResources, EvalSet: "kind-suite"},
			{ID: "eval-2", Spec: "e@2", Image: "suite:v1", Command: []string{"./run.sh", "2"}, Resources: kindResources, EvalSet: "kind-suite"},
		},
	}
	plan := buildEvalSetPlan(manifest)
	newRun := func(name, commit string) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", UID: types.UID("uid-" + name)},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: commit}, Model: "mock/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "eval-1", Phase: v1alpha1.EvalPhasePending}, {ID: "eval-2", Phase: v1alpha1.EvalPhasePending}}},
		}
	}
	seedParked := func(kubeClient client.Client, reconciler *RunReconciler, targetRun *v1alpha1.Run, sandboxName string, idleSince time.Time, readyStatus corev1.ConditionStatus) {
		t.Helper()
		sandbox := &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name: sandboxName, Namespace: "eval-runner-sandbox", UID: types.UID("uid-" + sandboxName), CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
				Labels: map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelEvalSetParked: "true"},
				Annotations: map[string]string{
					discovery.AnnotationEvalSetName: "kind-suite", discovery.AnnotationEvalSetSandboxID: "9",
					discovery.AnnotationEvalSetFingerprint: reconciler.resolveEvalSetSandboxRuntime(targetRun, plan, manifest.EvalSets[0]).fingerprint,
					discovery.AnnotationEvalSetIdleSince:   idleSince.UTC().Format(time.RFC3339Nano),
				},
			},
		}
		sandbox.Spec.PodTemplate.Spec.NodeSelector = map[string]string{discovery.KindNodeSelectorLabel: "true"}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: sandboxName, Namespace: "eval-runner-sandbox", UID: types.UID("pod-" + sandboxName), OwnerReferences: []metav1.OwnerReference{{UID: sandbox.UID, Controller: ptr.To(true)}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.8.1", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: readyStatus}}},
		}
		for _, object := range []client.Object{sandbox, pod,
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetAuthSecretNameForSandbox(sandboxName), Namespace: "eval-runner"}, Data: map[string][]byte{"token": []byte("tok-" + sandboxName)}},
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: pki.ServerSecretName(sandboxName), Namespace: "eval-runner-sandbox"}},
		} {
			if err := kubeClient.Create(ctx, object); err != nil {
				t.Fatal(err)
			}
		}
	}

	// 1. Saturated pool: skips PodReady=Unknown, adopts healthy match without double-counting, guards split-cluster stale Run cache, skips setupCommand, and scopes resetExecutionID with sandboxID.
	var startedIDs []string
	var setupRuns int
	podClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(_ context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			if slices.Equal(cfg.Command, manifest.EvalSets[0].SetupCommand) {
				setupRuns++
			}
			startedIDs = append(startedIDs, executionID)
			return nil
		},
		PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
		},
	}
	run := newRun("run-adopt", "sha-match")
	runClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(run).Build()
	sandboxClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	reconciler := &RunReconciler{
		Client: sandboxClient, RunClient: runClient, RunAPIReader: runClient, Scheme: scheme, InstanceID: "ctrl-new", SandboxNamespace: "eval-runner-sandbox", SandboxClient: podClient,
		Now: func() time.Time { return now }, Config: ClusterConfig{MaxParallelEvals: 2, MaxParallelKindSandboxes: 2, GlobalMaxParallelEvals: 2},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	seedParked(sandboxClient, reconciler, run, "sandbox-unknown", now.Add(-time.Minute), corev1.ConditionUnknown)
	seedParked(sandboxClient, reconciler, run, "sandbox-ready", now.Add(-2*time.Minute), corev1.ConditionTrue)
	req := ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}
	if res, err := reconciler.Reconcile(ctx, req); err != nil || !res.Requeue {
		t.Fatalf("Reconcile(adopt) = (%+v, %v), want Requeue=true", res, err)
	}
	var claimed sandboxv1beta1.Sandbox
	if err := sandboxClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: "sandbox-ready"}, &claimed); err != nil ||
		discovery.IsParkedEvalSetSandbox(&claimed) || claimed.Labels[discovery.LabelRunName] != run.Name || claimed.Annotations[discovery.AnnotationControllerInstance] != "ctrl-new" || claimed.Annotations[discovery.AnnotationEvalSetSandboxID] != "1" {
		t.Fatalf("unexpected claimed sandbox: err=%v labels=%+v annotations=%+v", err, claimed.Labels, claimed.Annotations)
	}
	if _, err := reconciler.reconcileExistingEvalSetPools(ctx, req, run.DeepCopy(), plan, false, reconciler.newResourceScheduler(run)); err != nil {
		t.Fatal(err)
	}
	if err := sandboxClient.Get(ctx, client.ObjectKeyFromObject(&claimed), &sandboxv1beta1.Sandbox{}); err != nil {
		t.Fatalf("expected adopted sandbox preserved in split-cluster stale cache: %v", err)
	}
	for range 2 {
		if _, err := reconciler.Reconcile(ctx, req); err != nil {
			t.Fatal(err)
		}
	}
	if wantResetID := fmt.Sprintf("%s-%s-1-reset-1", run.Name, "sandbox-ready"); setupRuns != 0 || !slices.Contains(startedIDs, wantResetID) {
		t.Fatalf("setupRuns=%d startedIDs=%v, want setupRuns=0 and reset %q", setupRuns, startedIDs, wantResetID)
	}

	// 2. Optimistic-concurrency conflict falls through to next parked sandbox; mismatch does not adopt; higher-ROI competing PR blocks backfill adoption.
	runConflict, runMismatch, prRun := newRun("run-conflict", "sha-c"), newRun("run-mismatch", "sha-other"), newRun("run-pr", "sha-pr")
	runConflict.Labels, prRun.Labels = map[string]string{LabelRole: RoleCandidateBackfill}, map[string]string{consumer.LabelPR: "99"}
	var injectedConflict, failStatus, failRepark, injectedReparkConflict bool
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(runConflict, runMismatch, prRun).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if sandbox, ok := obj.(*sandboxv1beta1.Sandbox); ok {
					if sandbox.Name == "sandbox-second" && !injectedConflict {
						injectedConflict = true
						return apierrors.NewConflict(sandboxv1beta1.GroupVersion.WithResource("sandboxes").GroupResource(), sandbox.Name, errors.New("concurrent claim"))
					}
					if discovery.IsParkedEvalSetSandbox(sandbox) && failStatus {
						if failRepark {
							return errors.New("repark failed")
						}
						if !injectedReparkConflict {
							injectedReparkConflict = true
							return apierrors.NewConflict(sandboxv1beta1.GroupVersion.WithResource("sandboxes").GroupResource(), sandbox.Name, errors.New("status bump"))
						}
					}
				}
				return underlying.Update(ctx, obj, opts...)
			},
			SubResourceUpdate: func(ctx context.Context, underlying client.Client, subResource string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResource == "status" && failStatus {
					return errors.New("status write failed")
				}
				return underlying.SubResource(subResource).Update(ctx, obj, opts...)
			},
		}).Build()
	testReconciler := &RunReconciler{Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox", Now: func() time.Time { return now }, Config: ClusterConfig{MaxParallelEvals: 1, MaxParallelKindSandboxes: 2}}
	testReconciler.SetCachedManifest(prRun.Namespace, prRun.Name, &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "eval-1", Resources: kindResources}}})
	seedParked(kubeClient, testReconciler, runConflict, "sandbox-first", now.Add(-time.Minute), corev1.ConditionTrue)
	seedParked(kubeClient, testReconciler, runConflict, "sandbox-second", now.Add(-2*time.Minute), corev1.ConditionTrue)

	// Competing higher-ROI PR blocks adoption when pool is saturated (2 parked == limit 2).
	if adopted, err := testReconciler.adoptParkedEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(runConflict)}, runConflict, plan, 1, &evalSetReconcileResult{}, testReconciler.newResourceScheduler(runConflict)); err != nil || adopted != 0 {
		t.Fatalf("expected competing PR to block backfill adoption, got (adopted=%d, err=%v)", adopted, err)
	}
	// Mismatched commit adopts nothing.
	if adopted, err := testReconciler.adoptParkedEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(runMismatch)}, runMismatch, plan, 1, &evalSetReconcileResult{}, nil); err != nil || adopted != 0 {
		t.Fatalf("expected mismatched commit to adopt 0, got (%d, %v)", adopted, err)
	}
	// Rollback on status error: conflict retries re-park when still owned by same Run; non-conflict failure deletes + cleans secrets.
	failStatus = true
	for _, fail := range []bool{false, true} {
		failRepark = fail
		if _, err := testReconciler.adoptParkedEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(runConflict)}, runConflict, plan, 1, &evalSetReconcileResult{}, nil); err == nil {
			t.Fatalf("failRepark=%v: expected status persistence error", fail)
		}
		var after sandboxv1beta1.Sandbox
		err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: "sandbox-first"}, &after)
		if !fail && (err != nil || !discovery.IsParkedEvalSetSandbox(&after) || after.Annotations[discovery.AnnotationEvalSetIdleSince] != now.Add(-time.Minute).UTC().Format(time.RFC3339Nano)) {
			t.Fatalf("expected sandbox-first re-parked after conflict retry, err=%v metadata=%+v", err, after.ObjectMeta)
		}
		if fail && (!apierrors.IsNotFound(err) || !apierrors.IsNotFound(kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: discovery.EvalSetAuthSecretNameForSandbox("sandbox-first")}, &corev1.Secret{}))) {
			t.Fatalf("expected sandbox-first and auth secret deleted on re-park failure, err=%v", err)
		}
	}
	// Conflict on sandbox-second falls through cleanly to sandbox-third.
	failStatus, injectedConflict = false, false
	seedParked(kubeClient, testReconciler, runConflict, "sandbox-third", now.Add(-3*time.Minute), corev1.ConditionTrue)
	if adopted, err := testReconciler.adoptParkedEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(runConflict)}, runConflict, plan, 1, &evalSetReconcileResult{}, nil); err != nil || adopted != 1 {
		t.Fatalf("conflict fallback adopt = (%d, %v), want (1, nil)", adopted, err)
	}
	if len(runConflict.Status.EvalSetPools) != 1 || runConflict.Status.EvalSetPools[0].Sandboxes[0].SandboxName != "sandbox-third" {
		t.Fatalf("expected conflict fallback to sandbox-third, got %+v", runConflict.Status.EvalSetPools)
	}
}

func TestEvalSetMockFailureReason(t *testing.T) {
	ownerSandbox := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "eval-warm-1", Namespace: "eval-runner-sandbox", UID: "owner-uid-1"}}
	mockSandbox := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{
		Name:            discovery.EvalSetMockSandboxName(ownerSandbox.Name, "github"),
		OwnerReferences: []metav1.OwnerReference{{APIVersion: sandboxv1beta1.GroupVersion.String(), Kind: "Sandbox", Name: ownerSandbox.Name, UID: ownerSandbox.UID, Controller: ptr.To(true)}},
	}}
	waitingPod := func(reason string) *corev1.Pod {
		return &corev1.Pod{Status: corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: "mock", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: reason}}}}}}
	}
	wrongOwner := mockSandbox.DeepCopy()
	wrongOwner.OwnerReferences[0].UID = "other-uid"
	for _, testCase := range []struct {
		name, want      string
		mock            *sandboxv1beta1.Sandbox
		pod             *corev1.Pod
		allowMissingPod bool
	}{
		{"ImagePullBackOff", "ImagePullBackOff", mockSandbox, waitingPod("ImagePullBackOff"), true},
		{"ErrImagePull", "ErrImagePull", mockSandbox, waitingPod("ErrImagePull"), true},
		{"CreateContainerConfigError", "CreateContainerConfigError", mockSandbox, waitingPod("CreateContainerConfigError"), true},
		{"ContainerCreating", "", mockSandbox, waitingPod("ContainerCreating"), true},
		{"terminated", "exit code 2", mockSandbox, &corev1.Pod{Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: "mock", State: corev1.ContainerState{Terminated: &corev1.ContainerStateTerminated{ExitCode: 2}}}}}}, true},
		{"wrong owner", "not owned", wrongOwner, nil, true},
		{"missing pod", "pod missing", mockSandbox, nil, false},
	} {
		got := evalSetMockFailureReason("github", ownerSandbox, testCase.mock, testCase.pod, testCase.allowMissingPod)
		if (testCase.want == "") != (got == "") || !strings.Contains(got, testCase.want) {
			t.Errorf("%s: got %q, want substring %q", testCase.name, got, testCase.want)
		}
	}
}

func TestEvalSetPool_CompanionMockLifecycleAndWatchMapping(t *testing.T) {
	ctx, scheme, now := t.Context(), setupScheme(t), time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	evalSet := v1alpha1.ManifestEvalSet{
		Name: "mock-suite", Image: "suite:v1", SetupCommand: []string{"./setup.sh"},
		Mocks: []v1alpha1.ManifestMockService{{Name: "github", Image: "mock-github:v1", Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTPS, Hostnames: []string{"github.test"}, TargetPort: 8080}}}},
	}
	repoSpec := v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "sha-mock"}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mock", Namespace: "eval-runner", UID: "uid-run"},
		Spec:       v1alpha1.RunSpec{Repo: repoSpec, Model: "mock/model"},
		Status:     v1alpha1.RunStatus{Evals: []v1alpha1.EvalStatus{{ID: "eval-1", Phase: v1alpha1.EvalPhasePending}}},
	}
	adoptingRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-adopt-mock", Namespace: "eval-runner", UID: "uid-adopt"},
		Spec:       v1alpha1.RunSpec{Repo: repoSpec, Model: "mock/model"},
		Status:     v1alpha1.RunStatus{Evals: []v1alpha1.EvalStatus{{ID: "eval-1", Phase: v1alpha1.EvalPhasePending}}},
	}
	plan := buildEvalSetPlan(&v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{evalSet}, Evals: []v1alpha1.ManifestEval{{ID: "eval-1", Spec: "eval.py@t1", Image: "suite:v1", Command: []string{"./run.sh"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}, EvalSet: evalSet.Name}}})
	sandboxName := discovery.EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1")
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run, adoptingRun).WithStatusSubresource(run, adoptingRun).Build()
	portalClient := &fakeServicePortalClient{}
	reconciler := &RunReconciler{
		Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
		SandboxClient: &sandboxclient.FakeClient{}, ServicePortalClient: portalClient,
		Now: func() time.Time { return now },
		Config: ClusterConfig{
			WarmEvalSetIdleTTL: 10 * time.Minute,
			ServicePortal: ServicePortalOptions{
				ServicePortalControllerOptions: ServicePortalControllerOptions{
					AllowedHosts:     DefaultServicePortalAllowedHosts,
					AllowedHTTPHosts: DefaultServicePortalAllowedHTTPHosts,
				},
			},
		},
	}
	ownerSandbox := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{
		Name: sandboxName, Namespace: "eval-runner-sandbox",
		Labels:      map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelRunName: run.Name, discovery.LabelRunNamespace: run.Namespace},
		Annotations: map[string]string{discovery.AnnotationEvalSetName: evalSet.Name, discovery.AnnotationEvalSetSandboxID: "1", discovery.AnnotationEvalSetFingerprint: reconciler.resolveEvalSetSandboxRuntime(run, plan, evalSet).fingerprint},
	}}
	ownerPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: sandboxName, Namespace: "eval-runner-sandbox", UID: "owner-pod-uid-1"},
		Spec:       corev1.PodSpec{NodeName: "worker-node-1"},
		Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.1.10", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
	authSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetAuthSecretNameForSandbox(sandboxName), Namespace: "eval-runner"}, Data: map[string][]byte{"token": []byte("test-token")}}
	for _, object := range []client.Object{ownerSandbox, ownerPod, authSecret} {
		must(kubeClient.Create(ctx, object))
	}
	warm := &warmSandbox{sandboxID: "1", sandboxName: sandboxName, state: v1alpha1.EvalSetSandboxStateBooting}
	pool := &evalSetPool{taskSetName: evalSet.Name, sandboxes: map[string]*warmSandbox{"1": warm}}
	mockSandboxName := discovery.EvalSetMockSandboxName(sandboxName, "github")
	reconcileBoot := func() warmSandboxAdvanceOutcome {
		return reconciler.reconcileBootingWarmSandbox(ctx, run, plan, pool, warm, evalSet, map[string]sandboxv1beta1.Sandbox{sandboxName: *ownerSandbox}, now, time.Minute)
	}

	// Empty owner UID guard blocks mock creation; populated UID creates companion mock Sandbox CR.
	if outcome := reconcileBoot(); !outcome.result.waitingForPod || !apierrors.IsNotFound(kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: mockSandboxName}, &sandboxv1beta1.Sandbox{})) {
		t.Fatalf("expected empty UID guard to wait without creating mock sandbox")
	}
	ownerSandbox.UID = "owner-uid-1"
	ownerPod.OwnerReferences = []metav1.OwnerReference{{UID: ownerSandbox.UID, Controller: ptr.To(true)}}
	must(kubeClient.Update(ctx, ownerSandbox))
	must(kubeClient.Update(ctx, ownerPod))
	if outcome := reconcileBoot(); !outcome.result.waitingForPod || len(portalClient.binds) != 0 {
		t.Fatalf("expected waitingForPod with zero portal binds while companion mock pod is missing, binds=%d", len(portalClient.binds))
	}
	var mockSandbox sandboxv1beta1.Sandbox
	must(kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: mockSandboxName}, &mockSandbox))
	if mockSandbox.Labels[discovery.LabelServicePortalIntercept] != "true" ||
		mockSandbox.Spec.PodTemplate.ObjectMeta.Labels[discovery.LabelServicePortalIntercept] != "true" {
		t.Fatalf("expected %q=true on companion mock sandbox and pod template, got sandbox=%+v pod=%+v",
			discovery.LabelServicePortalIntercept, mockSandbox.Labels, mockSandbox.Spec.PodTemplate.ObjectMeta.Labels)
	}
	mockSandbox.UID = "mock-uid-1"
	must(kubeClient.Update(ctx, &mockSandbox))

	// Watch mapping resolves both companion mock Sandbox and Pod to owning Run; unready/empty-IP gates setupCommand.
	mockPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: mockSandboxName, Namespace: "eval-runner-sandbox", UID: "mock-pod-uid-1",
			Labels:          map[string]string{discovery.LabelRole: discovery.RoleEvalSetMock},
			OwnerReferences: []metav1.OwnerReference{{APIVersion: sandboxv1beta1.GroupVersion.String(), Kind: "Sandbox", Name: mockSandbox.Name, UID: mockSandbox.UID, Controller: ptr.To(true)}},
		},
		Spec: corev1.PodSpec{NodeName: "worker-node-1"},
	}
	must(kubeClient.Create(ctx, mockPod))
	for _, watched := range []client.Object{&mockSandbox, mockPod} {
		if requests := reconciler.enqueueRunForSandboxOrPod(ctx, watched); len(requests) != 1 || requests[0].Name != run.Name || requests[0].Namespace != run.Namespace {
			t.Fatalf("enqueueRunForSandboxOrPod(%T) = %+v, want [%s/%s]", watched, requests, run.Namespace, run.Name)
		}
	}
	setMockStatus := func(status corev1.PodStatus) { mockPod.Status = status; must(kubeClient.Status().Update(ctx, mockPod)) }
	readyMockStatus := corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.2.20", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}
	unreadyMockStatus := corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.2.20", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionFalse}}}
	for _, blocked := range []corev1.PodStatus{{Phase: corev1.PodRunning, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}, unreadyMockStatus} {
		setMockStatus(blocked)
		if outcome := reconcileBoot(); !outcome.result.waitingForPod || warm.state != v1alpha1.EvalSetSandboxStateBooting {
			t.Fatalf("blocked mock outcome = (%v, %s), want (true, Booting)", outcome.result.waitingForPod, warm.state)
		}
	}
	setMockStatus(readyMockStatus)
	if outcome := reconcileBoot(); warm.state != v1alpha1.EvalSetSandboxStateSettingUp || !outcome.result.pollingAsync {
		t.Fatalf("ready mock outcome = (state=%s, polling=%v), want (SettingUp, true)", warm.state, outcome.result.pollingAsync)
	}
	if len(portalClient.binds) != 2 || portalClient.binds[0].podUID != string(mockPod.UID) || len(portalClient.binds[0].policy.GetRules()) != 0 || portalClient.binds[1].podUID != string(ownerPod.UID) {
		t.Fatalf("expected fail-closed mock bind + owner bind, got %+v", portalClient.binds)
	}
	if matched := portalClient.binds[1].policy.Match(portalsv1.ProtocolHTTPS, "github.test", 443); matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != "http://10.0.2.20:8080" {
		t.Fatalf("bound mock route = %+v, want BackendUrl http://10.0.2.20:8080", matched)
	}
	// Companion mock PodIP change triggers a clean re-bind with the updated BackendUrl; unchanged IP does not re-bind.
	if waiting, err := reconciler.ensureTaskSetServicePortalBound(ctx, run, evalSet, warm, ownerPod, map[string]*corev1.Pod{"github": mockPod}); waiting || err != nil || len(portalClient.binds) != 2 {
		t.Fatalf("unchanged mock IP should not re-bind: waiting=%v err=%v binds=%d", waiting, err, len(portalClient.binds))
	}
	updatedMockPod := mockPod.DeepCopy()
	updatedMockPod.Status.PodIP = "10.0.2.33"
	if waiting, err := reconciler.ensureTaskSetServicePortalBound(ctx, run, evalSet, warm, ownerPod, map[string]*corev1.Pod{"github": updatedMockPod}); waiting || err != nil || len(portalClient.binds) != 3 {
		t.Fatalf("changed mock IP should re-bind: waiting=%v err=%v binds=%d", waiting, err, len(portalClient.binds))
	}
	if matched := portalClient.binds[2].policy.Match(portalsv1.ProtocolHTTPS, "github.test", 443); matched == nil || matched.GetHttps().GetEffects().GetBackendUrl() != "http://10.0.2.33:8080" {
		t.Fatalf("re-bound mock route = %+v, want BackendUrl http://10.0.2.33:8080", matched)
	}

	// Unready mock blocks idle dispatch and parking; Ready mock allows parking (watch returns nil) and adoption (watch routes to adoptingRun); ImagePullBackOff fails boot.
	warm.state = v1alpha1.EvalSetSandboxStateIdle
	setMockStatus(unreadyMockStatus)
	var leaseResult evalSetReconcileResult
	must(reconciler.leasePendingTasksToIdleSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(run)}, run, &runEvalSetPools{pools: map[string]*evalSetPool{evalSet.Name: pool}}, plan, nil, map[string]sandboxv1beta1.Sandbox{sandboxName: *ownerSandbox}, reconciler.newResourceScheduler(run), &leaseResult))
	if !leaseResult.waitingForPod || run.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("expected unready mock to block idle dispatch, result=%+v phase=%s", leaseResult, run.Status.Evals[0].Phase)
	}
	if parked, _ := reconciler.parkWarmSandbox(ctx, run, evalSet, warm, ownerSandbox, ownerPod, false); parked {
		t.Fatalf("expected parkWarmSandbox to refuse parking while companion mock is unready")
	}
	setMockStatus(readyMockStatus)
	if parked, _ := reconciler.parkWarmSandbox(ctx, run, evalSet, warm, ownerSandbox, ownerPod, false); !parked {
		t.Fatalf("expected parkWarmSandbox to succeed once companion mock is ready")
	}
	if requests := reconciler.enqueueRunForSandboxOrPod(ctx, mockPod); len(requests) != 0 {
		t.Fatalf("parked sandbox watch requests = %+v, want empty", requests)
	}
	setMockStatus(unreadyMockStatus)
	if adopted, adoptErr := reconciler.adoptParkedEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(adoptingRun)}, adoptingRun, plan, 1, &evalSetReconcileResult{}, nil); adoptErr != nil || adopted != 0 {
		t.Fatalf("expected unready mock to block adoption, got (adopted=%d, err=%v)", adopted, adoptErr)
	}
	setMockStatus(readyMockStatus)
	if adopted, adoptErr := reconciler.adoptParkedEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(adoptingRun)}, adoptingRun, plan, 1, &evalSetReconcileResult{}, nil); adoptErr != nil || adopted != 1 {
		t.Fatalf("expected ready mock to allow adoption, got (adopted=%d, err=%v)", adopted, adoptErr)
	}
	must(kubeClient.Get(ctx, client.ObjectKeyFromObject(&mockSandbox), &sandboxv1beta1.Sandbox{}))
	if requests := reconciler.enqueueRunForSandboxOrPod(ctx, mockPod); len(requests) != 1 || requests[0].Name != adoptingRun.Name {
		t.Fatalf("adopted mock pod watch requests = %+v, want [%s/%s]", requests, adoptingRun.Namespace, adoptingRun.Name)
	}
	must(kubeClient.Get(ctx, client.ObjectKeyFromObject(ownerSandbox), ownerSandbox))
	setMockStatus(corev1.PodStatus{Phase: corev1.PodPending, ContainerStatuses: []corev1.ContainerStatus{{Name: "mock", State: corev1.ContainerState{Waiting: &corev1.ContainerStateWaiting{Reason: "ImagePullBackOff"}}}}})
	warm.state = v1alpha1.EvalSetSandboxStateBooting
	if outcome := reconcileBoot(); !outcome.removeFromPool || !strings.Contains(outcome.setupFailureReason, "ImagePullBackOff") || !apierrors.IsNotFound(kubeClient.Get(ctx, client.ObjectKeyFromObject(ownerSandbox), &sandboxv1beta1.Sandbox{})) {
		t.Fatalf("boot failure outcome = (remove=%v, reason=%q), want warm sandbox deleted with ImagePullBackOff", outcome.removeFromPool, outcome.setupFailureReason)
	}

	// Disabling Service Portal fails mock evalSet boot and bind cleanly rather than leaking mocked hostnames.
	noPortalRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mock-no-portal", Namespace: "eval-runner", UID: "uid-no-portal"},
		Spec:       v1alpha1.RunSpec{Repo: repoSpec, Model: "mock/model"},
		Status:     v1alpha1.RunStatus{Evals: []v1alpha1.EvalStatus{{ID: "eval-1", Phase: v1alpha1.EvalPhasePending}}},
	}
	must(kubeClient.Create(ctx, noPortalRun))
	noPortalReconciler := &RunReconciler{Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox", Now: func() time.Time { return now }}
	if _, err := noPortalReconciler.ensureTaskSetServicePortalBound(ctx, noPortalRun, evalSet, warm, ownerPod, map[string]*corev1.Pod{"github": mockPod}); err == nil || !strings.Contains(err.Error(), "requires service portal") {
		t.Fatalf("expected ensureTaskSetServicePortalBound error without service portal, got %v", err)
	}
	var bootResult evalSetReconcileResult
	must(noPortalReconciler.bootEvalSetSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(noPortalRun)}, noPortalRun, plan, []string{evalSet.Name}, &bootResult, noPortalReconciler.newResourceScheduler(noPortalRun)))
	if noPortalRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed || !strings.Contains(noPortalRun.Status.Evals[0].Message, "requires service portal") {
		t.Fatalf("expected mock evalSet boot without service portal to fail eval cleanly, got phase=%s msg=%q", noPortalRun.Status.Evals[0].Phase, noPortalRun.Status.Evals[0].Message)
	}

	// Multi-mock peer policy binding: waits for all PodIPs, gates Booting on bind failure, binds peer-only policies with zero secrets, blocks leasing on failed PodIP re-bind, and re-binds only affected pods.
	multiEvalSet := v1alpha1.ManifestEvalSet{Name: "multi-mock", Image: "suite:v1", Mocks: []v1alpha1.ManifestMockService{
		{Name: "github", Image: "mock-github:v1", Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTPS, Hostnames: []string{"github.test"}, TargetPort: 8080}}},
		{Name: "token-broker", Image: "mock-broker:v1", Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTP, Hostnames: []string{"token-broker.internal"}, Port: ptr.To[int32](8080), TargetPort: 9090}}},
	}}
	multiRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "run-multi-mock", Namespace: "eval-runner", UID: "uid-multi"}, Spec: v1alpha1.RunSpec{Repo: repoSpec, Model: "mock/model"}, Status: v1alpha1.RunStatus{Evals: []v1alpha1.EvalStatus{{ID: "eval-1", Phase: v1alpha1.EvalPhasePending}}}}
	multiPlan := buildEvalSetPlan(&v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "eval-1", EvalSet: multiEvalSet.Name, Command: []string{"true"}}}, EvalSets: []v1alpha1.ManifestEvalSet{multiEvalSet}})
	multiOwner := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetSandboxNameForRun(multiRun.Name, multiEvalSet.Name, "1"), Namespace: "eval-runner-sandbox", UID: "owner-uid-multi", Labels: map[string]string{discovery.LabelRunName: multiRun.Name, discovery.LabelRunNamespace: multiRun.Namespace}}, Status: sandboxv1beta1.SandboxStatus{Conditions: []metav1.Condition{{Type: string(sandboxv1beta1.SandboxConditionReady), Status: metav1.ConditionTrue}}}}
	readyPod := func(name string, uid, ownerUID types.UID, ip string) *corev1.Pod {
		return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: multiOwner.Namespace, UID: uid, OwnerReferences: []metav1.OwnerReference{{UID: ownerUID, Controller: ptr.To(true)}}}, Spec: corev1.PodSpec{NodeName: "worker-node-1"}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	}
	multiOwnerPod := readyPod(multiOwner.Name, "owner-pod-uid-multi", multiOwner.UID, "10.0.1.10")
	must(kubeClient.Create(ctx, multiRun))
	must(kubeClient.Create(ctx, multiOwner))
	must(kubeClient.Create(ctx, multiOwnerPod))
	multiMockPods := map[string]*corev1.Pod{}
	for _, mock := range multiEvalSet.Mocks {
		mockSandbox, err := discovery.BuildEvalSetMockSandbox(multiOwner, multiEvalSet.Name, mock, mock.Image, "", true)
		must(err)
		mockSandbox.UID = types.UID("sandbox-uid-" + mock.Name)
		multiMockPods[mock.Name] = readyPod(mockSandbox.Name, types.UID("pod-uid-"+mock.Name), mockSandbox.UID, "")
		must(kubeClient.Create(ctx, mockSandbox))
		must(kubeClient.Create(ctx, multiMockPods[mock.Name]))
	}
	multiWarm := &warmSandbox{sandboxID: "1", sandboxName: multiOwner.Name, state: v1alpha1.EvalSetSandboxStateBooting}
	multiPool, multiSandboxes := &evalSetPool{taskSetName: multiEvalSet.Name, sandboxes: map[string]*warmSandbox{"1": multiWarm}}, map[string]sandboxv1beta1.Sandbox{multiOwner.Name: *multiOwner}
	setMultiIP := func(name, ip string) {
		multiMockPods[name].Status.PodIP = ip
		must(kubeClient.Status().Update(ctx, multiMockPods[name]))
	}
	bootMulti := func() warmSandboxAdvanceOutcome {
		return reconciler.reconcileBootingWarmSandbox(ctx, multiRun, multiPlan, multiPool, multiWarm, multiEvalSet, multiSandboxes, now, time.Minute)
	}
	idleMulti := func() warmSandboxAdvanceOutcome {
		return reconciler.advanceWarmSandbox(ctx, multiRun, multiPlan, nil, multiSandboxes, now, time.Minute, 1024, warmSandboxAdvanceItem{pool: multiPool, warm: multiWarm, taskSetName: multiEvalSet.Name, taskSet: multiEvalSet, taskSetExists: true})
	}

	bindsStart := len(portalClient.binds)
	setMultiIP("github", "10.0.2.20")
	if out := bootMulti(); !out.result.waitingForPod || multiWarm.state != v1alpha1.EvalSetSandboxStateBooting || len(portalClient.binds) != bindsStart {
		t.Fatalf("partial PodIPs = (waiting=%v, state=%s, newBinds=%d), want (true, Booting, 0)", out.result.waitingForPod, multiWarm.state, len(portalClient.binds)-bindsStart)
	}
	setMultiIP("token-broker", "10.0.2.21")
	portalClient.bindErr = errors.New("portal unavailable")
	if out := bootMulti(); out.reconcileErr == nil || multiWarm.state != v1alpha1.EvalSetSandboxStateBooting {
		t.Fatalf("bind error = (err=%v, state=%s), want error in Booting", out.reconcileErr, multiWarm.state)
	}
	portalClient.bindErr = nil
	if out := bootMulti(); out.reconcileErr != nil || out.result.waitingForPod || multiWarm.state != v1alpha1.EvalSetSandboxStateIdle {
		t.Fatalf("boot after recovery = (state=%s, waiting=%v, err=%v), want Idle", multiWarm.state, out.result.waitingForPod, out.reconcileErr)
	}
	if p := portalClient.policies["pod-uid-github"]; p == nil || p.Match(portalsv1.ProtocolHTTP, "token-broker.internal", 8080) == nil || p.Match(portalsv1.ProtocolHTTPS, "github.test", 443) != nil || p.Match(portalsv1.ProtocolHTTPS, "generativelanguage.googleapis.com", 443) != nil {
		t.Fatalf("unexpected github mock policy: %+v", p)
	}
	if p := portalClient.policies["pod-uid-token-broker"]; p == nil || p.Match(portalsv1.ProtocolHTTPS, "github.test", 443) == nil || p.Match(portalsv1.ProtocolHTTP, "token-broker.internal", 8080) != nil {
		t.Fatalf("unexpected token-broker mock policy: %+v", p)
	}
	for _, bind := range portalClient.binds[bindsStart:] {
		if strings.HasPrefix(bind.podUID, "pod-uid-") && len(bind.secrets) != 0 {
			t.Fatalf("companion mock bind %s received secrets: %+v", bind.podUID, bind.secrets)
		}
	}
	setMultiIP("token-broker", "10.0.2.99")
	portalClient.bindErr = errors.New("re-bind failed")
	if out := idleMulti(); out.reconcileErr == nil {
		t.Fatal("expected idle reconcile error when peer mock re-bind fails")
	}
	var multiLeaseResult evalSetReconcileResult
	must(reconciler.leasePendingTasksToIdleSandboxes(ctx, ctrl.Request{NamespacedName: client.ObjectKeyFromObject(multiRun)}, multiRun, &runEvalSetPools{pools: map[string]*evalSetPool{multiEvalSet.Name: multiPool}}, multiPlan, nil, multiSandboxes, reconciler.newResourceScheduler(multiRun), &multiLeaseResult))
	if !multiLeaseResult.waitingForPod || multiRun.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("stale mock binding should block eval leasing, got result=%+v phase=%s", multiLeaseResult, multiRun.Status.Evals[0].Phase)
	}
	portalClient.bindErr = nil
	bindsBeforeRebind := len(portalClient.binds)
	if out := idleMulti(); out.reconcileErr != nil || out.result.waitingForPod {
		t.Fatalf("expected clean peer mock + owner re-bind, got waiting=%v err=%v", out.result.waitingForPod, out.reconcileErr)
	}
	if got := portalClient.policies["pod-uid-github"].Match(portalsv1.ProtocolHTTP, "token-broker.internal", 8080); got == nil || got.GetHttp().GetEffects().GetBackendUrl() != "http://10.0.2.99:9090" {
		t.Fatalf("github peer route after IP change = %+v, want http://10.0.2.99:9090", got)
	}
	var reboundPods []string
	for _, bind := range portalClient.binds[bindsBeforeRebind:] {
		reboundPods = append(reboundPods, bind.podUID)
	}
	if !slices.Equal(reboundPods, []string{"pod-uid-github", string(multiOwnerPod.UID)}) {
		t.Fatalf("rebound pods = %v, want [pod-uid-github %s]", reboundPods, multiOwnerPod.UID)
	}
	if out := idleMulti(); out.reconcileErr != nil || len(portalClient.binds) != bindsBeforeRebind+2 {
		t.Fatalf("unchanged idle reconcile should not re-bind: err=%v binds=%d", out.reconcileErr, len(portalClient.binds))
	}
}

func TestEvalSetPool_MockResetHooks(t *testing.T) {
	ctx, scheme := t.Context(), setupScheme(t)
	now := time.Date(2026, 12, 23, 21, 0, 0, 0, time.UTC)

	var (
		resetStatus   atomic.Int32
		resetDelay    atomic.Bool
		resetCalls    atomic.Int32
		redirectHit   atomic.Bool
		lastMethod    atomic.Value
		lastPath      atomic.Value
		unblockServer = make(chan struct{})
	)
	resetStatus.Store(http.StatusNoContent)
	mockServer := httptest.NewServer(http.HandlerFunc(func(responseWriter http.ResponseWriter, request *http.Request) {
		if request.URL.Path == "/redirect-target" {
			redirectHit.Store(true)
			responseWriter.WriteHeader(http.StatusOK)
			return
		}
		resetCalls.Add(1)
		lastMethod.Store(request.Method)
		lastPath.Store(request.URL.Path)
		if resetDelay.Load() {
			select {
			case <-request.Context().Done():
			case <-unblockServer:
			}
			return
		}
		statusCode := int(resetStatus.Load())
		if statusCode == http.StatusFound {
			responseWriter.Header().Set("Location", "/redirect-target")
		}
		responseWriter.WriteHeader(statusCode)
	}))
	defer func() {
		close(unblockServer)
		mockServer.Close()
	}()
	mockHost, mockPortText, err := net.SplitHostPort(mockServer.Listener.Addr().String())
	if err != nil {
		t.Fatalf("split mock server address: %v", err)
	}
	mockPortNumber, err := strconv.Atoi(mockPortText)
	if err != nil {
		t.Fatalf("parse mock server port: %v", err)
	}

	evalSet := v1alpha1.ManifestEvalSet{
		Name: "mock-suite", Image: "suite:v1", SetupCommand: []string{"./setup.sh"}, ResetTimeoutSeconds: ptr.To(5),
		Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		Mocks: []v1alpha1.ManifestMockService{
			{Name: "github", Image: "mock-github:v1", Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTPS, Hostnames: []string{"github.com"}, TargetPort: 8080}}, Reset: &v1alpha1.ManifestMockHTTPEndpoint{Path: "/_admin/reset", Port: int32(mockPortNumber)}},
			{Name: "metadata", Image: "mock-meta:v1", Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTP, Hostnames: []string{"169.254.169.254"}, TargetPort: 8081}}},
		},
	}
	evalSetWithCommand := evalSet
	evalSetWithCommand.ResetCommand = []string{"./reset.sh"}

	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "run-mock-reset", Namespace: "eval-runner", UID: "uid-run-mock-reset"}, Spec: v1alpha1.RunSpec{Model: "mock/model"}}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	podClient := &sandboxclient.FakeClient{}
	reconciler := &RunReconciler{
		Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
		SandboxClient: podClient, ServicePortalClient: &fakeServicePortalClient{},
		Now: func() time.Time { return now }, Config: ClusterConfig{WarmEvalSetIdleTTL: 10 * time.Minute},
	}
	seedSandbox := func(sandboxID string) (*sandboxv1beta1.Sandbox, *corev1.Pod, *warmSandbox) {
		t.Helper()
		name := discovery.EvalSetSandboxNameForRun(run.Name, evalSet.Name, sandboxID)
		owner := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "eval-runner-sandbox", UID: types.UID("uid-" + name),
			Labels:      map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelRunName: run.Name, discovery.LabelRunNamespace: run.Namespace, discovery.LabelRunUID: string(run.UID)},
			Annotations: map[string]string{discovery.AnnotationEvalSetFingerprint: "fp-mock-reset"},
		}}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", UID: types.UID("pod-" + name), OwnerReferences: []metav1.OwnerReference{{UID: owner.UID, Controller: ptr.To(true)}}},
			Spec:       corev1.PodSpec{NodeName: "node-1"},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.5.1", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
		authSecret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetAuthSecretNameForSandbox(name), Namespace: run.Namespace}, Data: map[string][]byte{"token": []byte("test-token")}}
		objects := []client.Object{owner, pod, authSecret}
		for _, mock := range evalSet.Mocks {
			mockSandbox, buildErr := discovery.BuildEvalSetMockSandbox(owner, evalSet.Name, mock, mock.Image, "", true)
			if buildErr != nil {
				t.Fatalf("build mock %s: %v", mock.Name, buildErr)
			}
			mockSandbox.UID = types.UID("uid-" + mockSandbox.Name)
			mockPod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{Name: mockSandbox.Name, Namespace: mockSandbox.Namespace, UID: types.UID("pod-" + mockSandbox.Name), OwnerReferences: []metav1.OwnerReference{{UID: mockSandbox.UID, Controller: ptr.To(true)}}},
				Spec:       corev1.PodSpec{NodeName: "node-1"},
				Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: mockHost, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
			}
			objects = append(objects, mockSandbox, mockPod)
		}
		for _, object := range objects {
			if createErr := kubeClient.Create(ctx, object); createErr != nil {
				t.Fatalf("create %T %s: %v", object, object.GetName(), createErr)
			}
		}
		return owner, pod, &warmSandbox{sandboxID: sandboxID, sandboxName: name, state: v1alpha1.EvalSetSandboxStateIdle}
	}
	assertDeleted := func(owner *sandboxv1beta1.Sandbox, outcome warmSandboxAdvanceOutcome, label string) {
		t.Helper()
		if !outcome.removeFromPool || outcome.resetTiming == nil || !outcome.resetTiming.failed || !apierrors.IsNotFound(kubeClient.Get(ctx, client.ObjectKeyFromObject(owner), &sandboxv1beta1.Sandbox{})) {
			t.Fatalf("%s: outcome = %+v, want warm sandbox deleted with failed reset timing", label, outcome)
		}
	}

	// Mock-only reset (no resetCommand) issues POST to reset hook and transitions directly to Idle.
	owner1, pod1, warm1 := seedSandbox("s1")
	pool := &evalSetPool{taskSetName: evalSet.Name, sandboxes: map[string]*warmSandbox{"s1": warm1}}
	outcome := reconciler.startWarmSandboxReset(ctx, run, pool, warm1, evalSet, owner1, pod1)
	if outcome.removeFromPool || warm1.state != v1alpha1.EvalSetSandboxStateIdle || warm1.resetCount != 1 || outcome.resetTiming == nil || outcome.resetTiming.failed || resetCalls.Load() != 1 || lastMethod.Load() != http.MethodPost || lastPath.Load() != "/_admin/reset" {
		t.Fatalf("mock-only reset: outcome=%+v warm=%+v calls=%d method=%v path=%v", outcome, warm1, resetCalls.Load(), lastMethod.Load(), lastPath.Load())
	}

	// Paired resetCommand + mock reset runs mock reset after resetCommand completes; pre-park reset also invokes mock hook and fails closed on 500.
	startedAt := metav1.NewTime(now.Add(-2 * time.Second))
	warm1.state, warm1.executionID, warm1.stepStartedAt = v1alpha1.EvalSetSandboxStateResetting, "reset-exec-1", &startedAt
	podClient.SetAsyncTaskStatus("reset-exec-1", sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	outcome = reconciler.reconcileResettingWarmSandbox(ctx, run, pool, warm1, evalSetWithCommand, map[string]sandboxv1beta1.Sandbox{owner1.Name: *owner1}, now)
	if outcome.removeFromPool || warm1.state != v1alpha1.EvalSetSandboxStateIdle || resetCalls.Load() != 2 {
		t.Fatalf("paired reset: outcome=%+v state=%s calls=%d", outcome, warm1.state, resetCalls.Load())
	}
	if parked, timing := reconciler.parkWarmSandbox(ctx, run, evalSet, warm1, owner1, pod1, true); !parked || timing == nil || timing.failed || resetCalls.Load() != 3 {
		t.Fatalf("pre-park mock reset: parked=%v timing=%+v calls=%d", parked, timing, resetCalls.Load())
	}
	ownerParkFail, podParkFail, warmParkFail := seedSandbox("s-park-fail")
	resetStatus.Store(http.StatusInternalServerError)
	if parked, timing := reconciler.parkWarmSandbox(ctx, run, evalSet, warmParkFail, ownerParkFail, podParkFail, true); parked || timing == nil || !timing.failed {
		t.Fatalf("pre-park 500: parked=%v timing=%+v, want failure", parked, timing)
	}

	// Non-2xx (302 redirect not followed, and 500 after resetCommand) and timeouts tear down the warm sandbox.
	ownerRedirect, podRedirect, warmRedirect := seedSandbox("s-redirect")
	resetStatus.Store(http.StatusFound)
	assertDeleted(ownerRedirect, reconciler.startWarmSandboxReset(ctx, run, pool, warmRedirect, evalSet, ownerRedirect, podRedirect), "redirect reset")
	if redirectHit.Load() {
		t.Fatalf("expected 302 redirect not to be followed")
	}
	ownerPairedFail, _, warmPairedFail := seedSandbox("s-paired-fail")
	warmPairedFail.state, warmPairedFail.executionID, warmPairedFail.stepStartedAt = v1alpha1.EvalSetSandboxStateResetting, "reset-exec-fail", &startedAt
	podClient.SetAsyncTaskStatus("reset-exec-fail", sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	resetStatus.Store(http.StatusInternalServerError)
	assertDeleted(ownerPairedFail, reconciler.reconcileResettingWarmSandbox(ctx, run, pool, warmPairedFail, evalSetWithCommand, map[string]sandboxv1beta1.Sandbox{ownerPairedFail.Name: *ownerPairedFail}, now), "paired mock failure")

	ownerTimeout, podTimeout, warmTimeout := seedSandbox("s-timeout")
	resetDelay.Store(true)
	deadline := metav1.NewTime(now.Add(80 * time.Millisecond))
	runWithDeadline := run.DeepCopy()
	runWithDeadline.Status.ExecutionDeadline = &deadline
	outcome = reconciler.startWarmSandboxReset(ctx, runWithDeadline, pool, warmTimeout, evalSet, ownerTimeout, podTimeout)
	resetDelay.Store(false)
	assertDeleted(ownerTimeout, outcome, "timeout reset")
}
