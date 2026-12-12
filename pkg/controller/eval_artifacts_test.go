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
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type failingTaskFileSink struct {
	*artifacts.InMemorySink
	failFilenames map[string]error
}

func isListTaskLogFilesCommand(command []string) bool {
	return len(command) == 5 &&
		command[0] == "/bin/sh" &&
		command[1] == "-c" &&
		command[2] == listTaskLogFilesScript &&
		command[3] == "_" &&
		command[4] == taskLogsSandboxDirectory
}

func (s *failingTaskFileSink) StoreEvalFile(ctx context.Context, metadata artifacts.RunMetadata, filename string, data []byte) (string, error) {
	if err, shouldFail := s.failFilenames[filename]; shouldFail {
		return "", err
	}
	return s.InMemorySink.StoreEvalFile(ctx, metadata, filename, data)
}

func TestListTaskLogFilesScript(t *testing.T) {
	runScript := func(t *testing.T, directory string) string {
		t.Helper()
		command := exec.CommandContext(t.Context(), "/bin/sh", "-c", listTaskLogFilesScript, "_", directory)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("listTaskLogFilesScript failed for %q: %v (output=%q)", directory, err, string(output))
		}
		return string(output)
	}

	t.Run("MissingDirectoryIsNoOp", func(t *testing.T) {
		missingDirectory := filepath.Join(t.TempDir(), "does-not-exist")
		if got := runScript(t, missingDirectory); got != "" {
			t.Fatalf("expected empty output for missing directory, got %q", got)
		}
	})

	t.Run("EmptyDirectoryIsNoOp", func(t *testing.T) {
		emptyDirectory := t.TempDir()
		if got := runScript(t, emptyDirectory); got != "" {
			t.Fatalf("expected empty output for empty directory, got %q", got)
		}
	})

	t.Run("SymlinkedLogsDirectoryIsSkipped", func(t *testing.T) {
		rootDirectory := t.TempDir()
		realDirectory := filepath.Join(rootDirectory, "real")
		if err := os.MkdirAll(realDirectory, 0o755); err != nil {
			t.Fatalf("mkdir real: %v", err)
		}
		if err := os.WriteFile(filepath.Join(realDirectory, "bench.log"), []byte("secret"), 0o644); err != nil {
			t.Fatalf("write file: %v", err)
		}
		symlinkDirectory := filepath.Join(rootDirectory, "logs-link")
		if err := os.Symlink(realDirectory, symlinkDirectory); err != nil {
			t.Fatalf("symlink dir: %v", err)
		}
		if got := runScript(t, symlinkDirectory); got != "" {
			t.Fatalf("expected empty output for symlinked logs directory, got %q", got)
		}
	})

	t.Run("ListsOnlyRegularNonHiddenNonSymlinkFiles", func(t *testing.T) {
		rootDirectory := t.TempDir()
		logsDirectory := filepath.Join(rootDirectory, "logs")
		if err := os.MkdirAll(filepath.Join(logsDirectory, "subdir"), 0o755); err != nil {
			t.Fatalf("mkdir subdir: %v", err)
		}
		outsideTarget := filepath.Join(rootDirectory, "outside.txt")
		if err := os.WriteFile(outsideTarget, []byte("outside"), 0o644); err != nil {
			t.Fatalf("write outside file: %v", err)
		}
		for _, relativePath := range []string{"litellm.log", "bench.log", "kind-up.log", ".hidden.log", filepath.Join("subdir", "nested.log")} {
			if err := os.WriteFile(filepath.Join(logsDirectory, relativePath), []byte("data"), 0o644); err != nil {
				t.Fatalf("write %s: %v", relativePath, err)
			}
		}
		if err := os.Symlink(outsideTarget, filepath.Join(logsDirectory, "symlink.log")); err != nil {
			t.Fatalf("create symlink: %v", err)
		}

		stdout := runScript(t, logsDirectory)
		validNames, rejectedNames, truncatedCount := parseTaskLogFileNames(stdout, defaultMaxTaskArtifacts)
		if len(rejectedNames) != 0 || truncatedCount != 0 {
			t.Fatalf("unexpected rejected=%v truncated=%d", rejectedNames, truncatedCount)
		}
		want := []string{"bench.log", "kind-up.log", "litellm.log"}
		if !reflect.DeepEqual(validNames, want) {
			t.Fatalf("got files %v, want %v", validNames, want)
		}
	})
}

func TestParseTaskLogFileNames(t *testing.T) {
	overlongName := strings.Repeat("a", maxTaskArtifactNameLength+1) + ".log"
	stdout := strings.Join([]string{
		"litellm.log",
		"bench.log",
		"bench.log",
		"kind-up.log",
		"..",
		".",
		".secret",
		"../etc/passwd",
		"foo..bar.log",
		"sub/nested.log",
		`win\path.log`,
		"bad name.log",
		"-leading-dash.log",
		"bad\x00null.log",
		overlongName,
	}, "\n")

	validNames, rejectedNames, truncatedCount := parseTaskLogFileNames(stdout, defaultMaxTaskArtifacts)
	wantValid := []string{"bench.log", "kind-up.log", "litellm.log"}
	if !reflect.DeepEqual(validNames, wantValid) {
		t.Fatalf("validNames = %v, want %v", validNames, wantValid)
	}
	if len(rejectedNames) != 11 {
		t.Fatalf("expected 11 rejected names, got %d: %v", len(rejectedNames), rejectedNames)
	}
	if truncatedCount != 0 {
		t.Fatalf("truncatedCount = %d, want 0", truncatedCount)
	}

	var manyLines []string
	for i := 25; i >= 1; i-- {
		manyLines = append(manyLines, fmt.Sprintf("file-%02d.log", i))
	}
	cappedNames, _, truncatedCount := parseTaskLogFileNames(strings.Join(manyLines, "\n"), defaultMaxTaskArtifacts)
	if len(cappedNames) != defaultMaxTaskArtifacts {
		t.Fatalf("expected %d capped names, got %d", defaultMaxTaskArtifacts, len(cappedNames))
	}
	if truncatedCount != 5 {
		t.Fatalf("truncatedCount = %d, want 5", truncatedCount)
	}
	if cappedNames[0] != "file-01.log" || cappedNames[defaultMaxTaskArtifacts-1] != "file-20.log" {
		t.Fatalf("expected sorted first 20 names, got first=%q last=%q", cappedNames[0], cappedNames[defaultMaxTaskArtifacts-1])
	}
}

func TestReconcileAsyncSandboxTask_CapturesExtraLogsOnCompletedAndFailed(t *testing.T) {
	scheme := setupScheme(t)

	testCases := []struct {
		name            string
		exitCode        int32
		stderr          string
		useLocalDirSink bool
		wantPhase       v1alpha1.EvalPhase
		wantMessagePart string
	}{
		{
			name:      "CompletedTaskCapturesSortedLogs",
			exitCode:  0,
			wantPhase: v1alpha1.EvalPhaseCompleted,
		},
		{
			name:            "CompletedTaskCapturesLogsToLocalDirSink",
			exitCode:        0,
			useLocalDirSink: true,
			wantPhase:       v1alpha1.EvalPhaseCompleted,
		},
		{
			name:            "FailedTaskCapturesLogsAndPreservesFailureMessage",
			exitCode:        2,
			stderr:          "benchmark crashed with exit 2\n",
			wantPhase:       v1alpha1.EvalPhaseFailed,
			wantMessagePart: "benchmark crashed with exit 2",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			manifest := &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{{
					ID:        "suite/extra-logs",
					Spec:      "eval.py@extra",
					Image:     "custom-task-image:v1",
					Command:   []string{"run-eval"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				}},
			}
			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-" + strings.ToLower(testCase.name), Namespace: "eval-runner"},
				Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "deadbeef"}, Model: "mockllm/model"},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
			}

			logFiles := map[string][]byte{
				"litellm.log": []byte("litellm proxy started\n"),
				"bench.log":   []byte("bench step 1 ok\nbench step 2 ok\n"),
				"kind-up.log": []byte("kind cluster ready\n"),
			}

			fakeClient := &sandboxclient.FakeClient{
				ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
					if isListTaskLogFilesCommand(cfg.Command) {
						// Intentionally unsorted to verify deterministic sorting.
						return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "litellm.log\nkind-up.log\nbench.log\n"}, nil
					}
					return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
				},
				ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
					if filePath == "/out/results.json" {
						return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
					}
					if strings.HasPrefix(filePath, "/out/logs/") {
						name := strings.TrimPrefix(filePath, "/out/logs/")
						if content, ok := logFiles[name]; ok {
							return content, nil
						}
					}
					return nil, os.ErrNotExist
				},
			}

			var sink artifacts.ArtifactSink
			if testCase.useLocalDirSink {
				sink = &artifacts.LocalDirSink{BaseDir: t.TempDir()}
			} else {
				sink = artifacts.NewInMemorySink()
			}

			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
			reconciler := &RunReconciler{
				Client:           kubeClient,
				Scheme:           scheme,
				InstanceID:       "controller-1",
				SandboxNamespace: "eval-runner-sandbox",
				SandboxClient:    fakeClient,
				ArtifactSink:     sink,
			}
			reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

			// Turn 1: create sandbox.
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn 1 error: %v", err)
			}
			var sandboxList sandboxv1beta1.SandboxList
			if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil || len(sandboxList.Items) != 1 {
				t.Fatalf("expected 1 sandbox, got %d (err=%v)", len(sandboxList.Items), err)
			}
			createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.2.10")

			// Turn 2: StartAsync.
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn 2 error: %v", err)
			}
			expectedExecutionID := asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "suite/extra-logs", Restarts: 0})
			fakeClient.SetAsyncTaskStatus(expectedExecutionID, sandboxclient.AsyncTaskStatus{
				State:    sandboxclient.AsyncTaskCompleted,
				ExitCode: testCase.exitCode,
				Stderr:   testCase.stderr,
			})

			// Turn 3: complete/fail task, capture logs, update status, delete sandbox.
			if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("turn 3 error: %v", err)
			}

			var updatedRun v1alpha1.Run
			if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
				t.Fatalf("get run: %v", err)
			}
			task := updatedRun.Status.Evals[0]
			if task.Phase != testCase.wantPhase {
				t.Fatalf("Phase = %s, want %s (message=%q)", task.Phase, testCase.wantPhase, task.Message)
			}
			if testCase.wantMessagePart != "" && !strings.Contains(task.Message, testCase.wantMessagePart) {
				t.Errorf("Message = %q, want substring %q", task.Message, testCase.wantMessagePart)
			}

			wantOrder := []string{"bench.log", "kind-up.log", "litellm.log"}
			if len(task.Artifacts) != len(wantOrder) {
				t.Fatalf("Artifacts count = %d, want %d: %+v", len(task.Artifacts), len(wantOrder), task.Artifacts)
			}
			for i, expectedName := range wantOrder {
				artifact := task.Artifacts[i]
				if artifact.Name != expectedName {
					t.Errorf("Artifacts[%d].Name = %q, want %q", i, artifact.Name, expectedName)
				}
				if !strings.HasSuffix(artifact.Path, "logs-"+expectedName) {
					t.Errorf("Artifacts[%d].Path = %q, expected logs-%s suffix", i, artifact.Path, expectedName)
				}
				if artifact.SizeBytes != int64(len(logFiles[expectedName])) {
					t.Errorf("Artifacts[%d].SizeBytes = %d, want %d", i, artifact.SizeBytes, len(logFiles[expectedName]))
				}
				loaded, loadError := sink.Load(t.Context(), artifact.Path)
				if loadError != nil {
					t.Errorf("sink.Load(%q) failed: %v", artifact.Path, loadError)
				} else if !bytes.Equal(loaded, logFiles[expectedName]) {
					t.Errorf("stored content for %s = %q, want %q", expectedName, string(loaded), string(logFiles[expectedName]))
				}
			}

			if testCase.wantPhase == v1alpha1.EvalPhaseCompleted {
				if task.LogPath == "" {
					t.Errorf("expected results.json LogPath to be preserved")
				} else if _, loadError := sink.Load(t.Context(), task.LogPath); loadError != nil {
					t.Errorf("expected results.json at %q to remain readable: %v", task.LogPath, loadError)
				}
			}

			if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil || len(sandboxList.Items) != 0 {
				t.Errorf("expected sandbox deleted after terminal capture, got %d (err=%v)", len(sandboxList.Items), err)
			}
		})
	}
}

func TestReconcileAsyncSandboxTask_CapturesExtraLogsOnTimeout(t *testing.T) {
	scheme := setupScheme(t)
	timeoutSeconds := 10
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:             "task-timeout-logs",
			Image:          "custom-task-image:v1",
			Command:        []string{"sleep", "60"},
			Resources:      []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			TimeoutSeconds: &timeoutSeconds,
		}},
	}
	currentTime := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-async-timeout-logs", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if isListTaskLogFilesCommand(cfg.Command) {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "kind-up.log\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/logs/kind-up.log" {
				return []byte("waiting for kind control-plane\n"), nil
			}
			return nil, os.ErrNotExist
		},
	}
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return currentTime },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.2.11")

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	currentTime = currentTime.Add(15 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task := updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("expected Failed, got %s", task.Phase)
	}
	if task.Message != "step task command failed: sandbox did not report completion" {
		t.Errorf("unexpected timeout message %q", task.Message)
	}
	if len(task.Artifacts) != 1 || task.Artifacts[0].Name != "kind-up.log" {
		t.Fatalf("expected kind-up.log captured on timeout, got %+v", task.Artifacts)
	}
	loaded, err := sink.Load(t.Context(), task.Artifacts[0].Path)
	if err != nil || string(loaded) != "waiting for kind control-plane\n" {
		t.Fatalf("loaded = %q (err=%v)", string(loaded), err)
	}
}

func TestExecuteTask_CapturesExtraLogsOnInspectTaskFailure(t *testing.T) {
	scheme := setupScheme(t)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:      "triage/failing-inspect",
			Workdir: "evals",
			Spec:    "eval.py@triage",
		}},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-inspect-fail-logs", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "cafebabe"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if isListTaskLogFilesCommand(cfg.Command) {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "litellm.log\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 1, Stderr: "inspect crashed\n"}, nil
		},
		ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
			if filePath == "/out/logs/litellm.log" {
				return []byte("proxy 500 error\n"), nil
			}
			return nil, os.ErrNotExist
		},
	}
	sink := artifacts.NewInMemorySink()
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     sink,
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.2.12")

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	var updatedRun v1alpha1.Run
	_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
	task := updatedRun.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("expected Failed, got %s", task.Phase)
	}
	if !strings.Contains(task.Message, "inspect crashed") {
		t.Errorf("expected failure message preserved, got %q", task.Message)
	}
	if len(task.Artifacts) != 1 || task.Artifacts[0].Name != "litellm.log" {
		t.Fatalf("expected litellm.log captured on failed inspect task, got %+v", task.Artifacts)
	}
}

func TestCaptureTaskExtraArtifacts_MissingOrEmptyLogsDirIsNoOp(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-empty", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}},
	}
	sink := artifacts.NewInMemorySink()
	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: ""}, nil
		},
	}
	reconciler := &RunReconciler{ArtifactSink: sink}

	captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-1", fakeClient)
	if captured != nil {
		t.Fatalf("expected nil artifacts for empty logs dir, got %+v", captured)
	}
	if len(fakeClient.ReadFileCalls) != 0 {
		t.Fatalf("expected 0 ReadFile calls, got %v", fakeClient.ReadFileCalls)
	}
}

func TestCaptureTaskExtraArtifacts_BoundsAndUnsafeFilenames(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-bounds", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}},
	}

	t.Run("FileCountCap", func(t *testing.T) {
		var listedNames []string
		for i := 25; i >= 1; i-- {
			listedNames = append(listedNames, fmt.Sprintf("log-%02d.txt", i))
		}
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: strings.Join(listedNames, "\n") + "\n"}, nil
			},
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				return []byte("content:" + filePath), nil
			},
		}
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{ArtifactSink: sink}

		captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-cap", fakeClient)
		if len(captured) != defaultMaxTaskArtifacts {
			t.Fatalf("expected %d artifacts, got %d", defaultMaxTaskArtifacts, len(captured))
		}
		if len(fakeClient.ReadFileCalls) != defaultMaxTaskArtifacts {
			t.Fatalf("expected %d ReadFile calls, got %d", defaultMaxTaskArtifacts, len(fakeClient.ReadFileCalls))
		}
		for i, artifact := range captured {
			wantName := fmt.Sprintf("log-%02d.txt", i+1)
			if artifact.Name != wantName {
				t.Errorf("captured[%d].Name = %q, want %q", i, artifact.Name, wantName)
			}
		}
	})

	t.Run("OversizedFilesAndLimitErrorSkipped", func(t *testing.T) {
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{
					ExitCode: 0,
					Stdout:   "too-big.log\nlimit-err.log\nok.log\n",
				}, nil
			},
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				switch filePath {
				case "/out/logs/too-big.log":
					return bytes.Repeat([]byte("x"), defaultMaxTaskArtifactBytes+1), nil
				case "/out/logs/limit-err.log":
					return nil, &discovery.LimitError{Stream: "file", Limit: sandboxclient.DefaultReadFileLimit}
				case "/out/logs/ok.log":
					return []byte("small log"), nil
				default:
					return nil, os.ErrNotExist
				}
			},
		}
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{ArtifactSink: sink}

		captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-oversize", fakeClient)
		if len(captured) != 1 || captured[0].Name != "ok.log" || captured[0].SizeBytes != 9 {
			t.Fatalf("expected only ok.log captured, got %+v", captured)
		}
	})

	t.Run("ConfiguredSinkMaxUploadBytesCapsFileSize", func(t *testing.T) {
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "large.log\nsmall.log\n"}, nil
			},
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/logs/large.log" {
					return bytes.Repeat([]byte("a"), 200), nil
				}
				return []byte("tiny"), nil
			},
		}
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{
			ArtifactSink: sink,
			Config: ClusterConfig{
				Config: sinkconfig.Config{ArtifactMaxUploadBytes: 100},
			},
		}

		captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-sink-cap", fakeClient)
		if len(captured) != 1 || captured[0].Name != "small.log" {
			t.Fatalf("expected only small.log under configured limit, got %+v", captured)
		}
	})

	t.Run("UnsafeFilenamesRejectedBeforeRead", func(t *testing.T) {
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{
					ExitCode: 0,
					Stdout:   "../secret.log\n.hidden.log\nsub/nested.log\ngood.log\n",
				}, nil
			},
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				if filePath == "/out/logs/good.log" {
					return []byte("ok"), nil
				}
				return nil, fmt.Errorf("unexpected read of %q", filePath)
			},
		}
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{ArtifactSink: sink}

		captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-unsafe", fakeClient)
		if len(captured) != 1 || captured[0].Name != "good.log" {
			t.Fatalf("expected only good.log captured, got %+v", captured)
		}
		wantReads := []string{"/out/logs/good.log"}
		if !reflect.DeepEqual(fakeClient.ReadFileCalls, wantReads) {
			t.Fatalf("ReadFileCalls = %v, want %v", fakeClient.ReadFileCalls, wantReads)
		}
	})
}

func TestCaptureTaskExtraArtifacts_UploadAndListErrorsDoNotFailCompletedTask(t *testing.T) {
	scheme := setupScheme(t)

	t.Run("UploadErrorDoesNotFailCompletedTask", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{
				ID:        "task-upload-err",
				Spec:      "eval.py@upload",
				Image:     "custom-task-image:v1",
				Command:   []string{"run-eval"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-upload-err", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				if isListTaskLogFilesCommand(cfg.Command) {
					return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "broken.log\nhealthy.log\n"}, nil
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				switch filePath {
				case "/out/results.json":
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				case "/out/logs/broken.log":
					return []byte("broken log"), nil
				case "/out/logs/healthy.log":
					return []byte("healthy log"), nil
				default:
					return nil, os.ErrNotExist
				}
			},
		}

		sink := &failingTaskFileSink{
			InMemorySink: artifacts.NewInMemorySink(),
			failFilenames: map[string]error{
				"logs-broken.log": errors.New("simulated GCS 503"),
			},
		}
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeClient,
			ArtifactSink:     sink,
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		var sandboxList sandboxv1beta1.SandboxList
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.2.13")

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		executionID := asyncTaskExecutionID(run.Name, v1alpha1.EvalStatus{ID: "task-upload-err", Restarts: 0})
		fakeClient.SetAsyncTaskStatus(executionID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
		})

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}

		var updatedRun v1alpha1.Run
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		task := updatedRun.Status.Evals[0]
		if task.Phase != v1alpha1.EvalPhaseCompleted {
			t.Fatalf("expected task to remain Completed despite extra log upload error, got %s (msg=%q)", task.Phase, task.Message)
		}
		if len(task.Artifacts) != 1 || task.Artifacts[0].Name != "healthy.log" {
			t.Fatalf("expected healthy.log recorded despite broken.log upload error, got %+v", task.Artifacts)
		}
	})

	t.Run("ListErrorDoesNotFailCompletedTask", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-list-err", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}},
		}
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return nil, errors.New("sandbox rpc error")
			},
		}
		reconciler := &RunReconciler{ArtifactSink: artifacts.NewInMemorySink()}
		if captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-list-err", fakeClient); captured != nil {
			t.Fatalf("expected nil artifacts on list error, got %+v", captured)
		}
	})

	t.Run("ReadErrorSkipsSingleFileAndContinues", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-read-err", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}},
		}
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "z.log\na.log\nmissing.log\n"}, nil
			},
			ReadFileFn: func(ctx context.Context, filePath string) ([]byte, error) {
				switch filePath {
				case "/out/logs/missing.log":
					return nil, os.ErrNotExist
				case "/out/logs/a.log":
					return []byte("alpha"), nil
				case "/out/logs/z.log":
					return []byte("zeta"), nil
				default:
					return nil, os.ErrNotExist
				}
			},
		}
		reconciler := &RunReconciler{ArtifactSink: artifacts.NewInMemorySink()}
		captured := reconciler.captureTaskExtraArtifacts(t.Context(), run, "task-read-err", fakeClient)
		var gotNames []string
		for _, artifact := range captured {
			gotNames = append(gotNames, artifact.Name)
		}
		wantNames := []string{"a.log", "z.log"}
		if !sort.StringsAreSorted(gotNames) || !reflect.DeepEqual(gotNames, wantNames) {
			t.Fatalf("gotNames = %v, want %v", gotNames, wantNames)
		}
	})
}
