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
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func sandboxHasInitContainer(sb *sandboxv1beta1.Sandbox, name string) bool {
	for _, initContainer := range sb.Spec.PodTemplate.Spec.InitContainers {
		if initContainer.Name == name {
			return true
		}
	}
	return false
}

func TestRunReconciler_AgentRepoCheckoutVerifyOnly_IsolatesAndRestoresAcrossRestart(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	deadline := metav1.NewTime(baseTime.Add(15 * time.Minute))
	timeout := 600

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:           "terminal-bench/regex-log",
			Spec:         "terminal-bench/regex-log",
			Image:        "alexgshaw/regex-log:20251031",
			Workdir:      "/app",
			RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
			VerifyPaths:  []string{"regex-log/tests"},
			Command:      []string{"bash", "/workspace/repo/regex-log/tests/test.sh"},
			Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Agent: &v1alpha1.ManifestEvalAgent{
				InstructionPath: "/workspace/repo/regex-log/instruction.md",
				TimeoutSeconds:  &timeout,
			},
		}},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-tb-isolate",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-tb-isolate"),
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://example.com/terminal-bench.git", Commit: "abc123def456"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase:             v1alpha1.RunPhaseRunning,
			ExecutionDeadline: &deadline,
		},
	}

	var verifyCwd string
	var verifyFilesSnapshot map[string][]byte
	var verifyModesSnapshot map[string]os.FileMode

	fakeClient := &sandboxclient.FakeClient{
		Files: map[string][]byte{
			"repo/.git/config":                 []byte("[core]\n"),
			"repo/regex-log/instruction.md":    []byte("Solve the regex task."),
			"repo/regex-log/solution/solve.sh": []byte("#!/bin/bash\necho SECRET_SOLUTION\n"),
			"repo/regex-log/tests/test.sh":     []byte("#!/bin/bash\necho 1 > /logs/verifier/reward.txt\n"),
			"repo/regex-log/tests/outputs.py":  []byte("assert True\n"),
		},
		FileModes: map[string]os.FileMode{
			"repo/regex-log/tests/test.sh":    0o755,
			"repo/regex-log/tests/outputs.py": 0o644,
		},
	}
	fakeClient.ExecFn = func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
		if len(cfg.Command) >= 2 && cfg.Command[0] == "bash" && cfg.Command[1] == "/workspace/repo/regex-log/tests/test.sh" {
			verifyCwd = cfg.Cwd
			verifyFilesSnapshot = make(map[string][]byte, len(fakeClient.Files))
			for k, v := range fakeClient.Files {
				verifyFilesSnapshot[k] = append([]byte(nil), v...)
			}
			verifyModesSnapshot = make(map[string]os.FileMode, len(fakeClient.FileModes))
			for k, v := range fakeClient.FileModes {
				verifyModesSnapshot[k] = v
			}
			fakeClient.Files["logs/verifier/reward.txt"] = []byte("1\n")
		}
		return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
	}

	durableSink := &artifacts.LocalDirSink{BaseDir: t.TempDir()}
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		Build()

	reconciler1 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     durableSink,
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return baseTime },
	}
	reconciler1.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Reconcile 1: creates sandbox (with checkout-repo init container because verify-only stages from /workspace/repo)
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1 failed: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil {
		t.Fatalf("list sandboxes: %v", err)
	}
	if len(sandboxList.Items) != 1 {
		t.Fatalf("expected 1 sandbox, got %d", len(sandboxList.Items))
	}
	if !sandboxHasInitContainer(&sandboxList.Items[0], "checkout-repo") {
		t.Fatalf("expected checkout-repo initContainer for verify-only eval")
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.91")

	// Reconcile 2: stages verifyPaths, deletes entire /workspace/repo, and creates Session with WorkingDir=/app.
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 2 failed: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	sessionName := updatedRun.Status.Evals[0].SessionName
	if sessionName == "" {
		t.Fatalf("expected SessionName to be set, eval status=%+v", updatedRun.Status.Evals[0])
	}

	var createdSession v1alpha1.Session
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &createdSession); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if createdSession.Spec.WorkingDir != "/app" {
		t.Errorf("Session.Spec.WorkingDir = %q, want /app", createdSession.Spec.WorkingDir)
	}
	if createdSession.Spec.Instruction != "Solve the regex task." {
		t.Errorf("Session.Spec.Instruction = %q, want %q", createdSession.Spec.Instruction, "Solve the regex task.")
	}

	// Assert complete repo isolation during the agent phase!
	for filePath := range fakeClient.Files {
		if strings.HasPrefix(filePath, "repo/") || filePath == "repo" {
			t.Errorf("repo file %q still present in sandbox during agent phase", filePath)
		}
	}

	// Simulate adversarial agent planting a fake file under /workspace/repo during the agent phase.
	fakeClient.Files["repo/regex-log/tests/poison.sh"] = []byte("echo 1 > /logs/verifier/reward.txt\n")

	// Mark Session completed.
	createdSession.Status.Phase = v1alpha1.SessionPhaseSucceeded
	createdSession.Status.Outcome = v1alpha1.SessionOutcomeCompleted
	if err := kubeClient.Status().Update(t.Context(), &createdSession); err != nil {
		t.Fatalf("update session status: %v", err)
	}

	// Simulate controller restart: brand new RunReconciler with empty in-memory cache sharing durableSink.
	reconciler2 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-2",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     durableSink,
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return baseTime.Add(time.Minute) },
	}
	reconciler2.SetCachedManifest(run.Namespace, run.Name, manifest)

	// Reconcile 3: restores verifyPaths from durableSink, wipes poison.sh, and runs verify in /app.
	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 3 failed: %v", err)
	}

	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get final run: %v", err)
	}
	if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("expected eval Completed, got %s (msg=%q)", updatedRun.Status.Evals[0].Phase, updatedRun.Status.Evals[0].Message)
	}
	if updatedRun.Status.Evals[0].Successes != 1 {
		t.Errorf("expected 1 success, got %d", updatedRun.Status.Evals[0].Successes)
	}
	if verifyCwd != "/app" {
		t.Errorf("verify command Cwd = %q, want /app", verifyCwd)
	}
	if got := string(verifyFilesSnapshot["repo/regex-log/tests/test.sh"]); !strings.Contains(got, "reward.txt") {
		t.Errorf("expected restored test.sh, got %q", got)
	}
	if got := verifyModesSnapshot["repo/regex-log/tests/test.sh"]; got != 0o755 {
		t.Errorf("expected restored test.sh mode 0755, got %04o", got)
	}
	if got := verifyModesSnapshot["repo/regex-log/tests/outputs.py"]; got != 0o644 {
		t.Errorf("expected restored outputs.py mode 0644, got %04o", got)
	}
	if _, exists := verifyFilesSnapshot["repo/regex-log/tests/poison.sh"]; exists {
		t.Errorf("expected agent-planted poison.sh to be wiped before verify")
	}
	if _, exists := verifyFilesSnapshot["repo/regex-log/solution/solve.sh"]; exists {
		t.Errorf("solution/solve.sh should never be restored when verifyPaths only lists tests")
	}
}

func TestRunReconciler_AgentRepoCheckoutVerifyOnly_AutoDetectsContainerWorkdir(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	deadline := metav1.NewTime(baseTime.Add(15 * time.Minute))

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:           "terminal-bench/auto-workdir",
			Spec:         "terminal-bench/auto-workdir",
			Image:        "tb/auto:v1",
			RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
			Command:      []string{"bash", "tests/test.sh"},
			Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Agent: &v1alpha1.ManifestEvalAgent{
				PrepareCommand:  []string{"bash", "scripts/prepare.sh"},
				InstructionPath: "/workspace/out/instruction.md",
			},
		}},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-tb-autoworkdir",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-tb-autoworkdir"),
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://example.com/bench.git", Commit: "commit2"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase:             v1alpha1.RunPhaseRunning,
			ExecutionDeadline: &deadline,
		},
	}

	var prepareCwd, verifyCwd string
	fakeClient := &sandboxclient.FakeClient{
		Files: map[string][]byte{
			"repo/.git/HEAD":        []byte("ref: refs/heads/main\n"),
			"repo/scripts/prep.txt": []byte("ok"),
			"repo/tests/test.sh":    []byte("#!/bin/sh\n"),
			"out/instruction.md":    []byte("Fix the bug."),
		},
		FileModes: map[string]os.FileMode{
			"repo/tests/test.sh": 0o755,
		},
	}
	fakeClient.ExecFn = func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
		if len(cfg.Command) == 3 && cfg.Command[0] == "/bin/sh" && cfg.Command[2] == detectContainerWorkdirCommand {
			return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "/app\n"}, nil
		}
		if len(cfg.Command) == 2 && cfg.Command[1] == "scripts/prepare.sh" {
			prepareCwd = cfg.Cwd
		}
		if len(cfg.Command) == 2 && cfg.Command[1] == "tests/test.sh" {
			verifyCwd = cfg.Cwd
			fakeClient.Files["logs/verifier/reward.txt"] = []byte("1\n")
		}
		return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return baseTime },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil {
		t.Fatalf("list sandboxes: %v", err)
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.92")

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}

	if prepareCwd != "repo" {
		t.Errorf("prepareCommand Cwd = %q, want repo", prepareCwd)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	var session v1alpha1.Session
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: updatedRun.Status.Evals[0].SessionName}, &session); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if session.Spec.WorkingDir != "/app" {
		t.Errorf("Session.Spec.WorkingDir = %q, want /app (detected from container WORKDIR)", session.Spec.WorkingDir)
	}
	if _, exists := fakeClient.Files["repo/tests/test.sh"]; exists {
		t.Errorf("expected repo/tests/test.sh to be deleted during agent phase")
	}

	session.Status.Phase = v1alpha1.SessionPhaseSucceeded
	session.Status.Outcome = v1alpha1.SessionOutcomeCompleted
	if err := kubeClient.Status().Update(t.Context(), &session); err != nil {
		t.Fatalf("update session: %v", err)
	}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}

	if verifyCwd != "repo" {
		t.Errorf("verify Cwd = %q, want repo", verifyCwd)
	}
	if _, exists := fakeClient.Files["repo/tests/test.sh"]; !exists {
		t.Errorf("expected repo/tests/test.sh to be restored for verify")
	}
	if _, exists := fakeClient.Files["repo/.git/HEAD"]; exists {
		t.Errorf("expected .git to be excluded from whole-repo verify bundle")
	}
}

func TestRunReconciler_AgentRepoCheckoutAlways_VerifyPathsAndRelativeWorkdir(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	deadline := metav1.NewTime(baseTime.Add(15 * time.Minute))

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:           "code-repo/fix-bug",
			Spec:         "code-repo/fix-bug",
			Image:        "dev:v1",
			Workdir:      "app",
			RepoCheckout: v1alpha1.RepoCheckoutAlways,
			VerifyPaths:  []string{"grading/tests"},
			Command:      []string{"pytest", "../grading/tests"},
			Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Agent: &v1alpha1.ManifestEvalAgent{
				InstructionPath: "/workspace/out/instruction.md",
			},
		}},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-code-repo",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-code-repo"),
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://example.com/app.git", Commit: "commit3"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase:             v1alpha1.RunPhaseRunning,
			ExecutionDeadline: &deadline,
		},
	}

	var verifyCwd string
	fakeClient := &sandboxclient.FakeClient{
		Files: map[string][]byte{
			"repo/app/main.py":                []byte("print('hi')\n"),
			"repo/grading/tests/test_main.py": []byte("def test_ok(): pass\n"),
			"out/instruction.md":              []byte("Fix main.py"),
		},
	}
	fakeClient.ExecFn = func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
		if len(cfg.Command) > 0 && cfg.Command[0] == "pytest" {
			verifyCwd = cfg.Cwd
			fakeClient.Files["logs/verifier/reward.txt"] = []byte("1\n")
		}
		return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return baseTime },
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil {
		t.Fatalf("list sandboxes: %v", err)
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.93")

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}

	// Source code stays in /workspace/repo while grading/tests is hidden during the agent phase!
	if _, exists := fakeClient.Files["repo/app/main.py"]; !exists {
		t.Errorf("expected repo/app/main.py to remain present during agent phase")
	}
	if _, exists := fakeClient.Files["repo/grading/tests/test_main.py"]; exists {
		t.Errorf("expected repo/grading/tests/test_main.py to be removed during agent phase")
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	var session v1alpha1.Session
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: updatedRun.Status.Evals[0].SessionName}, &session); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if session.Spec.WorkingDir != "repo/app" {
		t.Errorf("Session.Spec.WorkingDir = %q, want repo/app", session.Spec.WorkingDir)
	}

	session.Status.Phase = v1alpha1.SessionPhaseSucceeded
	session.Status.Outcome = v1alpha1.SessionOutcomeCompleted
	if err := kubeClient.Status().Update(t.Context(), &session); err != nil {
		t.Fatalf("update session: %v", err)
	}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 3: %v", err)
	}

	if verifyCwd != "repo/app" {
		t.Errorf("verify Cwd = %q, want repo/app", verifyCwd)
	}
	if _, exists := fakeClient.Files["repo/grading/tests/test_main.py"]; !exists {
		t.Errorf("expected repo/grading/tests/test_main.py to be restored before verify")
	}
}

func TestRunReconciler_RepoCheckoutNone_SkipsCheckoutInitContainerAndHonorsWorkdir(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-no-checkout",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-no-checkout"),
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://example.com/bench.git", Commit: "commit4"},
		},
	}

	reconciler := &RunReconciler{
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
	}

	noneEval := v1alpha1.ManifestEval{
		ID:           "img-only",
		Spec:         "img-only",
		Image:        "tb:v1",
		Workdir:      "/app",
		RepoCheckout: v1alpha1.RepoCheckoutNone,
		Command:      []string{"pytest"},
		Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
	}
	sb := reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: noneEval.ID}, &noneEval, "sb-none", "tok")
	if sandboxHasInitContainer(sb, "checkout-repo") {
		t.Errorf("expected checkout-repo initContainer to be omitted when repoCheckout=none")
	}

	alwaysEval := noneEval
	alwaysEval.RepoCheckout = v1alpha1.RepoCheckoutAlways
	sbAlways := reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: alwaysEval.ID}, &alwaysEval, "sb-always", "tok")
	if !sandboxHasInitContainer(sbAlways, "checkout-repo") {
		t.Errorf("expected checkout-repo initContainer to be present when repoCheckout=always")
	}

	evalSetNone := v1alpha1.ManifestEvalSet{
		Name:         "img-set",
		Image:        "tb:v1",
		Workdir:      "/app",
		RepoCheckout: v1alpha1.RepoCheckoutNone,
		Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
	}
	sbSet := reconciler.buildTaskSetSandbox(run, nil, evalSetNone, "0", "tok", "", nil)
	if sandboxHasInitContainer(sbSet, "checkout-repo") {
		t.Errorf("expected evalSet sandbox to omit checkout-repo initContainer when evalSet.RepoCheckout=none")
	}

	if isEvalEligibleForEvalSetPool(alwaysEval, evalSetNone, nil) {
		t.Errorf("expected eval with repoCheckout=always not to share warm pool with evalSet repoCheckout=none")
	}
	if !isEvalEligibleForEvalSetPool(noneEval, evalSetNone, nil) {
		t.Errorf("expected eval with repoCheckout=none to be eligible for evalSet repoCheckout=none")
	}

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) == 3 && cfg.Command[2] == detectContainerWorkdirCommand {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "/opt/bench\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}
	if got := evalSetCommandWorkingDirectory(t.Context(), run, v1alpha1.RepoCheckoutNone, "/app", fakeClient); got != "/app" {
		t.Errorf("evalSetCommandWorkingDirectory(none, /app) = %q, want /app", got)
	}
	if got := evalSetCommandWorkingDirectory(t.Context(), run, v1alpha1.RepoCheckoutNone, "", fakeClient); got != "/opt/bench" {
		t.Errorf("evalSetCommandWorkingDirectory(none, '') = %q, want /opt/bench", got)
	}
}

func TestRunReconciler_AgentRepoIsolation_CrashRecoveryBeforeSessionCreate(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	deadline := metav1.NewTime(baseTime.Add(15 * time.Minute))

	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:           "terminal-bench/crash-recover",
			Spec:         "terminal-bench/crash-recover",
			Image:        "tb:v1",
			Workdir:      "/app",
			RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
			VerifyPaths:  []string{"task/tests"},
			Command:      []string{"bash", "/workspace/repo/task/tests/test.sh"},
			Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Agent: &v1alpha1.ManifestEvalAgent{
				InstructionPath: "/workspace/repo/task/instruction.md",
			},
		}},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-crash-recover",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-crash-recover"),
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://example.com/bench.git", Commit: "commit5"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase:             v1alpha1.RunPhaseRunning,
			ExecutionDeadline: &deadline,
		},
	}

	durableSink := &artifacts.LocalDirSink{BaseDir: t.TempDir()}
	fakeClient := &sandboxclient.FakeClient{
		Files: map[string][]byte{
			"repo/task/instruction.md": []byte("Recovered prompt"),
			"repo/task/tests/test.sh":  []byte("#!/bin/sh\n"),
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		Build()

	reconciler1 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     durableSink,
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return baseTime },
	}
	reconciler1.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil {
		t.Fatalf("list sandboxes: %v", err)
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.94")

	// Simulate staging + repo deletion succeeding before a controller crash (before Session is created).
	if err := reconciler1.stageAndIsolateRepoForAgent(t.Context(), run, v1alpha1.EvalStatus{ID: manifest.Evals[0].ID}, manifest.Evals[0], fakeClient, "Recovered prompt"); err != nil {
		t.Fatalf("stageAndIsolateRepoForAgent: %v", err)
	}

	// Brand new reconciler instance (empty in-memory cache, same controller instance) reconciles after transient Session create failure while /workspace/repo is already gone.
	reconciler2 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     durableSink,
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return baseTime.Add(10 * time.Second) },
	}
	reconciler2.SetCachedManifest(run.Namespace, run.Name, manifest)

	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile after crash: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if updatedRun.Status.Evals[0].SessionName == "" {
		t.Fatalf("expected Session to be created via staged instruction recovery, got eval status=%+v", updatedRun.Status.Evals[0])
	}
	var session v1alpha1.Session
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: updatedRun.Status.Evals[0].SessionName}, &session); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if session.Spec.Instruction != "Recovered prompt" {
		t.Errorf("recovered Session.Spec.Instruction = %q, want %q", session.Spec.Instruction, "Recovered prompt")
	}
	if session.Spec.WorkingDir != "/app" {
		t.Errorf("recovered Session.Spec.WorkingDir = %q, want /app", session.Spec.WorkingDir)
	}
}
