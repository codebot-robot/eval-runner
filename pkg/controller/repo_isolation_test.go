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
	"slices"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func sandboxHasInitContainer(sandbox *sandboxv1beta1.Sandbox, name string) bool {
	for _, initContainer := range sandbox.Spec.PodTemplate.Spec.InitContainers {
		if initContainer.Name == name {
			return true
		}
	}
	return false
}

func TestResolveSandboxWorkingDir(t *testing.T) {
	runWithRepo := &v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo.git"}}}
	runWithoutRepo := &v1alpha1.Run{}
	detectingClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) == 3 && cfg.Command[2] == detectContainerWorkdirCommand {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "/app\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}

	testCases := []struct {
		name          string
		run           *v1alpha1.Run
		mode          v1alpha1.ManifestRepoCheckoutMode
		workdir       string
		phase         evalExecutionPhase
		sandboxClient sandboxclient.Client
		want          string
	}{
		{name: "explicit absolute workdir", run: runWithRepo, mode: v1alpha1.RepoCheckoutAlways, workdir: "/app", phase: evalPhaseAgent, want: "/app"},
		{name: "explicit container /workspace workdir", run: runWithRepo, mode: v1alpha1.RepoCheckoutVerifyOnly, workdir: "/workspace", phase: evalPhaseAgent, want: "/workspace"},
		{name: "relative workdir with repo", run: runWithRepo, mode: v1alpha1.RepoCheckoutAlways, workdir: "evals/sub", phase: evalPhaseAgent, want: "repo/evals/sub"},
		{name: "relative workdir without repo", run: runWithoutRepo, mode: v1alpha1.RepoCheckoutAlways, workdir: "evals/sub", phase: evalPhaseCommand, want: discovery.SandboxWorkspaceRoot + "/evals/sub"},
		{name: "verify-only prepare detects container WORKDIR", run: runWithRepo, mode: v1alpha1.RepoCheckoutVerifyOnly, phase: evalPhasePrepare, sandboxClient: detectingClient, want: "/app"},
		{name: "verify-only agent detects container WORKDIR", run: runWithRepo, mode: v1alpha1.RepoCheckoutVerifyOnly, phase: evalPhaseAgent, sandboxClient: detectingClient, want: "/app"},
		{name: "verify-only verify uses repo", run: runWithRepo, mode: v1alpha1.RepoCheckoutVerifyOnly, phase: evalPhaseVerify, want: "repo"},
		{name: "none detects container WORKDIR", run: runWithRepo, mode: v1alpha1.RepoCheckoutNone, phase: evalPhaseCommand, sandboxClient: detectingClient, want: "/app"},
		{name: "fallback to SandboxWorkspaceRoot", run: runWithoutRepo, mode: v1alpha1.RepoCheckoutAlways, phase: evalPhaseAgent, want: discovery.SandboxWorkspaceRoot},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := resolveSandboxWorkingDir(t.Context(), testCase.run, testCase.mode, testCase.workdir, testCase.phase, testCase.sandboxClient)
			if got != testCase.want {
				t.Errorf("resolveSandboxWorkingDir() = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestVerifyOnly_SkipsCheckoutInitContainerAndStagesFromDiscovery(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-verify-only", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/bench.git", Commit: "abc123"}},
	}
	reconciler := &RunReconciler{
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		VerifyStagingDir: t.TempDir(),
	}

	verifyOnlyEval := v1alpha1.ManifestEval{
		ID: "tb/eval1", Spec: "tb/eval1", Image: "tb:v1", Workdir: "/app",
		RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
		VerifyPaths:  []string{"examples/terminal-bench"},
		Command:      []string{"bash", discovery.SandboxRepoDirectory + "/examples/terminal-bench/run-task.sh"},
		Resources:    []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		Agent:        &v1alpha1.ManifestEvalAgent{InstructionPath: discovery.SandboxRepoDirectory + "/eval1/instruction.md"},
	}
	if sandboxHasInitContainer(reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: verifyOnlyEval.ID}, &verifyOnlyEval, "sandbox-verify-only", "token"), "checkout-repo") {
		t.Errorf("expected checkout-repo initContainer to be omitted for repoCheckout=verify-only")
	}

	noneEval := verifyOnlyEval
	noneEval.RepoCheckout = v1alpha1.RepoCheckoutNone
	noneEval.VerifyPaths = nil
	noneEval.Agent = nil
	if sandboxHasInitContainer(reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: noneEval.ID}, &noneEval, "sandbox-none", "token"), "checkout-repo") {
		t.Errorf("expected checkout-repo initContainer to be omitted for repoCheckout=none")
	}

	// Two evals sharing the same verifyPaths and equivalent instruction paths (repo-relative vs
	// legacy SandboxRepoDirectory/...) deduplicate to a single discovery tar and instruction read.
	secondEval := verifyOnlyEval
	secondEval.ID = "tb/eval2"
	secondEval.Agent = &v1alpha1.ManifestEvalAgent{InstructionPath: "eval1/instruction.md"}
	manifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{verifyOnlyEval, secondEval}}
	evalStatuses := []v1alpha1.EvalStatus{{ID: verifyOnlyEval.ID, Phase: v1alpha1.EvalPhasePending}, {ID: secondEval.ID, Phase: v1alpha1.EvalPhasePending}}

	tarCalls := 0
	instructionReadCalls := 0
	discoveryClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "tar" {
				tarCalls++
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(_ context.Context, filePath string) ([]byte, error) {
			switch filePath {
			case sandboxVerifyArchiveName:
				return []byte("archive-bytes"), nil
			case "repo/eval1/instruction.md":
				instructionReadCalls++
				return []byte("Solve eval1."), nil
			default:
				return nil, os.ErrNotExist
			}
		},
	}

	if err := reconciler.stageVerifyOnlyInputsFromDiscovery(t.Context(), run, evalStatuses, manifest, discoveryClient); err != nil {
		t.Fatalf("stageVerifyOnlyInputsFromDiscovery failed: %v", err)
	}
	if tarCalls != 1 {
		t.Errorf("expected 1 deduplicated tar call for identical verifyPaths, got %d", tarCalls)
	}
	if instructionReadCalls != 1 {
		t.Errorf("expected 1 deduplicated instruction read for equivalent repo paths, got %d", instructionReadCalls)
	}
	if !reconciler.hasRunVerifyStaging(run, evalStatuses, manifest) {
		t.Fatalf("expected hasRunVerifyStaging=true after discovery staging")
	}
	for _, instructionPath := range []string{verifyOnlyEval.Agent.InstructionPath, secondEval.Agent.InstructionPath} {
		instruction, err := reconciler.loadStagedRepoInstruction(run, instructionPath)
		if err != nil || instruction != "Solve eval1." {
			t.Fatalf("loadStagedRepoInstruction(%q) = (%q, %v), want (%q, nil)", instructionPath, instruction, err, "Solve eval1.")
		}
	}

	var pushCommands [][]string
	evalClient := &sandboxclient.FakeClient{
		ExecFn: func(_ int, _ context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			pushCommands = append(pushCommands, slices.Clone(cfg.Command))
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}
	if err := reconciler.pushStagedVerifyArchive(t.Context(), run, verifyOnlyEval, evalClient); err != nil {
		t.Fatalf("pushStagedVerifyArchive failed: %v", err)
	}
	wantRemove := []string{"rm", "-rf", "--", discovery.SandboxRepoDirectory, sandboxVerifyArchivePath}
	if len(pushCommands) < 1 || !slices.Equal(pushCommands[0], wantRemove) {
		t.Errorf("expected non-symlink-following rm first on push, got %v", pushCommands)
	}
	if len(evalClient.WriteFileCalls) != 1 || string(evalClient.WriteFileCalls[0].Data) != "archive-bytes" {
		t.Errorf("unexpected WriteFileCalls: %+v", evalClient.WriteFileCalls)
	}

	runKey := run.Namespace + "/" + run.Name
	reconciler.evictCachedManifest(runKey)
	if reconciler.hasRunVerifyStaging(run, evalStatuses, manifest) {
		t.Errorf("expected run staging directory to be removed on evictCachedManifest")
	}
}

func TestResolveInstructionReadPath(t *testing.T) {
	runWithRepo := &v1alpha1.Run{
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/bench.git", Commit: "abc123"}},
	}
	runWithoutRepo := &v1alpha1.Run{}

	testCases := []struct {
		name         string
		run          *v1alpha1.Run
		repoCheckout v1alpha1.ManifestRepoCheckoutMode
		input        string
		want         string
		expectError  bool
	}{
		{
			name:         "repo-relative path with repoCheckout always",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			input:        "tasks/eval1/instruction.md",
			want:         "/repo/tasks/eval1/instruction.md",
		},
		{
			name:         "repo-relative path rejected when repoCheckout is none",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutNone,
			input:        "tasks/eval1/instruction.md",
			expectError:  true,
		},
		{
			name:         "repo-relative path rejected without repo URL",
			run:          runWithoutRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			input:        "tasks/eval1/instruction.md",
			expectError:  true,
		},
		{
			name:         "invalid repo-relative traversal path rejected",
			run:          runWithRepo,
			repoCheckout: v1alpha1.RepoCheckoutAlways,
			input:        "../secret.md",
			expectError:  true,
		},
		{
			name:  "canonical /out instruction path",
			run:   runWithRepo,
			input: "/out/instruction.md",
			want:  "/out/instruction.md",
		},
		{
			name:  "file inside SandboxRepoDirectory",
			run:   runWithRepo,
			input: discovery.SandboxRepoDirectory + "/solve-instruction.md",
			want:  "/repo/solve-instruction.md",
		},
		{
			name:  "file inside SandboxOutDirectory",
			run:   runWithRepo,
			input: discovery.SandboxOutDirectory + "/instruction.md",
			want:  "/out/instruction.md",
		},
		{
			name:  "legacy /workspace/out path accepted during rollout",
			run:   runWithRepo,
			input: "/workspace/out/instruction.md",
			want:  "/out/instruction.md",
		},
		{
			name:        "container image /workspace file rejected",
			run:         runWithRepo,
			input:       "/workspace/plus_comm.v",
			expectError: true,
		},
		{
			name:        "arbitrary system path rejected",
			run:         runWithRepo,
			input:       "/etc/passwd",
			expectError: true,
		},
		{
			name:        "prefix bypass rejected",
			run:         runWithRepo,
			input:       discovery.SandboxWorkspaceRoot + "-other/instruction.md",
			expectError: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, err := resolveInstructionReadPath(testCase.run, testCase.repoCheckout, testCase.input)
			if testCase.expectError {
				if err == nil {
					t.Fatalf("resolveInstructionReadPath(%q) = %q, want error", testCase.input, got)
				}
				return
			}
			if err != nil {
				t.Fatalf("resolveInstructionReadPath(%q) unexpected error: %v", testCase.input, err)
			}
			if got != testCase.want {
				t.Errorf("resolveInstructionReadPath(%q) = %q, want %q", testCase.input, got, testCase.want)
			}
		})
	}
}
