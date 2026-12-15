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

package discovery

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

func writeTestFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", path, err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}

func TestHarborDiscoveryEndToEnd(t *testing.T) {
	repoDir := t.TempDir()

	// Task 1: top-level prebuilt docker_image, explicit cpus/memory/timeouts, multiline metadata & subsection traps.
	writeTestFile(t, filepath.Join(repoDir, "alpha-prebuilt", "task.toml"), `
version = "1.0"

[metadata]
notes = """
[environment]
docker_image = "should-be-ignored:latest"
"""

[environment]
docker_image = "alexgshaw/regex-log:20251031" # inline comment
cpus = 2
memory = "4G"

[environment.env]
memory = "not-a-memory-limit"

[verifier]
timeout_sec = 300.0

[agent]
timeout_sec = 600.0
`)
	writeTestFile(t, filepath.Join(repoDir, "alpha-prebuilt", "tests", "test.sh"), "#!/bin/bash\necho 1 > /logs/verifier/reward.txt\n")
	writeTestFile(t, filepath.Join(repoDir, "alpha-prebuilt", "instruction.md"), "Solve alpha.\n")

	// Task 2: under tasks/, imageBuild fallback, memory_mb precedence over memory, docker-compose.yaml.
	writeTestFile(t, filepath.Join(repoDir, "tasks", "beta-build-compose", "task.toml"), `
[environment]
cpus = 1.5
memory = "2G"
memory_mb = 4_096
build_timeout_sec = 450.0
`)
	writeTestFile(t, filepath.Join(repoDir, "tasks", "beta-build-compose", "environment", "Dockerfile"), "FROM ubuntu:24.04\nWORKDIR /app\n")
	writeTestFile(t, filepath.Join(repoDir, "tasks", "beta-build-compose", "environment", "docker-compose.yaml"), "services: {}\n")
	writeTestFile(t, filepath.Join(repoDir, "tasks", "beta-build-compose", "tests", "test.sh"), "#!/bin/bash\n")
	writeTestFile(t, filepath.Join(repoDir, "tasks", "beta-build-compose", "instruction.md"), "Solve beta.\n")

	// Task 3: defaults, single-quoted literal string, compose.yml, no tests directory.
	writeTestFile(t, filepath.Join(repoDir, "gamma-defaults", "task.toml"), `
[environment]
docker_image = 'python:3.12-slim' # literal string
`)
	writeTestFile(t, filepath.Join(repoDir, "gamma-defaults", "environment", "compose.yml"), "services: {}\n")
	writeTestFile(t, filepath.Join(repoDir, "gamma-defaults", "instruction.md"), "Solve gamma.\n")

	// Task 4: resource & timeout caps, lowercase Docker memory unit ("512m" -> 512M, not 512 millibytes).
	writeTestFile(t, filepath.Join(repoDir, "delta-capped", "task.toml"), `
[environment]
docker_image = "ubuntu:24.04"
cpus = 32
memory = "512m"

[verifier]
timeout_sec = 99999

[agent]
timeout_sec = 0.2
`)
	writeTestFile(t, filepath.Join(repoDir, "delta-capped", "instruction.md"), "Solve delta.\n")

	// Non-task and symlinked entries that must be ignored.
	writeTestFile(t, filepath.Join(repoDir, "docs", "README.md"), "# docs\n")
	writeTestFile(t, filepath.Join(repoDir, ".hidden", "task.toml"), "[environment]\ndocker_image = \"ignored:1\"\n")
	writeTestFile(t, filepath.Join(repoDir, "nested", "deep", "task.toml"), "[environment]\ndocker_image = \"ignored:2\"\n")
	if err := os.Symlink(filepath.Join(repoDir, "alpha-prebuilt"), filepath.Join(repoDir, "symlinked-task")); err != nil {
		t.Fatalf("symlink task: %v", err)
	}
	if err := os.Symlink(filepath.Join(repoDir, "alpha-prebuilt"), filepath.Join(repoDir, "tasks", "symlinked-under-tasks")); err != nil {
		t.Fatalf("symlink under tasks: %v", err)
	}

	command := exec.Command("sh", "-c", HarborDiscoveryCommand)
	command.Dir = repoDir
	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("HarborDiscoveryCommand failed: %v\noutput:\n%s", err, string(output))
	}

	tasks, err := ParseHarborDiscoveryOutput(string(output))
	if err != nil {
		t.Fatalf("ParseHarborDiscoveryOutput: %v", err)
	}
	manifest, err := SynthesizeHarborManifest(tasks)
	if err != nil {
		t.Fatalf("SynthesizeHarborManifest: %v", err)
	}

	if len(manifest.Evals) != 4 {
		t.Fatalf("got %d evals, want 4: %+v", len(manifest.Evals), manifest.Evals)
	}

	evalByID := make(map[string]v1alpha1.ManifestEval, len(manifest.Evals))
	for _, eval := range manifest.Evals {
		evalByID[eval.ID] = eval
	}

	alpha := evalByID["alpha-prebuilt"]
	if alpha.Spec != "alpha-prebuilt" {
		t.Errorf("alpha spec=%q, want alpha-prebuilt", alpha.Spec)
	}
	if alpha.Image != "alexgshaw/regex-log:20251031" || alpha.ImageBuild != nil {
		t.Errorf("alpha image=%q imageBuild=%+v, want prebuilt image", alpha.Image, alpha.ImageBuild)
	}
	if alpha.RepoCheckout != v1alpha1.RepoCheckoutVerifyOnly {
		t.Errorf("alpha repoCheckout=%q, want verify-only", alpha.RepoCheckout)
	}
	if !reflect.DeepEqual(alpha.VerifyPaths, []string{"alpha-prebuilt/tests"}) {
		t.Errorf("alpha verifyPaths=%v, want [alpha-prebuilt/tests]", alpha.VerifyPaths)
	}
	if !reflect.DeepEqual(alpha.Paths, []string{"alpha-prebuilt/**"}) {
		t.Errorf("alpha paths=%v, want [alpha-prebuilt/**]", alpha.Paths)
	}
	if alpha.Agent == nil || alpha.Agent.InstructionPath != "alpha-prebuilt/instruction.md" {
		t.Errorf("alpha agent=%+v, want instructionPath alpha-prebuilt/instruction.md", alpha.Agent)
	}
	if alpha.TimeoutSeconds == nil || *alpha.TimeoutSeconds != 300 {
		t.Errorf("alpha timeoutSeconds=%v, want 300", alpha.TimeoutSeconds)
	}
	if alpha.Agent.TimeoutSeconds == nil || *alpha.Agent.TimeoutSeconds != 600 {
		t.Errorf("alpha agent.timeoutSeconds=%v, want 600", alpha.Agent.TimeoutSeconds)
	}
	assertSandboxResourceLimits(t, alpha, "2", "4G", false)

	beta := evalByID["beta-build-compose"]
	if beta.Spec != "beta-build-compose" {
		t.Errorf("beta spec=%q, want beta-build-compose", beta.Spec)
	}
	if beta.Image != "" || beta.ImageBuild == nil {
		t.Fatalf("beta expected imageBuild, got image=%q imageBuild=%+v", beta.Image, beta.ImageBuild)
	}
	if beta.ImageBuild.Context != "tasks/beta-build-compose/environment" || beta.ImageBuild.Dockerfile != "Dockerfile" || beta.ImageBuild.TimeoutSeconds != 450 {
		t.Errorf("beta imageBuild=%+v, want context=tasks/beta-build-compose/environment dockerfile=Dockerfile timeout=450", beta.ImageBuild)
	}
	if !reflect.DeepEqual(beta.VerifyPaths, []string{"tasks/beta-build-compose/tests"}) {
		t.Errorf("beta verifyPaths=%v, want [tasks/beta-build-compose/tests]", beta.VerifyPaths)
	}
	if !reflect.DeepEqual(beta.Paths, []string{"tasks/beta-build-compose/**"}) {
		t.Errorf("beta paths=%v, want [tasks/beta-build-compose/**]", beta.Paths)
	}
	if beta.Agent == nil || beta.Agent.InstructionPath != "tasks/beta-build-compose/instruction.md" {
		t.Errorf("beta agent=%+v, want instructionPath tasks/beta-build-compose/instruction.md", beta.Agent)
	}
	if len(beta.Command) < 5 || beta.Command[4] != "tasks/beta-build-compose" {
		t.Errorf("beta verify command arg=%v, want tasks/beta-build-compose", beta.Command)
	}
	assertSandboxResourceLimits(t, beta, "1500m", "4096Mi", true)

	gamma := evalByID["gamma-defaults"]
	if gamma.Image != "python:3.12-slim" {
		t.Errorf("gamma image=%q, want python:3.12-slim", gamma.Image)
	}
	if len(gamma.VerifyPaths) != 0 {
		t.Errorf("gamma verifyPaths=%v, want empty when tests dir absent", gamma.VerifyPaths)
	}
	if gamma.TimeoutSeconds != nil || gamma.Agent.TimeoutSeconds != nil {
		t.Errorf("gamma timeouts should be nil when omitted, got eval=%v agent=%v", gamma.TimeoutSeconds, gamma.Agent.TimeoutSeconds)
	}
	assertSandboxResourceLimits(t, gamma, "1", "2G", true)

	delta := evalByID["delta-capped"]
	assertSandboxResourceLimits(t, delta, "16", "512M", false)
	if delta.TimeoutSeconds == nil || *delta.TimeoutSeconds != v1alpha1.MaxEvalTimeoutSeconds {
		t.Errorf("delta timeoutSeconds=%v, want %d", delta.TimeoutSeconds, v1alpha1.MaxEvalTimeoutSeconds)
	}
	if delta.Agent.TimeoutSeconds == nil || *delta.Agent.TimeoutSeconds != v1alpha1.MinEvalTimeoutSeconds {
		t.Errorf("delta agent.timeoutSeconds=%v, want %d", delta.Agent.TimeoutSeconds, v1alpha1.MinEvalTimeoutSeconds)
	}
}

func assertSandboxResourceLimits(t *testing.T, eval v1alpha1.ManifestEval, wantCPU, wantMemory string, wantDocker bool) {
	t.Helper()
	var hasSandbox, hasDocker bool
	for _, res := range eval.Resources {
		switch res.Type {
		case v1alpha1.ResourceTypeSandbox:
			hasSandbox = true
			if got := res.Limits[corev1.ResourceCPU]; got.Cmp(resource.MustParse(wantCPU)) != 0 {
				t.Errorf("%s cpu=%s, want %s", eval.ID, got.String(), wantCPU)
			}
			if got := res.Limits[corev1.ResourceMemory]; got.Cmp(resource.MustParse(wantMemory)) != 0 {
				t.Errorf("%s memory=%s, want %s", eval.ID, got.String(), wantMemory)
			}
		case v1alpha1.ResourceTypeDocker:
			hasDocker = true
		}
	}
	if !hasSandbox {
		t.Errorf("%s missing sandbox resource", eval.ID)
	}
	if hasDocker != wantDocker {
		t.Errorf("%s hasDocker=%v, want %v", eval.ID, hasDocker, wantDocker)
	}
}

func TestHarborDiscoveryCommand_ExitCodesAndSymlinkedTasksDir(t *testing.T) {
	for _, manifestPath := range append([]string{".evals/list"}, StaticManifestPaths...) {
		t.Run("exits with HarborDiscoveryExitListExists when "+manifestPath+" is present", func(t *testing.T) {
			repoDir := t.TempDir()
			writeTestFile(t, filepath.Join(repoDir, manifestPath), "#!/bin/sh\n")
			writeTestFile(t, filepath.Join(repoDir, "task-a", "task.toml"), "[environment]\ndocker_image = \"ubuntu:24.04\"\n")

			command := exec.Command("sh", "-c", HarborDiscoveryCommand)
			command.Dir = repoDir
			err := command.Run()
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || int32(exitErr.ExitCode()) != HarborDiscoveryExitListExists {
				t.Fatalf("got err=%v, want exit code %d", err, HarborDiscoveryExitListExists)
			}
		})
	}

	t.Run("exits with HarborDiscoveryExitNoTasks when no task.toml files exist", func(t *testing.T) {
		repoDir := t.TempDir()
		writeTestFile(t, filepath.Join(repoDir, "README.md"), "hello\n")

		command := exec.Command("sh", "-c", HarborDiscoveryCommand)
		command.Dir = repoDir
		err := command.Run()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || int32(exitErr.ExitCode()) != HarborDiscoveryExitNoTasks {
			t.Fatalf("got err=%v, want exit code %d", err, HarborDiscoveryExitNoTasks)
		}
	})

	t.Run("skips symlinked tasks directory", func(t *testing.T) {
		outsideDir := t.TempDir()
		writeTestFile(t, filepath.Join(outsideDir, "escaped", "task.toml"), "[environment]\ndocker_image = \"ubuntu:24.04\"\n")
		repoDir := t.TempDir()
		if err := os.Symlink(outsideDir, filepath.Join(repoDir, "tasks")); err != nil {
			t.Fatalf("symlink tasks: %v", err)
		}

		command := exec.Command("sh", "-c", HarborDiscoveryCommand)
		command.Dir = repoDir
		err := command.Run()
		var exitErr *exec.ExitError
		if !errors.As(err, &exitErr) || int32(exitErr.ExitCode()) != HarborDiscoveryExitNoTasks {
			t.Fatalf("got err=%v, want exit code %d", err, HarborDiscoveryExitNoTasks)
		}
	})
}

func TestSynthesizeHarborManifest_Errors(t *testing.T) {
	cases := []struct {
		name    string
		tasks   []HarborTaskInput
		wantErr string
	}{
		{
			name:    "missing docker_image and Dockerfile",
			tasks:   []HarborTaskInput{{Directory: "no-image", TaskTOML: []byte("[environment]\ncpus = 1\n")}},
			wantErr: "no environment.docker_image",
		},
		{
			name:    "invalid memory quantity",
			tasks:   []HarborTaskInput{{Directory: "bad-mem", TaskTOML: []byte("[environment]\ndocker_image = \"ubuntu:24.04\"\nmemory = \"lots\"\n")}},
			wantErr: "invalid environment memory",
		},
		{
			name:    "non-positive cpus",
			tasks:   []HarborTaskInput{{Directory: "bad-cpu", TaskTOML: []byte("[environment]\ndocker_image = \"ubuntu:24.04\"\ncpus = 0\n")}},
			wantErr: "invalid environment.cpus",
		},
		{
			name:    "non-positive memory_mb",
			tasks:   []HarborTaskInput{{Directory: "bad-mem-mb", TaskTOML: []byte("[environment]\ndocker_image = \"ubuntu:24.04\"\nmemory_mb = -5\n")}},
			wantErr: "invalid environment memory",
		},
		{
			name: "basename collision between top-level and tasks/ directory",
			tasks: []HarborTaskInput{
				{Directory: "shared-name", TaskTOML: []byte("[environment]\ndocker_image = \"ubuntu:24.04\"\n")},
				{Directory: "tasks/shared-name", TaskTOML: []byte("[environment]\ndocker_image = \"ubuntu:24.04\"\n")},
			},
			wantErr: `duplicate harbor eval ID "shared-name"`,
		},
		{
			name:    "rejects unsupported nested directory",
			tasks:   []HarborTaskInput{{Directory: "other/nested", TaskTOML: []byte("[environment]\ndocker_image = \"ubuntu:24.04\"\n")}},
			wantErr: "must be <task> or tasks/<task>",
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := SynthesizeHarborManifest(tc.tasks); err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Fatalf("got err=%v, want substring %q", err, tc.wantErr)
			}
		})
	}
}

func TestHarborVerifyScript_EndToEnd(t *testing.T) {
	setup := func(t *testing.T, taskDirectory string, buildTestScript func(verifierDir string) string) (script string, repoDir, testsDir, verifierDir, outDir, workDir string) {
		t.Helper()
		base := t.TempDir()
		repoDir = filepath.Join(base, "repo")
		testsDir = filepath.Join(base, "tests")
		verifierDir = filepath.Join(base, "logs", "verifier")
		outDir = filepath.Join(base, "out")
		workDir = filepath.Join(base, "app")
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			t.Fatalf("mkdir workdir: %v", err)
		}
		if buildTestScript != nil {
			writeTestFile(t, filepath.Join(repoDir, filepath.FromSlash(taskDirectory), "tests", "test.sh"), buildTestScript(verifierDir))
		}
		script = harborVerifyScript(repoDir, testsDir, verifierDir, outDir, workDir)
		return
	}

	t.Run("stages tests from tasks/<task>, clears planted files, runs from container workdir, and accepts reward.txt on non-zero test exit", func(t *testing.T) {
		script, _, testsDir, verifierDir, outDir, workDir := setup(t, "tasks/sample-task", func(verifierDir string) string {
			return "#!/bin/bash\n" +
				"echo \"cwd=$(pwd)\"\n" +
				"echo \"stderr-msg\" >&2\n" +
				"if [ -f " + verifierDir + "/reward.txt ]; then echo \"stale-reward-present\"; fi\n" +
				"echo 0 > " + verifierDir + "/reward.txt\n" +
				"exit 1\n"
		})
		writeTestFile(t, filepath.Join(testsDir, "planted.txt"), "cheat")
		writeTestFile(t, filepath.Join(verifierDir, "reward.txt"), "1\n")

		command := exec.Command("sh", "-c", script, "_", "tasks/sample-task")
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("verify script failed unexpectedly: %v\noutput:\n%s", err, string(output))
		}
		if _, err := os.Stat(filepath.Join(testsDir, "planted.txt")); !os.IsNotExist(err) {
			t.Errorf("expected agent-planted file in /tests to be removed")
		}
		logBytes, err := os.ReadFile(filepath.Join(outDir, "logs", "verifier.log"))
		if err != nil {
			t.Fatalf("read verifier.log: %v", err)
		}
		logText := string(logBytes)
		if !strings.Contains(logText, "cwd="+workDir) {
			t.Errorf("verifier.log missing container workdir %q: %s", workDir, logText)
		}
		if !strings.Contains(logText, "stderr-msg") {
			t.Errorf("verifier.log missing stderr output: %s", logText)
		}
		if strings.Contains(logText, "stale-reward-present") {
			t.Errorf("expected stale reward file to be removed before test.sh ran")
		}
		rewardBytes, err := os.ReadFile(filepath.Join(verifierDir, "reward.txt"))
		if err != nil || strings.TrimSpace(string(rewardBytes)) != "0" {
			t.Errorf("reward.txt=%q err=%v, want 0", string(rewardBytes), err)
		}
	})

	t.Run("succeeds when reward.json is produced", func(t *testing.T) {
		script, _, _, _, _, _ := setup(t, "sample-task", func(verifierDir string) string {
			return "#!/bin/bash\necho '{\"reward\": 1.0}' > " + verifierDir + "/reward.json\n"
		})
		command := exec.Command("sh", "-c", script, "_", "sample-task")
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("verify script failed: %v\noutput:\n%s", err, string(output))
		}
	})

	t.Run("fails with verifier log tail when no reward file is written", func(t *testing.T) {
		script, _, _, _, _, _ := setup(t, "sample-task", func(string) string {
			return "#!/bin/bash\necho 'pytest crashed horribly'\nexit 2\n"
		})
		command := exec.Command("sh", "-c", script, "_", "sample-task")
		output, err := command.CombinedOutput()
		if err == nil {
			t.Fatalf("expected non-zero exit when no reward file written")
		}
		if !strings.Contains(string(output), "verifier did not write") || !strings.Contains(string(output), "pytest crashed horribly") {
			t.Errorf("expected diagnostic + log tail in stderr, got:\n%s", string(output))
		}
	})

	t.Run("fails clearly when test.sh is absent", func(t *testing.T) {
		script, _, _, _, outDir, _ := setup(t, "sample-task", nil)
		command := exec.Command("sh", "-c", script, "_", "sample-task")
		output, err := command.CombinedOutput()
		if err == nil {
			t.Fatalf("expected non-zero exit when test.sh is missing")
		}
		logBytes, readErr := os.ReadFile(filepath.Join(outDir, "logs", "verifier.log"))
		if readErr != nil || !strings.Contains(string(logBytes), "test script not found") {
			t.Errorf("verifier.log=%q err=%v, want missing test.sh message", string(logBytes), readErr)
		}
		if !strings.Contains(string(output), "test script not found") {
			t.Errorf("stderr=%q, want missing test.sh message", string(output))
		}
	})
}
