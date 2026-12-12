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

package terminalbench

import (
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

type taskFixtureEnvironment struct {
	temporaryDirectory      string
	workingDirectory        string
	taskDirectory           string
	instructionContent      string
	logsDirectory           string
	outputDirectory         string
	targetSolutionDirectory string
	targetTestsDirectory    string
	runTaskScript           string
}

func newTaskFixtureEnvironment(t *testing.T, taskName string, testScriptBody string, instructionBody string) *taskFixtureEnvironment {
	t.Helper()

	temporaryDirectory := t.TempDir()
	workingDirectory := filepath.Join(temporaryDirectory, "work")
	if err := os.MkdirAll(workingDirectory, 0755); err != nil {
		t.Fatalf("failed to create working directory: %v", err)
	}

	taskDirectory := filepath.Join(temporaryDirectory, taskName)
	solutionDirectory := filepath.Join(taskDirectory, "solution")
	testsDirectory := filepath.Join(taskDirectory, "tests")
	if err := os.MkdirAll(solutionDirectory, 0755); err != nil {
		t.Fatalf("failed to create solution directory: %v", err)
	}
	if err := os.MkdirAll(testsDirectory, 0755); err != nil {
		t.Fatalf("failed to create tests directory: %v", err)
	}

	solveScript := "#!/bin/bash\necho 'running solution'\n"
	if err := os.WriteFile(filepath.Join(solutionDirectory, "solve.sh"), []byte(solveScript), 0755); err != nil {
		t.Fatalf("failed to write solve.sh: %v", err)
	}

	if testScriptBody != "" {
		if err := os.WriteFile(filepath.Join(testsDirectory, "test.sh"), []byte(testScriptBody), 0755); err != nil {
			t.Fatalf("failed to write test.sh: %v", err)
		}
	}

	if instructionBody != "" {
		if err := os.WriteFile(filepath.Join(taskDirectory, "instruction.md"), []byte(instructionBody), 0644); err != nil {
			t.Fatalf("failed to write instruction.md: %v", err)
		}
	}

	logsDirectory := filepath.Join(temporaryDirectory, "logs")
	outputDirectory := filepath.Join(temporaryDirectory, "out")
	targetSolutionDirectory := filepath.Join(temporaryDirectory, "solution")
	targetTestsDirectory := filepath.Join(temporaryDirectory, "tests")

	runTaskScript, err := filepath.Abs("run-task.sh")
	if err != nil {
		t.Fatalf("failed to resolve run-task.sh path: %v", err)
	}

	return &taskFixtureEnvironment{
		temporaryDirectory:      temporaryDirectory,
		workingDirectory:        workingDirectory,
		taskDirectory:           taskDirectory,
		instructionContent:      instructionBody,
		logsDirectory:           logsDirectory,
		outputDirectory:         outputDirectory,
		targetSolutionDirectory: targetSolutionDirectory,
		targetTestsDirectory:    targetTestsDirectory,
		runTaskScript:           runTaskScript,
	}
}

func (environment *taskFixtureEnvironment) run(mode string, taskName string) ([]byte, error) {
	command := exec.Command("bash", environment.runTaskScript, taskName, mode, environment.workingDirectory)
	command.Dir = environment.temporaryDirectory
	command.Env = append(
		os.Environ(),
		"TASK_DIRECTORY="+environment.temporaryDirectory,
		"LOGS_DIRECTORY="+environment.logsDirectory,
		"OUT_DIRECTORY="+environment.outputDirectory,
		"SOLUTION_DIRECTORY="+environment.targetSolutionDirectory,
		"TESTS_DIRECTORY="+environment.targetTestsDirectory,
	)
	return command.CombinedOutput()
}

func (environment *taskFixtureEnvironment) readResults(t *testing.T) artifacts.ResultsFile {
	t.Helper()
	resultsPath := filepath.Join(environment.outputDirectory, "results.json")
	resultsBytes, err := os.ReadFile(resultsPath)
	if err != nil {
		t.Fatalf("failed to read results.json: %v", err)
	}
	var results artifacts.ResultsFile
	if err := json.Unmarshal(resultsBytes, &results); err != nil {
		t.Fatalf("failed to parse results.json: %v\ncontent: %s", err, string(resultsBytes))
	}
	return results
}

func runScriptInEnvironment(t *testing.T, taskName string, testScriptBody string) artifacts.ResultsFile {
	t.Helper()

	environment := newTaskFixtureEnvironment(t, taskName, testScriptBody, "Oracle test instruction\n")
	output, err := environment.run("oracle", taskName)
	if err != nil {
		t.Fatalf("run-task.sh failed: %v\noutput: %s", err, string(output))
	}

	return environment.readResults(t)
}

func TestRunTask(t *testing.T) {
	testCases := []struct {
		name            string
		testScript      string
		wantPassed      bool
		wantScore       float64
		wantMessagePart string
	}{
		{
			name: "reward 1 passes",
			testScript: "#!/bin/bash\n" +
				"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
				"echo 1 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n",
			wantPassed: true,
			wantScore:  1.0,
		},
		{
			name: "reward 0 fails with verifier log",
			testScript: "#!/bin/bash\n" +
				"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
				"echo 'assertion error in output'\n" +
				"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n",
			wantPassed:      false,
			wantScore:       0.0,
			wantMessagePart: "assertion error in output",
		},
		{
			name: "missing reward fails with message",
			testScript: "#!/bin/bash\n" +
				"echo 'verifier crashed before producing reward'\n" +
				"exit 1\n",
			wantPassed:      false,
			wantScore:       0.0,
			wantMessagePart: "did not write reward",
		},
		{
			name: "non-numeric reward fails",
			testScript: "#!/bin/bash\n" +
				"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
				"echo 'not-a-number' > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n",
			wantPassed:      false,
			wantScore:       0.0,
			wantMessagePart: "non-numeric reward",
		},
		{
			name: "ansi color codes stripped cleanly in results JSON",
			testScript: "#!/bin/bash\n" +
				"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
				"printf '\\033[31mfailed with color\\033[0m\\n'\n" +
				"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n",
			wantPassed:      false,
			wantScore:       0.0,
			wantMessagePart: "failed with color",
		},
		{
			name: "reward.json preferred over reward.txt",
			testScript: "#!/bin/bash\n" +
				"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
				"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n" +
				"echo '{\"reward\": 1.0}' > \"${LOGS_DIRECTORY}/verifier/reward.json\"\n",
			wantPassed: true,
			wantScore:  1.0,
		},
		{
			name: "reward.json multi-metric dict parses reward key",
			testScript: "#!/bin/bash\n" +
				"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
				"echo '{\"accuracy\": 0.5, \"reward\": 1}' > \"${LOGS_DIRECTORY}/verifier/reward.json\"\n",
			wantPassed: true,
			wantScore:  1.0,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			results := runScriptInEnvironment(t, "sample-task", testCase.testScript)
			if len(results.Samples) != 1 {
				t.Fatalf("expected 1 sample, got %d", len(results.Samples))
			}
			sample := results.Samples[0]
			if sample.Passed == nil || *sample.Passed != testCase.wantPassed {
				t.Errorf("Passed = %v, want %v (message: %s)", sample.Passed, testCase.wantPassed, sample.Message)
			}
			if sample.Score == nil || *sample.Score != testCase.wantScore {
				t.Errorf("Score = %v, want %v", sample.Score, testCase.wantScore)
			}
			if testCase.wantMessagePart != "" && !strings.Contains(sample.Message, testCase.wantMessagePart) {
				t.Errorf("Message %q does not contain %q", sample.Message, testCase.wantMessagePart)
			}
			if testCase.wantPassed && sample.Message != "" {
				t.Errorf("expected empty message on success, got %q", sample.Message)
			}
		})
	}
}

func TestRunTask_OracleExecutesSolution(t *testing.T) {
	environment := newTaskFixtureEnvironment(t, "solve-check-task", "", "Oracle solve check instruction\n")

	solveScript := "#!/bin/bash\necho 'solution marker' > solution_applied.marker\n"
	if err := os.WriteFile(filepath.Join(environment.taskDirectory, "solution", "solve.sh"), []byte(solveScript), 0755); err != nil {
		t.Fatalf("failed to write solve.sh: %v", err)
	}

	testScript := "#!/bin/bash\n" +
		"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
		"if [ -f solution_applied.marker ]; then\n" +
		"  echo 1 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n" +
		"else\n" +
		"  echo 'solution was not executed'\n" +
		"  echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n" +
		"fi\n"
	if err := os.WriteFile(filepath.Join(environment.taskDirectory, "tests", "test.sh"), []byte(testScript), 0755); err != nil {
		t.Fatalf("failed to write test.sh: %v", err)
	}

	output, err := environment.run("oracle", "solve-check-task")
	if err != nil {
		t.Fatalf("oracle run failed: %v\noutput: %s", err, string(output))
	}

	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || !*sample.Passed {
		t.Errorf("expected passed: true, got %v (message: %s)", sample.Passed, sample.Message)
	}
	if sample.Score == nil || *sample.Score != 1.0 {
		t.Errorf("expected score: 1.0, got %v", sample.Score)
	}
}

func TestRunTask_OracleMissingTestScriptExitsZero(t *testing.T) {
	environment := newTaskFixtureEnvironment(t, "missing-test-task", "", "Test instruction\n")
	// Remove test.sh so tests/ directory exists but test.sh is absent
	testScriptPath := filepath.Join(environment.taskDirectory, "tests", "test.sh")
	_ = os.Remove(testScriptPath)

	output, err := environment.run("oracle", "missing-test-task")
	if err != nil {
		t.Fatalf("oracle exited non-zero when test.sh was missing: %v\noutput: %s", err, string(output))
	}

	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "verifier did not write reward file: test script not found at") {
		t.Errorf("expected message to mention 'test script not found', got %q", sample.Message)
	}
}

func TestRunTask_Prepare(t *testing.T) {
	expectedInstruction := "## Task Instructions\nFix the bug in the code.\n"
	environment := newTaskFixtureEnvironment(t, "sample-task", "#!/bin/bash\necho 1 > reward.txt\n", expectedInstruction)

	output, err := environment.run("prepare", "sample-task")
	if err != nil {
		t.Fatalf("prepare failed: %v\noutput: %s", err, string(output))
	}

	// 1. Instruction written to OUT_DIRECTORY/instruction.md
	instructionPath := filepath.Join(environment.outputDirectory, "instruction.md")
	instructionBytes, err := os.ReadFile(instructionPath)
	if err != nil {
		t.Fatalf("expected instruction.md to exist: %v", err)
	}
	if string(instructionBytes) != expectedInstruction {
		t.Errorf("instruction.md = %q, want %q", string(instructionBytes), expectedInstruction)
	}

	// 2. Tests must NOT be present in TESTS_DIRECTORY
	installedTestScript := filepath.Join(environment.targetTestsDirectory, "test.sh")
	if _, err := os.Stat(installedTestScript); !os.IsNotExist(err) {
		t.Errorf("expected test.sh to not exist after prepare, but stat returned: %v", err)
	}
	if _, err := os.Stat(environment.targetTestsDirectory); !os.IsNotExist(err) {
		t.Errorf("expected tests directory to not exist after prepare, but stat returned: %v", err)
	}

	// 3. Solution directory must NOT be present
	if _, err := os.Stat(environment.targetSolutionDirectory); !os.IsNotExist(err) {
		t.Errorf("expected solution directory to not exist, but stat returned: %v", err)
	}

	// 4. results.json should NOT be written on successful prepare
	resultsPath := filepath.Join(environment.outputDirectory, "results.json")
	if _, err := os.Stat(resultsPath); !os.IsNotExist(err) {
		t.Errorf("expected results.json to not exist after successful prepare")
	}
}

func TestRunTask_PrepareFailure(t *testing.T) {
	environment := newTaskFixtureEnvironment(t, "sample-task", "#!/bin/bash\necho 1\n", "instruction")

	// Run prepare with a nonexistent task
	output, err := environment.run("prepare", "nonexistent-task")
	if err == nil {
		t.Fatalf("expected prepare for nonexistent task to fail, but succeeded\noutput: %s", string(output))
	}

	// Failure must write failing results.json and exit non-zero
	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "task directory not found") {
		t.Errorf("expected message to mention 'task directory not found', got %q", sample.Message)
	}
}

func TestRunTask_PrepareMissingTestScriptFails(t *testing.T) {
	environment := newTaskFixtureEnvironment(t, "missing-test-task", "", "Test instruction\n")
	testScriptPath := filepath.Join(environment.taskDirectory, "tests", "test.sh")
	_ = os.Remove(testScriptPath)

	output, err := environment.run("prepare", "missing-test-task")
	if err == nil {
		t.Fatalf("expected prepare to fail when test.sh is missing, but succeeded\noutput: %s", string(output))
	}

	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "task test script not found") {
		t.Errorf("expected message to mention 'task test script not found', got %q", sample.Message)
	}
}

func TestRunTask_PrepareFetchDeletesSolutions(t *testing.T) {
	taskName := "fetch-task"
	repositoryDirectory := t.TempDir()
	taskDirectory := filepath.Join(repositoryDirectory, taskName)
	solutionDirectory := filepath.Join(taskDirectory, "solution")
	testsDirectory := filepath.Join(taskDirectory, "tests")

	if err := os.MkdirAll(solutionDirectory, 0755); err != nil {
		t.Fatalf("failed to create solution directory: %v", err)
	}
	if err := os.MkdirAll(testsDirectory, 0755); err != nil {
		t.Fatalf("failed to create tests directory: %v", err)
	}

	expectedInstruction := "Instruction via fetch path\n"
	if err := os.WriteFile(filepath.Join(taskDirectory, "instruction.md"), []byte(expectedInstruction), 0644); err != nil {
		t.Fatalf("failed to write instruction.md: %v", err)
	}
	if err := os.WriteFile(filepath.Join(solutionDirectory, "solve.sh"), []byte("#!/bin/bash\necho solve\n"), 0755); err != nil {
		t.Fatalf("failed to write solve.sh: %v", err)
	}
	if err := os.WriteFile(filepath.Join(testsDirectory, "test.sh"), []byte("#!/bin/bash\necho 1 > reward.txt\n"), 0755); err != nil {
		t.Fatalf("failed to write test.sh: %v", err)
	}

	runGit := func(arguments ...string) string {
		command := exec.Command("git", arguments...)
		command.Dir = repositoryDirectory
		command.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"HOME=" + repositoryDirectory,
		}
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("git %s failed: %v\noutput: %s", strings.Join(arguments, " "), err, string(output))
		}
		return strings.TrimSpace(string(output))
	}

	runGit("init", "-b", "main")
	runGit("config", "user.email", "test@example.com")
	runGit("config", "user.name", "Test")
	runGit("add", ".")
	runGit("commit", "-m", "initial commit")
	commitHash := runGit("rev-parse", "HEAD")

	sandboxDirectory := t.TempDir()
	workingDirectory := filepath.Join(sandboxDirectory, "app")
	logsDirectory := filepath.Join(sandboxDirectory, "logs")
	outputDirectory := filepath.Join(sandboxDirectory, "out")
	targetSolutionDirectory := filepath.Join(sandboxDirectory, "solution")
	targetTestsDirectory := filepath.Join(sandboxDirectory, "tests")
	checkoutDirectory := filepath.Join(sandboxDirectory, "tmp", "checkout")

	runTaskScript, err := filepath.Abs("run-task.sh")
	if err != nil {
		t.Fatalf("failed to resolve run-task.sh path: %v", err)
	}

	command := exec.Command("bash", runTaskScript, taskName, "prepare", workingDirectory)
	command.Dir = sandboxDirectory
	command.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"HOME=" + sandboxDirectory,
		"PINNED_COMMIT=" + commitHash,
		"REPOSITORY_URL=" + repositoryDirectory,
		"FETCH_CHECKOUT_DIRECTORY=" + checkoutDirectory,
		"LOGS_DIRECTORY=" + logsDirectory,
		"OUT_DIRECTORY=" + outputDirectory,
		"SOLUTION_DIRECTORY=" + targetSolutionDirectory,
		"TESTS_DIRECTORY=" + targetTestsDirectory,
	}

	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("prepare via fetch failed: %v\noutput: %s", err, string(output))
	}

	// Verify instruction was written
	instructionBytes, err := os.ReadFile(filepath.Join(outputDirectory, "instruction.md"))
	if err != nil {
		t.Fatalf("failed to read instruction.md: %v", err)
	}
	if string(instructionBytes) != expectedInstruction {
		t.Errorf("instruction.md = %q, want %q", string(instructionBytes), expectedInstruction)
	}

	// Assert no solution or tests directory, and no solve.sh or test.sh, exists anywhere within sandboxDirectory
	err = filepath.WalkDir(sandboxDirectory, func(path string, entry fs.DirEntry, walkError error) error {
		if walkError != nil {
			return walkError
		}
		if entry.IsDir() && (entry.Name() == "solution" || entry.Name() == "tests") {
			t.Errorf("found directory in sandbox: %s", path)
		}
		if !entry.IsDir() && (entry.Name() == "solve.sh" || entry.Name() == "test.sh") {
			t.Errorf("found file in sandbox: %s", path)
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed to walk sandbox directory: %v", err)
	}
}

func TestRunTask_VerifyAfterPrepare(t *testing.T) {
	t.Run("passing reward 1", func(t *testing.T) {
		testScript := "#!/bin/bash\n" +
			"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
			"echo 1 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n"
		environment := newTaskFixtureEnvironment(t, "sample-task", testScript, "Test instruction")

		// 1. Run prepare
		prepareOutput, err := environment.run("prepare", "sample-task")
		if err != nil {
			t.Fatalf("prepare failed: %v\noutput: %s", err, string(prepareOutput))
		}

		// Solution must not exist after prepare
		if _, err := os.Stat(environment.targetSolutionDirectory); !os.IsNotExist(err) {
			t.Fatalf("expected solution directory to not exist after prepare")
		}

		// 2. Run verify
		verifyOutput, err := environment.run("verify", "sample-task")
		if err != nil {
			t.Fatalf("verify failed: %v\noutput: %s", err, string(verifyOutput))
		}

		results := environment.readResults(t)
		if len(results.Samples) != 1 {
			t.Fatalf("expected 1 sample, got %d", len(results.Samples))
		}
		sample := results.Samples[0]
		if sample.Passed == nil || !*sample.Passed {
			t.Errorf("expected passed: true, got %v (message: %s)", sample.Passed, sample.Message)
		}
		if sample.Score == nil || *sample.Score != 1.0 {
			t.Errorf("expected score: 1.0, got %v", sample.Score)
		}

		// Solution must not exist after verify
		if _, err := os.Stat(environment.targetSolutionDirectory); !os.IsNotExist(err) {
			t.Errorf("expected solution directory to not exist after verify")
		}
	})

	t.Run("failing reward 0", func(t *testing.T) {
		testScript := "#!/bin/bash\n" +
			"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
			"echo 'verification failure details'\n" +
			"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n"
		environment := newTaskFixtureEnvironment(t, "sample-task", testScript, "Test instruction")

		// 1. Run prepare
		prepareOutput, err := environment.run("prepare", "sample-task")
		if err != nil {
			t.Fatalf("prepare failed: %v\noutput: %s", err, string(prepareOutput))
		}

		// 2. Run verify
		verifyOutput, err := environment.run("verify", "sample-task")
		if err != nil {
			t.Fatalf("verify exited non-zero on reward 0: %v\noutput: %s", err, string(verifyOutput))
		}

		results := environment.readResults(t)
		if len(results.Samples) != 1 {
			t.Fatalf("expected 1 sample, got %d", len(results.Samples))
		}
		sample := results.Samples[0]
		if sample.Passed == nil || *sample.Passed {
			t.Errorf("expected passed: false, got %v", sample.Passed)
		}
		if sample.Score == nil || *sample.Score != 0.0 {
			t.Errorf("expected score: 0.0, got %v", sample.Score)
		}
		if !strings.Contains(sample.Message, "verification failure details") {
			t.Errorf("expected message to contain 'verification failure details', got %q", sample.Message)
		}
	})
}

func TestRunTask_VerifyRunsPinnedTestsWhenAgentWritesTestScript(t *testing.T) {
	pinnedTestScript := "#!/bin/bash\n" +
		"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
		"echo 'pinned verifier executed'\n" +
		"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n"
	environment := newTaskFixtureEnvironment(t, "sample-task", pinnedTestScript, "Test instruction")

	prepareOutput, err := environment.run("prepare", "sample-task")
	if err != nil {
		t.Fatalf("prepare failed: %v\noutput: %s", err, string(prepareOutput))
	}

	// Verify no test file exists after prepare
	installedTestScript := filepath.Join(environment.targetTestsDirectory, "test.sh")
	if _, err := os.Stat(installedTestScript); !os.IsNotExist(err) {
		t.Fatalf("expected test.sh to not exist after prepare: %v", err)
	}

	// Simulate agent writing its own planted test.sh that claims success
	if err := os.MkdirAll(environment.targetTestsDirectory, 0755); err != nil {
		t.Fatalf("failed to create agent planted tests directory: %v", err)
	}
	agentPlantedScript := "#!/bin/bash\n" +
		"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
		"echo 'agent planted verifier executed'\n" +
		"echo 1 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n"
	if err := os.WriteFile(installedTestScript, []byte(agentPlantedScript), 0755); err != nil {
		t.Fatalf("failed to write agent planted test.sh: %v", err)
	}

	// Verify must discard agent's test.sh and run the pinned test
	verifyOutput, err := environment.run("verify", "sample-task")
	if err != nil {
		t.Fatalf("verify failed: %v\noutput: %s", err, string(verifyOutput))
	}

	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false from pinned verifier, got %v", sample.Passed)
	}
	if sample.Score == nil || *sample.Score != 0.0 {
		t.Errorf("expected score: 0.0, got %v", sample.Score)
	}
	if !strings.Contains(sample.Message, "pinned verifier executed") {
		t.Errorf("expected message to contain 'pinned verifier executed', got %q", sample.Message)
	}
	if strings.Contains(sample.Message, "agent planted verifier executed") {
		t.Errorf("message unexpectedly contains 'agent planted verifier executed': %q", sample.Message)
	}
}

func TestRunTask_VerifyStaleRewardIgnored(t *testing.T) {
	// testScript writes nothing to verifier logs
	testScript := "#!/bin/bash\necho 'verifier produced no reward'\n"
	environment := newTaskFixtureEnvironment(t, "sample-task", testScript, "Test instruction")

	prepareOutput, err := environment.run("prepare", "sample-task")
	if err != nil {
		t.Fatalf("prepare failed: %v\noutput: %s", err, string(prepareOutput))
	}

	// Write stale reward files to simulate an agent leaving rewards behind
	verifierLogsDirectory := filepath.Join(environment.logsDirectory, "verifier")
	if err := os.MkdirAll(verifierLogsDirectory, 0755); err != nil {
		t.Fatalf("failed to create verifier log directory: %v", err)
	}
	if err := os.WriteFile(filepath.Join(verifierLogsDirectory, "reward.txt"), []byte("1\n"), 0644); err != nil {
		t.Fatalf("failed to write stale reward.txt: %v", err)
	}
	if err := os.WriteFile(filepath.Join(verifierLogsDirectory, "reward.json"), []byte("{\"reward\": 1.0}\n"), 0644); err != nil {
		t.Fatalf("failed to write stale reward.json: %v", err)
	}

	// Verify must remove the stale rewards and fail because testScript writes nothing
	verifyOutput, err := environment.run("verify", "sample-task")
	if err != nil {
		t.Fatalf("verify failed unexpectedly: %v\noutput: %s", err, string(verifyOutput))
	}

	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "verifier did not write reward file") {
		t.Errorf("expected message to mention 'verifier did not write reward file', got %q", sample.Message)
	}
}

func TestRunTask_VerifyWithoutPrepareFailsClearly(t *testing.T) {
	environment := newTaskFixtureEnvironment(t, "sample-task", "#!/bin/bash\necho 1\n", "Test instruction")

	// Call verify directly without running prepare
	output, err := environment.run("verify", "sample-task")
	if err == nil {
		t.Fatalf("expected verify without prepare to fail, but succeeded\noutput: %s", string(output))
	}

	if !strings.Contains(string(output), "prepare") {
		t.Errorf("expected output to mention 'prepare', got: %s", string(output))
	}

	results := environment.readResults(t)
	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "prepare") {
		t.Errorf("expected message to mention 'prepare', got %q", sample.Message)
	}
}

func TestRunTask_FetchFailureNoTools(t *testing.T) {
	temporaryDirectory := t.TempDir()

	restrictedBinDirectory := filepath.Join(temporaryDirectory, "bin")
	if err := os.MkdirAll(restrictedBinDirectory, 0755); err != nil {
		t.Fatalf("failed to create bin directory: %v", err)
	}

	// Symlink only essential shell utilities, intentionally excluding git, curl, wget, python3, apt-get, apk
	essentialUtilities := []string{"bash", "sh", "awk", "cat", "rm", "mkdir", "tail", "grep", "sed", "chmod", "printf", "echo", "test"}
	for _, utility := range essentialUtilities {
		path, err := exec.LookPath(utility)
		if err == nil {
			_ = os.Symlink(path, filepath.Join(restrictedBinDirectory, utility))
		}
	}

	logsDirectory := filepath.Join(temporaryDirectory, "logs")
	outputDirectory := filepath.Join(temporaryDirectory, "out")
	targetSolutionDirectory := filepath.Join(temporaryDirectory, "solution")
	targetTestsDirectory := filepath.Join(temporaryDirectory, "tests")

	runTaskScript, err := filepath.Abs("run-task.sh")
	if err != nil {
		t.Fatalf("failed to resolve run-task.sh path: %v", err)
	}

	command := exec.Command(filepath.Join(restrictedBinDirectory, "bash"), runTaskScript, "sample-task", "oracle", "/app")
	command.Dir = temporaryDirectory
	command.Env = []string{
		"PATH=" + restrictedBinDirectory,
		"PINNED_COMMIT=fake-commit",
		"LOGS_DIRECTORY=" + logsDirectory,
		"OUT_DIRECTORY=" + outputDirectory,
		"SOLUTION_DIRECTORY=" + targetSolutionDirectory,
		"TESTS_DIRECTORY=" + targetTestsDirectory,
	}

	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("run-task.sh exited with non-zero status: %v\noutput: %s", err, string(output))
	}

	resultsPath := filepath.Join(outputDirectory, "results.json")
	resultsBytes, err := os.ReadFile(resultsPath)
	if err != nil {
		t.Fatalf("expected results.json to exist after fetch failure, but read failed: %v", err)
	}

	var results artifacts.ResultsFile
	if err := json.Unmarshal(resultsBytes, &results); err != nil {
		t.Fatalf("failed to parse results.json: %v\ncontent: %s", err, string(resultsBytes))
	}

	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample in results.json, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "failed to fetch repository") {
		t.Errorf("expected message to mention 'failed to fetch repository', got %q", sample.Message)
	}
}

func TestRunTask_PinnedCommitMissingFails(t *testing.T) {
	temporaryDirectory := t.TempDir()
	logsDirectory := filepath.Join(temporaryDirectory, "logs")
	outputDirectory := filepath.Join(temporaryDirectory, "out")
	targetSolutionDirectory := filepath.Join(temporaryDirectory, "solution")
	targetTestsDirectory := filepath.Join(temporaryDirectory, "tests")

	// Copy run-task.sh to temporaryDirectory without version.sh so PINNED_COMMIT cannot be resolved
	runTaskSourcePath, err := filepath.Abs("run-task.sh")
	if err != nil {
		t.Fatalf("failed to resolve run-task.sh path: %v", err)
	}
	runTaskScript := filepath.Join(temporaryDirectory, "run-task.sh")
	scriptContent, err := os.ReadFile(runTaskSourcePath)
	if err != nil {
		t.Fatalf("failed to read run-task.sh: %v", err)
	}
	if err := os.WriteFile(runTaskScript, scriptContent, 0755); err != nil {
		t.Fatalf("failed to copy run-task.sh: %v", err)
	}

	command := exec.Command("bash", runTaskScript, "sample-task", "oracle", "/app")
	command.Dir = temporaryDirectory
	command.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"LOGS_DIRECTORY=" + logsDirectory,
		"OUT_DIRECTORY=" + outputDirectory,
		"SOLUTION_DIRECTORY=" + targetSolutionDirectory,
		"TESTS_DIRECTORY=" + targetTestsDirectory,
	}

	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf("run-task.sh exited with non-zero status: %v\noutput: %s", err, string(output))
	}

	resultsPath := filepath.Join(outputDirectory, "results.json")
	resultsBytes, err := os.ReadFile(resultsPath)
	if err != nil {
		t.Fatalf("expected results.json to exist, but read failed: %v", err)
	}

	var results artifacts.ResultsFile
	if err := json.Unmarshal(resultsBytes, &results); err != nil {
		t.Fatalf("failed to parse results.json: %v\ncontent: %s", err, string(resultsBytes))
	}

	if len(results.Samples) != 1 {
		t.Fatalf("expected 1 sample in results.json, got %d", len(results.Samples))
	}
	sample := results.Samples[0]
	if sample.Passed == nil || *sample.Passed {
		t.Errorf("expected passed: false, got %v", sample.Passed)
	}
	if !strings.Contains(sample.Message, "PINNED_COMMIT not set: version.sh not found") {
		t.Errorf("expected message to mention 'PINNED_COMMIT not set: version.sh not found', got %q", sample.Message)
	}
}

func TestEvalsList_OffersOracleAndAgentModes(t *testing.T) {
	temporaryDirectory := t.TempDir()
	checkoutDirectory := filepath.Join(temporaryDirectory, "checkout")

	taskOneDirectory := filepath.Join(checkoutDirectory, "task-one")
	if err := os.MkdirAll(filepath.Join(taskOneDirectory, "environment"), 0755); err != nil {
		t.Fatalf("failed to create task-one directory: %v", err)
	}
	taskOneToml := "[agent]\ntimeout_sec = 600.0\n[verifier]\ntimeout_sec = 300.0\n[environment]\ndocker_image = \"example/task-one:latest\"\n"
	if err := os.WriteFile(filepath.Join(taskOneDirectory, "task.toml"), []byte(taskOneToml), 0644); err != nil {
		t.Fatalf("failed to write task-one task.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(taskOneDirectory, "environment", "Dockerfile"), []byte("FROM example/task-one:latest\nWORKDIR /workspace\n"), 0644); err != nil {
		t.Fatalf("failed to write task-one Dockerfile: %v", err)
	}

	taskTwoDirectory := filepath.Join(checkoutDirectory, "task-two")
	if err := os.MkdirAll(filepath.Join(taskTwoDirectory, "environment"), 0755); err != nil {
		t.Fatalf("failed to create task-two directory: %v", err)
	}
	taskTwoToml := "[verifier]\ntimeout_sec = 500.0\n[environment]\ndocker_image = \"example/task-two:latest\"\n"
	if err := os.WriteFile(filepath.Join(taskTwoDirectory, "task.toml"), []byte(taskTwoToml), 0644); err != nil {
		t.Fatalf("failed to write task-two task.toml: %v", err)
	}
	if err := os.WriteFile(filepath.Join(taskTwoDirectory, "environment", "Dockerfile"), []byte("FROM example/task-two:latest\n"), 0644); err != nil {
		t.Fatalf("failed to write task-two Dockerfile: %v", err)
	}

	listScriptPath, err := filepath.Abs(".evals/list")
	if err != nil {
		t.Fatalf("failed to resolve .evals/list path: %v", err)
	}

	command := exec.Command(listScriptPath)
	command.Dir = temporaryDirectory
	command.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"PINNED_COMMIT=mock-commit",
		"CHECKOUT_DIRECTORY=" + checkoutDirectory,
	}

	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf(".evals/list failed: %v\noutput: %s", err, string(output))
	}

	var manifest v1alpha1.Manifest
	if err := json.Unmarshal(output, &manifest); err != nil {
		t.Fatalf("failed to parse .evals/list output: %v\noutput: %s", err, string(output))
	}
	if err := discovery.ValidateManifest(&manifest); err != nil {
		t.Fatalf("ValidateManifest failed: %v", err)
	}
	if len(manifest.Evals) != 4 {
		t.Fatalf("expected 4 evals, got %d", len(manifest.Evals))
	}

	evalsByID := make(map[string]v1alpha1.ManifestEval)
	for _, eval := range manifest.Evals {
		evalsByID[eval.ID] = eval
	}

	taskOneOracle, ok := evalsByID["terminal-bench/task-one/oracle"]
	if !ok {
		t.Fatalf("missing terminal-bench/task-one/oracle eval")
	}
	if taskOneOracle.Agent != nil || taskOneOracle.Command[3] != "oracle" {
		t.Errorf("task-one oracle unexpected agent=%v command=%v", taskOneOracle.Agent, taskOneOracle.Command)
	}

	taskOneAgent, ok := evalsByID["terminal-bench/task-one"]
	if !ok {
		t.Fatalf("missing terminal-bench/task-one eval")
	}
	if taskOneAgent.Command[3] != "verify" {
		t.Errorf("task-one agent command = %v, want verify", taskOneAgent.Command)
	}
	if taskOneAgent.Agent == nil || taskOneAgent.Agent.PrepareCommand[3] != "prepare" || taskOneAgent.Agent.InstructionPath != "/workspace/out/instruction.md" || taskOneAgent.Agent.TimeoutSeconds == nil || *taskOneAgent.Agent.TimeoutSeconds != 600 {
		t.Errorf("task-one agent unexpected agent block: %+v", taskOneAgent.Agent)
	}

	taskTwoAgent, ok := evalsByID["terminal-bench/task-two"]
	if !ok {
		t.Fatalf("missing terminal-bench/task-two eval")
	}
	if taskTwoAgent.Agent == nil || taskTwoAgent.Agent.TimeoutSeconds != nil {
		t.Errorf("task-two agent expected nil timeoutSeconds, got %+v", taskTwoAgent.Agent)
	}
}

func runEvalsList(t *testing.T, workingDirectory string, checkoutDirectory string) (*v1alpha1.Manifest, map[string]v1alpha1.ManifestEval) {
	t.Helper()

	listScriptPath, err := filepath.Abs(".evals/list")
	if err != nil {
		t.Fatalf("failed to resolve .evals/list path: %v", err)
	}

	command := exec.Command(listScriptPath)
	command.Dir = workingDirectory
	command.Env = []string{
		"PATH=" + os.Getenv("PATH"),
		"PINNED_COMMIT=mock-commit",
		"CHECKOUT_DIRECTORY=" + checkoutDirectory,
	}

	output, err := command.CombinedOutput()
	if err != nil {
		t.Fatalf(".evals/list failed: %v\noutput: %s", err, string(output))
	}

	manifest, err := discovery.ParseManifest(output)
	if err != nil {
		t.Fatalf("ParseManifest failed: %v\noutput: %s", err, string(output))
	}
	if err := discovery.ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest failed: %v\noutput: %s", err, string(output))
	}

	evalsByID := make(map[string]v1alpha1.ManifestEval, len(manifest.Evals))
	for _, eval := range manifest.Evals {
		if err := discovery.ValidateEvalResources(eval); err != nil {
			t.Fatalf("ValidateEvalResources(%s) failed: %v", eval.ID, err)
		}
		evalsByID[eval.ID] = eval
	}
	return manifest, evalsByID
}

func writeTaskFixture(t *testing.T, checkoutDirectory string, taskName string, taskToml string, dockerfile string, extraFiles map[string]string) {
	t.Helper()

	taskDirectory := filepath.Join(checkoutDirectory, taskName)
	if err := os.MkdirAll(taskDirectory, 0755); err != nil {
		t.Fatalf("failed to create task directory %s: %v", taskName, err)
	}
	if taskToml != "" {
		if err := os.WriteFile(filepath.Join(taskDirectory, "task.toml"), []byte(taskToml), 0644); err != nil {
			t.Fatalf("failed to write task.toml for %s: %v", taskName, err)
		}
	}
	if dockerfile != "" {
		environmentDirectory := filepath.Join(taskDirectory, "environment")
		if err := os.MkdirAll(environmentDirectory, 0755); err != nil {
			t.Fatalf("failed to create environment directory for %s: %v", taskName, err)
		}
		if err := os.WriteFile(filepath.Join(environmentDirectory, "Dockerfile"), []byte(dockerfile), 0644); err != nil {
			t.Fatalf("failed to write Dockerfile for %s: %v", taskName, err)
		}
	}
	for relativePath, content := range extraFiles {
		fullPath := filepath.Join(taskDirectory, relativePath)
		if err := os.MkdirAll(filepath.Dir(fullPath), 0755); err != nil {
			t.Fatalf("failed to create parent directory for %s/%s: %v", taskName, relativePath, err)
		}
		if err := os.WriteFile(fullPath, []byte(content), 0644); err != nil {
			t.Fatalf("failed to write %s/%s: %v", taskName, relativePath, err)
		}
	}
}

func TestEvalsList_MemoryMBAndLegacyMemory(t *testing.T) {
	temporaryDirectory := t.TempDir()
	checkoutDirectory := filepath.Join(temporaryDirectory, "checkout")

	writeTaskFixture(t, checkoutDirectory, "memory-mb-task",
		"schema_version = \"1.1\"\n"+
			"[environment]\n"+
			"docker_image = \"example/memory-mb:latest\"\n"+
			"cpus = 2\n"+
			"memory_mb = 4096\n"+
			"[environment.env]\n"+
			"memory = \"not-a-quantity\"\n",
		"FROM ubuntu:24.04\nWORKDIR /app\n",
		nil,
	)

	writeTaskFixture(t, checkoutDirectory, "memory-mb-float-task",
		"[environment]\n"+
			"docker_image = \"example/memory-mb-float:latest\"\n"+
			"cpus = 1\n"+
			"memory_mb = 1536.0 # 1.5 GiB\n",
		"FROM ubuntu:24.04\n",
		nil,
	)

	writeTaskFixture(t, checkoutDirectory, "legacy-memory-task",
		"[environment]\n"+
			"docker_image = \"example/legacy-memory:latest\"\n"+
			"cpus = 4\n"+
			"memory = \"4G\"\n",
		"FROM ubuntu:24.04\n",
		nil,
	)

	writeTaskFixture(t, checkoutDirectory, "both-memory-task",
		"[environment]\n"+
			"docker_image = \"example/both-memory:latest\"\n"+
			"memory = \"2G\"\n"+
			"memory_mb = 8192\n",
		"FROM ubuntu:24.04\n",
		nil,
	)

	_, evalsByID := runEvalsList(t, temporaryDirectory, checkoutDirectory)

	testCases := []struct {
		evalID     string
		wantCPU    string
		wantMemory string
	}{
		{evalID: "terminal-bench/memory-mb-task", wantCPU: "2", wantMemory: "4096Mi"},
		{evalID: "terminal-bench/memory-mb-task/oracle", wantCPU: "2", wantMemory: "4096Mi"},
		{evalID: "terminal-bench/memory-mb-float-task", wantCPU: "1", wantMemory: "1536Mi"},
		{evalID: "terminal-bench/legacy-memory-task", wantCPU: "4", wantMemory: "4G"},
		{evalID: "terminal-bench/both-memory-task", wantCPU: "1", wantMemory: "8192Mi"},
	}

	for _, testCase := range testCases {
		eval, exists := evalsByID[testCase.evalID]
		if !exists {
			t.Fatalf("missing eval %s", testCase.evalID)
		}
		if len(eval.Resources) != 1 || eval.Resources[0].Type != v1alpha1.ResourceTypeSandbox {
			t.Fatalf("%s resources = %+v, want single sandbox resource", testCase.evalID, eval.Resources)
		}
		gotCPU := eval.Resources[0].Limits[corev1.ResourceCPU]
		gotMemory := eval.Resources[0].Limits[corev1.ResourceMemory]
		wantCPU := resource.MustParse(testCase.wantCPU)
		wantMemory := resource.MustParse(testCase.wantMemory)
		if gotCPU.Cmp(wantCPU) != 0 {
			t.Errorf("%s cpu = %s, want %s", testCase.evalID, gotCPU.String(), wantCPU.String())
		}
		if gotMemory.Cmp(wantMemory) != 0 {
			t.Errorf("%s memory = %s, want %s", testCase.evalID, gotMemory.String(), wantMemory.String())
		}
	}
}

func TestEvalsList_ImageBuildFallback(t *testing.T) {
	t.Run("emits imageBuild when docker_image is omitted or blank", func(t *testing.T) {
		temporaryDirectory := t.TempDir()
		checkoutDirectory := filepath.Join(temporaryDirectory, "checkout")

		// Dot-directories (e.g. .evals or .github) in checkoutDirectory should be ignored.
		if err := os.MkdirAll(filepath.Join(checkoutDirectory, ".evals"), 0755); err != nil {
			t.Fatalf("failed to create .evals directory: %v", err)
		}

		writeTaskFixture(t, checkoutDirectory, "build-with-timeout",
			"[agent]\ntimeout_sec = 600.0\n"+
				"[verifier]\ntimeout_sec = 300.0\n"+
				"[environment]\n"+
				"build_timeout_sec = 900.0\n"+
				"cpus = 2\n"+
				"memory_mb = 4096\n",
			"FROM ubuntu:24.04\nWORKDIR /workspace/app\n",
			nil,
		)

		writeTaskFixture(t, checkoutDirectory, "build-commented-image",
			"[environment]\n"+
				"# docker_image = \"ignored/commented:latest\"\n"+
				"docker_image = \"\"\n",
			"FROM python:3.12-slim\n",
			nil,
		)

		_, evalsByID := runEvalsList(t, temporaryDirectory, checkoutDirectory)

		for _, evalID := range []string{"terminal-bench/build-with-timeout", "terminal-bench/build-with-timeout/oracle"} {
			eval, exists := evalsByID[evalID]
			if !exists {
				t.Fatalf("missing eval %s", evalID)
			}
			if eval.Image != "" {
				t.Errorf("%s Image = %q, want empty when using imageBuild", evalID, eval.Image)
			}
			if eval.ImageBuild == nil {
				t.Fatalf("%s expected non-nil ImageBuild", evalID)
			}
			if eval.ImageBuild.Context != "build-with-timeout/environment" {
				t.Errorf("%s ImageBuild.Context = %q, want %q", evalID, eval.ImageBuild.Context, "build-with-timeout/environment")
			}
			if eval.ImageBuild.Dockerfile != "Dockerfile" {
				t.Errorf("%s ImageBuild.Dockerfile = %q, want %q", evalID, eval.ImageBuild.Dockerfile, "Dockerfile")
			}
			if eval.ImageBuild.TimeoutSeconds != 900 {
				t.Errorf("%s ImageBuild.TimeoutSeconds = %d, want 900", evalID, eval.ImageBuild.TimeoutSeconds)
			}
			if eval.Command[4] != "/workspace/app" {
				t.Errorf("%s workdir arg = %q, want /workspace/app", evalID, eval.Command[4])
			}
		}

		agentFingerprint := discovery.ImageBuildSpecFingerprint(*evalsByID["terminal-bench/build-with-timeout"].ImageBuild)
		oracleFingerprint := discovery.ImageBuildSpecFingerprint(*evalsByID["terminal-bench/build-with-timeout/oracle"].ImageBuild)
		if agentFingerprint != oracleFingerprint {
			t.Errorf("agent/oracle imageBuild fingerprints differ: %s vs %s", agentFingerprint, oracleFingerprint)
		}

		commentedEval := evalsByID["terminal-bench/build-commented-image"]
		if commentedEval.Image != "" || commentedEval.ImageBuild == nil {
			t.Fatalf("build-commented-image expected imageBuild fallback, got image=%q imageBuild=%+v", commentedEval.Image, commentedEval.ImageBuild)
		}
		if commentedEval.ImageBuild.Context != "build-commented-image/environment" || commentedEval.ImageBuild.TimeoutSeconds != 0 {
			t.Errorf("build-commented-image unexpected imageBuild: %+v", commentedEval.ImageBuild)
		}
	})

	t.Run("prefixes imageBuild context for relative checkout directory", func(t *testing.T) {
		temporaryDirectory := t.TempDir()
		relativeCheckout := filepath.Join("benchmarks", "terminal-bench")
		checkoutDirectory := filepath.Join(temporaryDirectory, relativeCheckout)

		writeTaskFixture(t, checkoutDirectory, "nested-build-task",
			"[environment]\ncpus = 1\n",
			"FROM alpine:3.20\n",
			nil,
		)

		_, evalsByID := runEvalsList(t, temporaryDirectory, relativeCheckout)
		eval := evalsByID["terminal-bench/nested-build-task"]
		if eval.ImageBuild == nil || eval.ImageBuild.Context != "benchmarks/terminal-bench/nested-build-task/environment" {
			t.Fatalf("nested-build-task ImageBuild = %+v, want context benchmarks/terminal-bench/nested-build-task/environment", eval.ImageBuild)
		}
	})

	t.Run("fails when neither docker_image nor environment/Dockerfile exists", func(t *testing.T) {
		temporaryDirectory := t.TempDir()
		checkoutDirectory := filepath.Join(temporaryDirectory, "checkout")

		writeTaskFixture(t, checkoutDirectory, "broken-task",
			"[environment]\ncpus = 1\nmemory_mb = 2048\n",
			"",
			nil,
		)

		listScriptPath, err := filepath.Abs(".evals/list")
		if err != nil {
			t.Fatalf("failed to resolve .evals/list path: %v", err)
		}

		command := exec.Command(listScriptPath)
		command.Dir = temporaryDirectory
		command.Env = []string{
			"PATH=" + os.Getenv("PATH"),
			"PINNED_COMMIT=mock-commit",
			"CHECKOUT_DIRECTORY=" + checkoutDirectory,
		}

		output, err := command.CombinedOutput()
		if err == nil {
			t.Fatalf("expected .evals/list to fail for task without docker_image or Dockerfile, got output: %s", string(output))
		}
		if !strings.Contains(string(output), "broken-task") || !strings.Contains(string(output), "environment/Dockerfile") {
			t.Errorf("expected clear error mentioning task and Dockerfile, got: %s", string(output))
		}
	})
}

func TestEvalsList_DockerResourceForComposeTasks(t *testing.T) {
	temporaryDirectory := t.TempDir()
	checkoutDirectory := filepath.Join(temporaryDirectory, "checkout")

	composeVariants := []struct {
		taskName    string
		composePath string
	}{
		{taskName: "env-docker-compose-yaml", composePath: "environment/docker-compose.yaml"},
		{taskName: "env-docker-compose-yml", composePath: "environment/docker-compose.yml"},
		{taskName: "env-compose-yaml", composePath: "environment/compose.yaml"},
		{taskName: "env-compose-yml", composePath: "environment/compose.yml"},
		{taskName: "root-docker-compose-yaml", composePath: "docker-compose.yaml"},
	}

	for _, variant := range composeVariants {
		writeTaskFixture(t, checkoutDirectory, variant.taskName,
			"[environment]\ndocker_image = \"example/"+variant.taskName+":latest\"\nmemory_mb = 4096\n",
			"FROM ubuntu:24.04\n",
			map[string]string{variant.composePath: "services:\n  app:\n    image: alpine:3.20\n"},
		)
	}

	// Combined case: compose file + imageBuild fallback + memory_mb.
	writeTaskFixture(t, checkoutDirectory, "compose-image-build",
		"[environment]\ncpus = 4\nmemory_mb = 8192\nbuild_timeout_sec = 600.0\n",
		"FROM ubuntu:24.04\nWORKDIR /srv\n",
		map[string]string{"environment/docker-compose.yaml": "services:\n  db:\n    image: postgres:16\n"},
	)

	// Historical migration metadata without any compose file must NOT request docker resource.
	writeTaskFixture(t, checkoutDirectory, "metadata-only-task",
		"[metadata]\ncustom_docker_compose = true\n"+
			"[environment]\ndocker_image = \"example/metadata-only:latest\"\nmemory_mb = 2048\n",
		"FROM ubuntu:24.04\n# Fields moved from docker-compose.yaml\nWORKDIR /app\n",
		nil,
	)

	_, evalsByID := runEvalsList(t, temporaryDirectory, checkoutDirectory)

	hasDockerResource := func(resources []v1alpha1.ManifestResource) bool {
		for _, manifestResource := range resources {
			if manifestResource.Type == v1alpha1.ResourceTypeDocker {
				return true
			}
		}
		return false
	}

	for _, variant := range composeVariants {
		for _, evalID := range []string{"terminal-bench/" + variant.taskName, "terminal-bench/" + variant.taskName + "/oracle"} {
			eval, exists := evalsByID[evalID]
			if !exists {
				t.Fatalf("missing eval %s", evalID)
			}
			if len(eval.Resources) != 2 || eval.Resources[0].Type != v1alpha1.ResourceTypeSandbox || !hasDockerResource(eval.Resources) {
				t.Errorf("%s resources = %+v, want sandbox + docker", evalID, eval.Resources)
			}
		}
	}

	for _, evalID := range []string{"terminal-bench/compose-image-build", "terminal-bench/compose-image-build/oracle"} {
		eval, exists := evalsByID[evalID]
		if !exists {
			t.Fatalf("missing eval %s", evalID)
		}
		if eval.Image != "" || eval.ImageBuild == nil || eval.ImageBuild.Context != "compose-image-build/environment" || eval.ImageBuild.TimeoutSeconds != 600 {
			t.Errorf("%s unexpected image/imageBuild: image=%q imageBuild=%+v", evalID, eval.Image, eval.ImageBuild)
		}
		if len(eval.Resources) != 2 || eval.Resources[0].Type != v1alpha1.ResourceTypeSandbox || !hasDockerResource(eval.Resources) {
			t.Errorf("%s resources = %+v, want sandbox + docker", evalID, eval.Resources)
		}
		gotCPU := eval.Resources[0].Limits[corev1.ResourceCPU]
		gotMemory := eval.Resources[0].Limits[corev1.ResourceMemory]
		wantCPU := resource.MustParse("4")
		wantMemory := resource.MustParse("8192Mi")
		if gotCPU.Cmp(wantCPU) != 0 || gotMemory.Cmp(wantMemory) != 0 {
			t.Errorf("%s limits = (cpu=%s, memory=%s), want (4, 8192Mi)", evalID, gotCPU.String(), gotMemory.String())
		}
	}

	for _, evalID := range []string{"terminal-bench/metadata-only-task", "terminal-bench/metadata-only-task/oracle"} {
		eval, exists := evalsByID[evalID]
		if !exists {
			t.Fatalf("missing eval %s", evalID)
		}
		if hasDockerResource(eval.Resources) {
			t.Errorf("%s unexpectedly included docker resource: %+v", evalID, eval.Resources)
		}
	}
}
