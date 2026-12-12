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
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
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

func (environment *taskFixtureEnvironment) assertNoResultsFile(t *testing.T) {
	t.Helper()
	resultsPath := filepath.Join(environment.outputDirectory, "results.json")
	if data, err := os.ReadFile(resultsPath); err == nil {
		t.Fatalf("expected no results.json when Harbor reward is written, got: %s", string(data))
	} else if !os.IsNotExist(err) {
		t.Fatalf("failed to stat results.json: %v", err)
	}
}

func (environment *taskFixtureEnvironment) readHarborReward(t *testing.T) *artifacts.HarborReward {
	t.Helper()
	reward, err := environment.parseHarborReward()
	if err != nil {
		t.Fatalf("failed to parse Harbor reward: %v", err)
	}
	return reward
}

func (environment *taskFixtureEnvironment) parseHarborReward() (*artifacts.HarborReward, error) {
	candidates := []struct {
		path   string
		isJSON bool
	}{
		{path: filepath.Join(environment.logsDirectory, "verifier", "reward.json"), isJSON: true},
		{path: filepath.Join(environment.logsDirectory, "verifier", "reward.txt"), isJSON: false},
		{path: filepath.Join(environment.outputDirectory, "reward.json"), isJSON: true},
		{path: filepath.Join(environment.outputDirectory, "reward.txt"), isJSON: false},
	}

	for _, candidate := range candidates {
		data, err := os.ReadFile(candidate.path)
		if err != nil {
			if os.IsNotExist(err) {
				continue
			}
			return nil, err
		}
		if candidate.isJSON {
			return artifacts.ParseHarborRewardJSON(data)
		}
		return artifacts.ParseHarborRewardText(data)
	}
	return nil, os.ErrNotExist
}

func (environment *taskFixtureEnvironment) readVerifierLog(t *testing.T) string {
	t.Helper()
	verifierLogPath := filepath.Join(environment.outputDirectory, "logs", "verifier.log")
	logBytes, err := os.ReadFile(verifierLogPath)
	if err != nil {
		t.Fatalf("failed to read verifier.log: %v", err)
	}
	return string(logBytes)
}

func TestRunTask(t *testing.T) {
	t.Run("native Harbor rewards", func(t *testing.T) {
		testCases := []struct {
			name            string
			testScript      string
			wantScorer      string
			wantScore       float64
			wantSuccesses   int
			wantVerifierLog string
		}{
			{
				name: "reward.txt 1 passes",
				testScript: "#!/bin/bash\n" +
					"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
					"echo 1 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n",
				wantScorer:    artifacts.DefaultHarborScorer,
				wantScore:     1.0,
				wantSuccesses: 1,
			},
			{
				name: "reward.txt 0 fails and preserves verifier log",
				testScript: "#!/bin/bash\n" +
					"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
					"echo 'assertion error in output'\n" +
					"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n",
				wantScorer:      artifacts.DefaultHarborScorer,
				wantScore:       0.0,
				wantSuccesses:   0,
				wantVerifierLog: "assertion error in output",
			},
			{
				name: "reward.json preferred over reward.txt",
				testScript: "#!/bin/bash\n" +
					"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
					"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n" +
					"echo '{\"reward\": 1.0}' > \"${LOGS_DIRECTORY}/verifier/reward.json\"\n",
				wantScorer:    artifacts.DefaultHarborScorer,
				wantScore:     1.0,
				wantSuccesses: 1,
			},
			{
				name: "reward.json multi-metric dict preserves continuous reward",
				testScript: "#!/bin/bash\n" +
					"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
					"echo '{\"accuracy\": 0.5, \"reward\": 0.75}' > \"${LOGS_DIRECTORY}/verifier/reward.json\"\n",
				wantScorer:    artifacts.DefaultHarborScorer,
				wantScore:     0.75,
				wantSuccesses: 0,
			},
			{
				name: "out reward.txt supported natively without fallback results.json",
				testScript: "#!/bin/bash\n" +
					"mkdir -p \"${OUT_DIRECTORY}\"\n" +
					"echo 1 > \"${OUT_DIRECTORY}/reward.txt\"\n",
				wantScorer:    artifacts.DefaultHarborScorer,
				wantScore:     1.0,
				wantSuccesses: 1,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				environment := newTaskFixtureEnvironment(t, "sample-task", testCase.testScript, "Oracle test instruction\n")
				output, err := environment.run("oracle", "sample-task")
				if err != nil {
					t.Fatalf("run-task.sh failed: %v\noutput: %s", err, string(output))
				}

				environment.assertNoResultsFile(t)

				reward := environment.readHarborReward(t)
				if reward.PrimaryScorer != testCase.wantScorer {
					t.Errorf("PrimaryScorer = %q, want %q", reward.PrimaryScorer, testCase.wantScorer)
				}
				if math.Abs(reward.Score-testCase.wantScore) > 1e-9 {
					t.Errorf("Score = %v, want %v", reward.Score, testCase.wantScore)
				}

				inspectBytes, err := artifacts.HarborRewardToInspectLog(reward, "terminal-bench/sample-task", "mockllm/model")
				if err != nil {
					t.Fatalf("HarborRewardToInspectLog failed: %v", err)
				}
				aggregates, err := artifacts.ParseInspectLog(inspectBytes)
				if err != nil {
					t.Fatalf("ParseInspectLog failed: %v", err)
				}
				if aggregates.Samples != 1 || aggregates.Successes != testCase.wantSuccesses {
					t.Errorf("aggregates = (%d/%d), want (%d/1)", aggregates.Successes, aggregates.Samples, testCase.wantSuccesses)
				}
				if aggregates.MeanScore == nil || math.Abs(*aggregates.MeanScore-testCase.wantScore) > 1e-9 {
					t.Errorf("MeanScore = %v, want %v", aggregates.MeanScore, testCase.wantScore)
				}

				if testCase.wantVerifierLog != "" {
					verifierLog := environment.readVerifierLog(t)
					if !strings.Contains(verifierLog, testCase.wantVerifierLog) {
						t.Errorf("verifier.log %q does not contain %q", verifierLog, testCase.wantVerifierLog)
					}
				}
			})
		}
	})

	t.Run("non-numeric reward left for native Harbor parser", func(t *testing.T) {
		testScript := "#!/bin/bash\n" +
			"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
			"echo 'not-a-number' > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n"
		environment := newTaskFixtureEnvironment(t, "sample-task", testScript, "Oracle test instruction\n")
		output, err := environment.run("oracle", "sample-task")
		if err != nil {
			t.Fatalf("run-task.sh failed: %v\noutput: %s", err, string(output))
		}

		environment.assertNoResultsFile(t)

		if _, parseErr := environment.parseHarborReward(); parseErr == nil || !strings.Contains(parseErr.Error(), "invalid numeric reward") {
			t.Errorf("parseHarborReward error = %v, want error containing 'invalid numeric reward'", parseErr)
		}
	})

	t.Run("missing reward falls back to failing results.json", func(t *testing.T) {
		testCases := []struct {
			name            string
			testScript      string
			wantMessagePart string
		}{
			{
				name: "verifier crashes without reward file",
				testScript: "#!/bin/bash\n" +
					"echo 'verifier crashed before producing reward'\n" +
					"exit 1\n",
				wantMessagePart: "verifier did not write reward file: verifier crashed before producing reward",
			},
			{
				name: "ansi color codes stripped cleanly in fallback results JSON",
				testScript: "#!/bin/bash\n" +
					"printf '\\033[31mfailed with color\\033[0m\\n'\n" +
					"exit 1\n",
				wantMessagePart: "failed with color",
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				environment := newTaskFixtureEnvironment(t, "sample-task", testCase.testScript, "Oracle test instruction\n")
				output, err := environment.run("oracle", "sample-task")
				if err != nil {
					t.Fatalf("run-task.sh failed: %v\noutput: %s", err, string(output))
				}

				results := environment.readResults(t)
				if len(results.Samples) != 1 {
					t.Fatalf("expected 1 sample, got %d", len(results.Samples))
				}
				sample := results.Samples[0]
				if sample.Passed == nil || *sample.Passed {
					t.Errorf("Passed = %v, want false (message: %s)", sample.Passed, sample.Message)
				}
				if sample.Score == nil || *sample.Score != 0.0 {
					t.Errorf("Score = %v, want 0.0", sample.Score)
				}
				if !strings.Contains(sample.Message, testCase.wantMessagePart) {
					t.Errorf("Message %q does not contain %q", sample.Message, testCase.wantMessagePart)
				}
			})
		}
	})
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

	environment.assertNoResultsFile(t)

	reward := environment.readHarborReward(t)
	if math.Abs(reward.Score-1.0) > 1e-9 {
		t.Errorf("expected score: 1.0, got %v", reward.Score)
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

		environment.assertNoResultsFile(t)

		reward := environment.readHarborReward(t)
		if math.Abs(reward.Score-1.0) > 1e-9 {
			t.Errorf("expected score: 1.0, got %v", reward.Score)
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

		environment.assertNoResultsFile(t)

		reward := environment.readHarborReward(t)
		if math.Abs(reward.Score-0.0) > 1e-9 {
			t.Errorf("expected score: 0.0, got %v", reward.Score)
		}
		verifierLog := environment.readVerifierLog(t)
		if !strings.Contains(verifierLog, "verification failure details") {
			t.Errorf("expected verifier.log to contain 'verification failure details', got %q", verifierLog)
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

	environment.assertNoResultsFile(t)

	reward := environment.readHarborReward(t)
	if math.Abs(reward.Score-0.0) > 1e-9 {
		t.Errorf("expected score: 0.0 from pinned verifier, got %v", reward.Score)
	}
	verifierLog := environment.readVerifierLog(t)
	if !strings.Contains(verifierLog, "pinned verifier executed") {
		t.Errorf("expected verifier.log to contain 'pinned verifier executed', got %q", verifierLog)
	}
	if strings.Contains(verifierLog, "agent planted verifier executed") {
		t.Errorf("verifier.log unexpectedly contains 'agent planted verifier executed': %q", verifierLog)
	}
}

func TestRunTask_VerifyStaleRewardIgnored(t *testing.T) {
	writeStaleArtifacts := func(t *testing.T, environment *taskFixtureEnvironment) {
		t.Helper()
		verifierLogsDirectory := filepath.Join(environment.logsDirectory, "verifier")
		if err := os.MkdirAll(verifierLogsDirectory, 0755); err != nil {
			t.Fatalf("failed to create verifier log directory: %v", err)
		}
		staleFiles := map[string]string{
			filepath.Join(verifierLogsDirectory, "reward.txt"):         "1\n",
			filepath.Join(verifierLogsDirectory, "reward.json"):        "{\"reward\": 1.0}\n",
			filepath.Join(environment.outputDirectory, "reward.txt"):   "1\n",
			filepath.Join(environment.outputDirectory, "reward.json"):  "{\"reward\": 1.0}\n",
			filepath.Join(environment.outputDirectory, "results.json"): `{"schemaVersion": 1, "samples": [{"id": "sample-task", "passed": true, "score": 1.0}]}`,
		}
		for path, content := range staleFiles {
			if err := os.WriteFile(path, []byte(content), 0644); err != nil {
				t.Fatalf("failed to write stale file %s: %v", path, err)
			}
		}
	}

	t.Run("missing reward clears stale reward and results files", func(t *testing.T) {
		// testScript writes nothing to verifier logs
		testScript := "#!/bin/bash\necho 'verifier produced no reward'\n"
		environment := newTaskFixtureEnvironment(t, "sample-task", testScript, "Test instruction")

		prepareOutput, err := environment.run("prepare", "sample-task")
		if err != nil {
			t.Fatalf("prepare failed: %v\noutput: %s", err, string(prepareOutput))
		}

		writeStaleArtifacts(t, environment)

		// Verify must remove all stale reward/results files and fall back to failing results.json
		verifyOutput, err := environment.run("verify", "sample-task")
		if err != nil {
			t.Fatalf("verify failed unexpectedly: %v\noutput: %s", err, string(verifyOutput))
		}

		for _, clearedPath := range []string{
			filepath.Join(environment.logsDirectory, "verifier", "reward.txt"),
			filepath.Join(environment.logsDirectory, "verifier", "reward.json"),
			filepath.Join(environment.outputDirectory, "reward.txt"),
			filepath.Join(environment.outputDirectory, "reward.json"),
		} {
			if _, err := os.Stat(clearedPath); !os.IsNotExist(err) {
				t.Errorf("expected stale file %s to be removed, stat err=%v", clearedPath, err)
			}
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
	})

	t.Run("planted results.json and reward files cleared before real verifier output", func(t *testing.T) {
		testScript := "#!/bin/bash\n" +
			"mkdir -p \"${LOGS_DIRECTORY}/verifier\"\n" +
			"echo 0 > \"${LOGS_DIRECTORY}/verifier/reward.txt\"\n"
		environment := newTaskFixtureEnvironment(t, "sample-task", testScript, "Test instruction")

		prepareOutput, err := environment.run("prepare", "sample-task")
		if err != nil {
			t.Fatalf("prepare failed: %v\noutput: %s", err, string(prepareOutput))
		}

		writeStaleArtifacts(t, environment)

		verifyOutput, err := environment.run("verify", "sample-task")
		if err != nil {
			t.Fatalf("verify failed unexpectedly: %v\noutput: %s", err, string(verifyOutput))
		}

		environment.assertNoResultsFile(t)
		for _, clearedPath := range []string{
			filepath.Join(environment.logsDirectory, "verifier", "reward.json"),
			filepath.Join(environment.outputDirectory, "reward.txt"),
			filepath.Join(environment.outputDirectory, "reward.json"),
		} {
			if _, err := os.Stat(clearedPath); !os.IsNotExist(err) {
				t.Errorf("expected stale file %s to be removed, stat err=%v", clearedPath, err)
			}
		}

		reward := environment.readHarborReward(t)
		if math.Abs(reward.Score-0.0) > 1e-9 {
			t.Errorf("expected score: 0.0 from real verifier, got %v", reward.Score)
		}
	})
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
