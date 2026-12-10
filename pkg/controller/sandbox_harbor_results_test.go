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
	"math"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/ui"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestFinalizeSandboxTaskResult_HarborRewards(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	testCases := []struct {
		name           string
		files          map[string]string
		wantSuccesses  int
		wantScore      float64
		wantScorer     string
		wantCIMethod   string
		wantSampleStat string
	}{
		{
			name: "logs verifier reward.json binary pass",
			files: map[string]string{
				"/logs/verifier/reward.json": `{"reward": 1.0}`,
			},
			wantSuccesses:  1,
			wantScore:      1.0,
			wantScorer:     "reward",
			wantCIMethod:   "wilson",
			wantSampleStat: "pass",
		},
		{
			name: "logs verifier reward.json binary fail",
			files: map[string]string{
				"/logs/verifier/reward.json": `{"reward": 0}`,
			},
			wantSuccesses:  0,
			wantScore:      0.0,
			wantScorer:     "reward",
			wantCIMethod:   "wilson",
			wantSampleStat: "fail",
		},
		{
			name: "logs verifier reward.json continuous reward",
			files: map[string]string{
				"/logs/verifier/reward.json": `{"reward": 0.75, "tests_passed": 3, "tests_total": 4}`,
			},
			wantSuccesses:  0,
			wantScore:      0.75,
			wantScorer:     "reward",
			wantCIMethod:   "t",
			wantSampleStat: "fail",
		},
		{
			name: "logs verifier reward.txt binary pass",
			files: map[string]string{
				"/logs/verifier/reward.txt": "1\n",
			},
			wantSuccesses:  1,
			wantScore:      1.0,
			wantScorer:     "reward",
			wantCIMethod:   "wilson",
			wantSampleStat: "pass",
		},
		{
			name: "logs verifier reward.txt continuous reward",
			files: map[string]string{
				"/logs/verifier/reward.txt": " 0.40 \n",
			},
			wantSuccesses:  0,
			wantScore:      0.40,
			wantScorer:     "reward",
			wantCIMethod:   "t",
			wantSampleStat: "fail",
		},
		{
			name: "output directory reward.json fallback",
			files: map[string]string{
				"/out/reward.json": `{"accuracy": 0.8}`,
			},
			wantSuccesses:  0,
			wantScore:      0.8,
			wantScorer:     "accuracy",
			wantCIMethod:   "t",
			wantSampleStat: "fail",
		},
		{
			name: "output directory reward.txt fallback",
			files: map[string]string{
				"/out/reward.txt": "1",
			},
			wantSuccesses:  1,
			wantScore:      1.0,
			wantScorer:     "reward",
			wantCIMethod:   "wilson",
			wantSampleStat: "pass",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sink := artifacts.NewInMemorySink()
			reconciler := &RunReconciler{
				ArtifactSink: sink,
				Now:          func() time.Time { return now },
			}
			fakeClient := &sandboxclient.FakeClient{
				ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
					if content, ok := testCase.files[path]; ok {
						return []byte(content), nil
					}
					return nil, fmt.Errorf("file %q not found (HTTP 404): %w", path, os.ErrNotExist)
				},
			}

			evalID := "terminal-bench/demo-eval"
			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-harbor", Namespace: "eval-runner"},
				Spec: v1alpha1.RunSpec{
					Model: "google/gemini-2.5-flash",
					Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "abc1234"},
				},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseCompleted,
					Evals: []v1alpha1.EvalStatus{
						{ID: evalID, Phase: v1alpha1.EvalPhaseRunning},
					},
				},
			}

			result := reconciler.finalizeSandboxTaskResult(
				t.Context(),
				run,
				evalID,
				fakeClient,
				nil,
				now.Add(-10*time.Second),
				60,
				nil,
				agentPhaseOutcome{},
				nil,
			)

			if result.phase != v1alpha1.EvalPhaseCompleted {
				t.Fatalf("result.phase = %q, want Completed (message=%q)", result.phase, result.message)
			}
			if result.samples != 1 || result.successes != testCase.wantSuccesses {
				t.Errorf("samples/successes = %d/%d, want 1/%d", result.samples, result.successes, testCase.wantSuccesses)
			}
			if result.meanScore == nil || math.Abs(*result.meanScore-testCase.wantScore) > 1e-9 {
				t.Errorf("meanScore = %v, want %v", result.meanScore, testCase.wantScore)
			}
			if result.successRateCI == nil || result.successRateCI.Method != testCase.wantCIMethod {
				t.Errorf("successRateCI = %+v, want Method=%q", result.successRateCI, testCase.wantCIMethod)
			}
			if result.possibleSamples != 1 {
				t.Errorf("possibleSamples = %d, want 1", result.possibleSamples)
			}
			if !strings.HasSuffix(result.logPath, "/results.json") {
				t.Errorf("logPath = %q, want suffix /results.json", result.logPath)
			}

			storedBytes, err := sink.Load(t.Context(), result.logPath)
			if err != nil {
				t.Fatalf("failed to load stored results.json: %v", err)
			}
			if kind := artifacts.ClassifyArtifact(storedBytes); kind != artifacts.ArtifactKindInspectLog {
				t.Fatalf("ClassifyArtifact = %q, want %q", kind, artifacts.ArtifactKindInspectLog)
			}

			summary, err := artifacts.ReadEvalSummary(t.Context(), sink, result.logPath)
			if err != nil {
				t.Fatalf("ReadEvalSummary failed: %v", err)
			}
			if summary.Scorer != testCase.wantScorer {
				t.Errorf("summary.Scorer = %q, want %q", summary.Scorer, testCase.wantScorer)
			}
			if len(summary.Samples) != 1 || summary.Samples[0].Status != testCase.wantSampleStat {
				t.Errorf("summary.Samples = %+v, want 1 sample with status %q", summary.Samples, testCase.wantSampleStat)
			}

			// Verify UI renders both the eval samples list and sample transcript cleanly.
			applyExecutionResultDecisions(&run.Status, run.Spec, map[string]executionResultDecision{
				evalID: {action: executionResultActionApply, result: result},
			}, metav1.NewTime(now))
			scheme := setupScheme(t)
			cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
			server := ui.NewServer(ui.Config{
				Client:           cl,
				DefaultNamespace: "eval-runner",
				ArtifactSink:     sink,
			})

			encodedEval := url.PathEscape(evalID)
			listReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-harbor/evals/"+encodedEval+"/samples", nil)
			listRecorder := httptest.NewRecorder()
			server.ServeHTTP(listRecorder, listReq)
			if listRecorder.Code != http.StatusOK {
				t.Fatalf("UI samples list returned %d: %s", listRecorder.Code, listRecorder.Body.String())
			}

			transcriptReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-harbor/evals/"+encodedEval+"/samples/"+encodedEval, nil)
			transcriptRecorder := httptest.NewRecorder()
			server.ServeHTTP(transcriptRecorder, transcriptReq)
			if transcriptRecorder.Code != http.StatusOK {
				t.Fatalf("UI sample transcript returned %d: %s", transcriptRecorder.Code, transcriptRecorder.Body.String())
			}
		})
	}
}

func TestFinalizeSandboxTaskResult_HarborPrecedence(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	testCases := []struct {
		name      string
		files     map[string]string
		wantScore float64
	}{
		{
			name: "results.json takes precedence over all Harbor reward files",
			files: map[string]string{
				"/out/results.json":          `{"schemaVersion": 1, "samples": [{"id": "s1", "passed": false, "score": 0.25}]}`,
				"/logs/verifier/reward.json": `{"reward": 1.0}`,
				"/logs/verifier/reward.txt":  "1\n",
				"/out/reward.json":           `{"reward": 0.9}`,
				"/out/reward.txt":            "0.8\n",
			},
			wantScore: 0.25,
		},
		{
			name: "logs verifier reward.json takes precedence over reward.txt and /out/reward.*",
			files: map[string]string{
				"/logs/verifier/reward.json": `{"reward": 0.9}`,
				"/logs/verifier/reward.txt":  "0.1\n",
				"/out/reward.json":           `{"reward": 0.2}`,
				"/out/reward.txt":            "0.3\n",
			},
			wantScore: 0.9,
		},
		{
			name: "logs verifier reward.txt takes precedence over /out/reward.*",
			files: map[string]string{
				"/logs/verifier/reward.txt": "0.6\n",
				"/out/reward.json":          `{"reward": 0.2}`,
				"/out/reward.txt":           "0.3\n",
			},
			wantScore: 0.6,
		},
		{
			name: "out reward.json takes precedence over out reward.txt",
			files: map[string]string{
				"/out/reward.json": `{"reward": 0.7}`,
				"/out/reward.txt":  "0.3\n",
			},
			wantScore: 0.7,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sink := artifacts.NewInMemorySink()
			reconciler := &RunReconciler{
				ArtifactSink: sink,
				Now:          func() time.Time { return now },
			}
			fakeClient := &sandboxclient.FakeClient{
				ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
					if content, ok := testCase.files[path]; ok {
						return []byte(content), nil
					}
					return nil, fmt.Errorf("file %q not found (HTTP 404): %w", path, os.ErrNotExist)
				},
			}
			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-precedence", Namespace: "eval-runner"},
				Spec: v1alpha1.RunSpec{
					Model: "google/gemini-2.5-flash",
					Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "abc1234"},
				},
			}

			result := reconciler.finalizeSandboxTaskResult(
				t.Context(),
				run,
				"terminal-bench/precedence",
				fakeClient,
				nil,
				now.Add(-5*time.Second),
				60,
				nil,
				agentPhaseOutcome{},
				nil,
			)
			if result.phase != v1alpha1.EvalPhaseCompleted {
				t.Fatalf("result.phase = %q, want Completed (message=%q)", result.phase, result.message)
			}
			if result.meanScore == nil || math.Abs(*result.meanScore-testCase.wantScore) > 1e-9 {
				t.Errorf("meanScore = %v, want %v", result.meanScore, testCase.wantScore)
			}
		})
	}
}

func TestFinalizeSandboxTaskResult_HarborAgentSessionEnrichedAndRendered(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	sessionStart := now.Add(-5 * time.Second)
	sessionFinish := now

	sink := artifacts.NewInMemorySink()
	reconciler := &RunReconciler{
		ArtifactSink: sink,
		Now:          func() time.Time { return now },
	}
	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/logs/verifier/reward.txt" {
				return []byte("1\n"), nil
			}
			return nil, fmt.Errorf("file %q not found (HTTP 404): %w", path, os.ErrNotExist)
		},
	}

	evalID := "terminal-bench/regex-log"
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-harbor-agent", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "def5678"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: evalID, Phase: v1alpha1.EvalPhaseRunning},
			},
		},
	}

	agentResult := &agent.Result{
		StopReason:   agent.StopReasonCompleted,
		InputTokens:  900,
		OutputTokens: 300,
		Steps: []agent.Step{
			{
				Text: "Inspecting the log file.",
				ToolCalls: []agent.ToolCall{
					{ID: "call-1", Command: "grep -E '[0-9]{4}-[0-9]{2}-[0-9]{2}' app.log"},
				},
				ToolResults: []agent.ToolResult{
					{ID: "call-1", Command: "grep -E '[0-9]{4}-[0-9]{2}-[0-9]{2}' app.log", ExitCode: 0, Output: "2026-12-10 ok\n"},
				},
			},
			{Text: "Wrote the regex filter and verified output."},
		},
	}
	tokensAndCost := reconciler.computeAgentTokensAndCost(run.Spec.Model, agentResult)
	agentOutcome := agentPhaseOutcome{
		instruction: "Extract valid ISO dates from app.log.",
		duration:    5 * time.Second,
		startedAt:   &sessionStart,
		finishedAt:  &sessionFinish,
		result:      agentResult,
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(),
		run,
		evalID,
		fakeClient,
		nil,
		now.Add(-8*time.Second),
		60,
		nil,
		agentOutcome,
		tokensAndCost,
	)

	if result.phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("result.phase = %q, want Completed (message=%q)", result.phase, result.message)
	}
	if result.samples != 1 || result.successes != 1 || result.meanScore == nil || *result.meanScore != 1.0 {
		t.Errorf("result aggregates = (%d/%d, %v), want (1/1, 1.0)", result.successes, result.samples, result.meanScore)
	}
	if result.tokens == nil || result.tokens.Total != 1200 {
		t.Errorf("result.tokens = %+v, want Total=1200", result.tokens)
	}

	storedBytes, err := sink.Load(t.Context(), result.logPath)
	if err != nil {
		t.Fatalf("failed to load stored results.json: %v", err)
	}
	parsedSamples, err := artifacts.ParseInspectSamples(storedBytes)
	if err != nil {
		t.Fatalf("ParseInspectSamples failed: %v", err)
	}
	if len(parsedSamples) != 1 {
		t.Fatalf("len(parsedSamples) = %d, want 1", len(parsedSamples))
	}
	if parsedSamples[0].Input != "Extract valid ISO dates from app.log." {
		t.Errorf("sample.Input = %q, want instruction", parsedSamples[0].Input)
	}
	if parsedSamples[0].TotalTokens != 1200 {
		t.Errorf("sample.TotalTokens = %d, want 1200", parsedSamples[0].TotalTokens)
	}
	if len(parsedSamples[0].Transcript) < 3 {
		t.Errorf("expected enriched transcript rows, got %d", len(parsedSamples[0].Transcript))
	}
}

func TestFinalizeSandboxTaskResult_HarborErrors(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	t.Run("malformed reward.json fails instead of falling back to reward.txt", func(t *testing.T) {
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return now }}
		fakeClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				switch path {
				case "/logs/verifier/reward.json":
					return []byte(`{"reward": "not-a-number"}`), nil
				case "/logs/verifier/reward.txt":
					return []byte("1\n"), nil
				default:
					return nil, fmt.Errorf("file %q not found (HTTP 404): %w", path, os.ErrNotExist)
				}
			},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-bad-harbor", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo", Commit: "abc1234"}},
		}

		result := reconciler.finalizeSandboxTaskResult(t.Context(), run, "terminal-bench/bad", fakeClient, nil, now.Add(-5*time.Second), 60, nil, agentPhaseOutcome{}, nil)
		if result.phase != v1alpha1.EvalPhaseFailed {
			t.Fatalf("result.phase = %q, want Failed", result.phase)
		}
		if !strings.Contains(result.message, "failed to parse results file:") || !strings.Contains(result.message, "/logs/verifier/reward.json") {
			t.Errorf("result.message = %q, want parse error naming /logs/verifier/reward.json", result.message)
		}
	})

	t.Run("non-not-found error on results.json does not read fallback files", func(t *testing.T) {
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return now }}
		var readPaths []string
		fakeClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				readPaths = append(readPaths, path)
				return nil, errors.New("sandbox HTTP 500 internal error")
			},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-read-err", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo", Commit: "abc1234"}},
		}

		result := reconciler.finalizeSandboxTaskResult(t.Context(), run, "terminal-bench/err", fakeClient, nil, now.Add(-5*time.Second), 60, nil, agentPhaseOutcome{}, nil)
		if result.phase != v1alpha1.EvalPhaseFailed {
			t.Fatalf("result.phase = %q, want Failed", result.phase)
		}
		if len(readPaths) != 1 || readPaths[0] != "/out/results.json" {
			t.Errorf("readPaths = %v, want only [/out/results.json]", readPaths)
		}
	})

	t.Run("all candidate paths missing returns not found error", func(t *testing.T) {
		sink := artifacts.NewInMemorySink()
		reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return now }}
		var readPaths []string
		fakeClient := &sandboxclient.FakeClient{
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				readPaths = append(readPaths, path)
				return nil, fmt.Errorf("file %q not found (HTTP 404): %w", path, os.ErrNotExist)
			},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-all-missing", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo", Commit: "abc1234"}},
		}

		result := reconciler.finalizeSandboxTaskResult(t.Context(), run, "terminal-bench/missing", fakeClient, nil, now.Add(-5*time.Second), 60, nil, agentPhaseOutcome{}, nil)
		if result.phase != v1alpha1.EvalPhaseFailed {
			t.Fatalf("result.phase = %q, want Failed", result.phase)
		}
		if !strings.Contains(result.message, "failed to read results file") || !strings.Contains(result.message, "not found") {
			t.Errorf("result.message = %q, want failed to read results file not found", result.message)
		}
		if len(readPaths) != len(sandboxResultCandidates) {
			t.Errorf("readPaths = %v, want %d checked paths", readPaths, len(sandboxResultCandidates))
		}
	})
}
