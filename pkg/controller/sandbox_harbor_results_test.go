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

func newHarborSandboxClient(files map[string]string) *sandboxclient.FakeClient {
	return &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if content, ok := files[path]; ok {
				return []byte(content), nil
			}
			return nil, fmt.Errorf("file %q not found (HTTP 404): %w", path, os.ErrNotExist)
		},
	}
}

func TestFinalizeSandboxTaskResult_HarborRewardsAndPrecedence(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-harbor", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "abc1234"},
		},
	}

	testCases := []struct {
		name             string
		files            map[string]string
		wantSuccesses    int
		wantScore        float64
		wantScorer       string
		wantCIMethod     string
		wantSampleStatus string
	}{
		{"verifier reward.json binary pass", map[string]string{"/logs/verifier/reward.json": `{"reward": 1.0}`}, 1, 1.0, "reward", "wilson", "pass"},
		{"verifier reward.json continuous", map[string]string{"/logs/verifier/reward.json": `{"reward": 0.75, "tests_passed": 3}`}, 0, 0.75, "reward", "t", "fail"},
		{"verifier reward.txt binary fail", map[string]string{"/logs/verifier/reward.txt": "0"}, 0, 0.0, "reward", "wilson", "fail"},
		{"out reward.json fallback", map[string]string{"/out/reward.json": `{"accuracy": 0.8}`}, 0, 0.8, "accuracy", "t", "fail"},
		{"out reward.txt fallback", map[string]string{"/out/reward.txt": "1"}, 1, 1.0, "reward", "wilson", "pass"},
		{"results.json precedes Harbor files", map[string]string{
			"/out/results.json": `{"schemaVersion": 1, "samples": [{"id": "s1", "passed": false, "score": 0.25}]}`, "/logs/verifier/reward.json": `{"reward": 1.0}`, "/logs/verifier/reward.txt": "1",
		}, 0, 0.25, defaultSandboxScorer, "t", "fail"},
		{"verifier reward.json precedes reward.txt and /out/reward.*", map[string]string{
			"/logs/verifier/reward.json": `{"reward": 0.9}`, "/logs/verifier/reward.txt": "0.1", "/out/reward.json": `{"reward": 0.2}`, "/out/reward.txt": "0.3",
		}, 0, 0.9, "reward", "t", "fail"},
		{"verifier reward.txt precedes /out/reward.*", map[string]string{
			"/logs/verifier/reward.txt": "0.6", "/out/reward.json": `{"reward": 0.2}`, "/out/reward.txt": "0.3",
		}, 0, 0.6, "reward", "t", "fail"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
			reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return now }}
			result := reconciler.finalizeSandboxTaskResult(
				t.Context(), run, "terminal-bench/demo-eval", newHarborSandboxClient(testCase.files),
				nil, now.Add(-10*time.Second), 60, nil, agentPhaseOutcome{}, nil,
			)
			if result.phase != v1alpha1.EvalPhaseCompleted {
				t.Fatalf("phase = %q, want Completed (message=%q)", result.phase, result.message)
			}
			if result.samples != 1 || result.successes != testCase.wantSuccesses || result.possibleSamples != 1 {
				t.Errorf("counts = (%d/%d, possible=%d), want (%d/1, possible=1)", result.successes, result.samples, result.possibleSamples, testCase.wantSuccesses)
			}
			if result.meanScore == nil || math.Abs(*result.meanScore-testCase.wantScore) > 1e-9 {
				t.Errorf("meanScore = %v, want %v", result.meanScore, testCase.wantScore)
			}
			if result.successRateCI == nil || result.successRateCI.Method != testCase.wantCIMethod {
				t.Errorf("successRateCI = %+v, want Method=%q", result.successRateCI, testCase.wantCIMethod)
			}
			summary, err := artifacts.ReadEvalSummary(t.Context(), sink, result.logPath)
			if err != nil {
				t.Fatalf("ReadEvalSummary failed: %v", err)
			}
			if summary.Scorer != testCase.wantScorer || len(summary.Samples) != 1 || summary.Samples[0].Status != testCase.wantSampleStatus {
				t.Errorf("summary = (scorer=%q, samples=%+v), want (scorer=%q, status=%q)", summary.Scorer, summary.Samples, testCase.wantScorer, testCase.wantSampleStatus)
			}
		})
	}
}

func TestFinalizeSandboxTaskResult_HarborAgentSessionAndUIRender(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	sessionStart, sessionFinish := now.Add(-5*time.Second), now
	evalID := "terminal-bench/regex-log"

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return now }}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-harbor-agent", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "def5678"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{{ID: evalID, Phase: v1alpha1.EvalPhaseRunning}},
		},
	}

	agentResult := &agent.Result{
		StopReason: agent.StopReasonCompleted, InputTokens: 900, OutputTokens: 300,
		Steps: []agent.Step{
			{
				Text:        "Inspecting the log file.",
				ToolCalls:   []agent.ToolCall{{ID: "call-1", Command: "grep ISO app.log"}},
				ToolResults: []agent.ToolResult{{ID: "call-1", Command: "grep ISO app.log", ExitCode: 0, Output: "2026-12-10 ok"}},
			},
			{Text: "Wrote the regex filter and verified output."},
		},
	}
	agentOutcome := agentPhaseOutcome{
		instruction: "Extract valid ISO dates from app.log.",
		duration:    5 * time.Second, startedAt: &sessionStart, finishedAt: &sessionFinish, result: agentResult,
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(), run, evalID, newHarborSandboxClient(map[string]string{"/logs/verifier/reward.txt": "1"}),
		nil, now.Add(-8*time.Second), 60, nil, agentOutcome, reconciler.computeAgentTokensAndCost(run.Spec.Model, agentResult),
	)
	if result.phase != v1alpha1.EvalPhaseCompleted || result.successes != 1 || result.tokens == nil || result.tokens.Total != 1200 {
		t.Fatalf("unexpected result: phase=%q successes=%d tokens=%+v message=%q", result.phase, result.successes, result.tokens, result.message)
	}
	storedBytes, err := sink.Load(t.Context(), result.logPath)
	if err != nil {
		t.Fatalf("failed to load stored results.json: %v", err)
	}
	if parsedSamples, err := artifacts.ParseInspectSamples(storedBytes); err != nil || len(parsedSamples) != 1 || parsedSamples[0].Input != agentOutcome.instruction || len(parsedSamples[0].Transcript) < 3 {
		t.Fatalf("unexpected enriched samples: err=%v samples=%+v", err, parsedSamples)
	}

	applyExecutionResultDecisions(&run.Status, run.Spec, map[string]executionResultDecision{
		evalID: {action: executionResultActionApply, result: result},
	}, metav1.NewTime(now))
	fakeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).WithObjects(run).Build()
	server := ui.NewServer(ui.Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: sink})

	encodedEval := url.PathEscape(evalID)
	for _, route := range []string{
		"/github.com/gke-labs/eval-runner/runs/run-harbor-agent/evals/" + encodedEval + "/samples",
		"/github.com/gke-labs/eval-runner/runs/run-harbor-agent/evals/" + encodedEval + "/samples/" + encodedEval,
	} {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, route, nil))
		if recorder.Code != http.StatusOK {
			t.Errorf("GET %s returned %d: %s", route, recorder.Code, recorder.Body.String())
		}
	}
}

func TestFinalizeSandboxTaskResult_HarborErrors(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-harbor-err", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo", Commit: "abc1234"}},
	}

	testCases := []struct {
		name          string
		readFile      func(path string) ([]byte, error)
		wantMessage   string
		wantReadCount int
	}{
		{
			name: "malformed reward.json does not fall back to reward.txt",
			readFile: func(path string) ([]byte, error) {
				if path == "/logs/verifier/reward.json" {
					return []byte(`{"reward": "not-a-number"}`), nil
				}
				if path == "/logs/verifier/reward.txt" {
					return []byte("1"), nil
				}
				return nil, fmt.Errorf("file %q not found: %w", path, os.ErrNotExist)
			},
			wantMessage:   "/logs/verifier/reward.json",
			wantReadCount: 2,
		},
		{
			name: "non-not-found error on results.json skips fallbacks",
			readFile: func(path string) ([]byte, error) {
				return nil, errors.New("sandbox HTTP 500 internal error")
			},
			wantMessage:   "sandbox HTTP 500",
			wantReadCount: 1,
		},
		{
			name: "all candidates missing returns not found",
			readFile: func(path string) ([]byte, error) {
				return nil, fmt.Errorf("file %q not found: %w", path, os.ErrNotExist)
			},
			wantMessage:   "not found",
			wantReadCount: len(sandboxResultCandidates),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			reconciler := &RunReconciler{ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()}, Now: func() time.Time { return now }}
			readCount := 0
			client := &sandboxclient.FakeClient{
				ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
					readCount++
					return testCase.readFile(path)
				},
			}
			result := reconciler.finalizeSandboxTaskResult(t.Context(), run, "terminal-bench/err", client, nil, now.Add(-5*time.Second), 60, nil, agentPhaseOutcome{}, nil)
			if result.phase != v1alpha1.EvalPhaseFailed || !strings.Contains(result.message, testCase.wantMessage) || readCount != testCase.wantReadCount {
				t.Fatalf("result=(%q, %q) readCount=%d, want Failed containing %q with %d reads", result.phase, result.message, readCount, testCase.wantMessage, testCase.wantReadCount)
			}
		})
	}
}
