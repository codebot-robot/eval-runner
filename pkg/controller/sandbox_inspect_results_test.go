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
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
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

func TestFinalizeSandboxTaskResult_InspectAIJSON(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	inspectJSON := []byte(`{
		"version": 2,
		"status": "success",
		"eval": {
			"task": "sandbox/inspect-task",
			"dataset": {"samples": 10},
			"scorers": [{"name": "accuracy"}]
		},
		"samples": [
			{
				"id": "s1",
				"epoch": 1,
				"input": "Fix the broken unit test.",
				"messages": [
					{"role": "user", "content": "Fix the broken unit test."},
					{
						"role": "assistant",
						"content": "Running go test now.",
						"tool_calls": [
							{"id": "call-1", "function": "bash", "arguments": {"cmd": "go test ./..."}}
						]
					},
					{"role": "tool", "tool_call_id": "call-1", "function": "bash", "content": "PASS: all unit tests green"}
				],
				"scores": {"accuracy": {"value": "C", "explanation": "All tests pass"}},
				"model_usage": {
					"google/gemini-2.5-flash": {
						"input_tokens": 1000,
						"output_tokens": 200,
						"reasoning_tokens": 50,
						"input_tokens_cache_read": 100,
						"input_tokens_cache_write": 25
					}
				},
				"total_time": 2.5
			},
			{
				"id": "s2",
				"epoch": 1,
				"input": "Fix the flaky integration test.",
				"scores": {"accuracy": {"value": "I", "explanation": "Timed out"}},
				"error": "API call failed: 429 RESOURCE_EXHAUSTED Quota exceeded",
				"model_usage": {
					"google/gemini-2.5-flash": {
						"input_tokens": 500,
						"output_tokens": 100
					}
				},
				"total_time": 7.5
			}
		]
	}`)

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	reconciler := &RunReconciler{
		ArtifactSink: sink,
		Now:          func() time.Time { return now },
	}
	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return inspectJSON, nil
			}
			return nil, fmt.Errorf("unexpected path %s", path)
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-sandbox-inspect", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "abc1234"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "sandbox/inspect-task", Phase: v1alpha1.EvalPhaseRunning},
			},
		},
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(),
		run,
		"sandbox/inspect-task",
		fakeClient,
		nil,
		now.Add(-10*time.Second),
		60,
		nil,
		agentPhaseOutcome{},
		nil,
	)
	applyExecutionResultDecisions(&run.Status, run.Spec, map[string]executionResultDecision{
		"sandbox/inspect-task": {action: executionResultActionApply, result: result},
	}, metav1.NewTime(now))

	task := run.Status.Evals[0]
	if task.Phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("task.Phase = %q, want Completed (message=%q)", task.Phase, task.Message)
	}
	if task.Samples != 2 || task.Successes != 1 {
		t.Errorf("samples/successes = %d/%d, want 2/1", task.Samples, task.Successes)
	}
	if task.MeanScore == nil || math.Abs(*task.MeanScore-0.5) > 1e-9 {
		t.Errorf("meanScore = %v, want 0.5", task.MeanScore)
	}
	wantError := "API call failed: 429 RESOURCE_EXHAUSTED Quota exceeded"
	if task.ErrorSamples != 1 || task.ErrorSummary != wantError {
		t.Errorf("errors = (%d, %q), want (1, %q)", task.ErrorSamples, task.ErrorSummary, wantError)
	}
	if task.PossibleSamples != 10 || task.SamplesPlanned != 10 || task.SamplesDone != 2 {
		t.Errorf("counts = possible:%d planned:%d done:%d, want 10/10/2", task.PossibleSamples, task.SamplesPlanned, task.SamplesDone)
	}
	if task.Latency == nil || math.Abs(task.Latency.P50-5.0) > 1e-9 || task.Latency.P95 < 7.0 {
		t.Errorf("latency = %+v, want P50=5.0 and P95>=7.0", task.Latency)
	}
	if task.Tokens == nil || task.Tokens.Input != 1500 || task.Tokens.Output != 300 || task.Tokens.Total != 1800 ||
		task.Tokens.Reasoning != 50 || task.Tokens.CacheRead != 100 || task.Tokens.CacheWrite != 25 {
		t.Errorf("tokens = %+v, want input=1500 output=300 total=1800 reasoning=50 cacheRead=100 cacheWrite=25", task.Tokens)
	}
	if task.CostUSD == nil || *task.CostUSD <= 0 || task.CostSource != v1alpha1.CostSourceDefault {
		t.Errorf("cost = (%v, %q), want > 0 with default source", task.CostUSD, task.CostSource)
	}
	if !strings.HasSuffix(task.LogPath, "/results.json") || task.LogHash == "" {
		t.Fatalf("unexpected log pointer: path=%q hash=%q", task.LogPath, task.LogHash)
	}

	// Verify persisted results.json and summary.json in sink.
	storedBytes, err := sink.Load(t.Context(), task.LogPath)
	if err != nil {
		t.Fatalf("sink.Load(%q) failed: %v", task.LogPath, err)
	}
	if !bytes.Equal(storedBytes, inspectJSON) {
		t.Errorf("stored results.json does not match original Inspect AI JSON verbatim")
	}

	summary, err := artifacts.ReadEvalSummary(t.Context(), sink, task.LogPath)
	if err != nil {
		t.Fatalf("ReadTaskSummary failed: %v", err)
	}
	if summary.Scorer != "accuracy" || summary.SampleCount != 2 || summary.Successes != 1 || summary.PossibleSamples != 10 {
		t.Errorf("summary header mismatch: %+v", summary)
	}
	if summary.Tokens == nil || summary.Tokens.Total != 1800 {
		t.Errorf("summary.Tokens = %+v, want total=1800", summary.Tokens)
	}
	if summary.Latency == nil || math.Abs(summary.Latency.P50-5.0) > 1e-9 {
		t.Errorf("summary.Latency = %+v, want P50=5.0", summary.Latency)
	}
	if summary.CostUSD == nil || *summary.CostUSD <= 0 {
		t.Errorf("summary.CostUSD = %v, want > 0", summary.CostUSD)
	}
	if len(summary.Samples) != 2 || summary.Samples[1].Error != wantError {
		t.Errorf("summary.Samples = %+v, want 2 samples with sample[1].Error=%q", summary.Samples, wantError)
	}

	// Verify the stored Inspect AI JSON artifact loads cleanly in the UI.
	scheme := setupScheme(t)
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	uiServer := ui.NewServer(ui.Config{
		Client:           kubeClient,
		DefaultNamespace: "eval-runner",
		ArtifactSink:     sink,
	})

	listRecorder := httptest.NewRecorder()
	uiServer.ServeHTTP(listRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-sandbox-inspect/evals/sandbox%2Finspect-task/samples", nil))
	if listRecorder.Code != http.StatusOK {
		t.Fatalf("UI samples list returned %d: %s", listRecorder.Code, listRecorder.Body.String())
	}
	listBody := listRecorder.Body.String()
	for _, want := range []string{"s1", "s2", "429 RESOURCE_EXHAUSTED"} {
		if !strings.Contains(listBody, want) {
			t.Errorf("UI samples list missing %q", want)
		}
	}

	transcriptRecorder := httptest.NewRecorder()
	uiServer.ServeHTTP(transcriptRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-sandbox-inspect/evals/sandbox%2Finspect-task/samples/s1", nil))
	if transcriptRecorder.Code != http.StatusOK {
		t.Fatalf("UI sample transcript returned %d: %s", transcriptRecorder.Code, transcriptRecorder.Body.String())
	}
	transcriptBody := transcriptRecorder.Body.String()
	for _, want := range []string{"Fix the broken unit test.", "Running go test now.", "bash", "PASS: all unit tests green"} {
		if !strings.Contains(transcriptBody, want) {
			t.Errorf("UI sample transcript missing %q", want)
		}
	}
}

func TestFinalizeSandboxTaskResult_InspectAIJSON_PrefersAgentTokensAndEnrichesTranscript(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	inspectJSON := []byte(`{
		"version": 2,
		"status": "success",
		"eval": {"task": "sandbox/agent-inspect", "scorers": [{"name": "accuracy"}]},
		"samples": [
			{
				"id": "s1",
				"scores": {"accuracy": {"value": 1.0, "explanation": "verifier passed"}},
				"model_usage": {"google/gemini-2.5-flash": {"input_tokens": 9999, "output_tokens": 8888}},
				"total_time": 1.5
			}
		]
	}`)

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	reconciler := &RunReconciler{
		ArtifactSink: sink,
		Now:          func() time.Time { return now },
	}
	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return inspectJSON, nil
			}
			return nil, fmt.Errorf("unexpected path %s", path)
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-agent-inspect", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "def5678"},
		},
		Status: v1alpha1.RunStatus{
			Evals: []v1alpha1.EvalStatus{
				{ID: "sandbox/agent-inspect", Phase: v1alpha1.EvalPhaseRunning},
			},
		},
	}

	agentResult := &agent.Result{
		InputTokens:  400,
		OutputTokens: 100,
		Steps:        []agent.Step{{Text: "agent finished"}},
	}
	agentTokensAndCost := reconciler.computeAgentTokensAndCost(run.Spec.Model, agentResult)
	agentOutcome := agentPhaseOutcome{
		instruction: "solve the task",
		duration:    3 * time.Second,
		result:      agentResult,
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(),
		run,
		"sandbox/agent-inspect",
		fakeClient,
		nil,
		now.Add(-5*time.Second),
		60,
		nil,
		agentOutcome,
		agentTokensAndCost,
	)

	if result.phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("result.phase = %q, want Completed (message=%q)", result.phase, result.message)
	}
	if result.tokens == nil || result.tokens.Input != 400 || result.tokens.Output != 100 || result.tokens.Total != 500 {
		t.Errorf("result.tokens = %+v, want controller-recorded agent tokens 400/100/500", result.tokens)
	}

	storedBytes, err := sink.Load(t.Context(), result.logPath)
	if err != nil {
		t.Fatalf("sink.Load failed: %v", err)
	}
	if kind := artifacts.ClassifyArtifact(storedBytes); kind != artifacts.ArtifactKindInspectLog {
		t.Fatalf("ClassifyArtifact = %q, want %q", kind, artifacts.ArtifactKindInspectLog)
	}
	parsedSamples, err := artifacts.ParseInspectSamples(storedBytes)
	if err != nil {
		t.Fatalf("ParseInspectSamples failed: %v", err)
	}
	if len(parsedSamples) != 1 {
		t.Fatalf("expected 1 parsed sample, got %d", len(parsedSamples))
	}
	sample := parsedSamples[0]
	if sample.Input != "solve the task" || sample.Output != "agent finished" {
		t.Errorf("sample input/output = (%q, %q), want (%q, %q)", sample.Input, sample.Output, "solve the task", "agent finished")
	}
	if sample.Explanation != "verifier passed" {
		t.Errorf("sample.Explanation = %q, want %q", sample.Explanation, "verifier passed")
	}
	if sample.Latency == nil || *sample.Latency != 1.5 {
		t.Errorf("expected verifier total_time 1.5 preserved, got %v", sample.Latency)
	}
	if sample.InputTokens != 9999 || sample.OutputTokens != 8888 {
		t.Errorf("expected verifier sample.model_usage 9999/8888 preserved, got %d/%d", sample.InputTokens, sample.OutputTokens)
	}
	wantTranscript := []artifacts.InspectTranscriptRow{
		{Kind: "user", Content: "solve the task"},
		{Kind: "assistant", Content: "agent finished"},
	}
	if !reflect.DeepEqual(sample.Transcript, wantTranscript) {
		t.Errorf("transcript mismatch:\ngot:  %+v\nwant: %+v", sample.Transcript, wantTranscript)
	}

	summary, err := artifacts.ReadEvalSummary(t.Context(), sink, result.logPath)
	if err != nil {
		t.Fatalf("ReadTaskSummary failed: %v", err)
	}
	if summary.Tokens == nil || summary.Tokens.Total != 500 {
		t.Errorf("summary.Tokens = %+v, want controller-recorded total=500", summary.Tokens)
	}
}

func TestEnrichSandboxResultsAsInspectLog(t *testing.T) {
	t.Run("converts legacy schemaVersion 1 to Inspect AI JSON v2 and round-trips", func(t *testing.T) {
		rawResults := []byte(`{
			"schemaVersion": 1,
			"samples": [
				{
					"id": "fix-bug",
					"passed": true,
					"score": 1.0,
					"message": "all tests passed"
				}
			]
		}`)
		instruction := "Fix the failing unit test."
		agentOutcome := agentPhaseOutcome{
			instruction: instruction,
			duration:    12500 * time.Millisecond,
			result: &agent.Result{
				StopReason:      agent.StopReasonCompleted,
				InputTokens:     1200,
				OutputTokens:    350,
				ReasoningTokens: 200,
				CacheReadTokens: 600,
				Steps: []agent.Step{
					{
						Text: "Let me run the test suite first.",
						ToolCalls: []agent.ToolCall{
							{ID: "call-1", Command: "go test ./..."},
						},
						ToolResults: []agent.ToolResult{
							{ID: "call-1", Command: "go test ./...", Output: "FAIL: TestFoo", ExitCode: 1},
						},
					},
					{
						ToolCalls: []agent.ToolCall{
							{ID: "call-2", Command: "sed -i 's/bad/good/' foo.go"},
							{ID: "call-3", Command: "false"},
						},
						ToolResults: []agent.ToolResult{
							{ID: "call-2", Command: "sed -i 's/bad/good/' foo.go", Output: "", ExitCode: 0},
							{ID: "call-3", Command: "false", Output: "", ExitCode: 2},
						},
					},
					{
						Text: "Fixed the bug and verified all tests pass.",
					},
				},
			},
		}

		enrichedBytes, err := enrichSandboxResultsAsInspectLog(rawResults, artifacts.ArtifactKindResultsFile, "sandbox/fix-bug", "google/gemini-2.5-flash", agentOutcome)
		if err != nil {
			t.Fatalf("enrichSandboxResultsAsInspectLog failed: %v", err)
		}
		if kind := artifacts.ClassifyArtifact(enrichedBytes); kind != artifacts.ArtifactKindInspectLog {
			t.Fatalf("ClassifyArtifact = %q, want %q", kind, artifacts.ArtifactKindInspectLog)
		}

		var inspectLog artifacts.InspectLog
		if err := json.Unmarshal(enrichedBytes, &inspectLog); err != nil {
			t.Fatalf("failed to unmarshal InspectLog: %v", err)
		}
		if inspectLog.Version != 2 || inspectLog.Status != "success" {
			t.Errorf("version/status = (%d, %q), want (2, 'success')", inspectLog.Version, inspectLog.Status)
		}
		if inspectLog.Eval.Task != "sandbox/fix-bug" || inspectLog.Eval.Model != "google/gemini-2.5-flash" {
			t.Errorf("eval = %+v, want task='sandbox/fix-bug' model='google/gemini-2.5-flash'", inspectLog.Eval)
		}
		if inspectLog.Stats == nil {
			t.Fatalf("expected stats.model_usage to be populated")
		}
		statsUsage, ok := inspectLog.Stats.ModelUsage["google/gemini-2.5-flash"]
		if !ok || statsUsage.InputTokens != 1200 || statsUsage.OutputTokens != 350 || statsUsage.TotalTokens != 1550 ||
			statsUsage.ReasoningTokens != 200 || statsUsage.InputTokensCacheRead != 600 {
			t.Errorf("stats.model_usage = %+v, want 1200/350/1550 reasoning=200 cacheRead=600", inspectLog.Stats.ModelUsage)
		}
		if len(inspectLog.Samples) != 1 || inspectLog.Samples[0].TotalTime != 12.5 {
			t.Fatalf("expected 1 sample with total_time=12.5, got %+v", inspectLog.Samples)
		}
		sampleUsage, ok := inspectLog.Samples[0].ModelUsage["google/gemini-2.5-flash"]
		if !ok || sampleUsage.InputTokens != 1200 || sampleUsage.OutputTokens != 350 || sampleUsage.TotalTokens != 1550 ||
			sampleUsage.ReasoningTokens != 200 || sampleUsage.InputTokensCacheRead != 600 {
			t.Errorf("sample.model_usage = %+v, want 1200/350/1550 reasoning=200 cacheRead=600", inspectLog.Samples[0].ModelUsage)
		}

		parsedSamples, err := artifacts.ParseInspectSamples(enrichedBytes)
		if err != nil {
			t.Fatalf("ParseInspectSamples failed: %v", err)
		}
		expectedScore := 1.0
		expectedLatency := 12.5
		expected := []artifacts.ParsedInspectSample{
			{
				ID:          "fix-bug",
				Epoch:       1,
				Status:      "pass",
				Score:       &expectedScore,
				HasScore:    true,
				ScoreStr:    "1.00",
				Input:       instruction,
				Explanation: "all tests passed",
				Scores: []artifacts.ParsedInspectScore{
					{
						Name:        defaultSandboxScorer,
						Score:       &expectedScore,
						HasScore:    true,
						ScoreStr:    "1.00",
						Explanation: "all tests passed",
						Primary:     true,
					},
				},
				Output:       "Fixed the bug and verified all tests pass.",
				Latency:      &expectedLatency,
				TotalTokens:  1550,
				InputTokens:  1200,
				OutputTokens: 350,
				Transcript: []artifacts.InspectTranscriptRow{
					{Kind: "tool_call", Content: `bash(command="go test ./...")`},
					{Kind: "assistant", Content: "Let me run the test suite first."},
					{Kind: "tool", Content: "exit 1\nFAIL: TestFoo"},
					{Kind: "tool_call", Content: `bash(command="sed -i 's/bad/good/' foo.go")`},
					{Kind: "tool_call", Content: `bash(command="false")`},
					{Kind: "tool", Content: ""},
					{Kind: "tool", Content: "exit 2"},
					{Kind: "assistant", Content: "Fixed the bug and verified all tests pass."},
				},
			},
		}
		// Prepend the user instruction row at index 0.
		expected[0].Transcript = append([]artifacts.InspectTranscriptRow{{Kind: "user", Content: instruction}}, expected[0].Transcript...)

		if !reflect.DeepEqual(parsedSamples, expected) {
			t.Errorf("round-tripped sample mismatch:\ngot:  %+v\nwant: %+v", parsedSamples, expected)
		}
	})

	t.Run("preserves fields already set by schemaVersion 1 verifier", func(t *testing.T) {
		rawResults := []byte(`{
			"schemaVersion": 1,
			"samples": [
				{
					"id": "verifier-populated",
					"passed": true,
					"score": 1.0,
					"message": "custom explanation",
					"input": "verifier input",
					"output": "verifier output",
					"latencySeconds": 4.25,
					"inputTokens": 99,
					"outputTokens": 11,
					"transcript": [
						{"kind": "user", "content": "verifier transcript row"}
					]
				}
			]
		}`)
		agentOutcome := agentPhaseOutcome{
			instruction: "agent instruction",
			duration:    30 * time.Second,
			result: &agent.Result{
				StopReason:   agent.StopReasonCompleted,
				InputTokens:  5000,
				OutputTokens: 1000,
				Steps:        []agent.Step{{Text: "agent final output"}},
			},
		}

		enrichedBytes, err := enrichSandboxResultsAsInspectLog(rawResults, artifacts.ArtifactKindResultsFile, "sandbox/task", "google/gemini-2.5-flash", agentOutcome)
		if err != nil {
			t.Fatalf("enrichSandboxResultsAsInspectLog failed: %v", err)
		}
		parsedSamples, err := artifacts.ParseInspectSamples(enrichedBytes)
		if err != nil {
			t.Fatalf("ParseInspectSamples failed: %v", err)
		}
		if len(parsedSamples) != 1 {
			t.Fatalf("expected 1 sample, got %d", len(parsedSamples))
		}
		sample := parsedSamples[0]
		if sample.Input != "verifier input" || sample.Output != "verifier output" || sample.Explanation != "custom explanation" {
			t.Errorf("expected verifier input/output/explanation preserved, got (%q, %q, %q)", sample.Input, sample.Output, sample.Explanation)
		}
		if sample.Latency == nil || *sample.Latency != 4.25 {
			t.Errorf("expected verifier latency 4.25 preserved, got %v", sample.Latency)
		}
		if sample.InputTokens != 99 || sample.OutputTokens != 11 || sample.TotalTokens != 110 {
			t.Errorf("expected verifier tokens 99/11/110 preserved, got %d/%d/%d", sample.InputTokens, sample.OutputTokens, sample.TotalTokens)
		}
		wantTranscript := []artifacts.InspectTranscriptRow{{Kind: "user", Content: "verifier transcript row"}}
		if !reflect.DeepEqual(sample.Transcript, wantTranscript) {
			t.Errorf("expected verifier transcript preserved:\ngot:  %+v\nwant: %+v", sample.Transcript, wantTranscript)
		}
	})

	t.Run("uses last non-empty step text as output", func(t *testing.T) {
		rawResults := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true}]}`)
		agentOutcome := agentPhaseOutcome{
			instruction: "inspect repo",
			duration:    time.Second,
			result: &agent.Result{
				StopReason: agent.StopReasonMaxSteps,
				Steps: []agent.Step{
					{Text: "first step text"},
					{Text: "second step text", ToolCalls: []agent.ToolCall{{Command: "ls"}}},
					{ToolCalls: []agent.ToolCall{{Command: "pwd"}}},
				},
			},
		}
		enrichedBytes, err := enrichSandboxResultsAsInspectLog(rawResults, artifacts.ArtifactKindResultsFile, "sandbox/task", "google/gemini-2.5-flash", agentOutcome)
		if err != nil {
			t.Fatalf("enrichSandboxResultsAsInspectLog failed: %v", err)
		}
		parsedSamples, err := artifacts.ParseInspectSamples(enrichedBytes)
		if err != nil {
			t.Fatalf("ParseInspectSamples failed: %v", err)
		}
		if parsedSamples[0].Output != "second step text" {
			t.Errorf("expected last non-empty step text %q, got %q", "second step text", parsedSamples[0].Output)
		}
	})

	t.Run("multi-sample emits Inspect AI JSON v2 with stats.model_usage without duplicating transcript", func(t *testing.T) {
		rawResults := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true}, {"id": "s2", "passed": false}]}`)
		agentOutcome := agentPhaseOutcome{
			instruction: "do two things",
			duration:    5 * time.Second,
			result: &agent.Result{
				StopReason:   agent.StopReasonCompleted,
				InputTokens:  100,
				OutputTokens: 50,
				Steps:        []agent.Step{{Text: "done"}},
			},
		}

		enrichedBytes, err := enrichSandboxResultsAsInspectLog(rawResults, artifacts.ArtifactKindResultsFile, "sandbox/multi", "google/gemini-2.5-flash", agentOutcome)
		if err != nil {
			t.Fatalf("enrichSandboxResultsAsInspectLog failed: %v", err)
		}
		if kind := artifacts.ClassifyArtifact(enrichedBytes); kind != artifacts.ArtifactKindInspectLog {
			t.Fatalf("ClassifyArtifact = %q, want %q", kind, artifacts.ArtifactKindInspectLog)
		}
		tokens, err := artifacts.ExtractInspectTokens(enrichedBytes)
		if err != nil || tokens == nil || tokens.Input != 100 || tokens.Output != 50 || tokens.Total != 150 {
			t.Fatalf("ExtractInspectTokens = (%+v, %v), want 100/50/150", tokens, err)
		}
		parsedSamples, err := artifacts.ParseInspectSamples(enrichedBytes)
		if err != nil || len(parsedSamples) != 2 {
			t.Fatalf("ParseInspectSamples = (%d, %v), want 2 samples", len(parsedSamples), err)
		}
		for _, sample := range parsedSamples {
			if len(sample.Transcript) != 0 {
				t.Errorf("expected multi-sample %q to not duplicate single-Session transcript, got %+v", sample.ID, sample.Transcript)
			}
		}
	})

	t.Run("nil agent result returns original bytes", func(t *testing.T) {
		rawResults := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true}]}`)
		enrichedBytes, err := enrichSandboxResultsAsInspectLog(rawResults, artifacts.ArtifactKindResultsFile, "sandbox/task", "google/gemini-2.5-flash", agentPhaseOutcome{})
		if err != nil {
			t.Fatalf("enrichSandboxResultsAsInspectLog failed: %v", err)
		}
		if !bytes.Equal(enrichedBytes, rawResults) {
			t.Errorf("expected original bytes unchanged when agentResult is nil")
		}
	})

	t.Run("invalid JSON returns error", func(t *testing.T) {
		_, err := enrichSandboxResultsAsInspectLog([]byte(`{invalid`), artifacts.ArtifactKindResultsFile, "sandbox/task", "google/gemini-2.5-flash", agentPhaseOutcome{result: &agent.Result{}})
		if err == nil {
			t.Fatal("expected error for invalid JSON, got nil")
		}
	})
}

func TestFinalizeSandboxTaskResult_AgentSession_EmitsInspectAIJSON_AndRendersInUI(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	sessionStart := now.Add(-6500 * time.Millisecond)
	sessionFinish := now

	testCases := []struct {
		name            string
		verifierPayload []byte
		wantScorer      string
		wantExplanation string
	}{
		{
			name: "VerifierWritesLegacySchemaVersion1",
			verifierPayload: []byte(`{
				"schemaVersion": 1,
				"samples": [
					{
						"id": "fix-handler",
						"passed": true,
						"score": 1.0,
						"message": "all verifier assertions passed"
					}
				]
			}`),
			wantScorer:      "sandbox",
			wantExplanation: "all verifier assertions passed",
		},
		{
			name: "VerifierWritesInspectAIJSONv2",
			verifierPayload: []byte(`{
				"version": 2,
				"status": "success",
				"eval": {
					"task": "sandbox/agent-session",
					"scorers": [{"name": "verifier"}]
				},
				"samples": [
					{
						"id": "fix-handler",
						"epoch": 1,
						"target": "HTTP 200 on /healthz",
						"scores": {
							"verifier": {
								"value": "C",
								"explanation": "all verifier assertions passed"
							}
						}
					}
				]
			}`),
			wantScorer:      "verifier",
			wantExplanation: "all verifier assertions passed",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
			reconciler := &RunReconciler{
				ArtifactSink: sink,
				Now:          func() time.Time { return now },
			}
			fakeClient := &sandboxclient.FakeClient{
				ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
					if path == "/out/results.json" {
						return testCase.verifierPayload, nil
					}
					return nil, fmt.Errorf("unexpected path %s", path)
				},
			}

			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "run-agent-session", Namespace: "eval-runner"},
				Spec: v1alpha1.RunSpec{
					Model: "google/gemini-2.5-flash",
					Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "abc1234"},
				},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseCompleted,
					Evals: []v1alpha1.EvalStatus{
						{ID: "sandbox/agent-session", Phase: v1alpha1.EvalPhaseRunning},
					},
				},
			}

			agentResult := &agent.Result{
				StopReason:      agent.StopReasonCompleted,
				InputTokens:     1200,
				OutputTokens:    300,
				ReasoningTokens: 180,
				CacheReadTokens: 500,
				Steps: []agent.Step{
					{
						Text: "Checking the failing test.",
						ToolCalls: []agent.ToolCall{
							{ID: "call-1", Command: "go test ./pkg/handler"},
						},
						ToolResults: []agent.ToolResult{
							{ID: "call-1", Command: "go test ./pkg/handler", Output: "PASS ok pkg/handler 0.12s", ExitCode: 0},
						},
					},
					{
						Text: "Fixed the healthz handler and confirmed tests pass.",
					},
				},
			}
			agentTokensAndCost := reconciler.computeAgentTokensAndCost(run.Spec.Model, agentResult)
			agentOutcome := agentPhaseOutcome{
				instruction: "Fix the /healthz handler so it returns HTTP 200.",
				duration:    6500 * time.Millisecond,
				startedAt:   &sessionStart,
				finishedAt:  &sessionFinish,
				result:      agentResult,
			}

			executionResult := reconciler.finalizeSandboxTaskResult(
				t.Context(),
				run,
				"sandbox/agent-session",
				fakeClient,
				nil,
				now.Add(-10*time.Second),
				60,
				nil,
				agentOutcome,
				agentTokensAndCost,
			)
			applyExecutionResultDecisions(&run.Status, run.Spec, map[string]executionResultDecision{
				"sandbox/agent-session": {action: executionResultActionApply, result: executionResult},
			}, metav1.NewTime(now))

			task := run.Status.Evals[0]
			if task.Phase != v1alpha1.EvalPhaseCompleted {
				t.Fatalf("task.Phase = %q, want Completed (message=%q)", task.Phase, task.Message)
			}
			if task.Samples != 1 || task.Successes != 1 {
				t.Errorf("samples/successes = %d/%d, want 1/1", task.Samples, task.Successes)
			}
			if task.Tokens == nil || task.Tokens.Input != 1200 || task.Tokens.Output != 300 || task.Tokens.Total != 1500 ||
				task.Tokens.Reasoning != 180 || task.Tokens.CacheRead != 500 {
				t.Errorf("task.Tokens = %+v, want 1200/300/1500 reasoning=180 cacheRead=500", task.Tokens)
			}
			if task.Latency == nil || math.Abs(task.Latency.P50-6.5) > 1e-6 {
				t.Errorf("task.Latency = %+v, want P50=6.5", task.Latency)
			}

			storedBytes, err := sink.Load(t.Context(), task.LogPath)
			if err != nil {
				t.Fatalf("sink.Load(%q) failed: %v", task.LogPath, err)
			}
			if kind := artifacts.ClassifyArtifact(storedBytes); kind != artifacts.ArtifactKindInspectLog {
				t.Fatalf("persisted artifact kind = %q, want %q", kind, artifacts.ArtifactKindInspectLog)
			}

			// Verify persisted artifact parses cleanly via pkg/artifacts/inspect.go.
			aggregates, err := artifacts.ParseInspectLog(storedBytes)
			if err != nil {
				t.Fatalf("ParseInspectLog failed: %v", err)
			}
			if aggregates.Samples != 1 || aggregates.Successes != 1 {
				t.Errorf("ParseInspectLog aggregates = %+v, want 1/1", aggregates)
			}
			inspectTokens, err := artifacts.ExtractInspectTokens(storedBytes)
			if err != nil || inspectTokens == nil || inspectTokens.Input != 1200 || inspectTokens.Output != 300 ||
				inspectTokens.Total != 1500 || inspectTokens.Reasoning != 180 || inspectTokens.CacheRead != 500 {
				t.Errorf("ExtractInspectTokens = (%+v, %v), want 1200/300/1500 reasoning=180 cacheRead=500", inspectTokens, err)
			}
			inspectLatency, err := artifacts.ExtractInspectLatency(storedBytes)
			if err != nil || inspectLatency == nil || math.Abs(inspectLatency.P50-6.5) > 1e-6 {
				t.Errorf("ExtractInspectLatency = (%+v, %v), want P50=6.5", inspectLatency, err)
			}
			parsedSamples, err := artifacts.ParseInspectSamples(storedBytes)
			if err != nil || len(parsedSamples) != 1 {
				t.Fatalf("ParseInspectSamples = (%d, %v), want 1 sample", len(parsedSamples), err)
			}
			if parsedSamples[0].Explanation != testCase.wantExplanation {
				t.Errorf("parsed sample explanation = %q, want %q", parsedSamples[0].Explanation, testCase.wantExplanation)
			}

			summary, err := artifacts.ReadEvalSummary(t.Context(), sink, task.LogPath)
			if err != nil {
				t.Fatalf("ReadTaskSummary failed: %v", err)
			}
			if summary.Scorer != testCase.wantScorer {
				t.Errorf("summary.Scorer = %q, want %q", summary.Scorer, testCase.wantScorer)
			}
			if summary.Latency == nil || math.Abs(summary.Latency.P50-6.5) > 1e-6 {
				t.Errorf("summary.Latency = %+v, want P50=6.5", summary.Latency)
			}
			if len(summary.Samples) != 1 || summary.Samples[0].Tokens == nil || summary.Samples[0].Tokens.Input != 1200 || summary.Samples[0].Tokens.Output != 300 {
				t.Errorf("summary.Samples = %+v, want sample tokens 1200/300", summary.Samples)
			}

			// Verify persisted Inspect AI JSON renders cleanly in pkg/ui/ (samples list + transcript page).
			scheme := setupScheme(t)
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
			uiServer := ui.NewServer(ui.Config{
				Client:           kubeClient,
				DefaultNamespace: "eval-runner",
				ArtifactSink:     sink,
			})

			listRecorder := httptest.NewRecorder()
			uiServer.ServeHTTP(listRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-agent-session/evals/sandbox%2Fagent-session/samples", nil))
			if listRecorder.Code != http.StatusOK {
				t.Fatalf("UI samples list returned %d: %s", listRecorder.Code, listRecorder.Body.String())
			}
			listBody := listRecorder.Body.String()
			for _, want := range []string{"fix-handler", "6.5s", "1,500", "all verifier assertions passed"} {
				if !strings.Contains(listBody, want) {
					t.Errorf("UI samples list missing %q", want)
				}
			}

			transcriptRecorder := httptest.NewRecorder()
			uiServer.ServeHTTP(transcriptRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-agent-session/evals/sandbox%2Fagent-session/samples/fix-handler", nil))
			if transcriptRecorder.Code != http.StatusOK {
				t.Fatalf("UI sample transcript returned %d: %s", transcriptRecorder.Code, transcriptRecorder.Body.String())
			}
			transcriptBody := transcriptRecorder.Body.String()
			for _, want := range []string{
				"Fix the /healthz handler so it returns HTTP 200.",
				"bash(command=&#34;go test ./pkg/handler&#34;)",
				"PASS ok pkg/handler 0.12s",
				"Fixed the healthz handler and confirmed tests pass.",
				"all verifier assertions passed",
				"6.5s",
				"1,500",
			} {
				if !strings.Contains(transcriptBody, want) {
					t.Errorf("UI sample transcript missing %q", want)
				}
			}
		})
	}
}

func TestUI_BackwardsCompatibility_LegacySchemaVersion1Artifact(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	legacyResults := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{
				"id": "legacy-sample",
				"passed": true,
				"score": 1.0,
				"message": "legacy check passed",
				"input": "Fix legacy script",
				"output": "Updated legacy script.",
				"latencySeconds": 4.2,
				"inputTokens": 800,
				"outputTokens": 200,
				"transcript": [
					{"kind": "user", "content": "Fix legacy script"},
					{"kind": "tool_call", "content": "sh test.sh"},
					{"kind": "tool", "content": "ok"},
					{"kind": "assistant", "content": "Updated legacy script."}
				]
			}
		]
	}`)

	stored, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		RunName:      "run-legacy-v1",
		RunNamespace: "eval-runner",
		EvalID:       "sandbox/legacy",
		Commit:       "deadbee",
	}, "results.json", legacyResults)
	if err != nil {
		t.Fatalf("sink.Store failed: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-legacy-v1", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "deadbee"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:        "sandbox/legacy",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   1,
					Successes: 1,
					LogPath:   stored.Location,
					LogHash:   stored.Hash,
				},
			},
		},
	}

	scheme := setupScheme(t)
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	uiServer := ui.NewServer(ui.Config{
		Client:           kubeClient,
		DefaultNamespace: "eval-runner",
		ArtifactSink:     sink,
	})

	transcriptRecorder := httptest.NewRecorder()
	uiServer.ServeHTTP(transcriptRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-legacy-v1/evals/sandbox%2Flegacy/samples/legacy-sample", nil))
	if transcriptRecorder.Code != http.StatusOK {
		t.Fatalf("UI legacy transcript returned %d: %s", transcriptRecorder.Code, transcriptRecorder.Body.String())
	}
	body := transcriptRecorder.Body.String()
	for _, want := range []string{"Fix legacy script", "sh test.sh", "Updated legacy script.", "legacy check passed", "4.2s", "1,000"} {
		if !strings.Contains(body, want) {
			t.Errorf("UI legacy sample transcript missing %q", want)
		}
	}
}

func TestFinalizeSandboxTaskResult_InspectAIJSON_AllSamplesErrored(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	inspectJSON := []byte(`{
		"version": 2,
		"status": "error",
		"eval": {"task": "sandbox/all-err", "dataset": {"samples": 1}},
		"samples": [
			{"id": "s1", "error": "503 UNAVAILABLE: backend overloaded"}
		]
	}`)

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	reconciler := &RunReconciler{
		ArtifactSink: sink,
		Now:          func() time.Time { return now },
	}
	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return inspectJSON, nil
			}
			return nil, fmt.Errorf("unexpected path %s", path)
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-sandbox-all-err", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "aaa1111"},
		},
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(),
		run,
		"sandbox/all-err",
		fakeClient,
		nil,
		now.Add(-5*time.Second),
		60,
		nil,
		agentPhaseOutcome{},
		nil,
	)

	if result.phase != v1alpha1.EvalPhaseFailed || result.message != "no scored samples" {
		t.Fatalf("result = (%q, %q), want (Failed, 'no scored samples')", result.phase, result.message)
	}
	if result.errorSamples != 1 || result.errorSummary != "503 UNAVAILABLE: backend overloaded" {
		t.Errorf("errors = (%d, %q), want (1, '503 UNAVAILABLE: backend overloaded')", result.errorSamples, result.errorSummary)
	}
	if result.logPath == "" || result.logHash == "" {
		t.Errorf("expected persisted logPath/logHash on all-error Inspect log, got (%q, %q)", result.logPath, result.logHash)
	}
}

func TestFinalizeSandboxTaskResult_UnknownFormatFails(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	reconciler := &RunReconciler{
		ArtifactSink: sink,
		Now:          func() time.Time { return now },
	}
	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return []byte(`{"name": "custom-eval", "ok": true}`), nil
			}
			return nil, fmt.Errorf("unexpected path %s", path)
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-sandbox-unknown", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "bbb2222"},
		},
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(),
		run,
		"sandbox/unknown-task",
		fakeClient,
		nil,
		now.Add(-5*time.Second),
		60,
		nil,
		agentPhaseOutcome{},
		nil,
	)

	if result.phase != v1alpha1.EvalPhaseFailed {
		t.Fatalf("result.phase = %q, want Failed", result.phase)
	}
	if !strings.Contains(result.message, "failed to parse results file:") || !strings.Contains(result.message, "unrecognized results format") {
		t.Errorf("result.message = %q, want clear parse error", result.message)
	}
}
