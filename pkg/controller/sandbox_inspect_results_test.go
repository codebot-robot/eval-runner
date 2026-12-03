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
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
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

	sink := artifacts.NewInMemorySink()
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
			Tasks: []v1alpha1.TaskStatus{
				{ID: "sandbox/inspect-task", Phase: v1alpha1.TaskPhaseRunning},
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

	task := run.Status.Tasks[0]
	if task.Phase != v1alpha1.TaskPhaseCompleted {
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

	summary, err := artifacts.ReadTaskSummary(t.Context(), sink, task.LogPath)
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
	uiServer.ServeHTTP(listRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-sandbox-inspect/tasks/sandbox%2Finspect-task/samples", nil))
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
	uiServer.ServeHTTP(transcriptRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/run-sandbox-inspect/tasks/sandbox%2Finspect-task/samples/s1", nil))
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

func TestFinalizeSandboxTaskResult_InspectAIJSON_PrefersAgentTokensAndSkipsEnrichment(t *testing.T) {
	now := time.Date(2026, 12, 3, 12, 0, 0, 0, time.UTC)
	inspectJSON := []byte(`{
		"version": 2,
		"status": "success",
		"eval": {"task": "sandbox/agent-inspect", "scorers": [{"name": "accuracy"}]},
		"samples": [
			{
				"id": "s1",
				"scores": {"accuracy": {"value": 1.0}},
				"model_usage": {"google/gemini-2.5-flash": {"input_tokens": 9999, "output_tokens": 8888}},
				"total_time": 1.5
			}
		]
	}`)

	sink := artifacts.NewInMemorySink()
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
			Tasks: []v1alpha1.TaskStatus{
				{ID: "sandbox/agent-inspect", Phase: v1alpha1.TaskPhaseRunning},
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

	if result.phase != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("result.phase = %q, want Completed (message=%q)", result.phase, result.message)
	}
	if result.tokens == nil || result.tokens.Input != 400 || result.tokens.Output != 100 || result.tokens.Total != 500 {
		t.Errorf("result.tokens = %+v, want controller-recorded agent tokens 400/100/500", result.tokens)
	}

	storedBytes, err := sink.Load(t.Context(), result.logPath)
	if err != nil {
		t.Fatalf("sink.Load failed: %v", err)
	}
	if !bytes.Equal(storedBytes, inspectJSON) {
		t.Errorf("expected Inspect AI JSON to be stored verbatim without schemaVersion: 1 agent enrichment, got: %s", string(storedBytes))
	}

	summary, err := artifacts.ReadTaskSummary(t.Context(), sink, result.logPath)
	if err != nil {
		t.Fatalf("ReadTaskSummary failed: %v", err)
	}
	if summary.Tokens == nil || summary.Tokens.Total != 500 {
		t.Errorf("summary.Tokens = %+v, want controller-recorded total=500", summary.Tokens)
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

	sink := artifacts.NewInMemorySink()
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

	if result.phase != v1alpha1.TaskPhaseFailed || result.message != "no scored samples" {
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
	sink := artifacts.NewInMemorySink()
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

	if result.phase != v1alpha1.TaskPhaseFailed {
		t.Fatalf("result.phase = %q, want Failed", result.phase)
	}
	if !strings.Contains(result.message, "failed to parse results file:") || !strings.Contains(result.message, "unrecognized results format") {
		t.Errorf("result.message = %q, want clear parse error", result.message)
	}
}
