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
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/google/go-cmp/cmp"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestFinalizeSandboxTaskResult_ATIFTrajectoryArtifact(t *testing.T) {
	startedAt := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	finishedAt := startedAt.Add(5 * time.Second)
	outcome := agentPhaseOutcome{
		sessionName: "run-atif-session", instruction: "Fix the failing unit test.",
		duration: 5 * time.Second, startedAt: &startedAt, finishedAt: &finishedAt,
		result: &agent.Result{
			StopReason: agent.StopReasonCompleted, InputTokens: 900, OutputTokens: 300, ReasoningTokens: 45, CacheReadTokens: 200,
			Steps: []agent.Step{
				{
					Text: "Running tests.", ToolCalls: []agent.ToolCall{{ID: "call-1", Command: "go test ./..."}},
					ToolResults:               []agent.ToolResult{{ID: "call-1", Command: "go test ./...", ExitCode: 1, Output: "FAIL: TestFoo", DurationMilliseconds: 120}},
					ModelDurationMilliseconds: 350, InputTokens: 500, OutputTokens: 150, ReasoningTokens: 25, CacheReadTokens: 100,
				},
				{Text: "Patched foo.go.", InputTokens: 400, OutputTokens: 150, ReasoningTokens: 20, CacheReadTokens: 100},
			},
		},
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-atif", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "def5678"}},
	}
	finalize := func(sink artifacts.Store) taskExecutionResult {
		reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return finishedAt }}
		return reconciler.finalizeSandboxTaskResult(
			t.Context(), run, "terminal-bench/fix-test", newHarborSandboxClient(map[string]string{"/logs/verifier/reward.txt": "1"}),
			nil, startedAt.Add(-time.Second), 60, nil, outcome, reconciler.computeAgentTokensAndCost(run.Spec.Model, outcome.result),
		)
	}

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	result := finalize(sink)
	if result.phase != v1alpha1.EvalPhaseCompleted || len(result.artifacts) != 1 || result.artifacts[0].Name != atifTrajectoryFilename || !strings.HasSuffix(result.artifacts[0].Path, atifTrajectoryFilename) {
		t.Fatalf("unexpected result: phase=%q message=%q artifacts=%+v", result.phase, result.message, result.artifacts)
	}
	storedATIF, err := sink.Load(t.Context(), result.artifacts[0].Path)
	if err != nil || int64(len(storedATIF)) != result.artifacts[0].SizeBytes {
		t.Fatalf("load trajectory.atif.jsonl: err=%v length=%d sizeBytes=%d", err, len(storedATIF), result.artifacts[0].SizeBytes)
	}
	parsed, err := artifacts.ParseATIFTrajectories(bytes.NewReader(storedATIF))
	if err != nil || len(parsed.Trajectories) != 1 {
		t.Fatalf("ParseATIFTrajectories: err=%v document=%+v", err, parsed)
	}
	trajectory := parsed.Trajectories[0]
	model := trajectory.Metadata.GetAgent().GetModel()
	if trajectory.SessionID != "run-atif-session" || trajectory.TrajectoryID != "run-atif-session" || model.GetProvider() != "google" || model.GetName() != "gemini-2.5-flash" || !trajectory.Metadata.GetStartTime().AsTime().Equal(startedAt) || !trajectory.Metadata.GetEndTime().AsTime().Equal(finishedAt) {
		t.Errorf("unexpected metadata: session=%q trajectory=%q model=%+v", trajectory.SessionID, trajectory.TrajectoryID, model)
	}
	if len(trajectory.Steps) != 3 || trajectory.Steps[0].GetSource() != "user" || trajectory.Steps[0].GetContent()[0].GetText() != "Fix the failing unit test." {
		t.Fatalf("unexpected steps: %+v", trajectory.Steps)
	}
	action := trajectory.Steps[1].GetActions()[0]
	shellCommand := action.GetCanonical().GetShellCommand()
	if shellCommand.GetCommand() != "go test ./..." || shellCommand.GetExitCode() != 1 || !action.GetErrored() || action.GetOutput()[0].GetText() != "FAIL: TestFoo" || action.GetArguments().GetFields()["command"].GetStringValue() != "go test ./..." {
		t.Errorf("unexpected shell action: %+v", action)
	}
	if trajectory.Steps[2].GetContent()[0].GetText() != "Patched foo.go." || trajectory.Steps[2].GetStopReason() != "completed" {
		t.Errorf("unexpected final step: %+v", trajectory.Steps[2])
	}
	if diff := cmp.Diff(&artifacts.EvalTokens{Input: 900, Output: 300, Total: 1200, Reasoning: 45, CacheRead: 200}, parsed.Tokens); diff != "" {
		t.Errorf("parsed.Tokens mismatch (-want +got): %s", diff)
	}
	if storedResults, err := sink.Load(t.Context(), result.logPath); err != nil {
		t.Fatalf("load results.json: %v", err)
	} else if samples, err := artifacts.ParseInspectSamples(storedResults); err != nil || len(samples) != 1 || len(samples[0].Transcript) < 3 {
		t.Errorf("unexpected enriched results.json: err=%v samples=%+v", err, samples)
	}
	if merged := mergeEvalArtifacts(result.artifacts, []v1alpha1.EvalArtifact{{Name: atifTrajectoryFilename, Path: "duplicate"}, {Name: "verifier.log", Path: "logs-verifier.log", SizeBytes: 12}}); len(merged) != 2 || merged[0].Name != atifTrajectoryFilename || merged[1].Name != "verifier.log" {
		t.Errorf("mergeEvalArtifacts = %+v", merged)
	}

	failingSink := &artifacts.StoreInterceptor{
		Store: sink,
		OnPut: func(ctx context.Context, key string, data []byte, opts artifacts.PutOptions) (string, error) {
			if strings.HasSuffix(key, atifTrajectoryFilename) {
				return "", errors.New("simulated ATIF upload failure")
			}
			return sink.Put(ctx, key, data, opts)
		},
	}
	if failedATIF := finalize(failingSink); failedATIF.phase != v1alpha1.EvalPhaseCompleted || failedATIF.logPath == "" || len(failedATIF.artifacts) != 0 {
		t.Fatalf("expected Completed eval despite ATIF upload error, got phase=%q logPath=%q artifacts=%+v", failedATIF.phase, failedATIF.logPath, failedATIF.artifacts)
	}
}
