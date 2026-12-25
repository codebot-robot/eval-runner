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
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	sampleATIFTrajectory = `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-1","trajectory":{"agent":{"name":"ext"},"status":"completed","final_metrics":{"total_input_tokens":1000000,"total_output_tokens":200000}}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":1,"source":"agent","content":[{"type":"text","text":"done"}]}}`
	fallbackATIFTrajectory = `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-fb","trajectory":{"agent":{"name":"fb"},"status":"completed","final_metrics":{"total_input_tokens":500000,"total_output_tokens":100000}}}`
)

func TestFinalizeSandboxTaskResult_ATIFIngestion(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-atif", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: "abc1234"}},
	}

	testCases := []struct {
		name           string
		files          map[string]string
		extraLogs      string
		agentResult    *agent.Result
		maxUploadBytes int64
		wantArtifacts  []string
		wantATIFBody   string
		wantTotal      int
		wantCostUSD    float64
	}{
		{
			name: "prefers /logs/agent over /out and deduplicates /out/logs",
			files: map[string]string{
				"/logs/verifier/reward.json": `{"reward": 1.0}`, "/logs/agent/trajectory.atif.jsonl": sampleATIFTrajectory,
				"/out/trajectory.atif.jsonl": fallbackATIFTrajectory, "/out/logs/trajectory.atif.jsonl": fallbackATIFTrajectory, "/out/logs/verifier.log": "ok\n",
			},
			extraLogs: "trajectory.atif.jsonl\nverifier.log\n", wantArtifacts: []string{sandboxATIFArtifactName, "verifier.log"},
			wantATIFBody: sampleATIFTrajectory, wantTotal: 1_200_000, wantCostUSD: 0.80,
		},
		{
			name:          "falls back to /out/trajectory.atif.jsonl",
			files:         map[string]string{"/logs/verifier/reward.json": `{"reward": 1.0}`, "/out/trajectory.atif.jsonl": fallbackATIFTrajectory},
			wantArtifacts: []string{sandboxATIFArtifactName}, wantATIFBody: fallbackATIFTrajectory, wantTotal: 600_000, wantCostUSD: 0.40,
		},
		{
			name:          "skips sandbox ATIF ingestion when controller agent outcome is present",
			files:         map[string]string{"/logs/verifier/reward.json": `{"reward": 1.0}`, "/logs/agent/trajectory.atif.jsonl": sampleATIFTrajectory},
			agentResult:   &agent.Result{StopReason: agent.StopReasonCompleted, InputTokens: 100, OutputTokens: 20},
			wantArtifacts: []string{sandboxATIFArtifactName}, wantTotal: 120,
		},
		{name: "missing ATIF file is a no-op", files: map[string]string{"/logs/verifier/reward.json": `{"reward": 1.0}`}},
		{name: "malformed ATIF file is non-fatal", files: map[string]string{"/logs/verifier/reward.json": `{"reward": 1.0}`, "/logs/agent/trajectory.atif.jsonl": `{"type":"meta","meta":{"schema_version":"ATIF-v1.0"}}`}},
		{name: "oversized ATIF file is non-fatal", files: map[string]string{"/logs/verifier/reward.json": `{"reward": 1.0}`, "/logs/agent/trajectory.atif.jsonl": sampleATIFTrajectory}, maxUploadBytes: 64},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
			reconciler := &RunReconciler{ArtifactSink: sink, Now: func() time.Time { return now }}
			reconciler.Config.ArtifactMaxUploadBytes = testCase.maxUploadBytes
			client := newHarborSandboxClient(testCase.files)
			if testCase.extraLogs != "" {
				client.ExecFn = func(int, context.Context, sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
					return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: testCase.extraLogs}, nil
				}
			}

			agentOutcome := agentPhaseOutcome{result: testCase.agentResult}
			tokensAndCost := reconciler.computeAgentTokensAndCost(run.Spec.Model, testCase.agentResult)
			result := reconciler.finalizeSandboxTaskResult(t.Context(), run, "harbor/demo-eval", client, nil, now.Add(-5*time.Second), 60, nil, agentOutcome, tokensAndCost)
			if testCase.extraLogs != "" {
				result.artifacts = mergeEvalArtifacts(result.artifacts, reconciler.captureTaskExtraArtifacts(t.Context(), run, "harbor/demo-eval", client))
			}
			if result.phase != v1alpha1.EvalPhaseCompleted || result.successes != 1 {
				t.Fatalf("result = (%q, successes=%d, message=%q), want Completed/1", result.phase, result.successes, result.message)
			}
			gotNames := make([]string, len(result.artifacts))
			for i, artifact := range result.artifacts {
				gotNames[i] = artifact.Name
			}
			if !slices.Equal(gotNames, testCase.wantArtifacts) {
				t.Fatalf("artifacts = %v, want %v", gotNames, testCase.wantArtifacts)
			}
			if testCase.wantATIFBody != "" {
				if stored, err := sink.Load(t.Context(), result.artifacts[0].Path); err != nil || string(stored) != testCase.wantATIFBody || strings.HasSuffix(result.artifacts[0].Path, "logs-"+sandboxATIFArtifactName) {
					t.Fatalf("stored ATIF (%q): body=%q err=%v", result.artifacts[0].Path, string(stored), err)
				}
			} else if testCase.agentResult != nil {
				if stored, err := sink.Load(t.Context(), result.artifacts[0].Path); err != nil || string(stored) == sampleATIFTrajectory {
					t.Fatalf("expected controller-emitted ATIF rather than sandbox file: err=%v body=%q", err, string(stored))
				}
			}
			if testCase.wantTotal == 0 {
				if result.tokens != nil || result.costUSD != nil {
					t.Errorf("expected nil tokens/cost, got (%+v, %v)", result.tokens, result.costUSD)
				}
				return
			}
			if result.tokens == nil || result.tokens.Total != testCase.wantTotal {
				t.Errorf("tokens = %+v, want total=%d", result.tokens, testCase.wantTotal)
			}
			if testCase.wantCostUSD > 0 {
				if result.costUSD == nil || math.Abs(*result.costUSD-testCase.wantCostUSD) > 1e-9 || result.costSource != v1alpha1.CostSourceDefault {
					t.Errorf("cost = (%v, %q), want (%v, %q)", result.costUSD, result.costSource, testCase.wantCostUSD, v1alpha1.CostSourceDefault)
				}
				if summary, err := artifacts.ReadEvalSummary(t.Context(), sink, result.logPath); err != nil || summary.Tokens == nil || summary.Tokens.Total != testCase.wantTotal {
					t.Errorf("summary = (%+v, %v), want total=%d", summary, err, testCase.wantTotal)
				}
			}
		})
	}
}
