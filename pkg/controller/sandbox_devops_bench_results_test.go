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
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestFinalizeSandboxTaskResult_DevOpsBenchJSON(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	devOpsBenchJSON := []byte(`[
		{
			"folder": "crashloop-oom",
			"input": "Fix the crashing pod in namespace demo.",
			"agent_output": "Increased memory limit to 256Mi and confirmed pod Running.",
			"latency": 12.5,
			"status": "success",
			"scores": {
				"VerificationCorrectness": {"score": 1.0, "reason": "All checks passed"},
				"VerificationCoverage": {"score": 1.0}
			},
			"tokens": {
				"input": 2000,
				"output": 400,
				"cached": 500,
				"reasoning": 100
			}
		},
		{
			"folder": "dns-timeout",
			"input": "Diagnose CoreDNS lookup failures.",
			"status": "failed",
			"error": "HTTP 429 RESOURCE_EXHAUSTED: rate limit exceeded",
			"latency": 4.5,
			"scores": {},
			"tokens": {
				"input": 500,
				"output": 100
			}
		}
	]`)

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	reconciler := &RunReconciler{
		ArtifactSink: sink,
		Now:          func() time.Time { return now },
	}
	fakeClient := &sandboxclient.FakeClient{
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return devOpsBenchJSON, nil
			}
			return nil, fmt.Errorf("unexpected path %s", path)
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "devops-bench-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Model: "google/gemini-2.5-flash",
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/kube-agents",
				Commit: "0123456789abcdef0123456789abcdef01234567",
			},
		},
	}

	result := reconciler.finalizeSandboxTaskResult(
		t.Context(),
		run,
		"kube-agents/kind-suite",
		fakeClient,
		nil,
		now.Add(-20*time.Second),
		120,
		nil,
		agentPhaseOutcome{},
		nil,
	)

	if result.phase != v1alpha1.EvalPhaseCompleted {
		t.Fatalf("phase = %q (message=%q), want %q", result.phase, result.message, v1alpha1.EvalPhaseCompleted)
	}
	if result.samples != 2 || result.successes != 1 {
		t.Errorf("samples/successes = (%d, %d), want (2, 1)", result.samples, result.successes)
	}
	if result.errorSamples != 1 || !strings.Contains(result.errorSummary, "HTTP 429 RESOURCE_EXHAUSTED") {
		t.Errorf("errors = (%d, %q), want (1, containing HTTP 429 RESOURCE_EXHAUSTED)", result.errorSamples, result.errorSummary)
	}
	if result.tokens == nil || result.tokens.Input != 2500 || result.tokens.Output != 500 || result.tokens.Total != 3000 || result.tokens.CacheRead != 500 || result.tokens.Reasoning != 100 {
		t.Errorf("tokens = %+v, want input=2500 output=500 total=3000 cacheRead=500 reasoning=100", result.tokens)
	}
	if result.costUSD == nil || *result.costUSD <= 0 {
		t.Errorf("costUSD = %v, want positive computed cost from model_usage", result.costUSD)
	}
	if result.latency == nil || math.Abs(result.latency.P50-8.5) > 1e-9 {
		t.Errorf("latency = %+v, want P50=8.5", result.latency)
	}

	storedBytes, err := sink.Load(t.Context(), result.logPath)
	if err != nil {
		t.Fatalf("sink.Load(%q) error = %v", result.logPath, err)
	}
	if kind := artifacts.ClassifyArtifact(storedBytes); kind != artifacts.ArtifactKindInspectLog {
		t.Fatalf("stored artifact kind = %q, want %q", kind, artifacts.ArtifactKindInspectLog)
	}

	summary, err := artifacts.ReadEvalSummary(t.Context(), sink, result.logPath)
	if err != nil {
		t.Fatalf("ReadEvalSummary(%q) error = %v", result.logPath, err)
	}
	if summary.Scorer != artifacts.DefaultDevOpsBenchScorer {
		t.Errorf("summary.Scorer = %q, want %q", summary.Scorer, artifacts.DefaultDevOpsBenchScorer)
	}
	if len(summary.Samples) != 2 || summary.Samples[0].Status != "pass" || summary.Samples[1].Status != "error" {
		t.Errorf("summary.Samples = %+v, want [pass, error]", summary.Samples)
	}
}
