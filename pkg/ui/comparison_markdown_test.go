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

package ui

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestRenderComparisonMarkdown(t *testing.T) {
	view := ComparisonDetailView{
		Repo: RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}, Name: "pr-c6633c7-10463", Namespace: "eval-runner",
		Verdict: v1alpha1.ComparisonVerdictRegressed, PImprovement: "0.04",
		BaseRun: "base-a81d0c4", BaseCommitShort: "a81d0c4", CandRun: "pr-c6633c7", CandCommitShort: "c6633c7",
		DiscoveredNewEvalsCount: 5, UnrunNewEvals: []string{"new/unrun-a", "new/unrun-b"},
		Evals: []ComparisonEvalRow{
			{ID: "suite/unchanged", BaseRate: "1.00", CandRate: "1.00", Delta: "-0.00", Pairs: 10, Label: "unchanged"},
			{ID: "suite/drop-n0", BaseRate: "1.00", CandRate: "0.00", Delta: "-1.00", Pairs: 0, Label: "inconclusive"},
			{ID: "suite/drop-n1", BaseRate: "1.00", CandRate: "0.00", Delta: "-1.00", Pairs: 1, Label: "inconclusive"},
			{ID: "suite/regressed", BaseRate: "0.90", CandRate: "0.30", Delta: "-0.60", CILabel: "[-0.90, -0.30]", Pairs: 10, Label: "regressed", CandSamplesLink: "/cand/regressed", BaseSamplesLink: "/base/regressed"},
			{ID: "new/fail", CandRate: "0.00", SamplesRun: 1, Label: "new (failed)", CandidateOnly: true},
			{ID: "new/partial", CandRate: "0.50", SamplesRun: 2, Label: "new", CandidateOnly: true},
			{ID: "new/pass", CandRate: "1.00", SamplesRun: 1, Label: "new", CandidateOnly: true, CandSamplesLink: "/cand/new-pass"},
		},
	}
	comparison := &v1alpha1.Comparison{
		Spec:   v1alpha1.ComparisonSpec{PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/kube-agents", Number: 10463}},
		Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted, SuiteEstimate: &v1alpha1.SuiteEstimateStatus{IsSubset: true, EvaluatedEvals: 4, TotalEvals: 40, Score: 0.72, ScoreCI: v1alpha1.ConfidenceInterval{Lower: 0.60, Upper: 0.84}, Delta: floatPtr(-0.05)}},
	}
	candidateRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-c6633c7"}, Status: v1alpha1.RunStatus{Evals: []v1alpha1.EvalStatus{
		{ID: "suite/regressed", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, ErrorSamples: 2, ErrorSummary: "429 <rate|limit>"},
		{ID: "suite/drop-n0", Phase: v1alpha1.EvalPhaseFailed, Samples: 1, ErrorSamples: 1, ErrorSummary: "timeout"},
		{ID: "new/fail", Phase: v1alpha1.EvalPhaseFailed, Samples: 1, ErrorSamples: 1, ErrorSummary: "crash"},
	}}}

	markdown := RenderComparisonMarkdown(view, ComparisonMarkdownOptions{Comparison: comparison, CandidateRun: candidateRun, HTMLURL: "/comp", JSONURL: "/comp.json"})
	for _, expected := range []string{
		"# pr-c6633c7-10463 (PR #10463 · gke-labs/kube-agents)", "**Verdict:** REGRESSED (phase: Completed, P(improvement): 0.04)",
		"[HTML](/comp) · [JSON](/comp.json)", "**Low sample count:** 2 of 4 paired evals have fewer than 8 paired samples (min n=0)",
		"**Subset execution:** 4 / 40 evals paired. Estimated full-suite score: **72.0%**", "**Candidate-only new evals:** 3 of 5 new evals executed (2 unrun)",
		`2 err: 429 &lt;rate\|limit&gt;`, "[cand](/cand/regressed) · [base](/base/regressed)",
		"**Passing new evals (1):** [new/pass](/cand/new-pass) (1.00, n=1)", "**Unrun new evals (2):** new/unrun-a, new/unrun-b", "**Unchanged (1):** suite/unchanged",
	} {
		if !strings.Contains(markdown, expected) {
			t.Errorf("markdown missing %q", expected)
		}
	}
	previousIndex := -1
	for _, token := range []string{"suite/regressed", "suite/drop-n0", "suite/drop-n1", "new/fail", "new/partial", "new/pass", "new/unrun-a", "## Other Paired Evals", "suite/unchanged"} {
		if index := strings.Index(markdown, token); index <= previousIndex {
			t.Errorf("expected %q (pos %d) after previous token (pos %d)", token, index, previousIndex)
		} else {
			previousIndex = index
		}
	}

	rows := make([]ComparisonEvalRow, 500)
	for index := range rows {
		rows[index] = ComparisonEvalRow{ID: fmt.Sprintf("suite/unchanged-%03d", index), BaseRate: "1.00", CandRate: "1.00", Delta: "+0.00", Pairs: 16, Label: "unchanged"}
	}
	largeMarkdown := RenderComparisonMarkdown(ComparisonDetailView{Name: "large-suite", Verdict: v1alpha1.ComparisonVerdictUnchanged, PImprovement: "0.50", Evals: rows}, ComparisonMarkdownOptions{})
	if len(largeMarkdown) > 4096 || !strings.Contains(largeMarkdown, "**Unchanged (500):**") || !strings.Contains(largeMarkdown, "and 485 more") {
		t.Errorf("unexpected large-suite markdown (len=%d)", len(largeMarkdown))
	}
	if truncated := truncateUTF8Markdown(strings.Repeat("→", 40), 50); !utf8.ValidString(truncated) {
		t.Errorf("truncateUTF8Markdown split a multi-byte UTF-8 rune: %q", truncated)
	}
}

func TestComparisonFallbackBaselineDisplay(t *testing.T) {
	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-c6633c7-10802", Namespace: "eval-runner"},
		Spec:       v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-exact-failed"}, Candidate: v1alpha1.ComparisonRunRef{Run: "pr-c6633c7"}},
		Status: v1alpha1.ComparisonStatus{
			Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: v1alpha1.ComparisonVerdictImproved, PImprovement: floatPtr(0.96),
			FallbackBaseline: &v1alpha1.ComparisonFallbackBaselineStatus{Run: "base-main-a81d0c4", Commit: "a81d0c4123456789", ConfiguredRun: "base-exact-failed"},
			Evals:            []v1alpha1.ComparisonEvalStatus{{ID: "k8s/fix-pod", BaseRate: floatPtr(0.5), CandidateRate: floatPtr(1.0), Delta: floatPtr(0.5), Pairs: 10, Label: v1alpha1.ComparisonEvalLabelImproved}},
		},
	}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-main-a81d0c4"}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "a81d0c4123456789"}}}
	candidateRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-c6633c7"}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "c6633c7abcdef"}}}

	view := NewComparisonDetailView(comp, baseRun, candidateRun, RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}, "")
	if view.BaseRun != "base-main-a81d0c4" || view.FallbackBaselineLabel != "nearest baseline a81d0c4" || view.BaselineLabel != "nearest baseline" || !strings.Contains(view.Headline, "c6633c7 vs nearest baseline a81d0c4") {
		t.Fatalf("unexpected fallback view: baseRun=%q label=%q col=%q headline=%q", view.BaseRun, view.FallbackBaselineLabel, view.BaselineLabel, view.Headline)
	}
	var htmlBuf bytes.Buffer
	if err := tmplComparisonDetail.Execute(&htmlBuf, view); err != nil {
		t.Fatalf("render template: %v", err)
	}
	for _, want := range []string{"nearest baseline a81d0c4", "Nearest baseline:", "base-main-a81d0c4"} {
		if !strings.Contains(htmlBuf.String(), want) {
			t.Errorf("HTML missing %q", want)
		}
	}
	md := RenderComparisonMarkdown(view, ComparisonMarkdownOptions{Comparison: comp, BaselineRun: baseRun, CandidateRun: candidateRun})
	for _, want := range []string{"- **Nearest baseline:** [base-main-a81d0c4]", "**Fallback baseline:**", "nearest baseline a81d0c4"} {
		if !strings.Contains(md, want) {
			t.Errorf("markdown missing %q", want)
		}
	}
}
