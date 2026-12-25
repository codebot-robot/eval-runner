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
	"math"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestComparisonEvidenceSummary_PRSuiteAndHTMLPlacement(t *testing.T) {
	rate := func(value float64) *float64 { return &value }
	evalRow := func(id string, p50 float64, tokens int, cost float64) v1alpha1.EvalStatus {
		return v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, SuccessRate: rate(1.0), Latency: &v1alpha1.EvalLatency{P50: p50, P95: p50 + 5}, Tokens: &v1alpha1.EvalTokens{Total: tokens}, CostUSD: rate(cost)}
	}
	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-aaaa111", Namespace: "eval-runner"},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: []string{"suite/matched", "suite/unchanged", "suite/inconclusive"}},
			Evals:     []v1alpha1.EvalStatus{evalRow("suite/matched", 20, 1000, 0.01), evalRow("suite/unchanged", 20, 1000, 0.01), evalRow("suite/inconclusive", 20, 1000, 0.01)},
		},
	}
	candRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42-bbbb222", Namespace: "eval-runner"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				evalRow("suite/matched", 18, 950, 0.009),
				evalRow("suite/unchanged", 18, 950, 0.009),
				evalRow("suite/inconclusive", 18, 950, 0.009),
				{ID: "memory/recall", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(1.0), Latency: &v1alpha1.EvalLatency{P50: 19.5, P95: 22.0}, CostUSD: rate(0.015), LogPath: "gs://b/recall/inspect.json"},
			},
		},
	}
	comparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner"},
		Status: v1alpha1.ComparisonStatus{
			Phase:   v1alpha1.ComparisonPhaseCompleted,
			Verdict: v1alpha1.ComparisonVerdictInconclusive,
			Evals: []v1alpha1.ComparisonEvalStatus{
				{ID: "suite/matched", Affinity: v1alpha1.ComparisonEvalAffinityMatched, BaseRate: rate(1.0), CandidateRate: rate(1.0), Delta: rate(0), Pairs: 1, Label: v1alpha1.ComparisonEvalLabelInconclusive},
				{ID: "suite/unchanged", Affinity: v1alpha1.ComparisonEvalAffinityUnmatched, BaseRate: rate(1.0), CandidateRate: rate(1.0), Delta: rate(0), Pairs: 1, Label: v1alpha1.ComparisonEvalLabelUnchanged},
				{ID: "suite/inconclusive", Affinity: v1alpha1.ComparisonEvalAffinityUnmatched, BaseRate: rate(1.0), CandidateRate: rate(1.0), Delta: rate(0), Pairs: 1, Label: v1alpha1.ComparisonEvalLabelInconclusive},
			},
		},
	}

	view := NewComparisonDetailView(comparison, baseRun, candRun, RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}, "")
	summary := view.EvidenceSummary
	if summary == nil || summary.Headline != "New evals passed · no regressions detected" ||
		summary.NewEvalsCount != 1 || summary.NewEvalsPassed != 1 || summary.MatchedEvalsCount != 1 ||
		len(summary.TargetedEvals) != 2 || summary.Deltas.Latency.Text != "−10.0%" ||
		summary.RegressionSweep.Summary != "0 regressions detected across 3 unchanged/inconclusive evals" {
		t.Fatalf("unexpected evidence summary: %+v", summary)
	}

	var buf bytes.Buffer
	if err := tmplComparisonDetail.Execute(&buf, view); err != nil {
		t.Fatalf("execute comparison detail template: %v", err)
	}
	body := buf.String()
	cardIdx, verdictIdx := strings.Index(body, `class="evidence-card"`), strings.Index(body, `class="verdict"`)
	if cardIdx == -1 || verdictIdx == -1 || cardIdx >= verdictIdx {
		t.Fatalf("expected evidence card before verdict: card=%d verdict=%d", cardIdx, verdictIdx)
	}
	card := body[cardIdx:verdictIdx]
	for _, want := range []string{"PR Evidence Summary", "memory/recall", "suite/matched", "19.50s / 22.00s", "$0.0150", "−10.0%", "−5.0%", "/github.com/gke-labs/kube-agents/runs/pr-42-bbbb222/evals/memory%2Frecall/samples"} {
		if !strings.Contains(card, want) {
			t.Errorf("evidence card missing %q", want)
		}
	}
	if strings.Contains(card, "suite/unchanged") || !strings.Contains(body[verdictIdx:], "INCONCLUSIVE") {
		t.Errorf("expected unmatched unchanged eval omitted from card and INCONCLUSIVE verdict intact underneath")
	}
}

func TestComparisonEvidenceSummary_EdgeCasesAndReconciliation(t *testing.T) {
	rate := func(value float64) *float64 { return &value }

	regressedComp, regressedBase, regressedCand := regressedComparisonFixture()
	regressedView := NewComparisonDetailView(regressedComp, regressedBase, regressedCand, RepoRef{}, "")
	if regressedView.EvidenceSummary == nil || regressedView.EvidenceSummary.Headline != "2 regressions detected" ||
		regressedView.EvidenceSummary.RegressionSweep.Summary != "2 regressions detected across 4 paired evals" ||
		len(regressedView.EvidenceSummary.TargetedEvals) != 3 || regressedView.EvidenceSummary.TargetedEvals[0].ID != "docs/readme_comprehension" {
		t.Errorf("unexpected regressed summary: %+v", regressedView.EvidenceSummary)
	}

	makeNewView := func(verdict v1alpha1.ComparisonVerdict, pairedLabel v1alpha1.ComparisonEvalLabel, newEval v1alpha1.EvalStatus) ComparisonDetailView {
		comparison := &v1alpha1.Comparison{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-edge", Namespace: "eval-runner"},
			Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: verdict, Evals: []v1alpha1.ComparisonEvalStatus{{ID: "base/a", BaseRate: rate(0.6), CandidateRate: rate(0.9), Delta: rate(0.3), Pairs: 10, Label: pairedLabel}}},
		}
		baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base", Namespace: "eval-runner"}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: []string{"base/a"}}}}
		candRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "cand", Namespace: "eval-runner"}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: []v1alpha1.EvalStatus{{ID: "base/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: rate(0.9)}, newEval}}}
		return NewComparisonDetailView(comparison, baseRun, candRun, RepoRef{}, "")
	}

	partialView := makeNewView(v1alpha1.ComparisonVerdictUnchanged, v1alpha1.ComparisonEvalLabelUnchanged, v1alpha1.EvalStatus{ID: "new/partial", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(0.33)})
	if partialView.EvidenceSummary.Headline != "New eval failures" || partialView.EvidenceSummary.HeadlineChip != "bad" {
		t.Errorf("partial-pass new eval = (%q, %q), want (New eval failures, bad)", partialView.EvidenceSummary.Headline, partialView.EvidenceSummary.HeadlineChip)
	}
	improvedWithFail := makeNewView(v1alpha1.ComparisonVerdictImproved, v1alpha1.ComparisonEvalLabelImproved, v1alpha1.EvalStatus{ID: "new/failed", Phase: v1alpha1.EvalPhaseFailed})
	if improvedWithFail.EvidenceSummary.Headline != "New eval failures" || improvedWithFail.EvidenceSummary.HeadlineChip != "bad" {
		t.Errorf("improved with failed new eval = (%q, %q), want (New eval failures, bad)", improvedWithFail.EvidenceSummary.Headline, improvedWithFail.EvidenceSummary.HeadlineChip)
	}
	runningNew := makeNewView(v1alpha1.ComparisonVerdictUnchanged, v1alpha1.ComparisonEvalLabelUnchanged, v1alpha1.EvalStatus{ID: "new/running", Phase: v1alpha1.EvalPhaseRunning})
	if runningNew.EvidenceSummary.Headline != "In progress" || runningNew.EvidenceSummary.HeadlineChip != "pending" || runningNew.EvidenceSummary.RegressionSweep.Status != "running" {
		t.Errorf("running new eval = %+v, want In progress / pending / running", runningNew.EvidenceSummary)
	}

	passedNew := makeNewView(v1alpha1.ComparisonVerdictInconclusive, v1alpha1.ComparisonEvalLabelInconclusive, v1alpha1.EvalStatus{ID: "new/passed", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, SuccessRate: rate(1.0)})
	applyComparisonManifestNewEvals(
		&v1alpha1.Comparison{ObjectMeta: metav1.ObjectMeta{Name: "pr-edge"}},
		&v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "base/a"}}},
		&v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "base/a"}, {ID: "new/passed"}, {ID: "new/unrun"}}},
		&passedNew,
	)
	if passedNew.EvidenceSummary.UnrunNewEvalsCount != 1 || passedNew.EvidenceSummary.Headline != "No regressions detected" {
		t.Errorf("after reconciliation = %+v, want unrunNewEvalsCount=1 and neutral headline", passedNew.EvidenceSummary)
	}
}

func TestComputeRunDeltas_Latency(t *testing.T) {
	runWithP50 := func(values ...float64) *v1alpha1.Run {
		run := &v1alpha1.Run{}
		for index, value := range values {
			run.Status.Evals = append(run.Status.Evals, v1alpha1.EvalStatus{ID: string(rune('a' + index)), Latency: &v1alpha1.EvalLatency{P50: value}})
		}
		return run
	}
	base := runWithP50(10.0, 30.0)
	assertDelta(t, "faster latency", ComputeRunDeltas(nil, base, runWithP50(8.0, 24.0)).Latency, "−20.0%", deltaClassGood)
	assertDelta(t, "slower latency", ComputeRunDeltas(nil, base, runWithP50(12.0, 36.0)).Latency, "+20.0%", deltaClassBad)
	assertDelta(t, "missing latency", ComputeRunDeltas(nil, base, &v1alpha1.Run{}).Latency, "—", deltaClassMissing)
	assertDelta(t, "NaN and Inf latency ignored", ComputeRunDeltas(nil, runWithP50(math.NaN(), math.Inf(1)), runWithP50(10.0, math.Inf(-1))).Latency, "—", deltaClassMissing)
}

func TestComparisonEvidenceSummary_RedToGreen(t *testing.T) {
	rate := func(value float64) *float64 { return &value }
	repo := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}
	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-aaaa111", Namespace: "eval-runner"},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: []v1alpha1.EvalStatus{
			{ID: "session/remembers-fact", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(0.0), ExpectedFail: true},
			{ID: "session/still-xfail", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(0.0), ExpectedFail: true},
			{ID: "session/partial", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 1, SuccessRate: rate(0.0), ExpectedFail: true},
			{ID: "session/failed-cand", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(0.0), ExpectedFail: true},
			{ID: "session/errored-cand", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(0.0), ExpectedFail: true},
			{ID: "core/healthy", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 5, Successes: 5, SuccessRate: rate(1.0)},
		}},
	}
	candRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-10771-bbbb222", Namespace: "eval-runner"},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: []v1alpha1.EvalStatus{
			{ID: "session/remembers-fact", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, Successes: 3, SuccessRate: rate(1.0)},
			{ID: "session/still-xfail", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, SuccessRate: rate(0.0), ExpectedFail: true},
			{ID: "session/partial", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 1, SuccessRate: rate(0.5)},
			{ID: "session/failed-cand", EvalSet: "session", Phase: v1alpha1.EvalPhaseFailed, Samples: 3, Successes: 3, SuccessRate: rate(1.0)},
			{ID: "session/errored-cand", EvalSet: "session", Phase: v1alpha1.EvalPhaseCompleted, Samples: 3, Successes: 3, ErrorSamples: 1, SuccessRate: rate(1.0)},
			{ID: "core/healthy", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 5, Successes: 5, SuccessRate: rate(1.0)},
		}},
	}
	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-10771", Namespace: "eval-runner"},
		Spec:       v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: baseRun.Name}, Candidate: v1alpha1.ComparisonRunRef{Run: candRun.Name}},
		Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: v1alpha1.ComparisonVerdictInconclusive, Evals: []v1alpha1.ComparisonEvalStatus{
			{ID: "session/remembers-fact", Label: v1alpha1.ComparisonEvalLabelInconclusive, BaseRate: rate(0.0), CandidateRate: rate(1.0), Delta: rate(1.0), Pairs: 3, SamplesRun: 3},
			{ID: "session/still-xfail", Label: v1alpha1.ComparisonEvalLabelUnchanged, BaseRate: rate(0.0), CandidateRate: rate(0.0), Delta: rate(0.0), Pairs: 3, SamplesRun: 3},
			{ID: "session/partial", Label: v1alpha1.ComparisonEvalLabelInconclusive, BaseRate: rate(0.0), CandidateRate: rate(0.5), Delta: rate(0.5), Pairs: 2, SamplesRun: 2},
			{ID: "session/failed-cand", Label: v1alpha1.ComparisonEvalLabelInconclusive, BaseRate: rate(0.0), CandidateRate: rate(1.0), Delta: rate(1.0), Pairs: 3, SamplesRun: 3},
			{ID: "session/errored-cand", Label: v1alpha1.ComparisonEvalLabelInconclusive, BaseRate: rate(0.0), CandidateRate: rate(1.0), Delta: rate(1.0), Pairs: 3, SamplesRun: 3},
			{ID: "core/healthy", Label: v1alpha1.ComparisonEvalLabelUnchanged, BaseRate: rate(1.0), CandidateRate: rate(1.0), Delta: rate(0.0), Pairs: 5, SamplesRun: 5},
		}},
	}

	view := NewComparisonDetailView(comp, baseRun, candRun, repo, "")
	for _, row := range view.Evals {
		if want := row.ID == "session/remembers-fact"; row.RedToGreen != want {
			t.Errorf("row %s RedToGreen = %v, want %v", row.ID, row.RedToGreen, want)
		}
	}
	if isRedToGreenEval(true, false, rate(0.0), rate(1.0), v1alpha1.EvalPhaseRunning, 0) {
		t.Errorf("expected running candidate eval not to qualify as Red -> Green")
	}
	summary := view.EvidenceSummary
	if summary == nil || summary.RedToGreenCount != 1 || summary.HeadlineChip != "good" || summary.Headline != "1 Red → Green win · no regressions detected" ||
		len(summary.TargetedEvals) != 1 || summary.TargetedEvals[0].ID != "session/remembers-fact" || summary.TargetedEvals[0].BaseRatePercent != "0%" || summary.TargetedEvals[0].CandidateRatePercent != "100%" {
		t.Fatalf("unexpected evidence summary: %+v", summary)
	}

	var rendered bytes.Buffer
	if err := tmplComparisonDetail.Execute(&rendered, view); err != nil {
		t.Fatalf("execute comparison detail template: %v", err)
	}
	for _, want := range []string{"1 Red → Green win · no regressions detected", "Red → Green", ">0%</a> → <a", ">100%</a>"} {
		if !strings.Contains(rendered.String(), want) {
			t.Errorf("comparison HTML missing %q", want)
		}
	}
	md := RenderComparisonMarkdown(view, ComparisonMarkdownOptions{Comparison: comp, CandidateRun: candRun})
	for _, want := range []string{"## PR Evidence Summary — 1 Red → Green win · no regressions detected", "| session/remembers-fact | Red → Green | [0%](", " → [100%](", "0% → 100%"} {
		if !strings.Contains(md, want) {
			t.Errorf("comparison markdown missing %q", want)
		}
	}

	compWithRegression := comp.DeepCopy()
	compWithRegression.Status.Verdict = v1alpha1.ComparisonVerdictRegressed
	compWithRegression.Status.Evals[5] = v1alpha1.ComparisonEvalStatus{ID: "core/healthy", Label: v1alpha1.ComparisonEvalLabelRegressed, BaseRate: rate(1.0), CandidateRate: rate(0.2), Delta: rate(-0.8), Pairs: 5, SamplesRun: 5}
	regressedView := NewComparisonDetailView(compWithRegression, baseRun, candRun, repo, "")
	if regressedView.EvidenceSummary.Headline != "1 regression detected" || len(regressedView.EvidenceSummary.TargetedEvals) != 2 || regressedView.EvidenceSummary.TargetedEvals[0].ID != "core/healthy" {
		t.Fatalf("expected regression headline and priority before Red -> Green, got %+v", regressedView.EvidenceSummary)
	}

	// Filtering by ?evalSet= scopes Red -> Green spotlighting to the selected evalSet only.
	sessionView := NewComparisonDetailView(comp, baseRun, candRun, repo, "")
	applyComparisonEvalSetFilter(&sessionView, comp, baseRun, candRun, nil, "session")
	coreView := NewComparisonDetailView(comp, baseRun, candRun, repo, "")
	applyComparisonEvalSetFilter(&coreView, comp, baseRun, candRun, nil, "core")
	if sessionView.EvidenceSummary.RedToGreenCount != 1 || coreView.EvidenceSummary.RedToGreenCount != 0 || coreView.EvidenceSummary.Headline != "No regressions" {
		t.Fatalf("evalSet filter mismatch: session=%+v core=%+v", sessionView.EvidenceSummary, coreView.EvidenceSummary)
	}
}
