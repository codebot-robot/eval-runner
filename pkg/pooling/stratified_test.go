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

package pooling

import (
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func buildLargeSuiteFixture() (*v1alpha1.Manifest, *HistoryEstimate) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{}
	history := &HistoryEstimate{RunCount: 5}

	// 25 failing, 35 uncertain, 373 passing = 433 evals total.
	for i := range 25 {
		id := fmt.Sprintf("failing/eval-%03d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		history.Evals = append(history.Evals, makeEvalEstimate(id, "", 15, 10, 8, 5, &now))
	}
	for i := range 35 {
		id := fmt.Sprintf("uncertain/eval-%03d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		history.Evals = append(history.Evals, makeEvalEstimate(id, "", 15, 10, 3, 5, &now))
	}
	for i := range 373 {
		id := fmt.Sprintf("passing/eval-%03d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		history.Evals = append(history.Evals, makeEvalEstimate(id, "", 15, 10, 0, 5, &now))
	}
	return manifest, history
}

func TestSelectStratifiedEvals_BudgetAndFullStrataCoverage(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		MaxEvals: 48,
		Seed:     2026,
	})

	if selection.TotalEvals != 433 {
		t.Fatalf("TotalEvals = %d, want 433", selection.TotalEvals)
	}
	if len(selection.Evals) != 48 {
		t.Fatalf("selected %d evals, want 48", len(selection.Evals))
	}

	// Verify determinism for the same seed.
	again := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		MaxEvals: 48,
		Seed:     2026,
	})
	if !slices.Equal(selection.Evals, again.Evals) {
		t.Errorf("expected deterministic selection for same seed")
	}

	// Verify all three non-empty strata received positive coverage, with passing >= 20% floor (10 evals).
	byName := make(map[string]SelectedStratum)
	for _, stratum := range selection.Strata {
		byName[stratum.Name] = stratum
	}
	if len(byName[EvalStratumFailing].SelectedEvals) < 10 {
		t.Errorf("expected failing stratum to be prioritized, got %d/%d", len(byName[EvalStratumFailing].SelectedEvals), byName[EvalStratumFailing].TotalEvals)
	}
	if len(byName[EvalStratumUncertain].SelectedEvals) < 15 {
		t.Errorf("expected uncertain stratum to be prioritized, got %d/%d", len(byName[EvalStratumUncertain].SelectedEvals), byName[EvalStratumUncertain].TotalEvals)
	}
	if len(byName[EvalStratumPassing].SelectedEvals) != 10 {
		t.Errorf("expected passing stratum floor ceil(48*0.20)=10, got %d", len(byName[EvalStratumPassing].SelectedEvals))
	}

	// Verify interleaving: first 3 evals should cover all 3 strata so early progress gets full-strata coverage.
	firstThreeStrata := make(map[string]bool)
	for _, id := range selection.Evals[:3] {
		switch {
		case slices.Contains(byName[EvalStratumFailing].SelectedEvals, id):
			firstThreeStrata[EvalStratumFailing] = true
		case slices.Contains(byName[EvalStratumUncertain].SelectedEvals, id):
			firstThreeStrata[EvalStratumUncertain] = true
		case slices.Contains(byName[EvalStratumPassing].SelectedEvals, id):
			firstThreeStrata[EvalStratumPassing] = true
		}
	}
	if len(firstThreeStrata) != 3 {
		t.Errorf("expected first 3 evals to cover all 3 strata, got %v", firstThreeStrata)
	}
}

func TestSelectStratifiedEvals_HighSignalTakeAllSpillsToPassing(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		MaxEvals: 80,
		Seed:     99,
	})

	if len(selection.Evals) != 80 {
		t.Fatalf("selected %d evals, want 80", len(selection.Evals))
	}
	byName := make(map[string]SelectedStratum)
	for _, stratum := range selection.Strata {
		byName[stratum.Name] = stratum
	}
	if len(byName[EvalStratumFailing].SelectedEvals) != 25 {
		t.Errorf("expected all 25 failing evals, got %d", len(byName[EvalStratumFailing].SelectedEvals))
	}
	if len(byName[EvalStratumUncertain].SelectedEvals) != 35 {
		t.Errorf("expected all 35 uncertain evals, got %d", len(byName[EvalStratumUncertain].SelectedEvals))
	}
	if len(byName[EvalStratumPassing].SelectedEvals) != 20 {
		t.Errorf("expected 20 passing evals, got %d", len(byName[EvalStratumPassing].SelectedEvals))
	}
}

func TestSelectStratifiedEvals_NoHistoryFallback(t *testing.T) {
	manifest, _ := buildLargeSuiteFixture()

	selection := SelectStratifiedEvals(manifest, nil, StratifiedSelectionOptions{
		MaxEvals: 20,
		Seed:     7,
	})
	if len(selection.Evals) != 20 {
		t.Fatalf("expected 20 evals without history, got %d", len(selection.Evals))
	}
	if len(selection.Strata) != 1 || selection.Strata[0].Name != EvalStratumUnseen {
		t.Errorf("expected single unseen stratum without history, got %+v", selection.Strata)
	}
}

func TestEstimateRunSuiteScore_UnbiasedFromPrioritizedSubset(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		MaxEvals: 48,
		Seed:     1234,
	})

	evalStatuses := make([]v1alpha1.EvalStatus, 0, len(selection.Evals))
	naiveSum := 0.0
	for _, id := range selection.Evals {
		var rate float64
		switch {
		case strings.HasPrefix(id, "failing/"):
			rate = 0.20
		case strings.HasPrefix(id, "uncertain/"):
			rate = 0.70
		default:
			rate = 1.00
		}
		naiveSum += rate
		rateCopy := rate
		evalStatuses = append(evalStatuses, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   int(math.Round(rate * 10)),
			SuccessRate: &rateCopy,
		})
	}

	run := &v1alpha1.Run{
		Spec:   v1alpha1.RunSpec{Evals: selection.Evals},
		Status: v1alpha1.RunStatus{Evals: evalStatuses},
	}

	estimate := EstimateRunSuiteScore(run, manifest, history, stats.DefaultConfidence)
	if estimate == nil {
		t.Fatalf("expected non-nil suite estimate")
	}

	wantScore := (25*0.20 + 35*0.70 + 373*1.00) / 433.0
	naiveMean := naiveSum / float64(len(selection.Evals))
	if math.Abs(estimate.Score.Point-wantScore) > 1e-6 {
		t.Fatalf("estimated full-suite score = %.5f, want %.5f (naive was %.5f)", estimate.Score.Point, wantScore, naiveMean)
	}
	if naiveMean > 0.70 {
		t.Errorf("expected naive subset mean to severely underestimate (<0.70), got %.3f", naiveMean)
	}
	if !estimate.IsSubset || estimate.EvaluatedEvals != 48 || estimate.TotalEvals != 433 {
		t.Errorf("unexpected coverage: %d/%d isSubset=%v", estimate.EvaluatedEvals, estimate.TotalEvals, estimate.IsSubset)
	}
	if !estimate.HasFullStrataCoverage || !estimate.UsedBaselineHistory {
		t.Errorf("expected full strata coverage and baseline history usage: %+v", estimate)
	}
	if estimate.Delta == nil || math.Abs(estimate.Delta.Delta) > 1e-6 {
		t.Errorf("expected delta ~0 when candidate matches baseline, got %+v", estimate.Delta)
	}

	status := SuiteEstimateToStatus(estimate)
	if status == nil || status.EvaluatedEvals != 48 || status.TotalEvals != 433 || !status.IsSubset {
		t.Errorf("SuiteEstimateToStatus conversion mismatch: %+v", status)
	}
}

func TestEstimateComparisonSuiteScore_FullBaselineVsSubsetCandidate(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	baselineEvals := make([]v1alpha1.EvalStatus, 0, len(manifest.Evals))
	for _, evalEntry := range manifest.Evals {
		var rate float64
		switch {
		case strings.HasPrefix(evalEntry.ID, "failing/"):
			rate = 0.20
		case strings.HasPrefix(evalEntry.ID, "uncertain/"):
			rate = 0.70
		default:
			rate = 1.00
		}
		rateCopy := rate
		baselineEvals = append(baselineEvals, v1alpha1.EvalStatus{
			ID:          evalEntry.ID,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   int(math.Round(rate * 10)),
			SuccessRate: &rateCopy,
		})
	}
	baselineRun := &v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: baselineEvals}}

	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{MaxEvals: 48, Seed: 77})
	candidateEvals := make([]v1alpha1.EvalStatus, 0, len(selection.Evals))
	comparisonEvals := make([]v1alpha1.ComparisonEvalStatus, 0, len(selection.Evals))
	for _, id := range selection.Evals {
		var baselineRate, candidateRate float64
		switch {
		case strings.HasPrefix(id, "failing/"):
			baselineRate, candidateRate = 0.20, 0.60
		case strings.HasPrefix(id, "uncertain/"):
			baselineRate, candidateRate = 0.70, 0.70
		default:
			baselineRate, candidateRate = 1.00, 1.00
		}
		baseCopy, candCopy := baselineRate, candidateRate
		delta := candCopy - baseCopy
		candidateEvals = append(candidateEvals, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			SuccessRate: &candCopy,
		})
		comparisonEvals = append(comparisonEvals, v1alpha1.ComparisonEvalStatus{
			ID:            id,
			BaseRate:      &baseCopy,
			CandidateRate: &candCopy,
			Delta:         &delta,
			Pairs:         10,
		})
	}
	candidateRun := &v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: candidateEvals}}
	comparison := &v1alpha1.Comparison{Status: v1alpha1.ComparisonStatus{Evals: comparisonEvals}}

	estimate := EstimateComparisonSuiteScore(comparison, baselineRun, candidateRun, manifest, history, stats.DefaultConfidence)
	if estimate == nil {
		t.Fatalf("expected non-nil comparison suite estimate")
	}

	wantBase := (25*0.20 + 35*0.70 + 373*1.00) / 433.0
	wantDelta := (25 * 0.40) / 433.0
	wantCandidate := wantBase + wantDelta

	if math.Abs(estimate.Score.Point-wantCandidate) > 1e-6 {
		t.Errorf("Score.Point = %.5f, want %.5f", estimate.Score.Point, wantCandidate)
	}
	if estimate.BaselineScore == nil || math.Abs(estimate.BaselineScore.Point-wantBase) > 1e-6 {
		t.Errorf("BaselineScore = %+v, want %.5f", estimate.BaselineScore, wantBase)
	}
	if estimate.Delta == nil || math.Abs(estimate.Delta.Delta-wantDelta) > 1e-6 {
		t.Errorf("Delta = %+v, want %.5f", estimate.Delta, wantDelta)
	}
	if estimate.EvaluatedEvals != 48 || estimate.TotalEvals != 433 || !estimate.IsSubset {
		t.Errorf("coverage = %d/%d isSubset=%v, want 48/433 true", estimate.EvaluatedEvals, estimate.TotalEvals, estimate.IsSubset)
	}
}

func TestEstimateComparisonSuiteScore_BothSubsetWithHistoryConsistent(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()
	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{MaxEvals: 48, Seed: 55})

	baselineEvals := make([]v1alpha1.EvalStatus, 0, len(selection.Evals))
	candidateEvals := make([]v1alpha1.EvalStatus, 0, len(selection.Evals))
	comparisonEvals := make([]v1alpha1.ComparisonEvalStatus, 0, len(selection.Evals))
	for _, id := range selection.Evals {
		var baselineRate, candidateRate float64
		switch {
		case strings.HasPrefix(id, "failing/"):
			baselineRate, candidateRate = 0.20, 0.40
		case strings.HasPrefix(id, "uncertain/"):
			baselineRate, candidateRate = 0.72, 0.72
		default:
			baselineRate, candidateRate = 1.00, 1.00
		}
		baseCopy, candCopy := baselineRate, candidateRate
		delta := candCopy - baseCopy
		baselineEvals = append(baselineEvals, v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &baseCopy})
		candidateEvals = append(candidateEvals, v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &candCopy})
		comparisonEvals = append(comparisonEvals, v1alpha1.ComparisonEvalStatus{ID: id, BaseRate: &baseCopy, CandidateRate: &candCopy, Delta: &delta, Pairs: 10})
	}

	estimate := EstimateComparisonSuiteScore(
		&v1alpha1.Comparison{Status: v1alpha1.ComparisonStatus{Evals: comparisonEvals}},
		&v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: baselineEvals}},
		&v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: candidateEvals}},
		manifest,
		history,
		stats.DefaultConfidence,
	)
	if estimate == nil || estimate.BaselineScore == nil || estimate.Delta == nil {
		t.Fatalf("expected full estimate with baseline and delta, got %+v", estimate)
	}

	difference := estimate.Score.Point - estimate.BaselineScore.Point
	if math.Abs(difference-estimate.Delta.Delta) > 1e-6 {
		t.Errorf("Score - BaselineScore = %.6f != Delta %.6f", difference, estimate.Delta.Delta)
	}
}

func TestEstimateComparisonSuiteScore_MixedFullBaselineAndAuxiliaryHistoryStrata(t *testing.T) {
	// Regression test for mixed stratum coverage:
	// - Stratum "failing" (10 evals): baselineRun evaluated ALL 10 evals with score 0.45,
	//   while older history had 0.10. Multi-batch comparison.Status.Evals[].BaseRate is 0.50
	//   (shifted from batch-0 baselineRun by +0.05) and CandidateRate is 0.65 (delta = +0.15).
	// - Stratum "passing" (30 evals): baselineRun evaluated only 5 of 30 evals (so history covers
	//   the full stratum with score 1.00), with baseline 0.90 and candidate 0.90 (delta = 0.00).
	// Neither stratum may mix baselineRun's mean with history's per-eval scores!
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{}
	history := &HistoryEstimate{RunCount: 5}
	var baselineEvals []v1alpha1.EvalStatus
	var candidateEvals []v1alpha1.EvalStatus
	var comparisonEvals []v1alpha1.ComparisonEvalStatus

	for i := range 10 {
		id := fmt.Sprintf("failing/eval-%02d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		// History has 10% pass rate (different from baselineRun's 45%).
		history.Evals = append(history.Evals, makeEvalEstimate(id, "", 10, 10, 9, 5, &now))
		batchZeroBase := 0.45
		baselineEvals = append(baselineEvals, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			SuccessRate: &batchZeroBase,
		})
		if i < 5 {
			pooledBase := 0.50
			pooledCand := 0.65
			delta := pooledCand - pooledBase
			candidateEvals = append(candidateEvals, v1alpha1.EvalStatus{
				ID:          id,
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     20,
				SuccessRate: &pooledCand,
			})
			comparisonEvals = append(comparisonEvals, v1alpha1.ComparisonEvalStatus{
				ID:            id,
				BaseRate:      &pooledBase,
				CandidateRate: &pooledCand,
				Delta:         &delta,
				Pairs:         20,
			})
		}
	}

	for i := range 30 {
		id := fmt.Sprintf("passing/eval-%02d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		history.Evals = append(history.Evals, makeEvalEstimate(id, "", 10, 10, 0, 5, &now))
		if i < 5 {
			baseRate := 0.90
			candRate := 0.90
			delta := 0.0
			baselineEvals = append(baselineEvals, v1alpha1.EvalStatus{
				ID:          id,
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     10,
				SuccessRate: &baseRate,
			})
			candidateEvals = append(candidateEvals, v1alpha1.EvalStatus{
				ID:          id,
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     10,
				SuccessRate: &candRate,
			})
			comparisonEvals = append(comparisonEvals, v1alpha1.ComparisonEvalStatus{
				ID:            id,
				BaseRate:      &baseRate,
				CandidateRate: &candRate,
				Delta:         &delta,
				Pairs:         10,
			})
		}
	}

	estimate := EstimateComparisonSuiteScore(
		&v1alpha1.Comparison{Status: v1alpha1.ComparisonStatus{Evals: comparisonEvals}},
		&v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: baselineEvals}},
		&v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: candidateEvals}},
		manifest,
		history,
		stats.DefaultConfidence,
	)
	if estimate == nil || estimate.BaselineScore == nil || estimate.Delta == nil {
		t.Fatalf("expected complete estimate, got %+v", estimate)
	}

	// Expected full-suite means:
	//   BaselineScore = (10 * 0.50 + 30 * 0.90) / 40 = 32 / 40 = 0.800
	//   CandidateScore = (10 * 0.65 + 30 * 0.90) / 40 = 33.5 / 40 = 0.8375
	//   Delta = (10 * +0.15 + 30 * 0.00) / 40 = +0.0375
	wantBaseline := (10*0.50 + 30*0.90) / 40.0
	wantCandidate := (10*0.65 + 30*0.90) / 40.0
	wantDelta := (10 * 0.15) / 40.0

	if math.Abs(estimate.BaselineScore.Point-wantBaseline) > 1e-6 {
		t.Errorf("BaselineScore.Point = %.5f, want %.5f (must not mix baselineRun mean with history scores)", estimate.BaselineScore.Point, wantBaseline)
	}
	if math.Abs(estimate.Score.Point-wantCandidate) > 1e-6 {
		t.Errorf("Score.Point = %.5f, want %.5f", estimate.Score.Point, wantCandidate)
	}
	if math.Abs(estimate.Delta.Delta-wantDelta) > 1e-6 {
		t.Errorf("Delta = %.5f, want %.5f", estimate.Delta.Delta, wantDelta)
	}
	if math.Abs((estimate.Score.Point-estimate.BaselineScore.Point)-estimate.Delta.Delta) > 1e-6 {
		t.Errorf("Score - BaselineScore (%.6f) != Delta (%.6f)", estimate.Score.Point-estimate.BaselineScore.Point, estimate.Delta.Delta)
	}
}

func TestSelectStratifiedEvals_DivergentAndSaturatedFailing(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	repoURL := "https://github.com/gke-labs/terminal-bench.git"
	makeRun := func(name, model string, rates map[string]float64) *v1alpha1.Run {
		evals := make([]v1alpha1.EvalStatus, 0, len(rates))
		for id, rate := range rates {
			r := rate
			evals = append(evals, v1alpha1.EvalStatus{
				ID:          id,
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     10,
				Successes:   int(math.Round(rate * 10)),
				SuccessRate: &r,
			})
		}
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				CreationTimestamp: metav1.NewTime(now),
				Labels: map[string]string{
					"evalrunner.gke-labs.dev/branch": "main",
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: "1111111111111111111111111111111111111111"},
				Model: model,
			},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: evals},
		}
	}

	manifest := &v1alpha1.Manifest{}
	modelARates := make(map[string]float64)
	modelBRates := make(map[string]float64)
	// 4 cross-model divergent evals (Model A 100%, Model B 0%), 4 uncertain (50%),
	// 20 saturated passing (100% both), 20 saturated failing (0% both).
	for i := range 4 {
		id := fmt.Sprintf("divergent/eval-%02d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		modelARates[id], modelBRates[id] = 1.0, 0.0
	}
	for i := range 4 {
		id := fmt.Sprintf("uncertain/eval-%02d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		modelARates[id], modelBRates[id] = 0.5, 0.5
	}
	for i := range 20 {
		id := fmt.Sprintf("passing/eval-%02d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		modelARates[id], modelBRates[id] = 1.0, 1.0
	}
	for i := range 20 {
		id := fmt.Sprintf("zero/eval-%02d", i)
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: id})
		modelARates[id], modelBRates[id] = 0.0, 0.0
	}

	runs := []*v1alpha1.Run{
		makeRun("base-1111111-a", "model-a", modelARates),
		makeRun("base-1111111-b", "model-b", modelBRates),
	}
	history := EstimateHistory(runs, HistoryEstimateOptions{Branch: "main", Model: "model-a"})
	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{MaxEvals: 12, Seed: 42})
	if len(selection.Evals) != 12 {
		t.Fatalf("selected %d evals, want 12", len(selection.Evals))
	}

	byStratum := make(map[string]SelectedStratum, len(selection.Strata))
	for _, s := range selection.Strata {
		byStratum[s.Name] = s
	}
	if len(byStratum[EvalStratumDivergent].SelectedEvals) != 4 {
		t.Errorf("divergent selected = %d, want all 4", len(byStratum[EvalStratumDivergent].SelectedEvals))
	}
	if len(byStratum[EvalStratumUncertain].SelectedEvals) != 4 {
		t.Errorf("uncertain selected = %d, want all 4", len(byStratum[EvalStratumUncertain].SelectedEvals))
	}
	if len(byStratum[EvalStratumPassing].SelectedEvals) < 1 || len(byStratum[EvalStratumSaturatedFailing].SelectedEvals) < 1 {
		t.Errorf("expected both saturated strata sampled for coverage, got passing=%d saturated-failing=%d",
			len(byStratum[EvalStratumPassing].SelectedEvals), len(byStratum[EvalStratumSaturatedFailing].SelectedEvals))
	}

	// Verify unbiased finite-population full-suite estimation matches true Model A score:
	// (4*1.0 + 4*0.5 + 20*1.0 + 20*0.0) / 48 = 26 / 48.
	evalStatuses := make([]v1alpha1.EvalStatus, 0, len(selection.Evals))
	for _, id := range selection.Evals {
		rate := modelARates[id]
		evalStatuses = append(evalStatuses, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   int(math.Round(rate * 10)),
			SuccessRate: &rate,
		})
	}
	estimate := EstimateRunSuiteScore(&v1alpha1.Run{
		Spec:   v1alpha1.RunSpec{Evals: selection.Evals},
		Status: v1alpha1.RunStatus{Evals: evalStatuses},
	}, manifest, history, stats.DefaultConfidence)
	wantScore := 26.0 / 48.0
	if estimate == nil || math.Abs(estimate.Score.Point-wantScore) > 1e-6 || !estimate.HasFullStrataCoverage {
		t.Fatalf("unexpected suite estimate: %+v (want score %.5f with full strata coverage)", estimate, wantScore)
	}
}
