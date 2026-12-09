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
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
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
	for _, s := range selection.Strata {
		byName[s.Name] = s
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

	// Budget 80 exceeds all 60 high-signal evals (25 failing + 35 uncertain):
	// all 60 high-signal evals should be selected (certainty strata), and 20 passing evals selected.
	selection := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		MaxEvals: 80,
		Seed:     99,
	})

	if len(selection.Evals) != 80 {
		t.Fatalf("selected %d evals, want 80", len(selection.Evals))
	}
	byName := make(map[string]SelectedStratum)
	for _, s := range selection.Strata {
		byName[s.Name] = s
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

func TestSelectStratifiedEvals_TimeBudgetAndNoHistoryFallback(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	// 15s per eval -> 450s fits 30 evals across all 3 strata.
	timeSel := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		TimeBudget: 450 * time.Second,
		Seed:       42,
	})
	if len(timeSel.Evals) != 30 {
		t.Fatalf("expected 30 evals in 450s budget, got %d", len(timeSel.Evals))
	}
	if timeSel.EstimatedDurationSeconds > 450.0+1e-6 {
		t.Errorf("estimated duration %.1fs exceeded 450s budget", timeSel.EstimatedDurationSeconds)
	}
	for _, s := range timeSel.Strata {
		if len(s.SelectedEvals) == 0 {
			t.Errorf("stratum %q got 0 evals under time budget", s.Name)
		}
	}

	// Without history, all evals are unseen and a deterministic uniform subset is selected.
	noHistSel := SelectStratifiedEvals(manifest, nil, StratifiedSelectionOptions{
		MaxEvals: 20,
		Seed:     7,
	})
	if len(noHistSel.Evals) != 20 {
		t.Fatalf("expected 20 evals without history, got %d", len(noHistSel.Evals))
	}
	if len(noHistSel.Strata) != 1 || noHistSel.Strata[0].Name != EvalStratumUnseen {
		t.Errorf("expected single unseen stratum without history, got %+v", noHistSel.Strata)
	}
}

func TestEstimateRunSuiteScore_UnbiasedFromPrioritizedSubset(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	// Select 48 evals (prioritizing failing/uncertain + 10 passing).
	sel := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{
		MaxEvals: 48,
		Seed:     1234,
	})

	// Simulate candidate matching historical pass rates:
	// failing: 0.20, uncertain: 0.70, passing: 1.00.
	// True full-suite score = (25*0.20 + 35*0.70 + 373*1.00) / 433 = 402.5 / 433 = 0.92956.
	evalStatuses := make([]v1alpha1.EvalStatus, 0, len(sel.Evals))
	naiveSum := 0.0
	for _, id := range sel.Evals {
		var rate float64
		switch {
		case id[:7] == "failing":
			rate = 0.20
		case id[:9] == "uncertain":
			rate = 0.70
		default:
			rate = 1.00
		}
		naiveSum += rate
		r := rate
		evalStatuses = append(evalStatuses, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   int(math.Round(rate * 10)),
			SuccessRate: &r,
		})
	}

	run := &v1alpha1.Run{
		Spec: v1alpha1.RunSpec{Evals: sel.Evals},
		Status: v1alpha1.RunStatus{
			Evals: evalStatuses,
		},
	}

	est := EstimateRunSuiteScore(run, manifest, history, stats.DefaultConfidence)
	if est == nil {
		t.Fatalf("expected non-nil suite estimate")
	}

	wantScore := (25*0.20 + 35*0.70 + 373*1.00) / 433.0
	naiveMean := naiveSum / float64(len(sel.Evals))
	if math.Abs(est.Score.Point-wantScore) > 1e-6 {
		t.Fatalf("estimated full-suite score = %.5f, want %.5f (naive was %.5f)", est.Score.Point, wantScore, naiveMean)
	}
	if naiveMean > 0.70 {
		t.Errorf("expected naive subset mean to severely underestimate (<0.70), got %.3f", naiveMean)
	}
	if !est.IsSubset || est.EvaluatedEvals != 48 || est.TotalEvals != 433 {
		t.Errorf("unexpected coverage: %d/%d isSubset=%v", est.EvaluatedEvals, est.TotalEvals, est.IsSubset)
	}
	if !est.HasFullStrataCoverage || !est.UsedBaselineHistory {
		t.Errorf("expected full strata coverage and baseline history usage: %+v", est)
	}
	if est.Delta == nil || math.Abs(est.Delta.Delta) > 1e-6 {
		t.Errorf("expected delta ~0 when candidate matches baseline, got %+v", est.Delta)
	}

	status := SuiteEstimateToStatus(est)
	if status == nil || status.EvaluatedEvals != 48 || status.TotalEvals != 433 || !status.IsSubset {
		t.Errorf("SuiteEstimateToStatus conversion mismatch: %+v", status)
	}
}

func TestEstimateComparisonSuiteScore_FullBaselineVsSubsetCandidate(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()

	// Baseline Run evaluated ALL 433 evals.
	baseEvals := make([]v1alpha1.EvalStatus, 0, len(manifest.Evals))
	for _, ev := range manifest.Evals {
		var rate float64
		switch {
		case ev.ID[:7] == "failing":
			rate = 0.20
		case ev.ID[:9] == "uncertain":
			rate = 0.70
		default:
			rate = 1.00
		}
		r := rate
		baseEvals = append(baseEvals, v1alpha1.EvalStatus{
			ID:          ev.ID,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   int(math.Round(rate * 10)),
			SuccessRate: &r,
		})
	}
	baseRun := &v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: baseEvals}}

	// Candidate Run evaluated a 48-eval stratified subset and improved failing evals from 0.20 -> 0.60 (+0.40 on failing).
	// True full-suite delta = (25 * +0.40) / 433 = +10 / 433 = +0.02309.
	sel := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{MaxEvals: 48, Seed: 77})
	candEvals := make([]v1alpha1.EvalStatus, 0, len(sel.Evals))
	compEvals := make([]v1alpha1.ComparisonEvalStatus, 0, len(sel.Evals))
	for _, id := range sel.Evals {
		var baseRate, candRate float64
		switch {
		case id[:7] == "failing":
			baseRate, candRate = 0.20, 0.60
		case id[:9] == "uncertain":
			baseRate, candRate = 0.70, 0.70
		default:
			baseRate, candRate = 1.00, 1.00
		}
		b, c := baseRate, candRate
		d := c - b
		candEvals = append(candEvals, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			SuccessRate: &c,
		})
		compEvals = append(compEvals, v1alpha1.ComparisonEvalStatus{
			ID:            id,
			BaseRate:      &b,
			CandidateRate: &c,
			Delta:         &d,
			Pairs:         10,
		})
	}
	candRun := &v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: candEvals}}
	comp := &v1alpha1.Comparison{Status: v1alpha1.ComparisonStatus{Evals: compEvals}}

	est := EstimateComparisonSuiteScore(comp, baseRun, candRun, manifest, history, stats.DefaultConfidence)
	if est == nil {
		t.Fatalf("expected non-nil comparison suite estimate")
	}

	wantBase := (25*0.20 + 35*0.70 + 373*1.00) / 433.0
	wantDelta := (25 * 0.40) / 433.0
	wantCand := wantBase + wantDelta

	if math.Abs(est.Score.Point-wantCand) > 1e-6 {
		t.Errorf("Score.Point = %.5f, want %.5f", est.Score.Point, wantCand)
	}
	if est.BaselineScore == nil || math.Abs(est.BaselineScore.Point-wantBase) > 1e-6 {
		t.Errorf("BaselineScore = %+v, want %.5f", est.BaselineScore, wantBase)
	}
	if est.Delta == nil || math.Abs(est.Delta.Delta-wantDelta) > 1e-6 {
		t.Errorf("Delta = %+v, want %.5f", est.Delta, wantDelta)
	}
	if est.EvaluatedEvals != 48 || est.TotalEvals != 433 || !est.IsSubset {
		t.Errorf("coverage = %d/%d isSubset=%v, want 48/433 true", est.EvaluatedEvals, est.TotalEvals, est.IsSubset)
	}
}

func TestEstimateComparisonSuiteScore_BothSubsetWithHistoryConsistent(t *testing.T) {
	manifest, history := buildLargeSuiteFixture()
	sel := SelectStratifiedEvals(manifest, history, StratifiedSelectionOptions{MaxEvals: 48, Seed: 55})

	// Both baseline and candidate ran only the 48-eval subset.
	// Baseline matches history + 0.02 on uncertain; candidate matches baseline + 0.20 on failing.
	baseEvals := make([]v1alpha1.EvalStatus, 0, len(sel.Evals))
	candEvals := make([]v1alpha1.EvalStatus, 0, len(sel.Evals))
	compEvals := make([]v1alpha1.ComparisonEvalStatus, 0, len(sel.Evals))
	for _, id := range sel.Evals {
		var baseRate, candRate float64
		switch {
		case id[:7] == "failing":
			baseRate, candRate = 0.20, 0.40
		case id[:9] == "uncertain":
			baseRate, candRate = 0.72, 0.72
		default:
			baseRate, candRate = 1.00, 1.00
		}
		b, c := baseRate, candRate
		d := c - b
		baseEvals = append(baseEvals, v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &b})
		candEvals = append(candEvals, v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &c})
		compEvals = append(compEvals, v1alpha1.ComparisonEvalStatus{ID: id, BaseRate: &b, CandidateRate: &c, Delta: &d, Pairs: 10})
	}

	est := EstimateComparisonSuiteScore(
		&v1alpha1.Comparison{Status: v1alpha1.ComparisonStatus{Evals: compEvals}},
		&v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: baseEvals}},
		&v1alpha1.Run{Status: v1alpha1.RunStatus{Evals: candEvals}},
		manifest,
		history,
		stats.DefaultConfidence,
	)
	if est == nil || est.BaselineScore == nil || est.Delta == nil {
		t.Fatalf("expected full estimate with baseline and delta, got %+v", est)
	}

	// Score - BaselineScore must equal Delta algebraically!
	diff := est.Score.Point - est.BaselineScore.Point
	if math.Abs(diff-est.Delta.Delta) > 1e-6 {
		t.Errorf("Score - BaselineScore = %.6f != Delta %.6f", diff, est.Delta.Delta)
	}
}
