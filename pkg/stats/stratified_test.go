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

package stats

import (
	"math"
	"math/rand"
	"testing"
)

func float64Pointer(value float64) *float64 {
	return &value
}

func TestEstimateStratifiedSuite_Empty(t *testing.T) {
	estimate := EstimateStratifiedSuite(nil, 0.95)
	if estimate.TotalEvals != 0 || estimate.EvaluatedEvals != 0 {
		t.Fatalf("expected 0 evals, got %d/%d", estimate.EvaluatedEvals, estimate.TotalEvals)
	}
	if estimate.Score.CI.Lower != 0.0 || estimate.Score.CI.Upper != 1.0 {
		t.Errorf("expected [0, 1] CI for empty input, got %+v", estimate.Score.CI)
	}
	if estimate.Delta != nil || estimate.BaselineScore != nil {
		t.Errorf("expected nil delta and baseline for empty input")
	}
}

func TestEstimateStratifiedSuite_CorrectsSelectionBias(t *testing.T) {
	// 433 total evals: 60 high-signal (40% pass) and 373 passing (100% pass).
	// True full-suite pass rate = (60*0.40 + 373*1.00) / 433 = 397 / 433 = 0.91686.
	// Evaluating 38 high-signal + 10 passing = 48 evals:
	// Naive average would be (15.2 + 10) / 48 = 52.5% (severely biased downward).
	highSignalObservations := make([]StratifiedEvalObservation, 38)
	for i := range highSignalObservations {
		score := 0.0
		if i < 15 {
			score = 1.0
		}
		highSignalObservations[i] = StratifiedEvalObservation{
			CandidateScore:   score,
			CandidateSamples: 8,
			BaselineScore:    float64Pointer(0.40),
		}
	}
	passingObservations := make([]StratifiedEvalObservation, 10)
	for i := range passingObservations {
		passingObservations[i] = StratifiedEvalObservation{
			CandidateScore:   1.0,
			CandidateSamples: 8,
			BaselineScore:    float64Pointer(1.0),
		}
	}

	estimate := EstimateStratifiedSuite([]StratumInput{
		{
			Name:         "high-signal",
			TotalEvals:   60,
			BaselineMean: float64Pointer(0.40),
			Observations: highSignalObservations,
		},
		{
			Name:         "passing",
			TotalEvals:   373,
			BaselineMean: float64Pointer(1.0),
			Observations: passingObservations,
		},
	}, 0.95)

	wantPoint := (60.0*(15.0/38.0) + 373.0*1.0) / 433.0
	if math.Abs(estimate.Score.Point-wantPoint) > 1e-6 {
		t.Fatalf("Score.Point = %.5f, want %.5f", estimate.Score.Point, wantPoint)
	}
	if !estimate.IsSubset || estimate.EvaluatedEvals != 48 || estimate.TotalEvals != 433 {
		t.Errorf("coverage metadata mismatch: %+v", estimate)
	}
	if !estimate.HasFullStrataCoverage {
		t.Errorf("expected HasFullStrataCoverage=true")
	}
	if !estimate.UsedBaselineHistory || estimate.Score.Method != "stratified-difference" {
		t.Errorf("expected stratified-difference with baseline history, got method=%q used=%v", estimate.Score.Method, estimate.UsedBaselineHistory)
	}
	if !estimate.Strata[0].UsedDifferenceEstimator {
		t.Errorf("expected stratum 0 UsedDifferenceEstimator=true")
	}
	// Passing stratum has 10/10 passes out of 373: CI must honestly reflect regression risk
	// on the lower side while remaining tight on the upper side because passing cannot exceed 100%.
	lowerWidth := estimate.Score.Point - estimate.Score.CI.Lower
	upperWidth := estimate.Score.CI.Upper - estimate.Score.Point
	if lowerWidth < 0.15 {
		t.Errorf("expected honest lower half-width >= 0.15 for 10/373 passing sample, got %.4f (CI=%+v)", lowerWidth, estimate.Score.CI)
	}
	if upperWidth > 0.05 {
		t.Errorf("expected tight upper half-width <= 0.05 when passing is at 100%%, got %.4f (CI=%+v)", upperWidth, estimate.Score.CI)
	}
	if estimate.Delta == nil {
		t.Fatalf("expected non-nil Delta estimate")
	}
	if estimate.Delta.Method != "stratified-paired" {
		t.Errorf("Delta.Method = %q, want stratified-paired", estimate.Delta.Method)
	}
	if estimate.Delta.CI.Lower >= 0 || estimate.Delta.CI.Upper <= 0 {
		t.Errorf("expected delta CI to include 0 when candidate matches baseline, got %+v", estimate.Delta.CI)
	}
}

func TestEstimateStratifiedSuite_UncoveredStratumConservativeBounds(t *testing.T) {
	// Only high-signal stratum evaluated; passing stratum (weight 80%) has 0 observations.
	highSignalObservations := make([]StratifiedEvalObservation, 20)
	for i := range highSignalObservations {
		highSignalObservations[i] = StratifiedEvalObservation{
			CandidateScore: 0.5,
			BaselineScore:  float64Pointer(0.5),
		}
	}

	estimate := EstimateStratifiedSuite([]StratumInput{
		{Name: "failing", TotalEvals: 20, BaselineMean: float64Pointer(0.5), Observations: highSignalObservations},
		{Name: "passing", TotalEvals: 80, BaselineMean: float64Pointer(1.0), Observations: nil},
	}, 0.95)

	if estimate.HasFullStrataCoverage {
		t.Fatalf("expected HasFullStrataCoverage=false when passing stratum has 0 observations")
	}
	if estimate.Score.Point-estimate.Score.CI.Lower < 0.80-1e-9 {
		t.Errorf("expected conservative Manski lower margin >= 0.80 for unsampled passing stratum, got point=%.3f lower=%.3f", estimate.Score.Point, estimate.Score.CI.Lower)
	}
	if estimate.Delta == nil {
		t.Fatalf("expected non-nil Delta")
	}
	if estimate.Delta.CI.Lower > -0.80+1e-9 {
		t.Errorf("expected conservative delta lower bound <= -0.80 for unsampled passing stratum, got %+v", estimate.Delta.CI)
	}
}

func TestEstimateStratifiedSuite_EdgeCases(t *testing.T) {
	t.Run("single_observation_per_stratum", func(t *testing.T) {
		estimate := EstimateStratifiedSuite([]StratumInput{
			{
				Name:       "failing",
				TotalEvals: 20,
				Observations: []StratifiedEvalObservation{
					{CandidateScore: 0.0, CandidateSamples: 5, BaselineScore: float64Pointer(0.2)},
				},
			},
			{
				Name:       "passing",
				TotalEvals: 80,
				Observations: []StratifiedEvalObservation{
					{CandidateScore: 1.0, CandidateSamples: 5, BaselineScore: float64Pointer(1.0)},
				},
			},
		}, 0.95)

		if !estimate.HasFullStrataCoverage || estimate.EvaluatedEvals != 2 || estimate.TotalEvals != 100 {
			t.Fatalf("unexpected coverage metadata: %+v", estimate)
		}
		if math.Abs(estimate.Score.Point-0.80) > 1e-6 {
			t.Errorf("Score.Point = %.4f, want 0.8000", estimate.Score.Point)
		}
		if estimate.Score.CI.Lower >= 0.50 || estimate.Score.CI.Upper <= 0.80 {
			t.Errorf("expected wide honest CI for n_h=1, got %+v", estimate.Score.CI)
		}
		if estimate.Delta == nil || estimate.Delta.CI.Lower >= 0 || estimate.Delta.CI.Upper <= 0 {
			t.Errorf("expected wide honest delta CI for n_h=1, got %+v", estimate.Delta)
		}
	})

	t.Run("all_zero_and_all_one_suites", func(t *testing.T) {
		zeroObservations := make([]StratifiedEvalObservation, 10)
		oneObservations := make([]StratifiedEvalObservation, 10)
		for i := range 10 {
			zeroObservations[i] = StratifiedEvalObservation{CandidateScore: 0.0, CandidateSamples: 4}
			oneObservations[i] = StratifiedEvalObservation{CandidateScore: 1.0, CandidateSamples: 4}
		}

		allZero := EstimateStratifiedSuite([]StratumInput{
			{Name: "all", TotalEvals: 100, Observations: zeroObservations},
		}, 0.95)
		if allZero.Score.Point != 0.0 || allZero.Score.CI.Lower != 0.0 || allZero.Score.CI.Upper <= 0.15 {
			t.Errorf("unexpected all-zero suite estimate: %+v", allZero.Score)
		}

		allOne := EstimateStratifiedSuite([]StratumInput{
			{Name: "all", TotalEvals: 100, Observations: oneObservations},
		}, 0.95)
		if allOne.Score.Point != 1.0 || allOne.Score.CI.Upper != 1.0 || allOne.Score.CI.Lower >= 0.85 {
			t.Errorf("unexpected all-one suite estimate: %+v", allOne.Score)
		}
	})

	t.Run("non_finite_values_are_safely_guarded", func(t *testing.T) {
		estimate := EstimateStratifiedSuite([]StratumInput{
			{
				Name:         "non-finite",
				TotalEvals:   10,
				BaselineMean: float64Pointer(math.Inf(1)),
				Observations: []StratifiedEvalObservation{
					{
						CandidateScore:   math.NaN(),
						CandidateSamples: 1,
						BaselineScore:    float64Pointer(math.Inf(-1)),
					},
					{
						CandidateScore:   math.Inf(1),
						CandidateSamples: 1,
						BaselineScore:    float64Pointer(math.NaN()),
					},
				},
			},
		}, math.NaN())

		if !isFinite(estimate.Score.Point) || !isFinite(estimate.Score.CI.Lower) || !isFinite(estimate.Score.CI.Upper) {
			t.Fatalf("non-finite score estimate produced: %+v", estimate.Score)
		}
		if estimate.Score.CI.Lower < 0.0 || estimate.Score.CI.Upper > 1.0 {
			t.Errorf("score CI out of [0, 1]: %+v", estimate.Score.CI)
		}
		if estimate.UsedBaselineHistory {
			t.Errorf("expected +Inf BaselineMean to be ignored")
		}
		if estimate.Delta != nil {
			t.Errorf("expected non-finite BaselineScore observations to suppress delta")
		}

		infSampleEstimate := proportionRateFloat(0.5, math.Inf(1), 0.95)
		if infSampleEstimate.CI.Lower != 0.0 || infSampleEstimate.CI.Upper != 1.0 {
			t.Errorf("expected [0, 1] fallback for +Inf sample count, got %+v", infSampleEstimate.CI)
		}
	})

	t.Run("difference_estimator_overshoot_preserves_full_margin", func(t *testing.T) {
		// Stratum has BaselineMean = 0.80, but the sampled observations happen to have low
		// BaselineScore = 0.20 and CandidateScore = 0.90 (meanDifference = +0.70), so raw
		// difference estimate is 0.80 + 0.70 = 1.50 (overshoots 1.0 by 0.50).
		// Anchoring CI around the clamped point (1.0) ensures Lower is strictly < 1.0 rather
		// than being artificially inflated by the 0.50 overshoot.
		observations := make([]StratifiedEvalObservation, 10)
		for i := range observations {
			observations[i] = StratifiedEvalObservation{
				CandidateScore:   0.90,
				CandidateSamples: 4,
				BaselineScore:    float64Pointer(0.20),
			}
		}

		upperOvershoot := EstimateStratifiedSuite([]StratumInput{
			{
				Name:         "overshoot-high",
				TotalEvals:   100,
				BaselineMean: float64Pointer(0.80),
				Observations: observations,
			},
		}, 0.95)
		if upperOvershoot.Score.Point != 1.0 {
			t.Fatalf("expected clamped point 1.0, got %.4f", upperOvershoot.Score.Point)
		}
		if upperOvershoot.Score.CI.Lower >= 0.90 {
			t.Errorf("expected Lower anchored around clamped 1.0 (< 0.90), got %+v", upperOvershoot.Score.CI)
		}

		// Lower overshoot: BaselineMean = 0.20, sampled BaselineScore = 0.90, CandidateScore = 0.10
		// -> raw point = 0.20 - 0.80 = -0.60, clamped to 0.0; Upper must be anchored around 0.0.
		lowObservations := make([]StratifiedEvalObservation, 10)
		for i := range lowObservations {
			lowObservations[i] = StratifiedEvalObservation{
				CandidateScore:   0.10,
				CandidateSamples: 4,
				BaselineScore:    float64Pointer(0.90),
			}
		}
		lowerOvershoot := EstimateStratifiedSuite([]StratumInput{
			{
				Name:         "overshoot-low",
				TotalEvals:   100,
				BaselineMean: float64Pointer(0.20),
				Observations: lowObservations,
			},
		}, 0.95)
		if lowerOvershoot.Score.Point != 0.0 {
			t.Fatalf("expected clamped point 0.0, got %.4f", lowerOvershoot.Score.Point)
		}
		if lowerOvershoot.Score.CI.Upper <= 0.10 {
			t.Errorf("expected Upper anchored around clamped 0.0 (> 0.10), got %+v", lowerOvershoot.Score.CI)
		}
	})
}

func TestEstimateStratifiedSuite_CINarrowsAsCoverageIncreases(t *testing.T) {
	buildObservations := func(count int, passRate float64, baselineRate float64) []StratifiedEvalObservation {
		observations := make([]StratifiedEvalObservation, count)
		passes := int(math.Round(float64(count) * passRate))
		for i := range count {
			score := 0.0
			if i < passes {
				score = 1.0
			}
			observations[i] = StratifiedEvalObservation{
				CandidateScore:   score,
				CandidateSamples: 8,
				BaselineScore:    float64Pointer(baselineRate),
				BaselineSamples:  8,
			}
		}
		return observations
	}

	steps := []struct {
		highCount    int
		passingCount int
	}{
		{10, 5},
		{25, 20},
		{50, 60},
		{80, 160},
		{80, 320},
	}

	previousScoreWidth := math.Inf(1)
	previousDeltaWidth := math.Inf(1)
	for _, step := range steps {
		estimate := EstimateStratifiedSuite([]StratumInput{
			{Name: "high-signal", TotalEvals: 80, BaselineMean: float64Pointer(0.40), Observations: buildObservations(step.highCount, 0.40, 0.40)},
			{Name: "passing", TotalEvals: 320, BaselineMean: float64Pointer(1.0), Observations: buildObservations(step.passingCount, 1.0, 1.0)},
		}, 0.95)

		scoreWidth := estimate.Score.CI.Upper - estimate.Score.CI.Lower
		deltaWidth := estimate.Delta.CI.Upper - estimate.Delta.CI.Lower
		if scoreWidth >= previousScoreWidth {
			t.Errorf("score CI did not narrow at n=(%d,%d): width %.4f >= prev %.4f", step.highCount, step.passingCount, scoreWidth, previousScoreWidth)
		}
		if deltaWidth >= previousDeltaWidth {
			t.Errorf("delta CI did not narrow at n=(%d,%d): width %.4f >= prev %.4f", step.highCount, step.passingCount, deltaWidth, previousDeltaWidth)
		}
		previousScoreWidth = scoreWidth
		previousDeltaWidth = deltaWidth
	}
}

func TestEstimateStratifiedSuite_FullSuiteUsesWithinEvalCI(t *testing.T) {
	observations := []StratifiedEvalObservation{
		{
			ID:               "eval-1",
			CandidateScore:   0.80,
			CandidateSamples: 10,
			CandidateCI:      &Interval{Lower: 0.49, Upper: 0.94},
			BaselineScore:    float64Pointer(0.60),
			BaselineSamples:  10,
			DeltaCI:          &Interval{Lower: -0.05, Upper: 0.45},
		},
	}

	estimate := EstimateStratifiedSuite([]StratumInput{
		{Name: "all", TotalEvals: 1, Observations: observations},
	}, 0.95)

	if estimate.IsSubset {
		t.Fatalf("expected IsSubset=false when all evals evaluated")
	}
	if math.Abs(estimate.Score.CI.Lower-0.49) > 1e-6 || math.Abs(estimate.Score.CI.Upper-0.94) > 1e-6 {
		t.Errorf("expected exact single-eval CI [0.49, 0.94], got %+v", estimate.Score.CI)
	}
	if estimate.Delta == nil || math.Abs(estimate.Delta.CI.Lower-(-0.05)) > 1e-6 || math.Abs(estimate.Delta.CI.Upper-0.45) > 1e-6 {
		t.Errorf("expected exact single-eval delta CI [-0.05, 0.45], got %+v", estimate.Delta)
	}
}

func TestEstimateStratifiedSuite_DifferenceEstimatorNarrowsCIWithCorrelatedBaseline(t *testing.T) {
	totalCount := 100
	sampleCount := 25
	baselineScores := make([]float64, totalCount)
	baselineSum := 0.0
	for i := range totalCount {
		baselineScores[i] = float64(i) / float64(totalCount-1)
		baselineSum += baselineScores[i]
	}
	baselineMean := baselineSum / float64(totalCount)

	directObservations := make([]StratifiedEvalObservation, sampleCount)
	differenceObservations := make([]StratifiedEvalObservation, sampleCount)
	for i := range sampleCount {
		baselineScore := baselineScores[i*4]
		candidateScore := math.Min(1.0, baselineScore+0.05)
		directObservations[i] = StratifiedEvalObservation{CandidateScore: candidateScore, CandidateSamples: 10}
		differenceObservations[i] = StratifiedEvalObservation{CandidateScore: candidateScore, CandidateSamples: 10, BaselineScore: float64Pointer(baselineScore)}
	}

	directEstimate := EstimateStratifiedSuite([]StratumInput{
		{Name: "mixed", TotalEvals: totalCount, Observations: directObservations},
	}, 0.95)
	differenceEstimate := EstimateStratifiedSuite([]StratumInput{
		{Name: "mixed", TotalEvals: totalCount, BaselineMean: float64Pointer(baselineMean), Observations: differenceObservations},
	}, 0.95)

	directWidth := directEstimate.Score.CI.Upper - directEstimate.Score.CI.Lower
	differenceWidth := differenceEstimate.Score.CI.Upper - differenceEstimate.Score.CI.Lower
	if differenceWidth >= directWidth {
		t.Errorf("expected difference estimator CI width (%.4f) < direct CI width (%.4f)", differenceWidth, directWidth)
	}
}

func TestEstimateStratifiedSuite_MonteCarloUnbiasednessAndCoverage(t *testing.T) {
	type evalTruth struct {
		stratum   int
		baseline  float64
		candidate float64
	}

	scenarios := []struct {
		name               string
		strataSizes        []int
		sampleCounts       []int
		useBaselineHistory bool
		buildPopulation    func(rng *rand.Rand) []evalTruth
	}{
		{
			name:               "no_regression_binary_with_baseline_history",
			strataSizes:        []int{30, 50, 320},
			sampleCounts:       []int{20, 25, 25},
			useBaselineHistory: true,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var population []evalTruth
				for i := range 30 {
					baseline := 0.0
					if i < 8 {
						baseline = 1.0
					}
					candidate := baseline
					if i == 8 || i == 9 {
						candidate = 1.0
					}
					population = append(population, evalTruth{stratum: 0, baseline: baseline, candidate: candidate})
				}
				for i := range 50 {
					baseline := 0.0
					if i < 32 {
						baseline = 1.0
					}
					candidate := baseline
					if i >= 32 && i < 35 {
						candidate = 1.0
					}
					population = append(population, evalTruth{stratum: 1, baseline: baseline, candidate: candidate})
				}
				for range 320 {
					population = append(population, evalTruth{stratum: 2, baseline: 1.0, candidate: 1.0})
				}
				return population
			},
		},
		{
			name:               "hidden_regression_in_passing_stratum",
			strataSizes:        []int{30, 50, 320},
			sampleCounts:       []int{20, 25, 25},
			useBaselineHistory: true,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var population []evalTruth
				for i := range 30 {
					baseline := 0.0
					if i < 6 {
						baseline = 1.0
					}
					candidate := baseline
					if i >= 6 && i < 12 {
						candidate = 1.0
					}
					population = append(population, evalTruth{stratum: 0, baseline: baseline, candidate: candidate})
				}
				for i := range 50 {
					baseline := 0.0
					if i < 30 {
						baseline = 1.0
					}
					candidate := baseline
					if i >= 30 && i < 36 {
						candidate = 1.0
					}
					population = append(population, evalTruth{stratum: 1, baseline: baseline, candidate: candidate})
				}
				for i := range 320 {
					candidate := 1.0
					if i < 25 {
						candidate = 0.0
					}
					population = append(population, evalTruth{stratum: 2, baseline: 1.0, candidate: candidate})
				}
				return population
			},
		},
		{
			name:               "direct_stratified_without_baseline_history",
			strataSizes:        []int{40, 60, 300},
			sampleCounts:       []int{25, 30, 30},
			useBaselineHistory: false,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var population []evalTruth
				for i := range 40 {
					candidate := 0.0
					if i < 12 {
						candidate = 1.0
					}
					population = append(population, evalTruth{stratum: 0, baseline: 0.25, candidate: candidate})
				}
				for i := range 60 {
					candidate := 0.0
					if i < 42 {
						candidate = 1.0
					}
					population = append(population, evalTruth{stratum: 1, baseline: 0.65, candidate: candidate})
				}
				for i := range 300 {
					candidate := 1.0
					if i < 15 {
						candidate = 0.0
					}
					population = append(population, evalTruth{stratum: 2, baseline: 1.0, candidate: candidate})
				}
				return population
			},
		},
		{
			name:               "stale_shifted_baseline_history_still_unbiased",
			strataSizes:        []int{50, 50, 300},
			sampleCounts:       []int{25, 25, 30},
			useBaselineHistory: true,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var population []evalTruth
				for i := range 50 {
					baseline := 0.1 + 0.3*float64(i)/49.0
					candidate := math.Min(1.0, baseline+0.25)
					population = append(population, evalTruth{stratum: 0, baseline: baseline, candidate: candidate})
				}
				for i := range 50 {
					baseline := 0.5 + 0.4*float64(i)/49.0
					candidate := math.Max(0.0, baseline-0.15)
					population = append(population, evalTruth{stratum: 1, baseline: baseline, candidate: candidate})
				}
				for i := range 300 {
					baseline := 0.90 + 0.10*float64(i)/299.0
					candidate := baseline
					if i < 20 {
						candidate = 0.40
					}
					population = append(population, evalTruth{stratum: 2, baseline: baseline, candidate: candidate})
				}
				return population
			},
		},
	}

	const trials = 1200

	for scenarioIndex, scenario := range scenarios {
		t.Run(scenario.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(2026 + int64(scenarioIndex)*101))
			population := scenario.buildPopulation(rng)

			byStratum := make([][]evalTruth, len(scenario.strataSizes))
			trueCandidateSum := 0.0
			trueBaselineSum := 0.0
			stratumBaselineMeans := make([]float64, len(scenario.strataSizes))
			for _, item := range population {
				byStratum[item.stratum] = append(byStratum[item.stratum], item)
				trueCandidateSum += item.candidate
				trueBaselineSum += item.baseline
				stratumBaselineMeans[item.stratum] += item.baseline
			}
			for stratumIndex := range stratumBaselineMeans {
				stratumBaselineMeans[stratumIndex] /= float64(len(byStratum[stratumIndex]))
			}
			trueScore := trueCandidateSum / float64(len(population))
			trueDelta := (trueCandidateSum - trueBaselineSum) / float64(len(population))

			var sumScoreEstimate, sumDeltaEstimate, sumNaive float64
			scoreCovered := 0
			deltaCovered := 0

			for range trials {
				inputs := make([]StratumInput, len(byStratum))
				naiveSum := 0.0
				naiveCount := 0
				for stratumIndex, members := range byStratum {
					sampleCount := scenario.sampleCounts[stratumIndex]
					permutation := rng.Perm(len(members))
					observations := make([]StratifiedEvalObservation, sampleCount)
					for i := range sampleCount {
						member := members[permutation[i]]
						observation := StratifiedEvalObservation{
							CandidateScore:   member.candidate,
							CandidateSamples: 10,
						}
						if scenario.useBaselineHistory {
							baselineValue := member.baseline
							observation.BaselineScore = &baselineValue
						}
						observations[i] = observation
						naiveSum += member.candidate
						naiveCount++
					}
					input := StratumInput{
						Name:         "stratum",
						TotalEvals:   len(members),
						Observations: observations,
					}
					if scenario.useBaselineHistory {
						baselineMean := stratumBaselineMeans[stratumIndex]
						input.BaselineMean = &baselineMean
					}
					inputs[stratumIndex] = input
				}

				estimate := EstimateStratifiedSuite(inputs, 0.95)
				sumScoreEstimate += estimate.Score.Point
				sumNaive += naiveSum / float64(naiveCount)
				if estimate.Score.CI.Lower <= trueScore+1e-12 && trueScore <= estimate.Score.CI.Upper+1e-12 {
					scoreCovered++
				}
				if scenario.useBaselineHistory && estimate.Delta != nil {
					sumDeltaEstimate += estimate.Delta.Delta
					if estimate.Delta.CI.Lower <= trueDelta+1e-12 && trueDelta <= estimate.Delta.CI.Upper+1e-12 {
						deltaCovered++
					}
				}
			}

			meanEstimate := sumScoreEstimate / float64(trials)
			meanNaive := sumNaive / float64(trials)
			scoreBias := meanEstimate - trueScore
			naiveBias := meanNaive - trueScore
			scoreCoverageRate := float64(scoreCovered) / float64(trials)

			if math.Abs(scoreBias) > 0.01 {
				t.Errorf("stratified score estimator bias too large: %+.4f (want |bias| <= 0.01)", scoreBias)
			}
			if math.Abs(naiveBias) < 0.05 {
				t.Errorf("expected test population to demonstrate substantial naive selection bias, got %+.4f", naiveBias)
			}
			if scoreCoverageRate < 0.93 {
				t.Errorf("score 95%% CI empirical coverage = %.3f, want >= 0.93", scoreCoverageRate)
			}

			if scenario.useBaselineHistory {
				meanDelta := sumDeltaEstimate / float64(trials)
				deltaBias := meanDelta - trueDelta
				deltaCoverageRate := float64(deltaCovered) / float64(trials)
				if math.Abs(deltaBias) > 0.01 {
					t.Errorf("stratified delta estimator bias too large: %+.4f (want |bias| <= 0.01)", deltaBias)
				}
				if deltaCoverageRate < 0.93 {
					t.Errorf("delta 95%% CI empirical coverage = %.3f, want >= 0.93", deltaCoverageRate)
				}
			}
		})
	}
}
