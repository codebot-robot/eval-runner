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

func float64Ptr(v float64) *float64 {
	return &v
}

func TestEstimateStratifiedSuite_Empty(t *testing.T) {
	est := EstimateStratifiedSuite(nil, 0.95)
	if est.TotalEvals != 0 || est.EvaluatedEvals != 0 {
		t.Fatalf("expected 0 evals, got %d/%d", est.EvaluatedEvals, est.TotalEvals)
	}
	if est.Score.CI.Lower != 0.0 || est.Score.CI.Upper != 1.0 {
		t.Errorf("expected [0, 1] CI for empty input, got %+v", est.Score.CI)
	}
	if est.Delta != nil || est.BaselineScore != nil {
		t.Errorf("expected nil delta and baseline for empty input")
	}
}

func TestEstimateStratifiedSuite_CorrectsSelectionBias(t *testing.T) {
	// 433 total evals: 60 high-signal (40% pass) and 373 passing (100% pass).
	// True full-suite pass rate = (60*0.40 + 373*1.00) / 433 = 397 / 433 = 0.91686.
	// Evaluating 38 high-signal + 10 passing = 48 evals:
	// Naive average would be (15.2 + 10) / 48 = 52.5% (severely biased downward!).
	highSignalObs := make([]StratifiedEvalObservation, 38)
	for i := range highSignalObs {
		score := 0.0
		if i < 15 {
			score = 1.0
		}
		highSignalObs[i] = StratifiedEvalObservation{
			CandidateScore:   score,
			CandidateSamples: 8,
			BaselineScore:    float64Ptr(0.40),
		}
	}
	passingObs := make([]StratifiedEvalObservation, 10)
	for i := range passingObs {
		passingObs[i] = StratifiedEvalObservation{
			CandidateScore:   1.0,
			CandidateSamples: 8,
			BaselineScore:    float64Ptr(1.0),
		}
	}

	est := EstimateStratifiedSuite([]StratumInput{
		{
			Name:         "high-signal",
			TotalEvals:   60,
			BaselineMean: float64Ptr(0.40),
			Observations: highSignalObs,
		},
		{
			Name:         "passing",
			TotalEvals:   373,
			BaselineMean: float64Ptr(1.0),
			Observations: passingObs,
		},
	}, 0.95)

	wantPoint := (60.0*(15.0/38.0) + 373.0*1.0) / 433.0
	if math.Abs(est.Score.Point-wantPoint) > 1e-6 {
		t.Fatalf("Score.Point = %.5f, want %.5f", est.Score.Point, wantPoint)
	}
	if !est.IsSubset || est.EvaluatedEvals != 48 || est.TotalEvals != 433 {
		t.Errorf("coverage metadata mismatch: %+v", est)
	}
	if !est.HasFullStrataCoverage {
		t.Errorf("expected HasFullStrataCoverage=true")
	}
	if !est.UsedBaselineHistory || est.Score.Method != "stratified-difference" {
		t.Errorf("expected stratified-difference with baseline history, got method=%q used=%v", est.Score.Method, est.UsedBaselineHistory)
	}
	// Passing stratum has 10/10 passes out of 373: CI must NOT collapse to a tiny symmetric interval around 91.6%.
	// It should honestly reflect regression risk in the remaining 363 passing evals on the lower side,
	// while remaining tight on the upper side because passing cannot exceed 100%.
	lowerWidth := est.Score.Point - est.Score.CI.Lower
	upperWidth := est.Score.CI.Upper - est.Score.Point
	if lowerWidth < 0.15 {
		t.Errorf("expected honest lower half-width >= 0.15 for 10/373 passing sample, got %.4f (CI=%+v)", lowerWidth, est.Score.CI)
	}
	if upperWidth > 0.05 {
		t.Errorf("expected tight upper half-width <= 0.05 when passing is at 100%%, got %.4f (CI=%+v)", upperWidth, est.Score.CI)
	}
	if est.Delta == nil {
		t.Fatalf("expected non-nil Delta estimate")
	}
	if est.Delta.Method != "stratified-paired" {
		t.Errorf("Delta.Method = %q, want stratified-paired", est.Delta.Method)
	}
	if est.Delta.CI.Lower >= 0 || est.Delta.CI.Upper <= 0 {
		t.Errorf("expected delta CI to include 0 when candidate matches baseline, got %+v", est.Delta.CI)
	}
}

func TestEstimateStratifiedSuite_UncoveredStratumConservativeBounds(t *testing.T) {
	// Only high-signal stratum evaluated; passing stratum (weight 80%) has 0 observations.
	highObs := make([]StratifiedEvalObservation, 20)
	for i := range highObs {
		highObs[i] = StratifiedEvalObservation{
			CandidateScore: 0.5,
			BaselineScore:  float64Ptr(0.5),
		}
	}

	est := EstimateStratifiedSuite([]StratumInput{
		{Name: "failing", TotalEvals: 20, BaselineMean: float64Ptr(0.5), Observations: highObs},
		{Name: "passing", TotalEvals: 80, BaselineMean: float64Ptr(1.0), Observations: nil},
	}, 0.95)

	if est.HasFullStrataCoverage {
		t.Fatalf("expected HasFullStrataCoverage=false when passing stratum has 0 observations")
	}
	// Passing stratum (weight 0.80, baseline 1.0) is unsampled, so candidate could drop to 0 there -> CI lower must drop by at least 0.80.
	if est.Score.Point-est.Score.CI.Lower < 0.80-1e-9 {
		t.Errorf("expected conservative Manski lower margin >= 0.80 for unsampled passing stratum, got point=%.3f lower=%.3f", est.Score.Point, est.Score.CI.Lower)
	}
	if est.Delta == nil {
		t.Fatalf("expected non-nil Delta")
	}
	if est.Delta.CI.Lower > -0.80+1e-9 {
		t.Errorf("expected conservative delta lower bound <= -0.80 for unsampled passing stratum, got %+v", est.Delta.CI)
	}
}

func TestEstimateStratifiedSuite_CINarrowsAsCoverageIncreases(t *testing.T) {
	// Deterministic population of 400 evals: 80 failing/uncertain (40% pass) + 320 passing (100% pass).
	buildObs := func(n int, passRate float64, baseRate float64) []StratifiedEvalObservation {
		obs := make([]StratifiedEvalObservation, n)
		passes := int(math.Round(float64(n) * passRate))
		for i := range n {
			score := 0.0
			if i < passes {
				score = 1.0
			}
			obs[i] = StratifiedEvalObservation{
				CandidateScore:   score,
				CandidateSamples: 8,
				BaselineScore:    float64Ptr(baseRate),
				BaselineSamples:  8,
			}
		}
		return obs
	}

	steps := []struct {
		nHigh int
		nPass int
	}{
		{10, 5},
		{25, 20},
		{50, 60},
		{80, 160},
		{80, 320},
	}

	prevScoreWidth := math.Inf(1)
	prevDeltaWidth := math.Inf(1)
	for _, step := range steps {
		est := EstimateStratifiedSuite([]StratumInput{
			{Name: "high-signal", TotalEvals: 80, BaselineMean: float64Ptr(0.40), Observations: buildObs(step.nHigh, 0.40, 0.40)},
			{Name: "passing", TotalEvals: 320, BaselineMean: float64Ptr(1.0), Observations: buildObs(step.nPass, 1.0, 1.0)},
		}, 0.95)

		scoreWidth := est.Score.CI.Upper - est.Score.CI.Lower
		deltaWidth := est.Delta.CI.Upper - est.Delta.CI.Lower
		t.Logf("n=(%d/80, %d/320) -> score=%.3f [%.3f, %.3f] (w=%.4f), delta=%+.3f [%+.3f, %+.3f] (w=%.4f)",
			step.nHigh, step.nPass,
			est.Score.Point, est.Score.CI.Lower, est.Score.CI.Upper, scoreWidth,
			est.Delta.Delta, est.Delta.CI.Lower, est.Delta.CI.Upper, deltaWidth)

		if scoreWidth >= prevScoreWidth {
			t.Errorf("score CI did not narrow at n=(%d,%d): width %.4f >= prev %.4f", step.nHigh, step.nPass, scoreWidth, prevScoreWidth)
		}
		if deltaWidth >= prevDeltaWidth {
			t.Errorf("delta CI did not narrow at n=(%d,%d): width %.4f >= prev %.4f", step.nHigh, step.nPass, deltaWidth, prevDeltaWidth)
		}
		prevScoreWidth = scoreWidth
		prevDeltaWidth = deltaWidth
	}
}

func TestEstimateStratifiedSuite_FullSuiteUsesWithinEvalCI(t *testing.T) {
	// Single-stratum full suite with 100% coverage and per-eval CIs provided.
	obs := []StratifiedEvalObservation{
		{
			ID:               "eval-1",
			CandidateScore:   0.80,
			CandidateSamples: 10,
			CandidateCI:      &Interval{Lower: 0.49, Upper: 0.94},
			BaselineScore:    float64Ptr(0.60),
			BaselineSamples:  10,
			DeltaCI:          &Interval{Lower: -0.05, Upper: 0.45},
		},
	}

	est := EstimateStratifiedSuite([]StratumInput{
		{Name: "all", TotalEvals: 1, Observations: obs},
	}, 0.95)

	if est.IsSubset {
		t.Fatalf("expected IsSubset=false when all evals evaluated")
	}
	if math.Abs(est.Score.CI.Lower-0.49) > 1e-6 || math.Abs(est.Score.CI.Upper-0.94) > 1e-6 {
		t.Errorf("expected exact single-eval CI [0.49, 0.94], got %+v", est.Score.CI)
	}
	if est.Delta == nil || math.Abs(est.Delta.CI.Lower-(-0.05)) > 1e-6 || math.Abs(est.Delta.CI.Upper-0.45) > 1e-6 {
		t.Errorf("expected exact single-eval delta CI [-0.05, 0.45], got %+v", est.Delta)
	}
}

func TestEstimateStratifiedSuite_DifferenceEstimatorNarrowsCIWithCorrelatedBaseline(t *testing.T) {
	// Within a heterogeneous stratum (scores ranging from 0.1 to 0.9), candidate tracks baseline + 0.05.
	// The difference estimator should have a strictly narrower CI than the direct estimator.
	nTotal := 100
	nSample := 25
	baseScores := make([]float64, nTotal)
	baseSum := 0.0
	for i := range nTotal {
		baseScores[i] = float64(i) / float64(nTotal-1)
		baseSum += baseScores[i]
	}
	baseMean := baseSum / float64(nTotal)

	directObs := make([]StratifiedEvalObservation, nSample)
	diffObs := make([]StratifiedEvalObservation, nSample)
	for i := range nSample {
		idx := i * 4
		b := baseScores[idx]
		c := math.Min(1.0, b+0.05)
		directObs[i] = StratifiedEvalObservation{CandidateScore: c, CandidateSamples: 10}
		diffObs[i] = StratifiedEvalObservation{CandidateScore: c, CandidateSamples: 10, BaselineScore: float64Ptr(b)}
	}

	directEst := EstimateStratifiedSuite([]StratumInput{
		{Name: "mixed", TotalEvals: nTotal, Observations: directObs},
	}, 0.95)
	diffEst := EstimateStratifiedSuite([]StratumInput{
		{Name: "mixed", TotalEvals: nTotal, BaselineMean: float64Ptr(baseMean), Observations: diffObs},
	}, 0.95)

	directWidth := directEst.Score.CI.Upper - directEst.Score.CI.Lower
	diffWidth := diffEst.Score.CI.Upper - diffEst.Score.CI.Lower
	if diffWidth >= directWidth {
		t.Errorf("expected difference estimator CI width (%.4f) < direct CI width (%.4f)", diffWidth, directWidth)
	}
}

func TestEstimateStratifiedSuite_MonteCarloUnbiasednessAndCoverage(t *testing.T) {
	// Simulates stratified sampling without replacement across realistic 400-eval populations,
	// verifying that:
	// 1. Stratified score and delta estimators are unbiased (unlike naive subset averages).
	// 2. Empirical 95% CI coverage is >= 93% across all scenarios, including:
	//    - No regression (passing stratum 100%)
	//    - Hidden regression in passing stratum (passing drops to 92%)
	//    - Strong improvement in failing stratum
	//    - Stale/shifted baseline history (difference estimator must STILL be unbiased and cover!)
	type evalTruth struct {
		stratum  int
		baseline float64
		cand     float64
	}

	scenarios := []struct {
		name               string
		strataSizes        []int
		nSample            []int
		useBaselineHistory bool
		buildPopulation    func(rng *rand.Rand) []evalTruth
	}{
		{
			name:               "no_regression_binary_with_baseline_history",
			strataSizes:        []int{30, 50, 320},
			nSample:            []int{20, 25, 25},
			useBaselineHistory: true,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var pop []evalTruth
				// Stratum 0: failing (baseline 0.25, cand 0.30)
				for i := range 30 {
					b := 0.0
					if i < 8 {
						b = 1.0
					}
					c := b
					if i == 8 || i == 9 {
						c = 1.0
					}
					pop = append(pop, evalTruth{stratum: 0, baseline: b, cand: c})
				}
				// Stratum 1: uncertain (baseline 0.65, cand 0.70)
				for i := range 50 {
					b := 0.0
					if i < 32 {
						b = 1.0
					}
					c := b
					if i >= 32 && i < 35 {
						c = 1.0
					}
					pop = append(pop, evalTruth{stratum: 1, baseline: b, cand: c})
				}
				// Stratum 2: passing (baseline 1.0, cand 1.0)
				for range 320 {
					pop = append(pop, evalTruth{stratum: 2, baseline: 1.0, cand: 1.0})
				}
				return pop
			},
		},
		{
			name:               "hidden_regression_in_passing_stratum",
			strataSizes:        []int{30, 50, 320},
			nSample:            []int{20, 25, 25},
			useBaselineHistory: true,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var pop []evalTruth
				for i := range 30 {
					b := 0.0
					if i < 6 {
						b = 1.0
					}
					c := b
					if i >= 6 && i < 12 {
						c = 1.0
					}
					pop = append(pop, evalTruth{stratum: 0, baseline: b, cand: c})
				}
				for i := range 50 {
					b := 0.0
					if i < 30 {
						b = 1.0
					}
					c := b
					if i >= 30 && i < 36 {
						c = 1.0
					}
					pop = append(pop, evalTruth{stratum: 1, baseline: b, cand: c})
				}
				// 25 of 320 previously passing evals silently regressed (~7.8% regression)!
				for i := range 320 {
					c := 1.0
					if i < 25 {
						c = 0.0
					}
					pop = append(pop, evalTruth{stratum: 2, baseline: 1.0, cand: c})
				}
				return pop
			},
		},
		{
			name:               "direct_stratified_without_baseline_history",
			strataSizes:        []int{40, 60, 300},
			nSample:            []int{25, 30, 30},
			useBaselineHistory: false,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var pop []evalTruth
				for i := range 40 {
					c := 0.0
					if i < 12 {
						c = 1.0
					}
					pop = append(pop, evalTruth{stratum: 0, baseline: 0.25, cand: c})
				}
				for i := range 60 {
					c := 0.0
					if i < 42 {
						c = 1.0
					}
					pop = append(pop, evalTruth{stratum: 1, baseline: 0.65, cand: c})
				}
				for i := range 300 {
					c := 1.0
					if i < 15 {
						c = 0.0
					}
					pop = append(pop, evalTruth{stratum: 2, baseline: 1.0, cand: c})
				}
				return pop
			},
		},
		{
			name:               "stale_shifted_baseline_history_still_unbiased",
			strataSizes:        []int{50, 50, 300},
			nSample:            []int{25, 25, 30},
			useBaselineHistory: true,
			buildPopulation: func(rng *rand.Rand) []evalTruth {
				var pop []evalTruth
				// Continuous partial-credit scores where baseline history is systematically shifted
				// from the candidate truth, testing that the difference estimator stays unbiased.
				for i := range 50 {
					b := 0.1 + 0.3*float64(i)/49.0
					c := math.Min(1.0, b+0.25)
					pop = append(pop, evalTruth{stratum: 0, baseline: b, cand: c})
				}
				for i := range 50 {
					b := 0.5 + 0.4*float64(i)/49.0
					c := math.Max(0.0, b-0.15)
					pop = append(pop, evalTruth{stratum: 1, baseline: b, cand: c})
				}
				for i := range 300 {
					b := 0.90 + 0.10*float64(i)/299.0
					c := b
					if i < 20 {
						c = 0.40
					}
					pop = append(pop, evalTruth{stratum: 2, baseline: b, cand: c})
				}
				return pop
			},
		},
	}

	const trials = 1200

	for sIdx, tc := range scenarios {
		t.Run(tc.name, func(t *testing.T) {
			rng := rand.New(rand.NewSource(2026 + int64(sIdx)*101))
			pop := tc.buildPopulation(rng)

			byStratum := make([][]evalTruth, len(tc.strataSizes))
			trueCandSum := 0.0
			trueBaseSum := 0.0
			stratumBaseMeans := make([]float64, len(tc.strataSizes))
			for _, item := range pop {
				byStratum[item.stratum] = append(byStratum[item.stratum], item)
				trueCandSum += item.cand
				trueBaseSum += item.baseline
				stratumBaseMeans[item.stratum] += item.baseline
			}
			for h := range stratumBaseMeans {
				stratumBaseMeans[h] /= float64(len(byStratum[h]))
			}
			trueScore := trueCandSum / float64(len(pop))
			trueDelta := (trueCandSum - trueBaseSum) / float64(len(pop))

			var sumScoreEst, sumDeltaEst, sumNaive float64
			scoreCovered := 0
			deltaCovered := 0

			for range trials {
				inputs := make([]StratumInput, len(byStratum))
				naiveSum := 0.0
				naiveN := 0
				for h, members := range byStratum {
					n := tc.nSample[h]
					perm := rng.Perm(len(members))
					obs := make([]StratifiedEvalObservation, n)
					for i := range n {
						m := members[perm[i]]
						o := StratifiedEvalObservation{
							CandidateScore:   m.cand,
							CandidateSamples: 10,
						}
						if tc.useBaselineHistory {
							b := m.baseline
							o.BaselineScore = &b
						}
						obs[i] = o
						naiveSum += m.cand
						naiveN++
					}
					in := StratumInput{
						Name:         "stratum",
						TotalEvals:   len(members),
						Observations: obs,
					}
					if tc.useBaselineHistory {
						bm := stratumBaseMeans[h]
						in.BaselineMean = &bm
					}
					inputs[h] = in
				}

				est := EstimateStratifiedSuite(inputs, 0.95)
				sumScoreEst += est.Score.Point
				sumNaive += naiveSum / float64(naiveN)
				if est.Score.CI.Lower <= trueScore+1e-12 && trueScore <= est.Score.CI.Upper+1e-12 {
					scoreCovered++
				}
				if tc.useBaselineHistory && est.Delta != nil {
					sumDeltaEst += est.Delta.Delta
					if est.Delta.CI.Lower <= trueDelta+1e-12 && trueDelta <= est.Delta.CI.Upper+1e-12 {
						deltaCovered++
					}
				}
			}

			meanEst := sumScoreEst / float64(trials)
			meanNaive := sumNaive / float64(trials)
			scoreBias := meanEst - trueScore
			naiveBias := meanNaive - trueScore
			scoreCovRate := float64(scoreCovered) / float64(trials)

			t.Logf("trueScore=%.4f meanStrat=%.4f (bias=%+.4f) meanNaive=%.4f (naiveBias=%+.4f) scoreCov=%.3f",
				trueScore, meanEst, scoreBias, meanNaive, naiveBias, scoreCovRate)

			if math.Abs(scoreBias) > 0.01 {
				t.Errorf("stratified score estimator bias too large: %+.4f (want |bias| <= 0.01)", scoreBias)
			}
			if math.Abs(naiveBias) < 0.05 {
				t.Errorf("expected test population to demonstrate substantial naive selection bias, got %+.4f", naiveBias)
			}
			if scoreCovRate < 0.93 {
				t.Errorf("score 95%% CI empirical coverage = %.3f, want >= 0.93", scoreCovRate)
			}

			if tc.useBaselineHistory {
				meanDelta := sumDeltaEst / float64(trials)
				deltaBias := meanDelta - trueDelta
				deltaCovRate := float64(deltaCovered) / float64(trials)
				t.Logf("trueDelta=%+.4f meanDelta=%+.4f (bias=%+.4f) deltaCov=%.3f",
					trueDelta, meanDelta, deltaBias, deltaCovRate)
				if math.Abs(deltaBias) > 0.01 {
					t.Errorf("stratified delta estimator bias too large: %+.4f (want |bias| <= 0.01)", deltaBias)
				}
				if deltaCovRate < 0.93 {
					t.Errorf("delta 95%% CI empirical coverage = %.3f, want >= 0.93", deltaCovRate)
				}
			}
		})
	}
}
