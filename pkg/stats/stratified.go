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

import "math"

// StratifiedEvalObservation represents one evaluated eval within a stratum.
type StratifiedEvalObservation struct {
	// ID is the optional eval identifier.
	ID string `json:"id,omitempty"`

	// CandidateScore is the observed score or success rate in [0, 1] for the candidate.
	CandidateScore float64 `json:"candidateScore"`

	// CandidateSamples is the number of samples evaluated for the candidate (defaults to 1 when <= 0).
	CandidateSamples int `json:"candidateSamples,omitempty"`

	// CandidateCI is the optional within-eval confidence interval for CandidateScore.
	CandidateCI *Interval `json:"candidateCI,omitempty"`

	// BaselineScore is the optional paired or historical baseline score in [0, 1] for this eval.
	BaselineScore *float64 `json:"baselineScore,omitempty"`

	// BaselineSamples is the optional number of baseline samples evaluated for this eval.
	BaselineSamples int `json:"baselineSamples,omitempty"`

	// BaselineCI is the optional within-eval confidence interval for BaselineScore.
	BaselineCI *Interval `json:"baselineCI,omitempty"`

	// DeltaCI is the optional within-eval paired delta confidence interval for (CandidateScore - BaselineScore).
	DeltaCI *Interval `json:"deltaCI,omitempty"`
}

// StratumInput describes one mutually exclusive stratum of the full eval suite.
type StratumInput struct {
	// Name identifies the stratum (for example, "failing", "uncertain", "unseen", or "passing").
	Name string `json:"name"`

	// TotalEvals is the total number of evals belonging to this stratum across the full suite.
	TotalEvals int `json:"totalEvals"`

	// BaselineMean is the optional known mean baseline score across all TotalEvals in this stratum.
	// When set and every observation in Observations provides BaselineScore from the same baseline
	// population, the stratified difference estimator (BaselineMean + mean(candidate - baseline))
	// is used to reduce variance while remaining design-unbiased.
	BaselineMean *float64 `json:"baselineMean,omitempty"`

	// Observations lists the evaluated evals drawn from this stratum.
	Observations []StratifiedEvalObservation `json:"observations,omitempty"`
}

// StratumSummary summarizes the contribution of one stratum to a StratifiedSuiteEstimate.
type StratumSummary struct {
	Name              string   `json:"name"`
	TotalEvals        int      `json:"totalEvals"`
	EvaluatedEvals    int      `json:"evaluatedEvals"`
	Weight            float64  `json:"weight"`
	CandidateMean     *float64 `json:"candidateMean,omitempty"`
	BaselineMean      *float64 `json:"baselineMean,omitempty"`
	DeltaMean         *float64 `json:"deltaMean,omitempty"`
	UsedDifferenceEst bool     `json:"usedDifferenceEstimator,omitempty"`
}

// StratifiedSuiteEstimate holds an unbiased estimated full-suite score (and optional baseline score
// and delta) with honest two-sided confidence intervals modeled from a stratified eval subset.
type StratifiedSuiteEstimate struct {
	// Score is the estimated full-suite candidate score and confidence interval in [0, 1].
	Score Estimate `json:"score"`

	// BaselineScore is the estimated full-suite baseline score when baseline information is available.
	BaselineScore *Estimate `json:"baselineScore,omitempty"`

	// Delta is the estimated full-suite score delta (candidate - baseline) and confidence interval in [-1, 1]
	// when paired or historical baseline scores are available for every covered stratum.
	Delta *DeltaEstimate `json:"delta,omitempty"`

	// EvaluatedEvals is the total number of evaluated evals across all strata.
	EvaluatedEvals int `json:"evaluatedEvals"`

	// TotalEvals is the total number of evals in the full suite.
	TotalEvals int `json:"totalEvals"`

	// Coverage is EvaluatedEvals / TotalEvals in [0, 1].
	Coverage float64 `json:"coverage"`

	// IsSubset is true when EvaluatedEvals < TotalEvals.
	IsSubset bool `json:"isSubset"`

	// HasFullStrataCoverage is true when every non-empty stratum has at least one evaluated eval.
	HasFullStrataCoverage bool `json:"hasFullStrataCoverage"`

	// UsedBaselineHistory is true when at least one stratum used BaselineMean in the difference estimator.
	UsedBaselineHistory bool `json:"usedBaselineHistory"`

	// Strata records per-stratum weights, coverage, and observed means.
	Strata []StratumSummary `json:"strata,omitempty"`
}

// EstimateStratifiedSuite computes an unbiased estimated full-suite candidate score
// (and optional baseline score and delta) with honest two-sided confidence intervals
// from a stratified subset of evals.
//
// Methodology:
//   - Point estimates combine stratum means using exact finite-population weights W_h = N_h / N.
//     When a stratum supplies BaselineMean across all N_h evals and every evaluated eval supplies
//     its matching BaselineScore, the design-unbiased stratified difference estimator
//     BaselineMean + mean(candidate - baseline) is used to reduce variance without introducing bias.
//   - Confidence intervals combine within-stratum between-eval and within-eval uncertainty via
//     Cochran's two-stage finite-population identity:
//     var_h = (1 - n_h/N_h) * var_between + (n_h/N_h) * var_within,
//     using asymmetric Wilson/MOVER half-widths so boundary strata (e.g., 10/10 passing) never
//     collapse to a degenerate zero-width interval.
//   - Uncovered strata (n_h = 0, N_h > 0) contribute conservative linear Manski bounds so the CI
//     never understates epistemic uncertainty about unsampled strata.
func EstimateStratifiedSuite(strata []StratumInput, confidence float64) StratifiedSuiteEstimate {
	if confidence <= 0 || confidence >= 1 {
		confidence = DefaultConfidence
	}

	type normalizedStratum struct {
		name         string
		totalEvals   int
		baselineMean *float64
		observations []StratifiedEvalObservation
	}

	normalized := make([]normalizedStratum, 0, len(strata))
	totalEvals := 0
	evaluatedEvals := 0
	for _, stratum := range strata {
		nObs := len(stratum.Observations)
		nTotal := stratum.TotalEvals
		if nTotal <= 0 && nObs == 0 {
			continue
		}
		if nTotal < nObs {
			nTotal = nObs
		}
		var baseMean *float64
		if stratum.BaselineMean != nil && !math.IsNaN(*stratum.BaselineMean) {
			clamped := clampScore(*stratum.BaselineMean)
			baseMean = &clamped
		}
		normalized = append(normalized, normalizedStratum{
			name:         stratum.Name,
			totalEvals:   nTotal,
			baselineMean: baseMean,
			observations: stratum.Observations,
		})
		totalEvals += nTotal
		evaluatedEvals += nObs
	}

	if totalEvals == 0 {
		return StratifiedSuiteEstimate{
			Score: Estimate{
				Point:      0.0,
				CI:         Interval{Lower: 0.0, Upper: 1.0},
				Confidence: confidence,
				N:          0,
				Method:     "stratified-wilson",
			},
		}
	}

	hasFullStrataCoverage := true
	usedBaselineHistory := false

	canComputeDelta := evaluatedEvals > 0
	canComputeBaseline := false
	baselineComplete := true

	for _, stratum := range normalized {
		nObs := len(stratum.observations)
		if nObs == 0 {
			hasFullStrataCoverage = false
			if stratum.baselineMean != nil {
				canComputeBaseline = true
			} else {
				baselineComplete = false
			}
			continue
		}
		allHaveBaseline := true
		for _, obs := range stratum.observations {
			if obs.BaselineScore == nil || math.IsNaN(*obs.BaselineScore) {
				allHaveBaseline = false
				break
			}
		}
		if !allHaveBaseline {
			canComputeDelta = false
			if stratum.baselineMean == nil {
				baselineComplete = false
			} else {
				canComputeBaseline = true
			}
		} else {
			canComputeBaseline = true
		}
	}
	canComputeBaseline = canComputeBaseline && baselineComplete

	var (
		scorePoint          float64
		scoreCoveredLowerSq float64
		scoreCoveredUpperSq float64
		scoreUncoveredLower float64
		scoreUncoveredUpper float64

		basePoint          float64
		baseCoveredLowerSq float64
		baseCoveredUpperSq float64
		baseUncoveredLower float64
		baseUncoveredUpper float64

		deltaPoint          float64
		deltaCoveredLowerSq float64
		deltaCoveredUpperSq float64
		deltaUncoveredLower float64
		deltaUncoveredUpper float64
	)

	summaries := make([]StratumSummary, 0, len(normalized))

	for _, stratum := range normalized {
		nTotal := stratum.totalEvals
		nObs := len(stratum.observations)
		weight := float64(nTotal) / float64(totalEvals)
		fpc := 1.0 - float64(nObs)/float64(nTotal)

		summary := StratumSummary{
			Name:           stratum.name,
			TotalEvals:     nTotal,
			EvaluatedEvals: nObs,
			Weight:         weight,
		}
		if stratum.baselineMean != nil {
			b := *stratum.baselineMean
			summary.BaselineMean = &b
		}

		if nObs == 0 {
			if stratum.baselineMean != nil {
				anchor := *stratum.baselineMean
				scorePoint += weight * anchor
				scoreUncoveredLower += weight * anchor
				scoreUncoveredUpper += weight * (1.0 - anchor)
				if canComputeBaseline {
					basePoint += weight * anchor
				}
				if canComputeDelta {
					deltaUncoveredLower += weight * anchor
					deltaUncoveredUpper += weight * (1.0 - anchor)
				}
			} else {
				scorePoint += weight * 0.5
				scoreUncoveredLower += weight * 0.5
				scoreUncoveredUpper += weight * 0.5
				if canComputeDelta {
					deltaUncoveredLower += weight
					deltaUncoveredUpper += weight
				}
			}
			summaries = append(summaries, summary)
			continue
		}

		candSum := 0.0
		baseSum := 0.0
		allHaveBaseline := true
		for _, obs := range stratum.observations {
			candSum += clampScore(obs.CandidateScore)
			if obs.BaselineScore == nil || math.IsNaN(*obs.BaselineScore) {
				allHaveBaseline = false
			} else {
				baseSum += clampScore(*obs.BaselineScore)
			}
		}
		candMean := candSum / float64(nObs)
		candMeanCopy := candMean
		summary.CandidateMean = &candMeanCopy

		candWithinLower, candWithinUpper := stratifiedScoreWithinHalfWidths(stratum.observations, candMean, confidence)

		var diffs []float64
		var meanDiff float64
		if allHaveBaseline {
			diffs = make([]float64, nObs)
			diffSum := 0.0
			for i, obs := range stratum.observations {
				d := clampScore(obs.CandidateScore) - clampScore(*obs.BaselineScore)
				diffs[i] = d
				diffSum += d
			}
			meanDiff = diffSum / float64(nObs)
			deltaMeanCopy := meanDiff
			summary.DeltaMean = &deltaMeanCopy
			if summary.BaselineMean == nil {
				observedBaseMean := baseSum / float64(nObs)
				summary.BaselineMean = &observedBaseMean
			}
		}

		if stratum.baselineMean != nil && allHaveBaseline {
			usedBaselineHistory = true
			summary.UsedDifferenceEst = true
			baseMean := *stratum.baselineMean
			scorePoint += weight * (baseMean + meanDiff)

			diffBetweenLower, diffBetweenUpper := stratifiedDiffBetweenHalfWidths(diffs, &baseMean, confidence)
			lowerSq := fpc*diffBetweenLower*diffBetweenLower + (1.0-fpc)*candWithinLower*candWithinLower
			upperSq := fpc*diffBetweenUpper*diffBetweenUpper + (1.0-fpc)*candWithinUpper*candWithinUpper
			scoreCoveredLowerSq += weight * weight * lowerSq
			scoreCoveredUpperSq += weight * weight * upperSq
		} else {
			scorePoint += weight * candMean
			betweenEst := proportionRateFloat(candMean, float64(nObs), confidence)
			betweenLower := candMean - betweenEst.CI.Lower
			betweenUpper := betweenEst.CI.Upper - candMean
			lowerSq := fpc*betweenLower*betweenLower + (1.0-fpc)*candWithinLower*candWithinLower
			upperSq := fpc*betweenUpper*betweenUpper + (1.0-fpc)*candWithinUpper*candWithinUpper
			scoreCoveredLowerSq += weight * weight * lowerSq
			scoreCoveredUpperSq += weight * weight * upperSq
		}

		if canComputeBaseline {
			if stratum.baselineMean != nil {
				basePoint += weight * (*stratum.baselineMean)
			} else if allHaveBaseline {
				obsBaseMean := baseSum / float64(nObs)
				basePoint += weight * obsBaseMean
				baseBetweenEst := proportionRateFloat(obsBaseMean, float64(nObs), confidence)
				baseBetweenLower := obsBaseMean - baseBetweenEst.CI.Lower
				baseBetweenUpper := baseBetweenEst.CI.Upper - obsBaseMean
				baseWithinLower, baseWithinUpper := stratifiedBaselineWithinHalfWidths(stratum.observations, obsBaseMean, confidence)
				lowerSq := fpc*baseBetweenLower*baseBetweenLower + (1.0-fpc)*baseWithinLower*baseWithinLower
				upperSq := fpc*baseBetweenUpper*baseBetweenUpper + (1.0-fpc)*baseWithinUpper*baseWithinUpper
				baseCoveredLowerSq += weight * weight * lowerSq
				baseCoveredUpperSq += weight * weight * upperSq
			}
		}

		if canComputeDelta && allHaveBaseline {
			deltaPoint += weight * meanDiff
			diffBetweenLower, diffBetweenUpper := stratifiedDiffBetweenHalfWidths(diffs, stratum.baselineMean, confidence)
			diffWithinLower, diffWithinUpper := stratifiedDeltaWithinHalfWidths(stratum.observations, diffs, candMean, stratum.baselineMean, confidence)
			lowerSq := fpc*diffBetweenLower*diffBetweenLower + (1.0-fpc)*diffWithinLower*diffWithinLower
			upperSq := fpc*diffBetweenUpper*diffBetweenUpper + (1.0-fpc)*diffWithinUpper*diffWithinUpper
			deltaCoveredLowerSq += weight * weight * lowerSq
			deltaCoveredUpperSq += weight * weight * upperSq
		}

		summaries = append(summaries, summary)
	}

	scoreMethod := "stratified-wilson"
	if usedBaselineHistory {
		scoreMethod = "stratified-difference"
	}

	scoreLowerMargin := math.Sqrt(scoreCoveredLowerSq) + scoreUncoveredLower
	scoreUpperMargin := math.Sqrt(scoreCoveredUpperSq) + scoreUncoveredUpper
	clampedScorePoint := clampScore(scorePoint)
	scoreEstimate := Estimate{
		Point: clampedScorePoint,
		CI: Interval{
			Lower: clampScore(scorePoint - scoreLowerMargin),
			Upper: clampScore(scorePoint + scoreUpperMargin),
		},
		Confidence: confidence,
		N:          evaluatedEvals,
		Method:     scoreMethod,
	}

	result := StratifiedSuiteEstimate{
		Score:                 scoreEstimate,
		EvaluatedEvals:        evaluatedEvals,
		TotalEvals:            totalEvals,
		Coverage:              float64(evaluatedEvals) / float64(totalEvals),
		IsSubset:              evaluatedEvals < totalEvals,
		HasFullStrataCoverage: hasFullStrataCoverage,
		UsedBaselineHistory:   usedBaselineHistory,
		Strata:                summaries,
	}

	if canComputeBaseline {
		baseLowerMargin := math.Sqrt(baseCoveredLowerSq) + baseUncoveredLower
		baseUpperMargin := math.Sqrt(baseCoveredUpperSq) + baseUncoveredUpper
		clampedBasePoint := clampScore(basePoint)
		baseEst := Estimate{
			Point: clampedBasePoint,
			CI: Interval{
				Lower: clampScore(basePoint - baseLowerMargin),
				Upper: clampScore(basePoint + baseUpperMargin),
			},
			Confidence: confidence,
			N:          evaluatedEvals,
			Method:     "stratified-wilson",
		}
		result.BaselineScore = &baseEst
	}

	if canComputeDelta {
		deltaLowerMargin := math.Sqrt(deltaCoveredLowerSq) + deltaUncoveredLower
		deltaUpperMargin := math.Sqrt(deltaCoveredUpperSq) + deltaUncoveredUpper
		clampedDelta := clampDelta(deltaPoint)
		deltaEst := DeltaEstimate{
			Delta: clampedDelta,
			CI: Interval{
				Lower: clampDelta(deltaPoint - deltaLowerMargin),
				Upper: clampDelta(deltaPoint + deltaUpperMargin),
			},
			Confidence: confidence,
			Method:     "stratified-paired",
		}
		result.Delta = &deltaEst
	}

	return result
}

func stratifiedScoreWithinHalfWidths(observations []StratifiedEvalObservation, meanScore, confidence float64) (float64, float64) {
	n := len(observations)
	if n == 0 {
		return 0, 0
	}
	allHaveCI := true
	for _, obs := range observations {
		if obs.CandidateCI == nil {
			allHaveCI = false
			break
		}
	}
	if allHaveCI {
		lowerSq, upperSq := 0.0, 0.0
		for _, obs := range observations {
			score := clampScore(obs.CandidateScore)
			l := math.Max(0, score-clampScore(obs.CandidateCI.Lower))
			u := math.Max(0, clampScore(obs.CandidateCI.Upper)-score)
			lowerSq += l * l
			upperSq += u * u
		}
		invN := 1.0 / float64(n)
		return math.Sqrt(lowerSq) * invN, math.Sqrt(upperSq) * invN
	}

	effectiveSamples := kishEffectiveSampleCount(observations, func(obs StratifiedEvalObservation) int {
		return obs.CandidateSamples
	})
	est := proportionRateFloat(meanScore, effectiveSamples, confidence)
	return meanScore - est.CI.Lower, est.CI.Upper - meanScore
}

func stratifiedBaselineWithinHalfWidths(observations []StratifiedEvalObservation, meanScore, confidence float64) (float64, float64) {
	n := len(observations)
	if n == 0 {
		return 0, 0
	}
	allHaveCI := true
	for _, obs := range observations {
		if obs.BaselineCI == nil {
			allHaveCI = false
			break
		}
	}
	if allHaveCI {
		lowerSq, upperSq := 0.0, 0.0
		for _, obs := range observations {
			score := clampScore(*obs.BaselineScore)
			l := math.Max(0, score-clampScore(obs.BaselineCI.Lower))
			u := math.Max(0, clampScore(obs.BaselineCI.Upper)-score)
			lowerSq += l * l
			upperSq += u * u
		}
		invN := 1.0 / float64(n)
		return math.Sqrt(lowerSq) * invN, math.Sqrt(upperSq) * invN
	}

	effectiveSamples := kishEffectiveSampleCount(observations, func(obs StratifiedEvalObservation) int {
		return obs.BaselineSamples
	})
	est := proportionRateFloat(meanScore, effectiveSamples, confidence)
	return meanScore - est.CI.Lower, est.CI.Upper - meanScore
}

func stratifiedDeltaWithinHalfWidths(
	observations []StratifiedEvalObservation,
	diffs []float64,
	candMean float64,
	baselineMean *float64,
	confidence float64,
) (float64, float64) {
	n := len(observations)
	if n == 0 {
		return 0, 0
	}
	allHaveDeltaCI := true
	for _, obs := range observations {
		if obs.DeltaCI == nil {
			allHaveDeltaCI = false
			break
		}
	}
	if allHaveDeltaCI {
		lowerSq, upperSq := 0.0, 0.0
		for i, obs := range observations {
			d := diffs[i]
			l := math.Max(0, d-clampDelta(obs.DeltaCI.Lower))
			u := math.Max(0, clampDelta(obs.DeltaCI.Upper)-d)
			lowerSq += l * l
			upperSq += u * u
		}
		invN := 1.0 / float64(n)
		return math.Sqrt(lowerSq) * invN, math.Sqrt(upperSq) * invN
	}

	anyBaselineSamples := false
	for _, obs := range observations {
		if obs.BaselineSamples > 0 {
			anyBaselineSamples = true
			break
		}
	}
	if !anyBaselineSamples {
		// Comparing against fixed historical baseline: within-eval uncertainty comes from candidate sampling.
		return stratifiedScoreWithinHalfWidths(observations, candMean, confidence)
	}

	effectivePairs := kishEffectiveSampleCount(observations, func(obs StratifiedEvalObservation) int {
		candSamples := max(obs.CandidateSamples, 1)
		if obs.BaselineSamples > 0 {
			return min(candSamples, obs.BaselineSamples)
		}
		return candSamples
	})
	return gainLossWilsonHalfWidths(diffs, effectivePairs, baselineMean, confidence)
}

func stratifiedDiffBetweenHalfWidths(diffs []float64, baselineMean *float64, confidence float64) (float64, float64) {
	n := len(diffs)
	if n == 0 {
		return 0, 0
	}

	wilsonLower, wilsonUpper := gainLossWilsonHalfWidths(diffs, float64(n), baselineMean, confidence)

	empHalf := 0.0
	if n >= 2 {
		mean := 0.0
		for _, d := range diffs {
			mean += d
		}
		mean /= float64(n)
		sumSq := 0.0
		for _, d := range diffs {
			delta := d - mean
			sumSq += delta * delta
		}
		variance := sumSq / float64(n-1)
		z := NormalQuantile((1.0 + confidence) / 2.0)
		empHalf = z * math.Sqrt(variance/float64(n))
	}

	return math.Max(empHalf, wilsonLower), math.Max(empHalf, wilsonUpper)
}

func gainLossWilsonHalfWidths(diffs []float64, effectiveN float64, baselineMean *float64, confidence float64) (float64, float64) {
	n := len(diffs)
	if n == 0 || effectiveN <= 0 {
		return 0, 0
	}
	gainSum, lossSum := 0.0, 0.0
	for _, d := range diffs {
		if d > 0 {
			gainSum += d
		} else if d < 0 {
			lossSum += -d
		}
	}
	meanGain := gainSum / float64(n)
	meanLoss := lossSum / float64(n)

	gainEst := proportionRateFloat(meanGain, effectiveN, confidence)
	lossEst := proportionRateFloat(meanLoss, effectiveN, confidence)

	gainUpper := gainEst.CI.Upper
	lossUpper := lossEst.CI.Upper
	if baselineMean != nil {
		base := clampScore(*baselineMean)
		maxGain := math.Max(meanGain, 1.0-base)
		maxLoss := math.Max(meanLoss, base)
		gainUpper = math.Min(gainUpper, maxGain)
		lossUpper = math.Min(lossUpper, maxLoss)
	}

	lower := math.Hypot(math.Max(0, meanGain-gainEst.CI.Lower), math.Max(0, lossUpper-meanLoss))
	upper := math.Hypot(math.Max(0, gainUpper-meanGain), math.Max(0, meanLoss-lossEst.CI.Lower))
	return lower, upper
}

func kishEffectiveSampleCount(observations []StratifiedEvalObservation, sampleCount func(StratifiedEvalObservation) int) float64 {
	n := len(observations)
	if n == 0 {
		return 0
	}
	invSum := 0.0
	for _, obs := range observations {
		m := sampleCount(obs)
		if m <= 0 {
			m = 1
		}
		invSum += 1.0 / float64(m)
	}
	if invSum <= 0 {
		return float64(n)
	}
	return float64(n*n) / invSum
}

// proportionRateFloat computes the Wilson score interval for a rate in [0, 1] with a continuous
// effective sample count n > 0.
func proportionRateFloat(rate, n, confidence float64) Estimate {
	if confidence <= 0 || confidence >= 1 {
		confidence = DefaultConfidence
	}
	if n <= 0 || math.IsNaN(n) {
		return Estimate{
			Point:      0.0,
			CI:         Interval{Lower: 0.0, Upper: 1.0},
			Confidence: confidence,
			N:          0,
			Method:     "wilson",
		}
	}

	clampedRate := clampScore(rate)
	z := NormalQuantile((1.0 + confidence) / 2.0)
	z2 := z * z

	denom := 1.0 + z2/n
	center := (clampedRate + z2/(2.0*n)) / denom
	margin := (z / denom) * math.Sqrt(clampedRate*(1.0-clampedRate)/n+z2/(4.0*n*n))

	return Estimate{
		Point: clampedRate,
		CI: Interval{
			Lower: clampScore(center - margin),
			Upper: clampScore(center + margin),
		},
		Confidence: confidence,
		N:          int(math.Round(n)),
		Method:     "wilson",
	}
}

func clampScore(value float64) float64 {
	if math.IsNaN(value) || value < 0.0 {
		return 0.0
	}
	if value > 1.0 {
		return 1.0
	}
	return value
}

func clampDelta(value float64) float64 {
	if math.IsNaN(value) {
		return 0.0
	}
	if value < -1.0 {
		return -1.0
	}
	if value > 1.0 {
		return 1.0
	}
	return value
}
