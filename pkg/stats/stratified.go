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
	Name                    string   `json:"name"`
	TotalEvals              int      `json:"totalEvals"`
	EvaluatedEvals          int      `json:"evaluatedEvals"`
	Weight                  float64  `json:"weight"`
	CandidateMean           *float64 `json:"candidateMean,omitempty"`
	BaselineMean            *float64 `json:"baselineMean,omitempty"`
	DeltaMean               *float64 `json:"deltaMean,omitempty"`
	UsedDifferenceEstimator bool     `json:"usedDifferenceEstimator,omitempty"`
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

type normalizedStratum struct {
	name         string
	totalEvals   int
	baselineMean *float64
	observations []StratifiedEvalObservation
}

type stratifiedAccumulator struct {
	confidence            float64
	totalEvals            int
	evaluatedEvals        int
	hasFullStrataCoverage bool
	usedBaselineHistory   bool
	canComputeBaseline    bool
	canComputeDelta       bool

	scorePoint          float64
	scoreCoveredLowerSq float64
	scoreCoveredUpperSq float64
	scoreUncoveredLower float64
	scoreUncoveredUpper float64

	baselinePoint          float64
	baselineCoveredLowerSq float64
	baselineCoveredUpperSq float64
	baselineUncoveredLower float64
	baselineUncoveredUpper float64

	deltaPoint          float64
	deltaCoveredLowerSq float64
	deltaCoveredUpperSq float64
	deltaUncoveredLower float64
	deltaUncoveredUpper float64

	summaries []StratumSummary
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
	if !isFinite(confidence) || confidence <= 0 || confidence >= 1 {
		confidence = DefaultConfidence
	}

	normalized, totalEvals, evaluatedEvals := normalizeStratifiedInputs(strata)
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

	hasFullStrataCoverage, canComputeBaseline, canComputeDelta := determineBaselineAndDeltaSupport(normalized, evaluatedEvals)
	accumulator := stratifiedAccumulator{
		confidence:            confidence,
		totalEvals:            totalEvals,
		evaluatedEvals:        evaluatedEvals,
		hasFullStrataCoverage: hasFullStrataCoverage,
		canComputeBaseline:    canComputeBaseline,
		canComputeDelta:       canComputeDelta,
		summaries:             make([]StratumSummary, 0, len(normalized)),
	}

	for _, stratum := range normalized {
		if len(stratum.observations) == 0 {
			accumulator.accumulateUncoveredStratum(stratum)
		} else {
			accumulator.accumulateCoveredStratum(stratum)
		}
	}

	return accumulator.buildEstimate()
}

func normalizeStratifiedInputs(strata []StratumInput) ([]normalizedStratum, int, int) {
	normalized := make([]normalizedStratum, 0, len(strata))
	totalEvals := 0
	evaluatedEvals := 0

	for _, stratum := range strata {
		observedCount := len(stratum.Observations)
		totalCount := stratum.TotalEvals
		if totalCount <= 0 && observedCount == 0 {
			continue
		}
		if totalCount < observedCount {
			totalCount = observedCount
		}
		var baselineMean *float64
		if stratum.BaselineMean != nil && isFinite(*stratum.BaselineMean) {
			clamped := clampScore(*stratum.BaselineMean)
			baselineMean = &clamped
		}
		normalized = append(normalized, normalizedStratum{
			name:         stratum.Name,
			totalEvals:   totalCount,
			baselineMean: baselineMean,
			observations: stratum.Observations,
		})
		totalEvals += totalCount
		evaluatedEvals += observedCount
	}

	return normalized, totalEvals, evaluatedEvals
}

func determineBaselineAndDeltaSupport(strata []normalizedStratum, evaluatedEvals int) (bool, bool, bool) {
	hasFullStrataCoverage := true
	canComputeDelta := evaluatedEvals > 0
	anyBaseline := false
	baselineComplete := true

	for _, stratum := range strata {
		if len(stratum.observations) == 0 {
			hasFullStrataCoverage = false
			if stratum.baselineMean != nil {
				anyBaseline = true
			} else {
				baselineComplete = false
			}
			continue
		}

		if allObservationsHaveBaseline(stratum.observations) {
			anyBaseline = true
			continue
		}
		canComputeDelta = false
		if stratum.baselineMean != nil {
			anyBaseline = true
		} else {
			baselineComplete = false
		}
	}

	return hasFullStrataCoverage, anyBaseline && baselineComplete, canComputeDelta
}

func allObservationsHaveBaseline(observations []StratifiedEvalObservation) bool {
	for _, observation := range observations {
		if observation.BaselineScore == nil || !isFinite(*observation.BaselineScore) {
			return false
		}
	}
	return len(observations) > 0
}

func (acc *stratifiedAccumulator) accumulateUncoveredStratum(stratum normalizedStratum) {
	weight := float64(stratum.totalEvals) / float64(acc.totalEvals)
	summary := StratumSummary{
		Name:           stratum.name,
		TotalEvals:     stratum.totalEvals,
		EvaluatedEvals: 0,
		Weight:         weight,
	}

	if stratum.baselineMean != nil {
		anchor := *stratum.baselineMean
		summary.BaselineMean = &anchor
		acc.scorePoint += weight * anchor
		acc.scoreUncoveredLower += weight * anchor
		acc.scoreUncoveredUpper += weight * (1.0 - anchor)
		if acc.canComputeBaseline {
			acc.baselinePoint += weight * anchor
		}
		if acc.canComputeDelta {
			acc.deltaUncoveredLower += weight * anchor
			acc.deltaUncoveredUpper += weight * (1.0 - anchor)
		}
	} else {
		acc.scorePoint += weight * 0.5
		acc.scoreUncoveredLower += weight * 0.5
		acc.scoreUncoveredUpper += weight * 0.5
		if acc.canComputeDelta {
			acc.deltaUncoveredLower += weight
			acc.deltaUncoveredUpper += weight
		}
	}

	acc.summaries = append(acc.summaries, summary)
}

func (acc *stratifiedAccumulator) accumulateCoveredStratum(stratum normalizedStratum) {
	totalCount := stratum.totalEvals
	observedCount := len(stratum.observations)
	weight := float64(totalCount) / float64(acc.totalEvals)
	finitePopulationCorrection := 1.0 - float64(observedCount)/float64(totalCount)

	summary := StratumSummary{
		Name:           stratum.name,
		TotalEvals:     totalCount,
		EvaluatedEvals: observedCount,
		Weight:         weight,
	}
	if stratum.baselineMean != nil {
		baselineMeanCopy := *stratum.baselineMean
		summary.BaselineMean = &baselineMeanCopy
	}

	candidateSum := 0.0
	baselineSum := 0.0
	allHaveBaseline := true
	for _, observation := range stratum.observations {
		candidateSum += clampScore(observation.CandidateScore)
		if observation.BaselineScore == nil || !isFinite(*observation.BaselineScore) {
			allHaveBaseline = false
		} else {
			baselineSum += clampScore(*observation.BaselineScore)
		}
	}

	candidateMean := candidateSum / float64(observedCount)
	candidateMeanCopy := candidateMean
	summary.CandidateMean = &candidateMeanCopy

	candidateWithinLower, candidateWithinUpper := stratifiedScoreWithinHalfWidths(stratum.observations, candidateMean, acc.confidence)

	var differences []float64
	var meanDifference float64
	if allHaveBaseline {
		differences, meanDifference = computeObservationDifferences(stratum.observations)
		deltaMeanCopy := meanDifference
		summary.DeltaMean = &deltaMeanCopy
		if summary.BaselineMean == nil {
			observedBaselineMean := baselineSum / float64(observedCount)
			summary.BaselineMean = &observedBaselineMean
		}
	}

	if stratum.baselineMean != nil && allHaveBaseline {
		acc.usedBaselineHistory = true
		summary.UsedDifferenceEstimator = true
		baselineMean := *stratum.baselineMean
		acc.scorePoint += weight * (baselineMean + meanDifference)

		diffBetweenLower, diffBetweenUpper := stratifiedDifferenceBetweenHalfWidths(differences, &baselineMean, acc.confidence)
		lowerSq, upperSq := combineTwoStageHalfWidths(finitePopulationCorrection, diffBetweenLower, diffBetweenUpper, candidateWithinLower, candidateWithinUpper)
		acc.scoreCoveredLowerSq += weight * weight * lowerSq
		acc.scoreCoveredUpperSq += weight * weight * upperSq
	} else {
		acc.scorePoint += weight * candidateMean
		betweenEstimate := proportionRateFloat(candidateMean, float64(observedCount), acc.confidence)
		betweenLower := candidateMean - betweenEstimate.CI.Lower
		betweenUpper := betweenEstimate.CI.Upper - candidateMean
		lowerSq, upperSq := combineTwoStageHalfWidths(finitePopulationCorrection, betweenLower, betweenUpper, candidateWithinLower, candidateWithinUpper)
		acc.scoreCoveredLowerSq += weight * weight * lowerSq
		acc.scoreCoveredUpperSq += weight * weight * upperSq
	}

	if acc.canComputeBaseline {
		if stratum.baselineMean != nil {
			acc.baselinePoint += weight * (*stratum.baselineMean)
		} else if allHaveBaseline {
			observedBaselineMean := baselineSum / float64(observedCount)
			acc.baselinePoint += weight * observedBaselineMean
			baseBetweenEstimate := proportionRateFloat(observedBaselineMean, float64(observedCount), acc.confidence)
			baseBetweenLower := observedBaselineMean - baseBetweenEstimate.CI.Lower
			baseBetweenUpper := baseBetweenEstimate.CI.Upper - observedBaselineMean
			baseWithinLower, baseWithinUpper := stratifiedBaselineWithinHalfWidths(stratum.observations, observedBaselineMean, acc.confidence)
			lowerSq, upperSq := combineTwoStageHalfWidths(finitePopulationCorrection, baseBetweenLower, baseBetweenUpper, baseWithinLower, baseWithinUpper)
			acc.baselineCoveredLowerSq += weight * weight * lowerSq
			acc.baselineCoveredUpperSq += weight * weight * upperSq
		}
	}

	if acc.canComputeDelta && allHaveBaseline {
		acc.deltaPoint += weight * meanDifference
		diffBetweenLower, diffBetweenUpper := stratifiedDifferenceBetweenHalfWidths(differences, stratum.baselineMean, acc.confidence)
		diffWithinLower, diffWithinUpper := stratifiedDeltaWithinHalfWidths(stratum.observations, differences, candidateMean, stratum.baselineMean, acc.confidence)
		lowerSq, upperSq := combineTwoStageHalfWidths(finitePopulationCorrection, diffBetweenLower, diffBetweenUpper, diffWithinLower, diffWithinUpper)
		acc.deltaCoveredLowerSq += weight * weight * lowerSq
		acc.deltaCoveredUpperSq += weight * weight * upperSq
	}

	acc.summaries = append(acc.summaries, summary)
}

func (acc *stratifiedAccumulator) buildEstimate() StratifiedSuiteEstimate {
	scoreMethod := "stratified-wilson"
	if acc.usedBaselineHistory {
		scoreMethod = "stratified-difference"
	}

	scoreLowerMargin := math.Sqrt(acc.scoreCoveredLowerSq) + acc.scoreUncoveredLower
	scoreUpperMargin := math.Sqrt(acc.scoreCoveredUpperSq) + acc.scoreUncoveredUpper
	clampedScorePoint := clampScore(acc.scorePoint)

	result := StratifiedSuiteEstimate{
		Score: Estimate{
			Point: clampedScorePoint,
			CI: Interval{
				Lower: clampScore(clampedScorePoint - scoreLowerMargin),
				Upper: clampScore(clampedScorePoint + scoreUpperMargin),
			},
			Confidence: acc.confidence,
			N:          acc.evaluatedEvals,
			Method:     scoreMethod,
		},
		EvaluatedEvals:        acc.evaluatedEvals,
		TotalEvals:            acc.totalEvals,
		Coverage:              float64(acc.evaluatedEvals) / float64(acc.totalEvals),
		IsSubset:              acc.evaluatedEvals < acc.totalEvals,
		HasFullStrataCoverage: acc.hasFullStrataCoverage,
		UsedBaselineHistory:   acc.usedBaselineHistory,
		Strata:                acc.summaries,
	}

	if acc.canComputeBaseline {
		baselineLowerMargin := math.Sqrt(acc.baselineCoveredLowerSq) + acc.baselineUncoveredLower
		baselineUpperMargin := math.Sqrt(acc.baselineCoveredUpperSq) + acc.baselineUncoveredUpper
		clampedBaselinePoint := clampScore(acc.baselinePoint)
		baselineEstimate := Estimate{
			Point: clampedBaselinePoint,
			CI: Interval{
				Lower: clampScore(clampedBaselinePoint - baselineLowerMargin),
				Upper: clampScore(clampedBaselinePoint + baselineUpperMargin),
			},
			Confidence: acc.confidence,
			N:          acc.evaluatedEvals,
			Method:     "stratified-wilson",
		}
		result.BaselineScore = &baselineEstimate
	}

	if acc.canComputeDelta {
		deltaLowerMargin := math.Sqrt(acc.deltaCoveredLowerSq) + acc.deltaUncoveredLower
		deltaUpperMargin := math.Sqrt(acc.deltaCoveredUpperSq) + acc.deltaUncoveredUpper
		clampedDelta := clampDelta(acc.deltaPoint)
		deltaEstimate := DeltaEstimate{
			Delta: clampedDelta,
			CI: Interval{
				Lower: clampDelta(clampedDelta - deltaLowerMargin),
				Upper: clampDelta(clampedDelta + deltaUpperMargin),
			},
			Confidence: acc.confidence,
			Method:     "stratified-paired",
		}
		result.Delta = &deltaEstimate
	}

	return result
}

func computeObservationDifferences(observations []StratifiedEvalObservation) ([]float64, float64) {
	differences := make([]float64, len(observations))
	sum := 0.0
	for i, observation := range observations {
		difference := clampScore(observation.CandidateScore) - clampScore(*observation.BaselineScore)
		differences[i] = difference
		sum += difference
	}
	return differences, sum / float64(len(observations))
}

func combineTwoStageHalfWidths(finitePopulationCorrection, betweenLower, betweenUpper, withinLower, withinUpper float64) (float64, float64) {
	lowerSq := finitePopulationCorrection*betweenLower*betweenLower + (1.0-finitePopulationCorrection)*withinLower*withinLower
	upperSq := finitePopulationCorrection*betweenUpper*betweenUpper + (1.0-finitePopulationCorrection)*withinUpper*withinUpper
	return lowerSq, upperSq
}

func stratifiedScoreWithinHalfWidths(observations []StratifiedEvalObservation, meanScore, confidence float64) (float64, float64) {
	count := len(observations)
	if count == 0 {
		return 0, 0
	}
	allHaveCI := true
	for _, observation := range observations {
		if observation.CandidateCI == nil || !isFinite(observation.CandidateCI.Lower) || !isFinite(observation.CandidateCI.Upper) {
			allHaveCI = false
			break
		}
	}
	if allHaveCI {
		lowerSq, upperSq := 0.0, 0.0
		for _, observation := range observations {
			score := clampScore(observation.CandidateScore)
			lowerHalf := math.Max(0, score-clampScore(observation.CandidateCI.Lower))
			upperHalf := math.Max(0, clampScore(observation.CandidateCI.Upper)-score)
			lowerSq += lowerHalf * lowerHalf
			upperSq += upperHalf * upperHalf
		}
		inverseCount := 1.0 / float64(count)
		return math.Sqrt(lowerSq) * inverseCount, math.Sqrt(upperSq) * inverseCount
	}

	effectiveSamples := kishEffectiveSampleCount(observations, func(observation StratifiedEvalObservation) int {
		return observation.CandidateSamples
	})
	estimate := proportionRateFloat(meanScore, effectiveSamples, confidence)
	return meanScore - estimate.CI.Lower, estimate.CI.Upper - meanScore
}

func stratifiedBaselineWithinHalfWidths(observations []StratifiedEvalObservation, meanScore, confidence float64) (float64, float64) {
	count := len(observations)
	if count == 0 {
		return 0, 0
	}
	allHaveCI := true
	for _, observation := range observations {
		if observation.BaselineCI == nil || !isFinite(observation.BaselineCI.Lower) || !isFinite(observation.BaselineCI.Upper) {
			allHaveCI = false
			break
		}
	}
	if allHaveCI {
		lowerSq, upperSq := 0.0, 0.0
		for _, observation := range observations {
			score := clampScore(*observation.BaselineScore)
			lowerHalf := math.Max(0, score-clampScore(observation.BaselineCI.Lower))
			upperHalf := math.Max(0, clampScore(observation.BaselineCI.Upper)-score)
			lowerSq += lowerHalf * lowerHalf
			upperSq += upperHalf * upperHalf
		}
		inverseCount := 1.0 / float64(count)
		return math.Sqrt(lowerSq) * inverseCount, math.Sqrt(upperSq) * inverseCount
	}

	effectiveSamples := kishEffectiveSampleCount(observations, func(observation StratifiedEvalObservation) int {
		return observation.BaselineSamples
	})
	estimate := proportionRateFloat(meanScore, effectiveSamples, confidence)
	return meanScore - estimate.CI.Lower, estimate.CI.Upper - meanScore
}

func stratifiedDeltaWithinHalfWidths(
	observations []StratifiedEvalObservation,
	differences []float64,
	candidateMean float64,
	baselineMean *float64,
	confidence float64,
) (float64, float64) {
	count := len(observations)
	if count == 0 {
		return 0, 0
	}
	allHaveDeltaCI := true
	for _, observation := range observations {
		if observation.DeltaCI == nil || !isFinite(observation.DeltaCI.Lower) || !isFinite(observation.DeltaCI.Upper) {
			allHaveDeltaCI = false
			break
		}
	}
	if allHaveDeltaCI {
		lowerSq, upperSq := 0.0, 0.0
		for i, observation := range observations {
			difference := differences[i]
			lowerHalf := math.Max(0, difference-clampDelta(observation.DeltaCI.Lower))
			upperHalf := math.Max(0, clampDelta(observation.DeltaCI.Upper)-difference)
			lowerSq += lowerHalf * lowerHalf
			upperSq += upperHalf * upperHalf
		}
		inverseCount := 1.0 / float64(count)
		return math.Sqrt(lowerSq) * inverseCount, math.Sqrt(upperSq) * inverseCount
	}

	anyBaselineSamples := false
	for _, observation := range observations {
		if observation.BaselineSamples > 0 {
			anyBaselineSamples = true
			break
		}
	}
	if !anyBaselineSamples {
		// Comparing against fixed historical baseline: within-eval uncertainty comes from candidate sampling.
		return stratifiedScoreWithinHalfWidths(observations, candidateMean, confidence)
	}

	effectivePairs := kishEffectiveSampleCount(observations, func(observation StratifiedEvalObservation) int {
		candidateSamples := max(observation.CandidateSamples, 1)
		if observation.BaselineSamples > 0 {
			return min(candidateSamples, observation.BaselineSamples)
		}
		return candidateSamples
	})
	return gainLossWilsonHalfWidths(differences, effectivePairs, baselineMean, confidence)
}

func stratifiedDifferenceBetweenHalfWidths(differences []float64, baselineMean *float64, confidence float64) (float64, float64) {
	count := len(differences)
	if count == 0 {
		return 0, 0
	}

	wilsonLower, wilsonUpper := gainLossWilsonHalfWidths(differences, float64(count), baselineMean, confidence)

	empiricalHalfWidth := 0.0
	if count >= 2 {
		mean := 0.0
		for _, difference := range differences {
			mean += difference
		}
		mean /= float64(count)
		sumSquaredDeviations := 0.0
		for _, difference := range differences {
			deviation := difference - mean
			sumSquaredDeviations += deviation * deviation
		}
		variance := sumSquaredDeviations / float64(count-1)
		zScore := NormalQuantile((1.0 + confidence) / 2.0)
		empiricalHalfWidth = zScore * math.Sqrt(variance/float64(count))
	}

	return math.Max(empiricalHalfWidth, wilsonLower), math.Max(empiricalHalfWidth, wilsonUpper)
}

func gainLossWilsonHalfWidths(differences []float64, effectiveCount float64, baselineMean *float64, confidence float64) (float64, float64) {
	count := len(differences)
	if count == 0 || !isFinite(effectiveCount) || effectiveCount <= 0 {
		return 0, 0
	}
	gainSum, lossSum := 0.0, 0.0
	for _, difference := range differences {
		if difference > 0 {
			gainSum += difference
		} else if difference < 0 {
			lossSum += -difference
		}
	}
	meanGain := gainSum / float64(count)
	meanLoss := lossSum / float64(count)

	gainEstimate := proportionRateFloat(meanGain, effectiveCount, confidence)
	lossEstimate := proportionRateFloat(meanLoss, effectiveCount, confidence)

	gainUpper := gainEstimate.CI.Upper
	lossUpper := lossEstimate.CI.Upper
	if baselineMean != nil && isFinite(*baselineMean) {
		baseline := clampScore(*baselineMean)
		maxGain := math.Max(meanGain, 1.0-baseline)
		maxLoss := math.Max(meanLoss, baseline)
		gainUpper = math.Min(gainUpper, maxGain)
		lossUpper = math.Min(lossUpper, maxLoss)
	}

	lower := math.Hypot(math.Max(0, meanGain-gainEstimate.CI.Lower), math.Max(0, lossUpper-meanLoss))
	upper := math.Hypot(math.Max(0, gainUpper-meanGain), math.Max(0, meanLoss-lossEstimate.CI.Lower))
	return lower, upper
}

func kishEffectiveSampleCount(observations []StratifiedEvalObservation, sampleCount func(StratifiedEvalObservation) int) float64 {
	count := len(observations)
	if count == 0 {
		return 0
	}
	inverseSum := 0.0
	for _, observation := range observations {
		samples := sampleCount(observation)
		if samples <= 0 {
			samples = 1
		}
		inverseSum += 1.0 / float64(samples)
	}
	if inverseSum <= 0 {
		return float64(count)
	}
	return float64(count*count) / inverseSum
}

// proportionRateFloat computes the Wilson score interval for a rate in [0, 1] with a continuous
// effective sample count sampleCount > 0.
func proportionRateFloat(rate, sampleCount, confidence float64) Estimate {
	if !isFinite(confidence) || confidence <= 0 || confidence >= 1 {
		confidence = DefaultConfidence
	}
	if !isFinite(sampleCount) || sampleCount <= 0 {
		return Estimate{
			Point:      0.0,
			CI:         Interval{Lower: 0.0, Upper: 1.0},
			Confidence: confidence,
			N:          0,
			Method:     "wilson",
		}
	}

	clampedRate := clampScore(rate)
	zScore := NormalQuantile((1.0 + confidence) / 2.0)
	zSquared := zScore * zScore

	denominator := 1.0 + zSquared/sampleCount
	center := (clampedRate + zSquared/(2.0*sampleCount)) / denominator
	margin := (zScore / denominator) * math.Sqrt(clampedRate*(1.0-clampedRate)/sampleCount+zSquared/(4.0*sampleCount*sampleCount))

	return Estimate{
		Point: clampedRate,
		CI: Interval{
			Lower: clampScore(center - margin),
			Upper: clampScore(center + margin),
		},
		Confidence: confidence,
		N:          int(math.Round(sampleCount)),
		Method:     "wilson",
	}
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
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
