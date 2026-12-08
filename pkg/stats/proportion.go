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
	"slices"
)

// DefaultConfidence is the standard two-sided confidence level (95%).
const DefaultConfidence = 0.95

// ProportionRate computes the Wilson score confidence interval for a rate in [0, 1]
// observed over n samples (supporting both binary proportions and continuous mean scores).
// If confidence is not in (0, 1), it defaults to DefaultConfidence (0.95).
//
// Why Wilson score interval over Wald:
// In agent evaluations, small sample sizes (e.g. n=10..96) and extreme success rates
// (near 0.0 or 1.0) are very common. The textbook Wald interval (p ± z * sqrt(p(1-p)/n))
// has notoriously poor coverage properties for small n, often collapses to a degenerate
// zero-width interval [0, 0] or [1, 1] when rates are 0 or 1, and can produce bounds
// strictly outside [0, 1].
//
// In contrast, the Wilson score interval inverts the score test under the binomial distribution.
// It naturally respects the [0, 1] parameter boundary, provides non-degenerate intervals for
// 0 and 1, and maintains actual coverage close to nominal confidence even for small n.
func ProportionRate(rate float64, n int, confidence float64) Estimate {
	if confidence <= 0 || confidence >= 1 {
		confidence = DefaultConfidence
	}

	if n <= 0 {
		return Estimate{
			Point:      0.0,
			CI:         Interval{Lower: 0.0, Upper: 1.0},
			Confidence: confidence,
			N:          0,
			Method:     "wilson",
		}
	}

	clampedRate := rate
	if math.IsNaN(clampedRate) || clampedRate < 0.0 {
		clampedRate = 0.0
	} else if clampedRate > 1.0 {
		clampedRate = 1.0
	}

	samplesFloat := float64(n)
	zScore := NormalQuantile((1.0 + confidence) / 2.0)
	zScoreSquared := zScore * zScore

	denominator := 1.0 + zScoreSquared/samplesFloat
	center := (clampedRate + zScoreSquared/(2.0*samplesFloat)) / denominator
	margin := (zScore / denominator) * math.Sqrt(clampedRate*(1.0-clampedRate)/samplesFloat+zScoreSquared/(4.0*samplesFloat*samplesFloat))

	lower := math.Max(0.0, center-margin)
	upper := math.Min(1.0, center+margin)

	return Estimate{
		Point:      clampedRate,
		CI:         Interval{Lower: lower, Upper: upper},
		Confidence: confidence,
		N:          n,
		Method:     "wilson",
	}
}

// Proportion computes the sample success rate and the Wilson score confidence interval.
// If confidence is not in (0, 1), it defaults to DefaultConfidence (0.95).
func Proportion(successes, n int, confidence float64) Estimate {
	if n <= 0 {
		return ProportionRate(0.0, 0, confidence)
	}
	if successes < 0 {
		successes = 0
	} else if successes > n {
		successes = n
	}
	return ProportionRate(float64(successes)/float64(n), n, confidence)
}

// EvalCounts represents sample and success counts for an evaluated eval.
type EvalCounts struct {
	Successes int
	Samples   int
}

// PooledWilson computes the pooled Wilson score interval over summed successes and samples
// across multiple evals (e.g. within a cohort or the entire suite).
//
// Why pooled Wilson:
// Within an evaluation suite or cohort, evals share a common Bernoulli outcome model per sample.
// Summing successes and samples across cohort evals weights evals proportionally to their sample counts
// and avoids distortion from high-variance small-sample evals. The Wilson score interval inverts the
// binomial score test on the pooled proportion, respecting the [0, 1] parameter boundary and providing
// accurate coverage even with small sample sizes or extreme success rates.
func PooledWilson(evals []EvalCounts, confidence float64) Estimate {
	var totalSuccesses, totalSamples int
	for _, eval := range evals {
		if eval.Successes > 0 {
			totalSuccesses += eval.Successes
		}
		if eval.Samples > 0 {
			totalSamples += eval.Samples
		}
	}
	return PooledWilsonFromTotals(totalSuccesses, totalSamples, confidence)
}

// PooledWilsonFromTotals computes the pooled Wilson score interval from total successes and total samples.
func PooledWilsonFromTotals(totalSuccesses, totalSamples int, confidence float64) Estimate {
	est := Proportion(totalSuccesses, totalSamples, confidence)
	est.Method = "pooled-wilson"
	return est
}

// SmoothedProportion returns a Beta(1, 1) Laplace-smoothed rate with a Wilson CI.
func SmoothedProportion(events, total int, confidence float64) Estimate {
	estimate := Proportion(events, total, confidence)
	clampedTotal := max(total, 0)
	estimate.Point = float64(min(max(events, 0), clampedTotal)+1) / float64(clampedTotal+2)
	estimate.Method = "laplace-wilson"
	return estimate
}

// Median returns the sample median of values without mutating the input slice.
func Median(values []float64) float64 {
	if len(values) == 0 {
		return 0
	}
	sorted := slices.Clone(values)
	slices.Sort(sorted)
	middle := len(sorted) / 2
	if len(sorted)%2 == 1 {
		return sorted[middle]
	}
	return (sorted[middle-1] + sorted[middle]) / 2.0
}

// Mean computes the sample mean and Student's t-distribution confidence interval
// for non-binary scores (such as Inspect partial credit scores in [0, 1]).
// If confidence is not in (0, 1), it defaults to DefaultConfidence (0.95).
//
// Caveats for tiny n:
//  1. With n=1, sample variance is mathematically undefined (df=0), so the confidence
//     interval spans the entire support [0.0, 1.0].
//  2. For very small n (e.g. n=2, 3), the t-distribution has heavy tails (t* ≈ 12.71 at n=2),
//     which yields very wide intervals.
//  3. Since scores are bounded in [0, 1], the underlying distribution is not strictly normal;
//     the resulting t-interval bounds are therefore clamped to [0.0, 1.0].
func Mean(scores []float64, confidence float64) Estimate {
	if confidence <= 0 || confidence >= 1 {
		confidence = DefaultConfidence
	}

	n := len(scores)
	if n == 0 {
		return Estimate{
			Point:      0.0,
			CI:         Interval{Lower: 0.0, Upper: 1.0},
			Confidence: confidence,
			N:          0,
			Method:     "t",
		}
	}

	if n == 1 {
		pt := math.Max(0.0, math.Min(1.0, scores[0]))
		return Estimate{
			Point:      pt,
			CI:         Interval{Lower: 0.0, Upper: 1.0},
			Confidence: confidence,
			N:          1,
			Method:     "t",
		}
	}

	var sum float64
	for _, s := range scores {
		sum += s
	}
	mean := sum / float64(n)

	var sumSq float64
	for _, s := range scores {
		d := s - mean
		sumSq += d * d
	}
	variance := sumSq / float64(n-1)
	sdVal := math.Sqrt(variance)
	se := math.Sqrt(variance / float64(n))

	if se == 0 {
		clamped := math.Max(0.0, math.Min(1.0, mean))
		return Estimate{
			Point:      clamped,
			CI:         Interval{Lower: clamped, Upper: clamped},
			Confidence: confidence,
			N:          n,
			Method:     "t",
			SD:         &sdVal,
		}
	}

	tCrit := StudentTQuantile((1.0+confidence)/2.0, float64(n-1))
	margin := tCrit * se

	lower := math.Max(0.0, mean-margin)
	upper := math.Min(1.0, mean+margin)

	return Estimate{
		Point:      mean,
		CI:         Interval{Lower: lower, Upper: upper},
		Confidence: confidence,
		N:          n,
		Method:     "t",
		SD:         &sdVal,
	}
}
