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
	"testing"
)

func TestProportionWilsonKnownValues(t *testing.T) {
	// Acceptance criterion: Wilson 95% for 7/10 is approximately [0.397, 0.892]
	est7_10 := Proportion(7, 10, 0.95)
	if math.Abs(est7_10.Point-0.70) > 1e-9 {
		t.Errorf("Point estimate for 7/10 = %v, want 0.70", est7_10.Point)
	}
	if math.Abs(est7_10.CI.Lower-0.397) > 0.005 {
		t.Errorf("Wilson 95%% CI lower for 7/10 = %v, want ~0.397", est7_10.CI.Lower)
	}
	if math.Abs(est7_10.CI.Upper-0.892) > 0.005 {
		t.Errorf("Wilson 95%% CI upper for 7/10 = %v, want ~0.892", est7_10.CI.Upper)
	}

	// 0/10: sane bounded interval [0.0, ~0.278]
	est0_10 := Proportion(0, 10, 0.95)
	if est0_10.Point != 0.0 {
		t.Errorf("Point estimate for 0/10 = %v, want 0.0", est0_10.Point)
	}
	if est0_10.CI.Lower != 0.0 {
		t.Errorf("Wilson lower for 0/10 = %v, want 0.0", est0_10.CI.Lower)
	}
	if est0_10.CI.Upper <= 0 || est0_10.CI.Upper > 0.35 {
		t.Errorf("Wilson upper for 0/10 = %v, want sane bound ~0.278", est0_10.CI.Upper)
	}
	if math.Abs(est0_10.CI.Upper-0.278) > 0.005 {
		t.Errorf("Wilson upper for 0/10 = %v, want ~0.278", est0_10.CI.Upper)
	}

	// 10/10: sane bounded interval [~0.722, 1.0]
	est10_10 := Proportion(10, 10, 0.95)
	if est10_10.Point != 1.0 {
		t.Errorf("Point estimate for 10/10 = %v, want 1.0", est10_10.Point)
	}
	if est10_10.CI.Upper != 1.0 {
		t.Errorf("Wilson upper for 10/10 = %v, want 1.0", est10_10.CI.Upper)
	}
	if est10_10.CI.Lower < 0.65 || est10_10.CI.Lower >= 1.0 {
		t.Errorf("Wilson lower for 10/10 = %v, want sane bound ~0.722", est10_10.CI.Lower)
	}
	if math.Abs(est10_10.CI.Lower-0.722) > 0.005 {
		t.Errorf("Wilson lower for 10/10 = %v, want ~0.722", est10_10.CI.Lower)
	}

	// Edge cases: n=0, negative successes, clamped successes
	est0 := Proportion(0, 0, 0.95)
	if est0.CI.Lower != 0.0 || est0.CI.Upper != 1.0 {
		t.Errorf("Proportion(0, 0) should return [0, 1], got %v", est0.CI)
	}

	estNeg := Proportion(-2, 10, 0.95)
	if estNeg.Point != 0.0 || estNeg.CI.Lower != 0.0 {
		t.Errorf("Negative successes should clamp to 0, got %v", estNeg)
	}

	estOver := Proportion(15, 10, 0.95)
	if estOver.Point != 1.0 || estOver.CI.Upper != 1.0 {
		t.Errorf("Overflow successes should clamp to n, got %v", estOver)
	}
}

func TestProportionRate(t *testing.T) {
	// Parity with Proportion for binary rates
	binaryEstimate := Proportion(7, 10, 0.95)
	rateEstimate := ProportionRate(0.70, 10, 0.95)
	if rateEstimate != binaryEstimate {
		t.Errorf("ProportionRate(0.70, 10, 0.95) = %+v, want %+v", rateEstimate, binaryEstimate)
	}

	// Continuous score with n=1 (e.g. MeanScore 0.75) yields bounded CI containing point estimate
	continuousEstimate := ProportionRate(0.75, 1, 0.95)
	if continuousEstimate.Point != 0.75 || continuousEstimate.N != 1 {
		t.Errorf("ProportionRate(0.75, 1, 0.95) = %+v, want Point=0.75 N=1", continuousEstimate)
	}
	if !(continuousEstimate.CI.Lower >= 0.0 && continuousEstimate.CI.Lower < 0.75 && continuousEstimate.CI.Upper > 0.75 && continuousEstimate.CI.Upper <= 1.0) {
		t.Errorf("ProportionRate(0.75, 1, 0.95) CI = %+v, want interval strictly containing 0.75 in [0, 1]", continuousEstimate.CI)
	}

	// Clamping out-of-range rates and n <= 0
	if got := ProportionRate(-0.25, 10, 0.95); got.Point != 0.0 || got.CI.Lower != 0.0 {
		t.Errorf("negative rate should clamp to 0, got %+v", got)
	}
	if got := ProportionRate(1.5, 10, 0.95); got.Point != 1.0 || got.CI.Upper != 1.0 {
		t.Errorf("rate > 1 should clamp to 1, got %+v", got)
	}
	if got := ProportionRate(math.NaN(), 10, 0.95); got.Point != 0.0 {
		t.Errorf("NaN rate should clamp to 0, got %+v", got)
	}
	if got := ProportionRate(0.5, 0, 0.95); got.CI.Lower != 0.0 || got.CI.Upper != 1.0 || got.N != 0 {
		t.Errorf("n=0 should return [0, 1], got %+v", got)
	}
}

func TestMeanStudentT(t *testing.T) {
	// Empty scores
	emptyEst := Mean([]float64{}, 0.95)
	if emptyEst.N != 0 || emptyEst.CI.Lower != 0.0 || emptyEst.CI.Upper != 1.0 {
		t.Errorf("Mean of empty slice should be [0, 1], got %v", emptyEst)
	}

	// Single score: n=1 caveat
	singleEst := Mean([]float64{0.75}, 0.95)
	if singleEst.N != 1 || singleEst.Point != 0.75 || singleEst.CI.Lower != 0.0 || singleEst.CI.Upper != 1.0 {
		t.Errorf("Mean of single score should be point=0.75 and CI=[0, 1], got %v", singleEst)
	}

	// Identical scores: variance = 0
	sameEst := Mean([]float64{0.8, 0.8, 0.8, 0.8}, 0.95)
	if sameEst.Point != 0.8 || sameEst.CI.Lower != 0.8 || sameEst.CI.Upper != 0.8 {
		t.Errorf("Identical scores should have zero-width CI around mean, got %v", sameEst)
	}

	// Sample with non-binary scores
	scores := []float64{0.2, 0.4, 0.6, 0.8} // mean=0.5, var=0.066667, s=0.2582, se=0.1291, df=3, t*=3.1824
	est := Mean(scores, 0.95)
	if math.Abs(est.Point-0.5) > 1e-9 {
		t.Errorf("Mean point = %v, want 0.5", est.Point)
	}
	expectedMargin := 3.182446 * (0.2581988897 / 2.0)
	expectedLower := 0.5 - expectedMargin
	expectedUpper := 0.5 + expectedMargin
	if math.Abs(est.CI.Lower-expectedLower) > 0.01 {
		t.Errorf("Mean lower CI = %v, want ~%v", est.CI.Lower, expectedLower)
	}
	if math.Abs(est.CI.Upper-expectedUpper) > 0.01 {
		t.Errorf("Mean upper CI = %v, want ~%v", est.CI.Upper, expectedUpper)
	}
}

func TestPooledWilson(t *testing.T) {
	// Acceptance criterion:
	// Pooled Wilson sums successes and samples across tasks and calculates Wilson score interval.
	tasks := []EvalCounts{
		{Successes: 8, Samples: 10},
		{Successes: 7, Samples: 10},
	}
	est := PooledWilson(tasks, 0.95)
	if math.Abs(est.Point-0.75) > 1e-9 {
		t.Errorf("PooledWilson point = %v, want 0.75", est.Point)
	}
	if est.N != 20 {
		t.Errorf("PooledWilson N = %d, want 20", est.N)
	}
	if est.Method != "pooled-wilson" {
		t.Errorf("PooledWilson Method = %q, want 'pooled-wilson'", est.Method)
	}

	expectedEst := Proportion(15, 20, 0.95)
	if math.Abs(est.CI.Lower-expectedEst.CI.Lower) > 1e-9 {
		t.Errorf("PooledWilson lower = %v, want %v", est.CI.Lower, expectedEst.CI.Lower)
	}
	if math.Abs(est.CI.Upper-expectedEst.CI.Upper) > 1e-9 {
		t.Errorf("PooledWilson upper = %v, want %v", est.CI.Upper, expectedEst.CI.Upper)
	}

	// Direct total call
	estTotals := PooledWilsonFromTotals(15, 20, 0.95)
	if estTotals.Point != est.Point || estTotals.CI != est.CI || estTotals.Method != est.Method {
		t.Errorf("PooledWilsonFromTotals mismatch: got %+v, want %+v", estTotals, est)
	}

	// Zero samples
	estZero := PooledWilson([]EvalCounts{}, 0.95)
	if estZero.Point != 0.0 || estZero.N != 0 || estZero.CI.Lower != 0.0 || estZero.CI.Upper != 1.0 {
		t.Errorf("PooledWilson zero samples = %+v, want [0, 1] point 0", estZero)
	}
	if estZero.Method != "pooled-wilson" {
		t.Errorf("PooledWilson zero samples method = %q, want 'pooled-wilson'", estZero.Method)
	}

	// Extreme 0/20 and 20/20
	estNone := PooledWilson([]EvalCounts{{Successes: 0, Samples: 10}, {Successes: 0, Samples: 10}}, 0.95)
	if estNone.Point != 0.0 || estNone.CI.Lower != 0.0 || estNone.CI.Upper <= 0.0 {
		t.Errorf("PooledWilson 0/20 = %+v", estNone)
	}

	estAll := PooledWilson([]EvalCounts{{Successes: 10, Samples: 10}, {Successes: 10, Samples: 10}}, 0.95)
	if estAll.Point != 1.0 || estAll.CI.Upper != 1.0 || estAll.CI.Lower >= 1.0 {
		t.Errorf("PooledWilson 20/20 = %+v", estAll)
	}
}

func TestSmoothedProportion(t *testing.T) {
	empty := SmoothedProportion(0, 0, DefaultConfidence)
	if empty.Point != 0.5 || empty.CI.Lower != 0.0 || empty.CI.Upper != 1.0 || empty.N != 0 {
		t.Fatalf("SmoothedProportion(0, 0) = %+v, want point=0.5 CI=[0,1] N=0", empty)
	}

	singlePass := SmoothedProportion(0, 1, DefaultConfidence)
	if math.Abs(singlePass.Point-1.0/3.0) > 1e-9 || singlePass.CI.Upper <= singlePass.Point {
		t.Errorf("SmoothedProportion(0, 1) = %+v, want point=1/3 strictly inside CI", singlePass)
	}

	singleFail := SmoothedProportion(1, 1, DefaultConfidence)
	if math.Abs(singleFail.Point-2.0/3.0) > 1e-9 || singleFail.CI.Lower >= singleFail.Point {
		t.Errorf("SmoothedProportion(1, 1) = %+v, want point=2/3 strictly inside CI", singleFail)
	}

	manyPasses := SmoothedProportion(0, 100, DefaultConfidence)
	if manyPasses.Point <= 0 || manyPasses.Point >= 0.02 || manyPasses.CI.Upper <= manyPasses.Point {
		t.Errorf("SmoothedProportion(0, 100) = %+v, want small positive rate inside CI", manyPasses)
	}
}

func TestMedian(t *testing.T) {
	if got := Median(nil); got != 0 {
		t.Errorf("Median(nil) = %v, want 0", got)
	}

	input := []float64{30, 1800, 28, 34, 32}
	if got := Median(input); got != 32 {
		t.Errorf("Median(%v) = %v, want 32", input, got)
	}
	if input[0] != 30 || input[1] != 1800 {
		t.Errorf("Median mutated input slice: %v", input)
	}

	if got := Median([]float64{10, 40, 20, 30}); got != 25 {
		t.Errorf("Median(even) = %v, want 25", got)
	}
}
