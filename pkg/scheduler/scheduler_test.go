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

package scheduler

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/stats"
)

func TestRank_UrgencyAndSampleDecay(t *testing.T) {
	result := Rank([]Action{
		{ID: "topup-high-n", Origin: OriginBranchTopUp, ExistingSamples: 32, ExecutionCost: 100},
		{ID: "topup-fresh", Origin: OriginBranchTopUp, ExecutionCost: 100},
		{ID: "pr-backfill-fresh", Origin: OriginPullRequestBackfill, ExecutionCost: 100},
		{ID: "pr-matched-high-n", Origin: OriginPullRequestMatched, ExistingSamples: 32, ExecutionCost: 100},
		{ID: "baseline-fresh", Origin: OriginBranchHead, ExecutionCost: 100},
		{ID: "pr-unmatched-fresh", Origin: OriginPullRequestUnmatched, ExecutionCost: 100},
		{ID: "pr-matched-fresh", Origin: OriginPullRequestMatched, ExecutionCost: 100},
	})

	want := []string{"pr-matched-fresh", "pr-unmatched-fresh", "baseline-fresh", "pr-backfill-fresh", "topup-fresh", "pr-matched-high-n", "topup-high-n"}
	if got := actionIDs(result.Ranked); !slices.Equal(got, want) || len(result.Skipped) != 0 {
		t.Fatalf("got ranked=%v skipped=%v, want ranked=%v", got, actionIDs(result.Skipped), want)
	}
}

func TestRank_WarmVsColdSandbox(t *testing.T) {
	result := Rank([]Action{
		{ID: "cold-pr-unmatched", Origin: OriginPullRequestUnmatched, ExecutionCost: 120, SetupCost: 300},
		{ID: "warm-baseline", Origin: OriginBranchHead, ExecutionCost: 120, SetupCost: 300, WarmSandbox: true},
		{ID: "cold-pr-matched", Origin: OriginPullRequestMatched, ExecutionCost: 120, SetupCost: 300},
	})

	want := []string{"cold-pr-matched", "warm-baseline", "cold-pr-unmatched"}
	if got := actionIDs(result.Ranked); !slices.Equal(got, want) {
		t.Fatalf("got ranked=%v, want %v", got, want)
	}
	if !strings.Contains(result.Ranked[1].Reason, "warm") || !strings.Contains(result.Ranked[2].Reason, "cold") {
		t.Errorf("expected warm/cold context in reasons, got %q and %q", result.Ranked[1].Reason, result.Ranked[2].Reason)
	}
}

func TestRank_SupersededAndZeroValue(t *testing.T) {
	result := Rank([]Action{
		{ID: "superseded", Origin: OriginBranchHead, ExecutionCost: 100, Superseded: true},
		{ID: "decided", Origin: OriginPullRequestMatched, ExecutionCost: 100, Decided: true},
		{ID: "capped", Origin: OriginBranchTopUp, ExistingSamples: 16, SampleCap: 16, ExecutionCost: 100},
		{ID: "active", Origin: OriginBranchHead, ExecutionCost: 100},
	})

	if got := actionIDs(result.Ranked); !slices.Equal(got, []string{"active"}) {
		t.Fatalf("got ranked=%v, want [active]", got)
	}
	if got := actionIDs(result.Skipped); !slices.Equal(got, []string{"capped", "decided", "superseded"}) {
		t.Fatalf("got skipped=%v, want [capped decided superseded]", got)
	}
	for _, item := range result.Skipped {
		if item.ROI != 0 || item.Reason == "" {
			t.Errorf("skipped %q = (roi=%v, reason=%q), want roi=0 with reason", item.Action.ID, item.ROI, item.Reason)
		}
	}
}

func TestRank_PrebuildUnlockingWork(t *testing.T) {
	matched := Action{ID: "eval-matched", Origin: OriginPullRequestMatched, ExecutionCost: 60}
	lowValue := Action{ID: "eval-low", Origin: OriginBranchTopUp, ExistingSamples: 64, ExecutionCost: 60}

	result := Rank([]Action{
		{ID: "prebuild-empty", Kind: ActionPrebuild, ExecutionCost: 100},
		{ID: "prebuild-one", Kind: ActionPrebuild, ExecutionCost: 100, Unlocked: []Action{matched}},
		{ID: "prebuild-many", Kind: ActionPrebuild, ExecutionCost: 100, Unlocked: []Action{matched, matched, matched, lowValue}},
		{ID: "ready-matched", Origin: OriginPullRequestMatched, ExecutionCost: 60},
	})

	want := []string{"ready-matched", "prebuild-many", "prebuild-one"}
	if got := actionIDs(result.Ranked); !slices.Equal(got, want) {
		t.Fatalf("got ranked=%v, want %v", got, want)
	}
	if got := actionIDs(result.Skipped); !slices.Equal(got, []string{"prebuild-empty"}) {
		t.Fatalf("got skipped=%v, want [prebuild-empty]", got)
	}
	if !strings.Contains(result.Ranked[1].Reason, "3/4") {
		t.Errorf("expected prebuild-many to use 3/4 actions without dilution, got %q", result.Ranked[1].Reason)
	}
}

func TestRank_InvalidInputsAndTieBreaking(t *testing.T) {
	if empty := Rank(nil); len(empty.Ranked) != 0 || len(empty.Skipped) != 0 {
		t.Fatalf("expected empty result for nil input, got %+v", empty)
	}

	invalid := Rank([]Action{
		{ID: "zero-cost", ExecutionCost: 0},
		{ID: "neg-cost", ExecutionCost: -5},
		{ID: "nan-cost", ExecutionCost: math.NaN()},
		{ID: "inf-cost", ExecutionCost: math.Inf(1)},
		{ID: "neg-setup", ExecutionCost: 10, SetupCost: -1},
		{ID: "nan-setup", ExecutionCost: 10, SetupCost: math.NaN(), WarmSandbox: true},
		{ID: "neg-samples", ExecutionCost: 10, ExistingSamples: -1},
		{ID: "neg-prior", ExecutionCost: 10, PriorSamples: -0.5},
		{ID: "nan-prior", ExecutionCost: 10, PriorSamples: math.NaN()},
		{ID: "low-rate", ExecutionCost: 10, ObservedRate: float64Pointer(-0.1)},
		{ID: "high-rate", ExecutionCost: 10, ObservedRate: float64Pointer(1.1)},
		{ID: "nan-rate", ExecutionCost: 10, ObservedRate: float64Pointer(math.NaN())},
		{ID: "neg-uncertainty", ExecutionCost: 10, CurrentUncertainty: -0.1},
		{ID: "high-uncertainty", ExecutionCost: 10, CurrentUncertainty: 1.1},
		{ID: "neg-target-ci", ExecutionCost: 10, TargetCIHalfWidth: -0.05},
		{ID: "high-target-ci", ExecutionCost: 10, TargetCIHalfWidth: 5},
		{ID: "bad-kind", Kind: "other", ExecutionCost: 10},
		{ID: "bad-origin", Origin: "other", ExecutionCost: 10},
	})
	if len(invalid.Ranked) != 0 || len(invalid.Skipped) != 18 {
		t.Fatalf("expected 0 ranked and 18 skipped, got %d and %d", len(invalid.Ranked), len(invalid.Skipped))
	}
	if highTarget := Score(Action{ID: "high-target-ci", ExecutionCost: 10, TargetCIHalfWidth: 5}); highTarget.Reason != "invalid target CI half-width" {
		t.Fatalf("high TargetCIHalfWidth reason = %q, want %q", highTarget.Reason, "invalid target CI half-width")
	}

	tiedA := Rank([]Action{
		{ID: "eval-b", Origin: OriginBranchHead, ExecutionCost: 100},
		{ID: "eval-a", Origin: OriginBranchHead, ExecutionCost: 100},
		{ID: "eval-fast", Origin: OriginBranchHead, ExecutionCost: 50, UrgencyWeight: 0.5},
	})
	tiedB := Rank([]Action{
		{ID: "eval-fast", Origin: OriginBranchHead, ExecutionCost: 50, UrgencyWeight: 0.5},
		{ID: "eval-a", Origin: OriginBranchHead, ExecutionCost: 100},
		{ID: "eval-b", Origin: OriginBranchHead, ExecutionCost: 100},
	})
	want := []string{"eval-fast", "eval-a", "eval-b"}
	if !slices.Equal(actionIDs(tiedA.Ranked), want) || !slices.Equal(actionIDs(tiedB.Ranked), want) {
		t.Fatalf("non-deterministic tie break: %v vs %v, want %v", actionIDs(tiedA.Ranked), actionIDs(tiedB.Ranked), want)
	}
}

func TestRank_UncertaintySensitivity(t *testing.T) {
	result := Rank([]Action{
		{ID: "settled-pass", ExistingSamples: 16, ObservedRate: float64Pointer(1.0), ExecutionCost: 100},
		{ID: "settled-fail", ExistingSamples: 16, ObservedRate: float64Pointer(0.0), ExecutionCost: 100},
		{ID: "moderate", ExistingSamples: 16, ObservedRate: float64Pointer(0.75), ExecutionCost: 100},
		{ID: "noisy", ExistingSamples: 16, ObservedRate: float64Pointer(0.5), ExecutionCost: 100},
		{ID: "unseen", ExistingSamples: 0, ExecutionCost: 100},
	})

	want := []string{"unseen", "noisy", "moderate", "settled-fail", "settled-pass"}
	if got := actionIDs(result.Ranked); !slices.Equal(got, want) || len(result.Skipped) != 0 {
		t.Fatalf("got ranked=%v skipped=%v, want %v", got, actionIDs(result.Skipped), want)
	}
	if result.Ranked[0].ROI <= result.Ranked[1].ROI || result.Ranked[1].ROI <= result.Ranked[2].ROI || result.Ranked[2].ROI <= result.Ranked[3].ROI {
		t.Fatalf("expected strictly descending ROI from unseen to settled, got %v", result.Ranked)
	}
	if math.Abs(result.Ranked[3].ROI-result.Ranked[4].ROI) > 1e-12 {
		t.Fatalf("expected symmetric ROI for 0%% and 100%% rates, got %v vs %v", result.Ranked[3].ROI, result.Ranked[4].ROI)
	}

	explicit := Rank([]Action{
		{ID: "low-ci", ExistingSamples: 16, ObservedRate: float64Pointer(0.5), CurrentUncertainty: 0.08, ExecutionCost: 100},
		{ID: "high-ci", ExistingSamples: 16, ObservedRate: float64Pointer(1.0), CurrentUncertainty: 0.30, ExecutionCost: 100},
	})
	if got := actionIDs(explicit.Ranked); !slices.Equal(got, []string{"high-ci", "low-ci"}) {
		t.Fatalf("expected explicit CurrentUncertainty to govern ranking, got %v", got)
	}

	estimate := stats.ProportionRate(0.75, 16, stats.DefaultConfidence)
	if got, wantHalfWidth := wilsonHalfWidth(0.75, 16), (estimate.CI.Upper-estimate.CI.Lower)/2; math.Abs(got-wantHalfWidth) > 1e-12 {
		t.Fatalf("wilsonHalfWidth(0.75, 16) = %v, want %v", got, wantHalfWidth)
	}
}

func TestRank_PriorSamplesAndInvalidation(t *testing.T) {
	result := Rank([]Action{
		{ID: "untouched-settled", PriorSamples: 20, ObservedRate: float64Pointer(1.0), SampleCap: 16, ExecutionCost: 100},
		{ID: "untouched-noisy", PriorSamples: 20, ObservedRate: float64Pointer(0.5), SampleCap: 16, ExecutionCost: 100},
		{ID: "discounted-prior", PriorSamples: 2.5, ObservedRate: float64Pointer(1.0), ExecutionCost: 100},
		{ID: "invalidated-prior", PriorSamples: 0, ObservedRate: float64Pointer(1.0), ExecutionCost: 100},
	})

	want := []string{"invalidated-prior", "discounted-prior", "untouched-noisy", "untouched-settled"}
	if got := actionIDs(result.Ranked); !slices.Equal(got, want) || len(result.Skipped) != 0 {
		t.Fatalf("got ranked=%v skipped=%v, want %v", got, actionIDs(result.Skipped), want)
	}
	if !strings.Contains(result.Ranked[1].Reason, "prior=2.5") {
		t.Errorf("expected prior context in reason, got %q", result.Ranked[1].Reason)
	}

	tinyPrior := Score(Action{ID: "tiny-prior", PriorSamples: math.SmallestNonzeroFloat64, ObservedRate: float64Pointer(1.0), ExecutionCost: 100})
	if tinyPrior.ROI <= 0 || math.IsNaN(tinyPrior.ROI) || strings.Contains(tinyPrior.Reason, "NaN") {
		t.Fatalf("expected finite positive ROI for tiny positive prior, got %+v", tinyPrior)
	}
}

func TestRank_TargetCIStopping(t *testing.T) {
	settled := Action{ID: "settled-converged", ExistingSamples: 16, ObservedRate: float64Pointer(1.0), TargetCIHalfWidth: 0.10, ExecutionCost: 100}
	noisy := Action{ID: "noisy-active", ExistingSamples: 16, ObservedRate: float64Pointer(0.5), TargetCIHalfWidth: 0.10, ExecutionCost: 100}
	explicitConverged := Action{ID: "explicit-converged", CurrentUncertainty: 0.04, TargetCIHalfWidth: 0.05, ExecutionCost: 100}
	worstCaseConverged := Action{ID: "high-n-converged", ExistingSamples: 400, TargetCIHalfWidth: 0.05, ExecutionCost: 100}
	convergedPrebuild := Action{ID: "prebuild-converged", Kind: ActionPrebuild, ExecutionCost: 100, Unlocked: []Action{settled, explicitConverged}}

	result := Rank([]Action{settled, noisy, explicitConverged, worstCaseConverged, convergedPrebuild})
	if got := actionIDs(result.Ranked); !slices.Equal(got, []string{"noisy-active"}) {
		t.Fatalf("got ranked=%v, want [noisy-active]", got)
	}
	wantSkipped := []string{"explicit-converged", "high-n-converged", "prebuild-converged", "settled-converged"}
	if got := actionIDs(result.Skipped); !slices.Equal(got, wantSkipped) {
		t.Fatalf("got skipped=%v, want %v", got, wantSkipped)
	}
	for _, item := range result.Skipped {
		if item.ROI != 0 {
			t.Errorf("skipped %q has ROI=%v, want 0", item.Action.ID, item.ROI)
		}
		if item.Action.ID != "prebuild-converged" && !strings.Contains(item.Reason, "target CI half-width reached") {
			t.Errorf("skipped %q reason = %q, want target CI half-width reached", item.Action.ID, item.Reason)
		}
	}

	if idle := Rank([]Action{settled, explicitConverged}); len(idle.Ranked) != 0 || len(idle.Skipped) != 2 {
		t.Fatalf("expected idle result when all targets satisfied, got ranked=%v skipped=%v", actionIDs(idle.Ranked), actionIDs(idle.Skipped))
	}
}

func TestScore_BackwardCompatibleDefaults(t *testing.T) {
	legacy := Score(Action{ID: "legacy", Origin: OriginBranchHead, ExistingSamples: 4, AdditionalSamples: 4, ExecutionCost: 100})
	wantGain := 1/math.Sqrt(5) - 1/math.Sqrt(9)
	if math.Abs(legacy.Value-wantGain) > 1e-12 || math.Abs(legacy.ROI-wantGain/100) > 1e-12 {
		t.Fatalf("legacy = (value=%v, roi=%v), want (%v, %v)", legacy.Value, legacy.ROI, wantGain, wantGain/100)
	}

	legacyFresh := Score(Action{ID: "legacy-fresh", Origin: OriginBranchHead, ExecutionCost: 100})
	unseenWithUncertainty := Score(Action{ID: "unseen-ci", Origin: OriginBranchHead, CurrentUncertainty: 0.5, ExecutionCost: 100})
	if math.Abs(legacyFresh.ROI-unseenWithUncertainty.ROI) > 1e-12 {
		t.Fatalf("expected unseen CurrentUncertainty=0.5 to align with legacy fresh ROI, got %v vs %v", unseenWithUncertainty.ROI, legacyFresh.ROI)
	}
}

func float64Pointer(value float64) *float64 {
	return &value
}

func actionIDs(items []ScoredAction) []string {
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = item.Action.ID
	}
	return ids
}
