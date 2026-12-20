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
		{ID: "bad-kind", Kind: "other", ExecutionCost: 10},
		{ID: "bad-origin", Origin: "other", ExecutionCost: 10},
	})
	if len(invalid.Ranked) != 0 || len(invalid.Skipped) != 9 {
		t.Fatalf("expected 0 ranked and 9 skipped, got %d and %d", len(invalid.Ranked), len(invalid.Skipped))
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

func actionIDs(items []ScoredAction) []string {
	ids := make([]string, len(items))
	for i, item := range items {
		ids[i] = item.Action.ID
	}
	return ids
}
