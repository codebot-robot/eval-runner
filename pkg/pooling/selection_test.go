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
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

func makeEvalEstimate(id, taskSet string, durationSeconds float64, samples, failures, observations int, lastObserved *time.Time) EvalEstimate {
	smoothed := stats.SmoothedProportion(failures, samples, stats.DefaultConfidence)
	return EvalEstimate{
		ID:                      id,
		EvalSet:                 taskSet,
		ExpectedDurationSeconds: durationSeconds,
		FailureLikelihood:       smoothed.Point,
		FailureLikelihoodCI:     smoothed.CI,
		Uncertainty:             (smoothed.CI.Upper - smoothed.CI.Lower) / 2.0,
		Samples:                 samples,
		Failures:                failures,
		ObservationCount:        observations,
		LastObservedAt:          lastObserved,
	}
}

func TestSelectEvals_UnconfiguredOrNoHistoryReturnsEmpty(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{ID: "task-a"}, {ID: "task-b"}},
	}
	history := &HistoryEstimate{
		RunCount: 2,
		Evals: []EvalEstimate{
			makeEvalEstimate("task-a", "", 20, 10, 5, 2, &now),
			makeEvalEstimate("task-b", "", 20, 10, 0, 2, &now),
		},
	}

	cases := []struct {
		name     string
		manifest *v1alpha1.Manifest
		history  *HistoryEstimate
		options  EvalSelectionOptions
	}{
		{name: "nil manifest", manifest: nil, history: history, options: EvalSelectionOptions{MaxEvals: 1}},
		{name: "nil history", manifest: manifest, history: nil, options: EvalSelectionOptions{MaxEvals: 1}},
		{name: "zero runs in history", manifest: manifest, history: &HistoryEstimate{RunCount: 0, Evals: history.Evals}, options: EvalSelectionOptions{MaxEvals: 1}},
		{name: "no task observations yet", manifest: manifest, history: &HistoryEstimate{RunCount: 1, Evals: []EvalEstimate{makeEvalEstimate("task-a", "", 0, 0, 0, 0, nil)}}, options: EvalSelectionOptions{MaxEvals: 1}},
		{name: "no budget configured", manifest: manifest, history: history, options: EvalSelectionOptions{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			selection := SelectEvals(tc.manifest, tc.history, tc.options)
			if len(selection.Evals) != 0 {
				t.Fatalf("expected empty selection, got %v", selection.Evals)
			}
		})
	}
}

func TestSelectEvals_FavorsFailingFlakyAndUncertainWithinBudget(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "green-1"},
			{ID: "green-2"},
			{ID: "green-3"},
			{ID: "green-4"},
			{ID: "failing"},
			{ID: "flaky"},
			{ID: "unseen"},
		},
	}
	history := &HistoryEstimate{
		RunCount: 5,
		Evals: []EvalEstimate{
			makeEvalEstimate("green-1", "", 20, 20, 0, 5, &now),
			makeEvalEstimate("green-2", "", 20, 20, 0, 5, &now),
			makeEvalEstimate("green-3", "", 20, 20, 0, 5, &now),
			makeEvalEstimate("green-4", "", 20, 20, 0, 5, &now),
			makeEvalEstimate("failing", "", 20, 20, 20, 5, &now),
			makeEvalEstimate("flaky", "", 20, 20, 10, 5, &now),
		},
	}

	// Budget of 80s allows 4 tasks of 20s: 3 high-signal (unseen, flaky, failing) + 1 passing exploration task.
	selection := SelectEvals(manifest, history, EvalSelectionOptions{
		TimeBudget: 80 * time.Second,
		Round:      1,
	})

	if len(selection.Evals) != 4 {
		t.Fatalf("expected 4 tasks within 80s budget, got %v", selection.Evals)
	}
	if selection.EstimatedDurationSeconds > 80 {
		t.Fatalf("estimated duration %.1fs exceeds 80s budget", selection.EstimatedDurationSeconds)
	}
	for _, want := range []string{"unseen", "flaky", "failing"} {
		if !slices.Contains(selection.Evals, want) {
			t.Errorf("expected high-signal task %q in selection %v", want, selection.Evals)
		}
	}
	greenCount := 0
	for _, id := range selection.Evals {
		if strings.HasPrefix(id, "green-") {
			greenCount++
		}
	}
	if greenCount != 1 {
		t.Errorf("expected 1 bounded exploration passing task, got %d in %v", greenCount, selection.Evals)
	}
}

func TestSelectEvals_FastStandalonePassingDoesNotCrowdOutExpensiveFailing(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "fast-green-1"},
			{ID: "fast-green-2"},
			{ID: "expensive-failing", EvalSet: "heavy"},
		},
	}
	history := &HistoryEstimate{
		RunCount: 5,
		Evals: []EvalEstimate{
			makeEvalEstimate("fast-green-1", "", 5, 20, 0, 5, &now),
			makeEvalEstimate("fast-green-2", "", 5, 20, 0, 5, &now),
			makeEvalEstimate("expensive-failing", "heavy", 10, 20, 20, 5, &now),
		},
		EvalSets: []EvalSetEstimate{
			{Name: "heavy", ExpectedSetupDurationSeconds: 120, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
		},
	}

	t.Run("slot-only MaxEvals mode prioritizes expensive failing task", func(t *testing.T) {
		selection := SelectEvals(manifest, history, EvalSelectionOptions{MaxEvals: 1, Round: 0})
		if !slices.Equal(selection.Evals, []string{"expensive-failing"}) {
			t.Fatalf("selected tasks = %v, want [expensive-failing]", selection.Evals)
		}
	})

	t.Run("time-budget mode prioritizes expensive failing task before fast passing exploration", func(t *testing.T) {
		selection := SelectEvals(manifest, history, EvalSelectionOptions{TimeBudget: 200 * time.Second, Round: 0})
		if len(selection.Evals) == 0 || selection.Evals[0] != "expensive-failing" {
			t.Fatalf("expected expensive-failing first, got %v", selection.Evals)
		}
	})
}

func TestSelectEvals_BoundedPeriodicExploration(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "fail-1"},
			{ID: "fail-2"},
			{ID: "fail-3"},
			{ID: "fail-4"},
			{ID: "fail-5"},
			{ID: "green-a"},
			{ID: "green-b"},
			{ID: "green-c"},
		},
	}
	history := &HistoryEstimate{
		RunCount: 5,
		Evals: []EvalEstimate{
			makeEvalEstimate("fail-1", "", 20, 20, 20, 5, &t0),
			makeEvalEstimate("fail-2", "", 20, 20, 20, 5, &t0),
			makeEvalEstimate("fail-3", "", 20, 20, 20, 5, &t0),
			makeEvalEstimate("fail-4", "", 20, 20, 20, 5, &t0),
			makeEvalEstimate("fail-5", "", 20, 20, 20, 5, &t0),
			makeEvalEstimate("green-a", "", 20, 20, 0, 5, &t0),
			makeEvalEstimate("green-b", "", 20, 20, 0, 5, &t0),
			makeEvalEstimate("green-c", "", 20, 20, 0, 5, &t0),
		},
	}

	t.Run("rotates across passing tasks over rounds", func(t *testing.T) {
		explored := make(map[string]bool)
		for round := range 3 {
			selection := SelectEvals(manifest, history, EvalSelectionOptions{
				TimeBudget: 100 * time.Second,
				Round:      round,
			})
			if len(selection.Evals) != 5 {
				t.Fatalf("round %d: expected 5 tasks, got %v", round, selection.Evals)
			}
			for _, id := range selection.Evals {
				if strings.HasPrefix(id, "green-") {
					explored[id] = true
				}
			}
		}
		if len(explored) != 3 {
			t.Errorf("expected exploration to rotate across all 3 passing tasks over 3 rounds, saw %v", explored)
		}
	})

	t.Run("does not starve passing task in unopened expensive TaskSet", func(t *testing.T) {
		older := t0.Add(-2 * time.Hour)
		setManifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "a-fail-1", EvalSet: "set-a"},
				{ID: "a-fail-2", EvalSet: "set-a"},
				{ID: "a-fail-3", EvalSet: "set-a"},
				{ID: "a-fail-4", EvalSet: "set-a"},
				{ID: "a-green", EvalSet: "set-a"},
				{ID: "b-green-stale", EvalSet: "set-b"},
			},
		}
		setHistory := &HistoryEstimate{
			RunCount: 5,
			Evals: []EvalEstimate{
				makeEvalEstimate("a-fail-1", "set-a", 10, 20, 20, 5, &t0),
				makeEvalEstimate("a-fail-2", "set-a", 10, 20, 20, 5, &t0),
				makeEvalEstimate("a-fail-3", "set-a", 10, 20, 20, 5, &t0),
				makeEvalEstimate("a-fail-4", "set-a", 10, 20, 20, 5, &t0),
				makeEvalEstimate("a-green", "set-a", 10, 20, 0, 5, &t0),
				makeEvalEstimate("b-green-stale", "set-b", 10, 20, 0, 5, &older),
			},
			EvalSets: []EvalSetEstimate{
				{Name: "set-a", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
				{Name: "set-b", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
			},
		}

		// Exploit uses 4 slots for a-fail-1..4 (175s). Exploration slot chooses stale b-green-stale (130s)
		// over fresher active-set a-green (15s), even though 130s exceeds 20% of 320s (64s).
		selection := SelectEvals(setManifest, setHistory, EvalSelectionOptions{
			TimeBudget: 320 * time.Second,
			MaxEvals:   5,
			Round:      0,
		})
		if !slices.Contains(selection.Evals, "b-green-stale") {
			t.Fatalf("expected stale passing task b-green-stale in unopened EvalSet to be explored, got %v", selection.Evals)
		}
		if selection.EstimatedDurationSeconds > 320 {
			t.Errorf("estimated duration %.1fs exceeds 320s budget", selection.EstimatedDurationSeconds)
		}
	})

	t.Run("small MaxEvals still explores passing tasks periodically", func(t *testing.T) {
		for _, maxEvals := range []int{1, 2} {
			exploredGreen := false
			for round := range explorationCadenceRounds {
				selection := SelectEvals(manifest, history, EvalSelectionOptions{
					MaxEvals: maxEvals,
					Round:    round,
				})
				for _, id := range selection.Evals {
					if strings.HasPrefix(id, "green-") {
						exploredGreen = true
					}
				}
			}
			if !exploredGreen {
				t.Errorf("MaxEvals=%d: expected at least one passing task explored across %d rounds", maxEvals, explorationCadenceRounds)
			}
		}
	})
}

func TestSelectEvals_TaskSetSetupAmortization(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	t.Run("prefers additional task in already-selected EvalSet when both candidates genuinely fit", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{
				{
					Name: "set-a",
					Evals: []v1alpha1.ManifestEval{
						{ID: "a-failing"},
						{ID: "a-green"},
					},
				},
				{
					Name: "set-b",
					Evals: []v1alpha1.ManifestEval{
						{ID: "b-low-signal"},
					},
				},
			},
		}
		history := &HistoryEstimate{
			RunCount: 5,
			Evals: []EvalEstimate{
				makeEvalEstimate("a-failing", "set-a", 10, 20, 20, 5, &now),
				makeEvalEstimate("a-green", "set-a", 10, 20, 0, 5, &now),
				// b-low-signal has higher raw signal than a-green (1/20 failure vs 0/20),
				// but opening set-b incurs 120s setup+teardown vs 5s reset on set-a.
				makeEvalEstimate("b-low-signal", "set-b", 10, 20, 1, 5, &now),
			},
			EvalSets: []EvalSetEstimate{
				{Name: "set-a", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
				{Name: "set-b", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
			},
		}

		// With MaxEvals=2 on Round=0, explorationSlots=0 so Phase 1 has the full 280s budget.
		// After a-failing (130s), 150s remains: BOTH a-green (15s) and b-low-signal (130s) genuinely fit.
		selection := SelectEvals(manifest, history, EvalSelectionOptions{
			TimeBudget: 280 * time.Second,
			MaxEvals:   2,
			Round:      0,
		})
		want := []string{"a-failing", "a-green"}
		if !slices.Equal(selection.Evals, want) {
			t.Fatalf("selected tasks = %v, want %v", selection.Evals, want)
		}
		if math.Abs(selection.EstimatedDurationSeconds-145) > 1e-6 {
			t.Errorf("estimated duration = %.2fs, want 145s", selection.EstimatedDurationSeconds)
		}
	})

	t.Run("unopened EvalSet single-task opening uses setup+teardown cost, not reset cost", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "fast-low-signal", EvalSet: "expensive"},
				{ID: "slow-failing", EvalSet: "expensive"},
			},
		}
		history := &HistoryEstimate{
			RunCount: 5,
			Evals: []EvalEstimate{
				// fast-low-signal has higher reset-only density (0.48/1 = 0.48 vs 1.20/10 = 0.12),
				// but actual single-task density with 100s setup favors slow-failing (1.20/110 vs 0.48/101).
				makeEvalEstimate("fast-low-signal", "expensive", 1, 20, 1, 5, &now),
				makeEvalEstimate("slow-failing", "expensive", 10, 20, 20, 5, &now),
			},
			EvalSets: []EvalSetEstimate{
				{Name: "expensive", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 0, ExpectedTeardownDurationSeconds: 0},
			},
		}

		selection := SelectEvals(manifest, history, EvalSelectionOptions{MaxEvals: 1, Round: 0})
		if !slices.Equal(selection.Evals, []string{"slow-failing"}) {
			t.Fatalf("selected tasks = %v, want [slow-failing]", selection.Evals)
		}
	})

	t.Run("amortizes expensive EvalSet across multiple high-signal tasks", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{ID: "heavy-1", EvalSet: "heavy"},
				{ID: "heavy-2", EvalSet: "heavy"},
				{ID: "heavy-3", EvalSet: "heavy"},
				{ID: "light-low", EvalSet: "light"},
			},
		}
		history := &HistoryEstimate{
			RunCount: 5,
			Evals: []EvalEstimate{
				makeEvalEstimate("heavy-1", "heavy", 10, 20, 20, 5, &now),
				makeEvalEstimate("heavy-2", "heavy", 10, 20, 20, 5, &now),
				makeEvalEstimate("heavy-3", "heavy", 10, 20, 20, 5, &now),
				// Single heavy-1 density (1.20/110 = 0.0109) < light-low (0.48/20 = 0.024),
				// but amortized across 3 failing tasks (3.60/134 = 0.0269) heavy beats light-low.
				makeEvalEstimate("light-low", "light", 10, 20, 1, 5, &now),
			},
			EvalSets: []EvalSetEstimate{
				{Name: "heavy", ExpectedSetupDurationSeconds: 90, ExpectedResetDurationSeconds: 2, ExpectedTeardownDurationSeconds: 10},
				{Name: "light", ExpectedSetupDurationSeconds: 5, ExpectedResetDurationSeconds: 2, ExpectedTeardownDurationSeconds: 5},
			},
		}

		selection := SelectEvals(manifest, history, EvalSelectionOptions{TimeBudget: 135 * time.Second})
		if len(selection.Evals) != 3 {
			t.Fatalf("expected all 3 heavy failing tasks, got %v", selection.Evals)
		}
		for _, id := range []string{"heavy-1", "heavy-2", "heavy-3"} {
			if !slices.Contains(selection.Evals, id) {
				t.Errorf("expected %q in %v", id, selection.Evals)
			}
		}
		if math.Abs(selection.EstimatedDurationSeconds-134) > 1e-6 {
			t.Errorf("estimated duration = %.2fs, want 134s", selection.EstimatedDurationSeconds)
		}
	})
}

func TestSelectEvals_TinyTimeBudgetSelectsSingleBestTask(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "green", EvalSet: "expensive"},
			{ID: "failing", EvalSet: "expensive"},
		},
	}
	history := &HistoryEstimate{
		RunCount: 2,
		Evals: []EvalEstimate{
			makeEvalEstimate("green", "expensive", 30, 20, 0, 2, &now),
			makeEvalEstimate("failing", "expensive", 30, 20, 20, 2, &now),
		},
		EvalSets: []EvalSetEstimate{
			{Name: "expensive", ExpectedSetupDurationSeconds: 120, ExpectedTeardownDurationSeconds: 20},
		},
	}

	selection := SelectEvals(manifest, history, EvalSelectionOptions{
		TimeBudget: 10 * time.Second,
	})
	if !slices.Equal(selection.Evals, []string{"failing"}) {
		t.Fatalf("expected fallback single highest-signal task [failing], got %v", selection.Evals)
	}
}
