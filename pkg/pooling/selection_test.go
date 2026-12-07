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

func makeTaskEstimate(id, taskSet string, durationSeconds float64, samples, failures, observations int, lastObserved *time.Time) TaskEstimate {
	smoothed := stats.SmoothedProportion(failures, samples, stats.DefaultConfidence)
	return TaskEstimate{
		ID:                      id,
		TaskSet:                 taskSet,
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

func TestSelectTasks_UnconfiguredOrNoHistoryReturnsEmpty(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{ID: "task-a"}, {ID: "task-b"}},
	}
	history := &HistoryEstimate{
		RunCount: 2,
		Tasks: []TaskEstimate{
			makeTaskEstimate("task-a", "", 20, 10, 5, 2, &now),
			makeTaskEstimate("task-b", "", 20, 10, 0, 2, &now),
		},
	}

	cases := []struct {
		name     string
		manifest *v1alpha1.Manifest
		history  *HistoryEstimate
		options  TaskSelectionOptions
	}{
		{name: "nil manifest", manifest: nil, history: history, options: TaskSelectionOptions{MaxTasks: 1}},
		{name: "nil history", manifest: manifest, history: nil, options: TaskSelectionOptions{MaxTasks: 1}},
		{name: "zero runs in history", manifest: manifest, history: &HistoryEstimate{RunCount: 0, Tasks: history.Tasks}, options: TaskSelectionOptions{MaxTasks: 1}},
		{name: "no task observations yet", manifest: manifest, history: &HistoryEstimate{RunCount: 1, Tasks: []TaskEstimate{makeTaskEstimate("task-a", "", 0, 0, 0, 0, nil)}}, options: TaskSelectionOptions{MaxTasks: 1}},
		{name: "no budget configured", manifest: manifest, history: history, options: TaskSelectionOptions{}},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			selection := SelectTasks(tc.manifest, tc.history, tc.options)
			if len(selection.Tasks) != 0 {
				t.Fatalf("expected empty selection, got %v", selection.Tasks)
			}
		})
	}
}

func TestSelectTasks_FavorsFailingFlakyAndUncertainWithinBudget(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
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
		Tasks: []TaskEstimate{
			makeTaskEstimate("green-1", "", 20, 20, 0, 5, &now),
			makeTaskEstimate("green-2", "", 20, 20, 0, 5, &now),
			makeTaskEstimate("green-3", "", 20, 20, 0, 5, &now),
			makeTaskEstimate("green-4", "", 20, 20, 0, 5, &now),
			makeTaskEstimate("failing", "", 20, 20, 20, 5, &now),
			makeTaskEstimate("flaky", "", 20, 20, 10, 5, &now),
		},
	}

	// Budget of 80s allows 4 tasks of 20s: 3 high-signal (unseen, flaky, failing) + 1 passing exploration task.
	selection := SelectTasks(manifest, history, TaskSelectionOptions{
		TimeBudget: 80 * time.Second,
		Round:      1,
	})

	if len(selection.Tasks) != 4 {
		t.Fatalf("expected 4 tasks within 80s budget, got %v", selection.Tasks)
	}
	if selection.EstimatedDurationSeconds > 80 {
		t.Fatalf("estimated duration %.1fs exceeds 80s budget", selection.EstimatedDurationSeconds)
	}
	for _, want := range []string{"unseen", "flaky", "failing"} {
		if !slices.Contains(selection.Tasks, want) {
			t.Errorf("expected high-signal task %q in selection %v", want, selection.Tasks)
		}
	}
	greenCount := 0
	for _, id := range selection.Tasks {
		if strings.HasPrefix(id, "green-") {
			greenCount++
		}
	}
	if greenCount != 1 {
		t.Errorf("expected 1 bounded exploration passing task, got %d in %v", greenCount, selection.Tasks)
	}
}

func TestSelectTasks_FastStandalonePassingDoesNotCrowdOutExpensiveFailing(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{ID: "fast-green-1"},
			{ID: "fast-green-2"},
			{ID: "expensive-failing", TaskSet: "heavy"},
		},
	}
	history := &HistoryEstimate{
		RunCount: 5,
		Tasks: []TaskEstimate{
			makeTaskEstimate("fast-green-1", "", 5, 20, 0, 5, &now),
			makeTaskEstimate("fast-green-2", "", 5, 20, 0, 5, &now),
			makeTaskEstimate("expensive-failing", "heavy", 10, 20, 20, 5, &now),
		},
		TaskSets: []TaskSetEstimate{
			{Name: "heavy", ExpectedSetupDurationSeconds: 120, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
		},
	}

	t.Run("slot-only MaxTasks mode prioritizes expensive failing task", func(t *testing.T) {
		selection := SelectTasks(manifest, history, TaskSelectionOptions{MaxTasks: 1, Round: 0})
		if !slices.Equal(selection.Tasks, []string{"expensive-failing"}) {
			t.Fatalf("selected tasks = %v, want [expensive-failing]", selection.Tasks)
		}
	})

	t.Run("time-budget mode prioritizes expensive failing task before fast passing exploration", func(t *testing.T) {
		selection := SelectTasks(manifest, history, TaskSelectionOptions{TimeBudget: 200 * time.Second, Round: 0})
		if len(selection.Tasks) == 0 || selection.Tasks[0] != "expensive-failing" {
			t.Fatalf("expected expensive-failing first, got %v", selection.Tasks)
		}
	})
}

func TestSelectTasks_BoundedPeriodicExploration(t *testing.T) {
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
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
		Tasks: []TaskEstimate{
			makeTaskEstimate("fail-1", "", 20, 20, 20, 5, &t0),
			makeTaskEstimate("fail-2", "", 20, 20, 20, 5, &t0),
			makeTaskEstimate("fail-3", "", 20, 20, 20, 5, &t0),
			makeTaskEstimate("fail-4", "", 20, 20, 20, 5, &t0),
			makeTaskEstimate("fail-5", "", 20, 20, 20, 5, &t0),
			makeTaskEstimate("green-a", "", 20, 20, 0, 5, &t0),
			makeTaskEstimate("green-b", "", 20, 20, 0, 5, &t0),
			makeTaskEstimate("green-c", "", 20, 20, 0, 5, &t0),
		},
	}

	t.Run("rotates across passing tasks over rounds", func(t *testing.T) {
		explored := make(map[string]bool)
		for round := range 3 {
			selection := SelectTasks(manifest, history, TaskSelectionOptions{
				TimeBudget: 100 * time.Second,
				Round:      round,
			})
			if len(selection.Tasks) != 5 {
				t.Fatalf("round %d: expected 5 tasks, got %v", round, selection.Tasks)
			}
			for _, id := range selection.Tasks {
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
			Tasks: []v1alpha1.ManifestTask{
				{ID: "a-fail-1", TaskSet: "set-a"},
				{ID: "a-fail-2", TaskSet: "set-a"},
				{ID: "a-fail-3", TaskSet: "set-a"},
				{ID: "a-fail-4", TaskSet: "set-a"},
				{ID: "a-green", TaskSet: "set-a"},
				{ID: "b-green-stale", TaskSet: "set-b"},
			},
		}
		setHistory := &HistoryEstimate{
			RunCount: 5,
			Tasks: []TaskEstimate{
				makeTaskEstimate("a-fail-1", "set-a", 10, 20, 20, 5, &t0),
				makeTaskEstimate("a-fail-2", "set-a", 10, 20, 20, 5, &t0),
				makeTaskEstimate("a-fail-3", "set-a", 10, 20, 20, 5, &t0),
				makeTaskEstimate("a-fail-4", "set-a", 10, 20, 20, 5, &t0),
				makeTaskEstimate("a-green", "set-a", 10, 20, 0, 5, &t0),
				makeTaskEstimate("b-green-stale", "set-b", 10, 20, 0, 5, &older),
			},
			TaskSets: []TaskSetEstimate{
				{Name: "set-a", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
				{Name: "set-b", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
			},
		}

		// Exploit uses 4 slots for a-fail-1..4 (175s). Exploration slot chooses stale b-green-stale (130s)
		// over fresher active-set a-green (15s), even though 130s exceeds 20% of 320s (64s).
		selection := SelectTasks(setManifest, setHistory, TaskSelectionOptions{
			TimeBudget: 320 * time.Second,
			MaxTasks:   5,
			Round:      0,
		})
		if !slices.Contains(selection.Tasks, "b-green-stale") {
			t.Fatalf("expected stale passing task b-green-stale in unopened TaskSet to be explored, got %v", selection.Tasks)
		}
		if selection.EstimatedDurationSeconds > 320 {
			t.Errorf("estimated duration %.1fs exceeds 320s budget", selection.EstimatedDurationSeconds)
		}
	})

	t.Run("small MaxTasks still explores passing tasks periodically", func(t *testing.T) {
		for _, maxTasks := range []int{1, 2} {
			exploredGreen := false
			for round := range explorationCadenceRounds {
				selection := SelectTasks(manifest, history, TaskSelectionOptions{
					MaxTasks: maxTasks,
					Round:    round,
				})
				for _, id := range selection.Tasks {
					if strings.HasPrefix(id, "green-") {
						exploredGreen = true
					}
				}
			}
			if !exploredGreen {
				t.Errorf("MaxTasks=%d: expected at least one passing task explored across %d rounds", maxTasks, explorationCadenceRounds)
			}
		}
	})
}

func TestSelectTasks_TaskSetSetupAmortization(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	t.Run("prefers additional task in already-selected TaskSet when both candidates genuinely fit", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			TaskSets: []v1alpha1.ManifestTaskSet{
				{
					Name: "set-a",
					Tasks: []v1alpha1.ManifestTask{
						{ID: "a-failing"},
						{ID: "a-green"},
					},
				},
				{
					Name: "set-b",
					Tasks: []v1alpha1.ManifestTask{
						{ID: "b-low-signal"},
					},
				},
			},
		}
		history := &HistoryEstimate{
			RunCount: 5,
			Tasks: []TaskEstimate{
				makeTaskEstimate("a-failing", "set-a", 10, 20, 20, 5, &now),
				makeTaskEstimate("a-green", "set-a", 10, 20, 0, 5, &now),
				// b-low-signal has higher raw signal than a-green (1/20 failure vs 0/20),
				// but opening set-b incurs 120s setup+teardown vs 5s reset on set-a.
				makeTaskEstimate("b-low-signal", "set-b", 10, 20, 1, 5, &now),
			},
			TaskSets: []TaskSetEstimate{
				{Name: "set-a", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
				{Name: "set-b", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 5, ExpectedTeardownDurationSeconds: 20},
			},
		}

		// With MaxTasks=2 on Round=0, explorationSlots=0 so Phase 1 has the full 280s budget.
		// After a-failing (130s), 150s remains: BOTH a-green (15s) and b-low-signal (130s) genuinely fit.
		selection := SelectTasks(manifest, history, TaskSelectionOptions{
			TimeBudget: 280 * time.Second,
			MaxTasks:   2,
			Round:      0,
		})
		want := []string{"a-failing", "a-green"}
		if !slices.Equal(selection.Tasks, want) {
			t.Fatalf("selected tasks = %v, want %v", selection.Tasks, want)
		}
		if math.Abs(selection.EstimatedDurationSeconds-145) > 1e-6 {
			t.Errorf("estimated duration = %.2fs, want 145s", selection.EstimatedDurationSeconds)
		}
	})

	t.Run("unopened TaskSet single-task opening uses setup+teardown cost, not reset cost", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{
				{ID: "fast-low-signal", TaskSet: "expensive"},
				{ID: "slow-failing", TaskSet: "expensive"},
			},
		}
		history := &HistoryEstimate{
			RunCount: 5,
			Tasks: []TaskEstimate{
				// fast-low-signal has higher reset-only density (0.48/1 = 0.48 vs 1.20/10 = 0.12),
				// but actual single-task density with 100s setup favors slow-failing (1.20/110 vs 0.48/101).
				makeTaskEstimate("fast-low-signal", "expensive", 1, 20, 1, 5, &now),
				makeTaskEstimate("slow-failing", "expensive", 10, 20, 20, 5, &now),
			},
			TaskSets: []TaskSetEstimate{
				{Name: "expensive", ExpectedSetupDurationSeconds: 100, ExpectedResetDurationSeconds: 0, ExpectedTeardownDurationSeconds: 0},
			},
		}

		selection := SelectTasks(manifest, history, TaskSelectionOptions{MaxTasks: 1, Round: 0})
		if !slices.Equal(selection.Tasks, []string{"slow-failing"}) {
			t.Fatalf("selected tasks = %v, want [slow-failing]", selection.Tasks)
		}
	})

	t.Run("amortizes expensive TaskSet across multiple high-signal tasks", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{
				{ID: "heavy-1", TaskSet: "heavy"},
				{ID: "heavy-2", TaskSet: "heavy"},
				{ID: "heavy-3", TaskSet: "heavy"},
				{ID: "light-low", TaskSet: "light"},
			},
		}
		history := &HistoryEstimate{
			RunCount: 5,
			Tasks: []TaskEstimate{
				makeTaskEstimate("heavy-1", "heavy", 10, 20, 20, 5, &now),
				makeTaskEstimate("heavy-2", "heavy", 10, 20, 20, 5, &now),
				makeTaskEstimate("heavy-3", "heavy", 10, 20, 20, 5, &now),
				// Single heavy-1 density (1.20/110 = 0.0109) < light-low (0.48/20 = 0.024),
				// but amortized across 3 failing tasks (3.60/134 = 0.0269) heavy beats light-low.
				makeTaskEstimate("light-low", "light", 10, 20, 1, 5, &now),
			},
			TaskSets: []TaskSetEstimate{
				{Name: "heavy", ExpectedSetupDurationSeconds: 90, ExpectedResetDurationSeconds: 2, ExpectedTeardownDurationSeconds: 10},
				{Name: "light", ExpectedSetupDurationSeconds: 5, ExpectedResetDurationSeconds: 2, ExpectedTeardownDurationSeconds: 5},
			},
		}

		selection := SelectTasks(manifest, history, TaskSelectionOptions{TimeBudget: 135 * time.Second})
		if len(selection.Tasks) != 3 {
			t.Fatalf("expected all 3 heavy failing tasks, got %v", selection.Tasks)
		}
		for _, id := range []string{"heavy-1", "heavy-2", "heavy-3"} {
			if !slices.Contains(selection.Tasks, id) {
				t.Errorf("expected %q in %v", id, selection.Tasks)
			}
		}
		if math.Abs(selection.EstimatedDurationSeconds-134) > 1e-6 {
			t.Errorf("estimated duration = %.2fs, want 134s", selection.EstimatedDurationSeconds)
		}
	})
}

func TestSelectTasks_TinyTimeBudgetSelectsSingleBestTask(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{ID: "green", TaskSet: "expensive"},
			{ID: "failing", TaskSet: "expensive"},
		},
	}
	history := &HistoryEstimate{
		RunCount: 2,
		Tasks: []TaskEstimate{
			makeTaskEstimate("green", "expensive", 30, 20, 0, 2, &now),
			makeTaskEstimate("failing", "expensive", 30, 20, 20, 2, &now),
		},
		TaskSets: []TaskSetEstimate{
			{Name: "expensive", ExpectedSetupDurationSeconds: 120, ExpectedTeardownDurationSeconds: 20},
		},
	}

	selection := SelectTasks(manifest, history, TaskSelectionOptions{
		TimeBudget: 10 * time.Second,
	})
	if !slices.Equal(selection.Tasks, []string{"failing"}) {
		t.Fatalf("expected fallback single highest-signal task [failing], got %v", selection.Tasks)
	}
}
