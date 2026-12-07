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
	"cmp"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

const (
	defaultExplorationFraction = 0.20
	explorationCadenceRounds   = 5
	defaultTaskDurationSeconds = 30.0
	minimumCostSeconds         = 1e-6
)

// TaskSelectionOptions configures high-signal Task subset selection.
type TaskSelectionOptions struct {
	TimeBudget time.Duration
	MaxTasks   int
	Round      int
}

// TaskSelection holds the ordered Task IDs chosen within budget and their estimated duration.
type TaskSelection struct {
	Tasks                    []string
	EstimatedDurationSeconds float64
}

type selectionCandidate struct {
	id, taskSet             string
	durationSeconds, signal float64
	passing, selected       bool
	estimate                TaskEstimate
}

type taskSelector struct {
	candidates, passing []*selectionCandidate
	taskSets            map[string]TaskSetEstimate
	activeTaskSets      map[string]bool
	totalTime           float64
	maxTasks            int
	result              TaskSelection
}

// SelectTasks chooses a high-signal subset of Tasks from manifest within the configured
// time and/or task-count budget using historical Task and TaskSet estimates.
// Returns an empty TaskSelection when subset selection is unconfigured or no history exists yet.
func SelectTasks(manifest *v1alpha1.Manifest, history *HistoryEstimate, options TaskSelectionOptions) TaskSelection {
	if manifest == nil || history == nil || history.RunCount == 0 || (options.TimeBudget <= 0 && options.MaxTasks <= 0) ||
		!slices.ContainsFunc(history.Tasks, func(task TaskEstimate) bool { return task.ObservationCount > 0 }) {
		return TaskSelection{}
	}
	candidates, taskSets := buildSelectionCandidates(manifest, history)
	if len(candidates) == 0 {
		return TaskSelection{}
	}
	selector := &taskSelector{
		candidates: candidates, passing: orderPassingForExploration(candidates, options.Round),
		taskSets: taskSets, activeTaskSets: make(map[string]bool),
		totalTime: options.TimeBudget.Seconds(), maxTasks: options.MaxTasks,
	}

	if len(selector.passing) == len(candidates) {
		selector.selectExploration(selector.totalTime, selector.maxTasks, false)
	} else {
		exploitSlots, explorationSlots := selector.maxTasks, 0
		if selector.maxTasks > 0 && len(selector.passing) > 0 {
			explorationSlots = int(math.Floor(float64(selector.maxTasks) * defaultExplorationFraction))
			if explorationSlots == 0 && ((options.Round%explorationCadenceRounds)+explorationCadenceRounds)%explorationCadenceRounds == explorationCadenceRounds-1 {
				explorationSlots = 1
			}
			exploitSlots = selector.maxTasks - explorationSlots
		}
		reserveExploration := len(selector.passing) > 0 && (selector.maxTasks <= 0 || explorationSlots > 0)
		exploitTime, explorationTime := selector.totalTime, 0.0
		if selector.totalTime > 0 && reserveExploration {
			explorationTime = selector.totalTime * defaultExplorationFraction
			exploitTime = selector.totalTime - explorationTime
		}
		selector.selectExploit(exploitTime, exploitSlots)
		if reserveExploration {
			selector.selectExploration(explorationTime, explorationSlots, true)
		}
		selector.selectExploit(selector.totalTime, selector.maxTasks)
		selector.selectExploration(selector.totalTime, selector.maxTasks, false)
	}
	if len(selector.result.Tasks) == 0 {
		if len(selector.passing) == len(candidates) {
			selector.record(selector.passing[0], selector.marginalCost(selector.passing[0]))
		} else if chosen, cost := selector.pickNextExploit(false, math.Inf(1), 1); chosen != nil {
			selector.record(chosen, cost)
		}
	}
	return selector.result
}

func (selector *taskSelector) record(candidate *selectionCandidate, cost float64) {
	candidate.selected = true
	selector.result.Tasks = append(selector.result.Tasks, candidate.id)
	selector.result.EstimatedDurationSeconds += cost
	if candidate.taskSet != "" {
		selector.activeTaskSets[candidate.taskSet] = true
	}
}

func (selector *taskSelector) selectExploit(timeLimit float64, slotLimit int) {
	for usedTime, usedSlots := 0.0, 0; selector.maxTasks <= 0 || (usedSlots < slotLimit && len(selector.result.Tasks) < selector.maxTasks); {
		remainingTime, remainingSlots := math.Inf(1), len(selector.candidates)
		if selector.totalTime > 0 {
			if remainingTime = min(selector.totalTime-selector.result.EstimatedDurationSeconds, timeLimit-usedTime); remainingTime <= 0 {
				return
			}
		}
		if selector.maxTasks > 0 {
			remainingSlots = min(selector.maxTasks-len(selector.result.Tasks), slotLimit-usedSlots)
		}
		chosen, cost := selector.pickNextExploit(selector.totalTime > 0, remainingTime, remainingSlots)
		if chosen == nil {
			return
		}
		selector.record(chosen, cost)
		usedTime, usedSlots = usedTime+cost, usedSlots+1
	}
}

func (selector *taskSelector) selectExploration(timeLimit float64, slotLimit int, allowOneOverSlice bool) {
	for usedTime, usedSlots, i := 0.0, 0, 0; i < len(selector.passing); i++ {
		candidate := selector.passing[i]
		if candidate.selected {
			continue
		}
		if selector.maxTasks > 0 && (usedSlots >= slotLimit || len(selector.result.Tasks) >= selector.maxTasks) {
			return
		}
		cost := selector.marginalCost(candidate)
		if selector.totalTime > 0 && (selector.result.EstimatedDurationSeconds+cost > selector.totalTime ||
			(usedTime+cost > timeLimit && (!allowOneOverSlice || usedSlots > 0))) {
			continue
		}
		selector.record(candidate, cost)
		usedTime, usedSlots = usedTime+cost, usedSlots+1
		if selector.totalTime > 0 && usedTime >= timeLimit {
			return
		}
	}
}

func (selector *taskSelector) pickNextExploit(hasTime bool, remainingTime float64, remainingSlots int) (*selectionCandidate, float64) {
	if remainingSlots <= 0 {
		return nil, 0
	}
	var best *selectionCandidate
	bestDensity, bestCost := -1.0, 0.0
	consider := func(candidate *selectionCandidate, density, cost float64) {
		if best == nil || isBetterChoice(density, candidate.signal, candidate.id, bestDensity, best.signal, best.id) {
			best, bestDensity, bestCost = candidate, density, cost
		}
	}
	unopened := make(map[string][]*selectionCandidate)
	for _, candidate := range selector.candidates {
		isActive := candidate.taskSet != "" && selector.activeTaskSets[candidate.taskSet]
		if candidate.selected || (candidate.passing && !isActive) {
			continue
		}
		if candidate.taskSet == "" || isActive {
			if cost := selector.marginalCost(candidate); !hasTime || cost <= remainingTime {
				consider(candidate, candidate.signal/max(cost, minimumCostSeconds), cost)
			}
		} else {
			unopened[candidate.taskSet] = append(unopened[candidate.taskSet], candidate)
		}
	}
	for taskSetName, group := range unopened {
		evaluateUnopenedTaskSet(group, selector.taskSets[taskSetName], hasTime, remainingTime, remainingSlots, consider)
	}
	return best, bestCost
}

func evaluateUnopenedTaskSet(group []*selectionCandidate, estimate TaskSetEstimate, hasTime bool, remainingTime float64, remainingSlots int, consider func(*selectionCandidate, float64, float64)) {
	setupTeardown, resetSeconds := taskSetCosts(estimate)
	var fitting []*selectionCandidate
	for _, candidate := range group {
		if singleCost := setupTeardown + candidate.durationSeconds; !hasTime || singleCost <= remainingTime {
			fitting = append(fitting, candidate)
			consider(candidate, candidate.signal/max(singleCost, minimumCostSeconds), singleCost)
		}
	}
	if remainingSlots <= 1 || len(fitting) <= 1 {
		return
	}
	slices.SortFunc(fitting, func(a, b *selectionCandidate) int {
		return cmp.Or(cmp.Compare(b.signal/max(resetSeconds+b.durationSeconds, minimumCostSeconds), a.signal/max(resetSeconds+a.durationSeconds, minimumCostSeconds)), cmp.Compare(b.signal, a.signal), strings.Compare(a.id, b.id))
	})
	prefixScore, prefixCost, starterDensity := 0.0, setupTeardown, -1.0
	var starter *selectionCandidate
	for i, candidate := range fitting[:min(len(fitting), remainingSlots)] {
		stepCost := candidate.durationSeconds
		if i > 0 {
			stepCost += resetSeconds
		}
		if hasTime && prefixCost+stepCost > remainingTime {
			return
		}
		prefixCost, prefixScore = prefixCost+stepCost, prefixScore+candidate.signal
		if density := candidate.signal / max(setupTeardown+candidate.durationSeconds, minimumCostSeconds); starter == nil || isBetterChoice(density, candidate.signal, candidate.id, starterDensity, starter.signal, starter.id) {
			starter, starterDensity = candidate, density
		}
		if i > 0 {
			consider(starter, prefixScore/max(prefixCost, minimumCostSeconds), setupTeardown+starter.durationSeconds)
		}
	}
}

func (selector *taskSelector) marginalCost(candidate *selectionCandidate) float64 {
	if candidate.taskSet == "" {
		return candidate.durationSeconds
	}
	setupTeardown, resetSeconds := taskSetCosts(selector.taskSets[candidate.taskSet])
	if selector.activeTaskSets[candidate.taskSet] {
		return resetSeconds + candidate.durationSeconds
	}
	return setupTeardown + candidate.durationSeconds
}

func buildSelectionCandidates(manifest *v1alpha1.Manifest, history *HistoryEstimate) ([]*selectionCandidate, map[string]TaskSetEstimate) {
	taskSets := make(map[string]TaskSetEstimate, len(history.TaskSets))
	for _, taskSet := range history.TaskSets {
		taskSets[taskSet.Name] = taskSet
	}
	var allDurations []float64
	for _, task := range history.Tasks {
		if task.ExpectedDurationSeconds > 0 {
			allDurations = append(allDurations, task.ExpectedDurationSeconds)
		}
	}
	fallbackDuration := cmp.Or(stats.Median(allDurations), defaultTaskDurationSeconds)

	seen := make(map[string]bool)
	var candidates []*selectionCandidate
	addTask := func(taskID, manifestTaskSet string) {
		if taskID == "" || seen[taskID] {
			return
		}
		seen[taskID] = true
		estimate := history.Task(taskID)
		failureRate := estimate.FailureLikelihood
		candidates = append(candidates, &selectionCandidate{
			id: taskID, taskSet: cmp.Or(manifestTaskSet, estimate.TaskSet),
			durationSeconds: cmp.Or(max(estimate.ExpectedDurationSeconds, 0), fallbackDuration),
			signal:          failureRate + 2*failureRate*(1-failureRate) + 2*estimate.Uncertainty,
			passing:         estimate.Samples > 0 && estimate.Failures == 0,
			estimate:        estimate,
		})
	}
	for _, eval := range manifest.Evals {
		addTask(eval.ID, eval.EvalSet)
	}
	for _, evalSet := range manifest.EvalSets {
		for _, eval := range evalSet.Evals {
			addTask(eval.ID, cmp.Or(eval.EvalSet, evalSet.Name))
		}
	}
	return candidates, taskSets
}

func orderPassingForExploration(candidates []*selectionCandidate, round int) []*selectionCandidate {
	var passing []*selectionCandidate
	for _, candidate := range candidates {
		if candidate.passing {
			passing = append(passing, candidate)
		}
	}
	slices.SortFunc(passing, func(a, b *selectionCandidate) int {
		return cmp.Or(cmp.Compare(a.estimate.Samples, b.estimate.Samples), cmp.Compare(a.estimate.ObservationCount, b.estimate.ObservationCount), observedTime(a).Compare(observedTime(b)), strings.Compare(a.id, b.id))
	})
	for start := 0; start < len(passing); {
		end := start + 1
		for end < len(passing) && passing[end].estimate.Samples == passing[start].estimate.Samples &&
			passing[end].estimate.ObservationCount == passing[start].estimate.ObservationCount &&
			observedTime(passing[end]).Equal(observedTime(passing[start])) {
			end++
		}
		if tieGroupLength := end - start; tieGroupLength > 1 {
			if offset := ((round % tieGroupLength) + tieGroupLength) % tieGroupLength; offset > 0 {
				slices.Reverse(passing[start : start+offset])
				slices.Reverse(passing[start+offset : end])
				slices.Reverse(passing[start:end])
			}
		}
		start = end
	}
	return passing
}

func taskSetCosts(estimate TaskSetEstimate) (float64, float64) {
	return max(estimate.ExpectedSetupDurationSeconds, 0) + max(estimate.ExpectedTeardownDurationSeconds, 0),
		max(estimate.ExpectedResetDurationSeconds, 0)
}

func isBetterChoice(density, signal float64, id string, bestDensity, bestSignal float64, bestID string) bool {
	if math.Abs(density-bestDensity) > 1e-12 {
		return density > bestDensity
	}
	if math.Abs(signal-bestSignal) > 1e-12 {
		return signal > bestSignal
	}
	return id < bestID
}

func observedTime(candidate *selectionCandidate) time.Time {
	if candidate.estimate.LastObservedAt == nil {
		return time.Time{}
	}
	return *candidate.estimate.LastObservedAt
}
