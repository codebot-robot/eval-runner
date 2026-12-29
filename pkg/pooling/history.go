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
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

// DefaultHistoryMaxRuns is the default number of recent Runs aggregated by EstimateHistory.
const DefaultHistoryMaxRuns = 20

// HistoryEstimateOptions configures filtering and windowing for EstimateHistory.
type HistoryEstimateOptions struct {
	Repository forge.RepoRef
	Branch     string
	Model      string
	MaxRuns    int
	KnownEvals []string
}

// EvalEstimate summarizes duration, failure likelihood, uncertainty, and error rate for a Task.
type EvalEstimate struct {
	ID                            string         `json:"id"`
	EvalSet                       string         `json:"evalSet,omitempty"`
	ExpectedDurationSeconds       float64        `json:"expectedDurationSeconds"`
	ExpectedSampleDurationSeconds float64        `json:"expectedSampleDurationSeconds,omitempty"`
	FailureLikelihood             float64        `json:"failureLikelihood"`
	FailureLikelihoodCI           stats.Interval `json:"failureLikelihoodCI"`
	Uncertainty                   float64        `json:"uncertainty"`
	Samples                       int            `json:"samples"`
	Failures                      int            `json:"failures"`
	CrossModelSpread              float64        `json:"crossModelSpread,omitempty"`
	InfrastructureErrorRate       float64        `json:"infrastructureErrorRate"`
	ObservationCount              int            `json:"observationCount"`
	LastObservedAt                *time.Time     `json:"lastObservedAt,omitempty"`
}

// EvalSetEstimate summarizes lifecycle durations and setup failure rate for a TaskSet.
type EvalSetEstimate struct {
	Name                            string     `json:"name"`
	ExpectedSetupDurationSeconds    float64    `json:"expectedSetupDurationSeconds"`
	ExpectedResetDurationSeconds    float64    `json:"expectedResetDurationSeconds"`
	ExpectedTeardownDurationSeconds float64    `json:"expectedTeardownDurationSeconds"`
	SetupFailureRate                float64    `json:"setupFailureRate"`
	SetupAttempts                   int        `json:"setupAttempts"`
	ObservationCount                int        `json:"observationCount"`
	LastObservedAt                  *time.Time `json:"lastObservedAt,omitempty"`
}

// HistoryEstimate holds per-Task and per-EvalSet estimates derived from recent Run history.
type HistoryEstimate struct {
	Repository string            `json:"repository,omitempty"`
	Branch     string            `json:"branch,omitempty"`
	Model      string            `json:"model,omitempty"`
	RunCount   int               `json:"runCount"`
	Evals      []EvalEstimate    `json:"evals"`
	EvalSets   []EvalSetEstimate `json:"evalSets"`
}

type evalAccumulator struct {
	taskSet                                                     string
	scoredDurations, sampleDurations, allDurations              []float64
	samples, failures, attempts, infrastructureErrors, observed int
	lastObservedAt                                              time.Time
}

// Task returns the estimate for taskID, or a sparse zero-observation prior if unseen.
func (history *HistoryEstimate) Eval(taskID string) EvalEstimate {
	if history != nil {
		if index := slices.IndexFunc(history.Evals, func(task EvalEstimate) bool { return task.ID == taskID }); index >= 0 {
			return history.Evals[index]
		}
	}
	return finalizeEvalEstimate(taskID, nil)
}

// EstimateHistory aggregates recent completed and failed non-replay Runs for a tracked
// (repository, branch, model) into per-Task and per-EvalSet estimates.
// When options.Model is empty, the newest matching Run's model is used.
func EstimateHistory(runs []*v1alpha1.Run, options HistoryEstimateOptions) *HistoryEstimate {
	matched, allModelRuns, resolvedModel := selectHistoryRuns(runs, options)
	evals := estimateEvals(matched, options.KnownEvals)
	maxRuns := options.MaxRuns
	if maxRuns <= 0 {
		maxRuns = DefaultHistoryMaxRuns
	}
	if spreadByID := computeCrossModelSpread(allModelRuns, maxRuns); len(spreadByID) > 0 {
		for i := range evals {
			evals[i].CrossModelSpread = spreadByID[evals[i].ID]
		}
	}
	result := &HistoryEstimate{
		Branch:   options.Branch,
		Model:    resolvedModel,
		RunCount: len(matched),
		Evals:    evals,
		EvalSets: estimateEvalSets(matched),
	}
	if !options.Repository.IsZero() {
		result.Repository = options.Repository.String()
	}
	return result
}

func estimateEvals(runs []*v1alpha1.Run, knownEvals []string) []EvalEstimate {
	byID := make(map[string]*evalAccumulator, len(knownEvals))
	for _, taskID := range knownEvals {
		if taskID != "" && byID[taskID] == nil {
			byID[taskID] = &evalAccumulator{}
		}
	}
	for _, run := range runs {
		runTime, _ := RunCommitTime(run)
		for _, task := range run.Status.Evals {
			if task.ID == "" || (task.Phase != v1alpha1.EvalPhaseCompleted && task.Phase != v1alpha1.EvalPhaseFailed) {
				continue
			}
			accumulator := byID[task.ID]
			if accumulator == nil {
				accumulator = &evalAccumulator{}
				byID[task.ID] = accumulator
			}
			accumulator.observed++
			if accumulator.observed == 1 {
				accumulator.taskSet = task.EvalSet
			}
			observedAt := runTime.UTC()
			if task.FinishedAt != nil && !task.FinishedAt.IsZero() {
				observedAt = task.FinishedAt.Time.UTC()
			}
			if observedAt.After(accumulator.lastObservedAt) {
				accumulator.lastObservedAt = observedAt
			}
			scoredSamples := 0
			if counts, ok := ExtractEvalCounts(task); ok {
				scoredSamples = max(counts.Successes, counts.Samples-max(task.ErrorSamples, 0))
				accumulator.samples += scoredSamples
				accumulator.failures += max(scoredSamples-counts.Successes, 0)
			}
			if task.StartedAt != nil && task.FinishedAt != nil && !task.StartedAt.IsZero() && !task.FinishedAt.IsZero() {
				if seconds := task.FinishedAt.Sub(task.StartedAt.Time).Seconds(); seconds >= 0 {
					accumulator.allDurations = append(accumulator.allDurations, seconds)
					if scoredSamples > 0 {
						accumulator.scoredDurations = append(accumulator.scoredDurations, seconds)
						accumulator.sampleDurations = append(accumulator.sampleDurations, seconds/float64(scoredSamples))
					}
				}
			}
			priorFailures := max(task.FailureAttempts, 0)
			accumulator.attempts += 1 + priorFailures
			accumulator.infrastructureErrors += priorFailures
			if (task.Phase == v1alpha1.EvalPhaseFailed && scoredSamples == 0) || task.ErrorSamples > 0 {
				accumulator.infrastructureErrors++
			}
		}
	}
	estimates := make([]EvalEstimate, 0, len(byID))
	for taskID, accumulator := range byID {
		estimates = append(estimates, finalizeEvalEstimate(taskID, accumulator))
	}
	slices.SortFunc(estimates, func(a, b EvalEstimate) int { return strings.Compare(a.ID, b.ID) })
	return estimates
}

func finalizeEvalEstimate(taskID string, accumulator *evalAccumulator) EvalEstimate {
	if accumulator == nil {
		accumulator = &evalAccumulator{}
	}
	failure := stats.SmoothedProportion(accumulator.failures, accumulator.samples, stats.DefaultConfidence)
	durations := accumulator.scoredDurations
	if len(durations) == 0 {
		durations = accumulator.allDurations
	}
	sampleDurations := accumulator.sampleDurations
	if len(sampleDurations) == 0 {
		sampleDurations = accumulator.allDurations
	}
	return EvalEstimate{
		ID:                            taskID,
		EvalSet:                       accumulator.taskSet,
		ExpectedDurationSeconds:       stats.Median(durations),
		ExpectedSampleDurationSeconds: stats.Median(sampleDurations),
		FailureLikelihood:             failure.Point,
		FailureLikelihoodCI:           failure.CI,
		Uncertainty:                   (failure.CI.Upper - failure.CI.Lower) / 2.0,
		Samples:                       accumulator.samples,
		Failures:                      accumulator.failures,
		InfrastructureErrorRate:       ratio(accumulator.infrastructureErrors, accumulator.attempts),
		ObservationCount:              accumulator.observed,
		LastObservedAt:                timePointer(accumulator.lastObservedAt),
	}
}

func estimateEvalSets(runs []*v1alpha1.Run) []EvalSetEstimate {
	type evalSetAccumulator struct {
		setup, reset, teardown               []float64
		setupAttempts, setupFailed, observed int
		lastObservedAt                       time.Time
	}
	byName := make(map[string]*evalSetAccumulator)
	for _, run := range runs {
		runTime, _ := RunCommitTime(run)
		for _, pool := range run.Status.EvalSetPools {
			if pool.Name == "" || pool.Timing == nil {
				continue
			}
			accumulator := byName[pool.Name]
			if accumulator == nil {
				accumulator = &evalSetAccumulator{}
			}
			setupCount, setupFailed := recordStepTiming(pool.Timing.Setup, &accumulator.setup)
			resetCount, _ := recordStepTiming(pool.Timing.Reset, &accumulator.reset)
			teardownCount, _ := recordStepTiming(pool.Timing.Teardown, &accumulator.teardown)
			if setupCount+resetCount+teardownCount == 0 {
				continue
			}
			byName[pool.Name] = accumulator
			accumulator.observed++
			if runTime.After(accumulator.lastObservedAt) {
				accumulator.lastObservedAt = runTime.UTC()
			}
			accumulator.setupAttempts += setupCount
			accumulator.setupFailed += setupFailed
		}
	}
	estimates := make([]EvalSetEstimate, 0, len(byName))
	for name, accumulator := range byName {
		estimates = append(estimates, EvalSetEstimate{
			Name:                            name,
			ExpectedSetupDurationSeconds:    stats.Median(accumulator.setup),
			ExpectedResetDurationSeconds:    stats.Median(accumulator.reset),
			ExpectedTeardownDurationSeconds: stats.Median(accumulator.teardown),
			SetupFailureRate:                ratio(accumulator.setupFailed, accumulator.setupAttempts),
			SetupAttempts:                   accumulator.setupAttempts,
			ObservationCount:                accumulator.observed,
			LastObservedAt:                  timePointer(accumulator.lastObservedAt),
		})
	}
	slices.SortFunc(estimates, func(a, b EvalSetEstimate) int { return strings.Compare(a.Name, b.Name) })
	return estimates
}

func selectHistoryRuns(runs []*v1alpha1.Run, options HistoryEstimateOptions) ([]*v1alpha1.Run, []*v1alpha1.Run, string) {
	maxRuns := options.MaxRuns
	if maxRuns <= 0 {
		maxRuns = DefaultHistoryMaxRuns
	}
	var eligible []*v1alpha1.Run
	for _, run := range runs {
		if run == nil || (run.Status.Phase != v1alpha1.RunPhaseCompleted && run.Status.Phase != v1alpha1.RunPhaseFailed) ||
			strings.TrimSpace(run.Spec.Model) == "" || run.Labels[consumer.LabelPR] != "" ||
			strings.EqualFold(strings.TrimSpace(run.Annotations[discovery.AnnotationModelCacheMode]), "replay") ||
			!runMatchesRepository(run, options.Repository) {
			continue
		}
		if options.Branch != "" {
			runBranch := run.Labels[consumer.LabelBranch]
			if runBranch == "" || (runBranch != options.Branch && runBranch != consumer.SanitizeLabelValue(options.Branch)) {
				continue
			}
		}
		eligible = append(eligible, run)
	}
	slices.SortFunc(eligible, func(a, b *v1alpha1.Run) int {
		aTime, _ := RunCommitTime(a)
		bTime, _ := RunCommitTime(b)
		return cmp.Or(bTime.Compare(aTime), b.CreationTimestamp.Time.Compare(a.CreationTimestamp.Time), strings.Compare(b.Name, a.Name))
	})
	model := options.Model
	if model == "" && len(eligible) > 0 {
		model = eligible[0].Spec.Model
	}
	var matched []*v1alpha1.Run
	for _, run := range eligible {
		if run.Spec.Model == model {
			matched = append(matched, run)
			if len(matched) == maxRuns {
				break
			}
		}
	}
	return matched, eligible, model
}

func computeCrossModelSpread(runs []*v1alpha1.Run, maxRunsPerModel int) map[string]float64 {
	type modelCounts struct{ samples, successes int }
	runsPerModel := make(map[string]int)
	perEvalModel := make(map[string]map[string]modelCounts)
	for _, run := range runs {
		model := run.Spec.Model
		if runsPerModel[model] >= maxRunsPerModel {
			continue
		}
		runsPerModel[model]++
		for _, task := range run.Status.Evals {
			if task.ID == "" || (task.Phase != v1alpha1.EvalPhaseCompleted && task.Phase != v1alpha1.EvalPhaseFailed) {
				continue
			}
			extracted, ok := ExtractEvalCounts(task)
			if !ok {
				continue
			}
			scored := max(extracted.Successes, extracted.Samples-max(task.ErrorSamples, 0))
			if scored <= 0 {
				continue
			}
			if perEvalModel[task.ID] == nil {
				perEvalModel[task.ID] = make(map[string]modelCounts)
			}
			entry := perEvalModel[task.ID][model]
			entry.samples += scored
			entry.successes += extracted.Successes
			perEvalModel[task.ID][model] = entry
		}
	}
	if len(runsPerModel) < 2 {
		return nil
	}
	spread := make(map[string]float64, len(perEvalModel))
	for evalID, byModel := range perEvalModel {
		if len(byModel) < 2 {
			continue
		}
		minRate, maxRate := 1.0, 0.0
		for _, entry := range byModel {
			rate := float64(entry.successes) / float64(entry.samples)
			minRate, maxRate = min(minRate, rate), max(maxRate, rate)
		}
		spread[evalID] = maxRate - minRate
	}
	return spread
}

func runMatchesRepository(run *v1alpha1.Run, ref forge.RepoRef) bool {
	if ref.IsZero() {
		return true
	}
	if parsed, ok := forge.ParseRepoURL(run.Spec.Repo.URL); ok {
		return parsed.Equal(ref)
	}
	if parsed, ok := forge.RepoRefFromOwnerName(run.Spec.Repo.URL); ok {
		return parsed.Equal(ref)
	}
	expected, alternate := consumer.SanitizeLabelValue(ref.String()), ""
	if strings.EqualFold(ref.Host, "github.com") || ref.Host == "" {
		alternate = consumer.SanitizeLabelValue(ref.Owner + "/" + ref.Name)
	} else if ref.Owner == "-" {
		alternate = consumer.SanitizeLabelValue(ref.Host + "/" + ref.Name)
	}
	for _, label := range []string{run.Labels[consumer.LabelTargetRepo], run.Labels[consumer.LabelRepo]} {
		if label != "" && (strings.EqualFold(label, expected) || (alternate != "" && strings.EqualFold(label, alternate))) {
			return true
		}
	}
	return false
}

func recordStepTiming(step *v1alpha1.EvalSetStepTiming, durations *[]float64) (int, int) {
	if step == nil || step.CompletedCount < 0 || step.FailedCount < 0 || step.TotalDurationMilliseconds < 0 {
		return 0, 0
	}
	count := int(step.CompletedCount) + int(step.FailedCount)
	if count == 0 {
		return 0, 0
	}
	*durations = append(*durations, float64(step.TotalDurationMilliseconds)/float64(count)/1000.0)
	return count, int(step.FailedCount)
}

func ratio(numerator, denominator int) float64 {
	if denominator <= 0 {
		return 0
	}
	return float64(numerator) / float64(denominator)
}

func timePointer(timestamp time.Time) *time.Time {
	if timestamp.IsZero() {
		return nil
	}
	value := timestamp.UTC()
	return &value
}
