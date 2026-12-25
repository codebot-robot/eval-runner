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

package ui

import (
	"context"
	"fmt"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const defaultRepoBranch = "main"

func isPRRun(run *v1alpha1.Run) bool {
	return run != nil && strings.TrimSpace(run.Labels[consumer.LabelPR]) != ""
}

func baselineRunBranch(run *v1alpha1.Run) (string, bool) {
	if isPRRun(run) || !strings.HasPrefix(run.Name, "base-") {
		return "", false
	}
	branch := strings.TrimSpace(run.Labels[consumer.LabelBranch])
	if branch == "" {
		return "", false
	}
	return branch, true
}

type repoBranchTimestamp struct {
	branch       string
	commitTime   time.Time
	creationTime time.Time
}

// resolveRepoBranch resolves the active branch for a repository from its baseline Runs.
// It collects all branches that have completed or failed base-* Runs for ref, sorted with
// "main" first (when present) followed by remaining branches ordered newest baseline Run first
// (tie-breaking alphabetically). When requestedBranch is non-empty, requestedBranch is preserved.
// Otherwise, "main" is preferred when baseline Runs exist on "main", falling back to the branch
// with the newest baseline Run (by commit time, then CreationTimestamp). If no completed or failed
// baseline Runs exist on any branch, in-progress Running baseline Runs are checked using the same
// preference order before falling back to "main".
func resolveRepoBranch(runs []v1alpha1.Run, ref RepoRef, requestedBranch string) (string, []string) {
	completedBranches := collectBaselineBranchTimestamps(runs, ref, func(phase v1alpha1.RunPhase) bool {
		return phase == v1alpha1.RunPhaseCompleted || phase == v1alpha1.RunPhaseFailed
	})
	availableBranches := sortedRepoBranchNames(completedBranches)

	trimmedRequest := strings.TrimSpace(requestedBranch)
	if trimmedRequest != "" {
		return trimmedRequest, availableBranches
	}

	if len(availableBranches) > 0 {
		return availableBranches[0], availableBranches
	}

	runningBranches := sortedRepoBranchNames(collectBaselineBranchTimestamps(runs, ref, func(phase v1alpha1.RunPhase) bool {
		return phase == v1alpha1.RunPhaseRunning
	}))
	if len(runningBranches) > 0 {
		return runningBranches[0], nil
	}

	return defaultRepoBranch, nil
}

func collectBaselineBranchTimestamps(runs []v1alpha1.Run, ref RepoRef, matchPhase func(v1alpha1.RunPhase) bool) map[string]repoBranchTimestamp {
	latestByBranch := make(map[string]repoBranchTimestamp)
	for i := range runs {
		run := &runs[i]
		if !matchPhase(run.Status.Phase) {
			continue
		}
		branchLabel, ok := baselineRunBranch(run)
		if !ok {
			continue
		}
		runRef, ok := runRepoRef(run)
		if !ok || !runRef.Equal(ref) {
			continue
		}
		commitTime, _ := pooling.RunCommitTime(run)
		creationTime := run.CreationTimestamp.Time
		existing, found := latestByBranch[branchLabel]
		if !found || isNewerBranchRun(commitTime, creationTime, existing.commitTime, existing.creationTime) {
			latestByBranch[branchLabel] = repoBranchTimestamp{
				branch:       branchLabel,
				commitTime:   commitTime,
				creationTime: creationTime,
			}
		}
	}
	return latestByBranch
}

func isNewerBranchRun(commitTime, creationTime, otherCommitTime, otherCreationTime time.Time) bool {
	if !commitTime.Equal(otherCommitTime) {
		return commitTime.After(otherCommitTime)
	}
	return creationTime.After(otherCreationTime)
}

func sortedRepoBranchNames(byBranch map[string]repoBranchTimestamp) []string {
	if len(byBranch) == 0 {
		return nil
	}
	entries := make([]repoBranchTimestamp, 0, len(byBranch))
	for _, entry := range byBranch {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		if entries[i].branch == defaultRepoBranch {
			return true
		}
		if entries[j].branch == defaultRepoBranch {
			return false
		}
		if !entries[i].commitTime.Equal(entries[j].commitTime) {
			return entries[i].commitTime.After(entries[j].commitTime)
		}
		if !entries[i].creationTime.Equal(entries[j].creationTime) {
			return entries[i].creationTime.After(entries[j].creationTime)
		}
		return entries[i].branch < entries[j].branch
	})
	branches := make([]string, len(entries))
	for i, entry := range entries {
		branches[i] = entry.branch
	}
	return branches
}

func collectRunningBaselineRuns(runs []v1alpha1.Run, ref RepoRef, branch, cohort string) []*v1alpha1.Run {
	var running []*v1alpha1.Run
	sanitizedBranch := sanitizeBranchLabel(branch)
	for i := range runs {
		run := &runs[i]
		if run.Status.Phase != v1alpha1.RunPhaseRunning {
			continue
		}
		runBranch, ok := baselineRunBranch(run)
		if !ok {
			continue
		}
		if runBranch != branch && runBranch != sanitizedBranch {
			continue
		}
		if cohort != "" && run.Spec.Cohort != cohort {
			continue
		}
		runRef, ok := runRepoRef(run)
		if !ok || !runRef.Equal(ref) {
			continue
		}
		running = append(running, run)
	}
	sort.Slice(running, func(i, j int) bool {
		timeI, _ := pooling.RunCommitTime(running[i])
		timeJ, _ := pooling.RunCommitTime(running[j])
		if !timeI.Equal(timeJ) {
			return timeI.After(timeJ)
		}
		if !running[i].CreationTimestamp.Time.Equal(running[j].CreationTimestamp.Time) {
			return running[i].CreationTimestamp.Time.After(running[j].CreationTimestamp.Time)
		}
		return running[i].Name < running[j].Name
	})
	return running
}

func buildInProgressRunsIndicator(ref RepoRef, runningRuns []*v1alpha1.Run, linkNamespace string) (int, string) {
	if len(runningRuns) == 0 {
		return 0, ""
	}
	if len(runningRuns) == 1 {
		return 1, runLink(ref, runningRuns[0].Name, linkNamespace, runningRuns[0].Namespace)
	}
	return len(runningRuns), repoLink(ref, "/runs", linkNamespace)
}

// EvalErrorObservation records an eval observation that failed with infrastructure or execution errors.
type EvalErrorObservation struct {
	RunName         string
	Run             *v1alpha1.Run
	EvalID          string
	EvalSet         string
	CommitSHA       string
	CommitTime      time.Time
	Message         string
	DurationSeconds float64
	HasDuration     bool
	CostUSD         *float64
	CostSource      v1alpha1.CostSource
	ExpectedFail    bool
}

// RepoObservations holds baseline observations for a repository on a resolved branch.
type RepoObservations struct {
	Ref                 RepoRef
	Branch              string
	AvailableBranches   []string
	Model               string
	AvailableModels     []string
	InProgressRuns      []*v1alpha1.Run
	RepoRuns            []*v1alpha1.Run
	Cohort              string
	LinkNS              string
	hasArtifactStorage  bool
	TotalRuns           int
	Commits             []CommitEntry
	Observations        []EvalObservation
	ByEval              map[string][]EvalObservation
	ByCommit            map[string]map[string][]EvalObservation // evalID -> commitSHA -> observations
	ErrorsByEval        map[string][]EvalErrorObservation
	ErrorsByCommit      map[string]map[string][]EvalErrorObservation // evalID -> commitSHA -> error observations
	LatestAttemptCommit map[string]string                            // evalID -> newest commitSHA where eval was observed
	ExpectedFailByEval  map[string]bool                              // evalID -> expectedFail on latest baseline execution
	AllEvalIDs          []string
	Suites              map[string][]string // suiteName -> sorted scored evalIDs
	SortedSuites        []string
	MatchedSeries       []seriesRun
	activeEvalIDs       map[string]bool
	allByCommit         map[string]map[string][]EvalObservation // evalID -> commitSHA -> observations across all historical evals
}

// EvalScore holds computed scores and deltas for a single eval.
type EvalScore struct {
	ID                 string
	EvalSet            string
	ExpectedFail       bool
	Point              float64
	ScoreStr           string
	CIStr              string
	Est                stats.Estimate
	Samples            int
	HasDelta           bool
	DeltaStr           string
	DeltaPercentStr    string
	DeltaClass         string
	Delta              *stats.DeltaEstimate
	NewestObservations []EvalObservation
	NewestTime         time.Time
	NewestRun          *v1alpha1.Run
	CommitSHA          string
	CommitShort        string
	SamplesLink        string
	RunLink            string
}

// SuiteScore holds computed pooled scores and deltas for an eval suite.
type SuiteScore struct {
	Name               string
	Point              float64
	ScoreStr           string
	CIStr              string
	Est                stats.Estimate
	HasDelta           bool
	DeltaStr           string
	DeltaClass         string
	Delta              *stats.DeltaEstimate
	EvalsCount         int
	CommitSHA          string
	CommitShort        string
	NewestTime         time.Time
	NewestRun          *v1alpha1.Run
	NewestObservations []EvalObservation
	Commits            []CommitEntry
	Evals              []EvalScore
}

// RepoScores holds computed suite scores and overall headline numbers.
type RepoScores struct {
	Suites       map[string]SuiteScore
	SortedSuites []string
	OverallPoint float64
	OverallScore string
	OverallCI    string
	OverallEst   stats.Estimate
	CommitSHA    string
	CommitShort  string
	NewestTime   time.Time
	NewestRun    *v1alpha1.Run
}

func observationScoreSum(observation EvalObservation) float64 {
	if observation.MeanScore != nil {
		return clamp(*observation.MeanScore, 0.0, 1.0) * float64(observation.Samples)
	}
	return float64(observation.Successes)
}

func pooledObservationEstimate(observations []EvalObservation, confidence float64) stats.Estimate {
	var totalSamples int
	var totalScoreSum float64
	for _, observation := range observations {
		if observation.Samples <= 0 {
			continue
		}
		totalSamples += observation.Samples
		totalScoreSum += observationScoreSum(observation)
	}
	var estimate stats.Estimate
	if totalSamples <= 0 {
		estimate = stats.ProportionRate(0.0, 0, confidence)
	} else {
		estimate = stats.ProportionRate(totalScoreSum/float64(totalSamples), totalSamples, confidence)
	}
	estimate.Method = "pooled-wilson"
	return estimate
}

const unstartedExecutionDeadlineCutoffMessage = "cut off by Run execution deadline (not started)"

func isUnstartedDeadlineCutoff(evalStatus v1alpha1.EvalStatus) bool {
	return evalStatus.Phase == v1alpha1.EvalPhaseFailed &&
		(evalStatus.StartedAt == nil || evalStatus.StartedAt.IsZero()) &&
		strings.TrimSpace(evalStatus.Message) == unstartedExecutionDeadlineCutoffMessage
}

func extractEvalObservationCounts(evalStatus v1alpha1.EvalStatus) (samples int, successes int, meanScore *float64, scored bool, errored bool) {
	if evalStatus.Phase != v1alpha1.EvalPhaseCompleted && evalStatus.Phase != v1alpha1.EvalPhaseFailed {
		return 0, 0, nil, false, false
	}
	if isUnstartedDeadlineCutoff(evalStatus) {
		return 0, 0, nil, false, false
	}

	allSamplesErrored := evalStatus.Samples > 0 &&
		evalStatus.ErrorSamples >= evalStatus.Samples &&
		evalStatus.Successes == 0 &&
		(evalStatus.MeanScore == nil || *evalStatus.MeanScore <= 0)

	failedWithoutScore := evalStatus.Phase == v1alpha1.EvalPhaseFailed &&
		(evalStatus.Samples <= 0 || (evalStatus.Successes == 0 && evalStatus.SuccessRate == nil && evalStatus.MeanScore == nil))

	if failedWithoutScore || allSamplesErrored {
		return evalStatus.Samples, 0, nil, false, true
	}

	if evalStatus.Samples <= 0 {
		return 0, 0, nil, false, false
	}

	resolvedSuccesses := pooling.EvalSuccesses(evalStatus)
	var meanScoreCopy *float64
	if evalStatus.MeanScore != nil {
		clamped := clamp(*evalStatus.MeanScore, 0.0, 1.0)
		meanScoreCopy = &clamped
	}
	return evalStatus.Samples, resolvedSuccesses, meanScoreCopy, true, false
}

func evalDurationSeconds(evalStatus v1alpha1.EvalStatus) (float64, bool) {
	if evalStatus.StartedAt == nil || evalStatus.FinishedAt == nil {
		return 0, false
	}
	if evalStatus.StartedAt.IsZero() || evalStatus.FinishedAt.IsZero() {
		return 0, false
	}
	duration := evalStatus.FinishedAt.Sub(evalStatus.StartedAt.Time).Seconds()
	if duration <= 0 {
		return 0, false
	}
	return duration, true
}

func evalErrorMessage(evalStatus v1alpha1.EvalStatus) string {
	if summary := strings.TrimSpace(evalStatus.ErrorSummary); summary != "" {
		return summary
	}
	if message := strings.TrimSpace(evalStatus.Message); message != "" {
		return message
	}
	if evalStatus.ErrorSamples > 0 {
		return fmt.Sprintf("%d/%d samples errored", evalStatus.ErrorSamples, evalStatus.Samples)
	}
	return "execution error"
}

// collectRepoObservations lists runs in namespace and builds RepoObservations for the repository and branch.
// Enforces at most one List of Runs per request.
func (s *Server) collectRepoObservations(ctx context.Context, ns string, ref RepoRef, branch string, cohort ...string) (*RepoObservations, error) {
	reader := s.readerFor(ns)
	if reader == nil {
		return nil, fmt.Errorf("no kubernetes reader configured for namespace %q", ns)
	}
	var allRuns v1alpha1.RunList
	if err := reader.List(ctx, &allRuns, client.InNamespace(ns)); err != nil {
		return nil, err
	}
	cFilter := ""
	if len(cohort) > 0 {
		cFilter = cohort[0]
	}
	obs := buildRepoObservations(allRuns.Items, ref, branch, cFilter, s.linkNamespace(ns), s.hasArtifactStorage())
	return obs, nil
}

type repoModelTimestamp struct {
	model        string
	commitTime   time.Time
	creationTime time.Time
}

// collectAvailableModels returns distinct non-empty Spec.Model values from matched series Runs,
// ordered newest Run first (by commit time, then CreationTimestamp, then model name ascending).
// Runs with at least one eval entry are preferred so discovery-only Runs do not affect model order.
func collectAvailableModels(matched []seriesRun) []string {
	latestWithEvals := make(map[string]repoModelTimestamp)
	latestAny := make(map[string]repoModelTimestamp)

	for _, entry := range matched {
		if entry.run == nil {
			continue
		}
		model := strings.TrimSpace(entry.run.Spec.Model)
		if model == "" {
			continue
		}
		commitTime := entry.commitTime
		creationTime := entry.run.CreationTimestamp.Time
		updateLatest := func(target map[string]repoModelTimestamp) {
			existing, found := target[model]
			if !found || isNewerBranchRun(commitTime, creationTime, existing.commitTime, existing.creationTime) {
				target[model] = repoModelTimestamp{
					model:        model,
					commitTime:   commitTime,
					creationTime: creationTime,
				}
			}
		}
		updateLatest(latestAny)
		hasEval := false
		for i := range entry.run.Status.Evals {
			if entry.run.Status.Evals[i].ID != "" {
				hasEval = true
				break
			}
		}
		if hasEval {
			updateLatest(latestWithEvals)
		}
	}

	source := latestWithEvals
	if len(source) == 0 {
		source = latestAny
	}
	if len(source) == 0 {
		return nil
	}

	entries := make([]repoModelTimestamp, 0, len(source))
	for _, entry := range source {
		entries = append(entries, entry)
	}
	sort.Slice(entries, func(i, j int) bool {
		if !entries[i].commitTime.Equal(entries[j].commitTime) {
			return entries[i].commitTime.After(entries[j].commitTime)
		}
		if !entries[i].creationTime.Equal(entries[j].creationTime) {
			return entries[i].creationTime.After(entries[j].creationTime)
		}
		return entries[i].model < entries[j].model
	})

	models := make([]string, len(entries))
	for i, entry := range entries {
		models[i] = entry.model
	}
	return models
}

// buildRepoObservations processes a list of runs into structured RepoObservations.
func buildRepoObservations(runs []v1alpha1.Run, ref RepoRef, requestedBranch, cohort string, linkNS string, hasArtifactStorage bool) *RepoObservations {
	var totalRuns int
	var repoRuns []*v1alpha1.Run
	for i := range runs {
		run := &runs[i]
		if isPRRun(run) {
			continue
		}
		if runBelongsToRepo(run, ref) {
			totalRuns++
			repoRuns = append(repoRuns, run)
		}
	}

	resolvedBranch, availableBranches := resolveRepoBranch(runs, ref, requestedBranch)
	inProgressRuns := collectRunningBaselineRuns(runs, ref, resolvedBranch, cohort)
	matched := collectSeries(runs, ref, resolvedBranch, cohort)
	availableModels := collectAvailableModels(matched)
	activeEvalIDs := resolveActiveEvalIDs(matched)

	return buildRepoObservationsFromSeries(
		ref,
		resolvedBranch,
		availableBranches,
		"",
		availableModels,
		inProgressRuns,
		repoRuns,
		cohort,
		linkNS,
		hasArtifactStorage,
		totalRuns,
		matched,
		activeEvalIDs,
	)
}

// forModel returns a RepoObservations scoped exclusively to runs matching model while preserving
// branch, available models, active eval set, and repository metadata. No additional Kubernetes List is performed.
func (obs *RepoObservations) forModel(model string) *RepoObservations {
	trimmedModel := strings.TrimSpace(model)
	if obs == nil || trimmedModel == "" {
		return obs
	}

	filteredMatched := make([]seriesRun, 0, len(obs.MatchedSeries))
	for _, entry := range obs.MatchedSeries {
		if entry.run != nil && strings.TrimSpace(entry.run.Spec.Model) == trimmedModel {
			filteredMatched = append(filteredMatched, entry)
		}
	}

	filteredInProgress := make([]*v1alpha1.Run, 0, len(obs.InProgressRuns))
	for _, run := range obs.InProgressRuns {
		if run != nil && strings.TrimSpace(run.Spec.Model) == trimmedModel {
			filteredInProgress = append(filteredInProgress, run)
		}
	}

	return buildRepoObservationsFromSeries(
		obs.Ref,
		obs.Branch,
		obs.AvailableBranches,
		trimmedModel,
		obs.AvailableModels,
		filteredInProgress,
		obs.RepoRuns,
		obs.Cohort,
		obs.LinkNS,
		obs.hasArtifactStorage,
		obs.TotalRuns,
		filteredMatched,
		obs.activeEvalIDs,
	)
}

// resolveActiveEvalIDs determines the branch's active eval set from the newest commit that has
// at least one full unfiltered baseline Run (len(Spec.Evals) == 0 && Spec.EvalSubset == nil)
// with populated Status.Evals. Returns nil when no such commit exists so callers keep all
// observed evals unfiltered.
func resolveActiveEvalIDs(matched []seriesRun) map[string]bool {
	orderedCommits := collectSeriesCommits(matched)
	for i := len(orderedCommits) - 1; i >= 0; i-- {
		commitSHA := orderedCommits[i].SHA
		var active map[string]bool
		for _, entry := range matched {
			run := entry.run
			if run == nil || len(run.Spec.Evals) > 0 || run.Spec.EvalSubset != nil || runCommitSHA(run) != commitSHA {
				continue
			}
			for j := range run.Status.Evals {
				evalID := run.Status.Evals[j].ID
				if evalID == "" {
					continue
				}
				if active == nil {
					active = make(map[string]bool)
				}
				active[evalID] = true
			}
		}
		if len(active) > 0 {
			return active
		}
	}
	return nil
}

func collectSeriesCommits(seriesRuns []seriesRun) []CommitEntry {
	orderedCommits := make([]CommitEntry, 0, len(seriesRuns))
	seenCommits := make(map[string]struct{}, len(seriesRuns))
	for _, entry := range seriesRuns {
		commitSHA := runCommitSHA(entry.run)
		if commitSHA == "" {
			continue
		}
		if _, exists := seenCommits[commitSHA]; exists {
			continue
		}
		seenCommits[commitSHA] = struct{}{}
		orderedCommits = append(orderedCommits, CommitEntry{
			SHA:        commitSHA,
			CommitTime: entry.commitTime,
		})
	}
	return orderedCommits
}

func buildRepoObservationsFromSeries(
	ref RepoRef,
	resolvedBranch string,
	availableBranches []string,
	model string,
	availableModels []string,
	inProgressRuns []*v1alpha1.Run,
	repoRuns []*v1alpha1.Run,
	cohort string,
	linkNS string,
	hasArtifactStorage bool,
	totalRuns int,
	matched []seriesRun,
	activeEvalIDs map[string]bool,
) *RepoObservations {
	orderedCommits := collectSeriesCommits(matched)

	allByCommit := make(map[string]map[string][]EvalObservation)
	byCommit := make(map[string]map[string][]EvalObservation)
	byEval := make(map[string][]EvalObservation)
	errorsByCommit := make(map[string]map[string][]EvalErrorObservation)
	errorsByEval := make(map[string][]EvalErrorObservation)
	latestAttemptCommit := make(map[string]string)
	expectedFailByEval := make(map[string]bool)
	allEvalIDSet := make(map[string]bool)
	suitesMap := make(map[string]map[string]bool)
	var allObs []EvalObservation

	for _, sr := range matched {
		run := sr.run
		commit := runCommitSHA(run)
		if commit == "" {
			continue
		}
		for idx := range run.Status.Evals {
			evalStatus := &run.Status.Evals[idx]
			if evalStatus.ID == "" {
				continue
			}

			isActive := len(activeEvalIDs) == 0 || activeEvalIDs[evalStatus.ID]
			samples, successes, meanScore, scored, errored := extractEvalObservationCounts(*evalStatus)
			durationSeconds, hasDuration := evalDurationSeconds(*evalStatus)

			if scored {
				point := float64(successes) / float64(samples)
				if meanScore != nil {
					point = *meanScore
				}
				est := stats.ProportionRate(point, samples, 0.95)
				est.Method = "pooled-wilson"
				scoreStr := fmt.Sprintf("%.2f", est.Point)
				ciStr := fmt.Sprintf("[%.2f, %.2f]", est.CI.Lower, est.CI.Upper)

				samplesLink := ""
				if evalStatus.LogPath != "" && hasArtifactStorage {
					samplesLink = repoLink(ref, fmt.Sprintf("/runs/%s/evals/%s/samples", run.Name, url.PathEscape(evalStatus.ID)), linkNS)
				}

				obs := EvalObservation{
					RunName:         run.Name,
					Run:             run,
					EvalID:          evalStatus.ID,
					EvalSet:         evalStatus.EvalSet,
					CommitSHA:       commit,
					CommitTime:      sr.commitTime,
					Model:           run.Spec.Model,
					Harness:         run.Labels["evalrunner.gke-labs.dev/harness"],
					Samples:         samples,
					Successes:       successes,
					MeanScore:       meanScore,
					SuccessRate:     evalStatus.SuccessRate,
					DurationSeconds: durationSeconds,
					HasDuration:     hasDuration,
					CostUSD:         evalStatus.CostUSD,
					CostSource:      evalStatus.CostSource,
					ErrorSamples:    evalStatus.ErrorSamples,
					ErrorSummary:    evalStatus.ErrorSummary,
					ExpectedFail:    evalStatus.ExpectedFail,
					ScoreStr:        scoreStr,
					CIStr:           ciStr,
					Est:             est,
					SamplesLink:     samplesLink,
				}

				if allByCommit[evalStatus.ID] == nil {
					allByCommit[evalStatus.ID] = make(map[string][]EvalObservation)
				}
				allByCommit[evalStatus.ID][commit] = append(allByCommit[evalStatus.ID][commit], obs)

				if !isActive {
					continue
				}

				if byCommit[evalStatus.ID] == nil {
					byCommit[evalStatus.ID] = make(map[string][]EvalObservation)
				}
				byCommit[evalStatus.ID][commit] = append(byCommit[evalStatus.ID][commit], obs)
				byEval[evalStatus.ID] = append(byEval[evalStatus.ID], obs)
				allObs = append(allObs, obs)

				latestAttemptCommit[evalStatus.ID] = commit
				expectedFailByEval[evalStatus.ID] = evalStatus.ExpectedFail
				allEvalIDSet[evalStatus.ID] = true

				suite := SuiteOf(evalStatus.ID)
				if suitesMap[suite] == nil {
					suitesMap[suite] = make(map[string]bool)
				}
				suitesMap[suite][evalStatus.ID] = true
			} else if errored && isActive {
				errorObservation := EvalErrorObservation{
					RunName:         run.Name,
					Run:             run,
					EvalID:          evalStatus.ID,
					EvalSet:         evalStatus.EvalSet,
					CommitSHA:       commit,
					CommitTime:      sr.commitTime,
					Message:         evalErrorMessage(*evalStatus),
					DurationSeconds: durationSeconds,
					HasDuration:     hasDuration,
					CostUSD:         evalStatus.CostUSD,
					CostSource:      evalStatus.CostSource,
					ExpectedFail:    evalStatus.ExpectedFail,
				}
				if errorsByCommit[evalStatus.ID] == nil {
					errorsByCommit[evalStatus.ID] = make(map[string][]EvalErrorObservation)
				}
				errorsByCommit[evalStatus.ID][commit] = append(errorsByCommit[evalStatus.ID][commit], errorObservation)
				errorsByEval[evalStatus.ID] = append(errorsByEval[evalStatus.ID], errorObservation)
				latestAttemptCommit[evalStatus.ID] = commit
				expectedFailByEval[evalStatus.ID] = evalStatus.ExpectedFail
				allEvalIDSet[evalStatus.ID] = true
			}
		}
	}

	var allEvalIDs []string
	for evalID := range allEvalIDSet {
		allEvalIDs = append(allEvalIDs, evalID)
	}
	sort.Strings(allEvalIDs)

	var sortedSuites []string
	suites := make(map[string][]string)
	for suiteName, evalSet := range suitesMap {
		sortedSuites = append(sortedSuites, suiteName)
		var evalIDs []string
		for evalID := range evalSet {
			evalIDs = append(evalIDs, evalID)
		}
		sort.Strings(evalIDs)
		suites[suiteName] = evalIDs
	}
	sort.Strings(sortedSuites)

	return &RepoObservations{
		Ref:                 ref,
		Branch:              resolvedBranch,
		AvailableBranches:   availableBranches,
		Model:               model,
		AvailableModels:     availableModels,
		InProgressRuns:      inProgressRuns,
		RepoRuns:            repoRuns,
		Cohort:              cohort,
		LinkNS:              linkNS,
		hasArtifactStorage:  hasArtifactStorage,
		TotalRuns:           totalRuns,
		Commits:             orderedCommits,
		Observations:        allObs,
		ByEval:              byEval,
		ByCommit:            byCommit,
		ErrorsByEval:        errorsByEval,
		ErrorsByCommit:      errorsByCommit,
		LatestAttemptCommit: latestAttemptCommit,
		ExpectedFailByEval:  expectedFailByEval,
		AllEvalIDs:          allEvalIDs,
		Suites:              suites,
		SortedSuites:        sortedSuites,
		MatchedSeries:       matched,
		activeEvalIDs:       activeEvalIDs,
		allByCommit:         allByCommit,
	}
}

// suiteScores computes pooled scores, Wilson intervals, and deltas across all suites and evals.
func suiteScores(obs *RepoObservations) RepoScores {
	suitesResult := make(map[string]SuiteScore)
	var sortedSuiteNames []string

	for _, suiteName := range obs.SortedSuites {
		evalIDsInSuite := obs.Suites[suiteName]

		var evalScoresInSuite []EvalScore

		for _, evalID := range evalIDsInSuite {
			var evalCommits []CommitEntry
			for _, commit := range obs.Commits {
				if len(obs.ByCommit[evalID][commit.SHA]) > 0 {
					evalCommits = append(evalCommits, commit)
				}
			}

			if len(evalCommits) == 0 {
				continue
			}

			newestCommit := evalCommits[len(evalCommits)-1]
			newestObservations := obs.ByCommit[evalID][newestCommit.SHA]

			var latestRun *v1alpha1.Run
			var newestTime time.Time
			var evalSet string
			for _, observation := range newestObservations {
				latestRun = observation.Run
				if observation.EvalSet != "" {
					evalSet = observation.EvalSet
				}
				if observation.CommitTime.After(newestTime) {
					newestTime = observation.CommitTime
				}
			}
			if evalSet == "" {
				for i := len(obs.ByEval[evalID]) - 1; i >= 0; i-- {
					if obs.ByEval[evalID][i].EvalSet != "" {
						evalSet = obs.ByEval[evalID][i].EvalSet
						break
					}
				}
			}
			if newestTime.IsZero() && latestRun != nil {
				newestTime, _ = pooling.RunCommitTime(latestRun)
				if newestTime.IsZero() {
					newestTime = latestRun.CreationTimestamp.Time
				}
			}

			evalEst := pooledObservationEstimate(newestObservations, 0.95)
			evalScoreStr := fmt.Sprintf("%.2f", evalEst.Point)
			evalCIStr := fmt.Sprintf("[%.2f, %.2f]", evalEst.CI.Lower, evalEst.CI.Upper)

			evalDeltaStr := "—"
			evalDeltaPercentStr := "—"
			evalDeltaClass := ""
			evalHasDelta := false
			var evalDelta *stats.DeltaEstimate
			if len(evalCommits) > 1 {
				previousCommit := evalCommits[len(evalCommits)-2]
				previousObservations := obs.ByCommit[evalID][previousCommit.SHA]
				previousEstimate := pooledObservationEstimate(previousObservations, 0.95)
				delta := stats.DifferenceUnpaired(evalEst, previousEstimate, 0.95)
				evalDelta = &delta
				evalDeltaStr = pooling.FormatDeltaCI(delta.Delta, delta.CI.Lower, delta.CI.Upper)
				evalDeltaPercentStr = formatDeltaPercentCI(delta.Delta, delta.CI.Lower, delta.CI.Upper)
				evalDeltaClass = pooling.DeltaChipClass(delta.CI)
				evalHasDelta = true
			}

			evalRunLink := ""
			evalSamplesLink := ""
			if latestRun != nil {
				evalRunLink = runLink(obs.Ref, latestRun.Name, obs.LinkNS, latestRun.Namespace)
				for _, observation := range newestObservations {
					if observation.SamplesLink != "" {
						evalSamplesLink = observation.SamplesLink
						break
					}
				}
			}

			evalScoresInSuite = append(evalScoresInSuite, EvalScore{
				ID:                 evalID,
				EvalSet:            evalSet,
				ExpectedFail:       obs.ExpectedFailByEval[evalID],
				Point:              evalEst.Point,
				ScoreStr:           evalScoreStr,
				CIStr:              evalCIStr,
				Est:                evalEst,
				Samples:            evalEst.N,
				HasDelta:           evalHasDelta,
				DeltaStr:           evalDeltaStr,
				DeltaPercentStr:    evalDeltaPercentStr,
				DeltaClass:         evalDeltaClass,
				Delta:              evalDelta,
				NewestObservations: newestObservations,
				NewestTime:         newestTime,
				NewestRun:          latestRun,
				CommitSHA:          newestCommit.SHA,
				CommitShort:        ShortCommit(newestCommit.SHA),
				SamplesLink:        evalSamplesLink,
				RunLink:            evalRunLink,
			})
		}

		if len(evalScoresInSuite) == 0 {
			continue
		}

		// Suite score = mean of its evals' scores with interval from pooled samples
		var sumEvalScores float64
		var suiteObservations []EvalObservation
		var newestSuiteTime time.Time
		var newestSuiteRun *v1alpha1.Run
		for _, evalScore := range evalScoresInSuite {
			sumEvalScores += evalScore.Point
			suiteObservations = append(suiteObservations, evalScore.NewestObservations...)
			if evalScore.NewestTime.After(newestSuiteTime) {
				newestSuiteTime = evalScore.NewestTime
				newestSuiteRun = evalScore.NewestRun
			}
		}
		suiteScorePoint := sumEvalScores / float64(len(evalScoresInSuite))
		suitePooledEst := pooledObservationEstimate(suiteObservations, 0.95)
		suiteScoreStr := fmt.Sprintf("%.2f", suiteScorePoint)
		suiteCIStr := fmt.Sprintf("[%.2f, %.2f]", suitePooledEst.CI.Lower, suitePooledEst.CI.Upper)

		// Suite commits in chronological order
		var suiteCommits []CommitEntry
		for _, commit := range obs.Commits {
			hasObs := false
			for _, evalID := range evalIDsInSuite {
				if len(obs.ByCommit[evalID][commit.SHA]) > 0 {
					hasObs = true
					break
				}
			}
			if hasObs {
				suiteCommits = append(suiteCommits, commit)
			}
		}

		// Suite commit is the newest commit where observations for this suite exist
		suiteCommitSHA := ""
		suiteCommitShort := ""
		if len(suiteCommits) > 0 {
			suiteCommitSHA = suiteCommits[len(suiteCommits)-1].SHA
			suiteCommitShort = ShortCommit(suiteCommitSHA)
		}

		suiteDeltaStr := "—"
		suiteDeltaClass := ""
		suiteHasDelta := false
		var suiteDelta *stats.DeltaEstimate
		if len(suiteCommits) > 1 {
			previousCommit := suiteCommits[len(suiteCommits)-2]
			var previousEvalScores []float64
			var previousSuiteObservations []EvalObservation
			for _, evalID := range evalIDsInSuite {
				evalObservations := obs.ByCommit[evalID][previousCommit.SHA]
				if len(evalObservations) > 0 {
					previousSuiteObservations = append(previousSuiteObservations, evalObservations...)
					evalEstimate := pooledObservationEstimate(evalObservations, 0.95)
					previousEvalScores = append(previousEvalScores, evalEstimate.Point)
				}
			}
			if len(previousEvalScores) > 0 {
				var previousSum float64
				for _, score := range previousEvalScores {
					previousSum += score
				}
				previousSuitePoint := previousSum / float64(len(previousEvalScores))
				previousSuitePooled := pooledObservationEstimate(previousSuiteObservations, 0.95)

				currentSuiteEstimate := stats.Estimate{
					Point:  suiteScorePoint,
					N:      suitePooledEst.N,
					Method: "pooled-wilson",
				}
				previousSuiteEstimate := stats.Estimate{
					Point:  previousSuitePoint,
					N:      previousSuitePooled.N,
					Method: "pooled-wilson",
				}
				delta := stats.DifferenceUnpaired(currentSuiteEstimate, previousSuiteEstimate, 0.95)
				suiteDelta = &delta
				suiteDeltaStr = pooling.FormatDeltaCI(delta.Delta, delta.CI.Lower, delta.CI.Upper)
				suiteDeltaClass = pooling.DeltaChipClass(delta.CI)
				suiteHasDelta = true
			}
		}

		suiteScore := SuiteScore{
			Name:               suiteName,
			Point:              suiteScorePoint,
			ScoreStr:           suiteScoreStr,
			CIStr:              suiteCIStr,
			Est:                suitePooledEst,
			HasDelta:           suiteHasDelta,
			DeltaStr:           suiteDeltaStr,
			DeltaClass:         suiteDeltaClass,
			Delta:              suiteDelta,
			EvalsCount:         len(evalScoresInSuite),
			CommitSHA:          suiteCommitSHA,
			CommitShort:        suiteCommitShort,
			NewestTime:         newestSuiteTime,
			NewestRun:          newestSuiteRun,
			NewestObservations: suiteObservations,
			Commits:            suiteCommits,
			Evals:              evalScoresInSuite,
		}
		suitesResult[suiteName] = suiteScore
		sortedSuiteNames = append(sortedSuiteNames, suiteName)
	}

	// Overall headline score across tracked scored evals, excluding evals whose latest baseline execution is expectedFail.
	var overallPoint float64
	var headlineSuites int
	var allNewestObservations []EvalObservation
	for _, suiteName := range sortedSuiteNames {
		suiteResult := suitesResult[suiteName]
		var suiteHeadlineSum float64
		var suiteHeadlineCount int
		for _, evalScore := range suiteResult.Evals {
			if evalScore.ExpectedFail {
				continue
			}
			suiteHeadlineSum += evalScore.Point
			suiteHeadlineCount++
			allNewestObservations = append(allNewestObservations, evalScore.NewestObservations...)
		}
		if suiteHeadlineCount > 0 {
			overallPoint += suiteHeadlineSum / float64(suiteHeadlineCount)
			headlineSuites++
		}
	}
	if headlineSuites > 0 {
		overallPoint /= float64(headlineSuites)
	}
	overallPooled := pooledObservationEstimate(allNewestObservations, 0.95)
	overallScoreStr := fmt.Sprintf("%.2f", overallPoint)
	overallCIStr := fmt.Sprintf("[%.2f, %.2f]", overallPooled.CI.Lower, overallPooled.CI.Upper)

	// Derive headline commit and time from newest commit that actually has observations (scored or errored)
	var newestOverallCommitSHA string
	var newestOverallTime time.Time
	var newestOverallRun *v1alpha1.Run
	for i := len(obs.Commits) - 1; i >= 0; i-- {
		commit := obs.Commits[i]
		hasAnyObs := false
		for _, evalID := range obs.AllEvalIDs {
			if len(obs.ByCommit[evalID][commit.SHA]) > 0 || len(obs.ErrorsByCommit[evalID][commit.SHA]) > 0 {
				hasAnyObs = true
				break
			}
		}
		if hasAnyObs {
			newestOverallCommitSHA = commit.SHA
			newestOverallTime = commit.CommitTime
			for _, sr := range obs.MatchedSeries {
				if runCommitSHA(sr.run) == commit.SHA {
					newestOverallRun = sr.run
					break
				}
			}
			break
		}
	}

	return RepoScores{
		Suites:       suitesResult,
		SortedSuites: sortedSuiteNames,
		OverallPoint: overallPoint,
		OverallScore: overallScoreStr,
		OverallCI:    overallCIStr,
		OverallEst:   overallPooled,
		CommitSHA:    newestOverallCommitSHA,
		CommitShort:  ShortCommit(newestOverallCommitSHA),
		NewestTime:   newestOverallTime,
		NewestRun:    newestOverallRun,
	}
}

// EvalSparklineItems generates series items for an eval over the given sparkline commits.
func (obs *RepoObservations) EvalSparklineItems(evalID string, sparklineCommits []CommitEntry) []SeriesItem {
	var items []SeriesItem
	for _, commit := range sparklineCommits {
		obsList := obs.ByCommit[evalID][commit.SHA]
		item := SeriesItem{
			CommitSHA:      commit.SHA,
			CommitSHAShort: ShortCommit(commit.SHA),
			CommitTime:     commit.CommitTime,
		}
		if len(obsList) > 0 {
			commitEstimate := pooledObservationEstimate(obsList, 0.95)
			point := commitEstimate.Point
			ci := v1alpha1.ConfidenceInterval{
				Lower:      commitEstimate.CI.Lower,
				Upper:      commitEstimate.CI.Upper,
				Confidence: commitEstimate.Confidence,
				Method:     commitEstimate.Method,
			}
			item.HasPoint = true
			item.SuccessRate = &point
			item.CI = &ci
			item.SamplesCount = commitEstimate.N
			item.ObservationCount = len(obsList)
		}
		items = append(items, item)
	}
	return items
}

// SuiteSparklineItems generates series items for an eval suite over the given sparkline commits.
func (obs *RepoObservations) SuiteSparklineItems(suiteName string, sparklineCommits []CommitEntry) []SeriesItem {
	evalIDs := obs.Suites[suiteName]
	var items []SeriesItem
	for _, commit := range sparklineCommits {
		item := SeriesItem{
			CommitSHA:      commit.SHA,
			CommitSHAShort: ShortCommit(commit.SHA),
			CommitTime:     commit.CommitTime,
		}
		var commitEvalScores []float64
		var commitSuiteObservations []EvalObservation
		obsInSuite := 0
		for _, evalID := range evalIDs {
			obsList := obs.ByCommit[evalID][commit.SHA]
			if len(obsList) > 0 {
				obsInSuite += len(obsList)
				commitSuiteObservations = append(commitSuiteObservations, obsList...)
				evalEstimate := pooledObservationEstimate(obsList, 0.95)
				commitEvalScores = append(commitEvalScores, evalEstimate.Point)
			}
		}
		if len(commitEvalScores) > 0 {
			sum := 0.0
			for _, score := range commitEvalScores {
				sum += score
			}
			meanScore := sum / float64(len(commitEvalScores))
			commitEstimate := pooledObservationEstimate(commitSuiteObservations, 0.95)
			ci := v1alpha1.ConfidenceInterval{
				Lower:      commitEstimate.CI.Lower,
				Upper:      commitEstimate.CI.Upper,
				Confidence: commitEstimate.Confidence,
				Method:     commitEstimate.Method,
			}
			item.HasPoint = true
			item.SuccessRate = &meanScore
			item.CI = &ci
			item.SamplesCount = commitEstimate.N
			item.ObservationCount = obsInSuite
		}
		items = append(items, item)
	}
	return items
}

// OverallSparklineItems generates series items pooled across all evals over the given sparkline commits.
func (obs *RepoObservations) OverallSparklineItems(sparklineCommits []CommitEntry) []SeriesItem {
	byCommit := obs.allByCommit
	if byCommit == nil {
		byCommit = obs.ByCommit
	}
	var items []SeriesItem
	for _, commit := range sparklineCommits {
		item := SeriesItem{
			CommitSHA:      commit.SHA,
			CommitSHAShort: ShortCommit(commit.SHA),
			CommitTime:     commit.CommitTime,
		}
		var commitObservations []EvalObservation
		for _, obsList := range byCommit {
			for _, observation := range obsList[commit.SHA] {
				if !observation.ExpectedFail {
					commitObservations = append(commitObservations, observation)
				}
			}
		}
		if len(commitObservations) > 0 {
			commitEstimate := pooledObservationEstimate(commitObservations, 0.95)
			point := commitEstimate.Point
			ci := v1alpha1.ConfidenceInterval{
				Lower:      commitEstimate.CI.Lower,
				Upper:      commitEstimate.CI.Upper,
				Confidence: commitEstimate.Confidence,
				Method:     commitEstimate.Method,
			}
			item.HasPoint = true
			item.SuccessRate = &point
			item.CI = &ci
			item.SamplesCount = commitEstimate.N
			item.ObservationCount = len(commitObservations)
		}
		items = append(items, item)
	}
	return items
}
