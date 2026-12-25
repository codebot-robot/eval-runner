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
	"fmt"
	"math"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type repoOverviewQueryParams struct {
	LinkNamespace  string
	ExplicitBranch string
	Model          string
	Cohort         string
	EvalSet        string
	Suite          string
	Status         EvalStatusBucket
	SearchQuery    string
	Sort           EvalSortOrder
}

func normalizeOverviewModelParam(raw string) string {
	trimmed := strings.TrimSpace(raw)
	switch strings.ToLower(trimmed) {
	case "", "all", "compare":
		return ""
	default:
		return trimmed
	}
}

func (params repoOverviewQueryParams) url(basePath string) string {
	query := url.Values{}
	if params.LinkNamespace != "" {
		query.Set("namespace", params.LinkNamespace)
	}
	if params.ExplicitBranch != "" {
		query.Set("branch", params.ExplicitBranch)
	}
	if model := normalizeOverviewModelParam(params.Model); model != "" {
		query.Set("model", model)
	}
	if params.Cohort != "" {
		query.Set("cohort", params.Cohort)
	}
	if params.EvalSet != "" {
		query.Set("evalSet", params.EvalSet)
	}
	if params.Suite != "" {
		query.Set("suite", params.Suite)
	}
	if params.Status != "" && params.Status != EvalStatusBucketAll {
		query.Set("status", string(params.Status))
	}
	if params.SearchQuery != "" {
		query.Set("q", params.SearchQuery)
	}
	if params.Sort != "" && params.Sort != EvalSortScoreAsc {
		query.Set("sort", string(params.Sort))
	}
	encoded := query.Encode()
	if encoded == "" {
		return basePath
	}
	return basePath + "?" + encoded
}

type evalGroupAccumulator struct {
	count        int
	observations []EvalObservation
}

type repoOverviewStatusCounts struct {
	tracked      int
	failing      int
	partial      int
	passing      int
	errored      int
	expectedFail int
}

type repoOverviewRowsSummary struct {
	rows                     []RepoOverviewEvalRow
	scoredNewestObservations []EvalObservation
	counts                   repoOverviewStatusCounts
	evalSetGroups            map[string]*evalGroupAccumulator
	suiteGroups              map[string]*evalGroupAccumulator
}

type repoModelOverviewSnapshot struct {
	model           string
	color           string
	obs             *RepoObservations
	scores          RepoScores
	scoredByID      map[string]EvalScore
	costByEvalID    map[string]evalCostSummary
	summary         RepoOverviewModelSummary
	overallEstimate stats.Estimate
	hasOverall      bool
	evalCount       int
}

func repoSuiteLink(ref RepoRef, suiteName, branch string, includeBranch bool, model, linkNamespace string) string {
	suiteSuffix := "/evals/" + url.PathEscape(suiteName)
	query := url.Values{}
	if includeBranch && branch != "" {
		query.Set("branch", branch)
	}
	if trimmedModel := strings.TrimSpace(model); trimmedModel != "" {
		query.Set("model", trimmedModel)
	}
	if encoded := query.Encode(); encoded != "" {
		suiteSuffix += "?" + encoded
	}
	return repoLink(ref, suiteSuffix, linkNamespace)
}

func latestEvalSetForEval(obs *RepoObservations, evalID string) string {
	for i := len(obs.ByEval[evalID]) - 1; i >= 0; i-- {
		if obs.ByEval[evalID][i].EvalSet != "" {
			return obs.ByEval[evalID][i].EvalSet
		}
	}
	return ""
}

func recordGroupAccumulator(groups map[string]*evalGroupAccumulator, key string, observations []EvalObservation) {
	if key == "" {
		return
	}
	accumulator := groups[key]
	if accumulator == nil {
		accumulator = &evalGroupAccumulator{}
		groups[key] = accumulator
	}
	accumulator.count++
	if len(observations) > 0 {
		accumulator.observations = append(accumulator.observations, observations...)
	}
}

func buildRepoOverviewBranches(basePath string, currentBranch string, availableBranches []string, params repoOverviewQueryParams) []RepoBranchOption {
	sanitizedCurrent := sanitizeBranchLabel(currentBranch)
	branchNames := append([]string(nil), availableBranches...)
	containsCurrent := false
	for _, candidate := range branchNames {
		if candidate == currentBranch || candidate == sanitizedCurrent {
			containsCurrent = true
			break
		}
	}
	if !containsCurrent && len(branchNames) > 0 && currentBranch != "" {
		branchNames = append(branchNames, currentBranch)
	}
	if len(branchNames) <= 1 {
		return nil
	}

	options := make([]RepoBranchOption, 0, len(branchNames))
	for _, branchName := range branchNames {
		branchParams := params
		branchParams.ExplicitBranch = branchName
		branchParams.Model = ""
		branchParams.EvalSet = ""
		branchParams.Suite = ""
		options = append(options, RepoBranchOption{
			Name:   branchName,
			Link:   branchParams.url(basePath),
			Active: branchName == currentBranch || branchName == sanitizedCurrent,
		})
	}
	return options
}

func buildRepoModelSnapshot(
	obs *RepoObservations,
	model string,
	modelColors map[string]string,
	basePath string,
	params repoOverviewQueryParams,
	includeSparkline bool,
) repoModelOverviewSnapshot {
	modelObs := obs.forModel(model)
	scores := suiteScores(modelObs)

	scoredByID := make(map[string]EvalScore)
	var newestObservations []EvalObservation
	for _, suiteName := range scores.SortedSuites {
		for _, evalScore := range scores.Suites[suiteName].Evals {
			scoredByID[evalScore.ID] = evalScore
			if !evalScore.ExpectedFail {
				newestObservations = append(newestObservations, evalScore.NewestObservations...)
			}
		}
	}

	overallEstimate := pooledObservationEstimate(newestObservations, 0.95)
	hasOverall := overallEstimate.N > 0
	scorePercent := "—"
	ciPercent := ""
	scoreClass := "neutral"
	scoreWidthPercent := 0.0
	if hasOverall {
		scorePercent = formatScorePercent(overallEstimate.Point)
		ciPercent = formatPercentCI(overallEstimate.CI)
		scoreClass = scoreHealthClass(overallEstimate.Point)
		scoreWidthPercent = clamp(overallEstimate.Point, 0.0, 1.0) * 100.0
	}

	var sparkline SparklineSVG
	var modelSpend overviewSpendSummary
	var efficiency OverviewEfficiency
	var costByEvalID map[string]evalCostSummary
	if includeSparkline {
		sparklineCommits := modelObs.Commits
		if len(sparklineCommits) > 20 {
			sparklineCommits = sparklineCommits[len(sparklineCommits)-20:]
		}
		sparkline = BuildSparklineSVGWithOptions(modelObs.OverallSparklineItems(sparklineCommits), 120, 28)
		modelSpend, efficiency = resolveModelEfficiency(modelObs)
		costByEvalID = resolveEvalCosts(modelObs)
	}

	timeStr, timeUTC := formatRepoOverviewTimestamp(scores)
	color := colorForModel(modelColors, model)

	filterParams := params
	filterParams.Model = model
	filterLink := filterParams.url(basePath)

	return repoModelOverviewSnapshot{
		model:           model,
		color:           color,
		obs:             modelObs,
		scores:          scores,
		scoredByID:      scoredByID,
		costByEvalID:    costByEvalID,
		overallEstimate: overallEstimate,
		hasOverall:      hasOverall,
		evalCount:       len(modelObs.AllEvalIDs),
		summary: RepoOverviewModelSummary{
			Model:              model,
			Color:              color,
			FilterLink:         filterLink,
			HasScore:           hasOverall,
			ScorePoint:         overallEstimate.Point,
			ScoreWidthPercent:  scoreWidthPercent,
			ScorePercent:       scorePercent,
			CIPercent:          ciPercent,
			ScoreClass:         scoreClass,
			Samples:            overallEstimate.N,
			TrackedEvalsCount:  len(modelObs.AllEvalIDs),
			CommitShort:        scores.CommitShort,
			TimeStr:            timeStr,
			TimeUTC:            timeUTC,
			HasCost:            modelSpend.hasCost,
			CostStr:            modelSpend.costStr,
			CostTooltip:        modelSpend.tooltip,
			Sparkline:          sparkline,
			OverviewEfficiency: efficiency,
		},
	}
}

func buildRepoOverviewModelOptions(
	basePath string,
	params repoOverviewQueryParams,
	availableModels []string,
	snapshots []repoModelOverviewSnapshot,
	selectedModel string,
) []RepoModelOption {
	hasMultipleModels := len(availableModels) > 1
	if !hasMultipleModels && selectedModel == "" {
		return nil
	}

	options := make([]RepoModelOption, 0, len(snapshots)+2)
	if hasMultipleModels {
		compareParams := params
		compareParams.Model = ""
		compareParams.Status = EvalStatusBucketAll
		if len(availableModels) != 2 && compareParams.Sort == EvalSortDelta {
			compareParams.Sort = EvalSortScoreAsc
		}
		options = append(options, RepoModelOption{
			Name:      "",
			Label:     "Compare models",
			Link:      compareParams.url(basePath),
			Active:    selectedModel == "",
			IsCompare: true,
		})
	}

	foundSelected := false
	for _, snapshot := range snapshots {
		if snapshot.model == selectedModel {
			foundSelected = true
		}
		modelParams := params
		modelParams.Model = snapshot.model
		options = append(options, RepoModelOption{
			Name:         snapshot.model,
			Label:        snapshot.model,
			Color:        snapshot.color,
			ScorePercent: snapshot.summary.ScorePercent,
			ScoreClass:   snapshot.summary.ScoreClass,
			HasScore:     snapshot.hasOverall,
			Link:         modelParams.url(basePath),
			Active:       snapshot.model == selectedModel,
		})
	}

	if selectedModel != "" && !foundSelected {
		modelParams := params
		modelParams.Model = selectedModel
		options = append(options, RepoModelOption{
			Name:   selectedModel,
			Label:  selectedModel,
			Link:   modelParams.url(basePath),
			Active: true,
		})
	}

	return options
}

func resolveEvalDurations(obs *RepoObservations) map[string]float64 {
	durations := make(map[string]float64)

	historyEstimate := pooling.EstimateHistory(obs.RepoRuns, pooling.HistoryEstimateOptions{
		Repository: obs.Ref,
		Branch:     obs.Branch,
		Model:      obs.Model,
	})
	for _, evalEstimate := range historyEstimate.Evals {
		if evalEstimate.ExpectedDurationSeconds > 0 {
			durations[evalEstimate.ID] = evalEstimate.ExpectedDurationSeconds
		}
	}

	for _, evalID := range obs.AllEvalIDs {
		if durations[evalID] > 0 {
			continue
		}
		var samples []float64
		for _, observation := range obs.ByEval[evalID] {
			if observation.HasDuration && observation.DurationSeconds > 0 {
				samples = append(samples, observation.DurationSeconds)
			}
		}
		if len(samples) == 0 {
			for _, errorObservation := range obs.ErrorsByEval[evalID] {
				if errorObservation.HasDuration && errorObservation.DurationSeconds > 0 {
					samples = append(samples, errorObservation.DurationSeconds)
				}
			}
		}
		if len(samples) > 0 {
			durations[evalID] = stats.Median(samples)
		}
	}

	return durations
}

type evalCostSummary struct {
	hasCost bool
	costStr string
	tooltip string
}

func resolveEvalCosts(obs *RepoObservations) map[string]evalCostSummary {
	costs := make(map[string]evalCostSummary)
	for _, evalID := range obs.AllEvalIDs {
		var executionCosts []float64
		var costSource v1alpha1.CostSource
		for _, observation := range obs.ByEval[evalID] {
			if costUSD, ok := validCostUSD(observation.CostUSD); ok {
				executionCosts = append(executionCosts, costUSD)
				costSource = mergeCostSource(costSource, observation.CostSource)
			}
		}
		if len(executionCosts) == 0 {
			for _, errorObservation := range obs.ErrorsByEval[evalID] {
				if costUSD, ok := validCostUSD(errorObservation.CostUSD); ok {
					executionCosts = append(executionCosts, costUSD)
					costSource = mergeCostSource(costSource, errorObservation.CostSource)
				}
			}
		}
		if len(executionCosts) == 0 {
			continue
		}
		sourceTooltip := FormatCostTooltip(costSource)
		var tooltip string
		if len(executionCosts) > 1 {
			tooltip = fmt.Sprintf("Median cost across %d executions", len(executionCosts))
			if sourceTooltip != "" {
				tooltip += " (" + sourceTooltip + ")"
			}
		} else {
			tooltip = sourceTooltip
		}
		costs[evalID] = evalCostSummary{
			hasCost: true,
			costStr: FormatCostUSD(stats.Median(executionCosts)),
			tooltip: tooltip,
		}
	}
	return costs
}

type overviewSpendSummary struct {
	hasCost   bool
	costStr   string
	runsCount int
	tooltip   string
}

type modelEfficiencyAccumulator struct {
	totalCostUSD            float64
	evalCostSum             float64
	costedPassSum           float64
	costSource              v1alpha1.CostSource
	costRunsCount           int
	costedEvalCount         int
	latencyP50Samples       []float64
	durationFallbackSamples []float64
}

func accumulateRunEfficiency(run *v1alpha1.Run, accumulator *modelEfficiencyAccumulator) {
	if run == nil {
		return
	}
	runCost, runSource, hasRunCost := resolveRunCost(run)
	if hasRunCost {
		accumulator.totalCostUSD += runCost
		accumulator.costRunsCount++
		accumulator.costSource = mergeCostSource(accumulator.costSource, runSource)
	}

	runHasEvalCost, runTerminalEvals, runPassSum := false, 0, 0.0
	for _, evalStatus := range run.Status.Evals {
		samples, successes, meanScore, scored, errored := extractEvalObservationCounts(evalStatus)
		if !scored && !errored {
			continue
		}
		evalPassScore := 0.0
		if scored {
			if meanScore != nil {
				evalPassScore = *meanScore
			} else {
				evalPassScore = float64(successes) / float64(samples)
			}
		}
		runTerminalEvals++
		runPassSum += evalPassScore

		if evalCost, ok := validCostUSD(evalStatus.CostUSD); ok {
			runHasEvalCost = true
			accumulator.evalCostSum += evalCost
			accumulator.costedEvalCount++
			accumulator.costedPassSum += evalPassScore
		}
		if evalStatus.Latency != nil && evalStatus.Latency.P50 > 0 {
			accumulator.latencyP50Samples = append(accumulator.latencyP50Samples, evalStatus.Latency.P50)
		} else if durationSeconds, ok := evalDurationSeconds(evalStatus); ok {
			accumulator.durationFallbackSamples = append(accumulator.durationFallbackSamples, durationSeconds)
		}
	}

	if !runHasEvalCost && hasRunCost && runTerminalEvals > 0 {
		accumulator.evalCostSum += runCost
		accumulator.costedEvalCount += runTerminalEvals
		accumulator.costedPassSum += runPassSum
	}
}

func formatOverviewSpend(totalCostUSD float64, costRunsCount, totalRunsCount int, branch string, costSource v1alpha1.CostSource) overviewSpendSummary {
	if costRunsCount == 0 {
		return overviewSpendSummary{}
	}
	var tooltip string
	switch {
	case costRunsCount < totalRunsCount:
		tooltip = fmt.Sprintf("Recorded spend across %d of %d baseline runs on %s", costRunsCount, totalRunsCount, branch)
	case costRunsCount == 1:
		tooltip = fmt.Sprintf("Recorded spend across 1 baseline run on %s", branch)
	default:
		tooltip = fmt.Sprintf("Recorded spend across %d baseline runs on %s", costRunsCount, branch)
	}
	if sourceTooltip := FormatCostTooltip(costSource); sourceTooltip != "" {
		tooltip += " (" + sourceTooltip + ")"
	}
	return overviewSpendSummary{hasCost: true, costStr: FormatCostUSD(totalCostUSD), runsCount: costRunsCount, tooltip: tooltip}
}

func resolveModelEfficiency(obs *RepoObservations) (overviewSpendSummary, OverviewEfficiency) {
	var accumulator modelEfficiencyAccumulator
	for _, seriesRunEntry := range obs.MatchedSeries {
		accumulateRunEfficiency(seriesRunEntry.run, &accumulator)
	}

	spend := formatOverviewSpend(accumulator.totalCostUSD, accumulator.costRunsCount, len(obs.MatchedSeries), obs.Branch, accumulator.costSource)
	var efficiency OverviewEfficiency
	if spend.hasCost {
		efficiency.CostRunsCount = accumulator.costRunsCount
		efficiency.AverageRunCostStr = FormatCostUSD(accumulator.totalCostUSD / float64(accumulator.costRunsCount))
	}
	if accumulator.costedEvalCount > 0 {
		efficiency.HasAverageEvalCost = true
		efficiency.AverageEvalCostUSD = accumulator.evalCostSum / float64(accumulator.costedEvalCount)
		efficiency.AverageEvalCostStr = FormatCostUSD(efficiency.AverageEvalCostUSD)
		if accumulator.costedPassSum > 1e-9 {
			efficiency.HasCostPerPass = true
			efficiency.CostPerPassUSD = accumulator.evalCostSum / accumulator.costedPassSum
			efficiency.CostPerPassStr = FormatCostUSD(efficiency.CostPerPassUSD)
			efficiency.CostPerPassTooltip = fmt.Sprintf("Spend %s across %.1f passing eval equivalents", FormatCostUSD(accumulator.evalCostSum), accumulator.costedPassSum)
		}
	}
	if len(accumulator.latencyP50Samples) > 0 {
		efficiency.HasMedianLatency = true
		efficiency.MedianLatencyStr = formatDurationSeconds(stats.Median(accumulator.latencyP50Samples))
		efficiency.MedianLatencyTooltip = fmt.Sprintf("Median p50 sample latency across %d eval executions", len(accumulator.latencyP50Samples))
	} else if len(accumulator.durationFallbackSamples) > 0 {
		efficiency.HasMedianLatency = true
		efficiency.MedianLatencyStr = formatDurationSeconds(stats.Median(accumulator.durationFallbackSamples))
		efficiency.MedianLatencyTooltip = fmt.Sprintf("Median execution duration across %d eval executions", len(accumulator.durationFallbackSamples))
	}
	return spend, efficiency
}

func annotateModelCostComparison(summaries []RepoOverviewModelSummary) (bool, bool) {
	const epsilon = 1e-9
	hasModelCost, hasModelLatency := false, false
	maxAverageEvalCost := 0.0
	scoredCount, costPerPassCount := 0, 0
	minScore, maxScore := math.Inf(1), math.Inf(-1)
	minCostPerPass, maxCostPerPass := math.Inf(1), math.Inf(-1)

	for _, summary := range summaries {
		hasModelCost = hasModelCost || summary.HasCost
		hasModelLatency = hasModelLatency || summary.HasMedianLatency
		if summary.HasAverageEvalCost && summary.AverageEvalCostUSD > maxAverageEvalCost {
			maxAverageEvalCost = summary.AverageEvalCostUSD
		}
		if summary.HasScore {
			minScore, maxScore = math.Min(minScore, summary.ScorePoint), math.Max(maxScore, summary.ScorePoint)
			scoredCount++
		}
		if summary.HasCostPerPass {
			minCostPerPass, maxCostPerPass = math.Min(minCostPerPass, summary.CostPerPassUSD), math.Max(maxCostPerPass, summary.CostPerPassUSD)
			costPerPassCount++
		}
	}

	for i := range summaries {
		if summaries[i].HasAverageEvalCost && maxAverageEvalCost > 0 {
			summaries[i].CostBarPercent = clamp(summaries[i].AverageEvalCostUSD/maxAverageEvalCost, 0.0, 1.0) * 100.0
		}
		summaries[i].IsTopScore = scoredCount >= 2 && maxScore-minScore > epsilon && summaries[i].HasScore && math.Abs(summaries[i].ScorePoint-maxScore) <= epsilon
		summaries[i].IsBestValue = costPerPassCount >= 2 && maxCostPerPass-minCostPerPass > epsilon && summaries[i].HasCostPerPass && math.Abs(summaries[i].CostPerPassUSD-minCostPerPass) <= epsilon
	}
	return hasModelCost, hasModelLatency
}

func setRepoOverviewAlternateLinks(view *RepoOverviewView, params repoOverviewQueryParams) {
	if view.Repo.Host == "" {
		return
	}
	if params.LinkNamespace == "" {
		params.LinkNamespace = view.LinkNamespace
	}
	view.MarkdownLink = params.url(view.Repo.Path() + ".md")
	view.JSONLink = params.url(view.Repo.Path() + ".json")
}

func buildRepoOverviewView(obs *RepoObservations, namespace string, params repoOverviewQueryParams) RepoOverviewView {
	view := buildRepoOverviewViewBody(obs, namespace, params)
	setRepoOverviewAlternateLinks(&view, params)
	return view
}

func buildRepoOverviewViewBody(obs *RepoObservations, namespace string, params repoOverviewQueryParams) RepoOverviewView {
	basePath := repoLink(obs.Ref, "", "")
	selectedModel := normalizeOverviewModelParam(params.Model)
	params.Model = selectedModel
	hasMultipleModels := len(obs.AvailableModels) > 1
	isCompareMode := hasMultipleModels && selectedModel == ""

	branches := buildRepoOverviewBranches(basePath, obs.Branch, obs.AvailableBranches, params)
	inProgressRunsCount, inProgressRunsLink := buildInProgressRunsIndicator(obs.Ref, obs.InProgressRuns, obs.LinkNS)

	if len(obs.MatchedSeries) == 0 || len(obs.AllEvalIDs) == 0 {
		return RepoOverviewView{
			ActiveTab:           NavTabOverview,
			Repo:                obs.Ref,
			Namespace:           namespace,
			LinkNamespace:       obs.LinkNS,
			Branch:              obs.Branch,
			ExplicitBranch:      params.ExplicitBranch,
			Branches:            branches,
			Model:               selectedModel,
			ExplicitModel:       selectedModel,
			Cohort:              obs.Cohort,
			InProgressRunsCount: inProgressRunsCount,
			InProgressRunsLink:  inProgressRunsLink,
			IsEmpty:             true,
		}
	}

	var snapshots []repoModelOverviewSnapshot
	var modelOptions []RepoModelOption
	var matchedSnapshot *repoModelOverviewSnapshot
	if hasMultipleModels || selectedModel != "" {
		modelColors := buildModelColorMap(obs.AvailableModels)
		snapshots = make([]repoModelOverviewSnapshot, 0, len(obs.AvailableModels))
		for _, model := range obs.AvailableModels {
			snapshots = append(snapshots, buildRepoModelSnapshot(obs, model, modelColors, basePath, params, isCompareMode))
		}
		for i := range snapshots {
			if snapshots[i].model == selectedModel {
				matchedSnapshot = &snapshots[i]
				break
			}
		}
		modelOptions = buildRepoOverviewModelOptions(basePath, params, obs.AvailableModels, snapshots, selectedModel)
	}

	if isCompareMode {
		return buildRepoOverviewModelComparisonView(obs, namespace, basePath, branches, modelOptions, snapshots, params)
	}

	targetObs := obs
	var scores RepoScores
	hasPrecomputedScores := false
	if selectedModel != "" {
		if matchedSnapshot != nil {
			targetObs = matchedSnapshot.obs
			scores = matchedSnapshot.scores
			hasPrecomputedScores = true
		} else {
			targetObs = obs.forModel(selectedModel)
		}
		inProgressRunsCount, inProgressRunsLink = buildInProgressRunsIndicator(targetObs.Ref, targetObs.InProgressRuns, targetObs.LinkNS)
		if len(targetObs.MatchedSeries) == 0 || len(targetObs.AllEvalIDs) == 0 {
			return RepoOverviewView{
				ActiveTab:           NavTabOverview,
				Repo:                targetObs.Ref,
				Namespace:           namespace,
				LinkNamespace:       targetObs.LinkNS,
				Branch:              targetObs.Branch,
				ExplicitBranch:      params.ExplicitBranch,
				Branches:            branches,
				Model:               selectedModel,
				ExplicitModel:       selectedModel,
				HasMultipleModels:   hasMultipleModels,
				ModelOptions:        modelOptions,
				ModelCompareLink:    modelCompareOverviewLink(targetObs.Ref, params, targetObs.AvailableModels),
				Cohort:              targetObs.Cohort,
				InProgressRunsCount: inProgressRunsCount,
				InProgressRunsLink:  inProgressRunsLink,
				IsEmpty:             true,
			}
		}
	}

	sparklineCommits := targetObs.Commits
	if len(sparklineCommits) > 20 {
		sparklineCommits = sparklineCommits[len(sparklineCommits)-20:]
	}

	if !hasPrecomputedScores {
		scores = suiteScores(targetObs)
	}
	summary := buildRepoOverviewRows(targetObs, scores, sparklineCommits, basePath, params)
	counts := summary.counts
	overviewSpend, overviewEfficiency := resolveModelEfficiency(targetObs)

	overallEstimate := pooledObservationEstimate(summary.scoredNewestObservations, 0.95)
	hasOverallScore := overallEstimate.N > 0
	overallScorePercent := "—"
	overallCIPercent := ""
	overallScoreClass := "neutral"
	if hasOverallScore {
		overallScorePercent = formatScorePercent(overallEstimate.Point)
		overallCIPercent = formatPercentCI(overallEstimate.CI)
		overallScoreClass = scoreHealthClass(overallEstimate.Point)
	}

	var failingBarPercent, partialBarPercent, passingBarPercent, erroredBarPercent float64
	if counts.tracked > 0 {
		totalFloat := float64(counts.tracked)
		failingBarPercent = float64(counts.failing) / totalFloat * 100.0
		partialBarPercent = float64(counts.partial) / totalFloat * 100.0
		passingBarPercent = float64(counts.passing) / totalFloat * 100.0
		erroredBarPercent = float64(counts.errored) / totalFloat * 100.0
	}

	var evalSetFilters []RepoOverviewFilterChip
	if len(summary.evalSetGroups) > 0 || params.EvalSet != "" {
		evalSetFilters = buildGroupFilterChips(basePath, params, summary.evalSetGroups, counts.tracked, params.EvalSet, true, func(next repoOverviewQueryParams, value string) repoOverviewQueryParams {
			next.EvalSet = value
			return next
		})
	}

	var suiteFilters []RepoOverviewFilterChip
	if len(summary.suiteGroups) > 1 || params.Suite != "" {
		suiteFilters = buildGroupFilterChips(basePath, params, summary.suiteGroups, counts.tracked, params.Suite, false, func(next repoOverviewQueryParams, value string) repoOverviewQueryParams {
			next.Suite = value
			return next
		})
	}

	filteredRows := filterRepoOverviewRows(summary.rows, params)
	sortRepoOverviewRows(filteredRows, params.Sort)
	hasEvalCost := false
	for _, row := range filteredRows {
		if row.HasCost {
			hasEvalCost = true
			break
		}
	}

	hasActiveFilters := params.EvalSet != "" || params.Suite != "" || params.Status != EvalStatusBucketAll || params.SearchQuery != ""
	resetParams := repoOverviewQueryParams{
		LinkNamespace:  params.LinkNamespace,
		ExplicitBranch: params.ExplicitBranch,
		Model:          params.Model,
		Cohort:         params.Cohort,
		Sort:           params.Sort,
	}
	clearSearchParams := params
	clearSearchParams.SearchQuery = ""
	overallTimeStr, overallTimeUTC := formatRepoOverviewTimestamp(scores)

	return RepoOverviewView{
		ActiveTab:            NavTabOverview,
		Repo:                 targetObs.Ref,
		Namespace:            namespace,
		LinkNamespace:        targetObs.LinkNS,
		Branch:               targetObs.Branch,
		ExplicitBranch:       params.ExplicitBranch,
		Branches:             branches,
		Model:                selectedModel,
		ExplicitModel:        selectedModel,
		HasMultipleModels:    hasMultipleModels,
		ModelOptions:         modelOptions,
		Cohort:               targetObs.Cohort,
		IsEmpty:              counts.tracked == 0,
		HasOverallScore:      hasOverallScore,
		OverallScorePercent:  overallScorePercent,
		OverallCIPercent:     overallCIPercent,
		OverallScoreClass:    overallScoreClass,
		OverallSamples:       overallEstimate.N,
		ExpectedFailCount:    counts.expectedFail,
		OverallSparkline:     BuildSparklineSVGWithOptions(targetObs.OverallSparklineItems(sparklineCommits), 160, 36),
		CommitsCount:         len(sparklineCommits),
		TrackedEvalsCount:    counts.tracked,
		OverallCommitSHA:     scores.CommitSHA,
		OverallCommitShort:   scores.CommitShort,
		OverallTimeStr:       overallTimeStr,
		OverallTimeUTC:       overallTimeUTC,
		HasOverallCost:       overviewSpend.hasCost,
		OverallCostStr:       overviewSpend.costStr,
		OverallCostRunsCount: overviewSpend.runsCount,
		OverallCostTooltip:   overviewSpend.tooltip,
		InProgressRunsCount:  inProgressRunsCount,
		InProgressRunsLink:   inProgressRunsLink,
		OverviewEfficiency:   overviewEfficiency,
		FailingCount:         counts.failing,
		PartialCount:         counts.partial,
		PassingCount:         counts.passing,
		ErroredCount:         counts.errored,
		FailingBarPercent:    failingBarPercent,
		PartialBarPercent:    partialBarPercent,
		PassingBarPercent:    passingBarPercent,
		ErroredBarPercent:    erroredBarPercent,
		StatusPills:          buildRepoOverviewStatusFilters(basePath, params, counts, false, true),
		EvalSetFilters:       evalSetFilters,
		EvalSetCompareLink:   evalSetCompareOverviewLink(targetObs.Ref, params, summary.evalSetGroups),
		ModelCompareLink:     modelCompareOverviewLink(targetObs.Ref, params, targetObs.AvailableModels),
		ActiveEvalSet:        params.EvalSet,
		SuiteFilters:         suiteFilters,
		ActiveSuite:          params.Suite,
		StatusFilters:        buildRepoOverviewStatusFilters(basePath, params, counts, true, false),
		ActiveStatus:         params.Status,
		SearchQuery:          params.SearchQuery,
		SearchAction:         basePath,
		ClearSearchLink:      clearSearchParams.url(basePath),
		SortOptions:          buildRepoOverviewSortOptions(basePath, params, false, false),
		ActiveSort:           params.Sort,
		HasActiveFilters:     hasActiveFilters,
		ResetFiltersLink:     resetParams.url(basePath),
		ShowingCount:         len(filteredRows),
		HasEvalCost:          hasEvalCost,
		Evals:                filteredRows,
	}
}

func buildComparisonModelCell(
	obs *RepoObservations,
	snapshot repoModelOverviewSnapshot,
	evalID string,
	preserveBranchOnLink bool,
) (cell RepoOverviewModelCell, evalSet string) {
	evalCost := snapshot.costByEvalID[evalID]
	cell = RepoOverviewModelCell{
		Model:        snapshot.model,
		EvalLink:     evalDetailLinkForModel(obs.Ref, evalID, obs.Branch, preserveBranchOnLink, snapshot.model, obs.LinkNS),
		ScorePercent: "—",
		HasCost:      evalCost.hasCost,
		CostStr:      evalCost.costStr,
		CostTooltip:  evalCost.tooltip,
	}

	latestCommit := snapshot.obs.LatestAttemptCommit[evalID]
	scoredAtLatest := snapshot.obs.ByCommit[evalID][latestCommit]
	errorsAtLatest := snapshot.obs.ErrorsByCommit[evalID][latestCommit]
	if len(scoredAtLatest) == 0 && len(errorsAtLatest) > 0 {
		latestError := errorsAtLatest[len(errorsAtLatest)-1]
		cell.IsErrored = true
		cell.ErrorMessage = latestError.Message
		cell.ScoreClass = "bad"
		return cell, latestError.EvalSet
	}

	if evalScore, ok := snapshot.scoredByID[evalID]; ok {
		cell.HasScore = true
		cell.Point = evalScore.Point
		cell.ScorePercent = formatScorePercent(evalScore.Point)
		cell.CIPercent = formatPercentCI(evalScore.Est.CI)
		cell.ScoreClass = scoreHealthClass(evalScore.Point)
		cell.ScoreWidthPercent = clamp(evalScore.Point, 0.0, 1.0) * 100.0
		cell.Samples = evalScore.Samples
		return cell, evalScore.EvalSet
	}

	return cell, ""
}

func buildComparisonEvalRow(
	obs *RepoObservations,
	evalID string,
	snapshots []repoModelOverviewSnapshot,
	scoredSuites map[string]bool,
	preserveBranchOnLink bool,
	hasPairDelta bool,
	basePath string,
	params repoOverviewQueryParams,
) RepoOverviewEvalRow {
	suiteName := SuiteOf(evalID)
	evalLink := evalDetailLinkForModel(obs.Ref, evalID, obs.Branch, preserveBranchOnLink, "", obs.LinkNS)
	suiteLink := ""
	if scoredSuites[suiteName] {
		suiteLink = repoSuiteLink(obs.Ref, suiteName, obs.Branch, preserveBranchOnLink, "", obs.LinkNS)
	}

	evalSet := ""
	cells := make([]RepoOverviewModelCell, 0, len(snapshots))
	primaryHasScore := false
	primaryPoint := 0.0
	hasCellCost := false

	for i, snapshot := range snapshots {
		cell, cellEvalSet := buildComparisonModelCell(obs, snapshot, evalID, preserveBranchOnLink)
		if evalSet == "" && cellEvalSet != "" {
			evalSet = cellEvalSet
		}
		if cell.HasScore && (i == 0 || !primaryHasScore) {
			primaryHasScore = true
			primaryPoint = cell.Point
		}
		if cell.HasCost {
			hasCellCost = true
		}
		cells = append(cells, cell)
	}

	if evalSet == "" {
		evalSet = latestEvalSetForEval(obs, evalID)
	}
	evalSetFilterLink := ""
	if evalSet != "" {
		chipParams := params
		chipParams.EvalSet = evalSet
		evalSetFilterLink = chipParams.url(basePath)
	}

	hasDelta := false
	deltaValue := 0.0
	deltaStr := "—"
	deltaClass := ""
	if hasPairDelta {
		firstScore, firstOK := snapshots[0].scoredByID[evalID]
		secondScore, secondOK := snapshots[1].scoredByID[evalID]
		if firstOK && secondOK {
			delta := stats.DifferenceUnpaired(firstScore.Est, secondScore.Est, 0.95)
			hasDelta = true
			deltaValue = delta.Delta
			deltaStr = formatDeltaPercentCI(delta.Delta, delta.CI.Lower, delta.CI.Upper)
			deltaClass = pooling.DeltaChipClass(delta.CI)
		}
	}

	return RepoOverviewEvalRow{
		ID:                evalID,
		EvalLink:          evalLink,
		Suite:             suiteName,
		SuiteLink:         suiteLink,
		EvalSet:           evalSet,
		EvalSetFilterLink: evalSetFilterLink,
		ExpectedFail:      obs.ExpectedFailByEval[evalID],
		HasScore:          primaryHasScore,
		Point:             primaryPoint,
		HasDelta:          hasDelta,
		DeltaValue:        deltaValue,
		DeltaStr:          deltaStr,
		DeltaClass:        deltaClass,
		HasCost:           hasCellCost,
		ModelCells:        cells,
	}
}

func buildRepoOverviewModelComparisonView(
	obs *RepoObservations,
	namespace string,
	basePath string,
	branches []RepoBranchOption,
	modelOptions []RepoModelOption,
	snapshots []repoModelOverviewSnapshot,
	params repoOverviewQueryParams,
) RepoOverviewView {
	inProgressRunsCount, inProgressRunsLink := buildInProgressRunsIndicator(obs.Ref, obs.InProgressRuns, obs.LinkNS)
	preserveBranchOnLink := params.ExplicitBranch != "" || obs.Branch != defaultRepoBranch
	overviewSpend, _ := resolveModelEfficiency(obs)

	hasPairDelta := len(snapshots) == 2
	if !hasPairDelta && params.Sort == EvalSortDelta {
		params.Sort = EvalSortScoreAsc
	}

	modelSummaries := make([]RepoOverviewModelSummary, 0, len(snapshots))
	comparisonColumns := make([]RepoOverviewModelColumn, 0, len(snapshots))
	scoredSuites := make(map[string]bool)
	for _, snapshot := range snapshots {
		modelSummaries = append(modelSummaries, snapshot.summary)
		comparisonColumns = append(comparisonColumns, RepoOverviewModelColumn{
			Name:       snapshot.model,
			Color:      snapshot.color,
			FilterLink: snapshot.summary.FilterLink,
		})
		for _, suiteName := range snapshot.scores.SortedSuites {
			scoredSuites[suiteName] = true
		}
	}
	hasModelCost, hasModelLatency := annotateModelCostComparison(modelSummaries)

	pairDeltaLabel := ""
	pairDeltaTooltip := ""
	if hasPairDelta {
		pairDeltaLabel = fmt.Sprintf("%s − %s", snapshots[0].model, snapshots[1].model)
		pairDeltaTooltip = fmt.Sprintf("Unpaired difference: %s minus %s (95%% CI)", snapshots[0].model, snapshots[1].model)
	}

	evalSetGroups := make(map[string]*evalGroupAccumulator)
	suiteGroups := make(map[string]*evalGroupAccumulator)
	rows := make([]RepoOverviewEvalRow, 0, len(obs.AllEvalIDs))
	for _, evalID := range obs.AllEvalIDs {
		row := buildComparisonEvalRow(obs, evalID, snapshots, scoredSuites, preserveBranchOnLink, hasPairDelta, basePath, params)
		rows = append(rows, row)
		recordGroupAccumulator(evalSetGroups, row.EvalSet, nil)
		recordGroupAccumulator(suiteGroups, row.Suite, nil)
	}

	trackedCount := len(rows)

	var evalSetFilters []RepoOverviewFilterChip
	if len(evalSetGroups) > 0 || params.EvalSet != "" {
		evalSetFilters = buildGroupFilterChips(basePath, params, evalSetGroups, trackedCount, params.EvalSet, true, func(next repoOverviewQueryParams, value string) repoOverviewQueryParams {
			next.EvalSet = value
			return next
		})
	}

	var suiteFilters []RepoOverviewFilterChip
	if len(suiteGroups) > 1 || params.Suite != "" {
		suiteFilters = buildGroupFilterChips(basePath, params, suiteGroups, trackedCount, params.Suite, false, func(next repoOverviewQueryParams, value string) repoOverviewQueryParams {
			next.Suite = value
			return next
		})
	}

	compareFilterParams := params
	compareFilterParams.Status = EvalStatusBucketAll
	filteredRows := filterRepoOverviewRows(rows, compareFilterParams)
	sortRepoOverviewComparisonRows(filteredRows, params.Sort, hasPairDelta)
	hasEvalCost := false
	for _, row := range filteredRows {
		if row.HasCost {
			hasEvalCost = true
			break
		}
	}

	hasActiveFilters := params.EvalSet != "" || params.Suite != "" || params.SearchQuery != ""
	resetParams := repoOverviewQueryParams{
		LinkNamespace:  params.LinkNamespace,
		ExplicitBranch: params.ExplicitBranch,
		Cohort:         params.Cohort,
		Sort:           params.Sort,
	}
	clearSearchParams := params
	clearSearchParams.SearchQuery = ""

	return RepoOverviewView{
		ActiveTab:            NavTabOverview,
		Repo:                 obs.Ref,
		Namespace:            namespace,
		LinkNamespace:        obs.LinkNS,
		Branch:               obs.Branch,
		ExplicitBranch:       params.ExplicitBranch,
		Branches:             branches,
		HasMultipleModels:    true,
		IsModelComparison:    true,
		ModelOptions:         modelOptions,
		ModelSummaries:       modelSummaries,
		ComparisonModels:     comparisonColumns,
		HasModelCost:         hasModelCost,
		HasModelLatency:      hasModelLatency,
		HasModelPairDelta:    hasPairDelta,
		PairDeltaLabel:       pairDeltaLabel,
		PairDeltaTooltip:     pairDeltaTooltip,
		Cohort:               obs.Cohort,
		IsEmpty:              trackedCount == 0,
		TrackedEvalsCount:    trackedCount,
		HasOverallCost:       overviewSpend.hasCost,
		OverallCostStr:       overviewSpend.costStr,
		OverallCostRunsCount: overviewSpend.runsCount,
		OverallCostTooltip:   overviewSpend.tooltip,
		InProgressRunsCount:  inProgressRunsCount,
		InProgressRunsLink:   inProgressRunsLink,
		EvalSetFilters:       evalSetFilters,
		EvalSetCompareLink:   evalSetCompareOverviewLink(obs.Ref, params, evalSetGroups),
		ModelCompareLink:     modelCompareOverviewLink(obs.Ref, params, obs.AvailableModels),
		ActiveEvalSet:        params.EvalSet,
		SuiteFilters:         suiteFilters,
		ActiveSuite:          params.Suite,
		SearchQuery:          params.SearchQuery,
		SearchAction:         basePath,
		ClearSearchLink:      clearSearchParams.url(basePath),
		SortOptions:          buildRepoOverviewSortOptions(basePath, params, true, hasPairDelta),
		ActiveSort:           params.Sort,
		HasActiveFilters:     hasActiveFilters,
		ResetFiltersLink:     resetParams.url(basePath),
		ShowingCount:         len(filteredRows),
		HasEvalCost:          hasEvalCost,
		Evals:                filteredRows,
	}
}

func buildRepoOverviewRows(obs *RepoObservations, scores RepoScores, sparklineCommits []CommitEntry, basePath string, params repoOverviewQueryParams) repoOverviewRowsSummary {
	scoredByID := make(map[string]EvalScore)
	scoredSuites := make(map[string]bool, len(scores.SortedSuites))
	for _, suiteName := range scores.SortedSuites {
		scoredSuites[suiteName] = true
		for _, evalScore := range scores.Suites[suiteName].Evals {
			scoredByID[evalScore.ID] = evalScore
		}
	}

	durationByEvalID := resolveEvalDurations(obs)
	costByEvalID := resolveEvalCosts(obs)
	summary := repoOverviewRowsSummary{
		evalSetGroups: make(map[string]*evalGroupAccumulator),
		suiteGroups:   make(map[string]*evalGroupAccumulator),
	}

	preserveBranchOnSuiteLink := params.ExplicitBranch != "" || obs.Branch != defaultRepoBranch

	for _, evalID := range obs.AllEvalIDs {
		latestCommit := obs.LatestAttemptCommit[evalID]
		scoredAtLatest := obs.ByCommit[evalID][latestCommit]
		errorsAtLatest := obs.ErrorsByCommit[evalID][latestCommit]
		isErrored := len(scoredAtLatest) == 0 && len(errorsAtLatest) > 0

		suiteName := SuiteOf(evalID)
		evalLink := evalDetailLinkForModel(obs.Ref, evalID, obs.Branch, preserveBranchOnSuiteLink, obs.Model, obs.LinkNS)
		suiteLink := ""
		if scoredSuites[suiteName] {
			suiteLink = repoSuiteLink(obs.Ref, suiteName, obs.Branch, preserveBranchOnSuiteLink, obs.Model, obs.LinkNS)
		}

		evalSparkline := BuildSparklineSVG(obs.EvalSparklineItems(evalID, sparklineCommits))
		durationSeconds := durationByEvalID[evalID]
		hasDuration := durationSeconds > 0
		durationStr := "—"
		if hasDuration {
			durationStr = formatDurationSeconds(durationSeconds)
		}
		evalCost := costByEvalID[evalID]
		costStr := "—"
		if evalCost.hasCost {
			costStr = evalCost.costStr
		}

		var row RepoOverviewEvalRow
		var rowObservations []EvalObservation

		if isErrored {
			latestError := errorsAtLatest[len(errorsAtLatest)-1]
			evalSet := latestError.EvalSet
			if evalSet == "" {
				evalSet = latestEvalSetForEval(obs, evalID)
			}
			evalSetFilterLink := ""
			if evalSet != "" {
				chipParams := params
				chipParams.EvalSet = evalSet
				evalSetFilterLink = chipParams.url(basePath)
			}

			expectedFail := obs.ExpectedFailByEval[evalID]
			if expectedFail {
				summary.counts.expectedFail++
			}
			row = RepoOverviewEvalRow{
				ID:                evalID,
				EvalLink:          evalLink,
				Suite:             suiteName,
				SuiteLink:         suiteLink,
				EvalSet:           evalSet,
				EvalSetFilterLink: evalSetFilterLink,
				StatusBucket:      EvalStatusBucketErrored,
				HasScore:          false,
				IsErrored:         true,
				ExpectedFail:      expectedFail,
				ErrorMessage:      latestError.Message,
				ScorePercent:      "—",
				ScoreClass:        "bad",
				DeltaStr:          "—",
				Sparkline:         evalSparkline,
				DurationStr:       durationStr,
				HasDuration:       hasDuration,
				HasCost:           evalCost.hasCost,
				CostStr:           costStr,
				CostTooltip:       evalCost.tooltip,
			}
			summary.counts.errored++
		} else if evalScore, ok := scoredByID[evalID]; ok {
			statusBucket := classifyEvalStatusBucket(evalScore.Point, false)
			switch statusBucket {
			case EvalStatusBucketFailing:
				summary.counts.failing++
			case EvalStatusBucketPartial:
				summary.counts.partial++
			case EvalStatusBucketPassing:
				summary.counts.passing++
			}
			if evalScore.ExpectedFail {
				summary.counts.expectedFail++
			}

			evalSetFilterLink := ""
			if evalScore.EvalSet != "" {
				chipParams := params
				chipParams.EvalSet = evalScore.EvalSet
				evalSetFilterLink = chipParams.url(basePath)
			}

			deltaValue := 0.0
			if evalScore.Delta != nil {
				deltaValue = evalScore.Delta.Delta
			}

			row = RepoOverviewEvalRow{
				ID:                evalID,
				EvalLink:          evalLink,
				Suite:             suiteName,
				SuiteLink:         suiteLink,
				EvalSet:           evalScore.EvalSet,
				EvalSetFilterLink: evalSetFilterLink,
				StatusBucket:      statusBucket,
				HasScore:          true,
				IsErrored:         false,
				ExpectedFail:      evalScore.ExpectedFail,
				Point:             evalScore.Point,
				ScorePercent:      formatScorePercent(evalScore.Point),
				CIPercent:         formatPercentCI(evalScore.Est.CI),
				ScoreClass:        scoreHealthClass(evalScore.Point),
				ScoreWidthPercent: clamp(evalScore.Point, 0.0, 1.0) * 100.0,
				Samples:           evalScore.Samples,
				HasDelta:          evalScore.HasDelta,
				DeltaValue:        deltaValue,
				DeltaStr:          evalScore.DeltaPercentStr,
				DeltaClass:        evalScore.DeltaClass,
				Sparkline:         evalSparkline,
				DurationStr:       durationStr,
				HasDuration:       hasDuration,
				HasCost:           evalCost.hasCost,
				CostStr:           costStr,
				CostTooltip:       evalCost.tooltip,
			}
			if !evalScore.ExpectedFail {
				rowObservations = evalScore.NewestObservations
				summary.scoredNewestObservations = append(summary.scoredNewestObservations, evalScore.NewestObservations...)
			}
		} else {
			continue
		}

		summary.rows = append(summary.rows, row)
		recordGroupAccumulator(summary.evalSetGroups, row.EvalSet, rowObservations)
		recordGroupAccumulator(summary.suiteGroups, row.Suite, rowObservations)
	}

	summary.counts.tracked = len(summary.rows)
	return summary
}

func buildRepoOverviewStatusFilters(basePath string, params repoOverviewQueryParams, counts repoOverviewStatusCounts, includeAll bool, toggleActive bool) []RepoOverviewStatusFilter {
	linkFor := func(bucket EvalStatusBucket) string {
		filterParams := params
		if toggleActive && params.Status == bucket {
			filterParams.Status = EvalStatusBucketAll
		} else {
			filterParams.Status = bucket
		}
		return filterParams.url(basePath)
	}

	filters := make([]RepoOverviewStatusFilter, 0, 5)
	if includeAll {
		filters = append(filters, RepoOverviewStatusFilter{
			Bucket: EvalStatusBucketAll,
			Label:  "All",
			Count:  counts.tracked,
			Link:   linkFor(EvalStatusBucketAll),
			Active: params.Status == EvalStatusBucketAll,
			Class:  "neutral",
		})
	}

	buckets := []struct {
		bucket    EvalStatusBucket
		label     string
		threshold string
		count     int
		class     string
	}{
		{EvalStatusBucketFailing, "Failing", "<50%", counts.failing, "bad"},
		{EvalStatusBucketPartial, "Partial", "50–99%", counts.partial, "warn"},
		{EvalStatusBucketPassing, "Passing", "100%", counts.passing, "good"},
	}
	for _, entry := range buckets {
		threshold := ""
		if !includeAll {
			threshold = entry.threshold
		}
		filters = append(filters, RepoOverviewStatusFilter{
			Bucket:    entry.bucket,
			Label:     entry.label,
			Threshold: threshold,
			Count:     entry.count,
			Link:      linkFor(entry.bucket),
			Active:    params.Status == entry.bucket,
			Class:     entry.class,
		})
	}

	if counts.errored > 0 || params.Status == EvalStatusBucketErrored {
		filters = append(filters, RepoOverviewStatusFilter{
			Bucket: EvalStatusBucketErrored,
			Label:  "Errored",
			Count:  counts.errored,
			Link:   linkFor(EvalStatusBucketErrored),
			Active: params.Status == EvalStatusBucketErrored,
			Class:  "errored",
		})
	}

	return filters
}

func buildGroupFilterChips(
	basePath string,
	params repoOverviewQueryParams,
	groups map[string]*evalGroupAccumulator,
	trackedCount int,
	activeValue string,
	sortByCount bool,
	applyParam func(repoOverviewQueryParams, string) repoOverviewQueryParams,
) []RepoOverviewFilterChip {
	chips := make([]RepoOverviewFilterChip, 0, len(groups)+2)
	chips = append(chips, RepoOverviewFilterChip{
		Name:   "",
		Label:  "All",
		Count:  trackedCount,
		Link:   applyParam(params, "").url(basePath),
		Active: activeValue == "",
	})

	names := make([]string, 0, len(groups)+1)
	for name := range groups {
		names = append(names, name)
	}
	if activeValue != "" && groups[activeValue] == nil {
		names = append(names, activeValue)
	}

	if sortByCount {
		sort.Slice(names, func(i, j int) bool {
			left := groups[names[i]]
			right := groups[names[j]]
			leftCount, rightCount := 0, 0
			if left != nil {
				leftCount = left.count
			}
			if right != nil {
				rightCount = right.count
			}
			if leftCount != rightCount {
				return leftCount > rightCount
			}
			return names[i] < names[j]
		})
	} else {
		sort.Strings(names)
	}

	for _, name := range names {
		accumulator := groups[name]
		chip := RepoOverviewFilterChip{
			Name:   name,
			Label:  name,
			Link:   applyParam(params, name).url(basePath),
			Active: activeValue == name,
		}
		if accumulator != nil {
			chip.Count = accumulator.count
			if len(accumulator.observations) > 0 {
				groupEstimate := pooledObservationEstimate(accumulator.observations, 0.95)
				chip.HasScore = true
				chip.ScorePercent = formatScorePercentWhole(groupEstimate.Point)
				chip.ScoreClass = scoreHealthClass(groupEstimate.Point)
			}
		}
		chips = append(chips, chip)
	}

	return chips
}

func buildRepoOverviewSortOptions(basePath string, params repoOverviewQueryParams, isModelComparison bool, hasPairDelta bool) []RepoOverviewSortOption {
	linkFor := func(order EvalSortOrder) string {
		sortParams := params
		sortParams.Sort = order
		return sortParams.url(basePath)
	}
	options := []RepoOverviewSortOption{
		{Order: EvalSortScoreAsc, Label: "Lowest score", Link: linkFor(EvalSortScoreAsc), Active: params.Sort == EvalSortScoreAsc},
		{Order: EvalSortScoreDesc, Label: "Highest score", Link: linkFor(EvalSortScoreDesc), Active: params.Sort == EvalSortScoreDesc},
	}
	if isModelComparison {
		if hasPairDelta {
			options = append(options, RepoOverviewSortOption{
				Order:  EvalSortDelta,
				Label:  "Largest gap",
				Link:   linkFor(EvalSortDelta),
				Active: params.Sort == EvalSortDelta,
			})
		}
	} else {
		options = append(options, RepoOverviewSortOption{
			Order:  EvalSortDelta,
			Label:  "Δ vs prev",
			Link:   linkFor(EvalSortDelta),
			Active: params.Sort == EvalSortDelta,
		})
	}
	options = append(options, RepoOverviewSortOption{
		Order:  EvalSortName,
		Label:  "Name",
		Link:   linkFor(EvalSortName),
		Active: params.Sort == EvalSortName,
	})
	return options
}

func sortRepoOverviewComparisonRows(rows []RepoOverviewEvalRow, sortOrder EvalSortOrder, hasPairDelta bool) {
	if sortOrder != EvalSortDelta || !hasPairDelta {
		sortRepoOverviewRows(rows, sortOrder)
		return
	}
	const epsilon = 1e-9
	sort.Slice(rows, func(i, j int) bool {
		left, right := rows[i], rows[j]
		if left.HasDelta != right.HasDelta {
			return left.HasDelta
		}
		if left.HasDelta {
			leftAbs := math.Abs(left.DeltaValue)
			rightAbs := math.Abs(right.DeltaValue)
			if math.Abs(leftAbs-rightAbs) > epsilon {
				return leftAbs > rightAbs
			}
		}
		if left.HasScore != right.HasScore {
			return !left.HasScore
		}
		if left.HasScore && math.Abs(left.Point-right.Point) > epsilon {
			return left.Point < right.Point
		}
		return left.ID < right.ID
	})
}

func filterRepoOverviewRows(rows []RepoOverviewEvalRow, params repoOverviewQueryParams) []RepoOverviewEvalRow {
	searchLower := strings.ToLower(params.SearchQuery)
	filteredRows := make([]RepoOverviewEvalRow, 0, len(rows))
	for _, row := range rows {
		if params.EvalSet != "" && row.EvalSet != params.EvalSet {
			continue
		}
		if params.Suite != "" && row.Suite != params.Suite {
			continue
		}
		if params.Status != EvalStatusBucketAll && row.StatusBucket != params.Status {
			continue
		}
		if searchLower != "" && !strings.Contains(strings.ToLower(row.ID), searchLower) {
			continue
		}
		filteredRows = append(filteredRows, row)
	}
	return filteredRows
}

func formatRepoOverviewTimestamp(scores RepoScores) (string, string) {
	newestOverallTime := scores.NewestTime
	if newestOverallTime.IsZero() && scores.NewestRun != nil {
		newestOverallTime, _ = pooling.RunCommitTime(scores.NewestRun)
		if newestOverallTime.IsZero() {
			newestOverallTime = scores.NewestRun.CreationTimestamp.Time
		}
	}
	if newestOverallTime.IsZero() {
		return "", ""
	}
	return FormatAge(metav1.Time{Time: newestOverallTime}), newestOverallTime.UTC().Format(time.RFC3339)
}

func sortRepoOverviewRows(rows []RepoOverviewEvalRow, sortOrder EvalSortOrder) {
	const epsilon = 1e-9

	sort.Slice(rows, func(i, j int) bool {
		left, right := rows[i], rows[j]
		switch sortOrder {
		case EvalSortScoreDesc:
			if left.HasScore != right.HasScore {
				return left.HasScore
			}
			if left.HasScore && math.Abs(left.Point-right.Point) > epsilon {
				return left.Point > right.Point
			}
			return left.ID < right.ID

		case EvalSortName:
			return left.ID < right.ID

		case EvalSortDelta:
			if left.HasDelta != right.HasDelta {
				return left.HasDelta
			}
			if left.HasDelta && math.Abs(left.DeltaValue-right.DeltaValue) > epsilon {
				return left.DeltaValue < right.DeltaValue
			}
			if left.HasScore != right.HasScore {
				return !left.HasScore
			}
			if left.HasScore && math.Abs(left.Point-right.Point) > epsilon {
				return left.Point < right.Point
			}
			return left.ID < right.ID

		default: // EvalSortScoreAsc
			if left.HasScore != right.HasScore {
				return !left.HasScore
			}
			if left.HasScore && math.Abs(left.Point-right.Point) > epsilon {
				return left.Point < right.Point
			}
			return left.ID < right.ID
		}
	})
}
