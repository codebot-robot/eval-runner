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
	Cohort         string
	EvalSet        string
	Suite          string
	Status         EvalStatusBucket
	SearchQuery    string
	Sort           EvalSortOrder
}

func (params repoOverviewQueryParams) url(basePath string) string {
	query := url.Values{}
	if params.LinkNamespace != "" {
		query.Set("namespace", params.LinkNamespace)
	}
	if params.ExplicitBranch != "" {
		query.Set("branch", params.ExplicitBranch)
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
	tracked int
	failing int
	partial int
	passing int
	errored int
}

type repoOverviewRowsSummary struct {
	rows                     []RepoOverviewEvalRow
	scoredNewestObservations []EvalObservation
	counts                   repoOverviewStatusCounts
	evalSetGroups            map[string]*evalGroupAccumulator
	suiteGroups              map[string]*evalGroupAccumulator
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

func resolveEvalDurations(obs *RepoObservations) map[string]float64 {
	durations := make(map[string]float64)

	historyEstimate := pooling.EstimateHistory(obs.RepoRuns, pooling.HistoryEstimateOptions{
		Repository: obs.Ref,
		Branch:     obs.Branch,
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
	hasCost    bool
	costStr    string
	costSource v1alpha1.CostSource
	tooltip    string
}

func resolveEvalCosts(obs *RepoObservations) map[string]evalCostSummary {
	costs := make(map[string]evalCostSummary)
	for _, evalID := range obs.AllEvalIDs {
		var samples []float64
		var costSource v1alpha1.CostSource
		for _, observation := range obs.ByEval[evalID] {
			if costUSD, ok := validCostUSD(observation.CostUSD); ok {
				samples = append(samples, costUSD)
				costSource = mergeCostSource(costSource, observation.CostSource)
			}
		}
		if len(samples) == 0 {
			for _, errorObservation := range obs.ErrorsByEval[evalID] {
				if costUSD, ok := validCostUSD(errorObservation.CostUSD); ok {
					samples = append(samples, costUSD)
					costSource = mergeCostSource(costSource, errorObservation.CostSource)
				}
			}
		}
		if len(samples) == 0 {
			continue
		}
		sourceTooltip := FormatCostTooltip(costSource)
		var tooltip string
		if len(samples) > 1 {
			tooltip = fmt.Sprintf("Median cost across %d executions", len(samples))
			if sourceTooltip != "" {
				tooltip += " (" + sourceTooltip + ")"
			}
		} else {
			tooltip = sourceTooltip
		}
		costs[evalID] = evalCostSummary{
			hasCost:    true,
			costStr:    FormatCostUSD(stats.Median(samples)),
			costSource: costSource,
			tooltip:    tooltip,
		}
	}
	return costs
}

type overviewSpendSummary struct {
	hasCost    bool
	costStr    string
	runsCount  int
	costSource v1alpha1.CostSource
	tooltip    string
}

func resolveOverviewSpend(obs *RepoObservations) overviewSpendSummary {
	var totalCostUSD float64
	var costSource v1alpha1.CostSource
	costRunsCount := 0
	for _, seriesRunEntry := range obs.MatchedSeries {
		if runCost, runSource, ok := resolveRunCost(seriesRunEntry.run); ok {
			totalCostUSD += runCost
			costRunsCount++
			costSource = mergeCostSource(costSource, runSource)
		}
	}
	if costRunsCount == 0 {
		return overviewSpendSummary{}
	}

	totalRunsCount := len(obs.MatchedSeries)
	var tooltip string
	switch {
	case costRunsCount < totalRunsCount:
		tooltip = fmt.Sprintf("Recorded spend across %d of %d baseline runs on %s", costRunsCount, totalRunsCount, obs.Branch)
	case costRunsCount == 1:
		tooltip = fmt.Sprintf("Recorded spend across 1 baseline run on %s", obs.Branch)
	default:
		tooltip = fmt.Sprintf("Recorded spend across %d baseline runs on %s", costRunsCount, obs.Branch)
	}
	if sourceTooltip := FormatCostTooltip(costSource); sourceTooltip != "" {
		tooltip += " (" + sourceTooltip + ")"
	}

	return overviewSpendSummary{
		hasCost:    true,
		costStr:    FormatCostUSD(totalCostUSD),
		runsCount:  costRunsCount,
		costSource: costSource,
		tooltip:    tooltip,
	}
}

func buildRepoOverviewView(obs *RepoObservations, namespace string, params repoOverviewQueryParams) RepoOverviewView {
	basePath := repoLink(obs.Ref, "", "")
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
			Cohort:              obs.Cohort,
			InProgressRunsCount: inProgressRunsCount,
			InProgressRunsLink:  inProgressRunsLink,
			IsEmpty:             true,
		}
	}

	sparklineCommits := obs.Commits
	if len(sparklineCommits) > 20 {
		sparklineCommits = sparklineCommits[len(sparklineCommits)-20:]
	}

	scores := suiteScores(obs)
	summary := buildRepoOverviewRows(obs, scores, sparklineCommits, basePath, params)
	counts := summary.counts
	overviewSpend := resolveOverviewSpend(obs)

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
		Cohort:         params.Cohort,
		Sort:           params.Sort,
	}
	clearSearchParams := params
	clearSearchParams.SearchQuery = ""
	overallTimeStr, overallTimeUTC := formatRepoOverviewTimestamp(scores)

	return RepoOverviewView{
		ActiveTab:            NavTabOverview,
		Repo:                 obs.Ref,
		Namespace:            namespace,
		LinkNamespace:        obs.LinkNS,
		Branch:               obs.Branch,
		ExplicitBranch:       params.ExplicitBranch,
		Branches:             branches,
		Cohort:               obs.Cohort,
		IsEmpty:              counts.tracked == 0,
		HasOverallScore:      hasOverallScore,
		OverallScorePercent:  overallScorePercent,
		OverallCIPercent:     overallCIPercent,
		OverallScoreClass:    overallScoreClass,
		OverallSamples:       overallEstimate.N,
		OverallSparkline:     BuildSparklineSVGWithOptions(obs.OverallSparklineItems(sparklineCommits), 160, 36),
		CommitsCount:         len(sparklineCommits),
		TrackedEvalsCount:    counts.tracked,
		OverallCommitSHA:     scores.CommitSHA,
		OverallCommitShort:   scores.CommitShort,
		OverallTimeStr:       overallTimeStr,
		OverallTimeUTC:       overallTimeUTC,
		HasOverallCost:       overviewSpend.hasCost,
		OverallCostStr:       overviewSpend.costStr,
		OverallCostRunsCount: overviewSpend.runsCount,
		OverallCostSource:    overviewSpend.costSource,
		OverallCostTooltip:   overviewSpend.tooltip,
		InProgressRunsCount:  inProgressRunsCount,
		InProgressRunsLink:   inProgressRunsLink,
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
		ActiveEvalSet:        params.EvalSet,
		SuiteFilters:         suiteFilters,
		ActiveSuite:          params.Suite,
		StatusFilters:        buildRepoOverviewStatusFilters(basePath, params, counts, true, false),
		ActiveStatus:         params.Status,
		SearchQuery:          params.SearchQuery,
		SearchAction:         basePath,
		ClearSearchLink:      clearSearchParams.url(basePath),
		SortOptions:          buildRepoOverviewSortOptions(basePath, params),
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
		evalLink := evalDetailLink(obs.Ref, evalID, obs.Branch, preserveBranchOnSuiteLink, obs.LinkNS)
		suiteLink := ""
		if scoredSuites[suiteName] {
			suiteSuffix := "/evals/" + url.PathEscape(suiteName)
			if preserveBranchOnSuiteLink {
				suiteSuffix += "?branch=" + url.QueryEscape(obs.Branch)
			}
			suiteLink = repoLink(obs.Ref, suiteSuffix, obs.LinkNS)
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
				for i := len(obs.ByEval[evalID]) - 1; i >= 0; i-- {
					if obs.ByEval[evalID][i].EvalSet != "" {
						evalSet = obs.ByEval[evalID][i].EvalSet
						break
					}
				}
			}
			evalSetFilterLink := ""
			if evalSet != "" {
				chipParams := params
				chipParams.EvalSet = evalSet
				evalSetFilterLink = chipParams.url(basePath)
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
				ErrorMessage:      latestError.Message,
				ScorePercent:      "—",
				ScoreClass:        "bad",
				DeltaStr:          "—",
				Sparkline:         evalSparkline,
				DurationStr:       durationStr,
				HasDuration:       hasDuration,
				HasCost:           evalCost.hasCost,
				CostStr:           costStr,
				CostSource:        evalCost.costSource,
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
				CostSource:        evalCost.costSource,
				CostTooltip:       evalCost.tooltip,
			}
			rowObservations = evalScore.NewestObservations
			summary.scoredNewestObservations = append(summary.scoredNewestObservations, evalScore.NewestObservations...)
		} else {
			continue
		}

		summary.rows = append(summary.rows, row)

		if row.EvalSet != "" {
			accumulator := summary.evalSetGroups[row.EvalSet]
			if accumulator == nil {
				accumulator = &evalGroupAccumulator{}
				summary.evalSetGroups[row.EvalSet] = accumulator
			}
			accumulator.count++
			accumulator.observations = append(accumulator.observations, rowObservations...)
		}

		suiteAccumulator := summary.suiteGroups[row.Suite]
		if suiteAccumulator == nil {
			suiteAccumulator = &evalGroupAccumulator{}
			summary.suiteGroups[row.Suite] = suiteAccumulator
		}
		suiteAccumulator.count++
		suiteAccumulator.observations = append(suiteAccumulator.observations, rowObservations...)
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

func buildRepoOverviewSortOptions(basePath string, params repoOverviewQueryParams) []RepoOverviewSortOption {
	linkFor := func(order EvalSortOrder) string {
		sortParams := params
		sortParams.Sort = order
		return sortParams.url(basePath)
	}
	return []RepoOverviewSortOption{
		{Order: EvalSortScoreAsc, Label: "Lowest score", Link: linkFor(EvalSortScoreAsc), Active: params.Sort == EvalSortScoreAsc},
		{Order: EvalSortScoreDesc, Label: "Highest score", Link: linkFor(EvalSortScoreDesc), Active: params.Sort == EvalSortScoreDesc},
		{Order: EvalSortDelta, Label: "Δ vs prev", Link: linkFor(EvalSortDelta), Active: params.Sort == EvalSortDelta},
		{Order: EvalSortName, Label: "Name", Link: linkFor(EvalSortName), Active: params.Sort == EvalSortName},
	}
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
