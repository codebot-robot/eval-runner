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
	"io"
	"math"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	"github.com/gke-labs/eval-runner/pkg/stats"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RepoEvalModelFilter represents a model filter pill on the eval detail page.
type RepoEvalModelFilter struct {
	Name   string
	Label  string
	Color  string
	Link   string
	Active bool
	IsAll  bool
}

// RepoEvalModelScore holds one model's latest estimated score for an eval when multiple models exist.
type RepoEvalModelScore struct {
	Model         string  `json:"model"`
	Color         string  `json:"-"`
	FilterLink    string  `json:"-"`
	HasScore      bool    `json:"hasScore,omitempty"`
	ScoreStr      string  `json:"score,omitempty"`
	ScorePercent  float64 `json:"-"`
	CIStr         string  `json:"ci,omitempty"`
	ScoreClass    string  `json:"-"`
	Samples       int     `json:"samples,omitempty"`
	Executions    int     `json:"executions"`
	CommitShort   string  `json:"commitShort,omitempty"`
	HasCost       bool    `json:"-"`
	MedianCostStr string  `json:"medianCost,omitempty"`
	CostTooltip   string  `json:"-"`
}

// RepoEvalDetailView is the view model for GET /{host}/{owner}/{repo}/eval/{evalID...} and its .json/.md endpoints.
type RepoEvalDetailView struct {
	ActiveTab         NavTab                `json:"-"`
	Repo              RepoRef               `json:"repo"`
	Namespace         string                `json:"namespace,omitempty"`
	LinkNamespace     string                `json:"-"`
	JSONLink          string                `json:"-"`
	MarkdownLink      string                `json:"-"`
	Branch            string                `json:"branch,omitempty"`
	Model             string                `json:"model,omitempty"`
	HasMultipleModels bool                  `json:"hasMultipleModels,omitempty"`
	ModelFilters      []RepoEvalModelFilter `json:"-"`
	ModelScores       []RepoEvalModelScore  `json:"modelScores,omitempty"`
	IsFilteredEmpty   bool                  `json:"isFilteredEmpty,omitempty"`
	EvalID            string                `json:"evalID"`
	EvalSet           string                `json:"evalSet,omitempty"`

	OverviewLink string `json:"-"`
	EvalsLink    string `json:"-"`

	HasScore     bool    `json:"hasScore,omitempty"`
	ScoreStr     string  `json:"score,omitempty"`
	ScorePercent float64 `json:"-"`
	CIStr        string  `json:"ci,omitempty"`
	ScoreClass   string  `json:"-"` // "good", "warn", "bad", "neutral"

	TotalExecutions            int                        `json:"totalExecutions"`
	TotalSamples               int                        `json:"totalSamples"`
	MedianDurationStr          string                     `json:"medianDuration,omitempty"`
	HasCost                    bool                       `json:"-"`
	MedianCostStr              string                     `json:"medianCost,omitempty"`
	TotalCostStr               string                     `json:"totalCost,omitempty"`
	CostExecutionsCount        int                        `json:"costExecutionsCount,omitempty"`
	CostTooltip                string                     `json:"-"`
	HasInfrastructureErrorRate bool                       `json:"-"`
	InfrastructureErrorRateStr string                     `json:"infrastructureErrorRate,omitempty"`
	LatestCommitSHA            string                     `json:"latestCommit,omitempty"`
	LatestCommitShort          string                     `json:"-"`
	LatestTimeStr              string                     `json:"-"`
	LatestTimeUTC              string                     `json:"latestTimeUTC,omitempty"`
	LatestRunLink              string                     `json:"-"`
	HasTrendChart              bool                       `json:"-"`
	HasModelBreakdown          bool                       `json:"-"`
	ModelLegend                []RepoSuiteModelLegendItem `json:"-"`
	SVG                        RepoSuiteChartSVG          `json:"-"`
	FirstCommitShort           string                     `json:"firstCommitShort,omitempty"`
	LastCommitShort            string                     `json:"lastCommitShort,omitempty"`
	Executions                 []RepoEvalExecutionRow     `json:"executions,omitempty"`
	PullRequestExecutions      []RepoEvalExecutionRow     `json:"pullRequestExecutions,omitempty"`
	HasPullRequestCost         bool                       `json:"-"`
	ArtifactStorageSet         bool                       `json:"-"`
}

// RepoEvalExecutionRow represents one recent execution of an eval in a baseline or pull request Run.
type RepoEvalExecutionRow struct {
	PullRequestNumber int    `json:"pullRequestNumber,omitempty"`
	PullRequestLink   string `json:"pullRequestLink,omitempty"`

	StatusLabel  string `json:"status"` // "Pass", "Partial", "Fail", "Error"
	StatusClass  string `json:"-"`      // "good", "warn", "bad"
	ScoreSummary string `json:"scoreSummary,omitempty"`
	ErrorSummary string `json:"errorSummary,omitempty"`
	ErrorFull    string `json:"-"`
	ErrorSamples int    `json:"errorSamples,omitempty"`

	CommitSHA   string `json:"commit,omitempty"`
	CommitShort string `json:"-"`
	TimeStr     string `json:"-"`
	TimeUTC     string `json:"timeUTC,omitempty"`

	DurationStr string `json:"duration,omitempty"`
	TokensStr   string `json:"tokens,omitempty"`
	HasCost     bool   `json:"-"`
	CostStr     string `json:"cost,omitempty"`
	CostTooltip string `json:"-"`
	Model       string `json:"model,omitempty"`

	ActionLabel string `json:"-"` // "View transcript →" or "View logs →"
	ActionLink  string `json:"samplesLink,omitempty"`

	RunName string `json:"runName,omitempty"`
	RunLink string `json:"runLink,omitempty"`
}

type evalExecutionRecord struct {
	run             *v1alpha1.Run
	evalStatus      v1alpha1.EvalStatus
	commitSHA       string
	commitTime      time.Time
	executionTime   time.Time
	durationSeconds float64
	hasDuration     bool
}

type evalExecutionCollection struct {
	records                    []evalExecutionRecord
	scoredObservations         []EvalObservation
	scoredObservationsByCommit map[string][]EvalObservation
	scoredCommits              []CommitEntry
	totalSamples               int
	scoredDurations            []float64
	allDurations               []float64
	scoredCosts                []float64
	allCosts                   []float64
	totalCostUSD               float64
	costCount                  int
	costSource                 v1alpha1.CostSource
	infrastructureErrors       int
	totalAttempts              int
}

type evalSummaryMetrics struct {
	evalSet                    string
	hasScore                   bool
	scoreStr                   string
	scorePercent               float64
	ciStr                      string
	scoreClass                 string
	medianDurationStr          string
	hasCost                    bool
	medianCostStr              string
	totalCostStr               string
	costExecutionsCount        int
	costTooltip                string
	hasInfrastructureErrorRate bool
	infrastructureErrorRateStr string
}

type evalTrendChartData struct {
	hasTrendChart     bool
	hasModelBreakdown bool
	modelLegend       []RepoSuiteModelLegendItem
	chartSVG          RepoSuiteChartSVG
	firstCommitShort  string
	lastCommitShort   string
}

func escapeEvalPath(evalID string) string {
	segments := strings.Split(evalID, "/")
	for index, segment := range segments {
		segments[index] = url.PathEscape(segment)
	}
	return strings.Join(segments, "/")
}

func evalDetailLink(repo RepoRef, evalID, branch string, includeBranch bool, linkNamespace string) string {
	return evalDetailLinkForModel(repo, evalID, branch, includeBranch, "", linkNamespace)
}

func evalDetailLinkForModel(repo RepoRef, evalID, branch string, includeBranch bool, model string, linkNamespace string) string {
	return evalDetailURL(repo, evalID, "", branch, includeBranch, model, linkNamespace)
}

func evalDetailURL(repo RepoRef, evalID, suffix, branch string, includeBranch bool, model string, linkNamespace string) string {
	path := "/eval/" + escapeEvalPath(evalID) + suffix
	query := url.Values{}
	if includeBranch && branch != "" {
		query.Set("branch", branch)
	}
	if trimmedModel := strings.TrimSpace(model); trimmedModel != "" {
		query.Set("model", trimmedModel)
	}
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return repoLink(repo, path, linkNamespace)
}

func resolveEvalBreadcrumbBranch(run *v1alpha1.Run, requestedBranch string) (string, bool) {
	trimmedRequest := strings.TrimSpace(requestedBranch)
	if trimmedRequest != "" {
		return trimmedRequest, true
	}
	if run != nil && run.Labels[consumer.LabelPR] == "" {
		if runBranch := strings.TrimSpace(run.Labels[consumer.LabelBranch]); runBranch != "" && runBranch != defaultRepoBranch {
			return runBranch, true
		}
	}
	return "", false
}

func evalSamplesBreadcrumbLinks(repo RepoRef, run *v1alpha1.Run, evalID, requestedBranch, linkNamespace string) (overviewLink, evalDetailPageLink, runDetailLink, samplesListLink string) {
	if repo.Host == "" {
		return "", "", "", ""
	}
	branch, includeBranch := resolveEvalBreadcrumbBranch(run, requestedBranch)
	overviewSuffix := ""
	if includeBranch {
		overviewSuffix = "?branch=" + url.QueryEscape(branch)
	}
	overviewLink = repoLink(repo, overviewSuffix, linkNamespace)
	evalDetailPageLink = evalDetailLink(repo, evalID, branch, includeBranch, linkNamespace)
	if run != nil {
		runDetailLink = runLink(repo, run.Name, linkNamespace, run.Namespace)
		samplesSuffix := fmt.Sprintf("/runs/%s/evals/%s/samples", run.Name, url.PathEscape(evalID))
		if includeBranch {
			samplesSuffix += "?branch=" + url.QueryEscape(branch)
		}
		samplesListLink = repoLink(repo, samplesSuffix, linkNamespace)
	}
	return overviewLink, evalDetailPageLink, runDetailLink, samplesListLink
}

func evalExecutionDurationSeconds(evalStatus v1alpha1.EvalStatus) (float64, bool) {
	if seconds, ok := evalDurationSeconds(evalStatus); ok {
		return seconds, true
	}
	if evalStatus.Latency != nil && evalStatus.Latency.P50 > 0 {
		return evalStatus.Latency.P50, true
	}
	return 0, false
}

func evalExecutionTimestamp(evalStatus v1alpha1.EvalStatus, commitTime time.Time, run *v1alpha1.Run) time.Time {
	if evalStatus.FinishedAt != nil && !evalStatus.FinishedAt.IsZero() {
		return evalStatus.FinishedAt.Time
	}
	if evalStatus.StartedAt != nil && !evalStatus.StartedAt.IsZero() {
		return evalStatus.StartedAt.Time
	}
	if !commitTime.IsZero() {
		return commitTime
	}
	if run != nil {
		return run.CreationTimestamp.Time
	}
	return time.Time{}
}

func isAllSamplesErrored(evalStatus v1alpha1.EvalStatus) bool {
	return evalStatus.Samples > 0 &&
		evalStatus.ErrorSamples >= evalStatus.Samples &&
		evalStatus.Successes == 0 &&
		evalStatus.MeanScore == nil
}

func extractEvalExecutionScore(evalStatus v1alpha1.EvalStatus) (score float64, counts stats.EvalCounts, hasCounts bool, hasScore bool) {
	if isAllSamplesErrored(evalStatus) {
		return 0, stats.EvalCounts{}, false, false
	}
	counts, hasCounts = pooling.ExtractEvalCounts(evalStatus)
	if evalStatus.MeanScore != nil {
		return clamp(*evalStatus.MeanScore, 0.0, 1.0), counts, hasCounts, true
	}
	if hasCounts && counts.Samples > 0 {
		return clamp(float64(counts.Successes)/float64(counts.Samples), 0.0, 1.0), counts, true, true
	}
	return 0, stats.EvalCounts{}, false, false
}

func classifyEvalExecution(evalStatus v1alpha1.EvalStatus) (statusLabel, statusClass, scoreSummary, errorSummary, errorFull string) {
	score, counts, hasCounts, hasScore := extractEvalExecutionScore(evalStatus)

	rawError := strings.TrimSpace(evalStatus.Message)
	if rawError == "" {
		rawError = strings.TrimSpace(evalStatus.ErrorSummary)
	}
	if rawError != "" {
		errorFull = TruncateFieldBytes(rawError, maxSampleTooltipBytes)
		errorSummary = TruncateRunes(rawError, 96)
	}

	if evalStatus.Phase == v1alpha1.EvalPhaseFailed {
		statusLabel = "Error"
		statusClass = "bad"
		if hasScore {
			scoreSummary = formatExecutionScoreSummary(evalStatus, score, counts, hasCounts)
		}
		if errorSummary == "" && scoreSummary == "" {
			errorSummary = "Execution failed"
		}
		return statusLabel, statusClass, scoreSummary, errorSummary, errorFull
	}

	if isAllSamplesErrored(evalStatus) {
		statusLabel = "Error"
		statusClass = "bad"
		if errorSummary == "" {
			errorSummary = fmt.Sprintf("%d/%d samples errored", evalStatus.ErrorSamples, evalStatus.Samples)
		}
		return statusLabel, statusClass, "", errorSummary, errorFull
	}

	if !hasScore {
		return "Error", "bad", "", errorSummary, errorFull
	}

	scoreSummary = formatExecutionScoreSummary(evalStatus, score, counts, hasCounts)
	switch {
	case score >= 1.0-1e-9:
		return "Pass", "good", scoreSummary, errorSummary, errorFull
	case score > 1e-9:
		return "Partial", "warn", scoreSummary, errorSummary, errorFull
	default:
		return "Fail", "bad", scoreSummary, errorSummary, errorFull
	}
}

func formatExecutionScoreSummary(evalStatus v1alpha1.EvalStatus, score float64, counts stats.EvalCounts, hasCounts bool) string {
	if evalStatus.MeanScore != nil {
		if !hasCounts || counts.Samples <= 0 {
			return fmt.Sprintf("%.2f", score)
		}
		binaryRate := float64(counts.Successes) / float64(counts.Samples)
		if math.Abs(score-binaryRate) > 1e-6 {
			return fmt.Sprintf("%.2f", score)
		}
	}
	if hasCounts && counts.Samples > 0 {
		return fmt.Sprintf("%d/%d (%.0f%%)", counts.Successes, counts.Samples, score*100.0)
	}
	return fmt.Sprintf("%.2f", score)
}

func collectEvalExecutions(seriesRuns []seriesRun, evalID string) evalExecutionCollection {
	collection := evalExecutionCollection{
		scoredObservationsByCommit: make(map[string][]EvalObservation),
	}
	seenScoredCommits := make(map[string]struct{})

	for _, seriesRunEntry := range seriesRuns {
		run := seriesRunEntry.run
		commitSHA := runCommitSHA(run)
		for index := range run.Status.Evals {
			evalStatus := run.Status.Evals[index]
			if evalStatus.ID != evalID {
				continue
			}
			if evalStatus.Phase != v1alpha1.EvalPhaseCompleted && evalStatus.Phase != v1alpha1.EvalPhaseFailed {
				continue
			}
			if isUnstartedDeadlineCutoff(evalStatus) {
				continue
			}

			durationSeconds, hasDuration := evalExecutionDurationSeconds(evalStatus)
			executionTime := evalExecutionTimestamp(evalStatus, seriesRunEntry.commitTime, run)

			collection.records = append(collection.records, evalExecutionRecord{
				run:             run,
				evalStatus:      evalStatus,
				commitSHA:       commitSHA,
				commitTime:      seriesRunEntry.commitTime,
				executionTime:   executionTime,
				durationSeconds: durationSeconds,
				hasDuration:     hasDuration,
			})

			if evalStatus.Samples > 0 {
				collection.totalSamples += evalStatus.Samples
			}

			score, counts, hasCounts, hasScore := extractEvalExecutionScore(evalStatus)
			scoredSamples := 0
			if hasCounts {
				scoredSamples = max(counts.Successes, counts.Samples-max(evalStatus.ErrorSamples, 0))
			}

			if hasDuration {
				collection.allDurations = append(collection.allDurations, durationSeconds)
				if scoredSamples > 0 || hasScore {
					collection.scoredDurations = append(collection.scoredDurations, durationSeconds)
				}
			}

			if costUSD, ok := validCostUSD(evalStatus.CostUSD); ok {
				collection.allCosts = append(collection.allCosts, costUSD)
				if scoredSamples > 0 || hasScore {
					collection.scoredCosts = append(collection.scoredCosts, costUSD)
				}
				collection.totalCostUSD += costUSD
				collection.costCount++
				collection.costSource = mergeCostSource(collection.costSource, evalStatus.CostSource)
			}

			priorFailures := max(evalStatus.FailureAttempts, 0)
			collection.totalAttempts += 1 + priorFailures
			collection.infrastructureErrors += priorFailures
			if (evalStatus.Phase == v1alpha1.EvalPhaseFailed && scoredSamples == 0) || evalStatus.ErrorSamples > 0 {
				collection.infrastructureErrors++
			}

			if !hasScore {
				continue
			}

			sampleCount := counts.Samples
			if sampleCount <= 0 && evalStatus.Samples > 0 {
				sampleCount = evalStatus.Samples
			}
			var meanScoreCopy *float64
			if evalStatus.MeanScore != nil {
				clamped := clamp(*evalStatus.MeanScore, 0.0, 1.0)
				meanScoreCopy = &clamped
			}
			var estimate stats.Estimate
			if meanScoreCopy != nil {
				estimate = stats.ProportionRate(*meanScoreCopy, sampleCount, stats.DefaultConfidence)
			} else {
				estimate = stats.PooledWilsonFromTotals(counts.Successes, sampleCount, stats.DefaultConfidence)
			}

			observation := EvalObservation{
				RunName:     run.Name,
				Run:         run,
				EvalID:      evalStatus.ID,
				CommitSHA:   commitSHA,
				CommitTime:  seriesRunEntry.commitTime,
				Model:       run.Spec.Model,
				Harness:     run.Labels["evalrunner.gke-labs.dev/harness"],
				Samples:     sampleCount,
				Successes:   counts.Successes,
				SuccessRate: evalStatus.SuccessRate,
				MeanScore:   meanScoreCopy,
				ScoreStr:    fmt.Sprintf("%.2f", score),
				CIStr:       fmt.Sprintf("[%.2f, %.2f]", estimate.CI.Lower, estimate.CI.Upper),
				Est:         estimate,
			}
			collection.scoredObservations = append(collection.scoredObservations, observation)
			if commitSHA != "" {
				collection.scoredObservationsByCommit[commitSHA] = append(collection.scoredObservationsByCommit[commitSHA], observation)
				if _, exists := seenScoredCommits[commitSHA]; !exists {
					seenScoredCommits[commitSHA] = struct{}{}
					collection.scoredCommits = append(collection.scoredCommits, CommitEntry{
						SHA:        commitSHA,
						CommitTime: seriesRunEntry.commitTime,
					})
				}
			}
		}
	}

	// Sort executions newest-first by commit time, then execution timestamp, then run creation/name.
	sort.Slice(collection.records, func(i, j int) bool {
		if !collection.records[i].commitTime.Equal(collection.records[j].commitTime) {
			return collection.records[i].commitTime.After(collection.records[j].commitTime)
		}
		if !collection.records[i].executionTime.Equal(collection.records[j].executionTime) {
			return collection.records[i].executionTime.After(collection.records[j].executionTime)
		}
		if !collection.records[i].run.CreationTimestamp.Time.Equal(collection.records[j].run.CreationTimestamp.Time) {
			return collection.records[i].run.CreationTimestamp.Time.After(collection.records[j].run.CreationTimestamp.Time)
		}
		return collection.records[i].run.Name > collection.records[j].run.Name
	})

	return collection
}

func computeEvalSummary(collection evalExecutionCollection) evalSummaryMetrics {
	summary := evalSummaryMetrics{
		scoreClass: "neutral",
	}

	for _, record := range collection.records {
		if record.evalStatus.EvalSet != "" {
			summary.evalSet = record.evalStatus.EvalSet
			break
		}
	}

	var newestScored []EvalObservation
	if len(collection.scoredCommits) > 0 {
		newestScored = collection.scoredObservationsByCommit[collection.scoredCommits[len(collection.scoredCommits)-1].SHA]
	} else if len(collection.scoredObservations) > 0 {
		newestScored = collection.scoredObservations
	}
	if len(newestScored) > 0 {
		estimate := pooledObservationEstimate(newestScored, stats.DefaultConfidence)
		summary.hasScore = true
		summary.scoreStr = fmt.Sprintf("%.2f", estimate.Point)
		summary.scorePercent = clamp(estimate.Point*100.0, 0.0, 100.0)
		summary.ciStr = fmt.Sprintf("[%.2f, %.2f]", estimate.CI.Lower, estimate.CI.Upper)
		summary.scoreClass = scoreHealthClass(estimate.Point)
	}

	durationsForMedian := collection.scoredDurations
	if len(durationsForMedian) == 0 {
		durationsForMedian = collection.allDurations
	}
	if len(durationsForMedian) > 0 {
		summary.medianDurationStr = formatDurationSeconds(stats.Median(durationsForMedian))
	}

	costsForMedian := collection.scoredCosts
	if len(costsForMedian) == 0 {
		costsForMedian = collection.allCosts
	}
	if len(costsForMedian) > 0 {
		summary.hasCost = true
		summary.medianCostStr = FormatCostUSD(stats.Median(costsForMedian))
		summary.totalCostStr = FormatCostUSD(collection.totalCostUSD)
		summary.costExecutionsCount = collection.costCount
		summary.costTooltip = FormatCostTooltip(collection.costSource)
	}

	if collection.infrastructureErrors > 0 && collection.totalAttempts > 0 {
		errorRate := float64(collection.infrastructureErrors) / float64(collection.totalAttempts)
		summary.hasInfrastructureErrorRate = true
		if errorRate*100.0 < 1.0 {
			summary.infrastructureErrorRateStr = fmt.Sprintf("%.1f%%", errorRate*100.0)
		} else {
			summary.infrastructureErrorRateStr = fmt.Sprintf("%.0f%%", errorRate*100.0)
		}
	}

	return summary
}

func buildEvalTrendChart(collection evalExecutionCollection, branchCommits []CommitEntry, modelColors map[string]string) evalTrendChartData {
	if len(collection.scoredCommits) == 0 {
		return evalTrendChartData{}
	}

	chartCommits := branchCommits
	if len(chartCommits) == 0 {
		chartCommits = collection.scoredCommits
	}
	if len(chartCommits) < 2 {
		return evalTrendChartData{}
	}

	lines := LinesPerDimensionWithColors(collection.scoredObservations, DimensionModel, chartCommits, modelColors)
	chartSVG := BuildRepoSuiteChartSVG(lines, collection.scoredObservations, chartCommits)
	chart := evalTrendChartData{
		hasTrendChart:    chartSVG.HasPoints,
		chartSVG:         chartSVG,
		firstCommitShort: ShortCommit(chartCommits[0].SHA),
		lastCommitShort:  ShortCommit(chartCommits[len(chartCommits)-1].SHA),
	}
	if len(lines) > 1 {
		chart.hasModelBreakdown = true
		for _, line := range lines {
			chart.modelLegend = append(chart.modelLegend, RepoSuiteModelLegendItem{
				Name:     line.Name,
				Color:    line.Color,
				ScoreStr: line.ScoreStr,
				CIStr:    line.CIStr,
			})
		}
	}
	return chart
}

func formatEvalExecutionTimestamp(commitTime, executionTime time.Time) (string, string) {
	if !commitTime.IsZero() {
		commitUTC := commitTime.UTC().Format(time.RFC3339)
		tooltip := commitUTC
		if !executionTime.IsZero() {
			executionUTC := executionTime.UTC().Format(time.RFC3339)
			if executionUTC != commitUTC {
				tooltip = fmt.Sprintf("Committed %s · ran %s", commitUTC, executionUTC)
			}
		}
		return FormatAge(metav1.NewTime(commitTime)), tooltip
	}
	if !executionTime.IsZero() {
		return FormatAge(metav1.NewTime(executionTime)), executionTime.UTC().Format(time.RFC3339)
	}
	return "—", ""
}

const maxRecentPullRequestExecutions = 20

func parsePullRequestNumber(run *v1alpha1.Run) (int, bool) {
	if !isPRRun(run) {
		return 0, false
	}
	number, err := strconv.Atoi(strings.TrimSpace(run.Labels[consumer.LabelPR]))
	if err != nil || number <= 0 {
		return 0, false
	}
	return number, true
}

func collectPullRequestRuns(runs []v1alpha1.Run, repo RepoRef) []seriesRun {
	var matched []seriesRun
	for i := range runs {
		run := &runs[i]
		if run.Status.Phase != v1alpha1.RunPhaseCompleted && run.Status.Phase != v1alpha1.RunPhaseFailed {
			continue
		}
		if _, ok := parsePullRequestNumber(run); !ok {
			continue
		}
		if !runBelongsToRepo(run, repo) {
			continue
		}
		commitTime, fallback := pooling.RunCommitTime(run)
		matched = append(matched, seriesRun{
			run:        run,
			commitTime: commitTime,
			isFallback: fallback,
		})
	}
	return matched
}

func filterEvalExecutionRecordsByModel(records []evalExecutionRecord, model string) []evalExecutionRecord {
	trimmedModel := strings.TrimSpace(model)
	filtered := make([]evalExecutionRecord, 0, len(records))
	for _, record := range records {
		if record.run != nil && strings.TrimSpace(record.run.Spec.Model) == trimmedModel {
			filtered = append(filtered, record)
		}
	}
	return filtered
}

func buildEvalExecutionRows(records []evalExecutionRecord, repo RepoRef, branch string, includeBranch bool, linkNamespace string, hasStorage bool) []RepoEvalExecutionRow {
	executionRows := make([]RepoEvalExecutionRow, 0, len(records))
	for _, record := range records {
		evalStatus := record.evalStatus
		run := record.run

		statusLabel, statusClass, scoreSummary, errorSummary, errorFull := classifyEvalExecution(evalStatus)

		timeStr, timeUTC := formatEvalExecutionTimestamp(record.commitTime, record.executionTime)

		durationStr := ""
		if record.hasDuration {
			durationStr = formatDurationSeconds(record.durationSeconds)
		}

		tokensStr := ""
		if evalStatus.Tokens != nil && evalStatus.Tokens.Total > 0 {
			tokensStr = FormatTokens(evalStatus.Tokens.Total)
		}

		hasCost := false
		costStr := ""
		costTooltip := ""
		if costUSD, ok := validCostUSD(evalStatus.CostUSD); ok {
			hasCost = true
			costStr = FormatCostUSD(costUSD)
			costTooltip = FormatCostTooltip(evalStatus.CostSource)
		}

		actionLabel := ""
		actionLink := ""
		artifactCount := countValidEvalArtifacts(evalStatus.Artifacts)
		if hasStorage {
			if evalStatus.LogPath != "" {
				actionLabel = "View transcript →"
				queryParams := url.Values{}
				if evalStatus.Samples <= 1 {
					queryParams.Set("view", "transcript")
				}
				if includeBranch {
					queryParams.Set("branch", branch)
				}
				suffix := fmt.Sprintf("/runs/%s/evals/%s/samples", run.Name, url.PathEscape(evalStatus.ID))
				if len(queryParams) > 0 {
					suffix += "?" + queryParams.Encode()
				}
				actionLink = repoLink(repo, suffix, linkNamespace)
			} else if artifactCount > 0 {
				actionLabel = "View logs →"
				suffix := fmt.Sprintf("/runs/%s/evals/%s/samples", run.Name, url.PathEscape(evalStatus.ID))
				if includeBranch {
					suffix += "?branch=" + url.QueryEscape(branch)
				}
				actionLink = repoLink(repo, suffix, linkNamespace) + "#logs-artifacts"
			}
		}

		pullRequestNumber, hasPullRequest := parsePullRequestNumber(run)
		pullRequestLink := ""
		if hasPullRequest {
			pullRequestLink = repoLink(repo, fmt.Sprintf("/pulls/%d", pullRequestNumber), linkNamespace)
		}

		executionRows = append(executionRows, RepoEvalExecutionRow{
			PullRequestNumber: pullRequestNumber,
			PullRequestLink:   pullRequestLink,
			StatusLabel:       statusLabel,
			StatusClass:       statusClass,
			ScoreSummary:      scoreSummary,
			ErrorSummary:      errorSummary,
			ErrorFull:         errorFull,
			ErrorSamples:      evalStatus.ErrorSamples,
			CommitSHA:         record.commitSHA,
			CommitShort:       ShortCommit(record.commitSHA),
			TimeStr:           timeStr,
			TimeUTC:           timeUTC,
			DurationStr:       durationStr,
			TokensStr:         tokensStr,
			HasCost:           hasCost,
			CostStr:           costStr,
			CostTooltip:       costTooltip,
			Model:             run.Spec.Model,
			ActionLabel:       actionLabel,
			ActionLink:        actionLink,
			RunName:           run.Name,
			RunLink:           runLink(repo, run.Name, linkNamespace, run.Namespace),
		})
	}
	return executionRows
}

func collectEvalAvailableModels(records []evalExecutionRecord) []string {
	var models []string
	seen := make(map[string]bool)
	for _, record := range records {
		if record.run == nil {
			continue
		}
		model := strings.TrimSpace(record.run.Spec.Model)
		if model == "" || seen[model] {
			continue
		}
		seen[model] = true
		models = append(models, model)
	}
	return models
}

func filterSeriesRunsByModel(seriesRuns []seriesRun, model string) []seriesRun {
	trimmedModel := strings.TrimSpace(model)
	filtered := make([]seriesRun, 0, len(seriesRuns))
	for _, entry := range seriesRuns {
		if entry.run != nil && strings.TrimSpace(entry.run.Spec.Model) == trimmedModel {
			filtered = append(filtered, entry)
		}
	}
	return filtered
}

func buildModelFilterPills(
	availableModels []string,
	modelColors map[string]string,
	selectedModel string,
	linkForModel func(model string) string,
) []RepoEvalModelFilter {
	hasMultipleModels := len(availableModels) > 1
	if !hasMultipleModels && selectedModel == "" {
		return nil
	}

	filters := make([]RepoEvalModelFilter, 0, len(availableModels)+2)
	filters = append(filters, RepoEvalModelFilter{
		Name:   "",
		Label:  "All models",
		Link:   linkForModel(""),
		Active: selectedModel == "",
		IsAll:  true,
	})

	foundSelected := false
	for _, model := range availableModels {
		if model == selectedModel {
			foundSelected = true
		}
		filters = append(filters, RepoEvalModelFilter{
			Name:   model,
			Label:  model,
			Color:  colorForModel(modelColors, model),
			Link:   linkForModel(model),
			Active: model == selectedModel,
		})
	}
	if selectedModel != "" && !foundSelected {
		filters = append(filters, RepoEvalModelFilter{
			Name:   selectedModel,
			Label:  selectedModel,
			Link:   linkForModel(selectedModel),
			Active: true,
		})
	}
	return filters
}

func buildRepoOverviewLinks(repo RepoRef, branch string, includeBranch bool, selectedModel, linkNamespace string) (overviewLink, evalsLink string) {
	overviewQuery := url.Values{}
	if includeBranch && branch != "" {
		overviewQuery.Set("branch", branch)
	}
	if selectedModel != "" {
		overviewQuery.Set("model", selectedModel)
	}
	overviewSuffix := ""
	evalsSuffix := "#evals"
	if encoded := overviewQuery.Encode(); encoded != "" {
		overviewSuffix = "?" + encoded
		evalsSuffix = "?" + encoded + "#evals"
	}
	return repoLink(repo, overviewSuffix, linkNamespace), repoLink(repo, evalsSuffix, linkNamespace)
}

func buildEvalModelScores(
	seriesRuns []seriesRun,
	evalID string,
	availableModels []string,
	modelColors map[string]string,
	repo RepoRef,
	branch string,
	includeBranch bool,
	linkNamespace string,
) []RepoEvalModelScore {
	scores := make([]RepoEvalModelScore, 0, len(availableModels))
	for _, model := range availableModels {
		modelSeries := filterSeriesRunsByModel(seriesRuns, model)
		modelCollection := collectEvalExecutions(modelSeries, evalID)
		modelSummary := computeEvalSummary(modelCollection)

		latestSamples := 0
		latestCommitShort := ""
		if len(modelCollection.scoredCommits) > 0 {
			latestCommit := modelCollection.scoredCommits[len(modelCollection.scoredCommits)-1].SHA
			latestCommitShort = ShortCommit(latestCommit)
			for _, observation := range modelCollection.scoredObservationsByCommit[latestCommit] {
				latestSamples += observation.Samples
			}
		} else if len(modelCollection.records) > 0 {
			latestCommitShort = ShortCommit(modelCollection.records[0].commitSHA)
		}

		scores = append(scores, RepoEvalModelScore{
			Model:         model,
			Color:         colorForModel(modelColors, model),
			FilterLink:    evalDetailLinkForModel(repo, evalID, branch, includeBranch, model, linkNamespace),
			HasScore:      modelSummary.hasScore,
			ScoreStr:      modelSummary.scoreStr,
			ScorePercent:  modelSummary.scorePercent,
			CIStr:         modelSummary.ciStr,
			ScoreClass:    modelSummary.scoreClass,
			Samples:       latestSamples,
			Executions:    len(modelCollection.records),
			CommitShort:   latestCommitShort,
			HasCost:       modelSummary.hasCost,
			MedianCostStr: modelSummary.medianCostStr,
			CostTooltip:   modelSummary.costTooltip,
		})
	}
	return scores
}

func buildRepoEvalDetailView(
	repo RepoRef,
	namespace string,
	linkNamespace string,
	branch string,
	includeBranch bool,
	selectedModel string,
	evalID string,
	seriesRuns []seriesRun,
	allCollection evalExecutionCollection,
	allPullRequestCollection evalExecutionCollection,
	hasStorage bool,
) RepoEvalDetailView {
	pullRequestRecords := allPullRequestCollection.records
	if selectedModel != "" {
		pullRequestRecords = filterEvalExecutionRecordsByModel(pullRequestRecords, selectedModel)
	}
	if len(pullRequestRecords) > maxRecentPullRequestExecutions {
		pullRequestRecords = pullRequestRecords[:maxRecentPullRequestExecutions]
	}
	var pullRequestRows []RepoEvalExecutionRow
	if len(pullRequestRecords) > 0 {
		pullRequestRows = buildEvalExecutionRows(pullRequestRecords, repo, branch, includeBranch, linkNamespace, hasStorage)
	}
	hasPullRequestCost := false
	for _, row := range pullRequestRows {
		if row.HasCost {
			hasPullRequestCost = true
			break
		}
	}

	modelSourceRecords := allCollection.records
	if len(modelSourceRecords) == 0 {
		modelSourceRecords = allPullRequestCollection.records
	}
	availableModels := collectEvalAvailableModels(modelSourceRecords)
	hasMultipleModels := len(availableModels) > 1
	modelColors := buildModelColorMap(availableModels)
	modelFilters := buildModelFilterPills(availableModels, modelColors, selectedModel, func(model string) string {
		return evalDetailLinkForModel(repo, evalID, branch, includeBranch, model, linkNamespace)
	})
	overviewLink, evalsLink := buildRepoOverviewLinks(repo, branch, includeBranch, selectedModel, linkNamespace)
	jsonLink, markdownLink := "", ""
	if repo.Host != "" {
		jsonLink = evalDetailURL(repo, evalID, ".json", branch, includeBranch, selectedModel, linkNamespace)
		markdownLink = evalDetailURL(repo, evalID, ".md", branch, includeBranch, selectedModel, linkNamespace)
	}

	collection := allCollection
	var modelScores []RepoEvalModelScore
	if selectedModel != "" {
		filteredSeriesRuns := filterSeriesRunsByModel(seriesRuns, selectedModel)
		collection = collectEvalExecutions(filteredSeriesRuns, evalID)
	} else if hasMultipleModels && len(allCollection.records) > 0 {
		modelScores = buildEvalModelScores(seriesRuns, evalID, availableModels, modelColors, repo, branch, includeBranch, linkNamespace)
	}

	if len(collection.records) == 0 {
		evalSet := computeEvalSummary(allCollection).evalSet
		if evalSet == "" {
			evalSet = computeEvalSummary(allPullRequestCollection).evalSet
		}
		isFilteredEmpty := selectedModel != "" && (len(allCollection.records) > 0 || len(pullRequestRows) == 0)
		return RepoEvalDetailView{
			ActiveTab:             NavTabEvals,
			Repo:                  repo,
			Namespace:             namespace,
			LinkNamespace:         linkNamespace,
			JSONLink:              jsonLink,
			MarkdownLink:          markdownLink,
			Branch:                branch,
			Model:                 selectedModel,
			HasMultipleModels:     hasMultipleModels,
			ModelFilters:          modelFilters,
			IsFilteredEmpty:       isFilteredEmpty,
			EvalID:                evalID,
			EvalSet:               evalSet,
			OverviewLink:          overviewLink,
			EvalsLink:             evalsLink,
			ScoreClass:            "neutral",
			PullRequestExecutions: pullRequestRows,
			HasPullRequestCost:    hasPullRequestCost,
			ArtifactStorageSet:    hasStorage,
		}
	}

	summary := computeEvalSummary(collection)
	if selectedModel == "" && hasMultipleModels {
		// Never pool observations across different models into a single headline score.
		summary.hasScore = false
		summary.scoreStr = ""
		summary.ciStr = ""
		summary.scorePercent = 0
		summary.scoreClass = "neutral"
	}

	branchCommits := collectSeriesCommits(seriesRuns)
	trendChart := buildEvalTrendChart(collection, branchCommits, modelColors)
	executionRows := buildEvalExecutionRows(collection.records, repo, branch, includeBranch, linkNamespace, hasStorage)

	latest := collection.records[0]
	latestTimeStr, latestTimeUTC := formatEvalExecutionTimestamp(latest.commitTime, latest.executionTime)

	return RepoEvalDetailView{
		ActiveTab:                  NavTabEvals,
		Repo:                       repo,
		Namespace:                  namespace,
		LinkNamespace:              linkNamespace,
		JSONLink:                   jsonLink,
		MarkdownLink:               markdownLink,
		Branch:                     branch,
		Model:                      selectedModel,
		HasMultipleModels:          hasMultipleModels,
		ModelFilters:               modelFilters,
		ModelScores:                modelScores,
		EvalID:                     evalID,
		EvalSet:                    summary.evalSet,
		OverviewLink:               overviewLink,
		EvalsLink:                  evalsLink,
		HasScore:                   summary.hasScore,
		ScoreStr:                   summary.scoreStr,
		ScorePercent:               summary.scorePercent,
		CIStr:                      summary.ciStr,
		ScoreClass:                 summary.scoreClass,
		TotalExecutions:            len(executionRows),
		TotalSamples:               collection.totalSamples,
		MedianDurationStr:          summary.medianDurationStr,
		HasCost:                    summary.hasCost,
		MedianCostStr:              summary.medianCostStr,
		TotalCostStr:               summary.totalCostStr,
		CostExecutionsCount:        summary.costExecutionsCount,
		CostTooltip:                summary.costTooltip,
		HasInfrastructureErrorRate: summary.hasInfrastructureErrorRate,
		InfrastructureErrorRateStr: summary.infrastructureErrorRateStr,
		LatestCommitSHA:            latest.commitSHA,
		LatestCommitShort:          ShortCommit(latest.commitSHA),
		LatestTimeStr:              latestTimeStr,
		LatestTimeUTC:              latestTimeUTC,
		LatestRunLink:              runLink(repo, latest.run.Name, linkNamespace, latest.run.Namespace),
		HasTrendChart:              trendChart.hasTrendChart,
		HasModelBreakdown:          trendChart.hasModelBreakdown,
		ModelLegend:                trendChart.modelLegend,
		SVG:                        trendChart.chartSVG,
		FirstCommitShort:           trendChart.firstCommitShort,
		LastCommitShort:            trendChart.lastCommitShort,
		Executions:                 executionRows,
		PullRequestExecutions:      pullRequestRows,
		HasPullRequestCost:         hasPullRequestCost,
		ArtifactStorageSet:         hasStorage,
	}
}

func (s *Server) handleRepoEvalDetail(w http.ResponseWriter, r *http.Request) {
	repo, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}

	evalID := strings.Trim(r.PathValue("evalID"), "/")
	if evalID == "" {
		httpError(w, http.StatusNotFound, "eval not found", "empty eval id", nil)
		return
	}

	namespace, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	reader := s.readerFor(namespace)
	if reader == nil {
		httpError(w, http.StatusInternalServerError, "kubernetes reader unavailable", fmt.Sprintf("no kubernetes reader for namespace %q", namespace), nil)
		return
	}

	var runList v1alpha1.RunList
	if err := reader.List(r.Context(), &runList, client.InNamespace(namespace)); apierrors.IsForbidden(err) {
		httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", namespace), err)
		return
	} else if err != nil {
		httpError(w, http.StatusInternalServerError, "failed to list runs", "failed to list runs for eval detail", err)
		return
	}

	requestedBranch := strings.TrimSpace(r.URL.Query().Get("branch"))
	selectedModel := normalizeOverviewModelParam(r.URL.Query().Get("model"))
	branch, _ := resolveRepoBranch(runList.Items, repo, requestedBranch)
	includeBranch := requestedBranch != "" || branch != defaultRepoBranch
	linkNamespace := s.linkNamespace(namespace)
	hasStorage := s.hasArtifactStorage()

	seriesRuns := collectSeries(runList.Items, repo, branch, "")
	allCollection := collectEvalExecutions(seriesRuns, evalID)
	pullRequestRuns := collectPullRequestRuns(runList.Items, repo)
	allPullRequestCollection := collectEvalExecutions(pullRequestRuns, evalID)
	format := ""
	if len(allCollection.records) == 0 && len(allPullRequestCollection.records) == 0 && !strings.HasSuffix(r.URL.Path, "/") {
		for _, suffix := range []string{".json", ".md"} {
			if trimmed, ok := strings.CutSuffix(evalID, suffix); ok && trimmed != "" {
				allCollection = collectEvalExecutions(seriesRuns, trimmed)
				allPullRequestCollection = collectEvalExecutions(pullRequestRuns, trimmed)
				if len(allCollection.records) > 0 || len(allPullRequestCollection.records) > 0 {
					evalID = trimmed
					format = suffix
				}
				break
			}
		}
	}
	if len(allCollection.records) == 0 && len(allPullRequestCollection.records) == 0 {
		httpError(w, http.StatusNotFound, "eval not found", "", nil)
		return
	}

	view := buildRepoEvalDetailView(
		repo,
		namespace,
		linkNamespace,
		branch,
		includeBranch,
		selectedModel,
		evalID,
		seriesRuns,
		allCollection,
		allPullRequestCollection,
		hasStorage,
	)

	switch format {
	case ".json":
		writeDetailJSON(w, r, view)
		return
	case ".md":
		markdown := RenderRepoEvalDetailMarkdown(view, evalDetailLinkForModel(repo, evalID, branch, includeBranch, selectedModel, linkNamespace))
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		if _, err := io.WriteString(w, markdown); err != nil {
			scoped.Log(r.Context()).Error(err, "failed to write eval detail markdown", "namespace", namespace, "repo", repo.String(), "eval", evalID)
		}
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplRepoEvalDetail.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}
