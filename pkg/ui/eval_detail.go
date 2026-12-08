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
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// RepoEvalDetailView is the view model for GET /{host}/{owner}/{repo}/eval/{evalID...}.
type RepoEvalDetailView struct {
	ActiveTab     NavTab
	Repo          RepoRef
	Namespace     string
	LinkNamespace string
	Branch        string
	EvalID        string
	EvalSet       string

	OverviewLink string
	EvalsLink    string

	HasScore     bool
	ScoreStr     string
	ScorePercent float64
	CIStr        string
	ScoreClass   string // "good", "warn", "bad", "neutral"

	TotalExecutions            int
	TotalSamples               int
	MedianDurationStr          string
	HasCost                    bool
	MedianCostStr              string
	TotalCostStr               string
	CostExecutionsCount        int
	CostSource                 v1alpha1.CostSource
	CostTooltip                string
	HasInfrastructureErrorRate bool
	InfrastructureErrorRateStr string
	LatestCommitSHA            string
	LatestCommitShort          string
	LatestTimeStr              string
	LatestTimeUTC              string
	LatestRunLink              string
	HasTrendChart              bool
	HasModelBreakdown          bool
	ModelLegend                []RepoSuiteModelLegendItem
	SVG                        RepoSuiteChartSVG
	FirstCommitShort           string
	LastCommitShort            string
	Executions                 []RepoEvalExecutionRow
	ArtifactStorageSet         bool
}

// RepoEvalExecutionRow represents one recent execution of an eval in a baseline Run.
type RepoEvalExecutionRow struct {
	StatusLabel  string // "Pass", "Partial", "Fail", "Error"
	StatusClass  string // "good", "warn", "bad"
	ScoreSummary string
	ErrorSummary string
	ErrorFull    string
	ErrorSamples int

	CommitSHA   string
	CommitShort string
	TimeStr     string
	TimeUTC     string

	DurationStr string
	TokensStr   string
	HasCost     bool
	CostStr     string
	CostSource  v1alpha1.CostSource
	CostTooltip string
	Model       string

	ActionLabel string // "View transcript →" or "View logs →"
	ActionLink  string

	RunName string
	RunLink string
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
	costSource                 v1alpha1.CostSource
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
	suffix := "/eval/" + escapeEvalPath(evalID)
	if includeBranch && branch != "" {
		suffix += "?branch=" + url.QueryEscape(branch)
	}
	return repoLink(repo, suffix, linkNamespace)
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
		scoreStr:   "—",
		ciStr:      "—",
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
		summary.costSource = collection.costSource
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

func buildEvalTrendChart(collection evalExecutionCollection) evalTrendChartData {
	if len(collection.scoredCommits) < 2 {
		return evalTrendChartData{}
	}

	lines := LinesPerDimension(collection.scoredObservations, DimensionModel, collection.scoredCommits)
	chartSVG := BuildRepoSuiteChartSVG(lines, collection.scoredObservations, collection.scoredCommits)
	chart := evalTrendChartData{
		hasTrendChart:    chartSVG.HasPoints,
		chartSVG:         chartSVG,
		firstCommitShort: ShortCommit(collection.scoredCommits[0].SHA),
		lastCommitShort:  ShortCommit(collection.scoredCommits[len(collection.scoredCommits)-1].SHA),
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

func buildEvalExecutionRows(records []evalExecutionRecord, repo RepoRef, branch string, includeBranch bool, linkNamespace string, hasStorage bool) []RepoEvalExecutionRow {
	executionRows := make([]RepoEvalExecutionRow, 0, len(records))
	for _, record := range records {
		evalStatus := record.evalStatus
		run := record.run

		statusLabel, statusClass, scoreSummary, errorSummary, errorFull := classifyEvalExecution(evalStatus)

		timeStr := "—"
		timeUTC := ""
		if !record.executionTime.IsZero() {
			timeStr = FormatAge(metav1.NewTime(record.executionTime))
			timeUTC = record.executionTime.UTC().Format(time.RFC3339)
		}

		durationStr := "—"
		if record.hasDuration {
			durationStr = formatDurationSeconds(record.durationSeconds)
		}

		tokensStr := ""
		if evalStatus.Tokens != nil && evalStatus.Tokens.Total > 0 {
			tokensStr = FormatTokens(evalStatus.Tokens.Total)
		}

		hasCost := false
		costStr := "—"
		var costSource v1alpha1.CostSource
		costTooltip := ""
		if costUSD, ok := validCostUSD(evalStatus.CostUSD); ok {
			hasCost = true
			costStr = FormatCostUSD(costUSD)
			costSource = evalStatus.CostSource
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

		executionRows = append(executionRows, RepoEvalExecutionRow{
			StatusLabel:  statusLabel,
			StatusClass:  statusClass,
			ScoreSummary: scoreSummary,
			ErrorSummary: errorSummary,
			ErrorFull:    errorFull,
			ErrorSamples: evalStatus.ErrorSamples,
			CommitSHA:    record.commitSHA,
			CommitShort:  ShortCommit(record.commitSHA),
			TimeStr:      timeStr,
			TimeUTC:      timeUTC,
			DurationStr:  durationStr,
			TokensStr:    tokensStr,
			HasCost:      hasCost,
			CostStr:      costStr,
			CostSource:   costSource,
			CostTooltip:  costTooltip,
			Model:        run.Spec.Model,
			ActionLabel:  actionLabel,
			ActionLink:   actionLink,
			RunName:      run.Name,
			RunLink:      runLink(repo, run.Name, linkNamespace, run.Namespace),
		})
	}
	return executionRows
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
	branch, _ := resolveRepoBranch(runList.Items, repo, requestedBranch)
	includeBranch := requestedBranch != "" || branch != defaultRepoBranch
	linkNamespace := s.linkNamespace(namespace)
	hasStorage := s.hasArtifactStorage()

	seriesRuns := collectSeries(runList.Items, repo, branch, "")
	collection := collectEvalExecutions(seriesRuns, evalID)
	if len(collection.records) == 0 {
		httpError(w, http.StatusNotFound, "eval not found", "", nil)
		return
	}

	summary := computeEvalSummary(collection)
	trendChart := buildEvalTrendChart(collection)
	executionRows := buildEvalExecutionRows(collection.records, repo, branch, includeBranch, linkNamespace, hasStorage)

	latest := collection.records[0]
	latestTimeStr := "—"
	latestTimeUTC := ""
	if !latest.executionTime.IsZero() {
		latestTimeStr = FormatAge(metav1.NewTime(latest.executionTime))
		latestTimeUTC = latest.executionTime.UTC().Format(time.RFC3339)
	}

	overviewSuffix := ""
	evalsSuffix := "#evals"
	if includeBranch {
		overviewSuffix = "?branch=" + url.QueryEscape(branch)
		evalsSuffix = "?branch=" + url.QueryEscape(branch) + "#evals"
	}

	view := RepoEvalDetailView{
		ActiveTab:                  NavTabEvals,
		Repo:                       repo,
		Namespace:                  namespace,
		LinkNamespace:              linkNamespace,
		Branch:                     branch,
		EvalID:                     evalID,
		EvalSet:                    summary.evalSet,
		OverviewLink:               repoLink(repo, overviewSuffix, linkNamespace),
		EvalsLink:                  repoLink(repo, evalsSuffix, linkNamespace),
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
		CostSource:                 summary.costSource,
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
		ArtifactStorageSet:         hasStorage,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplRepoEvalDetail.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}
