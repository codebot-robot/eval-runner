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
	"cmp"
	"fmt"
	"math"
	"net/url"
	"path"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// NavTab represents the current active tab in the UI header.
type NavTab string

const (
	NavTabOverview    NavTab = "overview"
	NavTabEvals       NavTab = "evals"
	NavTabPulls       NavTab = "pulls"
	NavTabRuns        NavTab = "runs"
	NavTabComparisons NavTab = "comparisons"
	NavTabSeries      NavTab = "series"
)

// RunListItem represents a single run row in the /runs list view.
type RunListItem struct {
	Name        string
	Namespace   string
	Phase       v1alpha1.RunPhase
	PhaseChip   string // good, bad, warn, neutral, pending
	Evals       string // e.g. "2/2"
	Samples     int
	SampleRange string // compact, e.g. "samples 9-16"
	Rates       string
	HasCost     bool
	CostStr     string // e.g. "$0.14" or "$0.0042"
	CostTooltip string // "default prices" or "configmap prices"
	Commit      string // short commit
	Age         string // e.g. "14m"
	Link        string // "/runs/<ns>/<name>"
}

// RunsListView is the view model for the /runs list page.
type RunsListView struct {
	ActiveTab     NavTab
	Repo          RepoRef
	Namespace     string
	LinkNamespace string
	Runs          []RunListItem
	HasCost       bool
	TotalCount    int
	Offset        int
	Limit         int
	HasMore       bool
	NextLink      string
	HasPrev       bool
	PrevLink      string
	ShowingRange  string
}

// RepoListItem represents a single repository entry in the repository index list.
type RepoListItem struct {
	Host             string
	Owner            string
	Name             string
	Repository       string
	RunsCount        int
	ComparisonsCount int
	Link             string
}

// RepoIndexView is the view model for the repository index at GET /.
type RepoIndexView struct {
	Namespace     string
	LinkNamespace string
	Repositories  []RepoListItem
	TotalCount    int
}

// SuiteOf returns the eval suite for a given eval ID.
// An eval suite is the first path segment of the eval ID (e.g. "docs" for "docs/readme_comprehension").
// An eval ID without a "/" is a suite of one.
func SuiteOf(evalID string) string {
	if idx := strings.Index(evalID, "/"); idx != -1 {
		return evalID[:idx]
	}
	return evalID
}

// EvalStatusBucket classifies an eval into a status bucket on the repository overview.
type EvalStatusBucket string

const (
	EvalStatusBucketAll     EvalStatusBucket = "all"
	EvalStatusBucketFailing EvalStatusBucket = "failing"
	EvalStatusBucketPartial EvalStatusBucket = "partial"
	EvalStatusBucketPassing EvalStatusBucket = "passing"
	EvalStatusBucketErrored EvalStatusBucket = "errored"
)

// EvalSortOrder defines the supported sort orders on the repository overview.
type EvalSortOrder string

const (
	EvalSortScoreAsc  EvalSortOrder = "score_asc"
	EvalSortScoreDesc EvalSortOrder = "score_desc"
	EvalSortName      EvalSortOrder = "name"
	EvalSortDelta     EvalSortOrder = "delta"
)

// RepoOverviewStatusFilter represents a status breakdown pill or filter chip.
type RepoOverviewStatusFilter struct {
	Bucket    EvalStatusBucket
	Label     string
	Threshold string
	Count     int
	Link      string
	Active    bool
	Class     string // "bad", "warn", "good", "errored", or "neutral"
}

// RepoOverviewFilterChip represents an evalSet or suite filter chip on the repository overview.
type RepoOverviewFilterChip struct {
	Name         string
	Label        string
	Count        int
	ScorePercent string // e.g. "74%"
	ScoreClass   string // "good", "warn", "bad", or "neutral"
	HasScore     bool
	Link         string
	Active       bool
}

// RepoOverviewSortOption represents a selectable sort toggle on the repository overview.
type RepoOverviewSortOption struct {
	Order  EvalSortOrder
	Label  string
	Link   string
	Active bool
}

// RepoOverviewEvalRow represents a single eval row in the redesigned repository overview table.
type RepoOverviewEvalRow struct {
	ID                string                  `json:"id"`
	EvalLink          string                  `json:"evalLink,omitempty"`
	Suite             string                  `json:"suite,omitempty"`
	SuiteLink         string                  `json:"suiteLink,omitempty"`
	EvalSet           string                  `json:"evalSet,omitempty"`
	EvalSetFilterLink string                  `json:"-"`
	StatusBucket      EvalStatusBucket        `json:"status,omitempty"`
	HasScore          bool                    `json:"hasScore,omitempty"`
	IsErrored         bool                    `json:"isErrored,omitempty"`
	ExpectedFail      bool                    `json:"expectedFail,omitempty"`
	ErrorMessage      string                  `json:"errorMessage,omitempty"`
	Point             float64                 `json:"score"`
	ScorePercent      string                  `json:"scorePercent,omitempty"` // e.g. "75.0%" or "—"
	CIPercent         string                  `json:"ciPercent,omitempty"`    // e.g. "[11.8%, 98.5%]" or ""
	ScoreClass        string                  `json:"-"`                      // "good", "warn", "bad", or "neutral"
	ScoreWidthPercent float64                 `json:"-"`                      // 0..100 for the horizontal progress bar
	Samples           int                     `json:"samples,omitempty"`
	HasDelta          bool                    `json:"-"`
	DeltaValue        float64                 `json:"delta,omitempty"`
	DeltaStr          string                  `json:"-"` // e.g. "+30.0% [+1.2%, +54.1%]" or "—"
	DeltaClass        string                  `json:"-"` // "good", "bad", "neutral", or ""
	Sparkline         SparklineSVG            `json:"-"`
	DurationStr       string                  `json:"-"` // e.g. "2m 45s" or "—"
	HasDuration       bool                    `json:"-"`
	HasCost           bool                    `json:"-"`
	CostStr           string                  `json:"-"` // e.g. "$0.04" or "$0.0042" or "—"
	CostTooltip       string                  `json:"-"`
	ModelCells        []RepoOverviewModelCell `json:"models,omitempty"`
}

// RepoOverviewModelCell holds one model's latest eval result in the side-by-side model comparison table.
type RepoOverviewModelCell struct {
	Model             string  `json:"model"`
	EvalLink          string  `json:"evalLink,omitempty"`
	HasScore          bool    `json:"hasScore,omitempty"`
	IsErrored         bool    `json:"isErrored,omitempty"`
	ErrorMessage      string  `json:"errorMessage,omitempty"`
	Point             float64 `json:"score"`
	ScorePercent      string  `json:"scorePercent,omitempty"`
	CIPercent         string  `json:"ciPercent,omitempty"`
	ScoreClass        string  `json:"-"`
	ScoreWidthPercent float64 `json:"-"`
	Samples           int     `json:"samples,omitempty"`
	HasCost           bool    `json:"-"`
	CostStr           string  `json:"-"`
	CostTooltip       string  `json:"-"`
}

// RepoOverviewModelColumn describes a model score column in the side-by-side model comparison table.
type RepoOverviewModelColumn struct {
	Name       string
	Color      string
	FilterLink string
}

// OverviewEfficiency holds cost efficiency and median latency metrics for a model or overview.
type OverviewEfficiency struct {
	CostRunsCount        int     `json:"-"`
	AverageRunCostStr    string  `json:"averageRunCost,omitempty"`
	HasAverageEvalCost   bool    `json:"-"`
	AverageEvalCostUSD   float64 `json:"averageEvalCostUSD,omitempty"`
	AverageEvalCostStr   string  `json:"-"`
	CostBarPercent       float64 `json:"-"`
	HasCostPerPass       bool    `json:"-"`
	CostPerPassUSD       float64 `json:"costPerPassUSD,omitempty"`
	CostPerPassStr       string  `json:"-"`
	CostPerPassTooltip   string  `json:"-"`
	HasMedianLatency     bool    `json:"-"`
	MedianLatencyStr     string  `json:"medianLatency,omitempty"`
	MedianLatencyTooltip string  `json:"-"`
}

// RepoOverviewModelSummary summarizes headline performance for one model in multi-model comparison mode.
type RepoOverviewModelSummary struct {
	Model             string       `json:"model"`
	Color             string       `json:"-"`
	FilterLink        string       `json:"filterLink,omitempty"`
	HasScore          bool         `json:"hasScore,omitempty"`
	ScorePoint        float64      `json:"score"`
	ScoreWidthPercent float64      `json:"-"`
	IsTopScore        bool         `json:"isTopScore,omitempty"`
	IsBestValue       bool         `json:"isBestValue,omitempty"`
	ScorePercent      string       `json:"scorePercent,omitempty"`
	CIPercent         string       `json:"ciPercent,omitempty"`
	ScoreClass        string       `json:"-"`
	Samples           int          `json:"samples,omitempty"`
	TrackedEvalsCount int          `json:"trackedEvalsCount,omitempty"`
	CommitShort       string       `json:"commitShort,omitempty"`
	TimeStr           string       `json:"-"`
	TimeUTC           string       `json:"updatedAt,omitempty"`
	HasCost           bool         `json:"-"`
	CostStr           string       `json:"cost,omitempty"`
	CostTooltip       string       `json:"-"`
	Sparkline         SparklineSVG `json:"-"`
	OverviewEfficiency
}

// RepoModelOption represents a selectable model filter or side-by-side comparison toggle on the overview.
type RepoModelOption struct {
	Name         string
	Label        string
	Color        string
	ScorePercent string
	ScoreClass   string
	HasScore     bool
	Link         string
	Active       bool
	IsCompare    bool
}

// RepoBranchOption represents a selectable branch in the repository overview header.
type RepoBranchOption struct {
	Name   string `json:"name"`
	Link   string `json:"link,omitempty"`
	Active bool   `json:"active,omitempty"`
}

// RepoOverviewView is the view model for the repository overview page (GET /{host}/{owner}/{repo}) and .json/.md endpoints.
type RepoOverviewView struct {
	ActiveTab         NavTab                     `json:"-"`
	Repo              RepoRef                    `json:"repo"`
	Namespace         string                     `json:"namespace,omitempty"`
	LinkNamespace     string                     `json:"-"`
	MarkdownLink      string                     `json:"-"`
	JSONLink          string                     `json:"-"`
	Branch            string                     `json:"branch,omitempty"`
	ExplicitBranch    string                     `json:"-"`
	Branches          []RepoBranchOption         `json:"branches,omitempty"`
	Model             string                     `json:"model,omitempty"`
	ExplicitModel     string                     `json:"-"`
	HasMultipleModels bool                       `json:"hasMultipleModels,omitempty"`
	IsModelComparison bool                       `json:"isModelComparison,omitempty"`
	ModelOptions      []RepoModelOption          `json:"-"`
	ModelSummaries    []RepoOverviewModelSummary `json:"modelSummaries,omitempty"`
	ComparisonModels  []RepoOverviewModelColumn  `json:"-"`
	HasModelCost      bool                       `json:"-"`
	HasModelLatency   bool                       `json:"-"`
	HasModelPairDelta bool                       `json:"-"`
	PairDeltaLabel    string                     `json:"pairDeltaLabel,omitempty"`
	PairDeltaTooltip  string                     `json:"-"`
	Cohort            string                     `json:"cohort,omitempty"`
	IsEmpty           bool                       `json:"isEmpty,omitempty"`

	// Hero card
	HasOverallScore      bool         `json:"-"`
	OverallScorePercent  string       `json:"overallScorePercent,omitempty"`
	OverallCIPercent     string       `json:"overallCIPercent,omitempty"`
	OverallScoreClass    string       `json:"-"`
	OverallSamples       int          `json:"overallSamples,omitempty"`
	ExpectedFailCount    int          `json:"expectedFailCount,omitempty"`
	OverallSparkline     SparklineSVG `json:"-"`
	CommitsCount         int          `json:"commitsCount,omitempty"`
	TrackedEvalsCount    int          `json:"trackedEvalsCount"`
	OverallCommitSHA     string       `json:"commit,omitempty"`
	OverallCommitShort   string       `json:"-"`
	OverallTimeStr       string       `json:"-"`
	OverallTimeUTC       string       `json:"updatedAt,omitempty"`
	HasOverallCost       bool         `json:"-"`
	OverallCostStr       string       `json:"overallCost,omitempty"`
	OverallCostRunsCount int          `json:"-"`
	OverallCostTooltip   string       `json:"-"`
	InProgressRunsCount  int          `json:"inProgressRunsCount,omitempty"`
	InProgressRunsLink   string       `json:"inProgressRunsLink,omitempty"`
	OverviewEfficiency

	// Distribution bar & status breakdown
	FailingCount      int                        `json:"failingCount"`
	PartialCount      int                        `json:"partialCount"`
	PassingCount      int                        `json:"passingCount"`
	ErroredCount      int                        `json:"erroredCount"`
	FailingBarPercent float64                    `json:"-"`
	PartialBarPercent float64                    `json:"-"`
	PassingBarPercent float64                    `json:"-"`
	ErroredBarPercent float64                    `json:"-"`
	StatusPills       []RepoOverviewStatusFilter `json:"-"`

	// Controls
	EvalSetFilters   []RepoOverviewFilterChip   `json:"-"`
	ActiveEvalSet    string                     `json:"activeEvalSet,omitempty"`
	SuiteFilters     []RepoOverviewFilterChip   `json:"-"`
	ActiveSuite      string                     `json:"activeSuite,omitempty"`
	StatusFilters    []RepoOverviewStatusFilter `json:"-"`
	ActiveStatus     EvalStatusBucket           `json:"activeStatus,omitempty"`
	SearchQuery      string                     `json:"searchQuery,omitempty"`
	SearchAction     string                     `json:"-"`
	ClearSearchLink  string                     `json:"-"`
	SortOptions      []RepoOverviewSortOption   `json:"-"`
	ActiveSort       EvalSortOrder              `json:"activeSort,omitempty"`
	HasActiveFilters bool                       `json:"-"`
	ResetFiltersLink string                     `json:"-"`
	ShowingCount     int                        `json:"showingCount"`

	EvalSetCompareLink string
	ModelCompareLink   string `json:"-"`

	// Eval rows
	HasEvalCost bool                  `json:"-"`
	Evals       []RepoOverviewEvalRow `json:"evals,omitempty"`
}

// parseEvalStatusBucket normalizes a status query parameter into a valid EvalStatusBucket.
func parseEvalStatusBucket(raw string) EvalStatusBucket {
	switch EvalStatusBucket(strings.ToLower(strings.TrimSpace(raw))) {
	case EvalStatusBucketFailing:
		return EvalStatusBucketFailing
	case EvalStatusBucketPartial:
		return EvalStatusBucketPartial
	case EvalStatusBucketPassing:
		return EvalStatusBucketPassing
	case EvalStatusBucketErrored:
		return EvalStatusBucketErrored
	default:
		return EvalStatusBucketAll
	}
}

// parseEvalSortOrder normalizes a sort query parameter into a valid EvalSortOrder, defaulting to score_asc.
func parseEvalSortOrder(raw string) EvalSortOrder {
	switch EvalSortOrder(strings.ToLower(strings.TrimSpace(raw))) {
	case EvalSortScoreDesc:
		return EvalSortScoreDesc
	case EvalSortName:
		return EvalSortName
	case EvalSortDelta:
		return EvalSortDelta
	default:
		return EvalSortScoreAsc
	}
}

// scoreHealthClass maps a [0, 1] score to a semantic health CSS class:
// >= 80% green ("good"), 50-79% amber ("warn"), < 50% red ("bad").
func scoreHealthClass(point float64) string {
	clamped := clamp(point, 0.0, 1.0)
	if clamped >= 0.80-1e-9 {
		return "good"
	}
	if clamped >= 0.50-1e-9 {
		return "warn"
	}
	return "bad"
}

// classifyEvalStatusBucket assigns an eval to its status bucket:
// errored (latest observation failed with infra/execution error), passing (100%), partial (50%-99%), or failing (<50%).
func classifyEvalStatusBucket(point float64, isErrored bool) EvalStatusBucket {
	if isErrored {
		return EvalStatusBucketErrored
	}
	clamped := clamp(point, 0.0, 1.0)
	if clamped >= 1.0-1e-9 {
		return EvalStatusBucketPassing
	}
	if clamped >= 0.50-1e-9 {
		return EvalStatusBucketPartial
	}
	return EvalStatusBucketFailing
}

// formatScorePercent formats a [0, 1] score as a percentage with one decimal place (e.g. "77.9%").
func formatScorePercent(point float64) string {
	return fmt.Sprintf("%.1f%%", clamp(point, 0.0, 1.0)*100.0)
}

// formatScorePercentWhole formats a [0, 1] score as a whole-number percentage (e.g. "74%").
func formatScorePercentWhole(point float64) string {
	return fmt.Sprintf("%d%%", int(math.Round(clamp(point, 0.0, 1.0)*100.0)))
}

// formatPercentCI formats a [0, 1] confidence interval as percentages (e.g. "[73.6%, 81.8%]").
func formatPercentCI(interval stats.Interval) string {
	return fmt.Sprintf("[%.1f%%, %.1f%%]", clamp(interval.Lower, 0.0, 1.0)*100.0, clamp(interval.Upper, 0.0, 1.0)*100.0)
}

// formatDeltaPercentCI formats a delta point estimate and confidence interval in percentage points,
// e.g. "+30.0% [+1.2%, +54.1%]".
func formatDeltaPercentCI(delta, lower, upper float64) string {
	deltaText, _ := pooling.SignedFixed(delta*100.0, 1)
	lowerText, _ := pooling.SignedFixed(lower*100.0, 1)
	upperText, _ := pooling.SignedFixed(upper*100.0, 1)
	return fmt.Sprintf("%s%% [%s%%, %s%%]", deltaText, lowerText, upperText)
}

// formatDurationSeconds formats a duration in seconds cleanly (e.g. "45s", "2m 45s", "1h 12m").
func formatDurationSeconds(seconds float64) string {
	if seconds <= 0 || math.IsNaN(seconds) || math.IsInf(seconds, 0) {
		return "—"
	}
	totalSeconds := int(math.Round(seconds))
	if totalSeconds < 1 {
		return "<1s"
	}
	if totalSeconds < 60 {
		return fmt.Sprintf("%ds", totalSeconds)
	}
	minutes := totalSeconds / 60
	remainingSeconds := totalSeconds % 60
	if minutes < 60 {
		if remainingSeconds == 0 {
			return fmt.Sprintf("%dm", minutes)
		}
		return fmt.Sprintf("%dm %ds", minutes, remainingSeconds)
	}
	hours := minutes / 60
	remainingMinutes := minutes % 60
	if remainingMinutes == 0 {
		return fmt.Sprintf("%dh", hours)
	}
	return fmt.Sprintf("%dh %dm", hours, remainingMinutes)
}

// RunEvalRow represents a single eval in the /runs/<ns>/<name> detail view and .json endpoint.
type RunEvalRow struct {
	ID                   string                       `json:"id"`
	EvalSet              string                       `json:"evalSet,omitempty"`
	Phase                v1alpha1.EvalPhase           `json:"phase,omitempty"`
	PhaseChip            string                       `json:"-"` // good, bad, warn, neutral, pending
	RateStr              string                       `json:"-"` // e.g. "84%"
	SuccessRate          *float64                     `json:"successRate,omitempty"`
	MeanScore            *float64                     `json:"meanScore,omitempty"`
	SuccessRateCI        *v1alpha1.ConfidenceInterval `json:"successRateCI,omitempty"`
	TrendText            string                       `json:"-"` // e.g. "▲ +10%" or "▼ -10%"
	TrendClass           string                       `json:"-"` // "good", "bad", or empty
	TrendTitle           string                       `json:"-"` // e.g. "Previous run run-1: 74%"
	HasCI                bool                         `json:"-"`
	CILeftPx             float64                      `json:"-"`
	CIWidthPx            float64                      `json:"-"`
	CIDotPx              float64                      `json:"-"`
	CILabel              string                       `json:"-"` // e.g. "[0.72, 0.95]"
	Samples              int                          `json:"samples,omitempty"`
	Successes            int                          `json:"successes,omitempty"`
	Method               string                       `json:"-"`                     // e.g. "wilson", "t"
	LogPath              string                       `json:"logPath,omitempty"`     // text path or URI
	SamplesLink          string                       `json:"samplesLink,omitempty"` // e.g. "/runs/<ns>/<name>/evals/<eval>/samples"
	Message              string                       `json:"message,omitempty"`
	ErrorSamples         int                          `json:"errorSamples,omitempty"`
	ErrorSummary         string                       `json:"errorSummary,omitempty"`
	SampleRange          string                       `json:"sampleRange,omitempty"` // e.g. "samples 9-16"
	SamplesDone          int                          `json:"samplesDone,omitempty"`
	SamplesPlanned       int                          `json:"samplesPlanned,omitempty"`
	ProgressPct          float64                      `json:"-"`
	ProgressText         string                       `json:"-"` // e.g. "8 of 96 samples"
	Latency              *v1alpha1.EvalLatency        `json:"latency,omitempty"`
	LatencyStr           string                       `json:"-"` // e.g. "6.01s / 9.78s"
	Tokens               *v1alpha1.EvalTokens         `json:"tokens,omitempty"`
	TokensStr            string                       `json:"-"` // e.g. "4399"
	InputTokens          string                       `json:"-"`
	OutputTokens         string                       `json:"-"`
	ReasoningStr         string                       `json:"-"` // e.g. "133"
	CacheReadStr         string                       `json:"-"` // e.g. "0"
	CostUSD              *float64                     `json:"costUSD,omitempty"`
	CostStr              string                       `json:"-"` // e.g. "$0.0013"
	CostSource           v1alpha1.CostSource          `json:"costSource,omitempty"`
	CostTooltip          string                       `json:"-"` // "default prices" or "configmap prices"
	ArtifactsUnavailable bool                         `json:"-"`
	ArtifactCount        int                          `json:"artifactCount,omitempty"`
}

// LogURL returns a browsable web URL for the eval's LogPath if it is a gs:// or http(s):// URI.
func (r RunEvalRow) LogURL() string {
	return FormatLogURL(r.LogPath)
}

// FormatLogLabel returns a concise human-readable filename label for a storage path or URI,
// falling back to the trimmed input when no filename segment is present.
func FormatLogLabel(logPath string) string {
	original := strings.TrimSpace(logPath)
	if original == "" {
		return ""
	}
	cleaned := strings.TrimRight(original, "/\\")
	if cleaned == "" || strings.HasSuffix(cleaned, ":") {
		return original
	}
	if lastSeparator := strings.LastIndexAny(cleaned, "/\\"); lastSeparator >= 0 {
		return cleaned[lastSeparator+1:]
	}
	return cleaned
}

// ArtifactsURL returns a browsable web URL for the run's ArtifactsPrefix if it is a gs:// or http(s):// URI.
func (v RunDetailView) ArtifactsURL() string {
	return FormatLogURL(v.ArtifactsPrefix)
}

// FormatLogURL converts a storage URI or URL to a clickable console or web link.
// For gs:// URIs, each path segment is URL-escaped to preserve characters such as #, ?, or %.
func FormatLogURL(uri string) string {
	uri = strings.TrimSpace(uri)
	if strings.HasPrefix(uri, "gs://") {
		trimmed := strings.TrimPrefix(uri, "gs://")
		isDir := strings.HasSuffix(trimmed, "/")
		segs := strings.Split(trimmed, "/")
		for i, s := range segs {
			segs[i] = url.PathEscape(s)
		}
		if isDir {
			return "https://console.cloud.google.com/storage/browser/" + strings.Join(segs, "/")
		}
		return "https://console.cloud.google.com/storage/browser/_details/" + strings.Join(segs, "/")
	}
	if strings.HasPrefix(uri, "http://") || strings.HasPrefix(uri, "https://") {
		return uri
	}
	return ""
}

// MetricFilter represents the selected metric dimension to display in the UI.
type MetricFilter string

const (
	MetricFilterAll     MetricFilter = "all"
	MetricFilterRate    MetricFilter = "rate"
	MetricFilterLatency MetricFilter = "latency"
	MetricFilterTokens  MetricFilter = "tokens"
	MetricFilterCost    MetricFilter = "cost"
)

// SuiteStratumView formats per-stratum coverage and score details for a modeled full-suite estimate.
type SuiteStratumView struct {
	Name           string `json:"name"`
	EvaluatedEvals int    `json:"evaluatedEvals,omitempty"`
	TotalEvals     int    `json:"totalEvals,omitempty"`
	WeightPercent  string `json:"weightPercent,omitempty"`
	CandidateScore string `json:"candidateScore,omitempty"`
	Delta          string `json:"delta,omitempty"`
}

// SuiteEstimateView formats an unbiased full-suite score and optional delta modeled from a
// prioritized eval subset for RunDetailView and ComparisonDetailView.
type SuiteEstimateView struct {
	Score                 string             `json:"score,omitempty"`   // e.g. "91.0%"
	ScoreCI               string             `json:"scoreCI,omitempty"` // e.g. "[76.4%, 93.7%]"
	ScoreMethodTooltip    string             `json:"-"`
	BaselineScore         string             `json:"baselineScore,omitempty"` // e.g. "88.6%"
	Delta                 string             `json:"delta,omitempty"`         // e.g. "+2.4 pp"
	DeltaCI               string             `json:"deltaCI,omitempty"`       // e.g. "[-1.8 pp, +6.1 pp]"
	DeltaMethodTooltip    string             `json:"-"`
	CoverageText          string             `json:"coverageText,omitempty"`    // e.g. "48 / 433 evals evaluated"
	CoveragePercent       string             `json:"coveragePercent,omitempty"` // e.g. "11.1%"
	EvaluatedEvals        int                `json:"evaluatedEvals,omitempty"`
	TotalEvals            int                `json:"totalEvals,omitempty"`
	HasFullStrataCoverage bool               `json:"hasFullStrataCoverage,omitempty"`
	Strata                []SuiteStratumView `json:"strata,omitempty"`
}

// NewSuiteEstimateView builds a formatted UI view model from a SuiteEstimateStatus when the
// score is modeled from a subset of the full suite.
func NewSuiteEstimateView(estimate *v1alpha1.SuiteEstimateStatus) *SuiteEstimateView {
	if estimate == nil || !estimate.IsSubset || estimate.TotalEvals <= 0 {
		return nil
	}

	coveragePercent := float64(estimate.EvaluatedEvals) / float64(estimate.TotalEvals) * 100.0
	deltaText, deltaCI, deltaMethodTooltip := formatSuiteEstimateDelta(estimate)

	view := &SuiteEstimateView{
		Score:                 fmt.Sprintf("%.1f%%", estimate.Score*100.0),
		ScoreCI:               fmt.Sprintf("[%.1f%%, %.1f%%]", estimate.ScoreCI.Lower*100.0, estimate.ScoreCI.Upper*100.0),
		ScoreMethodTooltip:    pooling.FormatMethodTooltip(estimate.ScoreCI.Method),
		Delta:                 deltaText,
		DeltaCI:               deltaCI,
		DeltaMethodTooltip:    deltaMethodTooltip,
		CoverageText:          fmt.Sprintf("%d / %d evals evaluated", estimate.EvaluatedEvals, estimate.TotalEvals),
		CoveragePercent:       fmt.Sprintf("%.1f%%", coveragePercent),
		EvaluatedEvals:        estimate.EvaluatedEvals,
		TotalEvals:            estimate.TotalEvals,
		HasFullStrataCoverage: estimate.HasFullStrataCoverage,
		Strata:                formatSuiteStrataViews(estimate.Strata),
	}
	if estimate.BaselineScore != nil {
		view.BaselineScore = fmt.Sprintf("%.1f%%", *estimate.BaselineScore*100.0)
	}
	return view
}

func formatSuiteEstimateDelta(estimate *v1alpha1.SuiteEstimateStatus) (string, string, string) {
	if estimate == nil || estimate.Delta == nil {
		return "", "", ""
	}
	deltaText, _ := pooling.SignedFixed(*estimate.Delta*100.0, 1)
	deltaCI := ""
	if estimate.DeltaCI != nil {
		lowerText, _ := pooling.SignedFixed(estimate.DeltaCI.Lower*100.0, 1)
		upperText, _ := pooling.SignedFixed(estimate.DeltaCI.Upper*100.0, 1)
		deltaCI = fmt.Sprintf("[%s pp, %s pp]", lowerText, upperText)
	}
	return deltaText + " pp", deltaCI, pooling.FormatMethodTooltip(estimate.DeltaMethod)
}

func formatSuiteStrataViews(strata []v1alpha1.SuiteStratumStatus) []SuiteStratumView {
	if len(strata) == 0 {
		return nil
	}
	views := make([]SuiteStratumView, 0, len(strata))
	for _, stratum := range strata {
		row := SuiteStratumView{
			Name:           stratum.Name,
			EvaluatedEvals: stratum.EvaluatedEvals,
			TotalEvals:     stratum.TotalEvals,
			WeightPercent:  fmt.Sprintf("%.0f%%", stratum.Weight*100.0),
		}
		if stratum.CandidateScore != nil {
			row.CandidateScore = fmt.Sprintf("%.1f%%", *stratum.CandidateScore*100.0)
		}
		if stratum.Delta != nil {
			deltaText, _ := pooling.SignedFixed(*stratum.Delta*100.0, 1)
			row.Delta = deltaText + " pp"
		}
		views = append(views, row)
	}
	return views
}

// RunDetailView is the view model for the /runs/<ns>/<name> detail page and .json/.md endpoints.
type RunDetailView struct {
	ActiveTab       NavTab               `json:"-"`
	Repo            RepoRef              `json:"-"`
	Name            string               `json:"name"`
	Namespace       string               `json:"namespace,omitempty"`
	LinkNamespace   string               `json:"-"`
	MarkdownLink    string               `json:"-"`
	JSONLink        string               `json:"-"`
	Branch          string               `json:"-"`
	SelectedEvalSet string               `json:"evalSet,omitempty"`
	EvalSetFilters  []EvalSetFilterChip  `json:"-"`
	Phase           v1alpha1.RunPhase    `json:"phase,omitempty"`
	PhaseChip       string               `json:"-"`
	RepoURL         string               `json:"repoURL,omitempty"`
	Commit          string               `json:"commit,omitempty"`
	CommitShort     string               `json:"-"`
	Model           string               `json:"model,omitempty"`
	Age             string               `json:"-"`
	ArtifactsPrefix string               `json:"artifactsPrefix,omitempty"`
	ArtifactFooter  string               `json:"-"`
	Version         string               `json:"-"`
	Message         string               `json:"message,omitempty"`
	Metric          MetricFilter         `json:"-"`
	TotalCost       string               `json:"-"`
	CostUSD         *float64             `json:"costUSD,omitempty"`
	LatencySummary  string               `json:"-"`
	TokensSummary   string               `json:"-"`
	Tokens          *v1alpha1.EvalTokens `json:"tokens,omitempty"`

	// Discovered manifest
	ManifestPath        string `json:"manifestPath,omitempty"`
	ManifestLink        string `json:"manifestLink,omitempty"`
	RawManifestLink     string `json:"rawManifestLink,omitempty"`
	ManifestUnavailable bool   `json:"-"`

	// Summary
	EvalsSummary          string               `json:"-"`
	EvalsCompleted        int                  `json:"evalsCompleted,omitempty"`
	EvalsFailed           int                  `json:"evalsFailed,omitempty"`
	EvalsTotal            int                  `json:"evalsTotal,omitempty"`
	TotalSamples          int                  `json:"totalSamples,omitempty"`
	ErrorEvals            int                  `json:"errorEvals,omitempty"`
	TotalErrorSamples     int                  `json:"totalErrorSamples,omitempty"`
	SampleRange           string               `json:"sampleRange,omitempty"` // e.g. "samples 9-16"
	MeanSuccessRate       string               `json:"-"`
	MeanSuccessRateValue  *float64             `json:"meanSuccessRate,omitempty"`
	SuccessRateRange      string               `json:"-"`
	SuccessRateRangeValue *v1alpha1.ScoreRange `json:"successRateRange,omitempty"`
	CompactRates          string               `json:"-"`
	SuiteEstimate         *SuiteEstimateView   `json:"suiteEstimate,omitempty"`

	Prebuilds []v1alpha1.PrebuildStatus `json:"-"`
	Evals     []RunEvalRow              `json:"evals,omitempty"`
}

// ComparisonListItem represents a single comparison row in the /comparisons list view.
type ComparisonListItem struct {
	Name           string
	Namespace      string
	Verdict        v1alpha1.ComparisonVerdict
	VerdictChip    string
	PImprovement   string
	Evals          string
	BaselineRun    string
	CandidateRun   string
	BaselineModel  string
	CandidateModel string
	ModelsDiffer   bool
	Completed      string // status.completionTime in UTC, e.g. "2026-10-20 10:35 UTC", or "—"
	Age            string
	Link           string

	// Reason is status.message, or a regression summary derived from status.evals when the
	// verdict is REGRESSED and the message is empty, truncated for display.
	Reason string
	// ReasonFull is the untruncated Reason for the title attribute.
	ReasonFull string

	// Deltas are the Quality, Tokens and Cost changes from the baseline Run to the candidate Run.
	Deltas RunDeltas
}

// ComparisonsListView is the view model for the /comparisons list page.
type ComparisonsListView struct {
	ActiveTab     NavTab
	Repo          RepoRef
	Namespace     string
	LinkNamespace string
	Comparisons   []ComparisonListItem
	TotalCount    int
	Offset        int
	Limit         int
	HasMore       bool
	NextLink      string
	HasPrev       bool
	PrevLink      string
	ShowingRange  string

	// Kind is the selected ?kind= filter.
	Kind ComparisonKind
	// KindLabelKey is the label selected by Kind, used in the empty state of filtered views.
	KindLabelKey string
	// ShowKindFilter shows the All | vs baseline | vs previous links. It is set when the
	// namespace has labeled Comparisons or a filter is active.
	ShowKindFilter   bool
	KindAllLink      string
	KindBaselineLink string
	KindPreviousLink string

	// Groups holds one row per candidate Run for Comparisons labeled vs-baseline or vs-previous.
	Groups             []ComparisonGroupRow
	ShowGroups         bool
	ShowBaselineColumn bool
	ShowPreviousColumn bool

	// ShowFlat shows the table of Comparisons that carry neither label.
	ShowFlat bool
}

// PullRequestListItem represents a single aggregated pull request row in the /pulls list view.
type PullRequestListItem struct {
	Repository     string
	RepoHash       string
	Number         int
	State          string // "Open", "Merged", "Closed"
	StateChip      string // "open", "merged", "closed"
	GitHubURL      string
	HeadSHA        string
	HeadSHAShort   string
	BaseSHA        string
	BaseSHAShort   string
	Verdict        v1alpha1.ComparisonVerdict
	VerdictChip    string
	PImprovement   string
	SamplesRun     int
	Batches        int
	CompletionTime string
	Age            string
	ComparisonName string
	ComparisonLink string
	HistoryLink    string
	RepoLink       string
	Namespace      string
}

// PullRequestsListView is the view model for the /pulls list page.
type PullRequestsListView struct {
	ActiveTab     NavTab
	Repo          RepoRef
	Namespace     string
	LinkNamespace string
	Pulls         []PullRequestListItem
	TotalCount    int
	Offset        int
	Limit         int
	HasMore       bool
	NextLink      string
	HasPrev       bool
	PrevLink      string
	ShowingRange  string
	State         string // "all", "open", "closed"
	OpenCount     int
	ClosedCount   int
	OpenLink      string
	ClosedLink    string
	AllLink       string
}

// PullRequestHistoryItem represents one Comparison in a pull request's history.
type PullRequestHistoryItem struct {
	Name           string
	Namespace      string
	HeadSHA        string
	HeadSHAShort   string
	BaseSHA        string
	BaseSHAShort   string
	CandidateRun   string
	BaselineRun    string
	CandidateLink  string
	BaselineLink   string
	Verdict        v1alpha1.ComparisonVerdict
	VerdictChip    string
	PImprovement   string
	SamplesRun     int
	Batches        int
	CompletionTime string
	Age            string
	Link           string
}

// PullRequestDetailView is the view model for the /pulls/{repohash}/{number} history page.
type PullRequestDetailView struct {
	ActiveTab     NavTab
	Repo          RepoRef
	Namespace     string
	LinkNamespace string
	Repository    string
	RepoHash      string
	Number        int
	GitHubURL     string
	BackLink      string
	LatestLink    string
	Comparisons   []PullRequestHistoryItem
	TotalCount    int
	Version       string
}

// BuildGitHubPRURL builds a link to the GitHub pull request.
func BuildGitHubPRURL(repo string, prNum int) string {
	cleanRepo := strings.TrimPrefix(strings.TrimSpace(repo), "https://github.com/")
	cleanRepo = strings.TrimPrefix(cleanRepo, "http://github.com/")
	cleanRepo = strings.TrimSuffix(cleanRepo, ".git")
	cleanRepo = strings.Trim(cleanRepo, "/")
	return fmt.Sprintf("https://github.com/%s/pull/%d", cleanRepo, prNum)
}

// ComparisonSamplesRun returns the total evaluated samples for a Comparison.
func ComparisonSamplesRun(comp *v1alpha1.Comparison) int {
	if comp == nil {
		return 0
	}
	samplesRunTotal := 0
	totalPairs := 0
	for _, task := range comp.Status.Evals {
		totalPairs += task.Pairs
		if task.SamplesRun > 0 {
			samplesRunTotal += task.SamplesRun
		} else {
			samplesRunTotal += task.Pairs
		}
	}
	if samplesRunTotal == 0 && totalPairs > 0 {
		samplesRunTotal = totalPairs
	}
	return samplesRunTotal
}

// FormatCompletionTime formats a Comparison completion timestamp as an age string, or "—" if not set.
func FormatCompletionTime(t *metav1.Time) string {
	if t == nil || t.IsZero() {
		return "—"
	}
	return FormatAge(*t)
}

// ComparisonTableView is the view model for rendering the comparison table sub-template.
type ComparisonTableView struct {
	Evals          []ComparisonEvalRow
	HasTokens      bool
	HasLatency     bool
	HasCost        bool
	HasAffinity    bool
	Metric         MetricFilter
	BaselineLabel  string
	CandidateLabel string
	BaselineModel  string
	CandidateModel string
	ModelsDiffer   bool
}

// ComparisonEvalRow represents a single eval row in the PR-comment table.
type ComparisonEvalRow struct {
	ID            string               `json:"id"`
	EvalSet       string               `json:"evalSet,omitempty"`
	BaseRate      string               `json:"-"` // e.g. "0.61"
	CandRate      string               `json:"-"` // e.g. "0.84"
	Delta         string               `json:"-"` // e.g. "+0.23"
	HasCI         bool                 `json:"-"`
	CILeftPx      float64              `json:"-"`
	CIWidthPx     float64              `json:"-"`
	CIDotPx       float64              `json:"-"`
	CILabel       string               `json:"-"`                       // e.g. "[+0.11, +0.35]"
	StatusClass   string               `json:"-"`                       // good, bad, warn, neutral, pending
	Label         string               `json:"label,omitempty"`         // improved, regressed, unchanged, inconclusive, running, new
	CandidateOnly bool                 `json:"candidateOnly,omitempty"` // true when eval exists only in the candidate Run (not in baseline)
	Pairs         int                  `json:"pairs,omitempty"`
	Wins          int                  `json:"wins,omitempty"`
	Losses        int                  `json:"losses,omitempty"`
	Ties          int                  `json:"ties,omitempty"`
	PImprovement  *float64             `json:"pImprovement,omitempty"`
	DroppedCand   int                  `json:"droppedCandidate,omitempty"`
	DroppedBase   int                  `json:"droppedBaseline,omitempty"`
	SamplesRun    int                  `json:"samplesRun,omitempty"`
	Decision      string               `json:"decision,omitempty"`
	SuggestedNext int                  `json:"suggestedNext,omitempty"`
	Tokens        *v1alpha1.EvalTokens `json:"tokens,omitempty"`
	Affinity      string               `json:"affinity,omitempty"` // always, matched, unmatched
	LatencyStr    string               `json:"-"`
	CostStr       string               `json:"-"`
	CostSource    v1alpha1.CostSource  `json:"costSource,omitempty"`
	CostTooltip   string               `json:"-"`

	// Multi-metric comparison fields
	BaseLatencyStr  string `json:"-"` // e.g. "8.50s / 12.00s"
	CandLatencyStr  string `json:"-"` // e.g. "6.01s / 9.78s"
	DeltaLatencyStr string `json:"-"` // e.g. "-2.49s"

	BaseTokensStr  string `json:"-"` // e.g. "3200"
	CandTokensStr  string `json:"-"` // e.g. "4399"
	DeltaTokensStr string `json:"-"` // e.g. "+1199"

	BaseCostStr     string `json:"-"` // e.g. "$0.0010"
	BaseCostTooltip string `json:"-"`
	CandCostStr     string `json:"-"` // e.g. "$0.0013"
	CandCostTooltip string `json:"-"`
	DeltaCostStr    string `json:"-"`                              // e.g. "+$0.0003"
	BaseSamplesLink string `json:"baseSamplesLink,omitempty"`      // link to baseline task samples list
	CandSamplesLink string `json:"candidateSamplesLink,omitempty"` // link to candidate task samples list

	BaseRateValue      *float64                          `json:"baseRate,omitempty"`
	CandidateRateValue *float64                          `json:"candidateRate,omitempty"`
	DeltaValue         *float64                          `json:"delta,omitempty"`
	DeltaCI            *v1alpha1.DeltaConfidenceInterval `json:"deltaCI,omitempty"`
	CostUSD            *float64                          `json:"costUSD,omitempty"`
	ZeroOverlap        bool                              `json:"-"`
	CandidateOutcome   stats.CandidateOnlyOutcome        `json:"-"`

	BaseExpectedFail      bool `json:"baseExpectedFail,omitempty"`
	CandidateExpectedFail bool `json:"candidateExpectedFail,omitempty"`
	RedToGreen            bool `json:"redToGreen,omitempty"`
}

// FormatCostTooltip returns a human-readable tooltip describing the cost provenance.
func FormatCostTooltip(source v1alpha1.CostSource) string {
	switch source {
	case v1alpha1.CostSourceDefault:
		return "default prices"
	case v1alpha1.CostSourceConfigMap:
		return "configmap prices"
	default:
		return ""
	}
}

// FormatCostUSD formats a USD amount for display in the UI.
// Amounts of at least $0.01 use two decimal places (e.g. "$0.14", "$1.25");
// smaller positive amounts use four decimal places (e.g. "$0.0013") or "<$0.0001".
func FormatCostUSD(costUSD float64) string {
	if costUSD <= 0 {
		return "$0.00"
	}
	if costUSD < 0.00005 {
		return "<$0.0001"
	}
	if costUSD < 0.00995 {
		return fmt.Sprintf("$%.4f", costUSD)
	}
	return fmt.Sprintf("$%.2f", costUSD)
}

func validCostUSD(costUSD *float64) (float64, bool) {
	if costUSD == nil || math.IsNaN(*costUSD) || math.IsInf(*costUSD, 0) || *costUSD < 0 {
		return 0, false
	}
	return *costUSD, true
}

// mergeCostSource combines two cost provenance values. If either uses built-in
// default prices, default takes precedence so users know fallback prices contributed.
func mergeCostSource(current, next v1alpha1.CostSource) v1alpha1.CostSource {
	if current == v1alpha1.CostSourceDefault || next == v1alpha1.CostSourceDefault {
		return v1alpha1.CostSourceDefault
	}
	if current == v1alpha1.CostSourceConfigMap || next == v1alpha1.CostSourceConfigMap {
		return v1alpha1.CostSourceConfigMap
	}
	return ""
}

// resolveRunCost returns the recorded USD cost and provenance for a Run,
// preferring Run.Status.CostUSD and falling back to summing EvalStatus.CostUSD.
func resolveRunCost(run *v1alpha1.Run) (float64, v1alpha1.CostSource, bool) {
	if run == nil {
		return 0, "", false
	}
	var costSource v1alpha1.CostSource
	var evalSum float64
	hasEvalCost := false
	for index := range run.Status.Evals {
		evalStatus := &run.Status.Evals[index]
		if evalCost, ok := validCostUSD(evalStatus.CostUSD); ok {
			evalSum += evalCost
			hasEvalCost = true
			costSource = mergeCostSource(costSource, evalStatus.CostSource)
		}
	}
	if runCost, ok := validCostUSD(run.Status.CostUSD); ok {
		return runCost, costSource, true
	}
	if hasEvalCost {
		return evalSum, costSource, true
	}
	return 0, "", false
}

// ComparisonRows maps a Comparison resource into a slice of ComparisonEvalRow
// suitable for rendering in both HTML sub-templates and Markdown comments.
func ComparisonRows(comp *v1alpha1.Comparison) []ComparisonEvalRow {
	return ComparisonRowsWithRuns(comp, nil, nil, RepoRef{}, "")
}

// evalSamplesLink builds a repo-scoped or legacy eval samples URL when runName is known.
func evalSamplesLink(ref RepoRef, namespace, runName, evalID, linkNS string) string {
	if runName == "" {
		return ""
	}
	if ref.Host != "" {
		return repoLink(ref, fmt.Sprintf("/runs/%s/evals/%s/samples", runName, url.PathEscape(evalID)), linkNS)
	}
	return BuildEvalSamplesListLink(namespace, runName, evalID)
}

// candidateOnlyEvalLabel maps an unpaired candidate eval's phase to a "new" chip label and CSS class
// so HTML and Markdown tables distinguish it from paired statistical labels.
func candidateOnlyEvalLabel(phase v1alpha1.EvalPhase) (string, string) {
	switch phase {
	case v1alpha1.EvalPhaseRunning:
		return "new (running)", "pending"
	case v1alpha1.EvalPhasePending:
		return "new (pending)", "neutral"
	case v1alpha1.EvalPhaseFailed:
		return "new (failed)", "bad"
	case v1alpha1.EvalPhaseSkipped:
		return "new (skipped)", "neutral"
	case v1alpha1.EvalPhaseCompleted, "":
		return "new", "neutral"
	default:
		return fmt.Sprintf("new (%s)", strings.ToLower(string(phase))), "neutral"
	}
}

// candidateOnlyEvalRow projects a candidate-only EvalStatus into a comparison row with empty baseline/delta
// fields so new evals remain visible without affecting paired verdict or delta calculations.
func candidateOnlyEvalRow(eval v1alpha1.EvalStatus, candidateRunName, namespace string, ref RepoRef, linkNS string) ComparisonEvalRow {
	candidateRate := "—"
	rate := evalRate(eval)
	if rate != nil {
		candidateRate = fmt.Sprintf("%.2f", *rate)
	}
	samplesRun := eval.Samples
	if samplesRun == 0 {
		samplesRun = eval.SamplesDone
	}
	var candidateLink string
	if rate != nil || eval.LogPath != "" || countValidEvalArtifacts(eval.Artifacts) > 0 {
		candidateLink = evalSamplesLink(ref, namespace, candidateRunName, eval.ID, linkNS)
	}
	var latencyStr, candidateTokensStr, costStr, costTooltip string
	if eval.Latency != nil && (eval.Latency.P50 > 0 || eval.Latency.P95 > 0) {
		latencyStr = fmt.Sprintf("%.2fs / %.2fs", eval.Latency.P50, eval.Latency.P95)
	}
	if eval.Tokens != nil {
		candidateTokensStr = fmt.Sprintf("%d", eval.Tokens.Total)
	}
	if eval.CostUSD != nil {
		costStr = fmt.Sprintf("$%.4f", *eval.CostUSD)
		costTooltip = FormatCostTooltip(eval.CostSource)
	}
	label, statusClass := candidateOnlyEvalLabel(eval.Phase)
	return ComparisonEvalRow{
		ID:              eval.ID,
		EvalSet:         eval.EvalSet,
		BaseRate:        "—",
		CandRate:        candidateRate,
		Delta:           "—",
		CILabel:         "—",
		StatusClass:     statusClass,
		Label:           label,
		CandidateOnly:   true,
		SamplesRun:      samplesRun,
		Tokens:          eval.Tokens,
		LatencyStr:      latencyStr,
		CostStr:         costStr,
		CostSource:      eval.CostSource,
		CostTooltip:     costTooltip,
		CandLatencyStr:  latencyStr,
		CandTokensStr:   candidateTokensStr,
		CandCostStr:     costStr,
		CandCostTooltip: costTooltip,
		CandSamplesLink: candidateLink,

		CandidateRateValue: rate,
		CostUSD:            eval.CostUSD,
		CandidateOutcome:   stats.ClassifyCandidateOnlyEval(string(eval.Phase), rate, eval.ErrorSamples),
	}
}

// baselineEvalSet collects eval IDs known to exist in baseRun and reports whether baseline discovery
// has enough information to identify candidate-only evals without mislabeling missing or pending runs.
func baselineEvalSet(baseRun *v1alpha1.Run) (map[string]bool, bool) {
	if baseRun == nil {
		return nil, false
	}
	known := make(map[string]bool, len(baseRun.Status.Evals)+len(baseRun.Spec.Evals))
	for _, eval := range baseRun.Status.Evals {
		known[eval.ID] = true
	}
	for _, id := range baseRun.Spec.Evals {
		known[id] = true
	}
	if baseRun.Status.Discovery != nil {
		for _, id := range baseRun.Status.Discovery.EvalIDs {
			known[id] = true
		}
	}
	if len(known) > 0 {
		return known, true
	}
	discovered := baseRun.Status.Discovery != nil ||
		baseRun.Status.Phase == v1alpha1.RunPhaseDiscovered ||
		baseRun.Status.Phase == v1alpha1.RunPhaseRunning ||
		baseRun.Status.Phase == v1alpha1.RunPhaseCompleted
	return known, discovered
}

func comparisonAllowedEvals(comparison *v1alpha1.Comparison) map[string]bool {
	if comparison == nil || len(comparison.Spec.Evals) == 0 {
		return nil
	}
	allowed := make(map[string]bool, len(comparison.Spec.Evals))
	for _, id := range comparison.Spec.Evals {
		allowed[id] = true
	}
	return allowed
}

// candidateOnlyEvalRows returns rows for evals present only in candRun (absent from comp.Status.Evals
// and baseRun, and filtered by comp.Spec.Evals when non-empty).
func candidateOnlyEvalRows(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run, candidateRunName string, seen map[string]bool, ref RepoRef, linkNS string) []ComparisonEvalRow {
	if candRun == nil {
		return nil
	}
	baselineKnown, baselineReady := baselineEvalSet(baseRun)
	if !baselineReady {
		return nil
	}
	allowedEvals := comparisonAllowedEvals(comp)
	namespace := comp.Namespace
	if namespace == "" {
		namespace = candRun.Namespace
	}
	var rows []ComparisonEvalRow
	for _, candidateEval := range candRun.Status.Evals {
		if seen[candidateEval.ID] || baselineKnown[candidateEval.ID] {
			continue
		}
		if allowedEvals != nil && !allowedEvals[candidateEval.ID] {
			continue
		}
		seen[candidateEval.ID] = true
		rows = append(rows, candidateOnlyEvalRow(candidateEval, candidateRunName, namespace, ref, linkNS))
	}
	return rows
}

func manifestEvalSet(manifest *v1alpha1.Manifest) map[string]bool {
	ids := make(map[string]bool, len(manifest.Evals))
	for _, eval := range manifest.Evals {
		if eval.ID != "" {
			ids[eval.ID] = true
		}
	}
	return ids
}

// applyComparisonManifestNewEvals reconciles view's candidate-only new evals against the full
// normalized baseline and candidate manifests. Any CandidateOnly row present in baselineManifest (which
// can happen when Run.Status.Discovery.EvalIDs was capped at 50) is removed, and candidate-only
// eval IDs absent from the comparison table are recorded in view.UnrunNewEvals.
func applyComparisonManifestNewEvals(comparison *v1alpha1.Comparison, baselineManifest, candidateManifest *v1alpha1.Manifest, view *ComparisonDetailView) {
	if comparison == nil || baselineManifest == nil || candidateManifest == nil || view == nil {
		return
	}
	baselineIDs := manifestEvalSet(baselineManifest)
	allowedEvals := comparisonAllowedEvals(comparison)
	recordedCandidateOnly := make(map[string]bool)
	for _, evalStatus := range comparison.Status.Evals {
		if evalStatus.CandidateOnly {
			recordedCandidateOnly[evalStatus.ID] = true
		}
	}

	filteredRows := view.Evals[:0]
	pairedOrExecuted := make(map[string]bool, len(view.Evals))
	executedNewCount := 0
	for _, row := range view.Evals {
		if row.CandidateOnly && baselineIDs[row.ID] && !recordedCandidateOnly[row.ID] {
			continue
		}
		filteredRows = append(filteredRows, row)
		pairedOrExecuted[row.ID] = true
		if row.CandidateOnly && !baselineIDs[row.ID] {
			executedNewCount++
		}
	}
	view.Evals = filteredRows
	view.NewEvalsCount = executedNewCount
	view.CandidateSummary = applyZeroOverlapCandidateSummary(comparison, view.Evals)

	var unrun []string
	for id := range manifestEvalSet(candidateManifest) {
		if baselineIDs[id] || pairedOrExecuted[id] || (allowedEvals != nil && !allowedEvals[id]) {
			continue
		}
		unrun = append(unrun, id)
	}
	sort.Strings(unrun)

	view.UnrunNewEvals = unrun
	view.DiscoveredNewEvalsCount = executedNewCount + len(unrun)
	view.EvidenceSummary = buildComparisonEvidenceSummary(view)
}

// candidateOnlyEvalRowFromStatus projects a persisted CandidateOnly ComparisonEvalStatus into a
// table row, backfilling missing fields (and error counts/links) from candidateEval when present.
func candidateOnlyEvalRowFromStatus(
	evalStatus v1alpha1.ComparisonEvalStatus, candidateEval v1alpha1.EvalStatus, hasCandidateEval bool,
	candidateRunName, namespace string, repoRef RepoRef, linkNamespace string,
) ComparisonEvalRow {
	eval := v1alpha1.EvalStatus{
		ID: evalStatus.ID, Phase: evalStatus.CandidatePhase, SuccessRate: evalStatus.CandidateRate,
		Samples: evalStatus.SamplesRun, Tokens: evalStatus.Tokens, Latency: evalStatus.Latency,
		CostUSD: evalStatus.CostUSD, CostSource: evalStatus.CostSource,
	}
	if hasCandidateEval {
		eval.EvalSet = candidateEval.EvalSet
		eval.Phase = cmp.Or(eval.Phase, candidateEval.Phase)
		eval.SuccessRate = cmp.Or(eval.SuccessRate, evalRate(candidateEval))
		eval.Samples = cmp.Or(eval.Samples, candidateEval.Samples)
		eval.SamplesDone = candidateEval.SamplesDone
		eval.Tokens = cmp.Or(eval.Tokens, candidateEval.Tokens)
		eval.Latency = cmp.Or(eval.Latency, candidateEval.Latency)
		eval.CostUSD = cmp.Or(eval.CostUSD, candidateEval.CostUSD)
		eval.CostSource = cmp.Or(eval.CostSource, candidateEval.CostSource)
		eval.ErrorSamples = candidateEval.ErrorSamples
		eval.LogPath, eval.Artifacts = candidateEval.LogPath, candidateEval.Artifacts
	}
	row := candidateOnlyEvalRow(eval, candidateRunName, namespace, repoRef, linkNamespace)
	row.Affinity = evalStatus.Affinity
	return row
}

// ComparisonRowsWithRuns maps a Comparison resource and resolves eval latency,
// tokens, and cost from the candidate and baseline Runs when available.
// When ref has a non-empty Host, eval sample links use repoLink with linkNS.
func ComparisonRowsWithRuns(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run, ref RepoRef, linkNS string) []ComparisonEvalRow {
	if comp == nil {
		return nil
	}

	candEvals := make(map[string]v1alpha1.EvalStatus)
	if candRun != nil {
		for _, t := range candRun.Status.Evals {
			candEvals[t.ID] = t
		}
	}
	baseEvals := make(map[string]v1alpha1.EvalStatus)
	if baseRun != nil {
		for _, t := range baseRun.Status.Evals {
			baseEvals[t.ID] = t
		}
	}

	baseRunName := comp.EffectiveBaselineRun()
	if baseRunName == "" && baseRun != nil {
		baseRunName = baseRun.Name
	}
	candRunName := comp.Spec.Candidate.Run
	if candRunName == "" && candRun != nil {
		candRunName = candRun.Name
	}

	seen := make(map[string]bool, len(comp.Status.Evals))
	rows := make([]ComparisonEvalRow, 0, len(comp.Status.Evals))
	for _, task := range comp.Status.Evals {
		seen[task.ID] = true
		if task.CandidateOnly {
			candEval, hasCandEval := candEvals[task.ID]
			rows = append(rows, candidateOnlyEvalRowFromStatus(task, candEval, hasCandEval, candRunName, comp.Namespace, ref, linkNS))
			continue
		}
		leftPx, widthPx, dotPx, hasCI := CalculateComparisonBarGeometry(task.Delta, task.DeltaCI, 340.0)

		baseRate := "—"
		var baseLink string
		if task.BaseRate != nil {
			baseRate = fmt.Sprintf("%.2f", *task.BaseRate)
			baseLink = evalSamplesLink(ref, comp.Namespace, baseRunName, task.ID, linkNS)
		}

		candRate := "—"
		var candLink string
		if candRunName != "" && (task.CandidateRate != nil || task.SamplesRun > 0 || task.Pairs > 0) {
			if task.CandidateRate != nil {
				candRate = fmt.Sprintf("%.2f", *task.CandidateRate)
			}
			candLink = evalSamplesLink(ref, comp.Namespace, candRunName, task.ID, linkNS)
		} else if task.CandidateRate != nil {
			candRate = fmt.Sprintf("%.2f", *task.CandidateRate)
		}

		deltaStr := "—"
		if task.Delta != nil {
			deltaStr = fmt.Sprintf("%+.2f", *task.Delta)
		}

		ciLabel := "—"
		if task.DeltaCI != nil {
			ciLabel = fmt.Sprintf("[%+.2f, %+.2f]", task.DeltaCI.Lower, task.DeltaCI.Upper)
		}

		affinity := task.Affinity
		if affinity == "" && comp.Status.Affinity != nil {
			affinity = "always"
		}

		// Latency resolution
		candLat := task.Latency
		if candLat == nil {
			if ct, ok := candEvals[task.ID]; ok && ct.Latency != nil {
				candLat = ct.Latency
			}
		}
		var baseLat *v1alpha1.EvalLatency
		if bt, ok := baseEvals[task.ID]; ok && bt.Latency != nil {
			baseLat = bt.Latency
		}

		var latStr, baseLatStr, candLatStr, deltaLatStr string
		if candLat != nil && (candLat.P50 > 0 || candLat.P95 > 0) {
			candLatStr = fmt.Sprintf("%.2fs / %.2fs", candLat.P50, candLat.P95)
			latStr = candLatStr
		}
		if baseLat != nil && (baseLat.P50 > 0 || baseLat.P95 > 0) {
			baseLatStr = fmt.Sprintf("%.2fs / %.2fs", baseLat.P50, baseLat.P95)
		}
		if candLat != nil && baseLat != nil && candLat.P50 > 0 && baseLat.P50 > 0 {
			diff := candLat.P50 - baseLat.P50
			deltaLatStr = fmt.Sprintf("%+.2fs", diff)
		}

		// Tokens resolution
		tokens := task.Tokens
		if tokens == nil {
			if ct, ok := candEvals[task.ID]; ok && ct.Tokens != nil {
				tokens = ct.Tokens
			}
		}
		var baseTokens *v1alpha1.EvalTokens
		if bt, ok := baseEvals[task.ID]; ok && bt.Tokens != nil {
			baseTokens = bt.Tokens
		}

		var baseTokStr, candTokStr, deltaTokStr string
		if tokens != nil {
			candTokStr = fmt.Sprintf("%d", tokens.Total)
		}
		if baseTokens != nil {
			baseTokStr = fmt.Sprintf("%d", baseTokens.Total)
		}
		if tokens != nil && baseTokens != nil {
			diff := tokens.Total - baseTokens.Total
			deltaTokStr = fmt.Sprintf("%+d", diff)
		}

		// Cost resolution
		costUSD := task.CostUSD
		costSource := task.CostSource
		var candCostSource v1alpha1.CostSource
		if ct, ok := candEvals[task.ID]; ok {
			if costUSD == nil && ct.CostUSD != nil {
				costUSD = ct.CostUSD
			}
			candCostSource = ct.CostSource
		}
		if candCostSource == "" {
			candCostSource = costSource
		}
		if costSource == "" {
			costSource = candCostSource
		}

		var baseCostUSD *float64
		var baseCostSource v1alpha1.CostSource
		if bt, ok := baseEvals[task.ID]; ok {
			if bt.CostUSD != nil {
				baseCostUSD = bt.CostUSD
			}
			baseCostSource = bt.CostSource
		}

		var costStr, baseCostStr, candCostStr, deltaCostStr string
		var costTooltip, baseCostTooltip, candCostTooltip string
		if costUSD != nil {
			candCostStr = fmt.Sprintf("$%.4f", *costUSD)
			costStr = candCostStr
			costTooltip = FormatCostTooltip(costSource)
			candCostTooltip = FormatCostTooltip(candCostSource)
		}
		if baseCostUSD != nil {
			baseCostStr = fmt.Sprintf("$%.4f", *baseCostUSD)
			baseCostTooltip = FormatCostTooltip(baseCostSource)
		}
		if costUSD != nil && baseCostUSD != nil {
			diff := *costUSD - *baseCostUSD
			if diff > 0 {
				deltaCostStr = fmt.Sprintf("+$%.4f", diff)
			} else if diff < 0 {
				deltaCostStr = fmt.Sprintf("-$%.4f", -diff)
			} else {
				deltaCostStr = "$0.0000"
			}
		}

		baseExpectedFail := baseEvals[task.ID].ExpectedFail
		candidateEval := candEvals[task.ID]
		candidateExpectedFail := candidateEval.ExpectedFail
		redToGreen := task.Label != v1alpha1.ComparisonEvalLabelSkipped &&
			task.Label != v1alpha1.ComparisonEvalLabelRunning &&
			isRedToGreenEval(baseExpectedFail, candidateExpectedFail, task.BaseRate, task.CandidateRate, candidateEval.Phase, candidateEval.ErrorSamples)

		rows = append(rows, ComparisonEvalRow{
			ID:              task.ID,
			EvalSet:         cmp.Or(candEvals[task.ID].EvalSet, baseEvals[task.ID].EvalSet),
			BaseRate:        baseRate,
			CandRate:        candRate,
			Delta:           deltaStr,
			HasCI:           hasCI,
			CILeftPx:        leftPx,
			CIWidthPx:       widthPx,
			CIDotPx:         dotPx,
			CILabel:         ciLabel,
			StatusClass:     labelStatusClass(task.Label),
			Label:           string(task.Label),
			Pairs:           task.Pairs,
			Wins:            task.Wins,
			Losses:          task.Losses,
			Ties:            task.Ties,
			PImprovement:    task.PImprovement,
			DroppedCand:     task.Dropped.Candidate,
			DroppedBase:     task.Dropped.Baseline,
			SamplesRun:      task.SamplesRun,
			Decision:        string(task.Decision),
			SuggestedNext:   task.SuggestedNext,
			Tokens:          tokens,
			Affinity:        affinity,
			LatencyStr:      latStr,
			CostStr:         costStr,
			CostSource:      costSource,
			CostTooltip:     costTooltip,
			BaseLatencyStr:  baseLatStr,
			CandLatencyStr:  candLatStr,
			DeltaLatencyStr: deltaLatStr,
			BaseTokensStr:   baseTokStr,
			CandTokensStr:   candTokStr,
			DeltaTokensStr:  deltaTokStr,
			BaseCostStr:     baseCostStr,
			BaseCostTooltip: baseCostTooltip,
			CandCostStr:     candCostStr,
			CandCostTooltip: candCostTooltip,
			DeltaCostStr:    deltaCostStr,
			BaseSamplesLink: baseLink,
			CandSamplesLink: candLink,

			BaseRateValue:      task.BaseRate,
			CandidateRateValue: task.CandidateRate,
			DeltaValue:         task.Delta,
			DeltaCI:            task.DeltaCI,
			CostUSD:            costUSD,

			BaseExpectedFail:      baseExpectedFail,
			CandidateExpectedFail: candidateExpectedFail,
			RedToGreen:            redToGreen,
		})
	}
	return append(rows, candidateOnlyEvalRows(comp, baseRun, candRun, candRunName, seen, ref, linkNS)...)
}

// isRedToGreenEval reports whether an eval flipped from expectedFail on a non-passing baseline
// to a completed, error-free, passing candidate without expectedFail.
func isRedToGreenEval(baseExpectedFail, candidateExpectedFail bool, baseRate, candidateRate *float64, candidatePhase v1alpha1.EvalPhase, candidateErrorSamples int) bool {
	if !baseExpectedFail || candidateExpectedFail || candidateErrorSamples > 0 {
		return false
	}
	if candidatePhase != "" && candidatePhase != v1alpha1.EvalPhaseCompleted {
		return false
	}
	if baseRate == nil || candidateRate == nil {
		return false
	}
	return *baseRate < 1.0-1e-9 && *candidateRate >= 1.0-1e-9
}

// ComparisonSummaryData holds aggregate summary, headline, and footer data for a Comparison.
type ComparisonSummaryData struct {
	Headline         string // e.g. "05ce4d8 vs a81d0c4 · P(improvement) = 0.98" or "neon vs gemini-3.8-flash (a81d0c4) · P(improvement) = 0.98"
	PImprovement     string // e.g. "0.98" or "—"
	BaseRun          string // e.g. "docs-eval-base-05ce4d8"
	BaseCommit       string // full commit SHA or empty
	BaseCommitShort  string // e.g. "a81d0c4" or ""
	CandRun          string // e.g. "docs-eval-cand-05ce4d8"
	CandCommit       string // full commit SHA or empty
	CandCommitShort  string // e.g. "05ce4d8" or ""
	BaselineModel    string
	CandidateModel   string
	ModelsDiffer     bool
	IsPRComparison   bool
	BaselineLabel    string
	CandidateLabel   string
	TotalSamples     int
	TotalPairs       int
	TotalDroppedCand int
	TotalDroppedBase int
	CostUSD          *float64
	PossibleSamples  int
	SamplesSummary   string // e.g. "96 run · 48 paired" or "$4.10 spent, 96 of 3,200 possible samples"
	BaseSummary      string // e.g. "commit a81d0c4 (docs-eval-base-05ce4d8)"
	CandSummary      string // e.g. "commit 05ce4d8 (docs-eval-cand-05ce4d8)"
	AffinityMatched  int
	HasAffinity      bool

	FallbackBaseline      *v1alpha1.ComparisonFallbackBaselineStatus
	FallbackBaselineLabel string // e.g. "nearest baseline a81d0c4"

	// Delta metrics between candidate and baseline
	CostPerSampleDelta string // e.g. "cost per sample −61%"
	P50LatencyDelta    string // e.g. "p50 latency −38%"
	FooterMetricsDelta string // e.g. "cost per sample −61% · p50 latency −38%"
}

func comparisonRunModels(baseRun, candRun *v1alpha1.Run) (baselineModel, candidateModel string, modelsDiffer bool) {
	if baseRun != nil {
		baselineModel = strings.TrimSpace(baseRun.Spec.Model)
	}
	if candRun != nil {
		candidateModel = strings.TrimSpace(candRun.Spec.Model)
	}
	modelsDiffer = baselineModel != "" && candidateModel != "" && baselineModel != candidateModel
	return baselineModel, candidateModel, modelsDiffer
}

func comparisonColumnLabels(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run) (baselineLabel, candidateLabel, baselineModel, candidateModel string, modelsDiffer, isPR bool) {
	baselineModel, candidateModel, modelsDiffer = comparisonRunModels(baseRun, candRun)
	if comp != nil && (comp.Spec.PullRequest != nil || strings.TrimSpace(comp.Labels["evalrunner.gke-labs.dev/pr"]) != "") {
		isPR = true
	}
	if !isPR && candRun != nil && strings.TrimSpace(candRun.Labels["evalrunner.gke-labs.dev/pr"]) != "" {
		isPR = true
	}
	baselineLabel = "baseline"
	if comp != nil && comp.Status.FallbackBaseline != nil && comp.Status.FallbackBaseline.Run != "" {
		baselineLabel = "nearest baseline"
	}
	candidateLabel = "candidate"
	if isPR && !modelsDiffer {
		candidateLabel = "this PR"
	}
	return baselineLabel, candidateLabel, baselineModel, candidateModel, modelsDiffer, isPR
}

// ComparisonSummary computes aggregate headline and footer strings for a Comparison.
// Optional Run resources (baseRun, candRun) can be passed to provide commit hashes
// and total sample counts. If omitted or nil, the summary falls back to the Run names
// and task counts in the Comparison spec and status.
func ComparisonSummary(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run) ComparisonSummaryData {
	if comp == nil {
		return ComparisonSummaryData{
			PImprovement:   "—",
			BaselineLabel:  "baseline",
			CandidateLabel: "candidate",
		}
	}

	effectiveBaseRunName := comp.EffectiveBaselineRun()
	// Match by name if possible in case caller passed them in reverse order
	if baseRun != nil && candRun != nil {
		if effectiveBaseRunName != "" && comp.Spec.Candidate.Run != "" {
			if baseRun.Name == comp.Spec.Candidate.Run && candRun.Name == effectiveBaseRunName {
				baseRun, candRun = candRun, baseRun
			}
		}
	}

	baselineLabel, candidateLabel, baselineModel, candidateModel, modelsDiffer, isPR := comparisonColumnLabels(comp, baseRun, candRun)

	baseCommit := ""
	candCommit := ""
	baseTotalSamples := 0
	candTotalSamples := 0

	if baseRun != nil {
		baseCommit = baseRun.Spec.Repo.Commit
		if baseRun.Status.Summary != nil {
			baseTotalSamples = baseRun.Status.Summary.TotalSamples
		}
	}
	if baseCommit == "" && comp.Status.FallbackBaseline != nil {
		baseCommit = comp.Status.FallbackBaseline.Commit
	}

	if candRun != nil {
		candCommit = candRun.Spec.Repo.Commit
		if candRun.Status.Summary != nil {
			candTotalSamples = candRun.Status.Summary.TotalSamples
		}
	}

	totalPairs := 0
	totalDroppedCand := 0
	totalDroppedBase := 0
	for _, task := range comp.Status.Evals {
		totalPairs += task.Pairs
		totalDroppedCand += task.Dropped.Candidate
		totalDroppedBase += task.Dropped.Baseline
	}

	totalSamples := baseTotalSamples + candTotalSamples
	if totalSamples == 0 {
		totalSamples = (totalPairs + totalDroppedCand) + (totalPairs + totalDroppedBase)
	}
	if totalSamples == 0 {
		totalSamples = ComparisonSamplesRun(comp)
	}

	pImpStr := "—"
	if comp.Status.PImprovement != nil {
		pImpStr = fmt.Sprintf("%.2f", *comp.Status.PImprovement)
	}

	candCommitShort := ShortCommit(candCommit)
	baseCommitShort := ShortCommit(baseCommit)

	candRef := candCommitShort
	if candRef == "" && candRun != nil && candRun.Name != "" {
		candRef = candRun.Name
	}
	if candRef == "" {
		candRef = comp.Spec.Candidate.Run
	}

	baseRef := baseCommitShort
	if baseRef == "" && baseRun != nil && baseRun.Name != "" {
		baseRef = baseRun.Name
	}
	if baseRef == "" {
		baseRef = effectiveBaseRunName
	}

	var fallbackBaseline *v1alpha1.ComparisonFallbackBaselineStatus
	var fallbackBaselineLabel string
	if comp.Status.FallbackBaseline != nil && comp.Status.FallbackBaseline.Run != "" {
		fallbackBaseline = comp.Status.FallbackBaseline.DeepCopy()
		if fallbackBaseline.Commit == "" && baseCommit != "" {
			fallbackBaseline.Commit = baseCommit
		}
		fallbackBaselineLabel = fallbackBaseline.Label()
	}

	headlineParts := make([]string, 0, 2)
	if modelsDiffer {
		baseDisplay := baseCommitShort
		if fallbackBaselineLabel != "" {
			baseDisplay = fallbackBaselineLabel
		}
		switch {
		case candCommitShort != "" && candCommitShort == baseCommitShort && fallbackBaselineLabel == "":
			headlineParts = append(headlineParts, fmt.Sprintf("%s vs %s (%s)", candidateModel, baselineModel, candCommitShort))
		case candCommitShort != "" && baseDisplay != "":
			headlineParts = append(headlineParts, fmt.Sprintf("%s (%s) vs %s (%s)", candidateModel, candCommitShort, baselineModel, baseDisplay))
		default:
			headlineParts = append(headlineParts, fmt.Sprintf("%s vs %s", candidateModel, baselineModel))
		}
	} else if candRef != "" || baseRef != "" {
		baseDisplay := baseRef
		if fallbackBaselineLabel != "" {
			baseDisplay = fallbackBaselineLabel
		}
		headlineParts = append(headlineParts, fmt.Sprintf("%s vs %s", candRef, baseDisplay))
	}
	if comp.Status.PImprovement != nil {
		headlineParts = append(headlineParts, fmt.Sprintf("P(improvement) = %.2f", *comp.Status.PImprovement))
	}
	headline := strings.Join(headlineParts, " · ")

	costUSD := comp.Status.CostUSD
	possibleSamples := comp.Status.PossibleSamples

	var spentStr string
	if costUSD != nil {
		if anyDefaultCostSource(comp, candRun, baseRun) {
			spentStr = fmt.Sprintf("$%.2f spent (default prices)", *costUSD)
		} else {
			spentStr = fmt.Sprintf("$%.2f spent", *costUSD)
		}
	}

	samplesRunTotal := 0
	for _, task := range comp.Status.Evals {
		if task.SamplesRun > 0 {
			samplesRunTotal += task.SamplesRun
		} else {
			samplesRunTotal += task.Pairs
		}
	}
	if samplesRunTotal == 0 && totalPairs > 0 {
		samplesRunTotal = totalPairs
	}

	var samplesStr string
	if possibleSamples > 0 {
		samplesStr = fmt.Sprintf("%d of %d possible samples", samplesRunTotal, possibleSamples)
	} else {
		samplesStr = fmt.Sprintf("%d run · %d paired", totalSamples, totalPairs)
	}
	if totalDroppedCand > 0 || totalDroppedBase > 0 {
		samplesStr += fmt.Sprintf(" · dropped: %d cand, %d base", totalDroppedCand, totalDroppedBase)
	}

	var samplesSummary string
	if spentStr != "" {
		samplesSummary = fmt.Sprintf("%s, %s", spentStr, samplesStr)
	} else {
		samplesSummary = samplesStr
	}

	baseRunName := effectiveBaseRunName
	if baseRunName == "" && baseRun != nil {
		baseRunName = baseRun.Name
	}
	candRunName := comp.Spec.Candidate.Run
	if candRunName == "" && candRun != nil {
		candRunName = candRun.Name
	}

	baseSummary := baseRunName
	if fallbackBaselineLabel != "" {
		if baseRunName != "" {
			baseSummary = fmt.Sprintf("%s (%s)", fallbackBaselineLabel, baseRunName)
		} else {
			baseSummary = fallbackBaselineLabel
		}
	} else if baseCommitShort != "" {
		if baseSummary != "" {
			baseSummary = fmt.Sprintf("commit %s (%s)", baseCommitShort, baseSummary)
		} else {
			baseSummary = fmt.Sprintf("commit %s", baseCommitShort)
		}
	}

	candSummary := candRunName
	if candCommitShort != "" {
		if candSummary != "" {
			candSummary = fmt.Sprintf("commit %s (%s)", candCommitShort, candSummary)
		} else {
			candSummary = fmt.Sprintf("commit %s", candCommitShort)
		}
	}

	affinityMatched := 0
	hasAffinity := false
	if comp.Status.Summary != nil {
		affinityMatched = comp.Status.Summary.AffinityMatched
	}
	if comp.Status.Affinity != nil || affinityMatched > 0 {
		hasAffinity = true
	}

	// Cost per sample delta
	hasCandCost := false
	candCost := 0.0
	if candRun != nil && candRun.Status.CostUSD != nil {
		candCost = *candRun.Status.CostUSD
		hasCandCost = true
	} else if candRun != nil {
		for _, t := range candRun.Status.Evals {
			if t.CostUSD != nil {
				candCost += *t.CostUSD
				hasCandCost = true
			}
		}
	}

	hasBaseCost := false
	baseCost := 0.0
	if baseRun != nil && baseRun.Status.CostUSD != nil {
		baseCost = *baseRun.Status.CostUSD
		hasBaseCost = true
	} else if baseRun != nil {
		for _, t := range baseRun.Status.Evals {
			if t.CostUSD != nil {
				baseCost += *t.CostUSD
				hasBaseCost = true
			}
		}
	}

	candSamples := 0
	if candRun != nil && candRun.Status.Summary != nil && candRun.Status.Summary.TotalSamples > 0 {
		candSamples = candRun.Status.Summary.TotalSamples
	} else if candRun != nil {
		for _, t := range candRun.Status.Evals {
			if t.Samples > 0 {
				candSamples += t.Samples
			} else {
				candSamples += t.SamplesDone
			}
		}
	}
	if candSamples == 0 {
		candSamples = candTotalSamples
	}
	if candSamples == 0 {
		candSamples = totalPairs + totalDroppedCand
	}

	baseSamples := 0
	if baseRun != nil && baseRun.Status.Summary != nil && baseRun.Status.Summary.TotalSamples > 0 {
		baseSamples = baseRun.Status.Summary.TotalSamples
	} else if baseRun != nil {
		for _, t := range baseRun.Status.Evals {
			if t.Samples > 0 {
				baseSamples += t.Samples
			} else {
				baseSamples += t.SamplesDone
			}
		}
	}
	if baseSamples == 0 {
		baseSamples = baseTotalSamples
	}
	if baseSamples == 0 {
		baseSamples = totalPairs + totalDroppedBase
	}

	var costDeltaStr string
	if hasCandCost && hasBaseCost && candSamples > 0 && baseSamples > 0 {
		candPerSample := candCost / float64(candSamples)
		basePerSample := baseCost / float64(baseSamples)
		if basePerSample > 0 {
			diffPct := (candPerSample - basePerSample) / basePerSample * 100
			pctStr, _ := pooling.SignedFixed(diffPct, 0)
			costDeltaStr = fmt.Sprintf("cost per sample %s%%", pctStr)
		}
	}

	// P50 latency delta: mean of per-task p50 latencies over shared tasks reporting latency on both sides
	var latDeltaStr string
	if candRun != nil && baseRun != nil {
		candTaskLat := make(map[string]float64)
		for _, t := range candRun.Status.Evals {
			if t.Latency != nil && t.Latency.P50 > 0 {
				candTaskLat[t.ID] = t.Latency.P50
			}
		}
		var sumCand, sumBase float64
		count := 0
		for _, t := range baseRun.Status.Evals {
			if t.Latency != nil && t.Latency.P50 > 0 {
				if cLat, ok := candTaskLat[t.ID]; ok {
					sumCand += cLat
					sumBase += t.Latency.P50
					count++
				}
			}
		}
		if count > 0 {
			candMeanP50 := sumCand / float64(count)
			baseMeanP50 := sumBase / float64(count)
			if baseMeanP50 > 0 {
				diffPct := (candMeanP50 - baseMeanP50) / baseMeanP50 * 100
				pctStr, _ := pooling.SignedFixed(diffPct, 0)
				latDeltaStr = fmt.Sprintf("p50 latency %s%%", pctStr)
			}
		}
	}

	var footerMetricsDelta string
	if costDeltaStr != "" && latDeltaStr != "" {
		footerMetricsDelta = costDeltaStr + " · " + latDeltaStr
	} else if costDeltaStr != "" {
		footerMetricsDelta = costDeltaStr
	} else if latDeltaStr != "" {
		footerMetricsDelta = latDeltaStr
	}

	return ComparisonSummaryData{
		Headline:           headline,
		PImprovement:       pImpStr,
		BaseRun:            baseRunName,
		BaseCommit:         baseCommit,
		BaseCommitShort:    baseCommitShort,
		CandRun:            candRunName,
		CandCommit:         candCommit,
		CandCommitShort:    candCommitShort,
		BaselineModel:      baselineModel,
		CandidateModel:     candidateModel,
		ModelsDiffer:       modelsDiffer,
		IsPRComparison:     isPR,
		BaselineLabel:      baselineLabel,
		CandidateLabel:     candidateLabel,
		TotalSamples:       totalSamples,
		TotalPairs:         totalPairs,
		TotalDroppedCand:   totalDroppedCand,
		TotalDroppedBase:   totalDroppedBase,
		CostUSD:            costUSD,
		PossibleSamples:    possibleSamples,
		SamplesSummary:     samplesSummary,
		BaseSummary:        baseSummary,
		CandSummary:        candSummary,
		AffinityMatched:    affinityMatched,
		HasAffinity:        hasAffinity,
		CostPerSampleDelta: costDeltaStr,
		P50LatencyDelta:    latDeltaStr,
		FooterMetricsDelta: footerMetricsDelta,

		FallbackBaseline:      fallbackBaseline,
		FallbackBaselineLabel: fallbackBaselineLabel,
	}
}

func anyDefaultCostSource(comp *v1alpha1.Comparison, candRun, baseRun *v1alpha1.Run) bool {
	for _, task := range comp.Status.Evals {
		if task.CostSource == v1alpha1.CostSourceDefault {
			return true
		}
	}
	if candRun != nil {
		for _, task := range candRun.Status.Evals {
			if task.CostSource == v1alpha1.CostSourceDefault {
				return true
			}
		}
	}
	if baseRun != nil {
		for _, task := range baseRun.Status.Evals {
			if task.CostSource == v1alpha1.CostSourceDefault {
				return true
			}
		}
	}
	return false
}

// ComparisonBatchRow represents a single batch execution row in the comparison detail view.
type ComparisonBatchRow struct {
	Index        int                      `json:"index"`
	Phase        v1alpha1.ComparisonPhase `json:"phase,omitempty"`
	PhaseChip    string                   `json:"-"`                     // e.g. "good", "pending", "bad", "neutral"
	SampleRange  string                   `json:"sampleRange,omitempty"` // e.g. "1-8" or "—"
	CandidateRun string                   `json:"candidateRun,omitempty"`
	BaselineRun  string                   `json:"baselineRun,omitempty"`
}

// ComparisonBatches extracts structured batch rows from a Comparison status.
func ComparisonBatches(comp *v1alpha1.Comparison) []ComparisonBatchRow {
	if comp == nil {
		return nil
	}
	var batchRows []ComparisonBatchRow
	for _, b := range comp.Status.Batches {
		sr := "—"
		if b.SampleRange != nil {
			sr = fmt.Sprintf("%d-%d", b.SampleRange.Start, b.SampleRange.End)
		}
		batchRows = append(batchRows, ComparisonBatchRow{
			Index:        b.Index,
			Phase:        b.Phase,
			PhaseChip:    comparisonPhaseChipClass(b.Phase),
			SampleRange:  sr,
			CandidateRun: b.CandidateRun,
			BaselineRun:  b.BaselineRun,
		})
	}
	return batchRows
}

// ComparisonActionRow represents an actionable recommendation for a comparison eval.
type ComparisonActionRow struct {
	EvalID        string `json:"evalID"`
	SuggestedNext int    `json:"suggestedNext,omitempty"`
	ShowEvalID    bool   `json:"-"`
}

// ComparisonPullRequest extends PullRequestSpec with UI state and URL fields on ComparisonDetailView.
type ComparisonPullRequest struct {
	*v1alpha1.PullRequestSpec
	State string `json:"state,omitempty"`
	URL   string `json:"url,omitempty"`
}

// ComparisonActions returns structured action hints for inconclusive evals in a Comparison.
func ComparisonActions(comp *v1alpha1.Comparison) []ComparisonActionRow {
	if comp == nil {
		return nil
	}
	showEvalID := len(comp.Status.Evals) > 1
	var actions []ComparisonActionRow
	for _, eval := range comp.Status.Evals {
		if eval.Label == v1alpha1.ComparisonEvalLabelInconclusive && eval.SuggestedNext > 0 {
			actions = append(actions, ComparisonActionRow{
				EvalID:        eval.ID,
				SuggestedNext: eval.SuggestedNext,
				ShowEvalID:    showEvalID,
			})
		}
	}
	return actions
}

// PullComparisonOption represents one historical comparison in the PR switcher banner.
type PullComparisonOption struct {
	Name    string
	Model   string
	Verdict v1alpha1.ComparisonVerdict
	Link    string
	Active  bool
}

// PullComparisonContext supplies PR metadata and switcher links when a ComparisonDetailView
// is rendered directly at /{host}/{owner}/{repo}/pulls/{number}.
type PullComparisonContext struct {
	Repository    string
	Number        int
	GitHubURL     string
	BackLink      string
	HistoryLink   string
	CanonicalLink string
	MarkdownLink  string
	JSONLink      string
	SelectedQuery string
	TotalCount    int
	Comparisons   []PullComparisonOption
}

// CandidateRunSummary summarizes candidate-only eval outcomes when paired baseline overlap is 0.
type CandidateRunSummary struct {
	Total   int    `json:"total"`
	Passed  int    `json:"passed"`
	Partial int    `json:"partial,omitempty"`
	Failed  int    `json:"failed"`
	Summary string `json:"summary"`
}

// applyZeroOverlapCandidateSummary computes a CandidateRunSummary when a non-running Comparison has
// zero paired evals and at least one terminal candidate-only eval, and updates those rows to show
// pass/partial/fail chips instead of neutral "new" badges.
func applyZeroOverlapCandidateSummary(comparison *v1alpha1.Comparison, rows []ComparisonEvalRow) *CandidateRunSummary {
	if comparison != nil && comparison.Status.Phase == v1alpha1.ComparisonPhaseRunning {
		return nil
	}
	var counts stats.CandidateOnlySummary
	for _, row := range rows {
		if !row.CandidateOnly {
			if row.Label != string(v1alpha1.ComparisonEvalLabelSkipped) {
				return nil
			}
			continue
		}
		counts.Add(row.CandidateOutcome)
	}
	if counts.Total == 0 {
		return nil
	}
	for index := range rows {
		if !rows[index].CandidateOnly {
			continue
		}
		rows[index].ZeroOverlap = true
		switch rows[index].CandidateOutcome {
		case stats.CandidateOnlyOutcomePassed:
			rows[index].Label, rows[index].StatusClass = "passed", "good"
		case stats.CandidateOnlyOutcomePartial:
			rows[index].Label, rows[index].StatusClass = "partial", "warn"
		case stats.CandidateOnlyOutcomeFailed:
			rows[index].Label, rows[index].StatusClass = "failed", "bad"
		case stats.CandidateOnlyOutcomeCompleted:
			rows[index].Label, rows[index].StatusClass = "completed", "neutral"
		default:
			rows[index].Label = strings.TrimSuffix(strings.TrimPrefix(rows[index].Label, "new ("), ")")
		}
	}
	return &CandidateRunSummary{
		Total: counts.Total, Passed: counts.Passed, Partial: counts.Partial, Failed: counts.Failed,
		Summary: stats.FormatCandidateOnlyCounts(counts),
	}
}

// ComparisonDetailView is the view model for the /comparisons/<ns>/<name> detail page and .json endpoint.
type ComparisonDetailView struct {
	ActiveTab         NavTab                     `json:"-"`
	Repo              RepoRef                    `json:"-"`
	Name              string                     `json:"name"`
	Namespace         string                     `json:"namespace,omitempty"`
	LinkNamespace     string                     `json:"-"`
	MarkdownLink      string                     `json:"-"`
	JSONLink          string                     `json:"-"`
	PullContext       *PullComparisonContext     `json:"-"`
	Phase             v1alpha1.ComparisonPhase   `json:"phase,omitempty"`
	Verdict           v1alpha1.ComparisonVerdict `json:"verdict,omitempty"`
	VerdictChip       string                     `json:"-"`
	Headline          string                     `json:"-"` // e.g. "3f9c2e1 vs a81d0c4 · P(improvement) = 0.98"
	PImprovement      string                     `json:"-"` // e.g. "0.98"
	PImprovementValue *float64                   `json:"pImprovement,omitempty"`
	SummaryPath       string                     `json:"summaryPath,omitempty"`
	Message           string                     `json:"message,omitempty"`
	CandidateSummary  *CandidateRunSummary       `json:"candidateSummary,omitempty"`
	PullRequest       *ComparisonPullRequest     `json:"pullRequest,omitempty"`
	Metric            MetricFilter               `json:"-"`

	Evals           []ComparisonEvalRow `json:"evals,omitempty"`
	NewEvalsCount   int                 `json:"newEvalsCount,omitempty"`
	HasTokens       bool                `json:"-"`
	HasLatency      bool                `json:"-"`
	HasCost         bool                `json:"-"`
	HasAffinity     bool                `json:"-"`
	AffinityMatched int                 `json:"affinityMatched,omitempty"`

	DiscoveredNewEvalsCount int      `json:"discoveredNewEvalsCount,omitempty"`
	UnrunNewEvals           []string `json:"unrunNewEvals,omitempty"`

	Batches []ComparisonBatchRow  `json:"batches,omitempty"`
	Actions []ComparisonActionRow `json:"actions,omitempty"`

	// Deltas are the Quality, Latency, Tokens and Cost changes from the baseline Run to the candidate Run.
	Deltas RunDeltas `json:"-"`

	// EvidenceSummary distills targeted/new/changed evals, regression sweep status, and
	// quality/efficiency deltas for reviewers above the full comparison table.
	EvidenceSummary *ComparisonEvidenceSummary `json:"evidenceSummary,omitempty"`

	SelectedEvalSet string              `json:"evalSet,omitempty"`
	EvalSetFilters  []EvalSetFilterChip `json:"-"`

	// RegressedEvals lists evals labeled regressed, most negative delta first.
	RegressedEvals []RegressedEvalRow `json:"-"`
	// EvaluatedEvals counts the evals in status.evals that were not skipped.
	EvaluatedEvals int `json:"evaluatedEvals,omitempty"`

	// SuiteEstimate holds the modeled full-suite score, delta, and coverage when evaluated on a subset.
	SuiteEstimate *SuiteEstimateView `json:"suiteEstimate,omitempty"`

	// Summary contains aggregate comparison headline and footer data.
	Summary ComparisonSummaryData `json:"-"`

	// Version is the application/controller version.
	Version string `json:"-"`

	// Footer data
	BaseRun          string               `json:"baselineRun,omitempty"`
	BaseRunLink      string               `json:"baselineRunLink,omitempty"`
	BaseCommit       string               `json:"baselineCommit,omitempty"`
	BaseCommitShort  string               `json:"-"`
	CandRun          string               `json:"candidateRun,omitempty"`
	CandRunLink      string               `json:"candidateRunLink,omitempty"`
	CandCommit       string               `json:"candidateCommit,omitempty"`
	CandCommitShort  string               `json:"-"`
	BaselineModel    string               `json:"baselineModel,omitempty"`
	CandidateModel   string               `json:"candidateModel,omitempty"`
	ModelsDiffer     bool                 `json:"-"`
	IsPRComparison   bool                 `json:"-"`
	BaselineLabel    string               `json:"-"`
	CandidateLabel   string               `json:"-"`
	TotalSamples     int                  `json:"totalSamples,omitempty"`
	TotalPairs       int                  `json:"totalPairs,omitempty"`
	TotalDroppedCand int                  `json:"totalDroppedCandidate,omitempty"`
	TotalDroppedBase int                  `json:"totalDroppedBaseline,omitempty"`
	CostUSD          *float64             `json:"costUSD,omitempty"`
	Tokens           *v1alpha1.EvalTokens `json:"tokens,omitempty"`
	PossibleSamples  int                  `json:"possibleSamples,omitempty"`
	SamplesSummary   string               `json:"-"`

	FallbackBaseline      *v1alpha1.ComparisonFallbackBaselineStatus `json:"fallbackBaseline,omitempty"`
	FallbackBaselineLabel string                                     `json:"-"`

	// Histories contains per-eval CI history points and inline SVG for evals with pairs >= 2.
	Histories []ComparisonEvalHistory `json:"-"`

	// HistoryNote is set when comparison history cannot be loaded (e.g. "artifact storage unavailable" or "history not available").
	HistoryNote string `json:"-"`

	TotalCostStr   string `json:"-"`
	BudgetStr      string `json:"-"`
	BudgetNote     string `json:"-"`
	TotalTokensStr string `json:"-"`
	LatencySummary string `json:"-"`
}

// TableView converts ComparisonDetailView to a ComparisonTableView for the comparison_table sub-template.
func (v ComparisonDetailView) TableView() ComparisonTableView {
	baselineLabel := v.BaselineLabel
	if baselineLabel == "" {
		baselineLabel = "baseline"
	}
	candidateLabel := v.CandidateLabel
	if candidateLabel == "" {
		candidateLabel = "candidate"
	}
	return ComparisonTableView{
		Evals:          v.Evals,
		HasTokens:      v.HasTokens,
		HasLatency:     v.HasLatency,
		HasCost:        v.HasCost,
		HasAffinity:    v.HasAffinity,
		Metric:         v.Metric,
		BaselineLabel:  baselineLabel,
		CandidateLabel: candidateLabel,
		BaselineModel:  v.BaselineModel,
		CandidateModel: v.CandidateModel,
		ModelsDiffer:   v.ModelsDiffer,
	}
}

// ComparisonEvalHistory holds the recomputed CI width history and SVG for a single eval.
type ComparisonEvalHistory struct {
	EvalID string
	Points []ComparisonHistoryPoint
	SVG    ComparisonHistorySVG
}

// ComparisonHistoryPoint holds a single point in the CI history table beneath the chart.
type ComparisonHistoryPoint struct {
	N              int
	DeltaFormatted string
	CIFormatted    string
	CIWidth        float64
	Decision       string
	DecisionChip   string
}

// ComparisonHistorySVG holds precomputed numeric coordinates for inline SVG rendering.
type ComparisonHistorySVG struct {
	ViewBox     string
	X0          float64
	Y0          float64
	X1          float64
	Y1          float64
	MarginY     float64
	MarginLabel string
	PointsAttr  string
	Circles     []SVGCircle
	FinalLabel  SVGFinalLabel
	XAxisTicks  []SVGTick
	YAxisTicks  []SVGTick
}

// SVGCircle represents a data point circle on the SVG chart.
type SVGCircle struct {
	CX    float64
	CY    float64
	R     float64
	Fill  string
	Title string
}

// SVGFinalLabel represents the label positioned at the final point.
type SVGFinalLabel struct {
	X    float64
	Y    float64
	Text string
}

// SVGTick represents an axis tick with a numeric coordinate and label.
type SVGTick struct {
	X     float64
	Y     float64
	Y1    float64
	Y2    float64
	TextY float64
	Text  string
}

// DecisionChipClass returns the CSS chip class for a stats decision label string.
func DecisionChipClass(label string) string {
	switch label {
	case "improved":
		return "good"
	case "regressed":
		return "bad"
	case "unchanged":
		return "neutral"
	case "inconclusive":
		return "warn"
	default:
		return "pending"
	}
}

// BuildComparisonHistorySVG generates server-side numeric SVG coordinates for CI width vs n.
func BuildComparisonHistorySVG(points []ComparisonHistoryPoint, margin float64) ComparisonHistorySVG {
	const (
		viewBox = "0 0 640 220"
		x0      = 60.0
		x1      = 560.0
		y0      = 25.0
		y1      = 175.0
	)

	if len(points) == 0 {
		return ComparisonHistorySVG{ViewBox: viewBox, X0: x0, Y0: y0, X1: x1, Y1: y1}
	}

	nMax := points[len(points)-1].N
	if nMax <= 0 {
		nMax = 1
	}

	maxCIWidth := margin
	for _, pt := range points {
		if pt.CIWidth > maxCIWidth {
			maxCIWidth = pt.CIWidth
		}
	}

	yMax := maxCIWidth * 1.25
	if yMax < 0.20 {
		yMax = 0.20
	}

	marginY := y1 - float64((margin/yMax)*(y1-y0))
	marginLabel := fmt.Sprintf("margin ±%.2f", margin)

	var pointsAttrBuilder strings.Builder
	circles := make([]SVGCircle, len(points))

	for i, pt := range points {
		cx := x0 + (float64(pt.N)/float64(nMax))*(x1-x0)
		cy := y1 - float64((pt.CIWidth/yMax)*(y1-y0))
		cx = math.Round(cx*10.0) / 10.0
		cy = math.Round(cy*10.0) / 10.0
		circles[i] = SVGCircle{CX: cx, CY: cy, R: 4.0}

		if i > 0 {
			pointsAttrBuilder.WriteByte(' ')
		}
		pointsAttrBuilder.WriteString(fmt.Sprintf("%.1f,%.1f", cx, cy))
	}

	lastPt := points[len(points)-1]
	lastCircle := circles[len(circles)-1]
	finalLabelY := lastCircle.CY - 10.0
	if finalLabelY < y0+10.0 {
		finalLabelY = lastCircle.CY + 15.0
	}
	finalLabelX := lastCircle.CX
	if finalLabelX > x1-60.0 {
		finalLabelX = x1 - 60.0
	}
	finalLabel := SVGFinalLabel{
		X:    finalLabelX,
		Y:    finalLabelY,
		Text: fmt.Sprintf("n=%d (%.2f)", lastPt.N, lastPt.CIWidth),
	}

	var xTicks []SVGTick
	xTicks = append(xTicks, SVGTick{X: x0, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: "0"})
	if nMax >= 8 {
		midN := nMax / 2
		midX := x0 + (float64(midN)/float64(nMax))*(x1-x0)
		xTicks = append(xTicks, SVGTick{X: midX, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: fmt.Sprintf("%d", midN)})
	}
	xTicks = append(xTicks, SVGTick{X: x1, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: fmt.Sprintf("%d", nMax)})

	yTicks := []SVGTick{
		{X: x0 - 8.0, Y: y1 + 4.0, Text: "0.00"},
		{X: x0 - 8.0, Y: marginY + 4.0, Text: fmt.Sprintf("%.2f", margin)},
		{X: x0 - 8.0, Y: y0 + 4.0, Text: fmt.Sprintf("%.2f", yMax)},
	}

	return ComparisonHistorySVG{
		ViewBox:     viewBox,
		X0:          x0,
		Y0:          y0,
		X1:          x1,
		Y1:          y1,
		MarginY:     marginY,
		MarginLabel: marginLabel,
		PointsAttr:  pointsAttrBuilder.String(),
		Circles:     circles,
		FinalLabel:  finalLabel,
		XAxisTicks:  xTicks,
		YAxisTicks:  yTicks,
	}
}

// CleanRepo normalizes a repository clone URL or path to "owner/repo".
func CleanRepo(repoOrURL string) string {
	s := strings.TrimSpace(repoOrURL)
	s = strings.TrimPrefix(s, "https://github.com/")
	s = strings.TrimPrefix(s, "http://github.com/")
	s = strings.TrimPrefix(s, "git@github.com:")
	s = strings.TrimPrefix(s, "git://github.com/")
	s = strings.TrimSuffix(s, ".git")
	return strings.Trim(s, "/")
}

// SeriesListRow represents a repository and branch entry in the /series list view.
type SeriesListRow struct {
	Repository     string
	RepoHash       string
	Branch         string
	RunCount       int
	Link           string
	LastMove       *stats.DeltaEstimate
	LastMoveStr    string
	LastMoveChip   string
	LastMoveMethod string
}

// SeriesListView is the view model for GET /series.
type SeriesListView struct {
	ActiveTab     NavTab
	Namespace     string
	LinkNamespace string
	Cohort        string
	Series        []SeriesListRow
	TotalCount    int
}

// SeriesEvalLink represents an eval link in the eval selector.
type SeriesEvalLink struct {
	ID     string
	Link   string
	Active bool
}

// SeriesItem holds the data for one commit run in the series view.
type SeriesItem struct {
	CommitSHA      string
	CommitSHAShort string
	CommitTime     time.Time
	CommitTimeStr  string
	RunName        string
	Namespace      string
	Phase          v1alpha1.EvalPhase
	PhaseChip      string
	PhaseLabel     string
	Samples        string
	RateStr        string
	CIStr          string
	TokensStr      string
	CostStr        string
	CostSource     v1alpha1.CostSource
	CostTooltip    string
	RunLink        string

	HasPoint     bool
	SuccessRate  *float64
	CI           *v1alpha1.ConfidenceInterval
	SD           *float64
	SamplesCount int

	DeltaPrev       *stats.DeltaEstimate
	DeltaPrevStr    string
	DeltaPrevChip   string
	DeltaPrevMethod string

	ObservationCount int // Number of observations represented at this commit
}

// Estimate converts the SeriesItem point and CI into a stats.Estimate.
func (it SeriesItem) Estimate() stats.Estimate {
	if it.SuccessRate == nil {
		return stats.Estimate{}
	}
	est := stats.Estimate{
		Point: *it.SuccessRate,
		N:     it.SamplesCount,
		SD:    it.SD,
	}
	if it.CI != nil {
		est.CI = stats.Interval{Lower: it.CI.Lower, Upper: it.CI.Upper}
		est.Confidence = it.CI.Confidence
		est.Method = it.CI.Method
	}
	return est
}

// SeriesDetailView is the view model for GET /series/{repohash}/{branch} and /{host}/{owner}/{repo}/series/{branch}.
type SeriesDetailView struct {
	ActiveTab             NavTab
	Repo                  RepoRef
	Namespace             string
	LinkNamespace         string
	Repository            string
	RepoHash              string
	Branch                string
	SelectedEval          string
	Evals                 []SeriesEvalLink
	N                     int
	Cohort                string
	OrderedByCreationTime bool
	OrderedNote           string
	SVG                   SeriesSVG
	Items                 []SeriesItem
	TotalRuns             int
	BackLink              string
	IsCohortsView         bool
	CohortsLink           string
	CohortLegend          []CohortLegendItem
	CohortRows            []CohortSummaryRow
	Version               string
}

// CohortLegendItem represents a single entry in the cohorts chart legend.
type CohortLegendItem struct {
	Name  string
	Color string
	Count int
}

// CohortSummaryRow represents a row in the cohort summary table on the series detail page.
type CohortSummaryRow struct {
	Cohort          string
	Color           string
	EvalsCount      int
	FirstSeenCommit string
	LatestMean      string
	CIStr           string
	Method          string
	MethodTooltip   string
}

// SVGAnnotation represents a vertical annotation line with a text label on the SVG chart.
type SVGAnnotation struct {
	X          float64
	Y1         float64
	Y2         float64
	TextX      float64
	TextY      float64
	Text       string
	Stroke     string
	TextAnchor string
}

// SVGPolyline represents a connected line of points with a stroke color.
type SVGPolyline struct {
	Points string
	Stroke string
}

// SeriesSVG holds precomputed numeric coordinates for inline SVG rendering of a task series.
type SeriesSVG struct {
	ViewBox      string
	X0           float64
	Y0           float64
	X1           float64
	Y1           float64
	Polylines    []SVGPolyline   // list of polyline segments with stroke styling
	Polygons     []string        // list of "x0,yu0 ... xk,yuk xk,ylk ... x0,yl0" for shaded CI band
	PolygonFills []string        // parallel fill colors for Polygons (defaults to "var(--indigo)" when empty)
	Circles      []SVGCircle     // data points
	Annotations  []SVGAnnotation // vertical annotation lines with text
	XAxisTicks   []SVGTick       // ticks for commits along X-axis
	YAxisTicks   []SVGTick       // ticks for success rate along Y-axis
}

// SVGObservationTick represents an observation tick mark on a sparkline.
type SVGObservationTick struct {
	X1     float64
	Y1     float64
	X2     float64
	Y2     float64
	Stroke string
}

// SparklineSVG holds viewbox and element coordinates for a compact sparkline.
type SparklineSVG struct {
	ViewBox   string
	Polylines []SVGPolyline
	Polygons  []string
	Circles   []SVGCircle
	Ticks     []SVGObservationTick
	HasPoints bool
}

// seriesXTicks generates SVGTick entries for commit SHAs along the X-axis.
func seriesXTicks(commitSHAs []string) []SVGTick {
	const (
		x0 = 60.0
		x1 = 580.0
		y1 = 175.0
	)
	N := len(commitSHAs)
	if N == 0 {
		return nil
	}
	var xTicks []SVGTick
	if N <= 8 {
		for i, sha := range commitSHAs {
			cx := x0
			if N > 1 {
				cx = x0 + (float64(i)/float64(N-1))*(x1-x0)
			} else {
				cx = (x0 + x1) / 2.0
			}
			cx = math.Round(cx*10.0) / 10.0
			xTicks = append(xTicks, SVGTick{X: cx, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: ShortCommit(sha)})
		}
	} else {
		cx0 := math.Round(x0*10.0) / 10.0
		cxMid := math.Round((x0+(float64(N/2)/float64(N-1))*(x1-x0))*10.0) / 10.0
		cxLast := math.Round(x1*10.0) / 10.0
		xTicks = append(xTicks, SVGTick{X: cx0, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: ShortCommit(commitSHAs[0])})
		xTicks = append(xTicks, SVGTick{X: cxMid, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: ShortCommit(commitSHAs[N/2])})
		xTicks = append(xTicks, SVGTick{X: cxLast, Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: ShortCommit(commitSHAs[N-1])})
	}
	return xTicks
}

// formatChartTimeLabel formats a UTC time label suited to the chart's time span.
func formatChartTimeLabel(t time.Time, span time.Duration, sameYear bool) string {
	utc := t.UTC()
	switch {
	case span < 2*time.Minute:
		return utc.Format("15:04:05 UTC")
	case span <= 48*time.Hour:
		return utc.Format("Jan 2 15:04 UTC")
	case sameYear:
		return utc.Format("Jan 2")
	default:
		return utc.Format("2006-01-02")
	}
}

// seriesTimeXTicks generates time-based X-axis ticks over [60, 580],
// falling back to commit SHA ticks when timestamps are missing or identical.
func seriesTimeXTicks(commitSHAs []string, commitTimes []time.Time) []SVGTick {
	const x0, x1, y1 = 60.0, 580.0, 175.0
	tick := func(x float64, text string) SVGTick {
		return SVGTick{X: roundCoord(x), Y1: y1, Y2: y1 + 4.0, TextY: y1 + 18.0, Text: text}
	}
	N := len(commitSHAs)
	if N == 0 {
		return nil
	}
	if N == 1 && len(commitTimes) == 1 && !commitTimes[0].IsZero() {
		return []SVGTick{tick((x0+x1)/2.0, commitTimes[0].UTC().Format("Jan 2 15:04 UTC"))}
	}
	minTime, maxTime, ok := commitTimeRange(commitTimes, N)
	if !ok {
		return seriesXTicks(commitSHAs)
	}
	span := maxTime.Sub(minTime)
	sameYear := minTime.UTC().Year() == maxTime.UTC().Year()
	startLabel := formatChartTimeLabel(minTime, span, sameYear)
	midLabel := formatChartTimeLabel(minTime.Add(span/2), span, sameYear)
	endLabel := formatChartTimeLabel(maxTime, span, sameYear)

	xTicks := []SVGTick{tick(x0, startLabel)}
	if midLabel != startLabel && midLabel != endLabel {
		xTicks = append(xTicks, tick((x0+x1)/2.0, midLabel))
	}
	return append(xTicks, tick(x1, endLabel))
}

// BuildSeriesSVG generates server-side numeric SVG coordinates for success rate vs commit series.
func BuildSeriesSVG(items []SeriesItem) SeriesSVG {
	const (
		viewBox = "0 0 640 220"
		x0      = 60.0
		x1      = 580.0
		y0      = 25.0
		y1      = 175.0
	)

	yTicks := []SVGTick{
		{X: x0 - 8.0, Y: y1 + 4.0, Y1: y1, Text: "0.00"},
		{X: x0 - 8.0, Y: (y0+y1)/2.0 + 4.0, Y1: (y0 + y1) / 2.0, Text: "0.50"},
		{X: x0 - 8.0, Y: y0 + 4.0, Y1: y0, Text: "1.00"},
	}

	if len(items) == 0 {
		return SeriesSVG{
			ViewBox:    viewBox,
			X0:         x0,
			Y0:         y0,
			X1:         x1,
			Y1:         y1,
			YAxisTicks: yTicks,
		}
	}

	commitSHAs := make([]string, len(items))
	commitTimes := make([]time.Time, len(items))
	for i, it := range items {
		commitSHAs[i] = it.CommitSHA
		commitTimes[i] = it.CommitTime
	}
	xTicks := seriesTimeXTicks(commitSHAs, commitTimes)

	lines := []ChartLine{{Items: items}}
	opts := ChartGeometryOptions{
		X0:          x0,
		X1:          x1,
		Y0:          y0,
		Y1:          y1,
		CircleR:     4.0,
		CommitTimes: commitTimes,
	}
	res := computeChartGeometry(lines, nil, len(items), opts)

	return SeriesSVG{
		ViewBox:    viewBox,
		X0:         x0,
		Y0:         y0,
		X1:         x1,
		Y1:         y1,
		Polylines:  res.Polylines,
		Polygons:   res.Polygons,
		Circles:    res.Circles,
		XAxisTicks: xTicks,
		YAxisTicks: yTicks,
	}
}

// BuildSparklineSVG generates a compact SVG sparkline over the last <= 20 points.
func BuildSparklineSVG(items []SeriesItem) SparklineSVG {
	return BuildSparklineSVGWithOptions(items, 120, 28)
}

// BuildSparklineSVGWithOptions generates a compact SVG sparkline over the last <= 20 points
// with customizable width and height.
func BuildSparklineSVGWithOptions(items []SeriesItem, width, height int) SparklineSVG {
	if width <= 0 {
		width = 120
	}
	if height <= 0 {
		height = 28
	}
	viewBox := fmt.Sprintf("0 0 %d %d", width, height)

	x0 := 4.0
	x1 := float64(width) - 4.0
	if x1 <= x0 {
		x1 = x0 + 1.0
	}
	y0 := 4.0
	y1 := float64(height) - 4.0
	if y1 <= y0 {
		y1 = y0 + 1.0
	}
	circleR := 2.0

	if len(items) > 20 {
		items = items[len(items)-20:]
	}

	if len(items) == 0 {
		return SparklineSVG{
			ViewBox: viewBox,
		}
	}

	lines := []ChartLine{{Items: items}}
	commitTimes := make([]time.Time, len(items))
	ticksAtCommit := make([][]ChartTick, len(items))
	for i, it := range items {
		commitTimes[i] = it.CommitTime
		if it.HasPoint && it.SuccessRate != nil {
			count := it.ObservationCount
			if count <= 0 {
				count = 1
			}
			for k := 0; k < count; k++ {
				ticksAtCommit[i] = append(ticksAtCommit[i], ChartTick{
					Rate:   *it.SuccessRate,
					Stroke: "var(--indigo)",
				})
			}
		}
	}

	tickHalfHeight := math.Min(3.5, (y1-y0)/2.0)
	tickStep := math.Min(2.5, (x1-x0)/float64(math.Max(1, float64(len(items)))))

	opts := ChartGeometryOptions{
		X0:             x0,
		X1:             x1,
		Y0:             y0,
		Y1:             y1,
		CircleR:        circleR,
		TickHalfHeight: tickHalfHeight,
		TickStep:       tickStep,
		CommitTimes:    commitTimes,
	}

	res := computeChartGeometry(lines, ticksAtCommit, len(items), opts)
	return SparklineSVG{
		ViewBox:   viewBox,
		Polylines: res.Polylines,
		Polygons:  res.Polygons,
		Circles:   res.Circles,
		Ticks:     res.Ticks,
		HasPoints: res.HasPoints,
	}
}

// CohortPoint represents a data point for a cohort at a specific commit.
type CohortPoint struct {
	HasPoint bool
	Rate     *float64
	CI       *stats.Interval
}

// CohortSeriesLine represents a line in the cohorts series chart.
type CohortSeriesLine struct {
	Name            string
	Color           string
	Points          []CohortPoint // one per commit
	FirstSeenCommit int           // index of commit where this cohort first appears (if added mid-series)
	EvalsCount      int
	IsAll           bool
}

// BuildCohortSeriesSVG generates SVG coordinates for multi-cohort series charts.
func BuildCohortSeriesSVG(commitSHAs []string, lines []CohortSeriesLine) SeriesSVG {
	const (
		viewBox = "0 0 640 220"
		x0      = 60.0
		x1      = 580.0
		y0      = 25.0
		y1      = 175.0
	)

	yTicks := []SVGTick{
		{X: x0 - 8.0, Y: y1 + 4.0, Y1: y1, Text: "0.00"},
		{X: x0 - 8.0, Y: (y0+y1)/2.0 + 4.0, Y1: (y0 + y1) / 2.0, Text: "0.50"},
		{X: x0 - 8.0, Y: y0 + 4.0, Y1: y0, Text: "1.00"},
	}

	N := len(commitSHAs)
	if N == 0 {
		return SeriesSVG{
			ViewBox:    viewBox,
			X0:         x0,
			Y0:         y0,
			X1:         x1,
			Y1:         y1,
			YAxisTicks: yTicks,
		}
	}

	xTicks := seriesXTicks(commitSHAs)

	var polylines []SVGPolyline
	var polygons []string
	var polygonFills []string
	var circles []SVGCircle
	var annotations []SVGAnnotation

	type pt2D struct {
		x float64
		y float64
	}
	type ci2D struct {
		x      float64
		yUpper float64
		yLower float64
	}

	for _, line := range lines {
		var curLine []pt2D
		var curCI []ci2D

		flushLine := func() {
			if len(curLine) >= 2 {
				var sb strings.Builder
				for j, p := range curLine {
					if j > 0 {
						sb.WriteByte(' ')
					}
					sb.WriteString(fmt.Sprintf("%.1f,%.1f", p.x, p.y))
				}
				polylines = append(polylines, SVGPolyline{
					Points: sb.String(),
					Stroke: line.Color,
				})
			}
			curLine = nil

			if len(curCI) >= 2 {
				var sb strings.Builder
				for j, p := range curCI {
					if j > 0 {
						sb.WriteByte(' ')
					}
					sb.WriteString(fmt.Sprintf("%.1f,%.1f", p.x, p.yUpper))
				}
				for j := len(curCI) - 1; j >= 0; j-- {
					sb.WriteByte(' ')
					sb.WriteString(fmt.Sprintf("%.1f,%.1f", curCI[j].x, curCI[j].yLower))
				}
				polygons = append(polygons, sb.String())
				polygonFills = append(polygonFills, line.Color)
			} else if len(curCI) == 1 {
				p := curCI[0]
				poly := fmt.Sprintf("%.1f,%.1f %.1f,%.1f %.1f,%.1f %.1f,%.1f",
					p.x-2.0, p.yUpper,
					p.x+2.0, p.yUpper,
					p.x+2.0, p.yLower,
					p.x-2.0, p.yLower,
				)
				polygons = append(polygons, poly)
				polygonFills = append(polygonFills, line.Color)
			}
			curCI = nil
		}

		for i, pt := range line.Points {
			if i >= N {
				break
			}
			if !pt.HasPoint || pt.Rate == nil {
				flushLine()
				continue
			}

			cx := x0
			if N > 1 {
				cx = x0 + (float64(i)/float64(N-1))*(x1-x0)
			} else {
				cx = (x0 + x1) / 2.0
			}

			rate := *pt.Rate
			if rate < 0.0 {
				rate = 0.0
			} else if rate > 1.0 {
				rate = 1.0
			}
			cy := y1 - rate*(y1-y0)
			cx = math.Round(cx*10.0) / 10.0
			cy = math.Round(cy*10.0) / 10.0

			circles = append(circles, SVGCircle{
				CX:   cx,
				CY:   cy,
				R:    4.0,
				Fill: line.Color,
			})

			curLine = append(curLine, pt2D{x: cx, y: cy})

			if pt.CI != nil {
				lo := pt.CI.Lower
				if lo < 0.0 {
					lo = 0.0
				}
				hi := pt.CI.Upper
				if hi > 1.0 {
					hi = 1.0
				}
				yUpper := y1 - hi*(y1-y0)
				yLower := y1 - lo*(y1-y0)
				yUpper = math.Round(yUpper*10.0) / 10.0
				yLower = math.Round(yLower*10.0) / 10.0
				curCI = append(curCI, ci2D{
					x:      cx,
					yUpper: yUpper,
					yLower: yLower,
				})
			} else {
				curCI = append(curCI, ci2D{
					x:      cx,
					yUpper: cy,
					yLower: cy,
				})
			}
		}
		flushLine()

		// If this is a cohort added mid-series (not "default" and not "all"), place a vertical annotation.
		if !line.IsAll && line.Name != v1alpha1.DefaultCohort && line.FirstSeenCommit > 0 && line.FirstSeenCommit < N {
			i := line.FirstSeenCommit
			cx := x0
			if N > 1 {
				cx = x0 + (float64(i)/float64(N-1))*(x1-x0)
			} else {
				cx = (x0 + x1) / 2.0
			}
			cx = math.Round(cx*10.0) / 10.0
			text := formatEvalsAdded(line.EvalsCount)
			textAnchor := "start"
			textX := cx + 6.0
			if cx > x1-80.0 {
				textAnchor = "end"
				textX = cx - 6.0
			}
			textX = math.Round(textX*10.0) / 10.0
			textY := y0 + 12.0 + 11.0*float64(len(annotations))
			textY = math.Round(textY*10.0) / 10.0
			annotations = append(annotations, SVGAnnotation{
				X:          cx,
				Y1:         y0,
				Y2:         y1,
				TextX:      textX,
				TextY:      textY,
				Text:       text,
				Stroke:     line.Color,
				TextAnchor: textAnchor,
			})
		}
	}

	return SeriesSVG{
		ViewBox:      viewBox,
		X0:           x0,
		Y0:           y0,
		X1:           x1,
		Y1:           y1,
		Polylines:    polylines,
		Polygons:     polygons,
		PolygonFills: polygonFills,
		Circles:      circles,
		Annotations:  annotations,
		XAxisTicks:   xTicks,
		YAxisTicks:   yTicks,
	}
}

func formatEvalsAdded(count int) string {
	if count == 1 {
		return "1 eval added"
	}
	return fmt.Sprintf("%d evals added", count)
}

// comparisonDetailURL returns a repo-scoped comparison detail URL with suffix, falling back to /comparisons/{namespace}/{name}{suffix} when repoRef is unset.
func comparisonDetailURL(repoRef RepoRef, name, suffix, linkNamespace, legacyNamespace string) string {
	if name == "" {
		return ""
	}
	if repoRef.Host != "" {
		return repoLink(repoRef, "/comparisons/"+name+suffix, linkNamespace)
	}
	if namespace := cmp.Or(legacyNamespace, linkNamespace); namespace != "" {
		return fmt.Sprintf("/comparisons/%s/%s%s", namespace, name, suffix)
	}
	return ""
}

// NewComparisonDetailView constructs a ComparisonDetailView from a Comparison and optional Runs.
func NewComparisonDetailView(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run, ref RepoRef, linkNS string) ComparisonDetailView {
	if comp == nil {
		return ComparisonDetailView{}
	}
	summary := ComparisonSummary(comp, baseRun, candRun)
	taskRows := ComparisonRowsWithRuns(comp, baseRun, candRun, ref, linkNS)
	candidateSummary := applyZeroOverlapCandidateSummary(comp, taskRows)

	hasTokens := false
	hasLatency := false
	hasCost := false
	hasAffinity := false
	newEvalsCount := 0
	var totalTokens *v1alpha1.EvalTokens
	for _, tr := range taskRows {
		if tr.CandidateOnly && candidateSummary == nil {
			newEvalsCount++
		}
		if tr.Tokens != nil {
			hasTokens = true
			if totalTokens == nil {
				totalTokens = &v1alpha1.EvalTokens{}
			}
			totalTokens.Input += tr.Tokens.Input
			totalTokens.Output += tr.Tokens.Output
			totalTokens.Total += tr.Tokens.Total
			totalTokens.Reasoning += tr.Tokens.Reasoning
			totalTokens.CacheRead += tr.Tokens.CacheRead
		}
		if tr.CandLatencyStr != "" || tr.BaseLatencyStr != "" || tr.LatencyStr != "" {
			hasLatency = true
		}
		if tr.CostStr != "" || tr.CandCostStr != "" || tr.BaseCostStr != "" {
			hasCost = true
		}
		if tr.Affinity != "" {
			hasAffinity = true
		}
	}

	costUSD := summary.CostUSD
	if costUSD == nil && candRun != nil {
		costUSD = candRun.Status.CostUSD
	}
	var totalCostUSD float64
	if costUSD != nil {
		totalCostUSD = *costUSD
		hasCost = true
	}

	var totalCostFormatted string
	if hasCost && totalCostUSD > 0 {
		totalCostFormatted = fmt.Sprintf("$%.4f", totalCostUSD)
	}

	var budgetFormatted string
	var budgetNote string
	if comp.Status.Budget != nil && comp.Status.Budget.LimitUSD != nil && *comp.Status.Budget.LimitUSD > 0 {
		spent := 0.0
		if comp.Status.Budget.SpentUSD != nil {
			spent = *comp.Status.Budget.SpentUSD
		} else if totalCostUSD > 0 {
			spent = totalCostUSD
		}
		budgetFormatted = fmt.Sprintf("$%.2f / $%.2f", spent, *comp.Status.Budget.LimitUSD)
		if !comp.Status.Budget.Enforced {
			budgetFormatted += " (not enforced)"
		}
		budgetNote = comp.Status.Budget.Note
	} else if comp.Spec.BudgetUSD != nil && *comp.Spec.BudgetUSD > 0 {
		spent := 0.0
		if totalCostUSD > 0 {
			spent = totalCostUSD
		}
		budgetFormatted = fmt.Sprintf("$%.2f / $%.2f", spent, *comp.Spec.BudgetUSD)
	}

	var totalTokensFormatted string
	if hasTokens && totalTokens != nil {
		if totalTokens.Reasoning > 0 {
			totalTokensFormatted = fmt.Sprintf("%d (+%d R)", totalTokens.Total, totalTokens.Reasoning)
		} else {
			totalTokensFormatted = fmt.Sprintf("%d", totalTokens.Total)
		}
	}

	affinityMatched := 0
	if comp.Status.Summary != nil {
		affinityMatched = comp.Status.Summary.AffinityMatched
	}

	var pullRequest *ComparisonPullRequest
	if comp.Spec.PullRequest != nil {
		pullRequest = &ComparisonPullRequest{
			PullRequestSpec: comp.Spec.PullRequest,
			State:           strings.TrimSpace(comp.Labels[consumer.LabelPRState]),
			URL:             BuildGitHubPRURL(comp.Spec.PullRequest.Repository, comp.Spec.PullRequest.Number),
		}
	}
	var baseRunLink, candRunLink string
	if summary.BaseRun != "" {
		baseRunLink = runLink(ref, summary.BaseRun, linkNS, comp.Namespace)
	}
	if summary.CandRun != "" {
		candRunLink = runLink(ref, summary.CandRun, linkNS, comp.Namespace)
	}

	view := ComparisonDetailView{
		ActiveTab:         NavTabComparisons,
		Repo:              ref,
		Name:              comp.Name,
		Namespace:         comp.Namespace,
		LinkNamespace:     linkNS,
		MarkdownLink:      comparisonDetailURL(ref, comp.Name, ".md", linkNS, comp.Namespace),
		JSONLink:          detailJSONLink(ref, "comparisons", comp.Name, linkNS, comp.Namespace),
		Phase:             comp.Status.Phase,
		Verdict:           comp.Status.Verdict,
		VerdictChip:       verdictChipClass(comp.Status.Verdict),
		Headline:          summary.Headline,
		PImprovement:      summary.PImprovement,
		PImprovementValue: comp.Status.PImprovement,
		SummaryPath:       comp.Status.SummaryPath,
		Message:           comp.Status.Message,
		CandidateSummary:  candidateSummary,
		PullRequest:       pullRequest,
		Metric:            MetricFilterAll,
		Evals:             taskRows,
		NewEvalsCount:     newEvalsCount,
		HasTokens:         hasTokens,
		HasLatency:        hasLatency,
		HasCost:           hasCost,
		HasAffinity:       hasAffinity,
		AffinityMatched:   affinityMatched,
		TotalCostStr:      totalCostFormatted,
		BudgetStr:         budgetFormatted,
		BudgetNote:        budgetNote,
		TotalTokensStr:    totalTokensFormatted,
		Batches:           ComparisonBatches(comp),
		Actions:           ComparisonActions(comp),
		Deltas:            ComputeRunDeltas(comp, baseRun, candRun),
		RegressedEvals:    RegressedEvalRows(comp),
		EvaluatedEvals:    evaluatedEvalCount(comp),
		SuiteEstimate:     NewSuiteEstimateView(comp.Status.SuiteEstimate),
		Summary:           summary,
		BaseRun:           summary.BaseRun,
		BaseRunLink:       baseRunLink,
		BaseCommit:        summary.BaseCommit,
		BaseCommitShort:   summary.BaseCommitShort,
		CandRun:           summary.CandRun,
		CandRunLink:       candRunLink,
		CandCommit:        summary.CandCommit,
		CandCommitShort:   summary.CandCommitShort,
		BaselineModel:     summary.BaselineModel,
		CandidateModel:    summary.CandidateModel,
		ModelsDiffer:      summary.ModelsDiffer,
		IsPRComparison:    summary.IsPRComparison,
		BaselineLabel:     summary.BaselineLabel,
		CandidateLabel:    summary.CandidateLabel,
		TotalSamples:      summary.TotalSamples,
		TotalPairs:        summary.TotalPairs,
		TotalDroppedCand:  summary.TotalDroppedCand,
		TotalDroppedBase:  summary.TotalDroppedBase,
		CostUSD:           costUSD,
		Tokens:            totalTokens,
		PossibleSamples:   summary.PossibleSamples,
		SamplesSummary:    summary.SamplesSummary,

		FallbackBaseline:      summary.FallbackBaseline,
		FallbackBaselineLabel: summary.FallbackBaselineLabel,
	}
	view.EvidenceSummary = buildComparisonEvidenceSummary(&view)
	return view
}

// Helpers for CSS status classes

func comparisonPhaseChipClass(phase v1alpha1.ComparisonPhase) string {
	switch phase {
	case v1alpha1.ComparisonPhaseCompleted:
		return "good"
	case v1alpha1.ComparisonPhaseRunning:
		return "pending"
	default:
		return "neutral"
	}
}

func phaseChipClass(phase v1alpha1.RunPhase) string {
	switch phase {
	case v1alpha1.RunPhaseCompleted:
		return "neutral"
	case v1alpha1.RunPhaseRunning:
		return "pending"
	case v1alpha1.RunPhaseDiscovering, v1alpha1.RunPhaseDiscovered:
		return "warn"
	case v1alpha1.RunPhasePending:
		return "neutral"
	case v1alpha1.RunPhaseFailed:
		return "bad"
	default:
		return "neutral"
	}
}

func evalPhaseChipClass(phase v1alpha1.EvalPhase) string {
	switch phase {
	case v1alpha1.EvalPhaseCompleted:
		return "neutral"
	case v1alpha1.EvalPhaseRunning:
		return "pending"
	case v1alpha1.EvalPhasePending:
		return "neutral"
	case v1alpha1.EvalPhaseFailed:
		return "bad"
	default:
		return "neutral"
	}
}

type previousEvalResult struct {
	runName string
	rate    float64
}

// formatPassRatePercent formats a 0-1 pass rate as a whole-number percentage (e.g. "0%", "20%", "100%").
func formatPassRatePercent(rate float64) string {
	return fmt.Sprintf("%d%%", int(math.Round(rate*100)))
}

// evalTrend returns the trend text, CSS class ("good" or "bad"), and tooltip comparing
// currentRate to a prior completed run's rate. Unchanged rates return empty strings.
func evalTrend(currentRate float64, previous previousEvalResult) (text, class, title string) {
	deltaPercent := int(math.Round((currentRate - previous.rate) * 100))
	if deltaPercent == 0 {
		return "", "", ""
	}
	previousPercent := formatPassRatePercent(previous.rate)
	if previous.runName != "" {
		title = fmt.Sprintf("Previous run %s: %s", previous.runName, previousPercent)
	} else {
		title = fmt.Sprintf("Previous run: %s", previousPercent)
	}
	if deltaPercent > 0 {
		return fmt.Sprintf("▲ +%d%%", deltaPercent), "good", title
	}
	return fmt.Sprintf("▼ -%d%%", -deltaPercent), "bad", title
}

// previousEvalResults finds, for each scored eval in currentRun, the rate from the most
// recent prior completed Run matching the same repository, model, and PR or branch scope.
func previousEvalResults(currentRun *v1alpha1.Run, allRuns []v1alpha1.Run, repository RepoRef) map[string]previousEvalResult {
	if currentRun == nil || len(currentRun.Status.Evals) == 0 || len(allRuns) == 0 {
		return nil
	}

	resolvedRepository := repository
	if resolvedRepository.IsZero() {
		if target, ok := targetRepoRef(currentRun); ok && !target.IsZero() {
			resolvedRepository = target
		} else if source, ok := runRepoRef(currentRun); ok && !source.IsZero() {
			resolvedRepository = source
		}
	}
	if resolvedRepository.IsZero() && currentRun.Spec.Repo.URL == "" {
		return nil
	}

	neededEvals := make(map[string]struct{}, len(currentRun.Status.Evals))
	for _, eval := range currentRun.Status.Evals {
		if evalRate(eval) != nil {
			neededEvals[eval.ID] = struct{}{}
		}
	}
	if len(neededEvals) == 0 {
		return nil
	}

	var priorRuns []*v1alpha1.Run
	for i := range allRuns {
		candidateRun := &allRuns[i]
		if candidateRun.Name == currentRun.Name && candidateRun.Namespace == currentRun.Namespace {
			continue
		}
		if candidateRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			continue
		}
		if !isPriorRun(candidateRun, currentRun) {
			continue
		}
		if !sameRunRepository(candidateRun, currentRun, resolvedRepository) {
			continue
		}
		if !sameRunTrendScope(candidateRun, currentRun) {
			continue
		}
		priorRuns = append(priorRuns, candidateRun)
	}
	if len(priorRuns) == 0 {
		return nil
	}

	sort.Slice(priorRuns, func(i, j int) bool {
		if !priorRuns[i].CreationTimestamp.Equal(&priorRuns[j].CreationTimestamp) {
			return priorRuns[i].CreationTimestamp.After(priorRuns[j].CreationTimestamp.Time)
		}
		return priorRuns[i].Name < priorRuns[j].Name
	})

	results := make(map[string]previousEvalResult, len(neededEvals))
	for _, priorRun := range priorRuns {
		for _, eval := range priorRun.Status.Evals {
			if _, needed := neededEvals[eval.ID]; !needed {
				continue
			}
			if _, found := results[eval.ID]; found {
				continue
			}
			if eval.Phase != v1alpha1.EvalPhaseCompleted {
				continue
			}
			rate := evalRate(eval)
			if rate == nil {
				continue
			}
			results[eval.ID] = previousEvalResult{
				runName: priorRun.Name,
				rate:    *rate,
			}
		}
		if len(results) == len(neededEvals) {
			break
		}
	}
	return results
}

func isPriorRun(candidateRun, currentRun *v1alpha1.Run) bool {
	if candidateRun.CreationTimestamp.IsZero() || currentRun.CreationTimestamp.IsZero() {
		return false
	}
	return candidateRun.CreationTimestamp.Before(&currentRun.CreationTimestamp)
}

func sameRunRepository(candidateRun, currentRun *v1alpha1.Run, resolvedRepository RepoRef) bool {
	if !resolvedRepository.IsZero() {
		return runBelongsToRepo(candidateRun, resolvedRepository)
	}
	return candidateRun.Spec.Repo.URL != "" && candidateRun.Spec.Repo.URL == currentRun.Spec.Repo.URL
}

func sameRunTrendScope(candidateRun, currentRun *v1alpha1.Run) bool {
	if candidateRun == nil || currentRun == nil {
		return false
	}
	if strings.TrimSpace(candidateRun.Spec.Model) != strings.TrimSpace(currentRun.Spec.Model) {
		return false
	}

	currentPullRequest := strings.TrimSpace(currentRun.Labels[consumer.LabelPR])
	candidatePullRequest := strings.TrimSpace(candidateRun.Labels[consumer.LabelPR])
	if currentPullRequest != "" {
		return candidatePullRequest == currentPullRequest
	}
	if candidatePullRequest != "" {
		return false
	}

	currentBranch := strings.TrimSpace(currentRun.Labels[consumer.LabelBranch])
	candidateBranch := strings.TrimSpace(candidateRun.Labels[consumer.LabelBranch])
	return candidateBranch == currentBranch
}

func verdictChipClass(verdict v1alpha1.ComparisonVerdict) string {
	switch verdict {
	case v1alpha1.ComparisonVerdictImproved:
		return "good"
	case v1alpha1.ComparisonVerdictRegressed:
		return "bad"
	case v1alpha1.ComparisonVerdictUnchanged:
		return "neutral"
	case v1alpha1.ComparisonVerdictInconclusive:
		return "warn"
	case v1alpha1.ComparisonVerdictRunning:
		return "pending"
	default:
		return "neutral"
	}
}

func labelStatusClass(label v1alpha1.ComparisonEvalLabel) string {
	switch label {
	case v1alpha1.ComparisonEvalLabelImproved:
		return "good"
	case v1alpha1.ComparisonEvalLabelRegressed:
		return "bad"
	case v1alpha1.ComparisonEvalLabelUnchanged:
		return "neutral"
	case v1alpha1.ComparisonEvalLabelInconclusive:
		return "warn"
	case v1alpha1.ComparisonEvalLabelRunning, v1alpha1.ComparisonEvalLabelContinue:
		return "pending"
	case v1alpha1.ComparisonEvalLabelSkipped:
		return "neutral"
	default:
		return "neutral"
	}
}

func clamp(v, min, max float64) float64 {
	if v < min {
		return min
	}
	if v > max {
		return max
	}
	return v
}

// CalculateComparisonBarGeometry calculates the geometry for the comparison CI bar.
// Bar width is 340px, with the zero mark at the center (170px).
// Scale is 340px / 1.0 = 340px per unit difference (range [-0.5, +0.5] spans the 340px bar).
func CalculateComparisonBarGeometry(delta *float64, ci *v1alpha1.DeltaConfidenceInterval, barWidth float64) (leftPx, widthPx, dotPx float64, hasCI bool) {
	if ci == nil {
		return 0, 0, 0, false
	}

	zeroPx := barWidth / 2.0
	scale := barWidth / 1.0 // 340 px per unit delta

	lo := ci.Lower
	hi := ci.Upper
	d := 0.0
	if delta != nil {
		d = *delta
	} else {
		d = (lo + hi) / 2.0
	}

	rawLeft := zeroPx + lo*scale
	rawRight := zeroPx + hi*scale

	leftPx = clamp(rawLeft, 0, barWidth)
	rightPx := clamp(rawRight, 0, barWidth)
	if rightPx < leftPx {
		rightPx = leftPx
	}
	widthPx = math.Max(rightPx-leftPx, 2.0) // at least 2px to be visible

	// Point estimate dot is 14px wide, centered on zeroPx + d*scale
	rawDot := zeroPx + d*scale - 7.0
	dotPx = clamp(rawDot, 0, barWidth-14.0)

	return leftPx, widthPx, dotPx, true
}

// CalculateRunBarGeometry calculates the geometry for a Run's single-task CI bar against a 0-1 axis.
// Axis width is barWidth (default 240px). Axis goes from 0.0 (left=0) to 1.0 (right=barWidth).
func CalculateRunBarGeometry(rate *float64, meanScore *float64, ci *v1alpha1.ConfidenceInterval, barWidth float64) (leftPx, widthPx, dotPx float64, hasCI bool) {
	if ci == nil {
		return 0, 0, 0, false
	}

	lo := clamp(ci.Lower, 0.0, 1.0)
	hi := clamp(ci.Upper, 0.0, 1.0)
	if hi < lo {
		hi = lo
	}

	pt := 0.0
	if rate != nil {
		pt = clamp(*rate, 0.0, 1.0)
	} else if meanScore != nil {
		pt = clamp(*meanScore, 0.0, 1.0)
	} else {
		pt = (lo + hi) / 2.0
	}

	leftPx = lo * barWidth
	rightPx := hi * barWidth
	widthPx = math.Max(rightPx-leftPx, 2.0)

	// Point estimate dot is 14px wide, centered on pt * barWidth
	rawDot := pt*barWidth - 7.0
	dotPx = clamp(rawDot, 0, barWidth-14.0)

	return leftPx, widthPx, dotPx, true
}

func FormatAge(t metav1.Time) string {
	if t.IsZero() {
		return "—"
	}
	d := time.Since(t.Time)
	if d < time.Minute {
		return fmt.Sprintf("%ds", int(d.Seconds()))
	}
	if d < time.Hour {
		return fmt.Sprintf("%dm", int(d.Minutes()))
	}
	if d < 24*time.Hour {
		return fmt.Sprintf("%dh", int(d.Hours()))
	}
	return fmt.Sprintf("%dd", int(d.Hours()/24))
}

func ShortCommit(c string) string {
	if len(c) > 7 {
		return c[:7]
	}
	return c
}

// EvalSampleRow represents an individual sample row in the eval samples list.
type EvalSampleRow struct {
	ID            string `json:"id"`
	EscapedID     string `json:"-"`
	AnchorID      string `json:"-"`
	Score         string `json:"score,omitempty"`
	Status        string `json:"status,omitempty"` // "pass", "fail", "error", "unknown"
	StatusClass   string `json:"-"`                // "good", "bad", "neutral"
	Error         string `json:"error,omitempty"`
	ErrorPreview  string `json:"-"`
	InputPreview  string `json:"inputPreview,omitempty"`
	OutputPreview string `json:"outputPreview,omitempty"`
	// Target is the sample target ("Pass rule"); TargetPreview is its truncated form.
	Target        string `json:"target,omitempty"`
	TargetPreview string `json:"-"`
	// Explanation is the scorer's explanation ("Grader reason"); ExplanationPreview is its truncated form.
	Explanation        string               `json:"explanation,omitempty"`
	ExplanationPreview string               `json:"-"`
	LatencyStr         string               `json:"-"`
	LatencySeconds     *float64             `json:"latencySeconds,omitempty"`
	TokensStr          string               `json:"-"`
	Tokens             *v1alpha1.EvalTokens `json:"tokens,omitempty"`
	Link               string               `json:"link,omitempty"`
}

// RowAnchorID returns a deterministic HTML id fragment for this sample row.
func (r EvalSampleRow) RowAnchorID() string {
	if r.AnchorID != "" {
		return r.AnchorID
	}
	return FormatSampleAnchorID(r.ID)
}

// FormatSampleAnchorID returns a deterministic, URL-fragment-safe HTML id for a sample ID.
func FormatSampleAnchorID(sampleID string) string {
	var builder strings.Builder
	lastDash := false
	for _, char := range strings.TrimSpace(sampleID) {
		if (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') || char == '-' || char == '_' || char == '.' {
			builder.WriteRune(char)
			lastDash = false
		} else if !lastDash && builder.Len() > 0 {
			builder.WriteByte('-')
			lastDash = true
		}
	}
	slug := strings.Trim(builder.String(), "-")
	if slug == "" {
		return "sample"
	}
	if strings.HasPrefix(slug, "sample-") {
		return slug
	}
	return "sample-" + slug
}

func assignSampleAnchorID(sampleID string, rowNumber int, used map[string]struct{}) string {
	baseAnchor := FormatSampleAnchorID(sampleID)
	if strings.TrimSpace(sampleID) == "" {
		baseAnchor = fmt.Sprintf("sample-%d", rowNumber)
	}
	anchorID := baseAnchor
	for suffix := 2; ; suffix++ {
		if _, exists := used[anchorID]; !exists {
			break
		}
		anchorID = fmt.Sprintf("%s-%d", baseAnchor, suffix)
	}
	used[anchorID] = struct{}{}
	return anchorID
}

// sampleNotePreviewRunes caps the pass rule and grader reason shown per row on the eval
// samples list; tooltips are capped by maxSampleTooltipBytes and the full text (capped
// by maxTranscriptFieldBytes) is on the transcript page.
const sampleNotePreviewRunes = 140

// EvalArtifactRow represents an extra diagnostic log or artifact captured for an eval.
type EvalArtifactRow struct {
	Name      string `json:"name"`
	SizeBytes int64  `json:"sizeBytes,omitempty"`
	SizeText  string `json:"-"`
	Link      string `json:"link,omitempty"`
}

// CanPreview reports whether this artifact has a live endpoint and a text-friendly filename
// suitable for inline previewing in the browser.
func (r EvalArtifactRow) CanPreview() bool {
	return r.Link != "" && IsPreviewableArtifact(r.Name)
}

// IsPreviewableArtifact reports whether an artifact filename has a plain-text log or
// structured text extension suitable for inline browser previews.
func IsPreviewableArtifact(name string) bool {
	switch strings.ToLower(path.Ext(strings.TrimSpace(name))) {
	case ".log", ".txt", ".out", ".err", ".json", ".jsonl", ".yaml", ".yml", ".md", ".csv", ".tsv":
		return true
	}
	return false
}

// EvalSamplesListView is the view model for GET /runs/{ns}/{name}/evals/{eval}/samples
// and its .json and .md endpoints.
type EvalSamplesListView struct {
	ActiveTab        NavTab             `json:"-"`
	Repo             RepoRef            `json:"-"`
	Namespace        string             `json:"namespace,omitempty"`
	LinkNamespace    string             `json:"-"`
	JSONLink         string             `json:"-"`
	MarkdownLink     string             `json:"-"`
	OverviewLink     string             `json:"-"`
	EvalDetailLink   string             `json:"-"`
	RunLink          string             `json:"-"`
	RunName          string             `json:"runName"`
	EvalID           string             `json:"evalID"`
	EscapedEvalID    string             `json:"-"`
	Phase            v1alpha1.EvalPhase `json:"phase,omitempty"`
	PhaseChip        string             `json:"-"`
	EvalMessage      string             `json:"evalMessage,omitempty"`
	ErrorSamples     int                `json:"errorSamples,omitempty"`
	ErrorSummary     string             `json:"errorSummary,omitempty"`
	Commit           string             `json:"commit,omitempty"`
	Model            string             `json:"model,omitempty"`
	LogPath          string             `json:"logPath,omitempty"`
	Artifacts        []EvalArtifactRow  `json:"artifacts,omitempty"`
	Samples          []EvalSampleRow    `json:"samples,omitempty"`
	TotalSamples     int                `json:"totalSamples,omitempty"`
	Page             int                `json:"page,omitempty"`
	PageSize         int                `json:"pageSize,omitempty"`
	TotalPages       int                `json:"totalPages,omitempty"`
	ShowingStart     int                `json:"-"`
	ShowingEnd       int                `json:"-"`
	HasPrev          bool               `json:"-"`
	PrevLink         string             `json:"-"`
	HasNext          bool               `json:"-"`
	NextLink         string             `json:"-"`
	IsTruncatedLog   bool               `json:"-"`
	TruncatedMessage string             `json:"-"`
	NoResultsMessage string             `json:"noResultsMessage,omitempty"`
	WarningMessage   string             `json:"warningMessage,omitempty"`
	WarningLogPath   string             `json:"-"`
	WarningLogURL    string             `json:"-"`
	StorageMessage   string             `json:"-"`
	LoadErrorMessage string             `json:"-"`
	ArtifactFooter   string             `json:"-"`
	Version          string             `json:"-"`
}

// HasPreviewableArtifacts reports whether any artifact row supports inline preview.
func (v EvalSamplesListView) HasPreviewableArtifacts() bool {
	for _, artifact := range v.Artifacts {
		if artifact.CanPreview() {
			return true
		}
	}
	return false
}

const (
	// transcriptCollapseLineThreshold is the maximum number of lines rendered inline
	// before a transcript row or note section is collapsed into a <details> block.
	transcriptCollapseLineThreshold = 12
	// transcriptCollapseRuneThreshold is the maximum number of runes rendered inline
	// before a transcript row or note section is collapsed into a <details> block.
	transcriptCollapseRuneThreshold = 800
	// transcriptPreviewMaxRunes caps the single-line preview shown in a collapsed summary.
	transcriptPreviewMaxRunes = 120
)

// TranscriptRowView represents a single rendered transcript entry row.
type TranscriptRowView struct {
	Kind        string `json:"kind"` // "user", "assistant", "tool_call", "tool", "system", "reasoning"
	Class       string `json:"-"`    // "", "tool", "bad", "note"
	Content     string `json:"content"`
	Collapsible bool   `json:"-"`
	Preview     string `json:"-"`
	SizeSummary string `json:"-"`
}

// NewTranscriptRowView builds a TranscriptRowView, marking large entries as
// collapsible with a concise first-line preview and line/byte size summary.
func NewTranscriptRowView(kind, class, content string) TranscriptRowView {
	row := TranscriptRowView{
		Kind:    kind,
		Class:   class,
		Content: content,
	}
	lineCount := countTranscriptLines(content)
	runeCount := utf8.RuneCountInString(content)
	if lineCount > transcriptCollapseLineThreshold || runeCount > transcriptCollapseRuneThreshold {
		row.Collapsible = true
		row.Preview = transcriptFirstLinePreview(content, transcriptPreviewMaxRunes)
		row.SizeSummary = formatTranscriptSizeSummary(lineCount, len(content))
	}
	return row
}

func countTranscriptLines(content string) int {
	if content == "" {
		return 0
	}
	trimmed := strings.TrimSuffix(content, "\n")
	return strings.Count(trimmed, "\n") + 1
}

func transcriptFirstLinePreview(content string, maxRunes int) string {
	for line := range strings.SplitSeq(content, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed != "" {
			return TruncateRunes(trimmed, maxRunes)
		}
	}
	return ""
}

func formatTranscriptSizeSummary(lineCount, byteCount int) string {
	lineLabel := fmt.Sprintf("%d lines", lineCount)
	if lineCount == 1 {
		lineLabel = "1 line"
	}
	return fmt.Sprintf("%s · %s", lineLabel, FormatByteSize(byteCount))
}

// FormatByteSize formats a byte count in human-readable B, KB, MB, or GB units.
func FormatByteSize(byteCount int) string {
	return FormatByteSize64(int64(byteCount))
}

// FormatByteSize64 formats a 64-bit byte count in human-readable B, KB, MB, or GB units.
func FormatByteSize64(byteCount int64) string {
	if byteCount < 0 {
		byteCount = 0
	}
	const (
		kilobyte int64 = 1024
		megabyte int64 = 1024 * 1024
		gigabyte int64 = 1024 * 1024 * 1024
	)
	switch {
	case byteCount >= gigabyte:
		return fmt.Sprintf("%.1f GB", float64(byteCount)/float64(gigabyte))
	case byteCount >= megabyte:
		return fmt.Sprintf("%.1f MB", float64(byteCount)/float64(megabyte))
	case byteCount >= kilobyte:
		return fmt.Sprintf("%.1f KB", float64(byteCount)/float64(kilobyte))
	default:
		return fmt.Sprintf("%d B", byteCount)
	}
}

// SampleScorerRow represents a single scorer outcome on the sample transcript page.
type SampleScorerRow struct {
	Name        string `json:"name"`
	Score       string `json:"score"`
	Explanation string `json:"explanation,omitempty"`
	Primary     bool   `json:"primary,omitempty"`
}

// SampleTranscriptView is the view model for GET /runs/{ns}/{name}/evals/{eval}/samples/{sample}
// and its .json/.md endpoints.
type SampleTranscriptView struct {
	ActiveTab              NavTab               `json:"-"`
	Repo                   RepoRef              `json:"-"`
	Namespace              string               `json:"namespace,omitempty"`
	LinkNamespace          string               `json:"-"`
	JSONLink               string               `json:"-"`
	MarkdownLink           string               `json:"-"`
	OverviewLink           string               `json:"-"`
	EvalDetailLink         string               `json:"-"`
	RunLink                string               `json:"-"`
	SamplesLink            string               `json:"-"`
	RunName                string               `json:"runName"`
	EvalID                 string               `json:"evalID"`
	EscapedEvalID          string               `json:"-"`
	SampleID               string               `json:"sampleID"`
	EscapedSampleID        string               `json:"-"`
	Score                  string               `json:"score,omitempty"`
	Scores                 []SampleScorerRow    `json:"scores,omitempty"`
	Status                 string               `json:"status,omitempty"` // "pass", "fail", "error", "unknown"
	StatusUpper            string               `json:"-"`                // "PASS", "FAIL", "ERROR", "UNKNOWN"
	StatusClass            string               `json:"-"`                // "good", "bad", "neutral"
	Error                  string               `json:"error,omitempty"`
	LatencyStr             string               `json:"-"`
	LatencySeconds         *float64             `json:"latencySeconds,omitempty"`
	TokensStr              string               `json:"-"`
	Tokens                 *v1alpha1.EvalTokens `json:"tokens,omitempty"`
	LogPath                string               `json:"logPath,omitempty"`
	EvalLogsLink           string               `json:"-"`
	Artifacts              []EvalArtifactRow    `json:"artifacts,omitempty"`
	Target                 string               `json:"target,omitempty"`      // sample target, shown in full as "Pass rule"
	Explanation            string               `json:"explanation,omitempty"` // scorer explanation, shown in full as "Grader reason"
	Rows                   []TranscriptRowView  `json:"rows,omitempty"`
	ExpandAll              bool                 `json:"-"`
	ExpandAllLink          string               `json:"-"`
	CollapseAllLink        string               `json:"-"`
	TotalEvents            int                  `json:"totalEvents,omitempty"`
	IsEventsTruncated      bool                 `json:"isEventsTruncated,omitempty"`
	EventsTruncatedMessage string               `json:"eventsTruncatedMessage,omitempty"`
	IsTruncatedLog         bool                 `json:"-"`
	TruncatedMessage       string               `json:"-"`
	StorageMessage         string               `json:"-"`
	LoadErrorMessage       string               `json:"-"`
	ArtifactFooter         string               `json:"-"`
	Version                string               `json:"-"`
}

// NoteRows returns the eval note sections (pass rule and grader reason) as
// transcript rows so large notes collapse consistently with transcript entries.
func (v SampleTranscriptView) NoteRows() []TranscriptRowView {
	var notes []TranscriptRowView
	if v.Target != "" {
		notes = append(notes, NewTranscriptRowView("pass rule", "note", v.Target))
	}
	if v.Explanation != "" {
		notes = append(notes, NewTranscriptRowView("grader reason", "note", v.Explanation))
	}
	return notes
}

// CollapsibleCount returns the total number of collapsible note sections and
// transcript rows on the sample detail page.
func (v SampleTranscriptView) CollapsibleCount() int {
	count := 0
	for _, note := range v.NoteRows() {
		if note.Collapsible {
			count++
		}
	}
	for _, row := range v.Rows {
		if row.Collapsible {
			count++
		}
	}
	return count
}

// HasCollapsibleRows reports whether any note section or transcript row on the
// sample detail page is rendered inside a collapsible disclosure block.
func (v SampleTranscriptView) HasCollapsibleRows() bool {
	return v.CollapsibleCount() > 0
}

// TruncateRunes truncates string s to maxRunes, appending "..." if truncated.
func TruncateRunes(s string, maxRunes int) string {
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}
	return string(runes[:maxRunes]) + "..."
}

// TruncateMessageBytes truncates string s to maxBytes on a valid UTF-8 rune boundary,
// appending a truncation marker if truncated.
func TruncateMessageBytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	if maxBytes <= 0 {
		return "... [content truncated]"
	}
	for maxBytes > 0 && !utf8.RuneStart(s[maxBytes]) {
		maxBytes--
	}
	return s[:maxBytes] + "\n... [content truncated]"
}

// TruncateFieldBytes truncates string s to maxBytes on a valid UTF-8 rune boundary,
// avoiding partial HTML entities, and appending a note showing total bytes if truncated.
func TruncateFieldBytes(s string, maxBytes int) string {
	if len(s) <= maxBytes {
		return s
	}
	totalBytes := len(s)
	if maxBytes <= 0 {
		return fmt.Sprintf("... [truncated, %d bytes total]", totalBytes)
	}

	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(s[cut]) {
		cut--
	}

	cut = trimPartialHTMLEntity(s, cut)

	prefix := strings.TrimRight(s[:cut], "\r\n")
	if prefix == "" {
		return fmt.Sprintf("... [truncated, %d bytes total]", totalBytes)
	}
	return prefix + fmt.Sprintf("\n... [truncated, %d bytes total]", totalBytes)
}

func trimPartialHTMLEntity(s string, cut int) int {
	if cut <= 0 {
		return cut
	}
	if s[cut-1] == '&' {
		return cut - 1
	}

	start := cut - 35
	if start < 0 {
		start = 0
	}
	window := s[start:cut]
	ampOffset := strings.LastIndexByte(window, '&')
	if ampOffset == -1 {
		return cut
	}
	ampIdx := start + ampOffset
	if strings.IndexByte(s[ampIdx:cut], ';') != -1 {
		return cut
	}

	maxEntityLen := 35
	end := ampIdx + maxEntityLen
	if end > len(s) {
		end = len(s)
	}
	afterAmp := s[ampIdx:end]
	semiIdx := strings.IndexByte(afterAmp, ';')
	if semiIdx == -1 {
		return cut
	}

	entityBody := afterAmp[1:semiIdx]
	if len(entityBody) == 0 {
		return cut
	}
	for i := 0; i < len(entityBody); i++ {
		c := entityBody[i]
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || (c == '#' && i == 0)) {
			return cut
		}
	}

	return ampIdx
}

// FormatTokens formats an integer token count with commas, e.g. 41200 -> "41,200", or "—" if <= 0.
func FormatTokens(tokens int) string {
	if tokens <= 0 {
		return "—"
	}
	in := strconv.Itoa(tokens)
	if len(in) <= 3 {
		return in
	}
	var out []byte
	rem := len(in) % 3
	if rem > 0 {
		out = append(out, in[:rem]...)
		if len(in) > rem {
			out = append(out, ',')
		}
	}
	for i := rem; i < len(in); i += 3 {
		out = append(out, in[i:i+3]...)
		if i+3 < len(in) {
			out = append(out, ',')
		}
	}
	return string(out)
}

// FormatLatency formats a float pointer latency in seconds, e.g. 3.0 -> "3.0s", or "—" if nil.
func FormatLatency(sec *float64) string {
	if sec == nil {
		return "—"
	}
	return fmt.Sprintf("%.1fs", *sec)
}

// BuildEvalSampleLink builds a path-escaped URL to a sample transcript page.
func BuildEvalSampleLink(ns, runName, evalID, sampleID string) string {
	return fmt.Sprintf("/runs/%s/%s/evals/%s/samples/%s",
		ns,
		runName,
		url.PathEscape(evalID),
		url.PathEscape(sampleID),
	)
}

// BuildEvalSamplesListLink builds a path-escaped URL to an eval samples list page.
func BuildEvalSamplesListLink(ns, runName, evalID string) string {
	return fmt.Sprintf("/runs/%s/%s/evals/%s/samples",
		ns,
		runName,
		url.PathEscape(evalID),
	)
}

// BuildEvalArtifactLink builds a path-escaped URL to an eval artifact endpoint.
func BuildEvalArtifactLink(namespace, runName, evalID, artifactName string) string {
	return fmt.Sprintf("/runs/%s/%s/evals/%s/artifacts/%s",
		namespace,
		runName,
		url.PathEscape(evalID),
		url.PathEscape(artifactName),
	)
}

// BuildRunManifestLink builds a URL to a run's discovered manifest view page.
func BuildRunManifestLink(namespace, runName string) string {
	return fmt.Sprintf("/runs/%s/%s/manifest", namespace, runName)
}

// BuildRunManifestRawLink builds a URL to a run's raw discovered manifest JSON endpoint.
func BuildRunManifestRawLink(namespace, runName string) string {
	return fmt.Sprintf("/runs/%s/%s/manifest.json", namespace, runName)
}

// RunManifestView is the view model for the /runs/<ns>/<name>/manifest page.
type RunManifestView struct {
	ActiveTab        NavTab
	Repo             RepoRef
	Namespace        string
	LinkNamespace    string
	RunName          string
	RunLink          string
	Commit           string
	Model            string
	ManifestPath     string
	RawManifestLink  string
	ManifestJSON     string
	StorageMessage   string
	LoadErrorMessage string
	ArtifactFooter   string
	Version          string
}

// CommitEntry represents a commit SHA and its timestamp.
type CommitEntry struct {
	SHA        string
	CommitTime time.Time
}

// EvalObservation represents a completed eval observation from a single Run.
type EvalObservation struct {
	RunName         string
	Run             *v1alpha1.Run
	EvalID          string
	EvalSet         string
	CommitSHA       string
	CommitTime      time.Time
	Model           string
	Harness         string
	Samples         int
	Successes       int
	MeanScore       *float64
	SuccessRate     *float64
	DurationSeconds float64
	HasDuration     bool
	CostUSD         *float64
	CostSource      v1alpha1.CostSource
	ErrorSamples    int
	ErrorSummary    string
	ExpectedFail    bool
	ScoreStr        string
	CIStr           string
	Est             stats.Estimate
	SamplesLink     string
}

// TrendDimension specifies the dimension used to group trend lines.
// Currently only DimensionModel is live; DimensionHarness is supported by LinesPerDimension
// and will become active once evalrunner.gke-labs.dev/harness is populated on Runs.
type TrendDimension string

const (
	DimensionModel   TrendDimension = "model"
	DimensionHarness TrendDimension = "harness"
)

// DimensionLine represents a single line in a trend chart.
type DimensionLine struct {
	Name         string
	Color        string
	ScoreStr     string
	CIStr        string
	Estimate     stats.Estimate
	HasEstimate  bool
	Items        []SeriesItem
	Observations []EvalObservation
}

// RepoSuiteModelSummary holds one model's latest suite score on a multi-model suite detail page.
type RepoSuiteModelSummary struct {
	Model      string
	Color      string
	FilterLink string
	ScoreStr   string
	CIStr      string
	HasDelta   bool
	DeltaStr   string
	DeltaClass string
}

// RepoSuiteDetailView is the view model for GET /{host}/{owner}/{repo}/evals/{suite...}.
type RepoSuiteDetailView struct {
	ActiveTab          NavTab
	Repo               RepoRef
	Namespace          string
	LinkNamespace      string
	Branch             string
	Model              string
	HasMultipleModels  bool
	ModelFilters       []RepoEvalModelFilter
	ModelSummaries     []RepoSuiteModelSummary
	IsFilteredEmpty    bool
	SuiteName          string
	SuiteScore         string
	SuiteCI            string
	EvalsCount         int
	HasDelta           bool
	DeltaStr           string
	DeltaClass         string
	CurrentCommitSHA   string
	CurrentCommitShort string
	Evals              []RepoSuiteEvalSection
	OverviewLink       string
}

// RepoSuiteEvalSection represents an eval section within the suite detail page.
type RepoSuiteEvalSection struct {
	ID                       string
	ScoreStr                 string
	CIStr                    string
	HasDelta                 bool
	DeltaStr                 string
	DeltaClass               string
	HasModelBreakdown        bool
	ModelLegend              []RepoSuiteModelLegendItem
	SVG                      RepoSuiteChartSVG
	FirstCommitShort         string
	LastCommitShort          string
	NewestChangedCommitShort string
	Observations             []RepoSuiteObservationRow
}

// RepoSuiteModelLegendItem represents an entry in the model breakdown legend.
type RepoSuiteModelLegendItem struct {
	Name     string
	Color    string
	ScoreStr string
	CIStr    string
}

// RepoSuiteObservationRow represents a row in the eval observations table.
type RepoSuiteObservationRow struct {
	CommitSHA   string
	CommitShort string
	TimeStr     string
	TimeUTC     string
	Model       string
	Samples     int
	ScoreStr    string
	CIStr       string
	SamplesLink string
}

// RepoSuiteChartSVG holds SVG element coordinates for the eval trend chart.
type RepoSuiteChartSVG struct {
	ViewBox      string
	X0           float64
	Y0           float64
	X1           float64
	Y1           float64
	Polylines    []SVGPolyline
	Polygons     []string
	PolygonFills []string
	Circles      []SVGCircle
	Ticks        []SVGObservationTick
	XAxisTicks   []SVGTick
	YAxisTicks   []SVGTick
	HasPoints    bool
}

func evalDimensionValue(o EvalObservation, dim TrendDimension) string {
	if dim == DimensionHarness {
		return o.Harness
	}
	return o.Model
}

var seriesColorPalette = []string{"var(--indigo)", "var(--teal)", "#d97706", "#7c3aed", "#dc2626"}

func normalizeDimensionModelKey(model string) string {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return "unknown"
	}
	return trimmed
}

// buildModelColorMap assigns stable palette colors to distinct model names in alphabetical order
// so swatches on model pills, summary cards, legends, and chart lines always agree.
func buildModelColorMap(models []string) map[string]string {
	seen := make(map[string]bool, len(models))
	keys := make([]string, 0, len(models))
	for _, model := range models {
		key := normalizeDimensionModelKey(model)
		if !seen[key] {
			seen[key] = true
			keys = append(keys, key)
		}
	}
	sort.Strings(keys)

	colorMap := make(map[string]string, len(keys))
	for i, key := range keys {
		if len(keys) <= 1 {
			colorMap[key] = seriesColorPalette[0]
		} else {
			colorMap[key] = seriesColorPalette[i%len(seriesColorPalette)]
		}
	}
	return colorMap
}

func colorForModel(colorMap map[string]string, model string) string {
	if color, ok := colorMap[normalizeDimensionModelKey(model)]; ok && color != "" {
		return color
	}
	return seriesColorPalette[0]
}

// LinesPerDimension groups observations by the given dimension.
// If observations come from more than one distinct dimension value (e.g. spec.model),
// it returns one line per dimension value with colors assigned from the palette.
// Otherwise, it returns a single line.
func LinesPerDimension(obs []EvalObservation, dim TrendDimension, commits []CommitEntry) []DimensionLine {
	return LinesPerDimensionWithColors(obs, dim, commits, nil)
}

// LinesPerDimensionWithColors groups observations by dim and uses colorMap (when provided)
// so line colors match model swatches even when another model has only errored runs.
func LinesPerDimensionWithColors(obs []EvalObservation, dim TrendDimension, commits []CommitEntry, colorMap map[string]string) []DimensionLine {
	valueMap := make(map[string][]EvalObservation)
	for _, o := range obs {
		val := normalizeDimensionModelKey(evalDimensionValue(o, dim))
		valueMap[val] = append(valueMap[val], o)
	}

	var keys []string
	for k := range valueMap {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	resolvedColors := colorMap
	if len(resolvedColors) == 0 {
		resolvedColors = buildModelColorMap(keys)
	}
	isSingle := len(keys) <= 1

	var lines []DimensionLine
	for i, key := range keys {
		color := seriesColorPalette[0]
		if !isSingle || len(colorMap) > 1 {
			if mapped, ok := resolvedColors[key]; ok && mapped != "" {
				color = mapped
			} else {
				color = seriesColorPalette[i%len(seriesColorPalette)]
			}
		}
		keyObs := valueMap[key]

		var newestKeyObs []EvalObservation
		for i := len(commits) - 1; i >= 0; i-- {
			cSHA := commits[i].SHA
			var atCommit []EvalObservation
			for _, o := range keyObs {
				if o.CommitSHA == cSHA {
					atCommit = append(atCommit, o)
				}
			}
			if len(atCommit) > 0 {
				newestKeyObs = atCommit
				break
			}
		}

		var scoreStr, ciStr string
		var est stats.Estimate
		hasEst := false
		if len(newestKeyObs) > 0 {
			est = pooledObservationEstimate(newestKeyObs, 0.95)
			scoreStr = fmt.Sprintf("%.2f", est.Point)
			ciStr = fmt.Sprintf("[%.2f, %.2f]", est.CI.Lower, est.CI.Upper)
			hasEst = true
		}

		var items []SeriesItem
		for _, sc := range commits {
			var matching []EvalObservation
			for _, o := range keyObs {
				if o.CommitSHA == sc.SHA {
					matching = append(matching, o)
				}
			}
			sItem := SeriesItem{
				CommitSHA:      sc.SHA,
				CommitSHAShort: ShortCommit(sc.SHA),
				CommitTime:     sc.CommitTime,
			}
			if len(matching) > 0 {
				cEst := pooledObservationEstimate(matching, 0.95)
				p := cEst.Point
				ci := v1alpha1.ConfidenceInterval{
					Lower:      cEst.CI.Lower,
					Upper:      cEst.CI.Upper,
					Confidence: cEst.Confidence,
					Method:     cEst.Method,
				}
				sItem.HasPoint = true
				sItem.SuccessRate = &p
				sItem.CI = &ci
				sItem.SamplesCount = cEst.N
				sItem.ObservationCount = len(matching)
			}
			items = append(items, sItem)
		}

		lineName := key
		if isSingle {
			lineName = ""
		}

		lines = append(lines, DimensionLine{
			Name:         lineName,
			Color:        color,
			ScoreStr:     scoreStr,
			CIStr:        ciStr,
			Estimate:     est,
			HasEstimate:  hasEst,
			Items:        items,
			Observations: keyObs,
		})
	}
	return lines
}

// BuildRepoSuiteChartSVG generates SVG coordinates for an eval trend chart,
// plotting trendlines, shaded CI bands, data point circles, and observation tick marks.
func BuildRepoSuiteChartSVG(lines []DimensionLine, allObsForEval []EvalObservation, commits []CommitEntry, dim ...TrendDimension) RepoSuiteChartSVG {
	const (
		viewBox = "0 0 640 220"
		x0      = 60.0
		x1      = 580.0
		y0      = 25.0
		y1      = 175.0
	)

	yTicks := []SVGTick{
		{X: x0 - 8.0, Y: y1 + 4.0, Y1: y1, Text: "0.00"},
		{X: x0 - 8.0, Y: (y0+y1)/2.0 + 4.0, Y1: (y0 + y1) / 2.0, Text: "0.50"},
		{X: x0 - 8.0, Y: y0 + 4.0, Y1: y0, Text: "1.00"},
	}

	if len(commits) == 0 {
		return RepoSuiteChartSVG{
			ViewBox:    viewBox,
			X0:         x0,
			Y0:         y0,
			X1:         x1,
			Y1:         y1,
			YAxisTicks: yTicks,
		}
	}

	commitSHAs := make([]string, len(commits))
	commitTimes := make([]time.Time, len(commits))
	for i, c := range commits {
		commitSHAs[i] = c.SHA
		commitTimes[i] = c.CommitTime
	}
	xTicks := seriesTimeXTicks(commitSHAs, commitTimes)

	dimension := DimensionModel
	if len(dim) > 0 {
		dimension = dim[0]
	}

	// Map line colors by dimension value for tick strokes
	lineColorMap := make(map[string]string)
	chartLines := make([]ChartLine, len(lines))
	for i, l := range lines {
		chartLines[i] = ChartLine{
			Name:  l.Name,
			Color: l.Color,
			Items: l.Items,
		}
		if l.Name != "" {
			lineColorMap[l.Name] = l.Color
		}
	}

	N := len(commits)
	ticksAtCommit := make([][]ChartTick, N)
	for i, c := range commits {
		for _, o := range allObsForEval {
			if o.CommitSHA == c.SHA {
				rate := o.Est.Point
				if o.MeanScore != nil {
					rate = clamp(*o.MeanScore, 0.0, 1.0)
				} else if o.SuccessRate != nil {
					rate = *o.SuccessRate
				}
				val := evalDimensionValue(o, dimension)
				stroke := "var(--indigo)"
				if len(lines) > 1 && val != "" && lineColorMap[val] != "" {
					stroke = lineColorMap[val]
				} else if len(lines) == 1 && lines[0].Color != "" {
					stroke = lines[0].Color
				}
				ticksAtCommit[i] = append(ticksAtCommit[i], ChartTick{
					Rate:   rate,
					Stroke: stroke,
				})
			}
		}
	}

	opts := ChartGeometryOptions{
		X0:             x0,
		X1:             x1,
		Y0:             y0,
		Y1:             y1,
		CircleR:        4.0,
		TickHalfHeight: 6.0,
		TickStep:       3.5,
		CommitTimes:    commitTimes,
	}

	res := computeChartGeometry(chartLines, ticksAtCommit, N, opts)

	return RepoSuiteChartSVG{
		ViewBox:      viewBox,
		X0:           x0,
		Y0:           y0,
		X1:           x1,
		Y1:           y1,
		Polylines:    res.Polylines,
		Polygons:     res.Polygons,
		PolygonFills: res.PolygonFills,
		Circles:      res.Circles,
		Ticks:        res.Ticks,
		XAxisTicks:   xTicks,
		YAxisTicks:   yTicks,
		HasPoints:    res.HasPoints,
	}
}
