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

package github

import (
	"fmt"
	"net/url"
	"path"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
	"k8s.io/apimachinery/pkg/api/meta"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"github.com/gke-labs/eval-runner/pkg/ui"
)

// CheckRunName is the standardized check run name for eval verdicts.
const CheckRunName = "eval-runner / evals"

// CheckRunImage represents an image attached to a check run.
type CheckRunImage = forge.CheckRunImage

// CheckRunAnnotation represents a file annotation on a check run.
type CheckRunAnnotation = forge.CheckRunAnnotation

// CheckRunAction represents an interactive action button on a check run.
type CheckRunAction = forge.CheckRunAction

// CheckRun action identifiers.
const (
	ActionIdentifierMore32    = "more-32"
	ActionIdentifierRerunBase = "rerun-base"
	ActionIdentifierRerunCand = "rerun-cand"
)

var (
	// ActionMore32 requests 32 more evaluation samples.
	ActionMore32 = CheckRunAction{
		Label:       "Run 32 more samples",
		Description: "Run 32 more evaluation samples",
		Identifier:  ActionIdentifierMore32,
	}
	// ActionRerunBase re-runs the baseline evaluation run.
	ActionRerunBase = CheckRunAction{
		Label:       "Re-run baseline",
		Description: "Re-run baseline evaluation run",
		Identifier:  ActionIdentifierRerunBase,
	}
	// ActionRerunCand re-runs the candidate evaluation run.
	ActionRerunCand = CheckRunAction{
		Label:       "Re-run candidate",
		Description: "Re-run candidate evaluation run",
		Identifier:  ActionIdentifierRerunCand,
	}
)

// MaxCheckRunActions is the maximum number of actions supported by GitHub on a check run.
const MaxCheckRunActions = 3

// SanitizeCheckRunActions enforces GitHub check-run action limits:
// maximum 3 actions, label <= 20 characters, description <= 40 characters, identifier <= 20 characters.
func SanitizeCheckRunActions(actions []CheckRunAction) []CheckRunAction {
	if len(actions) == 0 {
		return nil
	}
	if len(actions) > MaxCheckRunActions {
		actions = actions[:MaxCheckRunActions]
	}
	sanitized := make([]CheckRunAction, 0, len(actions))
	for _, a := range actions {
		if len(a.Label) > 20 {
			a.Label = a.Label[:20]
		}
		if len(a.Description) > 40 {
			a.Description = a.Description[:40]
		}
		if len(a.Identifier) > 20 {
			a.Identifier = a.Identifier[:20]
		}
		sanitized = append(sanitized, a)
	}
	return sanitized
}

// TaskSampleFailure records a failing sample for an evaluation task.
type TaskSampleFailure struct {
	SampleID string
	Score    float64
}

// CheckRunState represents the payload state of a GitHub Check Run.
type CheckRunState struct {
	Name        string
	Status      string // "in_progress" or "completed"
	Conclusion  string // "success", "neutral", "failure", or "" (when in_progress)
	Title       string // short state summary
	Summary     string // detailed summary text
	Text        string // technical details text (e.g. collapsed error details)
	DetailsURL  string // URL of the details page
	ExternalID  string // deterministic identifier for check run idempotency
	Images      []CheckRunImage
	Annotations []CheckRunAnnotation
	Actions     []CheckRunAction
}

// CheckRunOption configures CheckRunStateForComparison.
type CheckRunOption func(*checkRunOptions)

type checkRunOptions struct {
	annotations []CheckRunAnnotation
}

// WithAnnotations sets the annotations for the check run.
func WithAnnotations(annotations []CheckRunAnnotation) CheckRunOption {
	return func(o *checkRunOptions) {
		o.annotations = annotations
	}
}

// SparklineBranchCaptionFormat is the caption format for branch sparkline images.
const SparklineBranchCaptionFormat = "%s, last 20 commits"

// sparklineImage constructs the default branch sparkline CheckRunImage.
// Returns nil if uiBaseURL is empty or repo identity cannot be resolved.
func sparklineImage(uiBaseURL string, repoRef forge.RepoRef, branch string) []CheckRunImage {
	if strings.TrimSpace(uiBaseURL) == "" {
		return nil
	}
	if repoRef.Owner == "" || repoRef.Name == "" {
		return nil
	}
	if repoRef.Host == "" {
		repoRef.Host = "github.com"
	}
	branchName := branch
	if branchName == "" {
		branchName = "main"
	}
	trimmedUIBaseURL := strings.TrimRight(strings.TrimSpace(uiBaseURL), "/")
	caption := fmt.Sprintf(SparklineBranchCaptionFormat, branchName)
	sparklineURL := fmt.Sprintf("%s%s/sparkline.svg?branch=%s&w=600&h=80",
		trimmedUIBaseURL, repoRef.Path(), url.QueryEscape(branchName))
	return []CheckRunImage{
		{
			Alt:      caption,
			ImageURL: sparklineURL,
			Caption:  caption,
		},
	}
}

// BuildCheckRunImages builds the images array for a Check Run:
//   - PR comparisons: repo-scoped sparkline for the base branch:
//     {uiBaseURL}/{host}/{owner}/{repo}/sparkline.svg?branch=<base>&w=600&h=80, caption "<base>, last 20 commits".
//   - When the comparison table has <= 3 tasks (and > 0), one image per task with ?eval= is also emitted
//     with caption "<taskID> (<base>, last 20 commits)".
//
// Returns nil if uiBaseURL is empty or repo identity cannot be resolved.
func BuildCheckRunImages(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run, uiBaseURL string) []CheckRunImage {
	if comp == nil || strings.TrimSpace(uiBaseURL) == "" {
		return nil
	}
	repoRef, ok := ui.ComparisonRepoRef(comp, baseRun, candRun)
	if !ok || repoRef.Host == "" || repoRef.Owner == "" || repoRef.Name == "" {
		return nil
	}

	baseBranch := "main"
	if baseRun != nil && baseRun.Labels != nil && baseRun.Labels[configkeys.LabelBranch] != "" {
		baseBranch = baseRun.Labels[configkeys.LabelBranch]
	} else if comp.Labels != nil && comp.Labels[configkeys.LabelBranch] != "" {
		baseBranch = comp.Labels[configkeys.LabelBranch]
	}

	images := sparklineImage(uiBaseURL, repoRef, baseBranch)
	if images == nil {
		return nil
	}

	trimmedUIBaseURL := strings.TrimRight(strings.TrimSpace(uiBaseURL), "/")
	rows := ui.ComparisonRowsWithRuns(comp, baseRun, candRun, repoRef, "")
	var baselineRows []ui.ComparisonEvalRow
	for _, row := range rows {
		if !row.CandidateOnly {
			baselineRows = append(baselineRows, row)
		}
	}
	if len(baselineRows) > 0 && len(baselineRows) <= 3 {
		for _, row := range baselineRows {
			imgURL := fmt.Sprintf("%s%s/sparkline.svg?branch=%s&eval=%s&w=600&h=80",
				trimmedUIBaseURL, repoRef.Path(), url.QueryEscape(baseBranch), url.QueryEscape(row.ID))
			taskCaption := fmt.Sprintf("%s (%s)", row.ID, fmt.Sprintf(SparklineBranchCaptionFormat, baseBranch))
			images = append(images, CheckRunImage{
				Alt:      row.ID,
				ImageURL: imgURL,
				Caption:  taskCaption,
			})
		}
	}

	return images
}

// HasGlobMeta reports whether pattern contains any glob metacharacters (*, ?, [, {).
func HasGlobMeta(pattern string) bool {
	return strings.ContainsAny(pattern, "*?[{")
}

// ResolveTaskFilePaths matches declared task path globs against changed files.
// If changedFiles is non-empty, it returns all changed files that match any declared glob pattern.
// If changedFiles is empty, it returns only declared paths that are concrete file paths (contain no glob metacharacters).
func ResolveTaskFilePaths(taskPaths []string, changedFiles []string) []string {
	if len(taskPaths) == 0 {
		return nil
	}
	if len(changedFiles) > 0 {
		var matched []string
		seen := make(map[string]bool)
		for _, f := range changedFiles {
			normFile := affinity.Normalize(f)
			for _, pat := range taskPaths {
				normPat := affinity.Normalize(pat)
				m, err := doublestar.Match(normPat, normFile)
				if err == nil && m {
					if !seen[normFile] {
						seen[normFile] = true
						matched = append(matched, f)
					}
					break
				}
			}
		}
		return matched
	}

	// No changed files provided: keep only literal concrete file paths without glob metacharacters.
	var concrete []string
	for _, p := range taskPaths {
		if !HasGlobMeta(p) {
			concrete = append(concrete, p)
		}
	}
	return concrete
}

// BuildCheckRunAnnotationsFromFailures emits up to 50 notice-level annotations on the task's
// resolved paths with the sample id and score, so the Files tab of the PR shows where the evals point.
// Skip when resolved paths is empty.
func BuildCheckRunAnnotationsFromFailures(tasks []v1alpha1.ManifestEval, changedFiles []string, failures map[string][]TaskSampleFailure) []CheckRunAnnotation {
	if len(tasks) == 0 || len(failures) == 0 {
		return nil
	}

	var annotations []CheckRunAnnotation
	for _, task := range tasks {
		resolvedPaths := ResolveTaskFilePaths(task.Paths, changedFiles)
		if len(resolvedPaths) == 0 {
			continue
		}
		taskFailures, ok := failures[task.ID]
		if !ok || len(taskFailures) == 0 {
			continue
		}
		for _, failure := range taskFailures {
			if failure.Score >= 1.0 {
				continue
			}
			for _, p := range resolvedPaths {
				if len(annotations) >= 50 {
					return annotations
				}
				annotations = append(annotations, CheckRunAnnotation{
					Path:            p,
					StartLine:       1,
					EndLine:         1,
					AnnotationLevel: "notice",
					Title:           task.ID,
					Message:         fmt.Sprintf("sample %s: score %.2f", failure.SampleID, failure.Score),
				})
			}
		}
	}
	return annotations
}

// BuildCheckRunAnnotations extracts sample-level failures from task Inspect logs and emits
// up to 50 notice-level annotations on the task's resolved paths.
func BuildCheckRunAnnotations(tasks []v1alpha1.ManifestEval, changedFiles []string, taskLogs map[string][]byte) []CheckRunAnnotation {
	if len(tasks) == 0 || len(taskLogs) == 0 {
		return nil
	}

	failures := make(map[string][]TaskSampleFailure)
	for _, task := range tasks {
		resolvedPaths := ResolveTaskFilePaths(task.Paths, changedFiles)
		if len(resolvedPaths) == 0 {
			continue
		}
		logBytes, ok := taskLogs[task.ID]
		if !ok || len(logBytes) == 0 {
			continue
		}
		scores, err := artifacts.ParseInspectSampleScores(logBytes)
		if err != nil {
			continue
		}
		for _, s := range scores {
			if s.Score < 1.0 {
				failures[task.ID] = append(failures[task.ID], TaskSampleFailure{
					SampleID: s.ID,
					Score:    s.Score,
				})
			}
		}
	}
	return BuildCheckRunAnnotationsFromFailures(tasks, changedFiles, failures)
}

// ComparisonWebPath returns the web path for a Comparison:
// /{host}/{owner}/{repo}/pulls/{number} when a pull request spec is present,
// /{host}/{owner}/{repo}/comparisons/{name} when repo identity is resolved,
// or /comparisons/{namespace}/{name} as fallback.
func ComparisonWebPath(comp *v1alpha1.Comparison, ref ui.RepoRef) string {
	if comp == nil {
		return ""
	}
	if comp.Spec.PullRequest != nil && comp.Spec.PullRequest.Number > 0 {
		if ref.Host != "" {
			return ui.RepoLink(ref, fmt.Sprintf("/pulls/%d", comp.Spec.PullRequest.Number), "")
		}
	}
	if ref.Host != "" {
		return ui.RepoLink(ref, fmt.Sprintf("/comparisons/%s", comp.Name), "")
	}
	return fmt.Sprintf("/comparisons/%s/%s", comp.Namespace, comp.Name)
}

// CheckRunDetailsURL returns the URL for the check run Details link:
// {uiBaseURL}/{host}/{owner}/{repo}/pulls/{number}; falling back to the comparison page
// only when the Comparison has no pull-request spec.
func CheckRunDetailsURL(comp *v1alpha1.Comparison, uiBaseURL string, runs ...*v1alpha1.Run) string {
	if comp == nil || strings.TrimSpace(uiBaseURL) == "" {
		return ""
	}
	trimmed := strings.TrimRight(strings.TrimSpace(uiBaseURL), "/")
	ref, _ := ui.ComparisonRepoRef(comp, runs...)
	return trimmed + ComparisonWebPath(comp, ref)
}

var (
	uriRegex      = regexp.MustCompile(`(?:gs|s3|file)://[^\s)":',]+`)
	localDirRegex = regexp.MustCompile(`(?:/tmp|/private/tmp|/var/tmp)/[^\s)":',]+`)
)

// SanitizeArtifactPaths replaces known on-disk local directory paths and storage URIs
// with only the artifact name (e.g. "log.json"), preventing internal deployment details
// or /tmp/ and gs:// paths from leaking into user-facing output.
func SanitizeArtifactPaths(s string, runs ...*v1alpha1.Run) string {
	if s == "" {
		return ""
	}
	for _, run := range runs {
		if run == nil {
			continue
		}
		for _, task := range run.Status.Evals {
			if task.LogPath != "" {
				s = strings.ReplaceAll(s, task.LogPath, path.Base(task.LogPath))
			}
		}
	}
	s = uriRegex.ReplaceAllStringFunc(s, func(m string) string {
		return path.Base(m)
	})
	s = localDirRegex.ReplaceAllStringFunc(s, func(m string) string {
		return filepath.Base(m)
	})
	return s
}

// IsScoringFailure reports whether a Comparison cannot be scored due to missing
// or unreadable artifacts (ConditionTypeArtifactsReadable is False).
func IsScoringFailure(comp *v1alpha1.Comparison) bool {
	if comp == nil {
		return false
	}
	return meta.IsStatusConditionFalse(comp.Status.Conditions, v1alpha1.ConditionTypeArtifactsReadable)
}

// ScoringFailureDetails extracts the user-facing headline and sanitized technical error
// when scoring fails for a Comparison.
func ScoringFailureDetails(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run) (headline string, techError string) {
	if comp == nil {
		return "", ""
	}
	msgLower := strings.ToLower(comp.Status.Message)
	isCand := strings.HasPrefix(msgLower, "failed to load candidate") ||
		strings.HasPrefix(msgLower, "candidate log path") ||
		strings.HasPrefix(msgLower, "failed to parse candidate")

	role := "Baseline"
	target := "baseline"
	if isCand {
		role = "Candidate"
		target = "candidate"
	}

	var shortSHA string
	if !isCand {
		if comp.Spec.PullRequest != nil && comp.Spec.PullRequest.BaseSHA != "" {
			shortSHA = comp.Spec.PullRequest.BaseSHA
		} else if baseRun != nil && baseRun.Spec.Repo.Commit != "" {
			shortSHA = baseRun.Spec.Repo.Commit
		}
	} else {
		if comp.Spec.PullRequest != nil && comp.Spec.PullRequest.HeadSHA != "" {
			shortSHA = comp.Spec.PullRequest.HeadSHA
		} else if candRun != nil && candRun.Spec.Repo.Commit != "" {
			shortSHA = candRun.Spec.Repo.Commit
		}
	}
	if len(shortSHA) > 7 {
		shortSHA = shortSHA[:7]
	}

	if shortSHA != "" {
		headline = fmt.Sprintf("%s results for `%s` are unavailable; eval-runner will need to re-run the %s.", role, shortSHA, target)
	} else {
		headline = fmt.Sprintf("%s results are unavailable; eval-runner will need to re-run the %s.", role, target)
	}

	techError = SanitizeArtifactPaths(comp.Status.Message, baseRun, candRun)
	return headline, techError
}

// PlannedSamples returns the planned total samples for a Run, computed as limit x tasks.
// If limit or task count cannot be determined, it returns 0.
func PlannedSamples(run *v1alpha1.Run) int {
	if run == nil {
		return 0
	}
	limit := 0
	if run.Spec.Limit != nil && *run.Spec.Limit > 0 {
		limit = *run.Spec.Limit
	}
	if limit <= 0 {
		return 0
	}
	tasks := 0
	if len(run.Spec.Evals) > 0 {
		tasks = len(run.Spec.Evals)
	} else if run.Status.Discovery != nil && run.Status.Discovery.EligibleEvalCount > 0 {
		tasks = run.Status.Discovery.EligibleEvalCount
	} else if len(run.Status.Evals) > 0 {
		tasks = len(run.Status.Evals)
	}
	return limit * tasks
}

// MaxCheckRunTitleBytes is GitHub's maximum length for a check run output title.
const MaxCheckRunTitleBytes = 255

func boundCheckRunTitle(title string) string {
	if len(title) <= MaxCheckRunTitleBytes {
		return title
	}
	limit := MaxCheckRunTitleBytes - len("...")
	end := 0
	for i := range title {
		if i > limit {
			break
		}
		end = i
	}
	return title[:end] + "..."
}

// candidateRunProgress returns completed/total eval progress counts from candidateRun's summary or status evals.
func candidateRunProgress(candidateRun *v1alpha1.Run) (int, int, bool) {
	if candidateRun == nil {
		return 0, 0, false
	}
	if candidateRun.Status.Summary != nil {
		if completedText, totalText, found := strings.Cut(strings.TrimSpace(candidateRun.Status.Summary.Evals), "/"); found {
			done, doneErr := strconv.Atoi(strings.TrimSpace(completedText))
			totalCount, totalErr := strconv.Atoi(strings.TrimSpace(totalText))
			if doneErr == nil && totalErr == nil && done >= 0 && totalCount > 0 {
				return done, totalCount, true
			}
		}
		if candidateRun.Status.Summary.EvalsTotal > 0 && candidateRun.Status.Summary.EvalsCompleted >= 0 {
			return candidateRun.Status.Summary.EvalsCompleted, candidateRun.Status.Summary.EvalsTotal, true
		}
	}
	completed := 0
	hasPhase := false
	for _, eval := range candidateRun.Status.Evals {
		if eval.Phase != "" {
			hasPhase = true
		}
		if eval.Phase == v1alpha1.EvalPhaseCompleted || eval.Phase == v1alpha1.EvalPhaseFailed || eval.Phase == v1alpha1.EvalPhaseSkipped {
			completed++
		}
	}
	return completed, len(candidateRun.Status.Evals), hasPhase && len(candidateRun.Status.Evals) > 0
}

// taskLabelCounts builds the comma-separated per-label count string for a completed Comparison,
// surfacing candidate-only/new eval pass/fail counts and explicit regression status when new evals ran.
func taskLabelCounts(comp *v1alpha1.Comparison, baselineRun, candidateRun *v1alpha1.Run) (string, bool) {
	if comp == nil {
		return "", false
	}
	rows := ui.ComparisonRowsWithRuns(comp, baselineRun, candidateRun, ui.RepoRef{}, "")
	if len(rows) == 0 {
		return "", false
	}
	var newPassed, newFailed, newCompleted, numImproved, numUnchanged, numRegressed, numInconclusive int
	for _, row := range rows {
		if row.CandidateOnly {
			switch row.CandidateOutcome {
			case stats.CandidateOnlyOutcomePassed:
				newPassed++
			case stats.CandidateOnlyOutcomeFailed, stats.CandidateOnlyOutcomePartial:
				newFailed++
			case stats.CandidateOnlyOutcomeCompleted:
				newCompleted++
			}
			continue
		}
		switch v1alpha1.ComparisonEvalLabel(row.Label) {
		case v1alpha1.ComparisonEvalLabelImproved:
			numImproved++
		case v1alpha1.ComparisonEvalLabelUnchanged:
			numUnchanged++
		case v1alpha1.ComparisonEvalLabelRegressed:
			numRegressed++
		case v1alpha1.ComparisonEvalLabelInconclusive:
			numInconclusive++
		}
	}

	hasNewEvals := newPassed+newFailed+newCompleted > 0
	var parts []string
	appendCount := func(count int, label string) {
		if count > 0 {
			parts = append(parts, fmt.Sprintf("%d %s", count, label))
		}
	}
	if hasNewEvals {
		appendCount(newPassed, "new passed")
		appendCount(newFailed, "new failed")
		appendCount(newCompleted, "new completed")
		if numRegressed > 0 {
			appendCount(numRegressed, "regressed")
		} else if numImproved+numUnchanged+numInconclusive > 0 {
			parts = append(parts, "0 regressions")
		}
	}
	appendCount(numImproved, "improved")
	appendCount(numUnchanged, "unchanged")
	if !hasNewEvals {
		appendCount(numRegressed, "regressed")
	}
	appendCount(numInconclusive, "inconclusive")
	if len(parts) == 0 {
		return "", false
	}
	return strings.Join(parts, ", "), hasNewEvals
}

// CheckRunStateForComparison maps a Comparison and its candidate/baseline Runs
// to the CheckRunState for the "eval-runner / evals" check run across all 5 verdicts.
func CheckRunStateForComparison(comp *v1alpha1.Comparison, baseRun, candRun *v1alpha1.Run, inconclusivePolicy string, uiBaseURL string, extraOpts ...CheckRunOption) CheckRunState {
	state := CheckRunState{
		Name: CheckRunName,
	}
	if comp == nil {
		state.Status = "in_progress"
		state.Title = "running"
		state.Summary = "running"
		return state
	}

	var opts checkRunOptions
	for _, opt := range extraOpts {
		if opt != nil {
			opt(&opts)
		}
	}

	state.Annotations = opts.annotations
	state.Images = BuildCheckRunImages(comp, baseRun, candRun, uiBaseURL)
	state.Text = RenderCheckRunText(comp, baseRun, candRun, uiBaseURL)
	state.DetailsURL = CheckRunDetailsURL(comp, uiBaseURL, baseRun, candRun)

	headSHA := ""
	if comp.Spec.PullRequest != nil {
		headSHA = comp.Spec.PullRequest.HeadSHA
	}
	if headSHA == "" && candRun != nil {
		headSHA = candRun.Spec.Repo.Commit
	}
	state.ExternalID = ComparisonExternalID(string(comp.UID), headSHA)

	policy := configkeys.InconclusivePolicyNeutral
	if inconclusivePolicy != "" {
		policy = strings.ToLower(strings.TrimSpace(inconclusivePolicy))
	}

	if IsScoringFailure(comp) {
		headline, _ := ScoringFailureDetails(comp, baseRun, candRun)
		state.Status = "completed"
		if policy == configkeys.InconclusivePolicyFailure {
			state.Conclusion = "failure"
		} else {
			state.Conclusion = "neutral"
		}
		state.Title = boundCheckRunTitle(headline)
		state.Summary = headline
		state.Actions = []CheckRunAction{ActionRerunCand, ActionRerunBase}
		return state
	}

	var counts string
	var hasNewEvals, hasRunningProgress bool
	if comp.Status.Verdict != v1alpha1.ComparisonVerdictRunning && comp.Status.Verdict != "" {
		counts, hasNewEvals = taskLabelCounts(comp, baseRun, candRun)
	}

	switch comp.Status.Verdict {
	case v1alpha1.ComparisonVerdictImproved:
		state.Status = "completed"
		state.Conclusion = "success"
		if counts != "" {
			state.Title = fmt.Sprintf("%s: %s", comp.Status.Verdict, counts)
		} else if comp.Status.PImprovement != nil {
			state.Title = fmt.Sprintf("IMPROVED · P(improvement) = %.2f", *comp.Status.PImprovement)
		} else {
			state.Title = "IMPROVED"
		}
		state.Summary = state.Title

	case v1alpha1.ComparisonVerdictUnchanged:
		state.Status = "completed"
		state.Conclusion = "success"
		if counts != "" {
			state.Title = fmt.Sprintf("%s: %s", comp.Status.Verdict, counts)
		} else {
			state.Title = "UNCHANGED"
		}
		state.Summary = state.Title

	case v1alpha1.ComparisonVerdictInconclusive:
		state.Status = "completed"
		if policy == configkeys.InconclusivePolicyFailure {
			state.Conclusion = "failure"
		} else {
			state.Conclusion = "neutral"
		}
		if counts != "" {
			state.Title = fmt.Sprintf("%s: %s", comp.Status.Verdict, counts)
		} else {
			state.Title = "INCONCLUSIVE · more samples recommended"
		}
		state.Summary = state.Title

	case v1alpha1.ComparisonVerdictRegressed:
		state.Status = "completed"
		state.Conclusion = "failure"
		if counts != "" {
			state.Title = fmt.Sprintf("%s: %s", comp.Status.Verdict, counts)
		} else {
			state.Title = "REGRESSED"
		}
		state.Summary = state.Title

	case v1alpha1.ComparisonVerdictRunning:
		fallthrough
	default:
		state.Status = "in_progress"
		state.Conclusion = ""

		candSamples := 0
		if candRun != nil && candRun.Status.Summary != nil {
			candSamples = candRun.Status.Summary.TotalSamples
		}
		evalCompleted, evalTotal, hasEvalProgress := candidateRunProgress(candRun)
		candidatePlanned := PlannedSamples(candRun)

		if isReRunningForNewHead(comp, candRun) && candSamples == 0 && evalCompleted == 0 {
			sha := headSHA
			if len(sha) > 7 {
				sha = sha[:7]
			}
			if sha != "" {
				state.Title = fmt.Sprintf("re-running for %s", sha)
			} else {
				state.Title = "running"
			}
		} else if hasEvalProgress && (candSamples == 0 || candidatePlanned <= evalTotal) {
			state.Title = fmt.Sprintf("running %d/%d", evalCompleted, evalTotal)
			hasRunningProgress = true
		} else if candSamples > 0 {
			completed := candSamples
			total := candidatePlanned
			if baseRun != nil {
				if baseRun.Status.Summary != nil {
					completed += baseRun.Status.Summary.TotalSamples
				}
				total += PlannedSamples(baseRun)
			}
			if total > 0 {
				state.Title = fmt.Sprintf("running · %d of %d samples", completed, total)
			} else {
				state.Title = fmt.Sprintf("running · %d samples", completed)
			}
			hasRunningProgress = true
		} else {
			state.Title = "running"
		}
		state.Summary = state.Title
	}

	state.Title = boundCheckRunTitle(state.Title)

	if comp.Status.Message != "" {
		escapedMessage := EscapeCell(comp.Status.Message)
		if hasRunningProgress && comp.Status.Message == "Runs are still executing" {
			// Keep the live progress title instead of generic boilerplate.
		} else if (hasRunningProgress || hasNewEvals) && escapedMessage != state.Title {
			state.Summary = state.Title + "\n\n" + escapedMessage
		} else {
			state.Summary = escapedMessage
		}
	}

	var budgetLine string
	if comp.Status.Budget != nil && comp.Status.Budget.LimitUSD != nil && *comp.Status.Budget.LimitUSD > 0 {
		spent := 0.0
		if comp.Status.Budget.SpentUSD != nil {
			spent = *comp.Status.Budget.SpentUSD
		} else if comp.Status.CostUSD != nil {
			spent = *comp.Status.CostUSD
		}
		budgetLine = fmt.Sprintf("budget $%.2f / $%.2f", spent, *comp.Status.Budget.LimitUSD)
		if !comp.Status.Budget.Enforced {
			budgetLine += " (not enforced)"
		}
	} else if comp.Spec.BudgetUSD != nil && *comp.Spec.BudgetUSD > 0 {
		spent := 0.0
		if comp.Status.CostUSD != nil {
			spent = *comp.Status.CostUSD
		}
		budgetLine = fmt.Sprintf("budget $%.2f / $%.2f", spent, *comp.Spec.BudgetUSD)
	}

	if budgetLine != "" {
		if state.Summary != "" {
			state.Summary = state.Summary + "\n\n" + budgetLine
		} else {
			state.Summary = budgetLine
		}
	}

	lines := ActionHintLines(comp)
	if len(lines) > 0 {
		if state.Summary != "" {
			state.Summary = state.Summary + "\n\n" + strings.Join(lines, "\n")
		} else {
			state.Summary = strings.Join(lines, "\n")
		}
	}

	candidateFailed := (candRun != nil && candRun.Status.Phase == v1alpha1.RunPhaseFailed) || (comp != nil && strings.Contains(comp.Status.Message, "candidate task failed"))
	baseFailed := (baseRun != nil && baseRun.Status.Phase == v1alpha1.RunPhaseFailed) || (comp != nil && strings.Contains(comp.Status.Message, "baseline task failed"))

	if candidateFailed || baseFailed {
		var actions []CheckRunAction
		if candidateFailed {
			actions = append(actions, ActionRerunCand)
		}
		if baseFailed {
			actions = append(actions, ActionRerunBase)
		}
		if len(actions) == 0 {
			actions = []CheckRunAction{ActionRerunCand, ActionRerunBase}
		}
		state.Actions = actions
	} else {
		switch comp.Status.Verdict {
		case v1alpha1.ComparisonVerdictInconclusive:
			state.Actions = []CheckRunAction{ActionMore32, ActionRerunBase}
		case v1alpha1.ComparisonVerdictImproved, v1alpha1.ComparisonVerdictRegressed, v1alpha1.ComparisonVerdictUnchanged:
			state.Actions = []CheckRunAction{ActionMore32}
		}
	}

	state.Actions = SanitizeCheckRunActions(state.Actions)
	state.DetailsURL = CheckRunDetailsURL(comp, uiBaseURL, baseRun, candRun)

	return state
}

func isReRunningForNewHead(comparison *v1alpha1.Comparison, candidateRun *v1alpha1.Run) bool {
	if comparison == nil || comparison.Status.Reporting == nil || len(comparison.Status.Reporting.CheckRunIDs) == 0 {
		return false
	}
	headSHA := ""
	if comparison.Spec.PullRequest != nil {
		headSHA = comparison.Spec.PullRequest.HeadSHA
	}
	if headSHA == "" && candidateRun != nil {
		headSHA = candidateRun.Spec.Repo.Commit
	}
	for recordedSHA, checkRunID := range comparison.Status.Reporting.CheckRunIDs {
		if recordedSHA != headSHA && checkRunID != 0 {
			return true
		}
	}
	return false
}

// ComparisonExternalID returns the deterministic external ID for a PR check run.
func ComparisonExternalID(comparisonUID, headSHA string) string {
	if comparisonUID == "" || headSHA == "" {
		return ""
	}
	return fmt.Sprintf("%s/%s", comparisonUID, headSHA)
}
