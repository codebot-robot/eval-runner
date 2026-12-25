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
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

const (
	maxSummaryMarkdownBytes = 32768
	maxMarkdownTableRows    = 30
	maxMarkdownCompactItems = 15
	maxMarkdownErrorRunes   = 120
)

// ComparisonMarkdownOptions supplies optional metadata and links for RenderComparisonMarkdown.
type ComparisonMarkdownOptions struct {
	Comparison   *v1alpha1.Comparison
	BaselineRun  *v1alpha1.Run
	CandidateRun *v1alpha1.Run
	HTMLURL      string
	JSONURL      string
}

type rankedMarkdownRow struct {
	id    string
	tier  int
	cells []string
}

// EscapeMarkdownCell sanitizes an untrusted string for use in Markdown tables and text:
// collapses newlines, HTML-escapes raw tags (<, >), and escapes Markdown formatting characters.
func EscapeMarkdownCell(text string) string {
	return strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ", `\`, `\\`, "<", "&lt;", ">", "&gt;", "|", `\|`, "`", `\`+"`", "*", `\*`, "_", `\_`, "[", `\[`, "]", `\]`).Replace(text)
}

// FormatSuiteEstimateMarkdown formats a single-line markdown summary of a modeled full-suite
// score and delta from a prioritized eval subset, or returns empty when not a subset estimate.
func FormatSuiteEstimateMarkdown(estimate *v1alpha1.SuiteEstimateStatus) string {
	if estimate == nil || !estimate.IsSubset || estimate.TotalEvals <= 0 {
		return ""
	}
	var builder strings.Builder
	fmt.Fprintf(&builder, "Estimated full-suite score: **%.1f%%** (95%% CI `[%.1f%%, %.1f%%]`", estimate.Score*100.0, estimate.ScoreCI.Lower*100.0, estimate.ScoreCI.Upper*100.0)
	if estimate.Delta != nil {
		fmt.Fprintf(&builder, ", Δ **%+.1f pp**", *estimate.Delta*100.0)
		if estimate.DeltaCI != nil {
			fmt.Fprintf(&builder, " `[%+.1f pp, %+.1f pp]`", estimate.DeltaCI.Lower*100.0, estimate.DeltaCI.Upper*100.0)
		}
	}
	fmt.Fprintf(&builder, ") — **%d / %d evals evaluated** (modeled from stratified subset)", estimate.EvaluatedEvals, estimate.TotalEvals)
	if !estimate.HasFullStrataCoverage {
		builder.WriteString(" · *partial strata coverage*")
	}
	return builder.String()
}

// RenderComparisonMarkdown renders a compact, PR-comment- and agent-readable Markdown summary
// for a ComparisonDetailView, leading with the 3-part PR Evidence Summary (targeted/new/changed
// evals, regression sweep, efficiency/quality deltas) before coverage caveats and detail tables.
func RenderComparisonMarkdown(view ComparisonDetailView, options ComparisonMarkdownOptions) string {
	candidateEvals := make(map[string]v1alpha1.EvalStatus)
	if options.CandidateRun != nil {
		for _, evalStatus := range options.CandidateRun.Status.Evals {
			candidateEvals[evalStatus.ID] = evalStatus
		}
	}

	var builder strings.Builder
	title := EscapeMarkdownCell(view.Name)
	if options.Comparison != nil && options.Comparison.Spec.PullRequest != nil && options.Comparison.Spec.PullRequest.Number > 0 {
		pullRequest := options.Comparison.Spec.PullRequest
		title = fmt.Sprintf("%s (PR #%d)", title, pullRequest.Number)
		if pullRequest.Repository != "" {
			title = fmt.Sprintf("%s (PR #%d · %s)", EscapeMarkdownCell(view.Name), pullRequest.Number, EscapeMarkdownCell(pullRequest.Repository))
		}
	}
	verdict, phase, pImprovement := view.Verdict, v1alpha1.ComparisonPhaseCompleted, view.PImprovement
	if verdict == "" {
		verdict = v1alpha1.ComparisonVerdictRunning
	}
	if options.Comparison != nil && options.Comparison.Status.Phase != "" {
		phase = options.Comparison.Status.Phase
	} else if verdict == v1alpha1.ComparisonVerdictRunning {
		phase = v1alpha1.ComparisonPhaseRunning
	}
	if pImprovement == "" {
		pImprovement = "—"
	}
	baselineHeading := "Baseline"
	if view.FallbackBaseline != nil {
		baselineHeading = "Nearest baseline"
	}
	fmt.Fprintf(&builder, "# %s\n\n- **Verdict:** %s (phase: %s, P(improvement): %s)\n- **%s:** %s\n- **Candidate:** %s\n",
		title, verdict, phase, pImprovement, baselineHeading,
		formatRunRef(view.BaseRun, view.BaseCommitShort, view.Repo, view.LinkNamespace, view.Namespace),
		formatRunRef(view.CandRun, view.CandCommitShort, view.Repo, view.LinkNamespace, view.Namespace))
	if view.SelectedEvalSet != "" {
		fmt.Fprintf(&builder, "- **EvalSet filter:** %s\n", EscapeMarkdownCell(view.SelectedEvalSet))
	}
	if view.CandidateSummary != nil {
		fmt.Fprintf(&builder, "- **Candidate results:** %s (no overlapping baseline evals)\n", EscapeMarkdownCell(view.CandidateSummary.Summary))
	}
	if message := strings.TrimSpace(view.Message); message != "" {
		fmt.Fprintf(&builder, "- **Reason:** %s\n", EscapeMarkdownCell(TruncateAtWord(message, 240)))
	}
	if links := joinPair(" · ", markdownLink("HTML", options.HTMLURL), markdownLink("JSON", options.JSONURL)); links != "" {
		fmt.Fprintf(&builder, "- **Links:** %s\n", links)
	}
	writeEvidenceSummaryMarkdown(&builder, view, phase)

	var actionable, attentionNew []rankedMarkdownRow
	var passingNew, inconclusiveItems, unchangedItems, skippedItems []string
	pairedCount, lowPairCount, minPairs, erroredCount := 0, 0, -1, 0
	for _, row := range view.Evals {
		candidateEval := candidateEvals[row.ID]
		errorText := formatEvalErrorText(candidateEval)
		isFailed := candidateEval.Phase == v1alpha1.EvalPhaseFailed || candidateEval.ErrorSamples > 0 || errorText != "" || (row.CandidateOnly && (row.CandidateOutcome == stats.CandidateOnlyOutcomeFailed || strings.Contains(row.Label, "failed")))
		if isFailed {
			erroredCount++
		}
		if errorText == "" {
			errorText = "—"
		}
		escapedID := EscapeMarkdownCell(row.ID)
		samples := joinPair(" · ", markdownLink("cand", row.CandSamplesLink), markdownLink("base", row.BaseSamplesLink))
		if samples == "" {
			samples = "—"
		}
		if row.CandidateOnly {
			isPending := candidateEval.Phase == v1alpha1.EvalPhaseRunning || candidateEval.Phase == v1alpha1.EvalPhasePending
			if !isFailed && !isPending && row.CandidateOutcome != stats.CandidateOnlyOutcomePartial && row.CandRate == "1.00" {
				name := escapedID
				if linked := markdownLink(escapedID, row.CandSamplesLink); linked != "" {
					name = linked
				}
				passingNew = append(passingNew, fmt.Sprintf("%s (%s, n=%d)", name, row.CandRate, row.SamplesRun))
				continue
			}
			tier := 1
			if isFailed {
				tier = 0
			} else if isPending {
				tier = 2
			}
			attentionNew = append(attentionNew, rankedMarkdownRow{row.ID, tier, []string{escapedID, row.CandRate, fmt.Sprintf("%d", row.SamplesRun), EscapeMarkdownCell(row.Label), errorText, samples}})
			continue
		}
		if row.Label == string(v1alpha1.ComparisonEvalLabelSkipped) {
			skippedItems = append(skippedItems, escapedID)
			continue
		}
		pairedCount++
		if row.Pairs < stats.MinPairsToDecide {
			lowPairCount++
			if minPairs < 0 || row.Pairs < minPairs {
				minPairs = row.Pairs
			}
		}
		tier, label := -1, row.Label
		switch {
		case row.Label == string(v1alpha1.ComparisonEvalLabelRegressed):
			tier = 0
		case isFailed:
			tier = 1
			if candidateEval.Phase == v1alpha1.EvalPhaseFailed && !strings.Contains(label, "failed") {
				label = strings.TrimSpace(label + " (failed)")
			}
		case row.RedToGreen:
			tier = 2
			label = "Red → Green"
		case row.Label == string(v1alpha1.ComparisonEvalLabelUnchanged):
			unchangedItems = append(unchangedItems, fmt.Sprintf("%s (%s→%s, n=%d)", escapedID, row.BaseRate, row.CandRate, row.Pairs))
		case strings.HasPrefix(row.Delta, "-") && row.Delta != "-0.00":
			tier = 2
		case row.Label == string(v1alpha1.ComparisonEvalLabelImproved):
			tier = 3
		default:
			inconclusiveItems = append(inconclusiveItems, fmt.Sprintf("%s (%s→%s, n=%d)", escapedID, row.BaseRate, row.CandRate, row.Pairs))
		}
		if tier >= 0 {
			deltaCell := row.Delta
			if row.Delta != "—" && row.CILabel != "—" && row.CILabel != "" {
				deltaCell += " " + row.CILabel
			}
			rateTransition := row.BaseRate + " → " + row.CandRate
			if row.RedToGreen && row.BaseRateValue != nil && row.CandidateRateValue != nil {
				rateTransition = formatScorePercentWhole(*row.BaseRateValue) + " → " + formatScorePercentWhole(*row.CandidateRateValue)
			}
			actionable = append(actionable, rankedMarkdownRow{row.ID, tier, []string{escapedID, rateTransition, deltaCell, fmt.Sprintf("%d", row.Pairs), EscapeMarkdownCell(label), errorText, samples}})
		}
	}

	writeMarkdownCaveats(&builder, view, options, phase, pairedCount, lowPairCount, minPairs, len(skippedItems), len(attentionNew)+len(passingNew), erroredCount)
	if len(actionable) > 0 {
		builder.WriteString("\n## Actionable Findings\n\n")
		writeRankedTable(&builder, []string{"eval", "base → cand", "Δ (95% CI)", "n", "label", "error", "samples"}, actionable)
	}
	if len(attentionNew)+len(passingNew)+len(view.UnrunNewEvals) > 0 {
		passingLabel := "Passing new evals"
		if pairedCount == 0 && view.CandidateSummary != nil {
			fmt.Fprintf(&builder, "\n## Candidate Results (No Baseline Overlap)\n\nNo overlapping completed baseline evals; showing candidate run outcomes (%s).\n\n", EscapeMarkdownCell(view.CandidateSummary.Summary))
			passingLabel = "Passing evals"
		} else {
			builder.WriteString("\n## Candidate-Only New Evals\n\nExcluded from paired verdict and deltas (not present in baseline).\n\n")
		}
		if len(attentionNew) > 0 {
			writeRankedTable(&builder, []string{"eval", "cand", "n", "status", "error", "samples"}, attentionNew)
			if len(passingNew)+len(view.UnrunNewEvals) > 0 {
				builder.WriteString("\n")
			}
		}
		sort.Strings(passingNew)
		writeCompactList(&builder, passingLabel, passingNew)
		unrunItems := make([]string, len(view.UnrunNewEvals))
		for index, evalID := range view.UnrunNewEvals {
			unrunItems[index] = EscapeMarkdownCell(evalID)
		}
		writeCompactList(&builder, "Unrun new evals", unrunItems)
	}
	if len(inconclusiveItems)+len(unchangedItems)+len(skippedItems) > 0 {
		builder.WriteString("\n## Other Paired Evals\n\n")
		writeCompactList(&builder, "Inconclusive", inconclusiveItems)
		writeCompactList(&builder, "Unchanged", unchangedItems)
		writeCompactList(&builder, "Skipped", skippedItems)
	}
	return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
}

func writeEvidenceSummaryMarkdown(builder *strings.Builder, view ComparisonDetailView, phase v1alpha1.ComparisonPhase) {
	summary := view.EvidenceSummary
	if summary == nil {
		if view.Phase == "" {
			view.Phase = phase
		}
		summary = buildComparisonEvidenceSummary(&view)
	}
	if summary == nil {
		return
	}

	fmt.Fprintf(builder, "\n## PR Evidence Summary — %s\n\n", EscapeMarkdownCell(summary.Headline))
	if len(summary.TargetedEvals) > 0 {
		builder.WriteString("### Targeted, New, & Changed Evals\n\n")
		headers := []string{"eval", "signal", "rate / Δ", "n", "latency", "cost"}
		builder.WriteString("| " + strings.Join(headers, " | ") + " |\n|" + strings.Repeat(" --- |", len(headers)) + "\n")
		for _, eval := range summary.TargetedEvals[:min(len(summary.TargetedEvals), maxMarkdownTableRows)] {
			samples := "—"
			if eval.SamplesRun > 0 {
				samples = fmt.Sprintf("%d", eval.SamplesRun)
			} else if eval.Pairs > 0 {
				samples = fmt.Sprintf("%d", eval.Pairs)
			}
			fmt.Fprintf(builder, "| %s | %s | %s | %s | %s | %s |\n",
				EscapeMarkdownCell(eval.ID),
				EscapeMarkdownCell(strings.Join(eval.Reasons, ", ")),
				formatEvidenceRateMarkdown(eval),
				samples,
				cmp.Or(EscapeMarkdownCell(eval.Latency), "—"),
				cmp.Or(EscapeMarkdownCell(cmp.Or(eval.CandCostStr, eval.CostStr)), "—"),
			)
		}
		if len(summary.TargetedEvals) > maxMarkdownTableRows {
			fmt.Fprintf(builder, "\n... and %d more evals (see HTML view)\n", len(summary.TargetedEvals)-maxMarkdownTableRows)
		}
		builder.WriteString("\n")
	} else {
		builder.WriteString("- **Targeted, new, & changed evals:** None\n")
	}
	if summary.UnrunNewEvalsCount > 0 {
		fmt.Fprintf(builder, "- **New evals not run:** %d (see below)\n", summary.UnrunNewEvalsCount)
	}
	fmt.Fprintf(builder, "- **Regression sweep:** %s\n", EscapeMarkdownCell(summary.RegressionSweep.Summary))
	fmt.Fprintf(builder, "- **Efficiency & quality delta:** Quality %s · Latency %s · Tokens %s · Cost %s\n",
		cmp.Or(EscapeMarkdownCell(summary.Deltas.Quality.Text), "—"),
		cmp.Or(EscapeMarkdownCell(summary.Deltas.Latency.Text), "—"),
		cmp.Or(EscapeMarkdownCell(summary.Deltas.Tokens.Text), "—"),
		cmp.Or(EscapeMarkdownCell(summary.Deltas.Cost.Text), "—"),
	)
}

func formatEvidenceRateMarkdown(eval ComparisonEvidenceEval) string {
	rateLink := func(rate, link string) string {
		text := cmp.Or(EscapeMarkdownCell(rate), "—")
		if linked := markdownLink(text, link); linked != "" {
			return linked
		}
		return text
	}
	if eval.CandidateOnly {
		suffix := " (new)"
		if eval.ZeroOverlap {
			suffix = " (no baseline)"
		}
		return rateLink(eval.CandRate, eval.CandSamplesLink) + suffix
	}
	baseRate, candidateRate := eval.BaseRate, eval.CandRate
	if eval.RedToGreen {
		baseRate = cmp.Or(eval.BaseRatePercent, baseRate)
		candidateRate = cmp.Or(eval.CandidateRatePercent, candidateRate)
	}
	cell := rateLink(baseRate, eval.BaseSamplesLink) + " → " + rateLink(candidateRate, eval.CandSamplesLink)
	if eval.Delta != "" && eval.Delta != "—" {
		cell += fmt.Sprintf(" (%s)", EscapeMarkdownCell(eval.Delta))
	}
	return cell
}

func writeMarkdownCaveats(builder *strings.Builder, view ComparisonDetailView, options ComparisonMarkdownOptions, phase v1alpha1.ComparisonPhase, pairedCount, lowPairCount, minPairs, skippedCount, executedNewCount, erroredCount int) {
	var caveats []string
	if phase == v1alpha1.ComparisonPhaseRunning {
		caveats = append(caveats, "**In progress:** comparison is still running.")
	}
	if view.FallbackBaseline != nil {
		label := view.FallbackBaselineLabel
		if label == "" {
			label = "nearest baseline"
		}
		caveats = append(caveats, fmt.Sprintf("**Fallback baseline:** exact base commit baseline had no overlapping completed evals; evaluated against %s (`%s`).", EscapeMarkdownCell(label), EscapeMarkdownCell(view.FallbackBaseline.Run)))
	}
	if pairedCount == 0 && view.CandidateSummary != nil {
		caveats = append(caveats, fmt.Sprintf("**No overlapping baseline evals:** candidate run executed %d eval(s) (%s); no paired verdict or deltas computed.", view.CandidateSummary.Total, EscapeMarkdownCell(view.CandidateSummary.Summary)))
	}
	if lowPairCount > 0 {
		caveats = append(caveats, fmt.Sprintf("**Low sample count:** %d of %d paired evals have fewer than %d paired samples (min n=%d).", lowPairCount, pairedCount, stats.MinPairsToDecide, minPairs))
	}
	subsetRun, subsetTotal, suiteLine := pairedCount, pairedCount+skippedCount, ""
	if view.SelectedEvalSet == "" {
		if options.Comparison != nil && options.Comparison.Status.SuiteEstimate != nil && options.Comparison.Status.SuiteEstimate.IsSubset && options.Comparison.Status.SuiteEstimate.TotalEvals > 0 {
			subsetRun, subsetTotal = options.Comparison.Status.SuiteEstimate.EvaluatedEvals, options.Comparison.Status.SuiteEstimate.TotalEvals
			suiteLine = FormatSuiteEstimateMarkdown(options.Comparison.Status.SuiteEstimate)
		} else if view.SuiteEstimate != nil && view.SuiteEstimate.TotalEvals > 0 {
			subsetRun, subsetTotal = view.SuiteEstimate.EvaluatedEvals, view.SuiteEstimate.TotalEvals
		} else if options.BaselineRun != nil && options.BaselineRun.Status.Discovery != nil && options.BaselineRun.Status.Discovery.EvalCount > pairedCount {
			subsetTotal = options.BaselineRun.Status.Discovery.EvalCount
		}
	}
	if subsetTotal > subsetRun {
		caveats = append(caveats, strings.TrimSpace(fmt.Sprintf("**Subset execution:** %d / %d evals paired. %s", subsetRun, subsetTotal, suiteLine)))
	}
	if unrunCount := len(view.UnrunNewEvals); unrunCount > 0 {
		caveats = append(caveats, fmt.Sprintf("**Candidate-only new evals:** %d of %d new evals executed (%d unrun); excluded from paired verdict and deltas.", executedNewCount, max(view.DiscoveredNewEvalsCount, executedNewCount+unrunCount), unrunCount))
	} else if executedNewCount > 0 && pairedCount > 0 {
		caveats = append(caveats, fmt.Sprintf("**Candidate-only new evals:** %d new eval(s) executed (not in baseline; excluded from paired verdict and deltas).", executedNewCount))
	}
	if erroredCount > 0 {
		caveats = append(caveats, fmt.Sprintf("**Errors:** %d candidate eval(s) failed or reported sample errors.", erroredCount))
	}
	if len(caveats) > 0 {
		builder.WriteString("\n## Coverage & Caveats\n\n- " + strings.Join(caveats, "\n- ") + "\n")
	}
}

func writeRankedTable(builder *strings.Builder, headers []string, items []rankedMarkdownRow) {
	sort.SliceStable(items, func(i, j int) bool {
		return items[i].tier < items[j].tier || (items[i].tier == items[j].tier && items[i].id < items[j].id)
	})
	builder.WriteString("| " + strings.Join(headers, " | ") + " |\n|" + strings.Repeat(" --- |", len(headers)) + "\n")
	for _, item := range items[:min(len(items), maxMarkdownTableRows)] {
		builder.WriteString("| " + strings.Join(item.cells, " | ") + " |\n")
	}
	if len(items) > maxMarkdownTableRows {
		fmt.Fprintf(builder, "\n... and %d more evals (see HTML view)\n", len(items)-maxMarkdownTableRows)
	}
}

func writeCompactList(builder *strings.Builder, heading string, items []string) {
	if len(items) > 0 {
		fmt.Fprintf(builder, "- **%s (%d):** %s\n", heading, len(items), stats.FormatIDList(items, maxMarkdownCompactItems))
	}
}

func formatRunRef(runName, commitShort string, repoRef RepoRef, linkNamespace, namespace string) string {
	runPart, commitPart := "", ""
	if runName != "" {
		runPart = markdownLink(EscapeMarkdownCell(runName), runLink(repoRef, runName, linkNamespace, namespace))
	}
	if commitShort != "" {
		commitPart = fmt.Sprintf("(`%s`)", EscapeMarkdownCell(commitShort))
	}
	if formatted := joinPair(" ", runPart, commitPart); formatted != "" {
		return formatted
	}
	return "—"
}

func formatEvalErrorText(evalStatus v1alpha1.EvalStatus) string {
	summary := strings.TrimSpace(evalStatus.ErrorSummary)
	if summary == "" && evalStatus.Phase == v1alpha1.EvalPhaseFailed {
		summary = strings.TrimSpace(evalStatus.Message)
	}
	if summary != "" {
		escaped := EscapeMarkdownCell(TruncateAtWord(summary, maxMarkdownErrorRunes))
		if evalStatus.ErrorSamples > 0 {
			return fmt.Sprintf("%d err: %s", evalStatus.ErrorSamples, escaped)
		}
		return escaped
	}
	if evalStatus.ErrorSamples > 0 {
		if evalStatus.Samples > 0 {
			return fmt.Sprintf("%d/%d samples errored", evalStatus.ErrorSamples, evalStatus.Samples)
		}
		return fmt.Sprintf("%d err", evalStatus.ErrorSamples)
	}
	return ""
}

func markdownLink(label, rawURL string) string {
	if rawURL == "" {
		return ""
	}
	return fmt.Sprintf("[%s](%s)", label, strings.NewReplacer(")", "%29", " ", "%20", "\n", "", "\r", "").Replace(rawURL))
}

func joinPair(separator, first, second string) string {
	if first != "" && second != "" {
		return first + separator + second
	}
	return first + second
}

func truncateUTF8Markdown(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	const notice = "\n\n... (truncated; see HTML view)\n"
	cut := max(limit-len(notice), 0)
	if newline := strings.LastIndex(text[:cut], "\n"); newline > 0 {
		cut = newline
	} else {
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut--
		}
	}
	return text[:cut] + notice
}
