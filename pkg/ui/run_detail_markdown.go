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
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

// RenderRunDetailMarkdown renders a compact, agent-readable Markdown summary
// for a RunDetailView, surfacing failing and errored evals first.
func RenderRunDetailMarkdown(view RunDetailView, htmlURL string) string {
	var builder strings.Builder
	writeMeta := func(label, value string) {
		if value != "" {
			fmt.Fprintf(&builder, "- **%s:** %s\n", label, value)
		}
	}

	fmt.Fprintf(&builder, "# %s\n\n", EscapeMarkdownCell(view.Name))
	repoText := view.RepoURL
	if view.Repo.Host != "" {
		repoText = view.Repo.String()
	}
	writeMeta("Repository", EscapeMarkdownCell(repoText))
	writeMeta("Branch", EscapeMarkdownCell(view.Branch))
	writeMeta("Commit", markdownCode(cmp.Or(view.CommitShort, ShortCommit(view.Commit))))
	writeMeta("Model", EscapeMarkdownCell(view.Model))
	writeMeta("Namespace", EscapeMarkdownCell(view.LinkNamespace))
	writeMeta("Phase", EscapeMarkdownCell(string(view.Phase)))
	writeMeta("Progress", formatRunProgressMarkdown(view))
	if view.MeanSuccessRate != "" {
		writeMeta("Overall score", joinPair(" ", "**"+EscapeMarkdownCell(view.MeanSuccessRate)+"**", wrapParen("range ", markdownCode(view.SuccessRateRange))))
	}
	if view.SuiteEstimate != nil {
		writeMeta("Suite estimate", fmt.Sprintf("**%s** (95%% CI %s, %s)", EscapeMarkdownCell(view.SuiteEstimate.Score), markdownCode(view.SuiteEstimate.ScoreCI), EscapeMarkdownCell(view.SuiteEstimate.CoverageText)))
	}
	writeMeta("Cost", EscapeMarkdownCell(view.TotalCost))
	writeMeta("Latency (p50/p95)", EscapeMarkdownCell(view.LatencySummary))
	writeMeta("Tokens", EscapeMarkdownCell(view.TokensSummary))
	writeMeta("EvalSet filter", EscapeMarkdownCell(view.SelectedEvalSet))
	writeMeta("Message", EscapeMarkdownCell(TruncateAtWord(strings.TrimSpace(view.Message), 240)))
	if view.TotalErrorSamples > 0 {
		writeMeta("Sample errors", fmt.Sprintf("%d sample error(s) across %d eval(s)", view.TotalErrorSamples, view.ErrorEvals))
	}
	writeMeta("Prebuilds", formatPrebuildsMarkdown(view.Prebuilds))
	writeMeta("Links", joinPair(" · ", markdownLink("HTML", htmlURL), markdownLink("JSON", view.JSONLink)))

	if len(view.Evals) == 0 {
		emptyMessage := "\nNo evals recorded yet.\n"
		if view.SelectedEvalSet != "" {
			emptyMessage = "\nNo evals match the active evalSet filter.\n"
		}
		return truncateUTF8Markdown(builder.String()+emptyMessage, maxSummaryMarkdownBytes)
	}

	isErrored := func(row RunEvalRow) bool {
		return row.Phase == v1alpha1.EvalPhaseFailed || row.ErrorSamples > 0 || strings.TrimSpace(row.ErrorSummary) != ""
	}
	sortRate := func(row RunEvalRow) float64 {
		if rate := cmp.Or(row.SuccessRate, row.MeanScore); rate != nil {
			return *rate
		}
		return -1
	}
	var attention, remaining []RunEvalRow
	for _, row := range view.Evals {
		if rate := cmp.Or(row.SuccessRate, row.MeanScore); isErrored(row) || (rate != nil && classifyEvalStatusBucket(*rate, false) == EvalStatusBucketFailing) {
			attention = append(attention, row)
		} else {
			remaining = append(remaining, row)
		}
	}
	slices.SortFunc(attention, func(left, right RunEvalRow) int {
		if leftErrored, rightErrored := isErrored(left), isErrored(right); leftErrored != rightErrored {
			if leftErrored {
				return -1
			}
			return 1
		}
		return cmp.Or(cmp.Compare(sortRate(left), sortRate(right)), cmp.Compare(left.ID, right.ID))
	})

	formatRowPrefix := func(row RunEvalRow) []string {
		ciLabel := ""
		if row.CILabel != "—" {
			ciLabel = row.CILabel
		}
		samples := cmp.Or(EscapeMarkdownCell(row.ProgressText), "—")
		if row.Samples > 0 {
			samples = fmt.Sprintf("%d/%d", row.Successes, row.Samples)
		}
		return []string{overviewLink(EscapeMarkdownCell(row.ID), row.SamplesLink), cmp.Or(EscapeMarkdownCell(string(row.Phase)), "—"), cmp.Or(overviewScoreText(false, row.RateStr, ciLabel), "—"), samples}
	}
	attentionRows, remainingRows := make([][]string, 0, len(attention)), make([][]string, 0, len(remaining))
	for _, row := range attention {
		errorText := formatEvalErrorText(v1alpha1.EvalStatus{Phase: row.Phase, Samples: row.Samples, ErrorSamples: row.ErrorSamples, ErrorSummary: row.ErrorSummary, Message: row.Message})
		attentionRows = append(attentionRows, append(formatRowPrefix(row), cmp.Or(errorText, "—")))
	}
	for _, row := range remaining {
		remainingRows = append(remainingRows, append(formatRowPrefix(row), cmp.Or(EscapeMarkdownCell(row.LatencyStr), "—"), cmp.Or(EscapeMarkdownCell(row.CostStr), "—")))
	}

	writeBoundedMarkdownTable(&builder, "Failing & Errored Evals", []string{"eval", "phase", "score (95% CI)", "n", "error"}, attentionRows, "evals")
	remainingHeading := "Evals"
	if len(attentionRows) > 0 {
		remainingHeading = "Passing & Remaining Evals"
	}
	writeBoundedMarkdownTable(&builder, remainingHeading, []string{"eval", "phase", "score (95% CI)", "n", "latency", "cost"}, remainingRows, "evals")
	return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
}

func formatRunProgressMarkdown(view RunDetailView) string {
	evalPart, samplePart := "", EscapeMarkdownCell(view.SampleRange)
	if view.EvalsSummary != "" {
		evalPart = EscapeMarkdownCell(view.EvalsSummary) + " evals"
		if view.EvalsFailed > 0 {
			evalPart += fmt.Sprintf(" (%d failed)", view.EvalsFailed)
		}
	}
	if view.TotalSamples > 0 {
		samplePart = joinPair(" ", fmt.Sprintf("%d samples", view.TotalSamples), wrapParen("", EscapeMarkdownCell(view.SampleRange)))
	}
	return joinPair(" · ", evalPart, samplePart)
}

func formatPrebuildsMarkdown(prebuilds []v1alpha1.PrebuildStatus) string {
	parts := make([]string, 0, len(prebuilds))
	for _, prebuild := range prebuilds {
		detail := joinPair(": ", cmp.Or(EscapeMarkdownCell(string(prebuild.Phase)), "Unknown"), EscapeMarkdownCell(TruncateAtWord(strings.TrimSpace(prebuild.Message), maxMarkdownErrorRunes)))
		parts = append(parts, fmt.Sprintf("%s (%s)", EscapeMarkdownCell(cmp.Or(prebuild.Name, "prebuild")), detail))
	}
	return strings.Join(parts, " · ")
}

func wrapParen(prefix, value string) string {
	if value == "" {
		return ""
	}
	return "(" + prefix + value + ")"
}

func markdownCode(text string) string {
	if cleaned := strings.NewReplacer("\r\n", " ", "\r", " ", "\n", " ", "`", "'").Replace(strings.TrimSpace(text)); cleaned != "" {
		return "`" + cleaned + "`"
	}
	return ""
}
