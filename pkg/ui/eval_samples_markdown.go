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
	"strings"
)

// RenderEvalSamplesListMarkdown renders a compact, bounded, agent-readable
// Markdown summary of an EvalSamplesListView, surfacing failing and errored
// samples first followed by remaining samples and captured artifacts.
func RenderEvalSamplesListMarkdown(view EvalSamplesListView, htmlURL string) string {
	var erroredRows, failingRows, remainingRows [][]string
	var passCount, failCount, errorCount int
	for _, row := range view.Samples {
		kind, statusLabel := evalSampleStatus(row)
		latencyText := row.LatencyStr
		if (latencyText == "" || latencyText == "—") && row.LatencySeconds != nil {
			latencyText = FormatLatency(row.LatencySeconds)
		}
		cells := []string{
			overviewLink(EscapeMarkdownCell(cmp.Or(row.ID, "(unnamed)")), row.Link),
			statusLabel,
			cmp.Or(EscapeMarkdownCell(row.Score), "—"),
			EscapeMarkdownCell(cmp.Or(latencyText, "—")),
			cmp.Or(formatSampleTokensMarkdown(row.Tokens, row.TokensStr), "—"),
		}
		switch kind {
		case "error":
			errorCount++
			errorSummary := cmp.Or(strings.TrimSpace(row.Error), strings.TrimSpace(row.Explanation))
			erroredRows = append(erroredRows, append(cells, cmp.Or(EscapeMarkdownCell(TruncateAtWord(errorSummary, maxMarkdownErrorRunes)), "—")))
		case "fail":
			failCount++
			errorSummary := cmp.Or(strings.TrimSpace(row.Error), strings.TrimSpace(row.Explanation))
			failingRows = append(failingRows, append(cells, cmp.Or(EscapeMarkdownCell(TruncateAtWord(errorSummary, maxMarkdownErrorRunes)), "—")))
		default:
			if kind == "pass" {
				passCount++
			}
			remainingRows = append(remainingRows, cells)
		}
	}

	var builder strings.Builder
	writeMeta := func(label, value string) {
		if value != "" {
			fmt.Fprintf(&builder, "- **%s:** %s\n", label, value)
		}
	}

	fmt.Fprintf(&builder, "# %s\n\n", EscapeMarkdownCell(cmp.Or(view.EvalID, "Eval Samples")))
	if view.Repo.Host != "" {
		writeMeta("Repository", EscapeMarkdownCell(view.Repo.String()))
	}
	runURL := view.RunLink
	if runURL == "" && view.Namespace != "" && view.RunName != "" {
		runURL = runLink(view.Repo, view.RunName, view.LinkNamespace, view.Namespace)
	}
	writeMeta("Run", overviewLink(EscapeMarkdownCell(view.RunName), runURL))
	writeMeta("Eval", overviewLink(EscapeMarkdownCell(view.EvalID), view.EvalDetailLink))
	writeMeta("Namespace", EscapeMarkdownCell(view.LinkNamespace))
	writeMeta("Phase", EscapeMarkdownCell(string(view.Phase)))
	writeMeta("Commit", markdownCode(ShortCommit(view.Commit)))
	writeMeta("Model", EscapeMarkdownCell(view.Model))
	writeMeta("Samples", formatEvalSamplesSummaryMarkdown(view, passCount, failCount, errorCount))
	writeMeta("Message", EscapeMarkdownCell(TruncateAtWord(strings.TrimSpace(view.EvalMessage), 240)))
	errorSummary := strings.TrimSpace(view.ErrorSummary)
	if errorSummary == strings.TrimSpace(view.EvalMessage) {
		errorSummary = ""
	}
	errorPrefix := ""
	if view.ErrorSamples > 0 {
		errorPrefix = fmt.Sprintf("%d sample error(s)", view.ErrorSamples)
	}
	writeMeta("Sample errors", joinPair(": ", errorPrefix, EscapeMarkdownCell(TruncateAtWord(errorSummary, 240))))
	writeMeta("Warning", EscapeMarkdownCell(TruncateAtWord(strings.TrimSpace(view.WarningMessage), 240)))
	writeMeta("Links", joinPair(" · ", markdownLink("HTML", htmlURL), markdownLink("JSON", view.JSONLink)))

	if len(view.Samples) == 0 {
		emptyMessage := cmp.Or(strings.TrimSpace(view.NoResultsMessage), "No samples recorded for this eval.")
		fmt.Fprintf(&builder, "\n%s\n", EscapeMarkdownCell(emptyMessage))
		builder.WriteString(renderSampleArtifactsMarkdown(view.Artifacts))
		return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
	}

	attentionRows := append(erroredRows, failingRows...)
	writeBoundedMarkdownTable(&builder, "Failing & Errored Samples", []string{"sample", "status", "score", "latency", "tokens", "error"}, attentionRows, "samples")
	remainingHeading := "Samples"
	if len(attentionRows) > 0 {
		remainingHeading = "Passing & Remaining Samples"
	}
	writeBoundedMarkdownTable(&builder, remainingHeading, []string{"sample", "status", "score", "latency", "tokens"}, remainingRows, "samples")
	builder.WriteString(renderSampleArtifactsMarkdown(view.Artifacts))
	return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
}

func evalSampleStatus(row EvalSampleRow) (kind, label string) {
	status := strings.ToLower(strings.TrimSpace(row.Status))
	switch {
	case status == "pass":
		return "pass", "PASS"
	case status == "error" || (status != "fail" && strings.TrimSpace(row.Error) != ""):
		return "error", "**ERROR**"
	case status == "fail":
		return "fail", "**FAIL**"
	case status != "":
		return status, EscapeMarkdownCell(strings.ToUpper(status))
	default:
		return "", "—"
	}
}

func formatEvalSamplesSummaryMarkdown(view EvalSamplesListView, passCount, failCount, errorCount int) string {
	totalSamples := max(view.TotalSamples, len(view.Samples))
	if totalSamples == 0 {
		return ""
	}
	if view.TotalPages > 1 && len(view.Samples) < totalSamples && view.ShowingEnd >= view.ShowingStart && view.ShowingStart > 0 {
		return fmt.Sprintf("%d total (page %d/%d, showing %d–%d)", totalSamples, view.Page, view.TotalPages, view.ShowingStart, view.ShowingEnd)
	}
	var parts []string
	if passCount > 0 {
		parts = append(parts, fmt.Sprintf("%d pass", passCount))
	}
	if failCount > 0 {
		parts = append(parts, fmt.Sprintf("%d fail", failCount))
	}
	if errorCount > 0 {
		parts = append(parts, fmt.Sprintf("%d error", errorCount))
	}
	return joinPair(" ", fmt.Sprintf("%d", totalSamples), wrapParen("", strings.Join(parts, ", ")))
}
