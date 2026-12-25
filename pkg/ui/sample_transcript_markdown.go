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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

const (
	maxSampleMarkdownNoteBytes  = 2048
	maxSampleMarkdownEntryBytes = 4096
)

// RenderSampleTranscriptMarkdown renders a compact, bounded, agent-readable
// Markdown representation of a SampleTranscriptView.
func RenderSampleTranscriptMarkdown(view SampleTranscriptView, htmlURL string) string {
	var builder strings.Builder
	writeMeta := func(label, value string) {
		if value != "" {
			fmt.Fprintf(&builder, "- **%s:** %s\n", label, value)
		}
	}

	fmt.Fprintf(&builder, "# %s\n\n", EscapeMarkdownCell(cmp.Or(view.SampleID, "Sample Transcript")))
	if view.Repo.Host != "" {
		writeMeta("Repository", EscapeMarkdownCell(view.Repo.String()))
	}
	runURL, evalURL := view.RunLink, cmp.Or(view.EvalDetailLink, view.SamplesLink)
	if view.Namespace != "" && view.RunName != "" {
		runURL = cmp.Or(runURL, runLink(view.Repo, view.RunName, view.LinkNamespace, view.Namespace))
		if evalURL == "" && view.EvalID != "" {
			evalURL = BuildEvalSamplesListLink(view.Namespace, view.RunName, view.EvalID)
		}
	}
	writeMeta("Run", overviewLink(EscapeMarkdownCell(view.RunName), runURL))
	writeMeta("Eval", overviewLink(EscapeMarkdownCell(view.EvalID), evalURL))
	writeMeta("Sample", markdownCode(view.SampleID))
	writeMeta("Namespace", EscapeMarkdownCell(view.LinkNamespace))
	if status := cmp.Or(view.StatusUpper, strings.ToUpper(strings.TrimSpace(view.Status))); status != "" {
		writeMeta("Status", "**"+EscapeMarkdownCell(status)+"**")
	}
	if view.Score != "" && view.Score != "—" {
		writeMeta("Score", "**"+EscapeMarkdownCell(view.Score)+"**")
	}
	latencyText := view.LatencyStr
	if (latencyText == "" || latencyText == "—") && view.LatencySeconds != nil {
		latencyText = FormatLatency(view.LatencySeconds)
	}
	if latencyText != "" && latencyText != "—" {
		writeMeta("Latency", EscapeMarkdownCell(latencyText))
	}
	writeMeta("Tokens", formatSampleTokensMarkdown(view.Tokens, view.TokensStr))
	if errorText := strings.TrimSpace(view.Error); errorText != "" {
		writeMeta("Error", EscapeMarkdownCell(TruncateAtWord(errorText, 240)))
	}
	writeMeta("Links", joinPair(" · ", markdownLink("HTML", htmlURL), markdownLink("JSON", view.JSONLink)))

	if len(view.Scores) > 1 {
		scorerRows := make([][]string, 0, len(view.Scores))
		for _, scorer := range view.Scores {
			name := EscapeMarkdownCell(scorer.Name)
			if scorer.Primary {
				name += " (primary)"
			}
			scorerRows = append(scorerRows, []string{
				name, cmp.Or(EscapeMarkdownCell(scorer.Score), "—"),
				cmp.Or(EscapeMarkdownCell(TruncateAtWord(strings.TrimSpace(scorer.Explanation), maxMarkdownErrorRunes)), "—"),
			})
		}
		writeBoundedMarkdownTable(&builder, "Scorers", []string{"scorer", "score", "explanation"}, scorerRows, "scorers")
	}

	for _, section := range []struct{ heading, content string }{{"Pass Rule", view.Target}, {"Grader Reason", view.Explanation}} {
		if strings.TrimSpace(section.content) != "" {
			fmt.Fprintf(&builder, "\n## %s\n\n", section.heading)
			writeMarkdownCodeBlock(&builder, TruncateMessageBytes(section.content, maxSampleMarkdownNoteBytes))
		}
	}

	artifactsSection := renderSampleArtifactsMarkdown(view.Artifacts)
	builder.WriteString("\n## Transcript\n")
	if len(view.Rows) == 0 {
		builder.WriteString("\nNo transcript events recorded for this sample.\n")
	} else {
		const noticeReserveBytes = 128
		transcriptBudget := maxSummaryMarkdownBytes - builder.Len() - len(artifactsSection) - noticeReserveBytes
		formatEntry := func(index int, row TranscriptRowView, maxContentBytes int) string {
			var entryBuilder strings.Builder
			fmt.Fprintf(&entryBuilder, "\n### %d. %s\n\n", index, EscapeMarkdownCell(cmp.Or(strings.TrimSpace(row.Kind), "event")))
			if row.Content == "" {
				entryBuilder.WriteString("_(empty)_\n")
			} else {
				writeMarkdownCodeBlock(&entryBuilder, TruncateMessageBytes(row.Content, maxContentBytes))
			}
			return entryBuilder.String()
		}
		writtenEntries := 0
		for i, row := range view.Rows {
			entry := formatEntry(i+1, row, maxSampleMarkdownEntryBytes)
			if builder.Len()+len(entry)+len(artifactsSection)+noticeReserveBytes > maxSummaryMarkdownBytes {
				if writtenEntries > 0 || transcriptBudget <= 256 {
					break
				}
				entry = formatEntry(i+1, row, transcriptBudget-96)
			}
			builder.WriteString(entry)
			writtenEntries++
		}
		if omitted := len(view.Rows) - writtenEntries; omitted > 0 {
			fmt.Fprintf(&builder, "\n... (%d more transcript entries omitted; see HTML view)\n", omitted)
		} else if view.IsEventsTruncated && view.EventsTruncatedMessage != "" {
			fmt.Fprintf(&builder, "\n_%s_\n", EscapeMarkdownCell(view.EventsTruncatedMessage))
		}
	}

	builder.WriteString(artifactsSection)
	return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
}

func formatSampleTokensMarkdown(tokens *v1alpha1.EvalTokens, fallback string) string {
	if tokens != nil {
		inputText, outputText := "", ""
		if tokens.Input > 0 {
			inputText = FormatTokens(tokens.Input) + " in"
		}
		if tokens.Output > 0 {
			outputText = FormatTokens(tokens.Output) + " out"
		}
		breakdown := joinPair(" / ", inputText, outputText)
		if tokens.Total > 0 {
			return joinPair(" ", FormatTokens(tokens.Total), wrapParen("", breakdown))
		}
		if breakdown != "" {
			return breakdown
		}
	}
	if fallback != "" && fallback != "—" {
		return EscapeMarkdownCell(fallback)
	}
	return ""
}

func renderSampleArtifactsMarkdown(evalArtifacts []EvalArtifactRow) string {
	if len(evalArtifacts) == 0 {
		return ""
	}
	var builder strings.Builder
	builder.WriteString("\n## Artifacts\n\n")
	for _, artifact := range evalArtifacts[:min(len(evalArtifacts), maxMarkdownTableRows)] {
		sizeText := artifact.SizeText
		if sizeText == "" && artifact.SizeBytes > 0 {
			sizeText = FormatByteSize64(artifact.SizeBytes)
		}
		fmt.Fprintf(&builder, "- %s\n", joinPair(" ", overviewLink(EscapeMarkdownCell(artifact.Name), artifact.Link), wrapParen("", EscapeMarkdownCell(sizeText))))
	}
	if len(evalArtifacts) > maxMarkdownTableRows {
		fmt.Fprintf(&builder, "\n... and %d more artifacts (see HTML view)\n", len(evalArtifacts)-maxMarkdownTableRows)
	}
	return builder.String()
}

// writeMarkdownCodeBlock fences content with a backtick run longer than any inside it to prevent breakout.
func writeMarkdownCodeBlock(builder *strings.Builder, content string) {
	longest, current := 0, 0
	for i := 0; i < len(content); i++ {
		if content[i] == '`' {
			current++
			longest = max(longest, current)
		} else {
			current = 0
		}
	}
	fence := strings.Repeat("`", max(3, longest+1))
	fmt.Fprintf(builder, "%s\n%s\n%s\n", fence, strings.TrimSuffix(content, "\n"), fence)
}
