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
	"strconv"
	"strings"
)

// RenderRepoOverviewMarkdown renders a compact, agent-readable Markdown summary
// for a RepoOverviewView, surfacing failing and errored evals first while
// preserving the requested sort order.
func RenderRepoOverviewMarkdown(view RepoOverviewView, htmlURL string) string {
	var builder strings.Builder
	writeMeta := func(label, value string) {
		if value != "" {
			fmt.Fprintf(&builder, "- **%s:** %s\n", label, value)
		}
	}
	title := cmp.Or(view.Repo.Name, "Repository Overview")
	if view.Repo.Host != "" {
		title = view.Repo.String()
	}
	fmt.Fprintf(&builder, "# %s\n\n", EscapeMarkdownCell(title))

	if view.Branch != "" {
		commitPart := cmp.Or(view.OverallCommitShort, ShortCommit(view.OverallCommitSHA))
		if commitPart != "" {
			commitPart = "`" + EscapeMarkdownCell(commitPart) + "`"
		}
		branchLine := EscapeMarkdownCell(view.Branch)
		if detail := joinPair(" · ", commitPart, EscapeMarkdownCell(view.OverallTimeUTC)); detail != "" {
			branchLine += " (" + detail + ")"
		}
		writeMeta("Branch", branchLine)
	}
	modelLine := EscapeMarkdownCell(view.Model)
	if view.IsModelComparison {
		modelLine = fmt.Sprintf("compare (%d models)", len(view.ModelSummaries))
	}
	writeMeta("Model", modelLine)
	writeMeta("Namespace", EscapeMarkdownCell(view.LinkNamespace))
	var filters []string
	for _, pair := range [][2]string{{"cohort", view.Cohort}, {"evalSet", view.ActiveEvalSet}, {"suite", view.ActiveSuite}, {"status", string(view.ActiveStatus)}, {"q", view.SearchQuery}, {"sort", string(view.ActiveSort)}} {
		if pair[1] != "" && !(pair[0] == "status" && pair[1] == string(EvalStatusBucketAll)) && !(pair[0] == "sort" && pair[1] == string(EvalSortScoreAsc)) {
			filters = append(filters, pair[0]+"="+EscapeMarkdownCell(pair[1]))
		}
	}
	writeMeta("Filters", strings.Join(filters, " · "))

	if view.IsEmpty {
		writeMeta("Status", "No baseline eval runs found.")
	} else if !view.IsModelComparison {
		scoreText := fmt.Sprintf("— (%d tracked evals)", view.TrackedEvalsCount)
		if score := overviewScoreText(view.HasOverallScore, view.OverallScorePercent, ""); score != "" {
			scoreText = fmt.Sprintf("%s (n=%d, %d tracked evals)", joinPair(" ", "**"+score+"**", EscapeMarkdownCell(view.OverallCIPercent)), view.OverallSamples, view.TrackedEvalsCount)
		}
		showing := ""
		if view.ShowingCount != view.TrackedEvalsCount {
			showing = fmt.Sprintf(" (showing %d of %d)", view.ShowingCount, view.TrackedEvalsCount)
		}
		writeMeta("Overall score", scoreText)
		writeMeta("Status breakdown", fmt.Sprintf("%d passing · %d partial · %d failing · %d errored%s", view.PassingCount, view.PartialCount, view.FailingCount, view.ErroredCount, showing))
	}
	if view.InProgressRunsCount > 0 {
		label := "1 active run"
		if view.InProgressRunsCount > 1 {
			label = fmt.Sprintf("%d active runs", view.InProgressRunsCount)
		}
		writeMeta("In-progress runs", overviewLink(label, view.InProgressRunsLink))
	}
	writeMeta("Links", joinPair(" · ", markdownLink("HTML", htmlURL), markdownLink("JSON", view.JSONLink)))
	if view.IsEmpty {
		return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
	}

	headers := []string{"eval", "status", "score (95% CI)", "n", "error"}
	if view.IsModelComparison {
		modelRows := make([][]string, 0, len(view.ModelSummaries))
		headers = []string{"eval"}
		for _, summary := range view.ModelSummaries {
			headers = append(headers, EscapeMarkdownCell(summary.Model))
			commit := "—"
			if summary.CommitShort != "" {
				commit = "`" + EscapeMarkdownCell(summary.CommitShort) + "`"
			}
			modelRows = append(modelRows, []string{overviewLink(EscapeMarkdownCell(summary.Model), summary.FilterLink), cmp.Or(overviewScoreText(summary.HasScore, summary.ScorePercent, summary.CIPercent), "—"), strconv.Itoa(summary.Samples), strconv.Itoa(summary.TrackedEvalsCount), commit})
		}
		if view.HasModelPairDelta {
			headers = append(headers, EscapeMarkdownCell(cmp.Or(view.PairDeltaLabel, "Δ")))
		}
		writeBoundedMarkdownTable(&builder, "Models", []string{"model", "score (95% CI)", "n", "evals", "commit"}, modelRows, "models")
	}
	if len(view.Evals) == 0 {
		builder.WriteString("\nNo evals match the active filters.\n")
		return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
	}

	var attentionRows [][]string
	var partialItems, passingItems, otherItems []string
	for _, row := range view.Evals {
		nameCell := overviewLink(EscapeMarkdownCell(row.ID), row.EvalLink)
		if view.IsModelComparison {
			needsAttention, cells := false, []string{nameCell}
			for _, cell := range row.ModelCells {
				text := overviewScoreText(cell.HasScore, cell.ScorePercent, "")
				if cell.IsErrored {
					needsAttention, text = true, joinPair(": ", "errored", EscapeMarkdownCell(TruncateAtWord(cell.ErrorMessage, maxMarkdownErrorRunes)))
				} else if cell.HasScore && classifyEvalStatusBucket(cell.Point, false) == EvalStatusBucketFailing {
					needsAttention = true
				}
				cells = append(cells, cmp.Or(overviewLink(text, cell.EvalLink), "—"))
			}
			if view.HasModelPairDelta {
				cells = append(cells, cmp.Or(EscapeMarkdownCell(row.DeltaStr), "—"))
			}
			if needsAttention {
				attentionRows = append(attentionRows, cells)
			} else {
				otherItems = append(otherItems, nameCell)
			}
			continue
		}
		bucket := EvalStatusBucketErrored
		if !row.IsErrored {
			bucket = cmp.Or(row.StatusBucket, classifyEvalStatusBucket(row.Point, false))
		}
		if bucket == EvalStatusBucketErrored || bucket == EvalStatusBucketFailing {
			samples := "—"
			if row.Samples > 0 {
				samples = strconv.Itoa(row.Samples)
			}
			scoreCell := cmp.Or(overviewScoreText(row.HasScore, row.ScorePercent, row.CIPercent), "—")
			if row.DeltaStr != "" && row.DeltaStr != "—" {
				scoreCell = joinPair(" · ", scoreCell, "Δ "+EscapeMarkdownCell(row.DeltaStr))
			}
			attentionRows = append(attentionRows, []string{nameCell, EscapeMarkdownCell(string(bucket)), scoreCell, samples, cmp.Or(EscapeMarkdownCell(TruncateAtWord(row.ErrorMessage, maxMarkdownErrorRunes)), "—")})
		} else if item := fmt.Sprintf("%s (%s, n=%d)", nameCell, cmp.Or(EscapeMarkdownCell(row.ScorePercent), "—"), row.Samples); bucket == EvalStatusBucketPartial {
			partialItems = append(partialItems, item)
		} else {
			passingItems = append(passingItems, item)
		}
	}

	writeBoundedMarkdownTable(&builder, "Failing & Errored Evals", headers, attentionRows, "evals")
	if len(partialItems)+len(passingItems)+len(otherItems) > 0 {
		heading := "\n## Evals\n\n"
		if len(attentionRows) > 0 {
			heading = "\n## Remaining Evals\n\n"
		}
		builder.WriteString(heading)
		writeCompactList(&builder, "Partial", partialItems)
		writeCompactList(&builder, "Passing", passingItems)
		writeCompactList(&builder, "Other evals", otherItems)
	}
	return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
}

func overviewScoreText(hasScore bool, scorePercent, ciPercent string) string {
	if !hasScore && (scorePercent == "" || scorePercent == "—") {
		return ""
	}
	return joinPair(" ", EscapeMarkdownCell(scorePercent), EscapeMarkdownCell(ciPercent))
}

func overviewLink(label, rawURL string) string {
	if label == "" {
		return ""
	}
	return cmp.Or(markdownLink(label, rawURL), label)
}

func writeBoundedMarkdownTable(builder *strings.Builder, heading string, headers []string, rows [][]string, itemNoun string) {
	if len(rows) == 0 {
		return
	}
	fmt.Fprintf(builder, "\n## %s\n\n| %s |\n|%s\n", heading, strings.Join(headers, " | "), strings.Repeat(" --- |", len(headers)))
	for _, row := range rows[:min(len(rows), maxMarkdownTableRows)] {
		builder.WriteString("| " + strings.Join(row, " | ") + " |\n")
	}
	if len(rows) > maxMarkdownTableRows {
		fmt.Fprintf(builder, "\n... and %d more %s (see HTML view)\n", len(rows)-maxMarkdownTableRows, itemNoun)
	}
}
