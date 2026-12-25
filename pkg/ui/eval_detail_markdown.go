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

// RenderRepoEvalDetailMarkdown renders a compact, agent-readable Markdown summary
// for a RepoEvalDetailView, including current score, per-model breakdown, recent
// branch executions, and recent pull request runs.
func RenderRepoEvalDetailMarkdown(view RepoEvalDetailView, htmlURL string) string {
	var builder strings.Builder
	writeMeta := func(label, value string) {
		if value != "" {
			fmt.Fprintf(&builder, "- **%s:** %s\n", label, value)
		}
	}

	fmt.Fprintf(&builder, "# %s\n\n", EscapeMarkdownCell(cmp.Or(view.EvalID, "Eval Detail")))
	repoLabel := view.Repo.Name
	if view.Repo.Host != "" {
		repoLabel = view.Repo.String()
	}
	writeMeta("Repository", EscapeMarkdownCell(repoLabel))
	writeMeta("EvalSet", EscapeMarkdownCell(view.EvalSet))
	if view.Branch != "" {
		commitPart := cmp.Or(view.LatestCommitShort, ShortCommit(view.LatestCommitSHA))
		if commitPart != "" {
			commitPart = "`" + EscapeMarkdownCell(commitPart) + "`"
		}
		branchLine := EscapeMarkdownCell(view.Branch)
		if detail := joinPair(" · ", commitPart, EscapeMarkdownCell(view.LatestTimeUTC)); detail != "" {
			branchLine += " (" + detail + ")"
		}
		writeMeta("Branch", branchLine)
	}
	modelLine := EscapeMarkdownCell(view.Model)
	if modelLine == "" && len(view.ModelScores) > 0 {
		modelLine = fmt.Sprintf("all (%d models)", len(view.ModelScores))
	}
	writeMeta("Model", modelLine)
	writeMeta("Namespace", EscapeMarkdownCell(view.LinkNamespace))

	switch {
	case view.IsFilteredEmpty:
		writeMeta("Status", "No branch executions match the active model filter.")
	case view.HasScore:
		scoreLine := "**" + EscapeMarkdownCell(view.ScoreStr) + "**"
		if view.CIStr != "" {
			scoreLine += " (95% CI " + EscapeMarkdownCell(view.CIStr) + ")"
		}
		if view.TotalExecutions > 0 {
			scoreLine = fmt.Sprintf("%s · %d executions, %d samples", scoreLine, view.TotalExecutions, view.TotalSamples)
		}
		writeMeta("Score", scoreLine)
	case view.TotalExecutions > 0:
		writeMeta("Executions", fmt.Sprintf("%d (%d samples)", view.TotalExecutions, view.TotalSamples))
	default:
		writeMeta("Status", "No branch executions yet.")
	}
	writeMeta("Median duration", EscapeMarkdownCell(view.MedianDurationStr))
	if view.MedianCostStr != "" {
		costLine := EscapeMarkdownCell(view.MedianCostStr) + " median"
		if view.TotalCostStr != "" && view.CostExecutionsCount > 1 {
			costLine += " · " + EscapeMarkdownCell(view.TotalCostStr) + " total"
		}
		writeMeta("Cost", costLine)
	}
	writeMeta("Infrastructure error rate", EscapeMarkdownCell(view.InfrastructureErrorRateStr))
	writeMeta("Links", joinPair(" · ", markdownLink("HTML", htmlURL), markdownLink("JSON", view.JSONLink)))

	if len(view.ModelScores) > 0 {
		modelRows := make([][]string, 0, len(view.ModelScores))
		for _, score := range view.ModelScores {
			scoreCell, samplesCell, commitCell := "—", "—", "—"
			if score.HasScore || score.ScoreStr != "" {
				scoreCell = cmp.Or(joinPair(" ", EscapeMarkdownCell(score.ScoreStr), EscapeMarkdownCell(score.CIStr)), "—")
			}
			if score.Samples > 0 {
				samplesCell = strconv.Itoa(score.Samples)
			}
			if score.CommitShort != "" {
				commitCell = "`" + EscapeMarkdownCell(score.CommitShort) + "`"
			}
			modelRows = append(modelRows, []string{
				cmp.Or(overviewLink(EscapeMarkdownCell(score.Model), score.FilterLink), "—"),
				scoreCell, samplesCell, strconv.Itoa(score.Executions),
				cmp.Or(EscapeMarkdownCell(score.MedianCostStr), "—"), commitCell,
			})
		}
		writeBoundedMarkdownTable(&builder, "Models", []string{"model", "score (95% CI)", "n", "executions", "median cost", "commit"}, modelRows, "models")
	}

	if len(view.Executions) > 0 {
		headers, rows := buildEvalExecutionMarkdownRows(view.Executions, false, view.Model == "")
		writeBoundedMarkdownTable(&builder, "Recent Branch Executions", headers, rows, "executions")
	}
	if len(view.PullRequestExecutions) > 0 {
		headers, rows := buildEvalExecutionMarkdownRows(view.PullRequestExecutions, true, view.Model == "")
		writeBoundedMarkdownTable(&builder, "Recent Pull Request Runs", headers, rows, "pull request runs")
	}

	return truncateUTF8Markdown(builder.String(), maxSummaryMarkdownBytes)
}

func buildEvalExecutionMarkdownRows(rows []RepoEvalExecutionRow, includePullRequest, allowModelColumn bool) ([]string, [][]string) {
	includeModel := false
	if allowModelColumn {
		for _, row := range rows {
			if strings.TrimSpace(row.Model) != "" {
				includeModel = true
				break
			}
		}
	}
	headers := make([]string, 0, 8)
	if includePullRequest {
		headers = append(headers, "pr")
	}
	headers = append(headers, "commit")
	if includeModel {
		headers = append(headers, "model")
	}
	headers = append(headers, "status", "score", "duration", "cost", "error")

	tableRows := make([][]string, 0, len(rows))
	for _, row := range rows {
		cells := make([]string, 0, len(headers))
		if includePullRequest {
			pullRequestCell := "—"
			if row.PullRequestNumber > 0 {
				pullRequestCell = overviewLink(fmt.Sprintf("#%d", row.PullRequestNumber), row.PullRequestLink)
			}
			cells = append(cells, pullRequestCell)
		}
		commitCell := "—"
		if commitShort := cmp.Or(row.CommitShort, ShortCommit(row.CommitSHA)); commitShort != "" {
			commitCell = overviewLink("`"+EscapeMarkdownCell(commitShort)+"`", row.RunLink)
		} else if row.RunName != "" {
			commitCell = overviewLink(EscapeMarkdownCell(row.RunName), row.RunLink)
		}
		cells = append(cells, commitCell)
		if includeModel {
			cells = append(cells, cmp.Or(EscapeMarkdownCell(row.Model), "—"))
		}
		statusCell := cmp.Or(EscapeMarkdownCell(row.StatusLabel), "—")
		if row.StatusLabel == "Fail" || row.StatusLabel == "Error" {
			statusCell = "**" + statusCell + "**"
		}
		scoreCell := "—"
		if row.ScoreSummary != "" {
			scoreCell = overviewLink(EscapeMarkdownCell(row.ScoreSummary), row.ActionLink)
		} else if row.ActionLink != "" {
			scoreCell = markdownLink("logs", row.ActionLink)
		}
		errorCell := "—"
		if row.ErrorSummary != "" {
			escapedError := EscapeMarkdownCell(TruncateAtWord(row.ErrorSummary, maxMarkdownErrorRunes))
			if row.ErrorSamples > 0 && !strings.Contains(row.ErrorSummary, "samples errored") {
				errorCell = fmt.Sprintf("%d err: %s", row.ErrorSamples, escapedError)
			} else {
				errorCell = escapedError
			}
		} else if row.ErrorSamples > 0 {
			errorCell = fmt.Sprintf("%d samples errored", row.ErrorSamples)
		}
		cells = append(cells, statusCell, scoreCell, cmp.Or(EscapeMarkdownCell(row.DurationStr), "—"), cmp.Or(EscapeMarkdownCell(row.CostStr), "—"), errorCell)
		tableRows = append(tableRows, cells)
	}
	return headers, tableRows
}
