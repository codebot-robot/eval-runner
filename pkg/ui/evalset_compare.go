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
	"maps"
	"math"
	"net/url"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

// EvalSetCompareSide holds latest-commit pooled metrics for one eval inside an evalSet.
type EvalSetCompareSide struct {
	ID              string   `json:"id"`
	EvalLink        string   `json:"evalLink,omitempty"`
	IsErrored       bool     `json:"isErrored,omitempty"`
	Rate            *float64 `json:"rate,omitempty"`
	ScoreStr        string   `json:"score"`
	ScoreClass      string   `json:"-"`
	Samples         int      `json:"samples,omitempty"`
	DurationSeconds float64  `json:"durationSeconds,omitempty"`
	DurationStr     string   `json:"duration,omitempty"`
	CostUSD         *float64 `json:"costUSD,omitempty"`
	CostStr         string   `json:"cost,omitempty"`
}

// EvalSetCompareRow represents one matched eval compared side-by-side across two evalSets.
type EvalSetCompareRow struct {
	Name         string             `json:"name"`
	Left         EvalSetCompareSide `json:"left"`
	Right        EvalSetCompareSide `json:"right"`
	Delta        *float64           `json:"delta,omitempty"`
	RateDelta    MetricDelta        `json:"rateDelta"`
	LatencyDelta MetricDelta        `json:"latencyDelta"`
	CostDelta    MetricDelta        `json:"costDelta"`
}

// EvalSetCompareSummary aggregates parity and efficiency metrics across shared evals.
type EvalSetCompareSummary struct {
	SharedCount       int         `json:"sharedCount"`
	ScoredSharedCount int         `json:"scoredSharedCount"`
	LeftOnlyCount     int         `json:"leftOnlyCount"`
	RightOnlyCount    int         `json:"rightOnlyCount"`
	LeftMeanRateStr   string      `json:"leftMeanRateStr"`
	RightMeanRateStr  string      `json:"rightMeanRateStr"`
	MeanRateDelta     MetricDelta `json:"meanRateDelta"`
	ParityCount       int         `json:"parityCount"`
	RightHigherCount  int         `json:"rightHigherCount"`
	LeftHigherCount   int         `json:"leftHigherCount"`
	LatencyDelta      MetricDelta `json:"latencyDelta"`
	CostDelta         MetricDelta `json:"costDelta"`
}

// EvalSetCompareView is the view model for GET /{host}/{owner}/{repo}/evalsets/compare.
type EvalSetCompareView struct {
	ActiveTab         NavTab                `json:"-"`
	Repo              RepoRef               `json:"repo"`
	Namespace         string                `json:"namespace"`
	LinkNamespace     string                `json:"-"`
	Branch            string                `json:"branch"`
	ExplicitBranch    string                `json:"-"`
	Model             string                `json:"model,omitempty"`
	LeftEvalSet       string                `json:"leftEvalSet"`
	RightEvalSet      string                `json:"rightEvalSet"`
	AvailableEvalSets []string              `json:"availableEvalSets,omitempty"`
	Summary           EvalSetCompareSummary `json:"summary"`
	Shared            []EvalSetCompareRow   `json:"shared"`
	LeftOnly          []EvalSetCompareSide  `json:"leftOnly,omitempty"`
	RightOnly         []EvalSetCompareSide  `json:"rightOnly,omitempty"`
	OverviewLink      string                `json:"-"`
	SwapLink          string                `json:"-"`
	HTMLURL           string                `json:"-"`
	JSONLink          string                `json:"-"`
	MarkdownLink      string                `json:"-"`
	Version           string                `json:"-"`
}

func evalSetCompareURL(ref RepoRef, suffix, left, right, explicitBranch, model, linkNamespace string) string {
	query := url.Values{}
	for _, entry := range [][2]string{{"left", left}, {"right", right}, {"branch", explicitBranch}, {"model", normalizeOverviewModelParam(model)}} {
		if entry[1] != "" {
			query.Set(entry[0], entry[1])
		}
	}
	path := "/evalsets/compare" + suffix
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return repoLink(ref, path, linkNamespace)
}

func evalSetCompareOverviewLink(ref RepoRef, params repoOverviewQueryParams, evalSetGroups map[string]*evalGroupAccumulator) string {
	if len(evalSetGroups) < 2 {
		return ""
	}
	names := slices.Collect(maps.Keys(evalSetGroups))
	slices.SortFunc(names, func(a, b string) int {
		return cmp.Or(cmp.Compare(evalSetGroups[b].count, evalSetGroups[a].count), cmp.Compare(a, b))
	})
	left, right := names[0], names[1]
	if params.EvalSet != "" && evalSetGroups[params.EvalSet] != nil {
		left, right = params.EvalSet, names[0]
		if right == left {
			right = names[1]
		}
	}
	return evalSetCompareURL(ref, "", left, right, params.ExplicitBranch, params.Model, params.LinkNamespace)
}

func collectEvalSetSides(observations *RepoObservations, preserveBranch bool) map[string]map[string]EvalSetCompareSide {
	commitRank := make(map[string]int, len(observations.Commits))
	for index, commit := range observations.Commits {
		commitRank[commit.SHA] = index
	}
	type latestEval struct {
		bestRank int
		scored   []EvalObservation
		errored  []EvalErrorObservation
	}
	latest := make(map[string]map[string]*latestEval)
	entryFor := func(evalSet, evalID, commitSHA string) *latestEval {
		rank, ok := commitRank[commitSHA]
		if !ok || evalSet == "" || evalID == "" {
			return nil
		}
		if latest[evalSet] == nil {
			latest[evalSet] = make(map[string]*latestEval)
		}
		entry := latest[evalSet][evalID]
		if entry == nil || rank > entry.bestRank {
			entry = &latestEval{bestRank: rank}
			latest[evalSet][evalID] = entry
		}
		if rank < entry.bestRank {
			return nil
		}
		return entry
	}
	for _, observation := range observations.Observations {
		if entry := entryFor(observation.EvalSet, observation.EvalID, observation.CommitSHA); entry != nil {
			entry.scored = append(entry.scored, observation)
		}
	}
	for _, errorList := range observations.ErrorsByEval {
		for _, errorObservation := range errorList {
			if entry := entryFor(errorObservation.EvalSet, errorObservation.EvalID, errorObservation.CommitSHA); entry != nil {
				entry.errored = append(entry.errored, errorObservation)
			}
		}
	}

	result := make(map[string]map[string]EvalSetCompareSide, len(latest))
	for evalSet, evalMap := range latest {
		sides := make(map[string]EvalSetCompareSide, len(evalMap))
		for evalID, entry := range evalMap {
			side := EvalSetCompareSide{
				ID: evalID, ScoreStr: "—", ScoreClass: "neutral", DurationStr: "—", CostStr: "—",
				EvalLink: evalDetailLinkForModel(observations.Ref, evalID, observations.Branch, preserveBranch, observations.Model, observations.LinkNS),
			}
			var durations, costs []float64
			addResource := func(hasDuration bool, durationSeconds float64, costUSD *float64) {
				if hasDuration && durationSeconds > 0 {
					durations = append(durations, durationSeconds)
				}
				if validCost, ok := validCostUSD(costUSD); ok {
					costs = append(costs, validCost)
				}
			}
			if len(entry.scored) > 0 {
				if estimate := pooledObservationEstimate(entry.scored, 0.95); estimate.N > 0 {
					point := estimate.Point
					side.Rate, side.Samples, side.ScoreStr, side.ScoreClass = &point, estimate.N, formatScorePercent(point), scoreHealthClass(point)
				}
				for _, observation := range entry.scored {
					addResource(observation.HasDuration, observation.DurationSeconds, observation.CostUSD)
				}
			} else if len(entry.errored) > 0 {
				side.IsErrored, side.ScoreStr, side.ScoreClass = true, "Errored", "bad"
				for _, errorObservation := range entry.errored {
					addResource(errorObservation.HasDuration, errorObservation.DurationSeconds, errorObservation.CostUSD)
				}
			}
			if len(durations) > 0 {
				side.DurationSeconds = stats.Median(durations)
				side.DurationStr = formatDurationSeconds(side.DurationSeconds)
			}
			if len(costs) > 0 {
				medianCost := stats.Median(costs)
				side.CostUSD, side.CostStr = &medianCost, FormatCostUSD(medianCost)
			}
			sides[evalID] = side
		}
		result[evalSet] = sides
	}
	return result
}

type matchedEvalPair struct{ name, leftID, rightID string }

func matchEvalSetIDs(leftEvalSet string, leftIDs []string, rightEvalSet string, rightIDs []string) ([]matchedEvalPair, []string, []string) {
	leftRemaining, rightRemaining := make(map[string]bool, len(leftIDs)), make(map[string]bool, len(rightIDs))
	for _, id := range leftIDs {
		leftRemaining[id] = true
	}
	for _, id := range rightIDs {
		rightRemaining[id] = true
	}
	var matched []matchedEvalPair
	indexUnique := func(ids map[string]bool, keyFunc func(string) string) map[string]string {
		byKey, ambiguous := make(map[string]string, len(ids)), make(map[string]bool)
		for id := range ids {
			if key := keyFunc(id); key != "" {
				if _, exists := byKey[key]; exists {
					ambiguous[key] = true
				} else {
					byKey[key] = id
				}
			}
		}
		for key := range ambiguous {
			delete(byKey, key)
		}
		return byKey
	}
	matchByKey := func(leftKey, rightKey func(string) string) {
		rightByKey := indexUnique(rightRemaining, rightKey)
		for key, leftID := range indexUnique(leftRemaining, leftKey) {
			if rightID, ok := rightByKey[key]; ok {
				matched = append(matched, matchedEvalPair{name: key, leftID: leftID, rightID: rightID})
				delete(leftRemaining, leftID)
				delete(rightRemaining, rightID)
			}
		}
	}
	matchByKey(func(id string) string { return id }, func(id string) string { return id })
	stripSegment := func(evalSet string) func(string) string {
		return func(id string) string {
			if evalSet != "" {
				if rest, ok := strings.CutPrefix(id, evalSet+"/"); ok && rest != "" {
					return rest
				}
			}
			_, rest, _ := strings.Cut(id, "/")
			return rest
		}
	}
	matchByKey(stripSegment(leftEvalSet), stripSegment(rightEvalSet))
	leftCommon, rightCommon := commonEvalDirPrefix(slices.Sorted(maps.Keys(leftRemaining))), commonEvalDirPrefix(slices.Sorted(maps.Keys(rightRemaining)))
	if leftCommon != "" || rightCommon != "" {
		stripPrefix := func(prefix string) func(string) string {
			return func(id string) string { rest, _ := strings.CutPrefix(id, prefix); return rest }
		}
		matchByKey(stripPrefix(leftCommon), stripPrefix(rightCommon))
	}
	slices.SortFunc(matched, func(a, b matchedEvalPair) int { return cmp.Compare(a.name, b.name) })
	return matched, slices.Sorted(maps.Keys(leftRemaining)), slices.Sorted(maps.Keys(rightRemaining))
}

func commonEvalDirPrefix(ids []string) string {
	if len(ids) < 2 {
		return ""
	}
	prefix := ids[0]
	for _, id := range ids[1:] {
		index, limit := 0, min(len(prefix), len(id))
		for index < limit && prefix[index] == id[index] {
			index++
		}
		if prefix = prefix[:index]; prefix == "" {
			return ""
		}
	}
	if slash := strings.LastIndexByte(prefix, '/'); slash > 0 {
		return prefix[:slash+1]
	}
	return ""
}

func formatEvalSetRateDelta(leftRate, rightRate float64, basis string) (MetricDelta, int) {
	text, sign := pooling.SignedFixed((rightRate-leftRate)*100.0, 1)
	return MetricDelta{Text: text + " pp", Title: fmt.Sprintf("%s → %s%s", formatScorePercent(leftRate), formatScorePercent(rightRate), basis), Class: directionClass(sign, true)}, sign
}

func computeEvalSetMetricDeltas(leftSeconds, rightSeconds float64, leftCost, rightCost *float64, basis string) (MetricDelta, MetricDelta) {
	latency := missingDelta("Latency is missing from one or both evalSets")
	if leftSeconds > 0 && rightSeconds > 0 {
		text, sign := pooling.SignedFixed((rightSeconds-leftSeconds)/leftSeconds*100.0, 1)
		latency = MetricDelta{Text: text + "%", Title: fmt.Sprintf("%s → %s%s", formatDurationSeconds(leftSeconds), formatDurationSeconds(rightSeconds), basis), Class: directionClass(sign, false)}
	}
	cost := missingDelta("Cost is missing from one or both evalSets")
	if leftCost != nil && rightCost != nil {
		diff := *rightCost - *leftCost
		text, sign := signedUSD(diff)
		if *leftCost > 0 {
			percent, _ := pooling.SignedFixed(diff/(*leftCost)*100.0, 1)
			text += " (" + percent + "%)"
		}
		cost = MetricDelta{Text: text, Title: fmt.Sprintf("%s → %s%s", FormatCostUSD(*leftCost), FormatCostUSD(*rightCost), basis), Class: directionClass(sign, false)}
	}
	return latency, cost
}

func buildEvalSetCompareView(observations *RepoObservations, namespace, explicitBranch, leftParam, rightParam string) EvalSetCompareView {
	byEvalSet := collectEvalSetSides(observations, explicitBranch != "" || observations.Branch != defaultRepoBranch)
	available := slices.Collect(maps.Keys(byEvalSet))
	slices.SortFunc(available, func(a, b string) int {
		return cmp.Or(cmp.Compare(len(byEvalSet[b]), len(byEvalSet[a])), cmp.Compare(a, b))
	})
	leftEvalSet, rightEvalSet := strings.TrimSpace(leftParam), strings.TrimSpace(rightParam)
	for _, candidate := range available {
		if leftEvalSet == "" && candidate != rightEvalSet {
			leftEvalSet = candidate
		} else if rightEvalSet == "" && candidate != leftEvalSet {
			rightEvalSet = candidate
		}
	}
	leftMap, rightMap := byEvalSet[leftEvalSet], byEvalSet[rightEvalSet]
	pairs, leftOnlyIDs, rightOnlyIDs := matchEvalSetIDs(leftEvalSet, slices.Collect(maps.Keys(leftMap)), rightEvalSet, slices.Collect(maps.Keys(rightMap)))

	var leftRateSum, rightRateSum, leftDurationSum, rightDurationSum, leftCostSum, rightCostSum float64
	var scoredCount, durationCount, costCount int
	summary := EvalSetCompareSummary{
		SharedCount: len(pairs), LeftOnlyCount: len(leftOnlyIDs), RightOnlyCount: len(rightOnlyIDs),
		LeftMeanRateStr: "—", RightMeanRateStr: "—", MeanRateDelta: missingDelta("No shared scored evals"),
	}
	shared := make([]EvalSetCompareRow, 0, len(pairs))
	for _, pair := range pairs {
		leftSide, rightSide := leftMap[pair.leftID], rightMap[pair.rightID]
		latencyDelta, costDelta := computeEvalSetMetricDeltas(leftSide.DurationSeconds, rightSide.DurationSeconds, leftSide.CostUSD, rightSide.CostUSD, "")
		row := EvalSetCompareRow{Name: pair.name, Left: leftSide, Right: rightSide, RateDelta: missingDelta("Score is missing"), LatencyDelta: latencyDelta, CostDelta: costDelta}
		if leftSide.Rate != nil && rightSide.Rate != nil {
			diff := *rightSide.Rate - *leftSide.Rate
			var sign int
			row.Delta = &diff
			row.RateDelta, sign = formatEvalSetRateDelta(*leftSide.Rate, *rightSide.Rate, "")
			scoredCount++
			leftRateSum, rightRateSum = leftRateSum+*leftSide.Rate, rightRateSum+*rightSide.Rate
			if sign == 0 {
				summary.ParityCount++
			} else if sign > 0 {
				summary.RightHigherCount++
			} else {
				summary.LeftHigherCount++
			}
		}
		if leftSide.DurationSeconds > 0 && rightSide.DurationSeconds > 0 {
			durationCount++
			leftDurationSum, rightDurationSum = leftDurationSum+leftSide.DurationSeconds, rightDurationSum+rightSide.DurationSeconds
		}
		if leftSide.CostUSD != nil && rightSide.CostUSD != nil {
			costCount++
			leftCostSum, rightCostSum = leftCostSum+*leftSide.CostUSD, rightCostSum+*rightSide.CostUSD
		}
		shared = append(shared, row)
	}
	slices.SortFunc(shared, func(a, b EvalSetCompareRow) int {
		aAbs, bAbs := -1.0, -1.0
		if a.Delta != nil {
			aAbs = math.Abs(*a.Delta)
		}
		if b.Delta != nil {
			bAbs = math.Abs(*b.Delta)
		}
		return cmp.Or(cmp.Compare(bAbs, aAbs), cmp.Compare(a.Name, b.Name))
	})
	if scoredCount > 0 {
		leftMean, rightMean := leftRateSum/float64(scoredCount), rightRateSum/float64(scoredCount)
		summary.ScoredSharedCount, summary.LeftMeanRateStr, summary.RightMeanRateStr = scoredCount, formatScorePercent(leftMean), formatScorePercent(rightMean)
		summary.MeanRateDelta, _ = formatEvalSetRateDelta(leftMean, rightMean, " over "+pluralEvals(scoredCount))
	}
	var leftMeanDuration, rightMeanDuration float64
	if durationCount > 0 {
		leftMeanDuration, rightMeanDuration = leftDurationSum/float64(durationCount), rightDurationSum/float64(durationCount)
	}
	var leftTotalCost, rightTotalCost *float64
	if costCount > 0 {
		leftTotalCost, rightTotalCost = &leftCostSum, &rightCostSum
	}
	summary.LatencyDelta, _ = computeEvalSetMetricDeltas(leftMeanDuration, rightMeanDuration, nil, nil, " over "+pluralEvals(durationCount))
	_, summary.CostDelta = computeEvalSetMetricDeltas(0, 0, leftTotalCost, rightTotalCost, " over "+pluralEvals(costCount))

	leftOnly, rightOnly := make([]EvalSetCompareSide, 0, len(leftOnlyIDs)), make([]EvalSetCompareSide, 0, len(rightOnlyIDs))
	for _, id := range leftOnlyIDs {
		leftOnly = append(leftOnly, leftMap[id])
	}
	for _, id := range rightOnlyIDs {
		rightOnly = append(rightOnly, rightMap[id])
	}
	overviewParams := repoOverviewQueryParams{LinkNamespace: observations.LinkNS, ExplicitBranch: explicitBranch, Model: observations.Model}
	return EvalSetCompareView{
		ActiveTab: NavTabOverview, Repo: observations.Ref, Namespace: namespace, LinkNamespace: observations.LinkNS,
		Branch: observations.Branch, ExplicitBranch: explicitBranch, Model: observations.Model,
		LeftEvalSet: leftEvalSet, RightEvalSet: rightEvalSet, AvailableEvalSets: available,
		Summary: summary, Shared: shared, LeftOnly: leftOnly, RightOnly: rightOnly,
		OverviewLink: overviewParams.url(repoLink(observations.Ref, "", "")),
		SwapLink:     evalSetCompareURL(observations.Ref, "", rightEvalSet, leftEvalSet, explicitBranch, observations.Model, observations.LinkNS),
		HTMLURL:      evalSetCompareURL(observations.Ref, "", leftEvalSet, rightEvalSet, explicitBranch, observations.Model, observations.LinkNS),
		JSONLink:     evalSetCompareURL(observations.Ref, ".json", leftEvalSet, rightEvalSet, explicitBranch, observations.Model, observations.LinkNS),
		MarkdownLink: evalSetCompareURL(observations.Ref, ".md", leftEvalSet, rightEvalSet, explicitBranch, observations.Model, observations.LinkNS),
	}
}

// RenderEvalSetCompareMarkdown renders a concise, bounded Markdown summary for side-by-side evalSet comparison.
func RenderEvalSetCompareMarkdown(view EvalSetCompareView) string {
	leftLabel, rightLabel := EscapeMarkdownCell(cmp.Or(view.LeftEvalSet, "—")), EscapeMarkdownCell(cmp.Or(view.RightEvalSet, "—"))
	lines := []string{
		fmt.Sprintf("# EvalSet Comparison: %s vs %s", leftLabel, rightLabel), "",
		fmt.Sprintf("- **Repository:** %s", EscapeMarkdownCell(view.Repo.String())),
		fmt.Sprintf("- **Branch:** %s", EscapeMarkdownCell(view.Branch)),
	}
	if view.Model != "" {
		lines = append(lines, fmt.Sprintf("- **Model:** %s", EscapeMarkdownCell(view.Model)))
	}
	if links := joinPair(" · ", markdownLink("HTML", view.HTMLURL), markdownLink("JSON", view.JSONLink)); links != "" {
		lines = append(lines, "- **Links:** "+links)
	}
	lines = append(lines, "", "## Summary", "",
		fmt.Sprintf("- **Shared evals:** %d (left-only: %d, right-only: %d)", view.Summary.SharedCount, view.Summary.LeftOnlyCount, view.Summary.RightOnlyCount))
	if view.Summary.ScoredSharedCount > 0 {
		lines = append(lines,
			fmt.Sprintf("- **Mean pass rate:** %s → %s (%s)", view.Summary.LeftMeanRateStr, view.Summary.RightMeanRateStr, view.Summary.MeanRateDelta.Text),
			fmt.Sprintf("- **Parity / deltas:** %d parity, %d right higher, %d left higher", view.Summary.ParityCount, view.Summary.RightHigherCount, view.Summary.LeftHigherCount))
	}
	lines = append(lines, fmt.Sprintf("- **Latency delta:** %s", view.Summary.LatencyDelta.Text), fmt.Sprintf("- **Cost delta:** %s", view.Summary.CostDelta.Text))
	formatSide := func(side EvalSetCompareSide) string {
		text := side.ScoreStr
		if side.Samples > 0 {
			text = fmt.Sprintf("%s (n=%d)", side.ScoreStr, side.Samples)
		}
		return cmp.Or(markdownLink(text, side.EvalLink), text)
	}
	formatPair := func(left, right, delta string) string {
		if delta != "" && delta != "—" {
			return fmt.Sprintf("%s → %s (%s)", left, right, delta)
		}
		return fmt.Sprintf("%s → %s", left, right)
	}
	if len(view.Shared) > 0 {
		lines = append(lines, "", "## Shared Evals", "", fmt.Sprintf("| Eval | %s | %s | Delta | Latency | Cost |", leftLabel, rightLabel), "|---|---|---|---|---|---|")
		for _, row := range view.Shared {
			lines = append(lines, fmt.Sprintf("| %s | %s | %s | %s | %s | %s |",
				EscapeMarkdownCell(row.Name), formatSide(row.Left), formatSide(row.Right), row.RateDelta.Text,
				formatPair(row.Left.DurationStr, row.Right.DurationStr, row.LatencyDelta.Text),
				formatPair(row.Left.CostStr, row.Right.CostStr, row.CostDelta.Text)))
		}
	}
	for _, section := range []struct {
		label string
		sides []EvalSetCompareSide
	}{{leftLabel, view.LeftOnly}, {rightLabel, view.RightOnly}} {
		if len(section.sides) == 0 {
			continue
		}
		lines = append(lines, "", fmt.Sprintf("## Only in %s (%d)", section.label, len(section.sides)), "")
		for _, side := range section.sides {
			escaped := EscapeMarkdownCell(side.ID)
			lines = append(lines, fmt.Sprintf("- %s: %s", cmp.Or(markdownLink(escaped, side.EvalLink), escaped), side.ScoreStr))
		}
	}
	return truncateUTF8Markdown(strings.Join(lines, "\n")+"\n", maxSummaryMarkdownBytes)
}
