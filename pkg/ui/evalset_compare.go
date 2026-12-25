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

func sideBySideCompareURL(ref RepoRef, basePath, suffix, left, right, explicitBranch, scopeKey, scopeValue, linkNamespace string) string {
	query := url.Values{}
	for _, entry := range [][2]string{{"left", left}, {"right", right}, {"branch", explicitBranch}, {scopeKey, scopeValue}} {
		if entry[1] != "" {
			query.Set(entry[0], entry[1])
		}
	}
	path := basePath + suffix
	if encoded := query.Encode(); encoded != "" {
		path += "?" + encoded
	}
	return repoLink(ref, path, linkNamespace)
}

func selectComparePair(available []string, leftParam, rightParam string) (string, string) {
	left, right := strings.TrimSpace(leftParam), strings.TrimSpace(rightParam)
	for _, candidate := range available {
		if left == "" && candidate != right {
			left = candidate
		} else if right == "" && candidate != left {
			right = candidate
		}
	}
	return left, right
}

func evalSetCompareURL(ref RepoRef, suffix, left, right, explicitBranch, model, linkNamespace string) string {
	return sideBySideCompareURL(ref, "/evalsets/compare", suffix, left, right, explicitBranch, "model", normalizeOverviewModelParam(model), linkNamespace)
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

func collectCompareSidesByGroup(observations *RepoObservations, preserveBranch bool, groupKey func(evalSet string) string) map[string]map[string]EvalSetCompareSide {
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
		group := groupKey(evalSet)
		if !ok || group == "" || evalID == "" {
			return nil
		}
		if latest[group] == nil {
			latest[group] = make(map[string]*latestEval)
		}
		entry := latest[group][evalID]
		if entry == nil || rank > entry.bestRank {
			entry = &latestEval{bestRank: rank}
			latest[group][evalID] = entry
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
	for group, evalMap := range latest {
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
		result[group] = sides
	}
	return result
}

func collectEvalSetSides(observations *RepoObservations, preserveBranch bool) map[string]map[string]EvalSetCompareSide {
	return collectCompareSidesByGroup(observations, preserveBranch, func(evalSet string) string { return evalSet })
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

func computeSideBySideMetricDeltas(leftSeconds, rightSeconds float64, leftCost, rightCost *float64, basis, entityPlural string) (MetricDelta, MetricDelta) {
	latency := missingDelta("Latency is missing from one or both " + entityPlural)
	if leftSeconds > 0 && rightSeconds > 0 {
		text, sign := pooling.SignedFixed((rightSeconds-leftSeconds)/leftSeconds*100.0, 1)
		latency = MetricDelta{Text: text + "%", Title: fmt.Sprintf("%s → %s%s", formatDurationSeconds(leftSeconds), formatDurationSeconds(rightSeconds), basis), Class: directionClass(sign, false)}
	}
	cost := missingDelta("Cost is missing from one or both " + entityPlural)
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

func buildSideBySideComparison(
	leftMap, rightMap map[string]EvalSetCompareSide,
	pairs []matchedEvalPair,
	leftOnlyIDs, rightOnlyIDs []string,
	entityPlural string,
) (EvalSetCompareSummary, []EvalSetCompareRow, []EvalSetCompareSide, []EvalSetCompareSide) {
	var leftRateSum, rightRateSum, leftCostSum, rightCostSum float64
	var leftDurations, rightDurations []float64
	var scoredCount, costCount int
	summary := EvalSetCompareSummary{
		SharedCount: len(pairs), LeftOnlyCount: len(leftOnlyIDs), RightOnlyCount: len(rightOnlyIDs),
		LeftMeanRateStr: "—", RightMeanRateStr: "—", MeanRateDelta: missingDelta("No shared scored evals"),
	}
	shared := make([]EvalSetCompareRow, 0, len(pairs))
	for _, pair := range pairs {
		leftSide, rightSide := leftMap[pair.leftID], rightMap[pair.rightID]
		latencyDelta, costDelta := computeSideBySideMetricDeltas(leftSide.DurationSeconds, rightSide.DurationSeconds, leftSide.CostUSD, rightSide.CostUSD, "", entityPlural)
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
			leftDurations = append(leftDurations, leftSide.DurationSeconds)
			rightDurations = append(rightDurations, rightSide.DurationSeconds)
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
	var leftMedianDuration, rightMedianDuration float64
	if len(leftDurations) > 0 {
		leftMedianDuration, rightMedianDuration = stats.Median(leftDurations), stats.Median(rightDurations)
	}
	var leftTotalCost, rightTotalCost *float64
	if costCount > 0 {
		leftTotalCost, rightTotalCost = &leftCostSum, &rightCostSum
	}
	summary.LatencyDelta, _ = computeSideBySideMetricDeltas(leftMedianDuration, rightMedianDuration, nil, nil, " over "+pluralEvals(len(leftDurations)), entityPlural)
	_, summary.CostDelta = computeSideBySideMetricDeltas(0, 0, leftTotalCost, rightTotalCost, " over "+pluralEvals(costCount), entityPlural)

	leftOnly, rightOnly := make([]EvalSetCompareSide, 0, len(leftOnlyIDs)), make([]EvalSetCompareSide, 0, len(rightOnlyIDs))
	for _, id := range leftOnlyIDs {
		leftOnly = append(leftOnly, leftMap[id])
	}
	for _, id := range rightOnlyIDs {
		rightOnly = append(rightOnly, rightMap[id])
	}
	return summary, shared, leftOnly, rightOnly
}

func buildEvalSetCompareView(observations *RepoObservations, namespace, explicitBranch, leftParam, rightParam string) EvalSetCompareView {
	byEvalSet := collectEvalSetSides(observations, explicitBranch != "" || observations.Branch != defaultRepoBranch)
	available := slices.Collect(maps.Keys(byEvalSet))
	slices.SortFunc(available, func(a, b string) int {
		return cmp.Or(cmp.Compare(len(byEvalSet[b]), len(byEvalSet[a])), cmp.Compare(a, b))
	})
	leftEvalSet, rightEvalSet := selectComparePair(available, leftParam, rightParam)
	leftMap, rightMap := byEvalSet[leftEvalSet], byEvalSet[rightEvalSet]
	pairs, leftOnlyIDs, rightOnlyIDs := matchEvalSetIDs(leftEvalSet, slices.Collect(maps.Keys(leftMap)), rightEvalSet, slices.Collect(maps.Keys(rightMap)))
	summary, shared, leftOnly, rightOnly := buildSideBySideComparison(leftMap, rightMap, pairs, leftOnlyIDs, rightOnlyIDs, "evalSets")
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

type sideBySideCompareData struct {
	ActiveTab      NavTab
	Repo           RepoRef
	LinkNamespace  string
	Branch         string
	ExplicitBranch string
	PageTitle      string
	Heading        string
	EntityPlural   string
	FormPath       string
	ScopeParam     string
	ScopeLabel     string
	ScopeValue     string
	Left           string
	Right          string
	Available      []string
	Summary        EvalSetCompareSummary
	Shared         []EvalSetCompareRow
	LeftOnly       []EvalSetCompareSide
	RightOnly      []EvalSetCompareSide
	OverviewLink   string
	SwapLink       string
	HTMLURL        string
	JSONLink       string
	MarkdownLink   string
	Version        string
}

func (view EvalSetCompareView) compareData() sideBySideCompareData {
	return sideBySideCompareData{
		ActiveTab: view.ActiveTab, Repo: view.Repo, LinkNamespace: view.LinkNamespace,
		Branch: view.Branch, ExplicitBranch: view.ExplicitBranch,
		PageTitle: "Compare EvalSets", Heading: "EvalSet Comparison", EntityPlural: "evalSets",
		FormPath: "/evalsets/compare", ScopeParam: "model", ScopeLabel: "Model", ScopeValue: view.Model,
		Left: view.LeftEvalSet, Right: view.RightEvalSet, Available: view.AvailableEvalSets,
		Summary: view.Summary, Shared: view.Shared, LeftOnly: view.LeftOnly, RightOnly: view.RightOnly,
		OverviewLink: view.OverviewLink, SwapLink: view.SwapLink, HTMLURL: view.HTMLURL,
		JSONLink: view.JSONLink, MarkdownLink: view.MarkdownLink, Version: view.Version,
	}
}

func renderSideBySideCompareMarkdown(data sideBySideCompareData) string {
	leftLabel, rightLabel := EscapeMarkdownCell(cmp.Or(data.Left, "—")), EscapeMarkdownCell(cmp.Or(data.Right, "—"))
	lines := []string{
		fmt.Sprintf("# %s: %s vs %s", data.Heading, leftLabel, rightLabel), "",
		fmt.Sprintf("- **Repository:** %s", EscapeMarkdownCell(data.Repo.String())),
		fmt.Sprintf("- **Branch:** %s", EscapeMarkdownCell(data.Branch)),
	}
	if data.ScopeValue != "" {
		lines = append(lines, fmt.Sprintf("- **%s:** %s", data.ScopeLabel, EscapeMarkdownCell(data.ScopeValue)))
	}
	if links := joinPair(" · ", markdownLink("HTML", data.HTMLURL), markdownLink("JSON", data.JSONLink)); links != "" {
		lines = append(lines, "- **Links:** "+links)
	}
	lines = append(lines, "", "## Summary", "",
		fmt.Sprintf("- **Shared evals:** %d (left-only: %d, right-only: %d)", data.Summary.SharedCount, data.Summary.LeftOnlyCount, data.Summary.RightOnlyCount))
	if data.Summary.ScoredSharedCount > 0 {
		lines = append(lines,
			fmt.Sprintf("- **Mean pass rate:** %s → %s (%s)", data.Summary.LeftMeanRateStr, data.Summary.RightMeanRateStr, data.Summary.MeanRateDelta.Text),
			fmt.Sprintf("- **Parity / deltas:** %d parity, %d right higher, %d left higher", data.Summary.ParityCount, data.Summary.RightHigherCount, data.Summary.LeftHigherCount))
	}
	lines = append(lines, fmt.Sprintf("- **Latency delta:** %s", data.Summary.LatencyDelta.Text), fmt.Sprintf("- **Cost delta:** %s", data.Summary.CostDelta.Text))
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
	if len(data.Shared) > 0 {
		lines = append(lines, "", "## Shared Evals", "", fmt.Sprintf("| Eval | %s | %s | Delta | Latency | Cost |", leftLabel, rightLabel), "|---|---|---|---|---|---|")
		for _, row := range data.Shared {
			lines = append(lines, fmt.Sprintf("| %s | %s | %s | %s | %s | %s |",
				EscapeMarkdownCell(row.Name), formatSide(row.Left), formatSide(row.Right), row.RateDelta.Text,
				formatPair(row.Left.DurationStr, row.Right.DurationStr, row.LatencyDelta.Text),
				formatPair(row.Left.CostStr, row.Right.CostStr, row.CostDelta.Text)))
		}
	}
	for _, section := range []struct {
		label string
		sides []EvalSetCompareSide
	}{{leftLabel, data.LeftOnly}, {rightLabel, data.RightOnly}} {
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

// RenderEvalSetCompareMarkdown renders a concise, bounded Markdown summary for side-by-side evalSet comparison.
func RenderEvalSetCompareMarkdown(view EvalSetCompareView) string {
	return renderSideBySideCompareMarkdown(view.compareData())
}
