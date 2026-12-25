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
	"net/http"
	"net/url"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

// EvalSetFilterChip represents a clickable evalSet filter pill on Run and Comparison pages.
type EvalSetFilterChip struct {
	Name, Label, Link string
	Count             int
	Active            bool
}

type evalSetDistribution struct {
	counts map[string]int
	total  int
}

func parseEvalSetFilter(req *http.Request) string {
	return strings.TrimSpace(req.URL.Query().Get("evalSet"))
}

func withQueryParam(rawURL, key, value string) string {
	if rawURL == "" || value == "" {
		return rawURL
	}
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return rawURL
	}
	query := parsed.Query()
	query.Set(key, value)
	parsed.RawQuery = query.Encode()
	return parsed.String()
}

func manifestEvalSetNames(manifests []*v1alpha1.Manifest) map[string]string {
	evalSets := make(map[string]string)
	for _, manifest := range manifests {
		if manifest == nil {
			continue
		}
		for _, eval := range manifest.Evals {
			if eval.ID != "" && eval.EvalSet != "" {
				evalSets[eval.ID] = eval.EvalSet
			}
		}
	}
	return evalSets
}

// buildEvalSetFilterChips returns filter pills only when multiple evalSets exist or a filter is
// active, keeping single-evalSet unfiltered views unchanged.
func buildEvalSetFilterChips(baseLink string, metric MetricFilter, distribution evalSetDistribution, selectedEvalSet string) []EvalSetFilterChip {
	if len(distribution.counts) <= 1 && selectedEvalSet == "" {
		return nil
	}
	metricParam := ""
	if metric != "" && metric != MetricFilterAll {
		metricParam = string(metric)
	}
	linkFor := func(evalSet string) string {
		return withQueryParam(withQueryParam(baseLink, "metric", metricParam), "evalSet", evalSet)
	}
	chips := []EvalSetFilterChip{{Label: "All", Count: distribution.total, Link: linkFor(""), Active: selectedEvalSet == ""}}
	names := make([]string, 0, len(distribution.counts)+1)
	for name := range distribution.counts {
		names = append(names, name)
	}
	if _, exists := distribution.counts[selectedEvalSet]; selectedEvalSet != "" && !exists {
		names = append(names, selectedEvalSet)
	}
	slices.SortFunc(names, func(left, right string) int {
		return cmp.Or(cmp.Compare(distribution.counts[right], distribution.counts[left]), cmp.Compare(left, right))
	})
	for _, name := range names {
		chips = append(chips, EvalSetFilterChip{Name: name, Label: name, Count: distribution.counts[name], Link: linkFor(name), Active: selectedEvalSet == name})
	}
	return chips
}

func applyRunEvalSetFilter(view *RunDetailView, selectedEvalSet string) evalSetDistribution {
	distribution := evalSetDistribution{counts: make(map[string]int), total: len(view.Evals)}
	for _, row := range view.Evals {
		if row.EvalSet != "" {
			distribution.counts[row.EvalSet]++
		}
	}
	if selectedEvalSet != "" {
		view.SelectedEvalSet = selectedEvalSet
		view.MarkdownLink = withQueryParam(view.MarkdownLink, "evalSet", selectedEvalSet)
		view.JSONLink = withQueryParam(view.JSONLink, "evalSet", selectedEvalSet)
		view.Evals = slices.DeleteFunc(view.Evals, func(row RunEvalRow) bool { return row.EvalSet != selectedEvalSet })
	}
	return distribution
}

// applyComparisonEvalSetFilter filters comparison rows, unrun new evals, deltas, and derived
// summary fields to selectedEvalSet while returning the pre-filter distribution for pill counts.
func applyComparisonEvalSetFilter(view *ComparisonDetailView, comparison *v1alpha1.Comparison, baselineRun, candidateRun *v1alpha1.Run, manifestEvalSets map[string]string, selectedEvalSet string) evalSetDistribution {
	distribution := evalSetDistribution{counts: make(map[string]int), total: len(view.Evals) + len(view.UnrunNewEvals)}
	for _, row := range view.Evals {
		if row.EvalSet != "" {
			distribution.counts[row.EvalSet]++
		}
	}
	for _, evalID := range view.UnrunNewEvals {
		if evalSet := manifestEvalSets[evalID]; evalSet != "" {
			distribution.counts[evalSet]++
		}
	}
	if selectedEvalSet == "" {
		return distribution
	}
	view.SelectedEvalSet = selectedEvalSet
	view.MarkdownLink = withQueryParam(view.MarkdownLink, "evalSet", selectedEvalSet)
	view.JSONLink = withQueryParam(view.JSONLink, "evalSet", selectedEvalSet)
	view.SuiteEstimate = nil
	view.Evals = slices.DeleteFunc(view.Evals, func(row ComparisonEvalRow) bool { return row.EvalSet != selectedEvalSet })
	allowedIDs := make(map[string]bool, len(view.Evals))
	view.EvaluatedEvals, view.NewEvalsCount = 0, 0
	for _, row := range view.Evals {
		allowedIDs[row.ID] = true
		if !row.CandidateOnly && row.Label != string(v1alpha1.ComparisonEvalLabelSkipped) {
			view.EvaluatedEvals++
		}
	}
	view.UnrunNewEvals = slices.DeleteFunc(view.UnrunNewEvals, func(id string) bool { return manifestEvalSets[id] != selectedEvalSet })
	view.RegressedEvals = slices.DeleteFunc(view.RegressedEvals, func(row RegressedEvalRow) bool { return !allowedIDs[row.ID] })
	view.Actions = slices.DeleteFunc(view.Actions, func(action ComparisonActionRow) bool { return !allowedIDs[action.EvalID] })
	if view.CandidateSummary != nil {
		view.CandidateSummary = applyZeroOverlapCandidateSummary(comparison, view.Evals)
	}
	for _, row := range view.Evals {
		if row.CandidateOnly && view.CandidateSummary == nil {
			view.NewEvalsCount++
		}
	}
	view.DiscoveredNewEvalsCount = 0
	if len(view.UnrunNewEvals) > 0 {
		view.DiscoveredNewEvalsCount = view.NewEvalsCount + len(view.UnrunNewEvals)
	}
	view.Deltas = filteredComparisonDeltas(comparison, baselineRun, candidateRun, allowedIDs)
	view.EvidenceSummary = buildComparisonEvidenceSummary(view)
	view.AffinityMatched = 0
	if view.EvidenceSummary != nil {
		view.AffinityMatched = view.EvidenceSummary.MatchedEvalsCount
	}
	return distribution
}

// filteredComparisonDeltas recomputes paired deltas over allowedIDs only; it clears Run-level
// Status.CostUSD on the shallow copies so costDelta does not fall back to unfiltered Run totals.
func filteredComparisonDeltas(comparison *v1alpha1.Comparison, baselineRun, candidateRun *v1alpha1.Run, allowedIDs map[string]bool) RunDeltas {
	var filteredComparison *v1alpha1.Comparison
	if comparison != nil {
		copyComparison := *comparison
		copyComparison.Status.Evals = slices.DeleteFunc(slices.Clone(comparison.Status.Evals), func(eval v1alpha1.ComparisonEvalStatus) bool { return !allowedIDs[eval.ID] })
		filteredComparison = &copyComparison
	}
	filterRun := func(run *v1alpha1.Run) *v1alpha1.Run {
		if run == nil {
			return nil
		}
		copyRun := *run
		copyRun.Status.CostUSD = nil
		copyRun.Status.Evals = slices.DeleteFunc(slices.Clone(run.Status.Evals), func(eval v1alpha1.EvalStatus) bool { return !allowedIDs[eval.ID] })
		return &copyRun
	}
	return ComputeRunDeltas(filteredComparison, filterRun(baselineRun), filterRun(candidateRun))
}
