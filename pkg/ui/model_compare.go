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
	"slices"
	"strings"
)

// ModelCompareView is the view model for GET /{host}/{owner}/{repo}/models/compare.
type ModelCompareView struct {
	ActiveTab       NavTab                `json:"-"`
	Repo            RepoRef               `json:"repo"`
	Namespace       string                `json:"namespace"`
	LinkNamespace   string                `json:"-"`
	Branch          string                `json:"branch"`
	ExplicitBranch  string                `json:"-"`
	EvalSet         string                `json:"evalSet,omitempty"`
	LeftModel       string                `json:"leftModel"`
	RightModel      string                `json:"rightModel"`
	AvailableModels []string              `json:"availableModels,omitempty"`
	Summary         EvalSetCompareSummary `json:"summary"`
	Shared          []EvalSetCompareRow   `json:"shared"`
	LeftOnly        []EvalSetCompareSide  `json:"leftOnly,omitempty"`
	RightOnly       []EvalSetCompareSide  `json:"rightOnly,omitempty"`
	OverviewLink    string                `json:"-"`
	SwapLink        string                `json:"-"`
	HTMLURL         string                `json:"-"`
	JSONLink        string                `json:"-"`
	MarkdownLink    string                `json:"-"`
	Version         string                `json:"-"`
}

func modelCompareURL(ref RepoRef, suffix, left, right, explicitBranch, evalSet, linkNamespace string) string {
	return sideBySideCompareURL(ref, "/models/compare", suffix, left, right, explicitBranch, "evalSet", strings.TrimSpace(evalSet), linkNamespace)
}

func modelCompareOverviewLink(ref RepoRef, params repoOverviewQueryParams, availableModels []string) string {
	if len(availableModels) < 2 {
		return ""
	}
	left, right := availableModels[0], availableModels[1]
	if selected := normalizeOverviewModelParam(params.Model); selected != "" && slices.Contains(availableModels, selected) {
		left, right = selected, availableModels[0]
		if right == left {
			right = availableModels[1]
		}
	}
	return modelCompareURL(ref, "", left, right, params.ExplicitBranch, params.EvalSet, params.LinkNamespace)
}

func collectModelSides(observations *RepoObservations, model, evalSetFilter string, preserveBranch bool) map[string]EvalSetCompareSide {
	if model == "" {
		return nil
	}
	modelObservations := observations.forModel(model)
	return collectCompareSidesByGroup(modelObservations, preserveBranch, func(evalSet string) string {
		if evalSetFilter != "" && evalSet != evalSetFilter {
			return ""
		}
		return model
	})[model]
}

func matchExactEvalIDs(leftMap, rightMap map[string]EvalSetCompareSide) ([]matchedEvalPair, []string, []string) {
	var pairs []matchedEvalPair
	var leftOnly, rightOnly []string
	for id := range leftMap {
		if _, ok := rightMap[id]; ok {
			pairs = append(pairs, matchedEvalPair{name: id, leftID: id, rightID: id})
		} else {
			leftOnly = append(leftOnly, id)
		}
	}
	for id := range rightMap {
		if _, ok := leftMap[id]; !ok {
			rightOnly = append(rightOnly, id)
		}
	}
	slices.SortFunc(pairs, func(a, b matchedEvalPair) int { return cmp.Compare(a.name, b.name) })
	slices.Sort(leftOnly)
	slices.Sort(rightOnly)
	return pairs, leftOnly, rightOnly
}

func buildModelCompareView(observations *RepoObservations, namespace, explicitBranch, evalSetParam, leftParam, rightParam string) ModelCompareView {
	evalSet := strings.TrimSpace(evalSetParam)
	available := slices.Clone(observations.AvailableModels)
	leftModel, rightModel := selectComparePair(available, leftParam, rightParam)
	preserveBranch := explicitBranch != "" || observations.Branch != defaultRepoBranch
	leftMap := collectModelSides(observations, leftModel, evalSet, preserveBranch)
	rightMap := collectModelSides(observations, rightModel, evalSet, preserveBranch)
	pairs, leftOnlyIDs, rightOnlyIDs := matchExactEvalIDs(leftMap, rightMap)
	summary, shared, leftOnly, rightOnly := buildSideBySideComparison(leftMap, rightMap, pairs, leftOnlyIDs, rightOnlyIDs, "models")
	overviewParams := repoOverviewQueryParams{LinkNamespace: observations.LinkNS, ExplicitBranch: explicitBranch, EvalSet: evalSet}
	return ModelCompareView{
		ActiveTab: NavTabOverview, Repo: observations.Ref, Namespace: namespace, LinkNamespace: observations.LinkNS,
		Branch: observations.Branch, ExplicitBranch: explicitBranch, EvalSet: evalSet,
		LeftModel: leftModel, RightModel: rightModel, AvailableModels: available,
		Summary: summary, Shared: shared, LeftOnly: leftOnly, RightOnly: rightOnly,
		OverviewLink: overviewParams.url(repoLink(observations.Ref, "", "")),
		SwapLink:     modelCompareURL(observations.Ref, "", rightModel, leftModel, explicitBranch, evalSet, observations.LinkNS),
		HTMLURL:      modelCompareURL(observations.Ref, "", leftModel, rightModel, explicitBranch, evalSet, observations.LinkNS),
		JSONLink:     modelCompareURL(observations.Ref, ".json", leftModel, rightModel, explicitBranch, evalSet, observations.LinkNS),
		MarkdownLink: modelCompareURL(observations.Ref, ".md", leftModel, rightModel, explicitBranch, evalSet, observations.LinkNS),
	}
}

func (view ModelCompareView) compareData() sideBySideCompareData {
	return sideBySideCompareData{
		ActiveTab: view.ActiveTab, Repo: view.Repo, LinkNamespace: view.LinkNamespace,
		Branch: view.Branch, ExplicitBranch: view.ExplicitBranch,
		PageTitle: "Compare Models", Heading: "Model Comparison", EntityPlural: "models",
		FormPath: "/models/compare", ScopeParam: "evalSet", ScopeLabel: "EvalSet", ScopeValue: view.EvalSet,
		Left: view.LeftModel, Right: view.RightModel, Available: view.AvailableModels,
		Summary: view.Summary, Shared: view.Shared, LeftOnly: view.LeftOnly, RightOnly: view.RightOnly,
		OverviewLink: view.OverviewLink, SwapLink: view.SwapLink, HTMLURL: view.HTMLURL,
		JSONLink: view.JSONLink, MarkdownLink: view.MarkdownLink, Version: view.Version,
	}
}

// RenderModelCompareMarkdown renders a concise, bounded Markdown summary for side-by-side model comparison.
func RenderModelCompareMarkdown(view ModelCompareView) string {
	return renderSideBySideCompareMarkdown(view.compareData())
}
