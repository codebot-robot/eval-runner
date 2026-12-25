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
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestEvalSetFilterHelpers(t *testing.T) {
	if chips := buildEvalSetFilterChips("/runs/r1", MetricFilterAll, evalSetDistribution{counts: map[string]int{"core": 2}, total: 2}, ""); chips != nil {
		t.Fatalf("expected no pills for single unfiltered evalSet, got %+v", chips)
	}
	chips := buildEvalSetFilterChips("/runs/r1", MetricFilterRate, evalSetDistribution{counts: map[string]int{"a": 1, "b": 2}, total: 3}, "b")
	if len(chips) != 3 || chips[0].Link != "/runs/r1?metric=rate" || chips[1].Name != "b" || !chips[1].Active || chips[1].Link != "/runs/r1?evalSet=b&metric=rate" {
		t.Fatalf("unexpected filter chips: %+v", chips)
	}

	baselineRun := &v1alpha1.Run{Status: v1alpha1.RunStatus{CostUSD: floatPtr(9.99), Evals: []v1alpha1.EvalStatus{
		{ID: "core/reg", EvalSet: "core", SuccessRate: floatPtr(1.0)},
		{ID: "gh/fix", EvalSet: "ci_smoke", SuccessRate: floatPtr(0.5)},
	}}}
	candidateRun := &v1alpha1.Run{Status: v1alpha1.RunStatus{CostUSD: floatPtr(1.11), Evals: []v1alpha1.EvalStatus{
		{ID: "core/reg", EvalSet: "core", SuccessRate: floatPtr(0.2)},
		{ID: "gh/fix", EvalSet: "ci_smoke", SuccessRate: floatPtr(1.0)},
	}}}
	comparison := &v1alpha1.Comparison{Status: v1alpha1.ComparisonStatus{
		Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: v1alpha1.ComparisonVerdictRegressed,
		Evals: []v1alpha1.ComparisonEvalStatus{
			{ID: "core/reg", BaseRate: floatPtr(1.0), CandidateRate: floatPtr(0.2), Pairs: 8, Affinity: "matched", Label: v1alpha1.ComparisonEvalLabelRegressed},
			{ID: "gh/fix", BaseRate: floatPtr(0.5), CandidateRate: floatPtr(1.0), Pairs: 8, Affinity: "matched", Label: v1alpha1.ComparisonEvalLabelImproved},
		},
	}}
	view := ComparisonDetailView{
		Verdict: v1alpha1.ComparisonVerdictRegressed, Phase: v1alpha1.ComparisonPhaseCompleted,
		MarkdownLink: "/comparisons/c.md", JSONLink: "/comparisons/c.json",
		SuiteEstimate: &SuiteEstimateView{Score: "80.0%", EvaluatedEvals: 2, TotalEvals: 10},
		HasAffinity:   true, AffinityMatched: 2,
		RegressedEvals: []RegressedEvalRow{{ID: "core/reg"}}, UnrunNewEvals: []string{"gh/unrun", "core/unrun"},
		Evals: []ComparisonEvalRow{
			{ID: "core/reg", EvalSet: "core", Affinity: "matched", Label: "regressed", Pairs: 8},
			{ID: "gh/fix", EvalSet: "ci_smoke", Affinity: "matched", Label: "improved", Pairs: 8},
		},
	}
	applyComparisonEvalSetFilter(&view, comparison, baselineRun, candidateRun, map[string]string{"gh/unrun": "ci_smoke", "core/unrun": "core"}, "ci_smoke")
	if view.SuiteEstimate != nil || view.AffinityMatched != 1 || len(view.Evals) != 1 || len(view.RegressedEvals) != 0 ||
		len(view.UnrunNewEvals) != 1 || view.UnrunNewEvals[0] != "gh/unrun" ||
		view.Deltas.Quality.Text != "+50.0 pp" || view.Deltas.Cost.Text != "—" ||
		view.EvidenceSummary == nil || view.EvidenceSummary.RegressionSweep.RegressedCount != 0 {
		t.Fatalf("unexpected filtered comparison view: %+v", view)
	}
	markdown := RenderComparisonMarkdown(view, ComparisonMarkdownOptions{Comparison: comparison, BaselineRun: baselineRun, CandidateRun: candidateRun})
	if !strings.Contains(markdown, "- **EvalSet filter:** ci\\_smoke\n") || strings.Contains(markdown, "`ci") || strings.Contains(markdown, "core/reg") {
		t.Fatalf("unexpected filtered markdown:\n%s", markdown)
	}
}

func TestEvalSetFilterHTTP(t *testing.T) {
	store := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	makeRun := func(name, commit, manifestJSON string, evalIDs []string, evals []v1alpha1.EvalStatus) *v1alpha1.Run {
		t.Helper()
		path, err := artifacts.StoreManifest(t.Context(), store, artifacts.RunMetadata{Commit: commit}, []byte(manifestJSON))
		if err != nil {
			t.Fatalf("StoreManifest(%s): %v", name, err)
		}
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: commit}},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: evalIDs, ManifestPath: path}, Evals: evals},
		}
	}
	baselineRun := makeRun("base-run", "aaaa111111111111", `{"evalSets":[{"name":"core","evals":[{"id":"core/reg","spec":"s"}]},{"name":"gh","evals":[{"id":"gh/fix","spec":"s"}]}]}`,
		[]string{"core/reg", "gh/fix"}, []v1alpha1.EvalStatus{{ID: "core/reg", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 8, SuccessRate: floatPtr(1.0)}, {ID: "gh/fix", EvalSet: "gh", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 4, SuccessRate: floatPtr(0.5)}})
	candidateRun := makeRun("cand-run", "bbbb222222222222", `{"evalSets":[{"name":"core","evals":[{"id":"core/reg","spec":"s"}]},{"name":"gh","evals":[{"id":"gh/fix","spec":"s"},{"id":"gh/new","spec":"s"},{"id":"gh/unrun","spec":"s"}]}]}`,
		[]string{"core/reg", "gh/fix", "gh/new", "gh/unrun"}, []v1alpha1.EvalStatus{{ID: "core/reg", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 2, SuccessRate: floatPtr(0.25)}, {ID: "gh/fix", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 8, SuccessRate: floatPtr(1.0)}, {ID: "gh/new", EvalSet: "gh", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4, SuccessRate: floatPtr(1.0)}})
	now := time.Now().UTC().Truncate(time.Second)
	comparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", CreationTimestamp: metav1.NewTime(now)},
		Spec:       v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-run"}, Candidate: v1alpha1.ComparisonRunRef{Run: "cand-run"}, PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/kube-agents", Number: 42, BaseSHA: "aaaa111111111111", HeadSHA: "bbbb222222222222"}},
		Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: v1alpha1.ComparisonVerdictRegressed, Evals: []v1alpha1.ComparisonEvalStatus{{ID: "core/reg", BaseRate: floatPtr(1.0), CandidateRate: floatPtr(0.25), Pairs: 8, Label: v1alpha1.ComparisonEvalLabelRegressed}, {ID: "gh/fix", BaseRate: floatPtr(0.5), CandidateRate: floatPtr(1.0), Pairs: 8, Label: v1alpha1.ComparisonEvalLabelImproved}}},
	}
	olderComparison := comparison.DeepCopy()
	olderComparison.Name, olderComparison.CreationTimestamp, olderComparison.Status.Evals = "pr-42-old", metav1.NewTime(now.Add(-time.Hour)), nil

	server := NewServer(Config{Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(baselineRun, candidateRun, comparison, olderComparison).Build(), DefaultNamespace: "eval-runner", ArtifactSink: store})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}
	for _, check := range []struct{ path, want, forbid string }{
		{"/github.com/gke-labs/kube-agents/runs/cand-run?evalSet=gh&metric=rate", "/runs/cand-run.json?evalSet=gh", "core/reg"},
		{"/github.com/gke-labs/kube-agents/runs/cand-run?evalSet=gh&metric=rate", "evalSet=gh&amp;metric=latency", "core/reg"},
		{"/github.com/gke-labs/kube-agents/comparisons/pr-42?evalSet=gh", `data-markdown-url="/github.com/gke-labs/kube-agents/comparisons/pr-42.md?evalSet=gh"`, "core/reg"},
		{"/github.com/gke-labs/kube-agents/pulls/42?evalSet=gh", "/pulls/42?comparison=pr-42-old&amp;evalSet=gh", "1 regression detected"},
		{"/github.com/gke-labs/kube-agents/pulls/42.md?evalSet=gh", "[HTML](/github.com/gke-labs/kube-agents/pulls/42?evalSet=gh) · [JSON](/github.com/gke-labs/kube-agents/pulls/42.json?evalSet=gh)", "core/reg"},
	} {
		response := get(check.path)
		if response.Code != http.StatusOK || !strings.Contains(response.Body.String(), check.want) || strings.Contains(response.Body.String(), check.forbid) {
			t.Errorf("GET %s (status=%d) want %q forbid %q", check.path, response.Code, check.want, check.forbid)
		}
	}

	var runView RunDetailView
	if response := get("/github.com/gke-labs/kube-agents/runs/cand-run.json?evalSet=gh"); response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &runView) != nil || runView.SelectedEvalSet != "gh" || len(runView.Evals) != 2 {
		t.Fatalf("filtered run JSON: status=%d view=%+v", response.Code, runView)
	}
	var comparisonView ComparisonDetailView
	if response := get("/github.com/gke-labs/kube-agents/pulls/42.json?evalSet=gh"); response.Code != http.StatusOK || json.Unmarshal(response.Body.Bytes(), &comparisonView) != nil || comparisonView.SelectedEvalSet != "gh" || len(comparisonView.Evals) != 2 || len(comparisonView.UnrunNewEvals) != 1 || comparisonView.EvidenceSummary == nil || comparisonView.EvidenceSummary.RegressionSweep.RegressedCount != 0 {
		t.Fatalf("filtered PR JSON: status=%d view=%+v", response.Code, comparisonView)
	}
}
