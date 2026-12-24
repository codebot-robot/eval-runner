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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestComparisonDetailJSONEndpoints(t *testing.T) {
	floatPointer := func(value float64) *float64 { return &value }
	artifactStore := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	storeManifest := func(commit, body string) string {
		t.Helper()
		path, err := artifacts.StoreManifest(t.Context(), artifactStore, artifacts.RunMetadata{Commit: commit}, []byte(body))
		if err != nil {
			t.Fatalf("StoreManifest(%s): %v", commit, err)
		}
		return path
	}
	baselineManifestPath := storeManifest("aaaa111111111111", `{"evals":[{"id":"docs/readme","spec":"s"}]}`)
	candidateManifestPath := storeManifest("bbbb222222222222", `{"evals":[{"id":"docs/readme","spec":"s"},{"id":"docs/new-eval","spec":"s"},{"id":"docs/unrun-eval","spec":"s"}]}`)

	repoURL := "https://github.com/gke-labs/eval-runner.git"
	baselineRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-aaaa111", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "aaaa111111111111"}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: []string{"docs/readme"}, ManifestPath: baselineManifestPath},
			Evals:     []v1alpha1.EvalStatus{{ID: "docs/readme", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 6, SuccessRate: floatPointer(0.6)}},
		},
	}
	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42-bbbb222", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "bbbb222222222222"}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: []string{"docs/readme", "docs/new-eval", "docs/unrun-eval"}, ManifestPath: candidateManifestPath},
			Evals: []v1alpha1.EvalStatus{
				{ID: "docs/readme", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, SuccessRate: floatPointer(0.9), CostUSD: floatPointer(0.12), Tokens: &v1alpha1.EvalTokens{Total: 1500}},
				{ID: "docs/new-eval", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 3, SuccessRate: floatPointer(0.75), CostUSD: floatPointer(0.05), Tokens: &v1alpha1.EvalTokens{Total: 600}, LogPath: "gs://b/new/inspect.json"},
			},
		},
	}
	comparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPRState: consumer.StateOpen}},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:    v1alpha1.ComparisonRunRef{Run: "base-aaaa111"},
			Candidate:   v1alpha1.ComparisonRunRef{Run: "pr-42-bbbb222"},
			PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/eval-runner", Number: 42, BaseSHA: "aaaa111111111111", HeadSHA: "bbbb222222222222"},
		},
		Status: v1alpha1.ComparisonStatus{
			Phase:         v1alpha1.ComparisonPhaseCompleted,
			Verdict:       v1alpha1.ComparisonVerdictImproved,
			PImprovement:  floatPointer(0.98),
			CostUSD:       floatPointer(0.17),
			SuiteEstimate: &v1alpha1.SuiteEstimateStatus{Score: 0.85, EvaluatedEvals: 1, TotalEvals: 4, IsSubset: true},
			Evals: []v1alpha1.ComparisonEvalStatus{{
				ID:            "docs/readme",
				Affinity:      v1alpha1.ComparisonEvalAffinityMatched,
				BaseRate:      floatPointer(0.6),
				CandidateRate: floatPointer(0.9),
				Delta:         floatPointer(0.3),
				DeltaCI:       &v1alpha1.DeltaConfidenceInterval{Lower: 0.1, Upper: 0.5},
				Pairs:         10,
				Label:         v1alpha1.ComparisonEvalLabelImproved,
			}},
		},
	}
	legacyComparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-comp", Namespace: "eval-runner"},
		Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(baselineRun, candidateRun, comparison, legacyComparison).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: artifactStore})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	response := get("/github.com/gke-labs/eval-runner/comparisons/pr-42.json")
	rawJSON := response.Body.String()
	var view ComparisonDetailView
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json; charset=utf-8" || strings.Contains(rawJSON, "<") || json.Unmarshal(response.Body.Bytes(), &view) != nil {
		t.Fatalf("comparison JSON: status=%d contentType=%q body=%s", response.Code, response.Header().Get("Content-Type"), rawJSON)
	}
	for _, forbidden := range []string{`"ActiveTab"`, `"MarkdownLink"`, `"JSONLink"`, `"VerdictChip"`, `"StatusClass"`, `"CILeftPx"`, `"CIWidthPx"`, `"CIDotPx"`, `"Histories"`, `"HeadlineChip"`, `"ChipClass"`} {
		if strings.Contains(rawJSON, forbidden) {
			t.Errorf("HTML-only field %s leaked into JSON: %s", forbidden, rawJSON)
		}
	}
	if view.Phase != v1alpha1.ComparisonPhaseCompleted || view.Verdict != v1alpha1.ComparisonVerdictImproved ||
		view.PImprovementValue == nil || *view.PImprovementValue != 0.98 ||
		view.PullRequest == nil || view.PullRequest.Number != 42 || view.PullRequest.State != "open" ||
		view.BaseRun != "base-aaaa111" || view.BaseRunLink != "/github.com/gke-labs/eval-runner/runs/base-aaaa111" ||
		view.CandRun != "pr-42-bbbb222" || view.SuiteEstimate == nil || view.Tokens == nil || view.Tokens.Total != 2100 {
		t.Fatalf("unexpected ComparisonDetailView JSON: %+v", view)
	}
	if view.EvidenceSummary == nil || view.EvidenceSummary.Headline != "New eval failures" ||
		len(view.EvidenceSummary.TargetedEvals) != 2 || view.EvidenceSummary.UnrunNewEvalsCount != 1 ||
		view.EvidenceSummary.RegressionSweep.Status != "no_regressions" {
		t.Errorf("unexpected evidenceSummary in comparison JSON: %+v", view.EvidenceSummary)
	}
	if len(view.Evals) != 2 || view.Evals[0].Affinity != "matched" || view.Evals[0].DeltaCI == nil || view.Evals[0].BaseSamplesLink == "" ||
		!view.Evals[1].CandidateOnly || view.Evals[1].Label != "new" || view.Evals[1].BaseSamplesLink != "" || view.Evals[1].CandSamplesLink == "" {
		t.Errorf("unexpected comparison evals: %+v", view.Evals)
	}
	if len(view.UnrunNewEvals) != 1 || view.UnrunNewEvals[0] != "docs/unrun-eval" {
		t.Errorf("unrunNewEvals = %v, want [docs/unrun-eval]", view.UnrunNewEvals)
	}

	if redirect := get("/comparisons/eval-runner/pr-42.json"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != "/github.com/gke-labs/eval-runner/comparisons/pr-42.json" {
		t.Errorf("legacy redirect = %d %q, want 308 to repo .json", redirect.Code, redirect.Header().Get("Location"))
	}
	if legacy := get("/comparisons/eval-runner/legacy-comp.json"); legacy.Code != http.StatusOK || strings.Contains(legacy.Body.String(), `"pullRequest"`) || strings.Contains(legacy.Body.String(), `"unrunNewEvals"`) || strings.Contains(legacy.Body.String(), `"evidenceSummary"`) {
		t.Errorf("legacy comparison JSON: status=%d body=%s", legacy.Code, legacy.Body.String())
	}

	for _, pair := range [][2]string{
		{"/github.com/gke-labs/eval-runner/comparisons/pr-42", "/github.com/gke-labs/eval-runner/comparisons/pr-42.json"},
		{"/comparisons/eval-runner/legacy-comp", "/comparisons/eval-runner/legacy-comp.json"},
	} {
		wantTag := `<link rel="alternate" type="application/json" href="` + pair[1] + `">`
		if htmlResponse := get(pair[0]); htmlResponse.Code != http.StatusOK || !strings.Contains(htmlResponse.Body.String(), wantTag) {
			t.Errorf("GET %s (status=%d) missing %s", pair[0], htmlResponse.Code, wantTag)
		}
	}
	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/eval-runner/comparisons/.json", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/comparisons/pr-42.json?namespace=BAD_NS", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/comparisons/missing.json", http.StatusNotFound},
		{"/github.com/other/repo/comparisons/pr-42.json", http.StatusNotFound},
	} {
		if got := get(check.path); got.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, got.Code, check.want)
		}
	}
}

func TestRunDetailJSONEndpoints(t *testing.T) {
	floatPointer := func(value float64) *float64 { return &value }
	repoRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-42-bbbb222",
			Namespace: "eval-runner",
			Labels:    map[string]string{consumer.LabelTargetRepo: "gke-labs_eval-runner"},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "bbbb222222222222"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase:   v1alpha1.RunPhaseCompleted,
			Message: "done",
			Discovery: &v1alpha1.RunDiscoveryStatus{
				EvalCount:    2,
				ManifestPath: "gs://bucket/runs/bbbb222/manifest.json",
			},
			Summary: &v1alpha1.RunSummary{
				Evals:            "2/2",
				EvalsCompleted:   2,
				EvalsTotal:       2,
				TotalSamples:     10,
				MeanSuccessRate:  floatPointer(0.8),
				SuccessRateRange: &v1alpha1.ScoreRange{Min: 0.7, Max: 0.9},
				SuiteEstimate:    &v1alpha1.SuiteEstimateStatus{Score: 0.85, EvaluatedEvals: 2, TotalEvals: 4, IsSubset: true},
			},
			Evals: []v1alpha1.EvalStatus{
				{
					ID:            "docs/readme",
					EvalSet:       "docs",
					Phase:         v1alpha1.EvalPhaseCompleted,
					Samples:       10,
					Successes:     8,
					MeanScore:     floatPointer(0.8),
					SuccessRate:   floatPointer(0.8),
					SuccessRateCI: &v1alpha1.ConfidenceInterval{Lower: 0.5, Upper: 0.95, Confidence: 0.95, Method: "wilson"},
					CostUSD:       floatPointer(0.15),
					Tokens:        &v1alpha1.EvalTokens{Input: 1000, Output: 500, Total: 1500},
					Latency:       &v1alpha1.EvalLatency{P50: 4.5, P95: 9.2},
					ErrorSamples:  1,
					ErrorSummary:  "rate limited",
					LogPath:       "gs://bucket/runs/bbbb222/docs-readme.eval",
				},
				{ID: "docs/pending", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}
	legacyRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-run", Namespace: "eval-runner"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhasePending},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(repoRun, legacyRun).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()}})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	response := get("/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json")
	rawJSON := response.Body.String()
	var view RunDetailView
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "application/json; charset=utf-8" || strings.Contains(rawJSON, "<") || json.Unmarshal(response.Body.Bytes(), &view) != nil {
		t.Fatalf("run JSON: status=%d contentType=%q body=%s", response.Code, response.Header().Get("Content-Type"), rawJSON)
	}
	for _, forbidden := range []string{`"ActiveTab"`, `"PhaseChip"`, `"CommitShort"`, `"RateStr"`, `"CILeftPx"`, `"CIWidthPx"`, `"CIDotPx"`, `"TokensStr"`, `"CostStr"`, `"ArtifactFooter"`, `"ManifestUnavailable"`} {
		if strings.Contains(rawJSON, forbidden) {
			t.Errorf("HTML-only field %s leaked into JSON: %s", forbidden, rawJSON)
		}
	}
	if view.Phase != v1alpha1.RunPhaseCompleted || view.Model != "google/gemini-2.5-pro" ||
		view.RawManifestLink != "/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222/manifest.json" ||
		view.EvalsCompleted != 2 || view.MeanSuccessRateValue == nil || *view.MeanSuccessRateValue != 0.8 ||
		view.SuccessRateRangeValue == nil || view.SuccessRateRangeValue.Max != 0.9 ||
		view.CostUSD == nil || *view.CostUSD != 0.15 || view.Tokens == nil || view.Tokens.Total != 1500 ||
		view.ErrorEvals != 1 || view.TotalErrorSamples != 1 || view.SuiteEstimate == nil {
		t.Fatalf("unexpected RunDetailView JSON: %+v", view)
	}
	if len(view.Evals) != 2 || view.Evals[0].EvalSet != "docs" || view.Evals[0].SuccessRateCI == nil ||
		view.Evals[0].Latency == nil || view.Evals[0].Latency.P50 != 4.5 ||
		view.Evals[0].ErrorSummary != "rate limited" || view.Evals[0].SamplesLink == "" || view.Evals[1].SamplesLink != "" {
		t.Errorf("unexpected run evals: %+v", view.Evals)
	}

	if redirect := get("/runs/eval-runner/pr-42-bbbb222.json"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != "/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json" {
		t.Errorf("legacy redirect = %d %q, want 308 to repo .json", redirect.Code, redirect.Header().Get("Location"))
	}
	if legacy := get("/runs/eval-runner/legacy-run.json"); legacy.Code != http.StatusOK || strings.Contains(legacy.Body.String(), `"manifestPath"`) || strings.Contains(legacy.Body.String(), `"costUSD"`) || strings.Contains(legacy.Body.String(), `"evals"`) {
		t.Errorf("legacy run JSON: status=%d body=%s", legacy.Code, legacy.Body.String())
	}

	for _, pair := range [][2]string{
		{"/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222", "/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json"},
		{"/runs/eval-runner/legacy-run", "/runs/eval-runner/legacy-run.json"},
	} {
		wantTag := `<link rel="alternate" type="application/json" href="` + pair[1] + `">`
		if htmlResponse := get(pair[0]); htmlResponse.Code != http.StatusOK || !strings.Contains(htmlResponse.Body.String(), wantTag) {
			t.Errorf("GET %s (status=%d) missing %s", pair[0], htmlResponse.Code, wantTag)
		}
	}
	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/eval-runner/runs/.json", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json?namespace=BAD_NS", http.StatusBadRequest},
		{"/runs/BAD_NS/legacy-run.json", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/missing.json", http.StatusNotFound},
		{"/github.com/other/repo/runs/pr-42-bbbb222.json", http.StatusNotFound},
	} {
		if got := get(check.path); got.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, got.Code, check.want)
		}
	}
}
