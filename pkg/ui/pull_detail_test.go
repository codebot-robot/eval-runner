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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRepoPullDirectComparisonAndEvalDeepLink(t *testing.T) {
	floatPointer := func(value float64) *float64 { return &value }
	now := time.Now().UTC().Truncate(time.Second)
	repoURL := "https://github.com/gke-labs/kube-agents.git"
	evalID := "kube-agents-github/vcs-review-feedback-read-back"
	makeRun := func(name, commit, model string, rate float64, logPath string) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}, Model: model},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: []v1alpha1.EvalStatus{{ID: evalID, Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, SuccessRate: floatPointer(rate), LogPath: logPath}}},
		}
	}
	makeComparison := func(name, candidateRun, headSHA string, number int, age time.Duration, verdict v1alpha1.ComparisonVerdict, evals ...v1alpha1.ComparisonEvalStatus) *v1alpha1.Comparison {
		return &v1alpha1.Comparison{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", CreationTimestamp: metav1.NewTime(now.Add(-age))},
			Spec:       v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-a81d0c4"}, Candidate: v1alpha1.ComparisonRunRef{Run: candidateRun}, PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/kube-agents", Number: number, BaseSHA: "a81d0c4000000000", HeadSHA: headSHA}},
			Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: verdict, PImprovement: floatPointer(0.98), Evals: evals},
		}
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(
		makeRun("base-a81d0c4", "a81d0c4000000000", "google/gemini-2.5-pro", 0.625, ""),
		makeRun("pr-1111111-11099", "1111111000000000", "anthropic/claude-sonnet", 0.75, "gs://bucket/runs/pr-1111111-11099/inspect.json"),
		makeRun("pr-c6633c7-11099", "c6633c7000000000", "google/gemini-2.5-pro", 1.0, "gs://bucket/runs/pr-c6633c7-11099/inspect.json"),
		makeComparison("pr-1111111-11099", "pr-1111111-11099", "1111111000000000", 11099, 2*time.Hour, v1alpha1.ComparisonVerdictInconclusive),
		makeComparison("pr-c6633c7-11099", "pr-c6633c7-11099", "c6633c7000000000", 11099, 10*time.Minute, v1alpha1.ComparisonVerdictImproved,
			v1alpha1.ComparisonEvalStatus{ID: evalID, BaseRate: floatPointer(0.625), CandidateRate: floatPointer(1.0), Delta: floatPointer(0.375), Pairs: 8, Label: v1alpha1.ComparisonEvalLabelImproved}),
		makeComparison("pr-pending-42", "", "", 42, 5*time.Minute, ""),
	).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	// Direct latest comparison rendering, model switcher, ?comparison=, ?view=history, and single pending PR.
	for _, check := range []struct {
		path    string
		require []string
	}{
		{"/github.com/gke-labs/kube-agents/pulls/11099", []string{"/pulls/11099.md", "/pulls/11099.json", "pr-c6633c7-11099", evalID, "google/gemini-2.5-pro", "anthropic/claude-sonnet", "?comparison=pr-1111111-11099", "?view=history", "All history (2)"}},
		{"/github.com/gke-labs/kube-agents/pulls/11099?comparison=pr-1111111-11099", []string{"pr-1111111-11099", "comparison=pr-1111111-11099&amp;metric=rate"}},
		{"/github.com/gke-labs/kube-agents/pulls/11099?view=history", []string{"Latest comparison", "pr-c6633c7-11099", "pr-1111111-11099"}},
		{"/github.com/gke-labs/kube-agents/pulls/42", []string{"pr-pending-42", "All history (1)"}},
	} {
		response := get(check.path)
		if response.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", check.path, response.Code)
		}
		for _, expected := range check.require {
			if !strings.Contains(response.Body.String(), expected) {
				t.Errorf("GET %s missing %q", check.path, expected)
			}
		}
	}

	// .json and .md endpoints and /pull/{number} alias redirects.
	jsonResponse := get("/github.com/gke-labs/kube-agents/pulls/11099.json")
	var detailView ComparisonDetailView
	if jsonResponse.Code != http.StatusOK || jsonResponse.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
		json.Unmarshal(jsonResponse.Body.Bytes(), &detailView) != nil || detailView.Name != "pr-c6633c7-11099" || strings.Contains(jsonResponse.Body.String(), `"PullContext"`) {
		t.Fatalf("pull JSON status=%d contentType=%q view=%+v", jsonResponse.Code, jsonResponse.Header().Get("Content-Type"), detailView)
	}
	markdownResponse := get("/github.com/gke-labs/kube-agents/pulls/11099.md")
	markdownBody := markdownResponse.Body.String()
	if markdownResponse.Code != http.StatusOK || markdownResponse.Header().Get("Content-Type") != "text/markdown; charset=utf-8" ||
		!strings.Contains(markdownBody, "# pr-c6633c7-11099 (PR #11099 · gke-labs/kube-agents)") ||
		!strings.Contains(markdownBody, "[HTML](/github.com/gke-labs/kube-agents/pulls/11099) · [JSON](/github.com/gke-labs/kube-agents/pulls/11099.json)") {
		t.Fatalf("pull Markdown status=%d contentType=%q body=%s", markdownResponse.Code, markdownResponse.Header().Get("Content-Type"), markdownBody)
	}

	// Redirects: /pull/ alias (308) and /pulls/{number}/eval/{evalID...} deep link (302 -> 200).
	wantEvalTarget := "/github.com/gke-labs/kube-agents/runs/pr-c6633c7-11099/evals/kube-agents-github%2Fvcs-review-feedback-read-back/samples"
	wantOlderEvalTarget := "/github.com/gke-labs/kube-agents/runs/pr-1111111-11099/evals/kube-agents-github%2Fvcs-review-feedback-read-back/samples"
	for _, redirect := range []struct {
		path, location string
		code           int
	}{
		{"/github.com/gke-labs/kube-agents/pull/11099", "/github.com/gke-labs/kube-agents/pulls/11099", http.StatusPermanentRedirect},
		{"/github.com/gke-labs/kube-agents/pull/11099.json", "/github.com/gke-labs/kube-agents/pulls/11099.json", http.StatusPermanentRedirect},
		{"/github.com/gke-labs/kube-agents/pull/11099.md", "/github.com/gke-labs/kube-agents/pulls/11099.md", http.StatusPermanentRedirect},
		{"/github.com/gke-labs/kube-agents/pulls/11099/eval/" + evalID, wantEvalTarget, http.StatusFound},
		{"/github.com/gke-labs/kube-agents/pulls/11099/eval/kube-agents-github%2Fvcs-review-feedback-read-back", wantEvalTarget, http.StatusFound},
		{"/github.com/gke-labs/kube-agents/pulls/11099/eval/" + evalID + "?comparison=pr-1111111-11099", wantOlderEvalTarget, http.StatusFound},
	} {
		response := get(redirect.path)
		if response.Code != redirect.code || response.Header().Get("Location") != redirect.location {
			t.Errorf("GET %s = %d Location=%q, want %d %q", redirect.path, response.Code, response.Header().Get("Location"), redirect.code, redirect.location)
		}
	}
	if followed := get(wantEvalTarget); followed.Code != http.StatusOK || !strings.Contains(followed.Body.String(), evalID) {
		t.Errorf("following %s gave status=%d", wantEvalTarget, followed.Code)
	}

	// 404/400 error cases without reflecting untrusted input.
	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/kube-agents/pulls/11099?comparison=nonexistent", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/99999.json", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/99999.md", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/.json", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/99999/eval/" + evalID, http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/11099/eval/kube-agents-github/does-not-exist", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/42/eval/" + evalID, http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents/pulls/11099/eval/" + evalID + "?namespace=BAD_NS", http.StatusBadRequest},
	} {
		response := get(check.path)
		if response.Code != check.want || strings.Contains(response.Body.String(), "does-not-exist") || strings.Contains(response.Body.String(), "nonexistent") {
			t.Errorf("GET %s = %d body=%q, want %d without reflection", check.path, response.Code, response.Body.String(), check.want)
		}
	}
}
