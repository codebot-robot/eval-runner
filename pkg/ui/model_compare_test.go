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
	"html"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestModelCompareHTTPAndFallback(t *testing.T) {
	olderTime := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	newerTime := olderTime.Add(24 * time.Hour)
	makeEval := func(runTime time.Time, id, evalSet string, samples, successes int, durationSeconds, costUSD float64) v1alpha1.EvalStatus {
		started, finished := metav1.NewTime(runTime), metav1.NewTime(runTime.Add(time.Duration(durationSeconds)*time.Second))
		return v1alpha1.EvalStatus{
			ID: id, EvalSet: evalSet, Phase: v1alpha1.EvalPhaseCompleted,
			Samples: samples, Successes: successes, StartedAt: &started, FinishedAt: &finished, CostUSD: floatPtr(costUSD),
		}
	}
	makeRun := func(name, repoURL, model, commit, branch string, runTime time.Time, evals []v1alpha1.EvalStatus) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "team-ns", CreationTimestamp: metav1.NewTime(runTime), Labels: map[string]string{consumer.LabelBranch: branch}},
			Spec:       v1alpha1.RunSpec{Model: model, Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: evals},
		}
	}

	repoURL := "https://github.com/gke-labs/eval-runner.git"
	runs := []v1alpha1.Run{
		*makeRun("base-flash-old", repoURL, "google/gemini-3.8-flash", "0000111111111111", "release-1", olderTime, []v1alpha1.EvalStatus{
			makeEval(olderTime, "core/alpha", "core", 10, 2, 999, 9.99),
			makeEval(olderTime, "core/errored", "core", 10, 10, 10, 0.05),
		}),
		*makeRun("base-flash-new", repoURL, "google/gemini-3.8-flash", "aaaa111111111111", "release-1", newerTime, []v1alpha1.EvalStatus{
			makeEval(newerTime, "core/alpha", "core", 10, 8, 20, 0.20),
			makeEval(newerTime, "core/beta", "core", 10, 6, 40, 0.30),
			makeEval(newerTime, "core/gamma", "core", 10, 10, 300, 0.50),
			{ID: "core/errored", EvalSet: "core", Phase: v1alpha1.EvalPhaseFailed, ErrorSamples: 1, Samples: 1},
			makeEval(newerTime, "core/only-flash", "core", 10, 9, 15, 0.10),
			makeEval(newerTime, "ext/extra", "extended", 10, 10, 10, 0.05),
		}),
		*makeRun("base-prev-new", repoURL, "google/gemini-3.7-flash", "bbbb222222222222", "release-1", newerTime.Add(-time.Hour), []v1alpha1.EvalStatus{
			makeEval(newerTime, "core/alpha", "core", 10, 8, 30, 0.25),
			makeEval(newerTime, "core/beta", "core", 10, 9, 50, 0.35),
			makeEval(newerTime, "core/gamma", "core", 10, 4, 60, 0.60),
			makeEval(newerTime, "core/errored", "core", 10, 10, 12, 0.05),
			makeEval(newerTime, "core/only-prev", "core", 10, 5, 25, 0.15),
			makeEval(newerTime, "ext/extra", "extended", 10, 5, 10, 0.05),
		}),
		*makeRun("base-neon-old", repoURL, "google/gemini-4-neon", "cccc333333333333", "release-1", olderTime, []v1alpha1.EvalStatus{
			makeEval(olderTime, "core/alpha", "core", 10, 10, 10, 0.10),
		}),
		*makeRun("base-single-1", "https://github.com/gke-labs/single-model.git", "google/gemini-3.8-flash", "dddd444444444444", "main", newerTime, []v1alpha1.EvalStatus{
			makeEval(newerTime, "core/smoke", "core", 10, 10, 10, 0.05),
		}),
	}
	builder := fake.NewClientBuilder().WithScheme(newTestScheme(t))
	for i := range runs {
		builder = builder.WithObjects(&runs[i])
	}
	server := NewServer(Config{Client: builder.Build(), DefaultNamespace: "eval-runner"})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	// Overview links to /models/compare when >= 2 tracked models exist and omits it on single-model branches.
	if resp := get("/github.com/gke-labs/eval-runner?branch=release-1&evalSet=core&namespace=team-ns"); resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "/github.com/gke-labs/eval-runner/models/compare?") {
		t.Fatalf("expected compare models link on multi-model overview (status=%d)", resp.Code)
	}
	if resp := get("/github.com/gke-labs/eval-runner?branch=release-1&model=google/gemini-4-neon&namespace=team-ns"); resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "left=google%2Fgemini-4-neon") {
		t.Fatalf("expected selected model as left in overview compare models link (status=%d)", resp.Code)
	}
	if resp := get("/github.com/gke-labs/single-model?namespace=team-ns"); resp.Code != http.StatusOK || strings.Contains(resp.Body.String(), "/models/compare") {
		t.Fatalf("did not expect compare models link on single-model overview (status=%d)", resp.Code)
	}

	// HTML defaults to top two tracked models, preserves ?evalSet= and ?branch=, and renders swap/json/md links.
	htmlResponse := get("/github.com/gke-labs/eval-runner/models/compare?branch=release-1&evalSet=core&namespace=team-ns")
	htmlBody := htmlResponse.Body.String()
	if htmlResponse.Code != http.StatusOK {
		t.Fatalf("HTML model compare status = %d", htmlResponse.Code)
	}
	wantModelQuery := "?branch=release-1&amp;evalSet=core&amp;left=google%2Fgemini-3.8-flash&amp;right=google%2Fgemini-3.7-flash&amp;namespace=team-ns"
	wantModelMarkdown := "/github.com/gke-labs/eval-runner/models/compare.md" + wantModelQuery
	wantModelJSON := "/github.com/gke-labs/eval-runner/models/compare.json" + wantModelQuery
	for _, want := range []string{
		"Model Comparison", "google/gemini-3.8-flash", "google/gemini-3.7-flash", "core/alpha", "core/beta", "core/gamma",
		"&#43;30.0 pp", "−60.0 pp", "0.0 pp", "Errored", "core/only-flash", "core/only-prev",
		`<input type="hidden" name="evalSet" value="core">`, "/github.com/gke-labs/eval-runner/eval/core/alpha?",
		`<link rel="alternate" type="text/markdown" href="` + wantModelMarkdown + `">`,
		`<link rel="alternate" type="application/json" href="` + wantModelJSON + `">`,
		`<button type="button" class="copy-md-btn" data-markdown-url="` + wantModelMarkdown + `" aria-live="polite">Copy Markdown</button>`,
		`document.querySelectorAll(".copy-md-btn[data-markdown-url]")`,
	} {
		if !strings.Contains(htmlBody, want) {
			t.Errorf("HTML model compare missing %q", want)
		}
	}
	if strings.Contains(htmlBody, "ext/extra") {
		t.Errorf("expected ?evalSet=core to exclude ext/extra from HTML")
	}

	// JSON verifies default pair, median latency delta (+25.0%), cost delta, latest-commit error, and unfiltered mode.
	jsonResponse := get("/github.com/gke-labs/eval-runner/models/compare.json?branch=release-1&evalSet=core&namespace=team-ns")
	var view ModelCompareView
	if jsonResponse.Code != http.StatusOK || !strings.Contains(jsonResponse.Header().Get("Content-Type"), "application/json") || json.Unmarshal(jsonResponse.Body.Bytes(), &view) != nil {
		t.Fatalf("JSON model compare failed: status=%d contentType=%q", jsonResponse.Code, jsonResponse.Header().Get("Content-Type"))
	}
	if view.LeftModel != "google/gemini-3.8-flash" || view.RightModel != "google/gemini-3.7-flash" || view.EvalSet != "core" || len(view.AvailableModels) != 3 ||
		view.Summary.SharedCount != 4 || view.Summary.ScoredSharedCount != 3 || view.Summary.LeftOnlyCount != 1 || view.Summary.RightOnlyCount != 1 ||
		view.Summary.LeftMeanRateStr != "80.0%" || view.Summary.RightMeanRateStr != "70.0%" || view.Summary.MeanRateDelta.Text != "−10.0 pp" ||
		view.Summary.ParityCount != 1 || view.Summary.RightHigherCount != 1 || view.Summary.LeftHigherCount != 1 ||
		view.Summary.LatencyDelta.Text != "+25.0%" || view.Summary.CostDelta.Text != "+$0.20 (+20.0%)" {
		t.Fatalf("unexpected model compare JSON view: %+v", view)
	}
	if last := view.Shared[len(view.Shared)-1]; last.Name != "core/errored" || !last.Left.IsErrored || last.Left.Rate != nil {
		t.Fatalf("expected core/errored to reflect latest-commit error, got %+v", last)
	}
	var unfiltered ModelCompareView
	if resp := get("/github.com/gke-labs/eval-runner/models/compare.json?branch=release-1&namespace=team-ns"); resp.Code != http.StatusOK || json.Unmarshal(resp.Body.Bytes(), &unfiltered) != nil || unfiltered.Summary.SharedCount != 5 {
		t.Fatalf("expected 5 shared evals without evalSet filter, got status=%d shared=%d", resp.Code, unfiltered.Summary.SharedCount)
	}

	// Following the rendered Swap link swaps left/right models, flips mean delta sign, and swaps left-only/right-only.
	swapMatch := regexp.MustCompile(`href="([^"]+)" class="filter-chip">Swap</a>`).FindStringSubmatch(htmlBody)
	if len(swapMatch) != 2 {
		t.Fatalf("expected Swap link in HTML body")
	}
	swappedJSONURL := strings.Replace(html.UnescapeString(swapMatch[1]), "/models/compare", "/models/compare.json", 1)
	var swapped ModelCompareView
	if resp := get(swappedJSONURL); resp.Code != http.StatusOK || json.Unmarshal(resp.Body.Bytes(), &swapped) != nil ||
		swapped.LeftModel != "google/gemini-3.7-flash" || swapped.RightModel != "google/gemini-3.8-flash" ||
		swapped.Summary.MeanRateDelta.Text != "+10.0 pp" ||
		len(swapped.LeftOnly) != 1 || swapped.LeftOnly[0].ID != "core/only-prev" ||
		len(swapped.RightOnly) != 1 || swapped.RightOnly[0].ID != "core/only-flash" {
		t.Fatalf("unexpected swapped view (%q): %+v", swappedJSONURL, swapped)
	}

	// Markdown endpoint renders heading, evalSet filter, summary, shared table, and left-only/right-only sections.
	markdownResponse := get("/github.com/gke-labs/eval-runner/models/compare.md?branch=release-1&evalSet=core&namespace=team-ns")
	if markdownResponse.Code != http.StatusOK || !strings.Contains(markdownResponse.Header().Get("Content-Type"), "text/markdown") {
		t.Fatalf("Markdown model compare status=%d contentType=%q", markdownResponse.Code, markdownResponse.Header().Get("Content-Type"))
	}
	for _, want := range []string{
		"# Model Comparison: google/gemini-3.8-flash vs google/gemini-3.7-flash", "- **EvalSet:** core",
		"- **Shared evals:** 4 (left-only: 1, right-only: 1)", "- **Mean pass rate:** 80.0% → 70.0% (−10.0 pp)",
		"- **Latency delta:** +25.0%", "| core/gamma |", "| core/beta |",
		"## Only in google/gemini-3.8-flash (1)", "## Only in google/gemini-3.7-flash (1)",
	} {
		if !strings.Contains(markdownResponse.Body.String(), want) {
			t.Errorf("Markdown model compare missing %q", want)
		}
	}

	// Single-model fallback returns 200 OK across HTML, JSON, and Markdown.
	if resp := get("/github.com/gke-labs/single-model/models/compare?namespace=team-ns"); resp.Code != http.StatusOK ||
		!strings.Contains(resp.Body.String(), "At least two tracked models are required") || !strings.Contains(resp.Body.String(), "core/smoke") ||
		!strings.Contains(resp.Body.String(), `<button type="button" class="copy-md-btn" data-markdown-url="/github.com/gke-labs/single-model/models/compare.md?left=google%2Fgemini-3.8-flash&amp;namespace=team-ns" aria-live="polite">Copy Markdown</button>`) {
		t.Fatalf("unexpected single-model HTML fallback: status=%d", resp.Code)
	}
	var singleView ModelCompareView
	if resp := get("/github.com/gke-labs/single-model/models/compare.json?namespace=team-ns"); resp.Code != http.StatusOK || json.Unmarshal(resp.Body.Bytes(), &singleView) != nil ||
		singleView.LeftModel != "google/gemini-3.8-flash" || singleView.RightModel != "" || len(singleView.Shared) != 0 || len(singleView.LeftOnly) != 1 {
		t.Fatalf("unexpected single-model JSON fallback: status=%d view=%+v", resp.Code, singleView)
	}
	if resp := get("/github.com/gke-labs/single-model/models/compare.md?namespace=team-ns"); resp.Code != http.StatusOK || !strings.Contains(resp.Body.String(), "# Model Comparison: google/gemini-3.8-flash vs —") {
		t.Fatalf("unexpected single-model Markdown fallback: status=%d", resp.Code)
	}
}
