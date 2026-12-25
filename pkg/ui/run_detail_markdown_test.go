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

func TestRunDetailMarkdownEndpoints(t *testing.T) {
	repoRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42-bbbb222", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelTargetRepo: "gke-labs_eval-runner", consumer.LabelBranch: "main"}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "bbbb222222222222"}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted, Message: "completed with 1 error",
			Prebuilds: []v1alpha1.PrebuildStatus{{Name: "deps", Phase: v1alpha1.PrebuildPhaseFailed, Message: "pip | <install>\nfailed"}},
			Summary: &v1alpha1.RunSummary{
				Evals: "2/3", EvalsCompleted: 2, EvalsFailed: 1, EvalsTotal: 3, TotalSamples: 14,
				MeanSuccessRate: floatPtr(0.65), SuccessRateRange: &v1alpha1.ScoreRange{Min: 0.2, Max: 1.0},
				SuiteEstimate: &v1alpha1.SuiteEstimateStatus{Score: 0.85, ScoreCI: v1alpha1.ConfidenceInterval{Lower: 0.7, Upper: 0.95}, EvaluatedEvals: 2, TotalEvals: 4, IsSubset: true},
			},
			Evals: []v1alpha1.EvalStatus{
				{ID: "docs/passing", EvalSet: "docs", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 10, SuccessRate: floatPtr(1.0), CostUSD: floatPtr(0.10), Latency: &v1alpha1.EvalLatency{P50: 3.0, P95: 6.0}, LogPath: "gs://bucket/runs/bbbb222/docs-passing.eval"},
				{ID: "core/err|pipe", EvalSet: "core", Phase: v1alpha1.EvalPhaseFailed, Samples: 4, Successes: 1, SuccessRate: floatPtr(0.25), SuccessRateCI: &v1alpha1.ConfidenceInterval{Lower: 0.05, Upper: 0.7}, ErrorSamples: 2, ErrorSummary: "rate | <limited>\nretry", LogPath: "gs://bucket/runs/bbbb222/core-err.eval"},
			},
		},
	}
	legacyRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "legacy-run", Namespace: "eval-runner"}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhasePending}}
	server := NewServer(Config{Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(repoRun, legacyRun).Build(), DefaultNamespace: "eval-runner", ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()}})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	if redirect := get("/runs/eval-runner/pr-42-bbbb222.md?evalSet=core"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != "/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.md?evalSet=core" {
		t.Fatalf("legacy redirect = %d %q", redirect.Code, redirect.Header().Get("Location"))
	}

	response := get("/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.md")
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "text/markdown; charset=utf-8" || response.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("run .md: status=%d contentType=%q nosniff=%q", response.Code, response.Header().Get("Content-Type"), response.Header().Get("X-Content-Type-Options"))
	}
	body := response.Body.String()
	for _, want := range []string{
		"# pr-42-bbbb222", "- **Repository:** github.com/gke-labs/eval-runner", "- **Branch:** main", "- **Commit:** `bbbb222`",
		"- **Model:** google/gemini-2.5-pro", "- **Phase:** Completed", "- **Progress:** 2/3 evals (1 failed) · 14 samples",
		"- **Overall score:** **0.65** (range `[0.20, 1.00]`)", "- **Suite estimate:** **85.0%** (95% CI `[70.0%, 95.0%]`, 2 / 4 evals evaluated)",
		"- **Cost:** $0.1000", "- **Latency (p50/p95):** 3.00s / 6.00s", "- **Message:** completed with 1 error",
		"- **Sample errors:** 2 sample error(s) across 1 eval(s)", `- **Prebuilds:** deps (Failed: pip \| &lt;install&gt; failed)`,
		"[HTML](/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222) · [JSON](/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json)",
		`[core/err\|pipe](/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222/evals/core%2Ferr%7Cpipe/samples)`,
		`2 err: rate \| &lt;limited&gt; retry`, "[docs/passing](/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222/evals/docs%2Fpassing/samples)",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("run .md missing %q:\n%s", want, body)
		}
	}
	if attentionIndex, remainingIndex := strings.Index(body, "## Failing & Errored Evals"), strings.Index(body, "## Passing & Remaining Evals"); attentionIndex < 0 || attentionIndex >= remainingIndex {
		t.Errorf("expected Failing & Errored Evals before Passing & Remaining Evals:\n%s", body)
	}
	if filtered := get("/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.md?evalSet=docs"); filtered.Code != http.StatusOK || !strings.Contains(filtered.Body.String(), "- **EvalSet filter:** docs") ||
		!strings.Contains(filtered.Body.String(), "[HTML](/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222?evalSet=docs) · [JSON](/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json?evalSet=docs)") ||
		!strings.Contains(filtered.Body.String(), "docs/passing") || strings.Contains(filtered.Body.String(), "core/err") {
		t.Errorf("unexpected filtered run .md (status=%d):\n%s", filtered.Code, filtered.Body.String())
	}
	if legacy := get("/runs/eval-runner/legacy-run.md"); legacy.Code != http.StatusOK || !strings.Contains(legacy.Body.String(), "[HTML](/runs/eval-runner/legacy-run) · [JSON](/runs/eval-runner/legacy-run.json)") {
		t.Errorf("legacy run .md: status=%d body=%s", legacy.Code, legacy.Body.String())
	}
	if htmlResponse := get("/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222?evalSet=docs"); htmlResponse.Code != http.StatusOK ||
		!strings.Contains(htmlResponse.Body.String(), `<link rel="alternate" type="text/markdown" href="/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.md?evalSet=docs">`) ||
		!strings.Contains(htmlResponse.Body.String(), `<button type="button" class="copy-md-btn" data-markdown-url="/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.md?evalSet=docs" aria-live="polite">Copy Markdown</button>`) ||
		!strings.Contains(htmlResponse.Body.String(), `<a href="/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.md?evalSet=docs">Markdown</a> · <a href="/github.com/gke-labs/eval-runner/runs">← Back to Runs</a>`) ||
		!strings.Contains(htmlResponse.Body.String(), `document.querySelectorAll(".copy-md-btn[data-markdown-url]")`) {
		t.Errorf("run HTML missing markdown links or Copy Markdown button (status=%d)", htmlResponse.Code)
	}
	if jsonResponse := get("/github.com/gke-labs/eval-runner/runs/pr-42-bbbb222.json"); jsonResponse.Code != http.StatusOK ||
		strings.Contains(jsonResponse.Body.String(), `"MarkdownLink"`) || strings.Contains(jsonResponse.Body.String(), `"Branch"`) || strings.Contains(jsonResponse.Body.String(), `"Prebuilds"`) {
		t.Errorf("unexpected JSON leak: status=%d", jsonResponse.Code)
	}
	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/eval-runner/runs/.md", http.StatusBadRequest},
		{"/runs/eval-runner/.md", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/missing.md", http.StatusNotFound},
		{"/runs/eval-runner/missing.md", http.StatusNotFound},
		{"/github.com/other/repo/runs/pr-42-bbbb222.md", http.StatusNotFound},
	} {
		if got := get(check.path); got.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, got.Code, check.want)
		}
	}
}
