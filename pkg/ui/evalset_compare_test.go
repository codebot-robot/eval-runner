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
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestMatchEvalSetIDs(t *testing.T) {
	pairs, leftOnly, rightOnly := matchEvalSetIDs(
		"kind-kube-agents",
		[]string{"shared/health", "kube-agents/chat-model-identity-truth", "kube-agents/pod-crashloop", "kube-agents/left-only", "a/dup", "b/dup"},
		"kind-kube-agents-session",
		[]string{"shared/health", "kube-agents-session/chat-model-identity-truth", "kube-agents-session/pod-crashloop", "kube-agents-session/right-only", "c/dup"},
	)
	wantPairs := []matchedEvalPair{
		{name: "chat-model-identity-truth", leftID: "kube-agents/chat-model-identity-truth", rightID: "kube-agents-session/chat-model-identity-truth"},
		{name: "pod-crashloop", leftID: "kube-agents/pod-crashloop", rightID: "kube-agents-session/pod-crashloop"},
		{name: "shared/health", leftID: "shared/health", rightID: "shared/health"},
	}
	if !reflect.DeepEqual(pairs, wantPairs) || !reflect.DeepEqual(leftOnly, []string{"a/dup", "b/dup", "kube-agents/left-only"}) || !reflect.DeepEqual(rightOnly, []string{"c/dup", "kube-agents-session/right-only"}) {
		t.Fatalf("matchEvalSetIDs = pairs:%+v leftOnly:%v rightOnly:%v", pairs, leftOnly, rightOnly)
	}

	// Nested common prefix matching must operate over remaining IDs even when an exact-match eval is present.
	nestedPairs, nestedLeft, nestedRight := matchEvalSetIDs(
		"platform",
		[]string{"shared/health", "team/platform/alpha", "team/platform/beta"},
		"session",
		[]string{"shared/health", "team/session/alpha", "team/session/beta"},
	)
	if len(nestedPairs) != 3 || nestedPairs[0].name != "alpha" || nestedPairs[1].name != "beta" || nestedPairs[2].name != "shared/health" || len(nestedLeft) != 0 || len(nestedRight) != 0 {
		t.Fatalf("nested prefix match with shared exact eval = %+v left=%v right=%v", nestedPairs, nestedLeft, nestedRight)
	}
}

func TestEvalSetCompareHTTPAndRegressions(t *testing.T) {
	olderTime := time.Date(2026, 12, 19, 10, 0, 0, 0, time.UTC)
	newerTime := olderTime.Add(24 * time.Hour)
	makeEval := func(runTime time.Time, id, evalSet string, samples, successes int, durationSeconds, costUSD float64) v1alpha1.EvalStatus {
		started := metav1.NewTime(runTime)
		finished := metav1.NewTime(runTime.Add(time.Duration(durationSeconds) * time.Second))
		return v1alpha1.EvalStatus{
			ID: id, EvalSet: evalSet, Phase: v1alpha1.EvalPhaseCompleted,
			Samples: samples, Successes: successes, StartedAt: &started, FinishedAt: &finished, CostUSD: floatPtr(costUSD),
		}
	}
	makeRun := func(name, repoURL, commit, branch string, runTime time.Time, evals []v1alpha1.EvalStatus) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "team-ns", CreationTimestamp: metav1.NewTime(runTime),
				Labels: map[string]string{consumer.LabelBranch: branch},
			},
			Spec:   v1alpha1.RunSpec{Model: "gemini-2.5-pro", Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: evals},
		}
	}

	// Older commit has high duration/cost and a passing score for a later-errored eval;
	// latest commit must determine score, error state, duration, and cost exclusively.
	repoURL := "https://github.com/gke-labs/kube-agents.git"
	olderRun := makeRun("base-0000111", repoURL, "0000111111111111", "release-1", olderTime, []v1alpha1.EvalStatus{
		makeEval(olderTime, "kube-agents/chat-model-identity-truth", "kind-kube-agents", 10, 5, 999, 9.99),
		makeEval(olderTime, "kube-agents/errored-latest", "kind-kube-agents", 10, 10, 10, 0.05),
		makeEval(olderTime, "kube-agents-session/errored-latest", "kind-kube-agents-session", 10, 10, 10, 0.05),
	})
	newerRun := makeRun("base-aaaa111", repoURL, "aaaa111111111111", "release-1", newerTime, []v1alpha1.EvalStatus{
		makeEval(newerTime, "kube-agents/chat-model-identity-truth", "kind-kube-agents", 10, 8, 40, 0.20),
		makeEval(newerTime, "kube-agents/pod-crashloop", "kind-kube-agents", 10, 6, 60, 0.30),
		{ID: "kube-agents/errored-latest", EvalSet: "kind-kube-agents", Phase: v1alpha1.EvalPhaseFailed, ErrorSamples: 1, Samples: 1},
		makeEval(newerTime, "kube-agents/only-platform(v2)", "kind-kube-agents", 10, 10, 20, 0.10),
		makeEval(newerTime, "kube-agents-session/chat-model-identity-truth", "kind-kube-agents-session", 10, 8, 50, 0.25),
		makeEval(newerTime, "kube-agents-session/pod-crashloop", "kind-kube-agents-session", 10, 9, 50, 0.35),
		makeEval(newerTime, "kube-agents-session/errored-latest", "kind-kube-agents-session", 10, 10, 15, 0.05),
		makeEval(newerTime, "kube-agents-session/only-session", "kind-kube-agents-session", 10, 5, 30, 0.15),
	})
	singleSetRun := makeRun("base-bbbb222", "https://github.com/gke-labs/single-set.git", "bbbb222222222222", "main", newerTime, []v1alpha1.EvalStatus{
		makeEval(newerTime, "core/smoke", "core", 10, 10, 10, 0.05),
	})

	server := NewServer(Config{
		Client:           fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(olderRun, newerRun, singleSetRun).Build(),
		DefaultNamespace: "eval-runner",
	})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	if response := get("/github.com/gke-labs/kube-agents?branch=release-1&model=gemini-2.5-pro&namespace=team-ns"); response.Code != http.StatusOK || !strings.Contains(response.Body.String(), "/github.com/gke-labs/kube-agents/evalsets/compare?") {
		t.Fatalf("expected compare evalSets link on multi-evalSet overview (status=%d)", response.Code)
	}
	if response := get("/github.com/gke-labs/single-set?namespace=team-ns"); response.Code != http.StatusOK || strings.Contains(response.Body.String(), "/evalsets/compare") {
		t.Fatalf("did not expect compare evalSets link on single-evalSet overview (status=%d)", response.Code)
	}

	query := "?left=kind-kube-agents&right=kind-kube-agents-session&branch=release-1&model=gemini-2.5-pro&namespace=team-ns"
	htmlResponse := get("/github.com/gke-labs/kube-agents/evalsets/compare" + query)
	htmlBody := htmlResponse.Body.String()
	if htmlResponse.Code != http.StatusOK {
		t.Fatalf("HTML compare status = %d", htmlResponse.Code)
	}
	wantCompareQuery := "?branch=release-1&amp;left=kind-kube-agents&amp;model=gemini-2.5-pro&amp;right=kind-kube-agents-session&amp;namespace=team-ns"
	wantCompareMarkdown := "/github.com/gke-labs/kube-agents/evalsets/compare.md" + wantCompareQuery
	wantCompareJSON := "/github.com/gke-labs/kube-agents/evalsets/compare.json" + wantCompareQuery
	for _, want := range []string{
		"EvalSet Comparison", "chat-model-identity-truth", "pod-crashloop", "&#43;30.0 pp", "0.0 pp", "Errored",
		"/github.com/gke-labs/kube-agents/eval/kube-agents/chat-model-identity-truth?",
		"/github.com/gke-labs/kube-agents/eval/kube-agents-session/chat-model-identity-truth?",
		"kube-agents/only-platform(v2)", "kube-agents-session/only-session",
		`<link rel="alternate" type="text/markdown" href="` + wantCompareMarkdown + `">`,
		`<link rel="alternate" type="application/json" href="` + wantCompareJSON + `">`,
		`<button type="button" class="copy-md-btn" data-markdown-url="` + wantCompareMarkdown + `" aria-live="polite">Copy Markdown</button>`,
		`document.querySelectorAll(".copy-md-btn[data-markdown-url]")`,
	} {
		if !strings.Contains(htmlBody, want) {
			t.Errorf("HTML compare missing %q", want)
		}
	}

	// JSON variant with ?model=all and omitted left/right defaults cleanly and uses latest-commit metrics only.
	jsonResponse := get("/github.com/gke-labs/kube-agents/evalsets/compare.json?branch=release-1&model=all&namespace=team-ns")
	var view EvalSetCompareView
	if jsonResponse.Code != http.StatusOK || !strings.Contains(jsonResponse.Header().Get("Content-Type"), "application/json") || json.Unmarshal(jsonResponse.Body.Bytes(), &view) != nil {
		t.Fatalf("JSON compare failed: status=%d contentType=%q", jsonResponse.Code, jsonResponse.Header().Get("Content-Type"))
	}
	if view.Model != "" || view.LeftEvalSet != "kind-kube-agents" || view.RightEvalSet != "kind-kube-agents-session" ||
		view.Summary.SharedCount != 3 || view.Summary.ScoredSharedCount != 2 || view.Summary.LeftOnlyCount != 1 || view.Summary.RightOnlyCount != 1 ||
		view.Summary.LeftMeanRateStr != "70.0%" || view.Summary.RightMeanRateStr != "85.0%" || view.Summary.MeanRateDelta.Text != "+15.0 pp" ||
		view.Summary.ParityCount != 1 || view.Summary.RightHigherCount != 1 || view.Summary.LeftHigherCount != 0 ||
		view.Summary.LatencyDelta.Text != "0.0%" || view.Summary.CostDelta.Text != "+$0.10 (+20.0%)" {
		t.Fatalf("unexpected compare JSON view: %+v", view)
	}
	// Verify latest-commit errored eval was marked Errored rather than falling back to older commit's 100% score.
	if lastRow := view.Shared[len(view.Shared)-1]; lastRow.Name != "errored-latest" || !lastRow.Left.IsErrored || lastRow.Left.Rate != nil || lastRow.Delta != nil {
		t.Fatalf("expected errored-latest to reflect latest-commit error, got %+v", lastRow)
	}

	// Markdown variant escapes parentheses in eval links and bounds large outputs.
	markdownResponse := get("/github.com/gke-labs/kube-agents/evalsets/compare.md" + query)
	markdownBody := markdownResponse.Body.String()
	if markdownResponse.Code != http.StatusOK || !strings.Contains(markdownResponse.Header().Get("Content-Type"), "text/markdown") {
		t.Fatalf("Markdown compare status=%d contentType=%q", markdownResponse.Code, markdownResponse.Header().Get("Content-Type"))
	}
	for _, want := range []string{
		"# EvalSet Comparison: kind-kube-agents vs kind-kube-agents-session",
		"- **Shared evals:** 3 (left-only: 1, right-only: 1)",
		"- **Mean pass rate:** 70.0% → 85.0% (+15.0 pp)",
		"| pod-crashloop |", "| chat-model-identity-truth |",
		"only-platform%28v2%29",
		"## Only in kind-kube-agents (1)", "## Only in kind-kube-agents-session (1)",
	} {
		if !strings.Contains(markdownBody, want) {
			t.Errorf("Markdown compare missing %q", want)
		}
	}

	// Direct RenderEvalSetCompareMarkdown escapes raw parentheses via markdownLink and bounds large output.
	escapedMarkdown := RenderEvalSetCompareMarkdown(EvalSetCompareView{
		Repo: RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}, Branch: "main",
		LeftEvalSet: "a", RightEvalSet: "b", HTMLURL: "/compare?left=a(1)", JSONLink: "/compare.json?left=a(1)",
		LeftOnly: []EvalSetCompareSide{{ID: "a/test(1)", EvalLink: "/eval/a/test(1)", ScoreStr: "100.0%"}},
	})
	if !strings.Contains(escapedMarkdown, "[HTML](/compare?left=a(1%29)") || !strings.Contains(escapedMarkdown, "(/eval/a/test(1%29)") {
		t.Fatalf("expected markdownLink escaping for parentheses, got:\n%s", escapedMarkdown)
	}
	hugeRows := make([]EvalSetCompareRow, 600)
	for index := range hugeRows {
		hugeRows[index] = EvalSetCompareRow{Name: strings.Repeat("x", 80), RateDelta: MetricDelta{Text: "0.0 pp"}, Left: EvalSetCompareSide{ScoreStr: "100.0%", DurationStr: "10s", CostStr: "$0.10"}, Right: EvalSetCompareSide{ScoreStr: "100.0%", DurationStr: "10s", CostStr: "$0.10"}}
	}
	if bounded := RenderEvalSetCompareMarkdown(EvalSetCompareView{Branch: "main", LeftEvalSet: "a", RightEvalSet: "b", Shared: hugeRows}); len(bounded) > maxSummaryMarkdownBytes || !strings.Contains(bounded, "truncated; see HTML view") {
		t.Fatalf("expected bounded markdown <= %d bytes, got %d", maxSummaryMarkdownBytes, len(bounded))
	}
}
