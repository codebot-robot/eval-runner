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
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/stats"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestSuiteOf(t *testing.T) {
	tests := []struct {
		taskID string
		want   string
	}{
		{"docs/readme_comprehension", "docs"},
		{"docs/a", "docs"},
		{"docs/b", "docs"},
		{"other/c", "other"},
		{"solo", "solo"},
		{"nested/path/task", "nested"},
		{"", ""},
	}
	for _, tc := range tests {
		got := SuiteOf(tc.taskID)
		if got != tc.want {
			t.Errorf("SuiteOf(%q) = %q, want %q", tc.taskID, got, tc.want)
		}
	}
}

func TestRepoOverview_SuiteGrouping(t *testing.T) {
	// Multi-suite repository exposes suite filter chips without forcing redundant suite wrapper rows.
	scheme := newTestScheme(t)
	now := time.Now()
	rate := 0.80

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-grouping-run",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "abcdef1",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "docs/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &rate},
				{ID: "docs/b", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &rate},
				{ID: "other/c", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &rate},
				{ID: "solo", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, SuccessRate: &rate},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	body := w.Body.String()

	// Verify suite filter chips render for all three suites when multiple suites exist.
	for _, suiteQuery := range []string{
		"/github.com/gke-labs/eval-runner?suite=docs",
		"/github.com/gke-labs/eval-runner?suite=other",
		"/github.com/gke-labs/eval-runner?suite=solo",
	} {
		if !strings.Contains(body, suiteQuery) {
			t.Errorf("expected body to contain suite filter link %q", suiteQuery)
		}
	}

	// Verify all four evals render as eval rows and link to their eval suite views (not Run pages).
	for _, evalID := range []string{"docs/a", "docs/b", "other/c", "solo"} {
		if !strings.Contains(body, evalID) {
			t.Errorf("expected body to contain eval %q", evalID)
		}
	}
	evalRowCount := strings.Count(body, `class="eval-row"`)
	if evalRowCount != 4 {
		t.Errorf("expected 4 eval rows, got %d", evalRowCount)
	}

	// Filtering by ?suite=docs narrows the table to the two docs evals.
	reqDocs := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?suite=docs", nil)
	wDocs := httptest.NewRecorder()
	server.ServeHTTP(wDocs, reqDocs)
	if wDocs.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for ?suite=docs, got %d", wDocs.Code)
	}
	docsBody := wDocs.Body.String()
	if strings.Count(docsBody, `class="eval-row"`) != 2 {
		t.Errorf("expected 2 eval rows for ?suite=docs, got %d", strings.Count(docsBody, `class="eval-row"`))
	}
	if !strings.Contains(docsBody, "docs/a") || !strings.Contains(docsBody, "docs/b") {
		t.Errorf("expected docs/a and docs/b in ?suite=docs body")
	}
	if strings.Contains(docsBody, "other/c") {
		t.Errorf("did not expect other/c in ?suite=docs body")
	}
}

func TestRepoOverview_StatisticsFixture(t *testing.T) {
	// Pinned statistics on a small fixture:
	// docs/a: 10 samples, 8 successes -> 80.0%
	// docs/b: 10 samples, 6 successes -> 60.0%
	// solo: 20 samples, 18 successes -> 90.0%
	// Overall pooled: 32/40 -> 80.0%
	scheme := newTestScheme(t)
	now := time.Now()

	rateA := 0.80
	rateB := 0.60
	rateSolo := 0.90

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-pinned-run",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.UTC().Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "c0ffee1",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "docs/a",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					Successes:   8,
					SuccessRate: &rateA,
				},
				{
					ID:          "docs/b",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					Successes:   6,
					SuccessRate: &rateB,
				},
				{
					ID:          "solo",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     20,
					Successes:   18,
					SuccessRate: &rateSolo,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	body := w.Body.String()

	estA := stats.PooledWilsonFromTotals(8, 10, 0.95)
	estB := stats.PooledWilsonFromTotals(6, 10, 0.95)
	estSolo := stats.PooledWilsonFromTotals(18, 20, 0.95)
	estOverall := stats.PooledWilsonFromTotals(32, 40, 0.95)

	// Overall hero score & 95% CI
	if !strings.Contains(body, formatScorePercent(estOverall.Point)) {
		t.Errorf("expected overall score %s in body", formatScorePercent(estOverall.Point))
	}
	if !strings.Contains(body, formatPercentCI(estOverall.CI)) {
		t.Errorf("expected overall CI %s in body", formatPercentCI(estOverall.CI))
	}

	// Per-eval scores & 95% CIs
	for _, check := range []struct {
		name string
		est  stats.Estimate
	}{
		{"docs/b", estB},
		{"docs/a", estA},
		{"solo", estSolo},
	} {
		scoreText := formatScorePercent(check.est.Point)
		ciText := formatPercentCI(check.est.CI)
		if !strings.Contains(body, scoreText) || !strings.Contains(body, ciText) {
			t.Errorf("expected eval %s score %s and CI %s in body", check.name, scoreText, ciText)
		}
	}

	// Default ordering must be lowest score first: docs/b (60%) < docs/a (80%) < solo (90%)
	tbodyStart := strings.Index(body, "<tbody>")
	if tbodyStart == -1 {
		t.Fatalf("expected <tbody> in overview body")
	}
	tableBody := body[tbodyStart:]
	idxB := strings.Index(tableBody, ">docs/b<")
	idxA := strings.Index(tableBody, ">docs/a<")
	idxSolo := strings.Index(tableBody, ">solo<")
	if idxB == -1 || idxA == -1 || idxSolo == -1 {
		t.Fatalf("expected all eval IDs in table body, indices: b=%d a=%d solo=%d", idxB, idxA, idxSolo)
	}
	if !(idxB < idxA && idxA < idxSolo) {
		t.Errorf("expected lowest-first order docs/b < docs/a < solo, got indices b=%d a=%d solo=%d", idxB, idxA, idxSolo)
	}
}

func TestRepoOverview_DistractorsExcluded(t *testing.T) {
	// Unit test: distractor Runs (other repository, other branch, candidate Runs) excluded
	scheme := newTestScheme(t)
	now := time.Now()
	rate := 0.85

	// Valid main-branch baseline run for target repository
	validRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-target-main",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "valid01",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "docs/valid_eval",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     100,
					Successes:   85,
					SuccessRate: &rate,
				},
			},
		},
	}

	// Distractor 1: other repository
	otherRepoRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-other-repo",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/foreign-org/foreign-repo.git",
				Commit: "other01",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "distractor/other_repo_eval",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					SuccessRate: &rate,
				},
			},
		},
	}

	// Distractor 2: other branch
	otherBranchRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-feature-branch",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "feature-xyz",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "dev01",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "distractor/dev_branch_eval",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					SuccessRate: &rate,
				},
			},
		},
	}

	// Distractor 3: candidate run (pr- prefix, not a base- run)
	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pr-42-cand",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "cand01",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "distractor/candidate_eval",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					SuccessRate: &rate,
				},
			},
		},
	}

	rateRunning := 0.10
	// Distractor 4: Running baseline run on a newer commit
	runningRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-running-main",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(1 * time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(1 * time.Hour).UTC().Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "running99",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "docs/valid_eval",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     100,
					Successes:   10,
					SuccessRate: &rateRunning,
				},
				{
					ID:    "docs/in_flight",
					Phase: v1alpha1.EvalPhaseRunning,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(validRun, otherRepoRun, otherBranchRun, candidateRun, runningRun).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	body := w.Body.String()

	// Target eval must be present with score from completed run (85.0%), not running run (10.0%)
	if !strings.Contains(body, "docs/valid_eval") {
		t.Errorf("expected docs/valid_eval in body")
	}
	if strings.Contains(body, "10.0%") {
		t.Errorf("running run partial score should not be used")
	}
	if !strings.Contains(body, "85.0%") {
		t.Errorf("expected score 85.0%% for docs/valid_eval")
	}

	// Headline commit must be valid01, not running99
	if strings.Contains(body, "running99") {
		t.Errorf("running run commit should not appear in headline")
	}
	if !strings.Contains(body, "valid01") {
		t.Errorf("expected valid01 in headline")
	}

	// Running baseline run on main should be reflected as an in-progress indicator
	if !strings.Contains(body, "1 run in progress") {
		t.Errorf("expected in-progress run indicator for active baseline run on main")
	}

	// Distractor evals must be excluded
	if strings.Contains(body, "distractor/other_repo_eval") {
		t.Errorf("distractor from other repository should not be rendered")
	}
	if strings.Contains(body, "distractor/dev_branch_eval") {
		t.Errorf("distractor from other branch should not be rendered")
	}
	if strings.Contains(body, "distractor/candidate_eval") {
		t.Errorf("distractor candidate run should not be rendered in evals table")
	}
	if strings.Contains(body, "docs/in_flight") {
		t.Errorf("in-flight eval should not be rendered")
	}

	// Bottom operational stat tiles should no longer be rendered on the overview body
	if strings.Contains(body, `class="meta-grid"`) {
		t.Errorf("did not expect bottom operational stat tiles on redesigned overview")
	}
}

func TestRepoOverview_DeltaSignAndInterval(t *testing.T) {
	// Unit test: delta sign and interval for improving and regressing evals and suites
	scheme := newTestScheme(t)
	now := time.Now()

	rateA1 := 0.50
	rateB1 := 0.80
	rateA2 := 0.80
	rateB2 := 0.40

	run1 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-commit-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-2 * time.Hour).UTC().Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "1111111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite-test/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 20, Successes: 10, SuccessRate: &rateA1},
				{ID: "suite-test/b", Phase: v1alpha1.EvalPhaseCompleted, Samples: 20, Successes: 16, SuccessRate: &rateB1},
			},
		},
	}

	run2 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-commit-2",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-1 * time.Hour).UTC().Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "2222222",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite-test/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 20, Successes: 16, SuccessRate: &rateA2},
				{ID: "suite-test/b", Phase: v1alpha1.EvalPhaseCompleted, Samples: 20, Successes: 8, SuccessRate: &rateB2},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run1, run2).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	body := w.Body.String()

	// Check eval a: delta = 0.80 - 0.50 = +30.0%, chip good
	estA2 := stats.PooledWilsonFromTotals(16, 20, 0.95)
	estA1 := stats.PooledWilsonFromTotals(10, 20, 0.95)
	deltaA := stats.DifferenceUnpaired(estA2, estA1, 0.95)
	formattedDeltaA := formatDeltaPercentCI(deltaA.Delta, deltaA.CI.Lower, deltaA.CI.Upper)
	if deltaA.Delta <= 0 {
		t.Errorf("expected positive delta for eval a, got %v", deltaA.Delta)
	}
	if !strings.Contains(body, "chip good") {
		t.Errorf("expected chip good for eval a in body")
	}
	htmlDeltaA := strings.ReplaceAll(formattedDeltaA, "+", "&#43;")
	if !strings.Contains(body, htmlDeltaA) && !strings.Contains(body, formattedDeltaA) {
		t.Errorf("expected delta %q or %q in body", formattedDeltaA, htmlDeltaA)
	}

	// Check eval b: delta = 0.40 - 0.80 = -40.0%, chip bad
	estB2 := stats.PooledWilsonFromTotals(8, 20, 0.95)
	estB1 := stats.PooledWilsonFromTotals(16, 20, 0.95)
	deltaB := stats.DifferenceUnpaired(estB2, estB1, 0.95)
	formattedDeltaB := formatDeltaPercentCI(deltaB.Delta, deltaB.CI.Lower, deltaB.CI.Upper)
	if deltaB.Delta >= 0 {
		t.Errorf("expected negative delta for eval b, got %v", deltaB.Delta)
	}
	if !strings.Contains(body, "chip bad") {
		t.Errorf("expected chip bad for eval b in body")
	}
	if !strings.Contains(body, formattedDeltaB) {
		t.Errorf("expected delta %q in body", formattedDeltaB)
	}
}

func TestRepoOverview_Sparkline_Ticks(t *testing.T) {
	// Unit test: sparkline with n=1 and n=0; tick marks count equals observation count.
	t.Run("n=0", func(t *testing.T) {
		spark := BuildSparklineSVG(nil)
		if spark.HasPoints {
			t.Errorf("expected HasPoints=false for n=0")
		}
		if len(spark.Ticks) != 0 {
			t.Errorf("expected 0 ticks for n=0, got %d", len(spark.Ticks))
		}
	})

	t.Run("n=1", func(t *testing.T) {
		rate := 0.75
		items := []SeriesItem{
			{
				CommitSHA:        "1111111",
				HasPoint:         true,
				SuccessRate:      &rate,
				ObservationCount: 1,
			},
		}
		spark := BuildSparklineSVG(items)
		if !spark.HasPoints {
			t.Fatalf("expected HasPoints=true for n=1")
		}
		if len(spark.Ticks) != 1 {
			t.Fatalf("expected 1 tick for n=1, got %d", len(spark.Ticks))
		}
		tick := spark.Ticks[0]
		if tick.X1 != 60.0 || tick.X2 != 60.0 {
			t.Errorf("expected centered tick at X=60.0, got X1=%v, X2=%v", tick.X1, tick.X2)
		}
		// Confirm no NaN
		if tick.Y1 != tick.Y1 || tick.Y2 != tick.Y2 {
			t.Errorf("tick coordinates contain NaN: Y1=%v, Y2=%v", tick.Y1, tick.Y2)
		}
	})

	t.Run("ObservationCountEqualsTickCount", func(t *testing.T) {
		// 3 commits with multiple observations: 2 at commit 1, 1 at commit 2, 3 at commit 3 = 6 observations total
		rate1 := 0.50
		rate2 := 0.60
		rate3 := 0.70
		items := []SeriesItem{
			{CommitSHA: "c1", HasPoint: true, SuccessRate: &rate1, ObservationCount: 2},
			{CommitSHA: "c2", HasPoint: true, SuccessRate: &rate2, ObservationCount: 1},
			{CommitSHA: "c3", HasPoint: true, SuccessRate: &rate3, ObservationCount: 3},
		}
		spark := BuildSparklineSVG(items)
		expectedTicks := 2 + 1 + 3
		if len(spark.Ticks) != expectedTicks {
			t.Errorf("expected %d ticks, got %d", expectedTicks, len(spark.Ticks))
		}
	})
}

func TestRepoOverview_EmptyState(t *testing.T) {
	scheme := newTestScheme(t)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	t.Run("DefaultBranchEmpty", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
		}

		body := w.Body.String()
		for _, expected := range []string{
			"empty-state",
			"kubectl apply",
			"No observations recorded on <code class=\"mono\">main</code>",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected empty state to contain %q, got body:\n%s", expected, body)
			}
		}
	})

	t.Run("NonMainBranchEmpty", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=feature-x", nil)
		w := httptest.NewRecorder()
		server.ServeHTTP(w, req)

		if w.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
		}

		body := w.Body.String()
		expected := "No observations recorded on <code class=\"mono\">feature-x</code>."
		if !strings.Contains(body, expected) {
			t.Errorf("expected %q in body, got:\n%s", expected, body)
		}
	})
}

func TestRepoOverview_CohortFilter(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now()

	rateNightly := 0.90
	ratePR := 0.40

	runNightly := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-nightly-run",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "1111111",
			},
			Cohort: "nightly",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "suite/task-nightly",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					SuccessRate: &rateNightly,
				},
			},
		},
	}

	runPR := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-pr-run",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-30 * time.Minute)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "2222222",
			},
			Cohort: "pr",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "suite/task-pr",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					SuccessRate: &ratePR,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runNightly, runPR).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?cohort=nightly", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	body := w.Body.String()
	if !strings.Contains(body, "suite/task-nightly") {
		t.Errorf("expected suite/task-nightly in body")
	}
	if strings.Contains(body, "suite/task-pr") {
		t.Errorf("did not expect suite/task-pr in body for cohort=nightly")
	}
}

func TestRepoOverview_NamespaceLinks(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now()
	rate := 0.88

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-custom-ns",
			Namespace:         "custom-ns",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "aaaa111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "custom/task",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					SuccessRate: &rate,
					LogPath:     "gs://bucket/runs/aaaa111/custom/task/transcript.json",
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner", ArtifactSink: sink})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?namespace=custom-ns", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}

	body := w.Body.String()
	for _, expected := range []string{
		"namespace: custom-ns",
		"/github.com/gke-labs/eval-runner/eval/custom/task?namespace=custom-ns",
		"/github.com/gke-labs/eval-runner/runs?namespace=custom-ns",
		"/github.com/gke-labs/eval-runner/pulls?namespace=custom-ns",
		"/github.com/gke-labs/eval-runner/comparisons?namespace=custom-ns",
		"/github.com/gke-labs/eval-runner/series?namespace=custom-ns",
		`name="namespace" value="custom-ns"`,
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("expected body to contain %q, body:\n%s", expected, body)
		}
	}
	if strings.Contains(body, "/runs/base-custom-ns") {
		t.Errorf("did not expect direct Run link on eval overview row, body:\n%s", body)
	}
}

func TestRepoOverview_HeadTopUpObservationCount2(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add v1alpha1 scheme: %v", err)
	}

	run1 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-c0ffee1",
			Namespace: "eval-runner",
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/target-repo": "github.com_gke-labs_eval-runner",
				"evalrunner.gke-labs.dev/repo":        "github.com_gke-labs_eval-runner",
				"evalrunner.gke-labs.dev/branch":      "main",
				"evalrunner.gke-labs.dev/head-sha":    "c0ffee1",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": "2026-10-30T20:00:00Z",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner",
				Commit: "c0ffee1",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:        "eval/docs",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   8,
					Successes: 6,
				},
			},
		},
	}

	run2 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-c0ffee1-2",
			Namespace: "eval-runner",
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/target-repo": "github.com_gke-labs_eval-runner",
				"evalrunner.gke-labs.dev/repo":        "github.com_gke-labs_eval-runner",
				"evalrunner.gke-labs.dev/branch":      "main",
				"evalrunner.gke-labs.dev/head-sha":    "c0ffee1",
				"evalrunner.gke-labs.dev/topup":       "2",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": "2026-10-30T20:00:00Z",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner",
				Commit: "c0ffee1",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:        "eval/docs",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   8,
					Successes: 7,
				},
			},
		},
	}

	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	obs := buildRepoObservations([]v1alpha1.Run{*run1, *run2}, ref, "main", "", "", false)
	sparklines := obs.EvalSparklineItems("eval/docs", obs.Commits)
	if len(sparklines) != 1 {
		t.Fatalf("expected 1 commit sparkline item, got %d", len(sparklines))
	}
	if sparklines[0].ObservationCount != 2 {
		t.Errorf("expected ObservationCount=2, got %d", sparklines[0].ObservationCount)
	}
	if sparklines[0].SuccessRate == nil {
		t.Fatalf("expected SuccessRate to be set")
	}
	expectedRate := 13.0 / 16.0
	if fmt.Sprintf("%.2f", *sparklines[0].SuccessRate) != fmt.Sprintf("%.2f", expectedRate) {
		t.Errorf("expected pooled success rate %.2f, got %.2f", expectedRate, *sparklines[0].SuccessRate)
	}

	// Also verify HTTP response renders pooled percentage (13/16 = 81.2%)
	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run1, run2).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=main", nil)
	w := httptest.NewRecorder()
	server.ServeHTTP(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", w.Code, w.Body.String())
	}
	body := w.Body.String()
	if !strings.Contains(body, "81.2%") {
		t.Errorf("expected body to contain pooled score 81.2%%, body:\n%s", body)
	}
}

func TestRepoOverview_MeanScoreAndStatusBuckets(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	meanPartial := 0.75
	meanFailing := 0.25
	meanPassing := 1.0

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-meanscore",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "aaaa111111111111111111111111111111111111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				// Continuous MeanScore 0.75 with 0/1 strict passes must render as 75.0% (Partial), not 0.0% (Failing)
				{
					ID:        "kube-agents/partial-credit",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   1,
					Successes: 0,
					MeanScore: &meanPartial,
				},
				// Continuous MeanScore 0.25 with 0/1 passes -> 25.0% (Failing)
				{
					ID:        "kube-agents/low-credit",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   1,
					Successes: 0,
					MeanScore: &meanFailing,
				},
				// Continuous MeanScore 1.0 -> 100.0% (Passing)
				{
					ID:        "kube-agents/full-credit",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   1,
					Successes: 1,
					MeanScore: &meanPassing,
				},
				// Nil MeanScore falls back to Successes/Samples = 1/1 = 100.0% (Passing)
				{
					ID:        "kube-agents/binary-pass",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   1,
					Successes: 1,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	// Overall pooled score: (0.75 + 0.25 + 1.0 + 1.0) / 4 = 3.0 / 4 = 75.0%
	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()

	if !strings.Contains(body, "75.0%") {
		t.Errorf("expected MeanScore 75.0%% in overview body")
	}
	if !strings.Contains(body, "25.0%") {
		t.Errorf("expected MeanScore 25.0%% in overview body")
	}
	if !strings.Contains(body, "100.0%") {
		t.Errorf("expected 100.0%% in overview body")
	}

	// Default order: low-credit (25%) < partial-credit (75%) < binary-pass (100%) < full-credit (100%)
	indexLow := strings.Index(body, ">kube-agents/low-credit<")
	indexPartial := strings.Index(body, ">kube-agents/partial-credit<")
	indexBinary := strings.Index(body, ">kube-agents/binary-pass<")
	indexFull := strings.Index(body, ">kube-agents/full-credit<")
	if !(indexLow < indexPartial && indexPartial < indexBinary && indexBinary < indexFull) {
		t.Errorf("expected lowest-first order low < partial < binary < full, got %d, %d, %d, %d",
			indexLow, indexPartial, indexBinary, indexFull)
	}

	// Single-prefix repo (all kube-agents/*) must NOT render a redundant Suite filter row
	if strings.Contains(body, "?suite=") {
		t.Errorf("did not expect suite filter chips when all evals share one suite prefix")
	}

	// Verify status bucket filtering routes partial-credit to ?status=partial (not failing)
	cases := []struct {
		status  string
		want    []string
		notWant []string
	}{
		{
			status:  "failing",
			want:    []string{"kube-agents/low-credit"},
			notWant: []string{"kube-agents/partial-credit", "kube-agents/full-credit", "kube-agents/binary-pass"},
		},
		{
			status:  "partial",
			want:    []string{"kube-agents/partial-credit"},
			notWant: []string{"kube-agents/low-credit", "kube-agents/full-credit", "kube-agents/binary-pass"},
		},
		{
			status:  "passing",
			want:    []string{"kube-agents/full-credit", "kube-agents/binary-pass"},
			notWant: []string{"kube-agents/low-credit", "kube-agents/partial-credit"},
		},
	}

	for _, testCase := range cases {
		t.Run("status="+testCase.status, func(t *testing.T) {
			filterReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?status="+testCase.status, nil)
			filterRecorder := httptest.NewRecorder()
			server.ServeHTTP(filterRecorder, filterReq)
			if filterRecorder.Code != http.StatusOK {
				t.Fatalf("expected 200 OK, got %d", filterRecorder.Code)
			}
			filterBody := filterRecorder.Body.String()
			for _, evalID := range testCase.want {
				if !strings.Contains(filterBody, ">"+evalID+"<") {
					t.Errorf("expected %q in ?status=%s body", evalID, testCase.status)
				}
			}
			for _, evalID := range testCase.notWant {
				if strings.Contains(filterBody, ">"+evalID+"<") {
					t.Errorf("did not expect %q in ?status=%s body", evalID, testCase.status)
				}
			}
		})
	}
}

func TestRepoOverview_ErroredEvals(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-errored",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "bbbb222222222222222222222222222222222222",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:        "kube-agents/healthy-eval",
					EvalSet:   "kind-kube-agents",
					Phase:     v1alpha1.EvalPhaseCompleted,
					Samples:   10,
					Successes: 8,
				},
				{
					ID:      "kube-agents/crashed-eval",
					EvalSet: "kind-kube-agents",
					Phase:   v1alpha1.EvalPhaseFailed,
					Samples: 0,
					Message: "sandbox timed out",
				},
				{
					ID:           "kube-agents/all-samples-errored",
					EvalSet:      "gcp-fleet-noop",
					Phase:        v1alpha1.EvalPhaseCompleted,
					Samples:      2,
					Successes:    0,
					ErrorSamples: 2,
					ErrorSummary: "model backend returned 503",
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	// Unfiltered overview shows errored evals at the top under default score_asc and overall score reflects scored eval (80.0%)
	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()

	if !strings.Contains(body, "80.0%") {
		t.Errorf("expected overall score 80.0%% unaffected by unscored errored evals")
	}
	if !strings.Contains(body, "?status=errored") {
		t.Errorf("expected Errored status filter pill when errored evals are present")
	}
	if !strings.Contains(body, "sandbox timed out") || !strings.Contains(body, "model backend returned 503") {
		t.Errorf("expected error details rendered for errored evals")
	}

	// Filtering to ?status=errored returns only the two errored evals
	errReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?status=errored", nil)
	errRecorder := httptest.NewRecorder()
	server.ServeHTTP(errRecorder, errReq)
	if errRecorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for ?status=errored, got %d", errRecorder.Code)
	}
	errBody := errRecorder.Body.String()
	if strings.Count(errBody, `class="eval-row"`) != 2 {
		t.Errorf("expected 2 errored eval rows, got %d", strings.Count(errBody, `class="eval-row"`))
	}
	if strings.Contains(errBody, ">kube-agents/healthy-eval<") {
		t.Errorf("did not expect healthy-eval when filtering to ?status=errored")
	}
}

func TestRepoOverview_SortOrders(t *testing.T) {
	scheme := newTestScheme(t)
	t1 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	t2 := time.Date(2026, 12, 8, 11, 0, 0, 0, time.UTC)

	run1 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-sort-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(t1),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": t1.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111111"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "kube-agents/alpha", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9}, // 90% -> 50% (-40% regression)
				{ID: "kube-agents/beta", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 2},  // 20% -> 20% (0% delta)
				{ID: "kube-agents/gamma", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 5}, // 50% -> 100% (+50% improvement)
			},
		},
	}

	run2 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-sort-2",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(t2),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": t2.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222222"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "kube-agents/alpha", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 5},  // 50%
				{ID: "kube-agents/beta", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 2},   // 20%
				{ID: "kube-agents/gamma", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 10}, // 100%
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run1, run2).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	cases := []struct {
		name      string
		query     string
		wantOrder []string
	}{
		{
			name:      "default_score_asc",
			query:     "",
			wantOrder: []string{"kube-agents/beta", "kube-agents/alpha", "kube-agents/gamma"},
		},
		{
			name:      "score_desc",
			query:     "?sort=score_desc",
			wantOrder: []string{"kube-agents/gamma", "kube-agents/alpha", "kube-agents/beta"},
		},
		{
			name:      "name",
			query:     "?sort=name",
			wantOrder: []string{"kube-agents/alpha", "kube-agents/beta", "kube-agents/gamma"},
		},
		{
			name:      "delta_regressions_first",
			query:     "?sort=delta",
			wantOrder: []string{"kube-agents/alpha", "kube-agents/beta", "kube-agents/gamma"},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner"+testCase.query, nil)
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, req)
			if recorder.Code != http.StatusOK {
				t.Fatalf("expected 200 OK, got %d", recorder.Code)
			}
			body := recorder.Body.String()

			previousIndex := -1
			for _, evalID := range testCase.wantOrder {
				idx := strings.Index(body, ">"+evalID+"<")
				if idx == -1 {
					t.Fatalf("expected eval %q in response", evalID)
				}
				if idx <= previousIndex {
					t.Errorf("sort %s: expected %q after previous eval, order violated (idx=%d <= prev=%d)", testCase.name, evalID, idx, previousIndex)
				}
				previousIndex = idx
			}
		})
	}
}

func TestRepoOverview_EvalSetSearchAndQueryPreservation(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	mainRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-run",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(now),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "main111"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "kube-agents/main-only", EvalSet: "kind-kube-agents", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9},
			},
		},
	}

	releaseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-release-run",
			Namespace:         "team-ns",
			CreationTimestamp: metav1.NewTime(now),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "release-1"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "rel2222"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "kube-agents/fleet-upgrade", EvalSet: "gcp-fleet-noop", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 3},
				{ID: "kube-agents/fleet-scale", EvalSet: "gcp-fleet-noop", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 7},
				{ID: "kube-agents/tofu-plan", EvalSet: "gcp-fleet-tofu", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 10},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(mainRun, releaseRun).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	// Query with branch, namespace, evalSet, and search q
	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=release-1&namespace=team-ns&evalSet=gcp-fleet-noop&q=UPGRADE&sort=name", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()

	// Only kube-agents/fleet-upgrade should match evalSet=gcp-fleet-noop + case-insensitive q=UPGRADE
	if !strings.Contains(body, ">kube-agents/fleet-upgrade<") {
		t.Errorf("expected matching eval kube-agents/fleet-upgrade in body")
	}
	for _, excluded := range []string{"kube-agents/fleet-scale", "kube-agents/tofu-plan", "kube-agents/main-only"} {
		if strings.Contains(body, ">"+excluded+"<") {
			t.Errorf("did not expect %q in filtered table", excluded)
		}
	}

	// EvalSet chips should render with counts & scores for release-1
	if !strings.Contains(body, "gcp-fleet-noop") || !strings.Contains(body, "gcp-fleet-tofu") {
		t.Errorf("expected evalSet filter chips in body")
	}

	// Branch switcher must render both branches and preserve namespace
	if !strings.Contains(body, "branch=main") || !strings.Contains(body, "branch=release-1") {
		t.Errorf("expected branch switcher links for main and release-1")
	}

	// Hidden inputs in the search form must preserve branch, namespace, evalSet, and sort
	for _, expectedInput := range []string{
		`name="namespace" value="team-ns"`,
		`name="branch" value="release-1"`,
		`name="evalSet" value="gcp-fleet-noop"`,
		`name="sort" value="name"`,
	} {
		if !strings.Contains(body, expectedInput) {
			t.Errorf("expected search form hidden input %q to preserve query state", expectedInput)
		}
	}

	// Filter/sort links must preserve branch and namespace
	if !strings.Contains(body, "branch=release-1") || !strings.Contains(body, "namespace=team-ns") {
		t.Errorf("expected links to preserve branch=release-1 and namespace=team-ns")
	}

	// Non-matching search renders zero eval rows with Reset filters link preserving branch & namespace
	emptyReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=release-1&namespace=team-ns&q=does-not-exist", nil)
	emptyRecorder := httptest.NewRecorder()
	server.ServeHTTP(emptyRecorder, emptyReq)
	if emptyRecorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK for non-matching filter, got %d", emptyRecorder.Code)
	}
	emptyBody := emptyRecorder.Body.String()
	if rowCount := strings.Count(emptyBody, `class="eval-row"`); rowCount != 0 {
		t.Errorf("expected 0 eval rows for non-matching search, got %d", rowCount)
	}
	if !strings.Contains(emptyBody, "/github.com/gke-labs/eval-runner?branch=release-1&amp;namespace=team-ns") {
		t.Errorf("expected Reset filters link to preserve branch and namespace, got:\n%s", emptyBody)
	}
}

func TestRepoOverview_DurationDisplay(t *testing.T) {
	scheme := newTestScheme(t)
	start := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	finishA := start.Add(2*time.Minute + 45*time.Second)
	finishB := start.Add(45 * time.Second)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-duration",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(start),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": start.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Model: "gemini-2.5-pro",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "dur1111"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:         "kube-agents/slow-eval",
					Phase:      v1alpha1.EvalPhaseCompleted,
					Samples:    1,
					Successes:  0,
					StartedAt:  &metav1.Time{Time: start},
					FinishedAt: &metav1.Time{Time: finishA},
				},
				{
					ID:         "kube-agents/fast-eval",
					Phase:      v1alpha1.EvalPhaseCompleted,
					Samples:    1,
					Successes:  1,
					StartedAt:  &metav1.Time{Time: start},
					FinishedAt: &metav1.Time{Time: finishB},
				},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: cl, DefaultNamespace: "eval-runner"})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()

	if !strings.Contains(body, "2m 45s") {
		t.Errorf("expected formatted duration 2m 45s in overview body")
	}
	if !strings.Contains(body, "45s") {
		t.Errorf("expected formatted duration 45s in overview body")
	}
}

func TestResolveRepoBranch(t *testing.T) {
	targetRepo := RepoRef{Host: "github.com", Owner: "justinsb", Name: "kube-agents"}
	baseTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	makeBaselineRun := func(name, repoURL, branch string, phase v1alpha1.RunPhase, commitTime, creationTime time.Time) v1alpha1.Run {
		annotations := map[string]string{}
		if !commitTime.IsZero() {
			annotations["evalrunner.gke-labs.dev/commit-time"] = commitTime.UTC().Format(time.RFC3339)
		}
		return v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(creationTime),
				Labels: map[string]string{
					"evalrunner.gke-labs.dev/branch": branch,
				},
				Annotations: annotations,
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "abcdef1"},
			},
			Status: v1alpha1.RunStatus{Phase: phase},
		}
	}

	t.Run("EmptyRepoFallsBackToMain", func(t *testing.T) {
		branch, availableBranches := resolveRepoBranch(nil, targetRepo, "")
		if branch != "main" {
			t.Errorf("branch = %q, want %q", branch, "main")
		}
		if len(availableBranches) != 0 {
			t.Errorf("availableBranches = %v, want empty", availableBranches)
		}
	})

	t.Run("NonMainOnlySelectsNewestBaselineBranchByCommitTime", func(t *testing.T) {
		runs := []v1alpha1.Run{
			makeBaselineRun("base-older-commit", "https://github.com/justinsb/kube-agents.git", "older-evals", v1alpha1.RunPhaseCompleted, baseTime, baseTime.Add(2*time.Hour)),
			makeBaselineRun("base-newer-commit", "https://github.com/justinsb/kube-agents.git", "rebased-evals", v1alpha1.RunPhaseCompleted, baseTime.Add(time.Hour), baseTime.Add(time.Hour)),
			makeBaselineRun("pr-99-cand", "https://github.com/justinsb/kube-agents.git", "main", v1alpha1.RunPhaseCompleted, baseTime.Add(3*time.Hour), baseTime.Add(3*time.Hour)),
			makeBaselineRun("base-other-repo", "https://github.com/other/repo.git", "main", v1alpha1.RunPhaseCompleted, baseTime.Add(3*time.Hour), baseTime.Add(3*time.Hour)),
		}

		branch, availableBranches := resolveRepoBranch(runs, targetRepo, "")
		if branch != "rebased-evals" {
			t.Errorf("branch = %q, want %q", branch, "rebased-evals")
		}
		wantBranches := []string{"rebased-evals", "older-evals"}
		if fmt.Sprint(availableBranches) != fmt.Sprint(wantBranches) {
			t.Errorf("availableBranches = %v, want %v", availableBranches, wantBranches)
		}
	})

	t.Run("FallsBackToCreationTimestampWhenCommitTimeMissing", func(t *testing.T) {
		runs := []v1alpha1.Run{
			makeBaselineRun("base-alpha", "https://github.com/justinsb/kube-agents.git", "alpha", v1alpha1.RunPhaseCompleted, time.Time{}, baseTime),
			makeBaselineRun("base-beta", "https://github.com/justinsb/kube-agents.git", "beta", v1alpha1.RunPhaseFailed, time.Time{}, baseTime.Add(time.Hour)),
		}

		branch, availableBranches := resolveRepoBranch(runs, targetRepo, "")
		if branch != "beta" {
			t.Errorf("branch = %q, want %q", branch, "beta")
		}
		wantBranches := []string{"beta", "alpha"}
		if fmt.Sprint(availableBranches) != fmt.Sprint(wantBranches) {
			t.Errorf("availableBranches = %v, want %v", availableBranches, wantBranches)
		}
	})

	t.Run("PrefersMainWhenMainHasBaselineRuns", func(t *testing.T) {
		runs := []v1alpha1.Run{
			makeBaselineRun("base-main", "https://github.com/justinsb/kube-agents.git", "main", v1alpha1.RunPhaseCompleted, baseTime, baseTime),
			makeBaselineRun("base-rebased", "https://github.com/justinsb/kube-agents.git", "rebased-evals", v1alpha1.RunPhaseCompleted, baseTime.Add(2*time.Hour), baseTime.Add(2*time.Hour)),
		}

		branch, availableBranches := resolveRepoBranch(runs, targetRepo, "")
		if branch != "main" {
			t.Errorf("branch = %q, want %q", branch, "main")
		}
		wantBranches := []string{"main", "rebased-evals"}
		if fmt.Sprint(availableBranches) != fmt.Sprint(wantBranches) {
			t.Errorf("availableBranches = %v, want %v", availableBranches, wantBranches)
		}
	})

	t.Run("ExplicitBranchOverridesAutoSelection", func(t *testing.T) {
		runs := []v1alpha1.Run{
			makeBaselineRun("base-main", "https://github.com/justinsb/kube-agents.git", "main", v1alpha1.RunPhaseCompleted, baseTime, baseTime),
			makeBaselineRun("base-rebased", "https://github.com/justinsb/kube-agents.git", "rebased-evals", v1alpha1.RunPhaseCompleted, baseTime.Add(time.Hour), baseTime.Add(time.Hour)),
		}

		branch, availableBranches := resolveRepoBranch(runs, targetRepo, "rebased-evals")
		if branch != "rebased-evals" {
			t.Errorf("branch = %q, want %q", branch, "rebased-evals")
		}
		if len(availableBranches) != 2 {
			t.Errorf("availableBranches = %v, want 2 branches", availableBranches)
		}
	})

	t.Run("FirstRunningBaselineRunOnNonMainBranch", func(t *testing.T) {
		runs := []v1alpha1.Run{
			makeBaselineRun("base-running", "https://github.com/justinsb/kube-agents.git", "rebased-evals", v1alpha1.RunPhaseRunning, baseTime, baseTime),
		}

		branch, availableBranches := resolveRepoBranch(runs, targetRepo, "")
		if branch != "rebased-evals" {
			t.Errorf("branch = %q, want %q", branch, "rebased-evals")
		}
		if len(availableBranches) != 0 {
			t.Errorf("availableBranches = %v, want empty when no completed/failed runs exist", availableBranches)
		}
	})
}

func TestRepoOverview_BranchResolutionAndSelector(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	rateMain := 0.90
	rateRebased := 0.70

	runRebased := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-rebased-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "rebased-evals",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/justinsb/kube-agents.git",
				Commit: "bbbb222",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "agent/rebased-eval", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 7, SuccessRate: &rateRebased},
			},
		},
	}

	runMain := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-time.Hour).Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/justinsb/kube-agents.git",
				Commit: "aaaa111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "agent/main-eval", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, SuccessRate: &rateMain},
			},
		},
	}

	t.Run("NonMainOnlyRepoResolvesActiveBranchAutomatically", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runRebased).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if strings.Contains(body, "No observations recorded") {
			t.Errorf("expected non-empty overview for non-main-only repo, got empty state")
		}
		for _, expected := range []string{
			"rebased-evals",
			"agent/rebased-eval",
			"70.0%",
			`/github.com/justinsb/kube-agents/eval/agent/rebased-eval?branch=rebased-evals`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q", expected)
			}
		}
		if strings.Contains(body, `class="branch-switcher"`) {
			t.Errorf("did not expect multi-branch selector for single-branch repo")
		}
	})

	t.Run("MultiBranchRepoDefaultsToMainWithBranchSelectorAndSupportsOverride", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runMain, runRebased).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		defaultRequest := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents", nil)
		defaultRecorder := httptest.NewRecorder()
		server.ServeHTTP(defaultRecorder, defaultRequest)

		if defaultRecorder.Code != http.StatusOK {
			t.Fatalf("default status = %d, want 200", defaultRecorder.Code)
		}
		defaultBody := defaultRecorder.Body.String()
		for _, expected := range []string{
			"agent/main-eval",
			"90.0%",
			`/github.com/justinsb/kube-agents?branch=main`,
			`/github.com/justinsb/kube-agents?branch=rebased-evals`,
			`href="/github.com/justinsb/kube-agents/eval/agent/main-eval"`,
		} {
			if !strings.Contains(defaultBody, expected) {
				t.Errorf("expected default multi-branch overview to contain %q", expected)
			}
		}
		if strings.Contains(defaultBody, "agent/rebased-eval") {
			t.Errorf("did not expect rebased-evals eval on default main view")
		}

		overrideRequest := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents?branch=rebased-evals", nil)
		overrideRecorder := httptest.NewRecorder()
		server.ServeHTTP(overrideRecorder, overrideRequest)

		if overrideRecorder.Code != http.StatusOK {
			t.Fatalf("override status = %d, want 200", overrideRecorder.Code)
		}
		overrideBody := overrideRecorder.Body.String()
		for _, expected := range []string{
			"agent/rebased-eval",
			"70.0%",
			`/github.com/justinsb/kube-agents/eval/agent/rebased-eval?branch=rebased-evals`,
		} {
			if !strings.Contains(overrideBody, expected) {
				t.Errorf("expected explicit branch overview to contain %q", expected)
			}
		}
		if strings.Contains(overrideBody, "agent/main-eval") {
			t.Errorf("did not expect main eval when ?branch=rebased-evals is requested")
		}
	})
}

func TestRepoOverview_InProgressRunsIndicator(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	rateCompleted := 0.80

	completedMainRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-completed",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/justinsb/kube-agents.git", Commit: "1111111"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "agent/eval-1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 8, SuccessRate: &rateCompleted},
			},
		},
	}

	runningMainRun1 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-running-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/justinsb/kube-agents.git", Commit: "2222222"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	runningMainRun2 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-running-2",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(time.Minute)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/justinsb/kube-agents.git", Commit: "3333333"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	runningCandidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "pr-12-running",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/justinsb/kube-agents.git", Commit: "4444444"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	runningOtherBranchRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-rebased-running",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "rebased-evals",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/justinsb/kube-agents.git", Commit: "5555555"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	t.Run("SingleRunningBaselineRunLinksToRun", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(completedMainRun, runningMainRun1, runningCandidateRun, runningOtherBranchRun).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		if !strings.Contains(body, `href="/github.com/justinsb/kube-agents/runs/base-main-running-1"`) {
			t.Errorf("expected link to single running baseline Run in header")
		}
		if !strings.Contains(body, "1 run in progress") {
			t.Errorf("expected '1 run in progress' pill in header")
		}
	})

	t.Run("MultipleRunningBaselineRunsLinkToRunsList", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(completedMainRun, runningMainRun1, runningMainRun2).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		if !strings.Contains(body, "2 runs in progress") {
			t.Errorf("expected '2 runs in progress' pill in header")
		}
		if !strings.Contains(body, `href="/github.com/justinsb/kube-agents/runs" class="chip pending"`) {
			t.Errorf("expected multiple running baseline Runs pill to link to /runs")
		}
	})

	t.Run("FirstRunningBaselineRunOnNonMainBranchEmptyState", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runningOtherBranchRun).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`No observations recorded on <code class="mono">rebased-evals</code>`,
			`href="/github.com/justinsb/kube-agents/runs/base-rebased-running"`,
			"1 run in progress",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q", expected)
			}
		}
	})

	t.Run("NoIndicatorForCandidateOrOtherBranchRunningRunsOnly", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(completedMainRun, runningCandidateRun, runningOtherBranchRun).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/justinsb/kube-agents", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		if strings.Contains(recorder.Body.String(), "in progress") {
			t.Errorf("did not expect in-progress indicator when active branch has no running baseline Runs")
		}
	})
}

func TestRepoOverview_CostStatsAndGracefulDegradation(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	rateHigh := 0.85
	rateLow := 0.40
	costAlphaRun1 := 0.02
	costAlphaRun2 := 0.06
	costBetaSmall := 0.0042
	costErrored := 0.018
	run1Total := 0.0242
	otherBranchCost := 9.99

	runOlder := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-1111111",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-2 * time.Hour).Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111111"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase:   v1alpha1.RunPhaseCompleted,
			CostUSD: &run1Total,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "triage/alpha",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     4,
					Successes:   3,
					SuccessRate: &rateHigh,
					CostUSD:     &costAlphaRun1,
					CostSource:  v1alpha1.CostSourceConfigMap,
				},
				{
					ID:          "triage/beta-cheap",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     4,
					Successes:   2,
					SuccessRate: &rateLow,
					CostUSD:     &costBetaSmall,
					CostSource:  v1alpha1.CostSourceConfigMap,
				},
			},
		},
	}

	// Second run omits Run.Status.CostUSD to verify fallback sum from EvalStatus.CostUSD
	// and mixes default pricing provenance with an unpriced eval and a priced errored eval.
	runNewer := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-main-2222222",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Hour)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "main",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-1 * time.Hour).Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222222"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "triage/alpha",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     4,
					Successes:   3,
					SuccessRate: &rateHigh,
					CostUSD:     &costAlphaRun2,
					CostSource:  v1alpha1.CostSourceDefault,
				},
				{
					ID:    "triage/beta-cheap",
					Phase: v1alpha1.EvalPhaseSkipped,
				},
				{
					ID:          "triage/unpriced",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     4,
					Successes:   4,
					SuccessRate: &rateHigh,
				},
				{
					ID:         "triage/errored",
					Phase:      v1alpha1.EvalPhaseFailed,
					Samples:    0,
					Message:    "sandbox crashed",
					CostUSD:    &costErrored,
					CostSource: v1alpha1.CostSourceDefault,
				},
			},
		},
	}

	// Other-branch run must not pollute main's spend summary.
	runOtherBranch := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-feature-3333333",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-30 * time.Minute)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "feature",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-30 * time.Minute).Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "3333333"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase:   v1alpha1.RunPhaseCompleted,
			CostUSD: &otherBranchCost,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "triage/other",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   2,
					SuccessRate: &rateHigh,
					CostUSD:     &otherBranchCost,
					CostSource:  v1alpha1.CostSourceConfigMap,
				},
			},
		},
	}

	t.Run("SurfacesOverviewSpendAndPerEvalMedianCost", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runOlder, runNewer, runOtherBranch).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=main", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()

		// Overview spend: 0.0242 + (0.06 + 0.018) = 0.1022 -> $0.10 across 2 runs.
		// Per-eval costs: alpha median(0.02, 0.06) = $0.04; beta-cheap = $0.0042; errored = $0.02.
		for _, expected := range []string{
			`>$0.10</strong> spent (2 runs)`,
			`title="Recorded spend across 2 baseline runs on main (default prices)"`,
			`Cost</th>`,
			`title="Median cost across 2 executions (default prices)">$0.04</td>`,
			`title="configmap prices">$0.0042</td>`,
			`title="default prices">$0.02</td>`,
			`>—</td>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected overview body to contain %q, got:\n%s", expected, body)
			}
		}
		if strings.Contains(body, "$9.99") {
			t.Errorf("did not expect other-branch spend $9.99 on main overview")
		}
	})

	t.Run("DegradesGracefullyWhenNoCostRecorded", func(t *testing.T) {
		unpricedRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "base-main-unpriced",
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(now),
				Labels: map[string]string{
					"evalrunner.gke-labs.dev/branch": "main",
				},
				Annotations: map[string]string{
					"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339),
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "4444444"},
				Model: "custom/unpriced-model",
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{
						ID:          "triage/unpriced-only",
						Phase:       v1alpha1.EvalPhaseCompleted,
						Samples:     4,
						Successes:   3,
						SuccessRate: &rateHigh,
					},
				},
			},
		}

		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(unpricedRun).Build()
		server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, unexpected := range []string{
			`Cost</th>`,
			`spent (`,
		} {
			if strings.Contains(body, unexpected) {
				t.Errorf("did not expect unpriced overview body to contain %q", unexpected)
			}
		}
	})
}

func TestRepoOverview_MultiModelCompareAndFilter(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	rate90 := 0.90
	rate50 := 0.50
	rate30 := 0.30
	rate80 := 0.80
	flashEvalACost := 0.04
	neonEvalACost := 0.02

	flashRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-flash-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-5 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Model: "gemini-3.8-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "aaaa1111bbbb2222"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/eval-a", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, SuccessRate: &rate90, CostUSD: &flashEvalACost, CostSource: v1alpha1.CostSourceConfigMap},
				{ID: "suite/eval-b", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 5, SuccessRate: &rate50},
				{ID: "suite/only-flash", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 8, SuccessRate: &rate80},
			},
		},
	}

	neonRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-neon-1",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-5 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Model: "neon",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "aaaa1111bbbb2222"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/eval-a", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 3, SuccessRate: &rate30, CostUSD: &neonEvalACost, CostSource: v1alpha1.CostSourceDefault},
				{ID: "suite/eval-b", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 5, SuccessRate: &rate50},
				{ID: "suite/errored-on-neon", EvalSet: "core", Phase: v1alpha1.EvalPhaseFailed, Samples: 2, ErrorSamples: 2, ErrorSummary: "quota exceeded"},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(flashRun, neonRun).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	t.Run("DefaultCompareViewNeverPoolsAcrossModels", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if strings.Contains(body, "ZgotmplZ") {
			t.Fatalf("unexpected ZgotmplZ in multi-model overview HTML")
		}
		// Must NOT pool eval-a (90% and 30%) into a 60.0% score cell (+60.0% appears only as the pairwise delta).
		if strings.Contains(body, `>60.0%<`) {
			t.Errorf("expected multi-model overview not to silently pool eval-a across models into 60.0%%")
		}
		for _, expected := range []string{
			"Model Comparison",
			"Compare models",
			"gemini-3.8-flash",
			"neon",
			"73.3%", // gemini-3.8-flash overall: (9+5+8)/30
			"40.0%", // neon overall: (3+5)/20
			"90.0%", // eval-a on flash
			"30.0%", // eval-a on neon
			"$0.06", // combined hero spend ($0.04 + $0.015 = $0.055 -> $0.06)
			"spent (2 runs)",
			"$0.04", // flash spend & eval-a cost
			"$0.02", // neon spend & eval-a cost ($0.015 -> $0.02)
			"gemini-3.8-flash − neon",
			"Largest gap",
			"Errored",
			`href="/github.com/gke-labs/eval-runner?model=gemini-3.8-flash"`,
			`href="/github.com/gke-labs/eval-runner?model=neon"`,
			`href="/github.com/gke-labs/eval-runner/eval/suite/eval-a?model=gemini-3.8-flash"`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected compare overview to contain %q", expected)
			}
		}
	})

	t.Run("SortByLargestGapOrdersBiggestDifferenceFirst", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?sort=delta", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		indexEvalA := strings.Index(body, `>suite/eval-a<`)
		indexEvalB := strings.Index(body, `>suite/eval-b<`)
		if indexEvalA < 0 || indexEvalB < 0 || indexEvalA > indexEvalB {
			t.Errorf("expected suite/eval-a (60pp gap) before suite/eval-b (0pp gap), indices: eval-a=%d eval-b=%d", indexEvalA, indexEvalB)
		}
	})

	t.Run("SingleModelFilterScopesScoresAndLinks", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?model=neon", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			"Estimated Overall Score",
			"model: neon",
			"40.0%",
			"30.0%",
			"$0.02",
			"spent (1 run)",
			"Cost</th>",
			"Compare models",
			`<input type="hidden" name="model" value="neon">`,
			`href="/github.com/gke-labs/eval-runner/eval/suite/eval-a?model=neon"`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected model=neon overview to contain %q", expected)
			}
		}
		// Should not include flash-only eval or flash's 90.0% score in the eval table.
		if strings.Contains(body, "suite/only-flash") {
			t.Errorf("did not expect flash-only eval when filtered to model=neon")
		}
	})

	t.Run("UnknownModelFilterShowsEmptyStateWithModelSwitcher", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?model=missing-model", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`No observations recorded for model <code class="mono">missing-model</code>`,
			"Compare models",
			"gemini-3.8-flash",
			"neon",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected unknown-model empty state to contain %q", expected)
			}
		}
	})

	t.Run("ThreeModelsRendersAllColumnsWithoutPairDelta", func(t *testing.T) {
		rate70 := 0.70
		thirdRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "base-pro-1",
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Minute)),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-5 * time.Minute).Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Model: "gemini-3.8-pro",
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "aaaa1111bbbb2222"},
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{ID: "suite/eval-a", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 7, SuccessRate: &rate70},
				},
			},
		}
		threeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(flashRun, neonRun, thirdRun).Build()
		threeServer := NewServer(Config{Client: threeClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?sort=delta", nil)
		recorder := httptest.NewRecorder()
		threeServer.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			"gemini-3.8-pro",
			"gemini-3.8-flash",
			"neon",
			"70.0%",
			"90.0%",
			"30.0%",
			`class="sort-option active">Lowest score</a>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected 3-model compare view to contain %q", expected)
			}
		}
		if strings.Contains(body, "Largest gap") {
			t.Errorf("did not expect pairwise Largest gap sort option when comparing 3 models")
		}
	})
}

func TestRepoOverview_PerModelCostEfficiencyAndScoreVsCost(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	floatPtr := func(value float64) *float64 { return &value }
	evalStart := metav1.NewTime(now.Add(-20 * time.Second))
	evalEndShort := metav1.NewTime(now.Add(-12 * time.Second)) // 8s
	evalEndLong := metav1.NewTime(now.Add(-8 * time.Second))   // 12s

	// Model A (gemini-4): 2 runs with per-eval CostUSD and Latency.P50.
	// Total spend = $0.60 across 2 runs ($0.30/run), 3 costed evals ($0.20/eval),
	// pass sum = 0.9 + 0.9 + 0.9 = 2.7 -> cost/pass = 0.60/2.7 = $0.22.
	// Median p50 latency across (20s, 30s, 40s) = 30s.
	gemini4Run1 := v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: "base-gemini4-1", Namespace: "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-2 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{Model: "gemini-4", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111aaaa"}},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted, CostUSD: floatPtr(0.30),
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, CostUSD: floatPtr(0.30), CostSource: v1alpha1.CostSourceDefault, Latency: &v1alpha1.EvalLatency{P50: 20}},
			},
		},
	}
	gemini4Run2 := v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: "base-gemini4-2", Namespace: "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Hour)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-1 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{Model: "gemini-4", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222bbbb"}},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted, CostUSD: floatPtr(0.30),
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, CostUSD: floatPtr(0.20), CostSource: v1alpha1.CostSourceDefault, Latency: &v1alpha1.EvalLatency{P50: 30}},
				{ID: "suite/b", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, CostUSD: floatPtr(0.10), CostSource: v1alpha1.CostSourceDefault, Latency: &v1alpha1.EvalLatency{P50: 40}},
			},
		},
	}

	// Model B (gemini-3.8-flash): run-level CostUSD fallback (no EvalStatus.CostUSD) and wall-clock duration fallback.
	// Total spend = $0.10 across 1 run ($0.10/run), 2 evals ($0.05/eval), pass sum = 1.6 -> cost/pass = $0.06.
	// Median duration across (8s, 12s) = 10s.
	flashRun := v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: "base-flash-1", Namespace: "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-30 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-30 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{Model: "gemini-3.8-flash", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222bbbb"}},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted, CostUSD: floatPtr(0.10),
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 8, StartedAt: &evalStart, FinishedAt: &evalEndShort},
				{ID: "suite/b", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 8, StartedAt: &evalStart, FinishedAt: &evalEndLong},
			},
		},
	}

	// Model C (zero-pass-model): costed but 0 passes -> CostPerPass omitted safely.
	zeroPassRun := v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: "base-zero-1", Namespace: "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-45 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-45 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{Model: "zero-pass-model", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222bbbb"}},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 0, CostUSD: floatPtr(0.08)},
			},
		},
	}

	obs := buildRepoObservations([]v1alpha1.Run{gemini4Run1, gemini4Run2, flashRun, zeroPassRun}, ref, "main", "", "", false)
	view := buildRepoOverviewView(obs, "eval-runner", repoOverviewQueryParams{Sort: EvalSortScoreAsc})

	if !view.IsModelComparison || !view.HasModelCost || !view.HasModelLatency {
		t.Fatalf("expected comparison view with cost and latency, got compare=%v cost=%v latency=%v",
			view.IsModelComparison, view.HasModelCost, view.HasModelLatency)
	}

	byModel := make(map[string]RepoOverviewModelSummary, len(view.ModelSummaries))
	for _, summary := range view.ModelSummaries {
		byModel[summary.Model] = summary
	}

	g4 := byModel["gemini-4"]
	if !g4.HasCost || g4.CostStr != "$0.60" || g4.CostRunsCount != 2 || g4.AverageRunCostStr != "$0.30" ||
		g4.AverageEvalCostStr != "$0.20" || g4.CostPerPassStr != "$0.22" || g4.MedianLatencyStr != "30s" ||
		!g4.IsTopScore || g4.IsBestValue || g4.CostBarPercent != 100.0 {
		t.Errorf("unexpected gemini-4 summary: %+v", g4)
	}

	flash := byModel["gemini-3.8-flash"]
	if !flash.HasCost || flash.CostStr != "$0.10" || flash.CostRunsCount != 1 || flash.AverageRunCostStr != "$0.10" ||
		flash.AverageEvalCostStr != "$0.05" || flash.CostPerPassStr != "$0.06" || flash.MedianLatencyStr != "10s" ||
		flash.IsTopScore || !flash.IsBestValue || math.Abs(flash.CostBarPercent-25.0) > 1e-6 {
		t.Errorf("unexpected gemini-3.8-flash summary: %+v", flash)
	}

	zero := byModel["zero-pass-model"]
	if !zero.HasCost || !zero.HasAverageEvalCost || zero.HasCostPerPass || zero.HasMedianLatency || zero.IsBestValue {
		t.Errorf("expected zero-pass-model to omit cost/pass and latency safely, got %+v", zero)
	}

	// Single-model focus also surfaces efficiency metrics on the hero view.
	singleView := buildRepoOverviewView(obs, "eval-runner", repoOverviewQueryParams{Model: "gemini-4", Sort: EvalSortScoreAsc})
	if singleView.IsModelComparison || singleView.AverageRunCostStr != "$0.30" || singleView.AverageEvalCostStr != "$0.20" ||
		singleView.CostPerPassStr != "$0.22" || singleView.MedianLatencyStr != "30s" {
		t.Errorf("unexpected single-model efficiency: avgRun=%q avgEval=%q costPerPass=%q latency=%q",
			singleView.AverageRunCostStr, singleView.AverageEvalCostStr, singleView.CostPerPassStr, singleView.MedianLatencyStr)
	}

	// Verify both comparison and single-model templates render cleanly.
	for name, renderedView := range map[string]RepoOverviewView{"compare": view, "single": singleView} {
		var rendered strings.Builder
		if err := tmplRepoOverview.Execute(&rendered, renderedView); err != nil {
			t.Fatalf("failed rendering %s overview template: %v", name, err)
		}
		if strings.Contains(rendered.String(), "ZgotmplZ") {
			t.Errorf("unexpected ZgotmplZ in rendered %s overview", name)
		}
	}
}

func TestBranchSeriesAndObservationsExcludePRRuns(t *testing.T) {
	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	repoURL := "https://github.com/gke-labs/eval-runner.git"
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	costBaseline, costPR := 0.20, 9.99

	makeRun := func(name, branch, prNumber, model, commit string, phase v1alpha1.RunPhase, costUSD *float64, evals []v1alpha1.EvalStatus) v1alpha1.Run {
		labels := map[string]string{consumer.LabelBranch: branch}
		if prNumber != "" {
			labels[consumer.LabelPR] = prNumber
		}
		return v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(now),
				Labels:            labels,
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: commit},
				Model: model,
			},
			Status: v1alpha1.RunStatus{Phase: phase, CostUSD: costUSD, Evals: evals},
		}
	}

	baselineRun := makeRun("base-main-1", "main", "", "gemini-4", "aaaa111111111111111111111111111111111111", v1alpha1.RunPhaseCompleted, &costBaseline, []v1alpha1.EvalStatus{
		{ID: "suite/eval-a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, CostUSD: &costBaseline},
	})
	prMainRun := makeRun("base-pr-42-main", "main", "42", "pr-only-model", "bbbb222222222222222222222222222222222222", v1alpha1.RunPhaseCompleted, &costPR, []v1alpha1.EvalStatus{
		{ID: "suite/eval-a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 1, CostUSD: &costPR},
		{ID: "prsuite/eval-pr", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 1, CostUSD: &costPR},
	})
	prBranchRun := makeRun("base-pr-43-feature", "pr-feature", "43", "pr-branch-model", "cccc333333333333333333333333333333333333", v1alpha1.RunPhaseCompleted, &costPR, []v1alpha1.EvalStatus{
		{ID: "prsuite/eval-branch", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 1},
	})
	prRunningRun := makeRun("base-pr-44-running", "main", "44", "gemini-4", "dddd444444444444444444444444444444444444", v1alpha1.RunPhaseRunning, nil, nil)

	runs := []v1alpha1.Run{baselineRun, prMainRun, prBranchRun, prRunningRun}
	observations := buildRepoObservations(runs, ref, "", "", "", false)

	if observations.TotalRuns != 1 || len(observations.RepoRuns) != 1 || len(observations.MatchedSeries) != 1 {
		t.Fatalf("expected 1 baseline run in observations, got total=%d repo=%d series=%d",
			observations.TotalRuns, len(observations.RepoRuns), len(observations.MatchedSeries))
	}
	if !slices.Equal(observations.AvailableBranches, []string{"main"}) {
		t.Errorf("AvailableBranches = %v, want [main]", observations.AvailableBranches)
	}
	if !slices.Equal(observations.AvailableModels, []string{"gemini-4"}) {
		t.Errorf("AvailableModels = %v, want [gemini-4]", observations.AvailableModels)
	}
	if len(observations.InProgressRuns) != 0 {
		t.Errorf("expected no in-progress baseline runs, got %d", len(observations.InProgressRuns))
	}
	if !slices.Equal(observations.AllEvalIDs, []string{"suite/eval-a"}) || !slices.Equal(observations.SortedSuites, []string{"suite"}) {
		t.Errorf("unexpected evals=%v suites=%v", observations.AllEvalIDs, observations.SortedSuites)
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithLists(&v1alpha1.RunList{Items: runs}).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	checkHTTP := func(path string, wantStatus int, wantContains, wantAbsent []string) {
		t.Helper()
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != wantStatus {
			t.Fatalf("GET %s: status = %d, want %d", path, recorder.Code, wantStatus)
		}
		body := recorder.Body.String()
		for _, expected := range wantContains {
			if !strings.Contains(body, expected) {
				t.Errorf("GET %s: expected body to contain %q", path, expected)
			}
		}
		for _, forbidden := range wantAbsent {
			if strings.Contains(body, forbidden) {
				t.Errorf("GET %s: expected body not to contain %q", path, forbidden)
			}
		}
	}

	checkHTTP("/github.com/gke-labs/eval-runner", http.StatusOK,
		[]string{"90.0%", "$0.20", "suite/eval-a"},
		[]string{"pr-only-model", "pr-feature", "prsuite/eval-pr", "base-pr-44-running", "$9.99", "$10.19"},
	)
	checkHTTP("/github.com/gke-labs/eval-runner/evals/suite", http.StatusOK, []string{"aaaa111", "0.90"}, []string{"bbbb222", "pr-only-model"})
	checkHTTP("/github.com/gke-labs/eval-runner/evals/prsuite", http.StatusNotFound, nil, nil)
	checkHTTP("/github.com/gke-labs/eval-runner/eval/suite/eval-a", http.StatusOK,
		[]string{"base-main-1", "0.90", "$0.20", "Recent PR Runs", "base-pr-42-main", "bbbb222"},
		[]string{"$10.19", "0.50"},
	)
	checkHTTP("/github.com/gke-labs/eval-runner/eval/prsuite/eval-pr", http.StatusOK,
		[]string{"No baseline executions on main yet", "Recent PR Runs", "base-pr-42-main"},
		[]string{"Recent Executions"},
	)
	checkHTTP("/series", http.StatusOK, []string{"main"}, []string{"pr-feature"})
	checkHTTP("/github.com/gke-labs/eval-runner/series/main", http.StatusOK, []string{"base-main-1"}, []string{"base-pr-42-main", "base-pr-44-running"})
	checkHTTP("/github.com/gke-labs/eval-runner/series/pr-feature", http.StatusNotFound, nil, nil)
	checkHTTP("/github.com/gke-labs/eval-runner/badge.json", http.StatusOK, []string{`"message":"90%`}, nil)
}

func TestExtractEvalObservationCounts_UnstartedDeadlineCutoff(t *testing.T) {
	startedAt := metav1.NewTime(time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC))

	tests := []struct {
		name        string
		evalStatus  v1alpha1.EvalStatus
		wantScored  bool
		wantErrored bool
	}{
		{
			name: "skipped unstarted deadline cutoff is ignored",
			evalStatus: v1alpha1.EvalStatus{
				ID:      "suite/unstarted-skipped",
				Phase:   v1alpha1.EvalPhaseSkipped,
				Message: "cut off by Run execution deadline (not started)",
			},
			wantScored:  false,
			wantErrored: false,
		},
		{
			name: "historical failed unstarted deadline cutoff is ignored",
			evalStatus: v1alpha1.EvalStatus{
				ID:      "suite/unstarted-historical",
				Phase:   v1alpha1.EvalPhaseFailed,
				Message: "cut off by Run execution deadline (not started)",
			},
			wantScored:  false,
			wantErrored: false,
		},
		{
			name: "started mid-execution deadline cutoff remains errored",
			evalStatus: v1alpha1.EvalStatus{
				ID:        "suite/running-cutoff",
				Phase:     v1alpha1.EvalPhaseFailed,
				StartedAt: &startedAt,
				Message:   "cut off by Run execution deadline after running for 3m0s",
			},
			wantScored:  false,
			wantErrored: true,
		},
		{
			name: "failed eval with other message and nil StartedAt remains errored",
			evalStatus: v1alpha1.EvalStatus{
				ID:      "suite/start-failed",
				Phase:   v1alpha1.EvalPhaseFailed,
				Message: "sandbox timed out",
			},
			wantScored:  false,
			wantErrored: true,
		},
		{
			name: "failed eval with StartedAt set is not ignored even with unstarted message",
			evalStatus: v1alpha1.EvalStatus{
				ID:        "suite/started-unexpected",
				Phase:     v1alpha1.EvalPhaseFailed,
				StartedAt: &startedAt,
				Message:   "cut off by Run execution deadline (not started)",
			},
			wantScored:  false,
			wantErrored: true,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			_, _, _, scored, errored := extractEvalObservationCounts(testCase.evalStatus)
			if scored != testCase.wantScored || errored != testCase.wantErrored {
				t.Errorf("extractEvalObservationCounts() = (scored=%v, errored=%v), want (scored=%v, errored=%v)",
					scored, errored, testCase.wantScored, testCase.wantErrored)
			}
		})
	}
}

func TestRepoOverview_UnstartedDeadlineCutoffPreservesPreviousScore(t *testing.T) {
	commit1Time := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	commit2Time := time.Date(2026, 12, 24, 11, 0, 0, 0, time.UTC)
	runningStartedAt := metav1.NewTime(commit2Time.Add(2 * time.Minute))

	runs := []v1alpha1.Run{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "base-main-1",
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(commit1Time),
				Labels:            map[string]string{consumer.LabelBranch: "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": commit1Time.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111111"},
				Model: "gemini-4",
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{ID: "suite/unstarted-skipped", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 8},
					{ID: "suite/unstarted-historical", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9},
					{ID: "suite/running-cutoff", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 7},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "base-main-2",
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(commit2Time),
				Labels:            map[string]string{consumer.LabelBranch: "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": commit2Time.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222222"},
				Model: "gemini-4",
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseFailed,
				Evals: []v1alpha1.EvalStatus{
					{ID: "suite/unstarted-skipped", Phase: v1alpha1.EvalPhaseSkipped, Message: "cut off by Run execution deadline (not started)"},
					{ID: "suite/unstarted-historical", Phase: v1alpha1.EvalPhaseFailed, Message: "cut off by Run execution deadline (not started)"},
					{ID: "suite/running-cutoff", Phase: v1alpha1.EvalPhaseFailed, StartedAt: &runningStartedAt, Message: "cut off by Run execution deadline after running for 3m0s"},
				},
			},
		},
	}

	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	observations := buildRepoObservations(runs, ref, "main", "", "", false)

	for _, evalID := range []string{"suite/unstarted-skipped", "suite/unstarted-historical"} {
		if len(observations.ErrorsByCommit[evalID]) != 0 {
			t.Errorf("expected no ErrorsByCommit for %s, got %+v", evalID, observations.ErrorsByCommit[evalID])
		}
		if got := observations.LatestAttemptCommit[evalID]; got != "1111111" {
			t.Errorf("LatestAttemptCommit[%s] = %q, want %q", evalID, got, "1111111")
		}
	}
	if len(observations.ErrorsByCommit["suite/running-cutoff"]["2222222"]) != 1 {
		t.Fatalf("expected running-cutoff error observation at commit 2222222, got %+v", observations.ErrorsByCommit["suite/running-cutoff"])
	}
	if got := observations.LatestAttemptCommit["suite/running-cutoff"]; got != "2222222" {
		t.Errorf("LatestAttemptCommit[suite/running-cutoff] = %q, want %q", got, "2222222")
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithLists(&v1alpha1.RunList{Items: runs}).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	overviewRecorder := httptest.NewRecorder()
	server.ServeHTTP(overviewRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil))
	if overviewRecorder.Code != http.StatusOK {
		t.Fatalf("GET /: status = %d, want 200", overviewRecorder.Code)
	}
	overviewBody := overviewRecorder.Body.String()
	for _, expected := range []string{"suite/unstarted-skipped", "suite/unstarted-historical", "80.0%", "90.0%"} {
		if !strings.Contains(overviewBody, expected) {
			t.Errorf("GET /: expected body to contain %q", expected)
		}
	}

	errRecorder := httptest.NewRecorder()
	server.ServeHTTP(errRecorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?status=errored", nil))
	if errRecorder.Code != http.StatusOK {
		t.Fatalf("GET ?status=errored: status = %d, want 200", errRecorder.Code)
	}
	errBody := errRecorder.Body.String()
	if strings.Count(errBody, `class="eval-row"`) != 1 {
		t.Errorf("expected 1 errored eval row, got %d", strings.Count(errBody, `class="eval-row"`))
	}
	if !strings.Contains(errBody, "suite/running-cutoff") {
		t.Errorf("expected suite/running-cutoff in errored view")
	}
	if strings.Contains(errBody, "suite/unstarted-skipped") || strings.Contains(errBody, "suite/unstarted-historical") {
		t.Errorf("did not expect unstarted deadline-cutoff evals in errored view")
	}
}

func TestRepoOverviewJSONEndpoint(t *testing.T) {
	floatPtr := func(value float64) *float64 { return &value }
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	repoURL := "https://github.com/gke-labs/kube-agents.git"
	dottedRepoURL := "https://github.com/gke-labs/k8s.io.git"

	runs := []v1alpha1.Run{
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "base-main-pro", Namespace: "eval-runner",
				CreationTimestamp: metav1.NewTime(now),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{Model: "gemini-2.5-pro", Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "aaaa111111111111"}},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{ID: "docs/passing", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4, SuccessRate: floatPtr(1.0)},
					{ID: "docs/partial", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 3, SuccessRate: floatPtr(0.75)},
					{ID: "ops/failing", EvalSet: "ops", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 1, SuccessRate: floatPtr(0.25)},
					{ID: "ops/errored", EvalSet: "ops", Phase: v1alpha1.EvalPhaseFailed, Message: "sandbox OOM"},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "base-main-flash", Namespace: "eval-runner",
				CreationTimestamp: metav1.NewTime(now),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{Model: "gemini-2.5-flash", Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "aaaa111111111111"}},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{ID: "docs/passing", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4, SuccessRate: floatPtr(1.0)},
					{ID: "ops/failing", EvalSet: "ops", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 0, SuccessRate: floatPtr(0.0)},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "base-main-running", Namespace: "eval-runner",
				CreationTimestamp: metav1.NewTime(now.Add(time.Minute)),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			},
			Spec:   v1alpha1.RunSpec{Model: "gemini-2.5-pro", Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "bbbb222222222222"}},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "base-release-team-a", Namespace: "team-a",
				CreationTimestamp: metav1.NewTime(now),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "release"},
			},
			Spec: v1alpha1.RunSpec{Model: "gemini-2.5-pro", Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "cccc333333333333"}},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{ID: "docs/broken-link", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 1, SuccessRate: floatPtr(0.25)},
					{ID: "docs/ok", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4, SuccessRate: floatPtr(1.0)},
				},
			},
		},
		{
			ObjectMeta: metav1.ObjectMeta{
				Name: "base-dotted-main", Namespace: "eval-runner",
				CreationTimestamp: metav1.NewTime(now),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			},
			Spec: v1alpha1.RunSpec{Model: "gemini-2.5-pro", Repo: v1alpha1.RepoSpec{URL: dottedRepoURL, Commit: "dddd444444444444"}},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{ID: "core/check", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4, SuccessRate: floatPtr(1.0)},
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithLists(&v1alpha1.RunList{Items: runs}).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	// HTML advertises alternate links, visible Markdown link, and Copy Markdown button preserving query parameters.
	htmlResp := get("/github.com/gke-labs/kube-agents?model=gemini-2.5-pro")
	wantTag := `<link rel="alternate" type="application/json" href="/github.com/gke-labs/kube-agents.json?model=gemini-2.5-pro">`
	wantMarkdownTag := `<link rel="alternate" type="text/markdown" href="/github.com/gke-labs/kube-agents.md?model=gemini-2.5-pro">`
	wantCopyButton := `<button type="button" class="copy-md-btn" data-markdown-url="/github.com/gke-labs/kube-agents.md?model=gemini-2.5-pro" aria-live="polite">Copy Markdown</button>`
	if htmlResp.Code != http.StatusOK || !strings.Contains(htmlResp.Body.String(), wantTag) || !strings.Contains(htmlResp.Body.String(), wantMarkdownTag) ||
		!strings.Contains(htmlResp.Body.String(), wantCopyButton) ||
		!strings.Contains(htmlResp.Body.String(), `<a href="/github.com/gke-labs/kube-agents.md?model=gemini-2.5-pro" style="color:var(--muted)">Markdown</a>`) ||
		!strings.Contains(htmlResp.Body.String(), `document.querySelectorAll(".copy-md-btn[data-markdown-url]")`) {
		t.Fatalf("GET HTML status=%d missing alternate links or Copy Markdown button", htmlResp.Code)
	}

	// Single-model .json returns clean RepoOverviewView JSON without HTML/SVG fields.
	jsonResp := get("/github.com/gke-labs/kube-agents.json?model=gemini-2.5-pro")
	rawJSON := jsonResp.Body.String()
	var view RepoOverviewView
	if jsonResp.Code != http.StatusOK || jsonResp.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
		jsonResp.Header().Get("X-Content-Type-Options") != "nosniff" || strings.Contains(rawJSON, "<") ||
		json.Unmarshal(jsonResp.Body.Bytes(), &view) != nil {
		t.Fatalf("overview JSON failed: status=%d ct=%q body=%s", jsonResp.Code, jsonResp.Header().Get("Content-Type"), rawJSON)
	}
	for _, forbidden := range []string{`"ActiveTab"`, `"OverallSparkline"`, `"Sparkline"`, `"ScoreClass"`, `"StatusPills"`, `"JSONLink"`, `"MarkdownLink"`, `"FailingBarPercent"`} {
		if strings.Contains(rawJSON, forbidden) {
			t.Errorf("HTML-only field %s leaked into JSON: %s", forbidden, rawJSON)
		}
	}
	if view.Repo.Name != "kube-agents" || view.Branch != "main" || view.Model != "gemini-2.5-pro" ||
		view.TrackedEvalsCount != 4 || view.PassingCount != 1 || view.PartialCount != 1 ||
		view.FailingCount != 1 || view.ErroredCount != 1 || view.InProgressRunsCount != 1 || len(view.Evals) != 4 {
		t.Fatalf("unexpected overview JSON view: %+v", view)
	}

	// Query-param filtering works on .json (including non-default namespace).
	filterQuery := "?branch=release&model=gemini-2.5-pro&evalSet=core&suite=docs&status=failing&q=broken&sort=name&namespace=team-a"
	filteredJSON := get("/github.com/gke-labs/kube-agents.json" + filterQuery)
	var filteredView RepoOverviewView
	if filteredJSON.Code != http.StatusOK || json.Unmarshal(filteredJSON.Body.Bytes(), &filteredView) != nil {
		t.Fatalf("filtered JSON failed: status=%d body=%s", filteredJSON.Code, filteredJSON.Body.String())
	}
	if filteredView.Namespace != "team-a" || filteredView.Branch != "release" || filteredView.ActiveEvalSet != "core" ||
		filteredView.ActiveSuite != "docs" || filteredView.ActiveStatus != EvalStatusBucketFailing ||
		filteredView.SearchQuery != "broken" || filteredView.ActiveSort != EvalSortName ||
		filteredView.ShowingCount != 1 || len(filteredView.Evals) != 1 || filteredView.Evals[0].ID != "docs/broken-link" {
		t.Fatalf("unexpected filtered overview JSON: %+v", filteredView)
	}

	// Multi-model comparison mode renders cleanly as JSON.
	compareJSON := get("/github.com/gke-labs/kube-agents.json")
	var compareView RepoOverviewView
	if compareJSON.Code != http.StatusOK || json.Unmarshal(compareJSON.Body.Bytes(), &compareView) != nil || !compareView.IsModelComparison || len(compareView.ModelSummaries) != 2 {
		t.Fatalf("compare JSON failed: status=%d view=%+v", compareJSON.Code, compareView)
	}

	// Repository names containing dots remain cleanly handled across HTML and .json.
	dottedHTML := get("/github.com/gke-labs/k8s.io")
	if dottedHTML.Code != http.StatusOK || !strings.Contains(dottedHTML.Body.String(), `href="/github.com/gke-labs/k8s.io.json"`) {
		t.Errorf("dotted repo HTML failed: status=%d", dottedHTML.Code)
	}
	var dottedView RepoOverviewView
	dottedJSON := get("/github.com/gke-labs/k8s.io.json")
	if dottedJSON.Code != http.StatusOK || json.Unmarshal(dottedJSON.Body.Bytes(), &dottedView) != nil || dottedView.Repo.Name != "k8s.io" || dottedView.TrackedEvalsCount != 1 {
		t.Fatalf("dotted repo JSON failed: status=%d view=%+v", dottedJSON.Code, dottedView)
	}

	// Empty repo and invalid paths/namespaces.
	emptyHTML := get("/github.com/gke-labs/empty-repo")
	if emptyHTML.Code != http.StatusOK || !strings.Contains(emptyHTML.Body.String(), `<button type="button" class="copy-md-btn" data-markdown-url="/github.com/gke-labs/empty-repo.md" aria-live="polite">Copy Markdown</button>`) {
		t.Errorf("empty repo HTML missing Copy Markdown button: status=%d", emptyHTML.Code)
	}
	filteredHTML := get("/github.com/gke-labs/kube-agents" + filterQuery)
	wantFilteredURL := "/github.com/gke-labs/kube-agents.md?branch=release&amp;evalSet=core&amp;model=gemini-2.5-pro&amp;namespace=team-a&amp;q=broken&amp;sort=name&amp;status=failing&amp;suite=docs"
	if filteredHTML.Code != http.StatusOK || !strings.Contains(filteredHTML.Body.String(), `<button type="button" class="copy-md-btn" data-markdown-url="`+wantFilteredURL+`" aria-live="polite">Copy Markdown</button>`) {
		t.Errorf("filtered repo HTML missing exact Copy Markdown button: status=%d", filteredHTML.Code)
	}
	emptyJSON := get("/github.com/gke-labs/empty-repo.json")
	var emptyView RepoOverviewView
	if emptyJSON.Code != http.StatusOK || json.Unmarshal(emptyJSON.Body.Bytes(), &emptyView) != nil || !emptyView.IsEmpty {
		t.Errorf("empty repo JSON: status=%d view=%+v", emptyJSON.Code, emptyView)
	}
	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/.json", http.StatusNotFound},
		{"/github.com/gke-labs/..json", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents.json?namespace=BAD_NS", http.StatusBadRequest},
		{"/github.com/gke-labs/.md", http.StatusNotFound},
		{"/github.com/gke-labs/..md", http.StatusNotFound},
		{"/github.com/gke-labs/kube-agents.md?namespace=BAD_NS", http.StatusBadRequest},
	} {
		if got := get(check.path); got.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, got.Code, check.want)
		}
	}

	// Markdown endpoint (.md): single-model, filters, comparison mode, dotted repo, and empty repo.
	checkMarkdown := func(path string, wants ...string) string {
		t.Helper()
		resp := get(path)
		if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "text/markdown; charset=utf-8" || resp.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET %s failed: status=%d contentType=%q", path, resp.Code, resp.Header().Get("Content-Type"))
		}
		body := resp.Body.String()
		for _, want := range wants {
			if !strings.Contains(body, want) {
				t.Errorf("GET %s missing %q", path, want)
			}
		}
		return body
	}
	markdownBody := checkMarkdown("/github.com/gke-labs/kube-agents.md?model=gemini-2.5-pro",
		"# github.com/gke-labs/kube-agents", "- **Branch:** main (`aaaa111` · 2026-12-20T12:00:00Z)", "- **Model:** gemini-2.5-pro",
		"- **Status breakdown:** 1 passing · 1 partial · 1 failing · 1 errored", "- **In-progress runs:** [1 active run](/github.com/gke-labs/kube-agents/runs",
		"[HTML](/github.com/gke-labs/kube-agents?model=gemini-2.5-pro) · [JSON](/github.com/gke-labs/kube-agents.json?model=gemini-2.5-pro)",
		"## Failing & Errored Evals", "sandbox OOM", "## Remaining Evals", "**Partial (1):** [docs/partial]", "**Passing (1):** [docs/passing]")
	if strings.Index(markdownBody, "## Failing & Errored Evals") >= strings.Index(markdownBody, "## Remaining Evals") {
		t.Errorf("expected failing/errored evals before remaining evals")
	}
	if filteredBody := checkMarkdown("/github.com/gke-labs/kube-agents.md"+filterQuery,
		"- **Branch:** release", "- **Namespace:** team-a", "evalSet=core · suite=docs · status=failing · q=broken · sort=name", "docs/broken-link", "(showing 1 of 2)"); strings.Contains(filteredBody, "docs/ok") {
		t.Errorf("filtered markdown should exclude docs/ok")
	}
	if compareBody := checkMarkdown("/github.com/gke-labs/kube-agents.md", "## Models", "## Failing & Errored Evals", "| — |"); strings.Contains(compareBody, "[](") {
		t.Errorf("compare markdown emitted empty-label link:\n%s", compareBody)
	}
	if !strings.Contains(dottedHTML.Body.String(), `href="/github.com/gke-labs/k8s.io.md"`) {
		t.Errorf("dotted repo HTML missing .md alternate link")
	}
	checkMarkdown("/github.com/gke-labs/k8s.io.md", "# github.com/gke-labs/k8s.io", "core/check")
	checkMarkdown("/github.com/gke-labs/empty-repo.md", "No baseline eval runs found.")
}

func TestRenderRepoOverviewMarkdown(t *testing.T) {
	single := RenderRepoOverviewMarkdown(RepoOverviewView{
		Repo: RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}, Branch: "main",
		OverallCommitSHA: "abcdef1234567890", SearchQuery: "readme_comprehension", ActiveSort: EvalSortScoreDesc,
		TrackedEvalsCount: 3, ShowingCount: 3, FailingCount: 2, ErroredCount: 1,
		Evals: []RepoOverviewEvalRow{
			{ID: "ops/zeta-high", StatusBucket: EvalStatusBucketFailing, HasScore: true, Point: 0.4, ScorePercent: "40.0%", Samples: 10, HasDelta: true},
			{ID: "ops/alpha-low", StatusBucket: EvalStatusBucketFailing, HasScore: true, Point: 0.1, ScorePercent: "10.0%", Samples: 10},
			{ID: "ops/mid-errored", StatusBucket: EvalStatusBucketErrored, IsErrored: true, ErrorMessage: "sandbox <OOM|kill>"},
		},
	}, "/github.com/gke-labs/kube-agents")
	if !strings.Contains(single, "(`abcdef1`)") || !strings.Contains(single, `q=readme\_comprehension · sort=score\_desc`) || !strings.Contains(single, `sandbox &lt;OOM\|kill&gt;`) ||
		strings.Contains(single, `readme\\_comprehension`) || strings.Contains(single, "Δ ") ||
		!(strings.Index(single, "ops/zeta-high") < strings.Index(single, "ops/alpha-low") && strings.Index(single, "ops/alpha-low") < strings.Index(single, "ops/mid-errored")) {
		t.Errorf("unexpected escaping, delta, or sort order:\n%s", single)
	}

	evalRows := make([]RepoOverviewEvalRow, 75)
	for index := range evalRows {
		if index < 35 {
			evalRows[index] = RepoOverviewEvalRow{ID: fmt.Sprintf("ops/fail-%02d", index), StatusBucket: EvalStatusBucketFailing, HasScore: true, Point: 0.2, ScorePercent: "20.0%", Samples: 5}
		} else {
			evalRows[index] = RepoOverviewEvalRow{ID: fmt.Sprintf("core/pass-%02d", index-35), StatusBucket: EvalStatusBucketPassing, HasScore: true, Point: 1.0, ScorePercent: "100.0%", Samples: 5}
		}
	}
	bounded := RenderRepoOverviewMarkdown(RepoOverviewView{Repo: RepoRef{Host: "github.com", Owner: "gke-labs", Name: "large"}, Branch: "main", TrackedEvalsCount: 75, ShowingCount: 75, FailingCount: 35, PassingCount: 40, Evals: evalRows}, "/github.com/gke-labs/large")
	if !utf8.ValidString(bounded) || len(bounded) > maxSummaryMarkdownBytes || !strings.Contains(bounded, "... and 5 more evals (see HTML view)") || !strings.Contains(bounded, "and 25 more") {
		t.Fatalf("unexpected bounded evals markdown (len=%d)", len(bounded))
	}

	models := make([]RepoOverviewModelSummary, 32)
	for index := range models {
		models[index] = RepoOverviewModelSummary{Model: fmt.Sprintf("model-%02d", index), HasScore: true, ScorePercent: "90.0%", Samples: 5, TrackedEvalsCount: 1}
	}
	compare := RenderRepoOverviewMarkdown(RepoOverviewView{
		Repo: RepoRef{Host: "github.com", Owner: "gke-labs", Name: "many-models"}, IsModelComparison: true, ModelSummaries: models, HasModelPairDelta: true, PairDeltaLabel: "a - b",
		Evals: []RepoOverviewEvalRow{{ID: "ops/err", ModelCells: []RepoOverviewModelCell{{Model: "model-00", IsErrored: true, ErrorMessage: "boom"}, {Model: "model-01", EvalLink: "/missing"}}, DeltaStr: "-10.0%"}},
	}, "/github.com/gke-labs/many-models")
	if !strings.Contains(compare, "... and 2 more models (see HTML view)") || !strings.Contains(compare, "errored: boom") || !strings.Contains(compare, "| — |") || strings.Contains(compare, "[](") {
		t.Errorf("unexpected bounded models markdown:\n%s", compare)
	}
}

func TestRepoOverview_ExpectedFailExcludedFromHeadline(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	rate100, rate0 := 1.0, 0.0
	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	commit1Run := createTestRun("base-c1", "main", "1111111111111111111111111111111111111111", now.Add(-time.Hour), []v1alpha1.EvalStatus{
		{ID: "suite/passing", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 10, SuccessRate: &rate100},
		{ID: "suite/xfail", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 0, SuccessRate: &rate0, ExpectedFail: true},
	})
	obs := buildRepoObservations([]v1alpha1.Run{*commit1Run}, ref, "main", "", "", false)
	if scores := suiteScores(obs); scores.OverallEst.N != 10 || math.Abs(scores.OverallEst.Point-1.0) > 1e-9 {
		t.Fatalf("OverallEst = (point=%.2f, n=%d), want (1.00, 10)", scores.OverallEst.Point, scores.OverallEst.N)
	}
	view := buildRepoOverviewView(obs, "eval-runner", repoOverviewQueryParams{Status: EvalStatusBucketAll, Sort: EvalSortScoreAsc})
	if view.OverallScorePercent != "100.0%" || view.OverallSamples != 10 || view.ExpectedFailCount != 1 || len(view.Evals) != 2 || !view.Evals[0].ExpectedFail || view.Evals[0].ID != "suite/xfail" {
		t.Fatalf("unexpected overview: score=%s n=%d xfail=%d evals=%+v", view.OverallScorePercent, view.OverallSamples, view.ExpectedFailCount, view.Evals)
	}

	server := setupBadgeTestServer(t, commit1Run)
	overviewRec, badgeRec := httptest.NewRecorder(), httptest.NewRecorder()
	server.ServeHTTP(overviewRec, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil))
	server.ServeHTTP(badgeRec, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/badge.json", nil))
	for _, want := range []string{"100.0%", "1 expected fail excluded", "suite/xfail", "expected fail"} {
		if !strings.Contains(overviewRec.Body.String(), want) {
			t.Errorf("overview HTML missing %q", want)
		}
	}
	if !strings.Contains(badgeRec.Body.String(), `"message":"100%`) || !strings.Contains(badgeRec.Body.String(), `"color":"green"`) {
		t.Errorf("badge.json = %s, want 100%% green", badgeRec.Body.String())
	}

	// Flipping expectedFail both directions (true->false and false->true) preserves each commit's own sparkline point.
	commit2Run := createTestRun("base-c2", "main", "2222222222222222222222222222222222222222", now, []v1alpha1.EvalStatus{
		{ID: "suite/passing", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 0, SuccessRate: &rate0, ExpectedFail: true},
		{ID: "suite/xfail", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 10, SuccessRate: &rate100, ExpectedFail: false},
	})
	obsFlipped := buildRepoObservations([]v1alpha1.Run{*commit1Run, *commit2Run}, ref, "main", "", "", false)
	sparkFlipped := obsFlipped.OverallSparklineItems(obsFlipped.Commits)
	if len(sparkFlipped) != 2 || !sparkFlipped[0].HasPoint || sparkFlipped[0].SamplesCount != 10 || math.Abs(*sparkFlipped[0].SuccessRate-1.0) > 1e-9 || !sparkFlipped[1].HasPoint || sparkFlipped[1].SamplesCount != 10 || math.Abs(*sparkFlipped[1].SuccessRate-1.0) > 1e-9 {
		t.Fatalf("sparkFlipped = %+v, want two 1.0 points with n=10 each", sparkFlipped)
	}

	// All-expectedFail branch renders "—" with excluded count and badge "no data" without NaN.
	allXFailRun := createTestRun("base-all-xfail", "main", "3333333333333333333333333333333333333333", now, []v1alpha1.EvalStatus{
		{ID: "suite/xfail", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 0, SuccessRate: &rate0, ExpectedFail: true},
	})
	allXFailObs := buildRepoObservations([]v1alpha1.Run{*allXFailRun}, ref, "main", "", "", false)
	allXFailView := buildRepoOverviewView(allXFailObs, "eval-runner", repoOverviewQueryParams{Status: EvalStatusBucketAll, Sort: EvalSortScoreAsc})
	if allXFailView.HasOverallScore || allXFailView.OverallScorePercent != "—" || allXFailView.ExpectedFailCount != 1 {
		t.Fatalf("all-expectedFail overview = (has=%v score=%s xfail=%d), want (false, —, 1)", allXFailView.HasOverallScore, allXFailView.OverallScorePercent, allXFailView.ExpectedFailCount)
	}
	allXFailServer := setupBadgeTestServer(t, allXFailRun)
	allXFailHTML, allXFailBadge := httptest.NewRecorder(), httptest.NewRecorder()
	allXFailServer.ServeHTTP(allXFailHTML, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil))
	allXFailServer.ServeHTTP(allXFailBadge, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/badge.json", nil))
	if !strings.Contains(allXFailHTML.Body.String(), "1 expected fail excluded") || strings.Contains(allXFailHTML.Body.String(), "NaN") {
		t.Errorf("unexpected all-expectedFail overview HTML")
	}
	if !strings.Contains(allXFailBadge.Body.String(), `"message":"no data"`) {
		t.Errorf("all-expectedFail badge.json = %s, want no data", allXFailBadge.Body.String())
	}
}

func TestRepoOverview_ExcludesRemovedEvals(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	scored := func(id, evalSet string, samples, successes int) v1alpha1.EvalStatus {
		rate := float64(successes) / float64(samples)
		return v1alpha1.EvalStatus{ID: id, EvalSet: evalSet, Phase: v1alpha1.EvalPhaseCompleted, Samples: samples, Successes: successes, SuccessRate: &rate}
	}
	withModel := func(run *v1alpha1.Run, model string) *v1alpha1.Run {
		run.Spec.Model = model
		return run
	}

	c1ModelA := withModel(createTestRun("base-c1-a", "main", "1111111111111111", now.Add(-4*time.Hour), []v1alpha1.EvalStatus{
		scored("suite/kept", "set-a", 10, 10),
		scored("suite/skipped-latest", "set-a", 10, 8),
		{ID: "suite/removed-errored", EvalSet: "set-a", Phase: v1alpha1.EvalPhaseFailed, Message: "prebuild failed"},
		scored("suite/removed-scored", "set-b", 10, 0),
		scored("oldsuite/gone", "set-b", 10, 10),
	}), "model-a")
	c1ModelB := withModel(createTestRun("base-c1-b", "main", "1111111111111111", now.Add(-4*time.Hour), []v1alpha1.EvalStatus{
		scored("suite/kept", "set-a", 10, 9),
		scored("suite/removed-scored", "set-b", 10, 0),
	}), "model-b")

	// Commit 2 removes suite/removed-errored, suite/removed-scored, and oldsuite/gone;
	// two models run on Commit 2 so active evals union across both, and suite/skipped-latest stays declared.
	c2ModelA := withModel(createTestRun("base-c2-a", "main", "2222222222222222", now.Add(-2*time.Hour), []v1alpha1.EvalStatus{
		scored("suite/kept", "set-a", 10, 10),
		{ID: "suite/skipped-latest", EvalSet: "set-a", Phase: v1alpha1.EvalPhaseSkipped, Message: "cut off by Run execution deadline (not started)"},
	}), "model-a")
	c2ModelC := withModel(createTestRun("base-c2-c", "main", "2222222222222222", now.Add(-2*time.Hour), []v1alpha1.EvalStatus{
		scored("suite/kept", "set-a", 10, 7),
		scored("suite/model-c-only", "set-b", 10, 10),
	}), "model-c")
	c2ModelC.CreationTimestamp = metav1.NewTime(now.Add(-2*time.Hour - time.Minute))

	// Commit 3 failed discovery (empty status.evals), Commit 4 had an explicit spec.evals filter,
	// and Commit 5 used spec.evalSubset; all three must be ignored when determining the active eval
	// set (falling back to Commit 2).
	c3FailedDiscovery := withModel(createTestRun("base-c3-a", "main", "3333333333333333", now.Add(-90*time.Minute), nil), "model-a")
	c3FailedDiscovery.Status.Phase = v1alpha1.RunPhaseFailed
	c4Filtered := withModel(createTestRun("base-c4-a", "main", "4444444444444444", now.Add(-time.Hour), []v1alpha1.EvalStatus{
		scored("suite/kept", "set-a", 10, 10),
	}), "model-a")
	c4Filtered.Spec.Evals = []string{"suite/kept"}
	maxEvals := 1
	c5Subset := withModel(createTestRun("base-c5-a", "main", "5555555555555555", now, []v1alpha1.EvalStatus{
		scored("suite/kept", "set-a", 10, 10),
	}), "model-a")
	c5Subset.Spec.EvalSubset = &v1alpha1.EvalSubsetSpec{MaxEvals: &maxEvals}

	allRuns := []v1alpha1.Run{*c1ModelA, *c1ModelB, *c2ModelA, *c2ModelC, *c3FailedDiscovery, *c4Filtered, *c5Subset}
	obs := buildRepoObservations(allRuns, ref, "main", "", "", false)
	wantActive := []string{"suite/kept", "suite/model-c-only", "suite/skipped-latest"}
	if !slices.Equal(obs.AllEvalIDs, wantActive) {
		t.Fatalf("AllEvalIDs = %v, want %v", obs.AllEvalIDs, wantActive)
	}
	if !slices.Equal(obs.SortedSuites, []string{"suite"}) {
		t.Fatalf("SortedSuites = %v, want [suite]", obs.SortedSuites)
	}

	// Narrowing to model-b (which only ran on Commit 1) preserves the branch's active eval set.
	modelBObs := obs.forModel("model-b")
	if !slices.Equal(modelBObs.AllEvalIDs, []string{"suite/kept"}) {
		t.Fatalf("model-b AllEvalIDs = %v, want [suite/kept]", modelBObs.AllEvalIDs)
	}
	// Narrowing to model-a carries forward suite/skipped-latest from Commit 1 and excludes removed evals.
	modelAObs := obs.forModel("model-a")
	if !slices.Equal(modelAObs.AllEvalIDs, []string{"suite/kept", "suite/skipped-latest"}) || len(modelAObs.ErrorsByEval) != 0 {
		t.Fatalf("model-a AllEvalIDs=%v ErrorsByEval=%v", modelAObs.AllEvalIDs, modelAObs.ErrorsByEval)
	}

	// Per-commit historical sparkline preserves Commit 1's actual observations (including removed evals).
	modelASpark := modelAObs.OverallSparklineItems(modelAObs.Commits)
	if len(modelASpark) != 5 || !modelASpark[0].HasPoint || modelASpark[0].SamplesCount != 40 || math.Abs(*modelASpark[0].SuccessRate-0.70) > 1e-9 ||
		!modelASpark[1].HasPoint || modelASpark[1].SamplesCount != 10 || math.Abs(*modelASpark[1].SuccessRate-1.0) > 1e-9 {
		t.Fatalf("model-a OverallSparklineItems = %+v, want c1=(0.70, n=40) c2=(1.00, n=10)", modelASpark)
	}

	// Verify HTTP endpoints: overview (HTML/JSON/MD), badge, suite, evalsets/models compare, and historical eval detail.
	server := setupBadgeTestServer(t, c1ModelA, c1ModelB, c2ModelA, c2ModelC, c3FailedDiscovery, c4Filtered, c5Subset)
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}
	for _, path := range []string{
		"/github.com/gke-labs/eval-runner?model=model-a",
		"/github.com/gke-labs/eval-runner.json?model=model-a",
		"/github.com/gke-labs/eval-runner.md?model=model-a",
		"/github.com/gke-labs/eval-runner/evalsets/compare.json",
		"/github.com/gke-labs/eval-runner/models/compare.json?left=model-a&right=model-b",
	} {
		rec := get(path)
		if rec.Code != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", path, rec.Code)
		}
		for _, forbidden := range []string{"suite/removed-errored", "suite/removed-scored", "oldsuite/gone"} {
			if strings.Contains(rec.Body.String(), forbidden) {
				t.Errorf("GET %s should exclude removed eval %q", path, forbidden)
			}
		}
	}
	if badge := get("/github.com/gke-labs/eval-runner/badge.json?model=model-a"); badge.Code != http.StatusOK || !strings.Contains(badge.Body.String(), `"message":"90%`) {
		t.Errorf("badge.json?model=model-a = %d %s, want 90%% (kept=10/10 + skipped-latest=8/10)", badge.Code, badge.Body.String())
	}
	if removedSuite := get("/github.com/gke-labs/eval-runner/evals/oldsuite"); removedSuite.Code != http.StatusNotFound {
		t.Errorf("removed suite status = %d, want 404", removedSuite.Code)
	}
	for _, removedEval := range []string{"suite/removed-errored", "suite/removed-scored"} {
		if detail := get("/github.com/gke-labs/eval-runner/eval/" + removedEval); detail.Code != http.StatusOK || !strings.Contains(detail.Body.String(), removedEval) {
			t.Errorf("historical eval detail %s = %d, want 200 with eval ID", removedEval, detail.Code)
		}
	}

	// When no unfiltered baseline commit exists at all, keep all observed evals unfiltered.
	onlyFiltered1 := createTestRun("base-f1", "main", "aaaa111111111111", now.Add(-time.Hour), []v1alpha1.EvalStatus{scored("suite/a", "set-a", 10, 10)})
	onlyFiltered1.Spec.Evals = []string{"suite/a"}
	onlyFiltered2 := createTestRun("base-f2", "main", "bbbb222222222222", now, []v1alpha1.EvalStatus{scored("suite/b", "set-a", 10, 10)})
	onlyFiltered2.Spec.Evals = []string{"suite/b"}
	unfilteredFallback := buildRepoObservations([]v1alpha1.Run{*onlyFiltered1, *onlyFiltered2}, ref, "main", "", "", false)
	if !slices.Equal(unfilteredFallback.AllEvalIDs, []string{"suite/a", "suite/b"}) {
		t.Fatalf("filtered-only fallback AllEvalIDs = %v, want [suite/a suite/b]", unfilteredFallback.AllEvalIDs)
	}
}
