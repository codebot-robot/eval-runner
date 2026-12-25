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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestComparisonDetailMarkdownEndpoints(t *testing.T) {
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
	candidateManifestPath := storeManifest("bbbb222222222222", `{"evals":[{"id":"docs/readme","spec":"s"},{"id":"docs/unrun-eval","spec":"s"}]}`)

	repoURL := "https://github.com/gke-labs/eval-runner.git"
	baselineRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-aaaa111", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "aaaa111111111111"}},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: []string{"docs/readme"}, ManifestPath: baselineManifestPath},
			Evals:     []v1alpha1.EvalStatus{{ID: "docs/readme", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, SuccessRate: floatPtr(0.9)}},
		},
	}
	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42-bbbb222", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "bbbb222222222222"}},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{EvalIDs: []string{"docs/readme", "docs/unrun-eval"}, ManifestPath: candidateManifestPath},
			Evals:     []v1alpha1.EvalStatus{{ID: "docs/readme", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 3, SuccessRate: floatPtr(0.3), ErrorSamples: 1, ErrorSummary: "timeout"}},
		},
	}
	comparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner"},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:    v1alpha1.ComparisonRunRef{Run: "base-aaaa111"},
			Candidate:   v1alpha1.ComparisonRunRef{Run: "pr-42-bbbb222"},
			PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/eval-runner", Number: 42, BaseSHA: "aaaa111111111111", HeadSHA: "bbbb222222222222"},
		},
		Status: v1alpha1.ComparisonStatus{
			Phase:        v1alpha1.ComparisonPhaseCompleted,
			Verdict:      v1alpha1.ComparisonVerdictRegressed,
			PImprovement: floatPtr(0.02),
			Evals: []v1alpha1.ComparisonEvalStatus{{
				ID:            "docs/readme",
				BaseRate:      floatPtr(0.9),
				CandidateRate: floatPtr(0.3),
				Delta:         floatPtr(-0.6),
				Pairs:         10,
				Label:         v1alpha1.ComparisonEvalLabelRegressed,
			}},
		},
	}
	otherNamespaceComparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-99", Namespace: "team-a"},
		Spec:       v1alpha1.ComparisonSpec{PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/eval-runner", Number: 99}},
		Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning},
	}
	legacyComparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-comp", Namespace: "eval-runner"},
		Status:     v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(
		baselineRun, candidateRun, comparison, otherNamespaceComparison, legacyComparison,
	).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: artifactStore})
	get := func(path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	response := get("/github.com/gke-labs/eval-runner/comparisons/pr-42.md")
	if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "text/markdown; charset=utf-8" || response.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("repo comparison .md: status=%d contentType=%q nosniff=%q", response.Code, response.Header().Get("Content-Type"), response.Header().Get("X-Content-Type-Options"))
	}
	body := response.Body.String()
	for _, want := range []string{
		"# pr-42 (PR #42 · gke-labs/eval-runner)",
		"**Verdict:** REGRESSED (phase: Completed, P(improvement): 0.02)",
		"- **Links:** [HTML](/github.com/gke-labs/eval-runner/comparisons/pr-42) · [JSON](/github.com/gke-labs/eval-runner/comparisons/pr-42.json)",
		"docs/readme",
		"1 err: timeout",
		"**Unrun new evals (1):** docs/unrun-eval",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("repo comparison .md missing %q:\n%s", want, body)
		}
	}

	if redirect := get("/comparisons/eval-runner/pr-42.md"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != "/github.com/gke-labs/eval-runner/comparisons/pr-42.md" {
		t.Errorf("legacy redirect = %d %q, want 308 to repo .md", redirect.Code, redirect.Header().Get("Location"))
	}
	if otherRedirect := get("/comparisons/team-a/pr-99.md"); otherRedirect.Code != http.StatusPermanentRedirect || otherRedirect.Header().Get("Location") != "/github.com/gke-labs/eval-runner/comparisons/pr-99.md?namespace=team-a" {
		t.Errorf("non-default namespace redirect = %d %q", otherRedirect.Code, otherRedirect.Header().Get("Location"))
	}
	for _, check := range []struct {
		path string
		want string
	}{
		{
			path: "/github.com/gke-labs/eval-runner/comparisons/pr-42.md?evalSet=docs",
			want: "- **Links:** [HTML](/github.com/gke-labs/eval-runner/comparisons/pr-42?evalSet=docs) · [JSON](/github.com/gke-labs/eval-runner/comparisons/pr-42.json?evalSet=docs)",
		},
		{
			path: "/github.com/gke-labs/eval-runner/comparisons/pr-99.md?namespace=team-a",
			want: "- **Links:** [HTML](/github.com/gke-labs/eval-runner/comparisons/pr-99?namespace=team-a) · [JSON](/github.com/gke-labs/eval-runner/comparisons/pr-99.json?namespace=team-a)",
		},
		{
			path: "/github.com/gke-labs/eval-runner/comparisons/pr-99.md?namespace=team-a&evalSet=docs",
			want: "- **Links:** [HTML](/github.com/gke-labs/eval-runner/comparisons/pr-99?evalSet=docs&namespace=team-a) · [JSON](/github.com/gke-labs/eval-runner/comparisons/pr-99.json?evalSet=docs&namespace=team-a)",
		},
		{
			path: "/comparisons/eval-runner/legacy-comp.md",
			want: "- **Links:** [HTML](/comparisons/eval-runner/legacy-comp) · [JSON](/comparisons/eval-runner/legacy-comp.json)",
		},
		{
			path: "/comparisons/eval-runner/legacy-comp.md?evalSet=docs",
			want: "- **Links:** [HTML](/comparisons/eval-runner/legacy-comp?evalSet=docs) · [JSON](/comparisons/eval-runner/legacy-comp.json?evalSet=docs)",
		},
	} {
		resp := get(check.path)
		if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "text/markdown; charset=utf-8" || !strings.Contains(resp.Body.String(), check.want) {
			t.Errorf("GET %s: status=%d contentType=%q missing %q:\n%s", check.path, resp.Code, resp.Header().Get("Content-Type"), check.want, resp.Body.String())
		}
	}

	for _, pair := range [][2]string{
		{"/github.com/gke-labs/eval-runner/comparisons/pr-42", "/github.com/gke-labs/eval-runner/comparisons/pr-42.md"},
		{"/github.com/gke-labs/eval-runner/comparisons/pr-99?namespace=team-a", "/github.com/gke-labs/eval-runner/comparisons/pr-99.md?namespace=team-a"},
		{"/comparisons/eval-runner/legacy-comp", "/comparisons/eval-runner/legacy-comp.md"},
	} {
		wantTag := `<link rel="alternate" type="text/markdown" href="` + pair[1] + `">`
		if htmlResponse := get(pair[0]); htmlResponse.Code != http.StatusOK || !strings.Contains(htmlResponse.Body.String(), wantTag) {
			t.Errorf("GET %s (status=%d) missing %s", pair[0], htmlResponse.Code, wantTag)
		}
	}

	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/eval-runner/comparisons/.md", http.StatusBadRequest},
		{"/comparisons/eval-runner/.md", http.StatusBadRequest},
		{"/comparisons/BAD_NS/legacy-comp.md", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/comparisons/pr-42.md?namespace=BAD_NS", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/comparisons/missing.md", http.StatusNotFound},
		{"/comparisons/eval-runner/missing.md", http.StatusNotFound},
		{"/github.com/other/repo/comparisons/pr-42.md", http.StatusNotFound},
	} {
		if got := get(check.path); got.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, got.Code, check.want)
		}
	}
}
