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
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRunManifestEndpoints(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	commit := "0123456789abcdef"
	manifestBytes := []byte(`{"images":[{"name":"runner:v1"}],"evals":[{"id":"docs/readme","command":["sh","-c","echo <script>alert(1)</script>"]}]}`)
	manifestPath, err := artifacts.StoreManifest(t.Context(), sink, artifacts.RunMetadata{
		RunName: "manifest-run", RunNamespace: "eval-runner", Commit: commit, EvalCount: 1,
	}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest failed: %v", err)
	}
	otherPath, err := artifacts.StoreManifest(t.Context(), sink, artifacts.RunMetadata{
		RunName: "other-run", RunNamespace: "eval-runner", Commit: "fedcba9876543210", EvalCount: 1,
	}, []byte(`{"evals":[{"id":"other"}]}`))
	if err != nil {
		t.Fatalf("StoreManifest for other commit failed: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "manifest-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commit},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath, EvalCount: 1},
		},
	}
	badPrefixRun := run.DeepCopy()
	badPrefixRun.Name = "bad-prefix-run"
	badPrefixRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: otherPath}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(run, badPrefixRun).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: sink})
	get := func(target *Server, path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		target.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	// Run detail page links to the HTML and raw manifest endpoints.
	detailResponse := get(server, "/github.com/gke-labs/eval-runner/runs/manifest-run")
	if detailResponse.Code != http.StatusOK ||
		!strings.Contains(detailResponse.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest"`) ||
		!strings.Contains(detailResponse.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"`) {
		t.Fatalf("expected manifest links on Run detail page, got %d", detailResponse.Code)
	}

	// HTML manifest view pretty-prints JSON, escapes HTML, and offers raw/download links.
	htmlResponse := get(server, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest")
	htmlBody := htmlResponse.Body.String()
	if htmlResponse.Code != http.StatusOK ||
		!strings.Contains(htmlBody, "  &#34;images&#34;: [\n    {\n      &#34;name&#34;: &#34;runner:v1&#34;") ||
		strings.Contains(htmlBody, "<script>alert(1)</script>") ||
		!strings.Contains(htmlBody, "&lt;script&gt;alert(1)&lt;/script&gt;") ||
		!strings.Contains(htmlBody, `download="manifest.json"`) {
		t.Fatalf("unexpected HTML manifest response (%d): %s", htmlResponse.Code, htmlBody)
	}

	// Raw JSON endpoint returns application/json with valid manifest payload.
	rawResponse := get(server, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json")
	if rawResponse.Code != http.StatusOK ||
		rawResponse.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
		rawResponse.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unexpected raw response: status=%d content-type=%q", rawResponse.Code, rawResponse.Header().Get("Content-Type"))
	}
	var parsed v1alpha1.Manifest
	if err := json.Unmarshal(rawResponse.Body.Bytes(), &parsed); err != nil || len(parsed.Evals) != 1 || parsed.Evals[0].ID != "docs/readme" {
		t.Fatalf("unexpected raw manifest JSON: err=%v manifest=%+v", err, parsed)
	}

	// Path pointing outside the Run's commit prefix is rejected with 403 Forbidden.
	if forbidden := get(server, "/github.com/gke-labs/eval-runner/runs/bad-prefix-run/manifest"); forbidden.Code != http.StatusForbidden {
		t.Errorf("expected 403 Forbidden for commit prefix mismatch, got %d", forbidden.Code)
	}

	// Missing artifact storage degrades gracefully on detail, HTML, and raw routes.
	noStorageServer := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: nil})
	noStorageDetail := get(noStorageServer, "/github.com/gke-labs/eval-runner/runs/manifest-run")
	if noStorageDetail.Code != http.StatusOK || !strings.Contains(noStorageDetail.Body.String(), "artifact storage unavailable") {
		t.Errorf("expected unavailable indicator on Run detail page, got %d", noStorageDetail.Code)
	}
	noStorageHTML := get(noStorageServer, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest")
	if noStorageHTML.Code != http.StatusOK || !strings.Contains(noStorageHTML.Body.String(), "artifact storage is not configured") {
		t.Errorf("expected storage-not-configured message on HTML view, got %d", noStorageHTML.Code)
	}
	if noStorageRaw := get(noStorageServer, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"); noStorageRaw.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 Service Unavailable on raw endpoint without storage, got %d", noStorageRaw.Code)
	}
}

func TestApplyComparisonManifestNewEvals(t *testing.T) {
	manifest := func(ids ...string) *v1alpha1.Manifest {
		evals := make([]v1alpha1.ManifestEval, len(ids))
		for i, id := range ids {
			evals[i] = v1alpha1.ManifestEval{ID: id}
		}
		return &v1alpha1.Manifest{Evals: evals}
	}
	baseline := manifest("suite/base_01", "suite/base_55", "suite/base_unrun")
	withNew := manifest("suite/base_01", "suite/base_55", "suite/base_unrun", "new/ran_1", "new/unrun_b", "new/unrun_a")

	cases := []struct {
		name                              string
		specEvals                         []string
		candidate                         *v1alpha1.Manifest
		rows                              []ComparisonEvalRow
		wantRows, wantUnrun               []string
		wantNewCount, wantDiscoveredCount int
	}{
		{"partial_and_cap_reconcile", nil, withNew,
			[]ComparisonEvalRow{{ID: "suite/base_01"}, {ID: "suite/base_55", CandidateOnly: true}, {ID: "new/ran_1", CandidateOnly: true}},
			[]string{"suite/base_01", "new/ran_1"}, []string{"new/unrun_a", "new/unrun_b"}, 1, 3},
		{"zero_ran", nil, withNew, []ComparisonEvalRow{{ID: "suite/base_01"}},
			[]string{"suite/base_01"}, []string{"new/ran_1", "new/unrun_a", "new/unrun_b"}, 0, 3},
		{"all_ran", nil, manifest("suite/base_01", "suite/base_55", "suite/base_unrun", "new/ran_1"),
			[]ComparisonEvalRow{{ID: "suite/base_01"}, {ID: "new/ran_1", CandidateOnly: true}},
			[]string{"suite/base_01", "new/ran_1"}, nil, 1, 1},
		{"spec_evals_scoped", []string{"suite/base_01", "new/ran_1", "new/unrun_a"}, withNew,
			[]ComparisonEvalRow{{ID: "suite/base_01"}, {ID: "new/ran_1", CandidateOnly: true}},
			[]string{"suite/base_01", "new/ran_1"}, []string{"new/unrun_a"}, 1, 2},
		{"no_new_evals", nil, baseline, []ComparisonEvalRow{{ID: "suite/base_01"}},
			[]string{"suite/base_01"}, nil, 0, 0},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			view := ComparisonDetailView{Evals: append([]ComparisonEvalRow(nil), testCase.rows...)}
			applyComparisonManifestNewEvals(&v1alpha1.Comparison{Spec: v1alpha1.ComparisonSpec{Evals: testCase.specEvals}}, baseline, testCase.candidate, &view)
			gotRows := make([]string, len(view.Evals))
			for i, row := range view.Evals {
				gotRows[i] = row.ID
			}
			if !slices.Equal(gotRows, testCase.wantRows) || view.NewEvalsCount != testCase.wantNewCount ||
				view.DiscoveredNewEvalsCount != testCase.wantDiscoveredCount || !slices.Equal(view.UnrunNewEvals, testCase.wantUnrun) {
				t.Fatalf("got rows=%v new=%d discovered=%d unrun=%v; want rows=%v new=%d discovered=%d unrun=%v",
					gotRows, view.NewEvalsCount, view.DiscoveredNewEvalsCount, view.UnrunNewEvals,
					testCase.wantRows, testCase.wantNewCount, testCase.wantDiscoveredCount, testCase.wantUnrun)
			}
		})
	}
}

func TestComparisonDetail_UnrunNewEvals(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	store := func(commit, body string) string {
		t.Helper()
		path, err := artifacts.StoreManifest(t.Context(), sink, artifacts.RunMetadata{Commit: commit}, []byte(body))
		if err != nil {
			t.Fatalf("StoreManifest(%s): %v", commit, err)
		}
		return path
	}
	baselinePath := store("1111111111111111", `{"evals":[{"id":"suite/base_01","spec":"s"}]}`)
	candidatePath := store("2222222222222222", `{"evals":[{"id":"suite/base_01","spec":"s"},{"id":"new/ran_1","spec":"s"},{"id":"new/unrun_b","spec":"s"},{"id":"new/unrun_a","spec":"s"}]}`)
	corruptPath := store("3333333333333333", `{not-json`)

	rate := func(v float64) *float64 { return &v }
	repoURL := "https://github.com/gke-labs/eval-runner.git"
	baselineRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-run", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "1111111111111111"}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: baselinePath}},
	}
	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "cand-run", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: "2222222222222222"}},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: candidatePath},
			Evals:     []v1alpha1.EvalStatus{{ID: "new/ran_1", Phase: v1alpha1.EvalPhaseCompleted, SuccessRate: rate(0.80), Samples: 4}},
		},
	}
	comparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-partial", Namespace: "eval-runner"},
		Spec:       v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-run"}, Candidate: v1alpha1.ComparisonRunRef{Run: "cand-run"}},
		Status: v1alpha1.ComparisonStatus{
			Phase: v1alpha1.ComparisonPhaseCompleted, Verdict: v1alpha1.ComparisonVerdictUnchanged,
			Evals: []v1alpha1.ComparisonEvalStatus{{ID: "suite/base_01", BaseRate: rate(0.50), CandidateRate: rate(0.50), Delta: rate(0.00), Label: v1alpha1.ComparisonEvalLabelUnchanged, Pairs: 10, SamplesRun: 10}},
		},
	}

	check := func(name string, artifactStore artifacts.Store, commit, manifestPath string, want, forbid []string) {
		t.Helper()
		candidate := candidateRun.DeepCopy()
		candidate.Spec.Repo.Commit, candidate.Status.Discovery.ManifestPath = commit, manifestPath
		fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(baselineRun, candidate, comparison).Build()
		recorder := httptest.NewRecorder()
		NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: artifactStore}).
			ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/comparisons/pr-partial", nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("%s: status=%d", name, recorder.Code)
		}
		for _, text := range want {
			if !strings.Contains(recorder.Body.String(), text) {
				t.Errorf("%s: missing %q", name, text)
			}
		}
		for _, text := range forbid {
			if strings.Contains(recorder.Body.String(), text) {
				t.Errorf("%s: should not contain %q", name, text)
			}
		}
	}

	check("partial", sink, "2222222222222222", candidatePath,
		[]string{"1 of 3 new evals run", "2 not run", "new/ran_1", "<li>new/unrun_a</li>", "<li>new/unrun_b</li>", "unchanged"},
		[]string{"1 new</span>"})
	check("nil-storage", nil, "2222222222222222", candidatePath, []string{"1 new</span>", "new/ran_1"}, []string{"New evals not run"})
	check("missing-manifest", sink, "2222222222222222", candidatePath+".missing", []string{"1 new</span>", "new/ran_1"}, []string{"New evals not run"})
	check("corrupt-manifest", sink, "3333333333333333", corruptPath, []string{"1 new</span>", "new/ran_1"}, []string{"New evals not run"})
}
