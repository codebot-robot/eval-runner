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
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRepoHasNoBaselineRuns(t *testing.T) {
	ref := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	repoURL := "https://github.com/gke-labs/eval-runner.git"
	for _, testCase := range []struct {
		name      string
		summaries []sessionserver.RunSummary
		want      bool
	}{
		{"empty", nil, true},
		{"pr and other repo only", []sessionserver.RunSummary{
			{Name: "pr-1", RepositoryURL: repoURL, Phase: string(v1alpha1.RunPhaseCompleted)},
			{Name: "base-other", RepositoryURL: "https://github.com/gke-labs/other.git", Phase: string(v1alpha1.RunPhaseCompleted)},
		}, true},
		{"completed baseline", []sessionserver.RunSummary{{Name: "base-1", RepositoryURL: repoURL, Phase: string(v1alpha1.RunPhaseCompleted)}}, false},
		{"running baseline", []sessionserver.RunSummary{{Name: "base-2", RepositoryURL: repoURL, Phase: string(v1alpha1.RunPhaseRunning)}}, false},
		{"empty repo URL fallback", []sessionserver.RunSummary{{Name: "base-label", RepositoryURL: "", Phase: string(v1alpha1.RunPhaseCompleted)}}, false},
		{"unparseable repo URL fallback", []sessionserver.RunSummary{{Name: "base-bad", RepositoryURL: "not-a-repo", Phase: string(v1alpha1.RunPhaseCompleted)}}, false},
	} {
		if got := repoHasNoBaselineRuns(testCase.summaries, ref); got != testCase.want {
			t.Errorf("%s: got %v, want %v", testCase.name, got, testCase.want)
		}
	}
}

func TestRunStatsErrorFallback(t *testing.T) {
	failingStatsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "stats unavailable", http.StatusInternalServerError)
	}))
	t.Cleanup(failingStatsServer.Close)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-main-1", Namespace: "eval-runner", Labels: map[string]string{"evalrunner.gke-labs.dev/branch": "main"}},
		Spec:       v1alpha1.RunSpec{Model: "gemini-4", Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111aaaa"}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: []v1alpha1.EvalStatus{{ID: "suite/a", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 3}}},
	}
	server := NewServer(Config{Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(run).Build(), DefaultNamespace: "eval-runner", RunServerURL: failingStatsServer.URL})

	for path, want := range map[string]string{"/": "github.com/gke-labs/eval-runner", "/github.com/gke-labs/eval-runner": "suite/a"} {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), want) {
			t.Errorf("GET %s = %d, expected body containing %q", path, recorder.Code, want)
		}
	}
}

func TestCollectRepoIndexRunRefsForkPR(t *testing.T) {
	runs := []v1alpha1.Run{
		{
			ObjectMeta: metav1.ObjectMeta{Name: "base-kube-agents", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelTargetRepo: "gke-labs_kube-agents"}},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "pr-42-cand", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelRepo: "justinsb_kube-agents", consumer.LabelTargetRepo: "gke-labs_kube-agents"}},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/justinsb/kube-agents.git"}},
		},
		{
			ObjectMeta: metav1.ObjectMeta{Name: "manual-direct", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/direct-org/direct-repo.git"}},
		},
	}
	statsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(sessionserver.RunStatsResponse{Runs: []sessionserver.RunSummary{
			{Name: "base-kube-agents", RepositoryURL: "https://github.com/gke-labs/kube-agents.git", TargetRepo: "gke-labs_kube-agents"},
			{Name: "pr-42-cand", RepositoryURL: "https://github.com/justinsb/kube-agents.git", TargetRepo: "gke-labs_kube-agents"},
			{Name: "manual-direct", RepositoryURL: "https://github.com/direct-org/direct-repo.git"},
		}})
	}))
	t.Cleanup(statsServer.Close)

	kubeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithLists(&v1alpha1.RunList{Items: runs}).Build()
	wantCounts := map[string]int{"github.com/gke-labs/kube-agents": 2, "github.com/direct-org/direct-repo": 1}

	for _, testCase := range []struct{ name, runServerURL string }{
		{"kube reader", ""},
		{"runStats fast path", statsServer.URL},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			server := NewServer(Config{Client: kubeClient, DefaultNamespace: "eval-runner", RunServerURL: testCase.runServerURL})
			refs, err := server.collectRepoIndexRunRefs(t.Context(), "eval-runner", kubeClient)
			if err != nil {
				t.Fatalf("collectRepoIndexRunRefs() error = %v", err)
			}
			gotCounts := make(map[string]int, len(refs))
			for _, ref := range refs {
				gotCounts[ref.String()]++
			}
			if !maps.Equal(gotCounts, wantCounts) {
				t.Fatalf("got repo counts %v, want %v", gotCounts, wantCounts)
			}
		})
	}
}
