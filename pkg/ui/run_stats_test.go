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
