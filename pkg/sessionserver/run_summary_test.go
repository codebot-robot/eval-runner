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

package sessionserver_test

import (
	"database/sql"
	"encoding/json"
	"math"
	"net/http"
	"net/url"
	"path/filepath"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func queryRunStats(t *testing.T, baseURL string, query url.Values) sessionserver.RunStatsResponse {
	t.Helper()
	endpoint := baseURL + sessionserver.RunStatsPath
	if len(query) > 0 {
		endpoint += "?" + query.Encode()
	}
	response, err := http.Get(endpoint)
	must(t, err)
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		t.Fatalf("GET %s status = %d, want 200", endpoint, response.StatusCode)
	}
	var payload sessionserver.RunStatsResponse
	must(t, json.NewDecoder(response.Body).Decode(&payload))
	return payload
}

func newTestRun(namespace, name, repositoryURL, commit, model string) *apiv1alpha1.Run {
	return &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: namespace},
		Spec:       apiv1alpha1.RunSpec{Repo: apiv1alpha1.RepoSpec{URL: repositoryURL, Commit: commit}, Model: model},
	}
}

func floatPointer(value float64) *float64 { return &value }

func TestRunStatsLifecycleAndFiltering(t *testing.T) {
	ctx := t.Context()
	currentTime := time.Date(2026, 12, 14, 10, 0, 0, 0, time.UTC)
	_, httpServer, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{
		Now: func() time.Time { return currentTime },
	})

	runOne := newTestRun("eval-runner", "run-1", "https://example.com/alpha.git", "aaaa111", "gemini-2.5-pro")
	must(t, kubeClient.Create(ctx, runOne))
	currentTime = currentTime.Add(time.Minute)
	runOne.Status = apiv1alpha1.RunStatus{
		Phase:   apiv1alpha1.RunPhaseCompleted,
		CostUSD: floatPointer(2.5),
		Summary: &apiv1alpha1.RunSummary{EvalsTotal: 5, EvalsCompleted: 4, EvalsFailed: 1, MeanSuccessRate: floatPointer(0.8)},
	}
	must(t, kubeClient.Status().Update(ctx, runOne))

	// Second Run exercises fallback extraction from Status.Evals and finalizer-held deletion.
	currentTime = currentTime.Add(time.Minute)
	runTwo := newTestRun("eval-runner", "run-2", "https://example.com/alpha.git", "bbbb222", "gemini-2.5-flash")
	runTwo.Finalizers = []string{"evalrunner.gke-labs.dev/test-hold"}
	must(t, kubeClient.Create(ctx, runTwo))
	patchBase := runTwo.DeepCopy()
	runTwo.Status = apiv1alpha1.RunStatus{
		Phase: apiv1alpha1.RunPhaseCompleted,
		Evals: []apiv1alpha1.EvalStatus{
			{ID: "eval-a", Phase: apiv1alpha1.EvalPhaseCompleted, SuccessRate: floatPointer(0.5), CostUSD: floatPointer(0.75)},
			{ID: "eval-b", Phase: apiv1alpha1.EvalPhaseFailed},
		},
	}
	must(t, kubeClient.Status().Patch(ctx, runTwo, client.MergeFrom(patchBase)))

	// Third Run is Pending with nil MeanSuccessRate (must not dilute weighted pass rate).
	currentTime = currentTime.Add(time.Minute)
	runThree := newTestRun("other", "run-3", "https://example.com/beta.git", "cccc333", "gemini-2.5-pro")
	must(t, kubeClient.Create(ctx, runThree))
	runThree.Status.Phase = apiv1alpha1.RunPhasePending
	must(t, kubeClient.Status().Update(ctx, runThree))

	// Weighted pass rate = (0.8*4 + 0.5*1) / 5 = 0.74; total cost = 3.25; ordered newest first.
	allStats := queryRunStats(t, httpServer.URL, nil)
	if allStats.Totals.RunCount != 3 || math.Abs(allStats.Totals.TotalCostUSD-3.25) > 1e-9 ||
		allStats.Totals.WeightedPassRate == nil || math.Abs(*allStats.Totals.WeightedPassRate-0.74) > 1e-9 ||
		allStats.Runs[0].Name != "run-3" || allStats.Runs[2].Name != "run-1" || !allStats.Runs[2].UpdatedAt.After(allStats.Runs[2].CreatedAt) {
		t.Fatalf("unexpected unfiltered stats: %+v", allStats)
	}

	filtered := queryRunStats(t, httpServer.URL, url.Values{
		"namespace": {"eval-runner"}, "repository": {"https://example.com/alpha.git"},
		"model": {"gemini-2.5-flash"}, "commit": {"bbbb222"}, "phase": {"Completed"},
	})
	if filtered.Totals.RunCount != 1 || filtered.Runs[0].Name != "run-2" ||
		filtered.Runs[0].EvalsTotal != 2 || filtered.Runs[0].EvalsCompleted != 1 || filtered.Runs[0].EvalsFailed != 1 {
		t.Fatalf("unexpected filtered stats: %+v", filtered)
	}

	// Spec Update refreshes summary; finalizer delete retains row until finalizer is removed.
	runOne.Spec.Model = "gemini-3-pro"
	must(t, kubeClient.Update(ctx, runOne))
	if stats := queryRunStats(t, httpServer.URL, url.Values{"model": {"gemini-3-pro"}}); stats.Totals.RunCount != 1 {
		t.Fatalf("expected updated model in summary, got %+v", stats)
	}

	must(t, kubeClient.Delete(ctx, runTwo))
	if stats := queryRunStats(t, httpServer.URL, url.Values{"commit": {"bbbb222"}}); stats.Totals.RunCount != 1 {
		t.Fatalf("expected terminating run-2 to remain until finalizer cleared, got %+v", stats)
	}
	var terminating apiv1alpha1.Run
	must(t, kubeClient.Get(ctx, client.ObjectKeyFromObject(runTwo), &terminating))
	terminating.Finalizers = nil
	must(t, kubeClient.Update(ctx, &terminating))
	must(t, kubeClient.Delete(ctx, runThree))
	if remaining := queryRunStats(t, httpServer.URL, nil); remaining.Totals.RunCount != 1 || remaining.Runs[0].Name != "run-1" {
		t.Fatalf("expected only run-1 after deletes, got %+v", remaining)
	}
}

func TestRunStatsBackfillOnOpen(t *testing.T) {
	ctx := t.Context()
	databasePath := filepath.Join(t.TempDir(), "backfill.db")

	store1, err := sessionserver.OpenStore(sessionserver.StoreOptions{Path: databasePath})
	must(t, err)
	_, err = store1.Create(ctx, sessionserver.KindSession, "eval-runner", "", &protov1alpha1.Session{
		Metadata: &protov1alpha1.ObjectMeta{Name: "session-1", Namespace: "eval-runner"},
	})
	must(t, err)
	created, err := store1.Create(ctx, sessionserver.KindRun, "eval-runner", "", newTestRun("eval-runner", "run-backfill", "https://example.com/repo.git", "deadbeef", "gemini-2.5-pro"))
	must(t, err)
	run := created.(*apiv1alpha1.Run)
	run.Status = apiv1alpha1.RunStatus{
		Phase:   apiv1alpha1.RunPhaseCompleted,
		CostUSD: floatPointer(1.5),
		Summary: &apiv1alpha1.RunSummary{EvalsTotal: 3, EvalsCompleted: 3, MeanSuccessRate: floatPointer(0.9)},
	}
	_, err = store1.UpdateStatus(ctx, sessionserver.KindRun, "eval-runner", "run-backfill", run)
	must(t, err)
	must(t, store1.Close())

	rawDB, err := sql.Open("sqlite", databasePath)
	must(t, err)
	_, err = rawDB.Exec(`DELETE FROM run_summaries`)
	must(t, err)
	must(t, rawDB.Close())

	store2, err := sessionserver.OpenStore(sessionserver.StoreOptions{Path: databasePath})
	must(t, err)
	defer func() { _ = store2.Close() }()

	backfilled, err := store2.QueryRunStats(ctx, sessionserver.RunStatsFilter{Commit: "deadbeef"})
	must(t, err)
	if backfilled.Totals.RunCount != 1 || math.Abs(backfilled.Totals.TotalCostUSD-1.5) > 1e-9 ||
		backfilled.Totals.WeightedPassRate == nil || math.Abs(*backfilled.Totals.WeightedPassRate-0.9) > 1e-9 ||
		backfilled.Runs[0].Name != "run-backfill" || backfilled.Runs[0].Phase != "Completed" {
		t.Fatalf("unexpected backfilled stats: %+v", backfilled)
	}
}
