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
	"github.com/gke-labs/eval-runner/pkg/pooling"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestHandleRepoEstimatesJSON(t *testing.T) {
	firstCommitTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	secondCommitTime := firstCommitTime.Add(time.Hour)
	startedFirst := metav1.NewTime(firstCommitTime)
	finishedFirst := metav1.NewTime(firstCommitTime.Add(40 * time.Second))
	startedSecond := metav1.NewTime(secondCommitTime)
	finishedSecond := metav1.NewTime(secondCommitTime.Add(50 * time.Second))

	run1 := createTestRun("base-111", "main", "1111111", firstCommitTime, []v1alpha1.EvalStatus{
		{
			ID:         "suite/task-1",
			EvalSet:    "k8s-pool",
			Phase:      v1alpha1.EvalPhaseCompleted,
			StartedAt:  &startedFirst,
			FinishedAt: &finishedFirst,
			Samples:    2,
			Successes:  1,
		},
	})
	run1.Spec.Model = "google/gemini-2.5-pro"
	run1.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{{
		Name: "k8s-pool",
		Timing: &v1alpha1.EvalSetTimingSummary{
			Setup:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, FailedCount: 1, TotalDurationMilliseconds: 90000},
			Reset:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 4000},
			Teardown: &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 6000},
		},
	}}

	run2 := createTestRun("base-222", "main", "2222222", secondCommitTime, []v1alpha1.EvalStatus{
		{
			ID:         "suite/task-1",
			EvalSet:    "k8s-pool",
			Phase:      v1alpha1.EvalPhaseCompleted,
			StartedAt:  &startedSecond,
			FinishedAt: &finishedSecond,
			Samples:    2,
			Successes:  2,
		},
	})
	run2.Spec.Model = "google/gemini-2.5-pro"

	otherModelRun := createTestRun("base-old", "main", "0000000", firstCommitTime.Add(-time.Hour), []v1alpha1.EvalStatus{
		{ID: "suite/other-model-task", Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 0},
	})
	otherModelRun.Spec.Model = "google/gemini-2.0-flash"

	server := setupBadgeTestServer(t, run1, run2, otherModelRun)

	// Default request resolves latest model on main and returns per-Task and per-TaskSet estimates.
	request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/estimates.json", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200 (body=%s)", recorder.Code, recorder.Body.String())
	}
	if contentType := recorder.Header().Get("Content-Type"); !strings.HasPrefix(contentType, "application/json") {
		t.Errorf("Content-Type = %q, want application/json", contentType)
	}

	var estimate pooling.HistoryEstimate
	if err := json.Unmarshal(recorder.Body.Bytes(), &estimate); err != nil {
		t.Fatalf("unmarshal response: %v", err)
	}
	if estimate.Repository != "github.com/gke-labs/eval-runner" || estimate.Branch != "main" || estimate.Model != "google/gemini-2.5-pro" || estimate.RunCount != 2 {
		t.Fatalf("unexpected estimate header: %+v", estimate)
	}
	if len(estimate.Evals) != 1 || estimate.Evals[0].ID != "suite/task-1" || estimate.Evals[0].EvalSet != "k8s-pool" {
		t.Fatalf("unexpected tasks: %+v", estimate.Evals)
	}
	if estimate.Evals[0].ExpectedDurationSeconds != 45 || estimate.Evals[0].Samples != 4 || estimate.Evals[0].Failures != 1 {
		t.Errorf("unexpected task estimate: %+v", estimate.Evals[0])
	}
	if len(estimate.EvalSets) != 1 || estimate.EvalSets[0].Name != "k8s-pool" || estimate.EvalSets[0].SetupFailureRate != 0.5 {
		t.Errorf("unexpected taskSet estimates: %+v", estimate.EvalSets)
	}

	// Explicit model filter returns the other model's history.
	otherModelRequest := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/estimates.json?branch=main&model=google/gemini-2.0-flash", nil)
	otherModelRecorder := httptest.NewRecorder()
	server.ServeHTTP(otherModelRecorder, otherModelRequest)
	if otherModelRecorder.Code != http.StatusOK {
		t.Fatalf("other model status = %d, want 200", otherModelRecorder.Code)
	}
	var otherModelEstimate pooling.HistoryEstimate
	if err := json.Unmarshal(otherModelRecorder.Body.Bytes(), &otherModelEstimate); err != nil {
		t.Fatalf("unmarshal other model response: %v", err)
	}
	if otherModelEstimate.Model != "google/gemini-2.0-flash" || otherModelEstimate.RunCount != 1 || len(otherModelEstimate.Evals) != 1 || otherModelEstimate.Evals[0].ID != "suite/other-model-task" {
		t.Errorf("unexpected other model estimate: %+v", otherModelEstimate)
	}

	// Invalid namespace returns 400.
	badNamespaceRequest := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/estimates.json?namespace=INVALID_NS", nil)
	badNamespaceRecorder := httptest.NewRecorder()
	server.ServeHTTP(badNamespaceRecorder, badNamespaceRequest)
	if badNamespaceRecorder.Code != http.StatusBadRequest {
		t.Errorf("invalid namespace status = %d, want 400", badNamespaceRecorder.Code)
	}
}

func TestHandleRepoEstimatesJSON_BranchResolution(t *testing.T) {
	commitTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	rebasedRun := createTestRun("base-rebased", "rebased-evals", "bbbb222", commitTime, []v1alpha1.EvalStatus{
		{ID: "suite/rebased-eval", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 3},
	})
	rebasedRun.Spec.Model = "google/gemini-2.5-pro"

	mainRun := createTestRun("base-main", "main", "aaaa111", commitTime.Add(-time.Hour), []v1alpha1.EvalStatus{
		{ID: "suite/main-eval", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4},
	})
	mainRun.Spec.Model = "google/gemini-2.5-pro"

	t.Run("NonMainOnlyResolvesAutomatically", func(t *testing.T) {
		server := setupBadgeTestServer(t, rebasedRun)

		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/estimates.json", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}

		var estimate pooling.HistoryEstimate
		if err := json.Unmarshal(recorder.Body.Bytes(), &estimate); err != nil {
			t.Fatalf("unmarshal response: %v", err)
		}
		if estimate.Branch != "rebased-evals" || estimate.RunCount != 1 || len(estimate.Evals) != 1 || estimate.Evals[0].ID != "suite/rebased-eval" {
			t.Fatalf("unexpected non-main estimate: %+v", estimate)
		}
	})

	t.Run("MultiBranchDefaultsToMainAndHonorsExplicitBranch", func(t *testing.T) {
		server := setupBadgeTestServer(t, mainRun, rebasedRun)

		defaultRequest := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/estimates.json", nil)
		defaultRecorder := httptest.NewRecorder()
		server.ServeHTTP(defaultRecorder, defaultRequest)
		if defaultRecorder.Code != http.StatusOK {
			t.Fatalf("default status = %d, want 200", defaultRecorder.Code)
		}
		var defaultEstimate pooling.HistoryEstimate
		if err := json.Unmarshal(defaultRecorder.Body.Bytes(), &defaultEstimate); err != nil {
			t.Fatalf("unmarshal default response: %v", err)
		}
		if defaultEstimate.Branch != "main" || defaultEstimate.RunCount != 1 || len(defaultEstimate.Evals) != 1 || defaultEstimate.Evals[0].ID != "suite/main-eval" {
			t.Fatalf("unexpected default estimate: %+v", defaultEstimate)
		}

		overrideRequest := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/estimates.json?branch=rebased-evals", nil)
		overrideRecorder := httptest.NewRecorder()
		server.ServeHTTP(overrideRecorder, overrideRequest)
		if overrideRecorder.Code != http.StatusOK {
			t.Fatalf("override status = %d, want 200", overrideRecorder.Code)
		}
		var overrideEstimate pooling.HistoryEstimate
		if err := json.Unmarshal(overrideRecorder.Body.Bytes(), &overrideEstimate); err != nil {
			t.Fatalf("unmarshal override response: %v", err)
		}
		if overrideEstimate.Branch != "rebased-evals" || overrideEstimate.RunCount != 1 || len(overrideEstimate.Evals) != 1 || overrideEstimate.Evals[0].ID != "suite/rebased-eval" {
			t.Fatalf("unexpected override estimate: %+v", overrideEstimate)
		}
	})
}
