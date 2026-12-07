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

	run1 := createTestRun("base-111", "main", "1111111", firstCommitTime, []v1alpha1.TaskStatus{
		{
			ID:         "suite/task-1",
			TaskSet:    "k8s-pool",
			Phase:      v1alpha1.TaskPhaseCompleted,
			StartedAt:  &startedFirst,
			FinishedAt: &finishedFirst,
			Samples:    2,
			Successes:  1,
		},
	})
	run1.Spec.Model = "google/gemini-2.5-pro"
	run1.Status.TaskSetPools = []v1alpha1.TaskSetPoolStatus{{
		Name: "k8s-pool",
		Timing: &v1alpha1.TaskSetTimingSummary{
			Setup:    &v1alpha1.TaskSetStepTiming{CompletedCount: 1, FailedCount: 1, TotalDurationMilliseconds: 90000},
			Reset:    &v1alpha1.TaskSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 4000},
			Teardown: &v1alpha1.TaskSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 6000},
		},
	}}

	run2 := createTestRun("base-222", "main", "2222222", secondCommitTime, []v1alpha1.TaskStatus{
		{
			ID:         "suite/task-1",
			TaskSet:    "k8s-pool",
			Phase:      v1alpha1.TaskPhaseCompleted,
			StartedAt:  &startedSecond,
			FinishedAt: &finishedSecond,
			Samples:    2,
			Successes:  2,
		},
	})
	run2.Spec.Model = "google/gemini-2.5-pro"

	otherModelRun := createTestRun("base-old", "main", "0000000", firstCommitTime.Add(-time.Hour), []v1alpha1.TaskStatus{
		{ID: "suite/other-model-task", Phase: v1alpha1.TaskPhaseCompleted, Samples: 1, Successes: 0},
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
	if len(estimate.Tasks) != 1 || estimate.Tasks[0].ID != "suite/task-1" || estimate.Tasks[0].TaskSet != "k8s-pool" {
		t.Fatalf("unexpected tasks: %+v", estimate.Tasks)
	}
	if estimate.Tasks[0].ExpectedDurationSeconds != 45 || estimate.Tasks[0].Samples != 4 || estimate.Tasks[0].Failures != 1 {
		t.Errorf("unexpected task estimate: %+v", estimate.Tasks[0])
	}
	if len(estimate.TaskSets) != 1 || estimate.TaskSets[0].Name != "k8s-pool" || estimate.TaskSets[0].SetupFailureRate != 0.5 {
		t.Errorf("unexpected taskSet estimates: %+v", estimate.TaskSets)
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
	if otherModelEstimate.Model != "google/gemini-2.0-flash" || otherModelEstimate.RunCount != 1 || len(otherModelEstimate.Tasks) != 1 || otherModelEstimate.Tasks[0].ID != "suite/other-model-task" {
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
