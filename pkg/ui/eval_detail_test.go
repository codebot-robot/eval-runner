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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRepoOverview_LinksEveryEvalToPerEvalDetailPage(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)

	rateHalf := 0.5
	ratePass := 1.0
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-release-1",
			Namespace:         "custom-ns",
			CreationTimestamp: metav1.NewTime(now.Add(-15 * time.Minute)),
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "release-v2",
			},
			Annotations: map[string]string{
				"evalrunner.gke-labs.dev/commit-time": now.Add(-15 * time.Minute).Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
			},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "kube-agents/alert-config-terraform-promql-probe",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   1,
					SuccessRate: &rateHalf,
				},
				{
					ID:          "smoke",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     1,
					Successes:   1,
					SuccessRate: &ratePass,
				},
				{
					ID:      "infra/errored-setup",
					Phase:   v1alpha1.EvalPhaseFailed,
					Samples: 0,
					Message: "sandbox startup failed",
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	// Verify links are generated even when artifact storage is not configured.
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?branch=release-v2&namespace=custom-ns", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}

	body := recorder.Body.String()
	for _, expected := range []string{
		`href="/github.com/gke-labs/eval-runner/eval/kube-agents/alert-config-terraform-promql-probe?branch=release-v2&amp;namespace=custom-ns"`,
		`href="/github.com/gke-labs/eval-runner/eval/smoke?branch=release-v2&amp;namespace=custom-ns"`,
		`href="/github.com/gke-labs/eval-runner/eval/infra/errored-setup?branch=release-v2&amp;namespace=custom-ns"`,
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("expected overview body to contain %q, got:\n%s", expected, body)
		}
	}
}

func TestRepoEvalDetail_SlashID_MeanScore_FailedExecutions_AndTrendChart(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}

	evalID := "kube-agents/alert-config-terraform-promql-probe"
	commitOlder := "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	commitMiddle := "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	commitNewest := "3333333ccccccccccccccccccccccccccccccccc"

	singleSampleLog := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "sample-only-1", "passed": false, "score": 0.75, "message": "partial credit on promql probe"}
		]
	}`)
	multiSampleLog := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "sample-1", "passed": true, "score": 1.0, "message": "passed"},
			{"id": "sample-2", "passed": false, "score": 0.0, "message": "failed"}
		]
	}`)

	storedNewest, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: evalID, Commit: commitNewest, Model: "gemini-2.5-pro", SampleCount: 1,
	}, "results.json", singleSampleLog)
	if err != nil {
		t.Fatalf("store newest artifact: %v", err)
	}
	storedOlder, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: evalID, Commit: commitOlder, Model: "gemini-2.5-pro", SampleCount: 2,
	}, "results.json", multiSampleLog)
	if err != nil {
		t.Fatalf("store older artifact: %v", err)
	}
	storedMiddleExtra, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: evalID, Commit: commitMiddle, Model: "gemini-2.5-pro",
	}, "sandbox-stderr.log", []byte("terraform apply timed out\n"))
	if err != nil {
		t.Fatalf("store extra artifact: %v", err)
	}

	meanScoreNewest := 0.75
	rateZero := 0.0
	rateHalf := 0.5

	olderStart := metav1.NewTime(now.Add(-3 * time.Hour))
	olderFinish := metav1.NewTime(now.Add(-3*time.Hour + 90*time.Second))

	middleStart := metav1.NewTime(now.Add(-2 * time.Hour))
	middleFinish := metav1.NewTime(now.Add(-2*time.Hour + 300*time.Second))

	newestStart := metav1.NewTime(now.Add(-30 * time.Minute))
	newestFinish := metav1.NewTime(now.Add(-30*time.Minute + 150*time.Second))

	runOlder := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-1111111",
			Namespace:         "eval-runner",
			CreationTimestamp: olderStart,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-3 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commitOlder},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          evalID,
					EvalSet:     "gcp-fleet-tofu",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   1,
					SuccessRate: &rateHalf,
					LogPath:     storedOlder.Location,
					StartedAt:   &olderStart,
					FinishedAt:  &olderFinish,
					Tokens:      &v1alpha1.EvalTokens{Total: 12400},
				},
			},
		},
	}

	runMiddleFailed := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-2222222",
			Namespace:         "eval-runner",
			CreationTimestamp: middleStart,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-2 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commitMiddle},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseFailed,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:         evalID,
					EvalSet:    "gcp-fleet-tofu",
					Phase:      v1alpha1.EvalPhaseFailed,
					Samples:    0,
					Message:    "sandbox timed out waiting for promql probe",
					StartedAt:  &middleStart,
					FinishedAt: &middleFinish,
					Artifacts: []v1alpha1.EvalArtifact{
						{Name: "sandbox-stderr.log", Path: storedMiddleExtra.Location, SizeBytes: 26},
					},
				},
			},
		},
	}

	runNewest := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-3333333",
			Namespace:         "eval-runner",
			CreationTimestamp: newestStart,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-30 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commitNewest},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          evalID,
					EvalSet:     "gcp-fleet-tofu",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     1,
					Successes:   0,
					SuccessRate: &rateZero,
					MeanScore:   &meanScoreNewest,
					LogPath:     storedNewest.Location,
					StartedAt:   &newestStart,
					FinishedAt:  &newestFinish,
					Tokens:      &v1alpha1.EvalTokens{Total: 41200},
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runOlder, runMiddleFailed, runNewest).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: sink})

	for _, requestPath := range []string{
		"/github.com/gke-labs/eval-runner/eval/" + evalID,
		"/github.com/gke-labs/eval-runner/eval/kube-agents%2Falert-config-terraform-promql-probe",
	} {
		request := httptest.NewRequest(http.MethodGet, requestPath, nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("GET %s: expected 200 OK, got %d: %s", requestPath, recorder.Code, recorder.Body.String())
		}

		body := recorder.Body.String()
		for _, expected := range []string{
			// Breadcrumb & summary metadata
			`<a href="/github.com/gke-labs/eval-runner">eval-runner</a>`,
			`<a href="/github.com/gke-labs/eval-runner#evals">Evals</a>`,
			evalID,
			"gcp-fleet-tofu",
			"0.75",   // MeanScore honored over binary 0/1
			"95% CI", // Confidence interval displayed
			"3</strong> executions",
			"3</strong> samples",
			"2m",                   // Median of scored durations (90s, 150s) -> 120s = 2m
			"Infra error rate 33%", // 1 failed execution out of 3 attempts
			// Multi-commit SVG trend chart rendered
			"<svg ",
			// Execution statuses, error message, tokens, and model
			"Partial",
			"Error",
			"sandbox timed out waiting for promql probe",
			"41,200 tok",
			"12,400 tok",
			"gemini-2.5-pro",
			// Single-sample execution uses ?view=transcript shortcut
			`/github.com/gke-labs/eval-runner/runs/base-3333333/evals/kube-agents%2Falert-config-terraform-promql-probe/samples?view=transcript`,
			"View transcript →",
			// Failed execution with only extra artifacts links to logs
			`/github.com/gke-labs/eval-runner/runs/base-2222222/evals/kube-agents%2Falert-config-terraform-promql-probe/samples#logs-artifacts`,
			"View logs →",
			// Multi-sample execution opens samples list without ?view=transcript
			`href="/github.com/gke-labs/eval-runner/runs/base-1111111/evals/kube-agents%2Falert-config-terraform-promql-probe/samples"`,
			// Secondary Run links
			`href="/github.com/gke-labs/eval-runner/runs/base-3333333"`,
			`href="/github.com/gke-labs/eval-runner/runs/base-2222222"`,
			`href="/github.com/gke-labs/eval-runner/runs/base-1111111"`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("GET %s: expected body to contain %q", requestPath, expected)
			}
		}

		// Verify newest-first ordering inside the Recent Executions table body.
		tableBodyStart := strings.Index(body, "<tbody>")
		if tableBodyStart < 0 {
			t.Fatalf("expected <tbody> in response")
		}
		tableBody := body[tableBodyStart:]
		newestIndex := strings.Index(tableBody, "base-3333333")
		middleIndex := strings.Index(tableBody, "base-2222222")
		olderIndex := strings.Index(tableBody, "base-1111111")
		if newestIndex < 0 || middleIndex < 0 || olderIndex < 0 || !(newestIndex < middleIndex && middleIndex < olderIndex) {
			t.Errorf("expected newest-first run ordering in table body (base-3333333 < base-2222222 < base-1111111), got indices %d, %d, %d", newestIndex, middleIndex, olderIndex)
		}
	}
}

func TestRepoEvalDetail_SingleCommitOmitsTrendChartAndHandlesOnlyFailedEval(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)

	ratePass := 1.0
	rateZero := 0.0
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-single",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-10 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "aaaa111"},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseFailed,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "simple-pass",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     4,
					Successes:   4,
					SuccessRate: &ratePass,
				},
				{
					ID:          "simple-fail",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     1,
					Successes:   0,
					SuccessRate: &rateZero,
				},
				{
					ID:      "only-errored",
					Phase:   v1alpha1.EvalPhaseFailed,
					Samples: 0,
					Message: "container OOMKilled",
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	t.Run("SingleCommitEvalOmitsChart", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/simple-pass", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if strings.Contains(body, "<svg ") {
			t.Errorf("expected single-commit eval detail page to omit trend chart SVG")
		}
		if !strings.Contains(body, "1.00") || !strings.Contains(body, "4/4 (100%)") || !strings.Contains(body, "Pass") {
			t.Errorf("expected passing binary score fallback in body:\n%s", body)
		}
		if strings.Contains(body, "Infra error rate") {
			t.Errorf("expected no infra error rate chip when error rate is 0")
		}
	})

	t.Run("ZeroOfOneCompletedRendersFailChip", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/simple-fail", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if !strings.Contains(body, "0.00") || !strings.Contains(body, "0/1 (0%)") || !strings.Contains(body, "Fail") {
			t.Errorf("expected failing binary score display in body:\n%s", body)
		}
	})

	t.Run("OnlyFailedEvalRenders200WithErrorDetails", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/only-errored", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK for failed-only eval, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			"only-errored",
			"container OOMKilled",
			"Infra error rate 100%",
			"Error",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q, got:\n%s", expected, body)
			}
		}
	})
}

func TestRepoEvalDetail_ActiveBranchResolutionAndNotFound(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)

	ratePass := 1.0
	runOnFeatureBranch := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-rebased-1",
			Namespace:         "custom-ns",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "rebased-evals"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-5 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "bbbb222"},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "kube-agents/feature-eval",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     1,
					Successes:   1,
					SuccessRate: &ratePass,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runOnFeatureBranch).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	t.Run("ResolvesNonMainActiveBranchWhenOmitted", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/kube-agents/feature-eval?namespace=custom-ns", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			"rebased-evals",
			`href="/github.com/gke-labs/eval-runner?branch=rebased-evals&amp;namespace=custom-ns"`,
			`href="/github.com/gke-labs/eval-runner/runs/base-rebased-1?namespace=custom-ns"`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q", expected)
			}
		}
	})

	t.Run("UnknownEvalReturns404WithoutReflectingInput", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/kube-agents/does-not-exist?namespace=custom-ns", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusNotFound {
			t.Fatalf("expected 404 Not Found, got %d", recorder.Code)
		}
		if strings.Contains(recorder.Body.String(), "does-not-exist") {
			t.Errorf("expected 404 body not to reflect unknown eval ID, got %q", recorder.Body.String())
		}
	})

	t.Run("InvalidNamespaceReturns400", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/kube-agents/feature-eval?namespace=INVALID_NS", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusBadRequest {
			t.Fatalf("expected 400 Bad Request, got %d", recorder.Code)
		}
	})
}

func TestSingleSampleTranscriptDirectRedirectAndEvalFirstBreadcrumbs(t *testing.T) {
	scheme := newTestScheme(t)
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}

	commit := "abcdef1234567890"
	singleEvalID := "kube-agents/single-sample-eval"
	multiEvalID := "kube-agents/multi-sample-eval"
	corruptEvalID := "kube-agents/corrupt-log-eval"

	singleResults := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "sample-only-42", "passed": false, "score": 0.0, "message": "probe assertion failed"}
		]
	}`)
	multiResults := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "sample-a", "passed": true, "score": 1.0, "message": "ok"},
			{"id": "sample-b", "passed": false, "score": 0.0, "message": "boom"}
		]
	}`)

	storedSingle, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: singleEvalID, Commit: commit, Model: "gemini-2.5-pro", SampleCount: 1,
	}, "results.json", singleResults)
	if err != nil {
		t.Fatalf("store single results: %v", err)
	}
	storedMulti, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: multiEvalID, Commit: commit, Model: "gemini-2.5-pro", SampleCount: 2,
	}, "results.json", multiResults)
	if err != nil {
		t.Fatalf("store multi results: %v", err)
	}
	storedCorrupt, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: corruptEvalID, Commit: commit, Model: "gemini-2.5-pro",
	}, "results.json", []byte(`{invalid-json`))
	if err != nil {
		t.Fatalf("store corrupt results: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-abcdef1",
			Namespace: "custom-ns",
			Labels: map[string]string{
				"evalrunner.gke-labs.dev/branch": "rebased-evals",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: commit,
			},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:      singleEvalID,
					Phase:   v1alpha1.EvalPhaseCompleted,
					Samples: 1,
					LogPath: storedSingle.Location,
				},
				{
					ID:      multiEvalID,
					Phase:   v1alpha1.EvalPhaseCompleted,
					Samples: 2,
					LogPath: storedMulti.Location,
				},
				{
					ID:      corruptEvalID,
					Phase:   v1alpha1.EvalPhaseFailed,
					Samples: 0,
					LogPath: storedCorrupt.Location,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: sink})

	t.Run("SingleSampleRedirectsDirectlyToTranscriptAndPreservesBranchAndNamespace", func(t *testing.T) {
		request := httptest.NewRequest(
			http.MethodGet,
			"/github.com/gke-labs/eval-runner/runs/base-abcdef1/evals/kube-agents%2Fsingle-sample-eval/samples?view=transcript&branch=rebased-evals&namespace=custom-ns",
			nil,
		)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusFound {
			t.Fatalf("expected 302 Found for 1-sample ?view=transcript, got %d: %s", recorder.Code, recorder.Body.String())
		}
		expectedLocation := "/github.com/gke-labs/eval-runner/runs/base-abcdef1/evals/kube-agents%2Fsingle-sample-eval/samples/sample-only-42?branch=rebased-evals&namespace=custom-ns"
		if location := recorder.Header().Get("Location"); location != expectedLocation {
			t.Fatalf("Location = %q, want %q", location, expectedLocation)
		}

		// Follow the redirect and verify eval-first breadcrumbs and Run badge on the transcript page.
		transcriptRequest := httptest.NewRequest(http.MethodGet, expectedLocation, nil)
		transcriptRecorder := httptest.NewRecorder()
		server.ServeHTTP(transcriptRecorder, transcriptRequest)

		if transcriptRecorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK on transcript page, got %d: %s", transcriptRecorder.Code, transcriptRecorder.Body.String())
		}
		transcriptBody := transcriptRecorder.Body.String()
		for _, expected := range []string{
			`<a href="/github.com/gke-labs/eval-runner?branch=rebased-evals&amp;namespace=custom-ns">Overview</a>`,
			`<a href="/github.com/gke-labs/eval-runner/eval/kube-agents/single-sample-eval?branch=rebased-evals&amp;namespace=custom-ns" class="mono">kube-agents/single-sample-eval</a>`,
			`<span class="mono">Sample sample-only-42</span>`,
			`<a href="/github.com/gke-labs/eval-runner/runs/base-abcdef1?namespace=custom-ns" class="run-meta-badge mono">Run base-abcdef1</a>`,
		} {
			if !strings.Contains(transcriptBody, expected) {
				t.Errorf("expected transcript body to contain %q, got:\n%s", expected, transcriptBody)
			}
		}
	})

	t.Run("MultiSampleViewTranscriptFallsBackToSamplesListWithEvalFirstBreadcrumbs", func(t *testing.T) {
		request := httptest.NewRequest(
			http.MethodGet,
			"/github.com/gke-labs/eval-runner/runs/base-abcdef1/evals/kube-agents%2Fmulti-sample-eval/samples?view=transcript&namespace=custom-ns",
			nil,
		)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK fallback for multi-sample ?view=transcript, got %d", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			"sample-a",
			"sample-b",
			// Infers non-main branch from the baseline Run label when ?branch= is omitted.
			`<a href="/github.com/gke-labs/eval-runner?branch=rebased-evals&amp;namespace=custom-ns">Overview</a>`,
			`<a href="/github.com/gke-labs/eval-runner/eval/kube-agents/multi-sample-eval?branch=rebased-evals&amp;namespace=custom-ns" class="mono">kube-agents/multi-sample-eval</a>`,
			`<a href="/github.com/gke-labs/eval-runner/runs/base-abcdef1?namespace=custom-ns" class="run-meta-badge mono">Run base-abcdef1</a>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected multi-sample list body to contain %q", expected)
			}
		}
	})

	t.Run("UnparsableLogViewTranscriptFallsBackGracefully", func(t *testing.T) {
		request := httptest.NewRequest(
			http.MethodGet,
			"/github.com/gke-labs/eval-runner/runs/base-abcdef1/evals/kube-agents%2Fcorrupt-log-eval/samples?view=transcript&namespace=custom-ns",
			nil,
		)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK graceful fallback for unparsable log, got %d", recorder.Code)
		}
	})
}

func TestRepoEvalDetail_MultiModelLegendEmitsNoZgotmplZ(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)

	rateHigh := 0.9
	rateMid := 0.6

	makeRun := func(name, commit, model string, offset time.Duration, successes int, rate float64) *v1alpha1.Run {
		timestamp := metav1.NewTime(now.Add(offset))
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "eval-runner",
				CreationTimestamp: timestamp,
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": timestamp.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commit},
				Model: model,
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{
						ID:          "kube-agents/multi-model-eval",
						Phase:       v1alpha1.EvalPhaseCompleted,
						Samples:     10,
						Successes:   successes,
						SuccessRate: &rate,
					},
				},
			},
		}
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		makeRun("base-1-pro", "1111111", "gemini-2.5-pro", -2*time.Hour, 9, rateHigh),
		makeRun("base-1-flash", "1111111", "gemini-2.5-flash", -2*time.Hour, 6, rateMid),
		makeRun("base-2-pro", "2222222", "gemini-2.5-pro", -1*time.Hour, 9, rateHigh),
		makeRun("base-2-flash", "2222222", "gemini-2.5-flash", -1*time.Hour, 6, rateMid),
	).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/kube-agents/multi-model-eval", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}
	body := recorder.Body.String()
	if strings.Contains(body, "ZgotmplZ") {
		t.Fatalf("expected no ZgotmplZ in rendered multi-model eval detail page:\n%s", body)
	}
	for _, expected := range []string{
		"gemini-2.5-pro",
		"gemini-2.5-flash",
		`<rect width="10" height="10" rx="2" fill="var(--`,
		`<table class="ci">`,
	} {
		if !strings.Contains(body, expected) {
			t.Errorf("expected body to contain %q", expected)
		}
	}
}

func TestRepoEvalDetail_AllSamplesErroredCompletedEvalConsistency(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)

	rateZero := 0.0
	ratePass := 1.0

	olderStart := metav1.NewTime(now.Add(-2 * time.Hour))
	olderFinish := metav1.NewTime(now.Add(-2*time.Hour + 60*time.Second))
	newestStart := metav1.NewTime(now.Add(-30 * time.Minute))
	newestFinish := metav1.NewTime(now.Add(-30*time.Minute + 300*time.Second))

	runOlderScored := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-1111111",
			Namespace:         "eval-runner",
			CreationTimestamp: olderStart,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": olderStart.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111111"},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "kube-agents/errored-latest",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   2,
					SuccessRate: &ratePass,
					StartedAt:   &olderStart,
					FinishedAt:  &olderFinish,
				},
			},
		},
	}

	runNewestAllErrored := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-2222222",
			Namespace:         "eval-runner",
			CreationTimestamp: newestStart,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": newestStart.Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222222"},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:           "kube-agents/errored-latest",
					Phase:        v1alpha1.EvalPhaseCompleted,
					Samples:      2,
					Successes:    0,
					SuccessRate:  &rateZero,
					ErrorSamples: 2,
					ErrorSummary: "upstream model HTTP 503",
					StartedAt:    &newestStart,
					FinishedAt:   &newestFinish,
				},
				{
					ID:           "kube-agents/only-all-errored",
					Phase:        v1alpha1.EvalPhaseCompleted,
					Samples:      2,
					Successes:    0,
					SuccessRate:  &rateZero,
					ErrorSamples: 2,
					ErrorSummary: "rate limit exceeded",
					StartedAt:    &newestStart,
					FinishedAt:   &newestFinish,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(runOlderScored, runNewestAllErrored).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	t.Run("AllSamplesErroredDoesNotInjectZeroScoreOrChartPointOrSkewScoredDuration", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/kube-agents/errored-latest", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		// Header retains the scored commit (1.00) and scored duration (1m), not 0.00 or 3m.
		for _, expected := range []string{
			`<span class="eval-score-value mono good">1.00</span>`,
			`<span class="eval-meta-label">Median duration</span> <span class="mono">1m</span>`,
			"Infra error rate 50%",
			"upstream model HTTP 503",
			"Error",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q, got:\n%s", expected, body)
			}
		}
		// Only 1 commit has scored samples, so the branch-anchored chart plots that point
		// with trailing blank space and does not inject a 0.00 point or polyline for 2222222.
		if !strings.Contains(body, "Score Over Time") {
			t.Errorf("expected trend chart to render across multi-commit branch window")
		}
		if got := strings.Count(body, "<circle "); got != 1 {
			t.Errorf("expected exactly 1 scored chart point, got %d", got)
		}
		if strings.Contains(body, "<polyline ") {
			t.Errorf("expected no polyline connecting scored commit to all-errored commit")
		}
	})

	t.Run("OnlyAllSamplesErroredShowsUnscoredSummary", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/kube-agents/only-all-errored", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`<span class="eval-score-value mono neutral">—</span>`,
			"No scored samples on main",
			"Infra error rate 100%",
			"rate limit exceeded",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q, got:\n%s", expected, body)
			}
		}
		if strings.Contains(body, "0.00") {
			t.Errorf("expected unscored all-errored eval not to report 0.00")
		}
		if strings.Contains(body, "Score Over Time") {
			t.Errorf("expected trend chart to be omitted when eval has zero scored samples")
		}
	})
}

func TestRepoEvalDetail_CostStatsAndOverviewConsistency(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)

	ratePass := 1.0
	rateHalf := 0.5
	costExecution1 := 0.02
	costExecution2 := 0.06
	costSingle := 0.0035

	run1 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-1111111",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-3 * time.Hour)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-3 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1111111"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "triage/costed-multi",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   1,
					SuccessRate: &rateHalf,
					CostUSD:     &costExecution1,
					CostSource:  v1alpha1.CostSourceConfigMap,
				},
				{
					ID:          "triage/costed-single",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   2,
					SuccessRate: &ratePass,
					CostUSD:     &costSingle,
					CostSource:  v1alpha1.CostSourceConfigMap,
				},
			},
		},
	}

	run2 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-2222222",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-2 * time.Hour)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-2 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "2222222"},
			Model: "google/gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "triage/costed-multi",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   2,
					SuccessRate: &ratePass,
					CostUSD:     &costExecution2,
					CostSource:  v1alpha1.CostSourceDefault,
				},
				{
					ID:          "triage/unpriced",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   2,
					SuccessRate: &ratePass,
				},
			},
		},
	}

	// Third run has no CostUSD on triage/costed-multi so the executions table shows "—" for it.
	run3 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-3333333",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Hour)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-1 * time.Hour).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "3333333"},
			Model: "custom/unpriced-model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "triage/costed-multi",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     2,
					Successes:   2,
					SuccessRate: &ratePass,
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run1, run2, run3).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	t.Run("MultipleCostedExecutionsShowMedianTotalAndPerExecutionCosts", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/triage/costed-multi", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`title="default prices"`,
			`Median cost`,
			`$0.04`,
			`$0.08`,
			`total`,
			`Cost</th>`,
			`title="default prices">$0.06</td>`,
			`title="configmap prices">$0.02</td>`,
			`>—</td>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected eval detail body to contain %q, got:\n%s", expected, body)
			}
		}

		// Verify Repository Overview agrees on $0.04 median cost for google/gemini-2.5-pro
		// in both default Model Comparison mode and single-model (?model=) mode.
		overviewRequest := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner", nil)
		overviewRecorder := httptest.NewRecorder()
		server.ServeHTTP(overviewRecorder, overviewRequest)
		if overviewRecorder.Code != http.StatusOK {
			t.Fatalf("overview status = %d, want 200", overviewRecorder.Code)
		}
		if !strings.Contains(overviewRecorder.Body.String(), `title="Median cost across 2 executions (default prices)">· $0.04</span>`) {
			t.Errorf("expected multi-model compare overview to agree on $0.04 median cost for triage/costed-multi")
		}

		filteredOverviewRequest := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner?model=google/gemini-2.5-pro", nil)
		filteredOverviewRecorder := httptest.NewRecorder()
		server.ServeHTTP(filteredOverviewRecorder, filteredOverviewRequest)
		if filteredOverviewRecorder.Code != http.StatusOK {
			t.Fatalf("filtered overview status = %d, want 200", filteredOverviewRecorder.Code)
		}
		if !strings.Contains(filteredOverviewRecorder.Body.String(), `title="Median cost across 2 executions (default prices)">$0.04</td>`) {
			t.Errorf("expected model-filtered overview to agree on $0.04 median cost for triage/costed-multi")
		}
	})

	t.Run("SingleCostedExecutionOmitsRedundantTotalSuffix", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/triage/costed-single", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`Median cost`,
			`title="configmap prices">$0.0035</td>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected single-execution eval detail body to contain %q, got:\n%s", expected, body)
			}
		}
		if strings.Contains(body, `total</span>`) {
			t.Errorf("did not expect redundant total suffix for single costed execution")
		}
	})

	t.Run("UnpricedEvalOmitsCostChipAndCostColumn", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/triage/unpriced", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, unexpected := range []string{
			`Median cost`,
			`Cost</th>`,
		} {
			if strings.Contains(body, unexpected) {
				t.Errorf("did not expect unpriced eval detail body to contain %q", unexpected)
			}
		}
	})
}

func TestRepoEvalDetail_MultiModelNoCrossModelPoolingAndFilter(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	rateHigh := 0.90
	rateLow := 0.30

	flashRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-flash-eval",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-5 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-5 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Model: "gemini-3.8-flash",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "cccc1111dddd2222"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/multi-model-eval", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 9, SuccessRate: &rateHigh},
			},
		},
	}

	neonRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "base-neon-eval",
			Namespace:         "eval-runner",
			CreationTimestamp: metav1.NewTime(now.Add(-10 * time.Minute)),
			Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-5 * time.Minute).Format(time.RFC3339)},
		},
		Spec: v1alpha1.RunSpec{
			Model: "neon",
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "cccc1111dddd2222"},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "suite/multi-model-eval", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 10, Successes: 3, SuccessRate: &rateLow},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(flashRun, neonRun).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	t.Run("UnfilteredShowsPerModelScoresWithoutPooling", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/suite/multi-model-eval", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		if strings.Contains(body, "ZgotmplZ") {
			t.Fatalf("unexpected ZgotmplZ in multi-model eval detail HTML")
		}
		// Must NOT pool 0.90 and 0.30 into a single 0.60 headline score.
		if strings.Contains(body, `>0.60<`) {
			t.Errorf("expected eval detail not to pool gemini-3.8-flash and neon into 0.60")
		}
		for _, expected := range []string{
			"All models",
			"gemini-3.8-flash",
			"neon",
			`>0.90<`,
			`>0.30<`,
			"base-flash-eval",
			"base-neon-eval",
			`href="/github.com/gke-labs/eval-runner/eval/suite/multi-model-eval?model=neon"`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected multi-model eval detail to contain %q", expected)
			}
		}
	})

	t.Run("FilteredByModelShowsSingleModelHeadlineAndExecutions", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/suite/multi-model-eval?model=neon", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`<span class="eval-meta-label">Model</span> <span class="mono">neon</span>`,
			`<span class="eval-score-value mono bad">0.30</span>`,
			"base-neon-eval",
			`href="/github.com/gke-labs/eval-runner?model=neon"`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected model=neon eval detail to contain %q", expected)
			}
		}
		if strings.Contains(body, "base-flash-eval") {
			t.Errorf("did not expect gemini-3.8-flash execution in model=neon filtered view")
		}
	})

	t.Run("UnknownModelRendersEmptyStateWithFilterLinks", func(t *testing.T) {
		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/suite/multi-model-eval?model=unknown-model", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			`No executions recorded for model <code class="mono">unknown-model</code>`,
			"All models",
			"gemini-3.8-flash",
			"neon",
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected unknown-model eval detail to contain %q", expected)
			}
		}
	})

	t.Run("ErroredOnlyModelColorMatchesScoredChartLines", func(t *testing.T) {
		rate70 := 0.70
		rate85 := 0.85
		erroredAlphaRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "base-alpha-err",
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(now.Add(-1 * time.Minute)),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": now.Add(-1 * time.Minute).Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Model: "alpha-errored",
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "eeee1111ffff2222"},
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseFailed,
				Evals: []v1alpha1.EvalStatus{
					{ID: "suite/multi-model-eval", EvalSet: "core", Phase: v1alpha1.EvalPhaseFailed, Samples: 2, ErrorSamples: 2, ErrorSummary: "backend error"},
				},
			},
		}
		flashSecondCommitRun := flashRun.DeepCopy()
		flashSecondCommitRun.Name = "base-flash-eval-2"
		flashSecondCommitRun.CreationTimestamp = metav1.NewTime(now.Add(-2 * time.Minute))
		flashSecondCommitRun.Annotations["evalrunner.gke-labs.dev/commit-time"] = now.Add(-2 * time.Minute).Format(time.RFC3339)
		flashSecondCommitRun.Spec.Repo.Commit = "eeee1111ffff2222"
		flashSecondCommitRun.Status.Evals[0].SuccessRate = &rate85
		flashSecondCommitRun.Status.Evals[0].Successes = 8

		neonSecondCommitRun := neonRun.DeepCopy()
		neonSecondCommitRun.Name = "base-neon-eval-2"
		neonSecondCommitRun.CreationTimestamp = metav1.NewTime(now.Add(-3 * time.Minute))
		neonSecondCommitRun.Annotations["evalrunner.gke-labs.dev/commit-time"] = now.Add(-2 * time.Minute).Format(time.RFC3339)
		neonSecondCommitRun.Spec.Repo.Commit = "eeee1111ffff2222"
		neonSecondCommitRun.Status.Evals[0].SuccessRate = &rate70
		neonSecondCommitRun.Status.Evals[0].Successes = 7

		colorClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
			erroredAlphaRun, flashRun, neonRun, flashSecondCommitRun, neonSecondCommitRun,
		).Build()
		colorServer := NewServer(Config{Client: colorClient, DefaultNamespace: "eval-runner"})

		request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/suite/multi-model-eval", nil)
		recorder := httptest.NewRecorder()
		colorServer.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		body := recorder.Body.String()
		// Alphabetical palette assignment: alpha-errored -> var(--indigo), gemini-3.8-flash -> var(--teal), neon -> #d97706.
		// Chart lines must use var(--teal) and #d97706 to match the model pill and card swatches.
		for _, expected := range []string{
			`stroke="var(--teal)"`,
			`stroke="#d97706"`,
			`<rect width="10" height="10" rx="2" fill="var(--teal)"/>`,
			`<rect width="10" height="10" rx="2" fill="#d97706"/>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected chart lines and swatches to share consistent colors (%q)", expected)
			}
		}
		if strings.Contains(body, `stroke="var(--indigo)"`) {
			t.Errorf("expected chart not to reassign var(--indigo) from alpha-errored to a scored model")
		}
	})
}

func TestFormatEvalExecutionTimestamp(t *testing.T) {
	now := time.Now().UTC().Truncate(time.Second)
	commitTime := now.Add(-4*time.Hour - 30*time.Minute)
	executionTime := now.Add(-1*time.Hour - 30*time.Minute)
	commitUTC := commitTime.Format(time.RFC3339)
	executionUTC := executionTime.Format(time.RFC3339)

	tests := []struct {
		name          string
		commitTime    time.Time
		executionTime time.Time
		wantTimeStr   string
		wantTimeUTC   string
	}{
		{
			name:          "CommitAndDifferentExecutionTime",
			commitTime:    commitTime,
			executionTime: executionTime,
			wantTimeStr:   "4h",
			wantTimeUTC:   "Committed " + commitUTC + " · ran " + executionUTC,
		},
		{
			name:          "CommitAndEqualExecutionTime",
			commitTime:    commitTime,
			executionTime: commitTime.Add(500 * time.Millisecond),
			wantTimeStr:   "4h",
			wantTimeUTC:   commitUTC,
		},
		{
			name:        "CommitTimeOnly",
			commitTime:  commitTime,
			wantTimeStr: "4h",
			wantTimeUTC: commitUTC,
		},
		{
			name:          "ZeroCommitTimeFallsBackToExecutionTime",
			executionTime: executionTime,
			wantTimeStr:   "1h",
			wantTimeUTC:   executionUTC,
		},
		{
			name:        "BothZero",
			wantTimeStr: "—",
			wantTimeUTC: "",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			gotTimeStr, gotTimeUTC := formatEvalExecutionTimestamp(testCase.commitTime, testCase.executionTime)
			if gotTimeStr != testCase.wantTimeStr || gotTimeUTC != testCase.wantTimeUTC {
				t.Errorf("formatEvalExecutionTimestamp() = (%q, %q), want (%q, %q)", gotTimeStr, gotTimeUTC, testCase.wantTimeStr, testCase.wantTimeUTC)
			}
		})
	}
}

func TestRepoEvalDetail_DisplaysCommitTimeMatchingSortOrder(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Now().UTC().Truncate(time.Second)
	ratePass := 1.0

	newerCommitTime := now.Add(-4*time.Hour - 30*time.Minute)
	newerFinishTime := metav1.NewTime(now.Add(-3*time.Hour - 30*time.Minute))
	olderCommitTime := now.Add(-6*time.Hour - 30*time.Minute)
	olderFinishTime := metav1.NewTime(now.Add(-1*time.Hour - 30*time.Minute))
	oldestCommitTime := now.Add(-8*time.Hour - 30*time.Minute)

	makeRun := func(name, commit string, commitTime time.Time, runPhase v1alpha1.RunPhase, evalStatus v1alpha1.EvalStatus) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(commitTime),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": commitTime.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commit},
				Model: "gemini-2.5-pro",
			},
			Status: v1alpha1.RunStatus{
				Phase: runPhase,
				Evals: []v1alpha1.EvalStatus{evalStatus},
			},
		}
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		makeRun("base-2222222", "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", newerCommitTime, v1alpha1.RunPhaseFailed, v1alpha1.EvalStatus{
			ID:         "suite/commit-order",
			Phase:      v1alpha1.EvalPhaseFailed,
			Message:    "prebuild failed",
			FinishedAt: &newerFinishTime,
		}),
		makeRun("base-1111111", "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", olderCommitTime, v1alpha1.RunPhaseCompleted, v1alpha1.EvalStatus{
			ID:          "suite/commit-order",
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     2,
			Successes:   2,
			SuccessRate: &ratePass,
			FinishedAt:  &olderFinishTime,
		}),
		makeRun("base-0000000", "0000000000000000000000000000000000000000", oldestCommitTime, v1alpha1.RunPhaseCompleted, v1alpha1.EvalStatus{
			ID:          "suite/commit-order",
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     1,
			Successes:   1,
			SuccessRate: &ratePass,
		}),
	).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner"})

	request := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/suite/commit-order", nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)

	if recorder.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
	}

	body := recorder.Body.String()
	newerTooltip := "Committed " + newerCommitTime.Format(time.RFC3339) + " · ran " + newerFinishTime.UTC().Format(time.RFC3339)
	olderTooltip := "Committed " + olderCommitTime.Format(time.RFC3339) + " · ran " + olderFinishTime.UTC().Format(time.RFC3339)
	oldestTooltip := oldestCommitTime.Format(time.RFC3339)

	// Header "Latest commit" chip matches the newest commit's commitTime and tooltip.
	expectedHeader := `<span class="eval-meta-label">Latest commit</span> <a href="/github.com/gke-labs/eval-runner/runs/base-2222222" class="mono">2222222</a> · <span class="ts" title="` + newerTooltip + `">4h</span>`
	if !strings.Contains(body, expectedHeader) {
		t.Errorf("expected header to contain %q", expectedHeader)
	}

	// Table rows display commitTime ages in monotonic newest-first order (4h, 6h, 8h) with UTC tooltips.
	tableBodyStart := strings.Index(body, "<tbody>")
	if tableBodyStart < 0 {
		t.Fatalf("expected <tbody> in response")
	}
	tableBody := body[tableBodyStart:]
	newerCell := `<div class="exec-sub-meta ts" title="` + newerTooltip + `">4h</div>`
	olderCell := `<div class="exec-sub-meta ts" title="` + olderTooltip + `">6h</div>`
	oldestCell := `<div class="exec-sub-meta ts" title="` + oldestTooltip + `">8h</div>`

	newerIndex := strings.Index(tableBody, newerCell)
	olderIndex := strings.Index(tableBody, olderCell)
	oldestIndex := strings.Index(tableBody, oldestCell)
	if newerIndex < 0 || olderIndex < 0 || oldestIndex < 0 || !(newerIndex < olderIndex && olderIndex < oldestIndex) {
		t.Errorf("expected commit-time cells in newest-first order (4h < 6h < 8h), got indices %d, %d, %d in:\n%s", newerIndex, olderIndex, oldestIndex, tableBody)
	}
}

func TestRepoEvalDetail_TrendChartAnchorsToBranchSpanWithGaps(t *testing.T) {
	baseTime := time.Date(2026, 10, 20, 0, 0, 0, 0, time.UTC)
	repo := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	repoURL := "https://github.com/gke-labs/eval-runner.git"

	makeRun := func(name, commit, model string, offset time.Duration, phase v1alpha1.RunPhase, evals []v1alpha1.EvalStatus) v1alpha1.Run {
		commitTime := baseTime.Add(offset)
		return v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(commitTime),
				Labels:            map[string]string{"evalrunner.gke-labs.dev/branch": "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": commitTime.Format(time.RFC3339)},
			},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: commit},
				Model: model,
			},
			Status: v1alpha1.RunStatus{
				Phase: phase,
				Evals: evals,
			},
		}
	}
	scoredEval := func(id string, successes, samples int) v1alpha1.EvalStatus {
		rate := float64(successes) / float64(samples)
		return v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     samples,
			Successes:   successes,
			SuccessRate: &rate,
		}
	}

	// 6-hour branch window: scored at 0h, 1h, [gap at 2h failed prebuild], 3h, 4h,
	// followed by a newer branch commit at 6h where target eval was removed from .evals/list.
	runs := []v1alpha1.Run{
		makeRun("base-1111111", "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "gemini-2.5-pro", 0, v1alpha1.RunPhaseCompleted, []v1alpha1.EvalStatus{
			scoredEval("suite/target", 5, 10),
			scoredEval("suite/once", 8, 10),
		}),
		makeRun("base-2222222", "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "gemini-2.5-pro", 1*time.Hour, v1alpha1.RunPhaseCompleted, []v1alpha1.EvalStatus{
			scoredEval("suite/target", 7, 10),
		}),
		makeRun("base-3333333", "3333333ccccccccccccccccccccccccccccccccc", "gemini-2.5-pro", 2*time.Hour, v1alpha1.RunPhaseFailed, []v1alpha1.EvalStatus{
			{ID: "suite/target", Phase: v1alpha1.EvalPhaseFailed, Samples: 0, Message: "prebuild failed"},
			{ID: "suite/never-scored", Phase: v1alpha1.EvalPhaseFailed, Samples: 0, Message: "prebuild failed"},
		}),
		makeRun("base-4444444", "4444444ddddddddddddddddddddddddddddddddd", "gemini-2.5-pro", 3*time.Hour, v1alpha1.RunPhaseCompleted, []v1alpha1.EvalStatus{
			scoredEval("suite/target", 8, 10),
		}),
		makeRun("base-5555555", "5555555eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee", "gemini-2.5-pro", 4*time.Hour, v1alpha1.RunPhaseCompleted, []v1alpha1.EvalStatus{
			scoredEval("suite/target", 9, 10),
		}),
		makeRun("base-6666666", "6666666fffffffffffffffffffffffffffffffff", "gemini-2.5-flash", 6*time.Hour, v1alpha1.RunPhaseCompleted, []v1alpha1.EvalStatus{
			scoredEval("suite/other", 10, 10),
		}),
	}
	seriesRuns := collectSeries(runs, repo, "main", "")

	t.Run("InteriorGapAndTrailingBlankSpace", func(t *testing.T) {
		allCollection := collectEvalExecutions(seriesRuns, "suite/target")
		view := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "", "suite/target", seriesRuns, allCollection, evalExecutionCollection{}, false)

		if !view.HasTrendChart {
			t.Fatalf("expected HasTrendChart = true")
		}
		if view.FirstCommitShort != "1111111" || view.LastCommitShort != "6666666" {
			t.Errorf("commit span = %q -> %q, want %q -> %q", view.FirstCommitShort, view.LastCommitShort, "1111111", "6666666")
		}
		if len(view.SVG.XAxisTicks) != 3 ||
			view.SVG.XAxisTicks[0].Text != "Oct 20 00:00 UTC" ||
			view.SVG.XAxisTicks[1].Text != "Oct 20 03:00 UTC" ||
			view.SVG.XAxisTicks[2].Text != "Oct 20 06:00 UTC" {
			t.Errorf("unexpected XAxisTicks: %+v", view.SVG.XAxisTicks)
		}

		// Expect 4 scored circles at 0h (60.0), 1h (146.7), 3h (320.0), 4h (406.7);
		// none at the 2h failed prebuild or 6h trailing branch commit (580.0).
		wantCX := []float64{60.0, 146.7, 320.0, 406.7}
		if len(view.SVG.Circles) != len(wantCX) {
			t.Fatalf("got %d circles, want %d (%+v)", len(view.SVG.Circles), len(wantCX), view.SVG.Circles)
		}
		for i, want := range wantCX {
			if view.SVG.Circles[i].CX != want {
				t.Errorf("circle[%d].CX = %v, want %v", i, view.SVG.Circles[i].CX, want)
			}
		}

		// Interior gap at 2h must break both the polyline and CI band into 2 separate segments
		// that stop at 406.7 rather than stretching to the right edge (580.0).
		if len(view.SVG.Polylines) != 2 {
			t.Fatalf("got %d polylines, want 2 split across interior gap: %+v", len(view.SVG.Polylines), view.SVG.Polylines)
		}
		if !strings.Contains(view.SVG.Polylines[0].Points, "60.0,") || !strings.Contains(view.SVG.Polylines[0].Points, "146.7,") || strings.Contains(view.SVG.Polylines[0].Points, "320.0,") {
			t.Errorf("first polyline should span 0h..1h only, got %q", view.SVG.Polylines[0].Points)
		}
		if !strings.Contains(view.SVG.Polylines[1].Points, "320.0,") || !strings.Contains(view.SVG.Polylines[1].Points, "406.7,") || strings.Contains(view.SVG.Polylines[1].Points, "580.0,") {
			t.Errorf("second polyline should span 3h..4h with trailing blank space before 580.0, got %q", view.SVG.Polylines[1].Points)
		}
		if len(view.SVG.Polygons) != 2 {
			t.Errorf("got %d CI polygons, want 2 split across interior gap", len(view.SVG.Polygons))
		}
	})

	t.Run("ModelFilterKeepsBranchTimeWindow", func(t *testing.T) {
		allCollection := collectEvalExecutions(seriesRuns, "suite/target")
		view := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "gemini-2.5-pro", "suite/target", seriesRuns, allCollection, evalExecutionCollection{}, false)

		if !view.HasTrendChart {
			t.Fatalf("expected HasTrendChart = true under model filter")
		}
		if view.LastCommitShort != "6666666" {
			t.Errorf("LastCommitShort = %q, want %q from full branch series", view.LastCommitShort, "6666666")
		}
		if len(view.SVG.Circles) != 4 || view.SVG.Circles[3].CX != 406.7 {
			t.Errorf("expected rightmost circle at 406.7 leaving trailing blank space, got %+v", view.SVG.Circles)
		}
	})

	t.Run("SingleScoredPointRendersInBranchWindowAndZeroScoredOmitsChart", func(t *testing.T) {
		onceCollection := collectEvalExecutions(seriesRuns, "suite/once")
		onceView := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "", "suite/once", seriesRuns, onceCollection, evalExecutionCollection{}, false)
		if !onceView.HasTrendChart || len(onceView.SVG.Circles) != 1 || onceView.SVG.Circles[0].CX != 60.0 || len(onceView.SVG.Polylines) != 0 {
			t.Errorf("expected 1 point at x=60.0 with trailing blank space and no polyline, got has=%v circles=%+v lines=%+v",
				onceView.HasTrendChart, onceView.SVG.Circles, onceView.SVG.Polylines)
		}
		if onceView.FirstCommitShort != "1111111" || onceView.LastCommitShort != "6666666" {
			t.Errorf("single-point commit span = %q -> %q, want %q -> %q", onceView.FirstCommitShort, onceView.LastCommitShort, "1111111", "6666666")
		}

		unscoredCollection := collectEvalExecutions(seriesRuns, "suite/never-scored")
		unscoredView := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "", "suite/never-scored", seriesRuns, unscoredCollection, evalExecutionCollection{}, false)
		if unscoredView.HasTrendChart {
			t.Errorf("expected HasTrendChart = false when eval has zero scored observations")
		}
	})
}

func TestRepoEvalDetail_RecentPullRequestRunsAndUnpollutedMainStats(t *testing.T) {
	scheme := newTestScheme(t)
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

	evalID := "suite/red-to-green"
	prOnlyEvalID := "suite/new-on-pr"
	repo := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	storedPRLog, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
		EvalID: evalID, Commit: "cccc333333333333", Model: "gemini-2.5-pro", SampleCount: 1,
	}, "results.json", []byte(`{"schemaVersion":1,"samples":[{"id":"s1","passed":true,"score":1.0}]}`))
	if err != nil {
		t.Fatalf("store PR artifact: %v", err)
	}

	rateZero, ratePass := 0.0, 1.0
	mainCost, prCost := 0.02, 0.15
	makeRun := func(name, repoURL, commit, model string, labels map[string]string, at time.Time, evals []v1alpha1.EvalStatus) v1alpha1.Run {
		ts := metav1.NewTime(at)
		var annotations map[string]string
		if labels[consumer.LabelBranch] != "" {
			annotations = map[string]string{"evalrunner.gke-labs.dev/commit-time": at.Format(time.RFC3339)}
		}
		return v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", CreationTimestamp: ts, Labels: labels, Annotations: annotations},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}, Model: model},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: evals},
		}
	}

	mainStart1, mainFinish1 := metav1.NewTime(now.Add(-4*time.Hour)), metav1.NewTime(now.Add(-4*time.Hour+60*time.Second))
	mainStart2, mainFinish2 := metav1.NewTime(now.Add(-3*time.Hour)), metav1.NewTime(now.Add(-3*time.Hour+60*time.Second))
	prStart, prFinish := metav1.NewTime(now.Add(-20*time.Minute)), metav1.NewTime(now.Add(-20*time.Minute+300*time.Second))

	repoURL := "https://github.com/gke-labs/eval-runner.git"
	runs := []v1alpha1.Run{
		makeRun("base-1111111", repoURL, "1111111aaaaaaaaa", "gemini-2.5-pro", map[string]string{consumer.LabelBranch: "main"}, mainStart1.Time, []v1alpha1.EvalStatus{
			{ID: evalID, EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 0, SuccessRate: &rateZero, StartedAt: &mainStart1, FinishedAt: &mainFinish1, CostUSD: &mainCost, CostSource: v1alpha1.CostSourceDefault},
		}),
		makeRun("base-2222222", repoURL, "2222222bbbbbbbbb", "gemini-2.5-pro", map[string]string{consumer.LabelBranch: "main"}, mainStart2.Time, []v1alpha1.EvalStatus{
			{ID: evalID, EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 0, SuccessRate: &rateZero, StartedAt: &mainStart2, FinishedAt: &mainFinish2, CostUSD: &mainCost, CostSource: v1alpha1.CostSourceDefault},
		}),
		// Fork PR run targeting gke-labs/eval-runner turning the failing main eval green.
		makeRun("pr-42-cccc333", "https://github.com/contributor/eval-runner.git", "cccc333333333333", "gemini-2.5-pro",
			map[string]string{consumer.LabelPR: "42", consumer.LabelTargetRepo: "gke-labs_eval-runner"}, prStart.Time, []v1alpha1.EvalStatus{
				{ID: evalID, EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 1, SuccessRate: &ratePass, StartedAt: &prStart, FinishedAt: &prFinish, CostUSD: &prCost, CostSource: v1alpha1.CostSourceConfigMap, LogPath: storedPRLog.Location},
				{ID: prOnlyEvalID, EvalSet: "experimental", Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 1, SuccessRate: &ratePass, StartedAt: &prStart, FinishedAt: &prFinish, CostUSD: &prCost, CostSource: v1alpha1.CostSourceConfigMap, LogPath: storedPRLog.Location},
			}),
		makeRun("pr-41-dddd444", repoURL, "dddd444444444444", "gemini-2.5-flash", map[string]string{consumer.LabelPR: "41"}, now.Add(-1*time.Hour), []v1alpha1.EvalStatus{
			{ID: evalID, Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 1, SuccessRate: &ratePass},
		}),
		makeRun("pr-99-other-repo", "https://github.com/other-org/other-repo.git", "eeee555555555555", "gemini-2.5-pro",
			map[string]string{consumer.LabelPR: "99", consumer.LabelTargetRepo: "other-org_other-repo"}, prStart.Time, []v1alpha1.EvalStatus{
				{ID: evalID, Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 1, SuccessRate: &ratePass},
			}),
	}

	t.Run("ViewModelExposesPRRunsWithoutPollutingMain", func(t *testing.T) {
		seriesRuns := collectSeries(runs, repo, "main", "")
		mainCollection := collectEvalExecutions(seriesRuns, evalID)
		prCollection := collectEvalExecutions(collectPullRequestRuns(runs, repo), evalID)
		view := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "", evalID, seriesRuns, mainCollection, prCollection, true)

		if !view.HasScore || view.ScoreStr != "0.00" || view.MedianDurationStr != "1m" || view.MedianCostStr != "$0.02" || view.TotalExecutions != 2 {
			t.Errorf("main stats polluted: hasScore=%v score=%q dur=%q cost=%q execs=%d",
				view.HasScore, view.ScoreStr, view.MedianDurationStr, view.MedianCostStr, view.TotalExecutions)
		}
		if view.HasMultipleModels || len(view.SVG.Circles) != 2 || view.LastCommitShort != "2222222" {
			t.Errorf("main chart or models polluted: multi=%v circles=%d lastCommit=%q",
				view.HasMultipleModels, len(view.SVG.Circles), view.LastCommitShort)
		}
		if len(view.PullRequestExecutions) != 2 || !view.HasPullRequestCost {
			t.Fatalf("got %d PR rows (hasCost=%v), want 2 (hasCost=true)", len(view.PullRequestExecutions), view.HasPullRequestCost)
		}
		pr42 := view.PullRequestExecutions[0]
		if pr42.PullRequestNumber != 42 || pr42.PullRequestLink != "/github.com/gke-labs/eval-runner/pulls/42" ||
			pr42.CommitShort != "cccc333" || pr42.StatusLabel != "Pass" || pr42.DurationStr != "5m" || pr42.CostStr != "$0.15" ||
			pr42.ActionLink != "/github.com/gke-labs/eval-runner/runs/pr-42-cccc333/evals/suite%2Fred-to-green/samples?view=transcript" {
			t.Errorf("unexpected PR #42 row: %+v", pr42)
		}
		if view.PullRequestExecutions[1].PullRequestNumber != 41 {
			t.Errorf("second PR row = #%d, want #41", view.PullRequestExecutions[1].PullRequestNumber)
		}
	})

	objects := make([]client.Object, len(runs))
	for i := range runs {
		objects[i] = runs[i].DeepCopy()
	}
	server := NewServer(Config{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).Build(), DefaultNamespace: "eval-runner", ArtifactSink: sink})

	t.Run("RendersRecentPRRunsSectionAlongsideMainAndFiltersByModel", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/"+evalID, nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if strings.Contains(body, "ZgotmplZ") || strings.Contains(body, "pr-99-other-repo") {
			t.Errorf("unexpected ZgotmplZ or other-repo PR run in response")
		}
		for _, expected := range []string{
			"Recent PR Runs",
			`href="/github.com/gke-labs/eval-runner/pulls/42"`,
			">#42</a>",
			"cccc333",
			"$0.15",
			"5m",
			`/github.com/gke-labs/eval-runner/runs/pr-42-cccc333/evals/suite%2Fred-to-green/samples?view=transcript`,
			`<span class="eval-score-value mono bad">0.00</span>`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected body to contain %q", expected)
			}
		}

		filteredRec := httptest.NewRecorder()
		server.ServeHTTP(filteredRec, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/"+evalID+"?model=gemini-2.5-pro", nil))
		if filteredRec.Code != http.StatusOK || !strings.Contains(filteredRec.Body.String(), "pr-42-cccc333") || strings.Contains(filteredRec.Body.String(), "pr-41-dddd444") {
			t.Errorf("expected ?model= filter to keep pr-42-cccc333 and exclude pr-41-dddd444 (status=%d)", filteredRec.Code)
		}
	})

	t.Run("PROnlyEvalRenders200WithoutMainHistory", func(t *testing.T) {
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/eval/"+prOnlyEvalID, nil))
		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		for _, expected := range []string{
			prOnlyEvalID, "experimental", "No baseline executions on main yet", "Recent PR Runs",
			`href="/github.com/gke-labs/eval-runner/pulls/42"`, "cccc333", "$0.15",
			`/github.com/gke-labs/eval-runner/runs/pr-42-cccc333/evals/suite%2Fnew-on-pr/samples?view=transcript`,
		} {
			if !strings.Contains(body, expected) {
				t.Errorf("expected PR-only eval body to contain %q", expected)
			}
		}
		if strings.Contains(body, "Recent Executions") {
			t.Errorf("did not expect empty baseline Recent Executions table for PR-only eval")
		}
	})
}

func TestRepoEvalDetail_JSONEndpoint(t *testing.T) {
	scheme := newTestScheme(t)
	now := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	repoURL := "https://github.com/gke-labs/eval-runner.git"
	rateHalf, rateThreeQuarters, ratePass := 0.5, 0.75, 1.0
	costBase, costPR := 0.04, 0.12

	makeRun := func(name, commit, model string, labels map[string]string, at time.Time, evals []v1alpha1.EvalStatus) *v1alpha1.Run {
		ts := metav1.NewTime(at)
		var annotations map[string]string
		if labels[consumer.LabelBranch] != "" {
			annotations = map[string]string{"evalrunner.gke-labs.dev/commit-time": at.Format(time.RFC3339)}
		}
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", CreationTimestamp: ts, Labels: labels, Annotations: annotations},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}, Model: model},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: evals},
		}
	}

	t1Start, t1Finish := metav1.NewTime(now.Add(-3*time.Hour)), metav1.NewTime(now.Add(-3*time.Hour+45*time.Second))
	t2Start, t2Finish := metav1.NewTime(now.Add(-2*time.Hour)), metav1.NewTime(now.Add(-2*time.Hour+60*time.Second))
	prStart, prFinish := metav1.NewTime(now.Add(-30*time.Minute)), metav1.NewTime(now.Add(-30*time.Minute+90*time.Second))

	runs := []client.Object{
		makeRun("base-1111111", "1111111aaaaaaaaa", "gemini-2.5-pro", map[string]string{consumer.LabelBranch: "main"}, t1Start.Time, []v1alpha1.EvalStatus{
			{ID: "docs/readme", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 2, ErrorSamples: 1, ErrorSummary: "sandbox OOM", SuccessRate: &rateHalf, StartedAt: &t1Start, FinishedAt: &t1Finish, CostUSD: &costBase},
			{ID: "configs/schema.json", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 2, SuccessRate: &ratePass},
			{ID: "docs/notes.md", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 2, SuccessRate: &ratePass},
		}),
		makeRun("base-2222222-pro", "2222222bbbbbbbbb", "gemini-2.5-pro", map[string]string{consumer.LabelBranch: "main"}, t2Start.Time, []v1alpha1.EvalStatus{
			{ID: "docs/readme", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 3, SuccessRate: &rateThreeQuarters, StartedAt: &t2Start, FinishedAt: &t2Finish, CostUSD: &costBase},
		}),
		makeRun("base-2222222-flash", "2222222bbbbbbbbb", "gemini-2.5-flash", map[string]string{consumer.LabelBranch: "main"}, t2Start.Time, []v1alpha1.EvalStatus{
			{ID: "docs/readme", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 4, Successes: 4, SuccessRate: &ratePass},
		}),
		makeRun("base-release-3333333", "3333333ccccccccc", "gemini-2.5-pro", map[string]string{consumer.LabelBranch: "release"}, t2Start.Time, []v1alpha1.EvalStatus{
			{ID: "docs/readme", EvalSet: "release-set", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 2, SuccessRate: &ratePass},
		}),
		makeRun("pr-42-dddd444", "dddd444444444444", "gemini-2.5-pro", map[string]string{consumer.LabelPR: "42"}, prStart.Time, []v1alpha1.EvalStatus{
			{ID: "docs/readme", EvalSet: "core", Phase: v1alpha1.EvalPhaseCompleted, Samples: 2, Successes: 2, SuccessRate: &ratePass, StartedAt: &prStart, FinishedAt: &prFinish, CostUSD: &costPR},
		}),
	}

	server := NewServer(Config{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(runs...).Build(), DefaultNamespace: "eval-runner"})
	get := func(path string) *httptest.ResponseRecorder {
		rec := httptest.NewRecorder()
		server.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		return rec
	}

	// HTML advertises alternate links, subtle header Markdown/JSON links, and Copy Markdown button preserving query parameters.
	htmlResp := get("/github.com/gke-labs/eval-runner/eval/docs/readme?branch=release&model=gemini-2.5-pro")
	wantJSONHref := "/github.com/gke-labs/eval-runner/eval/docs/readme.json?branch=release&amp;model=gemini-2.5-pro"
	wantMarkdownHref := "/github.com/gke-labs/eval-runner/eval/docs/readme.md?branch=release&amp;model=gemini-2.5-pro"
	if htmlResp.Code != http.StatusOK ||
		!strings.Contains(htmlResp.Body.String(), `<link rel="alternate" type="application/json" href="`+wantJSONHref+`">`) ||
		!strings.Contains(htmlResp.Body.String(), `href="`+wantJSONHref+`" style="font-size:13px;color:var(--muted)">JSON</a>`) ||
		!strings.Contains(htmlResp.Body.String(), `<link rel="alternate" type="text/markdown" href="`+wantMarkdownHref+`">`) ||
		!strings.Contains(htmlResp.Body.String(), `<button type="button" class="copy-md-btn" data-markdown-url="`+wantMarkdownHref+`" aria-live="polite">Copy Markdown</button>`) ||
		!strings.Contains(htmlResp.Body.String(), `href="`+wantMarkdownHref+`" style="font-size:13px;color:var(--muted)">Markdown</a>`) ||
		!strings.Contains(htmlResp.Body.String(), `document.querySelectorAll(".copy-md-btn[data-markdown-url]")`) {
		t.Fatalf("HTML response (status=%d) missing expected JSON/Markdown links or Copy Markdown button", htmlResp.Code)
	}

	// Unfiltered multi-model .json returns model breakdown, commit history, and PR runs without HTML/SVG fields.
	multiResp := get("/github.com/gke-labs/eval-runner/eval/docs/readme.json")
	rawJSON := multiResp.Body.String()
	var multiView RepoEvalDetailView
	if multiResp.Code != http.StatusOK ||
		multiResp.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
		multiResp.Header().Get("X-Content-Type-Options") != "nosniff" ||
		strings.Contains(rawJSON, "<") ||
		json.Unmarshal(multiResp.Body.Bytes(), &multiView) != nil {
		t.Fatalf("multi-model JSON failed: status=%d ct=%q body=%s", multiResp.Code, multiResp.Header().Get("Content-Type"), rawJSON)
	}
	for _, forbidden := range []string{`"ActiveTab"`, `"SVG"`, `"ModelFilters"`, `"ModelLegend"`, `"ScoreClass"`, `"ScorePercent"`, `"OverviewLink"`, `"EvalsLink"`, `"JSONLink"`, `"MarkdownLink"`, `"StatusClass"`, `"ActionLabel"`, `"CostTooltip"`, `"FilterLink"`} {
		if strings.Contains(rawJSON, forbidden) {
			t.Errorf("presentation field %s leaked into JSON: %s", forbidden, rawJSON)
		}
	}
	if multiView.Repo.Name != "eval-runner" || multiView.Branch != "main" || multiView.EvalID != "docs/readme" ||
		multiView.EvalSet != "core" || !multiView.HasMultipleModels || len(multiView.ModelScores) != 2 ||
		multiView.HasScore || multiView.LatestCommitSHA != "2222222bbbbbbbbb" ||
		multiView.FirstCommitShort != "1111111" || multiView.LastCommitShort != "2222222" ||
		len(multiView.Executions) != 3 || len(multiView.PullRequestExecutions) != 1 ||
		multiView.PullRequestExecutions[0].PullRequestNumber != 42 || multiView.PullRequestExecutions[0].CostStr != "$0.12" {
		t.Fatalf("unexpected multi-model JSON view: %+v", multiView)
	}

	// ?model= and ?branch= filtering work on .json.
	modelResp := get("/github.com/gke-labs/eval-runner/eval/docs/readme.json?model=gemini-2.5-pro")
	var modelView RepoEvalDetailView
	if modelResp.Code != http.StatusOK || json.Unmarshal(modelResp.Body.Bytes(), &modelView) != nil {
		t.Fatalf("model-filtered JSON failed: status=%d body=%s", modelResp.Code, modelResp.Body.String())
	}
	if modelView.Model != "gemini-2.5-pro" || !modelView.HasScore || modelView.ScoreStr != "0.75" ||
		modelView.CIStr == "" || modelView.MedianCostStr != "$0.04" || len(modelView.Executions) != 2 {
		t.Fatalf("unexpected model-filtered JSON view: %+v", modelView)
	}

	branchResp := get("/github.com/gke-labs/eval-runner/eval/docs/readme.json?branch=release")
	var branchView RepoEvalDetailView
	if branchResp.Code != http.StatusOK || json.Unmarshal(branchResp.Body.Bytes(), &branchView) != nil {
		t.Fatalf("branch-filtered JSON failed: status=%d body=%s", branchResp.Code, branchResp.Body.String())
	}
	if branchView.Branch != "release" || branchView.EvalSet != "release-set" || !branchView.HasScore ||
		branchView.ScoreStr != "1.00" || branchView.LatestCommitSHA != "3333333ccccccccc" || len(branchView.Executions) != 1 {
		t.Fatalf("unexpected branch-filtered JSON view: %+v", branchView)
	}

	// Eval ID literally ending in .json matches HTML exactly first, and serves JSON via double .json suffix.
	literalHTML := get("/github.com/gke-labs/eval-runner/eval/configs/schema.json")
	if literalHTML.Code != http.StatusOK || !strings.HasPrefix(literalHTML.Header().Get("Content-Type"), "text/html") ||
		!strings.Contains(literalHTML.Body.String(), `href="/github.com/gke-labs/eval-runner/eval/configs/schema.json.json"`) {
		t.Fatalf("literal .json eval HTML failed: status=%d ct=%q", literalHTML.Code, literalHTML.Header().Get("Content-Type"))
	}
	literalJSON := get("/github.com/gke-labs/eval-runner/eval/configs/schema.json.json")
	var literalView RepoEvalDetailView
	if literalJSON.Code != http.StatusOK || literalJSON.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
		json.Unmarshal(literalJSON.Body.Bytes(), &literalView) != nil || literalView.EvalID != "configs/schema.json" || literalView.ScoreStr != "1.00" {
		t.Fatalf("literal .json eval JSON failed: status=%d body=%s", literalJSON.Code, literalJSON.Body.String())
	}

	// Missing evals, empty suffix, trailing slash, and invalid namespace return appropriate status codes.
	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/eval-runner/eval/missing/eval.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/eval/.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/eval/docs/readme.json/", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/eval/docs/readme.json?namespace=BAD_NS", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/eval/missing/eval.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/eval/.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/eval/docs/readme.md/", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/eval/docs/readme.md?namespace=BAD_NS", http.StatusBadRequest},
	} {
		if got := get(check.path); got.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, got.Code, check.want)
		}
	}

	// Markdown endpoint (.md): multi-model, branch/model filters, PR runs, and literal .md eval IDs.
	checkMarkdown := func(path string, wants ...string) string {
		t.Helper()
		resp := get(path)
		if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "text/markdown; charset=utf-8" || resp.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET %s failed: status=%d contentType=%q", path, resp.Code, resp.Header().Get("Content-Type"))
		}
		body := resp.Body.String()
		for _, want := range wants {
			if !strings.Contains(body, want) {
				t.Errorf("GET %s missing %q in:\n%s", path, want, body)
			}
		}
		return body
	}
	checkMarkdown("/github.com/gke-labs/eval-runner/eval/docs/readme.md",
		"# docs/readme", "- **Repository:** github.com/gke-labs/eval-runner", "- **EvalSet:** core",
		"- **Branch:** main (`2222222`", "- **Model:** all (2 models)",
		"[HTML](/github.com/gke-labs/eval-runner/eval/docs/readme) · [JSON](/github.com/gke-labs/eval-runner/eval/docs/readme.json)",
		"## Models", "gemini-2.5-pro", "gemini-2.5-flash",
		"## Recent Branch Executions", "1 err: sandbox OOM",
		"## Recent Pull Request Runs", "[#42](/github.com/gke-labs/eval-runner/pulls/42)", "$0.12",
	)
	modelMarkdown := checkMarkdown("/github.com/gke-labs/eval-runner/eval/docs/readme.md?model=gemini-2.5-pro",
		"- **Model:** gemini-2.5-pro", "- **Score:** **0.75** (95% CI ", "- **Cost:** $0.04 median · $0.08 total",
		"[HTML](/github.com/gke-labs/eval-runner/eval/docs/readme?model=gemini-2.5-pro) · [JSON](/github.com/gke-labs/eval-runner/eval/docs/readme.json?model=gemini-2.5-pro)",
	)
	if strings.Contains(modelMarkdown, "## Models") || strings.Contains(modelMarkdown, "gemini-2.5-flash") {
		t.Errorf("model-filtered markdown should omit multi-model breakdown:\n%s", modelMarkdown)
	}
	checkMarkdown("/github.com/gke-labs/eval-runner/eval/docs/readme.md?branch=release",
		"- **EvalSet:** release-set", "- **Branch:** release (`3333333`", "- **Score:** **1.00**",
	)
	literalMarkdownHTML := get("/github.com/gke-labs/eval-runner/eval/docs/notes.md")
	if literalMarkdownHTML.Code != http.StatusOK || !strings.HasPrefix(literalMarkdownHTML.Header().Get("Content-Type"), "text/html") ||
		!strings.Contains(literalMarkdownHTML.Body.String(), `href="/github.com/gke-labs/eval-runner/eval/docs/notes.md.md"`) ||
		!strings.Contains(literalMarkdownHTML.Body.String(), `<button type="button" class="copy-md-btn" data-markdown-url="/github.com/gke-labs/eval-runner/eval/docs/notes.md.md" aria-live="polite">Copy Markdown</button>`) {
		t.Fatalf("literal .md eval HTML failed: status=%d ct=%q", literalMarkdownHTML.Code, literalMarkdownHTML.Header().Get("Content-Type"))
	}
	checkMarkdown("/github.com/gke-labs/eval-runner/eval/docs/notes.md.md", "# docs/notes.md", "- **Score:** **1.00**")
	checkMarkdown("/github.com/gke-labs/eval-runner/eval/configs/schema.json.md", "# configs/schema.json", "[JSON](/github.com/gke-labs/eval-runner/eval/configs/schema.json.json)")
}

func TestRenderRepoEvalDetailMarkdown(t *testing.T) {
	executions := make([]RepoEvalExecutionRow, 35)
	for index := range executions {
		status := "Error"
		if index == 0 {
			status = "Fail"
		}
		executions[index] = RepoEvalExecutionRow{
			CommitShort:  fmt.Sprintf("abc%04d", index),
			StatusLabel:  status,
			ErrorSummary: "sandbox <OOM|kill>\nwith_underscore",
			ErrorSamples: 2,
		}
	}
	rendered := RenderRepoEvalDetailMarkdown(RepoEvalDetailView{
		Repo: RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}, EvalID: "suite/check_pipe|tag<1>",
		EvalSet: "core_set", Branch: "main", TotalExecutions: len(executions), TotalSamples: 70, Executions: executions,
	}, "/github.com/gke-labs/eval-runner/eval/suite/check")
	for _, want := range []string{
		`# suite/check\_pipe\|tag&lt;1&gt;`, `- **EvalSet:** core\_set`, `**Fail**`, `**Error**`,
		`2 err: sandbox &lt;OOM\|kill&gt; with\_underscore`, `... and 5 more executions (see HTML view)`,
	} {
		if !strings.Contains(rendered, want) {
			t.Errorf("rendered markdown missing %q:\n%s", want, rendered)
		}
	}
	if !utf8.ValidString(rendered) || len(rendered) > maxSummaryMarkdownBytes {
		t.Errorf("rendered markdown invalid UTF-8 or exceeded size limit (len=%d)", len(rendered))
	}
}

func TestRepoEvalDetail_IgnoresUnstartedDeadlineCutoff(t *testing.T) {
	baseTime := time.Date(2026, 12, 24, 10, 0, 0, 0, time.UTC)
	repo := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	repoURL := "https://github.com/gke-labs/eval-runner.git"
	ratePass := 1.0
	startedAt := metav1.NewTime(baseTime.Add(2*time.Hour + time.Minute))

	makeRun := func(name, commit string, offset time.Duration, phase v1alpha1.RunPhase, evals []v1alpha1.EvalStatus) v1alpha1.Run {
		commitTime := baseTime.Add(offset)
		return v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              name,
				Namespace:         "eval-runner",
				CreationTimestamp: metav1.NewTime(commitTime),
				Labels:            map[string]string{consumer.LabelBranch: "main"},
				Annotations:       map[string]string{"evalrunner.gke-labs.dev/commit-time": commitTime.Format(time.RFC3339)},
			},
			Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repoURL, Commit: commit}, Model: "gemini-2.5-pro"},
			Status: v1alpha1.RunStatus{Phase: phase, Evals: evals},
		}
	}

	runs := []v1alpha1.Run{
		makeRun("base-1", "1111111", 0, v1alpha1.RunPhaseCompleted, []v1alpha1.EvalStatus{
			{ID: "suite/clean", Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 1, SuccessRate: &ratePass},
			{ID: "suite/mixed", Phase: v1alpha1.EvalPhaseCompleted, Samples: 1, Successes: 1, SuccessRate: &ratePass},
		}),
		makeRun("base-2-unstarted-cutoff", "2222222", time.Hour, v1alpha1.RunPhaseFailed, []v1alpha1.EvalStatus{
			{ID: "suite/clean", Phase: v1alpha1.EvalPhaseFailed, Message: "cut off by Run execution deadline (not started)"},
			{ID: "suite/mixed", Phase: v1alpha1.EvalPhaseFailed, Message: "cut off by Run execution deadline (not started)"},
		}),
		makeRun("base-3-started-cutoff", "3333333", 2*time.Hour, v1alpha1.RunPhaseFailed, []v1alpha1.EvalStatus{
			{ID: "suite/mixed", Phase: v1alpha1.EvalPhaseFailed, StartedAt: &startedAt, Message: "cut off by Run execution deadline after running for 3m0s"},
		}),
		makeRun("base-4-real-error", "4444444", 3*time.Hour, v1alpha1.RunPhaseFailed, []v1alpha1.EvalStatus{
			{ID: "suite/mixed", Phase: v1alpha1.EvalPhaseFailed, Message: "sandbox startup failed"},
		}),
	}
	seriesRuns := collectSeries(runs, repo, "main", "")

	cleanCollection := collectEvalExecutions(seriesRuns, "suite/clean")
	cleanView := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "", "suite/clean", seriesRuns, cleanCollection, evalExecutionCollection{}, false)
	if cleanView.TotalExecutions != 1 || len(cleanView.Executions) != 1 || cleanView.Executions[0].RunName != "base-1" {
		t.Errorf("clean executions = %+v (total=%d), want only base-1", cleanView.Executions, cleanView.TotalExecutions)
	}
	if cleanView.HasInfrastructureErrorRate || cleanView.InfrastructureErrorRateStr != "" {
		t.Errorf("clean infra error rate = (%v, %q), want (false, \"\")", cleanView.HasInfrastructureErrorRate, cleanView.InfrastructureErrorRateStr)
	}

	mixedCollection := collectEvalExecutions(seriesRuns, "suite/mixed")
	mixedView := buildRepoEvalDetailView(repo, "eval-runner", "", "main", false, "", "suite/mixed", seriesRuns, mixedCollection, evalExecutionCollection{}, false)
	if mixedView.TotalExecutions != 3 || len(mixedView.Executions) != 3 {
		t.Fatalf("mixed executions = %d (total=%d), want 3", len(mixedView.Executions), mixedView.TotalExecutions)
	}
	for i, wantRun := range []string{"base-4-real-error", "base-3-started-cutoff", "base-1"} {
		if mixedView.Executions[i].RunName != wantRun {
			t.Errorf("mixed Executions[%d].RunName = %q, want %q", i, mixedView.Executions[i].RunName, wantRun)
		}
	}
	if !mixedView.HasInfrastructureErrorRate || mixedView.InfrastructureErrorRateStr != "67%" {
		t.Errorf("mixed infra error rate = (%v, %q), want (true, \"67%%\")", mixedView.HasInfrastructureErrorRate, mixedView.InfrastructureErrorRateStr)
	}
}
