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
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestFormatByteSize64(t *testing.T) {
	testCases := []struct {
		name      string
		byteCount int64
		want      string
	}{
		{name: "negative", byteCount: -10, want: "0 B"},
		{name: "zero", byteCount: 0, want: "0 B"},
		{name: "bytes", byteCount: 512, want: "512 B"},
		{name: "kilobytes", byteCount: 1536, want: "1.5 KB"},
		{name: "megabytes", byteCount: 2 * 1024 * 1024, want: "2.0 MB"},
		{name: "gigabytes", byteCount: 3 * 1024 * 1024 * 1024 / 2, want: "1.5 GB"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := FormatByteSize64(testCase.byteCount); got != testCase.want {
				t.Errorf("FormatByteSize64(%d) = %q, want %q", testCase.byteCount, got, testCase.want)
			}
		})
	}
}

func TestParseRunTaskRest_ArtifactsAndSamples(t *testing.T) {
	testCases := []struct {
		name         string
		rest         string
		query        url.Values
		wantOK       bool
		wantKind     runEvalRouteKind
		wantEvalID   string
		wantSampleID string
		wantArtifact string
		wantInvalid  bool
	}{
		{
			name:         "samples list",
			rest:         "triage/runbook_lookup/samples",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "triage/runbook_lookup",
			wantSampleID: "",
		},
		{
			name:         "sample detail",
			rest:         "triage%2Frunbook_lookup/samples/sample-1",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "triage/runbook_lookup",
			wantSampleID: "sample-1",
		},
		{
			name:         "artifact encoded task",
			rest:         "triage%2Frunbook_lookup/artifacts/litellm.log",
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "triage/runbook_lookup",
			wantArtifact: "litellm.log",
		},
		{
			name:         "artifact decoded task",
			rest:         "triage/runbook_lookup/artifacts/kind-up.log",
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "triage/runbook_lookup",
			wantArtifact: "kind-up.log",
		},
		{
			name:         "artifact query escape hatch",
			rest:         "",
			query:        url.Values{"eval": {"triage/runbook_lookup"}, "artifact": {"bench.log"}},
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "triage/runbook_lookup",
			wantArtifact: "bench.log",
		},
		{
			name:         "artifact empty name in path",
			rest:         "triage/runbook_lookup/artifacts/",
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "triage/runbook_lookup",
			wantArtifact: "",
		},
		{
			name:         "artifact empty name in query",
			rest:         "",
			query:        url.Values{"eval": {"triage/runbook_lookup"}, "artifact": {""}},
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "triage/runbook_lookup",
			wantArtifact: "",
		},
		{
			name:         "artifact invalid percent encoding",
			rest:         "triage/runbook_lookup/artifacts/%ZZ",
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "triage/runbook_lookup",
			wantArtifact: "",
			wantInvalid:  true,
		},
		{
			name:         "task ID containing artifacts segment routed to samples",
			rest:         "suite/artifacts/eval/samples",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "suite/artifacts/eval",
			wantSampleID: "",
		},
		{
			name:         "task ID containing samples segment routed to artifacts",
			rest:         "suite/samples/eval/artifacts/litellm.log",
			wantOK:       true,
			wantKind:     runEvalRouteArtifact,
			wantEvalID:   "suite/samples/eval",
			wantArtifact: "litellm.log",
		},
		{
			name:   "conflicting sample and artifact query params",
			rest:   "",
			query:  url.Values{"eval": {"triage/runbook_lookup"}, "sample": {"s1"}, "artifact": {"litellm.log"}},
			wantOK: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got, ok := parseRunEvalRest(testCase.rest, testCase.query, "", "")
			if ok != testCase.wantOK {
				t.Fatalf("parseRunEvalRest ok = %v, want %v (got %+v)", ok, testCase.wantOK, got)
			}
			if !ok {
				return
			}
			if got.kind != testCase.wantKind {
				t.Errorf("kind = %v, want %v", got.kind, testCase.wantKind)
			}
			if got.evalID != testCase.wantEvalID {
				t.Errorf("taskID = %q, want %q", got.evalID, testCase.wantEvalID)
			}
			if got.sampleID != testCase.wantSampleID {
				t.Errorf("sampleID = %q, want %q", got.sampleID, testCase.wantSampleID)
			}
			if got.artifactName != testCase.wantArtifact {
				t.Errorf("artifactName = %q, want %q", got.artifactName, testCase.wantArtifact)
			}
			if got.invalidArtifactName != testCase.wantInvalid {
				t.Errorf("invalidArtifactName = %v, want %v", got.invalidArtifactName, testCase.wantInvalid)
			}
		})
	}
}

func TestServerTaskArtifacts(t *testing.T) {
	scheme := newTestScheme(t)
	baseDir := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: baseDir}

	commit := "1234567890abcdef"
	completedTaskID := "triage/runbook_lookup"
	failedTaskID := "infra/kind_setup"
	corruptLogTaskID := "infra/corrupt_log"
	missingLogTaskID := "infra/missing_log"
	noArtifactsTaskID := "plain/task"

	resultsJSON := []byte(`{
		"samples": [
			{
				"id": "sample-1",
				"score": 1.0,
				"input": "check service health",
				"output": "all pods healthy",
				"target": "all pods healthy",
				"explanation": "matched expected status",
				"latency_ms": 1200,
				"input_tokens": 200,
				"output_tokens": 50,
				"messages": [
					{"role": "user", "content": "check service health"},
					{"role": "assistant", "content": "all pods healthy"}
				]
			}
		]
	}`)

	completedMeta := artifacts.RunMetadata{
		RunName:      "artifact-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalID:       completedTaskID,
	}
	storedResults, err := artifacts.StoreArtifact(t.Context(), sink, completedMeta, "results.json", resultsJSON)
	if err != nil {
		t.Fatalf("failed to store results.json: %v", err)
	}

	litellmContent := []byte("2026-11-29T12:00:00Z INFO litellm proxy listening on :4000\n<script>alert(1)</script>\n" + strings.Repeat("ok ", 400))
	litellmPath, err := artifacts.StoreEvalFile(t.Context(), sink, completedMeta, "logs-litellm.log", litellmContent)
	if err != nil {
		t.Fatalf("failed to store litellm.log: %v", err)
	}

	failedMeta := artifacts.RunMetadata{
		RunName:      "artifact-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalID:       failedTaskID,
	}
	kindUpContent := []byte("Creating cluster kind-eval ...\nERROR: failed to pull image\n")
	kindUpPath, err := artifacts.StoreEvalFile(t.Context(), sink, failedMeta, "logs-kind-up.log", kindUpContent)
	if err != nil {
		t.Fatalf("failed to store kind-up.log: %v", err)
	}
	benchContent := []byte("bench exit status 1\n")
	benchPath, err := artifacts.StoreEvalFile(t.Context(), sink, failedMeta, "logs-bench.log", benchContent)
	if err != nil {
		t.Fatalf("failed to store bench.log: %v", err)
	}

	corruptMeta := artifacts.RunMetadata{
		RunName:      "artifact-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalID:       corruptLogTaskID,
	}
	corruptStored, err := artifacts.StoreArtifact(t.Context(), sink, corruptMeta, "results.json", []byte("{not valid json"))
	if err != nil {
		t.Fatalf("failed to store corrupt results.json: %v", err)
	}
	corruptDiagPath, err := artifacts.StoreEvalFile(t.Context(), sink, corruptMeta, "logs-corrupt-diag.log", []byte("partial run output\n"))
	if err != nil {
		t.Fatalf("failed to store corrupt-diag.log: %v", err)
	}

	missingLogMeta := artifacts.RunMetadata{
		RunName:      "artifact-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalID:       missingLogTaskID,
	}
	missingLogDiagPath, err := artifacts.StoreEvalFile(t.Context(), sink, missingLogMeta, "logs-missing-diag.log", []byte("stderr captured before crash\n"))
	if err != nil {
		t.Fatalf("failed to store missing-diag.log: %v", err)
	}

	plainMeta := artifacts.RunMetadata{
		RunName:      "artifact-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalID:       noArtifactsTaskID,
	}
	plainStored, err := artifacts.StoreArtifact(t.Context(), sink, plainMeta, "results.json", resultsJSON)
	if err != nil {
		t.Fatalf("failed to store plain results.json: %v", err)
	}

	// Store an object under another commit to test commit-prefix enforcement.
	otherCommitMeta := artifacts.RunMetadata{
		RunName:      "other-run",
		RunNamespace: "eval-runner",
		Commit:       "deadbeef00000000",
		EvalID:       completedTaskID,
	}
	otherCommitPath, err := artifacts.StoreEvalFile(t.Context(), sink, otherCommitMeta, "logs-secret.log", []byte("other commit secret"))
	if err != nil {
		t.Fatalf("failed to store other commit artifact: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "artifact-run",
			Namespace: "eval-runner",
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
					ID:      completedTaskID,
					Phase:   v1alpha1.EvalPhaseCompleted,
					LogPath: storedResults.Location,
					LogHash: storedResults.Hash,
					Artifacts: []v1alpha1.EvalArtifact{
						{
							Name:      "litellm.log",
							Path:      litellmPath,
							SizeBytes: int64(len(litellmContent)),
						},
						{
							Name:      "bad-prefix.log",
							Path:      otherCommitPath,
							SizeBytes: 19,
						},
						{
							Name:      "traversal-path.log",
							Path:      filepath.Join(baseDir, "runs", commit) + "/../deadbeef00000000/logs-secret.log",
							SizeBytes: 19,
						},
						{
							Name:      "elsewhere.log",
							Path:      "gs://other-bucket/runs/" + commit + "/triage/runbook_lookup/logs-elsewhere.log",
							SizeBytes: 10,
						},
						{
							Name:      "missing-file.log",
							Path:      filepath.Join(baseDir, "runs", commit, "triage%2Frunbook_lookup", "logs-missing.log"),
							SizeBytes: 10,
						},
						{
							Name:      "too-big-meta.log",
							Path:      litellmPath,
							SizeBytes: artifacts.DefaultMaxLoadBytes + 1,
						},
					},
				},
				{
					ID:      failedTaskID,
					Phase:   v1alpha1.EvalPhaseFailed,
					Message: "sandbox exited with code 1",
					Artifacts: []v1alpha1.EvalArtifact{
						{
							Name:      "kind-up.log",
							Path:      kindUpPath,
							SizeBytes: int64(len(kindUpContent)),
						},
						{
							Name:      "bench.log",
							Path:      benchPath,
							SizeBytes: int64(len(benchContent)),
						},
					},
				},
				{
					ID:      corruptLogTaskID,
					Phase:   v1alpha1.EvalPhaseFailed,
					LogPath: corruptStored.Location,
					LogHash: corruptStored.Hash,
					Artifacts: []v1alpha1.EvalArtifact{
						{
							Name:      "corrupt-diag.log",
							Path:      corruptDiagPath,
							SizeBytes: 19,
						},
					},
				},
				{
					ID:      missingLogTaskID,
					Phase:   v1alpha1.EvalPhaseFailed,
					LogPath: filepath.Join(baseDir, "runs", commit, "infra%2Fmissing_log", "results.json"),
					Artifacts: []v1alpha1.EvalArtifact{
						{
							Name:      "missing-diag.log",
							Path:      missingLogDiagPath,
							SizeBytes: 29,
						},
					},
				},
				{
					ID:      noArtifactsTaskID,
					Phase:   v1alpha1.EvalPhaseCompleted,
					LogPath: plainStored.Location,
					LogHash: plainStored.Hash,
				},
				{
					ID:      "failed/no-logs",
					Phase:   v1alpha1.EvalPhaseFailed,
					Message: "timed out before writing any logs",
				},
			},
		},
	}

	legacyRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "legacy-artifact-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				Commit: commit,
			},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseFailed,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:    "task-1",
					Phase: v1alpha1.EvalPhaseFailed,
					Artifacts: []v1alpha1.EvalArtifact{
						{
							Name:      "bench.log",
							Path:      benchPath,
							SizeBytes: int64(len(benchContent)),
						},
					},
				},
			},
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run, legacyRun).
		Build()

	server := NewServer(Config{
		Client:           fakeClient,
		DefaultNamespace: "eval-runner",
		ArtifactSink:     sink,
	})

	t.Run("FetchValidArtifact_EncodedDecodedAndQueryEscapeHatch", func(t *testing.T) {
		paths := []string{
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage/runbook_lookup/artifacts/litellm.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=litellm.log",
		}
		for _, requestPath := range paths {
			req := httptest.NewRequest(http.MethodGet, requestPath, nil)
			resp := httptest.NewRecorder()
			server.ServeHTTP(resp, req)

			if resp.Code != http.StatusOK {
				t.Fatalf("GET %s: status = %d, want 200; body = %q", requestPath, resp.Code, resp.Body.String())
			}
			if gotType := resp.Header().Get("Content-Type"); gotType != "text/plain; charset=utf-8" {
				t.Errorf("GET %s: Content-Type = %q, want text/plain; charset=utf-8", requestPath, gotType)
			}
			if gotNoSniff := resp.Header().Get("X-Content-Type-Options"); gotNoSniff != "nosniff" {
				t.Errorf("GET %s: X-Content-Type-Options = %q, want nosniff", requestPath, gotNoSniff)
			}
			if gotDisposition := resp.Header().Get("Content-Disposition"); !strings.Contains(gotDisposition, "inline") || !strings.Contains(gotDisposition, "litellm.log") {
				t.Errorf("GET %s: Content-Disposition = %q, want inline with litellm.log", requestPath, gotDisposition)
			}
			if resp.Body.String() != string(litellmContent) {
				t.Errorf("GET %s: body mismatch", requestPath)
			}
		}
	})

	t.Run("FetchValidArtifact_FailedTaskWithoutResultsLog", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/artifacts/kind-up.log", nil)
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, req)

		if resp.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %q", resp.Code, resp.Body.String())
		}
		if resp.Body.String() != string(kindUpContent) {
			t.Errorf("body = %q, want %q", resp.Body.String(), string(kindUpContent))
		}
	})

	t.Run("FetchValidArtifact_LegacyRouteWithoutRepoRef", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/runs/eval-runner/legacy-artifact-run/evals/task-1/artifacts/bench.log", nil)
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, req)

		if resp.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %q", resp.Code, resp.Body.String())
		}
		if resp.Body.String() != string(benchContent) {
			t.Errorf("body = %q, want %q", resp.Body.String(), string(benchContent))
		}
	})

	t.Run("LegacyRouteWithRepoRef_RedirectsToRepoScopedArtifactURL", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/runs/eval-runner/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log", nil)
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, req)

		if resp.Code != http.StatusPermanentRedirect {
			t.Fatalf("status = %d, want 308", resp.Code)
		}
		wantLocation := "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log"
		if gotLocation := resp.Header().Get("Location"); gotLocation != wantLocation {
			t.Errorf("Location = %q, want %q", gotLocation, wantLocation)
		}
	})

	t.Run("RejectsUnknownAndUnlistedArtifacts_404", func(t *testing.T) {
		unlistedNames := []string{
			"nonexistent.log",
			"results.json",
			"summary.json",
			"logs-litellm.log",
			"kind-up.log", // belongs to another task, not triage/runbook_lookup
		}
		for _, artifactName := range unlistedNames {
			requestPath := "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/" + url.PathEscape(artifactName)
			req := httptest.NewRequest(http.MethodGet, requestPath, nil)
			resp := httptest.NewRecorder()
			server.ServeHTTP(resp, req)

			if resp.Code != http.StatusNotFound {
				t.Errorf("GET %s: status = %d, want 404; body = %q", requestPath, resp.Code, resp.Body.String())
			}
		}
	})

	t.Run("RejectsPathTraversalAndInvalidNames_400", func(t *testing.T) {
		invalidRequests := []string{
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log/",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/subdir/litellm.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/..%5Cresults.json",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/a..b.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=.",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=..",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=../results.json",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=../../etc/passwd",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=subdir/litellm.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=litellm%00.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals?eval=triage/runbook_lookup&artifact=litellm%0a.log",
		}
		for _, requestPath := range invalidRequests {
			req := httptest.NewRequest(http.MethodGet, requestPath, nil)
			resp := httptest.NewRecorder()
			server.ServeHTTP(resp, req)

			if resp.Code != http.StatusBadRequest {
				t.Errorf("GET %s: status = %d, want 400; body = %q", requestPath, resp.Code, resp.Body.String())
			}
		}

		// Encoded slash traversal in path: ServeMux may redirect cleaned paths or route to handler;
		// ensure it never succeeds (never 200) and never leaks file contents.
		encodedTraversalPaths := []string{
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/..%2Fresults.json",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/%2e%2e%2fresults.json",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/%2e%2e",
		}
		for _, requestPath := range encodedTraversalPaths {
			req := httptest.NewRequest(http.MethodGet, requestPath, nil)
			resp := httptest.NewRecorder()
			server.ServeHTTP(resp, req)

			if resp.Code == http.StatusOK {
				t.Errorf("GET %s: unexpectedly succeeded with 200; body = %q", requestPath, resp.Body.String())
			}
			if strings.Contains(resp.Body.String(), "check service health") {
				t.Errorf("GET %s: leaked results.json content", requestPath)
			}
		}
	})

	t.Run("RejectsTamperedPathsAndMissingObjects", func(t *testing.T) {
		testCases := []struct {
			name         string
			artifactName string
			wantStatus   int
		}{
			{name: "other commit prefix", artifactName: "bad-prefix.log", wantStatus: http.StatusForbidden},
			{name: "traversal in recorded path", artifactName: "traversal-path.log", wantStatus: http.StatusForbidden},
			{name: "stored elsewhere", artifactName: "elsewhere.log", wantStatus: http.StatusNotFound},
			{name: "missing on storage", artifactName: "missing-file.log", wantStatus: http.StatusNotFound},
			{name: "recorded size exceeds limit", artifactName: "too-big-meta.log", wantStatus: http.StatusRequestEntityTooLarge},
		}
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/"+testCase.artifactName, nil)
				resp := httptest.NewRecorder()
				server.ServeHTTP(resp, req)

				if resp.Code != testCase.wantStatus {
					t.Errorf("status = %d, want %d; body = %q", resp.Code, testCase.wantStatus, resp.Body.String())
				}
			})
		}
	})

	t.Run("BoundedReadSize_ExceedsDefaultMaxLoadBytes_413", func(t *testing.T) {
		oversizedData := make([]byte, artifacts.DefaultMaxLoadBytes+1)
		oversizedServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink: &artifacts.StoreInterceptor{
				Store: sink,
				OnLoad: func(ctx context.Context, path string) ([]byte, error) {
					return oversizedData, nil
				},
				OnOpenStream: func(ctx context.Context, path string, hash string) (io.ReadCloser, error) {
					return io.NopCloser(bytes.NewReader(oversizedData)), nil
				},
			},
		})
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log", nil)
		resp := httptest.NewRecorder()
		oversizedServer.ServeHTTP(resp, req)

		if resp.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("status = %d, want 413; body = %q", resp.Code, resp.Body.String())
		}

		tooLargeErrServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink: &artifacts.StoreInterceptor{
				Store: sink,
				Before: func(context.Context, string) error {
					return &artifacts.ArtifactTooLargeError{
						File:  "logs-litellm.log",
						Size:  artifacts.DefaultMaxLoadBytes + 100,
						Limit: artifacts.DefaultMaxLoadBytes,
					}
				},
			},
		})
		req2 := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log", nil)
		resp2 := httptest.NewRecorder()
		tooLargeErrServer.ServeHTTP(resp2, req2)

		if resp2.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("status = %d, want 413 for ArtifactTooLargeError; body = %q", resp2.Code, resp2.Body.String())
		}
	})

	t.Run("StorageUnavailableAndNilSink", func(t *testing.T) {
		errorServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink: &artifacts.StoreInterceptor{
				Store: sink,
				Before: func(context.Context, string) error {
					return errors.New("gs://secret-bucket permission denied")
				},
			},
		})
		reqErr := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log", nil)
		respErr := httptest.NewRecorder()
		errorServer.ServeHTTP(respErr, reqErr)

		if respErr.Code != http.StatusBadGateway {
			t.Errorf("status = %d, want 502; body = %q", respErr.Code, respErr.Body.String())
		}
		if strings.Contains(respErr.Body.String(), "secret-bucket") {
			t.Errorf("expected error response not to leak storage details, got %q", respErr.Body.String())
		}

		nilSinkServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink:     nil,
		})
		reqNil := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log", nil)
		respNil := httptest.NewRecorder()
		nilSinkServer.ServeHTTP(respNil, reqNil)

		if respNil.Code != http.StatusServiceUnavailable {
			t.Errorf("status = %d, want 503; body = %q", respNil.Code, respNil.Body.String())
		}

		// Task detail page with nil sink still renders storage guidance and lists artifact names without links.
		reqTaskNil := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/samples", nil)
		respTaskNil := httptest.NewRecorder()
		nilSinkServer.ServeHTTP(respTaskNil, reqTaskNil)

		if respTaskNil.Code != http.StatusOK {
			t.Fatalf("task page with nil sink status = %d, want 200; body = %s", respTaskNil.Code, respTaskNil.Body.String())
		}
		nilBody := respTaskNil.Body.String()
		for _, expected := range []string{
			"Logs &amp; Artifacts",
			"kind-up.log",
			"bench.log",
			"artifact storage is not configured for the UI",
		} {
			if !strings.Contains(nilBody, expected) {
				t.Errorf("expected task page with nil sink to contain %q", expected)
			}
		}
		if strings.Contains(nilBody, "/artifacts/kind-up.log") {
			t.Errorf("expected no artifact links when storage is not configured")
		}
		if strings.Contains(nilBody, `data-artifact-url=`) || strings.Contains(nilBody, "<script") {
			t.Errorf("expected no inline preview details or script when storage is not configured")
		}
	})

	t.Run("TaskDetailAndSampleDetailPages_ShowLogsAndArtifacts", func(t *testing.T) {
		// Completed task detail page.
		reqTask := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/samples", nil)
		respTask := httptest.NewRecorder()
		server.ServeHTTP(respTask, reqTask)

		if respTask.Code != http.StatusOK {
			t.Fatalf("task page status = %d, want 200; body = %s", respTask.Code, respTask.Body.String())
		}
		taskBody := respTask.Body.String()
		expectedArtifactHref := "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/artifacts/litellm.log"
		for _, expected := range []string{
			"Logs &amp; Artifacts",
			"litellm.log",
			FormatByteSize64(int64(len(litellmContent))),
			`href="` + expectedArtifactHref + `"`,
			`download="litellm.log"`,
			`<details class="artifact-preview" data-artifact-url="` + expectedArtifactHref + `">`,
			`<tr id="sample-1" class="sample-row">`,
			`<a href="#sample-1" class="sample-anchor"`,
			"sample-1",
		} {
			if !strings.Contains(taskBody, expected) {
				t.Errorf("expected completed task page to contain %q", expected)
			}
		}

		// Sample detail page links to both the task logs section and direct artifact URLs.
		reqSample := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/samples/sample-1", nil)
		respSample := httptest.NewRecorder()
		server.ServeHTTP(respSample, reqSample)

		if respSample.Code != http.StatusOK {
			t.Fatalf("sample page status = %d, want 200; body = %s", respSample.Code, respSample.Body.String())
		}
		sampleBody := respSample.Body.String()
		for _, expected := range []string{
			"Logs &amp; Artifacts",
			"litellm.log",
			`href="` + expectedArtifactHref + `"`,
			`href="/github.com/gke-labs/eval-runner/runs/artifact-run/evals/triage%2Frunbook_lookup/samples#logs-artifacts"`,
			"all pods healthy",
		} {
			if !strings.Contains(sampleBody, expected) {
				t.Errorf("expected sample page to contain %q", expected)
			}
		}
	})

	t.Run("FailedTaskWithoutResultsLog_VisibleOnRunAndTaskPages", func(t *testing.T) {
		// Run detail page links the failed task even though LogPath is empty.
		reqRun := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run", nil)
		respRun := httptest.NewRecorder()
		server.ServeHTTP(respRun, reqRun)

		if respRun.Code != http.StatusOK {
			t.Fatalf("run detail status = %d, want 200; body = %s", respRun.Code, respRun.Body.String())
		}
		runBody := respRun.Body.String()
		for _, expected := range []string{
			`href="/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/samples"`,
			`href="/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/samples#logs-artifacts"`,
			"2 logs",
		} {
			if !strings.Contains(runBody, expected) {
				t.Errorf("expected run detail page to contain %q", expected)
			}
		}

		// Failed task detail page renders cleanly with captured logs and failure message.
		reqTask := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/samples", nil)
		respTask := httptest.NewRecorder()
		server.ServeHTTP(respTask, reqTask)

		if respTask.Code != http.StatusOK {
			t.Fatalf("failed task page status = %d, want 200; body = %s", respTask.Code, respTask.Body.String())
		}
		taskBody := respTask.Body.String()
		for _, expected := range []string{
			"infra/kind_setup",
			"Failed",
			"sandbox exited with code 1",
			"Logs &amp; Artifacts",
			"2 files",
			"kind-up.log",
			"bench.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/artifacts/kind-up.log",
			"/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/artifacts/bench.log",
			"No evaluation results log recorded for this eval.",
		} {
			if !strings.Contains(taskBody, expected) {
				t.Errorf("expected failed task page to contain %q", expected)
			}
		}

		// Sample detail page for a task without LogPath still returns 404.
		reqSample := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fkind_setup/samples/sample-1", nil)
		respSample := httptest.NewRecorder()
		server.ServeHTTP(respSample, reqSample)
		if respSample.Code != http.StatusNotFound {
			t.Errorf("sample detail for task without LogPath status = %d, want 404", respSample.Code)
		}

		// Failed task with neither LogPath nor Artifacts still returns 404.
		reqNoLogs := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/failed%2Fno-logs/samples", nil)
		respNoLogs := httptest.NewRecorder()
		server.ServeHTTP(respNoLogs, reqNoLogs)
		if respNoLogs.Code != http.StatusNotFound {
			t.Errorf("failed task without LogPath or Artifacts status = %d, want 404", respNoLogs.Code)
		}
	})

	t.Run("FailedTaskWithCorruptOrMissingResultsLog_StillShowsArtifacts", func(t *testing.T) {
		reqCorrupt := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fcorrupt_log/samples", nil)
		respCorrupt := httptest.NewRecorder()
		server.ServeHTTP(respCorrupt, reqCorrupt)

		if respCorrupt.Code != http.StatusOK {
			t.Fatalf("corrupt log task page status = %d, want 200", respCorrupt.Code)
		}
		corruptBody := respCorrupt.Body.String()
		for _, expected := range []string{"Logs &amp; Artifacts", "corrupt-diag.log", "Log Truncated:"} {
			if !strings.Contains(corruptBody, expected) {
				t.Errorf("expected corrupt log task page to contain %q", expected)
			}
		}

		reqMissing := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/infra%2Fmissing_log/samples", nil)
		respMissing := httptest.NewRecorder()
		server.ServeHTTP(respMissing, reqMissing)

		if respMissing.Code != http.StatusOK {
			t.Fatalf("missing log task page status = %d, want 200; body = %s", respMissing.Code, respMissing.Body.String())
		}
		missingBody := respMissing.Body.String()
		for _, expected := range []string{"Logs &amp; Artifacts", "missing-diag.log", "The evaluation results log was not found in storage."} {
			if !strings.Contains(missingBody, expected) {
				t.Errorf("expected missing log task page to contain %q", expected)
			}
		}
	})

	t.Run("TaskWithoutArtifacts_OmitsLogsAndArtifactsSection", func(t *testing.T) {
		reqTask := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/plain%2Ftask/samples", nil)
		respTask := httptest.NewRecorder()
		server.ServeHTTP(respTask, reqTask)

		if respTask.Code != http.StatusOK {
			t.Fatalf("plain task page status = %d, want 200", respTask.Code)
		}
		if strings.Contains(respTask.Body.String(), "Logs &amp; Artifacts") {
			t.Errorf("expected plain task page without artifacts to omit Logs & Artifacts section")
		}

		reqSample := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/artifact-run/evals/plain%2Ftask/samples/sample-1", nil)
		respSample := httptest.NewRecorder()
		server.ServeHTTP(respSample, reqSample)

		if respSample.Code != http.StatusOK {
			t.Fatalf("plain sample page status = %d, want 200", respSample.Code)
		}
		if strings.Contains(respSample.Body.String(), "Logs &amp; Artifacts") {
			t.Errorf("expected plain sample page without artifacts to omit Logs & Artifacts section")
		}
	})

	t.Run("CustomNamespaceAndLocalDirStore_PreservesNamespaceInLinksAndFetches", func(t *testing.T) {
		localSink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
		customMeta := artifacts.RunMetadata{
			RunName:      "custom-ns-run",
			RunNamespace: "custom-ns",
			Commit:       commit,
			EvalID:       "bench/custom",
		}
		customResults, err := artifacts.StoreArtifact(t.Context(), localSink, customMeta, "results.json", resultsJSON)
		if err != nil {
			t.Fatalf("failed to store results.json in local sink: %v", err)
		}
		customLogContent := []byte("custom namespace diagnostic log\n")
		customLogPath, err := artifacts.StoreEvalFile(t.Context(), localSink, customMeta, "logs-litellm.log", customLogContent)
		if err != nil {
			t.Fatalf("failed to store litellm.log in local sink: %v", err)
		}

		customRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "custom-ns-run",
				Namespace: "custom-ns",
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
						ID:      "bench/custom",
						Phase:   v1alpha1.EvalPhaseCompleted,
						LogPath: customResults.Location,
						LogHash: customResults.Hash,
						Artifacts: []v1alpha1.EvalArtifact{
							{
								Name:      "litellm.log",
								Path:      customLogPath,
								SizeBytes: int64(len(customLogContent)),
							},
						},
					},
				},
			},
		}

		customClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(customRun).Build()
		customServer := NewServer(Config{
			Client:           customClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink:     localSink,
		})

		reqTask := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/custom-ns-run/evals/bench%2Fcustom/samples?namespace=custom-ns", nil)
		respTask := httptest.NewRecorder()
		customServer.ServeHTTP(respTask, reqTask)
		if respTask.Code != http.StatusOK {
			t.Fatalf("custom namespace task page status = %d, want 200; body = %s", respTask.Code, respTask.Body.String())
		}
		expectedLink := "/github.com/gke-labs/eval-runner/runs/custom-ns-run/evals/bench%2Fcustom/artifacts/litellm.log?namespace=custom-ns"
		if !strings.Contains(respTask.Body.String(), expectedLink) {
			t.Errorf("expected custom namespace task page to contain %q", expectedLink)
		}

		reqArtifact := httptest.NewRequest(http.MethodGet, expectedLink, nil)
		respArtifact := httptest.NewRecorder()
		customServer.ServeHTTP(respArtifact, reqArtifact)
		if respArtifact.Code != http.StatusOK {
			t.Fatalf("custom namespace artifact fetch status = %d, want 200; body = %q", respArtifact.Code, respArtifact.Body.String())
		}
		if respArtifact.Body.String() != string(customLogContent) {
			t.Errorf("custom namespace artifact body = %q, want %q", respArtifact.Body.String(), string(customLogContent))
		}
	})
}

func TestTemplateRendering_TaskArtifactsAndEscaping(t *testing.T) {
	repo := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	t.Run("TaskSamplesList_WithAndWithoutArtifacts", func(t *testing.T) {
		withoutArtifacts := EvalSamplesListView{
			ActiveTab:     NavTabRuns,
			Repo:          repo,
			Namespace:     "eval-runner",
			RunName:       "run-1",
			EvalID:        "bench/eval",
			EscapedEvalID: "bench%2Feval",
			Commit:        "abc1234",
			Model:         "gemini-2.5-pro",
			LogPath:       "gs://bucket/runs/abc1234/bench/eval/results.json",
		}
		var withoutBuffer bytes.Buffer
		if err := RenderEvalSamplesList(&withoutBuffer, withoutArtifacts); err != nil {
			t.Fatalf("RenderEvalSamplesList without artifacts failed: %v", err)
		}
		withoutRendered := withoutBuffer.String()
		if strings.Contains(withoutRendered, "Logs &amp; Artifacts") {
			t.Errorf("expected no Logs & Artifacts section when Artifacts is empty")
		}
		if strings.Contains(withoutRendered, "<script") {
			t.Errorf("expected no <script> tag when there are no previewable artifacts")
		}
		wantHeaderLog := `<span class="log-path mono" title="gs://bucket/runs/abc1234/bench/eval/results.json">results.json</span>`
		if !strings.Contains(withoutRendered, wantHeaderLog) {
			t.Errorf("expected clean log label in samples header %q", wantHeaderLog)
		}

		withArtifacts := withoutArtifacts
		withArtifacts.Phase = v1alpha1.EvalPhaseFailed
		withArtifacts.PhaseChip = "bad"
		withArtifacts.EvalMessage = "exit 1 <script>alert(1)</script>"
		withArtifacts.LogPath = ""
		withArtifacts.NoResultsMessage = "No evaluation results log recorded for this eval."
		withArtifacts.Artifacts = []EvalArtifactRow{
			{
				Name:      "litellm.log",
				SizeBytes: 2048,
				SizeText:  "2.0 KB",
				Link:      "/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/litellm.log",
			},
			{
				Name:      "bundle.tar.gz",
				SizeBytes: 4096,
				SizeText:  "4.0 KB",
				Link:      "/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/bundle.tar.gz",
			},
			{
				Name:      `bad<img src=x>.log`,
				SizeBytes: 12,
				SizeText:  "12 B",
				Link:      "/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/bad.log",
			},
		}
		var withBuffer bytes.Buffer
		if err := RenderEvalSamplesList(&withBuffer, withArtifacts); err != nil {
			t.Fatalf("RenderEvalSamplesList with artifacts failed: %v", err)
		}
		rendered := withBuffer.String()
		for _, expected := range []string{
			"Logs &amp; Artifacts",
			"3 files",
			"litellm.log",
			"2.0 KB",
			`<details class="artifact-preview" data-artifact-url="/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/litellm.log">`,
			"bundle.tar.gz",
			"&lt;script&gt;alert(1)&lt;/script&gt;",
			"bad&lt;img src=x&gt;.log",
			"No evaluation results log recorded for this eval.",
		} {
			if !strings.Contains(rendered, expected) {
				t.Errorf("expected rendered task page to contain %q", expected)
			}
		}
		if strings.Contains(rendered, `data-artifact-url="/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/bundle.tar.gz"`) {
			t.Errorf("expected non-text artifact bundle.tar.gz not to render inline preview")
		}
		for _, dangerous := range []string{"<script>alert(1)</script>", "<img"} {
			if strings.Contains(rendered, dangerous) {
				t.Errorf("found unescaped dangerous markup %q in rendered task page", dangerous)
			}
		}
	})

	t.Run("SampleTranscript_WithAndWithoutArtifacts", func(t *testing.T) {
		withoutArtifacts := SampleTranscriptView{
			ActiveTab:       NavTabRuns,
			Repo:            repo,
			Namespace:       "eval-runner",
			RunName:         "run-1",
			EvalID:          "bench/eval",
			EscapedEvalID:   "bench%2Feval",
			SampleID:        "sample-1",
			EscapedSampleID: "sample-1",
			Status:          "pass",
			StatusUpper:     "PASS",
			StatusClass:     "good",
			LatencyStr:      "1.2s",
			TokensStr:       "250",
			LogPath:         "gs://bucket/runs/abc1234/bench/eval/results.json",
		}
		var withoutBuffer bytes.Buffer
		if err := RenderSampleTranscript(&withoutBuffer, withoutArtifacts); err != nil {
			t.Fatalf("RenderSampleTranscript without artifacts failed: %v", err)
		}
		if strings.Contains(withoutBuffer.String(), "Logs &amp; Artifacts") {
			t.Errorf("expected no Logs & Artifacts section on sample page when Artifacts is empty")
		}

		withArtifacts := withoutArtifacts
		withArtifacts.EvalLogsLink = "/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/samples#logs-artifacts"
		withArtifacts.Artifacts = []EvalArtifactRow{
			{
				Name:      "litellm.log",
				SizeBytes: 512,
				SizeText:  "512 B",
				Link:      "/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/litellm.log",
			},
			{
				Name:      `<script>evil</script>.log`,
				SizeBytes: 64,
				SizeText:  "64 B",
				Link:      "/github.com/gke-labs/eval-runner/runs/run-1/evals/bench%2Feval/artifacts/evil.log",
			},
		}
		var withBuffer bytes.Buffer
		if err := RenderSampleTranscript(&withBuffer, withArtifacts); err != nil {
			t.Fatalf("RenderSampleTranscript with artifacts failed: %v", err)
		}
		rendered := withBuffer.String()
		for _, expected := range []string{
			"Logs &amp; Artifacts",
			"Eval logs",
			"litellm.log",
			"512 B",
			"&lt;script&gt;evil&lt;/script&gt;.log",
		} {
			if !strings.Contains(rendered, expected) {
				t.Errorf("expected rendered sample page to contain %q", expected)
			}
		}
		if strings.Contains(rendered, "<script") {
			t.Errorf("found unescaped <script> tag in rendered sample page")
		}
	})
}
