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
	"encoding/json"
	"errors"
	"fmt"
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
		wantFormat   string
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
			name:         "samples list json",
			rest:         "triage%2Frunbook_lookup/samples.json",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "triage/runbook_lookup",
			wantSampleID: "",
			wantFormat:   ".json",
		},
		{
			name:         "samples list json with eval ID containing samples",
			rest:         "suite/samples/eval/samples.json",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "suite/samples/eval",
			wantSampleID: "",
			wantFormat:   ".json",
		},
		{
			name:         "samples list json with eval ID named samples",
			rest:         "samples/samples.json",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "samples",
			wantSampleID: "",
			wantFormat:   ".json",
		},
		{
			name:         "samples list json with eval ID named artifacts",
			rest:         "artifacts/samples.json",
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "artifacts",
			wantSampleID: "",
			wantFormat:   ".json",
		},
		{
			name:         "samples list json query escape hatch",
			rest:         "samples.json",
			query:        url.Values{"eval": {"triage/runbook_lookup"}},
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "triage/runbook_lookup",
			wantSampleID: "",
			wantFormat:   ".json",
		},
		{
			name:   "samples list json trailing slash rejected",
			rest:   "triage/runbook_lookup/samples.json/",
			wantOK: false,
		},
		{
			name:         "sample transcript json escape hatch preserved",
			rest:         "triage/runbook_lookup/samples.json",
			query:        url.Values{"sample": {"s1"}},
			wantOK:       true,
			wantKind:     runEvalRouteSamples,
			wantEvalID:   "triage/runbook_lookup",
			wantSampleID: "s1",
			wantFormat:   ".json",
		},
		{name: "samples list markdown", rest: "triage%2Frunbook_lookup/samples.md", wantOK: true, wantKind: runEvalRouteSamples, wantEvalID: "triage/runbook_lookup", wantFormat: ".md"},
		{name: "samples list markdown with eval ID containing samples", rest: "suite/samples/eval/samples.md", wantOK: true, wantKind: runEvalRouteSamples, wantEvalID: "suite/samples/eval", wantFormat: ".md"},
		{name: "samples list markdown with eval ID named samples", rest: "samples/samples.md", wantOK: true, wantKind: runEvalRouteSamples, wantEvalID: "samples", wantFormat: ".md"},
		{name: "samples list markdown with eval ID named artifacts", rest: "artifacts/samples.md", wantOK: true, wantKind: runEvalRouteSamples, wantEvalID: "artifacts", wantFormat: ".md"},
		{name: "samples list markdown query escape hatch", rest: "samples.md", query: url.Values{"eval": {"triage/runbook_lookup"}}, wantOK: true, wantKind: runEvalRouteSamples, wantEvalID: "triage/runbook_lookup", wantFormat: ".md"},
		{name: "samples list markdown trailing slash rejected", rest: "triage/runbook_lookup/samples.md/", wantOK: false},
		{name: "sample transcript markdown escape hatch preserved", rest: "triage/runbook_lookup/samples.md", query: url.Values{"sample": {"s1"}}, wantOK: true, wantKind: runEvalRouteSamples, wantEvalID: "triage/runbook_lookup", wantSampleID: "s1", wantFormat: ".md"},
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
			if got.format != testCase.wantFormat {
				t.Errorf("format = %q, want %q", got.format, testCase.wantFormat)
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

func TestServerSampleTranscript_ATIFTrajectory(t *testing.T) {
	baseDir := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: baseDir}
	const runName, ns, commit, model = "atif-run", "eval-runner", "1234567890abcdef", "gemini-2.5-pro"

	reward, err := artifacts.ParseHarborRewardJSON([]byte(`{"reward": 1.0}`))
	if err != nil {
		t.Fatalf("ParseHarborRewardJSON: %v", err)
	}
	storeLog := func(evalID string, logBytes []byte) artifacts.StoredArtifact {
		t.Helper()
		stored, err := artifacts.StoreArtifact(t.Context(), sink, artifacts.RunMetadata{
			RunName: runName, RunNamespace: ns, Commit: commit, EvalID: evalID,
		}, "results.json", logBytes)
		if err != nil {
			t.Fatalf("StoreArtifact(%s): %v", evalID, err)
		}
		return stored
	}
	storeRewardLog := func(evalID string) artifacts.StoredArtifact {
		t.Helper()
		inspectBytes, err := artifacts.HarborRewardToInspectLog(reward, evalID, model)
		if err != nil {
			t.Fatalf("HarborRewardToInspectLog(%s): %v", evalID, err)
		}
		return storeLog(evalID, inspectBytes)
	}
	storeATIF := func(targetCommit, evalID, filename string, data []byte) string {
		t.Helper()
		storedPath, err := artifacts.StoreEvalFile(t.Context(), sink, artifacts.RunMetadata{
			RunName: runName, RunNamespace: ns, Commit: targetCommit, EvalID: evalID,
		}, filename, data)
		if err != nil {
			t.Fatalf("StoreEvalFile(%s/%s): %v", evalID, filename, err)
		}
		return storedPath
	}

	validATIF := []byte(`{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-1","trajectory":{"agent":{"name":"claude-code"}}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":1,"source":"user","content":[{"type":"text","text":"Fix the failing auth test."}]}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":2,"source":"agent","content":[{"type":"reasoning","reasoning":{"text":"Inspecting failing package first."}},{"type":"action","action_id":"a1"},{"type":"text","text":"Updated auth check and verified tests pass."}],"actions":[{"action_id":"a1","type":"tool","name":"bash","canonical":{"type":"shell_command","shell_command":{"command":"go test ./auth","exit_code":0}},"output":[{"type":"text","text":"ok github.com/example/auth"}]}]}}
`)
	var boundedBuffer bytes.Buffer
	fmt.Fprintf(&boundedBuffer, "{\"type\":\"meta\",\"meta\":{\"schema_version\":\"ATIF-v2.0\",\"document_type\":\"trajectories\"}}\n{\"type\":\"trajectory\",\"trajectory_id\":\"traj-big\",\"trajectory\":{}}\n{\"type\":\"step\",\"trajectory_id\":\"traj-big\",\"step\":{\"step_id\":1,\"source\":\"user\",\"content\":[{\"type\":\"text\",\"text\":%q}]}}\n",
		"LONG_START_"+strings.Repeat("x", maxMessageBytes+512)+"_LONG_END")
	for stepID := 2; stepID <= maxEvents+5; stepID++ {
		fmt.Fprintf(&boundedBuffer, "{\"type\":\"step\",\"trajectory_id\":\"traj-big\",\"step\":{\"step_id\":%d,\"source\":\"agent\",\"content\":[{\"type\":\"text\",\"text\":\"step-%d\"}]}}\n", stepID, stepID)
	}

	validATIFPath := storeATIF(commit, "harbor/fix_auth", "logs-trajectory.atif.jsonl", validATIF)
	boundedATIFPath := storeATIF(commit, "harbor/bounded", "logs-agent.atif.jsonl", boundedBuffer.Bytes())
	malformedPath := storeATIF(commit, "harbor/malformed", "logs-trajectory.atif.jsonl", []byte("{not valid atif json\n"))
	otherCommitATIFPath := storeATIF("deadbeef00000000", "harbor/cross_commit", "logs-trajectory.atif.jsonl",
		[]byte(strings.ReplaceAll(string(validATIF), "Fix the failing auth test.", "SECRET_OTHER_COMMIT")))
	multiSampleATIFPath := storeATIF(commit, "multi/two_samples", "logs-trajectory.atif.jsonl", validATIF)
	multiSampleLog := storeLog("multi/two_samples", []byte(`{"version":2,"status":"success","eval":{"task":"multi/two_samples","model":"gemini-2.5-pro"},"samples":[{"id":"sample-a","epoch":1,"scores":{"reward":{"value":1.0}}},{"id":"sample-b","epoch":1,"scores":{"reward":{"value":0.0}}}]}`))

	evalWithLog := func(evalID string, storedLog artifacts.StoredArtifact, artifactName, artifactPath string, sizeBytes int64) v1alpha1.EvalStatus {
		return v1alpha1.EvalStatus{
			ID: evalID, Phase: v1alpha1.EvalPhaseCompleted, LogPath: storedLog.Location, LogHash: storedLog.Hash,
			Artifacts: []v1alpha1.EvalArtifact{{Name: artifactName, Path: artifactPath, SizeBytes: sizeBytes}},
		}
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: ns},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commit}, Model: model},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				evalWithLog("harbor/fix_auth", storeRewardLog("harbor/fix_auth"), "trajectory.atif.jsonl", validATIFPath, int64(len(validATIF))),
				evalWithLog("harbor/bounded", storeRewardLog("harbor/bounded"), "agent.atif.jsonl", boundedATIFPath, int64(boundedBuffer.Len())),
				evalWithLog("harbor/malformed", storeRewardLog("harbor/malformed"), "trajectory.atif.jsonl", malformedPath, 21),
				evalWithLog("harbor/missing", storeRewardLog("harbor/missing"), "trajectory.atif.jsonl", filepath.Join(baseDir, "runs", commit, "harbor%2Fmissing", "logs-trajectory.atif.jsonl"), 128),
				evalWithLog("harbor/oversized", storeRewardLog("harbor/oversized"), "trajectory.atif.jsonl", validATIFPath, artifacts.DefaultMaxLoadBytes+1),
				evalWithLog("harbor/cross_commit", storeRewardLog("harbor/cross_commit"), "trajectory.atif.jsonl", otherCommitATIFPath, int64(len(validATIF))),
				evalWithLog("multi/two_samples", multiSampleLog, "trajectory.atif.jsonl", multiSampleATIFPath, int64(len(validATIF))),
			},
		},
	}

	server := NewServer(Config{
		Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(run).Build(), DefaultNamespace: ns, ArtifactSink: sink,
	})
	getBody := func(t *testing.T, requestPath string) string {
		t.Helper()
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, httptest.NewRequest(http.MethodGet, requestPath, nil))
		if resp.Code != http.StatusOK {
			t.Fatalf("GET %s: status = %d, want 200; body = %s", requestPath, resp.Code, resp.Body.String())
		}
		return resp.Body.String()
	}
	samplePath := func(evalID, sampleID string) string {
		return "/github.com/gke-labs/eval-runner/runs/atif-run/evals/" + url.PathEscape(evalID) + "/samples/" + url.PathEscape(sampleID)
	}

	t.Run("RendersATIFStepsAndKeepsRawArtifactVisible", func(t *testing.T) {
		body := getBody(t, samplePath("harbor/fix_auth", "harbor/fix_auth"))
		artifactHref := "/github.com/gke-labs/eval-runner/runs/atif-run/evals/" + url.PathEscape("harbor/fix_auth") + "/artifacts/trajectory.atif.jsonl"
		for _, want := range []string{
			"Fix the failing auth test.", `<span class="k">reasoning</span>`, "Inspecting failing package first.",
			`bash(command=&#34;go test ./auth&#34;)`, "ok github.com/example/auth",
			"Updated auth check and verified tests pass.", "Logs &amp; Artifacts", `href="` + artifactHref + `"`,
		} {
			if !strings.Contains(body, want) {
				t.Errorf("sample page missing %q", want)
			}
		}
		samplesBody := getBody(t, "/github.com/gke-labs/eval-runner/runs/atif-run/evals/"+url.PathEscape("harbor/fix_auth")+"/samples")
		if !strings.Contains(samplesBody, `download="trajectory.atif.jsonl"`) {
			t.Errorf("samples page did not expose downloadable trajectory.atif.jsonl")
		}
		if rawBody := getBody(t, artifactHref); rawBody != string(validATIF) {
			t.Errorf("GET %s: raw ATIF body mismatch", artifactHref)
		}
	})

	t.Run("AppliesEventAndMessageTruncationBounds", func(t *testing.T) {
		body := getBody(t, samplePath("harbor/bounded", "harbor/bounded"))
		for _, want := range []string{
			"LONG_START_", fmt.Sprintf("[Transcript truncated: showing first %d of %d events]", maxEvents, maxEvents+5), fmt.Sprintf("step-%d", maxEvents),
		} {
			if !strings.Contains(body, want) {
				t.Errorf("bounded sample page missing %q", want)
			}
		}
		if strings.Contains(body, "_LONG_END") || strings.Contains(body, fmt.Sprintf("step-%d", maxEvents+1)) {
			t.Errorf("expected ATIF transcript to respect maxMessageBytes and maxEvents bounds")
		}
	})

	t.Run("DoesNotAttachEvalATIFToMultiSampleEval", func(t *testing.T) {
		body := getBody(t, samplePath("multi/two_samples", "sample-a"))
		if strings.Contains(body, "Fix the failing auth test.") {
			t.Errorf("eval-level ATIF trajectory must not be attached to multi-sample eval samples")
		}
		if !strings.Contains(body, "No transcript events recorded for this sample.") || !strings.Contains(body, "trajectory.atif.jsonl") {
			t.Errorf("expected empty transcript fallback with raw trajectory.atif.jsonl still listed")
		}
	})

	t.Run("DegradesGracefullyWhenATIFInvalidMissingOversizedOrDisallowed", func(t *testing.T) {
		for _, evalID := range []string{"harbor/malformed", "harbor/missing", "harbor/oversized", "harbor/cross_commit"} {
			body := getBody(t, samplePath(evalID, evalID))
			if !strings.Contains(body, "No transcript events recorded for this sample.") || !strings.Contains(body, "trajectory.atif.jsonl") {
				t.Errorf("%s: expected empty transcript fallback and raw artifact link", evalID)
			}
			if strings.Contains(body, "SECRET_OTHER_COMMIT") {
				t.Errorf("%s: cross-commit ATIF content leaked", evalID)
			}
		}
	})
}

func TestSampleTranscript_MultiScorerBreakdown(t *testing.T) {
	store := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	oversizedExplanation := strings.Repeat("a", maxTranscriptFieldBytes+256)
	resultsJSON := []byte(fmt.Sprintf(`{
		"version": 2,
		"eval": {"task": "bench/multi", "scorers": [{"name": "reward"}]},
		"samples": [
			{
				"id": "s-multi",
				"scores": {
					"rubric": {"value": 0.5, "explanation": %q},
					"reward": {"value": 0.75, "explanation": "partial <script>alert(1)</script> fix"},
					"accuracy": {"value": "C"}
				},
				"messages": [{"role": "user", "content": "solve task"}]
			},
			{
				"id": "s-single",
				"scores": {
					"reward": {"value": 1.0, "explanation": "all tests passed"}
				},
				"messages": [{"role": "user", "content": "solve single"}]
			}
		]
	}`, oversizedExplanation))

	meta := artifacts.RunMetadata{
		RunName:      "scorer-run",
		RunNamespace: "eval-runner",
		Commit:       "deadbeef",
		EvalID:       "bench/multi",
	}
	stored, err := artifacts.StoreArtifact(t.Context(), store, meta, "results.json", resultsJSON)
	if err != nil {
		t.Fatalf("StoreArtifact failed: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "scorer-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "deadbeef"},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "bench/multi", Phase: v1alpha1.EvalPhaseCompleted, LogPath: stored.Location, LogHash: stored.Hash},
			},
		},
	}

	server := NewServer(Config{
		Client:           fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(run).Build(),
		DefaultNamespace: "eval-runner",
		ArtifactSink:     store,
	})

	t.Run("MultiScorerSampleRendersBreakdownTable", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/scorer-run/evals/bench%2Fmulti/samples/s-multi", nil)
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, req)
		if resp.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Code, resp.Body.String())
		}
		body := resp.Body.String()
		for _, want := range []string{
			`<section class="scorers-section" id="scorers">`,
			`<table class="scorers-table">`,
			`reward<span class="scorer-primary-badge">primary</span>`,
			`<td class="num scorer-score">0.75</td>`,
			`partial &lt;script&gt;alert(1)&lt;/script&gt; fix`,
			`<td class="mono scorer-name">accuracy</td>`,
			`<td class="num scorer-score">1.00</td>`,
			`<td class="scorer-explanation">—</td>`,
			`<td class="mono scorer-name">rubric</td>`,
			`<td class="num scorer-score">0.50</td>`,
			fmt.Sprintf("... [truncated, %d bytes total]", len(oversizedExplanation)),
		} {
			if !strings.Contains(body, want) {
				t.Errorf("expected multi-scorer page to contain %q", want)
			}
		}
		if strings.Contains(body, "<script>alert(1)</script>") {
			t.Errorf("found unescaped <script> tag in multi-scorer page")
		}
		rewardIndex := strings.Index(body, `reward<span class="scorer-primary-badge">primary</span>`)
		accuracyIndex := strings.Index(body, `<td class="mono scorer-name">accuracy</td>`)
		rubricIndex := strings.Index(body, `<td class="mono scorer-name">rubric</td>`)
		if !(rewardIndex >= 0 && accuracyIndex > rewardIndex && rubricIndex > accuracyIndex) {
			t.Errorf("expected scorer order reward (primary) -> accuracy -> rubric, got indices %d, %d, %d", rewardIndex, accuracyIndex, rubricIndex)
		}
	})

	t.Run("SingleScorerSampleOmitsBreakdownTable", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/scorer-run/evals/bench%2Fmulti/samples/s-single", nil)
		resp := httptest.NewRecorder()
		server.ServeHTTP(resp, req)
		if resp.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200; body = %s", resp.Code, resp.Body.String())
		}
		body := resp.Body.String()
		if !strings.Contains(body, "all tests passed") {
			t.Errorf("expected single-scorer page to retain grader reason")
		}
		for _, unwanted := range []string{`id="scorers"`, `<table class="scorers-table">`} {
			if strings.Contains(body, unwanted) {
				t.Errorf("expected single-scorer page not to render %q", unwanted)
			}
		}
	})
}

func TestSampleTranscript_JSONEndpoint(t *testing.T) {
	store := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	commit := "abcdef1234567890"
	storeFile := func(runName, evalID, filename string, data []byte) artifacts.StoredArtifact {
		t.Helper()
		stored, err := artifacts.StoreArtifact(t.Context(), store, artifacts.RunMetadata{
			RunName: runName, RunNamespace: "eval-runner", Commit: commit, EvalID: evalID,
		}, filename, data)
		if err != nil {
			t.Fatalf("StoreArtifact(%s/%s): %v", evalID, filename, err)
		}
		return stored
	}

	atifLog := storeFile("sample-run", "harbor/fix_auth", "results.json", []byte(`{
		"version": 2,
		"eval": {"task": "harbor/fix_auth", "scorers": [{"name": "reward"}]},
		"samples": [{
			"id": "case.1", "target": "All auth tests pass", "error": {"message": "exit status 1"}, "total_time": 12.5,
			"model_usage": {"gemini-2.5-pro": {"input_tokens": 1200, "output_tokens": 300, "total_tokens": 1500}},
			"scores": {"reward": {"value": 0.75, "explanation": "partial fix"}, "rubric": {"value": 0.5, "explanation": "missing edge test"}}
		}]
	}`))
	atifData := []byte(`{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-1","trajectory":{"agent":{"name":"claude-code"}}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":1,"source":"system","content":[{"type":"text","text":"Follow repo rules."}]}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":2,"source":"user","content":[{"type":"text","text":"Fix auth."}]}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":3,"source":"agent","content":[{"type":"reasoning","reasoning":{"text":"Checking auth."}},{"type":"action","action_id":"a1"},{"type":"text","text":"Done."}],"actions":[{"action_id":"a1","type":"tool","name":"bash","canonical":{"type":"shell_command","shell_command":{"command":"go test ./auth","exit_code":0}},"output":[{"type":"text","text":"ok"}]}]}}
`)
	atifArtifact := storeFile("sample-run", "harbor/fix_auth", "logs-trajectory.atif.jsonl", atifData)
	samplesArtifact := storeFile("sample-run", "harbor/fix_auth", "logs-samples.json", []byte(`{"artifact":true}`))
	artifactMarkdown := storeFile("sample-run", "harbor/fix_auth", "logs-samples.md", []byte("# raw artifact\n"))
	reservedLog := storeFile("sample-run", "bench/reserved", "results.json", []byte(`{"version":2,"eval":{"task":"bench/reserved"},"samples":[{"id":"samples","scores":{"reward":{"value":1.0}}}]}`))
	literalJSONLog := storeFile("sample-run", "bench/literal", "results.json", []byte(`{"version":2,"eval":{"task":"bench/literal"},"samples":[{"id":"samples.json","scores":{"reward":{"value":1.0}}},{"id":"samples.md","scores":{"reward":{"value":0.0}}}]}`))
	corruptLog := storeFile("sample-run", "bench/corrupt", "results.json", []byte(`{not valid json`))
	legacyLog := storeFile("legacy-run", "legacy/check", "results.json", []byte(`{"version":2,"eval":{"task":"legacy/check"},"samples":[{"id":"s1","total_time":2.0,"scores":{"reward":{"value":1.0}}}]}`))

	repoRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "sample-run", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commit}, Model: "gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID: "harbor/fix_auth", Phase: v1alpha1.EvalPhaseCompleted, LogPath: atifLog.Location, LogHash: atifLog.Hash,
					Artifacts: []v1alpha1.EvalArtifact{
						{Name: "trajectory.atif.jsonl", Path: atifArtifact.Location, SizeBytes: int64(len(atifData))},
						{Name: "samples.json", Path: samplesArtifact.Location, SizeBytes: 17},
						{Name: "samples.md", Path: artifactMarkdown.Location, SizeBytes: 15},
					},
				},
				{ID: "bench/reserved", Phase: v1alpha1.EvalPhaseCompleted, LogPath: reservedLog.Location, LogHash: reservedLog.Hash},
				{ID: "bench/literal", Phase: v1alpha1.EvalPhaseCompleted, LogPath: literalJSONLog.Location, LogHash: literalJSONLog.Hash},
				{ID: "bench/corrupt", Phase: v1alpha1.EvalPhaseCompleted, LogPath: corruptLog.Location, LogHash: corruptLog.Hash},
			},
		},
	}
	legacyRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "legacy-run", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: commit}, Model: "gemini-2.5-pro"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: []v1alpha1.EvalStatus{{ID: "legacy/check", Phase: v1alpha1.EvalPhaseCompleted, LogPath: legacyLog.Location, LogHash: legacyLog.Hash}}},
	}

	server := NewServer(Config{
		Client:           fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(repoRun, legacyRun).Build(),
		DefaultNamespace: "eval-runner",
		ArtifactSink:     store,
	})
	get := func(path string) *httptest.ResponseRecorder {
		w := httptest.NewRecorder()
		server.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w
	}
	decodeSampleJSON := func(t *testing.T, path string) (SampleTranscriptView, string) {
		t.Helper()
		resp := get(path)
		if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "application/json; charset=utf-8" || resp.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET %s = %d (ct=%q, nosniff=%q)", path, resp.Code, resp.Header().Get("Content-Type"), resp.Header().Get("X-Content-Type-Options"))
		}
		var view SampleTranscriptView
		if err := json.Unmarshal(resp.Body.Bytes(), &view); err != nil {
			t.Fatalf("GET %s json.Unmarshal: %v", path, err)
		}
		return view, resp.Body.String()
	}

	basePath := "/github.com/gke-labs/eval-runner/runs/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/samples/case.1"
	view, raw := decodeSampleJSON(t, basePath+".json")
	for _, forbidden := range []string{
		`"ActiveTab"`, `"StatusClass"`, `"StatusUpper"`, `"ExpandAll"`, `"ExpandAllLink"`, `"CollapseAllLink"`,
		`"JSONLink"`, `"MarkdownLink"`, `"OverviewLink"`, `"EvalDetailLink"`, `"RunLink"`, `"SamplesLink"`, `"EscapedEvalID"`,
		`"EscapedSampleID"`, `"LatencyStr"`, `"TokensStr"`, `"EvalLogsLink"`, `"ArtifactFooter"`, `"Collapsible"`, `"SizeText"`, `"Class"`,
	} {
		if strings.Contains(raw, forbidden) {
			t.Errorf("JSON response leaked UI chrome key %s", forbidden)
		}
	}
	if view.RunName != "sample-run" || view.EvalID != "harbor/fix_auth" || view.SampleID != "case.1" || view.Score != "0.75" || view.Status != "error" || view.Error != "exit status 1" {
		t.Errorf("unexpected metadata: %+v", view)
	}
	if view.LatencySeconds == nil || *view.LatencySeconds != 12.5 || view.Tokens == nil || view.Tokens.Total != 1500 || view.Tokens.Input != 1200 || view.Tokens.Output != 300 {
		t.Errorf("unexpected latency/tokens: latency=%v tokens=%+v", view.LatencySeconds, view.Tokens)
	}
	if view.Target != "All auth tests pass" || view.Explanation != "partial fix" || len(view.Scores) != 2 || !view.Scores[0].Primary || len(view.Rows) != 6 || len(view.Artifacts) != 3 {
		t.Errorf("unexpected scorers/rows/artifacts: scores=%d rows=%d artifacts=%d", len(view.Scores), len(view.Rows), len(view.Artifacts))
	}

	// Empty ?sample= still strips .json suffix from the path segment.
	if got, _ := decodeSampleJSON(t, basePath+".json?sample="); got.SampleID != "case.1" {
		t.Errorf("empty ?sample= decoded sampleID=%q, want case.1", got.SampleID)
	}

	// Sample ID "samples" resolves .../samples/samples.json to JSON, while literal "samples.json" stays HTML and serves JSON via .json.json and escape hatches.
	reservedBase := "/github.com/gke-labs/eval-runner/runs/sample-run/evals/" + url.PathEscape("bench/reserved")
	if got, _ := decodeSampleJSON(t, reservedBase+"/samples/samples.json"); got.SampleID != "samples" {
		t.Errorf("samples/samples.json decoded sampleID=%q, want samples", got.SampleID)
	}
	literalBase := "/github.com/gke-labs/eval-runner/runs/sample-run/evals/" + url.PathEscape("bench/literal")
	if resp := get(literalBase + "/samples/samples.json"); resp.Code != http.StatusOK || !strings.HasPrefix(resp.Header().Get("Content-Type"), "text/html") {
		t.Fatalf("literal samples.json HTML: code=%d ct=%q", resp.Code, resp.Header().Get("Content-Type"))
	}
	for _, jsonPath := range []string{
		literalBase + "/samples/samples.json.json",
		literalBase + "/samples.json?sample=samples.json",
		"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.json?eval=bench/literal&sample=samples.json",
	} {
		if got, _ := decodeSampleJSON(t, jsonPath); got.SampleID != "samples.json" {
			t.Errorf("GET %s decoded sampleID=%q, want samples.json", jsonPath, got.SampleID)
		}
	}

	// Legacy routes (unattached 200, escape hatch 200, repo-attached 308), HTML alternate links, and artifacts unaffected.
	legacyBase := "/runs/eval-runner/legacy-run/evals/" + url.PathEscape("legacy/check") + "/samples/s1"
	if got, _ := decodeSampleJSON(t, legacyBase+".json"); got.SampleID != "s1" {
		t.Errorf("legacy .json sampleID=%q, want s1", got.SampleID)
	}
	if got, _ := decodeSampleJSON(t, "/runs/eval-runner/legacy-run/evals/samples.json?eval=legacy/check&sample=s1"); got.SampleID != "s1" {
		t.Errorf("legacy escape hatch sampleID=%q, want s1", got.SampleID)
	}
	if resp := get("/runs/eval-runner/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/samples/case.1.json"); resp.Code != http.StatusPermanentRedirect || resp.Header().Get("Location") != basePath+".json" {
		t.Errorf("legacy redirect = %d loc=%q, want 308 %q", resp.Code, resp.Header().Get("Location"), basePath+".json")
	}
	for _, htmlPath := range []string{basePath, legacyBase} {
		resp := get(htmlPath)
		body := resp.Body.String()
		if resp.Code != http.StatusOK ||
			!strings.Contains(body, `<link rel="alternate" type="application/json" href="`+htmlPath+`.json">`) ||
			!strings.Contains(body, `href="`+htmlPath+`.json" style="color:var(--muted)">JSON</a>`) ||
			!strings.Contains(body, `<link rel="alternate" type="text/markdown" href="`+htmlPath+`.md">`) ||
			!strings.Contains(body, `<button type="button" class="copy-md-btn" data-markdown-url="`+htmlPath+`.md" aria-live="polite">Copy Markdown</button>`) ||
			!strings.Contains(body, `href="`+htmlPath+`.md" style="color:var(--muted)">Markdown</a>`) ||
			!strings.Contains(body, `document.querySelectorAll(".copy-md-btn[data-markdown-url]")`) {
			t.Errorf("GET %s missing alternate/header JSON or Markdown links (code=%d)", htmlPath, resp.Code)
		}
	}
	artifactPath := "/github.com/gke-labs/eval-runner/runs/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/artifacts/samples.json"
	if resp := get(artifactPath); resp.Code != http.StatusOK || strings.TrimSpace(resp.Body.String()) != `{"artifact":true}` {
		t.Errorf("artifact samples.json = %d body=%q", resp.Code, resp.Body.String())
	}

	// Markdown (.md) endpoint: repo-scoped, legacy, redirect, literal sample IDs, escape hatches, and artifact isolation.
	fetchMarkdown := func(t *testing.T, path string) string {
		t.Helper()
		markdownResponse := get(path)
		if markdownResponse.Code != http.StatusOK || markdownResponse.Header().Get("Content-Type") != "text/markdown; charset=utf-8" || markdownResponse.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET %s = %d (ct=%q, nosniff=%q)", path, markdownResponse.Code, markdownResponse.Header().Get("Content-Type"), markdownResponse.Header().Get("X-Content-Type-Options"))
		}
		return markdownResponse.Body.String()
	}
	markdownBody := fetchMarkdown(t, basePath+".md")
	for _, want := range []string{
		"# case.1", "- **Status:** **ERROR**", "- **Score:** **0.75**", "- **Latency:** 12.5s", "- **Tokens:** 1,500 (1,200 in / 300 out)",
		"- **Error:** exit status 1", "[HTML](" + basePath + ") · [JSON](" + basePath + ".json)",
		"## Scorers", "reward (primary)", "rubric", "## Pass Rule", "All auth tests pass", "## Grader Reason", "partial fix",
		"### 1. system", "Follow repo rules.", "### 2. user", "Fix auth.", "### 3. reasoning", "### 4. tool\\_call", "### 5. tool", "### 6. assistant",
		"## Artifacts", "trajectory.atif.jsonl",
	} {
		if !strings.Contains(markdownBody, want) {
			t.Errorf("GET %s.md missing %q:\n%s", basePath, want, markdownBody)
		}
	}
	if !strings.Contains(fetchMarkdown(t, legacyBase+".md"), "[HTML]("+legacyBase+") · [JSON]("+legacyBase+".json)") {
		t.Errorf("legacy .md missing HTML/JSON links")
	}
	if !strings.Contains(fetchMarkdown(t, "/runs/eval-runner/legacy-run/evals/samples.md?eval=legacy/check&sample=s1"), "# s1") {
		t.Errorf("legacy samples.md escape hatch missing sample heading")
	}
	if redirect := get("/runs/eval-runner/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/samples/case.1.md"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != basePath+".md" {
		t.Errorf("legacy .md redirect = %d loc=%q, want 308 %q", redirect.Code, redirect.Header().Get("Location"), basePath+".md")
	}
	if !strings.Contains(fetchMarkdown(t, reservedBase+"/samples/samples.md"), "- **Sample:** `samples`") {
		t.Errorf("samples/samples.md did not resolve sample named samples")
	}
	if response := get(literalBase + "/samples/samples.md"); response.Code != http.StatusOK || !strings.HasPrefix(response.Header().Get("Content-Type"), "text/html") {
		t.Errorf("literal samples.md HTML: code=%d ct=%q", response.Code, response.Header().Get("Content-Type"))
	}
	for _, markdownPath := range []string{
		literalBase + "/samples/samples.md.md",
		literalBase + "/samples.md?sample=samples.md",
		"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.md?eval=bench/literal&sample=samples.md",
	} {
		if !strings.Contains(fetchMarkdown(t, markdownPath), "- **Sample:** `samples.md`") {
			t.Errorf("GET %s did not resolve literal samples.md", markdownPath)
		}
	}
	if response := get("/github.com/gke-labs/eval-runner/runs/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/artifacts/samples.md"); response.Code != http.StatusOK || response.Body.String() != "# raw artifact\n" {
		t.Errorf("artifact samples.md = %d body=%q", response.Code, response.Body.String())
	}

	// Eval samples list .json endpoint: repo-scoped, escape hatch, legacy, redirect, HTML links, and UI-chrome cleanliness.
	decodeSamplesListJSON := func(t *testing.T, path string) (EvalSamplesListView, string) {
		t.Helper()
		resp := get(path)
		if resp.Code != http.StatusOK || resp.Header().Get("Content-Type") != "application/json; charset=utf-8" || resp.Header().Get("X-Content-Type-Options") != "nosniff" {
			t.Fatalf("GET %s = %d (ct=%q, nosniff=%q)", path, resp.Code, resp.Header().Get("Content-Type"), resp.Header().Get("X-Content-Type-Options"))
		}
		var listView EvalSamplesListView
		if err := json.Unmarshal(resp.Body.Bytes(), &listView); err != nil {
			t.Fatalf("GET %s json.Unmarshal: %v", path, err)
		}
		return listView, resp.Body.String()
	}
	listBase := "/github.com/gke-labs/eval-runner/runs/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/samples"
	listView, listRaw := decodeSamplesListJSON(t, listBase+".json")
	for _, forbidden := range []string{
		`"ActiveTab"`, `"Repo"`, `"LinkNamespace"`, `"JSONLink"`, `"MarkdownLink"`, `"OverviewLink"`, `"EvalDetailLink"`, `"RunLink"`,
		`"EscapedEvalID"`, `"PhaseChip"`, `"ShowingStart"`, `"ShowingEnd"`, `"HasPrev"`, `"PrevLink"`, `"HasNext"`,
		`"NextLink"`, `"IsTruncatedLog"`, `"TruncatedMessage"`, `"WarningLogPath"`, `"WarningLogURL"`,
		`"StorageMessage"`, `"LoadErrorMessage"`, `"ArtifactFooter"`, `"Version"`, `"EscapedID"`, `"AnchorID"`,
		`"StatusClass"`, `"ErrorPreview"`, `"TargetPreview"`, `"ExplanationPreview"`, `"LatencyStr"`, `"TokensStr"`, `"SizeText"`,
	} {
		if strings.Contains(listRaw, forbidden) {
			t.Errorf("samples list JSON leaked UI chrome key %s", forbidden)
		}
	}
	if listView.RunName != "sample-run" || listView.EvalID != "harbor/fix_auth" || listView.Phase != v1alpha1.EvalPhaseCompleted ||
		listView.TotalSamples != 1 || listView.Page != 1 || listView.TotalPages != 1 || len(listView.Artifacts) != 3 || len(listView.Samples) != 1 {
		t.Errorf("unexpected samples list JSON metadata: %+v", listView)
	}
	row := listView.Samples[0]
	if row.ID != "case.1" || row.Score != "0.75" || row.Status != "error" || row.Error != "exit status 1" ||
		row.LatencySeconds == nil || *row.LatencySeconds != 12.5 || row.Tokens == nil || row.Tokens.Total != 1500 ||
		row.Target != "All auth tests pass" || row.Explanation != "partial fix" || row.Link != basePath {
		t.Errorf("unexpected sample row in samples list JSON: %+v", row)
	}
	for _, listPath := range []string{
		listBase + ".json?sample=",
		listBase + ".json?view=transcript",
		"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.json?eval=harbor/fix_auth",
	} {
		if got, _ := decodeSamplesListJSON(t, listPath); got.EvalID != "harbor/fix_auth" || len(got.Samples) != 1 {
			t.Errorf("GET %s decoded evalID=%q samples=%d, want harbor/fix_auth with 1 sample", listPath, got.EvalID, len(got.Samples))
		}
	}
	legacyListBase := "/runs/eval-runner/legacy-run/evals/" + url.PathEscape("legacy/check") + "/samples"
	if got, _ := decodeSamplesListJSON(t, legacyListBase+".json"); got.EvalID != "legacy/check" || len(got.Samples) != 1 || got.Samples[0].Link != legacyBase {
		t.Errorf("legacy samples.json = %+v", got)
	}
	if redirect := get("/runs/eval-runner/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/samples.json"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != listBase+".json" {
		t.Errorf("legacy samples.json redirect = %d loc=%q, want 308 %q", redirect.Code, redirect.Header().Get("Location"), listBase+".json")
	}

	// Eval samples list .md endpoint: repo-scoped, escape hatches, legacy, redirect, and HTML links.
	listMarkdown := fetchMarkdown(t, listBase+".md")
	for _, want := range []string{
		`# harbor/fix\_auth`,
		"[HTML](" + listBase + ") · [JSON](" + listBase + ".json)",
		"| [case.1](" + basePath + ") | **ERROR** | 0.75 | 12.5s | 1,500 (1,200 in / 300 out) | exit status 1 |",
		"trajectory.atif.jsonl",
	} {
		if !strings.Contains(listMarkdown, want) {
			t.Errorf("GET %s.md missing %q:\n%s", listBase, want, listMarkdown)
		}
	}
	for _, listMarkdownPath := range []string{
		listBase + ".md?sample=",
		listBase + ".md?view=transcript",
		listBase + ".md?page=abc",
		listBase + ".md?page=0",
		"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.md?eval=harbor/fix_auth",
		"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.md?eval=harbor/fix_auth&sample=",
	} {
		if body := fetchMarkdown(t, listMarkdownPath); !strings.Contains(body, "## Failing & Errored Samples") {
			t.Errorf("GET %s did not render samples list markdown:\n%s", listMarkdownPath, body)
		}
	}
	if transcriptEscape := fetchMarkdown(t, listBase+".md?sample=case.1"); !strings.Contains(transcriptEscape, "# case.1") || !strings.Contains(transcriptEscape, "## Transcript") {
		t.Errorf("GET %s.md?sample=case.1 did not route to sample transcript markdown:\n%s", listBase, transcriptEscape)
	}
	if legacyListMarkdown := fetchMarkdown(t, legacyListBase+".md"); !strings.Contains(legacyListMarkdown, "[HTML]("+legacyListBase+") · [JSON]("+legacyListBase+".json)") || !strings.Contains(legacyListMarkdown, "[s1]("+legacyBase+")") {
		t.Errorf("legacy samples.md missing links:\n%s", legacyListMarkdown)
	}
	if redirect := get("/runs/eval-runner/sample-run/evals/" + url.PathEscape("harbor/fix_auth") + "/samples.md"); redirect.Code != http.StatusPermanentRedirect || redirect.Header().Get("Location") != listBase+".md" {
		t.Errorf("legacy samples.md redirect = %d loc=%q, want 308 %q", redirect.Code, redirect.Header().Get("Location"), listBase+".md")
	}

	for _, htmlListPath := range []string{listBase, legacyListBase} {
		resp := get(htmlListPath)
		body := resp.Body.String()
		if resp.Code != http.StatusOK ||
			!strings.Contains(body, `<link rel="alternate" type="application/json" href="`+htmlListPath+`.json">`) ||
			!strings.Contains(body, `href="`+htmlListPath+`.json" style="color:var(--muted)">JSON</a>`) ||
			!strings.Contains(body, `<link rel="alternate" type="text/markdown" href="`+htmlListPath+`.md">`) ||
			!strings.Contains(body, `<button type="button" class="copy-md-btn" data-markdown-url="`+htmlListPath+`.md" aria-live="polite">Copy Markdown</button>`) ||
			!strings.Contains(body, `href="`+htmlListPath+`.md" style="color:var(--muted)">Markdown</a>`) ||
			!strings.Contains(body, `document.querySelectorAll(".copy-md-btn[data-markdown-url]")`) {
			t.Errorf("GET %s missing alternate/header JSON or Markdown links (code=%d)", htmlListPath, resp.Code)
		}
	}

	for _, check := range []struct {
		path string
		want int
	}{
		{"/github.com/gke-labs/eval-runner/runs/missing/evals/harbor%2Ffix_auth/samples/case.1.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/missing/samples/case.1.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples/missing.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples/.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/bench%2Fcorrupt/samples/s1.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/missing/evals/harbor%2Ffix_auth/samples.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/missing/samples.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples.json/", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/bench%2Fcorrupt/samples.json", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/missing/evals/harbor%2Ffix_auth/samples/case.1.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples/missing.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples/.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples/case.1.md/", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/bench%2Fcorrupt/samples/s1.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/missing/evals/harbor%2Ffix_auth/samples.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/missing/samples.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/samples.md", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/harbor%2Ffix_auth/samples.md/", http.StatusNotFound},
		{"/github.com/gke-labs/eval-runner/runs/sample-run/evals/bench%2Fcorrupt/samples.md", http.StatusNotFound},
		{"/runs/BAD_NS/legacy-run/evals/legacy%2Fcheck/samples/s1.json", http.StatusBadRequest},
		{"/runs/eval-runner/bad..run/evals/legacy%2Fcheck/samples/s1.json", http.StatusBadRequest},
		{"/runs/BAD_NS/legacy-run/evals/legacy%2Fcheck/samples.json", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/bad..run/evals/harbor%2Ffix_auth/samples.json", http.StatusBadRequest},
		{listBase + ".json?namespace=BAD_NS", http.StatusBadRequest},
		{"/runs/BAD_NS/legacy-run/evals/legacy%2Fcheck/samples.md", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/bad..run/evals/harbor%2Ffix_auth/samples.md", http.StatusBadRequest},
		{listBase + ".md?namespace=BAD_NS", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/bad..run/evals/harbor%2Ffix_auth/samples/case.1.json", http.StatusBadRequest},
		{basePath + ".json?namespace=BAD_NS", http.StatusBadRequest},
		{"/github.com/gke-labs/eval-runner/runs/bad..run/evals/harbor%2Ffix_auth/samples/case.1.md", http.StatusBadRequest},
		{basePath + ".md?namespace=BAD_NS", http.StatusBadRequest},
	} {
		if resp := get(check.path); resp.Code != check.want {
			t.Errorf("GET %s = %d, want %d", check.path, resp.Code, check.want)
		}
	}

	noStorageServer := NewServer(Config{Client: fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(repoRun).Build(), DefaultNamespace: "eval-runner"})
	for _, target := range []string{basePath + ".json", basePath + ".md", listBase + ".json", listBase + ".md"} {
		noStorageRecorder := httptest.NewRecorder()
		noStorageServer.ServeHTTP(noStorageRecorder, httptest.NewRequest(http.MethodGet, target, nil))
		if noStorageRecorder.Code != http.StatusServiceUnavailable {
			t.Errorf("no-storage GET %s = %d, want 503", target, noStorageRecorder.Code)
		}
	}
}
