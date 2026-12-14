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
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRunManifestUIAndRawEndpoint(t *testing.T) {
	baseDir := t.TempDir()
	sink := &artifacts.LocalDirSink{BaseDir: baseDir}

	commit := "0123456789abcdef"
	var manifestBuf bytes.Buffer
	encoder := json.NewEncoder(&manifestBuf)
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{
			{
				Name: "runner-env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{
					Context:    ".",
					Dockerfile: "Dockerfile",
				},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:      "docs/readme",
				Image:   "runner-env:v1",
				Command: []string{"sh", "-c", "echo '<script>alert(1)</script>' && pytest"},
			},
		},
	}); err != nil {
		t.Fatalf("encode manifest failed: %v", err)
	}
	compactManifest := bytes.TrimSpace(manifestBuf.Bytes())
	manifestPath, err := sink.StoreManifest(t.Context(), artifacts.RunMetadata{
		RunName:      "manifest-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalCount:    1,
	}, compactManifest)
	if err != nil {
		t.Fatalf("StoreManifest failed: %v", err)
	}

	otherCommit := "fedcba9876543210"
	otherManifestPath, err := sink.StoreManifest(t.Context(), artifacts.RunMetadata{
		RunName:      "other-run",
		RunNamespace: "eval-runner",
		Commit:       otherCommit,
		EvalCount:    1,
	}, []byte(`{"evals":[{"id":"other/secret"}]}`))
	if err != nil {
		t.Fatalf("StoreManifest for other commit failed: %v", err)
	}

	repoRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "manifest-run",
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
			Discovery: &v1alpha1.RunDiscoveryStatus{
				ManifestPath: manifestPath,
				EvalCount:    1,
				EvalIDs:      []string{"docs/readme"},
			},
		},
	}

	otherNamespaceRun := repoRun.DeepCopy()
	otherNamespaceRun.Name = "alt-ns-run"
	otherNamespaceRun.Namespace = "other-ns"

	legacyRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "legacy-manifest-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				Commit: commit,
			},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseDiscovered,
			Discovery: &v1alpha1.RunDiscoveryStatus{
				ManifestPath: manifestPath,
				EvalCount:    1,
			},
		},
	}

	noManifestRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "no-manifest-run",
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
			Phase: v1alpha1.RunPhasePending,
		},
	}

	badPrefixRun := repoRun.DeepCopy()
	badPrefixRun.Name = "bad-prefix-run"
	badPrefixRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: otherManifestPath,
	}

	traversalRun := repoRun.DeepCopy()
	traversalRun.Name = "traversal-run"
	traversalRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: filepath.Join(baseDir, "runs", commit) + "/../" + otherCommit + "/manifest.json",
	}

	elsewhereRun := repoRun.DeepCopy()
	elsewhereRun.Name = "elsewhere-run"
	elsewhereRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: "gs://other-bucket/runs/" + commit + "/manifest.json",
	}

	missingFileRun := repoRun.DeepCopy()
	missingFileRun.Name = "missing-file-run"
	missingFileRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: filepath.Join(baseDir, "runs", commit, "missing-manifest.json"),
	}

	scheme := newTestScheme(t)
	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(
			repoRun,
			otherNamespaceRun,
			legacyRun,
			noManifestRun,
			badPrefixRun,
			traversalRun,
			elsewhereRun,
			missingFileRun,
		).
		Build()

	server := NewServer(Config{
		Client:           fakeClient,
		DefaultNamespace: "eval-runner",
		ArtifactSink:     sink,
	})

	t.Run("RunDetailShowsManifestLinksWhenStorageAvailable", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if !strings.Contains(body, `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest"`) {
			t.Errorf("expected repo-scoped manifest link in Run detail page")
		}
		if !strings.Contains(body, `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"`) {
			t.Errorf("expected repo-scoped raw manifest link in Run detail page")
		}
	})

	t.Run("RunDetailPreservesNonDefaultNamespaceInManifestLinks", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/alt-ns-run?namespace=other-ns", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		if !strings.Contains(body, `href="/github.com/gke-labs/eval-runner/runs/alt-ns-run/manifest?namespace=other-ns"`) {
			t.Errorf("expected namespace-scoped manifest link in Run detail page")
		}
	})

	t.Run("RunDetailOmitsManifestTileWhenDiscoveryMissing", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/no-manifest-run", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		if strings.Contains(recorder.Body.String(), "/manifest") {
			t.Errorf("expected no manifest link when discovery.manifestPath is empty")
		}
	})

	t.Run("ManifestHTMLPrettyPrintsAndEscapesScript", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		body := recorder.Body.String()
		expectedPretty := "  &#34;images&#34;: [\n    {\n      &#34;name&#34;: &#34;runner-env:v1&#34;"
		if !strings.Contains(body, expectedPretty) {
			t.Errorf("expected pretty-printed 2-space indented JSON in HTML body, got:\n%s", body)
		}
		if strings.Contains(body, "<script>alert(1)</script>") {
			t.Errorf("expected script tag inside manifest JSON to be HTML-escaped")
		}
		if !strings.Contains(body, "&lt;script&gt;alert(1)&lt;/script&gt;") {
			t.Errorf("expected escaped script text in rendered manifest")
		}
		if !strings.Contains(body, `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"`) {
			t.Errorf("expected raw JSON link on manifest page")
		}
		if !strings.Contains(body, `download="manifest.json"`) {
			t.Errorf("expected download link on manifest page")
		}
	})

	t.Run("ManifestRawServesApplicationJSON", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)

		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d: %s", recorder.Code, recorder.Body.String())
		}
		if contentType := recorder.Header().Get("Content-Type"); contentType != "application/json; charset=utf-8" {
			t.Errorf("Content-Type = %q, want %q", contentType, "application/json; charset=utf-8")
		}
		if nosniff := recorder.Header().Get("X-Content-Type-Options"); nosniff != "nosniff" {
			t.Errorf("X-Content-Type-Options = %q, want %q", nosniff, "nosniff")
		}
		var parsed v1alpha1.Manifest
		if err := json.Unmarshal(recorder.Body.Bytes(), &parsed); err != nil {
			t.Fatalf("failed to unmarshal raw manifest JSON: %v", err)
		}
		if len(parsed.Evals) != 1 || parsed.Evals[0].ID != "docs/readme" {
			t.Errorf("unexpected parsed manifest evals: %+v", parsed.Evals)
		}
		if len(parsed.Images) != 1 || parsed.Images[0].Name != "runner-env:v1" {
			t.Errorf("unexpected parsed manifest images: %+v", parsed.Images)
		}
	})

	t.Run("LegacyRoutesRedirectForRepoRunAndServeDirectWithoutRepo", func(t *testing.T) {
		for _, suffix := range []string{"/manifest", "/manifest.json"} {
			req := httptest.NewRequest(http.MethodGet, "/runs/eval-runner/manifest-run"+suffix, nil)
			recorder := httptest.NewRecorder()
			server.ServeHTTP(recorder, req)

			if recorder.Code != http.StatusPermanentRedirect {
				t.Fatalf("legacy %s: expected 308 Permanent Redirect, got %d", suffix, recorder.Code)
			}
			wantLocation := "/github.com/gke-labs/eval-runner/runs/manifest-run" + suffix
			if got := recorder.Header().Get("Location"); got != wantLocation {
				t.Errorf("legacy %s: Location = %q, want %q", suffix, got, wantLocation)
			}
		}

		reqHTML := httptest.NewRequest(http.MethodGet, "/runs/eval-runner/legacy-manifest-run/manifest", nil)
		recHTML := httptest.NewRecorder()
		server.ServeHTTP(recHTML, reqHTML)
		if recHTML.Code != http.StatusOK || !strings.Contains(recHTML.Body.String(), "docs/readme") {
			t.Errorf("expected 200 OK with manifest for legacy run without repo, got %d", recHTML.Code)
		}

		reqRaw := httptest.NewRequest(http.MethodGet, "/runs/eval-runner/legacy-manifest-run/manifest.json", nil)
		recRaw := httptest.NewRecorder()
		server.ServeHTTP(recRaw, reqRaw)
		if recRaw.Code != http.StatusOK || recRaw.Body.String() != string(compactManifest) {
			t.Errorf("expected 200 OK with raw manifest for legacy run without repo, got %d", recRaw.Code)
		}
	})

	t.Run("PathValidationAndMissingManifestErrors", func(t *testing.T) {
		testCases := []struct {
			name       string
			path       string
			wantStatus int
		}{
			{
				name:       "missing discovery manifest path",
				path:       "/github.com/gke-labs/eval-runner/runs/no-manifest-run/manifest",
				wantStatus: http.StatusNotFound,
			},
			{
				name:       "wrong repo returns 404",
				path:       "/github.com/other-org/other-repo/runs/manifest-run/manifest",
				wantStatus: http.StatusNotFound,
			},
			{
				name:       "commit prefix mismatch returns 403",
				path:       "/github.com/gke-labs/eval-runner/runs/bad-prefix-run/manifest",
				wantStatus: http.StatusForbidden,
			},
			{
				name:       "path traversal returns 403",
				path:       "/github.com/gke-labs/eval-runner/runs/traversal-run/manifest.json",
				wantStatus: http.StatusForbidden,
			},
			{
				name:       "stored in another bucket returns 404",
				path:       "/github.com/gke-labs/eval-runner/runs/elsewhere-run/manifest.json",
				wantStatus: http.StatusNotFound,
			},
			{
				name:       "missing file on raw endpoint returns 404",
				path:       "/github.com/gke-labs/eval-runner/runs/missing-file-run/manifest.json",
				wantStatus: http.StatusNotFound,
			},
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				req := httptest.NewRequest(http.MethodGet, testCase.path, nil)
				recorder := httptest.NewRecorder()
				server.ServeHTTP(recorder, req)
				if recorder.Code != testCase.wantStatus {
					t.Errorf("GET %s: got status %d, want %d (body: %s)", testCase.path, recorder.Code, testCase.wantStatus, recorder.Body.String())
				}
			})
		}

		// Missing file on HTML view renders a clear alert rather than an unhandled error.
		req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/missing-file-run/manifest", nil)
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, req)
		if recorder.Code != http.StatusOK {
			t.Fatalf("expected 200 OK with error alert for missing file HTML view, got %d", recorder.Code)
		}
		if !strings.Contains(recorder.Body.String(), "not found in artifact storage") {
			t.Errorf("expected clear missing-manifest message in HTML body, got:\n%s", recorder.Body.String())
		}
	})

	t.Run("MissingAndUnavailableArtifactStorageHandledGracefully", func(t *testing.T) {
		nilSinkServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink:     nil,
		})

		// Run detail hides link and indicates storage is unavailable.
		detailReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run", nil)
		detailRec := httptest.NewRecorder()
		nilSinkServer.ServeHTTP(detailRec, detailReq)
		if detailRec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK, got %d", detailRec.Code)
		}
		if strings.Contains(detailRec.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest"`) {
			t.Errorf("expected no clickable manifest link when artifact storage is not configured")
		}
		if !strings.Contains(detailRec.Body.String(), "artifact storage unavailable") {
			t.Errorf("expected artifact storage unavailable indicator on Run detail page")
		}

		// HTML manifest view renders a clear guidance alert.
		htmlReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest", nil)
		htmlRec := httptest.NewRecorder()
		nilSinkServer.ServeHTTP(htmlRec, htmlReq)
		if htmlRec.Code != http.StatusOK {
			t.Fatalf("expected 200 OK for nil sink HTML view, got %d", htmlRec.Code)
		}
		if !strings.Contains(htmlRec.Body.String(), "artifact storage is not configured") {
			t.Errorf("expected storage-not-configured guidance in HTML view, got:\n%s", htmlRec.Body.String())
		}
		if strings.Contains(htmlRec.Body.String(), "Raw JSON") {
			t.Errorf("expected Raw JSON button to be omitted when storage is not configured")
		}

		// Raw endpoint returns 503 Service Unavailable.
		rawReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json", nil)
		rawRec := httptest.NewRecorder()
		nilSinkServer.ServeHTTP(rawRec, rawReq)
		if rawRec.Code != http.StatusServiceUnavailable {
			t.Errorf("expected 503 Service Unavailable for nil sink raw manifest, got %d", rawRec.Code)
		}

		// UnavailableSink (configured bucket with failed credentials probe).
		unavailableServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink:     artifacts.NewUnavailableSink("eval-bucket", errors.New("credentials expired")),
		})

		unavailHTMLReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest", nil)
		unavailHTMLRec := httptest.NewRecorder()
		unavailableServer.ServeHTTP(unavailHTMLRec, unavailHTMLReq)
		if unavailHTMLRec.Code != http.StatusOK || !strings.Contains(unavailHTMLRec.Body.String(), "artifact storage is currently unavailable") {
			t.Errorf("expected 200 OK with unavailable message for UnavailableSink HTML view, got %d: %s", unavailHTMLRec.Code, unavailHTMLRec.Body.String())
		}

		unavailRawReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json", nil)
		unavailRawRec := httptest.NewRecorder()
		unavailableServer.ServeHTTP(unavailRawRec, unavailRawReq)
		if unavailRawRec.Code != http.StatusServiceUnavailable {
			t.Errorf("expected 503 Service Unavailable for UnavailableSink raw manifest, got %d", unavailRawRec.Code)
		}
	})

	t.Run("StorageBackendFailureAndOversizedManifest", func(t *testing.T) {
		errorServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink: &oversizedArtifactSink{
				ArtifactSink: sink,
				err:          errors.New("gcs transport timeout"),
			},
		})

		htmlReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest", nil)
		htmlRec := httptest.NewRecorder()
		errorServer.ServeHTTP(htmlRec, htmlReq)
		if htmlRec.Code != http.StatusOK || !strings.Contains(htmlRec.Body.String(), "Artifact storage is currently unavailable") {
			t.Errorf("expected graceful unavailable alert on storage error, got %d: %s", htmlRec.Code, htmlRec.Body.String())
		}

		rawReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json", nil)
		rawRec := httptest.NewRecorder()
		errorServer.ServeHTTP(rawRec, rawReq)
		if rawRec.Code != http.StatusBadGateway {
			t.Errorf("expected 502 Bad Gateway for raw manifest storage error, got %d", rawRec.Code)
		}

		tooLargeServer := NewServer(Config{
			Client:           fakeClient,
			DefaultNamespace: "eval-runner",
			ArtifactSink: &oversizedArtifactSink{
				ArtifactSink: sink,
				err: &artifacts.ArtifactTooLargeError{
					File:  "manifest.json",
					Size:  artifacts.DefaultMaxLoadBytes + 1,
					Limit: artifacts.DefaultMaxLoadBytes,
				},
			},
		})

		tooLargeRawReq := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json", nil)
		tooLargeRawRec := httptest.NewRecorder()
		tooLargeServer.ServeHTTP(tooLargeRawRec, tooLargeRawReq)
		if tooLargeRawRec.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("expected 413 Request Entity Too Large for oversized manifest, got %d", tooLargeRawRec.Code)
		}
	})
}
