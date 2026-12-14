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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type runManifestTestFixture struct {
	baseDirectory     string
	commit            string
	otherCommit       string
	sink              *artifacts.LocalDirSink
	compactManifest   []byte
	manifestPath      string
	otherManifestPath string
	repoRun           *v1alpha1.Run
}

func newRunManifestTestFixture(t *testing.T) runManifestTestFixture {
	t.Helper()

	baseDirectory := t.TempDir()
	sink := &artifacts.LocalDirSink{BaseDir: baseDirectory}
	commit := "0123456789abcdef"
	otherCommit := "fedcba9876543210"

	var manifestBuffer bytes.Buffer
	encoder := json.NewEncoder(&manifestBuffer)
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
	compactManifest := bytes.TrimSpace(manifestBuffer.Bytes())

	manifestPath, err := sink.StoreManifest(t.Context(), artifacts.RunMetadata{
		RunName:      "manifest-run",
		RunNamespace: "eval-runner",
		Commit:       commit,
		EvalCount:    1,
	}, compactManifest)
	if err != nil {
		t.Fatalf("StoreManifest failed: %v", err)
	}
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

	return runManifestTestFixture{
		baseDirectory:     baseDirectory,
		commit:            commit,
		otherCommit:       otherCommit,
		sink:              sink,
		compactManifest:   compactManifest,
		manifestPath:      manifestPath,
		otherManifestPath: otherManifestPath,
		repoRun:           repoRun,
	}
}

func newRunManifestTestServer(t *testing.T, sink artifacts.ArtifactSink, objects ...client.Object) *Server {
	t.Helper()
	fakeClient := fake.NewClientBuilder().
		WithScheme(newTestScheme(t)).
		WithObjects(objects...).
		Build()
	return NewServer(Config{
		Client:           fakeClient,
		DefaultNamespace: "eval-runner",
		ArtifactSink:     sink,
	})
}

func performGetRequest(server *Server, path string) *httptest.ResponseRecorder {
	request := httptest.NewRequest(http.MethodGet, path, nil)
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, request)
	return recorder
}

func TestRunDetailManifestLinks(t *testing.T) {
	fixture := newRunManifestTestFixture(t)

	otherNamespaceRun := fixture.repoRun.DeepCopy()
	otherNamespaceRun.Name = "alt-ns-run"
	otherNamespaceRun.Namespace = "other-ns"

	noManifestRun := fixture.repoRun.DeepCopy()
	noManifestRun.Name = "no-manifest-run"
	noManifestRun.Status.Discovery = nil

	server := newRunManifestTestServer(t, fixture.sink, fixture.repoRun, otherNamespaceRun, noManifestRun)

	response := performGetRequest(server, "/github.com/gke-labs/eval-runner/runs/manifest-run")
	if response.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", response.Code, response.Body.String())
	}
	if !strings.Contains(response.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest"`) {
		t.Errorf("expected repo-scoped manifest link in Run detail page")
	}
	if !strings.Contains(response.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"`) {
		t.Errorf("expected repo-scoped raw manifest link in Run detail page")
	}

	namespaceResponse := performGetRequest(server, "/github.com/gke-labs/eval-runner/runs/alt-ns-run?namespace=other-ns")
	if namespaceResponse.Code != http.StatusOK ||
		!strings.Contains(namespaceResponse.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/alt-ns-run/manifest?namespace=other-ns"`) {
		t.Errorf("expected namespace-scoped manifest link in Run detail page")
	}

	noManifestResponse := performGetRequest(server, "/github.com/gke-labs/eval-runner/runs/no-manifest-run")
	if noManifestResponse.Code != http.StatusOK || strings.Contains(noManifestResponse.Body.String(), "/manifest") {
		t.Errorf("expected no manifest link when discovery.manifestPath is empty")
	}

	for _, unavailableCase := range []struct {
		name string
		sink artifacts.ArtifactSink
	}{
		{name: "nil sink", sink: nil},
		{name: "unavailable sink", sink: artifacts.NewUnavailableSink("eval-bucket", errors.New("credentials expired"))},
	} {
		t.Run(unavailableCase.name, func(t *testing.T) {
			unavailableServer := newRunManifestTestServer(t, unavailableCase.sink, fixture.repoRun)
			unavailableResponse := performGetRequest(unavailableServer, "/github.com/gke-labs/eval-runner/runs/manifest-run")
			if unavailableResponse.Code != http.StatusOK {
				t.Fatalf("expected 200 OK, got %d", unavailableResponse.Code)
			}
			body := unavailableResponse.Body.String()
			if strings.Contains(body, `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest"`) {
				t.Errorf("expected no clickable manifest link when artifact storage is unavailable")
			}
			if !strings.Contains(body, "artifact storage unavailable") {
				t.Errorf("expected artifact storage unavailable indicator on Run detail page")
			}
		})
	}
}

func TestRunManifestViewAndRaw(t *testing.T) {
	fixture := newRunManifestTestFixture(t)

	legacyRun := fixture.repoRun.DeepCopy()
	legacyRun.Name = "legacy-manifest-run"
	legacyRun.Spec.Repo.URL = ""

	server := newRunManifestTestServer(t, fixture.sink, fixture.repoRun, legacyRun)

	htmlResponse := performGetRequest(server, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest")
	if htmlResponse.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", htmlResponse.Code, htmlResponse.Body.String())
	}
	htmlBody := htmlResponse.Body.String()
	expectedPretty := "  &#34;images&#34;: [\n    {\n      &#34;name&#34;: &#34;runner-env:v1&#34;"
	if !strings.Contains(htmlBody, expectedPretty) {
		t.Errorf("expected pretty-printed 2-space indented JSON in HTML body")
	}
	if strings.Contains(htmlBody, "<script>alert(1)</script>") || !strings.Contains(htmlBody, "&lt;script&gt;alert(1)&lt;/script&gt;") {
		t.Errorf("expected script tag inside manifest JSON to be HTML-escaped")
	}
	if !strings.Contains(htmlBody, `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"`) ||
		!strings.Contains(htmlBody, `download="manifest.json"`) {
		t.Errorf("expected raw JSON and download links on manifest page")
	}

	rawResponse := performGetRequest(server, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json")
	if rawResponse.Code != http.StatusOK {
		t.Fatalf("expected 200 OK, got %d: %s", rawResponse.Code, rawResponse.Body.String())
	}
	if contentType := rawResponse.Header().Get("Content-Type"); contentType != "application/json; charset=utf-8" {
		t.Errorf("Content-Type = %q, want %q", contentType, "application/json; charset=utf-8")
	}
	if nosniff := rawResponse.Header().Get("X-Content-Type-Options"); nosniff != "nosniff" {
		t.Errorf("X-Content-Type-Options = %q, want %q", nosniff, "nosniff")
	}
	var parsed v1alpha1.Manifest
	if err := json.Unmarshal(rawResponse.Body.Bytes(), &parsed); err != nil {
		t.Fatalf("failed to unmarshal raw manifest JSON: %v", err)
	}
	if len(parsed.Evals) != 1 || parsed.Evals[0].ID != "docs/readme" || len(parsed.Images) != 1 || parsed.Images[0].Name != "runner-env:v1" {
		t.Errorf("unexpected parsed manifest: %+v", parsed)
	}

	for _, suffix := range []string{"/manifest", "/manifest.json"} {
		redirectResponse := performGetRequest(server, "/runs/eval-runner/manifest-run"+suffix)
		wantLocation := "/github.com/gke-labs/eval-runner/runs/manifest-run" + suffix
		if redirectResponse.Code != http.StatusPermanentRedirect || redirectResponse.Header().Get("Location") != wantLocation {
			t.Errorf("legacy %s: got %d (%q), want 308 (%q)", suffix, redirectResponse.Code, redirectResponse.Header().Get("Location"), wantLocation)
		}
	}

	legacyHTMLResponse := performGetRequest(server, "/runs/eval-runner/legacy-manifest-run/manifest")
	if legacyHTMLResponse.Code != http.StatusOK || !strings.Contains(legacyHTMLResponse.Body.String(), "docs/readme") {
		t.Errorf("expected 200 OK with manifest for legacy run without repo, got %d", legacyHTMLResponse.Code)
	}
	legacyRawResponse := performGetRequest(server, "/runs/eval-runner/legacy-manifest-run/manifest.json")
	if legacyRawResponse.Code != http.StatusOK || legacyRawResponse.Body.String() != string(fixture.compactManifest) {
		t.Errorf("expected 200 OK with raw manifest for legacy run without repo, got %d", legacyRawResponse.Code)
	}
}

func TestRunManifestErrorsAndUnavailableStorage(t *testing.T) {
	fixture := newRunManifestTestFixture(t)

	noManifestRun := fixture.repoRun.DeepCopy()
	noManifestRun.Name = "no-manifest-run"
	noManifestRun.Status.Discovery = nil

	badPrefixRun := fixture.repoRun.DeepCopy()
	badPrefixRun.Name = "bad-prefix-run"
	badPrefixRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: fixture.otherManifestPath}

	traversalRun := fixture.repoRun.DeepCopy()
	traversalRun.Name = "traversal-run"
	traversalRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: filepath.Join(fixture.baseDirectory, "runs", fixture.commit) + "/../" + fixture.otherCommit + "/manifest.json",
	}

	elsewhereRun := fixture.repoRun.DeepCopy()
	elsewhereRun.Name = "elsewhere-run"
	elsewhereRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: "gs://other-bucket/runs/" + fixture.commit + "/manifest.json",
	}

	missingFileRun := fixture.repoRun.DeepCopy()
	missingFileRun.Name = "missing-file-run"
	missingFileRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{
		ManifestPath: filepath.Join(fixture.baseDirectory, "runs", fixture.commit, "missing-manifest.json"),
	}

	server := newRunManifestTestServer(t, fixture.sink,
		fixture.repoRun, noManifestRun, badPrefixRun, traversalRun, elsewhereRun, missingFileRun)

	for _, testCase := range []struct {
		name       string
		path       string
		wantStatus int
	}{
		{name: "missing discovery manifest path", path: "/github.com/gke-labs/eval-runner/runs/no-manifest-run/manifest", wantStatus: http.StatusNotFound},
		{name: "wrong repo", path: "/github.com/other-org/other-repo/runs/manifest-run/manifest", wantStatus: http.StatusNotFound},
		{name: "commit prefix mismatch", path: "/github.com/gke-labs/eval-runner/runs/bad-prefix-run/manifest", wantStatus: http.StatusForbidden},
		{name: "path traversal", path: "/github.com/gke-labs/eval-runner/runs/traversal-run/manifest.json", wantStatus: http.StatusForbidden},
		{name: "stored in another bucket", path: "/github.com/gke-labs/eval-runner/runs/elsewhere-run/manifest.json", wantStatus: http.StatusNotFound},
		{name: "missing file on raw endpoint", path: "/github.com/gke-labs/eval-runner/runs/missing-file-run/manifest.json", wantStatus: http.StatusNotFound},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			response := performGetRequest(server, testCase.path)
			if response.Code != testCase.wantStatus {
				t.Errorf("GET %s: got status %d, want %d (body: %s)", testCase.path, response.Code, testCase.wantStatus, response.Body.String())
			}
		})
	}

	missingHTMLResponse := performGetRequest(server, "/github.com/gke-labs/eval-runner/runs/missing-file-run/manifest")
	if missingHTMLResponse.Code != http.StatusOK || !strings.Contains(missingHTMLResponse.Body.String(), "not found in artifact storage") {
		t.Errorf("expected graceful missing-manifest alert in HTML view, got %d", missingHTMLResponse.Code)
	}

	storageCases := []struct {
		name          string
		sink          artifacts.ArtifactSink
		wantHTMLAlert string
		wantRawStatus int
	}{
		{
			name:          "nil sink",
			sink:          nil,
			wantHTMLAlert: "artifact storage is not configured",
			wantRawStatus: http.StatusServiceUnavailable,
		},
		{
			name:          "unavailable sink",
			sink:          artifacts.NewUnavailableSink("eval-bucket", errors.New("credentials expired")),
			wantHTMLAlert: "artifact storage is currently unavailable",
			wantRawStatus: http.StatusServiceUnavailable,
		},
		{
			name:          "backend load error",
			sink:          &oversizedArtifactSink{ArtifactSink: fixture.sink, err: errors.New("gcs transport timeout")},
			wantHTMLAlert: "Artifact storage is currently unavailable",
			wantRawStatus: http.StatusBadGateway,
		},
		{
			name: "oversized manifest",
			sink: &oversizedArtifactSink{
				ArtifactSink: fixture.sink,
				err: &artifacts.ArtifactTooLargeError{
					File:  "manifest.json",
					Size:  artifacts.DefaultMaxLoadBytes + 1,
					Limit: artifacts.DefaultMaxLoadBytes,
				},
			},
			wantHTMLAlert: "exceeds the maximum display size limit",
			wantRawStatus: http.StatusRequestEntityTooLarge,
		},
	}

	for _, storageCase := range storageCases {
		t.Run(storageCase.name, func(t *testing.T) {
			caseServer := newRunManifestTestServer(t, storageCase.sink, fixture.repoRun)

			htmlResponse := performGetRequest(caseServer, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest")
			if htmlResponse.Code != http.StatusOK || !strings.Contains(htmlResponse.Body.String(), storageCase.wantHTMLAlert) {
				t.Errorf("expected 200 OK containing %q, got %d: %s", storageCase.wantHTMLAlert, htmlResponse.Code, htmlResponse.Body.String())
			}
			if strings.Contains(htmlResponse.Body.String(), "Raw JSON") {
				t.Errorf("expected Raw JSON button to be omitted on manifest load failure")
			}

			rawResponse := performGetRequest(caseServer, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json")
			if rawResponse.Code != storageCase.wantRawStatus {
				t.Errorf("expected raw status %d, got %d", storageCase.wantRawStatus, rawResponse.Code)
			}
		})
	}
}
