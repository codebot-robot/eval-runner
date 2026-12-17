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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRunManifestEndpoints(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	commit := "0123456789abcdef"
	manifestBytes := []byte(`{"images":[{"name":"runner:v1"}],"evals":[{"id":"docs/readme","command":["sh","-c","echo <script>alert(1)</script>"]}]}`)
	manifestPath, err := artifacts.StoreManifest(t.Context(), sink, artifacts.RunMetadata{
		RunName: "manifest-run", RunNamespace: "eval-runner", Commit: commit, EvalCount: 1,
	}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest failed: %v", err)
	}
	otherPath, err := artifacts.StoreManifest(t.Context(), sink, artifacts.RunMetadata{
		RunName: "other-run", RunNamespace: "eval-runner", Commit: "fedcba9876543210", EvalCount: 1,
	}, []byte(`{"evals":[{"id":"other"}]}`))
	if err != nil {
		t.Fatalf("StoreManifest for other commit failed: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "manifest-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: commit},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: manifestPath, EvalCount: 1},
		},
	}
	badPrefixRun := run.DeepCopy()
	badPrefixRun.Name = "bad-prefix-run"
	badPrefixRun.Status.Discovery = &v1alpha1.RunDiscoveryStatus{ManifestPath: otherPath}

	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).WithObjects(run, badPrefixRun).Build()
	server := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: sink})
	get := func(target *Server, path string) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		target.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, path, nil))
		return recorder
	}

	// Run detail page links to the HTML and raw manifest endpoints.
	detailResponse := get(server, "/github.com/gke-labs/eval-runner/runs/manifest-run")
	if detailResponse.Code != http.StatusOK ||
		!strings.Contains(detailResponse.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest"`) ||
		!strings.Contains(detailResponse.Body.String(), `href="/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"`) {
		t.Fatalf("expected manifest links on Run detail page, got %d", detailResponse.Code)
	}

	// HTML manifest view pretty-prints JSON, escapes HTML, and offers raw/download links.
	htmlResponse := get(server, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest")
	htmlBody := htmlResponse.Body.String()
	if htmlResponse.Code != http.StatusOK ||
		!strings.Contains(htmlBody, "  &#34;images&#34;: [\n    {\n      &#34;name&#34;: &#34;runner:v1&#34;") ||
		strings.Contains(htmlBody, "<script>alert(1)</script>") ||
		!strings.Contains(htmlBody, "&lt;script&gt;alert(1)&lt;/script&gt;") ||
		!strings.Contains(htmlBody, `download="manifest.json"`) {
		t.Fatalf("unexpected HTML manifest response (%d): %s", htmlResponse.Code, htmlBody)
	}

	// Raw JSON endpoint returns application/json with valid manifest payload.
	rawResponse := get(server, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json")
	if rawResponse.Code != http.StatusOK ||
		rawResponse.Header().Get("Content-Type") != "application/json; charset=utf-8" ||
		rawResponse.Header().Get("X-Content-Type-Options") != "nosniff" {
		t.Fatalf("unexpected raw response: status=%d content-type=%q", rawResponse.Code, rawResponse.Header().Get("Content-Type"))
	}
	var parsed v1alpha1.Manifest
	if err := json.Unmarshal(rawResponse.Body.Bytes(), &parsed); err != nil || len(parsed.Evals) != 1 || parsed.Evals[0].ID != "docs/readme" {
		t.Fatalf("unexpected raw manifest JSON: err=%v manifest=%+v", err, parsed)
	}

	// Path pointing outside the Run's commit prefix is rejected with 403 Forbidden.
	if forbidden := get(server, "/github.com/gke-labs/eval-runner/runs/bad-prefix-run/manifest"); forbidden.Code != http.StatusForbidden {
		t.Errorf("expected 403 Forbidden for commit prefix mismatch, got %d", forbidden.Code)
	}

	// Missing artifact storage degrades gracefully on detail, HTML, and raw routes.
	noStorageServer := NewServer(Config{Client: fakeClient, DefaultNamespace: "eval-runner", ArtifactSink: nil})
	noStorageDetail := get(noStorageServer, "/github.com/gke-labs/eval-runner/runs/manifest-run")
	if noStorageDetail.Code != http.StatusOK || !strings.Contains(noStorageDetail.Body.String(), "artifact storage unavailable") {
		t.Errorf("expected unavailable indicator on Run detail page, got %d", noStorageDetail.Code)
	}
	noStorageHTML := get(noStorageServer, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest")
	if noStorageHTML.Code != http.StatusOK || !strings.Contains(noStorageHTML.Body.String(), "artifact storage is not configured") {
		t.Errorf("expected storage-not-configured message on HTML view, got %d", noStorageHTML.Code)
	}
	if noStorageRaw := get(noStorageServer, "/github.com/gke-labs/eval-runner/runs/manifest-run/manifest.json"); noStorageRaw.Code != http.StatusServiceUnavailable {
		t.Errorf("expected 503 Service Unavailable on raw endpoint without storage, got %d", noStorageRaw.Code)
	}
}
