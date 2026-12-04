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

package registryportal

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"testing"
)

type fakeOCIRegistry struct {
	mu          sync.Mutex
	manifests   map[string][]byte
	uploads     map[string][]byte
	requests    []string
	failHeadErr bool
}

func newFakeOCIRegistry() *fakeOCIRegistry {
	return &fakeOCIRegistry{
		manifests: map[string][]byte{
			"my-app:baseline-sha":                         []byte(`{"schemaVersion":2,"tag":"baseline"}`),
			"buildkit-cache/gke-labs_app/prebuild:worker": []byte(`{"schemaVersion":2,"cache":"baseline"}`),
		},
		uploads: map[string][]byte{},
	}
}

func (reg *fakeOCIRegistry) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reg.mu.Lock()
	defer reg.mu.Unlock()
	reg.requests = append(reg.requests, r.Method+" "+r.URL.Path)

	if r.URL.Path == "/v2/" {
		w.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
		w.WriteHeader(http.StatusOK)
		return
	}

	remainder := strings.TrimPrefix(r.URL.Path, "/v2/")
	if idx := strings.LastIndex(remainder, "/manifests/"); idx > 0 {
		repo := remainder[:idx]
		ref := remainder[idx+len("/manifests/"):]
		key := repo + ":" + ref
		switch r.Method {
		case http.MethodHead:
			if reg.failHeadErr {
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			if _, ok := reg.manifests[key]; ok {
				w.WriteHeader(http.StatusOK)
				return
			}
			w.WriteHeader(http.StatusNotFound)
			return
		case http.MethodGet:
			body, ok := reg.manifests[key]
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(body)
			return
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			reg.manifests[key] = body
			w.WriteHeader(http.StatusCreated)
			return
		case http.MethodDelete:
			delete(reg.manifests, key)
			w.WriteHeader(http.StatusAccepted)
			return
		}
	}

	if strings.Contains(remainder, "/blobs/uploads") {
		switch r.Method {
		case http.MethodPost:
			w.Header().Set("Location", "/v2/"+strings.Split(remainder, "/blobs/uploads")[0]+"/blobs/uploads/upload-1")
			w.WriteHeader(http.StatusAccepted)
			return
		case http.MethodPatch:
			body, _ := io.ReadAll(r.Body)
			reg.uploads[remainder] = append(reg.uploads[remainder], body...)
			w.WriteHeader(http.StatusAccepted)
			return
		case http.MethodPut:
			body, _ := io.ReadAll(r.Body)
			reg.uploads[remainder] = append(reg.uploads[remainder], body...)
			w.WriteHeader(http.StatusCreated)
			return
		case http.MethodDelete:
			delete(reg.uploads, remainder)
			w.WriteHeader(http.StatusNoContent)
			return
		}
	}

	w.WriteHeader(http.StatusOK)
}

func assertOCIDenied(t *testing.T, resp *http.Response, expectedMessageSubstr string) {
	t.Helper()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		body, _ := io.ReadAll(resp.Body)
		t.Fatalf("status = %d, want 403 Forbidden (body: %s)", resp.StatusCode, string(body))
	}
	var errPayload ociErrorResponse
	if err := json.NewDecoder(resp.Body).Decode(&errPayload); err != nil {
		t.Fatalf("failed to decode OCI error JSON: %v", err)
	}
	if len(errPayload.Errors) != 1 || errPayload.Errors[0].Code != "DENIED" {
		t.Fatalf("unexpected OCI error payload: %+v", errPayload)
	}
	if expectedMessageSubstr != "" && !strings.Contains(errPayload.Errors[0].Message, expectedMessageSubstr) {
		t.Errorf("error message = %q, want substring %q", errPayload.Errors[0].Message, expectedMessageSubstr)
	}
}

func TestProxy_ReadOnlyMode(t *testing.T) {
	upstream := newFakeOCIRegistry()
	upstreamServer := httptest.NewServer(upstream)
	defer upstreamServer.Close()

	upstreamURL, _ := url.Parse(upstreamServer.URL)
	handler, err := NewHandler(upstreamURL, AccessModeReadOnly)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	proxyServer := httptest.NewServer(handler)
	defer proxyServer.Close()

	// GET and HEAD succeed.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		req, _ := http.NewRequest(method, proxyServer.URL+"/v2/my-app/manifests/baseline-sha", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s request failed: %v", method, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Errorf("%s /v2/my-app/manifests/baseline-sha status = %d, want 200", method, resp.StatusCode)
		}
	}

	// All write methods are rejected with 403 DENIED.
	writeCases := []struct {
		method string
		path   string
	}{
		{http.MethodPost, "/v2/my-app/blobs/uploads/"},
		{http.MethodPatch, "/v2/my-app/blobs/uploads/upload-1"},
		{http.MethodPut, "/v2/my-app/manifests/pr-sha"},
		{http.MethodPut, "/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker"},
		{http.MethodDelete, "/v2/my-app/manifests/baseline-sha"},
	}
	for _, testCase := range writeCases {
		req, _ := http.NewRequest(testCase.method, proxyServer.URL+testCase.path, strings.NewReader("payload"))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s %s failed: %v", testCase.method, testCase.path, err)
		}
		assertOCIDenied(t, resp, "read-only")
	}
}

func TestProxy_ReadWriteMode(t *testing.T) {
	upstream := newFakeOCIRegistry()
	upstreamServer := httptest.NewServer(upstream)
	defer upstreamServer.Close()

	upstreamURL, _ := url.Parse(upstreamServer.URL)
	handler, err := NewHandler(upstreamURL, AccessModeReadWrite)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	proxyServer := httptest.NewServer(handler)
	defer proxyServer.Close()

	// Baseline read-write can overwrite buildkit-cache and tags and delete.
	putCacheReq, _ := http.NewRequest(http.MethodPut, proxyServer.URL+"/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker", strings.NewReader(`{"updated":true}`))
	putCacheResp, err := http.DefaultClient.Do(putCacheReq)
	if err != nil {
		t.Fatalf("PUT cache failed: %v", err)
	}
	putCacheResp.Body.Close()
	if putCacheResp.StatusCode != http.StatusCreated {
		t.Errorf("PUT cache status = %d, want 201", putCacheResp.StatusCode)
	}

	deleteReq, _ := http.NewRequest(http.MethodDelete, proxyServer.URL+"/v2/my-app/manifests/baseline-sha", nil)
	deleteResp, err := http.DefaultClient.Do(deleteReq)
	if err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}
	deleteResp.Body.Close()
	if deleteResp.StatusCode != http.StatusAccepted {
		t.Errorf("DELETE status = %d, want 202", deleteResp.StatusCode)
	}
}

func TestProxy_PullRequestPrebuildMode(t *testing.T) {
	upstream := newFakeOCIRegistry()
	upstreamServer := httptest.NewServer(upstream)
	defer upstreamServer.Close()

	upstreamURL, _ := url.Parse(upstreamServer.URL)
	handler, err := NewHandler(upstreamURL, AccessModePullRequestPrebuild)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	proxyServer := httptest.NewServer(handler)
	defer proxyServer.Close()

	t.Run("allows reading baseline images and buildkit-cache", func(t *testing.T) {
		for _, path := range []string{
			"/v2/",
			"/v2/my-app/manifests/baseline-sha",
			"/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker",
		} {
			resp, err := http.Get(proxyServer.URL + path)
			if err != nil {
				t.Fatalf("GET %s failed: %v", path, err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", path, resp.StatusCode)
			}
		}
	})

	t.Run("blocks writes to buildkit-cache including case and traversal tricks", func(t *testing.T) {
		blockedCases := []struct {
			method string
			path   string
		}{
			{http.MethodPost, "/v2/buildkit-cache/gke-labs_app/prebuild/blobs/uploads/"},
			{http.MethodPatch, "/v2/buildkit-cache/gke-labs_app/prebuild/blobs/uploads/u1"},
			{http.MethodPut, "/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker"},
			{http.MethodPut, "/v2/buildkit-cache/gke-labs_app/prebuild/manifests/new-tag"},
			{http.MethodPut, "/v2/BUILDKIT-CACHE/gke-labs_app/prebuild/manifests/new-tag"},
			{http.MethodPut, "/v2/buildkit-cache/manifests/new-tag"},
			{http.MethodPut, "/v2/my-app/../buildkit-cache/manifests/new-tag"},
			{http.MethodPut, "/v2//buildkit-cache/gke-labs_app/manifests/new-tag"},
			{http.MethodPut, "/v2/buildkit-cache%2fgke-labs_app/manifests/new-tag"},
		}
		for _, testCase := range blockedCases {
			req, _ := http.NewRequest(testCase.method, proxyServer.URL+testCase.path, strings.NewReader("poison"))
			// Preserve raw path for encoded/double-slash/traversal attack tests.
			req.URL.Opaque = testCase.path
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("%s %s failed: %v", testCase.method, testCase.path, err)
			}
			assertOCIDenied(t, resp, "")
		}
	})

	t.Run("blocks all DELETE operations", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodDelete, proxyServer.URL+"/v2/my-app/manifests/baseline-sha", nil)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("DELETE failed: %v", err)
		}
		assertOCIDenied(t, resp, "delete is not permitted")
	})

	t.Run("blocks overwriting existing baseline tag", func(t *testing.T) {
		req, _ := http.NewRequest(http.MethodPut, proxyServer.URL+"/v2/my-app/manifests/baseline-sha", strings.NewReader(`{"poison":true}`))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("PUT existing tag failed: %v", err)
		}
		assertOCIDenied(t, resp, "cannot overwrite existing tag")
	})

	t.Run("allows pushing brand-new PR commit image and digest-addressed child manifests", func(t *testing.T) {
		// Cross-repo blob mount from buildkit-cache into my-app is permitted.
		postReq, _ := http.NewRequest(http.MethodPost, proxyServer.URL+"/v2/my-app/blobs/uploads/?mount=sha256:"+strings.Repeat("a", 64)+"&from=buildkit-cache/gke-labs_app/prebuild", nil)
		postResp, err := http.DefaultClient.Do(postReq)
		if err != nil {
			t.Fatalf("POST blob upload failed: %v", err)
		}
		postResp.Body.Close()
		if postResp.StatusCode != http.StatusAccepted {
			t.Errorf("POST blob upload status = %d, want 202", postResp.StatusCode)
		}

		// Digest-addressed child manifest is permitted.
		digestRef := "sha256:" + strings.Repeat("b", 64)
		digestReq, _ := http.NewRequest(http.MethodPut, proxyServer.URL+"/v2/my-app/manifests/"+digestRef, strings.NewReader(`{"schemaVersion":2}`))
		digestResp, err := http.DefaultClient.Do(digestReq)
		if err != nil {
			t.Fatalf("PUT digest manifest failed: %v", err)
		}
		digestResp.Body.Close()
		if digestResp.StatusCode != http.StatusCreated {
			t.Errorf("PUT digest manifest status = %d, want 201", digestResp.StatusCode)
		}

		// Brand-new PR commit tag succeeds on first push...
		prReq, _ := http.NewRequest(http.MethodPut, proxyServer.URL+"/v2/my-app/manifests/pr-commit-1234", strings.NewReader(`{"schemaVersion":2,"pr":1}`))
		prResp, err := http.DefaultClient.Do(prReq)
		if err != nil {
			t.Fatalf("PUT new PR tag failed: %v", err)
		}
		prResp.Body.Close()
		if prResp.StatusCode != http.StatusCreated {
			t.Errorf("PUT new PR tag status = %d, want 201", prResp.StatusCode)
		}

		// ...and a subsequent attempt to overwrite that now-existing tag is denied.
		overwriteReq, _ := http.NewRequest(http.MethodPut, proxyServer.URL+"/v2/my-app/manifests/pr-commit-1234", strings.NewReader(`{"schemaVersion":2,"pr":2}`))
		overwriteResp, err := http.DefaultClient.Do(overwriteReq)
		if err != nil {
			t.Fatalf("PUT overwrite tag failed: %v", err)
		}
		assertOCIDenied(t, overwriteResp, "cannot overwrite existing tag")
	})

	t.Run("fails closed when upstream HEAD check errors", func(t *testing.T) {
		upstream.mu.Lock()
		upstream.failHeadErr = true
		upstream.mu.Unlock()
		defer func() {
			upstream.mu.Lock()
			upstream.failHeadErr = false
			upstream.mu.Unlock()
		}()

		req, _ := http.NewRequest(http.MethodPut, proxyServer.URL+"/v2/my-app/manifests/brand-new-tag", strings.NewReader(`{}`))
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("PUT failed: %v", err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusBadGateway {
			t.Errorf("status = %d, want 502 Bad Gateway", resp.StatusCode)
		}
	})
}
