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
	"crypto/sha256"
	"encoding/hex"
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
			"my-app:latest":                               []byte(`{"schemaVersion":2,"tag":"latest"}`),
			"buildkit-cache/gke-labs_app/prebuild:worker": []byte(`{"schemaVersion":2,"cache":"baseline"}`),
		},
		uploads: map[string][]byte{},
	}
}

func (registry *fakeOCIRegistry) ServeHTTP(responseWriter http.ResponseWriter, request *http.Request) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.requests = append(registry.requests, request.Method+" "+request.URL.Path)

	if request.URL.Path == "/v2/" {
		responseWriter.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
		responseWriter.WriteHeader(http.StatusOK)
		return
	}

	remainder := strings.TrimPrefix(request.URL.Path, "/v2/")
	if index := strings.LastIndex(remainder, "/manifests/"); index > 0 {
		repository := remainder[:index]
		reference := remainder[index+len("/manifests/"):]
		key := repository + ":" + reference
		switch request.Method {
		case http.MethodHead:
			if registry.failHeadErr {
				responseWriter.WriteHeader(http.StatusInternalServerError)
				return
			}
			body, ok := registry.manifests[key]
			if ok {
				sum := sha256.Sum256(body)
				responseWriter.Header().Set("Docker-Content-Digest", "sha256:"+hex.EncodeToString(sum[:]))
				responseWriter.WriteHeader(http.StatusOK)
				return
			}
			responseWriter.WriteHeader(http.StatusNotFound)
			return
		case http.MethodGet:
			body, ok := registry.manifests[key]
			if !ok {
				responseWriter.WriteHeader(http.StatusNotFound)
				return
			}
			sum := sha256.Sum256(body)
			responseWriter.Header().Set("Docker-Content-Digest", "sha256:"+hex.EncodeToString(sum[:]))
			responseWriter.WriteHeader(http.StatusOK)
			_, _ = responseWriter.Write(body)
			return
		case http.MethodPut:
			body, _ := io.ReadAll(request.Body)
			registry.manifests[key] = body
			responseWriter.WriteHeader(http.StatusCreated)
			return
		case http.MethodDelete:
			delete(registry.manifests, key)
			responseWriter.WriteHeader(http.StatusAccepted)
			return
		}
	}

	if strings.Contains(remainder, "/blobs/uploads") {
		switch request.Method {
		case http.MethodPost:
			responseWriter.Header().Set("Location", "/v2/"+strings.Split(remainder, "/blobs/uploads")[0]+"/blobs/uploads/upload-1")
			responseWriter.WriteHeader(http.StatusAccepted)
			return
		case http.MethodPatch:
			body, _ := io.ReadAll(request.Body)
			registry.uploads[remainder] = append(registry.uploads[remainder], body...)
			responseWriter.WriteHeader(http.StatusAccepted)
			return
		case http.MethodPut:
			body, _ := io.ReadAll(request.Body)
			registry.uploads[remainder] = append(registry.uploads[remainder], body...)
			responseWriter.WriteHeader(http.StatusCreated)
			return
		case http.MethodDelete:
			delete(registry.uploads, remainder)
			responseWriter.WriteHeader(http.StatusNoContent)
			return
		}
	}

	responseWriter.WriteHeader(http.StatusOK)
}

func assertOCIDenied(t *testing.T, response *http.Response, expectedMessageSubstring string) {
	t.Helper()
	defer response.Body.Close()
	if response.StatusCode != http.StatusForbidden {
		body, _ := io.ReadAll(response.Body)
		t.Fatalf("status = %d, want 403 Forbidden (body: %s)", response.StatusCode, string(body))
	}
	var errorPayload ociErrorResponse
	if err := json.NewDecoder(response.Body).Decode(&errorPayload); err != nil {
		t.Fatalf("failed to decode OCI error JSON: %v", err)
	}
	if len(errorPayload.Errors) != 1 || errorPayload.Errors[0].Code != "DENIED" {
		t.Fatalf("unexpected OCI error payload: %+v", errorPayload)
	}
	if expectedMessageSubstring != "" && !strings.Contains(errorPayload.Errors[0].Message, expectedMessageSubstring) {
		t.Errorf("error message = %q, want substring %q", errorPayload.Errors[0].Message, expectedMessageSubstring)
	}
}

func TestHandler_ReadOnlyMode(t *testing.T) {
	upstream := newFakeOCIRegistry()
	upstreamServer := httptest.NewServer(upstream)
	defer upstreamServer.Close()

	upstreamURL, _ := url.Parse(upstreamServer.URL)
	handler, err := NewHandler(upstreamURL, AccessModeReadOnly)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()

	// GET and HEAD succeed.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		request, _ := http.NewRequest(method, server.URL+"/v2/my-app/manifests/baseline-sha", nil)
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("%s request failed: %v", method, err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Errorf("%s /v2/my-app/manifests/baseline-sha status = %d, want 200", method, response.StatusCode)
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
		request, _ := http.NewRequest(testCase.method, server.URL+testCase.path, strings.NewReader("payload"))
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("%s %s failed: %v", testCase.method, testCase.path, err)
		}
		assertOCIDenied(t, response, "read-only")
	}
}

func TestHandler_ReadWriteMode(t *testing.T) {
	upstream := newFakeOCIRegistry()
	upstreamServer := httptest.NewServer(upstream)
	defer upstreamServer.Close()

	upstreamURL, _ := url.Parse(upstreamServer.URL)
	handler, err := NewHandler(upstreamURL, AccessModeReadWrite)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()

	// Baseline read-write can overwrite buildkit-cache and tags and delete.
	putCacheRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker", strings.NewReader(`{"updated":true}`))
	putCacheResponse, err := http.DefaultClient.Do(putCacheRequest)
	if err != nil {
		t.Fatalf("PUT cache failed: %v", err)
	}
	putCacheResponse.Body.Close()
	if putCacheResponse.StatusCode != http.StatusCreated {
		t.Errorf("PUT cache status = %d, want 201", putCacheResponse.StatusCode)
	}

	deleteRequest, _ := http.NewRequest(http.MethodDelete, server.URL+"/v2/my-app/manifests/baseline-sha", nil)
	deleteResponse, err := http.DefaultClient.Do(deleteRequest)
	if err != nil {
		t.Fatalf("DELETE failed: %v", err)
	}
	deleteResponse.Body.Close()
	if deleteResponse.StatusCode != http.StatusAccepted {
		t.Errorf("DELETE status = %d, want 202", deleteResponse.StatusCode)
	}
}

func TestHandler_PullRequestPrebuildMode(t *testing.T) {
	upstream := newFakeOCIRegistry()
	upstreamServer := httptest.NewServer(upstream)
	defer upstreamServer.Close()

	upstreamURL, _ := url.Parse(upstreamServer.URL)
	handler, err := NewHandler(upstreamURL, AccessModePullRequestPrebuild)
	if err != nil {
		t.Fatalf("NewHandler failed: %v", err)
	}
	server := httptest.NewServer(handler)
	defer server.Close()

	t.Run("allows reading baseline images and buildkit-cache", func(t *testing.T) {
		for _, path := range []string{
			"/v2/",
			"/v2/my-app/manifests/baseline-sha",
			"/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker",
		} {
			response, err := http.Get(server.URL + path)
			if err != nil {
				t.Fatalf("GET %s failed: %v", path, err)
			}
			response.Body.Close()
			if response.StatusCode != http.StatusOK {
				t.Errorf("GET %s status = %d, want 200", path, response.StatusCode)
			}
		}
	})

	t.Run("blocks writes to buildkit-cache including case, commit tag, and traversal tricks", func(t *testing.T) {
		blockedCases := []struct {
			method string
			path   string
		}{
			{http.MethodPost, "/v2/buildkit-cache/gke-labs_app/prebuild/blobs/uploads/"},
			{http.MethodPatch, "/v2/buildkit-cache/gke-labs_app/prebuild/blobs/uploads/u1"},
			{http.MethodPut, "/v2/buildkit-cache/gke-labs_app/prebuild/manifests/worker"},
			{http.MethodPut, "/v2/buildkit-cache/gke-labs_app/prebuild/manifests/def5678901234"},
			{http.MethodPut, "/v2/BUILDKIT-CACHE/gke-labs_app/prebuild/manifests/new-tag"},
			{http.MethodPut, "/v2/buildkit-cache/manifests/new-tag"},
			{http.MethodPut, "/v2/my-app/../buildkit-cache/manifests/new-tag"},
			{http.MethodPut, "/v2//buildkit-cache/gke-labs_app/manifests/new-tag"},
			{http.MethodPut, "/v2/buildkit-cache%2fgke-labs_app/manifests/new-tag"},
		}
		for _, testCase := range blockedCases {
			request, _ := http.NewRequest(testCase.method, server.URL+testCase.path, strings.NewReader("poison"))
			request.Header.Set(CommitHeader, "def5678901234")
			// Preserve raw path for encoded/double-slash/traversal attack tests.
			request.URL.Opaque = testCase.path
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatalf("%s %s failed: %v", testCase.method, testCase.path, err)
			}
			assertOCIDenied(t, response, "")
		}
	})

	t.Run("blocks all DELETE operations", func(t *testing.T) {
		request, _ := http.NewRequest(http.MethodDelete, server.URL+"/v2/my-app/manifests/baseline-sha", nil)
		request.Header.Set(CommitHeader, "def5678901234")
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("DELETE failed: %v", err)
		}
		assertOCIDenied(t, response, "delete is not permitted")
	})

	t.Run("blocks overwriting existing baseline and latest tags with different digests", func(t *testing.T) {
		for _, tag := range []string{"baseline-sha", "latest"} {
			request, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/"+tag, strings.NewReader(`{"poison":true}`))
			request.Header.Set(CommitHeader, "def5678901234")
			response, err := http.DefaultClient.Do(request)
			if err != nil {
				t.Fatalf("PUT existing tag %s failed: %v", tag, err)
			}
			assertOCIDenied(t, response, "cannot overwrite existing tag")
		}
	})

	t.Run("allows idempotent retries with identical digest or PR commit-scoped tags", func(t *testing.T) {
		// Cross-repo blob mount from buildkit-cache into my-app is permitted.
		postRequest, _ := http.NewRequest(http.MethodPost, server.URL+"/v2/my-app/blobs/uploads/?mount=sha256:"+strings.Repeat("a", 64)+"&from=buildkit-cache/gke-labs_app/prebuild", nil)
		postResponse, err := http.DefaultClient.Do(postRequest)
		if err != nil {
			t.Fatalf("POST blob upload failed: %v", err)
		}
		postResponse.Body.Close()
		if postResponse.StatusCode != http.StatusAccepted {
			t.Errorf("POST blob upload status = %d, want 202", postResponse.StatusCode)
		}

		// Digest-addressed child manifest is permitted.
		digestReference := "sha256:" + strings.Repeat("b", 64)
		digestRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/"+digestReference, strings.NewReader(`{"schemaVersion":2}`))
		digestResponse, err := http.DefaultClient.Do(digestRequest)
		if err != nil {
			t.Fatalf("PUT digest manifest failed: %v", err)
		}
		digestResponse.Body.Close()
		if digestResponse.StatusCode != http.StatusCreated {
			t.Errorf("PUT digest manifest status = %d, want 201", digestResponse.StatusCode)
		}

		// Brand-new non-commit tag succeeds on first push and on identical-digest retry,
		// but rejects overwriting with a different digest.
		manifestV1 := `{"schemaVersion":2,"pr":1}`
		firstPushRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/custom-tag", strings.NewReader(manifestV1))
		firstPushResponse, err := http.DefaultClient.Do(firstPushRequest)
		if err != nil {
			t.Fatalf("PUT new tag failed: %v", err)
		}
		firstPushResponse.Body.Close()
		if firstPushResponse.StatusCode != http.StatusCreated {
			t.Errorf("PUT new tag status = %d, want 201", firstPushResponse.StatusCode)
		}

		sameDigestRetryRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/custom-tag", strings.NewReader(manifestV1))
		sameDigestRetryResponse, err := http.DefaultClient.Do(sameDigestRetryRequest)
		if err != nil {
			t.Fatalf("PUT identical-digest retry failed: %v", err)
		}
		sameDigestRetryResponse.Body.Close()
		if sameDigestRetryResponse.StatusCode != http.StatusCreated {
			t.Errorf("PUT identical-digest retry status = %d, want 201", sameDigestRetryResponse.StatusCode)
		}

		differentDigestRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/custom-tag", strings.NewReader(`{"schemaVersion":2,"pr":2}`))
		differentDigestResponse, err := http.DefaultClient.Do(differentDigestRequest)
		if err != nil {
			t.Fatalf("PUT overwrite tag failed: %v", err)
		}
		assertOCIDenied(t, differentDigestResponse, "cannot overwrite existing tag")

		// Commit-scoped PR tag allows retrying even when rebuilt with a different timestamp/digest.
		commitSHA := "def5678901234"
		for _, manifestPayload := range []string{`{"schemaVersion":2,"attempt":1}`, `{"schemaVersion":2,"attempt":2}`} {
			for _, tag := range []string{commitSHA, "def5678", "v1-def5678"} {
				retryRequest, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/"+tag, strings.NewReader(manifestPayload))
				retryRequest.Header.Set(CommitHeader, commitSHA)
				retryResponse, err := http.DefaultClient.Do(retryRequest)
				if err != nil {
					t.Fatalf("PUT commit-scoped tag %s failed: %v", tag, err)
				}
				retryResponse.Body.Close()
				if retryResponse.StatusCode != http.StatusCreated {
					t.Errorf("PUT commit-scoped tag %s status = %d, want 201", tag, retryResponse.StatusCode)
				}
			}
		}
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

		request, _ := http.NewRequest(http.MethodPut, server.URL+"/v2/my-app/manifests/brand-new-tag", strings.NewReader(`{}`))
		response, err := http.DefaultClient.Do(request)
		if err != nil {
			t.Fatalf("PUT failed: %v", err)
		}
		defer response.Body.Close()
		if response.StatusCode != http.StatusBadGateway {
			t.Errorf("status = %d, want 502 Bad Gateway", response.StatusCode)
		}
	})
}
