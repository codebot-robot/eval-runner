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
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestManifestExists(t *testing.T) {
	var observedMethod string
	var observedPath string
	var observedAccept string

	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		observedMethod = request.Method
		observedPath = request.URL.Path
		observedAccept = request.Header.Get("Accept")

		switch request.URL.Path {
		case "/v2/eval-images/example-repo/app/manifests/src-0123456789abcdef0123456789abcdef":
			writer.WriteHeader(http.StatusOK)
		case "/v2/eval-images/example-repo/error/manifests/src-0123456789abcdef0123456789abcdef":
			writer.WriteHeader(http.StatusInternalServerError)
		default:
			writer.WriteHeader(http.StatusNotFound)
		}
	}))
	defer server.Close()

	exists, err := ManifestExists(
		t.Context(),
		server.Client(),
		server.URL,
		"eval-images/example-repo/app",
		"src-0123456789abcdef0123456789abcdef",
	)
	if err != nil {
		t.Fatalf("ManifestExists hit error: %v", err)
	}
	if !exists {
		t.Fatalf("ManifestExists hit = false, want true")
	}
	if observedMethod != http.MethodHead {
		t.Errorf("HTTP method = %q, want HEAD", observedMethod)
	}
	if observedPath != "/v2/eval-images/example-repo/app/manifests/src-0123456789abcdef0123456789abcdef" {
		t.Errorf("HTTP path = %q", observedPath)
	}
	for _, mediaType := range []string{
		"application/vnd.oci.image.index.v1+json",
		"application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.docker.distribution.manifest.v2+json",
	} {
		if !strings.Contains(observedAccept, mediaType) {
			t.Errorf("Accept header %q missing media type %q", observedAccept, mediaType)
		}
	}

	exists, err = ManifestExists(
		t.Context(),
		server.Client(),
		server.URL,
		"eval-images/example-repo/app",
		"src-ffffffffffffffffffffffffffffffff",
	)
	if err != nil {
		t.Fatalf("ManifestExists miss error: %v", err)
	}
	if exists {
		t.Fatalf("ManifestExists miss = true, want false")
	}

	if _, err := ManifestExists(
		t.Context(),
		server.Client(),
		server.URL,
		"eval-images/example-repo/error",
		"src-0123456789abcdef0123456789abcdef",
	); err == nil {
		t.Fatal("expected error for HTTP 500 registry response, got nil")
	}

	if _, err := ManifestExists(
		t.Context(),
		server.Client(),
		server.URL,
		"eval-images/../escape",
		"src-0123456789abcdef0123456789abcdef",
	); err == nil {
		t.Fatal("expected error for invalid repository segment, got nil")
	}
}
