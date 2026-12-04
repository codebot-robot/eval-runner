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
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
)

const (
	manifestCheckTimeout = 10 * time.Second
)

var (
	sha256DigestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)

	manifestAcceptHeaders = []string{
		"application/vnd.oci.image.index.v1+json",
		"application/vnd.oci.image.manifest.v1+json",
		"application/vnd.docker.distribution.manifest.list.v2+json",
		"application/vnd.docker.distribution.manifest.v2+json",
		"application/vnd.docker.distribution.manifest.v1+prettyjws",
		"application/vnd.docker.distribution.manifest.v1+json",
	}
)

type ociWriteEndpointKind int

const (
	ociEndpointUnknown ociWriteEndpointKind = iota
	ociEndpointBlobUpload
	ociEndpointManifest
)

type ociWriteTarget struct {
	kind       ociWriteEndpointKind
	repository string
	reference  string
}

type ociErrorResponse struct {
	Errors []ociErrorDetail `json:"errors"`
}

type ociErrorDetail struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// keyedMutex serializes manifest tag existence checks + writes per (repository, tag)
// so concurrent PR prebuild requests cannot race past the immutable-tag guard.
type keyedMutex struct {
	mu    sync.Mutex
	locks map[string]*refCountedMutex
}

type refCountedMutex struct {
	mu       sync.Mutex
	refCount int
}

func newKeyedMutex() *keyedMutex {
	return &keyedMutex{
		locks: make(map[string]*refCountedMutex),
	}
}

func (km *keyedMutex) lock(key string) func() {
	km.mu.Lock()
	entry, exists := km.locks[key]
	if !exists {
		entry = &refCountedMutex{}
		km.locks[key] = entry
	}
	entry.refCount++
	km.mu.Unlock()

	entry.mu.Lock()
	return func() {
		entry.mu.Unlock()
		km.mu.Lock()
		entry.refCount--
		if entry.refCount == 0 {
			delete(km.locks, key)
		}
		km.mu.Unlock()
	}
}

// NewHandler constructs an HTTP reverse-proxy handler enforcing mode against upstream.
func NewHandler(upstream *url.URL, mode AccessMode) (http.Handler, error) {
	if upstream == nil || strings.TrimSpace(upstream.Scheme) == "" || strings.TrimSpace(upstream.Host) == "" {
		return nil, errors.New("upstream URL with scheme and host is required")
	}
	switch mode {
	case AccessModeReadWrite, AccessModeReadOnly, AccessModePullRequestPrebuild:
	default:
		return nil, fmt.Errorf("unsupported registry access mode %q", mode)
	}

	upstreamCopy := *upstream
	reverseProxy := &httputil.ReverseProxy{
		Rewrite: func(proxyRequest *httputil.ProxyRequest) {
			proxyRequest.SetURL(&upstreamCopy)
			proxyRequest.Out.Host = proxyRequest.In.Host
		},
		FlushInterval: -1,
	}

	return &policyProxy{
		upstream:     &upstreamCopy,
		mode:         mode,
		reverseProxy: reverseProxy,
		checkClient: &http.Client{
			Timeout: manifestCheckTimeout,
		},
		tagLocks: newKeyedMutex(),
	}, nil
}

type policyProxy struct {
	upstream     *url.URL
	mode         AccessMode
	reverseProxy *httputil.ReverseProxy
	checkClient  *http.Client
	tagLocks     *keyedMutex
}

func (proxy *policyProxy) ServeHTTP(responseWriter http.ResponseWriter, request *http.Request) {
	if proxy.mode == AccessModeReadWrite {
		proxy.reverseProxy.ServeHTTP(responseWriter, request)
		return
	}

	if request.Method == http.MethodGet || request.Method == http.MethodHead {
		proxy.reverseProxy.ServeHTTP(responseWriter, request)
		return
	}

	if proxy.mode == AccessModeReadOnly {
		writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "registry endpoint is read-only")
		return
	}

	// AccessModePullRequestPrebuild: fail-closed write enforcement.
	if request.Method == http.MethodDelete {
		writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "delete is not permitted for pull request candidate runs")
		return
	}

	target, err := parseOCIV2WriteTarget(request)
	if err != nil {
		writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", err.Error())
		return
	}

	if isProtectedBuildKitCacheRepository(target.repository) {
		writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "buildkit-cache is read-only for pull request candidate runs")
		return
	}

	switch target.kind {
	case ociEndpointBlobUpload:
		if request.Method != http.MethodPost && request.Method != http.MethodPatch && request.Method != http.MethodPut {
			writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "method not permitted for blob upload on pull request candidate runs")
			return
		}
		proxy.reverseProxy.ServeHTTP(responseWriter, request)
		return

	case ociEndpointManifest:
		if request.Method != http.MethodPut {
			writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "only PUT is permitted for manifest writes on pull request candidate runs")
			return
		}
		// Content-addressed manifests (sha256:...) are verified by registry:2 against their digest
		// and cannot mutate any existing content or tag.
		if isSHA256Digest(target.reference) {
			proxy.reverseProxy.ServeHTTP(responseWriter, request)
			return
		}

		unlock := proxy.tagLocks.lock(strings.ToLower(target.repository) + ":" + target.reference)
		defer unlock()

		exists, checkErr := proxy.manifestTagExists(request.Context(), target.repository, target.reference)
		if checkErr != nil {
			writeOCIDeniedError(responseWriter, http.StatusBadGateway, "UNAVAILABLE", "failed to verify existing manifest tag before write")
			return
		}
		if exists {
			writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "cannot overwrite existing tag for pull request candidate runs")
			return
		}

		proxy.reverseProxy.ServeHTTP(responseWriter, request)
		return

	default:
		writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "write path is not permitted for pull request candidate runs")
	}
}

func (proxy *policyProxy) manifestTagExists(ctx context.Context, repository string, reference string) (bool, error) {
	checkURL := *proxy.upstream
	checkURL.Path = fmt.Sprintf("/v2/%s/manifests/%s", repository, reference)
	checkURL.RawPath = ""
	checkURL.RawQuery = ""

	headRequest, err := http.NewRequestWithContext(ctx, http.MethodHead, checkURL.String(), nil)
	if err != nil {
		return false, err
	}
	for _, mediaType := range manifestAcceptHeaders {
		headRequest.Header.Add("Accept", mediaType)
	}

	response, err := proxy.checkClient.Do(headRequest)
	if err != nil {
		return false, err
	}
	closeErr := response.Body.Close()

	switch response.StatusCode {
	case http.StatusOK:
		return true, closeErr
	case http.StatusNotFound:
		return false, closeErr
	default:
		return false, fmt.Errorf("unexpected status %d from upstream manifest HEAD check", response.StatusCode)
	}
}

func parseOCIV2WriteTarget(request *http.Request) (ociWriteTarget, error) {
	if request == nil || request.URL == nil {
		return ociWriteTarget{}, errors.New("invalid request URL")
	}

	rawEscapedPath := request.URL.EscapedPath()
	lowerEscapedPath := strings.ToLower(rawEscapedPath)
	if strings.Contains(lowerEscapedPath, "%2f") ||
		strings.Contains(lowerEscapedPath, "%5c") ||
		strings.Contains(rawEscapedPath, `\`) ||
		strings.Contains(rawEscapedPath, "//") {
		return ociWriteTarget{}, errors.New("malformed registry path is not permitted")
	}

	rawPath := request.URL.Path
	for i := 0; i < len(rawPath); i++ {
		if rawPath[i] < 0x20 || rawPath[i] == 0x7f {
			return ociWriteTarget{}, errors.New("control characters in registry path are not permitted")
		}
	}
	for _, segment := range strings.Split(rawPath, "/") {
		if segment == "." || segment == ".." {
			return ociWriteTarget{}, errors.New("path traversal segments are not permitted")
		}
	}

	if !strings.HasPrefix(rawPath, "/v2/") {
		return ociWriteTarget{}, errors.New("only OCI v2 write endpoints are permitted")
	}
	remainder := strings.TrimPrefix(rawPath, "/v2/")
	if remainder == "" {
		return ociWriteTarget{}, errors.New("missing OCI repository path")
	}

	if manifestIdx := strings.LastIndex(remainder, "/manifests/"); manifestIdx > 0 {
		repository := remainder[:manifestIdx]
		reference := remainder[manifestIdx+len("/manifests/"):]
		if reference == "" || strings.Contains(reference, "/") {
			return ociWriteTarget{}, errors.New("invalid OCI manifest reference")
		}
		return ociWriteTarget{
			kind:       ociEndpointManifest,
			repository: repository,
			reference:  reference,
		}, nil
	}

	if strings.HasSuffix(remainder, "/blobs/uploads/") {
		repository := strings.TrimSuffix(remainder, "/blobs/uploads/")
		if repository == "" {
			return ociWriteTarget{}, errors.New("invalid OCI blob upload repository")
		}
		return ociWriteTarget{
			kind:       ociEndpointBlobUpload,
			repository: repository,
		}, nil
	}
	if strings.HasSuffix(remainder, "/blobs/uploads") {
		repository := strings.TrimSuffix(remainder, "/blobs/uploads")
		if repository == "" {
			return ociWriteTarget{}, errors.New("invalid OCI blob upload repository")
		}
		return ociWriteTarget{
			kind:       ociEndpointBlobUpload,
			repository: repository,
		}, nil
	}
	if uploadIdx := strings.LastIndex(remainder, "/blobs/uploads/"); uploadIdx > 0 {
		repository := remainder[:uploadIdx]
		uploadID := remainder[uploadIdx+len("/blobs/uploads/"):]
		if uploadID == "" || strings.Contains(uploadID, "/") {
			return ociWriteTarget{}, errors.New("invalid OCI blob upload session path")
		}
		return ociWriteTarget{
			kind:       ociEndpointBlobUpload,
			repository: repository,
		}, nil
	}

	return ociWriteTarget{}, errors.New("write path is not permitted for pull request candidate runs")
}

func isProtectedBuildKitCacheRepository(repository string) bool {
	lower := strings.ToLower(strings.Trim(repository, "/"))
	prefix := strings.ToLower(buildkitcache.CacheRepositoryPrefix)
	return lower == prefix || strings.HasPrefix(lower, prefix+"/")
}

func isSHA256Digest(reference string) bool {
	return sha256DigestPattern.MatchString(reference)
}

func writeOCIDeniedError(responseWriter http.ResponseWriter, statusCode int, code string, message string) {
	payload, err := json.Marshal(ociErrorResponse{
		Errors: []ociErrorDetail{
			{
				Code:    code,
				Message: message,
			},
		},
	})
	if err != nil {
		http.Error(responseWriter, message, statusCode)
		return
	}
	payload = append(payload, '\n')
	responseWriter.Header().Set("Content-Type", "application/json; charset=utf-8")
	responseWriter.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
	responseWriter.WriteHeader(statusCode)
	if _, writeErr := responseWriter.Write(payload); writeErr != nil {
		return
	}
}
