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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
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
	maxManifestBytes     = 8 << 20
	minCommitTagLength   = 7
)

var (
	sha256DigestPattern = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
	hexCommitPattern    = regexp.MustCompile(`^[a-fA-F0-9]{7,64}$`)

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

// NewHandler constructs an HTTP handler enforcing mode against upstream.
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
	forwarder := &httputil.ReverseProxy{
		Rewrite: func(forwardRequest *httputil.ProxyRequest) {
			forwardRequest.SetURL(&upstreamCopy)
			forwardRequest.Out.Host = forwardRequest.In.Host
		},
		FlushInterval: -1,
	}

	return &policyHandler{
		upstream:  &upstreamCopy,
		mode:      mode,
		forwarder: forwarder,
		checkClient: &http.Client{
			Timeout: manifestCheckTimeout,
		},
	}, nil
}

type policyHandler struct {
	upstream           *url.URL
	mode               AccessMode
	forwarder          *httputil.ReverseProxy
	checkClient        *http.Client
	manifestCheckMutex sync.Mutex
}

func (handler *policyHandler) ServeHTTP(responseWriter http.ResponseWriter, request *http.Request) {
	if handler.mode == AccessModeReadWrite {
		handler.forwarder.ServeHTTP(responseWriter, request)
		return
	}

	if request.Method == http.MethodGet || request.Method == http.MethodHead {
		handler.forwarder.ServeHTTP(responseWriter, request)
		return
	}

	if handler.mode == AccessModeReadOnly {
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
		handler.forwarder.ServeHTTP(responseWriter, request)
		return

	case ociEndpointManifest:
		if request.Method != http.MethodPut {
			writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "only PUT is permitted for manifest writes on pull request candidate runs")
			return
		}
		// Content-addressed manifests (sha256:...) are verified by registry:2 against their digest
		// and cannot mutate any existing content or tag.
		if isSHA256Digest(target.reference) {
			handler.forwarder.ServeHTTP(responseWriter, request)
			return
		}

		manifestBody, readErr := readBoundedManifestBody(request)
		if readErr != nil {
			writeOCIDeniedError(responseWriter, http.StatusRequestEntityTooLarge, "SIZE_INVALID", readErr.Error())
			return
		}
		digestBytes := sha256.Sum256(manifestBody)
		incomingDigest := "sha256:" + hex.EncodeToString(digestBytes[:])
		commitScopedRetry := isCommitScopedTag(target.reference, request.Header.Get(CommitHeader))

		handler.manifestCheckMutex.Lock()
		defer handler.manifestCheckMutex.Unlock()

		exists, existingDigest, checkErr := handler.inspectExistingManifestTag(request.Context(), target.repository, target.reference)
		if checkErr != nil {
			writeOCIDeniedError(responseWriter, http.StatusBadGateway, "UNAVAILABLE", "failed to verify existing manifest tag before write")
			return
		}
		if exists {
			sameDigest := existingDigest != "" && strings.EqualFold(existingDigest, incomingDigest)
			if !sameDigest && !commitScopedRetry {
				writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "cannot overwrite existing tag for pull request candidate runs")
				return
			}
		}

		handler.forwarder.ServeHTTP(responseWriter, request)
		return

	default:
		writeOCIDeniedError(responseWriter, http.StatusForbidden, "DENIED", "write path is not permitted for pull request candidate runs")
	}
}

func readBoundedManifestBody(request *http.Request) ([]byte, error) {
	if request.Body == nil {
		return nil, nil
	}
	bodyBytes, err := io.ReadAll(io.LimitReader(request.Body, maxManifestBytes+1))
	if err != nil {
		return nil, fmt.Errorf("failed to read manifest body: %w", err)
	}
	if len(bodyBytes) > maxManifestBytes {
		return nil, fmt.Errorf("manifest body exceeds maximum allowed size of %d bytes", maxManifestBytes)
	}
	request.Body = io.NopCloser(bytes.NewReader(bodyBytes))
	request.ContentLength = int64(len(bodyBytes))
	return bodyBytes, nil
}

func (handler *policyHandler) inspectExistingManifestTag(ctx context.Context, repository string, reference string) (bool, string, error) {
	checkURL := *handler.upstream
	checkURL.Path = fmt.Sprintf("/v2/%s/manifests/%s", repository, reference)
	checkURL.RawPath = ""
	checkURL.RawQuery = ""

	headRequest, err := http.NewRequestWithContext(ctx, http.MethodHead, checkURL.String(), nil)
	if err != nil {
		return false, "", err
	}
	for _, mediaType := range manifestAcceptHeaders {
		headRequest.Header.Add("Accept", mediaType)
	}

	response, err := handler.checkClient.Do(headRequest)
	if err != nil {
		return false, "", err
	}
	closeErr := response.Body.Close()

	switch response.StatusCode {
	case http.StatusOK:
		return true, strings.TrimSpace(response.Header.Get("Docker-Content-Digest")), closeErr
	case http.StatusNotFound:
		return false, "", closeErr
	default:
		return false, "", fmt.Errorf("unexpected status %d from upstream manifest HEAD check", response.StatusCode)
	}
}

// isCommitScopedTag reports whether tag is scoped to the Service-Portal-injected PR commit SHA,
// enabling idempotent PR prebuild retries even when non-deterministic build timestamps produce
// a new manifest digest, while still denying overwrites of latest, branch, or baseline tags.
func isCommitScopedTag(tag string, commit string) bool {
	trimmedCommit := strings.ToLower(strings.TrimSpace(commit))
	if !hexCommitPattern.MatchString(trimmedCommit) {
		return false
	}
	normalizedTag := strings.ToLower(strings.TrimSpace(tag))
	if normalizedTag == "" {
		return false
	}
	if normalizedTag == trimmedCommit {
		return true
	}
	if len(normalizedTag) >= minCommitTagLength && strings.HasPrefix(trimmedCommit, normalizedTag) {
		return true
	}
	shortCommit := trimmedCommit[:minCommitTagLength]
	for _, token := range strings.FieldsFunc(normalizedTag, func(character rune) bool {
		return character == '-' || character == '_' || character == '.'
	}) {
		if len(token) >= minCommitTagLength && (token == shortCommit || strings.HasPrefix(trimmedCommit, token)) {
			return true
		}
	}
	return false
}

func parseOCIV2WriteTarget(request *http.Request) (ociWriteTarget, error) {
	if request == nil || request.URL == nil {
		return ociWriteTarget{}, errors.New("invalid request URL")
	}

	rawEscapedPath := request.URL.EscapedPath()
	lowerEscapedPath := strings.ToLower(rawEscapedPath)
	if strings.Contains(lowerEscapedPath, "%2f") ||
		strings.Contains(lowerEscapedPath, "%5c") ||
		strings.ContainsRune(rawEscapedPath, '\\') ||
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

	if manifestIndex := strings.LastIndex(remainder, "/manifests/"); manifestIndex > 0 {
		repository := remainder[:manifestIndex]
		reference := remainder[manifestIndex+len("/manifests/"):]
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
	if uploadIndex := strings.LastIndex(remainder, "/blobs/uploads/"); uploadIndex > 0 {
		repository := remainder[:uploadIndex]
		uploadID := remainder[uploadIndex+len("/blobs/uploads/"):]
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
