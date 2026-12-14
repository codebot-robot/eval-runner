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
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

const (
	// ociManifestAcceptHeader advertises OCI and Docker v2 manifest and index media types
	// so registry:2 returns 200 OK for images pushed by docker buildx build --push.
	ociManifestAcceptHeader = "application/vnd.oci.image.index.v1+json, " +
		"application/vnd.oci.image.manifest.v1+json, " +
		"application/vnd.docker.distribution.manifest.list.v2+json, " +
		"application/vnd.docker.distribution.manifest.v2+json"

	defaultManifestProbeTimeout = 10 * time.Second
)

var defaultManifestProbeClient = &http.Client{
	Timeout: defaultManifestProbeTimeout,
}

// ManifestExists probes a per-repository OCI registry backend via HTTP HEAD to check
// whether repositoryPath:tag is already present.
func ManifestExists(
	ctx context.Context,
	httpClient *http.Client,
	backendURL string,
	repositoryPath string,
	tag string,
) (bool, error) {
	trimmedBackend := strings.TrimRight(strings.TrimSpace(backendURL), "/")
	if trimmedBackend == "" {
		return false, fmt.Errorf("empty registry backend URL")
	}
	trimmedRepository := strings.Trim(strings.TrimSpace(repositoryPath), "/")
	if trimmedRepository == "" {
		return false, fmt.Errorf("empty OCI repository path")
	}
	for _, segment := range strings.Split(trimmedRepository, "/") {
		if !ociRepositorySegmentPattern.MatchString(segment) {
			return false, fmt.Errorf("invalid OCI repository segment %q", segment)
		}
	}
	trimmedTag := strings.TrimSpace(tag)
	if !ociTagPattern.MatchString(trimmedTag) {
		return false, fmt.Errorf("invalid OCI tag %q", tag)
	}

	requestURL := fmt.Sprintf("%s/v2/%s/manifests/%s", trimmedBackend, trimmedRepository, trimmedTag)
	request, err := http.NewRequestWithContext(ctx, http.MethodHead, requestURL, nil)
	if err != nil {
		return false, fmt.Errorf("build manifest probe request for %s:%s: %w", trimmedRepository, trimmedTag, err)
	}
	request.Header.Set("Accept", ociManifestAcceptHeader)

	client := httpClient
	if client == nil {
		client = defaultManifestProbeClient
	}
	response, err := client.Do(request)
	if err != nil {
		return false, fmt.Errorf("probe manifest %s:%s: %w", trimmedRepository, trimmedTag, err)
	}
	_, drainErr := io.Copy(io.Discard, io.LimitReader(response.Body, 4096))
	closeErr := response.Body.Close()
	if drainErr != nil {
		return false, fmt.Errorf("drain manifest probe response %s:%s: %w", trimmedRepository, trimmedTag, drainErr)
	}
	if closeErr != nil {
		return false, fmt.Errorf("close manifest probe response %s:%s: %w", trimmedRepository, trimmedTag, closeErr)
	}

	switch response.StatusCode {
	case http.StatusOK:
		return true, nil
	case http.StatusNotFound:
		return false, nil
	default:
		return false, fmt.Errorf("probe manifest %s:%s: unexpected HTTP status %d", trimmedRepository, trimmedTag, response.StatusCode)
	}
}
