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

package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/discovery"
	"golang.org/x/oauth2"
)

const (
	defaultGKEContainerBaseURL = "https://container.googleapis.com"
)

var (
	gkeResourceIdentifierPattern = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)
	gkeDNSHostnameLabelPattern   = regexp.MustCompile(`^[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?$`)
)

// GKEClusterPoolEntry represents a parsed cluster entry from gkeClusterPool.
// Entries have the canonical GCP resource name format:
//
//	projects/<project>/locations/<location>/clusters/<cluster>
//
// An optional explicit HTTPS DNS endpoint may be appended with "=" (for example,
// a GKE DNS control plane endpoint or a Fleet Connect Gateway URL):
//
//	projects/<project>/locations/<location>/clusters/<cluster>=https://<hostname>[/<path>]
type GKEClusterPoolEntry struct {
	ResourceName string
	Project      string
	Location     string
	Cluster      string
	Endpoint     string
}

// GKEClusterResolver resolves the HTTPS DNS control plane endpoint for a pooled GKE cluster.
type GKEClusterResolver interface {
	ResolveClusterEndpoint(ctx context.Context, cluster GKEClusterPoolEntry) (string, error)
}

// RESTGKEClusterResolver fetches a cluster's DNS control plane endpoint from the GKE Container API.
type RESTGKEClusterResolver struct {
	TokenSource      oauth2.TokenSource
	HTTPClient       *http.Client
	ContainerBaseURL string
}

// ParseGKEClusterPoolEntry validates and parses a single gkeClusterPool entry.
func ParseGKEClusterPoolEntry(raw string) (GKEClusterPoolEntry, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return GKEClusterPoolEntry{}, fmt.Errorf("gke cluster pool entry cannot be empty")
	}

	resourcePart, endpointPart, hasEndpoint := strings.Cut(trimmed, "=")
	resourcePart = strings.TrimSpace(resourcePart)
	segments := strings.Split(resourcePart, "/")
	if len(segments) != 6 || segments[0] != "projects" || segments[2] != "locations" || segments[4] != "clusters" {
		return GKEClusterPoolEntry{}, fmt.Errorf("invalid gke cluster reference %q: expected projects/<project>/locations/<location>/clusters/<cluster>", resourcePart)
	}
	project, location, cluster := segments[1], segments[3], segments[5]
	if !gkeResourceIdentifierPattern.MatchString(project) {
		return GKEClusterPoolEntry{}, fmt.Errorf("invalid gke cluster reference %q: invalid project %q", resourcePart, project)
	}
	if !gkeResourceIdentifierPattern.MatchString(location) {
		return GKEClusterPoolEntry{}, fmt.Errorf("invalid gke cluster reference %q: invalid location %q", resourcePart, location)
	}
	if !gkeResourceIdentifierPattern.MatchString(cluster) {
		return GKEClusterPoolEntry{}, fmt.Errorf("invalid gke cluster reference %q: invalid cluster name %q", resourcePart, cluster)
	}

	var normalizedEndpoint string
	if hasEndpoint {
		var err error
		normalizedEndpoint, _, _, err = parseGKEClusterEndpoint(endpointPart)
		if err != nil {
			return GKEClusterPoolEntry{}, fmt.Errorf("invalid endpoint for gke cluster %q: %w", resourcePart, err)
		}
	}

	return GKEClusterPoolEntry{
		ResourceName: fmt.Sprintf("projects/%s/locations/%s/clusters/%s", project, location, cluster),
		Project:      project,
		Location:     location,
		Cluster:      cluster,
		Endpoint:     normalizedEndpoint,
	}, nil
}

// ParseGKEClusterPool parses and validates all entries in gkeClusterPool, ensuring
// unique cluster resource names.
func ParseGKEClusterPool(entries []string) ([]GKEClusterPoolEntry, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	parsed := make([]GKEClusterPoolEntry, 0, len(entries))
	seen := make(map[string]struct{}, len(entries))
	for _, raw := range entries {
		entry, err := ParseGKEClusterPoolEntry(raw)
		if err != nil {
			return nil, err
		}
		if _, duplicate := seen[entry.ResourceName]; duplicate {
			return nil, fmt.Errorf("duplicate gke cluster pool entry for %q", entry.ResourceName)
		}
		seen[entry.ResourceName] = struct{}{}
		parsed = append(parsed, entry)
	}
	return parsed, nil
}

// parseGKEClusterEndpoint validates an HTTPS DNS endpoint URL for a GKE cluster and returns
// its normalized URL, lowercase DNS hostname, and explicit port (0 if default 443).
// Bare IP addresses are rejected because service-portal HTTPS egress rules match by DNS SNI.
func parseGKEClusterEndpoint(raw string) (normalizedURL, hostname string, port int32, err error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return "", "", 0, fmt.Errorf("endpoint URL cannot be empty")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return "", "", 0, fmt.Errorf("invalid endpoint URL %q: %w", trimmed, err)
	}
	if !strings.EqualFold(parsed.Scheme, "https") {
		return "", "", 0, fmt.Errorf("invalid endpoint URL %q: scheme must be https", trimmed)
	}
	if parsed.Opaque != "" || parsed.User != nil || parsed.RawQuery != "" || parsed.ForceQuery || parsed.Fragment != "" {
		return "", "", 0, fmt.Errorf("invalid endpoint URL %q: must not include opaque data, userinfo, query, or fragment", trimmed)
	}
	hostname = strings.ToLower(strings.TrimSuffix(parsed.Hostname(), "."))
	if hostname == "" {
		return "", "", 0, fmt.Errorf("invalid endpoint URL %q: hostname is required", trimmed)
	}
	if net.ParseIP(hostname) != nil {
		return "", "", 0, fmt.Errorf("invalid endpoint URL %q: IP address endpoints are not supported by service portal; use a DNS control plane endpoint (*.gke.goog) or Connect Gateway URL", trimmed)
	}
	if !isValidGKEDNSHostname(hostname) {
		return "", "", 0, fmt.Errorf("invalid endpoint URL %q: invalid DNS hostname %q", trimmed, hostname)
	}
	hostWithPort := hostname
	if portText := parsed.Port(); portText != "" {
		portNumber, parseErr := strconv.Atoi(portText)
		if parseErr != nil || portNumber < 1 || portNumber > 65535 {
			return "", "", 0, fmt.Errorf("invalid endpoint URL %q: invalid port %q", trimmed, portText)
		}
		if portNumber != 443 {
			port = int32(portNumber)
			hostWithPort = net.JoinHostPort(hostname, strconv.Itoa(portNumber))
		}
	}
	cleanPath := strings.TrimRight(parsed.EscapedPath(), "/")
	return "https://" + hostWithPort + cleanPath, hostname, port, nil
}

func isValidGKEDNSHostname(hostname string) bool {
	if len(hostname) == 0 || len(hostname) > 253 {
		return false
	}
	labels := strings.Split(hostname, ".")
	for _, label := range labels {
		if !gkeDNSHostnameLabelPattern.MatchString(label) {
			return false
		}
	}
	last := labels[len(labels)-1]
	for i := 0; i < len(last); i++ {
		if last[i] < '0' || last[i] > '9' {
			return true
		}
	}
	return false
}

// ResolveClusterEndpoint fetches the DNS control plane endpoint for cluster via the GKE Container API.
func (r *RESTGKEClusterResolver) ResolveClusterEndpoint(ctx context.Context, cluster GKEClusterPoolEntry) (string, error) {
	if cluster.Endpoint != "" {
		normalizedURL, _, _, err := parseGKEClusterEndpoint(cluster.Endpoint)
		return normalizedURL, err
	}
	if r.TokenSource == nil {
		return "", fmt.Errorf("gke cluster resolver token source is not configured")
	}
	token, err := r.TokenSource.Token()
	if err != nil {
		return "", fmt.Errorf("fetch gcp access token for gke cluster resolution: %w", err)
	}
	accessToken := ""
	if token != nil {
		accessToken = strings.TrimSpace(token.AccessToken)
	}
	if accessToken == "" {
		return "", fmt.Errorf("gcp token source returned empty access token for gke cluster resolution")
	}
	secrets := map[string][]byte{gkeAccessTokenCredentialName: []byte(accessToken)}

	baseURL := baseURLOrDefault(r.ContainerBaseURL, defaultGKEContainerBaseURL)
	requestURL := fmt.Sprintf(
		"%s/v1/projects/%s/locations/%s/clusters/%s",
		baseURL,
		url.PathEscape(cluster.Project),
		url.PathEscape(cluster.Location),
		url.PathEscape(cluster.Cluster),
	)

	request, err := http.NewRequestWithContext(ctx, http.MethodGet, requestURL, nil)
	if err != nil {
		return "", fmt.Errorf("build GKE cluster request: %w", err)
	}
	request.Header.Set("Authorization", "Bearer "+accessToken)

	httpClient := r.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	response, err := httpClient.Do(request)
	if err != nil {
		return "", fmt.Errorf("describe GKE cluster %q: %s", cluster.ResourceName, redactGCPTokens(redactSecrets(err.Error(), secrets)))
	}
	body, readErr := io.ReadAll(io.LimitReader(response.Body, maxGCPResponseBytes))
	closeErr := response.Body.Close()
	if readErr != nil {
		return "", fmt.Errorf("read GKE cluster %q response: %s", cluster.ResourceName, redactGCPTokens(redactSecrets(readErr.Error(), secrets)))
	}
	if closeErr != nil {
		return "", fmt.Errorf("close GKE cluster %q response: %s", cluster.ResourceName, redactGCPTokens(redactSecrets(closeErr.Error(), secrets)))
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return "", fmt.Errorf("describe GKE cluster %q failed (status %d): %s", cluster.ResourceName, response.StatusCode, redactGCPTokens(redactSecrets(strings.TrimSpace(string(body)), secrets)))
	}

	var clusterResponse struct {
		ControlPlaneEndpointsConfig struct {
			DNSEndpointConfig struct {
				Endpoint string `json:"endpoint"`
			} `json:"dnsEndpointConfig"`
		} `json:"controlPlaneEndpointsConfig"`
	}
	if err := json.Unmarshal(body, &clusterResponse); err != nil {
		return "", fmt.Errorf("decode GKE cluster %q response: %w", cluster.ResourceName, err)
	}

	dnsEndpoint := strings.TrimSpace(clusterResponse.ControlPlaneEndpointsConfig.DNSEndpointConfig.Endpoint)
	if dnsEndpoint == "" {
		return "", fmt.Errorf("gke cluster %q does not have a DNS control plane endpoint enabled; enable --enable-dns-access or configure an explicit HTTPS DNS endpoint in gkeClusterPool", cluster.ResourceName)
	}
	if !strings.HasPrefix(strings.ToLower(dnsEndpoint), "https://") {
		dnsEndpoint = "https://" + dnsEndpoint
	}
	normalizedURL, _, _, err := parseGKEClusterEndpoint(dnsEndpoint)
	return normalizedURL, err
}

func gkeClusterTaskEnv(clusterResourceName, endpoint string) map[string]string {
	clusterResourceName = strings.TrimSpace(clusterResourceName)
	endpoint = strings.TrimSpace(endpoint)
	if clusterResourceName == "" || endpoint == "" {
		return nil
	}
	entry, err := ParseGKEClusterPoolEntry(clusterResourceName)
	if err != nil {
		return nil
	}
	return map[string]string{
		"KUBECONFIG":           discovery.GKEKubeconfigPath,
		"GKE_CLUSTER_NAME":     entry.Cluster,
		"GKE_CLUSTER_LOCATION": entry.Location,
		"GKE_CLUSTER_PROJECT":  entry.Project,
		"GKE_CLUSTER_ENDPOINT": endpoint,
	}
}

func mergeTaskEnv(envMaps ...map[string]string) map[string]string {
	total := 0
	for _, envMap := range envMaps {
		total += len(envMap)
	}
	if total == 0 {
		return nil
	}
	merged := make(map[string]string, total)
	for _, envMap := range envMaps {
		for key, value := range envMap {
			merged[key] = value
		}
	}
	return merged
}
