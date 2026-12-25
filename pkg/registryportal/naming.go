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
	"fmt"
	"regexp"
	"strings"
)

const (
	// DefaultNamespace is the default Kubernetes namespace where per-repository
	// registry Service Portal instances run.
	DefaultNamespace = "eval-runner-service-portals"

	// Port is the TCP port where each per-repository registry:2 container and Service listens.
	Port int32 = 5000

	// DefaultPullProxyPort is the loopback TCP port where the node-local read-only pull proxy listens.
	DefaultPullProxyPort int32 = 25000

	// DefaultPullProxyListenAddress is the default loopback listen address for the node-local pull proxy.
	DefaultPullProxyListenAddress = "127.0.0.1:25000"

	// DefaultPullProxyNamespace is the Kubernetes namespace where the pull proxy DaemonSet runs.
	DefaultPullProxyNamespace = "eval-runner-registry-proxy"

	// DefaultRegistryImage is the OCI distribution image backing each per-repository registry.
	DefaultRegistryImage = "registry:2"

	// DefaultStorageSize is the default PVC storage request for each per-repository registry.
	DefaultStorageSize = "50Gi"

	// PriorityClassName is the PriorityClass protecting registry pods from kubelet eviction.
	PriorityClassName = "eval-runner-service-portal"

	// ComponentLabelKey and ComponentLabelValue identify controller-managed per-repo registry resources.
	ComponentLabelKey   = "app.kubernetes.io/component"
	ComponentLabelValue = "registry-service-portal"

	// ManagedByLabelKey and ManagedByLabelValue identify resources reconciled by eval-runner-controller.
	ManagedByLabelKey   = "app.kubernetes.io/managed-by"
	ManagedByLabelValue = "eval-runner-controller"

	// RepoLabelKey records the sanitized repository label on per-repository registry resources.
	RepoLabelKey = "evalrunner.gke-labs.dev/registry-repo"

	// RepoKeyAnnotation records the canonical repository key on per-repository registry resources.
	RepoKeyAnnotation = "evalrunner.gke-labs.dev/repo-key"

	// LastGCAtAnnotation records the timestamp of the last idle GC rollout on the registry pod template.
	LastGCAtAnnotation = "evalrunner.gke-labs.dev/last-gc-at"

	serviceNamePrefix = "registry-"
	maxDNSLabelLength = 63
)

var (
	nonDNSLabelPattern      = regexp.MustCompile(`[^a-z0-9]+`)
	validServiceNamePattern = regexp.MustCompile(`^registry-[a-z0-9](?:[a-z0-9-]*[a-z0-9])?-[0-9a-f]{8}$`)
)

// EffectiveNamespace returns namespace trimmed, defaulting to DefaultNamespace when empty.
func EffectiveNamespace(namespace string) string {
	trimmed := strings.TrimSpace(namespace)
	if trimmed == "" {
		return DefaultNamespace
	}
	return trimmed
}

// ServiceName derives a deterministic, collision-resistant RFC 1035 DNS label (<= 63 chars)
// for a repository's dedicated registry PVC, Deployment, and Service.
// Returns "" if repoKey is empty.
func ServiceName(repoKey string) string {
	normalized := strings.ToLower(strings.TrimSpace(repoKey))
	if normalized == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(normalized))
	hashSuffix := hex.EncodeToString(sum[:4])

	slug := strings.Trim(nonDNSLabelPattern.ReplaceAllString(normalized, "-"), "-")
	maxSlugLength := maxDNSLabelLength - len(serviceNamePrefix) - 1 - len(hashSuffix)
	if len(slug) > maxSlugLength {
		slug = strings.TrimRight(slug[:maxSlugLength], "-")
	}
	if slug == "" {
		return serviceNamePrefix + "repo-" + hashSuffix
	}
	return fmt.Sprintf("%s%s-%s", serviceNamePrefix, slug, hashSuffix)
}

// ServiceHost returns the cluster-internal DNS hostname (<service>.<namespace>.svc)
// for repoKey's dedicated registry Service, or "" if repoKey is empty.
func ServiceHost(repoKey string, namespace string) string {
	serviceName := ServiceName(repoKey)
	if serviceName == "" {
		return ""
	}
	return fmt.Sprintf("%s.%s.svc", serviceName, EffectiveNamespace(namespace))
}

// BackendURL returns the Service Portal BackendUrl (http://<service>.<namespace>.svc:5000)
// for repoKey, or "" if repoKey is empty.
func BackendURL(repoKey string, namespace string) string {
	host := ServiceHost(repoKey, namespace)
	if host == "" {
		return ""
	}
	return fmt.Sprintf("http://%s:%d", host, Port)
}

// IsValidServiceName reports whether serviceName matches the deterministic naming scheme
// produced by ServiceName for controller-managed per-repository registry Services.
func IsValidServiceName(serviceName string) bool {
	if len(serviceName) == 0 || len(serviceName) > maxDNSLabelLength {
		return false
	}
	return validServiceNamePattern.MatchString(serviceName)
}

// PullProxyHost returns the node-local loopback host:port (127.0.0.1:<port>) served by the
// read-only pull proxy DaemonSet, defaulting to DefaultPullProxyPort when port <= 0.
func PullProxyHost(port int32) string {
	effectivePort := port
	if effectivePort <= 0 {
		effectivePort = DefaultPullProxyPort
	}
	return fmt.Sprintf("127.0.0.1:%d", effectivePort)
}

// PullRegistryPrefix returns the node-local loopback registry prefix
// (127.0.0.1:<port>/<namespace>/<service>) that kubelet/containerd uses to pull images from
// repoKey's per-repository registry over plain HTTP, or "" if repoKey is empty.
func PullRegistryPrefix(repoKey string, namespace string, proxyPort int32) string {
	serviceName := ServiceName(repoKey)
	if serviceName == "" {
		return ""
	}
	return fmt.Sprintf("%s/%s/%s", PullProxyHost(proxyPort), EffectiveNamespace(namespace), serviceName)
}
