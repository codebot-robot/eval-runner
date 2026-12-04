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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/forge"
)

const (
	// DefaultNamespace is the default Kubernetes namespace where per-repository
	// registry Service Portal instances run.
	DefaultNamespace = "eval-runner-service-portals"

	// SidecarSubcommand is the /eval-runner subcommand that serves the per-repository
	// registry access-policy sidecar.
	SidecarSubcommand = "registry-service-portal"

	// CommitHeader is the Service-Portal-injected HTTP header carrying the pull request
	// Run commit SHA for idempotent commit-scoped prebuild retries.
	CommitHeader = "X-Eval-Runner-Commit"

	// PortReadWrite is the full read-write registry endpoint port used by baseline,
	// branch, and manual Runs.
	PortReadWrite int32 = 5000

	// PortReadOnly is the strict GET/HEAD-only registry endpoint port used by pull
	// request candidate task and taskSet sandboxes.
	PortReadOnly int32 = 5001

	// PortPullRequestPrebuild is the pull request prebuild registry endpoint port
	// that enforces read-only BuildKit cache access, denies DELETE, and prevents
	// overwriting baseline tags while allowing idempotent PR commit image pushes.
	PortPullRequestPrebuild int32 = 5002

	// UpstreamRegistryPort is the loopback-only port where registry:2 listens
	// inside each per-repository registry Pod.
	UpstreamRegistryPort int32 = 5000

	// DefaultRegistryImage is the OCI distribution image backing each per-repository registry.
	DefaultRegistryImage = "registry:2"

	// DefaultSidecarImage is the fallback container image for the registry sidecar
	// when no controller image is discovered.
	DefaultSidecarImage = "eval-runner"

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

	serviceNamePrefix = "registry-"
	maxDNSLabelLength = 63
)

// AccessMode selects which server-side policy endpoint on a repository's registry Service
// a sandbox is routed to via its Service Portal EgressPolicy.
type AccessMode string

const (
	// AccessModeReadWrite permits full read and write operations on the repository's registry.
	AccessModeReadWrite AccessMode = "read-write"

	// AccessModeReadOnly permits only GET and HEAD operations on the repository's registry.
	AccessModeReadOnly AccessMode = "read-only"

	// AccessModePullRequestPrebuild permits GET/HEAD, blocks writes to buildkit-cache/*,
	// blocks all DELETE operations, and blocks overwriting baseline tags while allowing
	// brand-new tags, identical-digest retries, and PR commit-scoped tag retries.
	AccessModePullRequestPrebuild AccessMode = "pr-prebuild"
)

var nonDNSLabelPattern = regexp.MustCompile(`[^a-z0-9]+`)

// Port returns the Kubernetes Service port corresponding to this AccessMode.
// Unknown values fail closed to PortReadOnly.
func (mode AccessMode) Port() int32 {
	switch mode {
	case AccessModeReadWrite:
		return PortReadWrite
	case AccessModePullRequestPrebuild:
		return PortPullRequestPrebuild
	case AccessModeReadOnly:
		return PortReadOnly
	default:
		return PortReadOnly
	}
}

// EffectiveNamespace returns namespace trimmed, defaulting to DefaultNamespace when empty.
func EffectiveNamespace(namespace string) string {
	trimmed := strings.TrimSpace(namespace)
	if trimmed == "" {
		return DefaultNamespace
	}
	return trimmed
}

// RepoKeyForRepoRef returns the canonical repository key for a configured forge.RepoRef,
// matching buildkitcache.RepoKey(run) for Runs targeting the same repository.
func RepoKeyForRepoRef(ref forge.RepoRef) string {
	return buildkitcache.RepoKeyForRepoRef(ref)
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

// BackendURL returns the Service Portal BackendUrl (http://<service>.<namespace>.svc:<port>)
// for repoKey and mode, or "" if repoKey is empty.
func BackendURL(repoKey string, namespace string, mode AccessMode) string {
	host := ServiceHost(repoKey, namespace)
	if host == "" {
		return ""
	}
	return fmt.Sprintf("http://%s:%d", host, mode.Port())
}

// AccessModeForRun determines the server-side registry access mode for a sandbox belonging to run.
// Pull request candidate Runs receive AccessModePullRequestPrebuild for prebuild sandboxes and
// AccessModeReadOnly for task/taskSet sandboxes. Baseline, branch, and manual Runs receive
// AccessModeReadWrite.
func AccessModeForRun(run *v1alpha1.Run, isPrebuild bool) AccessMode {
	if buildkitcache.IsPullRequestCandidateRun(run) {
		if isPrebuild {
			return AccessModePullRequestPrebuild
		}
		return AccessModeReadOnly
	}
	return AccessModeReadWrite
}
