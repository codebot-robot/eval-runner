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

package buildkitcache

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"regexp"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	corev1 "k8s.io/api/core/v1"
)

// Mode controls whether a prebuild sandbox reads and/or writes BuildKit layer
// cache entries in the in-cluster OCI registry.
type Mode string

const (
	ModeReadOnly  Mode = "read-only"
	ModeReadWrite Mode = "read-write"

	CacheRepositoryPrefix = "buildkit-cache"

	DockerBuildKitEnvironmentVariable        = "DOCKER_BUILDKIT"
	EvalBuildKitCacheRepoEnvironmentVariable = "EVAL_BUILDKIT_CACHE_REPO"
	EvalBuildKitCacheModeEnvironmentVariable = "EVAL_BUILDKIT_CACHE_MODE"

	maxRepoKeyLength = 64
)

var (
	validOCIComponentPattern = regexp.MustCompile(`^[a-z0-9]+(?:(?:[._]|-+)[a-z0-9]+)*$`)
	nonAlphanumericPattern   = regexp.MustCompile(`[^a-z0-9]+`)
)

// Scope describes the resolved BuildKit registry cache repository and access mode
// for a single prebuild sandbox.
type Scope struct {
	Repository string
	Mode       Mode
}

// IsEnabled reports whether registry-backed BuildKit caching is active for this scope.
func (scope Scope) IsEnabled() bool {
	return strings.TrimSpace(scope.Repository) != "" &&
		(scope.Mode == ModeReadOnly || scope.Mode == ModeReadWrite)
}

// EnvironmentVariables returns the BuildKit cache environment variables injected
// into the prebuild sandbox container when this scope is enabled.
func (scope Scope) EnvironmentVariables() []corev1.EnvVar {
	if !scope.IsEnabled() {
		return nil
	}
	return []corev1.EnvVar{
		{Name: DockerBuildKitEnvironmentVariable, Value: "1"},
		{Name: EvalBuildKitCacheRepoEnvironmentVariable, Value: scope.Repository},
		{Name: EvalBuildKitCacheModeEnvironmentVariable, Value: string(scope.Mode)},
	}
}

// IsPullRequestCandidateRun reports whether run represents an untrusted pull request
// candidate Run (pr label set without a baseline branch label).
func IsPullRequestCandidateRun(run *v1alpha1.Run) bool {
	if run == nil {
		return false
	}
	return strings.TrimSpace(run.Labels[consumer.LabelPR]) != "" && strings.TrimSpace(run.Labels[consumer.LabelBranch]) == ""
}

// DefaultModeForRun returns ModeReadOnly for pull request candidate Runs and
// ModeReadWrite for baseline, branch, and manual Runs.
func DefaultModeForRun(run *v1alpha1.Run) Mode {
	if run == nil {
		return ""
	}
	if IsPullRequestCandidateRun(run) {
		return ModeReadOnly
	}
	return ModeReadWrite
}

// RepoKeyForRepoRef returns the canonical, OCI-repository-safe repository key for a forge.RepoRef,
// matching the key derived by RepoKey(run) for Runs targeting the same repository.
func RepoKeyForRepoRef(ref forge.RepoRef) string {
	if !ref.IsValid() {
		return ""
	}
	var rawIdentifier string
	switch {
	case strings.EqualFold(ref.Host, "github.com") || ref.Host == "":
		rawIdentifier = fmt.Sprintf("%s/%s", ref.Owner, ref.Name)
	case ref.Owner == "-":
		rawIdentifier = fmt.Sprintf("%s/%s", ref.Host, ref.Name)
	default:
		rawIdentifier = fmt.Sprintf("%s/%s/%s", ref.Host, ref.Owner, ref.Name)
	}
	return sanitizeOCIComponent(consumer.SanitizeLabelValue(rawIdentifier), maxRepoKeyLength)
}

// RepoKey returns a deterministic, OCI-repository-safe namespace slug for the
// target repository of run (resolving fork PRs to their upstream target repo).
func RepoKey(run *v1alpha1.Run) string {
	if run == nil {
		return ""
	}
	rawIdentifier := strings.TrimSpace(run.Labels[consumer.LabelTargetRepo])
	if rawIdentifier == "" {
		rawIdentifier = strings.TrimSpace(run.Labels[consumer.LabelRepo])
	}
	if rawIdentifier == "" {
		rawIdentifier = normalizeRepoURLIdentifier(run.Spec.Repo.URL)
	}
	return sanitizeOCIComponent(rawIdentifier, maxRepoKeyLength)
}

// ResolveScope computes the BuildKit registry cache Scope for a prebuild sandbox.
func ResolveScope(registryHost string, run *v1alpha1.Run, prebuildName string) Scope {
	host := strings.TrimRight(strings.TrimSpace(registryHost), "/")
	repoKey := RepoKey(run)
	cleanPrebuild := sanitizeOCIComponent(prebuildName, maxRepoKeyLength)
	if host == "" || repoKey == "" || cleanPrebuild == "" {
		return Scope{}
	}
	return Scope{
		Repository: fmt.Sprintf("%s/%s/%s/%s", host, CacheRepositoryPrefix, repoKey, cleanPrebuild),
		Mode:       DefaultModeForRun(run),
	}
}

func normalizeRepoURLIdentifier(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}
	var host, repoPath string
	if strings.Contains(trimmed, "://") {
		parsed, err := url.Parse(trimmed)
		if err != nil {
			return trimmed
		}
		host, repoPath = parsed.Hostname(), parsed.Path
	} else if _, afterAt, hasAt := strings.Cut(trimmed, "@"); hasAt {
		if sshHost, sshPath, hasColon := strings.Cut(afterAt, ":"); hasColon && sshHost != "" {
			host, repoPath = sshHost, sshPath
		} else {
			repoPath = trimmed
		}
	} else {
		repoPath = trimmed
	}

	repoPath = strings.Trim(repoPath, "/")
	if len(repoPath) >= 4 && strings.EqualFold(repoPath[len(repoPath)-4:], ".git") {
		repoPath = strings.Trim(repoPath[:len(repoPath)-4], "/")
	}
	if repoPath == "" {
		if host == "" {
			return ""
		}
		return consumer.SanitizeLabelValue(host)
	}
	if host != "" && !strings.EqualFold(host, "github.com") {
		repoPath = host + "/" + repoPath
	}
	return consumer.SanitizeLabelValue(repoPath)
}

func sanitizeOCIComponent(raw string, maxLength int) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return ""
	}
	if len(lower) <= maxLength && validOCIComponentPattern.MatchString(lower) {
		return lower
	}

	sum := sha256.Sum256([]byte(lower))
	suffix := hex.EncodeToString(sum[:4])
	prefix := strings.Trim(nonAlphanumericPattern.ReplaceAllString(lower, "-"), "-")
	maxPrefixLength := max(0, maxLength-len(suffix)-1)
	if len(prefix) > maxPrefixLength {
		prefix = strings.TrimRight(prefix[:maxPrefixLength], "-")
	}
	if prefix == "" {
		return "repo-" + suffix
	}
	return prefix + "-" + suffix
}
