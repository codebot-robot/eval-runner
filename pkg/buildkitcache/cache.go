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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"net/url"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Mode controls whether a prebuild sandbox reads and/or writes BuildKit layer
// cache entries in the in-cluster OCI registry.
type Mode string

const (
	// ModeOff disables BuildKit registry cache injection for a prebuild sandbox.
	ModeOff Mode = "off"

	// ModeReadOnly permits importing cached layers from the repository's shared
	// baseline cache without exporting new cache layers back to it.
	ModeReadOnly Mode = "read-only"

	// ModeReadWrite permits both importing cached layers and exporting full
	// multi-stage (mode=max) cache manifests back to the repository's shared cache.
	ModeReadWrite Mode = "read-write"
)

const (
	// ConfigMapName is the name of the managed ConfigMap in the sandbox namespace
	// storing BuildKit prebuild bootstrap assets (daemon.json and build-image.sh).
	ConfigMapName = "eval-runner-buildkit-bootstrap"

	// DefaultSandboxNamespace is the fallback namespace when none is provided.
	DefaultSandboxNamespace = "eval-runner-sandbox"

	// VolumeName is the pod volume name used to mount the BuildKit bootstrap ConfigMap.
	VolumeName = "buildkit-bootstrap"

	// MountPath is the read-only mount path in prebuild sandboxes for BuildKit helpers.
	MountPath = "/etc/eval-runner/buildkit"

	// DockerDaemonConfigKey is the ConfigMap key for the Docker daemon configuration
	// enabling the containerd image store on prebuild DinD sidecars.
	DockerDaemonConfigKey = "daemon.json"

	// DockerDaemonConfigMountPath is the mount path of daemon.json inside the DinD sidecar.
	DockerDaemonConfigMountPath = "/etc/docker/daemon.json"

	// BuildImageScriptKey is the ConfigMap key for the POSIX sh BuildKit build helper.
	BuildImageScriptKey = "build-image.sh"

	// BuildImageScriptPath is the in-sandbox path to build-image.sh.
	BuildImageScriptPath = MountPath + "/" + BuildImageScriptKey

	// CacheRepositoryPrefix is the top-level OCI repository prefix reserved in
	// registry-service-portal for BuildKit layer cache manifests.
	CacheRepositoryPrefix = "buildkit-cache"

	// DefaultCacheTag is the default cache tag used when a prebuild does not
	// specify a per-image --cache-key.
	DefaultCacheTag = "latest"

	// AnnotationBuildKitCacheMode optionally overrides the default BuildKit cache
	// access mode ("off", "read-only", or "read-write") for an individual Run's prebuilds.
	AnnotationBuildKitCacheMode = "evalrunner.gke-labs.dev/buildkit-cache-mode"

	// DockerBuildKitEnvironmentVariable enables BuildKit in Docker CLI builds.
	DockerBuildKitEnvironmentVariable = "DOCKER_BUILDKIT"

	// EvalBuildKitCacheRepoEnvironmentVariable is the repo- and prebuild-namespaced
	// OCI cache repository (without tag) injected into prebuild sandboxes.
	EvalBuildKitCacheRepoEnvironmentVariable = "EVAL_BUILDKIT_CACHE_REPO"

	// EvalBuildKitCacheModeEnvironmentVariable is the effective BuildKit cache mode
	// ("read-only" or "read-write") injected into prebuild sandboxes.
	EvalBuildKitCacheModeEnvironmentVariable = "EVAL_BUILDKIT_CACHE_MODE"

	// EvalBuildKitCacheRefEnvironmentVariable is the default BuildKit cache image
	// reference (<repo>:latest) injected into prebuild sandboxes.
	EvalBuildKitCacheRefEnvironmentVariable = "EVAL_BUILDKIT_CACHE_REF"

	// EvalBuildKitCacheFromEnvironmentVariable is a ready-to-use BuildKit --cache-from
	// specification pointing at the default cache reference.
	EvalBuildKitCacheFromEnvironmentVariable = "EVAL_BUILDKIT_CACHE_FROM"

	// EvalBuildKitCacheToEnvironmentVariable is a ready-to-use BuildKit --cache-to
	// specification (mode=max,ignore-error=true) injected only in read-write mode.
	EvalBuildKitCacheToEnvironmentVariable = "EVAL_BUILDKIT_CACHE_TO"

	// EvalBuildKitBuildScriptEnvironmentVariable points at the mounted build-image.sh helper.
	EvalBuildKitBuildScriptEnvironmentVariable = "EVAL_BUILDKIT_BUILD_SCRIPT"

	maxRepoKeyLength = 64
)

const dockerDaemonConfigJSON = `{
  "features": {
    "containerd-snapshotter": true
  }
}
`

const buildImageScript = `#!/bin/sh
set -eu

usage() {
  cat <<'EOF'
Usage: build-image.sh [--cache-key <tag>] [--no-cache-export] [--] <docker buildx build args...>

Builds a container image with BuildKit registry layer caching configured by eval-runner.
Reads EVAL_BUILDKIT_CACHE_REPO and EVAL_BUILDKIT_CACHE_MODE from the environment.
EOF
}

cache_key="latest"
export_cache="true"

while [ "$#" -gt 0 ]; do
  case "$1" in
    --cache-key)
      if [ "$#" -lt 2 ]; then
        echo "build-image.sh: --cache-key requires a value" >&2
        exit 2
      fi
      cache_key="$2"
      shift 2
      ;;
    --cache-key=*)
      cache_key="${1#--cache-key=}"
      shift
      ;;
    --no-cache-export)
      export_cache="false"
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    --)
      shift
      break
      ;;
    *)
      break
      ;;
  esac
done

if [ "$#" -eq 0 ]; then
  echo "build-image.sh: missing docker build arguments" >&2
  usage >&2
  exit 2
fi

case "$cache_key" in
  ""|.*|-*|*[!A-Za-z0-9._-]*)
    echo "build-image.sh: invalid --cache-key '$cache_key' (must match [A-Za-z0-9_][A-Za-z0-9._-]*)" >&2
    exit 2
    ;;
esac

if [ "${#cache_key}" -gt 128 ]; then
  echo "build-image.sh: invalid --cache-key '$cache_key' (max length 128)" >&2
  exit 2
fi

export DOCKER_BUILDKIT=1

cache_repo="${EVAL_BUILDKIT_CACHE_REPO:-}"
cache_mode="${EVAL_BUILDKIT_CACHE_MODE:-}"

if ! docker buildx version >/dev/null 2>&1; then
  echo "build-image.sh: docker buildx unavailable; falling back to docker build without registry cache" >&2
  exec docker build "$@"
fi

if [ -n "$cache_repo" ] && [ "$cache_mode" != "off" ]; then
  cache_ref="${cache_repo}:${cache_key}"
  if [ "$cache_mode" = "read-write" ] && [ "$export_cache" = "true" ]; then
    exec docker buildx build --cache-from "type=registry,ref=${cache_ref}" --cache-to "type=registry,ref=${cache_ref},mode=max,ignore-error=true" "$@"
  fi
  exec docker buildx build --cache-from "type=registry,ref=${cache_ref}" "$@"
fi

exec docker buildx build "$@"
`

// Scope describes the resolved BuildKit registry cache repository and access mode
// for a single prebuild sandbox.
type Scope struct {
	// Repository is the repo- and prebuild-namespaced OCI cache repository without tag.
	Repository string

	// Mode is the effective access mode (ModeReadOnly or ModeReadWrite when enabled).
	Mode Mode
}

// IsEnabled reports whether registry-backed BuildKit caching is active for this scope.
func (scope Scope) IsEnabled() bool {
	return strings.TrimSpace(scope.Repository) != "" &&
		(scope.Mode == ModeReadOnly || scope.Mode == ModeReadWrite)
}

// DefaultRef returns the default BuildKit cache reference (<Repository>:latest).
func (scope Scope) DefaultRef() string {
	if !scope.IsEnabled() {
		return ""
	}
	return scope.Repository + ":" + DefaultCacheTag
}

// CacheFrom returns the ready-to-pass BuildKit --cache-from specification for the default tag.
func (scope Scope) CacheFrom() string {
	defaultRef := scope.DefaultRef()
	if defaultRef == "" {
		return ""
	}
	return "type=registry,ref=" + defaultRef
}

// CacheTo returns the ready-to-pass BuildKit --cache-to specification for the default tag
// when Mode is ModeReadWrite, or an empty string in read-only or disabled scopes.
func (scope Scope) CacheTo() string {
	if scope.Mode != ModeReadWrite {
		return ""
	}
	defaultRef := scope.DefaultRef()
	if defaultRef == "" {
		return ""
	}
	return "type=registry,ref=" + defaultRef + ",mode=max,ignore-error=true"
}

// EnvironmentVariables returns the BuildKit cache environment variables injected
// into the prebuild sandbox container when this scope is enabled.
func (scope Scope) EnvironmentVariables() []corev1.EnvVar {
	if !scope.IsEnabled() {
		return nil
	}
	variables := []corev1.EnvVar{
		{
			Name:  DockerBuildKitEnvironmentVariable,
			Value: "1",
		},
		{
			Name:  EvalBuildKitCacheRepoEnvironmentVariable,
			Value: scope.Repository,
		},
		{
			Name:  EvalBuildKitCacheModeEnvironmentVariable,
			Value: string(scope.Mode),
		},
		{
			Name:  EvalBuildKitCacheRefEnvironmentVariable,
			Value: scope.DefaultRef(),
		},
		{
			Name:  EvalBuildKitCacheFromEnvironmentVariable,
			Value: scope.CacheFrom(),
		},
	}
	if cacheTo := scope.CacheTo(); cacheTo != "" {
		variables = append(variables, corev1.EnvVar{
			Name:  EvalBuildKitCacheToEnvironmentVariable,
			Value: cacheTo,
		})
	}
	variables = append(variables, corev1.EnvVar{
		Name:  EvalBuildKitBuildScriptEnvironmentVariable,
		Value: BuildImageScriptPath,
	})
	return variables
}

// ParseMode parses a BuildKit cache mode string ("off", "read-only", "read-write").
func ParseMode(raw string) (Mode, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case string(ModeOff):
		return ModeOff, nil
	case string(ModeReadOnly):
		return ModeReadOnly, nil
	case string(ModeReadWrite):
		return ModeReadWrite, nil
	default:
		return "", fmt.Errorf("invalid buildkit cache mode %q (expected %q, %q, or %q)", raw, ModeOff, ModeReadOnly, ModeReadWrite)
	}
}

// DefaultModeForRun returns the default BuildKit cache access mode for run:
// pull request candidate Runs default to ModeReadOnly so untrusted PRs can consume
// the target repository's baseline cache without poisoning it, while baseline,
// branch, and manual Runs default to ModeReadWrite.
func DefaultModeForRun(run *v1alpha1.Run) Mode {
	if run == nil {
		return ModeOff
	}
	if strings.TrimSpace(run.Labels[consumer.LabelPR]) != "" && strings.TrimSpace(run.Labels[consumer.LabelBranch]) == "" {
		return ModeReadOnly
	}
	return ModeReadWrite
}

// ResolveMode resolves the effective BuildKit cache mode for run, applying an
// optional AnnotationBuildKitCacheMode override and falling back to DefaultModeForRun
// if the annotation is unset or invalid.
func ResolveMode(run *v1alpha1.Run, logger logr.Logger) Mode {
	fallback := DefaultModeForRun(run)
	if run == nil || len(run.Annotations) == 0 {
		return fallback
	}
	rawOverride := strings.TrimSpace(run.Annotations[AnnotationBuildKitCacheMode])
	if rawOverride == "" {
		return fallback
	}
	parsed, err := ParseMode(rawOverride)
	if err != nil {
		if logger.GetSink() != nil {
			logger.Info("buildkitcache: invalid mode annotation; falling back to default mode",
				"annotation", AnnotationBuildKitCacheMode,
				"value", rawOverride,
				"fallbackMode", string(fallback),
				"run", run.Name,
				"error", err.Error(),
			)
		}
		return fallback
	}
	return parsed
}

// RepoKey returns a deterministic, OCI-repository-safe namespace slug for the
// target repository of run so caches from different repositories are isolated and
// fork pull request Runs resolve to their target upstream repository's cache key.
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
	if rawIdentifier == "" {
		return ""
	}
	return sanitizeOCIComponent(rawIdentifier, maxRepoKeyLength)
}

// ResolveScope computes the BuildKit registry cache Scope for a prebuild sandbox.
// Returns a disabled Scope if registryHost, repo key, or prebuildName is empty,
// or if the effective mode is ModeOff.
func ResolveScope(registryHost string, run *v1alpha1.Run, prebuildName string, logger logr.Logger) Scope {
	host := strings.TrimRight(strings.TrimSpace(registryHost), "/")
	if host == "" {
		return Scope{Mode: ModeOff}
	}
	mode := ResolveMode(run, logger)
	if mode == ModeOff {
		return Scope{Mode: ModeOff}
	}
	repoKey := RepoKey(run)
	if repoKey == "" {
		return Scope{Mode: ModeOff}
	}
	cleanPrebuild := sanitizeOCIComponent(strings.TrimSpace(prebuildName), maxRepoKeyLength)
	if cleanPrebuild == "" {
		return Scope{Mode: ModeOff}
	}
	return Scope{
		Repository: fmt.Sprintf("%s/%s/%s/%s", host, CacheRepositoryPrefix, repoKey, cleanPrebuild),
		Mode:       mode,
	}
}

// DockerDaemonConfigJSON returns the daemon.json mounted into prebuild DinD
// sidecars to enable the containerd image store required for registry mode=max caching.
func DockerDaemonConfigJSON() string {
	return dockerDaemonConfigJSON
}

// BuildImageScript returns the POSIX sh helper mounted into prebuild sandboxes
// to wrap docker buildx build with repo-scoped BuildKit registry cache flags.
func BuildImageScript() string {
	return buildImageScript
}

// ConfigMap builds the desired eval-runner-buildkit-bootstrap ConfigMap in namespace.
func ConfigMap(namespace string) *corev1.ConfigMap {
	if namespace == "" {
		namespace = DefaultSandboxNamespace
	}
	return &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConfigMapName,
			Namespace: namespace,
		},
		Data: map[string]string{
			DockerDaemonConfigKey: dockerDaemonConfigJSON,
			BuildImageScriptKey:   buildImageScript,
		},
	}
}

// EnsureConfigMap idempotently creates or updates the eval-runner-buildkit-bootstrap
// ConfigMap in namespace.
func EnsureConfigMap(ctx context.Context, kubeClient client.Client, namespace string) error {
	desired := ConfigMap(namespace)
	key := types.NamespacedName{
		Namespace: desired.Namespace,
		Name:      desired.Name,
	}

	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var existing corev1.ConfigMap
		err := kubeClient.Get(ctx, key, &existing)
		if apierrors.IsNotFound(err) {
			createError := kubeClient.Create(ctx, desired.DeepCopy())
			if createError == nil {
				return nil
			}
			if !apierrors.IsAlreadyExists(createError) {
				return fmt.Errorf("create buildkit bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, createError)
			}
			if getError := kubeClient.Get(ctx, key, &existing); getError != nil {
				return fmt.Errorf("re-read buildkit bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, getError)
			}
		} else if err != nil {
			return fmt.Errorf("read buildkit bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, err)
		}

		if maps.Equal(existing.Data, desired.Data) {
			return nil
		}

		existing.Data = maps.Clone(desired.Data)
		if err := kubeClient.Update(ctx, &existing); err != nil {
			return fmt.Errorf("update buildkit bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, err)
		}
		return nil
	})
}

func normalizeRepoURLIdentifier(rawURL string) string {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return ""
	}

	var host string
	var repoPath string
	if strings.Contains(trimmed, "://") {
		parsed, err := url.Parse(trimmed)
		if err != nil {
			return trimmed
		}
		host = parsed.Hostname()
		repoPath = parsed.Path
	} else if atIndex := strings.Index(trimmed, "@"); atIndex >= 0 {
		remainder := trimmed[atIndex+1:]
		if colonIndex := strings.Index(remainder, ":"); colonIndex > 0 {
			host = remainder[:colonIndex]
			repoPath = remainder[colonIndex+1:]
		} else {
			repoPath = trimmed
		}
	} else {
		repoPath = trimmed
	}

	repoPath = strings.Trim(repoPath, "/")
	if len(repoPath) >= 4 && strings.EqualFold(repoPath[len(repoPath)-4:], ".git") {
		repoPath = repoPath[:len(repoPath)-4]
	}
	repoPath = strings.Trim(repoPath, "/")
	if repoPath == "" {
		return ""
	}

	identifier := repoPath
	if host != "" && !strings.EqualFold(host, "github.com") {
		identifier = host + "/" + repoPath
	}
	return consumer.SanitizeLabelValue(identifier)
}

func sanitizeOCIComponent(raw string, maxLength int) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	if lower == "" {
		return ""
	}
	if len(lower) <= maxLength && isValidOCIComponent(lower) {
		return lower
	}

	sum := sha256.Sum256([]byte(lower))
	suffix := hex.EncodeToString(sum[:4])

	var builder strings.Builder
	lastWasDash := true
	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			builder.WriteByte(ch)
			lastWasDash = false
		} else if !lastWasDash {
			builder.WriteByte('-')
			lastWasDash = true
		}
	}
	prefix := strings.Trim(builder.String(), "-")
	maxPrefixLength := maxLength - len(suffix) - 1
	if maxPrefixLength < 0 {
		maxPrefixLength = 0
	}
	if len(prefix) > maxPrefixLength {
		prefix = strings.TrimRight(prefix[:maxPrefixLength], "-")
	}
	if prefix == "" {
		return "repo-" + suffix
	}
	return prefix + "-" + suffix
}

func isValidOCIComponent(value string) bool {
	if value == "" {
		return false
	}
	previousWasSeparator := true
	previousSeparator := byte(0)
	for i := 0; i < len(value); i++ {
		ch := value[i]
		isAlphanumeric := (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9')
		if isAlphanumeric {
			previousWasSeparator = false
			previousSeparator = 0
			continue
		}
		if ch != '-' && ch != '_' && ch != '.' {
			return false
		}
		if i == 0 || i == len(value)-1 {
			return false
		}
		if previousWasSeparator {
			// OCI allows consecutive hyphens, but disallow consecutive dots/underscores or mixed separators.
			if ch != '-' || previousSeparator != '-' {
				return false
			}
		}
		previousWasSeparator = true
		previousSeparator = ch
	}
	return true
}
