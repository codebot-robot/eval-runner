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

package discovery

import (
	"crypto/sha256"
	"encoding/hex"
	"hash"
	"maps"
	"path"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

const imageBuildContentTagPrefix = "src-"

const imageBuildGitHashScript = `
set -eu

repo_root=$(pwd -P)
index=0
while [ "$#" -ge 2 ]; do
  image_context="$1"
  image_dockerfile="$2"
  shift 2
  index=$((index + 1))

  context_real=$(cd -P -- "$image_context" 2>/dev/null && pwd -P) || continue
  case "$context_real" in
    "$repo_root")
      rel_context="."
      ;;
    "$repo_root"/*)
      rel_context="${context_real#"$repo_root/"}"
      ;;
    *)
      continue
      ;;
  esac

  if [ -z "$image_dockerfile" ]; then
    dockerfile_path="${image_context}/Dockerfile"
  elif [ -f "${image_context}/${image_dockerfile}" ]; then
    dockerfile_path="${image_context}/${image_dockerfile}"
  else
    dockerfile_path="$image_dockerfile"
  fi
  if [ ! -f "$dockerfile_path" ]; then
    continue
  fi
  dockerfile_real=$(readlink -f -- "$dockerfile_path" 2>/dev/null) || continue
  case "$dockerfile_real" in
    "$repo_root"/*)
      rel_dockerfile="${dockerfile_real#"$repo_root/"}"
      ;;
    *)
      continue
      ;;
  esac

  if [ "$rel_context" = "." ]; then
    context_hash=$(git rev-parse --verify "HEAD^{tree}" 2>/dev/null) || continue
  else
    context_type=$(git cat-file -t "HEAD:${rel_context}" 2>/dev/null) || continue
    [ "$context_type" = "tree" ] || continue
    context_hash=$(git rev-parse --verify "HEAD:${rel_context}" 2>/dev/null) || continue
  fi

  dockerfile_type=$(git cat-file -t "HEAD:${rel_dockerfile}" 2>/dev/null) || continue
  [ "$dockerfile_type" = "blob" ] || continue
  dockerfile_hash=$(git rev-parse --verify "HEAD:${rel_dockerfile}" 2>/dev/null) || continue

  dockerignore_hash=""
  dockerignore_type=$(git cat-file -t "HEAD:${rel_dockerfile}.dockerignore" 2>/dev/null || true)
  if [ "$dockerignore_type" = "blob" ]; then
    dockerignore_hash=$(git rev-parse --verify "HEAD:${rel_dockerfile}.dockerignore" 2>/dev/null || true)
  fi

  printf '%s\t%s\t%s\t%s\n' "$index" "$context_hash" "$dockerfile_hash" "$dockerignore_hash"
done
`

// ImageBuildContentInput identifies a single ManifestImageBuild whose committed git
// context tree and Dockerfile blob hashes should be resolved in a checked-out repository.
type ImageBuildContentInput struct {
	Key        string
	Context    string
	Dockerfile string
}

// ImageBuildGitHashes holds the committed git object IDs for a ManifestImageBuild's
// build context tree, Dockerfile blob, and optional Dockerfile-specific .dockerignore blob.
type ImageBuildGitHashes struct {
	ContextTreeHash      string
	DockerfileBlobHash   string
	DockerignoreBlobHash string
}

const imageBuildScript = `
set -eu

target_image="$1"
image_context="$2"
image_dockerfile="$3"
image_target="$4"
image_platform="$5"
shift 5

repo_root=$(pwd -P)

if [ ! -d "$image_context" ]; then
  echo "image build context directory not found: $image_context" >&2
  exit 1
fi
context_real=$(cd -P -- "$image_context" 2>/dev/null && pwd -P) || {
  echo "image build context directory not found: $image_context" >&2
  exit 1
}
case "$context_real" in
  "$repo_root"|"$repo_root"/*) ;;
  *)
    echo "image build context escapes repository root: $image_context" >&2
    exit 1
    ;;
esac

if [ -z "$image_dockerfile" ]; then
  dockerfile_path="${image_context}/Dockerfile"
elif [ -f "${image_context}/${image_dockerfile}" ]; then
  dockerfile_path="${image_context}/${image_dockerfile}"
else
  dockerfile_path="$image_dockerfile"
fi
if [ ! -f "$dockerfile_path" ]; then
  echo "Dockerfile not found: $dockerfile_path" >&2
  exit 1
fi
dockerfile_real=$(readlink -f -- "$dockerfile_path" 2>/dev/null) || {
  echo "Dockerfile not found: $dockerfile_path" >&2
  exit 1
}
case "$dockerfile_real" in
  "$repo_root"/*) ;;
  *)
    echo "Dockerfile escapes repository root: $dockerfile_path" >&2
    exit 1
    ;;
esac
if [ ! -f "$dockerfile_real" ]; then
  echo "Dockerfile not found: $dockerfile_path" >&2
  exit 1
fi

docker_ready=0
attempt=0
while [ "$attempt" -lt 30 ]; do
  if docker info >/dev/null 2>&1; then
    docker_ready=1
    break
  fi
  attempt=$((attempt + 1))
  sleep 1
done
if [ "$docker_ready" -ne 1 ]; then
  echo "Docker daemon did not become ready within 30s" >&2
  exit 1
fi

arg_count=$#
while [ "$arg_count" -gt 0 ]; do
  build_arg="$1"
  shift
  set -- "$@" --build-arg "$build_arg"
  arg_count=$((arg_count - 1))
done

set -- "$@" -f "$dockerfile_real"
if [ -n "$image_target" ]; then
  set -- "$@" --target "$image_target"
fi
if [ -n "$image_platform" ]; then
  set -- "$@" --platform "$image_platform"
fi
if [ -n "${EVAL_BUILDKIT_CACHE_REPO:-}" ]; then
  cache_ref="${EVAL_BUILDKIT_CACHE_REPO}:cache"
  set -- "$@" --cache-from "type=registry,ref=${cache_ref}"
  if [ "${EVAL_BUILDKIT_CACHE_MODE:-}" = "read-write" ]; then
    set -- "$@" --cache-to "type=registry,ref=${cache_ref},mode=max,ignore-error=true"
  fi
fi

docker buildx build "$@" -t "$target_image" --push -- "$context_real"
`

// ImageBuildSpecFingerprint computes a deterministic 12-hex-character SHA-256 fingerprint
// over the normalized build inputs of spec (context, dockerfile, target, platform, and sorted buildArgs).
// TimeoutSeconds is excluded because it does not affect the built image content.
func ImageBuildSpecFingerprint(spec v1alpha1.ManifestImageBuild) string {
	contextPath := strings.TrimSpace(spec.Context)
	if contextPath != "" {
		contextPath = path.Clean(contextPath)
	}
	dockerfilePath := strings.TrimSpace(spec.Dockerfile)
	if dockerfilePath != "" {
		dockerfilePath = path.Clean(dockerfilePath)
	}
	target := strings.TrimSpace(spec.Target)
	platform := strings.TrimSpace(spec.Platform)

	hasher := sha256.New()
	writeHashField(hasher, "context", contextPath)
	writeHashField(hasher, "dockerfile", dockerfilePath)
	writeHashField(hasher, "target", target)
	writeHashField(hasher, "platform", platform)
	for _, key := range slices.Sorted(maps.Keys(spec.BuildArgs)) {
		writeHashField(hasher, "argKey", key)
		writeHashField(hasher, "argVal", spec.BuildArgs[key])
	}
	return hex.EncodeToString(hasher.Sum(nil)[:6])
}

func writeHashField(hasher hash.Hash, label, value string) {
	hasher.Write([]byte(label))
	hasher.Write([]byte("="))
	hasher.Write([]byte(strconv.Itoa(len(value))))
	hasher.Write([]byte(":"))
	hasher.Write([]byte(value))
	hasher.Write([]byte(";"))
}

// BuildImageBuildCommand constructs the POSIX sh argv used by a synthetic image prebuild
// to validate paths inside the repository root and run docker buildx build --push with
// BuildKit registry caching. All user-controlled parameters are passed via positional
// arguments to avoid shell interpolation.
func BuildImageBuildCommand(build v1alpha1.ManifestImageBuild, targetImage string) []string {
	argv := []string{
		"/bin/sh",
		"-c",
		imageBuildScript,
		"image-build",
		strings.TrimSpace(targetImage),
		strings.TrimSpace(build.Context),
		strings.TrimSpace(build.Dockerfile),
		strings.TrimSpace(build.Target),
		strings.TrimSpace(build.Platform),
	}
	if len(build.BuildArgs) > 0 {
		for _, key := range slices.Sorted(maps.Keys(build.BuildArgs)) {
			argv = append(argv, key+"="+build.BuildArgs[key])
		}
	}
	return argv
}

// BuildImageBuildGitHashCommand constructs a POSIX sh argv that resolves the committed
// git tree hash for each build context and blob hash for each Dockerfile (and optional
// Dockerfile-specific .dockerignore) in a single command inside the checked-out repository.
func BuildImageBuildGitHashCommand(inputs []ImageBuildContentInput) []string {
	argv := make([]string, 0, 4+len(inputs)*2)
	argv = append(argv, "/bin/sh", "-c", imageBuildGitHashScript, "image-build-hash")
	for _, input := range inputs {
		argv = append(argv, strings.TrimSpace(input.Context), strings.TrimSpace(input.Dockerfile))
	}
	return argv
}

// ParseImageBuildGitHashes parses tab-delimited stdout produced by BuildImageBuildGitHashCommand
// into a map keyed by ImageBuildContentInput.Key, skipping malformed or incomplete entries.
func ParseImageBuildGitHashes(stdout string, inputs []ImageBuildContentInput) map[string]ImageBuildGitHashes {
	if len(inputs) == 0 || strings.TrimSpace(stdout) == "" {
		return nil
	}
	results := make(map[string]ImageBuildGitHashes, len(inputs))
	for _, line := range strings.Split(stdout, "\n") {
		trimmedLine := strings.TrimRight(line, "\r")
		if trimmedLine == "" {
			continue
		}
		fields := strings.Split(trimmedLine, "\t")
		if len(fields) < 3 || len(fields) > 4 {
			continue
		}
		index, err := strconv.Atoi(fields[0])
		if err != nil || index < 1 || index > len(inputs) {
			continue
		}
		contextHash := strings.TrimSpace(fields[1])
		dockerfileHash := strings.TrimSpace(fields[2])
		dockerignoreHash := ""
		if len(fields) == 4 {
			dockerignoreHash = strings.TrimSpace(fields[3])
		}
		if !isHexDigest(contextHash) || !isHexDigest(dockerfileHash) {
			continue
		}
		if dockerignoreHash != "" && !isHexDigest(dockerignoreHash) {
			continue
		}
		key := inputs[index-1].Key
		if key == "" {
			continue
		}
		results[key] = ImageBuildGitHashes{
			ContextTreeHash:      contextHash,
			DockerfileBlobHash:   dockerfileHash,
			DockerignoreBlobHash: dockerignoreHash,
		}
	}
	if len(results) == 0 {
		return nil
	}
	return results
}

// ImageBuildContentTag computes a deterministic content-addressed OCI tag ("src-<32-hex>")
// from the resolved git tree/blob hashes and normalized build inputs (target, platform,
// and sorted buildArgs). TimeoutSeconds is excluded because it does not affect image content.
func ImageBuildContentTag(spec v1alpha1.ManifestImageBuild, hashes ImageBuildGitHashes) string {
	if !isHexDigest(hashes.ContextTreeHash) || !isHexDigest(hashes.DockerfileBlobHash) {
		return ""
	}
	if hashes.DockerignoreBlobHash != "" && !isHexDigest(hashes.DockerignoreBlobHash) {
		return ""
	}

	hasher := sha256.New()
	writeHashField(hasher, "contextTree", hashes.ContextTreeHash)
	writeHashField(hasher, "dockerfileBlob", hashes.DockerfileBlobHash)
	writeHashField(hasher, "dockerignoreBlob", hashes.DockerignoreBlobHash)
	writeHashField(hasher, "target", strings.TrimSpace(spec.Target))
	writeHashField(hasher, "platform", strings.TrimSpace(spec.Platform))
	for _, key := range slices.Sorted(maps.Keys(spec.BuildArgs)) {
		writeHashField(hasher, "argKey", key)
		writeHashField(hasher, "argVal", spec.BuildArgs[key])
	}
	return imageBuildContentTagPrefix + hex.EncodeToString(hasher.Sum(nil)[:16])
}

func isHexDigest(value string) bool {
	if len(value) < 40 || len(value) > 64 {
		return false
	}
	for i := 0; i < len(value); i++ {
		char := value[i]
		isDigit := char >= '0' && char <= '9'
		isLowerHex := char >= 'a' && char <= 'f'
		if !isDigit && !isLowerHex {
			return false
		}
	}
	return true
}
