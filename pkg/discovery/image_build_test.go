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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func manifestImage(name, contextPath string) v1alpha1.ManifestImage {
	return v1alpha1.ManifestImage{
		Name: name,
		ManifestImageBuild: v1alpha1.ManifestImageBuild{
			Context: contextPath,
		},
	}
}

func TestValidateManifest_Images(t *testing.T) {
	t.Run("valid manifest with optional image fields and double-dot segment", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Images: []v1alpha1.ManifestImage{
				{
					Name: "support-agent-env:v12",
					ManifestImageBuild: v1alpha1.ManifestImageBuild{
						Context:        ".",
						Dockerfile:     "v1..v2/Dockerfile.eval",
						Target:         "runtime",
						Platform:       "linux/amd64",
						BuildArgs:      map[string]string{"BASE_TAG": "3.12"},
						TimeoutSeconds: 900,
					},
				},
			},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "triage/a",
					Spec:      "eval.py@a",
					Image:     "support-agent-env:v12",
					Images:    []string{"support-agent-env:v12"},
					Command:   []string{"run-eval"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				},
			},
		}
		if err := ValidateManifest(manifest); err != nil {
			t.Fatalf("ValidateManifest failed: %v", err)
		}
	})

	t.Run("valid per-eval and per-evalSet imageBuild inheritance and scoped imageBuilds", func(t *testing.T) {
		rawManifest := `{
  "images": [
    {"name": "shared-base", "context": "docker/base"}
  ],
  "evals": [
    {
      "id": "tb/regex-log",
      "spec": "tb/regex-log",
      "imageBuild": {
        "context": "tasks/regex-log/environment",
        "dockerfile": "Dockerfile",
        "platform": "linux/amd64",
        "buildArgs": {"PYTHON_VERSION": "3.12"},
        "timeoutSeconds": 900
      },
      "images": ["helper"],
      "imageBuilds": [
        {"name": "helper", "context": "tasks/regex-log/helper"}
      ],
      "command": ["bash", "run.sh"],
      "resources": [{"type": "sandbox"}]
    }
  ],
  "evalSets": [
    {
      "name": "django-suite",
      "imageBuild": {"context": "envs/django", "dockerfile": "Dockerfile"},
      "imageBuilds": [
        {"name": "db-mock", "context": "envs/django/db"}
      ],
      "images": ["db-mock", "shared-base"],
      "setupCommand": ["./setup.sh"],
      "resetCommand": ["./reset.sh"],
      "resources": [{"type": "sandbox"}],
      "evals": [
        {"id": "django/inherited", "spec": "django/inherited", "command": ["pytest", "test_1.py"]},
        {"id": "django/prebuilt-override", "spec": "django/prebuilt-override", "image": "python:3.12-slim", "command": ["pytest", "test_2.py"]},
        {"id": "django/custom-build-override", "spec": "django/custom-build-override", "imageBuild": {"context": "envs/django-custom"}, "command": ["pytest", "test_3.py"]}
      ]
    }
  ]
}`
		manifest, err := ParseManifest([]byte(rawManifest))
		if err != nil {
			t.Fatalf("ParseManifest failed: %v", err)
		}
		if err := ValidateManifest(manifest); err != nil {
			t.Fatalf("ValidateManifest failed: %v", err)
		}

		evalByID := make(map[string]v1alpha1.ManifestEval, len(manifest.Evals))
		for _, eval := range manifest.Evals {
			evalByID[eval.ID] = eval
		}
		if inherited := evalByID["django/inherited"]; inherited.Image != "" || inherited.ImageBuild == nil || inherited.ImageBuild.Context != "envs/django" {
			t.Errorf("django/inherited = (image=%q, imageBuild=%+v), want inherited envs/django", inherited.Image, inherited.ImageBuild)
		}
		if prebuilt := evalByID["django/prebuilt-override"]; prebuilt.Image != "python:3.12-slim" || prebuilt.ImageBuild != nil {
			t.Errorf("django/prebuilt-override = (image=%q, imageBuild=%+v), want prebuilt override", prebuilt.Image, prebuilt.ImageBuild)
		}
		if custom := evalByID["django/custom-build-override"]; custom.Image != "" || custom.ImageBuild == nil || custom.ImageBuild.Context != "envs/django-custom" {
			t.Errorf("django/custom-build-override = (image=%q, imageBuild=%+v), want envs/django-custom override", custom.Image, custom.ImageBuild)
		}
	})

	invalidCases := []struct {
		name     string
		manifest *v1alpha1.Manifest
		wantErr  string
	}{
		{
			name:     "empty image name",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{manifestImage("", "hack/env")}},
			wantErr:  "empty name",
		},
		{
			name: "duplicate image name",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{
				manifestImage("env:v1", "a"),
				manifestImage("env:v1", "b"),
			}},
			wantErr: "duplicate image name",
		},
		{
			name:     "context traversal",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{manifestImage("env:v1", "../outside")}},
			wantErr:  "must not contain '..' path segments",
		},
		{
			name:     "context leading dash",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{manifestImage("env:v1", "-context")}},
			wantErr:  "must not start with '-'",
		},
		{
			name:     "context control character",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{manifestImage("env:v1", "hack"+string([]byte{0x0a})+"env")}},
			wantErr:  "must not contain control characters",
		},
		{
			name: "dockerfile traversal",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{
				Name:               "env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: ".", Dockerfile: "a/../Dockerfile"},
			}}},
			wantErr: "must not contain '..' path segments",
		},
		{
			name: "dockerfile leading dash",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{
				Name:               "env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: ".", Dockerfile: "-Dockerfile"},
			}}},
			wantErr: "must not start with '-'",
		},
		{
			name: "dockerfile trailing whitespace",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{
				Name:               "env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: ".", Dockerfile: "Dockerfile "},
			}}},
			wantErr: "without leading or trailing whitespace",
		},
		{
			name: "invalid target",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{
				Name:               "env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: ".", Target: "--privileged"},
			}}},
			wantErr: "invalid target",
		},
		{
			name: "invalid platform",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{
				Name:               "env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: ".", Platform: "--bad"},
			}}},
			wantErr: "invalid platform",
		},
		{
			name: "invalid buildArg key",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{
				Name:               "env:v1",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: ".", BuildArgs: map[string]string{"BAD-KEY": "1"}},
			}}},
			wantErr: "invalid buildArg key",
		},
		{
			name: "eval sets both image and imageBuild",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{{
					ID:         "eval-1",
					Spec:       "eval.py@1",
					Image:      "python:3.12",
					ImageBuild: &v1alpha1.ManifestImageBuild{Context: "hack/env"},
					Command:    []string{"pytest"},
					Resources:  []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				}},
			},
			wantErr: "specifies both image and imageBuild",
		},
		{
			name: "evalSet sets both image and imageBuild",
			manifest: &v1alpha1.Manifest{
				EvalSets: []v1alpha1.ManifestEvalSet{{
					Name:       "set-a",
					Image:      "python:3.12",
					ImageBuild: &v1alpha1.ManifestImageBuild{Context: "hack/env"},
					Evals:      []v1alpha1.ManifestEval{{ID: "eval-1", Spec: "eval.py@1", Command: []string{"pytest"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}}},
				}},
			},
			wantErr: "specifies both image and imageBuild",
		},
		{
			name: "eval imageBuild leading dash context",
			manifest: &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{{
					ID:         "eval-1",
					Spec:       "eval.py@1",
					ImageBuild: &v1alpha1.ManifestImageBuild{Context: "-bad"},
					Command:    []string{"pytest"},
					Resources:  []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				}},
			},
			wantErr: "must not start with '-'",
		},
		{
			name: "eval references undefined image",
			manifest: &v1alpha1.Manifest{
				Images: []v1alpha1.ManifestImage{manifestImage("env:v1", "env")},
				Evals:  []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1", Images: []string{"missing:v1"}}},
			},
			wantErr: "undefined image",
		},
		{
			name: "evalSet references undefined image",
			manifest: &v1alpha1.Manifest{
				Images: []v1alpha1.ManifestImage{manifestImage("env:v1", "env")},
				EvalSets: []v1alpha1.ManifestEvalSet{{
					Name:   "set-a",
					Images: []string{"missing:v1"},
					Evals:  []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1"}},
				}},
			},
			wantErr: "undefined image",
		},
	}

	for _, testCase := range invalidCases {
		t.Run(testCase.name, func(t *testing.T) {
			err := ValidateManifest(testCase.manifest)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", testCase.wantErr)
			}
			if !strings.Contains(err.Error(), testCase.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), testCase.wantErr)
			}
		})
	}
}

func TestImageBuildSpecFingerprint(t *testing.T) {
	specA := v1alpha1.ManifestImageBuild{
		Context:        "./tasks/a/env",
		Dockerfile:     "Dockerfile",
		Target:         "runtime",
		Platform:       "linux/amd64",
		BuildArgs:      map[string]string{"B": "2", "A": "1"},
		TimeoutSeconds: 300,
	}
	specSameDifferentTimeout := v1alpha1.ManifestImageBuild{
		Context:        "tasks/a/env",
		Dockerfile:     "./Dockerfile",
		Target:         "runtime",
		Platform:       "linux/amd64",
		BuildArgs:      map[string]string{"A": "1", "B": "2"},
		TimeoutSeconds: 1200,
	}
	specDifferentArg := v1alpha1.ManifestImageBuild{
		Context:    "tasks/a/env",
		Dockerfile: "Dockerfile",
		Target:     "runtime",
		Platform:   "linux/amd64",
		BuildArgs:  map[string]string{"A": "1", "B": "3"},
	}

	fingerprintA := ImageBuildSpecFingerprint(specA)
	if len(fingerprintA) != 12 {
		t.Fatalf("len(fingerprintA) = %d, want 12", len(fingerprintA))
	}
	if fingerprintB := ImageBuildSpecFingerprint(specSameDifferentTimeout); fingerprintA != fingerprintB {
		t.Errorf("equivalent specs produced different fingerprints: %q vs %q", fingerprintA, fingerprintB)
	}
	if fingerprintC := ImageBuildSpecFingerprint(specDifferentArg); fingerprintA == fingerprintC {
		t.Errorf("different specs produced identical fingerprint %q", fingerprintA)
	}
}

func TestBuildImageBuildCommand_BuildKitCachingAndSymlinkContainment(t *testing.T) {
	rawRepoDir := t.TempDir()
	repoDir, err := filepath.EvalSymlinks(rawRepoDir)
	if err != nil {
		t.Fatalf("eval symlinks: %v", err)
	}
	contextDir := filepath.Join(repoDir, "hack", "env")
	if err := os.MkdirAll(contextDir, 0755); err != nil {
		t.Fatalf("mkdir context: %v", err)
	}
	if err := os.WriteFile(filepath.Join(contextDir, "Dockerfile"), []byte("FROM alpine:3.20"), 0644); err != nil {
		t.Fatalf("write Dockerfile: %v", err)
	}
	if err := os.WriteFile(filepath.Join(contextDir, "Dockerfile.dev"), []byte("FROM alpine:3.20"), 0644); err != nil {
		t.Fatalf("write Dockerfile.dev: %v", err)
	}

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "secret.key")
	if err := os.WriteFile(outsideFile, []byte("secret"), 0600); err != nil {
		t.Fatalf("write outside file: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(repoDir, "escaped-dockerfile")); err != nil {
		t.Fatalf("symlink escaped dockerfile: %v", err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(repoDir, "escaped-context")); err != nil {
		t.Fatalf("symlink escaped context: %v", err)
	}

	binDir := t.TempDir()
	dockerLogPath := filepath.Join(binDir, "docker.log")
	stubDocker := `#!/bin/sh
echo "$*" >> "$STUB_DOCKER_LOG"
exit 0
`
	if err := os.WriteFile(filepath.Join(binDir, "docker"), []byte(stubDocker), 0755); err != nil {
		t.Fatalf("write stub docker: %v", err)
	}

	runScript := func(buildSpec v1alpha1.ManifestImageBuild, targetImage string, extraEnv map[string]string) (string, string, error) {
		_ = os.Remove(dockerLogPath)
		argv := BuildImageBuildCommand(buildSpec, targetImage)
		cmd := exec.Command(argv[0], argv[1:]...)
		cmd.Dir = repoDir
		cmd.Env = append(os.Environ(),
			"PATH="+binDir+":"+os.Getenv("PATH"),
			"STUB_DOCKER_LOG="+dockerLogPath,
		)
		for key, value := range extraEnv {
			cmd.Env = append(cmd.Env, key+"="+value)
		}
		output, runErr := cmd.CombinedOutput()
		logBytes, _ := os.ReadFile(dockerLogPath)
		return string(output), string(logBytes), runErr
	}

	buildSpec := v1alpha1.ManifestImageBuild{
		Context:    "hack/env",
		Dockerfile: "Dockerfile.dev",
		Target:     "runtime",
		Platform:   "linux/amd64",
		BuildArgs:  map[string]string{"Z_ARG": "two words", "A_ARG": "one"},
	}
	targetImage := "registry.local.svc/eval-images/repo/env:abc1234"

	// 1. read-write BuildKit cache emits both --cache-from and mode=max --cache-to, and resolves context-relative Dockerfile.
	output, dockerLog, err := runScript(buildSpec, targetImage, map[string]string{
		"EVAL_BUILDKIT_CACHE_REPO": "registry.local.svc/buildkit-cache/repo/image-env",
		"EVAL_BUILDKIT_CACHE_MODE": "read-write",
	})
	if err != nil {
		t.Fatalf("build script failed: %v (output=%s)", err, output)
	}
	wantInvocation := "buildx build --build-arg A_ARG=one --build-arg Z_ARG=two words -f " + filepath.Join(contextDir, "Dockerfile.dev") +
		" --target runtime --platform linux/amd64 --cache-from type=registry,ref=registry.local.svc/buildkit-cache/repo/image-env:cache" +
		" --cache-to type=registry,ref=registry.local.svc/buildkit-cache/repo/image-env:cache,mode=max,ignore-error=true" +
		" -t " + targetImage + " --push -- " + contextDir
	if !strings.Contains(dockerLog, wantInvocation) {
		t.Errorf("docker log = %q, want substring %q", dockerLog, wantInvocation)
	}

	// 2. read-only BuildKit cache (PR runs) emits --cache-from and omits --cache-to.
	output, readOnlyLog, err := runScript(buildSpec, targetImage, map[string]string{
		"EVAL_BUILDKIT_CACHE_REPO": "registry.local.svc/buildkit-cache/repo/image-env",
		"EVAL_BUILDKIT_CACHE_MODE": "read-only",
	})
	if err != nil {
		t.Fatalf("read-only build script failed: %v (output=%s)", err, output)
	}
	if !strings.Contains(readOnlyLog, "--cache-from") || strings.Contains(readOnlyLog, "--cache-to") {
		t.Errorf("unexpected read-only docker log: %s", readOnlyLog)
	}

	// 3. Symlink escapes and missing context fail cleanly without invoking docker buildx.
	failureCases := []struct {
		name      string
		buildSpec v1alpha1.ManifestImageBuild
		wantErr   string
	}{
		{
			name:      "missing context",
			buildSpec: v1alpha1.ManifestImageBuild{Context: "does-not-exist"},
			wantErr:   "image build context directory not found: does-not-exist",
		},
		{
			name:      "escaped context symlink",
			buildSpec: v1alpha1.ManifestImageBuild{Context: "escaped-context"},
			wantErr:   "image build context escapes repository root",
		},
		{
			name:      "escaped dockerfile symlink",
			buildSpec: v1alpha1.ManifestImageBuild{Context: "hack/env", Dockerfile: "escaped-dockerfile"},
			wantErr:   "Dockerfile escapes repository root",
		},
	}
	for _, testCase := range failureCases {
		t.Run(testCase.name, func(t *testing.T) {
			failureOutput, _, runErr := runScript(testCase.buildSpec, targetImage, nil)
			if runErr == nil {
				t.Fatalf("expected error containing %q, got nil", testCase.wantErr)
			}
			if !strings.Contains(failureOutput, testCase.wantErr) {
				t.Errorf("output = %q, want substring %q", failureOutput, testCase.wantErr)
			}
		})
	}
}

func TestBuildImageBuildGitHashCommand_RealGitRepoAndContentTags(t *testing.T) {
	rawRepoDir := t.TempDir()
	repoDir, err := filepath.EvalSymlinks(rawRepoDir)
	if err != nil {
		t.Fatalf("eval symlinks: %v", err)
	}

	runGit := func(args ...string) {
		t.Helper()
		command := exec.Command("git", args...)
		command.Dir = repoDir
		command.Env = append(os.Environ(),
			"GIT_AUTHOR_NAME=Test",
			"GIT_AUTHOR_EMAIL=test@example.com",
			"GIT_COMMITTER_NAME=Test",
			"GIT_COMMITTER_EMAIL=test@example.com",
		)
		if output, cmdErr := command.CombinedOutput(); cmdErr != nil {
			t.Fatalf("git %v failed: %v\n%s", args, cmdErr, string(output))
		}
	}

	writeRepoFile := func(relativePath, content string) {
		t.Helper()
		fullPath := filepath.Join(repoDir, relativePath)
		if mkdirErr := os.MkdirAll(filepath.Dir(fullPath), 0755); mkdirErr != nil {
			t.Fatalf("mkdir %s: %v", relativePath, mkdirErr)
		}
		if writeErr := os.WriteFile(fullPath, []byte(content), 0644); writeErr != nil {
			t.Fatalf("write %s: %v", relativePath, writeErr)
		}
	}

	runGit("init")
	writeRepoFile("Dockerfile", "FROM alpine:3.20\n")
	writeRepoFile("hack/env/Dockerfile", "FROM python:3.12-slim\nCOPY run.sh /run.sh\n")
	writeRepoFile("hack/env/run.sh", "echo v1\n")
	writeRepoFile("docker/Dockerfile.shared", "FROM python:3.12-slim\n")
	writeRepoFile("docker/Dockerfile.shared.dockerignore", "*.tmp\n")
	writeRepoFile("unrelated/readme.txt", "initial\n")
	runGit("add", ".")
	runGit("commit", "-m", "commit 1")

	outsideDir := t.TempDir()
	outsideFile := filepath.Join(outsideDir, "Dockerfile")
	if err := os.WriteFile(outsideFile, []byte("FROM scratch\n"), 0644); err != nil {
		t.Fatalf("write outside Dockerfile: %v", err)
	}
	if err := os.Symlink(outsideDir, filepath.Join(repoDir, "escaped-context")); err != nil {
		t.Fatalf("symlink escaped context: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(repoDir, "escaped-dockerfile")); err != nil {
		t.Fatalf("symlink escaped dockerfile: %v", err)
	}

	inputs := []ImageBuildContentInput{
		{Key: "env", Context: "hack/env"},
		{Key: "shared", Context: "hack/env", Dockerfile: "docker/Dockerfile.shared"},
		{Key: "root", Context: "."},
		{Key: "missing", Context: "does-not-exist"},
		{Key: "escaped-ctx", Context: "escaped-context"},
		{Key: "escaped-df", Context: "hack/env", Dockerfile: "escaped-dockerfile"},
	}

	resolveHashes := func() map[string]ImageBuildGitHashes {
		t.Helper()
		argv := BuildImageBuildGitHashCommand(inputs)
		command := exec.Command(argv[0], argv[1:]...)
		command.Dir = repoDir
		output, cmdErr := command.CombinedOutput()
		if cmdErr != nil {
			t.Fatalf("git hash script failed: %v\n%s", cmdErr, string(output))
		}
		return ParseImageBuildGitHashes(string(output), inputs)
	}

	envSpec := v1alpha1.ManifestImageBuild{
		Context:        "hack/env",
		Target:         "runtime",
		Platform:       "linux/amd64",
		BuildArgs:      map[string]string{"A": "1", "B": "2"},
		TimeoutSeconds: 600,
	}
	sharedSpec := v1alpha1.ManifestImageBuild{
		Context:    "hack/env",
		Dockerfile: "docker/Dockerfile.shared",
	}
	rootSpec := v1alpha1.ManifestImageBuild{Context: "."}

	commit1Hashes := resolveHashes()
	for _, excludedKey := range []string{"missing", "escaped-ctx", "escaped-df"} {
		if _, exists := commit1Hashes[excludedKey]; exists {
			t.Errorf("unexpected hash resolved for invalid input %q", excludedKey)
		}
	}
	envTagCommit1 := ImageBuildContentTag(envSpec, commit1Hashes["env"])
	sharedTagCommit1 := ImageBuildContentTag(sharedSpec, commit1Hashes["shared"])
	rootTagCommit1 := ImageBuildContentTag(rootSpec, commit1Hashes["root"])
	if !strings.HasPrefix(envTagCommit1, "src-") || len(envTagCommit1) != 36 {
		t.Fatalf("envTagCommit1 = %q, want src-<32-hex>", envTagCommit1)
	}
	if sharedTagCommit1 == "" || rootTagCommit1 == "" {
		t.Fatalf("expected non-empty tags for shared (%q) and root (%q)", sharedTagCommit1, rootTagCommit1)
	}

	// Commit 2: modifying an unrelated file leaves scoped context tags unchanged,
	// while changing the repo-root context tag.
	writeRepoFile("unrelated/readme.txt", "updated\n")
	runGit("add", "unrelated/readme.txt")
	runGit("commit", "-m", "commit 2 unrelated")

	commit2Hashes := resolveHashes()
	if got := ImageBuildContentTag(envSpec, commit2Hashes["env"]); got != envTagCommit1 {
		t.Errorf("unrelated commit changed env tag: got %q, want %q", got, envTagCommit1)
	}
	if got := ImageBuildContentTag(sharedSpec, commit2Hashes["shared"]); got != sharedTagCommit1 {
		t.Errorf("unrelated commit changed shared tag: got %q, want %q", got, sharedTagCommit1)
	}
	if got := ImageBuildContentTag(rootSpec, commit2Hashes["root"]); got == rootTagCommit1 {
		t.Errorf("repo-root context tag did not change after repo commit: still %q", got)
	}

	// Commit 3: modifying a file inside the build context invalidates the tag.
	writeRepoFile("hack/env/run.sh", "echo v2\n")
	runGit("add", "hack/env/run.sh")
	runGit("commit", "-m", "commit 3 context change")

	commit3Hashes := resolveHashes()
	if got := ImageBuildContentTag(envSpec, commit3Hashes["env"]); got == envTagCommit1 {
		t.Errorf("context file change did not invalidate env tag: still %q", got)
	}

	// Commit 4: modifying <dockerfile>.dockerignore invalidates the shared tag.
	sharedTagBeforeIgnore := ImageBuildContentTag(sharedSpec, commit3Hashes["shared"])
	writeRepoFile("docker/Dockerfile.shared.dockerignore", "*.tmp\n*.log\n")
	runGit("add", "docker/Dockerfile.shared.dockerignore")
	runGit("commit", "-m", "commit 4 dockerignore change")

	commit4Hashes := resolveHashes()
	if got := ImageBuildContentTag(sharedSpec, commit4Hashes["shared"]); got == sharedTagBeforeIgnore {
		t.Errorf("dockerfile.dockerignore change did not invalidate shared tag: still %q", got)
	}

	// Build options (target, platform, buildArgs) affect the tag; timeoutSeconds does not.
	sameDifferentTimeout := envSpec
	sameDifferentTimeout.TimeoutSeconds = 1800
	if got := ImageBuildContentTag(sameDifferentTimeout, commit1Hashes["env"]); got != envTagCommit1 {
		t.Errorf("timeoutSeconds changed tag: got %q, want %q", got, envTagCommit1)
	}
	differentArg := *envSpec.DeepCopy()
	differentArg.BuildArgs["B"] = "3"
	if got := ImageBuildContentTag(differentArg, commit1Hashes["env"]); got == envTagCommit1 {
		t.Errorf("buildArgs change did not invalidate tag: still %q", got)
	}
	differentTarget := envSpec
	differentTarget.Target = "builder"
	if got := ImageBuildContentTag(differentTarget, commit1Hashes["env"]); got == envTagCommit1 {
		t.Errorf("target change did not invalidate tag: still %q", got)
	}
	differentPlatform := envSpec
	differentPlatform.Platform = "linux/arm64"
	if got := ImageBuildContentTag(differentPlatform, commit1Hashes["env"]); got == envTagCommit1 {
		t.Errorf("platform change did not invalidate tag: still %q", got)
	}
}
