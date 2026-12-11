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

func TestValidateManifest_Images(t *testing.T) {
	t.Run("valid manifest with optional image fields and double-dot segment", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Images: []v1alpha1.ManifestImage{
				{
					Name:           "support-agent-env:v12",
					Context:        ".",
					Dockerfile:     "v1..v2/Dockerfile.eval",
					Target:         "runtime",
					BuildArgs:      map[string]string{"BASE_TAG": "3.12"},
					TimeoutSeconds: 900,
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

	invalidCases := []struct {
		name     string
		manifest *v1alpha1.Manifest
		wantErr  string
	}{
		{
			name:     "empty image name",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "", Context: "hack/env"}}},
			wantErr:  "empty name",
		},
		{
			name: "duplicate image name",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{
				{Name: "env:v1", Context: "a"},
				{Name: "env:v1", Context: "b"},
			}},
			wantErr: "duplicate image name",
		},
		{
			name:     "context traversal",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: "../outside"}}},
			wantErr:  "must not contain '..' path segments",
		},
		{
			name:     "context leading dash",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: "-context"}}},
			wantErr:  "must not start with '-'",
		},
		{
			name:     "dockerfile traversal",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: ".", Dockerfile: "a/../Dockerfile"}}},
			wantErr:  "must not contain '..' path segments",
		},
		{
			name:     "dockerfile leading dash",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: ".", Dockerfile: "-Dockerfile"}}},
			wantErr:  "must not start with '-'",
		},
		{
			name:     "invalid target",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: ".", Target: "--privileged"}}},
			wantErr:  "invalid target",
		},
		{
			name:     "invalid buildArg key",
			manifest: &v1alpha1.Manifest{Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: ".", BuildArgs: map[string]string{"BAD-KEY": "1"}}}},
			wantErr:  "invalid buildArg key",
		},
		{
			name: "eval references undefined image",
			manifest: &v1alpha1.Manifest{
				Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: "env"}},
				Evals:  []v1alpha1.ManifestEval{{ID: "t1", Spec: "eval.py@t1", Images: []string{"missing:v1"}}},
			},
			wantErr: "undefined image",
		},
		{
			name: "evalSet references undefined image",
			manifest: &v1alpha1.Manifest{
				Images: []v1alpha1.ManifestImage{{Name: "env:v1", Context: "env"}},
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

	runScript := func(imageSpec v1alpha1.ManifestImage, targetImage string, extraEnv map[string]string) (string, string, error) {
		_ = os.Remove(dockerLogPath)
		argv := BuildImageBuildCommand(imageSpec, targetImage)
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

	imageSpec := v1alpha1.ManifestImage{
		Name:      "env:v1",
		Context:   "hack/env",
		Target:    "runtime",
		BuildArgs: map[string]string{"Z_ARG": "two words", "A_ARG": "one"},
	}
	targetImage := "registry.local.svc/eval-images/repo/env:abc1234"

	// 1. read-write BuildKit cache emits both --cache-from and mode=max --cache-to.
	output, dockerLog, err := runScript(imageSpec, targetImage, map[string]string{
		"EVAL_BUILDKIT_CACHE_REPO": "registry.local.svc/buildkit-cache/repo/image-env",
		"EVAL_BUILDKIT_CACHE_MODE": "read-write",
	})
	if err != nil {
		t.Fatalf("build script failed: %v (output=%s)", err, output)
	}
	wantInvocation := "buildx build --build-arg A_ARG=one --build-arg Z_ARG=two words -f " + filepath.Join(contextDir, "Dockerfile") +
		" --target runtime --cache-from type=registry,ref=registry.local.svc/buildkit-cache/repo/image-env:cache" +
		" --cache-to type=registry,ref=registry.local.svc/buildkit-cache/repo/image-env:cache,mode=max,ignore-error=true" +
		" -t " + targetImage + " --push -- " + contextDir
	if !strings.Contains(dockerLog, wantInvocation) {
		t.Errorf("docker log = %q, want substring %q", dockerLog, wantInvocation)
	}

	// 2. read-only BuildKit cache (PR runs) emits --cache-from and omits --cache-to.
	output, readOnlyLog, err := runScript(imageSpec, targetImage, map[string]string{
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
		imageSpec v1alpha1.ManifestImage
		wantErr   string
	}{
		{
			name:      "missing context",
			imageSpec: v1alpha1.ManifestImage{Name: "missing:v1", Context: "does-not-exist"},
			wantErr:   "image build context directory not found: does-not-exist",
		},
		{
			name:      "escaped context symlink",
			imageSpec: v1alpha1.ManifestImage{Name: "escape-ctx:v1", Context: "escaped-context"},
			wantErr:   "image build context escapes repository root",
		},
		{
			name:      "escaped dockerfile symlink",
			imageSpec: v1alpha1.ManifestImage{Name: "escape-df:v1", Context: "hack/env", Dockerfile: "escaped-dockerfile"},
			wantErr:   "Dockerfile escapes repository root",
		},
	}
	for _, testCase := range failureCases {
		t.Run(testCase.name, func(t *testing.T) {
			failureOutput, _, runErr := runScript(testCase.imageSpec, targetImage, nil)
			if runErr == nil {
				t.Fatalf("expected error containing %q, got nil", testCase.wantErr)
			}
			if !strings.Contains(failureOutput, testCase.wantErr) {
				t.Errorf("output = %q, want substring %q", failureOutput, testCase.wantErr)
			}
		})
	}
}
