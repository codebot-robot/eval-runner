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
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestParseMode(t *testing.T) {
	testCases := []struct {
		raw     string
		want    Mode
		wantErr bool
	}{
		{raw: "off", want: ModeOff},
		{raw: "  OFF  ", want: ModeOff},
		{raw: "read-only", want: ModeReadOnly},
		{raw: "Read-Only", want: ModeReadOnly},
		{raw: "read-write", want: ModeReadWrite},
		{raw: "READ-WRITE", want: ModeReadWrite},
		{raw: "", wantErr: true},
		{raw: "rw", wantErr: true},
		{raw: "bogus", wantErr: true},
	}

	for _, testCase := range testCases {
		got, err := ParseMode(testCase.raw)
		if testCase.wantErr {
			if err == nil {
				t.Errorf("ParseMode(%q) = %q, nil; want error", testCase.raw, got)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseMode(%q) unexpected error: %v", testCase.raw, err)
			continue
		}
		if got != testCase.want {
			t.Errorf("ParseMode(%q) = %q, want %q", testCase.raw, got, testCase.want)
		}
	}
}

func TestRepoKey(t *testing.T) {
	t.Run("normalizes GitHub URLs and target-repo labels identically", func(t *testing.T) {
		baselineRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					consumer.LabelTargetRepo: "gke-labs_kube-agents",
					consumer.LabelRepo:       "gke-labs_kube-agents",
					consumer.LabelBranch:     "main",
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"},
			},
		}
		forkPRRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{
					consumer.LabelPR:         "42",
					consumer.LabelTargetRepo: "gke-labs_kube-agents",
					consumer.LabelRepo:       "fork-user_kube-agents",
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: "https://github.com/fork-user/kube-agents.git"},
			},
		}
		manualHTTPSRun := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"},
			},
		}
		manualSSHRun := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: "git@github.com:GKE-Labs/Kube-Agents.git"},
			},
		}

		want := "gke-labs_kube-agents"
		for name, run := range map[string]*v1alpha1.Run{
			"baseline":   baselineRun,
			"forkPR":     forkPRRun,
			"manualHTTP": manualHTTPSRun,
			"manualSSH":  manualSSHRun,
		} {
			if got := RepoKey(run); got != want {
				t.Errorf("%s RepoKey() = %q, want %q", name, got, want)
			}
		}
	})

	t.Run("isolates distinct repositories and non-GitHub hosts", func(t *testing.T) {
		githubRun := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
		}
		otherRepoRun := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git"}},
		}
		gitlabRun := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://gitlab.example.com/gke-labs/kube-agents.git"}},
		}

		githubKey := RepoKey(githubRun)
		otherKey := RepoKey(otherRepoRun)
		gitlabKey := RepoKey(gitlabRun)

		if githubKey == otherKey {
			t.Errorf("expected distinct repo keys for kube-agents vs eval-runner, both got %q", githubKey)
		}
		if githubKey == gitlabKey {
			t.Errorf("expected distinct repo keys for github.com vs gitlab.example.com, both got %q", githubKey)
		}
		if gitlabKey != "gitlab.example.com_gke-labs_kube-agents" {
			t.Errorf("gitlab RepoKey() = %q, want gitlab.example.com_gke-labs_kube-agents", gitlabKey)
		}
	})

	t.Run("sanitizes unusual characters and long repo names without collisions", func(t *testing.T) {
		weirdA := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo..a.git"}},
		}
		weirdB := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo__a.git"}},
		}
		longRepo := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/very-long-organization-name-example/very-long-repository-name-exceeding-limit.git"}},
		}

		keyA := RepoKey(weirdA)
		keyB := RepoKey(weirdB)
		longKey := RepoKey(longRepo)

		if !isValidOCIComponent(keyA) || !isValidOCIComponent(keyB) || !isValidOCIComponent(longKey) {
			t.Fatalf("expected valid OCI components, got keyA=%q keyB=%q longKey=%q", keyA, keyB, longKey)
		}
		if keyA == keyB {
			t.Errorf("expected distinct sanitized keys for repo..a vs repo__a, both got %q", keyA)
		}
		if len(longKey) > maxRepoKeyLength {
			t.Errorf("expected longKey length <= %d, got %d (%q)", maxRepoKeyLength, len(longKey), longKey)
		}
	})

	t.Run("returns empty string for nil run or missing repo identity", func(t *testing.T) {
		if got := RepoKey(nil); got != "" {
			t.Errorf("RepoKey(nil) = %q, want empty", got)
		}
		if got := RepoKey(&v1alpha1.Run{}); got != "" {
			t.Errorf("RepoKey(empty) = %q, want empty", got)
		}
	})
}

func TestResolveScope(t *testing.T) {
	const registryHost = "registry-service-portal.eval-runner-service-portals.svc"

	t.Run("baseline run gets read-write scope with cache-from and cache-to", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name: "base-abc1234",
				Labels: map[string]string{
					consumer.LabelTargetRepo: "gke-labs_kube-agents",
					consumer.LabelBranch:     "main",
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"},
			},
		}

		scope := ResolveScope(registryHost, run, "kind-images", logr.Discard())
		if !scope.IsEnabled() {
			t.Fatalf("expected enabled scope, got %+v", scope)
		}
		wantRepo := registryHost + "/buildkit-cache/gke-labs_kube-agents/kind-images"
		if scope.Repository != wantRepo {
			t.Errorf("Repository = %q, want %q", scope.Repository, wantRepo)
		}
		if scope.Mode != ModeReadWrite {
			t.Errorf("Mode = %q, want %q", scope.Mode, ModeReadWrite)
		}
		if got := scope.CacheFrom(); got != "type=registry,ref="+wantRepo+":latest" {
			t.Errorf("CacheFrom() = %q", got)
		}
		if got := scope.CacheTo(); got != "type=registry,ref="+wantRepo+":latest,mode=max,ignore-error=true" {
			t.Errorf("CacheTo() = %q", got)
		}

		envMap := envSliceToMap(scope.EnvironmentVariables())
		if envMap[DockerBuildKitEnvironmentVariable] != "1" {
			t.Errorf("DOCKER_BUILDKIT = %q, want 1", envMap[DockerBuildKitEnvironmentVariable])
		}
		if envMap[EvalBuildKitCacheRepoEnvironmentVariable] != wantRepo {
			t.Errorf("EVAL_BUILDKIT_CACHE_REPO = %q, want %q", envMap[EvalBuildKitCacheRepoEnvironmentVariable], wantRepo)
		}
		if envMap[EvalBuildKitCacheModeEnvironmentVariable] != string(ModeReadWrite) {
			t.Errorf("EVAL_BUILDKIT_CACHE_MODE = %q, want %q", envMap[EvalBuildKitCacheModeEnvironmentVariable], ModeReadWrite)
		}
		if envMap[EvalBuildKitCacheRefEnvironmentVariable] != wantRepo+":latest" {
			t.Errorf("EVAL_BUILDKIT_CACHE_REF = %q, want %q", envMap[EvalBuildKitCacheRefEnvironmentVariable], wantRepo+":latest")
		}
		if envMap[EvalBuildKitCacheFromEnvironmentVariable] != scope.CacheFrom() {
			t.Errorf("EVAL_BUILDKIT_CACHE_FROM = %q, want %q", envMap[EvalBuildKitCacheFromEnvironmentVariable], scope.CacheFrom())
		}
		if envMap[EvalBuildKitCacheToEnvironmentVariable] != scope.CacheTo() {
			t.Errorf("EVAL_BUILDKIT_CACHE_TO = %q, want %q", envMap[EvalBuildKitCacheToEnvironmentVariable], scope.CacheTo())
		}
		if envMap[EvalBuildKitBuildScriptEnvironmentVariable] != BuildImageScriptPath {
			t.Errorf("EVAL_BUILDKIT_BUILD_SCRIPT = %q, want %q", envMap[EvalBuildKitBuildScriptEnvironmentVariable], BuildImageScriptPath)
		}
	})

	t.Run("PR candidate run gets read-only scope omitting EVAL_BUILDKIT_CACHE_TO", func(t *testing.T) {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name: "pr-42-def5678",
				Labels: map[string]string{
					consumer.LabelPR:         "42",
					consumer.LabelTargetRepo: "gke-labs_kube-agents",
					consumer.LabelRepo:       "fork-user_kube-agents",
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{URL: "https://github.com/fork-user/kube-agents.git"},
			},
		}

		scope := ResolveScope(registryHost, run, "kind-images", logr.Discard())
		if !scope.IsEnabled() {
			t.Fatalf("expected enabled scope, got %+v", scope)
		}
		wantRepo := registryHost + "/buildkit-cache/gke-labs_kube-agents/kind-images"
		if scope.Repository != wantRepo {
			t.Errorf("Repository = %q, want %q", scope.Repository, wantRepo)
		}
		if scope.Mode != ModeReadOnly {
			t.Errorf("Mode = %q, want %q", scope.Mode, ModeReadOnly)
		}
		if scope.CacheTo() != "" {
			t.Errorf("expected empty CacheTo in read-only mode, got %q", scope.CacheTo())
		}
		envMap := envSliceToMap(scope.EnvironmentVariables())
		if _, present := envMap[EvalBuildKitCacheToEnvironmentVariable]; present {
			t.Errorf("expected %s to be absent in read-only mode", EvalBuildKitCacheToEnvironmentVariable)
		}
		if envMap[EvalBuildKitCacheModeEnvironmentVariable] != string(ModeReadOnly) {
			t.Errorf("EVAL_BUILDKIT_CACHE_MODE = %q, want %q", envMap[EvalBuildKitCacheModeEnvironmentVariable], ModeReadOnly)
		}
	})

	t.Run("annotation override controls mode and invalid annotation falls back to default", func(t *testing.T) {
		prRunOff := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{consumer.LabelPR: "7"},
				Annotations: map[string]string{AnnotationBuildKitCacheMode: "off"},
			},
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
		}
		if scope := ResolveScope(registryHost, prRunOff, "images", logr.Discard()); scope.IsEnabled() {
			t.Errorf("expected disabled scope for mode=off, got %+v", scope)
		}

		baseRunReadOnly := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{consumer.LabelBranch: "main"},
				Annotations: map[string]string{AnnotationBuildKitCacheMode: "read-only"},
			},
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
		}
		if scope := ResolveScope(registryHost, baseRunReadOnly, "images", logr.Discard()); scope.Mode != ModeReadOnly {
			t.Errorf("expected read-only override, got %+v", scope)
		}

		prRunInvalid := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Labels:      map[string]string{consumer.LabelPR: "7"},
				Annotations: map[string]string{AnnotationBuildKitCacheMode: "invalid-value"},
			},
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
		}
		if scope := ResolveScope(registryHost, prRunInvalid, "images", logr.Discard()); scope.Mode != ModeReadOnly {
			t.Errorf("expected fallback to read-only for invalid annotation on PR run, got %+v", scope)
		}
	})

	t.Run("disabled when registryHost is empty", func(t *testing.T) {
		run := &v1alpha1.Run{
			Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
		}
		scope := ResolveScope("", run, "kind-images", logr.Discard())
		if scope.IsEnabled() {
			t.Errorf("expected disabled scope when registryHost is empty, got %+v", scope)
		}
		if env := scope.EnvironmentVariables(); len(env) != 0 {
			t.Errorf("expected no env vars when disabled, got %+v", env)
		}
	})
}

func TestDockerDaemonConfigJSON(t *testing.T) {
	var parsed struct {
		Features map[string]bool `json:"features"`
	}
	if err := json.Unmarshal([]byte(DockerDaemonConfigJSON()), &parsed); err != nil {
		t.Fatalf("failed to parse DockerDaemonConfigJSON: %v", err)
	}
	if !parsed.Features["containerd-snapshotter"] {
		t.Errorf("expected features.containerd-snapshotter=true, got %+v", parsed.Features)
	}
}

func TestBuildImageScript_SyntaxAndBehavior(t *testing.T) {
	scriptDir := t.TempDir()
	scriptPath := filepath.Join(scriptDir, BuildImageScriptKey)
	if err := os.WriteFile(scriptPath, []byte(BuildImageScript()), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}

	t.Run("passes POSIX sh syntax check", func(t *testing.T) {
		command := exec.Command("sh", "-n", scriptPath)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("sh -n failed: %v: %s", err, output)
		}
	})

	fakeBinDir := filepath.Join(scriptDir, "bin")
	if err := os.MkdirAll(fakeBinDir, 0o755); err != nil {
		t.Fatalf("mkdir fake bin: %v", err)
	}
	logFile := filepath.Join(scriptDir, "docker-args.log")
	dockerStub := filepath.Join(fakeBinDir, "docker")
	stubContent := "#!/bin/sh\n" +
		"set -eu\n" +
		"if [ \"${1:-}\" = \"buildx\" ] && [ \"${2:-}\" = \"version\" ]; then\n" +
		"  if [ \"${STUB_NO_BUILDX:-}\" = \"1\" ]; then\n" +
		"    exit 1\n" +
		"  fi\n" +
		"  echo \"github.com/docker/buildx v0.18.0\"\n" +
		"  exit 0\n" +
		"fi\n" +
		"printf 'DOCKER_BUILDKIT=%s\\n' \"${DOCKER_BUILDKIT:-}\" > \"$STUB_LOG_FILE\"\n" +
		"for arg in \"$@\"; do\n" +
		"  printf 'ARG=%s\\n' \"$arg\" >> \"$STUB_LOG_FILE\"\n" +
		"done\n"
	if err := os.WriteFile(dockerStub, []byte(stubContent), 0o755); err != nil {
		t.Fatalf("write docker stub: %v", err)
	}

	runHelper := func(t *testing.T, extraEnv []string, args ...string) (string, error) {
		t.Helper()
		_ = os.Remove(logFile)
		command := exec.Command("sh", append([]string{scriptPath}, args...)...)
		command.Env = append([]string{
			"PATH=" + fakeBinDir + ":/usr/bin:/bin",
			"STUB_LOG_FILE=" + logFile,
		}, extraEnv...)
		output, err := command.CombinedOutput()
		if err != nil {
			return string(output), err
		}
		logged, readErr := os.ReadFile(logFile)
		if readErr != nil {
			return string(output), readErr
		}
		return string(logged), nil
	}

	const cacheRepo = "registry-service-portal.eval-runner-service-portals.svc/buildkit-cache/gke-labs_kube-agents/kind-images"

	t.Run("read-write mode with custom --cache-key passes cache-from and cache-to mode=max", func(t *testing.T) {
		logged, err := runHelper(t,
			[]string{
				EvalBuildKitCacheRepoEnvironmentVariable + "=" + cacheRepo,
				EvalBuildKitCacheModeEnvironmentVariable + "=read-write",
			},
			"--cache-key", "controller",
			"-t", "registry.local/controller:sha1",
			"--build-arg", "FOO=bar baz",
			"--push",
			".",
		)
		if err != nil {
			t.Fatalf("helper failed: %v: %s", err, logged)
		}
		wantLines := []string{
			"DOCKER_BUILDKIT=1",
			"ARG=buildx",
			"ARG=build",
			"ARG=--cache-from",
			"ARG=type=registry,ref=" + cacheRepo + ":controller",
			"ARG=--cache-to",
			"ARG=type=registry,ref=" + cacheRepo + ":controller,mode=max,ignore-error=true",
			"ARG=-t",
			"ARG=registry.local/controller:sha1",
			"ARG=--build-arg",
			"ARG=FOO=bar baz",
			"ARG=--push",
			"ARG=.",
		}
		want := strings.Join(wantLines, "\n") + "\n"
		if logged != want {
			t.Errorf("docker invocation mismatch:\ngot:\n%s\nwant:\n%s", logged, want)
		}
	})

	t.Run("read-only mode omits --cache-to", func(t *testing.T) {
		logged, err := runHelper(t,
			[]string{
				EvalBuildKitCacheRepoEnvironmentVariable + "=" + cacheRepo,
				EvalBuildKitCacheModeEnvironmentVariable + "=read-only",
			},
			"--cache-key=agent",
			"-t", "registry.local/agent:sha2",
			".",
		)
		if err != nil {
			t.Fatalf("helper failed: %v: %s", err, logged)
		}
		if strings.Contains(logged, "--cache-to") {
			t.Errorf("expected no --cache-to in read-only mode, got:\n%s", logged)
		}
		if !strings.Contains(logged, "ARG=type=registry,ref="+cacheRepo+":agent\n") {
			t.Errorf("expected --cache-from for agent cache key, got:\n%s", logged)
		}
	})

	t.Run("--no-cache-export suppresses --cache-to even in read-write mode", func(t *testing.T) {
		logged, err := runHelper(t,
			[]string{
				EvalBuildKitCacheRepoEnvironmentVariable + "=" + cacheRepo,
				EvalBuildKitCacheModeEnvironmentVariable + "=read-write",
			},
			"--no-cache-export",
			"-t", "registry.local/app:sha3",
			".",
		)
		if err != nil {
			t.Fatalf("helper failed: %v: %s", err, logged)
		}
		if strings.Contains(logged, "--cache-to") {
			t.Errorf("expected no --cache-to with --no-cache-export, got:\n%s", logged)
		}
		if !strings.Contains(logged, "ARG=type=registry,ref="+cacheRepo+":latest\n") {
			t.Errorf("expected default :latest --cache-from, got:\n%s", logged)
		}
	})

	t.Run("omits cache flags when EVAL_BUILDKIT_CACHE_REPO is unset", func(t *testing.T) {
		logged, err := runHelper(t, nil, "-t", "local/app:dev", ".")
		if err != nil {
			t.Fatalf("helper failed: %v: %s", err, logged)
		}
		if strings.Contains(logged, "--cache-from") || strings.Contains(logged, "--cache-to") {
			t.Errorf("expected no cache flags when cache repo is unset, got:\n%s", logged)
		}
	})

	t.Run("falls back to docker build when docker buildx is unavailable", func(t *testing.T) {
		logged, err := runHelper(t,
			[]string{
				"STUB_NO_BUILDX=1",
				EvalBuildKitCacheRepoEnvironmentVariable + "=" + cacheRepo,
				EvalBuildKitCacheModeEnvironmentVariable + "=read-write",
			},
			"-t", "local/app:dev", ".",
		)
		if err != nil {
			t.Fatalf("helper failed: %v: %s", err, logged)
		}
		wantLines := []string{
			"DOCKER_BUILDKIT=1",
			"ARG=build",
			"ARG=-t",
			"ARG=local/app:dev",
			"ARG=.",
		}
		want := strings.Join(wantLines, "\n") + "\n"
		if logged != want {
			t.Errorf("fallback docker invocation mismatch:\ngot:\n%s\nwant:\n%s", logged, want)
		}
	})

	t.Run("rejects invalid --cache-key", func(t *testing.T) {
		_, err := runHelper(t,
			[]string{
				EvalBuildKitCacheRepoEnvironmentVariable + "=" + cacheRepo,
				EvalBuildKitCacheModeEnvironmentVariable + "=read-write",
			},
			"--cache-key", "../escape",
			".",
		)
		if err == nil {
			t.Fatal("expected error for invalid --cache-key, got nil")
		}
	})
}

func TestEnsureConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1 scheme: %v", err)
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	if err := EnsureConfigMap(t.Context(), kubeClient, "custom-sandbox"); err != nil {
		t.Fatalf("EnsureConfigMap create failed: %v", err)
	}

	var created corev1.ConfigMap
	key := types.NamespacedName{Namespace: "custom-sandbox", Name: ConfigMapName}
	if err := kubeClient.Get(t.Context(), key, &created); err != nil {
		t.Fatalf("get created configmap: %v", err)
	}
	if created.Data[DockerDaemonConfigKey] != DockerDaemonConfigJSON() {
		t.Errorf("daemon.json mismatch")
	}
	if created.Data[BuildImageScriptKey] != BuildImageScript() {
		t.Errorf("build-image.sh mismatch")
	}

	// Drift the ConfigMap and ensure reconciliation repairs it.
	created.Data[DockerDaemonConfigKey] = "{}"
	if err := kubeClient.Update(t.Context(), &created); err != nil {
		t.Fatalf("drift configmap: %v", err)
	}
	if err := EnsureConfigMap(t.Context(), kubeClient, "custom-sandbox"); err != nil {
		t.Fatalf("EnsureConfigMap repair failed: %v", err)
	}

	var repaired corev1.ConfigMap
	if err := kubeClient.Get(t.Context(), key, &repaired); err != nil {
		t.Fatalf("get repaired configmap: %v", err)
	}
	if repaired.Data[DockerDaemonConfigKey] != DockerDaemonConfigJSON() {
		t.Errorf("expected daemon.json to be repaired, got %q", repaired.Data[DockerDaemonConfigKey])
	}
}

func envSliceToMap(variables []corev1.EnvVar) map[string]string {
	result := make(map[string]string, len(variables))
	for _, variable := range variables {
		result[variable.Name] = variable.Value
	}
	return result
}
