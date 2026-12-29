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
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func assertRestrictedPodSecurityContext(t *testing.T, securityContext *corev1.PodSecurityContext) {
	t.Helper()
	if securityContext == nil {
		t.Fatalf("expected non-nil pod SecurityContext")
	}
	if securityContext.RunAsNonRoot == nil || !*securityContext.RunAsNonRoot {
		t.Errorf("pod RunAsNonRoot must be true")
	}
	if securityContext.RunAsUser == nil || *securityContext.RunAsUser != 1000 {
		t.Errorf("pod RunAsUser = %v, want 1000", securityContext.RunAsUser)
	}
	if securityContext.RunAsGroup == nil || *securityContext.RunAsGroup != 1000 {
		t.Errorf("pod RunAsGroup = %v, want 1000", securityContext.RunAsGroup)
	}
	if securityContext.FSGroup == nil || *securityContext.FSGroup != 1000 {
		t.Errorf("pod FSGroup = %v, want 1000", securityContext.FSGroup)
	}
	if securityContext.SeccompProfile == nil || securityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("pod SeccompProfile must be RuntimeDefault, got %+v", securityContext.SeccompProfile)
	}
}

func assertRestrictedContainerSecurityContext(t *testing.T, containerName string, securityContext *corev1.SecurityContext) {
	t.Helper()
	if securityContext == nil {
		t.Fatalf("container %q SecurityContext is nil", containerName)
	}
	if securityContext.AllowPrivilegeEscalation == nil || *securityContext.AllowPrivilegeEscalation {
		t.Errorf("container %q AllowPrivilegeEscalation must be false", containerName)
	}
	if securityContext.RunAsNonRoot == nil || !*securityContext.RunAsNonRoot {
		t.Errorf("container %q RunAsNonRoot must be true", containerName)
	}
	if securityContext.RunAsUser == nil || *securityContext.RunAsUser != 1000 {
		t.Errorf("container %q RunAsUser = %v, want 1000", containerName, securityContext.RunAsUser)
	}
	if securityContext.RunAsGroup == nil || *securityContext.RunAsGroup != 1000 {
		t.Errorf("container %q RunAsGroup = %v, want 1000", containerName, securityContext.RunAsGroup)
	}
	if securityContext.Capabilities == nil || !slices.Equal(securityContext.Capabilities.Drop, []corev1.Capability{"ALL"}) {
		t.Errorf("container %q must drop ALL capabilities, got %+v", containerName, securityContext.Capabilities)
	}
	if securityContext.SeccompProfile == nil || securityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("container %q SeccompProfile must be RuntimeDefault, got %+v", containerName, securityContext.SeccompProfile)
	}
}

func TestSandboxNameForRun(t *testing.T) {
	tests := []struct {
		runName  string
		expected string
	}{
		{
			runName:  "my-run",
			expected: "discovery-my-run",
		},
		{
			runName:  "support-agent-abc123",
			expected: "discovery-support-agent-abc123",
		},
	}

	for _, tc := range tests {
		got := SandboxNameForRun(tc.runName)
		if got != tc.expected {
			t.Errorf("SandboxNameForRun(%q) = %q; want %q", tc.runName, got, tc.expected)
		}
		if len(got) > 63 {
			t.Errorf("SandboxNameForRun(%q) length %d > 63", tc.runName, len(got))
		}
	}

	// Long run name test
	longRunName := strings.Repeat("long-run-name-test-part", 5) // > 100 chars
	gotLong := SandboxNameForRun(longRunName)
	if len(gotLong) > 63 {
		t.Errorf("SandboxNameForRun for long name exceeded 63 chars: length = %d", len(gotLong))
	}
	if !strings.HasPrefix(gotLong, "discovery-") {
		t.Errorf("SandboxNameForRun for long name missing prefix: %s", gotLong)
	}
}

func TestBuildSandbox(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-123",
			Namespace: "eval-runner",
			UID:       types.UID("1111-2222-3333"),
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abc1234",
			},
		},
	}

	digest := AuthTokenDigest("test-secret-token-12345")
	if len(digest) != 64 {
		t.Fatalf("Expected 64-char hex digest, got %q", digest)
	}

	sandbox := BuildSandbox(run, "eval-runner-sandbox", digest)

	if sandbox.Name != "discovery-test-run-123" || sandbox.Namespace != "eval-runner-sandbox" {
		t.Errorf("Unexpected sandbox identity: %s/%s", sandbox.Namespace, sandbox.Name)
	}
	wantLabels := map[string]string{
		LabelRunName:      run.Name,
		LabelRunNamespace: run.Namespace,
		LabelRunUID:       string(run.UID),
		LabelRole:         "discovery",
		LabelSandbox:      "true",
	}
	if !reflect.DeepEqual(sandbox.Labels, wantLabels) || !reflect.DeepEqual(sandbox.Spec.PodTemplate.ObjectMeta.Labels, wantLabels) {
		t.Errorf("Unexpected labels: sandbox=%+v podTemplate=%+v", sandbox.Labels, sandbox.Spec.PodTemplate.ObjectMeta.Labels)
	}

	podSpec := sandbox.Spec.PodTemplate.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Errorf("AutomountServiceAccountToken must be false, got: %v", podSpec.AutomountServiceAccountToken)
	}
	if len(podSpec.NodeSelector) != 0 {
		t.Errorf("discovery sandbox must not set NodeSelector, got %v", podSpec.NodeSelector)
	}
	if len(podSpec.Tolerations) != 0 {
		t.Errorf("discovery sandbox must not set Tolerations, got %+v", podSpec.Tolerations)
	}
	assertRestrictedPodSecurityContext(t, podSpec.SecurityContext)

	if len(podSpec.InitContainers) != 1 || podSpec.InitContainers[0].Name != SandboxdInitContainerName || podSpec.InitContainers[0].Image != SandboxdImage {
		t.Fatalf("Unexpected initContainers: %+v", podSpec.InitContainers)
	}
	assertRestrictedContainerSecurityContext(t, podSpec.InitContainers[0].Name, podSpec.InitContainers[0].SecurityContext)

	if len(podSpec.Containers) != 1 {
		t.Fatalf("Expected 1 container, got %d", len(podSpec.Containers))
	}
	container := podSpec.Containers[0]
	if container.Image != DiscoveryImage {
		t.Errorf("Expected pinned image %s, got %s", DiscoveryImage, container.Image)
	}
	assertRestrictedContainerSecurityContext(t, container.Name, container.SecurityContext)

	if !slices.Contains(container.Command, "--auth-token-sha256="+digest) {
		t.Errorf("Expected sandboxd command to contain --auth-token-sha256=%s, got: %v", digest, container.Command)
	}
	wantPorts := []corev1.ContainerPort{
		{Name: "rest", ContainerPort: SandboxdRESTPort, Protocol: corev1.ProtocolTCP},
		{Name: "grpc", ContainerPort: SandboxdGRPCPort, Protocol: corev1.ProtocolTCP},
		{Name: "health", ContainerPort: SandboxdHealthPort, Protocol: corev1.ProtocolTCP},
	}
	if !reflect.DeepEqual(container.Ports, wantPorts) {
		t.Errorf("container.Ports = %+v, want %+v", container.Ports, wantPorts)
	}
	if container.ReadinessProbe == nil || container.ReadinessProbe.HTTPGet == nil ||
		container.ReadinessProbe.HTTPGet.Path != "/v1/health" || container.ReadinessProbe.HTTPGet.Port.IntValue() != SandboxdHealthPort {
		t.Errorf("Expected readiness probe GET /v1/health on %d, got: %+v", SandboxdHealthPort, container.ReadinessProbe)
	}
	if container.Resources.Limits.Cpu().Cmp(resource.MustParse("2")) != 0 || container.Resources.Limits.Memory().Cmp(resource.MustParse("512Mi")) != 0 {
		t.Errorf("Unexpected discovery container limits: %+v", container.Resources.Limits)
	}
	if len(podSpec.Volumes) != 4 {
		t.Fatalf("Expected 4 volumes, got %d", len(podSpec.Volumes))
	}
	if len(container.EnvFrom) != 0 {
		t.Errorf("Discovery container must not have EnvFrom, got: %+v", container.EnvFrom)
	}
}

func TestBuildSandbox_ImageSelection(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-image-selection",
			Namespace: "eval-runner",
			UID:       types.UID("1111-2222-3333"),
		},
	}
	digest := AuthTokenDigest("test-secret-token-image-selection")

	testCases := []struct {
		name      string
		options   SandboxOptions
		wantImage string
	}{
		{
			name:      "empty options falls back to DiscoveryImage",
			options:   SandboxOptions{},
			wantImage: DiscoveryImage,
		},
		{
			name:      "whitespace image falls back to DiscoveryImage",
			options:   SandboxOptions{Image: "   "},
			wantImage: DiscoveryImage,
		},
		{
			name:      "configured image overrides DiscoveryImage",
			options:   SandboxOptions{Image: "images.local/sample-runner:dev"},
			wantImage: "images.local/sample-runner:dev",
		},
		{
			name:      "configured image is trimmed",
			options:   SandboxOptions{Image: "  images.local/sample-runner:v1.2.3  "},
			wantImage: "images.local/sample-runner:v1.2.3",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sandbox := BuildSandbox(run, "eval-runner-sandbox", digest, testCase.options)
			podSpec := sandbox.Spec.PodTemplate.Spec
			if len(podSpec.Containers) != 1 {
				t.Fatalf("expected 1 container, got %d", len(podSpec.Containers))
			}
			container := podSpec.Containers[0]
			if container.Image != testCase.wantImage {
				t.Errorf("container.Image = %q, want %q", container.Image, testCase.wantImage)
			}
			assertRestrictedPodSecurityContext(t, podSpec.SecurityContext)
			assertRestrictedContainerSecurityContext(t, container.Name, container.SecurityContext)
			if len(podSpec.InitContainers) != 1 || podSpec.InitContainers[0].Image != SandboxdImage {
				t.Errorf("unexpected initContainers: %+v", podSpec.InitContainers)
			}
		})
	}
}

func TestAuthSecretNameForRun(t *testing.T) {
	name := AuthSecretNameForRun("short-name")
	if name != "discovery-auth-short-name" {
		t.Errorf("Unexpected secret name: %s", name)
	}

	longName := strings.Repeat("a", 100)
	gotLong := AuthSecretNameForRun(longName)
	if len(gotLong) > 63 {
		t.Errorf("Secret name exceeds 63 characters: %d (%s)", len(gotLong), gotLong)
	}
	if !strings.HasPrefix(gotLong, "discovery-auth-") {
		t.Errorf("Secret name missing prefix: %s", gotLong)
	}
}

func TestEvalAuthSecretNameForRun(t *testing.T) {
	name := EvalAuthSecretNameForRun("short-run", "docs/readme_comprehension")
	if len(name) > 63 {
		t.Errorf("Eval auth secret name exceeds 63 characters: %d (%s)", len(name), name)
	}
	if !strings.HasPrefix(name, "eval-auth-") {
		t.Errorf("Eval auth secret name missing prefix: %s", name)
	}
}

func TestBuildSandbox_EmptyAuthTokenPanics(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-empty-token",
			Namespace: "eval-runner",
		},
	}
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Expected BuildSandbox to panic on empty authTokenDigest")
		}
	}()
	BuildSandbox(run, "eval-runner-sandbox", "")
}

func TestEvalSandboxNameForRun(t *testing.T) {
	name1 := EvalSandboxNameForRun("my-run", "docs/readme_comprehension")
	if len(name1) > 63 {
		t.Errorf("EvalSandboxNameForRun exceeded 63 chars: %d", len(name1))
	}
	if !strings.HasPrefix(name1, "eval-my-run-") {
		t.Errorf("Expected prefix 'eval-my-run-', got %s", name1)
	}

	// Long run name and task ID
	longRun := strings.Repeat("a", 50)
	longTask := strings.Repeat("b", 50)
	name2 := EvalSandboxNameForRun(longRun, longTask)
	if len(name2) > 63 {
		t.Errorf("EvalSandboxNameForRun for long names exceeded 63 chars: %d", len(name2))
	}
}

func TestEvalSessionNameForRun(t *testing.T) {
	nameAttempt0 := EvalSessionNameForRun("my-run", "terminal-bench/hello-world", 0)
	if len(nameAttempt0) > 63 {
		t.Errorf("EvalSessionNameForRun exceeded 63 chars: %d (%s)", len(nameAttempt0), nameAttempt0)
	}
	if !strings.HasPrefix(nameAttempt0, "session-my-run-") {
		t.Errorf("Expected prefix 'session-my-run-', got %s", nameAttempt0)
	}
	nameAttempt1 := EvalSessionNameForRun("my-run", "terminal-bench/hello-world", 1)
	if nameAttempt0 == nameAttempt1 {
		t.Errorf("Expected distinct session names across attempts, both got %s", nameAttempt0)
	}

	longRun := strings.Repeat("a", 50)
	longTask := strings.Repeat("b", 50)
	longName := EvalSessionNameForRun(longRun, longTask, 0)
	if len(longName) > 63 {
		t.Errorf("EvalSessionNameForRun for long names exceeded 63 chars: %d (%s)", len(longName), longName)
	}
}

func TestBuildEvalSandbox_PlaceholderModelCredentials(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-credentials",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-123"),
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: Sample-runner eval gets literal placeholder credentials (no EnvFrom/ValueFrom/Secret volumes)
	sampleRunnerSandbox := BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   digest,
		SandboxEval:       false,
	})

	if sampleRunnerSandbox.Labels[LabelRole] != RoleSample || sampleRunnerSandbox.Labels[LabelSandbox] != "true" {
		t.Errorf("Unexpected labels: %+v", sampleRunnerSandbox.Labels)
	}
	if sampleRunnerSandbox.Annotations[AnnotationEvalID] != "docs/readme_comprehension" {
		t.Errorf("Expected eval ID annotation, got %q", sampleRunnerSandbox.Annotations[AnnotationEvalID])
	}

	sampleContainer := sampleRunnerSandbox.Spec.PodTemplate.Spec.Containers[0]
	if !slices.Contains(sampleContainer.Command, "--auth-token-sha256="+digest) {
		t.Errorf("Expected command to contain --auth-token-sha256=%s, got: %v", digest, sampleContainer.Command)
	}
	if len(sampleContainer.EnvFrom) != 0 {
		t.Errorf("Expected no EnvFrom in sample-runner container, got %v", sampleContainer.EnvFrom)
	}
	wantSampleEnvCount := len(PlaceholderModelCredentialEnvironmentVariables) + 1
	if len(sampleContainer.Env) != wantSampleEnvCount {
		t.Fatalf("Expected %d environment variables (placeholders + %s), got %d: %+v", wantSampleEnvCount, EvalOutDirectoryEnvironmentVariable, len(sampleContainer.Env), sampleContainer.Env)
	}

	envMap := make(map[string]corev1.EnvVar)
	for _, environmentVariable := range sampleContainer.Env {
		envMap[environmentVariable.Name] = environmentVariable
	}
	for _, expectedName := range PlaceholderModelCredentialEnvironmentVariables {
		environmentVariable, exists := envMap[expectedName]
		if !exists {
			t.Errorf("Expected placeholder environment variable %q to be present", expectedName)
			continue
		}
		if environmentVariable.Value != PlaceholderModelCredential || environmentVariable.ValueFrom != nil {
			t.Errorf("Expected literal %s=%q without ValueFrom, got %+v", expectedName, PlaceholderModelCredential, environmentVariable)
		}
	}
	if outDirectoryEnv, exists := envMap[EvalOutDirectoryEnvironmentVariable]; !exists || outDirectoryEnv.Value != SandboxOutMountPath {
		t.Errorf("Expected %s=%q in sample-runner container, got %+v", EvalOutDirectoryEnvironmentVariable, SandboxOutMountPath, outDirectoryEnv)
	}

	for _, volume := range sampleRunnerSandbox.Spec.PodTemplate.Spec.Volumes {
		if volume.Secret != nil && strings.Contains(volume.Secret.SecretName, "model") {
			t.Errorf("Expected no model secret volume in sample-runner pod, got: %s", volume.Secret.SecretName)
		}
	}

	// Case 2: Sandbox eval (non-sample-runner) has no placeholder credentials and only EVAL_OUT_DIR
	sandboxTask := BuildEvalSandbox(run, "terminal-bench/regex-log", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "custom-sandbox:latest",
		AuthTokenDigest: digest,
		SandboxEval:     true,
	})

	sandboxContainer := sandboxTask.Spec.PodTemplate.Spec.Containers[0]
	if len(sandboxContainer.Env) != 1 || sandboxContainer.Env[0].Name != EvalOutDirectoryEnvironmentVariable || sandboxContainer.Env[0].Value != SandboxOutMountPath {
		t.Errorf("Expected only %s=%q injected for sandbox task, got: %v", EvalOutDirectoryEnvironmentVariable, SandboxOutMountPath, sandboxContainer.Env)
	}
}

func TestBuildEvalSandbox_EmptyAuthTokenPanics(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
	}
	defer func() {
		if r := recover(); r == nil {
			t.Errorf("Expected BuildEvalSandbox to panic on empty authTokenDigest")
		}
	}()
	BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		AuthTokenDigest: "",
	})
}

func TestBuildEvalSandbox_NoGCSCredentialsOrVolumes(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "abcdef123456",
			},
			Model: "mockllm/model",
		},
	}

	sb := BuildEvalSandbox(run, "docs/readme_comprehension", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   AuthTokenDigest("dummy-token"),
	})

	podSpec := sb.Spec.PodTemplate.Spec

	// 1. Verify AutomountServiceAccountToken is explicitly false
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Errorf("Expected AutomountServiceAccountToken to be false")
	}

	// 2. Verify ServiceAccountName is empty
	if podSpec.ServiceAccountName != "" {
		t.Errorf("Expected ServiceAccountName to be empty, got %q", podSpec.ServiceAccountName)
	}

	// 3. Verify no GCS or cloud credential volumes exist
	allowedVolumes := map[string]bool{
		"sandboxd-bin": true,
		"workspace":    true,
		"sandbox-tls":  true,
		"sandbox-ca":   true,
	}
	for _, v := range podSpec.Volumes {
		if !allowedVolumes[v.Name] {
			t.Errorf("Unexpected volume %q in sandbox pod spec; only sandboxd-bin, workspace, sandbox-tls, and sandbox-ca should exist", v.Name)
		}
		if v.Projected != nil {
			t.Errorf("Volume %q projects projected credentials into untrusted sandbox", v.Name)
		}
	}

	// 4. Verify no GCS credential env vars exist in any container
	allContainers := append(podSpec.InitContainers, podSpec.Containers...)
	for _, c := range allContainers {
		for _, env := range c.Env {
			name := strings.ToUpper(env.Name)
			if strings.Contains(name, "GOOGLE") || strings.Contains(name, "GCS") || strings.Contains(name, "BUCKET") || strings.Contains(name, "CREDENTIAL") {
				t.Errorf("Sandbox container %q contains prohibited cloud credential env var %q", c.Name, env.Name)
			}
		}
		for _, vm := range c.VolumeMounts {
			if !allowedVolumes[vm.Name] {
				t.Errorf("Sandbox container %q has unexpected volume mount %q", c.Name, vm.Name)
			}
		}
	}
}

func TestBuildEvalSandbox_ImageSelection(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: Task image specified
	sandboxCustom := BuildEvalSandbox(run, "task-custom", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:default",
		Image:             "my-task-image:v1",
		AuthTokenDigest:   digest,
	})
	if image := sandboxCustom.Spec.PodTemplate.Spec.Containers[0].Image; image != "my-task-image:v1" {
		t.Errorf("Expected task image 'my-task-image:v1', got %q", image)
	}
	if len(sandboxCustom.Spec.PodTemplate.Spec.InitContainers) != 1 {
		t.Fatalf("Expected 1 init container, got %d", len(sandboxCustom.Spec.PodTemplate.Spec.InitContainers))
	}
	if initContainerName := sandboxCustom.Spec.PodTemplate.Spec.InitContainers[0].Name; initContainerName != SandboxdInitContainerName {
		t.Errorf("Expected init container name %q, got %q", SandboxdInitContainerName, initContainerName)
	}

	// Case 2: Task image empty, uses SampleRunnerImage
	sandboxDefaultSample := BuildEvalSandbox(run, "task-default", EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		SampleRunnerImage: "sample-runner:custom",
		AuthTokenDigest:   digest,
	})
	if image := sandboxDefaultSample.Spec.PodTemplate.Spec.Containers[0].Image; image != "sample-runner:custom" {
		t.Errorf("Expected sample runner image 'sample-runner:custom', got %q", image)
	}
	if initContainerName := sandboxDefaultSample.Spec.PodTemplate.Spec.InitContainers[0].Name; initContainerName != SandboxdInitContainerName {
		t.Errorf("Expected init container name %q, got %q", SandboxdInitContainerName, initContainerName)
	}

	// Case 3: Both empty, falls back to DefaultSampleRunnerImage
	sandboxBuiltinDefault := BuildEvalSandbox(run, "task-fallback", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: digest,
	})
	if image := sandboxBuiltinDefault.Spec.PodTemplate.Spec.Containers[0].Image; image != DefaultSampleRunnerImage {
		t.Errorf("Expected fallback image %q, got %q", DefaultSampleRunnerImage, image)
	}
}

func TestBuildEvalSandbox_RepoCheckoutInitContainer(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abcdef123456",
			},
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: CloneRepo is true, checkout init container is present
	sandboxWithCheckout := BuildEvalSandbox(run, "task-sandbox", EvalSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		Image:              "custom-task-image:v1",
		AuthTokenDigest:    digest,
		CloneRepo:          true,
		StepTimeoutSeconds: 60,
	})

	initContainers := sandboxWithCheckout.Spec.PodTemplate.Spec.InitContainers
	if len(initContainers) != 2 || initContainers[0].Name != SandboxdInitContainerName || initContainers[1].Name != RepoCheckoutInitContainerName {
		t.Fatalf("Expected [%s, %s] init containers, got %+v", SandboxdInitContainerName, RepoCheckoutInitContainerName, initContainers)
	}

	checkoutInitContainer := initContainers[1]
	if checkoutInitContainer.Image != GitCheckoutImage {
		t.Errorf("Expected checkout init container image %q, got %q", GitCheckoutImage, checkoutInitContainer.Image)
	}

	// Assert workspace volume mounted at SandboxWorkspaceRoot (not /workspace)
	foundWorkspaceMount := false
	for _, volumeMount := range checkoutInitContainer.VolumeMounts {
		if volumeMount.MountPath == "/workspace" {
			t.Errorf("Unexpected mount at /workspace on checkout-repo init container: %+v", volumeMount)
		}
		if volumeMount.Name == "workspace" && volumeMount.MountPath == SandboxWorkspaceRoot {
			foundWorkspaceMount = true
		}
	}
	if !foundWorkspaceMount {
		t.Errorf("Expected workspace volume mounted at %q, got %+v", SandboxWorkspaceRoot, checkoutInitContainer.VolumeMounts)
	}

	assertRestrictedContainerSecurityContext(t, checkoutInitContainer.Name, checkoutInitContainer.SecurityContext)
	if checkoutInitContainer.Resources.Limits.Cpu().Cmp(resource.MustParse("2")) != 0 {
		t.Errorf("Expected %s CPU limit 2 to avoid git index-pack throttling, got %v", RepoCheckoutInitContainerName, checkoutInitContainer.Resources.Limits.Cpu())
	}

	// Case 2: CloneRepo is false, checkout init container is omitted
	sandboxWithoutCheckout := BuildEvalSandbox(run, "task-inspect", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "custom-task-image:v1",
		AuthTokenDigest: digest,
		CloneRepo:       false,
	})
	if got := sandboxWithoutCheckout.Spec.PodTemplate.Spec.InitContainers; len(got) != 1 || got[0].Name != SandboxdInitContainerName {
		t.Fatalf("Expected only %s init container when CloneRepo is false, got %+v", SandboxdInitContainerName, got)
	}
}

func TestBuildEvalSandbox_SecurityContext_SandboxVsInspect(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abcdef123456",
			},
		},
	}
	digest := AuthTokenDigest("dummy-token")

	// Case 1: Sandbox eval keeps FSGroup + RuntimeDefault seccomp without forcing non-root on the eval container,
	// while keeping both init containers strictly restricted.
	sandboxTask := BuildEvalSandbox(run, "task-sandbox", EvalSandboxConfig{
		Namespace:          "eval-runner-sandbox",
		Image:              "alpine:3.21",
		AuthTokenDigest:    digest,
		CloneRepo:          true,
		StepTimeoutSeconds: 60,
		SandboxEval:        true,
	})

	wantSandboxPodSecurityContext := &corev1.PodSecurityContext{
		FSGroup:        ptr.To(int64(1000)),
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if !reflect.DeepEqual(sandboxTask.Spec.PodTemplate.Spec.SecurityContext, wantSandboxPodSecurityContext) {
		t.Errorf("sandbox eval pod SecurityContext = %+v, want %+v", sandboxTask.Spec.PodTemplate.Spec.SecurityContext, wantSandboxPodSecurityContext)
	}
	wantSandboxContainerSecurityContext := &corev1.SecurityContext{
		SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
	}
	if !reflect.DeepEqual(sandboxTask.Spec.PodTemplate.Spec.Containers[0].SecurityContext, wantSandboxContainerSecurityContext) {
		t.Errorf("sandbox eval container SecurityContext = %+v, want %+v", sandboxTask.Spec.PodTemplate.Spec.Containers[0].SecurityContext, wantSandboxContainerSecurityContext)
	}
	if len(sandboxTask.Spec.PodTemplate.Spec.InitContainers) != 2 {
		t.Fatalf("Expected 2 init containers on sandbox eval with CloneRepo, got %d", len(sandboxTask.Spec.PodTemplate.Spec.InitContainers))
	}
	for _, initContainer := range sandboxTask.Spec.PodTemplate.Spec.InitContainers {
		assertRestrictedContainerSecurityContext(t, initContainer.Name, initContainer.SecurityContext)
	}

	// Case 2: Inspect eval enforces full restricted security context on pod and container.
	inspectTask := BuildEvalSandbox(run, "task-inspect", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "custom-task-image:v1",
		AuthTokenDigest: digest,
		CloneRepo:       false,
		SandboxEval:     false,
	})

	assertRestrictedPodSecurityContext(t, inspectTask.Spec.PodTemplate.Spec.SecurityContext)
	assertRestrictedContainerSecurityContext(t, inspectTask.Spec.PodTemplate.Spec.Containers[0].Name, inspectTask.Spec.PodTemplate.Spec.Containers[0].SecurityContext)

	if !reflect.DeepEqual(sandboxTask.Spec.PodTemplate.Spec.InitContainers[0], inspectTask.Spec.PodTemplate.Spec.InitContainers[0]) {
		t.Errorf("Expected install-sandboxd init container to be identical between sandbox and inspect evals")
	}
}

func TestRepoCheckoutScript(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not found on PATH")
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://example.com/repo.git",
				Commit: "test-commit",
			},
		},
	}
	sandbox := BuildEvalSandbox(run, "task-test", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: AuthTokenDigest("dummy-token"),
		CloneRepo:       true,
	})
	if len(sandbox.Spec.PodTemplate.Spec.InitContainers) != 2 {
		t.Fatalf("Expected 2 init containers, got %d", len(sandbox.Spec.PodTemplate.Spec.InitContainers))
	}
	checkoutScript := sandbox.Spec.PodTemplate.Spec.InitContainers[1].Command[2]

	temporaryDirectory := t.TempDir()
	binDirectory := filepath.Join(temporaryDirectory, "bin")
	if err := os.MkdirAll(binDirectory, 0755); err != nil {
		t.Fatalf("failed to create bin directory: %v", err)
	}

	fakeGitPath := filepath.Join(binDirectory, "git")
	fakeGitScript := `#!/bin/sh
if [ -n "$GIT_CALL_LOG" ]; then
    echo "$*" >> "$GIT_CALL_LOG"
fi
if [ "$1" = "init" ]; then
    target="$2"
    mkdir -p "$target"
    exit 0
fi
if [ "$1" = "-C" ] && [ "$3" = "fetch" ]; then
    target="$2"
    url="$7"
    commit="$8"
    if [ "$url" = "reject-shallow-fetch" ]; then
        mkdir -p "$target/partial_state"
        echo "error: Server does not allow request for unadvertised object $commit" >&2
        exit 128
    fi
    if [ "$url" = "timeout-fetch" ]; then
        exit 124
    fi
    if [ "$url" = "retry-dns-fetch" ]; then
        attempt_marker="$target.fetch_attempt"
        if [ ! -f "$attempt_marker" ]; then
            touch "$attempt_marker"
            echo "fatal: unable to access 'https://github.com/org/repo.git/': Could not resolve host: github.com" >&2
            exit 128
        fi
        rm -f "$attempt_marker"
        exit 0
    fi
    if [ "$url" = "auth-fail-fetch" ]; then
        echo "fatal: Authentication failed for 'https://github.com/org/private.git/'" >&2
        exit 128
    fi
    if [ "$url" = "fail-clone" ] || [ "$url" = "fail-clone-retry" ] || [ "$url" = "retry-clone" ] || [ "$url" = "timeout-clone" ]; then
        echo "error: Server does not allow request for unadvertised object $commit" >&2
        exit 128
    fi
    if [ "$commit" = "fail-checkout" ] || [ "$commit" = "timeout-checkout" ]; then
        echo "error: Server does not allow request for unadvertised object $commit" >&2
        exit 128
    fi
    exit 0
fi
if [ "$1" = "clone" ]; then
    url="$3"
    target="$4"
    if [ "$url" = "fail-clone" ]; then
        echo "fatal: repository 'fail-clone' not found" >&2
        exit 128
    fi
    if [ "$url" = "fail-clone-retry" ]; then
        echo "fatal: unable to look up git-server (port 9418) (Try again)" >&2
        exit 128
    fi
    if [ "$url" = "retry-clone" ]; then
        attempt_marker="$target.attempt"
        if [ ! -f "$attempt_marker" ]; then
            touch "$attempt_marker"
            mkdir -p "$target/partial_state"
            echo "fatal: unable to look up git-server (port 9418) (Try again)" >&2
            exit 128
        fi
        rm -f "$attempt_marker"
        mkdir -p "$target"
        exit 0
    fi
    if [ "$url" = "timeout-clone" ]; then
        exit 124
    fi
    mkdir -p "$target"
    exit 0
fi
if [ "$1" = "-C" ] && [ "$3" = "checkout" ]; then
    commit="$4"
    if [ "$commit" = "--detach" ]; then
        if [ "$REPO_COMMIT" = "fail-shallow-checkout" ]; then
            echo "error: pathspec 'FETCH_HEAD' did not match any file(s) known to git" >&2
            exit 1
        fi
        if [ "$REPO_COMMIT" = "timeout-shallow-checkout" ]; then
            exit 124
        fi
        exit 0
    fi
    if [ "$commit" = "fail-checkout" ]; then
        echo "error: pathspec 'fail-checkout' did not match any file(s) known to git" >&2
        exit 1
    fi
    if [ "$commit" = "timeout-checkout" ]; then
        exit 124
    fi
    exit 0
fi
exit 0
`
	if err := os.WriteFile(fakeGitPath, []byte(fakeGitScript), 0755); err != nil {
		t.Fatalf("failed to write fake git: %v", err)
	}

	testCases := []struct {
		name                 string
		repositoryURL        string
		repositoryCommit     string
		timeoutSeconds       string
		cloneRetrySeconds    string
		expectedExitCode     int
		expectedMessagePart  string
		expectRepoDirCreated bool
		expectedCallsContain []string
		forbiddenCalls       []string
		expectedCallCounts   map[string]int
	}{
		{
			name:                 "ShallowFetchSuccess",
			repositoryURL:        "https://example.com/valid/repo.git",
			repositoryCommit:     "0123456789abcdef0123456789abcdef01234567",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{
				"fetch --depth 1 -- https://example.com/valid/repo.git 0123456789abcdef0123456789abcdef01234567",
				"checkout --detach FETCH_HEAD",
			},
			forbiddenCalls: []string{"clone --"},
		},
		{
			name:                 "ShallowFetchTransientDNSSucceedsOnRetry",
			repositoryURL:        "retry-dns-fetch",
			repositoryCommit:     "0123456789abcdef0123456789abcdef01234567",
			cloneRetrySeconds:    "5",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{
				"fetch --depth 1 -- retry-dns-fetch 0123456789abcdef0123456789abcdef01234567",
				"checkout --detach FETCH_HEAD",
			},
			forbiddenCalls:     []string{"clone --"},
			expectedCallCounts: map[string]int{"fetch --depth 1": 2},
		},
		{
			name:                "ShallowFetchPermanentAuthFailureDoesNotRetryOrFallback",
			repositoryURL:       "auth-fail-fetch",
			repositoryCommit:    "0123456789abcdef0123456789abcdef01234567",
			cloneRetrySeconds:   "5",
			expectedExitCode:    128,
			expectedMessagePart: "Authentication failed",
			forbiddenCalls:      []string{"clone --"},
			expectedCallCounts:  map[string]int{"fetch --depth 1": 1},
		},
		{
			name:                 "ShallowFetchFallbackToFullClone",
			repositoryURL:        "reject-shallow-fetch",
			repositoryCommit:     "0123456789abcdef0123456789abcdef01234567",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{
				"fetch --depth 1 -- reject-shallow-fetch 0123456789abcdef0123456789abcdef01234567",
				"clone -- reject-shallow-fetch",
				"checkout 0123456789abcdef0123456789abcdef01234567",
			},
			forbiddenCalls: []string{"checkout --detach FETCH_HEAD"},
		},
		{
			name:                "ShallowFetchTimeoutDoesNotFallbackToClone",
			repositoryURL:       "timeout-fetch",
			repositoryCommit:    "0123456789abcdef0123456789abcdef01234567",
			expectedExitCode:    124,
			expectedMessagePart: "step git clone failed: sandbox did not report completion",
			forbiddenCalls:      []string{"clone --"},
		},
		{
			name:                "ShallowCheckoutFailure",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "fail-shallow-checkout",
			expectedExitCode:    1,
			expectedMessagePart: "step git checkout failed with exit code 1",
			forbiddenCalls:      []string{"clone --"},
		},
		{
			name:                "ShallowCheckoutTimeout",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "timeout-shallow-checkout",
			expectedExitCode:    124,
			expectedMessagePart: "step git checkout failed: sandbox did not report completion",
			forbiddenCalls:      []string{"clone --"},
		},
		{
			name:                 "EmptyCommitUsesFullClone",
			repositoryURL:        "https://example.com/valid/repo.git",
			repositoryCommit:     "",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
			expectedCallsContain: []string{"clone -- https://example.com/valid/repo.git"},
			forbiddenCalls:       []string{"fetch --depth 1"},
		},
		{
			name:                 "RetrySuccess",
			repositoryURL:        "retry-clone",
			repositoryCommit:     "v1.0.0",
			timeoutSeconds:       "5",
			cloneRetrySeconds:    "5",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
		},
		{
			name:                 "RetrySuccessWithoutStepTimeout",
			repositoryURL:        "retry-clone",
			repositoryCommit:     "v1.0.0",
			cloneRetrySeconds:    "5",
			expectedExitCode:     0,
			expectRepoDirCreated: true,
		},
		{
			name:                "RetryExhausted",
			repositoryURL:       "fail-clone-retry",
			repositoryCommit:    "main",
			cloneRetrySeconds:   "1",
			expectedExitCode:    128,
			expectedMessagePart: "step git clone failed with exit code 128",
			expectedCallCounts:  map[string]int{"clone --": DefaultRepositoryCloneMinAttempts},
		},
		{
			name:                "PlainCloneFailure",
			repositoryURL:       "fail-clone",
			repositoryCommit:    "main",
			cloneRetrySeconds:   "5",
			expectedExitCode:    128,
			expectedMessagePart: "step git clone failed with exit code 128",
			expectedCallCounts:  map[string]int{"clone --": 1},
		},
		{
			name:                "CloneTimeout",
			repositoryURL:       "timeout-clone",
			repositoryCommit:    "main",
			expectedExitCode:    124,
			expectedMessagePart: "step git clone failed: sandbox did not report completion",
		},
		{
			name:                "PlainCheckoutFailure",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "fail-checkout",
			expectedExitCode:    1,
			expectedMessagePart: "step git checkout failed with exit code 1",
		},
		{
			name:                "CheckoutTimeout",
			repositoryURL:       "https://example.com/valid/repo.git",
			repositoryCommit:    "timeout-checkout",
			expectedExitCode:    124,
			expectedMessagePart: "step git checkout failed: sandbox did not report completion",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			caseDirectory := t.TempDir()
			workspaceDirectory := filepath.Join(caseDirectory, "workspace")
			if err := os.MkdirAll(workspaceDirectory, 0755); err != nil {
				t.Fatalf("failed to create workspace: %v", err)
			}
			terminationLogPath := filepath.Join(caseDirectory, "termination-log")
			gitCallLogPath := filepath.Join(caseDirectory, "git-calls.log")

			command := exec.Command("sh", "-c", checkoutScript)
			envVars := append(os.Environ(),
				"PATH="+binDirectory+":"+os.Getenv("PATH"),
				"WORKSPACE_ROOT="+workspaceDirectory,
				"TERMINATION_LOG="+terminationLogPath,
				"GIT_CALL_LOG="+gitCallLogPath,
				"REPO_URL="+tc.repositoryURL,
				"REPO_COMMIT="+tc.repositoryCommit,
			)
			if tc.timeoutSeconds != "" {
				envVars = append(envVars, "TIMEOUT_SECONDS="+tc.timeoutSeconds)
			}
			if tc.cloneRetrySeconds != "" {
				envVars = append(envVars, "CLONE_RETRY_SECONDS="+tc.cloneRetrySeconds)
			}
			command.Env = envVars

			output, err := command.CombinedOutput()
			exitCode := 0
			if err != nil {
				if exitError, ok := err.(*exec.ExitError); ok {
					exitCode = exitError.ExitCode()
				} else {
					t.Fatalf("unexpected execution error: %v", err)
				}
			}

			if exitCode != tc.expectedExitCode {
				t.Errorf("expected exit code %d, got %d (output: %s)", tc.expectedExitCode, exitCode, string(output))
			}

			if tc.expectedMessagePart != "" {
				logBytes, readErr := os.ReadFile(terminationLogPath)
				if readErr != nil {
					t.Fatalf("failed to read termination log: %v", readErr)
				}
				logContent := string(logBytes)
				if !strings.Contains(logContent, tc.expectedMessagePart) {
					t.Errorf("expected termination log to contain %q, got %q", tc.expectedMessagePart, logContent)
				}
			}

			callLogBytes, _ := os.ReadFile(gitCallLogPath)
			callLog := string(callLogBytes)
			for _, expectedCall := range tc.expectedCallsContain {
				if !strings.Contains(callLog, expectedCall) {
					t.Errorf("expected git calls to contain %q, got:\n%s", expectedCall, callLog)
				}
			}
			for _, forbiddenCall := range tc.forbiddenCalls {
				if strings.Contains(callLog, forbiddenCall) {
					t.Errorf("did not expect git calls to contain %q, got:\n%s", forbiddenCall, callLog)
				}
			}
			for expectedCall, expectedCount := range tc.expectedCallCounts {
				actualCount := strings.Count(callLog, expectedCall)
				if actualCount != expectedCount {
					t.Errorf("expected %d occurrences of %q in git calls, got %d:\n%s", expectedCount, expectedCall, actualCount, callLog)
				}
			}

			if tc.expectRepoDirCreated {
				repoDirectory := filepath.Join(workspaceDirectory, "repo")
				if info, statErr := os.Stat(repoDirectory); statErr != nil || !info.IsDir() {
					t.Errorf("expected repo directory to be created at %q, err: %v", repoDirectory, statErr)
				}
				partialStatePath := filepath.Join(repoDirectory, "partial_state")
				if _, statErr := os.Stat(partialStatePath); statErr == nil {
					t.Errorf("expected partial clone to be cleaned up, but %q still exists", partialStatePath)
				}
			}
		})
	}
}

func TestIsTransientGitCloneError(t *testing.T) {
	testCases := []struct {
		name      string
		output    string
		transient bool
	}{
		{name: "DNSResolveHost", output: "fatal: unable to access 'https://github.com/org/repo.git/': Could not resolve host: github.com", transient: true},
		{name: "HTTP503", output: "fatal: unable to access 'https://github.com/org/repo.git/': The requested URL returned error: 503", transient: true},
		{name: "ConnectionReset", output: "fatal: unable to access 'https://github.com/org/repo.git/': Recv failure: Connection reset by peer", transient: true},
		{name: "EarlyEOF", output: "fatal: early EOF", transient: true},
		{name: "AuthFailed", output: "fatal: Authentication failed for 'https://github.com/org/repo.git/'", transient: false},
		{name: "RepositoryNotFound", output: "remote: Repository not found.\nfatal: repository 'https://github.com/org/repo.git/' not found", transient: false},
		{name: "HTTP403", output: "fatal: unable to access 'https://github.com/org/repo.git/': The requested URL returned error: 403", transient: false},
		{name: "UnadvertisedObject", output: "error: Server does not allow request for unadvertised object deadbeef", transient: false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := IsTransientGitCloneError(testCase.output); got != testCase.transient {
				t.Errorf("IsTransientGitCloneError(%q) = %v, want %v", testCase.output, got, testCase.transient)
			}
		})
	}
}

func TestRepoCheckoutScriptWithRealGit(t *testing.T) {
	if _, err := exec.LookPath("sh"); err != nil {
		t.Skip("sh not found on PATH")
	}
	if _, err := exec.LookPath("git"); err != nil {
		t.Skip("git not found on PATH")
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-real-git",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://example.com/repo.git",
				Commit: "test-commit",
			},
		},
	}
	sandbox := BuildEvalSandbox(run, "task-real-git", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: AuthTokenDigest("dummy-token"),
		CloneRepo:       true,
	})
	checkoutScript := sandbox.Spec.PodTemplate.Spec.InitContainers[1].Command[2]

	runGit := func(t *testing.T, args ...string) string {
		t.Helper()
		command := exec.Command("git", args...)
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("git %v failed: %v\noutput: %s", args, err, string(output))
		}
		return strings.TrimSpace(string(output))
	}

	sourceDirectory := t.TempDir()
	workDirectory := filepath.Join(sourceDirectory, "work")
	bareDirectory := filepath.Join(sourceDirectory, "origin.git")

	runGit(t, "init", "-b", "main", workDirectory)
	runGit(t, "-C", workDirectory, "config", "user.email", "test@example.com")
	runGit(t, "-C", workDirectory, "config", "user.name", "Test")

	if err := os.WriteFile(filepath.Join(workDirectory, "version.txt"), []byte("commit-1\n"), 0644); err != nil {
		t.Fatalf("failed to write commit 1 file: %v", err)
	}
	runGit(t, "-C", workDirectory, "add", "version.txt")
	runGit(t, "-C", workDirectory, "commit", "-m", "commit 1")
	firstCommit := runGit(t, "-C", workDirectory, "rev-parse", "HEAD")

	if err := os.WriteFile(filepath.Join(workDirectory, "version.txt"), []byte("commit-2\n"), 0644); err != nil {
		t.Fatalf("failed to write commit 2 file: %v", err)
	}
	runGit(t, "-C", workDirectory, "commit", "-am", "commit 2")
	secondCommit := runGit(t, "-C", workDirectory, "rev-parse", "HEAD")

	runGit(t, "clone", "--bare", workDirectory, bareDirectory)

	testCases := []struct {
		name               string
		allowAnySHA1InWant string
		extraEnv           []string
		targetCommit       string
		expectedHead       string
		expectedContent    string
		expectedCommitList string
		expectedShallow    string
	}{
		{
			name:               "ShallowFetchSingleCommit",
			allowAnySHA1InWant: "true",
			targetCommit:       secondCommit,
			expectedHead:       secondCommit,
			expectedContent:    "commit-2\n",
			expectedCommitList: "1",
			expectedShallow:    "true",
		},
		{
			name:               "FallbackToFullCloneWhenServerRejectsUnadvertisedSHA",
			allowAnySHA1InWant: "false",
			extraEnv:           []string{"GIT_CONFIG_COUNT=1", "GIT_CONFIG_KEY_0=protocol.version", "GIT_CONFIG_VALUE_0=0"},
			targetCommit:       firstCommit,
			expectedHead:       firstCommit,
			expectedContent:    "commit-1\n",
			expectedCommitList: "1",
			expectedShallow:    "false",
		},
		{
			name:               "FallbackToFullCloneForShortSHA",
			allowAnySHA1InWant: "true",
			targetCommit:       firstCommit[:7],
			expectedHead:       firstCommit,
			expectedContent:    "commit-1\n",
			expectedCommitList: "1",
			expectedShallow:    "false",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			runGit(t, "-C", bareDirectory, "config", "uploadpack.allowAnySHA1InWant", tc.allowAnySHA1InWant)

			caseDirectory := t.TempDir()
			workspaceDirectory := filepath.Join(caseDirectory, "workspace")
			if err := os.MkdirAll(workspaceDirectory, 0755); err != nil {
				t.Fatalf("failed to create workspace: %v", err)
			}
			terminationLogPath := filepath.Join(caseDirectory, "termination-log")

			command := exec.Command("sh", "-c", checkoutScript)
			command.Env = append(os.Environ(),
				"WORKSPACE_ROOT="+workspaceDirectory,
				"TERMINATION_LOG="+terminationLogPath,
				"REPO_URL=file://"+bareDirectory,
				"REPO_COMMIT="+tc.targetCommit,
			)
			command.Env = append(command.Env, tc.extraEnv...)
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("checkout script failed: %v\noutput: %s", err, string(output))
			}

			repoDirectory := filepath.Join(workspaceDirectory, "repo")
			headCommit := runGit(t, "-C", repoDirectory, "rev-parse", "HEAD")
			if headCommit != tc.expectedHead {
				t.Errorf("expected HEAD %s, got %s", tc.expectedHead, headCommit)
			}

			commitCount := runGit(t, "-C", repoDirectory, "rev-list", "--count", "HEAD")
			if commitCount != tc.expectedCommitList {
				t.Errorf("expected rev-list count %s, got %s", tc.expectedCommitList, commitCount)
			}

			contentBytes, err := os.ReadFile(filepath.Join(repoDirectory, "version.txt"))
			if err != nil {
				t.Fatalf("failed to read checked-out file: %v", err)
			}
			if string(contentBytes) != tc.expectedContent {
				t.Errorf("expected file content %q, got %q", tc.expectedContent, string(contentBytes))
			}

			isShallow := runGit(t, "-C", repoDirectory, "rev-parse", "--is-shallow-repository")
			if isShallow != tc.expectedShallow {
				t.Errorf("expected --is-shallow-repository=%q, got %q", tc.expectedShallow, isShallow)
			}
		})
	}
}

func TestBuildEvalSandbox_ResourceLimits(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-resources",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("auth-token-12345")

	explicit := BuildEvalSandbox(run, "custom-task", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: digest,
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		},
	})
	explicitContainer := explicit.Spec.PodTemplate.Spec.Containers[0]
	if explicitContainer.Resources.Limits.Cpu().Cmp(resource.MustParse("2")) != 0 ||
		explicitContainer.Resources.Limits.Memory().Cmp(resource.MustParse("4Gi")) != 0 {
		t.Errorf("Unexpected explicit limits: %+v", explicitContainer.Resources.Limits)
	}
	if explicitContainer.Resources.Requests.Cpu().Cmp(resource.MustParse("100m")) != 0 ||
		explicitContainer.Resources.Requests.Memory().Cmp(resource.MustParse("128Mi")) != 0 {
		t.Errorf("Unexpected default requests: %+v", explicitContainer.Resources.Requests)
	}
	initLimits := explicit.Spec.PodTemplate.Spec.InitContainers[0].Resources.Limits
	if initLimits.Cpu().Cmp(resource.MustParse("500m")) != 0 || initLimits.Memory().Cmp(resource.MustParse("512Mi")) != 0 {
		t.Errorf("Init container limits should stay at 500m/512Mi, got %+v", initLimits)
	}

	defaults := BuildEvalSandbox(run, "default-task", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		AuthTokenDigest: digest,
	})
	defaultLimits := defaults.Spec.PodTemplate.Spec.Containers[0].Resources.Limits
	if defaultLimits.Cpu().Cmp(resource.MustParse("500m")) != 0 || defaultLimits.Memory().Cmp(resource.MustParse("512Mi")) != 0 {
		t.Errorf("Expected default eval limits 500m/512Mi, got %+v", defaultLimits)
	}
}

func TestBuildEvalSandbox_ServicePortalIntercept(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-service-portal",
			Namespace: "eval-runner",
		},
	}
	token := "auth-token-12345"
	digest := AuthTokenDigest(token)

	t.Run("intercept enabled adds label and CA env vars to sandbox and pod template", func(t *testing.T) {
		runWithRepo := run.DeepCopy()
		runWithRepo.Spec.Repo.URL = "https://github.com/example/repo.git"
		sb := BuildEvalSandbox(runWithRepo, "task-1", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			AuthTokenDigest:        digest,
			CloneRepo:              true,
			ServicePortalIntercept: true,
		})

		if got := sb.Labels[LabelServicePortalIntercept]; got != "true" {
			t.Errorf("expected sandbox label %q=%q, got %q", LabelServicePortalIntercept, "true", got)
		}
		if got := sb.Spec.PodTemplate.ObjectMeta.Labels[LabelServicePortalIntercept]; got != "true" {
			t.Errorf("expected pod template label %q=%q, got %q", LabelServicePortalIntercept, "true", got)
		}

		agentEnv := make(map[string]string)
		for _, env := range sb.Spec.PodTemplate.Spec.Containers[0].Env {
			agentEnv[env.Name] = env.Value
		}
		for _, want := range ServicePortalCAEnvironmentVariables() {
			if got := agentEnv[want.Name]; got != want.Value {
				t.Errorf("agent env %s = %q, want %q", want.Name, got, want.Value)
			}
		}

		var checkoutEnv map[string]string
		for _, initContainer := range sb.Spec.PodTemplate.Spec.InitContainers {
			if initContainer.Name == RepoCheckoutInitContainerName {
				checkoutEnv = make(map[string]string)
				for _, env := range initContainer.Env {
					checkoutEnv[env.Name] = env.Value
				}
			}
		}
		if checkoutEnv == nil {
			t.Fatalf("expected %s init container to be present", RepoCheckoutInitContainerName)
		}
		if got := checkoutEnv["GIT_SSL_CAINFO"]; got != ServicePortalCACertificatePath {
			t.Errorf("checkout-repo env GIT_SSL_CAINFO = %q, want %q", got, ServicePortalCACertificatePath)
		}
	})

	t.Run("intercept disabled leaves label and CA env vars absent", func(t *testing.T) {
		runWithRepo := run.DeepCopy()
		runWithRepo.Spec.Repo.URL = "https://github.com/example/repo.git"
		sb := BuildEvalSandbox(runWithRepo, "task-1", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			AuthTokenDigest:        digest,
			CloneRepo:              true,
			ServicePortalIntercept: false,
		})

		if _, exists := sb.Labels[LabelServicePortalIntercept]; exists {
			t.Errorf("expected sandbox label %q to be absent", LabelServicePortalIntercept)
		}
		if _, exists := sb.Spec.PodTemplate.ObjectMeta.Labels[LabelServicePortalIntercept]; exists {
			t.Errorf("expected pod template label %q to be absent", LabelServicePortalIntercept)
		}
		for _, env := range sb.Spec.PodTemplate.Spec.Containers[0].Env {
			for _, caEnv := range ServicePortalCAEnvironmentVariables() {
				if env.Name == caEnv.Name {
					t.Errorf("expected agent env %s to be absent when intercept disabled", caEnv.Name)
				}
			}
		}
		for _, initContainer := range sb.Spec.PodTemplate.Spec.InitContainers {
			if initContainer.Name == RepoCheckoutInitContainerName {
				for _, env := range initContainer.Env {
					if env.Name == "GIT_SSL_CAINFO" {
						t.Errorf("expected checkout-repo env GIT_SSL_CAINFO to be absent when intercept disabled")
					}
				}
			}
		}
	})
}

func TestBuildEvalSandbox_KindCluster(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-run-kind",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("auth-token-kind")

	t.Run("kind-cluster enabled adds nodeSelector, toleration, dind sidecar, and DOCKER_HOST", func(t *testing.T) {
		sandbox := BuildEvalSandbox(run, "kind-task", EvalSandboxConfig{
			Namespace:       "eval-runner-sandbox",
			Image:           "kube-agents-eval:v1",
			AuthTokenDigest: digest,
			SandboxEval:     true,
			KindCluster:     true,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec

		expectedNodeSelector := map[string]string{
			KindNodeSelectorLabel: "true",
		}
		if !reflect.DeepEqual(podSpec.NodeSelector, expectedNodeSelector) {
			t.Errorf("NodeSelector = %v, want %v", podSpec.NodeSelector, expectedNodeSelector)
		}
		expectedTolerations := []corev1.Toleration{
			{
				Key:      KindNodeSelectorLabel,
				Operator: corev1.TolerationOpEqual,
				Value:    "true",
				Effect:   corev1.TaintEffectNoSchedule,
			},
		}
		if !reflect.DeepEqual(podSpec.Tolerations, expectedTolerations) {
			t.Errorf("Tolerations = %+v, want %+v", podSpec.Tolerations, expectedTolerations)
		}

		if len(podSpec.Containers) != 2 {
			t.Fatalf("len(Containers) = %d, want 2", len(podSpec.Containers))
		}

		taskContainer := podSpec.Containers[0]
		if taskContainer.Name != EvalContainerName {
			t.Errorf("Containers[0].Name = %q, want %q", taskContainer.Name, EvalContainerName)
		}
		dockerHostFound := false
		for _, environmentVariable := range taskContainer.Env {
			if environmentVariable.Name == "DOCKER_HOST" {
				dockerHostFound = true
				if environmentVariable.Value != DockerInDockerHost {
					t.Errorf("DOCKER_HOST = %q, want %q", environmentVariable.Value, DockerInDockerHost)
				}
			}
		}
		if !dockerHostFound {
			t.Errorf("expected task container env to contain DOCKER_HOST=%q", DockerInDockerHost)
		}

		sidecarContainer := podSpec.Containers[1]
		if sidecarContainer.Name != DockerInDockerContainerName {
			t.Errorf("sidecar Name = %q, want %q", sidecarContainer.Name, DockerInDockerContainerName)
		}
		if sidecarContainer.Image != DockerInDockerImage {
			t.Errorf("sidecar Image = %q, want %q", sidecarContainer.Image, DockerInDockerImage)
		}
		if sidecarContainer.SecurityContext == nil || sidecarContainer.SecurityContext.Privileged == nil || !*sidecarContainer.SecurityContext.Privileged {
			t.Errorf("sidecar SecurityContext.Privileged = %v, want true", sidecarContainer.SecurityContext)
		}

		tlsCertDirFound := false
		for _, environmentVariable := range sidecarContainer.Env {
			if environmentVariable.Name == "DOCKER_TLS_CERTDIR" {
				tlsCertDirFound = true
				if environmentVariable.Value != "" {
					t.Errorf("DOCKER_TLS_CERTDIR = %q, want empty string", environmentVariable.Value)
				}
			}
		}
		if !tlsCertDirFound {
			t.Errorf("expected sidecar env to contain DOCKER_TLS_CERTDIR=\"\"")
		}

		dockerPortFound := false
		for _, port := range sidecarContainer.Ports {
			if port.ContainerPort == DockerInDockerPort && port.Protocol == corev1.ProtocolTCP {
				dockerPortFound = true
			}
		}
		if !dockerPortFound {
			t.Errorf("expected sidecar Ports to expose TCP port %d, got %+v", DockerInDockerPort, sidecarContainer.Ports)
		}

		if sidecarContainer.ReadinessProbe == nil || sidecarContainer.ReadinessProbe.TCPSocket == nil || sidecarContainer.ReadinessProbe.TCPSocket.Port.IntVal != DockerInDockerPort {
			t.Errorf("expected sidecar TCP readiness probe on port %d, got %+v", DockerInDockerPort, sidecarContainer.ReadinessProbe)
		}

		expectedCPURequest := resource.MustParse(DefaultDockerInDockerCPURequest)
		expectedMemoryRequest := resource.MustParse(DefaultDockerInDockerMemoryRequest)
		expectedEphemeralStorageRequest := resource.MustParse(DefaultDockerInDockerEphemeralStorageRequest)
		expectedCPULimit := resource.MustParse("4")
		expectedMemoryLimit := resource.MustParse("8Gi")

		if sidecarContainer.Resources.Requests.Cpu().Cmp(expectedCPURequest) != 0 {
			t.Errorf("sidecar CPU request = %v, want %v", sidecarContainer.Resources.Requests.Cpu(), expectedCPURequest)
		}
		if sidecarContainer.Resources.Requests.Memory().Cmp(expectedMemoryRequest) != 0 {
			t.Errorf("sidecar Memory request = %v, want %v", sidecarContainer.Resources.Requests.Memory(), expectedMemoryRequest)
		}
		if sidecarContainer.Resources.Requests.StorageEphemeral().Cmp(expectedEphemeralStorageRequest) != 0 {
			t.Errorf("sidecar EphemeralStorage request = %v, want %v", sidecarContainer.Resources.Requests.StorageEphemeral(), expectedEphemeralStorageRequest)
		}
		if sidecarContainer.Resources.Limits.Cpu().Cmp(expectedCPULimit) != 0 {
			t.Errorf("sidecar CPU limit = %v, want %v", sidecarContainer.Resources.Limits.Cpu(), expectedCPULimit)
		}
		if sidecarContainer.Resources.Limits.Memory().Cmp(expectedMemoryLimit) != 0 {
			t.Errorf("sidecar Memory limit = %v, want %v", sidecarContainer.Resources.Limits.Memory(), expectedMemoryLimit)
		}
	})

	t.Run("kind-cluster honors custom limits and falls back to defaults for omitted keys", func(t *testing.T) {
		testCases := []struct {
			name                  string
			kindClusterLimits     corev1.ResourceList
			expectedCPURequest    string
			expectedMemoryRequest string
			expectedCPULimit      string
			expectedMemoryLimit   string
		}{
			{
				name: "custom cpu and memory",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("8"),
					corev1.ResourceMemory: resource.MustParse("16Gi"),
				},
				expectedCPURequest:    DefaultDockerInDockerCPURequest,
				expectedMemoryRequest: DefaultDockerInDockerMemoryRequest,
				expectedCPULimit:      "8",
				expectedMemoryLimit:   "16Gi",
			},
			{
				name: "custom cpu only falls back to default memory",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceCPU: resource.MustParse("6"),
				},
				expectedCPURequest:    DefaultDockerInDockerCPURequest,
				expectedMemoryRequest: DefaultDockerInDockerMemoryRequest,
				expectedCPULimit:      "6",
				expectedMemoryLimit:   DefaultDockerInDockerMemoryLimit,
			},
			{
				name: "custom memory only falls back to default cpu",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceMemory: resource.MustParse("12Gi"),
				},
				expectedCPURequest:    DefaultDockerInDockerCPURequest,
				expectedMemoryRequest: DefaultDockerInDockerMemoryRequest,
				expectedCPULimit:      DefaultDockerInDockerCPULimit,
				expectedMemoryLimit:   "12Gi",
			},
			{
				name: "custom limits smaller than default requests clamp requests to limits",
				kindClusterLimits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("1"),
					corev1.ResourceMemory: resource.MustParse("2Gi"),
				},
				expectedCPURequest:    "1",
				expectedMemoryRequest: "2Gi",
				expectedCPULimit:      "1",
				expectedMemoryLimit:   "2Gi",
			},
		}

		expectedEphemeralStorageRequest := resource.MustParse(DefaultDockerInDockerEphemeralStorageRequest)
		taskLimits := corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("4Gi"),
		}

		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				sandbox := BuildEvalSandbox(run, "kind-custom-limits-task", EvalSandboxConfig{
					Namespace:       "eval-runner-sandbox",
					Image:           "kube-agents-eval:v1",
					AuthTokenDigest: digest,
					SandboxEval:     true,
					KindCluster:     true,
					DockerLimits:    testCase.kindClusterLimits,
					Limits:          taskLimits,
				})

				containers := sandbox.Spec.PodTemplate.Spec.Containers
				if len(containers) != 2 {
					t.Fatalf("len(Containers) = %d, want 2", len(containers))
				}

				taskContainer := containers[0]
				if taskContainer.Resources.Limits.Cpu().Cmp(resource.MustParse("2")) != 0 {
					t.Errorf("task CPU limit = %v, want 2", taskContainer.Resources.Limits.Cpu())
				}
				if taskContainer.Resources.Limits.Memory().Cmp(resource.MustParse("4Gi")) != 0 {
					t.Errorf("task Memory limit = %v, want 4Gi", taskContainer.Resources.Limits.Memory())
				}

				sidecarContainer := containers[1]
				if sidecarContainer.Resources.Requests.Cpu().Cmp(resource.MustParse(testCase.expectedCPURequest)) != 0 {
					t.Errorf("sidecar CPU request = %v, want %s", sidecarContainer.Resources.Requests.Cpu(), testCase.expectedCPURequest)
				}
				if sidecarContainer.Resources.Requests.Memory().Cmp(resource.MustParse(testCase.expectedMemoryRequest)) != 0 {
					t.Errorf("sidecar Memory request = %v, want %s", sidecarContainer.Resources.Requests.Memory(), testCase.expectedMemoryRequest)
				}
				if sidecarContainer.Resources.Requests.StorageEphemeral().Cmp(expectedEphemeralStorageRequest) != 0 {
					t.Errorf("sidecar EphemeralStorage request = %v, want %v", sidecarContainer.Resources.Requests.StorageEphemeral(), expectedEphemeralStorageRequest)
				}
				if sidecarContainer.Resources.Limits.Cpu().Cmp(resource.MustParse(testCase.expectedCPULimit)) != 0 {
					t.Errorf("sidecar CPU limit = %v, want %s", sidecarContainer.Resources.Limits.Cpu(), testCase.expectedCPULimit)
				}
				if sidecarContainer.Resources.Limits.Memory().Cmp(resource.MustParse(testCase.expectedMemoryLimit)) != 0 {
					t.Errorf("sidecar Memory limit = %v, want %s", sidecarContainer.Resources.Limits.Memory(), testCase.expectedMemoryLimit)
				}
			})
		}
	})

	t.Run("non-kind sandbox leaves nodeSelector, dind sidecar, DOCKER_HOST, and security contexts unchanged", func(t *testing.T) {
		for _, sandboxTask := range []bool{false, true} {
			sandbox := BuildEvalSandbox(run, "regular-task", EvalSandboxConfig{
				Namespace:       "eval-runner-sandbox",
				Image:           "regular-eval:v1",
				AuthTokenDigest: digest,
				SandboxEval:     sandboxTask,
				KindCluster:     false,
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			if len(podSpec.NodeSelector) != 0 {
				t.Errorf("SandboxEval=%v: expected empty NodeSelector, got %v", sandboxTask, podSpec.NodeSelector)
			}
			if len(podSpec.Tolerations) != 0 {
				t.Errorf("SandboxEval=%v: expected empty Tolerations, got %+v", sandboxTask, podSpec.Tolerations)
			}
			if len(podSpec.Containers) != 1 {
				t.Fatalf("SandboxEval=%v: len(Containers) = %d, want 1", sandboxTask, len(podSpec.Containers))
			}
			for _, environmentVariable := range podSpec.Containers[0].Env {
				if environmentVariable.Name == "DOCKER_HOST" {
					t.Errorf("SandboxEval=%v: expected DOCKER_HOST to be absent on non-kind sandbox", sandboxTask)
				}
			}
			if !sandboxTask {
				if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsNonRoot == nil || !*podSpec.SecurityContext.RunAsNonRoot {
					t.Errorf("expected non-sandbox task pod SecurityContext.RunAsNonRoot to remain true")
				}
				taskSecurityContext := podSpec.Containers[0].SecurityContext
				if taskSecurityContext == nil || taskSecurityContext.AllowPrivilegeEscalation == nil || *taskSecurityContext.AllowPrivilegeEscalation {
					t.Errorf("expected non-sandbox task container AllowPrivilegeEscalation to remain false")
				}
			} else {
				taskSecurityContext := podSpec.Containers[0].SecurityContext
				if taskSecurityContext == nil || taskSecurityContext.Privileged != nil {
					t.Errorf("expected non-kind sandbox task container Privileged to remain nil, got %+v", taskSecurityContext)
				}
			}
		}
	})
}

func TestBuildEvalSandbox_RegistryServicePortal(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-registry-run",
			Namespace: "eval-runner",
			UID:       "uid-registry-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/kube-agents.git",
				Commit: "abcdef123456",
			},
		},
	}
	digest := AuthTokenDigest("token-registry")
	const registryHost = "registry-service-portal.eval-runner-service-portals.svc"

	t.Run("injects EVAL_IMAGE_REGISTRY without DinD --insecure-registry when enabled on kind-cluster sandbox", func(t *testing.T) {
		sandbox := BuildEvalSandbox(run, "kind-registry-task", EvalSandboxConfig{
			Namespace:       "eval-runner-sandbox",
			Image:           "kube-agents-eval:v1",
			AuthTokenDigest: digest,
			SandboxEval:     true,
			KindCluster:     true,
			ImageRegistry:   registryHost,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if len(podSpec.Containers) != 2 {
			t.Fatalf("len(Containers) = %d, want 2", len(podSpec.Containers))
		}

		taskContainer := podSpec.Containers[0]
		foundRegistryEnvironmentVariable := false
		for _, environmentVariable := range taskContainer.Env {
			if environmentVariable.Name == EvalImageRegistryEnvironmentVariable {
				foundRegistryEnvironmentVariable = true
				if environmentVariable.Value != registryHost {
					t.Errorf("%s = %q, want %q", EvalImageRegistryEnvironmentVariable, environmentVariable.Value, registryHost)
				}
			}
		}
		if !foundRegistryEnvironmentVariable {
			t.Errorf("expected task container env to contain %s=%q", EvalImageRegistryEnvironmentVariable, registryHost)
		}

		sidecarContainer := podSpec.Containers[1]
		if sidecarContainer.Name != DockerInDockerContainerName {
			t.Fatalf("sidecar Name = %q, want %q", sidecarContainer.Name, DockerInDockerContainerName)
		}
		if len(sidecarContainer.Args) != 0 {
			t.Errorf("expected empty sidecar Args (HTTPS via service portal), got %v", sidecarContainer.Args)
		}
	})

	t.Run("injects EVAL_IMAGE_REGISTRY on non-kind task sandboxes when enabled", func(t *testing.T) {
		for _, sandboxTask := range []bool{false, true} {
			sandbox := BuildEvalSandbox(run, "regular-registry-task", EvalSandboxConfig{
				Namespace:       "eval-runner-sandbox",
				Image:           "regular-eval:v1",
				AuthTokenDigest: digest,
				SandboxEval:     sandboxTask,
				KindCluster:     false,
				ImageRegistry:   registryHost,
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			if len(podSpec.Containers) != 1 {
				t.Fatalf("SandboxEval=%v: len(Containers) = %d, want 1", sandboxTask, len(podSpec.Containers))
			}

			foundRegistryEnvironmentVariable := false
			for _, environmentVariable := range podSpec.Containers[0].Env {
				if environmentVariable.Name == EvalImageRegistryEnvironmentVariable {
					foundRegistryEnvironmentVariable = true
					if environmentVariable.Value != registryHost {
						t.Errorf("SandboxEval=%v: %s = %q, want %q", sandboxTask, EvalImageRegistryEnvironmentVariable, environmentVariable.Value, registryHost)
					}
				}
			}
			if !foundRegistryEnvironmentVariable {
				t.Errorf("SandboxEval=%v: expected task container env to contain %s=%q", sandboxTask, EvalImageRegistryEnvironmentVariable, registryHost)
			}
		}
	})

	t.Run("omits EVAL_IMAGE_REGISTRY and DinD args when disabled", func(t *testing.T) {
		for _, kindCluster := range []bool{false, true} {
			sandbox := BuildEvalSandbox(run, "disabled-registry-task", EvalSandboxConfig{
				Namespace:       "eval-runner-sandbox",
				Image:           "regular-eval:v1",
				AuthTokenDigest: digest,
				SandboxEval:     true,
				KindCluster:     kindCluster,
				ImageRegistry:   "",
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			for _, environmentVariable := range podSpec.Containers[0].Env {
				if environmentVariable.Name == EvalImageRegistryEnvironmentVariable {
					t.Errorf("KindCluster=%v: expected %s to be absent when ImageRegistry is empty", kindCluster, EvalImageRegistryEnvironmentVariable)
				}
			}
			if kindCluster {
				if len(podSpec.Containers) != 2 {
					t.Fatalf("KindCluster=true: len(Containers) = %d, want 2", len(podSpec.Containers))
				}
				if len(podSpec.Containers[1].Args) != 0 {
					t.Errorf("expected empty sidecar Args when ImageRegistry is empty, got %v", podSpec.Containers[1].Args)
				}
			}
		}
	})
}

func TestBuildPrebuildSandbox(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-prebuild-run",
			Namespace: "eval-runner",
			UID:       "uid-prebuild-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/repo.git",
				Commit: "abcdef1234567890",
			},
		},
	}

	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"./scripts/prebuild.sh"},
		Resources: []v1alpha1.ManifestResource{
			{
				Type: v1alpha1.ResourceTypeSandbox,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
			{
				Type: v1alpha1.ResourceTypeKindCluster,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("6"),
					corev1.ResourceMemory: resource.MustParse("12Gi"),
				},
			},
		},
	}

	sandbox := BuildPrebuildSandbox(run, "kind-images", EvalSandboxConfig{
		Namespace:              "eval-runner-sandbox",
		ControllerInstance:     "controller-1",
		Image:                  prebuild.Image,
		AuthTokenDigest:        AuthTokenDigest("secret-token"),
		CloneRepo:              true,
		KindCluster:            true,
		DockerLimits:           PrebuildDockerResourceLimits(prebuild),
		Limits:                 PrebuildResourceLimits(prebuild),
		ServicePortalIntercept: true,
	})

	if sandbox.Name != PrebuildSandboxNameForRun(run.Name, "kind-images") {
		t.Errorf("sandbox.Name = %q, want %q", sandbox.Name, PrebuildSandboxNameForRun(run.Name, "kind-images"))
	}
	if len(sandbox.Name) > 63 {
		t.Errorf("sandbox.Name exceeds 63 chars: %q", sandbox.Name)
	}
	if sandbox.Labels[LabelRole] != RolePrebuild {
		t.Errorf("LabelRole = %q, want %q", sandbox.Labels[LabelRole], RolePrebuild)
	}
	if sandbox.Labels[LabelSandbox] != "true" {
		t.Errorf("LabelSandbox = %q, want true", sandbox.Labels[LabelSandbox])
	}
	if sandbox.Labels[LabelServicePortalIntercept] != "true" {
		t.Errorf("LabelServicePortalIntercept = %q, want true", sandbox.Labels[LabelServicePortalIntercept])
	}
	if sandbox.Annotations[AnnotationPrebuildName] != "kind-images" {
		t.Errorf("AnnotationPrebuildName = %q, want kind-images", sandbox.Annotations[AnnotationPrebuildName])
	}
	if sandbox.Annotations[AnnotationControllerInstance] != "controller-1" {
		t.Errorf("AnnotationControllerInstance = %q, want controller-1", sandbox.Annotations[AnnotationControllerInstance])
	}

	podSpec := sandbox.Spec.PodTemplate.Spec
	if len(podSpec.InitContainers) != 2 || podSpec.InitContainers[1].Name != RepoCheckoutInitContainerName {
		t.Fatalf("expected repo checkout init container, got %+v", podSpec.InitContainers)
	}
	if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != DockerInDockerContainerName {
		t.Fatalf("expected agent and dind containers, got %d containers", len(podSpec.Containers))
	}
	if podSpec.Containers[0].Image != "builder:v1" {
		t.Errorf("agent image = %q, want builder:v1", podSpec.Containers[0].Image)
	}
	if gotCPU := podSpec.Containers[0].Resources.Limits[corev1.ResourceCPU]; gotCPU.String() != "2" {
		t.Errorf("agent CPU limit = %q, want 2", gotCPU.String())
	}
	if gotMemory := podSpec.Containers[0].Resources.Limits[corev1.ResourceMemory]; gotMemory.String() != "4Gi" {
		t.Errorf("agent memory limit = %q, want 4Gi", gotMemory.String())
	}
	if gotDindCPU := podSpec.Containers[1].Resources.Limits[corev1.ResourceCPU]; gotDindCPU.String() != "6" {
		t.Errorf("dind CPU limit = %q, want 6", gotDindCPU.String())
	}
	if gotDindMemory := podSpec.Containers[1].Resources.Limits[corev1.ResourceMemory]; gotDindMemory.String() != "12Gi" {
		t.Errorf("dind memory limit = %q, want 12Gi", gotDindMemory.String())
	}
	if podSpec.NodeSelector[KindNodeSelectorLabel] != "true" {
		t.Errorf("expected kind node selector, got %v", podSpec.NodeSelector)
	}
	wantDinDTolerations := []corev1.Toleration{{
		Key:      KindNodeSelectorLabel,
		Operator: corev1.TolerationOpEqual,
		Value:    "true",
		Effect:   corev1.TaintEffectNoSchedule,
	}}
	if !reflect.DeepEqual(podSpec.Tolerations, wantDinDTolerations) {
		t.Errorf("prebuild Tolerations = %+v, want %+v", podSpec.Tolerations, wantDinDTolerations)
	}

	longRunName := strings.Repeat("a", 55)
	longPrebuildName := strings.Repeat("b", 55)
	if name := PrebuildSandboxNameForRun(longRunName, longPrebuildName); len(name) > 63 {
		t.Errorf("long PrebuildSandboxNameForRun exceeds 63 chars: len=%d (%q)", len(name), name)
	}
	if secretName := PrebuildAuthSecretNameForRun(longRunName, longPrebuildName); len(secretName) > 63 {
		t.Errorf("long PrebuildAuthSecretNameForRun exceeds 63 chars: len=%d (%q)", len(secretName), secretName)
	}
}

func TestBuildEvalSetSandbox(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "my-taskset-run",
			Namespace: "eval-runner",
			UID:       "uid-taskset-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/repo.git",
				Commit: "abcdef1234567890",
			},
		},
	}

	evalSet := v1alpha1.ManifestEvalSet{
		Name:  "kind-suite",
		Image: "suite-runner:v2",
		Resources: []v1alpha1.ManifestResource{
			{
				Type: v1alpha1.ResourceTypeSandbox,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
			{
				Type: v1alpha1.ResourceTypeKindCluster,
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("6"),
					corev1.ResourceMemory: resource.MustParse("12Gi"),
				},
			},
		},
	}

	fingerprint := EvalSetCompatibilityFingerprint(EvalSetCompatibilitySpec{
		RepoURL:                run.Spec.Repo.URL,
		RepoCommit:             run.Spec.Repo.Commit,
		EvalSetName:            evalSet.Name,
		Image:                  evalSet.Image,
		Resources:              evalSet.Resources,
		ImageRegistry:          "registry.service-portal.local",
		ServicePortalIntercept: true,
	})
	sandbox := BuildEvalSetSandbox(run, evalSet.Name, "1", EvalSandboxConfig{
		Namespace:              "eval-runner-sandbox",
		ControllerInstance:     "controller-1",
		Image:                  evalSet.Image,
		AuthTokenDigest:        AuthTokenDigest("secret-token"),
		CloneRepo:              true,
		KindCluster:            true,
		DockerLimits:           EvalSetDockerResourceLimits(evalSet),
		Limits:                 EvalSetResourceLimits(evalSet),
		ServicePortalIntercept: true,
		ImageRegistry:          "registry.service-portal.local",
		EvalSetFingerprint:     fingerprint,
	})

	if sandbox.Name != EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1") {
		t.Errorf("sandbox.Name = %q, want %q", sandbox.Name, EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1"))
	}
	if len(sandbox.Name) > 63 {
		t.Errorf("sandbox.Name exceeds 63 chars: %q", sandbox.Name)
	}
	if sandbox.Labels[LabelRole] != RoleEvalSet {
		t.Errorf("LabelRole = %q, want %q", sandbox.Labels[LabelRole], RoleEvalSet)
	}
	if sandbox.Labels[LabelServicePortalIntercept] != "true" {
		t.Errorf("LabelServicePortalIntercept = %q, want true", sandbox.Labels[LabelServicePortalIntercept])
	}
	if sandbox.Annotations[AnnotationEvalSetName] != "kind-suite" {
		t.Errorf("AnnotationEvalSetName = %q, want kind-suite", sandbox.Annotations[AnnotationEvalSetName])
	}
	if sandbox.Annotations[AnnotationEvalSetSandboxID] != "1" {
		t.Errorf("AnnotationEvalSetSandboxID = %q, want 1", sandbox.Annotations[AnnotationEvalSetSandboxID])
	}
	if sandbox.Annotations[AnnotationEvalSetFingerprint] != fingerprint {
		t.Errorf("AnnotationEvalSetFingerprint = %q, want %q", sandbox.Annotations[AnnotationEvalSetFingerprint], fingerprint)
	}
	if sandbox.Annotations[AnnotationControllerInstance] != "controller-1" {
		t.Errorf("AnnotationControllerInstance = %q, want controller-1", sandbox.Annotations[AnnotationControllerInstance])
	}

	podSpec := sandbox.Spec.PodTemplate.Spec
	if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != DockerInDockerContainerName {
		t.Fatalf("expected agent and dind containers, got %d containers", len(podSpec.Containers))
	}
	wantDinDNodeSelector := map[string]string{KindNodeSelectorLabel: "true"}
	wantDinDTolerations := []corev1.Toleration{{
		Key:      KindNodeSelectorLabel,
		Operator: corev1.TolerationOpEqual,
		Value:    "true",
		Effect:   corev1.TaintEffectNoSchedule,
	}}
	if !reflect.DeepEqual(podSpec.NodeSelector, wantDinDNodeSelector) {
		t.Errorf("evalSet NodeSelector = %v, want %v", podSpec.NodeSelector, wantDinDNodeSelector)
	}
	if !reflect.DeepEqual(podSpec.Tolerations, wantDinDTolerations) {
		t.Errorf("evalSet Tolerations = %+v, want %+v", podSpec.Tolerations, wantDinDTolerations)
	}

	dockerEvalSetSandbox := BuildEvalSetSandbox(run, "docker-suite", "1", EvalSandboxConfig{
		Namespace:       "eval-runner-sandbox",
		Image:           "suite-runner:v2",
		AuthTokenDigest: AuthTokenDigest("secret-token"),
		Docker:          true,
	})
	if !reflect.DeepEqual(dockerEvalSetSandbox.Spec.PodTemplate.Spec.NodeSelector, wantDinDNodeSelector) {
		t.Errorf("docker evalSet NodeSelector = %v, want %v", dockerEvalSetSandbox.Spec.PodTemplate.Spec.NodeSelector, wantDinDNodeSelector)
	}
	if !reflect.DeepEqual(dockerEvalSetSandbox.Spec.PodTemplate.Spec.Tolerations, wantDinDTolerations) {
		t.Errorf("docker evalSet Tolerations = %+v, want %+v", dockerEvalSetSandbox.Spec.PodTemplate.Spec.Tolerations, wantDinDTolerations)
	}
	if podSpec.Containers[0].Image != "suite-runner:v2" {
		t.Errorf("agent image = %q, want suite-runner:v2", podSpec.Containers[0].Image)
	}
	if gotCPU := podSpec.Containers[0].Resources.Limits[corev1.ResourceCPU]; gotCPU.String() != "2" {
		t.Errorf("agent CPU limit = %q, want 2", gotCPU.String())
	}
	if gotDindCPU := podSpec.Containers[1].Resources.Limits[corev1.ResourceCPU]; gotDindCPU.String() != "6" {
		t.Errorf("dind CPU limit = %q, want 6", gotDindCPU.String())
	}
	foundRegistryEnv := false
	for _, envVar := range podSpec.Containers[0].Env {
		if envVar.Name == EvalImageRegistryEnvironmentVariable && envVar.Value == "registry.service-portal.local" {
			foundRegistryEnv = true
		}
	}
	if !foundRegistryEnv {
		t.Errorf("expected %s=registry.service-portal.local in container env", EvalImageRegistryEnvironmentVariable)
	}

	if EvalSetSandboxNameForRun(run.Name, evalSet.Name, "1") == EvalSetSandboxNameForRun(run.Name, evalSet.Name, "2") {
		t.Errorf("expected distinct sandbox names for different sandboxIDs")
	}

	longRunName := strings.Repeat("a", 55)
	longTaskSetName := strings.Repeat("b", 55)
	if name := EvalSetSandboxNameForRun(longRunName, longTaskSetName, "42"); len(name) > 63 {
		t.Errorf("long EvalSetSandboxNameForRun exceeds 63 chars: len=%d (%q)", len(name), name)
	}
	if secretName := EvalSetAuthSecretNameForRun(longRunName, longTaskSetName, "42"); len(secretName) > 63 {
		t.Errorf("long EvalSetAuthSecretNameForRun exceeds 63 chars: len=%d (%q)", len(secretName), secretName)
	}
}

func TestBuildEvalSandbox_KindBootstrap(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-kind-bootstrap-run",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("token-kind-bootstrap")

	testCases := []struct {
		name                   string
		kindCluster            bool
		servicePortalIntercept bool
		wantBootstrap          bool
	}{
		{
			name:                   "kind-cluster with service portal intercept mounts bootstrap assets and env vars",
			kindCluster:            true,
			servicePortalIntercept: true,
			wantBootstrap:          true,
		},
		{
			name:                   "kind-cluster without service portal intercept omits bootstrap assets and env vars",
			kindCluster:            true,
			servicePortalIntercept: false,
			wantBootstrap:          false,
		},
		{
			name:                   "non-kind sandbox with service portal intercept omits bootstrap assets and env vars",
			kindCluster:            false,
			servicePortalIntercept: true,
			wantBootstrap:          false,
		},
		{
			name:                   "non-kind sandbox without service portal intercept omits bootstrap assets and env vars",
			kindCluster:            false,
			servicePortalIntercept: false,
			wantBootstrap:          false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			sandbox := BuildEvalSandbox(run, "kind-bootstrap-task", EvalSandboxConfig{
				Namespace:              "eval-runner-sandbox",
				Image:                  "kube-agents-eval:v1",
				AuthTokenDigest:        digest,
				SandboxEval:            true,
				KindCluster:            testCase.kindCluster,
				ServicePortalIntercept: testCase.servicePortalIntercept,
			})

			podSpec := sandbox.Spec.PodTemplate.Spec
			taskContainer := podSpec.Containers[0]

			environmentVariables := make(map[string]string, len(taskContainer.Env))
			for _, environmentVariable := range taskContainer.Env {
				environmentVariables[environmentVariable.Name] = environmentVariable.Value
			}

			var bootstrapMount *corev1.VolumeMount
			for index := range taskContainer.VolumeMounts {
				if taskContainer.VolumeMounts[index].Name == kindbootstrap.VolumeName {
					bootstrapMount = &taskContainer.VolumeMounts[index]
				}
			}

			var bootstrapVolume *corev1.Volume
			for index := range podSpec.Volumes {
				if podSpec.Volumes[index].Name == kindbootstrap.VolumeName {
					bootstrapVolume = &podSpec.Volumes[index]
				}
			}

			if testCase.wantBootstrap {
				for _, wantVariable := range kindbootstrap.EnvironmentVariables() {
					if got := environmentVariables[wantVariable.Name]; got != wantVariable.Value {
						t.Errorf("task env %s = %q, want %q", wantVariable.Name, got, wantVariable.Value)
					}
				}
				if bootstrapMount == nil {
					t.Fatalf("expected volumeMount %q to be present", kindbootstrap.VolumeName)
				}
				if bootstrapMount.MountPath != kindbootstrap.MountPath || !bootstrapMount.ReadOnly {
					t.Errorf("bootstrap volumeMount = %+v, want MountPath=%q ReadOnly=true", *bootstrapMount, kindbootstrap.MountPath)
				}
				if bootstrapVolume == nil || bootstrapVolume.ConfigMap == nil {
					t.Fatalf("expected ConfigMap volume %q to be present", kindbootstrap.VolumeName)
				}
				if bootstrapVolume.ConfigMap.Name != kindbootstrap.ConfigMapName {
					t.Errorf("bootstrap ConfigMap volume Name = %q, want %q", bootstrapVolume.ConfigMap.Name, kindbootstrap.ConfigMapName)
				}
				if len(podSpec.Containers) != 2 {
					t.Fatalf("expected dind sidecar container, got %d containers", len(podSpec.Containers))
				}
				for _, sidecarMount := range podSpec.Containers[1].VolumeMounts {
					if sidecarMount.Name == kindbootstrap.VolumeName {
						t.Errorf("did not expect bootstrap mount on dind sidecar container")
					}
				}
			} else {
				for _, unexpectedVariable := range kindbootstrap.EnvironmentVariables() {
					if _, exists := environmentVariables[unexpectedVariable.Name]; exists {
						t.Errorf("expected task env %s to be absent", unexpectedVariable.Name)
					}
				}
				if bootstrapMount != nil {
					t.Errorf("expected bootstrap volumeMount to be absent, got %+v", *bootstrapMount)
				}
				if bootstrapVolume != nil {
					t.Errorf("expected bootstrap ConfigMap volume to be absent, got %+v", *bootstrapVolume)
				}
			}
		})
	}
}

func TestBuildPrebuildSandbox_BuildKitCache(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "prebuild-buildkit-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abcdef123456"},
		},
	}
	digest := AuthTokenDigest("token-buildkit-cache")
	scope := buildkitcache.Scope{
		Repository: "registry-service-portal.eval-runner-service-portals.svc/buildkit-cache/gke-labs_kube-agents/kind-images",
		Mode:       buildkitcache.ModeReadWrite,
	}

	t.Run("injects 3 BuildKit env vars and mounts daemon.json into DinD sidecar", func(t *testing.T) {
		sandbox := BuildPrebuildSandbox(run, "kind-images", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			Image:                  "builder:v1",
			AuthTokenDigest:        digest,
			KindCluster:            true,
			ServicePortalIntercept: true,
			BuildKitCache:          &scope,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		agentEnv := make(map[string]string, len(podSpec.Containers[0].Env))
		for _, envVar := range podSpec.Containers[0].Env {
			agentEnv[envVar.Name] = envVar.Value
		}
		if agentEnv[buildkitcache.DockerBuildKitEnvironmentVariable] != "1" ||
			agentEnv[buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable] != scope.Repository ||
			agentEnv[buildkitcache.EvalBuildKitCacheModeEnvironmentVariable] != string(buildkitcache.ModeReadWrite) {
			t.Fatalf("unexpected BuildKit env vars: %+v", agentEnv)
		}

		var dindMount *corev1.VolumeMount
		for i := range podSpec.Containers[1].VolumeMounts {
			if podSpec.Containers[1].VolumeMounts[i].MountPath == kindbootstrap.DockerDaemonConfigMountPath {
				dindMount = &podSpec.Containers[1].VolumeMounts[i]
			}
		}
		if dindMount == nil ||
			dindMount.Name != kindbootstrap.VolumeName ||
			dindMount.SubPath != kindbootstrap.DockerDaemonConfigKey ||
			!dindMount.ReadOnly {
			t.Fatalf("expected read-only dind daemon.json mount from %s, got %+v", kindbootstrap.VolumeName, dindMount)
		}

		kindBootstrapVolumes := 0
		for _, volume := range podSpec.Volumes {
			if volume.Name == kindbootstrap.VolumeName && volume.ConfigMap != nil && volume.ConfigMap.Name == kindbootstrap.ConfigMapName {
				kindBootstrapVolumes++
			}
		}
		if kindBootstrapVolumes != 1 {
			t.Errorf("expected exactly 1 %s ConfigMap volume, got %d", kindbootstrap.VolumeName, kindBootstrapVolumes)
		}
	})

	t.Run("omits BuildKit wiring when scope is nil or non-kind", func(t *testing.T) {
		for _, config := range []EvalSandboxConfig{
			{Namespace: "eval-runner-sandbox", Image: "builder:v1", AuthTokenDigest: digest, KindCluster: true},
			{Namespace: "eval-runner-sandbox", Image: "builder:v1", AuthTokenDigest: digest, KindCluster: false, BuildKitCache: &scope},
		} {
			sandbox := BuildPrebuildSandbox(run, "kind-images", config)
			for _, envVar := range sandbox.Spec.PodTemplate.Spec.Containers[0].Env {
				if envVar.Name == buildkitcache.EvalBuildKitCacheRepoEnvironmentVariable {
					t.Errorf("expected %s to be absent", envVar.Name)
				}
			}
			for _, volume := range sandbox.Spec.PodTemplate.Spec.Volumes {
				if volume.Name == kindbootstrap.VolumeName {
					t.Errorf("expected %s volume to be absent", kindbootstrap.VolumeName)
				}
			}
		}
	})
}

func TestBuildEvalSandbox_GKEClusterKubeconfig(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "test-gke-run",
			Namespace: "eval-runner",
		},
	}
	digest := AuthTokenDigest("token-gke")
	gkeConfig := &GKEClusterConfig{
		Project:  "eval-fleet-1",
		Location: "us-central1",
		Name:     "seeded-1",
		Endpoint: "https://gke-seeded-1.us-central1.gke.goog",
	}

	sandbox := BuildEvalSetSandbox(run, "seeded-fleet", "1", EvalSandboxConfig{
		Namespace:              "eval-runner-sandbox",
		Image:                  "kube-agents-eval:v1",
		AuthTokenDigest:        digest,
		SandboxEval:            true,
		ServicePortalIntercept: true,
		GKECluster:             gkeConfig,
	})

	podSpec := sandbox.Spec.PodTemplate.Spec
	taskContainer := podSpec.Containers[0]

	envMap := make(map[string]string, len(taskContainer.Env))
	for _, envVar := range taskContainer.Env {
		envMap[envVar.Name] = envVar.Value
	}
	wantEnv := map[string]string{
		"KUBECONFIG":           GKEKubeconfigPath,
		"GKE_CLUSTER_NAME":     "seeded-1",
		"GKE_CLUSTER_LOCATION": "us-central1",
		"GKE_CLUSTER_PROJECT":  "eval-fleet-1",
		"GKE_CLUSTER_ENDPOINT": "https://gke-seeded-1.us-central1.gke.goog",
	}
	for key, wantValue := range wantEnv {
		if got := envMap[key]; got != wantValue {
			t.Errorf("task env %s = %q, want %q", key, got, wantValue)
		}
	}

	var kubeconfigMount *corev1.VolumeMount
	for index := range taskContainer.VolumeMounts {
		if taskContainer.VolumeMounts[index].Name == GKEKubeconfigVolumeName {
			kubeconfigMount = &taskContainer.VolumeMounts[index]
		}
	}
	if kubeconfigMount == nil || kubeconfigMount.MountPath != GKEKubeconfigDirectory || !kubeconfigMount.ReadOnly {
		t.Fatalf("expected read-only gke-kubeconfig mount at %q, got %+v", GKEKubeconfigDirectory, kubeconfigMount)
	}

	var kubeconfigVolume *corev1.Volume
	for index := range podSpec.Volumes {
		if podSpec.Volumes[index].Name == GKEKubeconfigVolumeName {
			kubeconfigVolume = &podSpec.Volumes[index]
		}
	}
	if kubeconfigVolume == nil || kubeconfigVolume.EmptyDir == nil {
		t.Fatalf("expected EmptyDir volume %q, got %+v", GKEKubeconfigVolumeName, kubeconfigVolume)
	}

	if len(podSpec.InitContainers) != 1 || podSpec.InitContainers[0].Name != SandboxdInitContainerName {
		t.Fatalf("expected kubeconfig writing folded into single %q initContainer, got %d initContainers", SandboxdInitContainerName, len(podSpec.InitContainers))
	}
	initContainer := &podSpec.InitContainers[0]
	if !strings.Contains(initContainer.Command[2], GKEKubeconfigPath) {
		t.Errorf("sandboxd-init command missing kubeconfig write to %q: %v", GKEKubeconfigPath, initContainer.Command)
	}
	var kubeconfigData string
	for _, envVar := range initContainer.Env {
		if envVar.Name == "KUBECONFIG_DATA" {
			kubeconfigData = envVar.Value
		}
	}
	if !strings.Contains(kubeconfigData, `server: "https://gke-seeded-1.us-central1.gke.goog"`) {
		t.Errorf("kubeconfig missing server URL:\n%s", kubeconfigData)
	}
	if !strings.Contains(kubeconfigData, `certificate-authority: "/etc/service-portal/ca/tls.crt"`) {
		t.Errorf("kubeconfig missing service-portal CA path:\n%s", kubeconfigData)
	}
	if !strings.Contains(kubeconfigData, `token: "service-portal-placeholder"`) {
		t.Errorf("kubeconfig missing placeholder token:\n%s", kubeconfigData)
	}
	if !strings.Contains(kubeconfigData, `current-context: "seeded-1"`) {
		t.Errorf("kubeconfig missing current-context:\n%s", kubeconfigData)
	}
}

func TestBuildWorkloadSandbox_EvalModelEnv(t *testing.T) {
	baseConfig := EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		Image:             "kube-agents-eval:v1",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   AuthTokenDigest("dummy-token"),
		SandboxEval:       true,
	}
	testCases := []struct {
		name      string
		model     string
		role      string
		inspect   bool
		wantValue string
	}{
		{name: "command-only eval trims model", model: "  google/gemini-2.5-pro  ", role: RoleSample, wantValue: "google/gemini-2.5-pro"},
		{name: "inspect eval sets model", model: "google/gemini-2.5-pro", role: RoleSample, inspect: true, wantValue: "google/gemini-2.5-pro"},
		{name: "evalSet sandbox trims model", model: "  google/gemini-2.5-pro  ", role: RoleEvalSet, wantValue: "google/gemini-2.5-pro"},
		{name: "prebuild sandbox omits model", model: "google/gemini-2.5-pro", role: RolePrebuild},
		{name: "eval sandbox omits whitespace model", model: "   ", role: RoleSample},
		{name: "evalSet sandbox omits empty model", model: "", role: RoleEvalSet},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "model-run", Namespace: "eval-runner"},
				Spec: v1alpha1.RunSpec{
					Repo:  v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abc1234"},
					Model: testCase.model,
				},
			}
			config := baseConfig
			config.SandboxEval = !testCase.inspect
			var envVars []corev1.EnvVar
			switch testCase.role {
			case RoleSample:
				envVars = BuildEvalSandbox(run, "k8s/debug-pod", config).Spec.PodTemplate.Spec.Containers[0].Env
			case RoleEvalSet:
				envVars = BuildEvalSetSandbox(run, "cluster-suite", "1", config).Spec.PodTemplate.Spec.Containers[0].Env
			case RolePrebuild:
				envVars = BuildPrebuildSandbox(run, "kind-images", config).Spec.PodTemplate.Spec.Containers[0].Env
			}
			var gotValue string
			var gotSet bool
			for _, envVar := range envVars {
				if envVar.Name == EvalModelEnvironmentVariable {
					gotValue, gotSet = envVar.Value, true
				}
			}
			wantSet := testCase.wantValue != ""
			if gotSet != wantSet || gotValue != testCase.wantValue {
				t.Errorf("%s = (%q, %v), want (%q, %v)", EvalModelEnvironmentVariable, gotValue, gotSet, testCase.wantValue, wantSet)
			}
		})
	}
}

func TestBuildWorkloadSandbox_EvalOutDirectoryEnv(t *testing.T) {
	authTokenDigest := AuthTokenDigest("dummy-token")
	baseConfig := EvalSandboxConfig{
		Namespace:         "eval-runner-sandbox",
		Image:             "kube-agents-eval:v1",
		SampleRunnerImage: "sample-runner:latest",
		AuthTokenDigest:   authTokenDigest,
		SandboxEval:       true,
	}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "out-dir-run", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "abc1234"},
		},
	}

	testCases := []struct {
		name      string
		role      string
		inspect   bool
		wantValue string
	}{
		{name: "sandbox eval exports EVAL_OUT_DIR", role: RoleSample, wantValue: SandboxOutMountPath},
		{name: "inspect eval exports EVAL_OUT_DIR", role: RoleSample, inspect: true, wantValue: SandboxOutMountPath},
		{name: "evalSet sandbox exports EVAL_OUT_DIR", role: RoleEvalSet, wantValue: SandboxOutMountPath},
		{name: "prebuild sandbox omits EVAL_OUT_DIR", role: RolePrebuild},
		{name: "discovery sandbox omits EVAL_OUT_DIR", role: RoleDiscovery},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			config := baseConfig
			config.SandboxEval = !testCase.inspect
			var container corev1.Container
			switch testCase.role {
			case RoleSample:
				container = BuildEvalSandbox(run, "k8s/debug-pod", config).Spec.PodTemplate.Spec.Containers[0]
			case RoleEvalSet:
				container = BuildEvalSetSandbox(run, "cluster-suite", "1", config).Spec.PodTemplate.Spec.Containers[0]
			case RolePrebuild:
				container = BuildPrebuildSandbox(run, "kind-images", config).Spec.PodTemplate.Spec.Containers[0]
			case RoleDiscovery:
				container = BuildSandbox(run, config.Namespace, authTokenDigest).Spec.PodTemplate.Spec.Containers[0]
			}

			var gotValue string
			var gotSet bool
			for _, envVar := range container.Env {
				if envVar.Name == EvalOutDirectoryEnvironmentVariable {
					gotValue, gotSet = envVar.Value, true
				}
			}
			wantSet := testCase.wantValue != ""
			if gotSet != wantSet || gotValue != testCase.wantValue {
				t.Errorf("%s = (%q, %v), want (%q, %v)", EvalOutDirectoryEnvironmentVariable, gotValue, gotSet, testCase.wantValue, wantSet)
			}
			if wantSet {
				var hasMatchingMount bool
				for _, mount := range container.VolumeMounts {
					if mount.Name == "workspace" && mount.MountPath == gotValue && mount.SubPath == "out" {
						hasMatchingMount = true
						break
					}
				}
				if !hasMatchingMount {
					t.Errorf("expected workspace SubPath \"out\" mounted at %q, got mounts %+v", gotValue, container.VolumeMounts)
				}
			}
		})
	}
}

func TestBuildWorkloadSandbox_Docker(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "docker-eval-run",
			Namespace: "eval-runner",
			UID:       "uid-docker-1",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/example/compose-bench.git",
				Commit: "abcdef1234567890",
			},
		},
	}

	wantDinDNodeSelector := map[string]string{
		KindNodeSelectorLabel: "true",
	}
	wantDinDTolerations := []corev1.Toleration{
		{
			Key:      KindNodeSelectorLabel,
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		},
	}

	t.Run("standalone docker eval sets DinD nodeSelector, toleration, DOCKER_* env, and workspace mount without kind bootstrap", func(t *testing.T) {
		sandbox := BuildEvalSandbox(run, "compose/multi-container", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			Image:                  "compose-eval:v1",
			AuthTokenDigest:        AuthTokenDigest("token-docker"),
			SandboxEval:            true,
			Docker:                 true,
			ServicePortalIntercept: true,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if !reflect.DeepEqual(podSpec.NodeSelector, wantDinDNodeSelector) {
			t.Errorf("standalone docker NodeSelector = %v, want %v", podSpec.NodeSelector, wantDinDNodeSelector)
		}
		if !reflect.DeepEqual(podSpec.Tolerations, wantDinDTolerations) {
			t.Errorf("standalone docker Tolerations = %+v, want %+v", podSpec.Tolerations, wantDinDTolerations)
		}
		if len(podSpec.Containers) != 2 || podSpec.Containers[1].Name != DockerInDockerContainerName {
			t.Fatalf("expected 2 containers with %q sidecar, got %d", DockerInDockerContainerName, len(podSpec.Containers))
		}

		envByName := make(map[string]string, len(podSpec.Containers[0].Env))
		for _, envVar := range podSpec.Containers[0].Env {
			envByName[envVar.Name] = envVar.Value
		}
		if got, ok := envByName["DOCKER_HOST"]; !ok || got != DockerInDockerHost {
			t.Errorf("DOCKER_HOST = (%q, %v), want (%q, true)", got, ok, DockerInDockerHost)
		}
		if got, ok := envByName["DOCKER_TLS_VERIFY"]; !ok || got != "" {
			t.Errorf("DOCKER_TLS_VERIFY = (%q, %v), want (\"\", true)", got, ok)
		}
		if got, ok := envByName["DOCKER_CERT_PATH"]; !ok || got != "" {
			t.Errorf("DOCKER_CERT_PATH = (%q, %v), want (\"\", true)", got, ok)
		}
		for _, kindEnv := range kindbootstrap.EnvironmentVariables() {
			if _, exists := envByName[kindEnv.Name]; exists {
				t.Errorf("standalone docker sandbox must not inject kind env var %s", kindEnv.Name)
			}
		}
		for _, mount := range podSpec.Containers[0].VolumeMounts {
			if mount.Name == kindbootstrap.VolumeName {
				t.Errorf("standalone docker sandbox must not mount %s volume on eval container", kindbootstrap.VolumeName)
			}
		}
		for _, volume := range podSpec.Volumes {
			if volume.Name == kindbootstrap.VolumeName {
				t.Errorf("standalone docker sandbox must not declare %s volume", kindbootstrap.VolumeName)
			}
		}

		workspaceMounted := false
		for _, mount := range podSpec.Containers[1].VolumeMounts {
			if mount.MountPath == "/workspace" {
				t.Errorf("dind sidecar must not mount /workspace, got %+v", mount)
			}
			if mount.Name == "workspace" && mount.MountPath == SandboxWorkspaceRoot && !mount.ReadOnly {
				workspaceMounted = true
			}
		}
		if !workspaceMounted {
			t.Errorf("expected dind sidecar to mount workspace at %q, got %+v", SandboxWorkspaceRoot, podSpec.Containers[1].VolumeMounts)
		}
		for _, container := range append(append([]corev1.Container{}, podSpec.InitContainers...), podSpec.Containers...) {
			for _, mount := range container.VolumeMounts {
				if mount.MountPath == "/workspace" {
					t.Errorf("container %q must not mount /workspace, got %+v", container.Name, mount)
				}
			}
		}
		if !slices.Contains(podSpec.Containers[0].Command, "--root-dir="+SandboxWorkspaceRoot) {
			t.Errorf("expected eval container command to contain --root-dir=%s, got %v", SandboxWorkspaceRoot, podSpec.Containers[0].Command)
		}
	})

	t.Run("docker prebuild with BuildKit cache sets DinD nodeSelector, toleration, and daemon.json only without kind bootstrap", func(t *testing.T) {
		scope := buildkitcache.Scope{
			Repository: "registry-example-compose-bench-12345678.eval-runner-service-portals.svc/buildkit-cache/example_compose-bench/images",
			Mode:       buildkitcache.ModeReadWrite,
		}
		sandbox := BuildPrebuildSandbox(run, "images", EvalSandboxConfig{
			Namespace:              "eval-runner-sandbox",
			Image:                  "builder:v1",
			AuthTokenDigest:        AuthTokenDigest("token-prebuild"),
			Docker:                 true,
			ServicePortalIntercept: true,
			BuildKitCache:          &scope,
		})

		podSpec := sandbox.Spec.PodTemplate.Spec
		if !reflect.DeepEqual(podSpec.NodeSelector, wantDinDNodeSelector) {
			t.Errorf("docker prebuild NodeSelector = %v, want %v", podSpec.NodeSelector, wantDinDNodeSelector)
		}
		if !reflect.DeepEqual(podSpec.Tolerations, wantDinDTolerations) {
			t.Errorf("docker prebuild Tolerations = %+v, want %+v", podSpec.Tolerations, wantDinDTolerations)
		}
		for _, envVar := range podSpec.Containers[0].Env {
			for _, kindEnv := range kindbootstrap.EnvironmentVariables() {
				if envVar.Name == kindEnv.Name {
					t.Errorf("docker prebuild must not inject kind env var %s", kindEnv.Name)
				}
			}
		}

		var foundDaemonMount bool
		for _, mount := range podSpec.Containers[1].VolumeMounts {
			if mount.MountPath == kindbootstrap.DockerDaemonConfigMountPath && mount.SubPath == kindbootstrap.DockerDaemonConfigKey && mount.ReadOnly {
				foundDaemonMount = true
			}
		}
		if !foundDaemonMount {
			t.Errorf("expected daemon.json mounted on docker prebuild dind sidecar, got %+v", podSpec.Containers[1].VolumeMounts)
		}
		var bootstrapVolume *corev1.Volume
		for i := range podSpec.Volumes {
			if podSpec.Volumes[i].Name == kindbootstrap.VolumeName {
				bootstrapVolume = &podSpec.Volumes[i]
			}
		}
		if bootstrapVolume == nil || len(bootstrapVolume.ConfigMap.Items) != 1 || bootstrapVolume.ConfigMap.Items[0].Key != kindbootstrap.DockerDaemonConfigKey {
			t.Errorf("expected ConfigMap volume with only daemon.json item, got %+v", bootstrapVolume)
		}
	})
}

func TestSandboxWorkspaceRootForPod(t *testing.T) {
	testCases := []struct {
		name string
		pod  *corev1.Pod
		want string
	}{
		{
			name: "nil pod falls back to SandboxWorkspaceRoot",
			pod:  nil,
			want: SandboxWorkspaceRoot,
		},
		{
			name: "pre-rollout pod with --root-dir=/workspace",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "eval", Command: []string{"/sandboxd-bin/sandboxd", "--root-dir=/workspace", "--rest-port=8080"}},
					},
				},
			},
			want: "/workspace",
		},
		{
			name: "post-rollout pod with --root-dir=/var/lib/eval-runner",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "eval", Command: []string{"/sandboxd-bin/sandboxd", "--root-dir=" + SandboxWorkspaceRoot}},
					},
				},
			},
			want: SandboxWorkspaceRoot,
		},
		{
			name: "separate --root-dir argument in Args",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "dind", Command: []string{"dockerd"}},
						{Name: "eval", Args: []string{"--root-dir", "/workspace"}},
					},
				},
			},
			want: "/workspace",
		},
		{
			name: "pod without --root-dir flag falls back to SandboxWorkspaceRoot",
			pod: &corev1.Pod{
				Spec: corev1.PodSpec{
					Containers: []corev1.Container{
						{Name: "eval", Command: []string{"/sandboxd-bin/sandboxd"}},
					},
				},
			},
			want: SandboxWorkspaceRoot,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := SandboxWorkspaceRootForPod(testCase.pod); got != testCase.want {
				t.Errorf("SandboxWorkspaceRootForPod() = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestBuildGitMirrorSandbox(t *testing.T) {
	sandbox, err := BuildGitMirrorSandbox("", AuthTokenDigest("secret"), "32Gi", SandboxOptions{SandboxdImage: "custom-sandboxd:v1"})
	if err != nil {
		t.Fatalf("BuildGitMirrorSandbox failed: %v", err)
	}
	if sandbox.Labels[LabelRole] != RoleGitMirror || sandbox.Labels[LabelSandbox] != "true" {
		t.Errorf("unexpected labels: %+v", sandbox.Labels)
	}
	if len(sandbox.Spec.PodTemplate.Spec.NodeSelector) != 0 {
		t.Errorf("git-mirror sandbox must not set NodeSelector, got %v", sandbox.Spec.PodTemplate.Spec.NodeSelector)
	}
	if len(sandbox.Spec.PodTemplate.Spec.Tolerations) != 0 {
		t.Errorf("git-mirror sandbox must not set Tolerations, got %+v", sandbox.Spec.PodTemplate.Spec.Tolerations)
	}
	if sandbox.Spec.PodTemplate.Spec.InitContainers[0].Image != "custom-sandboxd:v1" {
		t.Errorf("init container image = %q, want %q", sandbox.Spec.PodTemplate.Spec.InitContainers[0].Image, "custom-sandboxd:v1")
	}
	wantStorage := resource.MustParse("32Gi")
	if len(sandbox.Spec.VolumeClaimTemplates) != 1 || sandbox.Spec.VolumeClaimTemplates[0].Spec.Resources.Requests[corev1.ResourceStorage].Equal(wantStorage) == false {
		t.Fatalf("unexpected VolumeClaimTemplates: %+v", sandbox.Spec.VolumeClaimTemplates)
	}
	if !slices.Contains(sandbox.Spec.PodTemplate.Spec.Containers[0].Command, "--root-dir="+DefaultGitMirrorMountPath) {
		t.Errorf("expected --root-dir=%s in sandboxd command: %v", DefaultGitMirrorMountPath, sandbox.Spec.PodTemplate.Spec.Containers[0].Command)
	}
	if _, err := BuildGitMirrorSandbox("", AuthTokenDigest("secret"), "-5Gi", SandboxOptions{}); err == nil {
		t.Errorf("expected error for negative storage size")
	}
}

func TestBuildWorkloadSandbox_PrebuildInputHashEnv(t *testing.T) {
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "run-hash", Namespace: "eval-runner"}}
	digest := AuthTokenDigest("secret")
	wantHash := "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	withHash := BuildPrebuildSandbox(run, "images", EvalSandboxConfig{
		Namespace: "eval-runner-sandbox", Image: "builder:v1", AuthTokenDigest: digest, SandboxEval: true, PrebuildInputHash: wantHash,
	})
	if !slices.Contains(withHash.Spec.PodTemplate.Spec.Containers[0].Env, corev1.EnvVar{Name: EvalPrebuildInputHashEnvironmentVariable, Value: wantHash}) {
		t.Errorf("expected %s=%q in container env, got %+v", EvalPrebuildInputHashEnvironmentVariable, wantHash, withHash.Spec.PodTemplate.Spec.Containers[0].Env)
	}

	withoutHash := BuildPrebuildSandbox(run, "images", EvalSandboxConfig{
		Namespace: "eval-runner-sandbox", Image: "builder:v1", AuthTokenDigest: digest, SandboxEval: true,
	})
	for _, envVar := range withoutHash.Spec.PodTemplate.Spec.Containers[0].Env {
		if envVar.Name == EvalPrebuildInputHashEnvironmentVariable {
			t.Errorf("expected %s to be omitted when empty, got %q", EvalPrebuildInputHashEnvironmentVariable, envVar.Value)
		}
	}
}

func TestBuildWorkloadSandbox_DindRunc(t *testing.T) {
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "dind-runc-run", Namespace: "eval-runner", UID: "uid-dind-runc"}}
	const controllerImage, wantPath = "gcr.io/example/eval-runner:v1", "/dind-runc-bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"
	hasMount := func(mounts []corev1.VolumeMount, readOnly bool) bool {
		return slices.ContainsFunc(mounts, func(mount corev1.VolumeMount) bool {
			return mount.Name == DindRuncVolumeName && mount.MountPath == DindRuncMountPath && mount.ReadOnly == readOnly
		})
	}
	testCases := []struct {
		name      string
		prebuild  bool
		config    EvalSandboxConfig
		wantWired bool
	}{
		{"eval-docker", false, EvalSandboxConfig{SandboxEval: true, Docker: true, ServicePortalIntercept: true, ControllerImage: controllerImage}, true},
		{"prebuild-kind", true, EvalSandboxConfig{KindCluster: true, ServicePortalIntercept: true, ControllerImage: controllerImage}, true},
		{"no-docker", false, EvalSandboxConfig{ServicePortalIntercept: true, ControllerImage: controllerImage}, false},
		{"no-service-portal", false, EvalSandboxConfig{Docker: true, ControllerImage: controllerImage}, false},
		{"empty-controller-image", false, EvalSandboxConfig{Docker: true, ServicePortalIntercept: true}, false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			testCase.config.AuthTokenDigest = AuthTokenDigest("token-" + testCase.name)
			podSpec := BuildEvalSandbox(run, "docker/build", testCase.config).Spec.PodTemplate.Spec
			if testCase.prebuild {
				podSpec = BuildPrebuildSandbox(run, "kind-images", testCase.config).Spec.PodTemplate.Spec
			}
			hasVolume := slices.ContainsFunc(podSpec.Volumes, func(volume corev1.Volume) bool {
				return volume.Name == DindRuncVolumeName && (!testCase.wantWired || volume.EmptyDir != nil)
			})
			initIndex := slices.IndexFunc(podSpec.InitContainers, func(container corev1.Container) bool { return container.Name == DindRuncInitContainerName })
			if hasVolume != testCase.wantWired || (initIndex >= 0) != testCase.wantWired {
				t.Fatalf("dind-runc volume=%v initIndex=%d, wantWired=%v", hasVolume, initIndex, testCase.wantWired)
			}
			if testCase.wantWired {
				installContainer := podSpec.InitContainers[initIndex]
				if installContainer.Image != controllerImage || !slices.Equal(installContainer.Command, []string{"/dind-runc", "--install", "/dind-runc-bin/runc"}) || !hasMount(installContainer.VolumeMounts, false) {
					t.Errorf("unexpected install init container: %+v", installContainer)
				}
				assertRestrictedContainerSecurityContext(t, installContainer.Name, installContainer.SecurityContext)
			}
			if dindIndex := slices.IndexFunc(podSpec.Containers, func(container corev1.Container) bool { return container.Name == DockerInDockerContainerName }); dindIndex >= 0 {
				dindContainer := podSpec.Containers[dindIndex]
				gotMount := hasMount(dindContainer.VolumeMounts, true) || (!testCase.wantWired && hasMount(dindContainer.VolumeMounts, false))
				gotPath := slices.ContainsFunc(dindContainer.Env, func(environmentVariable corev1.EnvVar) bool {
					return environmentVariable.Name == "PATH" && (!testCase.wantWired || environmentVariable.Value == wantPath)
				})
				if gotMount != testCase.wantWired || gotPath != testCase.wantWired {
					t.Errorf("dind mount=%v path=%v, wantWired=%v", gotMount, gotPath, testCase.wantWired)
				}
			} else if testCase.wantWired {
				t.Fatalf("expected %q sidecar container", DockerInDockerContainerName)
			}
		})
	}
}

func TestBuildWorkloadSandbox_DindBlockStorage(t *testing.T) {
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "dind-block-run", Namespace: "eval-runner"}}
	digest := AuthTokenDigest("token-dind-block")

	t.Run("configured storage class attaches ephemeral block volume and formats/mounts /var/lib/docker", func(t *testing.T) {
		for _, testCase := range []struct {
			name        string
			prebuild    bool
			cfg         EvalSandboxConfig
			wantSize    string
			wantStorage string
		}{
			{
				name: "docker eval uses default 50Gi size",
				cfg: EvalSandboxConfig{
					AuthTokenDigest:  digest,
					SandboxEval:      true,
					Docker:           true,
					DindStorageClass: "ssd-csi",
				},
				wantStorage: "ssd-csi",
				wantSize:    DefaultDockerInDockerStorageSize,
			},
			{
				name:     "kind prebuild honors custom storage size",
				prebuild: true,
				cfg: EvalSandboxConfig{
					AuthTokenDigest:  digest,
					KindCluster:      true,
					DindStorageClass: "local-ssd-lvm",
					DindStorageSize:  "100Gi",
				},
				wantStorage: "local-ssd-lvm",
				wantSize:    "100Gi",
			},
		} {
			t.Run(testCase.name, func(t *testing.T) {
				sandbox := BuildEvalSandbox(run, "docker/test", testCase.cfg)
				if testCase.prebuild {
					sandbox = BuildPrebuildSandbox(run, "images", testCase.cfg)
				}
				podSpec := sandbox.Spec.PodTemplate.Spec
				volumeIndex := slices.IndexFunc(podSpec.Volumes, func(volume corev1.Volume) bool {
					return volume.Name == DockerInDockerDataVolumeName
				})
				if volumeIndex < 0 || podSpec.Volumes[volumeIndex].Ephemeral == nil || podSpec.Volumes[volumeIndex].Ephemeral.VolumeClaimTemplate == nil {
					t.Fatalf("expected generic ephemeral %q volume, got %+v", DockerInDockerDataVolumeName, podSpec.Volumes)
				}
				claimSpec := podSpec.Volumes[volumeIndex].Ephemeral.VolumeClaimTemplate.Spec
				if !slices.Equal(claimSpec.AccessModes, []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce}) {
					t.Errorf("AccessModes = %v, want [ReadWriteOnce]", claimSpec.AccessModes)
				}
				if claimSpec.StorageClassName == nil || *claimSpec.StorageClassName != testCase.wantStorage {
					t.Errorf("StorageClassName = %v, want %q", claimSpec.StorageClassName, testCase.wantStorage)
				}
				if claimSpec.VolumeMode == nil || *claimSpec.VolumeMode != corev1.PersistentVolumeBlock {
					t.Errorf("VolumeMode = %v, want Block", claimSpec.VolumeMode)
				}
				wantQuantity := resource.MustParse(testCase.wantSize)
				if gotQuantity := claimSpec.Resources.Requests[corev1.ResourceStorage]; !gotQuantity.Equal(wantQuantity) {
					t.Errorf("storage request = %v, want %v", gotQuantity, wantQuantity)
				}

				dindContainer := podSpec.Containers[1]
				wantDevice := corev1.VolumeDevice{Name: DockerInDockerDataVolumeName, DevicePath: DockerInDockerDataDevicePath}
				if !slices.Contains(dindContainer.VolumeDevices, wantDevice) {
					t.Errorf("dind VolumeDevices = %+v, want %+v", dindContainer.VolumeDevices, wantDevice)
				}
				if len(dindContainer.Command) != 3 || dindContainer.Command[0] != "/bin/sh" || dindContainer.Command[1] != "-c" {
					t.Fatalf("unexpected dind Command = %v", dindContainer.Command)
				}
				for _, snippet := range []string{
					"test -e /dev/kmsg || mknod -m 644 /dev/kmsg c 1 11",
					"mkfs.ext4 -F " + DockerInDockerDataDevicePath,
					"mount -t ext4 " + DockerInDockerDataDevicePath + " /var/lib/docker",
					"exec dockerd-entrypoint.sh",
				} {
					if !strings.Contains(dindContainer.Command[2], snippet) {
						t.Errorf("dind wrapper script missing %q:\n%s", snippet, dindContainer.Command[2])
					}
				}
			})
		}
	})

	t.Run("empty storage class leaves DinD pod spec unchanged and non-DinD ignores storage class", func(t *testing.T) {
		defaultDinD := BuildEvalSandbox(run, "docker/default", EvalSandboxConfig{
			AuthTokenDigest: digest,
			SandboxEval:     true,
			Docker:          true,
		}).Spec.PodTemplate.Spec
		if slices.ContainsFunc(defaultDinD.Volumes, func(volume corev1.Volume) bool { return volume.Name == DockerInDockerDataVolumeName }) {
			t.Errorf("default DinD sandbox must not declare %q volume", DockerInDockerDataVolumeName)
		}
		if len(defaultDinD.Containers[1].VolumeDevices) != 0 || len(defaultDinD.Containers[1].Command) != 0 {
			t.Errorf("default DinD sidecar must keep empty VolumeDevices and Command, got devices=%+v command=%v",
				defaultDinD.Containers[1].VolumeDevices, defaultDinD.Containers[1].Command)
		}

		nonDinD := BuildEvalSandbox(run, "regular/eval", EvalSandboxConfig{
			AuthTokenDigest:  digest,
			SandboxEval:      true,
			DindStorageClass: "ssd-csi",
		}).Spec.PodTemplate.Spec
		if slices.ContainsFunc(nonDinD.Volumes, func(volume corev1.Volume) bool { return volume.Name == DockerInDockerDataVolumeName }) {
			t.Errorf("non-DinD sandbox must not declare %q volume", DockerInDockerDataVolumeName)
		}
	})
}

func TestSandboxRuntimeClassName(t *testing.T) {
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "rc-run", Namespace: "eval-runner", UID: "uid-rc"}}
	digest := AuthTokenDigest("secret")
	assertRuntimeClass := func(t *testing.T, got *string, want string) {
		t.Helper()
		if want == "" {
			if got != nil {
				t.Errorf("RuntimeClassName = %q, want nil", *got)
			}
			return
		}
		if got == nil || *got != want {
			t.Errorf("RuntimeClassName = %v, want %q", got, want)
		}
	}

	assertRuntimeClass(t, BuildSandbox(run, "eval-runner-sandbox", digest).Spec.PodTemplate.Spec.RuntimeClassName, "")
	assertRuntimeClass(t, BuildSandbox(run, "eval-runner-sandbox", digest, SandboxOptions{RuntimeClassName: " gvisor "}).Spec.PodTemplate.Spec.RuntimeClassName, "gvisor")

	gitMirrorDefault, err := BuildGitMirrorSandbox("eval-runner-sandbox", digest, "", SandboxOptions{})
	if err != nil {
		t.Fatalf("BuildGitMirrorSandbox(default) failed: %v", err)
	}
	assertRuntimeClass(t, gitMirrorDefault.Spec.PodTemplate.Spec.RuntimeClassName, "")

	gitMirrorGvisor, err := BuildGitMirrorSandbox("eval-runner-sandbox", digest, "", SandboxOptions{RuntimeClassName: "gvisor"})
	if err != nil {
		t.Fatalf("BuildGitMirrorSandbox(gvisor) failed: %v", err)
	}
	assertRuntimeClass(t, gitMirrorGvisor.Spec.PodTemplate.Spec.RuntimeClassName, "gvisor")

	testCases := []struct {
		name   string
		kind   string
		config EvalSandboxConfig
		want   string
	}{
		{"eval-unset", "eval", EvalSandboxConfig{}, ""},
		{"eval-standard", "eval", EvalSandboxConfig{RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-qemu"}, "gvisor"},
		{"eval-docker", "eval", EvalSandboxConfig{Docker: true, RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-qemu"}, "kata-qemu"},
		{"eval-kind", "eval", EvalSandboxConfig{KindCluster: true, RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-clh"}, "kata-clh"},
		{"eval-docker-no-fallback", "eval", EvalSandboxConfig{Docker: true, RuntimeClassName: "gvisor"}, ""},
		{"eval-kind-no-fallback", "eval", EvalSandboxConfig{KindCluster: true, RuntimeClassName: "gvisor"}, ""},
		{"prebuild-standard", "prebuild", EvalSandboxConfig{RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-qemu"}, "gvisor"},
		{"prebuild-docker", "prebuild", EvalSandboxConfig{Docker: true, RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-qemu"}, "kata-qemu"},
		{"evalset-standard", "evalset", EvalSandboxConfig{RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-qemu"}, "gvisor"},
		{"evalset-kind", "evalset", EvalSandboxConfig{KindCluster: true, RuntimeClassName: "gvisor", DindRuntimeClassName: "kata-qemu"}, "kata-qemu"},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			testCase.config.AuthTokenDigest = digest
			var podSpec corev1.PodSpec
			switch testCase.kind {
			case "prebuild":
				podSpec = BuildPrebuildSandbox(run, "images", testCase.config).Spec.PodTemplate.Spec
			case "evalset":
				podSpec = BuildEvalSetSandbox(run, "suite", "0", testCase.config).Spec.PodTemplate.Spec
			default:
				podSpec = BuildEvalSandbox(run, "eval-1", testCase.config).Spec.PodTemplate.Spec
			}
			assertRuntimeClass(t, podSpec.RuntimeClassName, testCase.want)
		})
	}
}

func TestEvalSetAuthSecretNameForSandbox(t *testing.T) {
	shortName := EvalSetAuthSecretNameForSandbox("evalset-run1-suite-1-abcdef01")
	if shortName != "sb-auth-evalset-run1-suite-1-abcdef01" {
		t.Errorf("shortName = %q, want sb-auth-evalset-run1-suite-1-abcdef01", shortName)
	}
	longSandboxA := strings.Repeat("a", 58) + "-1111"
	longSandboxB := strings.Repeat("a", 58) + "-2222"
	nameA := EvalSetAuthSecretNameForSandbox(longSandboxA)
	nameB := EvalSetAuthSecretNameForSandbox(longSandboxB)
	if len(nameA) > 63 || len(nameB) > 63 {
		t.Fatalf("secret names exceed 63 chars: %q (%d), %q (%d)", nameA, len(nameA), nameB, len(nameB))
	}
	if nameA != EvalSetAuthSecretNameForSandbox(longSandboxA) {
		t.Errorf("EvalSetAuthSecretNameForSandbox is not deterministic")
	}
	if nameA == nameB {
		t.Errorf("distinct long sandbox names collided: %q", nameA)
	}
}

func TestEvalSetCompatibilityFingerprint(t *testing.T) {
	newLimits := func(cpu, memory string) corev1.ResourceList {
		return corev1.ResourceList{corev1.ResourceCPU: resource.MustParse(cpu), corev1.ResourceMemory: resource.MustParse(memory)}
	}
	baseSpec := func() EvalSetCompatibilitySpec {
		return EvalSetCompatibilitySpec{
			RepoURL:      "https://github.com/example/repo.git",
			RepoCommit:   "0123456789abcdef",
			EvalSetName:  "kind-suite",
			Image:        "registry.local/suite:v1",
			SetupCommand: []string{"./setup.sh", "--fast"},
			ResetCommand: []string{"./reset.sh"},
			Resources: []v1alpha1.ManifestResource{
				{Type: v1alpha1.ResourceTypeSandbox, Limits: newLimits("2", "4Gi")},
				{Type: v1alpha1.ResourceTypeKindCluster, Limits: newLimits("4", "8Gi")},
			},
			RepoCheckout:           v1alpha1.RepoCheckoutAlways,
			PrebuildInputHash:      "hash-abc",
			ImageRegistry:          "registry.local",
			ResolvedImages:         map[string]string{"app": "registry.local/app:sha1", "sidecar": "registry.local/sidecar:sha2"},
			ServicePortalIntercept: true,
		}
	}

	baseline := EvalSetCompatibilityFingerprint(baseSpec())
	if len(baseline) != 64 {
		t.Fatalf("fingerprint length = %d, want 64 (%q)", len(baseline), baseline)
	}

	equivalent := baseSpec()
	equivalent.RepoCheckout = ""
	equivalent.Resources = []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeKindCluster, Limits: newLimits("4000m", "8192Mi")},
		{Type: v1alpha1.ResourceTypeSandbox, Limits: newLimits("2000m", "4096Mi")},
	}
	if got := EvalSetCompatibilityFingerprint(equivalent); got != baseline {
		t.Errorf("canonical equivalent spec produced %q, want %q", got, baseline)
	}

	mutations := map[string]func(*EvalSetCompatibilitySpec){
		"repoURL":      func(spec *EvalSetCompatibilitySpec) { spec.RepoURL = "https://github.com/other/repo.git" },
		"repoCommit":   func(spec *EvalSetCompatibilitySpec) { spec.RepoCommit = "fedcba9876543210" },
		"evalSetName":  func(spec *EvalSetCompatibilitySpec) { spec.EvalSetName = "other-suite" },
		"image":        func(spec *EvalSetCompatibilitySpec) { spec.Image = "registry.local/suite:v2" },
		"setupCommand": func(spec *EvalSetCompatibilitySpec) { spec.SetupCommand = []string{"./setup.sh --fast"} },
		"resetCommand": func(spec *EvalSetCompatibilitySpec) { spec.ResetCommand = []string{"./reset-v2.sh"} },
		"resourceType": func(spec *EvalSetCompatibilitySpec) { spec.Resources[1].Type = v1alpha1.ResourceTypeDocker },
		"sandboxLimits": func(spec *EvalSetCompatibilitySpec) {
			spec.Resources[0].Limits[corev1.ResourceCPU] = resource.MustParse("3")
		},
		"dockerLimits": func(spec *EvalSetCompatibilitySpec) {
			spec.Resources[1].Limits[corev1.ResourceMemory] = resource.MustParse("12Gi")
		},
		"repoCheckout":           func(spec *EvalSetCompatibilitySpec) { spec.RepoCheckout = v1alpha1.RepoCheckoutNone },
		"prebuildInputHash":      func(spec *EvalSetCompatibilitySpec) { spec.PrebuildInputHash = "hash-def" },
		"imageRegistry":          func(spec *EvalSetCompatibilitySpec) { spec.ImageRegistry = "other-registry.local" },
		"resolvedImages":         func(spec *EvalSetCompatibilitySpec) { spec.ResolvedImages["app"] = "registry.local/app:sha2" },
		"servicePortalIntercept": func(spec *EvalSetCompatibilitySpec) { spec.ServicePortalIntercept = false },
	}
	for name, mutate := range mutations {
		mutated := baseSpec()
		mutate(&mutated)
		if got := EvalSetCompatibilityFingerprint(mutated); got == baseline {
			t.Errorf("mutating %s did not change compatibility fingerprint (%q)", name, got)
		}
	}

	mockSpec := func() EvalSetCompatibilitySpec {
		spec := baseSpec()
		spec.Mocks = []v1alpha1.ManifestMockService{
			{
				Name: "github", Image: "ghcr.io/example/mock-github:v1", Args: []string{"--seed=default"},
				Env: map[string]string{"LOG_LEVEL": "info"}, Limits: newLimits("1", "512Mi"),
				Routes:    []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTPS, Hostnames: []string{"api.github.com", "github.com"}, TargetPort: 8080}},
				Readiness: &v1alpha1.ManifestMockHTTPEndpoint{Path: "/healthz", Port: 8080},
				Reset:     &v1alpha1.ManifestMockHTTPEndpoint{Path: "/_admin/reset", Port: 8080},
			},
			{
				Name: "token-broker", ImageBuild: &v1alpha1.ManifestImageBuild{Context: "mocks/token-broker"},
				Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTP, Hostnames: []string{"tokens.test"}, Port: ptr.To[int32](8080), TargetPort: 8080}},
			},
		}
		spec.ResolvedMockImages = map[string]string{"github": "ghcr.io/example/mock-github:v1", "token-broker": "registry.local/eval-images/repo/spec-abc:sha1"}
		return spec
	}
	mockBaseline := EvalSetCompatibilityFingerprint(mockSpec())
	if mockBaseline == baseline {
		t.Fatalf("adding mocks did not change compatibility fingerprint (%q)", mockBaseline)
	}

	mockEquivalent := mockSpec()
	mockEquivalent.Mocks[0], mockEquivalent.Mocks[1] = mockEquivalent.Mocks[1], mockEquivalent.Mocks[0]
	mockEquivalent.Mocks[1].Limits = newLimits("1000m", "536870912")
	mockEquivalent.Mocks[1].Routes[0].Port = ptr.To[int32](443)
	mockEquivalent.Mocks[1].Routes[0].Hostnames = []string{"github.com", "api.github.com"}
	delete(mockEquivalent.ResolvedMockImages, "github")
	if got := EvalSetCompatibilityFingerprint(mockEquivalent); got != mockBaseline {
		t.Errorf("canonical equivalent mock spec produced %q, want %q", got, mockBaseline)
	}

	for name, mutate := range map[string]func(*EvalSetCompatibilitySpec){
		"mockResolvedImage": func(spec *EvalSetCompatibilitySpec) {
			spec.ResolvedMockImages["token-broker"] = "registry.local/eval-images/repo/spec-def:sha2"
		},
		"mockArgs": func(spec *EvalSetCompatibilitySpec) { spec.Mocks[0].Args = []string{"--seed=alt"} },
		"mockEnv":  func(spec *EvalSetCompatibilitySpec) { spec.Mocks[0].Env["LOG_LEVEL"] = "debug" },
		"mockLimits": func(spec *EvalSetCompatibilitySpec) {
			spec.Mocks[0].Limits[corev1.ResourceCPU] = resource.MustParse("2")
		},
		"mockRoutePort":  func(spec *EvalSetCompatibilitySpec) { spec.Mocks[0].Routes[0].TargetPort = 9090 },
		"mockRouteHosts": func(spec *EvalSetCompatibilitySpec) { spec.Mocks[0].Routes[0].Hostnames = []string{"github.com"} },
		"mockReadiness":  func(spec *EvalSetCompatibilitySpec) { spec.Mocks[0].Readiness.Path = "/readyz" },
		"mockReset":      func(spec *EvalSetCompatibilitySpec) { spec.Mocks[0].Reset = nil },
	} {
		mutated := mockSpec()
		mutate(&mutated)
		if got := EvalSetCompatibilityFingerprint(mutated); got == mockBaseline {
			t.Errorf("mutating %s did not change compatibility fingerprint (%q)", name, got)
		}
	}
}

func TestBuildEvalSetMockSandbox(t *testing.T) {
	ownerSandbox := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "evalset-run-1-kind-suite-1",
			Namespace: "eval-runner-sandbox",
			UID:       "owner-uid-1",
		},
	}
	mockService := v1alpha1.ManifestMockService{
		Name:   "github",
		Image:  "mock-github",
		Args:   []string{"--seed=default"},
		Env:    map[string]string{"B": "2", "A": "1"},
		Limits: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("25m")},
		Routes: []v1alpha1.ManifestMockRoute{
			{Protocol: v1alpha1.MockProtocolHTTPS, Hostnames: []string{"github.com"}, TargetPort: 8080},
			{Protocol: v1alpha1.MockProtocolHTTP, Hostnames: []string{"tokens.test"}, TargetPort: 18080},
		},
		Readiness: &v1alpha1.ManifestMockHTTPEndpoint{Path: "/healthz", Port: 8080},
		Reset:     &v1alpha1.ManifestMockHTTPEndpoint{Path: "/_admin/reset", Port: 9091},
	}

	if _, err := BuildEvalSetMockSandbox(&sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "missing-uid"}}, "kind-suite", mockService, "mock-github:v1", "", false); err == nil {
		t.Fatalf("expected error when owner sandbox UID is empty")
	}

	mockSandbox, err := BuildEvalSetMockSandbox(ownerSandbox, "kind-suite", mockService, "registry.local/mock-github:sha1", "controller-1", false)
	if err != nil {
		t.Fatalf("BuildEvalSetMockSandbox returned unexpected error: %v", err)
	}
	if mockSandbox.Namespace != ownerSandbox.Namespace || mockSandbox.Name != EvalSetMockSandboxName(ownerSandbox.Name, mockService.Name) {
		t.Fatalf("unexpected metadata: %s/%s", mockSandbox.Namespace, mockSandbox.Name)
	}
	if len(mockSandbox.OwnerReferences) != 1 || mockSandbox.OwnerReferences[0].UID != ownerSandbox.UID ||
		mockSandbox.OwnerReferences[0].Name != ownerSandbox.Name || mockSandbox.OwnerReferences[0].Kind != "Sandbox" ||
		!ptr.Deref(mockSandbox.OwnerReferences[0].Controller, false) {
		t.Fatalf("unexpected ownerReferences: %+v", mockSandbox.OwnerReferences)
	}
	if mockSandbox.Labels[LabelRole] != RoleEvalSetMock || mockSandbox.Labels[LabelSandbox] != "" ||
		mockSandbox.Labels[LabelRunName] != "" {
		t.Fatalf("unexpected labels: %+v", mockSandbox.Labels)
	}
	if _, exists := mockSandbox.Labels[LabelServicePortalIntercept]; exists {
		t.Fatalf("expected %q label absent when servicePortalIntercept is false, got %+v", LabelServicePortalIntercept, mockSandbox.Labels)
	}
	if _, exists := mockSandbox.Spec.PodTemplate.ObjectMeta.Labels[LabelServicePortalIntercept]; exists {
		t.Fatalf("expected pod template %q label absent when servicePortalIntercept is false, got %+v", LabelServicePortalIntercept, mockSandbox.Spec.PodTemplate.ObjectMeta.Labels)
	}
	if mockSandbox.Annotations[AnnotationEvalSetName] != "kind-suite" || mockSandbox.Annotations[AnnotationEvalSetMockName] != "github" ||
		mockSandbox.Annotations[AnnotationControllerInstance] != "controller-1" {
		t.Fatalf("unexpected annotations: %+v", mockSandbox.Annotations)
	}

	podSpec := mockSandbox.Spec.PodTemplate.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken ||
		podSpec.RuntimeClassName != nil || len(podSpec.NodeSelector) != 0 || len(podSpec.Tolerations) != 0 || len(podSpec.InitContainers) != 0 {
		t.Fatalf("unexpected podSpec isolation settings: %+v", podSpec)
	}
	if len(podSpec.Containers) != 1 || podSpec.Containers[0].Name != EvalSetMockContainerName || podSpec.Containers[0].Image != "registry.local/mock-github:sha1" {
		t.Fatalf("unexpected containers: %+v", podSpec.Containers)
	}
	container := podSpec.Containers[0]
	if container.Resources.Limits.Cpu().String() != "25m" || container.Resources.Requests.Cpu().String() != "25m" ||
		container.Resources.Limits.Memory().String() != v1alpha1.DefaultEvalMemoryLimit {
		t.Fatalf("unexpected resources: %+v", container.Resources)
	}
	if container.ReadinessProbe == nil || container.ReadinessProbe.HTTPGet == nil ||
		container.ReadinessProbe.HTTPGet.Path != "/healthz" || container.ReadinessProbe.HTTPGet.Port.IntVal != 8080 {
		t.Fatalf("unexpected readinessProbe: %+v", container.ReadinessProbe)
	}
	if len(container.Ports) != 3 || container.Ports[0].ContainerPort != 8080 || container.Ports[1].ContainerPort != 9091 || container.Ports[2].ContainerPort != 18080 {
		t.Fatalf("unexpected ports: %+v", container.Ports)
	}
	if len(container.Env) != 2 || container.Env[0].Name != "A" || container.Env[1].Name != "B" {
		t.Fatalf("expected sorted env vars, got %+v", container.Env)
	}

	// Service Portal interception opts metadata and pod template labels in and injects CA env defaults without overriding mock.Env.
	interceptedMock := mockService
	interceptedMock.Env = map[string]string{
		"B":                  "2",
		"A":                  "1",
		"CURL_CA_BUNDLE":     "/custom/ca.pem",
		"REQUESTS_CA_BUNDLE": "",
	}
	interceptedSandbox, err := BuildEvalSetMockSandbox(ownerSandbox, "kind-suite", interceptedMock, "registry.local/mock-github:sha1", "controller-1", true)
	if err != nil {
		t.Fatalf("BuildEvalSetMockSandbox with interception returned unexpected error: %v", err)
	}
	if interceptedSandbox.Labels[LabelServicePortalIntercept] != "true" ||
		interceptedSandbox.Spec.PodTemplate.ObjectMeta.Labels[LabelServicePortalIntercept] != "true" {
		t.Fatalf("expected %q=true on sandbox and pod template labels, got sandbox=%+v pod=%+v",
			LabelServicePortalIntercept, interceptedSandbox.Labels, interceptedSandbox.Spec.PodTemplate.ObjectMeta.Labels)
	}
	interceptedEnv := make(map[string]string, len(interceptedSandbox.Spec.PodTemplate.Spec.Containers[0].Env))
	for _, envVar := range interceptedSandbox.Spec.PodTemplate.Spec.Containers[0].Env {
		if _, duplicate := interceptedEnv[envVar.Name]; duplicate {
			t.Fatalf("duplicate env var %q in %+v", envVar.Name, interceptedSandbox.Spec.PodTemplate.Spec.Containers[0].Env)
		}
		interceptedEnv[envVar.Name] = envVar.Value
	}
	wantEnv := map[string]string{
		"A":                   "1",
		"B":                   "2",
		"CURL_CA_BUNDLE":      "/custom/ca.pem",
		"GIT_SSL_CAINFO":      ServicePortalCACertificatePath,
		"NODE_EXTRA_CA_CERTS": ServicePortalCACertificatePath,
		"REQUESTS_CA_BUNDLE":  "",
	}
	if !reflect.DeepEqual(interceptedEnv, wantEnv) {
		t.Fatalf("intercepted mock env = %+v, want %+v", interceptedEnv, wantEnv)
	}

	// Default readiness probe falls back to "/" on the first targetPort when readiness is omitted.
	defaultMock := v1alpha1.ManifestMockService{
		Name:   "metadata",
		Image:  "ghcr.io/example/mock-metadata:v1",
		Routes: []v1alpha1.ManifestMockRoute{{Protocol: v1alpha1.MockProtocolHTTP, Hostnames: []string{"metadata.test"}, TargetPort: 8081}},
	}
	defaultSandbox, err := BuildEvalSetMockSandbox(ownerSandbox, "kind-suite", defaultMock, "", "", false)
	if err != nil {
		t.Fatalf("BuildEvalSetMockSandbox default mock error: %v", err)
	}
	defaultProbe := defaultSandbox.Spec.PodTemplate.Spec.Containers[0].ReadinessProbe
	if defaultProbe == nil || defaultProbe.HTTPGet == nil || defaultProbe.HTTPGet.Path != "/" || defaultProbe.HTTPGet.Port.IntVal != 8081 {
		t.Fatalf("unexpected fallback readinessProbe: %+v", defaultProbe)
	}

	// Long owner/mock names truncate deterministically to <= 63 chars without colliding.
	longOwnerName := strings.Repeat("a", 58)
	firstMockName := EvalSetMockSandboxName(longOwnerName, "mock-a")
	secondMockName := EvalSetMockSandboxName(longOwnerName, "mock-b")
	if len(firstMockName) > 63 || len(secondMockName) > 63 || firstMockName == secondMockName {
		t.Fatalf("unexpected long mock sandbox names: %q (%d), %q (%d)", firstMockName, len(firstMockName), secondMockName, len(secondMockName))
	}
}
