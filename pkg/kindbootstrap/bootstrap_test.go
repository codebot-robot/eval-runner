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

package kindbootstrap

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	admissionregistrationv1 "k8s.io/api/admissionregistration/v1"
	admissionregistrationv1alpha1 "k8s.io/api/admissionregistration/v1alpha1"
	admissionregistrationv1beta1 "k8s.io/api/admissionregistration/v1beta1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/yaml"
)

func TestKindConfigYAML(t *testing.T) {
	var parsed struct {
		Kind          string            `json:"kind"`
		APIVersion    string            `json:"apiVersion"`
		FeatureGates  map[string]bool   `json:"featureGates"`
		RuntimeConfig map[string]string `json:"runtimeConfig"`
	}
	if err := yaml.UnmarshalStrict([]byte(KindConfigYAML()), &parsed); err != nil {
		t.Fatalf("KindConfigYAML failed to parse: %v", err)
	}
	if parsed.Kind != "Cluster" {
		t.Errorf("kind = %q, want Cluster", parsed.Kind)
	}
	if parsed.APIVersion != "kind.x-k8s.io/v1alpha4" {
		t.Errorf("apiVersion = %q, want kind.x-k8s.io/v1alpha4", parsed.APIVersion)
	}
	if !parsed.FeatureGates["MutatingAdmissionPolicy"] {
		t.Errorf("featureGates.MutatingAdmissionPolicy = %v, want true", parsed.FeatureGates["MutatingAdmissionPolicy"])
	}
	if parsed.RuntimeConfig[DefaultPolicyAPIVersion] != "true" {
		t.Errorf("runtimeConfig[%q] = %q, want %q", DefaultPolicyAPIVersion, parsed.RuntimeConfig[DefaultPolicyAPIVersion], "true")
	}
}

func TestServicePortalCAPolicyYAML(t *testing.T) {
	documents := splitYAMLDocuments(ServicePortalCAPolicyYAML())
	if len(documents) != 2 {
		t.Fatalf("expected 2 YAML documents (policy + binding), got %d", len(documents))
	}

	var policy admissionregistrationv1alpha1.MutatingAdmissionPolicy
	if err := yaml.UnmarshalStrict([]byte(documents[0]), &policy); err != nil {
		t.Fatalf("failed to unmarshal MutatingAdmissionPolicy: %v", err)
	}
	var binding admissionregistrationv1alpha1.MutatingAdmissionPolicyBinding
	if err := yaml.UnmarshalStrict([]byte(documents[1]), &binding); err != nil {
		t.Fatalf("failed to unmarshal MutatingAdmissionPolicyBinding: %v", err)
	}

	if policy.APIVersion != DefaultPolicyAPIVersion {
		t.Errorf("policy apiVersion = %q, want %q", policy.APIVersion, DefaultPolicyAPIVersion)
	}
	if policy.Kind != "MutatingAdmissionPolicy" {
		t.Errorf("policy kind = %q, want MutatingAdmissionPolicy", policy.Kind)
	}
	if policy.Name != PolicyName {
		t.Errorf("policy name = %q, want %q", policy.Name, PolicyName)
	}
	if policy.Spec.ReinvocationPolicy != admissionregistrationv1alpha1.IfNeededReinvocationPolicy {
		t.Errorf("reinvocationPolicy = %q, want %q", policy.Spec.ReinvocationPolicy, admissionregistrationv1alpha1.IfNeededReinvocationPolicy)
	}

	if policy.Spec.MatchConstraints == nil || len(policy.Spec.MatchConstraints.ResourceRules) != 1 {
		t.Fatalf("expected 1 matchConstraints resourceRule, got %+v", policy.Spec.MatchConstraints)
	}
	rule := policy.Spec.MatchConstraints.ResourceRules[0]
	if len(rule.APIGroups) != 1 || rule.APIGroups[0] != "" {
		t.Errorf("apiGroups = %v, want empty core group", rule.APIGroups)
	}
	if len(rule.APIVersions) != 1 || rule.APIVersions[0] != "v1" {
		t.Errorf("apiVersions = %v, want [v1]", rule.APIVersions)
	}
	if len(rule.Operations) != 1 || rule.Operations[0] != admissionregistrationv1alpha1.Create {
		t.Errorf("operations = %v, want [CREATE]", rule.Operations)
	}
	if len(rule.Resources) != 1 || rule.Resources[0] != "pods" {
		t.Errorf("resources = %v, want [pods]", rule.Resources)
	}

	if len(policy.Spec.MatchConditions) != 1 {
		t.Fatalf("expected 1 matchCondition, got %+v", policy.Spec.MatchConditions)
	}
	wantCondition := `object.metadata.namespace != "kube-system"`
	if policy.Spec.MatchConditions[0].Expression != wantCondition {
		t.Errorf("matchCondition expression = %q, want %q", policy.Spec.MatchConditions[0].Expression, wantCondition)
	}

	if len(policy.Spec.Mutations) != 2 {
		t.Fatalf("expected 2 mutations (containers + initContainers), got %d", len(policy.Spec.Mutations))
	}

	containersMutation := policy.Spec.Mutations[0]
	if containersMutation.PatchType != admissionregistrationv1alpha1.PatchTypeApplyConfiguration {
		t.Errorf("containers mutation patchType = %q, want ApplyConfiguration", containersMutation.PatchType)
	}
	if containersMutation.ApplyConfiguration == nil {
		t.Fatal("containers mutation applyConfiguration is nil")
	}
	containersExpression := containersMutation.ApplyConfiguration.Expression
	for _, requiredFragment := range []string{
		`name: "service-portal-ca"`,
		`path: "/etc/ssl/certs/ca-certificates.crt"`,
		`type: "File"`,
		`mountPath: "/etc/service-portal/ca-certificates.crt"`,
		`readOnly: true`,
		`name: "SSL_CERT_FILE"`,
		`name: "REQUESTS_CA_BUNDLE"`,
		`name: "NODE_EXTRA_CA_CERTS"`,
		`name: "CURL_CA_BUNDLE"`,
		`value: "/etc/service-portal/ca-certificates.crt"`,
		`object.spec.containers.map`,
	} {
		if !strings.Contains(containersExpression, requiredFragment) {
			t.Errorf("containers mutation expression missing %q: %s", requiredFragment, containersExpression)
		}
	}

	initContainersMutation := policy.Spec.Mutations[1]
	if initContainersMutation.PatchType != admissionregistrationv1alpha1.PatchTypeApplyConfiguration {
		t.Errorf("initContainers mutation patchType = %q, want ApplyConfiguration", initContainersMutation.PatchType)
	}
	if initContainersMutation.ApplyConfiguration == nil {
		t.Fatal("initContainers mutation applyConfiguration is nil")
	}
	initContainersExpression := initContainersMutation.ApplyConfiguration.Expression
	for _, requiredFragment := range []string{
		`has(object.spec.initContainers) && size(object.spec.initContainers) > 0`,
		`object.spec.initContainers.map`,
		`name: "service-portal-ca"`,
		`mountPath: "/etc/service-portal/ca-certificates.crt"`,
		`readOnly: true`,
		`name: "SSL_CERT_FILE"`,
		`name: "REQUESTS_CA_BUNDLE"`,
		`name: "NODE_EXTRA_CA_CERTS"`,
		`name: "CURL_CA_BUNDLE"`,
		`value: "/etc/service-portal/ca-certificates.crt"`,
		`Object{}`,
	} {
		if !strings.Contains(initContainersExpression, requiredFragment) {
			t.Errorf("initContainers mutation expression missing %q: %s", requiredFragment, initContainersExpression)
		}
	}

	if binding.APIVersion != DefaultPolicyAPIVersion {
		t.Errorf("binding apiVersion = %q, want %q", binding.APIVersion, DefaultPolicyAPIVersion)
	}
	if binding.Kind != "MutatingAdmissionPolicyBinding" {
		t.Errorf("binding kind = %q, want MutatingAdmissionPolicyBinding", binding.Kind)
	}
	if binding.Spec.PolicyName != policy.Name {
		t.Errorf("binding policyName = %q, want %q", binding.Spec.PolicyName, policy.Name)
	}

	// Verify rewriting apiVersion also unmarshals cleanly into v1beta1 and v1 schemas.
	t.Run("rewritten v1beta1 schema unmarshals strictly", func(t *testing.T) {
		rewritten := strings.ReplaceAll(ServicePortalCAPolicyYAML(), DefaultPolicyAPIVersion, "admissionregistration.k8s.io/v1beta1")
		rewrittenDocuments := splitYAMLDocuments(rewritten)
		var betaPolicy admissionregistrationv1beta1.MutatingAdmissionPolicy
		if err := yaml.UnmarshalStrict([]byte(rewrittenDocuments[0]), &betaPolicy); err != nil {
			t.Fatalf("failed to unmarshal v1beta1 policy: %v", err)
		}
		var betaBinding admissionregistrationv1beta1.MutatingAdmissionPolicyBinding
		if err := yaml.UnmarshalStrict([]byte(rewrittenDocuments[1]), &betaBinding); err != nil {
			t.Fatalf("failed to unmarshal v1beta1 binding: %v", err)
		}
	})

	t.Run("rewritten v1 schema unmarshals strictly", func(t *testing.T) {
		rewritten := strings.ReplaceAll(ServicePortalCAPolicyYAML(), DefaultPolicyAPIVersion, "admissionregistration.k8s.io/v1")
		rewrittenDocuments := splitYAMLDocuments(rewritten)
		var stablePolicy admissionregistrationv1.MutatingAdmissionPolicy
		if err := yaml.UnmarshalStrict([]byte(rewrittenDocuments[0]), &stablePolicy); err != nil {
			t.Fatalf("failed to unmarshal v1 policy: %v", err)
		}
		var stableBinding admissionregistrationv1.MutatingAdmissionPolicyBinding
		if err := yaml.UnmarshalStrict([]byte(rewrittenDocuments[1]), &stableBinding); err != nil {
			t.Fatalf("failed to unmarshal v1 binding: %v", err)
		}
	})
}

func TestTrustServicePortalScript_SyntaxAndBehavior(t *testing.T) {
	scriptDir := t.TempDir()
	scriptPath := filepath.Join(scriptDir, TrustServicePortalScriptKey)
	if err := os.WriteFile(scriptPath, []byte(TrustServicePortalScript()), 0o755); err != nil {
		t.Fatalf("write script: %v", err)
	}
	policyPath := filepath.Join(scriptDir, ServicePortalCAPolicyKey)
	if err := os.WriteFile(policyPath, []byte(ServicePortalCAPolicyYAML()), 0o644); err != nil {
		t.Fatalf("write policy: %v", err)
	}

	t.Run("passes POSIX sh syntax check", func(t *testing.T) {
		command := exec.Command("sh", "-n", scriptPath)
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("sh -n failed: %v: %s", err, output)
		}
	})

	t.Run("exits 0 cleanly when service portal CA certificate is absent", func(t *testing.T) {
		command := exec.Command("sh", scriptPath, "my-cluster")
		command.Env = []string{
			"PATH=/usr/bin:/bin",
			"EVAL_SERVICE_PORTAL_CA_CERT=" + filepath.Join(scriptDir, "missing-tls.crt"),
			"EVAL_KIND_CA_POLICY=" + policyPath,
		}
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("expected exit 0 when CA cert absent, got %v: %s", err, output)
		}
	})

	versionTestCases := []struct {
		name               string
		clusterArgument    string
		expectedCluster    string
		apiResourcesOutput string
		expectedAPIVersion string
	}{
		{
			name:            "v1beta1 served with custom cluster name",
			clusterArgument: "eval-cluster",
			expectedCluster: "eval-cluster",
			apiResourcesOutput: `mutatingadmissionpolicies                                   admissionregistration.k8s.io/v1beta1   false   MutatingAdmissionPolicy
mutatingadmissionpolicybindings                             admissionregistration.k8s.io/v1beta1   false   MutatingAdmissionPolicyBinding
mutatingwebhookconfigurations                               admissionregistration.k8s.io/v1        false   MutatingWebhookConfiguration
`,
			expectedAPIVersion: "admissionregistration.k8s.io/v1beta1",
		},
		{
			name:            "v1alpha1 served with default cluster name",
			clusterArgument: "",
			expectedCluster: "kind",
			apiResourcesOutput: `mutatingadmissionpolicies                                   admissionregistration.k8s.io/v1alpha1  false   MutatingAdmissionPolicy
mutatingadmissionpolicybindings                             admissionregistration.k8s.io/v1alpha1  false   MutatingAdmissionPolicyBinding
mutatingwebhookconfigurations                               admissionregistration.k8s.io/v1        false   MutatingWebhookConfiguration
`,
			expectedAPIVersion: "admissionregistration.k8s.io/v1alpha1",
		},
		{
			name:            "v1 served",
			clusterArgument: "k8s-v1",
			expectedCluster: "k8s-v1",
			apiResourcesOutput: `mutatingadmissionpolicies                                   admissionregistration.k8s.io/v1        false   MutatingAdmissionPolicy
mutatingadmissionpolicybindings                             admissionregistration.k8s.io/v1        false   MutatingAdmissionPolicyBinding
`,
			expectedAPIVersion: "admissionregistration.k8s.io/v1",
		},
	}

	for _, testCase := range versionTestCases {
		t.Run(testCase.name, func(t *testing.T) {
			runDir := t.TempDir()
			binDir := filepath.Join(runDir, "bin")
			if err := os.MkdirAll(binDir, 0o755); err != nil {
				t.Fatalf("mkdir bin: %v", err)
			}

			caCertificatePath := filepath.Join(runDir, "tls.crt")
			if err := os.WriteFile(caCertificatePath, []byte("FAKE-CA-CERT"), 0o644); err != nil {
				t.Fatalf("write CA cert: %v", err)
			}

			dockerLogPath := filepath.Join(runDir, "docker.log")
			kindLogPath := filepath.Join(runDir, "kind.log")
			kubectlLogPath := filepath.Join(runDir, "kubectl.log")
			appliedManifestPath := filepath.Join(runDir, "applied.yaml")

			fakeKind := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %s
echo "${4}-control-plane"
echo "${4}-worker"
`, kindLogPath)
			if err := os.WriteFile(filepath.Join(binDir, "kind"), []byte(fakeKind), 0o755); err != nil {
				t.Fatalf("write fake kind: %v", err)
			}

			fakeDocker := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %s
`, dockerLogPath)
			if err := os.WriteFile(filepath.Join(binDir, "docker"), []byte(fakeDocker), 0o755); err != nil {
				t.Fatalf("write fake docker: %v", err)
			}

			apiResourcesFile := filepath.Join(runDir, "api-resources.txt")
			if err := os.WriteFile(apiResourcesFile, []byte(testCase.apiResourcesOutput), 0o644); err != nil {
				t.Fatalf("write api resources fixture: %v", err)
			}
			fakeKubectl := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %s
if [ "$1" = "--context" ] && [ "$3" = "api-resources" ]; then
  cat %s
elif [ "$1" = "--context" ] && [ "$3" = "create" ]; then
  printf 'kind: SyntheticManifest\ncommand: %%s\n' "$*"
elif [ "$1" = "--context" ] && [ "$3" = "apply" ]; then
  printf '\n---\n' >> %s
  cat >> %s
else
  exit 1
fi
`, kubectlLogPath, apiResourcesFile, appliedManifestPath, appliedManifestPath)
			if err := os.WriteFile(filepath.Join(binDir, "kubectl"), []byte(fakeKubectl), 0o755); err != nil {
				t.Fatalf("write fake kubectl: %v", err)
			}

			args := []string{scriptPath}
			if testCase.clusterArgument != "" {
				args = append(args, testCase.clusterArgument)
			}
			command := exec.Command("sh", args...)
			command.Env = []string{
				"PATH=" + binDir + ":/usr/bin:/bin",
				"EVAL_SERVICE_PORTAL_CA_CERT=" + caCertificatePath,
				"EVAL_KIND_CA_POLICY=" + policyPath,
			}
			output, err := command.CombinedOutput()
			if err != nil {
				t.Fatalf("script failed: %v: %s", err, output)
			}

			kindLogBytes, err := os.ReadFile(kindLogPath)
			if err != nil {
				t.Fatalf("read kind log: %v", err)
			}
			wantKindCall := "get nodes --name " + testCase.expectedCluster
			if strings.TrimSpace(string(kindLogBytes)) != wantKindCall {
				t.Errorf("kind invocation = %q, want %q", strings.TrimSpace(string(kindLogBytes)), wantKindCall)
			}

			dockerLogBytes, err := os.ReadFile(dockerLogPath)
			if err != nil {
				t.Fatalf("read docker log: %v", err)
			}
			dockerLog := string(dockerLogBytes)
			for _, node := range []string{testCase.expectedCluster + "-control-plane", testCase.expectedCluster + "-worker"} {
				if !strings.Contains(dockerLog, "cp -L "+caCertificatePath+" "+node+":/usr/local/share/ca-certificates/service-portal.crt") {
					t.Errorf("docker log missing cp for node %s: %s", node, dockerLog)
				}
				if !strings.Contains(dockerLog, "exec "+node+" sh -c chmod 0644 /usr/local/share/ca-certificates/service-portal.crt && update-ca-certificates && systemctl restart containerd") {
					t.Errorf("docker log missing update-ca-certificates + containerd restart for node %s: %s", node, dockerLog)
				}
			}

			kubectlLogBytes, err := os.ReadFile(kubectlLogPath)
			if err != nil {
				t.Fatalf("read kubectl log: %v", err)
			}
			kubectlLines := strings.Split(strings.TrimSpace(string(kubectlLogBytes)), "\n")
			wantContext := "kind-" + testCase.expectedCluster
			wantAPIResourcesCall := "--context " + wantContext + " api-resources --api-group=admissionregistration.k8s.io --no-headers"
			wantApplyCall := "--context " + wantContext + " apply -f -"
			wantConfigMapCall := fmt.Sprintf("--context %s create configmap %s --namespace %s --from-file=%s=%s --dry-run=client -o yaml",
				wantContext, ClusterCAConfigMapName, ClusterCAConfigMapNamespace, ClusterCABundleKey, caCertificatePath)
			if len(kubectlLines) != 4 || kubectlLines[0] != wantAPIResourcesCall || kubectlLines[1] != wantApplyCall || kubectlLines[2] != wantConfigMapCall || kubectlLines[3] != wantApplyCall {
				t.Errorf("kubectl invocations = %q", kubectlLines)
			}

			appliedBytes, err := os.ReadFile(appliedManifestPath)
			if err != nil {
				t.Fatalf("read applied manifest: %v", err)
			}
			applied := string(appliedBytes)
			wantAPIVersionLine := "apiVersion: " + testCase.expectedAPIVersion
			if count := strings.Count(applied, wantAPIVersionLine); count != 2 {
				t.Errorf("applied manifest has %d occurrences of %q, want 2: %s", count, wantAPIVersionLine, applied)
			}
			if !strings.Contains(applied, wantConfigMapCall) {
				t.Errorf("applied manifests missing ConfigMap apply: %s", applied)
			}
		})
	}

	t.Run("retries kubectl api-resources after containerd restart blip", func(t *testing.T) {
		runDir := t.TempDir()
		binDir := filepath.Join(runDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatalf("mkdir bin: %v", err)
		}

		caCertificatePath := filepath.Join(runDir, "tls.crt")
		if err := os.WriteFile(caCertificatePath, []byte("FAKE-CA-CERT"), 0o644); err != nil {
			t.Fatalf("write CA cert: %v", err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "kind"), []byte("#!/bin/sh\necho blip-cluster-control-plane\n"), 0o755); err != nil {
			t.Fatalf("write fake kind: %v", err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "docker"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("write fake docker: %v", err)
		}

		attemptFile := filepath.Join(runDir, "attempts.txt")
		kubectlLogPath := filepath.Join(runDir, "kubectl.log")
		appliedManifestPath := filepath.Join(runDir, "applied.yaml")
		fakeKubectl := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %s
if [ "$1" = "--context" ] && [ "$3" = "api-resources" ]; then
  count=0
  if [ -f %s ]; then
    count="$(cat %s)"
  fi
  count=$((count + 1))
  echo "$count" > %s
  if [ "$count" -lt 3 ]; then
    echo "The connection to the server 127.0.0.1:6443 was refused" >&2
    exit 1
  fi
  echo 'mutatingadmissionpolicies admissionregistration.k8s.io/v1beta1 false MutatingAdmissionPolicy'
elif [ "$1" = "--context" ] && [ "$3" = "create" ]; then
  printf 'kind: SyntheticManifest\ncommand: %%s\n' "$*"
elif [ "$1" = "--context" ] && [ "$3" = "apply" ]; then
  printf '\n---\n' >> %s
  cat >> %s
else
  exit 1
fi
`, kubectlLogPath, attemptFile, attemptFile, attemptFile, appliedManifestPath, appliedManifestPath)
		if err := os.WriteFile(filepath.Join(binDir, "kubectl"), []byte(fakeKubectl), 0o755); err != nil {
			t.Fatalf("write fake kubectl: %v", err)
		}

		command := exec.Command("sh", scriptPath, "blip-cluster")
		command.Env = []string{
			"PATH=" + binDir + ":/usr/bin:/bin",
			"EVAL_SERVICE_PORTAL_CA_CERT=" + caCertificatePath,
			"EVAL_KIND_CA_POLICY=" + policyPath,
			"EVAL_KIND_RETRY_DELAY_SECONDS=0",
		}
		output, err := command.CombinedOutput()
		if err != nil {
			t.Fatalf("expected script to succeed after transient kubectl failures, got %v: %s", err, output)
		}

		kubectlLogBytes, err := os.ReadFile(kubectlLogPath)
		if err != nil {
			t.Fatalf("read kubectl log: %v", err)
		}
		kubectlLines := strings.Split(strings.TrimSpace(string(kubectlLogBytes)), "\n")
		if len(kubectlLines) != 6 {
			t.Fatalf("expected 6 kubectl calls (3 api-resources + policy apply + configmap create/apply), got %d: %q", len(kubectlLines), kubectlLines)
		}
		wantApplyCall := "--context kind-blip-cluster apply -f -"
		if kubectlLines[3] != wantApplyCall || kubectlLines[5] != wantApplyCall {
			t.Errorf("kubectl apply calls = [%q %q], want %q", kubectlLines[3], kubectlLines[5], wantApplyCall)
		}

		appliedBytes, err := os.ReadFile(appliedManifestPath)
		if err != nil {
			t.Fatalf("read applied manifest: %v", err)
		}
		if count := strings.Count(string(appliedBytes), "apiVersion: admissionregistration.k8s.io/v1beta1"); count != 2 {
			t.Errorf("applied manifest missing rewritten v1beta1 apiVersion: %s", string(appliedBytes))
		}
	})

	t.Run("fails cleanly after exhausting kubectl api-resources retries", func(t *testing.T) {
		runDir := t.TempDir()
		binDir := filepath.Join(runDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatalf("mkdir bin: %v", err)
		}

		caCertificatePath := filepath.Join(runDir, "tls.crt")
		if err := os.WriteFile(caCertificatePath, []byte("FAKE-CA-CERT"), 0o644); err != nil {
			t.Fatalf("write CA cert: %v", err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "kind"), []byte("#!/bin/sh\necho kind-control-plane\n"), 0o755); err != nil {
			t.Fatalf("write fake kind: %v", err)
		}
		if err := os.WriteFile(filepath.Join(binDir, "docker"), []byte("#!/bin/sh\nexit 0\n"), 0o755); err != nil {
			t.Fatalf("write fake docker: %v", err)
		}

		kubectlLogPath := filepath.Join(runDir, "kubectl.log")
		fakeKubectl := fmt.Sprintf(`#!/bin/sh
echo "$*" >> %s
echo "connection refused" >&2
exit 1
`, kubectlLogPath)
		if err := os.WriteFile(filepath.Join(binDir, "kubectl"), []byte(fakeKubectl), 0o755); err != nil {
			t.Fatalf("write fake kubectl: %v", err)
		}

		command := exec.Command("sh", scriptPath)
		command.Env = []string{
			"PATH=" + binDir + ":/usr/bin:/bin",
			"EVAL_SERVICE_PORTAL_CA_CERT=" + caCertificatePath,
			"EVAL_KIND_CA_POLICY=" + policyPath,
			"EVAL_KIND_RETRY_DELAY_SECONDS=0",
		}
		output, err := command.CombinedOutput()
		if err == nil {
			t.Fatalf("expected error after exhausting retries, got exit 0: %s", output)
		}
		if !strings.Contains(string(output), "after 15 attempts") {
			t.Errorf("expected retry exhaustion message, got: %s", output)
		}

		kubectlLogBytes, err := os.ReadFile(kubectlLogPath)
		if err != nil {
			t.Fatalf("read kubectl log: %v", err)
		}
		kubectlLines := strings.Split(strings.TrimSpace(string(kubectlLogBytes)), "\n")
		if len(kubectlLines) != 15 {
			t.Errorf("expected 15 kubectl api-resources attempts, got %d", len(kubectlLines))
		}
	})

	t.Run("fails cleanly when MutatingAdmissionPolicy API is not served", func(t *testing.T) {
		runDir := t.TempDir()
		binDir := filepath.Join(runDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatalf("mkdir bin: %v", err)
		}

		caCertificatePath := filepath.Join(runDir, "tls.crt")
		if err := os.WriteFile(caCertificatePath, []byte("FAKE-CA-CERT"), 0o644); err != nil {
			t.Fatalf("write CA cert: %v", err)
		}
		fakeKind := `#!/bin/sh
echo kind-control-plane
`
		if err := os.WriteFile(filepath.Join(binDir, "kind"), []byte(fakeKind), 0o755); err != nil {
			t.Fatalf("write fake kind: %v", err)
		}
		fakeDocker := `#!/bin/sh
exit 0
`
		if err := os.WriteFile(filepath.Join(binDir, "docker"), []byte(fakeDocker), 0o755); err != nil {
			t.Fatalf("write fake docker: %v", err)
		}
		fakeKubectl := `#!/bin/sh
if [ "$1" = "--context" ] && [ "$3" = "api-resources" ]; then
  echo 'mutatingwebhookconfigurations admissionregistration.k8s.io/v1 false MutatingWebhookConfiguration'
fi
`
		if err := os.WriteFile(filepath.Join(binDir, "kubectl"), []byte(fakeKubectl), 0o755); err != nil {
			t.Fatalf("write fake kubectl: %v", err)
		}

		command := exec.Command("sh", scriptPath)
		command.Env = []string{
			"PATH=" + binDir + ":/usr/bin:/bin",
			"EVAL_SERVICE_PORTAL_CA_CERT=" + caCertificatePath,
			"EVAL_KIND_CA_POLICY=" + policyPath,
		}
		output, err := command.CombinedOutput()
		if err == nil {
			t.Fatalf("expected error when MutatingAdmissionPolicy API is absent, got exit 0: %s", output)
		}
		if !strings.Contains(string(output), "MutatingAdmissionPolicy API not found") {
			t.Errorf("expected helpful error message, got: %s", output)
		}
	})

	t.Run("publishes kube-public/service-portal-ca ConfigMap idempotently across re-runs", func(t *testing.T) {
		runDir := t.TempDir()
		binDir := filepath.Join(runDir, "bin")
		if err := os.MkdirAll(binDir, 0o755); err != nil {
			t.Fatalf("mkdir bin: %v", err)
		}
		caCertificatePath := filepath.Join(runDir, "tls.crt")
		if err := os.WriteFile(caCertificatePath, []byte("FAKE-CA-CERT"), 0o644); err != nil {
			t.Fatalf("write CA cert: %v", err)
		}
		appliedPath := filepath.Join(runDir, "applied.yaml")
		for name, body := range map[string]string{
			"kind":   "echo rerun-cluster-control-plane\n",
			"docker": "exit 0\n",
			"kubectl": fmt.Sprintf(
				"case \"$1:$3\" in\n  --context:api-resources) echo 'mutatingadmissionpolicies admissionregistration.k8s.io/v1beta1 false MutatingAdmissionPolicy' ;;\n  --context:create) printf 'applied: %%s\\n' \"$*\" ;;\n  --context:apply) cat >> %s ;;\n  *) exit 1 ;;\nesac\n",
				appliedPath,
			),
		} {
			if err := os.WriteFile(filepath.Join(binDir, name), []byte("#!/bin/sh\n"+body), 0o755); err != nil {
				t.Fatalf("write fake %s: %v", name, err)
			}
		}

		wantConfigMap := fmt.Sprintf("applied: --context kind-rerun-cluster create configmap %s --namespace %s --from-file=%s=%s --dry-run=client -o yaml",
			ClusterCAConfigMapName, ClusterCAConfigMapNamespace, ClusterCABundleKey, caCertificatePath)
		for runIndex := range 2 {
			command := exec.Command("sh", scriptPath, "rerun-cluster")
			command.Env = []string{
				"PATH=" + binDir + ":/usr/bin:/bin",
				"EVAL_SERVICE_PORTAL_CA_CERT=" + caCertificatePath,
				"EVAL_KIND_CA_POLICY=" + policyPath,
			}
			if output, err := command.CombinedOutput(); err != nil {
				t.Fatalf("run %d failed: %v: %s", runIndex, err, output)
			}
		}
		appliedBytes, err := os.ReadFile(appliedPath)
		if err != nil {
			t.Fatalf("read applied manifests: %v", err)
		}
		if count := strings.Count(string(appliedBytes), wantConfigMap); count != 2 {
			t.Errorf("ConfigMap apply count = %d, want 2:\n%s", count, string(appliedBytes))
		}
	})
}

func TestConfigMapAndEnsureConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1 scheme: %v", err)
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	ctx := t.Context()

	// First call creates the ConfigMap.
	if err := EnsureConfigMap(ctx, kubeClient, "custom-sandbox-ns"); err != nil {
		t.Fatalf("EnsureConfigMap create: %v", err)
	}

	var created corev1.ConfigMap
	key := types.NamespacedName{Namespace: "custom-sandbox-ns", Name: ConfigMapName}
	if err := kubeClient.Get(ctx, key, &created); err != nil {
		t.Fatalf("get created configmap: %v", err)
	}
	if created.Data[KindConfigKey] != KindConfigYAML() {
		t.Errorf("ConfigMap[%q] mismatch", KindConfigKey)
	}
	if created.Data[ServicePortalCAPolicyKey] != ServicePortalCAPolicyYAML() {
		t.Errorf("ConfigMap[%q] mismatch", ServicePortalCAPolicyKey)
	}
	if created.Data[TrustServicePortalScriptKey] != TrustServicePortalScript() {
		t.Errorf("ConfigMap[%q] mismatch", TrustServicePortalScriptKey)
	}
	if created.Data[DockerDaemonConfigKey] != DockerDaemonConfigJSON() {
		t.Errorf("ConfigMap[%q] mismatch", DockerDaemonConfigKey)
	}

	// Second call is idempotent (no-op).
	resourceVersionBefore := created.ResourceVersion
	if err := EnsureConfigMap(ctx, kubeClient, "custom-sandbox-ns"); err != nil {
		t.Fatalf("EnsureConfigMap idempotent: %v", err)
	}
	var unchanged corev1.ConfigMap
	if err := kubeClient.Get(ctx, key, &unchanged); err != nil {
		t.Fatalf("get unchanged configmap: %v", err)
	}
	if unchanged.ResourceVersion != resourceVersionBefore {
		t.Errorf("ResourceVersion changed on no-op EnsureConfigMap: %s -> %s", resourceVersionBefore, unchanged.ResourceVersion)
	}

	// Drifted ConfigMap is reconciled back to desired content.
	drifted := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            ConfigMapName,
			Namespace:       "custom-sandbox-ns",
			ResourceVersion: unchanged.ResourceVersion,
		},
		Data: map[string]string{
			KindConfigKey: "stale",
		},
	}
	if err := kubeClient.Update(ctx, drifted); err != nil {
		t.Fatalf("update drifted configmap: %v", err)
	}
	if err := EnsureConfigMap(ctx, kubeClient, "custom-sandbox-ns"); err != nil {
		t.Fatalf("EnsureConfigMap reconcile drift: %v", err)
	}
	var reconciled corev1.ConfigMap
	if err := kubeClient.Get(ctx, key, &reconciled); err != nil {
		t.Fatalf("get reconciled configmap: %v", err)
	}
	if reconciled.Data[KindConfigKey] != KindConfigYAML() ||
		reconciled.Data[ServicePortalCAPolicyKey] != ServicePortalCAPolicyYAML() ||
		reconciled.Data[TrustServicePortalScriptKey] != TrustServicePortalScript() {
		t.Errorf("reconciled ConfigMap data mismatch: %+v", reconciled.Data)
	}
}

func TestEnvironmentVariables(t *testing.T) {
	environmentVariables := EnvironmentVariables()
	if len(environmentVariables) != 3 {
		t.Fatalf("len(EnvironmentVariables()) = %d, want 3", len(environmentVariables))
	}
	expected := map[string]string{
		EvalKindConfigEnvironmentVariable:      "/etc/eval-runner/kind/kind-config.yaml",
		EvalKindCAPolicyEnvironmentVariable:    "/etc/eval-runner/kind/service-portal-ca-policy.yaml",
		EvalKindTrustScriptEnvironmentVariable: "/etc/eval-runner/kind/trust-service-portal.sh",
	}
	for _, environmentVariable := range environmentVariables {
		want, ok := expected[environmentVariable.Name]
		if !ok {
			t.Errorf("unexpected environment variable %q", environmentVariable.Name)
			continue
		}
		if environmentVariable.Value != want {
			t.Errorf("%s = %q, want %q", environmentVariable.Name, environmentVariable.Value, want)
		}
	}
}

func splitYAMLDocuments(manifest string) []string {
	rawDocuments := strings.Split(manifest, `
---
`)
	documents := make([]string, 0, len(rawDocuments))
	for _, document := range rawDocuments {
		trimmed := strings.TrimSpace(document)
		if trimmed != "" {
			documents = append(documents, trimmed)
		}
	}
	return documents
}
