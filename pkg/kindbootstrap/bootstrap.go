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
	"context"
	"fmt"
	"maps"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// ConfigMapName is the name of the managed ConfigMap in the sandbox namespace
	// that stores kind bootstrap assets for automatic service portal CA trust.
	ConfigMapName = "eval-runner-kind-bootstrap"

	// DefaultSandboxNamespace is the fallback namespace when none is provided.
	DefaultSandboxNamespace = "eval-runner-sandbox"

	// VolumeName is the pod volume name used to mount the kind bootstrap ConfigMap.
	VolumeName = "kind-bootstrap"

	// MountPath is the read-only mount path in kind-cluster task sandboxes.
	MountPath = "/etc/eval-runner/kind"

	// KindConfigKey is the ConfigMap key for the kind cluster configuration.
	KindConfigKey = "kind-config.yaml"

	// ServicePortalCAPolicyKey is the ConfigMap key for the MutatingAdmissionPolicy
	// and MutatingAdmissionPolicyBinding manifest.
	ServicePortalCAPolicyKey = "service-portal-ca-policy.yaml"

	// TrustServicePortalScriptKey is the ConfigMap key for the POSIX sh bootstrap helper.
	TrustServicePortalScriptKey = "trust-service-portal.sh"

	// DockerDaemonConfigKey is the ConfigMap key for the Docker daemon configuration
	// enabling the containerd image store on prebuild DinD sidecars.
	DockerDaemonConfigKey = "daemon.json"

	// DockerDaemonConfigMountPath is the mount path of daemon.json inside prebuild DinD sidecars.
	DockerDaemonConfigMountPath = "/etc/docker/daemon.json"

	// EvalKindConfigEnvironmentVariable is the env var pointing to kind-config.yaml.
	EvalKindConfigEnvironmentVariable = "EVAL_KIND_CONFIG"

	// EvalKindCAPolicyEnvironmentVariable is the env var pointing to service-portal-ca-policy.yaml.
	EvalKindCAPolicyEnvironmentVariable = "EVAL_KIND_CA_POLICY"

	// EvalKindTrustScriptEnvironmentVariable is the env var pointing to trust-service-portal.sh.
	EvalKindTrustScriptEnvironmentVariable = "EVAL_KIND_TRUST_SCRIPT"

	// KindConfigPath is the in-sandbox path to kind-config.yaml.
	KindConfigPath = MountPath + "/" + KindConfigKey

	// ServicePortalCAPolicyPath is the in-sandbox path to service-portal-ca-policy.yaml.
	ServicePortalCAPolicyPath = MountPath + "/" + ServicePortalCAPolicyKey

	// TrustServicePortalScriptPath is the in-sandbox path to trust-service-portal.sh.
	TrustServicePortalScriptPath = MountPath + "/" + TrustServicePortalScriptKey

	// ServicePortalCAVolumeName is the hostPath volume name injected into kind pods.
	ServicePortalCAVolumeName = "service-portal-ca"

	// NodeCABundleHostPath is the CA bundle path on kind nodes containing public CAs
	// plus the service portal CA after update-ca-certificates runs.
	NodeCABundleHostPath = "/etc/ssl/certs/ca-certificates.crt"

	// PodCABundleMountPath is the read-only mount path inside mutated kind pods.
	PodCABundleMountPath = "/etc/service-portal/ca-certificates.crt"

	// DefaultPolicyAPIVersion is the default admissionregistration API version used
	// in service-portal-ca-policy.yaml.
	DefaultPolicyAPIVersion = "admissionregistration.k8s.io/v1alpha1"

	// PolicyName is the metadata.name of the MutatingAdmissionPolicy and its binding.
	PolicyName = "service-portal-ca-trust"

	// ClusterCAConfigMapNamespace is the namespace of the published kind CA ConfigMap.
	ClusterCAConfigMapNamespace = "kube-public"

	// ClusterCAConfigMapName is the name of the published kind CA ConfigMap.
	ClusterCAConfigMapName = "service-portal-ca"

	// ClusterCABundleKey is the data key used in the published kind CA ConfigMap.
	ClusterCABundleKey = "ca.crt"
)

const kindConfigYAML = `kind: Cluster
apiVersion: kind.x-k8s.io/v1alpha4
featureGates:
  MutatingAdmissionPolicy: true
runtimeConfig:
  "admissionregistration.k8s.io/v1alpha1": "true"
`

const servicePortalCAPolicyYAML = `apiVersion: admissionregistration.k8s.io/v1alpha1
kind: MutatingAdmissionPolicy
metadata:
  name: service-portal-ca-trust
spec:
  failurePolicy: Fail
  reinvocationPolicy: IfNeeded
  matchConstraints:
    resourceRules:
      - apiGroups: [""]
        apiVersions: ["v1"]
        operations: ["CREATE"]
        resources: ["pods"]
  matchConditions:
    - name: exclude-kube-system
      expression: 'object.metadata.namespace != "kube-system"'
  mutations:
    - patchType: ApplyConfiguration
      applyConfiguration:
        expression: |
          Object{
            spec: Object.spec{
              volumes: [
                Object.spec.volumes{
                  name: "service-portal-ca",
                  hostPath: Object.spec.volumes.hostPath{
                    path: "/etc/ssl/certs/ca-certificates.crt",
                    type: "File"
                  }
                }
              ],
              containers: object.spec.containers.map(container, Object.spec.containers{
                name: container.name,
                volumeMounts: [
                  Object.spec.containers.volumeMounts{
                    name: "service-portal-ca",
                    mountPath: "/etc/service-portal/ca-certificates.crt",
                    readOnly: true
                  }
                ],
                env: [
                  Object.spec.containers.env{
                    name: "SSL_CERT_FILE",
                    value: "/etc/service-portal/ca-certificates.crt"
                  },
                  Object.spec.containers.env{
                    name: "REQUESTS_CA_BUNDLE",
                    value: "/etc/service-portal/ca-certificates.crt"
                  },
                  Object.spec.containers.env{
                    name: "NODE_EXTRA_CA_CERTS",
                    value: "/etc/service-portal/ca-certificates.crt"
                  },
                  Object.spec.containers.env{
                    name: "CURL_CA_BUNDLE",
                    value: "/etc/service-portal/ca-certificates.crt"
                  }
                ]
              })
            }
          }
    - patchType: ApplyConfiguration
      applyConfiguration:
        expression: |
          has(object.spec.initContainers) && size(object.spec.initContainers) > 0 ?
            Object{
              spec: Object.spec{
                initContainers: object.spec.initContainers.map(container, Object.spec.initContainers{
                  name: container.name,
                  volumeMounts: [
                    Object.spec.initContainers.volumeMounts{
                      name: "service-portal-ca",
                      mountPath: "/etc/service-portal/ca-certificates.crt",
                      readOnly: true
                    }
                  ],
                  env: [
                    Object.spec.initContainers.env{
                      name: "SSL_CERT_FILE",
                      value: "/etc/service-portal/ca-certificates.crt"
                    },
                    Object.spec.initContainers.env{
                      name: "REQUESTS_CA_BUNDLE",
                      value: "/etc/service-portal/ca-certificates.crt"
                    },
                    Object.spec.initContainers.env{
                      name: "NODE_EXTRA_CA_CERTS",
                      value: "/etc/service-portal/ca-certificates.crt"
                    },
                    Object.spec.initContainers.env{
                      name: "CURL_CA_BUNDLE",
                      value: "/etc/service-portal/ca-certificates.crt"
                    }
                  ]
                })
              }
            } :
            Object{}
---
apiVersion: admissionregistration.k8s.io/v1alpha1
kind: MutatingAdmissionPolicyBinding
metadata:
  name: service-portal-ca-trust
spec:
  policyName: service-portal-ca-trust
`

const trustServicePortalScript = `#!/bin/sh
set -eu

cluster_name="${1:-kind}"
ca_certificate_path="${EVAL_SERVICE_PORTAL_CA_CERT:-/etc/service-portal/ca/tls.crt}"
policy_file="${EVAL_KIND_CA_POLICY:-/etc/eval-runner/kind/service-portal-ca-policy.yaml}"

if [ ! -f "$ca_certificate_path" ]; then
  exit 0
fi

if [ ! -f "$policy_file" ]; then
  echo "service portal CA policy file not found: $policy_file" >&2
  exit 1
fi

nodes="$(kind get nodes --name "$cluster_name")"
if [ -z "$nodes" ]; then
  echo "no kind nodes found for cluster '$cluster_name'" >&2
  exit 1
fi

for node in $nodes; do
  docker cp -L "$ca_certificate_path" "${node}:/usr/local/share/ca-certificates/service-portal.crt"
  docker exec "$node" sh -c "chmod 0644 /usr/local/share/ca-certificates/service-portal.crt && update-ca-certificates && systemctl restart containerd"
done

kubectl_context="kind-${cluster_name}"
retry_delay_seconds="${EVAL_KIND_RETRY_DELAY_SECONDS:-2}"
api_resources=""
attempt=1
while [ "$attempt" -le 15 ]; do
  if api_resources="$(kubectl --context "$kubectl_context" api-resources --api-group=admissionregistration.k8s.io --no-headers)"; then
    break
  fi
  if [ "$attempt" -eq 15 ]; then
    echo "failed to query admissionregistration.k8s.io API resources on context '$kubectl_context' after 15 attempts" >&2
    exit 1
  fi
  attempt=$((attempt + 1))
  sleep "$retry_delay_seconds"
done

policy_api_version=""
while IFS= read -r line; do
  case "$line" in
    mutatingadmissionpolicies[[:space:]]*)
      case "$line" in
        *admissionregistration.k8s.io/v1beta1*)
          policy_api_version="admissionregistration.k8s.io/v1beta1"
          ;;
        *admissionregistration.k8s.io/v1alpha1*)
          policy_api_version="admissionregistration.k8s.io/v1alpha1"
          ;;
        *admissionregistration.k8s.io/v1[[:space:]]*|*admissionregistration.k8s.io/v1)
          policy_api_version="admissionregistration.k8s.io/v1"
          ;;
      esac
      break
      ;;
  esac
done <<EOF
$api_resources
EOF

if [ -z "$policy_api_version" ]; then
  echo 'MutatingAdmissionPolicy API not found in cluster (ensure kind cluster was created with --config "$EVAL_KIND_CONFIG")' >&2
  exit 1
fi

sed "s|admissionregistration.k8s.io/v1alpha1|${policy_api_version}|g" "$policy_file" | kubectl --context "$kubectl_context" apply -f -

ca_configmap_manifest="$(kubectl --context "$kubectl_context" create configmap service-portal-ca --namespace kube-public --from-file="ca.crt=${ca_certificate_path}" --dry-run=client -o yaml)"
printf '%s\n' "$ca_configmap_manifest" | kubectl --context "$kubectl_context" apply -f -
`

// KindConfigYAML returns the kind.x-k8s.io/v1alpha4 Cluster configuration
// enabling MutatingAdmissionPolicy.
func KindConfigYAML() string {
	return kindConfigYAML
}

// ServicePortalCAPolicyYAML returns the MutatingAdmissionPolicy and
// MutatingAdmissionPolicyBinding manifest injecting the service portal CA bundle
// into non-kube-system pods.
func ServicePortalCAPolicyYAML() string {
	return servicePortalCAPolicyYAML
}

// TrustServicePortalScript returns the POSIX sh helper that installs the service
// portal CA on all kind nodes, applies the MutatingAdmissionPolicy with the
// cluster's served admissionregistration API version, and publishes the CA bundle
// ConfigMap in kube-public.
func TrustServicePortalScript() string {
	return trustServicePortalScript
}

// EnvironmentVariables returns the environment variables exposed on kind-cluster
// task containers when service portal interception is enabled.
func EnvironmentVariables() []corev1.EnvVar {
	return []corev1.EnvVar{
		{
			Name:  EvalKindConfigEnvironmentVariable,
			Value: KindConfigPath,
		},
		{
			Name:  EvalKindCAPolicyEnvironmentVariable,
			Value: ServicePortalCAPolicyPath,
		},
		{
			Name:  EvalKindTrustScriptEnvironmentVariable,
			Value: TrustServicePortalScriptPath,
		},
	}
}

const dockerDaemonConfigJSON = `{
  "features": {
    "containerd-snapshotter": true
  }
}
`

// DockerDaemonConfigJSON returns the daemon.json mounted into prebuild DinD
// sidecars to enable the containerd image store required for registry mode=max caching.
func DockerDaemonConfigJSON() string {
	return dockerDaemonConfigJSON
}

// ConfigMap builds the desired eval-runner-kind-bootstrap ConfigMap in namespace.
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
			KindConfigKey:               kindConfigYAML,
			ServicePortalCAPolicyKey:    servicePortalCAPolicyYAML,
			TrustServicePortalScriptKey: trustServicePortalScript,
			DockerDaemonConfigKey:       dockerDaemonConfigJSON,
		},
	}
}

// EnsureConfigMap idempotently creates or updates the eval-runner-kind-bootstrap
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
				return fmt.Errorf("create kind bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, createError)
			}
			if getError := kubeClient.Get(ctx, key, &existing); getError != nil {
				return fmt.Errorf("re-read kind bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, getError)
			}
		} else if err != nil {
			return fmt.Errorf("read kind bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, err)
		}

		if maps.Equal(existing.Data, desired.Data) {
			return nil
		}

		existing.Data = maps.Clone(desired.Data)
		if err := kubeClient.Update(ctx, &existing); err != nil {
			return fmt.Errorf("update kind bootstrap configmap %s/%s: %w", desired.Namespace, desired.Name, err)
		}
		return nil
	})
}
