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
	"fmt"
	"strings"

	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
)

const (
	kindNodeLabelKey = "eval-runner.gke-labs.dev/kind"
)

func resourceLabels(repoKey string, serviceName string) map[string]string {
	labels := map[string]string{
		"app":             serviceName,
		ComponentLabelKey: ComponentLabelValue,
		ManagedByLabelKey: ManagedByLabelValue,
	}
	if sanitizedRepo := consumer.SanitizeLabelValue(repoKey); sanitizedRepo != "" {
		labels[RepoLabelKey] = sanitizedRepo
	}
	return labels
}

func resourceAnnotations(repoKey string) map[string]string {
	return map[string]string{
		RepoKeyAnnotation: strings.TrimSpace(repoKey),
	}
}

// RenderPVC builds the desired PersistentVolumeClaim backing a repository's dedicated OCI registry.
func RenderPVC(repoKey string, namespace string) *corev1.PersistentVolumeClaim {
	serviceName := ServiceName(repoKey)
	effectiveNamespace := EffectiveNamespace(namespace)
	return &corev1.PersistentVolumeClaim{
		ObjectMeta: metav1.ObjectMeta{
			Name:        serviceName,
			Namespace:   effectiveNamespace,
			Labels:      resourceLabels(repoKey, serviceName),
			Annotations: resourceAnnotations(repoKey),
		},
		Spec: corev1.PersistentVolumeClaimSpec{
			AccessModes: []corev1.PersistentVolumeAccessMode{
				corev1.ReadWriteOnce,
			},
			Resources: corev1.VolumeResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceStorage: resource.MustParse(DefaultStorageSize),
				},
			},
		},
	}
}

// RenderDeployment builds the desired Deployment for a repository's dedicated OCI registry
// and access-policy sidecar.
func RenderDeployment(repoKey string, namespace string, sidecarImage string) *appsv1.Deployment {
	serviceName := ServiceName(repoKey)
	effectiveNamespace := EffectiveNamespace(namespace)
	effectiveSidecarImage := strings.TrimSpace(sidecarImage)
	if effectiveSidecarImage == "" {
		effectiveSidecarImage = DefaultSidecarImage
	}

	labels := resourceLabels(repoKey, serviceName)
	selectorLabels := map[string]string{
		"app": serviceName,
	}
	tmpSizeLimit := resource.MustParse("256Mi")

	containerSecurityContext := &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		ReadOnlyRootFilesystem:   ptr.To(true),
		RunAsNonRoot:             ptr.To(true),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}

	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{
			Name:        serviceName,
			Namespace:   effectiveNamespace,
			Labels:      labels,
			Annotations: resourceAnnotations(repoKey),
		},
		Spec: appsv1.DeploymentSpec{
			Replicas: ptr.To(int32(1)),
			Strategy: appsv1.DeploymentStrategy{
				Type: appsv1.RecreateDeploymentStrategyType,
			},
			Selector: &metav1.LabelSelector{
				MatchLabels: selectorLabels,
			},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Annotations: map[string]string{
						"cluster-autoscaler.kubernetes.io/safe-to-evict": "false",
						RepoKeyAnnotation: strings.TrimSpace(repoKey),
					},
					Labels: labels,
				},
				Spec: corev1.PodSpec{
					AutomountServiceAccountToken: ptr.To(false),
					PriorityClassName:            PriorityClassName,
					Affinity: &corev1.Affinity{
						NodeAffinity: &corev1.NodeAffinity{
							RequiredDuringSchedulingIgnoredDuringExecution: &corev1.NodeSelector{
								NodeSelectorTerms: []corev1.NodeSelectorTerm{
									{
										MatchExpressions: []corev1.NodeSelectorRequirement{
											{
												Key:      kindNodeLabelKey,
												Operator: corev1.NodeSelectorOpNotIn,
												Values:   []string{"true"},
											},
										},
									},
								},
							},
						},
					},
					SecurityContext: &corev1.PodSecurityContext{
						RunAsNonRoot: ptr.To(true),
						RunAsUser:    ptr.To(int64(1000)),
						RunAsGroup:   ptr.To(int64(1000)),
						FSGroup:      ptr.To(int64(1000)),
						SeccompProfile: &corev1.SeccompProfile{
							Type: corev1.SeccompProfileTypeRuntimeDefault,
						},
					},
					Containers: []corev1.Container{
						{
							Name:            "registry",
							Image:           DefaultRegistryImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Env: []corev1.EnvVar{
								{
									Name:  "REGISTRY_HTTP_ADDR",
									Value: fmt.Sprintf("127.0.0.1:%d", UpstreamRegistryPort),
								},
								{
									Name:  "REGISTRY_HTTP_RELATIVEURLS",
									Value: "true",
								},
								{
									Name:  "REGISTRY_STORAGE_FILESYSTEM_ROOTDIRECTORY",
									Value: "/var/lib/registry",
								},
								{
									Name:  "REGISTRY_STORAGE_DELETE_ENABLED",
									Value: "true",
								},
							},
							VolumeMounts: []corev1.VolumeMount{
								{
									Name:      "registry-data",
									MountPath: "/var/lib/registry",
								},
								{
									Name:      "tmp",
									MountPath: "/tmp",
								},
							},
							SecurityContext: containerSecurityContext.DeepCopy(),
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("100m"),
									corev1.ResourceMemory: resource.MustParse("256Mi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("1"),
									corev1.ResourceMemory: resource.MustParse("1Gi"),
								},
							},
						},
						{
							Name:            SidecarSubcommand,
							Image:           effectiveSidecarImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Command:         []string{"/eval-runner", SidecarSubcommand},
							Args: []string{
								fmt.Sprintf("--upstream=http://127.0.0.1:%d", UpstreamRegistryPort),
								fmt.Sprintf("--read-write-address=:%d", PortReadWrite),
								fmt.Sprintf("--read-only-address=:%d", PortReadOnly),
								fmt.Sprintf("--pull-request-prebuild-address=:%d", PortPullRequestPrebuild),
							},
							Ports: []corev1.ContainerPort{
								{
									Name:          "http",
									ContainerPort: PortReadWrite,
									Protocol:      corev1.ProtocolTCP,
								},
								{
									Name:          "http-readonly",
									ContainerPort: PortReadOnly,
									Protocol:      corev1.ProtocolTCP,
								},
								{
									Name:          "http-pr-prebuild",
									ContainerPort: PortPullRequestPrebuild,
									Protocol:      corev1.ProtocolTCP,
								},
							},
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/v2/",
										Port: intstr.FromInt32(PortReadOnly),
									},
								},
								InitialDelaySeconds: 5,
								PeriodSeconds:       15,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/v2/",
										Port: intstr.FromInt32(PortReadOnly),
									},
								},
								InitialDelaySeconds: 2,
								PeriodSeconds:       10,
							},
							SecurityContext: containerSecurityContext.DeepCopy(),
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("50m"),
									corev1.ResourceMemory: resource.MustParse("64Mi"),
								},
								Limits: corev1.ResourceList{
									corev1.ResourceCPU:    resource.MustParse("500m"),
									corev1.ResourceMemory: resource.MustParse("256Mi"),
								},
							},
						},
					},
					Volumes: []corev1.Volume{
						{
							Name: "registry-data",
							VolumeSource: corev1.VolumeSource{
								PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{
									ClaimName: serviceName,
								},
							},
						},
						{
							Name: "tmp",
							VolumeSource: corev1.VolumeSource{
								EmptyDir: &corev1.EmptyDirVolumeSource{
									SizeLimit: &tmpSizeLimit,
								},
							},
						},
					},
				},
			},
		},
	}
}

// RenderService builds the desired ClusterIP Service exposing the read-write,
// strict read-only, and PR-prebuild endpoints for a repository's dedicated OCI registry.
func RenderService(repoKey string, namespace string) *corev1.Service {
	serviceName := ServiceName(repoKey)
	effectiveNamespace := EffectiveNamespace(namespace)
	return &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:        serviceName,
			Namespace:   effectiveNamespace,
			Labels:      resourceLabels(repoKey, serviceName),
			Annotations: resourceAnnotations(repoKey),
		},
		Spec: corev1.ServiceSpec{
			Selector: map[string]string{
				"app": serviceName,
			},
			Ports: []corev1.ServicePort{
				{
					Name:       "http",
					Port:       PortReadWrite,
					TargetPort: intstr.FromInt32(PortReadWrite),
					Protocol:   corev1.ProtocolTCP,
				},
				{
					Name:       "http-readonly",
					Port:       PortReadOnly,
					TargetPort: intstr.FromInt32(PortReadOnly),
					Protocol:   corev1.ProtocolTCP,
				},
				{
					Name:       "http-pr-prebuild",
					Port:       PortPullRequestPrebuild,
					TargetPort: intstr.FromInt32(PortPullRequestPrebuild),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}
}
