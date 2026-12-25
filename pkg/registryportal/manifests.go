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
	kindNodeLabelKey                = "eval-runner.gke-labs.dev/kind"
	garbageCollectInitContainerName = "garbage-collect"
	registryDataMountPath           = "/var/lib/registry"
	registryConfigPath              = "/etc/docker/registry/config.yml"
	registryRepositoriesPath        = registryDataMountPath + "/docker/registry/v2/repositories"
	registryBlobsPath               = registryDataMountPath + "/docker/registry/v2/blobs"
)

func registryVolumeMounts() []corev1.VolumeMount {
	return []corev1.VolumeMount{
		{
			Name:      "registry-data",
			MountPath: registryDataMountPath,
		},
		{
			Name:      "tmp",
			MountPath: "/tmp",
		},
	}
}

func restrictedContainerSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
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
}

func registryContainerResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("100m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("1"),
			corev1.ResourceMemory: resource.MustParse("1Gi"),
		},
	}
}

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

// ParseStorageSize parses storageSize as a positive Kubernetes storage quantity,
// defaulting to DefaultStorageSize when empty or whitespace-only.
func ParseStorageSize(storageSize string) (resource.Quantity, error) {
	trimmed := strings.TrimSpace(storageSize)
	if trimmed == "" {
		trimmed = DefaultStorageSize
	}
	quantity, err := resource.ParseQuantity(trimmed)
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("invalid registry storage size %q: %w", trimmed, err)
	}
	if quantity.Sign() <= 0 {
		return resource.Quantity{}, fmt.Errorf("invalid registry storage size %q: must be a positive Kubernetes storage quantity", trimmed)
	}
	return quantity, nil
}

// RenderPVC builds the desired PersistentVolumeClaim backing a repository's dedicated OCI registry.
func RenderPVC(repoKey string, namespace string, storageSize string) (*corev1.PersistentVolumeClaim, error) {
	storageQuantity, err := ParseStorageSize(storageSize)
	if err != nil {
		return nil, err
	}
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
					corev1.ResourceStorage: storageQuantity,
				},
			},
		},
	}, nil
}

// RenderDeployment builds the desired Deployment for a repository's dedicated registry:2 instance.
func RenderDeployment(repoKey string, namespace string) *appsv1.Deployment {
	serviceName := ServiceName(repoKey)
	effectiveNamespace := EffectiveNamespace(namespace)
	labels := resourceLabels(repoKey, serviceName)
	tmpSizeLimit := resource.MustParse("256Mi")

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
				MatchLabels: map[string]string{"app": serviceName},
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
					// Safe under strategy.type=Recreate: the previous registry pod has
					// terminated before this pod starts, so no pushes are in flight.
					InitContainers: []corev1.Container{
						{
							Name:            garbageCollectInitContainerName,
							Image:           DefaultRegistryImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Command: []string{
								"/bin/sh",
								"-ec",
								fmt.Sprintf(
									"if [ -d %s ] && [ -d %s ]; then exec registry garbage-collect --delete-untagged %s; fi",
									registryRepositoriesPath,
									registryBlobsPath,
									registryConfigPath,
								),
							},
							Env: []corev1.EnvVar{
								{
									Name:  "REGISTRY_STORAGE_FILESYSTEM_ROOTDIRECTORY",
									Value: registryDataMountPath,
								},
							},
							VolumeMounts:    registryVolumeMounts(),
							SecurityContext: restrictedContainerSecurityContext(),
							Resources:       registryContainerResources(),
						},
					},
					Containers: []corev1.Container{
						{
							Name:            "registry",
							Image:           DefaultRegistryImage,
							ImagePullPolicy: corev1.PullIfNotPresent,
							Ports: []corev1.ContainerPort{
								{
									Name:          "http",
									ContainerPort: Port,
									Protocol:      corev1.ProtocolTCP,
								},
							},
							Env: []corev1.EnvVar{
								{
									Name:  "REGISTRY_HTTP_ADDR",
									Value: fmt.Sprintf(":%d", Port),
								},
								{
									Name:  "REGISTRY_HTTP_RELATIVEURLS",
									Value: "true",
								},
								{
									Name:  "REGISTRY_STORAGE_FILESYSTEM_ROOTDIRECTORY",
									Value: registryDataMountPath,
								},
								{
									Name:  "REGISTRY_STORAGE_DELETE_ENABLED",
									Value: "true",
								},
							},
							VolumeMounts: registryVolumeMounts(),
							LivenessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/v2/",
										Port: intstr.FromInt32(Port),
									},
								},
								InitialDelaySeconds: 5,
								PeriodSeconds:       15,
							},
							ReadinessProbe: &corev1.Probe{
								ProbeHandler: corev1.ProbeHandler{
									HTTPGet: &corev1.HTTPGetAction{
										Path: "/v2/",
										Port: intstr.FromInt32(Port),
									},
								},
								InitialDelaySeconds: 2,
								PeriodSeconds:       10,
							},
							SecurityContext: restrictedContainerSecurityContext(),
							Resources:       registryContainerResources(),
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

// RenderService builds the desired ClusterIP Service exposing port 5000 for a repository's OCI registry.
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
					Port:       Port,
					TargetPort: intstr.FromInt32(Port),
					Protocol:   corev1.ProtocolTCP,
				},
			},
		},
	}
}
