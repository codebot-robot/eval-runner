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

package controller

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/discovery"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	schedulingv1 "k8s.io/api/scheduling/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	sigsyaml "sigs.k8s.io/yaml"
)

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("os.Getwd(): %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not find repo root (no go.mod found)")
		}
		dir = parent
	}
}

func readManifestDocuments(t *testing.T, manifestPath string) [][]byte {
	t.Helper()
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", manifestPath, err)
	}

	reader := yaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	var documents [][]byte
	for {
		document, err := reader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("failed to read yaml document from %s: %v", manifestPath, err)
		}
		if len(bytes.TrimSpace(document)) == 0 {
			continue
		}
		documents = append(documents, document)
	}
	return documents
}

func TestNamespacesManifest_ServicePortalsNamespace(t *testing.T) {
	root := findRepoRoot(t)
	manifestPath := filepath.Join(root, "k8s", "00-namespaces.yaml")

	var servicePortalsNamespace *corev1.Namespace
	for _, document := range readManifestDocuments(t, manifestPath) {
		var typeMeta metav1.TypeMeta
		if err := sigsyaml.Unmarshal(document, &typeMeta); err != nil {
			t.Fatalf("failed to unmarshal TypeMeta from %s: %v", manifestPath, err)
		}
		if typeMeta.Kind != "Namespace" {
			continue
		}
		var namespace corev1.Namespace
		if err := sigsyaml.Unmarshal(document, &namespace); err != nil {
			t.Fatalf("failed to unmarshal Namespace from %s: %v", manifestPath, err)
		}
		if namespace.Name == DefaultServicePortalsNamespace {
			namespaceCopy := namespace
			servicePortalsNamespace = &namespaceCopy
		}
	}

	if servicePortalsNamespace == nil {
		t.Fatalf("expected Namespace %q in %s", DefaultServicePortalsNamespace, manifestPath)
	}
	if got := servicePortalsNamespace.Labels["pod-security.kubernetes.io/enforce"]; got != "restricted" {
		t.Errorf("Namespace %q pod-security enforce label = %q, want %q", DefaultServicePortalsNamespace, got, "restricted")
	}
}

func TestRegistryServicePortalManifest_DurableAndEvictionProtected(t *testing.T) {
	root := findRepoRoot(t)
	manifestPath := filepath.Join(root, "k8s", "registry-service-portal.yaml")

	var priorityClasses []*schedulingv1.PriorityClass
	var persistentVolumeClaims []*corev1.PersistentVolumeClaim
	var deployments []*appsv1.Deployment
	var services []*corev1.Service

	for _, document := range readManifestDocuments(t, manifestPath) {
		var typeMeta metav1.TypeMeta
		if err := sigsyaml.Unmarshal(document, &typeMeta); err != nil {
			t.Fatalf("failed to unmarshal TypeMeta from %s: %v", manifestPath, err)
		}
		switch typeMeta.Kind {
		case "PriorityClass":
			var priorityClass schedulingv1.PriorityClass
			if err := sigsyaml.Unmarshal(document, &priorityClass); err != nil {
				t.Fatalf("failed to unmarshal PriorityClass from %s: %v", manifestPath, err)
			}
			priorityClasses = append(priorityClasses, &priorityClass)
		case "PersistentVolumeClaim":
			var claim corev1.PersistentVolumeClaim
			if err := sigsyaml.Unmarshal(document, &claim); err != nil {
				t.Fatalf("failed to unmarshal PersistentVolumeClaim from %s: %v", manifestPath, err)
			}
			persistentVolumeClaims = append(persistentVolumeClaims, &claim)
		case "Deployment":
			var deployment appsv1.Deployment
			if err := sigsyaml.Unmarshal(document, &deployment); err != nil {
				t.Fatalf("failed to unmarshal Deployment from %s: %v", manifestPath, err)
			}
			deployments = append(deployments, &deployment)
		case "Service":
			var service corev1.Service
			if err := sigsyaml.Unmarshal(document, &service); err != nil {
				t.Fatalf("failed to unmarshal Service from %s: %v", manifestPath, err)
			}
			services = append(services, &service)
		}
	}

	// 1. PriorityClass protects shared service portals from default-priority eviction.
	if len(priorityClasses) != 1 {
		t.Fatalf("expected 1 PriorityClass in %s, got %d", manifestPath, len(priorityClasses))
	}
	priorityClass := priorityClasses[0]
	const wantPriorityClassName = "eval-runner-service-portal"
	if priorityClass.Name != wantPriorityClassName {
		t.Errorf("PriorityClass name = %q, want %q", priorityClass.Name, wantPriorityClassName)
	}
	if priorityClass.Value <= 0 {
		t.Errorf("PriorityClass value = %d, want > 0", priorityClass.Value)
	}
	if priorityClass.GlobalDefault {
		t.Errorf("PriorityClass globalDefault = true, want false")
	}

	// 2. PersistentVolumeClaim provides durable storage for prebuilt images.
	if len(persistentVolumeClaims) != 1 {
		t.Fatalf("expected 1 PersistentVolumeClaim in %s, got %d", manifestPath, len(persistentVolumeClaims))
	}
	claim := persistentVolumeClaims[0]
	if claim.Name != DefaultRegistryServicePortalServiceName || claim.Namespace != DefaultServicePortalsNamespace {
		t.Errorf("PVC metadata = %s/%s, want %s/%s",
			claim.Namespace, claim.Name, DefaultServicePortalsNamespace, DefaultRegistryServicePortalServiceName)
	}
	storageRequest := claim.Spec.Resources.Requests[corev1.ResourceStorage]
	if storageRequest.IsZero() {
		t.Errorf("PVC storage request is zero, want positive storage size")
	}

	// 3. Deployment mounts the PVC (not emptyDir), uses Recreate strategy, avoids BestEffort QoS,
	//    sets PriorityClass, safe-to-evict=false, and excludes kind-cluster DinD nodes.
	if len(deployments) != 1 {
		t.Fatalf("expected 1 Deployment in %s, got %d", manifestPath, len(deployments))
	}
	deployment := deployments[0]
	if deployment.Name != DefaultRegistryServicePortalServiceName || deployment.Namespace != DefaultServicePortalsNamespace {
		t.Errorf("Deployment metadata = %s/%s, want %s/%s",
			deployment.Namespace, deployment.Name, DefaultServicePortalsNamespace, DefaultRegistryServicePortalServiceName)
	}
	if deployment.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
		t.Errorf("Deployment strategy.type = %q, want %q (required for ReadWriteOnce PVC)",
			deployment.Spec.Strategy.Type, appsv1.RecreateDeploymentStrategyType)
	}
	if deployment.Spec.Strategy.RollingUpdate != nil {
		t.Errorf("Deployment strategy.rollingUpdate must be nil when strategy.type is Recreate")
	}

	podTemplate := deployment.Spec.Template
	if got := podTemplate.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"]; got != "false" {
		t.Errorf("safe-to-evict annotation = %q, want %q", got, "false")
	}

	podSpec := podTemplate.Spec
	if podSpec.PriorityClassName != wantPriorityClassName {
		t.Errorf("pod priorityClassName = %q, want %q", podSpec.PriorityClassName, wantPriorityClassName)
	}
	if podSpec.Affinity == nil || podSpec.Affinity.NodeAffinity == nil ||
		podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution == nil {
		t.Fatalf("expected required nodeAffinity excluding %s=true", discovery.KindNodeSelectorLabel)
	}
	terms := podSpec.Affinity.NodeAffinity.RequiredDuringSchedulingIgnoredDuringExecution.NodeSelectorTerms
	if len(terms) == 0 {
		t.Fatalf("expected at least one nodeSelectorTerm in required nodeAffinity")
	}
	for i, term := range terms {
		excludesKind := false
		for _, expression := range term.MatchExpressions {
			if expression.Key != discovery.KindNodeSelectorLabel {
				continue
			}
			if expression.Operator == corev1.NodeSelectorOpDoesNotExist {
				excludesKind = true
				break
			}
			if expression.Operator == corev1.NodeSelectorOpNotIn {
				for _, value := range expression.Values {
					if value == "true" {
						excludesKind = true
						break
					}
				}
			}
		}
		if !excludesKind {
			t.Errorf("nodeSelectorTerms[%d] does not exclude %s=true: %+v", i, discovery.KindNodeSelectorLabel, term.MatchExpressions)
		}
	}

	if podSpec.SecurityContext == nil || podSpec.SecurityContext.RunAsNonRoot == nil || !*podSpec.SecurityContext.RunAsNonRoot {
		t.Errorf("expected pod securityContext.runAsNonRoot=true")
	}
	if podSpec.SecurityContext == nil || podSpec.SecurityContext.SeccompProfile == nil ||
		podSpec.SecurityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("expected pod securityContext.seccompProfile.type=RuntimeDefault")
	}

	if len(podSpec.Containers) != 1 {
		t.Fatalf("expected 1 container in registry-service-portal Deployment, got %d", len(podSpec.Containers))
	}
	container := podSpec.Containers[0]
	if container.Resources.Requests.Cpu().IsZero() || container.Resources.Requests.Memory().IsZero() {
		t.Errorf("container resources.requests must specify non-zero cpu and memory, got %+v", container.Resources.Requests)
	}
	if container.Resources.Limits.Cpu().IsZero() || container.Resources.Limits.Memory().IsZero() {
		t.Errorf("container resources.limits must specify non-zero cpu and memory, got %+v", container.Resources.Limits)
	}
	if container.SecurityContext == nil || container.SecurityContext.AllowPrivilegeEscalation == nil ||
		*container.SecurityContext.AllowPrivilegeEscalation {
		t.Errorf("expected container securityContext.allowPrivilegeEscalation=false")
	}
	if container.SecurityContext == nil || container.SecurityContext.ReadOnlyRootFilesystem == nil ||
		!*container.SecurityContext.ReadOnlyRootFilesystem {
		t.Errorf("expected container securityContext.readOnlyRootFilesystem=true")
	}

	relativeURLsSet := false
	for _, environmentVariable := range container.Env {
		if environmentVariable.Name == "REGISTRY_HTTP_RELATIVEURLS" && environmentVariable.Value == "true" {
			relativeURLsSet = true
			break
		}
	}
	if !relativeURLsSet {
		t.Errorf("expected registry container env to set REGISTRY_HTTP_RELATIVEURLS=\"true\", got %+v", container.Env)
	}

	var registryVolumeName string
	for _, mount := range container.VolumeMounts {
		if mount.MountPath == "/var/lib/registry" {
			registryVolumeName = mount.Name
			break
		}
	}
	if registryVolumeName == "" {
		t.Fatalf("expected volumeMount at /var/lib/registry")
	}
	var registryVolume *corev1.Volume
	for i := range podSpec.Volumes {
		if podSpec.Volumes[i].Name == registryVolumeName {
			registryVolume = &podSpec.Volumes[i]
			break
		}
	}
	if registryVolume == nil {
		t.Fatalf("volume %q mounted at /var/lib/registry not found in pod volumes", registryVolumeName)
	}
	if registryVolume.EmptyDir != nil {
		t.Errorf("registry data volume %q must not use emptyDir", registryVolumeName)
	}
	if registryVolume.PersistentVolumeClaim == nil || registryVolume.PersistentVolumeClaim.ClaimName != claim.Name {
		t.Errorf("registry data volume %q must reference PVC %q, got %+v",
			registryVolumeName, claim.Name, registryVolume.PersistentVolumeClaim)
	}

	// 4. Service matches controller service-portal constants.
	if len(services) != 1 {
		t.Fatalf("expected 1 Service in %s, got %d", manifestPath, len(services))
	}
	service := services[0]
	if service.Name != DefaultRegistryServicePortalServiceName || service.Namespace != DefaultServicePortalsNamespace {
		t.Errorf("Service metadata = %s/%s, want %s/%s",
			service.Namespace, service.Name, DefaultServicePortalsNamespace, DefaultRegistryServicePortalServiceName)
	}
	if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != DefaultRegistryServicePortalPort ||
		service.Spec.Ports[0].TargetPort.IntVal != DefaultRegistryServicePortalPort {
		t.Errorf("Service ports = %+v, want single port %d -> %d",
			service.Spec.Ports, DefaultRegistryServicePortalPort, DefaultRegistryServicePortalPort)
	}
}
