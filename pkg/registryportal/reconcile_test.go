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
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestRenderDeploymentAndService_HardeningAndIsolation(t *testing.T) {
	const repoKey = "gke-labs_kube-agents"
	const namespace = "eval-runner-service-portals"
	const proxyImage = "us-docker.pkg.dev/demo/eval-runner:v1"

	deployment := RenderDeployment(repoKey, namespace, proxyImage)
	serviceName := ServiceName(repoKey)

	if deployment.Name != serviceName || deployment.Namespace != namespace {
		t.Fatalf("Deployment metadata = %s/%s, want %s/%s", deployment.Namespace, deployment.Name, namespace, serviceName)
	}
	if deployment.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
		t.Errorf("Deployment strategy = %q, want Recreate", deployment.Spec.Strategy.Type)
	}
	podSpec := deployment.Spec.Template.Spec
	if podSpec.PriorityClassName != PriorityClassName {
		t.Errorf("PriorityClassName = %q, want %q", podSpec.PriorityClassName, PriorityClassName)
	}
	if deployment.Spec.Template.Annotations["cluster-autoscaler.kubernetes.io/safe-to-evict"] != "false" {
		t.Errorf("expected safe-to-evict=false annotation")
	}
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Errorf("expected automountServiceAccountToken=false")
	}
	if len(podSpec.Containers) != 2 {
		t.Fatalf("expected 2 containers (registry + registry-proxy), got %d", len(podSpec.Containers))
	}

	registryContainer := podSpec.Containers[0]
	if registryContainer.Name != "registry" || registryContainer.Image != DefaultRegistryImage {
		t.Errorf("unexpected registry container: %+v", registryContainer)
	}
	foundLoopbackAddr := false
	for _, envVar := range registryContainer.Env {
		if envVar.Name == "REGISTRY_HTTP_ADDR" && envVar.Value == "127.0.0.1:5000" {
			foundLoopbackAddr = true
		}
	}
	if !foundLoopbackAddr {
		t.Errorf("expected registry container REGISTRY_HTTP_ADDR=127.0.0.1:5000, got %+v", registryContainer.Env)
	}

	proxyContainer := podSpec.Containers[1]
	if proxyContainer.Name != "registry-proxy" || proxyContainer.Image != proxyImage {
		t.Errorf("unexpected proxy container: name=%q image=%q", proxyContainer.Name, proxyContainer.Image)
	}
	for _, container := range podSpec.Containers {
		sc := container.SecurityContext
		if sc == nil || sc.AllowPrivilegeEscalation == nil || *sc.AllowPrivilegeEscalation ||
			sc.ReadOnlyRootFilesystem == nil || !*sc.ReadOnlyRootFilesystem ||
			sc.RunAsNonRoot == nil || !*sc.RunAsNonRoot {
			t.Errorf("container %q securityContext does not meet restricted PSA requirements: %+v", container.Name, sc)
		}
	}

	service := RenderService(repoKey, namespace)
	if len(service.Spec.Ports) != 3 {
		t.Fatalf("expected 3 Service ports (5000, 5001, 5002), got %+v", service.Spec.Ports)
	}
	if service.Spec.Ports[0].Port != PortReadWrite ||
		service.Spec.Ports[1].Port != PortReadOnly ||
		service.Spec.Ports[2].Port != PortPullRequestPrebuild {
		t.Errorf("unexpected Service ports: %+v", service.Spec.Ports)
	}
}

func TestReconcileRepoRegistry_CreatesIdempotentAndRepairsDrift(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme appsv1: %v", err)
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
	ctx := t.Context()
	const repoKey = "gke-labs_eval-runner"
	const namespace = "eval-runner-service-portals"
	key := types.NamespacedName{Namespace: namespace, Name: ServiceName(repoKey)}

	// First reconcile creates PVC, Deployment, and Service.
	if err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "example.com/eval-runner:v1", logr.Discard()); err != nil {
		t.Fatalf("first ReconcileRepoRegistry failed: %v", err)
	}

	var pvc corev1.PersistentVolumeClaim
	if err := kubeClient.Get(ctx, key, &pvc); err != nil {
		t.Fatalf("expected PVC %s: %v", key, err)
	}
	var deployment appsv1.Deployment
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("expected Deployment %s: %v", key, err)
	}
	var service corev1.Service
	if err := kubeClient.Get(ctx, key, &service); err != nil {
		t.Fatalf("expected Service %s: %v", key, err)
	}

	// Second reconcile with identical desired state is a no-op (ResourceVersions unchanged).
	deployRV := deployment.ResourceVersion
	serviceRV := service.ResourceVersion
	if err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "example.com/eval-runner:v1", logr.Discard()); err != nil {
		t.Fatalf("second ReconcileRepoRegistry failed: %v", err)
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("get Deployment after no-op: %v", err)
	}
	if deployment.ResourceVersion != deployRV {
		t.Errorf("Deployment ResourceVersion changed on idempotent reconcile: %s -> %s", deployRV, deployment.ResourceVersion)
	}
	if err := kubeClient.Get(ctx, key, &service); err != nil {
		t.Fatalf("get Service after no-op: %v", err)
	}
	if service.ResourceVersion != serviceRV {
		t.Errorf("Service ResourceVersion changed on idempotent reconcile: %s -> %s", serviceRV, service.ResourceVersion)
	}

	// Proxy image upgrade repairs Deployment spec while keeping PVC untouched.
	if err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "example.com/eval-runner:v2", logr.Discard()); err != nil {
		t.Fatalf("upgrade ReconcileRepoRegistry failed: %v", err)
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("get Deployment after upgrade: %v", err)
	}
	if got := deployment.Spec.Template.Spec.Containers[1].Image; got != "example.com/eval-runner:v2" {
		t.Errorf("upgraded proxy image = %q, want example.com/eval-runner:v2", got)
	}
}
