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

func TestRenderDeploymentAndService_SecurityInvariants(t *testing.T) {
	const repoKey = "gke-labs_kube-agents"
	const namespace = "eval-runner-service-portals"
	const sidecarImage = "us-docker.pkg.dev/demo/eval-runner:v1"

	deployment := RenderDeployment(repoKey, namespace, sidecarImage)
	podSpec := deployment.Spec.Template.Spec
	if podSpec.AutomountServiceAccountToken == nil || *podSpec.AutomountServiceAccountToken {
		t.Errorf("expected automountServiceAccountToken=false")
	}
	if len(podSpec.Containers) != 2 {
		t.Fatalf("expected 2 containers (registry + sidecar), got %d", len(podSpec.Containers))
	}

	// Upstream registry:2 must bind only to loopback so callers cannot bypass the policy sidecar.
	foundLoopbackAddr := false
	for _, envVar := range podSpec.Containers[0].Env {
		if envVar.Name == "REGISTRY_HTTP_ADDR" && envVar.Value == "127.0.0.1:5000" {
			foundLoopbackAddr = true
		}
	}
	if !foundLoopbackAddr {
		t.Errorf("expected registry container REGISTRY_HTTP_ADDR=127.0.0.1:5000, got %+v", podSpec.Containers[0].Env)
	}

	// Sidecar must run via /eval-runner subcommand rather than a separate binary.
	sidecar := podSpec.Containers[1]
	if sidecar.Image != sidecarImage || len(sidecar.Command) != 2 || sidecar.Command[0] != "/eval-runner" || sidecar.Command[1] != SidecarSubcommand {
		t.Errorf("unexpected sidecar container image=%q command=%v", sidecar.Image, sidecar.Command)
	}

	// Both containers must satisfy the restricted Pod Security Standard enforced on eval-runner-service-portals.
	for _, container := range podSpec.Containers {
		securityContext := container.SecurityContext
		if securityContext == nil || securityContext.AllowPrivilegeEscalation == nil || *securityContext.AllowPrivilegeEscalation ||
			securityContext.ReadOnlyRootFilesystem == nil || !*securityContext.ReadOnlyRootFilesystem ||
			securityContext.RunAsNonRoot == nil || !*securityContext.RunAsNonRoot {
			t.Errorf("container %q securityContext does not meet restricted PSA requirements: %+v", container.Name, securityContext)
		}
	}

	service := RenderService(repoKey, namespace)
	if len(service.Spec.Ports) != 3 ||
		service.Spec.Ports[0].Port != PortReadWrite ||
		service.Spec.Ports[1].Port != PortReadOnly ||
		service.Spec.Ports[2].Port != PortPullRequestPrebuild {
		t.Errorf("unexpected Service ports: %+v", service.Spec.Ports)
	}
}

func TestReconcileRepoRegistry_CreatesReadinessAndUpgrades(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme appsv1: %v", err)
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&appsv1.Deployment{}).Build()
	ctx := t.Context()
	const repoKey = "gke-labs_eval-runner"
	const namespace = "eval-runner-service-portals"
	key := types.NamespacedName{Namespace: namespace, Name: ServiceName(repoKey)}

	// First reconcile creates PVC, Deployment, and Service, and reports not ready until Deployment has ReadyReplicas >= 1.
	ready, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "example.com/eval-runner:v1", logr.Discard())
	if err != nil {
		t.Fatalf("first ReconcileRepoRegistry failed: %v", err)
	}
	if ready {
		t.Fatalf("expected ready=false on newly created Deployment with 0 ReadyReplicas")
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

	// Mark Deployment ready and verify ReconcileRepoRegistry reports ready=true without modifying existing resources.
	deployment.Status.ReadyReplicas = 1
	if err := kubeClient.Status().Update(ctx, &deployment); err != nil {
		t.Fatalf("status update failed: %v", err)
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("re-get Deployment: %v", err)
	}
	deploymentResourceVersion := deployment.ResourceVersion
	serviceResourceVersion := service.ResourceVersion

	ready, err = ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "example.com/eval-runner:v1", logr.Discard())
	if err != nil {
		t.Fatalf("second ReconcileRepoRegistry failed: %v", err)
	}
	if !ready {
		t.Fatalf("expected ready=true when ReadyReplicas=1")
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("get Deployment after no-op: %v", err)
	}
	if deployment.ResourceVersion != deploymentResourceVersion {
		t.Errorf("Deployment ResourceVersion changed on idempotent reconcile: %s -> %s", deploymentResourceVersion, deployment.ResourceVersion)
	}
	if err := kubeClient.Get(ctx, key, &service); err != nil {
		t.Fatalf("get Service after no-op: %v", err)
	}
	if service.ResourceVersion != serviceResourceVersion {
		t.Errorf("Service ResourceVersion changed on idempotent reconcile: %s -> %s", serviceResourceVersion, service.ResourceVersion)
	}

	// Sidecar image upgrade updates Deployment spec while keeping PVC untouched.
	if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "example.com/eval-runner:v2", logr.Discard()); err != nil {
		t.Fatalf("upgrade ReconcileRepoRegistry failed: %v", err)
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("get Deployment after upgrade: %v", err)
	}
	if got := deployment.Spec.Template.Spec.Containers[1].Image; got != "example.com/eval-runner:v2" {
		t.Errorf("upgraded sidecar image = %q, want example.com/eval-runner:v2", got)
	}
}
