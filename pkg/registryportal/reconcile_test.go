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

func TestReconcileRepoRegistry_CreatesAndChecksReadiness(t *testing.T) {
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

	// First reconcile creates PVC, single-container registry:2 Deployment, and port-5000 Service;
	// reports ready=false until ReadyReplicas >= 1.
	ready, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, logr.Discard())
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
	if len(deployment.Spec.Template.Spec.Containers) != 1 || deployment.Spec.Template.Spec.Containers[0].Image != DefaultRegistryImage {
		t.Errorf("expected single %s container, got %+v", DefaultRegistryImage, deployment.Spec.Template.Spec.Containers)
	}
	securityContext := deployment.Spec.Template.Spec.Containers[0].SecurityContext
	if securityContext == nil || securityContext.AllowPrivilegeEscalation == nil || *securityContext.AllowPrivilegeEscalation ||
		securityContext.ReadOnlyRootFilesystem == nil || !*securityContext.ReadOnlyRootFilesystem ||
		securityContext.RunAsNonRoot == nil || !*securityContext.RunAsNonRoot {
		t.Errorf("registry container securityContext does not meet restricted PSA requirements: %+v", securityContext)
	}

	var service corev1.Service
	if err := kubeClient.Get(ctx, key, &service); err != nil {
		t.Fatalf("expected Service %s: %v", key, err)
	}
	if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != Port {
		t.Errorf("expected single port %d on Service, got %+v", Port, service.Spec.Ports)
	}

	// Mark Deployment ready and verify idempotent no-op reconcile reports ready=true.
	deployment.Status.ReadyReplicas = 1
	if err := kubeClient.Status().Update(ctx, &deployment); err != nil {
		t.Fatalf("status update failed: %v", err)
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("re-get Deployment: %v", err)
	}
	deploymentResourceVersion := deployment.ResourceVersion
	serviceResourceVersion := service.ResourceVersion

	ready, err = ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, logr.Discard())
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
}
