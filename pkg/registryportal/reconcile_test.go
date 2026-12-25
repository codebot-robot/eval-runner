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
	"context"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func assertRestrictedContainerSecurityContext(t *testing.T, containerName string, securityContext *corev1.SecurityContext) {
	t.Helper()
	if securityContext == nil ||
		securityContext.AllowPrivilegeEscalation == nil || *securityContext.AllowPrivilegeEscalation ||
		securityContext.ReadOnlyRootFilesystem == nil || !*securityContext.ReadOnlyRootFilesystem ||
		securityContext.RunAsNonRoot == nil || !*securityContext.RunAsNonRoot ||
		securityContext.Capabilities == nil || !slices.Contains(securityContext.Capabilities.Drop, corev1.Capability("ALL")) ||
		securityContext.SeccompProfile == nil || securityContext.SeccompProfile.Type != corev1.SeccompProfileTypeRuntimeDefault {
		t.Errorf("%s container securityContext does not meet restricted PSA requirements: %+v", containerName, securityContext)
	}
}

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
	ready, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, DefaultStorageSize, logr.Discard())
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
	if deployment.Spec.Strategy.Type != appsv1.RecreateDeploymentStrategyType {
		t.Errorf("expected Recreate deployment strategy, got %q", deployment.Spec.Strategy.Type)
	}
	if len(deployment.Spec.Template.Spec.InitContainers) != 1 {
		t.Fatalf("expected single garbage-collect initContainer, got %+v", deployment.Spec.Template.Spec.InitContainers)
	}
	initContainer := deployment.Spec.Template.Spec.InitContainers[0]
	if initContainer.Image != DefaultRegistryImage {
		t.Errorf("garbage-collect initContainer image = %q, want %q", initContainer.Image, DefaultRegistryImage)
	}
	assertRestrictedContainerSecurityContext(t, initContainer.Name, initContainer.SecurityContext)
	wantMounts := []corev1.VolumeMount{
		{Name: "registry-data", MountPath: "/var/lib/registry"},
		{Name: "tmp", MountPath: "/tmp"},
	}
	if !reflect.DeepEqual(initContainer.VolumeMounts, wantMounts) {
		t.Errorf("garbage-collect initContainer volumeMounts = %+v, want %+v", initContainer.VolumeMounts, wantMounts)
	}
	if len(initContainer.Command) != 3 ||
		!strings.Contains(initContainer.Command[2], registryRepositoriesPath) ||
		!strings.Contains(initContainer.Command[2], "registry garbage-collect --delete-untagged "+registryConfigPath) {
		t.Errorf("unexpected garbage-collect initContainer command: %+v", initContainer.Command)
	}
	if len(deployment.Spec.Template.Spec.Containers) != 1 || deployment.Spec.Template.Spec.Containers[0].Image != DefaultRegistryImage {
		t.Errorf("expected single %s container, got %+v", DefaultRegistryImage, deployment.Spec.Template.Spec.Containers)
	}
	assertRestrictedContainerSecurityContext(t, deployment.Spec.Template.Spec.Containers[0].Name, deployment.Spec.Template.Spec.Containers[0].SecurityContext)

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

	ready, err = ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, DefaultStorageSize, logr.Discard())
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

	// Patching LastGCAtAnnotation is preserved across subsequent reconciles without triggering another update.
	const gcTimestamp = "2026-12-25T18:00:00Z"
	patch := client.MergeFrom(deployment.DeepCopy())
	deployment.Spec.Template.Annotations[LastGCAtAnnotation] = gcTimestamp
	if err := kubeClient.Patch(ctx, &deployment, patch); err != nil {
		t.Fatalf("patch LastGCAtAnnotation: %v", err)
	}
	resourceVersionBefore := deployment.ResourceVersion
	if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, DefaultStorageSize, logr.Discard()); err != nil {
		t.Fatalf("ReconcileRepoRegistry after GC annotation patch: %v", err)
	}
	if err := kubeClient.Get(ctx, key, &deployment); err != nil {
		t.Fatalf("get Deployment after GC annotation reconcile: %v", err)
	}
	if got := deployment.Spec.Template.Annotations[LastGCAtAnnotation]; got != gcTimestamp {
		t.Fatalf("LastGCAtAnnotation = %q, want %q", got, gcTimestamp)
	}
	if deployment.Spec.Template.Annotations[RepoKeyAnnotation] != repoKey || deployment.ResourceVersion != resourceVersionBefore {
		t.Errorf("reconcile modified Deployment unexpectedly: repoKey=%q resourceVersion=%s->%s",
			deployment.Spec.Template.Annotations[RepoKeyAnnotation], resourceVersionBefore, deployment.ResourceVersion)
	}
}

func TestReconcileRepoRegistry_MonotonicPVCGrowth(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme appsv1: %v", err)
	}

	var rejectPVCUpdate atomic.Bool
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&appsv1.Deployment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, underlyingClient client.WithWatch, object client.Object, options ...client.UpdateOption) error {
				if _, isPVC := object.(*corev1.PersistentVolumeClaim); isPVC && rejectPVCUpdate.Load() {
					return apierrors.NewForbidden(schema.GroupResource{Resource: "persistentvolumeclaims"}, object.GetName(), nil)
				}
				return underlyingClient.Update(ctx, object, options...)
			},
		}).
		Build()

	ctx := t.Context()
	const repoKey = "gke-labs_kube-agents"
	const namespace = "eval-runner-service-portals"
	key := types.NamespacedName{Namespace: namespace, Name: ServiceName(repoKey)}

	assertPVCStorage := func(wantSize string, wantResourceVersion string) string {
		t.Helper()
		var pvc corev1.PersistentVolumeClaim
		if err := kubeClient.Get(ctx, key, &pvc); err != nil {
			t.Fatalf("get PVC: %v", err)
		}
		if got := pvc.Spec.Resources.Requests[corev1.ResourceStorage]; got.Cmp(resource.MustParse(wantSize)) != 0 {
			t.Fatalf("PVC storage = %s, want %s", got.String(), wantSize)
		}
		if wantResourceVersion != "" && pvc.ResourceVersion != wantResourceVersion {
			t.Errorf("PVC ResourceVersion changed on no-op: %s -> %s", wantResourceVersion, pvc.ResourceVersion)
		}
		return pvc.ResourceVersion
	}

	// Create at 50Gi, then grow upward to 100Gi.
	if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "50Gi", logr.Discard()); err != nil {
		t.Fatalf("initial ReconcileRepoRegistry failed: %v", err)
	}
	assertPVCStorage("50Gi", "")

	if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "100Gi", logr.Discard()); err != nil {
		t.Fatalf("expand ReconcileRepoRegistry failed: %v", err)
	}
	expandedVersion := assertPVCStorage("100Gi", "")

	// Desired == current and desired < current are no-ops (never shrink).
	for _, desiredSize := range []string{"100Gi", "50Gi"} {
		if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, desiredSize, logr.Discard()); err != nil {
			t.Fatalf("ReconcileRepoRegistry(%s) failed: %v", desiredSize, err)
		}
		assertPVCStorage("100Gi", expandedVersion)
	}

	// Cluster rejecting PVC expansion logs cleanly without failing reconciliation.
	rejectPVCUpdate.Store(true)
	if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, "200Gi", logr.Discard()); err != nil {
		t.Fatalf("expected rejected PVC expansion to succeed cleanly, got error: %v", err)
	}
	assertPVCStorage("100Gi", expandedVersion)

	// Invalid quantities are rejected cleanly.
	for _, invalidSize := range []string{"not-a-size", "0", "-10Gi"} {
		if _, err := ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, invalidSize, logr.Discard()); err == nil {
			t.Errorf("expected error for invalid storageSize %q, got nil", invalidSize)
		}
	}
}

func TestReconcileRepoRegistry_RetriesAlreadyExistsRace(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := appsv1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme appsv1: %v", err)
	}

	const repoKey = "gke-labs_concurrent-repo"
	const namespace = "eval-runner-service-portals"
	serviceName := ServiceName(repoKey)

	var deploymentRaceInjected atomic.Bool
	var serviceRaceInjected atomic.Bool

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&appsv1.Deployment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Create: func(ctx context.Context, underlyingClient client.WithWatch, object client.Object, options ...client.CreateOption) error {
				switch object.(type) {
				case *appsv1.Deployment:
					if deploymentRaceInjected.CompareAndSwap(false, true) {
						if err := underlyingClient.Create(ctx, RenderDeployment(repoKey, namespace)); err != nil {
							return err
						}
						return apierrors.NewAlreadyExists(schema.GroupResource{Group: "apps", Resource: "deployments"}, serviceName)
					}
				case *corev1.Service:
					if serviceRaceInjected.CompareAndSwap(false, true) {
						if err := underlyingClient.Create(ctx, RenderService(repoKey, namespace)); err != nil {
							return err
						}
						return apierrors.NewAlreadyExists(schema.GroupResource{Resource: "services"}, serviceName)
					}
				}
				return underlyingClient.Create(ctx, object, options...)
			},
		}).
		Build()

	ready, err := ReconcileRepoRegistry(t.Context(), kubeClient, repoKey, namespace, DefaultStorageSize, logr.Discard())
	if err != nil {
		t.Fatalf("expected ReconcileRepoRegistry to recover from AlreadyExists race, got error: %v", err)
	}
	if ready {
		t.Fatalf("expected ready=false on newly created Deployment")
	}
	if !deploymentRaceInjected.Load() || !serviceRaceInjected.Load() {
		t.Fatalf("expected both Deployment and Service AlreadyExists races to be exercised")
	}
}
