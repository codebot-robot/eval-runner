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
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type conflictInjectingStatusWriter struct {
	client.SubResourceWriter
	mu            sync.Mutex
	conflictNames map[string]int
}

func (writer *conflictInjectingStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	writer.mu.Lock()
	remaining := writer.conflictNames[obj.GetName()]
	if remaining > 0 {
		writer.conflictNames[obj.GetName()] = remaining - 1
		writer.mu.Unlock()
		return apierrors.NewConflict(
			schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "pooledresources"},
			obj.GetName(),
			fmt.Errorf("simulated resourceVersion conflict"),
		)
	}
	writer.mu.Unlock()
	return writer.SubResourceWriter.Update(ctx, obj, opts...)
}

type conflictInjectingClient struct {
	client.Client
	mu                  sync.Mutex
	updateConflictNames map[string]int
	statusWriter        *conflictInjectingStatusWriter
}

func (wrapped *conflictInjectingClient) Status() client.SubResourceWriter {
	if wrapped.statusWriter != nil {
		return wrapped.statusWriter
	}
	return wrapped.Client.Status()
}

func (wrapped *conflictInjectingClient) Update(ctx context.Context, obj client.Object, opts ...client.UpdateOption) error {
	wrapped.mu.Lock()
	remaining := wrapped.updateConflictNames[obj.GetName()]
	if remaining > 0 {
		wrapped.updateConflictNames[obj.GetName()] = remaining - 1
		wrapped.mu.Unlock()
		return apierrors.NewConflict(
			schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "pooledresources"},
			obj.GetName(),
			fmt.Errorf("simulated spec update conflict"),
		)
	}
	wrapped.mu.Unlock()
	return wrapped.Client.Update(ctx, obj, opts...)
}

type countingListClient struct {
	client.Client
	mu                      sync.Mutex
	pooledResourceListCalls int
}

func (counting *countingListClient) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	if _, isPooledResourceList := list.(*v1alpha1.PooledResourceList); isPooledResourceList {
		counting.mu.Lock()
		counting.pooledResourceListCalls++
		counting.mu.Unlock()
	}
	return counting.Client.List(ctx, list, opts...)
}

func TestPooledResource_AcquireAndConflictFallback(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)

	first := &v1alpha1.PooledResource{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gcp-project-pool-1",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.PooledResourceSpec{
			Type:         v1alpha1.ResourceTypeGCPProject,
			ResourceName: "pool-proj-1",
		},
		// Empty Status.State should be treated as Available.
	}
	second := &v1alpha1.PooledResource{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "gcp-project-pool-2",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.PooledResourceSpec{
			Type:         v1alpha1.ResourceTypeGCPProject,
			ResourceName: "pool-proj-2",
		},
		Status: v1alpha1.PooledResourceStatus{
			State: v1alpha1.PooledResourceStateAvailable,
		},
	}

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(first, second).
		WithStatusSubresource(&v1alpha1.PooledResource{}).
		Build()

	wrappedClient := &conflictInjectingClient{
		Client: baseClient,
		statusWriter: &conflictInjectingStatusWriter{
			SubResourceWriter: baseClient.Status(),
			conflictNames: map[string]int{
				first.Name: 1,
			},
		},
	}

	reconciler := &RunReconciler{
		Client:              wrappedClient,
		APIReader:           wrappedClient,
		Scheme:              scheme,
		ControllerNamespace: "eval-runner",
		Now:                 func() time.Time { return now },
	}

	owner := pooledResourceLeaseOwner{
		runName:     "run-1",
		taskID:      "task-a",
		sandboxName: "eval-run-1-task-a",
	}

	lease, leased, err := reconciler.leaseGCPProject(t.Context(), owner)
	if err != nil {
		t.Fatalf("leaseGCPProject failed: %v", err)
	}
	if !leased || lease.projectID != "pool-proj-2" {
		t.Fatalf("leaseGCPProject = (%+v, %v), want (%q, true) after 409 conflict fallback", lease, leased, "pool-proj-2")
	}

	var updatedSecond v1alpha1.PooledResource
	if err := baseClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: second.Name}, &updatedSecond); err != nil {
		t.Fatalf("get second PooledResource: %v", err)
	}
	if updatedSecond.Status.State != v1alpha1.PooledResourceStateLeased {
		t.Errorf("second.Status.State = %q, want Leased", updatedSecond.Status.State)
	}
	if updatedSecond.Status.RunName != "run-1" || updatedSecond.Status.EvalID != "task-a" || updatedSecond.Status.SandboxName != "eval-run-1-task-a" {
		t.Errorf("unexpected second.Status owner fields: %+v", updatedSecond.Status)
	}
	if updatedSecond.Status.LeasedAt == nil || !updatedSecond.Status.LeasedAt.Time.Equal(now) {
		t.Errorf("second.Status.LeasedAt = %v, want %v", updatedSecond.Status.LeasedAt, now)
	}

	// Re-acquiring for the same owner is idempotent and returns the same resource.
	reusedLease, reused, err := reconciler.leaseGCPProject(t.Context(), owner)
	if err != nil {
		t.Fatalf("idempotent leaseGCPProject failed: %v", err)
	}
	if !reused || reusedLease.projectID != "pool-proj-2" {
		t.Fatalf("idempotent leaseGCPProject = (%+v, %v), want (%q, true)", reusedLease, reused, "pool-proj-2")
	}

	// Now first is still available (conflict was only injected once) and can be leased by another task.
	otherLease, otherLeased, err := reconciler.leaseGCPProject(t.Context(), pooledResourceLeaseOwner{
		runName: "run-2",
		taskID:  "task-b",
	})
	if err != nil {
		t.Fatalf("second owner leaseGCPProject failed: %v", err)
	}
	if !otherLeased || otherLease.projectID != "pool-proj-1" {
		t.Fatalf("second owner leaseGCPProject = (%+v, %v), want (%q, true)", otherLease, otherLeased, "pool-proj-1")
	}
}

func TestPooledResource_ReleaseOnTaskCompletionAndWarmSandboxDeletion(t *testing.T) {
	clusterResourceName := "projects/eval-fleet/locations/us-central1/clusters/seeded-1"
	clusterEndpoint := "https://gke-seeded-1.us-central1.gke.goog"

	t.Run("standalone task releases manually created GCP project and GKE cluster PooledResources on completion", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{
				ID:      "dual-task",
				Command: []string{"/bin/sh", "-c", "true"},
				Resources: []v1alpha1.ManifestResource{
					{Type: v1alpha1.ResourceTypeSandbox},
					{Type: v1alpha1.ResourceTypeGCPProject},
					{Type: v1alpha1.ResourceTypeGKECluster},
				},
			}},
		}
		run := newPendingTestRun("run-manual-cr", "eval-runner", "dual-task")

		// Intentionally leave Config.GCPProjectPool and Config.GKEClusterPool empty:
		// manually created PooledResource CRs must be discovered, leased, released, and never deleted.
		config := DefaultClusterConfig()
		config.ServicePortal = ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts}
		harness := newPooledResourceTestHarness(t, config, manifest, run)
		harness.minter.tokensByProject["manual-gcp-1"] = "ya29.manual-gcp-1"
		harness.minter.tokensByProject["eval-fleet"] = "ya29.eval-fleet"

		manualGCP := &v1alpha1.PooledResource{
			ObjectMeta: metav1.ObjectMeta{Name: "manual-gcp-project", Namespace: "eval-runner"},
			Spec: v1alpha1.PooledResourceSpec{
				Type:             v1alpha1.ResourceTypeGCPProject,
				ResourceName:     "manual-gcp-1",
				GCPProjectNumber: "987654321012",
			},
		}
		manualGKE := &v1alpha1.PooledResource{
			ObjectMeta: metav1.ObjectMeta{Name: "manual-gke-cluster", Namespace: "eval-runner"},
			Spec: v1alpha1.PooledResourceSpec{
				Type:         v1alpha1.ResourceTypeGKECluster,
				ResourceName: clusterResourceName,
				Endpoint:     clusterEndpoint,
			},
		}
		if err := harness.kubeClient.Create(t.Context(), manualGCP); err != nil {
			t.Fatalf("create manualGCP: %v", err)
		}
		if err := harness.kubeClient.Create(t.Context(), manualGKE); err != nil {
			t.Fatalf("create manualGKE: %v", err)
		}

		request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		if _, err := harness.reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("start reconcile: %v", err)
		}

		// Verify both PooledResources are now Leased to run-manual-cr / dual-task.
		for _, name := range []string{manualGCP.Name, manualGKE.Name} {
			var pooledResource v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pooledResource); err != nil {
				t.Fatalf("get %s: %v", name, err)
			}
			if pooledResource.Status.State != v1alpha1.PooledResourceStateLeased || pooledResource.Status.RunName != run.Name || pooledResource.Status.EvalID != "dual-task" {
				t.Fatalf("expected %s Leased to (%s, dual-task), got %+v", name, run.Name, pooledResource.Status)
			}
		}

		// Mark sandbox Ready and complete the task.
		sandboxName := discovery.EvalSandboxNameForRun(run.Name, "dual-task")
		harness.createReadyPod(t, sandboxName, "pod-uid-manual", "10.0.0.10")
		harness.reconcileUntil(t, request.NamespacedName, 6, func(updated *v1alpha1.Run) bool {
			return updated.Status.Phase == v1alpha1.RunPhaseCompleted
		})
		if len(harness.gcpResolver.requestedProjects) != 0 {
			t.Fatalf("expected no CRM lookups when PooledResource.Spec.GCPProjectNumber is set, got %v", harness.gcpResolver.requestedProjects)
		}
		if len(harness.portalClient.binds) != 1 {
			t.Fatalf("expected 1 service portal bind, got %d", len(harness.portalClient.binds))
		}
		metadataHeaders := http.Header{}
		if rule := harness.portalClient.binds[0].policy.Match(portalsv1.ProtocolHTTP, "metadata.google.internal", 80); rule == nil || rule.ApplyEffects(metadataHeaders, nil) != nil || metadataHeaders.Get("X-Service-Portal-Numeric-Project-ID") != "987654321012" {
			t.Fatalf("bound numeric project ID = %q, want 987654321012", metadataHeaders.Get("X-Service-Portal-Numeric-Project-ID"))
		}

		// Verify both PooledResources returned to Available with owner fields cleared.
		for _, name := range []string{manualGCP.Name, manualGKE.Name} {
			var pooledResource v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pooledResource); err != nil {
				t.Fatalf("get %s after completion: %v", name, err)
			}
			if pooledResource.Status.State != v1alpha1.PooledResourceStateAvailable ||
				pooledResource.Status.RunName != "" ||
				pooledResource.Status.EvalID != "" ||
				pooledResource.Status.SandboxName != "" ||
				pooledResource.Status.LeasedAt != nil {
				t.Fatalf("expected %s Available with cleared status after completion, got %+v", name, pooledResource.Status)
			}
		}
		if len(harness.provisioner.deleted) != 0 {
			t.Fatalf("manually created pooled GCP project must never be deleted via DeleteProject, got %v", harness.provisioner.deleted)
		}
	})

	t.Run("warm taskSet sandbox releases PooledResources when torn down", func(t *testing.T) {
		resources := []v1alpha1.ManifestResource{
			{Type: v1alpha1.ResourceTypeSandbox},
			{Type: v1alpha1.ResourceTypeGCPProject},
			{Type: v1alpha1.ResourceTypeGKECluster},
		}
		manifest := &v1alpha1.Manifest{
			EvalSets: []v1alpha1.ManifestEvalSet{{
				Name:         "fleet-set",
				Image:        "fleet-runner:v1",
				Resources:    resources,
				MaxSandboxes: ptr.To(1),
			}},
			Evals: []v1alpha1.ManifestEval{{
				ID:        "fleet-task-1",
				Image:     "fleet-runner:v1",
				Command:   []string{"/bin/sh", "-c", "true"},
				Resources: resources,
				EvalSet:   "fleet-set",
			}},
		}
		run := newPendingTestRun("run-warm-release", "eval-runner", "fleet-task-1")
		config := DefaultClusterConfig()
		config.GCPProjectPool = []string{"warm-proj-1"}
		config.GKEClusterPool = []string{clusterResourceName + "=" + clusterEndpoint}
		config.ServicePortal = ServicePortalOptions{AllowedHosts: DefaultServicePortalAllowedHosts}

		harness := newPooledResourceTestHarness(t, config, manifest, run)
		harness.minter.tokensByProject["warm-proj-1"] = "ya29.warm-proj-1"
		harness.minter.tokensByProject["eval-fleet"] = "ya29.eval-fleet"

		request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		if _, err := harness.reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}

		warmSandboxes := listTaskSetSandboxes(t, harness.kubeClient)
		if len(warmSandboxes) != 1 {
			t.Fatalf("expected 1 warm sandbox, got %d", len(warmSandboxes))
		}
		warmSandboxName := warmSandboxes[0].Name

		gcpPooledResourceName := PooledResourceName(v1alpha1.ResourceTypeGCPProject, "warm-proj-1")
		gkePooledResourceName := PooledResourceName(v1alpha1.ResourceTypeGKECluster, clusterResourceName)
		for _, name := range []string{gcpPooledResourceName, gkePooledResourceName} {
			var pooledResource v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pooledResource); err != nil {
				t.Fatalf("get %s after boot: %v", name, err)
			}
			if pooledResource.Status.State != v1alpha1.PooledResourceStateLeased ||
				pooledResource.Status.RunName != run.Name ||
				pooledResource.Status.EvalSetName != "fleet-set" ||
				pooledResource.Status.SandboxName != warmSandboxName {
				t.Fatalf("expected %s Leased to warm sandbox (%s, fleet-set, %s), got %+v", name, run.Name, warmSandboxName, pooledResource.Status)
			}
		}

		// Make warm sandbox Ready, run task to completion, and let warm sandbox drain/delete.
		harness.createReadyPod(t, warmSandboxName, "pod-uid-warm", "10.0.0.20")
		harness.reconcileUntil(t, request.NamespacedName, 10, func(updated *v1alpha1.Run) bool {
			return updated.Status.Phase == v1alpha1.RunPhaseCompleted
		})

		for _, name := range []string{gcpPooledResourceName, gkePooledResourceName} {
			var pooledResource v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pooledResource); err != nil {
				t.Fatalf("get %s after drain: %v", name, err)
			}
			if pooledResource.Status.State != v1alpha1.PooledResourceStateAvailable ||
				pooledResource.Status.RunName != "" ||
				pooledResource.Status.EvalSetName != "" ||
				pooledResource.Status.SandboxName != "" {
				t.Fatalf("expected %s Available after warm sandbox teardown, got %+v", name, pooledResource.Status)
			}
		}
	})
}

func TestPooledResource_OwnerMatchingFailsClosed(t *testing.T) {
	leasedStatus := v1alpha1.PooledResourceStatus{
		State:       v1alpha1.PooledResourceStateLeased,
		RunName:     "run-1",
		EvalID:      "task-1",
		SandboxName: "eval-run-1-task-1",
	}

	if ownerMatchesForRelease(leasedStatus, pooledResourceLeaseOwner{}) {
		t.Fatal("empty owner must not match for release")
	}
	if ownerMatchesForRelease(leasedStatus, pooledResourceLeaseOwner{runName: "run-1"}) {
		t.Fatal("owner without taskID/taskSetName/sandboxName must not match for release")
	}
	if ownerMatchesForRelease(leasedStatus, pooledResourceLeaseOwner{taskID: "task-1"}) {
		t.Fatal("owner without runName must not match for release")
	}
	if !ownerMatchesForRelease(leasedStatus, pooledResourceLeaseOwner{runName: "run-1", taskID: "task-1"}) {
		t.Fatal("matching runName and taskID must match for release")
	}
}

func TestPooledResource_RemovedConfigManagedCRDeletedOnReleaseAndReclaim(t *testing.T) {
	t.Run("deleted on explicit release instead of returning to Available", func(t *testing.T) {
		scheme := setupScheme(t)
		leasedAt := metav1.Now()
		removedCR := &v1alpha1.PooledResource{
			ObjectMeta: metav1.ObjectMeta{
				Name:      PooledResourceName(v1alpha1.ResourceTypeGCPProject, "retired-proj"),
				Namespace: "eval-runner",
				Labels: map[string]string{
					v1alpha1.LabelPooledResourceManagedBy: v1alpha1.PooledResourceManagedByConfigMap,
					v1alpha1.LabelPooledResourceType:      v1alpha1.ResourceTypeGCPProject,
				},
			},
			Spec: v1alpha1.PooledResourceSpec{
				Type:         v1alpha1.ResourceTypeGCPProject,
				ResourceName: "retired-proj",
			},
			Status: v1alpha1.PooledResourceStatus{
				State:    v1alpha1.PooledResourceStateLeased,
				RunName:  "run-1",
				EvalID:   "task-1",
				LeasedAt: &leasedAt,
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(removedCR).
			WithStatusSubresource(&v1alpha1.PooledResource{}).
			Build()

		reconciler := &RunReconciler{
			Client:              kubeClient,
			APIReader:           kubeClient,
			Scheme:              scheme,
			ControllerNamespace: "eval-runner",
			Config: ClusterConfig{
				// retired-proj has been removed from gcpProjectPool.
				GCPProjectPool: []string{"active-proj"},
			},
		}

		err := reconciler.releasePooledResource(t.Context(), v1alpha1.ResourceTypeGCPProject, "retired-proj", pooledResourceLeaseOwner{
			runName: "run-1",
			taskID:  "task-1",
		})
		if err != nil {
			t.Fatalf("releasePooledResource failed: %v", err)
		}

		var fetched v1alpha1.PooledResource
		getErr := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: removedCR.Name}, &fetched)
		if !apierrors.IsNotFound(getErr) {
			t.Fatalf("expected removed config-managed PooledResource to be deleted on release, got err=%v object=%+v", getErr, fetched)
		}
	})

	t.Run("deleted on orphan reclamation instead of being re-leased", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC)
		leasedAt := metav1.NewTime(now.Add(-1 * time.Minute))

		completedRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-done", Namespace: "eval-runner"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted},
		}
		removedCR := &v1alpha1.PooledResource{
			ObjectMeta: metav1.ObjectMeta{
				Name:      PooledResourceName(v1alpha1.ResourceTypeGCPProject, "retired-proj"),
				Namespace: "eval-runner",
				Labels: map[string]string{
					v1alpha1.LabelPooledResourceManagedBy: v1alpha1.PooledResourceManagedByConfigMap,
					v1alpha1.LabelPooledResourceType:      v1alpha1.ResourceTypeGCPProject,
				},
			},
			Spec: v1alpha1.PooledResourceSpec{
				Type:         v1alpha1.ResourceTypeGCPProject,
				ResourceName: "retired-proj",
			},
			Status: v1alpha1.PooledResourceStatus{
				State:    v1alpha1.PooledResourceStateLeased,
				RunName:  completedRun.Name,
				EvalID:   "task-1",
				LeasedAt: &leasedAt,
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(completedRun, removedCR).
			WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.PooledResource{}).
			Build()

		reconciler := &RunReconciler{
			Client:              kubeClient,
			APIReader:           kubeClient,
			Scheme:              scheme,
			ControllerNamespace: "eval-runner",
			Now:                 func() time.Time { return now },
			Config: ClusterConfig{
				GCPProjectPool: nil,
			},
		}

		lease, leased, err := reconciler.leaseGCPProject(t.Context(), pooledResourceLeaseOwner{
			runName: "run-waiter",
			taskID:  "task-waiter",
		})
		if err != nil {
			t.Fatalf("leaseGCPProject failed: %v", err)
		}
		if leased || lease.projectID != "" {
			t.Fatalf("removed config-managed PooledResource must not be re-leased, got (%+v, %v)", lease, leased)
		}

		var fetched v1alpha1.PooledResource
		getErr := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: removedCR.Name}, &fetched)
		if !apierrors.IsNotFound(getErr) {
			t.Fatalf("expected orphaned removed config-managed PooledResource to be deleted, got err=%v object=%+v", getErr, fetched)
		}
	})
}

func TestPooledResource_OrphanReclamation(t *testing.T) {
	now := time.Date(2026, 12, 5, 14, 0, 0, 0, time.UTC)
	recentLeaseTime := metav1.NewTime(now.Add(-15 * time.Second))
	staleLeaseTime := metav1.NewTime(now.Add(-5 * time.Minute))

	testCases := []struct {
		name           string
		existingRuns   []*v1alpha1.Run
		pooledResource *v1alpha1.PooledResource
		wantReclaimed  bool
	}{
		{
			name: "reclaims lease when owning Run is Completed",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-completed", Namespace: "eval-runner"},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-completed",
					EvalID:   "t1",
					LeasedAt: &recentLeaseTime,
				},
			},
			wantReclaimed: true,
		},
		{
			name: "reclaims lease when owning Run is Failed",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-failed", Namespace: "eval-runner"},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseFailed},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-failed",
					EvalID:   "t1",
					LeasedAt: &recentLeaseTime,
				},
			},
			wantReclaimed: true,
		},
		{
			name:         "reclaims lease when owning Run is deleted",
			existingRuns: nil,
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-deleted",
					EvalID:   "t1",
					LeasedAt: &recentLeaseTime,
				},
			},
			wantReclaimed: true,
		},
		{
			name: "reclaims lease when owning standalone task finished on active Run",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-active", Namespace: "eval-runner"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{{ID: "t1", Phase: v1alpha1.EvalPhaseCompleted}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					EvalID:   "t1",
					LeasedAt: &recentLeaseTime,
				},
			},
			wantReclaimed: true,
		},
		{
			name: "preserves lease for active Running task holding the resource",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-active", Namespace: "eval-runner"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{{ID: "t1", Phase: v1alpha1.EvalPhaseRunning, GCPProject: "p1"}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					EvalID:   "t1",
					LeasedAt: &staleLeaseTime,
				},
			},
			wantReclaimed: false,
		},
		{
			name: "preserves recent in-flight lease while Pending task is within acquire grace period",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-active", Namespace: "eval-runner"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{{ID: "t1", Phase: v1alpha1.EvalPhasePending}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					EvalID:   "t1",
					LeasedAt: &recentLeaseTime,
				},
			},
			wantReclaimed: false,
		},
		{
			name: "reclaims abandoned in-flight lease when Pending task exceeds acquire grace period",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-active", Namespace: "eval-runner"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{{ID: "t1", Phase: v1alpha1.EvalPhasePending}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					EvalID:   "t1",
					LeasedAt: &staleLeaseTime,
				},
			},
			wantReclaimed: true,
		},
		{
			name: "preserves lease for active warm taskSet sandbox",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-active", Namespace: "eval-runner"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					EvalSetPools: []v1alpha1.EvalSetPoolStatus{{
						Name: "set-a",
						Sandboxes: []v1alpha1.EvalSetSandboxStatus{{
							SandboxName: "eval-ts-1",
							GCPProject:  "p1",
						}},
					}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:       v1alpha1.PooledResourceStateLeased,
					RunName:     "run-active",
					EvalSetName: "set-a",
					SandboxName: "eval-ts-1",
					LeasedAt:    &staleLeaseTime,
				},
			},
			wantReclaimed: false,
		},
		{
			name: "reclaims stale warm taskSet sandbox lease when sandbox disappeared from Run status",
			existingRuns: []*v1alpha1.Run{{
				ObjectMeta: metav1.ObjectMeta{Name: "run-active", Namespace: "eval-runner"},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:       v1alpha1.PooledResourceStateLeased,
					RunName:     "run-active",
					EvalSetName: "set-a",
					SandboxName: "eval-ts-gone",
					LeasedAt:    &staleLeaseTime,
				},
			},
			wantReclaimed: true,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			objects := []client.Object{testCase.pooledResource}
			for _, run := range testCase.existingRuns {
				objects = append(objects, run)
			}
			kubeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(objects...).
				WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.PooledResource{}).
				Build()

			reconciler := &RunReconciler{
				Client:              kubeClient,
				APIReader:           kubeClient,
				Scheme:              scheme,
				ControllerNamespace: "eval-runner",
				Now:                 func() time.Time { return now },
			}

			lease, leased, err := reconciler.leaseGCPProject(t.Context(), pooledResourceLeaseOwner{
				runName: "run-waiter",
				taskID:  "task-waiter",
			})
			if err != nil {
				t.Fatalf("leaseGCPProject failed: %v", err)
			}
			if testCase.wantReclaimed {
				if !leased || lease.projectID != "p1" {
					t.Fatalf("expected orphaned lease to be reclaimed and leased to run-waiter, got (%+v, %v)", lease, leased)
				}
				var updated v1alpha1.PooledResource
				if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: testCase.pooledResource.Name}, &updated); err != nil {
					t.Fatalf("get PooledResource: %v", err)
				}
				if updated.Status.RunName != "run-waiter" || updated.Status.EvalID != "task-waiter" {
					t.Fatalf("expected PooledResource leased to run-waiter/task-waiter, got %+v", updated.Status)
				}
			} else {
				if leased {
					t.Fatalf("expected active lease NOT to be reclaimed, but got leased=%v lease=%+v", leased, lease)
				}
			}
		})
	}
}

func TestSyncPooledResourcesFromConfig(t *testing.T) {
	scheme := setupScheme(t)
	clusterOne := "projects/eval-fleet/locations/us-central1/clusters/seeded-1"
	clusterTwo := "projects/eval-fleet/locations/us-central1/clusters/seeded-2"
	endpointOne := "https://gke-seeded-1.us-central1.gke.goog"
	endpointOneUpdated := "https://gke-seeded-1-v2.us-central1.gke.goog"

	manualCR := &v1alpha1.PooledResource{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-manual-project",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.PooledResourceSpec{
			Type:         v1alpha1.ResourceTypeGCPProject,
			ResourceName: "manual-proj-1",
		},
		Status: v1alpha1.PooledResourceStatus{
			State: v1alpha1.PooledResourceStateAvailable,
		},
	}

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(manualCR).
		WithStatusSubresource(&v1alpha1.PooledResource{}).
		Build()

	err := SyncPooledResourcesFromConfig(
		t.Context(),
		baseClient,
		baseClient,
		"eval-runner",
		[]string{"pool-proj-1", "pool-proj-2", "manual-proj-1"},
		[]string{clusterOne + "=" + endpointOne, clusterTwo},
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("initial SyncPooledResourcesFromConfig failed: %v", err)
	}

	var list v1alpha1.PooledResourceList
	if err := baseClient.List(t.Context(), &list, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("list PooledResources: %v", err)
	}
	// Expect 5 total: manual-proj-1 (not duplicated), pool-proj-1, pool-proj-2, clusterOne, clusterTwo.
	if len(list.Items) != 5 {
		t.Fatalf("expected 5 PooledResources, got %d: %+v", len(list.Items), list.Items)
	}

	byResourceName := make(map[string]v1alpha1.PooledResource, len(list.Items))
	for _, item := range list.Items {
		byResourceName[item.Spec.ResourceName] = item
	}

	// Verify deterministic names, managed-by labels, endpoints, and initial Available state.
	projectOne := byResourceName["pool-proj-1"]
	if projectOne.Name != "gcp-project-pool-proj-1" {
		t.Errorf("pool-proj-1 name = %q, want gcp-project-pool-proj-1", projectOne.Name)
	}
	if projectOne.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
		t.Errorf("pool-proj-1 managed-by label = %q, want %q", projectOne.Labels[v1alpha1.LabelPooledResourceManagedBy], v1alpha1.PooledResourceManagedByConfigMap)
	}
	if projectOne.Status.State != v1alpha1.PooledResourceStateAvailable {
		t.Errorf("pool-proj-1 status.state = %q, want Available", projectOne.Status.State)
	}

	gkeOne := byResourceName[clusterOne]
	if !strings.HasPrefix(gkeOne.Name, "gke-cluster-") || gkeOne.Spec.Endpoint != endpointOne {
		t.Errorf("unexpected clusterOne CR: name=%q endpoint=%q", gkeOne.Name, gkeOne.Spec.Endpoint)
	}

	// Manual CR should remain unmodified (no managed-by label added, no duplicate created).
	manualGot := byResourceName["manual-proj-1"]
	if manualGot.Name != "custom-manual-project" || manualGot.Labels[v1alpha1.LabelPooledResourceManagedBy] != "" {
		t.Errorf("manual CR should not be overwritten or duplicated: %+v", manualGot)
	}

	// Mark pool-proj-2 as Leased so removing it from ConfigMap does not delete an active lease.
	leasedAt := metav1.Now()
	projectTwo := byResourceName["pool-proj-2"]
	projectTwo.Status = v1alpha1.PooledResourceStatus{
		State:    v1alpha1.PooledResourceStateLeased,
		RunName:  "run-active",
		EvalID:   "t1",
		LeasedAt: &leasedAt,
	}
	if err := baseClient.Status().Update(t.Context(), &projectTwo); err != nil {
		t.Fatalf("mark pool-proj-2 Leased: %v", err)
	}

	// Inject a 409 Conflict on spec update for gkeOne to verify RetryOnConflict retries cleanly.
	conflictClient := &conflictInjectingClient{
		Client: baseClient,
		updateConflictNames: map[string]int{
			gkeOne.Name: 1,
		},
	}

	// Re-sync: remove pool-proj-1 (Available -> deleted), remove pool-proj-2 (Leased -> kept),
	// remove clusterTwo (Available -> deleted), update clusterOne endpoint (with 409 retry),
	// omit manual-proj-1 (manual -> kept).
	err = SyncPooledResourcesFromConfig(
		t.Context(),
		conflictClient,
		conflictClient,
		"eval-runner",
		nil,
		[]string{clusterOne + "=" + endpointOneUpdated},
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("second SyncPooledResourcesFromConfig failed: %v", err)
	}

	list = v1alpha1.PooledResourceList{}
	if err := baseClient.List(t.Context(), &list, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("list PooledResources after re-sync: %v", err)
	}
	if len(list.Items) != 3 {
		t.Fatalf("expected 3 PooledResources (manual-proj-1, leased pool-proj-2, updated clusterOne), got %d: %+v", len(list.Items), list.Items)
	}
	byResourceName = make(map[string]v1alpha1.PooledResource, len(list.Items))
	for _, item := range list.Items {
		byResourceName[item.Spec.ResourceName] = item
	}
	if _, exists := byResourceName["manual-proj-1"]; !exists {
		t.Errorf("manual-proj-1 should be preserved")
	}
	if _, exists := byResourceName["pool-proj-2"]; !exists {
		t.Errorf("leased pool-proj-2 should not be deleted while active")
	}
	if got := byResourceName[clusterOne].Spec.Endpoint; got != endpointOneUpdated {
		t.Errorf("clusterOne endpoint = %q, want %q", got, endpointOneUpdated)
	}
}

func TestConfigReloader_TriggersPooledResourceSyncOnPoolChange(t *testing.T) {
	scheme := setupScheme(t)
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.PooledResource{}).
		Build()

	initial := DefaultClusterConfig()
	reconciler := &RunReconciler{
		Client:              kubeClient,
		APIReader:           kubeClient,
		Scheme:              scheme,
		ControllerNamespace: "eval-runner",
		Config:              initial,
		ArtifactSink:        &artifacts.LocalDirStore{BaseDir: t.TempDir()},
	}

	syncCalls := 0
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:        logr.Discard(),
		RunReconciler: reconciler,
		InitialConfig: &initial,
		PooledResourceSyncFunc: func(ctx context.Context) error {
			syncCalls++
			return reconciler.SyncPooledResourcesFromConfig(ctx)
		},
	})

	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data: map[string]string{
			"gcpProjectPool": "proj-a,proj-b",
			"gkeClusterPool": "projects/p/locations/us-central1/clusters/c1",
		},
	}
	if err := reloader.Reload(t.Context(), configMap); err != nil {
		t.Fatalf("reload 1 failed: %v", err)
	}
	if syncCalls != 1 {
		t.Fatalf("syncCalls = %d, want 1", syncCalls)
	}
	reconciler.pooledResourceSyncMu.Lock()
	synced := reconciler.pooledResourcesSynced
	reconciler.pooledResourceSyncMu.Unlock()
	if !synced {
		t.Fatalf("expected reconciler.pooledResourcesSynced == true after reload")
	}

	var list v1alpha1.PooledResourceList
	if err := kubeClient.List(t.Context(), &list, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("list PooledResources: %v", err)
	}
	if len(list.Items) != 3 {
		t.Fatalf("expected 3 synced PooledResources, got %d", len(list.Items))
	}

	// Reloading unchanged pool settings should not trigger another sync.
	if err := reloader.Reload(t.Context(), configMap); err != nil {
		t.Fatalf("reload 2 failed: %v", err)
	}
	if syncCalls != 1 {
		t.Fatalf("expected no duplicate sync when pool settings unchanged, got %d calls", syncCalls)
	}
}

func TestPooledResource_CachedReadsForInitializeTasksAndTerminalRuns(t *testing.T) {
	scheme := setupScheme(t)
	pooledProject := &v1alpha1.PooledResource{
		ObjectMeta: metav1.ObjectMeta{Name: "manual-gcp-1", Namespace: "eval-runner"},
		Spec: v1alpha1.PooledResourceSpec{
			Type:         v1alpha1.ResourceTypeGCPProject,
			ResourceName: "manual-proj-1",
		},
		Status: v1alpha1.PooledResourceStatus{State: v1alpha1.PooledResourceStateAvailable},
	}

	baseClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pooledProject).
		WithStatusSubresource(&v1alpha1.PooledResource{}).
		Build()

	cachedClient := &countingListClient{Client: baseClient}
	uncachedReader := &countingListClient{Client: baseClient}
	provisioner := &fakeGCPProjectProvisioner{}

	reconciler := &RunReconciler{
		Client:                cachedClient,
		APIReader:             uncachedReader,
		Scheme:                scheme,
		ControllerNamespace:   "eval-runner",
		ServicePortalClient:   &fakeServicePortalClient{},
		GCPProjectProvisioner: provisioner,
	}

	// hasPooledResources (used during initializeTasks) must use cached Client, not uncached APIReader.
	hasGCP, err := reconciler.hasPooledResources(t.Context(), v1alpha1.ResourceTypeGCPProject)
	if err != nil || !hasGCP {
		t.Fatalf("hasPooledResources = (%v, %v), want (true, nil)", hasGCP, err)
	}
	if uncachedReader.pooledResourceListCalls != 0 {
		t.Fatalf("hasPooledResources called uncached APIReader.List %d times, want 0", uncachedReader.pooledResourceListCalls)
	}
	if cachedClient.pooledResourceListCalls != 1 {
		t.Fatalf("hasPooledResources called cached Client.List %d times, want 1", cachedClient.pooledResourceListCalls)
	}

	// deleteAllGCPProjectsForRun must list PooledResources once from cache even with multiple tasks,
	// skip pooled projects, and delete only ephemeral projects.
	cachedClient.pooledResourceListCalls = 0
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-terminal", Namespace: "eval-runner"},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "t1", GCPProject: "manual-proj-1"},
				{ID: "t2", GCPProject: "ephemeral-proj-1"},
				{ID: "t3", GCPProject: "ephemeral-proj-2"},
			},
		},
	}
	if err := reconciler.deleteAllGCPProjectsForRun(t.Context(), run); err != nil {
		t.Fatalf("deleteAllGCPProjectsForRun failed: %v", err)
	}
	if uncachedReader.pooledResourceListCalls != 0 {
		t.Fatalf("deleteAllGCPProjectsForRun called uncached APIReader.List %d times, want 0", uncachedReader.pooledResourceListCalls)
	}
	if cachedClient.pooledResourceListCalls != 1 {
		t.Fatalf("deleteAllGCPProjectsForRun called cached Client.List %d times, want 1", cachedClient.pooledResourceListCalls)
	}
	if len(provisioner.deleted) != 2 || provisioner.deleted[0] != "ephemeral-proj-1" || provisioner.deleted[1] != "ephemeral-proj-2" {
		t.Fatalf("expected only ephemeral projects deleted, got %v", provisioner.deleted)
	}
}
