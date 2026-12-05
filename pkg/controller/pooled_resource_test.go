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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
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

func (w *conflictInjectingStatusWriter) Update(ctx context.Context, obj client.Object, opts ...client.SubResourceUpdateOption) error {
	w.mu.Lock()
	remaining := w.conflictNames[obj.GetName()]
	if remaining > 0 {
		w.conflictNames[obj.GetName()] = remaining - 1
		w.mu.Unlock()
		return apierrors.NewConflict(
			schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "pooledresources"},
			obj.GetName(),
			fmt.Errorf("simulated resourceVersion conflict"),
		)
	}
	w.mu.Unlock()
	return w.SubResourceWriter.Update(ctx, obj, opts...)
}

type conflictInjectingClient struct {
	client.Client
	statusWriter *conflictInjectingStatusWriter
}

func (c *conflictInjectingClient) Status() client.SubResourceWriter {
	return c.statusWriter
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

	projectID, leased, err := reconciler.leaseGCPProject(t.Context(), owner)
	if err != nil {
		t.Fatalf("leaseGCPProject failed: %v", err)
	}
	if !leased || projectID != "pool-proj-2" {
		t.Fatalf("leaseGCPProject = (%q, %v), want (%q, true) after 409 conflict fallback", projectID, leased, "pool-proj-2")
	}

	var updatedSecond v1alpha1.PooledResource
	if err := baseClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: second.Name}, &updatedSecond); err != nil {
		t.Fatalf("get second PooledResource: %v", err)
	}
	if updatedSecond.Status.State != v1alpha1.PooledResourceStateLeased {
		t.Errorf("second.Status.State = %q, want Leased", updatedSecond.Status.State)
	}
	if updatedSecond.Status.RunName != "run-1" || updatedSecond.Status.TaskID != "task-a" || updatedSecond.Status.SandboxName != "eval-run-1-task-a" {
		t.Errorf("unexpected second.Status owner fields: %+v", updatedSecond.Status)
	}
	if updatedSecond.Status.LeasedAt == nil || !updatedSecond.Status.LeasedAt.Time.Equal(now) {
		t.Errorf("second.Status.LeasedAt = %v, want %v", updatedSecond.Status.LeasedAt, now)
	}

	// Re-acquiring for the same owner is idempotent and returns the same resource.
	reusedProjectID, reused, err := reconciler.leaseGCPProject(t.Context(), owner)
	if err != nil {
		t.Fatalf("idempotent leaseGCPProject failed: %v", err)
	}
	if !reused || reusedProjectID != "pool-proj-2" {
		t.Fatalf("idempotent leaseGCPProject = (%q, %v), want (%q, true)", reusedProjectID, reused, "pool-proj-2")
	}

	// Now first is still available (conflict was only injected once) and can be leased by another task.
	otherProjectID, otherLeased, err := reconciler.leaseGCPProject(t.Context(), pooledResourceLeaseOwner{
		runName: "run-2",
		taskID:  "task-b",
	})
	if err != nil {
		t.Fatalf("second owner leaseGCPProject failed: %v", err)
	}
	if !otherLeased || otherProjectID != "pool-proj-1" {
		t.Fatalf("second owner leaseGCPProject = (%q, %v), want (%q, true)", otherProjectID, otherLeased, "pool-proj-1")
	}
}

func TestPooledResource_ReleaseOnTaskCompletionAndWarmSandboxDeletion(t *testing.T) {
	clusterResourceName := "projects/eval-fleet/locations/us-central1/clusters/seeded-1"
	clusterEndpoint := "https://gke-seeded-1.us-central1.gke.goog"

	t.Run("standalone task releases manually created GCP project and GKE cluster PooledResources on completion", func(t *testing.T) {
		manifest := &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{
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
				Type:         v1alpha1.ResourceTypeGCPProject,
				ResourceName: "manual-gcp-1",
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

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		if _, err := harness.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("start reconcile: %v", err)
		}

		// Verify both PooledResources are now Leased to run-manual-cr / dual-task.
		for _, name := range []string{manualGCP.Name, manualGKE.Name} {
			var pr v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pr); err != nil {
				t.Fatalf("get %s: %v", name, err)
			}
			if pr.Status.State != v1alpha1.PooledResourceStateLeased || pr.Status.RunName != run.Name || pr.Status.TaskID != "dual-task" {
				t.Fatalf("expected %s Leased to (%s, dual-task), got %+v", name, run.Name, pr.Status)
			}
		}

		// Mark sandbox Ready and complete the task.
		sandboxName := discovery.TaskSandboxNameForRun(run.Name, "dual-task")
		harness.createReadyPod(t, sandboxName, "pod-uid-manual", "10.0.0.10")
		harness.reconcileUntil(t, req.NamespacedName, 6, func(updated *v1alpha1.Run) bool {
			return updated.Status.Phase == v1alpha1.RunPhaseCompleted
		})

		// Verify both PooledResources returned to Available with owner fields cleared.
		for _, name := range []string{manualGCP.Name, manualGKE.Name} {
			var pr v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pr); err != nil {
				t.Fatalf("get %s after completion: %v", name, err)
			}
			if pr.Status.State != v1alpha1.PooledResourceStateAvailable || pr.Status.RunName != "" || pr.Status.TaskID != "" || pr.Status.SandboxName != "" || pr.Status.LeasedAt != nil {
				t.Fatalf("expected %s Available with cleared status after completion, got %+v", name, pr.Status)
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
			TaskSets: []v1alpha1.ManifestTaskSet{{
				Name:         "fleet-set",
				Image:        "fleet-runner:v1",
				Resources:    resources,
				MaxSandboxes: ptr.To(1),
			}},
			Tasks: []v1alpha1.ManifestTask{{
				ID:        "fleet-task-1",
				Image:     "fleet-runner:v1",
				Command:   []string{"/bin/sh", "-c", "true"},
				Resources: resources,
				TaskSet:   "fleet-set",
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

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		if _, err := harness.reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("boot reconcile: %v", err)
		}

		warmSandboxes := listTaskSetSandboxes(t, harness.kubeClient)
		if len(warmSandboxes) != 1 {
			t.Fatalf("expected 1 warm sandbox, got %d", len(warmSandboxes))
		}
		warmSandboxName := warmSandboxes[0].Name

		gcpPRName := PooledResourceName(v1alpha1.ResourceTypeGCPProject, "warm-proj-1")
		gkePRName := PooledResourceName(v1alpha1.ResourceTypeGKECluster, clusterResourceName)
		for _, name := range []string{gcpPRName, gkePRName} {
			var pr v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pr); err != nil {
				t.Fatalf("get %s after boot: %v", name, err)
			}
			if pr.Status.State != v1alpha1.PooledResourceStateLeased ||
				pr.Status.RunName != run.Name ||
				pr.Status.TaskSetName != "fleet-set" ||
				pr.Status.SandboxName != warmSandboxName {
				t.Fatalf("expected %s Leased to warm sandbox (%s, fleet-set, %s), got %+v", name, run.Name, warmSandboxName, pr.Status)
			}
		}

		// Make warm sandbox Ready, run task to completion, and let warm sandbox drain/delete.
		harness.createReadyPod(t, warmSandboxName, "pod-uid-warm", "10.0.0.20")
		harness.reconcileUntil(t, req.NamespacedName, 10, func(updated *v1alpha1.Run) bool {
			return updated.Status.Phase == v1alpha1.RunPhaseCompleted
		})

		for _, name := range []string{gcpPRName, gkePRName} {
			var pr v1alpha1.PooledResource
			if err := harness.kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: name}, &pr); err != nil {
				t.Fatalf("get %s after drain: %v", name, err)
			}
			if pr.Status.State != v1alpha1.PooledResourceStateAvailable || pr.Status.RunName != "" || pr.Status.TaskSetName != "" || pr.Status.SandboxName != "" {
				t.Fatalf("expected %s Available after warm sandbox teardown, got %+v", name, pr.Status)
			}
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
					TaskID:   "t1",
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
					TaskID:   "t1",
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
					TaskID:   "t1",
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
					Tasks: []v1alpha1.TaskStatus{{ID: "t1", Phase: v1alpha1.TaskPhaseCompleted}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					TaskID:   "t1",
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
					Tasks: []v1alpha1.TaskStatus{{ID: "t1", Phase: v1alpha1.TaskPhaseRunning, GCPProject: "p1"}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					TaskID:   "t1",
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
					Tasks: []v1alpha1.TaskStatus{{ID: "t1", Phase: v1alpha1.TaskPhasePending}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					TaskID:   "t1",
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
					Tasks: []v1alpha1.TaskStatus{{ID: "t1", Phase: v1alpha1.TaskPhasePending}},
				},
			}},
			pooledResource: &v1alpha1.PooledResource{
				ObjectMeta: metav1.ObjectMeta{Name: "gcp-project-p1", Namespace: "eval-runner"},
				Spec:       v1alpha1.PooledResourceSpec{Type: v1alpha1.ResourceTypeGCPProject, ResourceName: "p1"},
				Status: v1alpha1.PooledResourceStatus{
					State:    v1alpha1.PooledResourceStateLeased,
					RunName:  "run-active",
					TaskID:   "t1",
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
					TaskSetPools: []v1alpha1.TaskSetPoolStatus{{
						Name: "set-a",
						Sandboxes: []v1alpha1.TaskSetSandboxStatus{{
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
					TaskSetName: "set-a",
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
					TaskSetName: "set-a",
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

			projectID, leased, err := reconciler.leaseGCPProject(t.Context(), pooledResourceLeaseOwner{
				runName: "run-waiter",
				taskID:  "task-waiter",
			})
			if err != nil {
				t.Fatalf("leaseGCPProject failed: %v", err)
			}
			if testCase.wantReclaimed {
				if !leased || projectID != "p1" {
					t.Fatalf("expected orphaned lease to be reclaimed and leased to run-waiter, got (%q, %v)", projectID, leased)
				}
				var updated v1alpha1.PooledResource
				if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: testCase.pooledResource.Name}, &updated); err != nil {
					t.Fatalf("get PooledResource: %v", err)
				}
				if updated.Status.RunName != "run-waiter" || updated.Status.TaskID != "task-waiter" {
					t.Fatalf("expected PooledResource leased to run-waiter/task-waiter, got %+v", updated.Status)
				}
			} else {
				if leased {
					t.Fatalf("expected active lease NOT to be reclaimed, but got leased=%v projectID=%q", leased, projectID)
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

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(manualCR).
		WithStatusSubresource(&v1alpha1.PooledResource{}).
		Build()

	err := SyncPooledResourcesFromConfig(
		t.Context(),
		kubeClient,
		kubeClient,
		"eval-runner",
		[]string{"pool-proj-1", "pool-proj-2", "manual-proj-1"},
		[]string{clusterOne + "=" + endpointOne, clusterTwo},
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("initial SyncPooledResourcesFromConfig failed: %v", err)
	}

	var list v1alpha1.PooledResourceList
	if err := kubeClient.List(t.Context(), &list, client.InNamespace("eval-runner")); err != nil {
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
	projOne := byResourceName["pool-proj-1"]
	if projOne.Name != "gcp-project-pool-proj-1" {
		t.Errorf("pool-proj-1 name = %q, want gcp-project-pool-proj-1", projOne.Name)
	}
	if projOne.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
		t.Errorf("pool-proj-1 managed-by label = %q, want %q", projOne.Labels[v1alpha1.LabelPooledResourceManagedBy], v1alpha1.PooledResourceManagedByConfigMap)
	}
	if projOne.Status.State != v1alpha1.PooledResourceStateAvailable {
		t.Errorf("pool-proj-1 status.state = %q, want Available", projOne.Status.State)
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
	projTwo := byResourceName["pool-proj-2"]
	projTwo.Status = v1alpha1.PooledResourceStatus{
		State:    v1alpha1.PooledResourceStateLeased,
		RunName:  "run-active",
		TaskID:   "t1",
		LeasedAt: &leasedAt,
	}
	if err := kubeClient.Status().Update(t.Context(), &projTwo); err != nil {
		t.Fatalf("mark pool-proj-2 Leased: %v", err)
	}

	// Re-sync: remove pool-proj-1 (Available -> deleted), remove pool-proj-2 (Leased -> kept),
	// remove clusterTwo (Available -> deleted), update clusterOne endpoint, omit manual-proj-1 (manual -> kept).
	err = SyncPooledResourcesFromConfig(
		t.Context(),
		kubeClient,
		kubeClient,
		"eval-runner",
		nil,
		[]string{clusterOne + "=" + endpointOneUpdated},
		logr.Discard(),
	)
	if err != nil {
		t.Fatalf("second SyncPooledResourcesFromConfig failed: %v", err)
	}

	list = v1alpha1.PooledResourceList{}
	if err := kubeClient.List(t.Context(), &list, client.InNamespace("eval-runner")); err != nil {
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
	var syncedGCP [][]string
	var syncedGKE [][]string

	initial := DefaultClusterConfig()
	reconciler := &RunReconciler{
		Config:       initial,
		ArtifactSink: artifacts.NewInMemorySink(),
	}
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:        logr.Discard(),
		RunReconciler: reconciler,
		InitialConfig: &initial,
		PooledResourceSyncFunc: func(_ context.Context, gcpPool, gkePool []string) error {
			syncedGCP = append(syncedGCP, append([]string(nil), gcpPool...))
			syncedGKE = append(syncedGKE, append([]string(nil), gkePool...))
			return nil
		},
	})

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data: map[string]string{
			"gcpProjectPool": "proj-a,proj-b",
			"gkeClusterPool": "projects/p/locations/us-central1/clusters/c1",
		},
	}
	if err := reloader.Reload(t.Context(), cm); err != nil {
		t.Fatalf("reload 1 failed: %v", err)
	}
	if len(syncedGCP) != 1 || len(syncedGCP[0]) != 2 || syncedGCP[0][0] != "proj-a" || syncedGCP[0][1] != "proj-b" {
		t.Fatalf("unexpected syncedGCP: %+v", syncedGCP)
	}
	if len(syncedGKE) != 1 || len(syncedGKE[0]) != 1 || syncedGKE[0][0] != "projects/p/locations/us-central1/clusters/c1" {
		t.Fatalf("unexpected syncedGKE: %+v", syncedGKE)
	}

	// Reloading unchanged pool settings should not trigger another sync.
	if err := reloader.Reload(t.Context(), cm); err != nil {
		t.Fatalf("reload 2 failed: %v", err)
	}
	if len(syncedGCP) != 1 {
		t.Fatalf("expected no duplicate sync when pool settings unchanged, got %d calls", len(syncedGCP))
	}
}
