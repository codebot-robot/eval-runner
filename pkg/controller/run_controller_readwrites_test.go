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
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/readwrites"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func TestRunReconcilerReadYourWritesStaleRequeuesAndCaughtUpProceeds(t *testing.T) {
	scheme := setupScheme(t)
	currentTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	initialRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "run-stale-cache",
			Namespace:       "eval-runner",
			ResourceVersion: "100",
			Finalizers:      []string{v1alpha1.FinalizerDiscoverySandbox},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abc1234",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhasePending,
		},
	}

	var staleSnapshot *v1alpha1.Run
	statusUpdateCalls := 0
	sandboxCreateCalls := 0

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(initialRun).
		WithStatusSubresource(initialRun).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, underlyingClient client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
				if runObject, isRun := object.(*v1alpha1.Run); isRun && staleSnapshot != nil && key.Name == initialRun.Name {
					staleSnapshot.DeepCopyInto(runObject)
					return nil
				}
				return underlyingClient.Get(ctx, key, object, options...)
			},
			Create: func(ctx context.Context, underlyingClient client.WithWatch, object client.Object, options ...client.CreateOption) error {
				if _, isSandbox := object.(*sandboxv1beta1.Sandbox); isSandbox {
					sandboxCreateCalls++
				}
				return underlyingClient.Create(ctx, object, options...)
			},
			SubResourceUpdate: func(ctx context.Context, underlyingClient client.Client, subResourceName string, object client.Object, options ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" {
					statusUpdateCalls++
				}
				return underlyingClient.SubResource(subResourceName).Update(ctx, object, options...)
			},
		}).
		Build()

	requeueDelay := 120 * time.Millisecond
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxClient:    &sandboxclient.FakeClient{},
		SandboxNamespace: "eval-runner-sandbox",
		Now:              func() time.Time { return currentTime },
		ReadWrites: readwrites.NewTracker(readwrites.Options{
			RequeueAfter:    requeueDelay,
			FallbackTimeout: 5 * time.Second,
			Now:             func() time.Time { return currentTime },
		}),
	}

	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "run-stale-cache"}}

	// First reconcile transitions Pending -> Discovering and records the new ResourceVersion.
	result, err := reconciler.Reconcile(t.Context(), request)
	if err != nil {
		t.Fatalf("first Reconcile error: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatalf("expected non-zero RequeueAfter after starting discovery")
	}
	if statusUpdateCalls != 1 || sandboxCreateCalls != 1 {
		t.Fatalf("after first reconcile: statusUpdateCalls=%d sandboxCreateCalls=%d, want 1, 1", statusUpdateCalls, sandboxCreateCalls)
	}
	if reconciler.ReadWrites.Len() != 1 {
		t.Fatalf("ReadWrites.Len() = %d, want 1", reconciler.ReadWrites.Len())
	}

	// Simulate informer cache lagging at the pre-write snapshot (ResourceVersion "100", Phase Pending).
	staleSnapshot = initialRun.DeepCopy()
	result, err = reconciler.Reconcile(t.Context(), request)
	if err != nil {
		t.Fatalf("stale Reconcile error: %v", err)
	}
	if result.RequeueAfter != requeueDelay {
		t.Fatalf("stale Reconcile RequeueAfter = %v, want %v", result.RequeueAfter, requeueDelay)
	}
	if statusUpdateCalls != 1 || sandboxCreateCalls != 1 {
		t.Fatalf("stale reconcile must not run reconcile body: statusUpdateCalls=%d sandboxCreateCalls=%d, want 1, 1", statusUpdateCalls, sandboxCreateCalls)
	}
	if reconciler.ReadWrites.Len() != 1 {
		t.Fatalf("ReadWrites.Len() after stale Reconcile = %d, want 1", reconciler.ReadWrites.Len())
	}

	// Informer cache catches up to the updated Run -> Check clears expectation and reconcile proceeds.
	staleSnapshot = nil
	result, err = reconciler.Reconcile(t.Context(), request)
	if err != nil {
		t.Fatalf("caught-up Reconcile error: %v", err)
	}
	if result.RequeueAfter == 0 {
		t.Fatalf("expected discovery requeue while waiting for pod, got %+v", result)
	}
	if reconciler.ReadWrites.Len() != 0 {
		t.Fatalf("ReadWrites.Len() after caught-up Reconcile = %d, want 0", reconciler.ReadWrites.Len())
	}
}

func TestRunReconcilerReadYourWritesFinalizerUpdateRecorded(t *testing.T) {
	scheme := setupScheme(t)
	currentTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	initialRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "run-finalizer-write",
			Namespace:       "eval-runner",
			ResourceVersion: "10",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abc1234",
			},
		},
	}

	var staleSnapshot *v1alpha1.Run
	failSandboxCreate := true

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(initialRun).
		WithStatusSubresource(initialRun).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, underlyingClient client.WithWatch, key client.ObjectKey, object client.Object, options ...client.GetOption) error {
				if runObject, isRun := object.(*v1alpha1.Run); isRun && staleSnapshot != nil && key.Name == initialRun.Name {
					staleSnapshot.DeepCopyInto(runObject)
					return nil
				}
				return underlyingClient.Get(ctx, key, object, options...)
			},
			Create: func(ctx context.Context, underlyingClient client.WithWatch, object client.Object, options ...client.CreateOption) error {
				if _, isSandbox := object.(*sandboxv1beta1.Sandbox); isSandbox && failSandboxCreate {
					return context.DeadlineExceeded
				}
				return underlyingClient.Create(ctx, object, options...)
			},
		}).
		Build()

	requeueDelay := 75 * time.Millisecond
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxClient:    &sandboxclient.FakeClient{},
		SandboxNamespace: "eval-runner-sandbox",
		Now:              func() time.Time { return currentTime },
		ReadWrites: readwrites.NewTracker(readwrites.Options{
			RequeueAfter:    requeueDelay,
			FallbackTimeout: 5 * time.Second,
			Now:             func() time.Time { return currentTime },
		}),
	}

	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "run-finalizer-write"}}

	// Reconcile adds the finalizer (bumping RV) and then fails before updateRunStatus.
	if _, err := reconciler.Reconcile(t.Context(), request); err == nil {
		t.Fatalf("expected sandbox create error")
	}
	if reconciler.ReadWrites.Len() != 1 {
		t.Fatalf("ReadWrites.Len() after finalizer Update = %d, want 1", reconciler.ReadWrites.Len())
	}

	// Next reconcile sees stale pre-finalizer RV "10" and requeues without retrying sandbox creation.
	failSandboxCreate = false
	staleSnapshot = initialRun.DeepCopy()
	result, err := reconciler.Reconcile(t.Context(), request)
	if err != nil {
		t.Fatalf("stale Reconcile error: %v", err)
	}
	if result.RequeueAfter != requeueDelay {
		t.Fatalf("stale Reconcile RequeueAfter = %v, want %v", result.RequeueAfter, requeueDelay)
	}
}

func TestRunReconcilerReadYourWritesFallbackTimeoutUnblocks(t *testing.T) {
	scheme := setupScheme(t)
	currentTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "run-fallback-timeout",
			Namespace:       "eval-runner",
			ResourceVersion: "50",
			Finalizers:      []string{v1alpha1.FinalizerDiscoverySandbox},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "git://git-server/repo.git",
				Commit: "abc1234",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		Build()

	requeueDelay := 100 * time.Millisecond
	fallbackTimeout := 2 * time.Second
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		Now:              func() time.Time { return currentTime },
		ReadWrites: readwrites.NewTracker(readwrites.Options{
			RequeueAfter:    requeueDelay,
			FallbackTimeout: fallbackTimeout,
			Now:             func() time.Time { return currentTime },
		}),
	}

	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "run-fallback-timeout"}}
	reconciler.ReadWrites.Record(request.NamespacedName, "51")

	// Before timeout: stale RV "50" returns RequeueAfter.
	result, err := reconciler.Reconcile(t.Context(), request)
	if err != nil {
		t.Fatalf("Reconcile before timeout error: %v", err)
	}
	if result.RequeueAfter != requeueDelay {
		t.Fatalf("Reconcile before timeout RequeueAfter = %v, want %v", result.RequeueAfter, requeueDelay)
	}

	// Past fallback timeout: expectation expires, clears, and terminal Run reconciles cleanly.
	currentTime = currentTime.Add(fallbackTimeout)
	result, err = reconciler.Reconcile(t.Context(), request)
	if err != nil {
		t.Fatalf("Reconcile after timeout error: %v", err)
	}
	if result.RequeueAfter != 0 {
		t.Fatalf("Reconcile after timeout RequeueAfter = %v, want 0", result.RequeueAfter)
	}
	if reconciler.ReadWrites.Len() != 0 {
		t.Fatalf("ReadWrites.Len() after timeout = %d, want 0", reconciler.ReadWrites.Len())
	}
}

func TestRunReconcilerReadYourWritesNotFoundAndDeletionCleanup(t *testing.T) {
	t.Run("NotFound forgets tracked expectation", func(t *testing.T) {
		scheme := setupScheme(t)
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			ReadWrites:       readwrites.NewTracker(readwrites.Options{}),
		}

		request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "deleted-run"}}
		reconciler.ReadWrites.Record(request.NamespacedName, "99")

		result, err := reconciler.Reconcile(t.Context(), request)
		if err != nil {
			t.Fatalf("Reconcile NotFound error: %v", err)
		}
		if result.RequeueAfter != 0 {
			t.Fatalf("Reconcile NotFound RequeueAfter = %v, want 0", result.RequeueAfter)
		}
		if reconciler.ReadWrites.Len() != 0 {
			t.Fatalf("ReadWrites.Len() after NotFound = %d, want 0", reconciler.ReadWrites.Len())
		}
	})

	t.Run("DeletionTimestamp forgets tracked expectation and cleans up", func(t *testing.T) {
		scheme := setupScheme(t)
		now := metav1.NewTime(time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC))
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:              "terminating-run",
				Namespace:         "eval-runner",
				ResourceVersion:   "50",
				DeletionTimestamp: &now,
				Finalizers:        []string{v1alpha1.FinalizerDiscoverySandbox},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "git://git-server/repo.git",
					Commit: "abc1234",
				},
			},
		}
		sandbox := &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:      discovery.SandboxNameForRun(run.Name),
				Namespace: "eval-runner-sandbox",
				Labels: map[string]string{
					discovery.LabelRunName:      run.Name,
					discovery.LabelRunNamespace: run.Namespace,
				},
			},
		}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run, sandbox).
			WithStatusSubresource(run).
			Build()

		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			ReadWrites:       readwrites.NewTracker(readwrites.Options{}),
		}

		request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
		reconciler.ReadWrites.Record(request.NamespacedName, "99")

		result, err := reconciler.Reconcile(t.Context(), request)
		if err != nil {
			t.Fatalf("Reconcile terminating run error: %v", err)
		}
		if result.RequeueAfter != 0 {
			t.Fatalf("Reconcile terminating run RequeueAfter = %v, want 0", result.RequeueAfter)
		}
		if reconciler.ReadWrites.Len() != 0 {
			t.Fatalf("ReadWrites.Len() after deletion reconcile = %d, want 0", reconciler.ReadWrites.Len())
		}

		var updatedRun v1alpha1.Run
		err = kubeClient.Get(t.Context(), request.NamespacedName, &updatedRun)
		if err == nil && controllerutil.ContainsFinalizer(&updatedRun, v1alpha1.FinalizerDiscoverySandbox) {
			t.Fatalf("expected finalizer to be removed during deletion cleanup")
		}
	})
}
