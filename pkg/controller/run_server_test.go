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
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/rest"
	"k8s.io/utils/ptr"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"
)

func startInProcessRunServer(t *testing.T, testScheme *runtime.Scheme, namespace string) (client.Client, client.Reader, cache.Cache) {
	t.Helper()

	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path: filepath.Join(t.TempDir(), "sessionserver.db"),
	})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	server := httptest.NewServer(sessionserver.NewServer(store))
	t.Cleanup(server.Close)

	watchConfig := &rest.Config{Host: server.URL, QPS: -1}
	runCache, err := cache.New(watchConfig, cache.Options{
		Scheme:           testScheme,
		DefaultTransform: cache.TransformStripManagedFields(),
		DefaultNamespaces: map[string]cache.Config{
			namespace: {},
		},
	})
	if err != nil {
		t.Fatalf("cache.New failed: %v", err)
	}

	requestConfig := &rest.Config{Host: server.URL, QPS: -1, Timeout: 30 * time.Second}
	runAPIReader, err := client.New(requestConfig, client.Options{Scheme: testScheme})
	if err != nil {
		t.Fatalf("client.New(runAPIReader) failed: %v", err)
	}

	runClient, err := client.New(requestConfig, client.Options{
		Scheme: testScheme,
		Cache: &client.CacheOptions{
			Reader: runCache,
		},
	})
	if err != nil {
		t.Fatalf("client.New(runClient) failed: %v", err)
	}

	ctx, cancel := context.WithCancel(t.Context())
	cacheDone := make(chan error, 1)
	go func() {
		cacheDone <- runCache.Start(ctx)
	}()
	t.Cleanup(func() {
		cancel()
		<-cacheDone
	})

	if _, err := runCache.GetInformer(ctx, &v1alpha1.Run{}); err != nil {
		t.Fatalf("GetInformer(Run) failed: %v", err)
	}
	if !runCache.WaitForCacheSync(ctx) {
		t.Fatal("WaitForCacheSync(runCache) returned false")
	}

	return runClient, runAPIReader, runCache
}

func assertNoRunsInKubeClient(t *testing.T, ctx context.Context, kubeClient client.Reader, namespace string) {
	t.Helper()
	var kubeRuns v1alpha1.RunList
	if err := kubeClient.List(ctx, &kubeRuns, client.InNamespace(namespace)); err != nil {
		t.Fatalf("kubeClient.List(Run) failed: %v", err)
	}
	if len(kubeRuns.Items) != 0 {
		t.Fatalf("expected 0 Runs in kube-apiserver, found %d: %s", len(kubeRuns.Items), kubeRuns.Items[0].Name)
	}
}

func waitForCachedRun(t *testing.T, ctx context.Context, runClient client.Reader, key types.NamespacedName, check func(*v1alpha1.Run) bool, description string) *v1alpha1.Run {
	t.Helper()
	var latest v1alpha1.Run
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 5*time.Second, true, func(pollCtx context.Context) (bool, error) {
		var candidate v1alpha1.Run
		if err := runClient.Get(pollCtx, key, &candidate); err != nil {
			if apierrors.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if check(&candidate) {
			latest = candidate
			return true, nil
		}
		return false, nil
	}); err != nil {
		t.Fatalf("timed out waiting for %s: %v", description, err)
	}
	return &latest
}

// TestRunServerURL_EndToEndReconcileAndComponentRouting verifies end-to-end against a real in-process
// sessionserver instance that Run creation, informer watch, reconciliation, comparison scoring,
// forge consumer event handling, head top-up, model cache lookup, and pooled-resource orphan checks
// route Runs through sessionserver without writing any Run objects to kube-apiserver.
func TestRunServerURL_EndToEndReconcileAndComponentRouting(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()

	const namespace = "eval-runner"
	const sandboxNamespace = "eval-runner-sandboxes"

	testScheme := setupScheme(t)
	runClient, runAPIReader, runCache := startInProcessRunServer(t, testScheme, namespace)

	modelCredentialsSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "model-credentials",
			Namespace: namespace,
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte("test-gemini-key"),
		},
	}
	kubeClient := fake.NewClientBuilder().
		WithScheme(testScheme).
		WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.Comparison{}, &v1alpha1.PooledResource{}, &sandboxv1beta1.Sandbox{}).
		WithObjects(modelCredentialsSecret).
		Build()

	// Wire controller-runtime's source.Kind against runCache to verify watch notifications fire
	// from the real sessionserver when Runs are created or updated.
	watchEvents := make(chan reconcile.Request, 16)
	runSource := source.Kind(runCache, &v1alpha1.Run{}, handler.TypedEnqueueRequestsFromMapFunc(
		func(_ context.Context, run *v1alpha1.Run) []reconcile.Request {
			select {
			case watchEvents <- reconcile.Request{
				NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name},
			}:
			default:
			}
			return nil
		},
	))
	if err := runSource.Start(ctx, nil); err != nil {
		t.Fatalf("runSource.Start failed: %v", err)
	}
	if err := runSource.WaitForSync(ctx); err != nil {
		t.Fatalf("runSource.WaitForSync failed: %v", err)
	}

	fakeSandboxClient := &sandboxclient.FakeClient{
		ListStdout: `{"evals":[{"id":"eval-a","workdir":"evals","spec":"eval.py@a"}]}`,
	}
	artifactSink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}

	runReconciler := &RunReconciler{
		Client:              kubeClient,
		APIReader:           kubeClient,
		RunClient:           runClient,
		RunAPIReader:        runAPIReader,
		RunCache:            runCache,
		Scheme:              testScheme,
		SandboxClient:       fakeSandboxClient,
		ControllerNamespace: namespace,
		SandboxNamespace:    sandboxNamespace,
		ArtifactSink:        artifactSink,
	}

	// 1. Create a Run directly in sessionserver and verify watch delivery + full discovery reconciliation.
	discoveryRunKey := types.NamespacedName{Namespace: namespace, Name: "sessionserver-discovery-run"}
	discoveryRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      discoveryRunKey.Name,
			Namespace: discoveryRunKey.Namespace,
			Annotations: map[string]string{
				discovery.AnnotationModelCacheMode: string(modelcache.ModeRecord),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/org/repo.git",
				Commit: "1111111111111111111111111111111111111111",
			},
		},
	}
	if err := runClient.Create(ctx, discoveryRun); err != nil {
		t.Fatalf("runClient.Create(discoveryRun) failed: %v", err)
	}

	select {
	case watchRequest := <-watchEvents:
		if watchRequest.NamespacedName != discoveryRunKey {
			t.Fatalf("watch event key = %s, want %s", watchRequest.NamespacedName, discoveryRunKey)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for watch event from sessionserver")
	}

	waitForCachedRun(t, ctx, runClient, discoveryRunKey, func(run *v1alpha1.Run) bool { return true }, "discoveryRun in cache")

	// First reconcile: attaches finalizer on sessionserver, creates auth Secret & discovery Sandbox on kube-apiserver,
	// and updates Run.Status.Phase to Discovering on sessionserver.
	if _, err := runReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: discoveryRunKey}); err != nil {
		t.Fatalf("first Reconcile failed: %v", err)
	}

	assertNoRunsInKubeClient(t, ctx, kubeClient, namespace)

	// Verify the auth Secret created in kube-apiserver does NOT carry an OwnerReference to the sessionserver Run
	// (which would cause kube-controller-manager GC to delete it immediately in a real cluster).
	var authSecret corev1.Secret
	authSecretKey := types.NamespacedName{Namespace: namespace, Name: discovery.AuthSecretNameForRun(discoveryRunKey.Name)}
	if err := kubeClient.Get(ctx, authSecretKey, &authSecret); err != nil {
		t.Fatalf("expected discovery auth Secret on kube-apiserver: %v", err)
	}
	if len(authSecret.OwnerReferences) != 0 {
		t.Errorf("discovery auth Secret has %d OwnerReferences, want 0 when Run is stored in sessionserver", len(authSecret.OwnerReferences))
	}

	// Create the backing Ready Pod on kube-apiserver so the next reconcile runs discovery to completion.
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: discovery.SandboxNameForRun(discoveryRunKey.Name)}
	var discoverySandbox sandboxv1beta1.Sandbox
	if err := kubeClient.Get(ctx, sandboxKey, &discoverySandbox); err != nil {
		t.Fatalf("expected discovery Sandbox on kube-apiserver: %v", err)
	}
	backingPod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name:      sandboxKey.Name,
			Namespace: sandboxKey.Namespace,
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning,
			PodIP: "10.244.0.5",
			Conditions: []corev1.PodCondition{
				{Type: corev1.PodReady, Status: corev1.ConditionTrue},
			},
		},
	}
	if err := kubeClient.Create(ctx, backingPod); err != nil {
		t.Fatalf("creating discovery backing Pod failed: %v", err)
	}

	waitForCachedRun(t, ctx, runClient, discoveryRunKey, func(run *v1alpha1.Run) bool {
		return run.Status.Phase == v1alpha1.RunPhaseDiscovering &&
			controllerutil.ContainsFinalizer(run, v1alpha1.FinalizerDiscoverySandbox)
	}, "discoveryRun phase=Discovering with finalizer")

	if _, err := runReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: discoveryRunKey}); err != nil {
		t.Fatalf("second Reconcile failed: %v", err)
	}

	discovered := waitForCachedRun(t, ctx, runClient, discoveryRunKey, func(run *v1alpha1.Run) bool {
		return run.Status.Phase == v1alpha1.RunPhaseDiscovered
	}, "discoveryRun phase=Discovered")
	if discovered.Status.Discovery == nil || discovered.Status.Discovery.EvalCount != 1 {
		t.Fatalf("discovered.Status.Discovery = %+v, want EvalCount=1", discovered.Status.Discovery)
	}
	assertNoRunsInKubeClient(t, ctx, kubeClient, namespace)

	// Verify model cache mode resolver reads Run annotations from sessionserver.
	resolveMode := NewModelCacheModeResolver(runClient, namespace, func() modelcache.Mode { return modelcache.ModeOff }, logr.Discard())
	if gotMode := resolveMode(ctx, discoveryRunKey.Name); gotMode != modelcache.ModeRecord {
		t.Errorf("model cache mode for sessionserver Run = %q, want %q", gotMode, modelcache.ModeRecord)
	}

	// Verify PooledResource orphan check reads Run existence from sessionserver via RunAPIReader.
	orphanLookupCache := map[string]*v1alpha1.Run{}
	foundRun, exists, err := runReconciler.fetchRunForOrphanCheck(ctx, namespace, discoveryRunKey.Name, orphanLookupCache)
	if err != nil {
		t.Fatalf("fetchRunForOrphanCheck failed: %v", err)
	}
	if !exists || foundRun == nil || foundRun.Name != discoveryRunKey.Name {
		t.Fatalf("fetchRunForOrphanCheck = (%v, %v), want existing Run %q", foundRun, exists, discoveryRunKey.Name)
	}

	// Delete the Run in sessionserver and verify deletion reconciliation removes the finalizer and deletes the Run.
	if err := runClient.Delete(ctx, discovered); err != nil {
		t.Fatalf("runClient.Delete(discoveryRun) failed: %v", err)
	}
	waitForCachedRun(t, ctx, runClient, discoveryRunKey, func(run *v1alpha1.Run) bool {
		return !run.DeletionTimestamp.IsZero()
	}, "discoveryRun DeletionTimestamp")

	if _, err := runReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: discoveryRunKey}); err != nil {
		t.Fatalf("deletion Reconcile failed: %v", err)
	}
	if err := wait.PollUntilContextTimeout(ctx, 20*time.Millisecond, 5*time.Second, true, func(pollCtx context.Context) (bool, error) {
		var check v1alpha1.Run
		err := runAPIReader.Get(pollCtx, discoveryRunKey, &check)
		if apierrors.IsNotFound(err) {
			return true, nil
		}
		return false, err
	}); err != nil {
		t.Fatalf("timed out waiting for deleted Run to be removed from sessionserver: %v", err)
	}

	// 2. Verify forge/consumer creates Runs in sessionserver and Comparisons in kube-apiserver.
	forgeConsumer := consumer.New(kubeClient, consumer.Config{
		Namespace:        namespace,
		DefaultModel:     "google/gemini-2.5-flash",
		DefaultBatchSize: 2,
		TrackedRepos: []consumer.RepoConfig{
			{Name: "org/repo", Branches: []string{"main"}},
		},
		RunClient: runClient,
	})
	repoRef := forge.RepoRef{Host: "github.com", Owner: "org", Name: "repo"}
	if err := forgeConsumer.ConsumeEvent(ctx, consumer.ChangeOpenedEvent{
		Repo: repoRef,
		Change: forge.ChangeRequest{
			ID:     "42",
			Number: 42,
			State:  "open",
			Head:   forge.ChangeRequestHead{SHA: "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", RepoRef: repoRef},
			Base:   forge.ChangeRequestBase{SHA: "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", Ref: "main"},
		},
		CandidateCloneURL: "https://github.com/org/repo.git",
		BaselineCloneURL:  "https://github.com/org/repo.git",
	}); err != nil {
		t.Fatalf("forgeConsumer.ConsumeEvent(ChangeOpenedEvent) failed: %v", err)
	}

	assertNoRunsInKubeClient(t, ctx, kubeClient, namespace)

	var comparisonList v1alpha1.ComparisonList
	if err := kubeClient.List(ctx, &comparisonList, client.InNamespace(namespace)); err != nil {
		t.Fatalf("kubeClient.List(Comparison) failed: %v", err)
	}
	if len(comparisonList.Items) != 1 {
		t.Fatalf("expected 1 Comparison in kube-apiserver, got %d", len(comparisonList.Items))
	}
	comparison := comparisonList.Items[0]

	baselineKey := types.NamespacedName{Namespace: namespace, Name: comparison.Spec.Baseline.Run}
	candidateKey := types.NamespacedName{Namespace: namespace, Name: comparison.Spec.Candidate.Run}
	waitForCachedRun(t, ctx, runClient, baselineKey, func(run *v1alpha1.Run) bool { return true }, "baseline Run in cache")
	waitForCachedRun(t, ctx, runClient, candidateKey, func(run *v1alpha1.Run) bool { return true }, "candidate Run in cache")

	// Verify model cache credential injector reads Run model from sessionserver and Secret from kube-apiserver.
	injectCredentials := NewModelCacheCredentialInjector(ModelCacheCredentialInjectorOptions{
		RunReader:           runClient,
		SecretReader:        kubeClient,
		ControllerNamespace: namespace,
		Logger:              logr.Discard(),
	})
	upstreamRequest, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
	if err != nil {
		t.Fatalf("http.NewRequestWithContext failed: %v", err)
	}
	if err := injectCredentials(ctx, candidateKey.Name, upstreamRequest); err != nil {
		t.Fatalf("injectCredentials failed: %v", err)
	}
	if gotHeader := upstreamRequest.Header.Get("x-goog-api-key"); gotHeader != "test-gemini-key" {
		t.Errorf("injected x-goog-api-key = %q, want test-gemini-key", gotHeader)
	}

	// Mark baseline and candidate Runs as Running in sessionserver and verify ComparisonReconciler reads them
	// from sessionserver and updates Comparison.Status in kube-apiserver.
	for _, key := range []types.NamespacedName{baselineKey, candidateKey} {
		var run v1alpha1.Run
		if err := runAPIReader.Get(ctx, key, &run); err != nil {
			t.Fatalf("runAPIReader.Get(%s) failed: %v", key, err)
		}
		run.Status.Phase = v1alpha1.RunPhaseRunning
		if err := runClient.Status().Update(ctx, &run); err != nil {
			t.Fatalf("runClient.Status().Update(%s) failed: %v", key, err)
		}
		waitForCachedRun(t, ctx, runClient, key, func(cached *v1alpha1.Run) bool {
			return cached.Status.Phase == v1alpha1.RunPhaseRunning
		}, "Run phase=Running in cache")
	}

	comparisonReconciler := &ComparisonReconciler{
		Client:              kubeClient,
		APIReader:           kubeClient,
		RunClient:           runClient,
		RunCache:            runCache,
		Scheme:              testScheme,
		ArtifactSink:        artifactSink,
		ControllerNamespace: namespace,
	}
	comparisonKey := types.NamespacedName{Namespace: namespace, Name: comparison.Name}
	if _, err := comparisonReconciler.Reconcile(ctx, ctrl.Request{NamespacedName: comparisonKey}); err != nil {
		t.Fatalf("ComparisonReconciler.Reconcile failed: %v", err)
	}
	var updatedComparison v1alpha1.Comparison
	if err := kubeClient.Get(ctx, comparisonKey, &updatedComparison); err != nil {
		t.Fatalf("kubeClient.Get(Comparison) failed: %v", err)
	}
	if updatedComparison.Status.Phase != v1alpha1.ComparisonPhaseRunning {
		t.Errorf("Comparison.Status.Phase = %q, want %q", updatedComparison.Status.Phase, v1alpha1.ComparisonPhaseRunning)
	}
	assertNoRunsInKubeClient(t, ctx, kubeClient, namespace)

	// 3. Verify HeadTopUpRunner reads baseline Runs from sessionserver and writes top-up Runs to sessionserver.
	now := time.Now().UTC()
	completedHeadRun := makeBaseRun(
		"base-ccccccc",
		"org/repo",
		"release",
		"cccccccccccccccccccccccccccccccccccccccc",
		now.Add(-5*time.Minute),
		"",
		v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			{
				ID:          "eval-a",
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     4,
				Successes:   2,
				SuccessRate: ptr.To(0.5),
			},
		},
		&v1alpha1.SampleRange{Start: 1, End: 4},
	)
	completedHeadRun.Spec.Model = "google/gemini-2.5-flash"
	if err := runClient.Create(ctx, completedHeadRun); err != nil {
		t.Fatalf("runClient.Create(completedHeadRun) failed: %v", err)
	}
	completedHeadKey := types.NamespacedName{Namespace: namespace, Name: completedHeadRun.Name}
	if err := runAPIReader.Get(ctx, completedHeadKey, completedHeadRun); err != nil {
		t.Fatalf("runAPIReader.Get(completedHeadRun) failed: %v", err)
	}
	completedHeadRun.Status = v1alpha1.RunStatus{
		Phase: v1alpha1.RunPhaseCompleted,
		Evals: []v1alpha1.EvalStatus{
			{
				ID:          "eval-a",
				Phase:       v1alpha1.EvalPhaseCompleted,
				Samples:     4,
				Successes:   2,
				SuccessRate: ptr.To(0.5),
			},
		},
	}
	if err := runClient.Status().Update(ctx, completedHeadRun); err != nil {
		t.Fatalf("runClient.Status().Update(completedHeadRun) failed: %v", err)
	}
	waitForCachedRun(t, ctx, runClient, completedHeadKey, func(cached *v1alpha1.Run) bool {
		return cached.Status.Phase == v1alpha1.RunPhaseCompleted && len(cached.Status.Evals) == 1
	}, "completedHeadRun in cache")

	topUpConfig := DefaultClusterConfig()
	topUpConfig.Model.DefaultModel = "google/gemini-2.5-flash"
	topUpConfig.Repositories = []consumer.RepoConfig{
		{Name: "org/repo", Ref: repoRef, Branches: []string{"release"}},
	}
	topUpConfig.HeadTopUpInterval = time.Hour
	topUpConfig.HeadTargetCIHalfWidth = 0.05
	topUpConfig.HeadMaxSamplesPerEval = 16

	topUpRunner := NewHeadTopUpRunner(HeadTopUpRunnerOptions{
		Client:       runClient,
		Namespace:    namespace,
		Logger:       logr.Discard(),
		ArtifactSink: artifactSink,
		Config:       topUpConfig,
	})
	createdRuns, err := topUpRunner.RunTopUpPass(ctx)
	if err != nil {
		t.Fatalf("HeadTopUpRunner.RunTopUpPass failed: %v", err)
	}
	if len(createdRuns) != 1 {
		t.Fatalf("HeadTopUpRunner.RunTopUpPass created %d runs, want 1", len(createdRuns))
	}
	var storedTopUp v1alpha1.Run
	if err := runAPIReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: createdRuns[0].Name}, &storedTopUp); err != nil {
		t.Fatalf("expected top-up Run %q in sessionserver: %v", createdRuns[0].Name, err)
	}
	assertNoRunsInKubeClient(t, ctx, kubeClient, namespace)
}
