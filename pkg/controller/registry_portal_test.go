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
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func TestLazyRepoRegistryProvisioning_AndReadyCache(t *testing.T) {
	scheme := setupScheme(t)
	var servicePortalsGetCount atomic.Int32
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &appsv1.Deployment{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, kubeClient client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if key.Namespace == "custom-portals" {
					servicePortalsGetCount.Add(1)
				}
				return kubeClient.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Config: ClusterConfig{
			MaxParallelEvals: 2,
			ServicePortal: ServicePortalOptions{
				RegistryServicePortalEnabled: true,
				ServicePortalsNamespace:      "custom-portals",
			},
		},
	}

	// 1. A Run whose tasks do NOT use prebuild or kind-cluster must NOT allocate any registry PVC/Deployment.
	plainRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "plain-run",
			Namespace: "eval-runner",
			Labels:    map[string]string{consumer.LabelTargetRepo: "gke-labs_plain-repo"},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/plain-repo.git", Commit: "1111111"}},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{{ID: "docs", Phase: v1alpha1.EvalPhasePending}},
		},
	}
	if err := kubeClient.Create(t.Context(), plainRun); err != nil {
		t.Fatalf("create plainRun: %v", err)
	}
	reconciler.SetCachedManifest(plainRun.Namespace, plainRun.Name, &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "docs", Image: "runner:v1", Command: []string{"echo", "ok"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}},
		},
	})
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: plainRun.Namespace, Name: plainRun.Name}}); err != nil {
		t.Fatalf("reconcile plainRun: %v", err)
	}
	var pvcs corev1.PersistentVolumeClaimList
	if err := kubeClient.List(t.Context(), &pvcs, client.InNamespace("custom-portals")); err != nil {
		t.Fatalf("list PVCs: %v", err)
	}
	if len(pvcs.Items) != 0 {
		t.Fatalf("expected 0 PVCs for repo without prebuild or kind-cluster tasks, got %d", len(pvcs.Items))
	}

	// 2. A Run with a kind-cluster task lazily provisions the repo's registry, defers launch until ReadyReplicas >= 1,
	//    and caches ready state in memory so subsequent calls make zero API-server Get calls.
	kindRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "kind-run",
			Namespace: "eval-runner",
			Labels:    map[string]string{consumer.LabelTargetRepo: "gke-labs_kube-agents"},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: "2222222"}},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Evals: []v1alpha1.EvalStatus{{ID: "e2e", Phase: v1alpha1.EvalPhasePending}},
		},
	}
	if err := kubeClient.Create(t.Context(), kindRun); err != nil {
		t.Fatalf("create kindRun: %v", err)
	}
	reconciler.SetCachedManifest(kindRun.Namespace, kindRun.Name, &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "e2e",
				Image:     "runner:v1",
				Command:   []string{"./e2e.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}},
			},
		},
	})

	// Turn 1: Deployment created with 0 ReadyReplicas -> task stays Pending.
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: kindRun.Namespace, Name: kindRun.Name}}); err != nil {
		t.Fatalf("cold-start kindRun reconcile: %v", err)
	}
	var updatedKindRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: kindRun.Namespace, Name: kindRun.Name}, &updatedKindRun); err != nil {
		t.Fatalf("get kindRun: %v", err)
	}
	if updatedKindRun.Status.Evals[0].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("expected task to remain Pending while registry Deployment is unready, got %s", updatedKindRun.Status.Evals[0].Phase)
	}

	// Mark Deployment ready.
	registryKey := types.NamespacedName{Namespace: "custom-portals", Name: registryportal.ServiceName("gke-labs_kube-agents")}
	var deployment appsv1.Deployment
	if err := kubeClient.Get(t.Context(), registryKey, &deployment); err != nil {
		t.Fatalf("get registry Deployment: %v", err)
	}
	deployment.Status.ReadyReplicas = 1
	if err := kubeClient.Status().Update(t.Context(), &deployment); err != nil {
		t.Fatalf("update registry Deployment status: %v", err)
	}

	// Turn 2: Registry is ready -> task transitions to Running and readiness is cached.
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: kindRun.Namespace, Name: kindRun.Name}}); err != nil {
		t.Fatalf("ready kindRun reconcile: %v", err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: kindRun.Namespace, Name: kindRun.Name}, &updatedKindRun); err != nil {
		t.Fatalf("get kindRun after ready: %v", err)
	}
	if updatedKindRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("expected task Running after registry Deployment ready, got %s", updatedKindRun.Status.Evals[0].Phase)
	}

	// Subsequent ensureRepoRegistry calls hit the in-memory cache with zero API-server Gets.
	getsBeforeCachedCall := servicePortalsGetCount.Load()
	ready, err := reconciler.ensureRepoRegistry(t.Context(), kindRun)
	if err != nil || !ready {
		t.Fatalf("cached ensureRepoRegistry = (%v, %v), want (true, nil)", ready, err)
	}
	if servicePortalsGetCount.Load() != getsBeforeCachedCall {
		t.Errorf("expected 0 API-server Gets on cached ensureRepoRegistry, got %d", servicePortalsGetCount.Load()-getsBeforeCachedCall)
	}

	// Changing RegistryServicePortalStorageSize via UpdateConfig invalidates the cache and grows the existing PVC.
	updatedConfig := reconciler.Config
	updatedConfig.ServicePortal.RegistryServicePortalStorageSize = "100Gi"
	reconciler.UpdateConfig(updatedConfig)
	ready, err = reconciler.ensureRepoRegistry(t.Context(), kindRun)
	if err != nil || !ready {
		t.Fatalf("ensureRepoRegistry after storage size change = (%v, %v), want (true, nil)", ready, err)
	}
	var expandedPVC corev1.PersistentVolumeClaim
	if err := kubeClient.Get(t.Context(), registryKey, &expandedPVC); err != nil {
		t.Fatalf("get registry PVC after storage size change: %v", err)
	}
	if got := expandedPVC.Spec.Resources.Requests[corev1.ResourceStorage]; got.Cmp(resource.MustParse("100Gi")) != 0 {
		t.Errorf("registry PVC storage after config reload = %s, want 100Gi", got.String())
	}

	// Changing registry Service Portal namespace via UpdateConfig invalidates the cache.
	updatedConfig.ServicePortal.ServicePortalsNamespace = "other-portals"
	reconciler.UpdateConfig(updatedConfig)
	ready, err = reconciler.ensureRepoRegistry(t.Context(), kindRun)
	if err != nil {
		t.Fatalf("ensureRepoRegistry after namespace change failed: %v", err)
	}
	if ready {
		t.Errorf("expected ready=false after namespace change invalidated cache")
	}
}

func TestPrepareServicePortalBinding_IsolatesRepoRegistries(t *testing.T) {
	reconciler := &RunReconciler{
		Config: ClusterConfig{
			ServicePortal: ServicePortalOptions{
				AllowedHosts:                 []string{"github.com"},
				RegistryServicePortalEnabled: true,
			},
		},
	}

	task := v1alpha1.ManifestEval{ID: "smoke", Image: "task:v1", Command: []string{"echo", "ok"}}
	taskSet := v1alpha1.ManifestEvalSet{
		Name:  "suite",
		Image: "task:v1",
	}

	repoARun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-12-repo-a",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelPR:         "12",
				consumer.LabelTargetRepo: "gke-labs_repo-a",
				consumer.LabelRepo:       "fork_repo-a",
			},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/fork/repo-a.git"}},
	}
	repoAHost := registryportal.ServiceHost("gke-labs_repo-a", DefaultServicePortalsNamespace)
	repoBHost := registryportal.ServiceHost("gke-labs_repo-b", DefaultServicePortalsNamespace)

	taskPolicy, _, _, err := reconciler.prepareServicePortalBinding(t.Context(), repoARun, `task "smoke"`, reconciler.Config.ServicePortal, task.Resources, nil)
	if err != nil {
		t.Fatalf("prepareServicePortalBinding failed: %v", err)
	}
	if rule := taskPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); rule == nil || rule.GetHttps().GetEffects().GetBackendUrl() != "http://"+repoAHost+":5000" {
		t.Errorf("repo A task registry rule = %v, want BackendUrl http://%s:5000", rule, repoAHost)
	}
	if rule := taskPolicy.Match(portalsv1.ProtocolHTTPS, repoBHost, 443); rule != nil {
		t.Errorf("repo A task policy must not allow repo B registry %s, got %v", repoBHost, rule)
	}

	taskSetPolicy, _, _, err := reconciler.prepareServicePortalBinding(t.Context(), repoARun, `taskSet "suite"`, reconciler.Config.ServicePortal, taskSet.Resources, nil)
	if err != nil {
		t.Fatalf("prepareServicePortalBinding for taskSet failed: %v", err)
	}
	if rule := taskSetPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); rule == nil || rule.GetHttps().GetEffects().GetBackendUrl() != "http://"+repoAHost+":5000" {
		t.Errorf("repo A taskSet registry rule = %v, want BackendUrl http://%s:5000", rule, repoAHost)
	}
	if rule := taskSetPolicy.Match(portalsv1.ProtocolHTTPS, repoBHost, 443); rule != nil {
		t.Errorf("repo A taskSet policy must not allow repo B registry %s, got %v", repoBHost, rule)
	}
}

func TestNeedsRegistry_DockerResource(t *testing.T) {
	dockerResources := []v1alpha1.ManifestResource{
		{Type: v1alpha1.ResourceTypeSandbox},
		{Type: v1alpha1.ResourceTypeDocker},
	}
	if !taskNeedsRegistry(&v1alpha1.ManifestEval{ID: "compose/multi", Resources: dockerResources}) {
		t.Errorf("expected taskNeedsRegistry to return true for docker eval")
	}
	if !evalSetNeedsRegistry(nil, v1alpha1.ManifestEvalSet{Name: "compose-suite", Resources: dockerResources}) {
		t.Errorf("expected evalSetNeedsRegistry to return true for docker evalSet")
	}
}

func TestRegistryGCRunnable_IdlePruneRolloutAndActiveSkip(t *testing.T) {
	const namespace, idleRepo, racingRepo, pendingRepo, runningRepo = "custom-portals", "gke-labs_idle-repo", "gke-labs_racing-repo", "gke-labs_pending-repo", "gke-labs_running-repo"
	newRun := func(name, repo string, phase v1alpha1.RunPhase) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", Labels: map[string]string{consumer.LabelTargetRepo: repo}},
			Status:     v1alpha1.RunStatus{Phase: phase},
		}
	}
	unmanagedDeployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: "other-portal", Namespace: namespace, Labels: map[string]string{"app": "other-portal"}}}
	objects := []client.Object{
		unmanagedDeployment,
		newRun("completed-run", idleRepo, v1alpha1.RunPhaseCompleted),
		newRun("pending-run", pendingRepo, v1alpha1.RunPhasePending),
		newRun("running-run", runningRepo, v1alpha1.RunPhaseRunning),
	}
	readyCache := map[repoRegistryCacheKey]struct{}{}
	for _, repoKey := range []string{idleRepo, racingRepo, pendingRepo, runningRepo} {
		objects = append(objects, registryportal.RenderDeployment(repoKey, namespace))
		readyCache[repoRegistryCacheKey{namespace: namespace, repoKey: repoKey, storageSize: registryportal.DefaultStorageSize}] = struct{}{}
	}
	kubeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).WithStatusSubresource(&v1alpha1.Run{}, &appsv1.Deployment{}).WithObjects(objects...).Build()

	fixedNow := time.Date(2026, 12, 25, 18, 30, 0, 0, time.UTC)
	reconciler := &RunReconciler{
		Client: kubeClient,
		Now:    func() time.Time { return fixedNow },
		Config: ClusterConfig{ServicePortal: ServicePortalOptions{CachingServicePortalOptions: CachingServicePortalOptions{
			RegistryServicePortalEnabled:     true,
			RegistryServicePortalStorageSize: registryportal.DefaultStorageSize,
			RegistryServicePortalGCInterval:  DefaultRegistryServicePortalGCInterval,
			ServicePortalsNamespace:          namespace,
		}}},
		readyRepoRegistries: readyCache,
	}

	prunedURLs := map[string]bool{}
	var capturedOptions registryportal.PruneOptions
	runnable := &RegistryGCRunnable{
		Reconciler: reconciler,
		PruneRegistry: func(ctx context.Context, registryURL string, options registryportal.PruneOptions) (registryportal.PruneSummary, error) {
			prunedURLs[registryURL], capturedOptions = true, options
			if registryURL == registryportal.BackendURL(racingRepo, namespace) {
				if err := kubeClient.Create(ctx, newRun("mid-prune-run", racingRepo, v1alpha1.RunPhasePending)); err != nil {
					return registryportal.PruneSummary{}, err
				}
			}
			return registryportal.PruneSummary{RepositoriesScanned: 1, TagsScanned: 5, ManifestsDeleted: 2}, nil
		},
	}
	if !runnable.NeedLeaderElection() {
		t.Fatalf("expected NeedLeaderElection() = true")
	}
	if err := runnable.RunOnce(t.Context()); err != nil {
		t.Fatalf("RunOnce failed: %v", err)
	}
	if len(prunedURLs) != 2 || !prunedURLs[registryportal.BackendURL(idleRepo, namespace)] || !prunedURLs[registryportal.BackendURL(racingRepo, namespace)] {
		t.Fatalf("prunedURLs = %v, want only idle and racing repos", prunedURLs)
	}
	if capturedOptions.KeepRecent != DefaultRegistryServicePortalPruneKeepRecent || capturedOptions.MaxAge != DefaultRegistryServicePortalPruneMaxAge {
		t.Errorf("prune options = (%d, %s), want (%d, %s)", capturedOptions.KeepRecent, capturedOptions.MaxAge, DefaultRegistryServicePortalPruneKeepRecent, DefaultRegistryServicePortalPruneMaxAge)
	}

	for name, wantAnnotation := range map[string]string{
		registryportal.ServiceName(idleRepo):    fixedNow.Format(time.RFC3339),
		registryportal.ServiceName(racingRepo):  "",
		registryportal.ServiceName(pendingRepo): "",
		registryportal.ServiceName(runningRepo): "",
		unmanagedDeployment.Name:                "",
	} {
		var deployment appsv1.Deployment
		if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: namespace, Name: name}, &deployment); err != nil {
			t.Fatalf("get Deployment %s: %v", name, err)
		}
		if got := deployment.Spec.Template.Annotations[registryportal.LastGCAtAnnotation]; got != wantAnnotation {
			t.Errorf("Deployment %s LastGCAtAnnotation = %q, want %q", name, got, wantAnnotation)
		}
	}
	for repoKey, wantCached := range map[string]bool{idleRepo: false, racingRepo: true, pendingRepo: true, runningRepo: true} {
		_, cached := reconciler.readyRepoRegistries[repoRegistryCacheKey{namespace: namespace, repoKey: repoKey, storageSize: registryportal.DefaultStorageSize}]
		if cached != wantCached {
			t.Errorf("readyRepoRegistries[%q] = %v, want %v", repoKey, cached, wantCached)
		}
	}

	clear(prunedURLs)
	disabledConfig := reconciler.Config
	disabledConfig.ServicePortal.RegistryServicePortalGCInterval = 0
	reconciler.UpdateConfig(disabledConfig)
	if err := runnable.RunOnce(t.Context()); err != nil || len(prunedURLs) != 0 {
		t.Errorf("interval=0: err=%v prunedURLs=%v, want nil and empty", err, prunedURLs)
	}
}
