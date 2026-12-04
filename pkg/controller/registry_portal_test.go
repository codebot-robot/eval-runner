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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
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
		Client:               kubeClient,
		Scheme:               scheme,
		SandboxNamespace:     "eval-runner-sandbox",
		ArtifactSink:         artifacts.NewInMemorySink(),
		RegistrySidecarImage: "example.com/eval-runner:v1",
		Config: ClusterConfig{
			MaxParallelTasks: 2,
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
			Tasks: []v1alpha1.TaskStatus{{ID: "docs", Phase: v1alpha1.TaskPhasePending}},
		},
	}
	if err := kubeClient.Create(t.Context(), plainRun); err != nil {
		t.Fatalf("create plainRun: %v", err)
	}
	reconciler.SetCachedManifest(plainRun.Namespace, plainRun.Name, &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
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
			Tasks: []v1alpha1.TaskStatus{{ID: "e2e", Phase: v1alpha1.TaskPhasePending}},
		},
	}
	if err := kubeClient.Create(t.Context(), kindRun); err != nil {
		t.Fatalf("create kindRun: %v", err)
	}
	reconciler.SetCachedManifest(kindRun.Namespace, kindRun.Name, &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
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
	if updatedKindRun.Status.Tasks[0].Phase != v1alpha1.TaskPhasePending {
		t.Fatalf("expected task to remain Pending while registry Deployment is unready, got %s", updatedKindRun.Status.Tasks[0].Phase)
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
	if updatedKindRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseRunning {
		t.Fatalf("expected task Running after registry Deployment ready, got %s", updatedKindRun.Status.Tasks[0].Phase)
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

	// Changing registry Service Portal config via UpdateConfig invalidates the cache.
	updatedConfig := reconciler.Config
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

func TestPrepareServicePortalBinding_IsolatesReposAndEnforcesPRReadOnly(t *testing.T) {
	reconciler := &RunReconciler{
		Config: ClusterConfig{
			ServicePortal: ServicePortalOptions{
				AllowedHosts:                 []string{"github.com"},
				RegistryServicePortalEnabled: true,
			},
		},
	}

	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{ID: "smoke", Image: "task:v1", Command: []string{"echo", "ok"}},
		},
	}
	taskSet := v1alpha1.ManifestTaskSet{
		Name:  "suite",
		Image: "task:v1",
	}

	repoABaseline := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-repo-a",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_repo-a",
				consumer.LabelBranch:     "main",
			},
		},
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/repo-a.git"}},
	}
	repoAPR := &v1alpha1.Run{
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
	repoBHost := registryportal.ServiceHost("gke-labs_repo-b", DefaultServicePortalsNamespace)
	repoAHost := registryportal.ServiceHost("gke-labs_repo-a", DefaultServicePortalsNamespace)

	baselineTaskPolicy, _, _, err := reconciler.prepareServicePortalBinding(t.Context(), repoABaseline, manifest, "smoke", reconciler.Config.ServicePortal)
	if err != nil {
		t.Fatalf("prepareServicePortalBinding baseline failed: %v", err)
	}
	if rule := baselineTaskPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); rule == nil || rule.GetHttps().GetEffects().GetBackendUrl() != "http://"+repoAHost+":5000" {
		t.Errorf("baseline task registry rule = %v, want BackendUrl http://%s:5000", rule, repoAHost)
	}
	if rule := baselineTaskPolicy.Match(portalsv1.ProtocolHTTPS, repoBHost, 443); rule != nil {
		t.Errorf("baseline repo A task policy must not allow repo B registry %s, got %v", repoBHost, rule)
	}

	prTaskPolicy, _, _, err := reconciler.prepareServicePortalBinding(t.Context(), repoAPR, manifest, "smoke", reconciler.Config.ServicePortal)
	if err != nil {
		t.Fatalf("prepareServicePortalBinding PR failed: %v", err)
	}
	if rule := prTaskPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); rule == nil || rule.GetHttps().GetEffects().GetBackendUrl() != "http://"+repoAHost+":5001" {
		t.Errorf("PR task registry rule = %v, want strict read-only BackendUrl http://%s:5001", rule, repoAHost)
	}
	if rule := prTaskPolicy.Match(portalsv1.ProtocolHTTPS, repoBHost, 443); rule != nil {
		t.Errorf("PR repo A task policy must not allow repo B registry %s, got %v", repoBHost, rule)
	}

	prTaskSetPolicy, _, _, err := reconciler.prepareServicePortalBindingForTaskSet(t.Context(), repoAPR, taskSet, nil, reconciler.Config.ServicePortal)
	if err != nil {
		t.Fatalf("prepareServicePortalBindingForTaskSet PR failed: %v", err)
	}
	if rule := prTaskSetPolicy.Match(portalsv1.ProtocolHTTPS, repoAHost, 443); rule == nil || rule.GetHttps().GetEffects().GetBackendUrl() != "http://"+repoAHost+":5001" {
		t.Errorf("PR taskSet registry rule = %v, want strict read-only BackendUrl http://%s:5001", rule, repoAHost)
	}
}
