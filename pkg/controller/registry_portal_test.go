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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestReconcileConfiguredRepoRegistries(t *testing.T) {
	scheme := setupScheme(t)
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	cfg := ClusterConfig{
		Repositories: []consumer.RepoConfig{
			{
				Name: "gke-labs/eval-runner",
				Ref:  forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
			},
			{
				Name: "gke-labs/kube-agents",
				Ref:  forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"},
			},
		},
		ServicePortal: ServicePortalOptions{
			RegistryServicePortalEnabled: false,
			ServicePortalsNamespace:      "custom-portals",
		},
	}

	// Disabled: must create zero resources.
	if err := ReconcileConfiguredRepoRegistries(t.Context(), kubeClient, cfg, "example.com/eval-runner:v1", logr.Discard()); err != nil {
		t.Fatalf("disabled ReconcileConfiguredRepoRegistries failed: %v", err)
	}
	var deployList appsv1.DeploymentList
	if err := kubeClient.List(t.Context(), &deployList); err != nil {
		t.Fatalf("list deployments: %v", err)
	}
	if len(deployList.Items) != 0 {
		t.Fatalf("expected 0 deployments when disabled, got %d", len(deployList.Items))
	}

	// Enabled: creates separate PVC, Deployment, and Service per configured repository.
	cfg.ServicePortal.RegistryServicePortalEnabled = true
	if err := ReconcileConfiguredRepoRegistries(t.Context(), kubeClient, cfg, "example.com/eval-runner:v1", logr.Discard()); err != nil {
		t.Fatalf("enabled ReconcileConfiguredRepoRegistries failed: %v", err)
	}

	for _, repo := range cfg.Repositories {
		repoKey := registryportal.RepoKeyForRepoRef(repo.Ref)
		key := types.NamespacedName{Namespace: "custom-portals", Name: registryportal.ServiceName(repoKey)}

		var pvc corev1.PersistentVolumeClaim
		if err := kubeClient.Get(t.Context(), key, &pvc); err != nil {
			t.Errorf("expected PVC %s for %s: %v", key, repo.Name, err)
		}
		var deployment appsv1.Deployment
		if err := kubeClient.Get(t.Context(), key, &deployment); err != nil {
			t.Errorf("expected Deployment %s for %s: %v", key, repo.Name, err)
		} else if gotImage := deployment.Spec.Template.Spec.Containers[1].Image; gotImage != "example.com/eval-runner:v1" {
			t.Errorf("Deployment %s proxy image = %q, want example.com/eval-runner:v1", key, gotImage)
		}
		var service corev1.Service
		if err := kubeClient.Get(t.Context(), key, &service); err != nil {
			t.Errorf("expected Service %s for %s: %v", key, repo.Name, err)
		}
	}
}

func TestConfigReloader_TriggersRegistrySyncOnRepoAndRegistryChanges(t *testing.T) {
	initialCfg, err := Resolve(&corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyRegistryServicePortalEnabled: "true",
			configkeys.ConfigMapKeyRepositories:                 "- name: gke-labs/eval-runner",
		},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve initial config: %v", err)
	}

	syncCalls := 0
	var lastSynced ClusterConfig
	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: []options.ResolveOption{options.WithoutEnv()},
		Logger:         logr.Discard(),
		InitialConfig:  &initialCfg,
		RegistrySyncFunc: func(_ context.Context, cfg ClusterConfig) error {
			syncCalls++
			lastSynced = cfg
			return nil
		},
	})

	// Unrelated change must not trigger registry sync.
	if err := reloader.ReloadWait(t.Context(), &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyRegistryServicePortalEnabled: "true",
			configkeys.ConfigMapKeyRepositories:                 "- name: gke-labs/eval-runner",
			configkeys.ConfigMapKeyMaxParallelTasks:             "8",
		},
	}); err != nil {
		t.Fatalf("ReloadWait unrelated change: %v", err)
	}
	if syncCalls != 0 {
		t.Fatalf("expected 0 registry sync calls for unrelated change, got %d", syncCalls)
	}

	// Adding a second repository triggers registry sync.
	if err := reloader.ReloadWait(t.Context(), &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyRegistryServicePortalEnabled: "true",
			configkeys.ConfigMapKeyRepositories: `- name: gke-labs/eval-runner
- name: gke-labs/kube-agents`,
			configkeys.ConfigMapKeyMaxParallelTasks: "8",
		},
	}); err != nil {
		t.Fatalf("ReloadWait adding repo: %v", err)
	}
	if syncCalls != 1 {
		t.Fatalf("expected 1 registry sync call after adding repo, got %d", syncCalls)
	}
	if len(lastSynced.Repositories) != 2 {
		t.Fatalf("expected 2 repos in synced config, got %d", len(lastSynced.Repositories))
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
