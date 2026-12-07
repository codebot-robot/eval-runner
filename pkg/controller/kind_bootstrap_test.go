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
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestKindBootstrapConfigMapReconciliation_TaskSandbox(t *testing.T) {
	testCases := []struct {
		name               string
		kindCluster        bool
		servicePortal      bool
		wantBootstrapAsset bool
	}{
		{
			name:               "kind-cluster with service portal ensures bootstrap ConfigMap and wires sandbox",
			kindCluster:        true,
			servicePortal:      true,
			wantBootstrapAsset: true,
		},
		{
			name:               "kind-cluster without service portal skips bootstrap ConfigMap and mount",
			kindCluster:        true,
			servicePortal:      false,
			wantBootstrapAsset: false,
		},
		{
			name:               "non-kind sandbox with service portal skips bootstrap ConfigMap and mount",
			kindCluster:        false,
			servicePortal:      true,
			wantBootstrapAsset: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			resources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
			if testCase.kindCluster {
				resources = append(resources, v1alpha1.ManifestResource{Type: v1alpha1.ResourceTypeKindCluster})
			}

			manifest := &v1alpha1.Manifest{
				Evals: []v1alpha1.ManifestEval{
					{
						ID:        "kind-task",
						Image:     "kube-agents-eval:v1",
						Command:   []string{"./run.sh"},
						Resources: resources,
					},
				},
			}

			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "run-kind-bootstrap",
					Namespace:  "eval-runner",
					Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
				},
				Spec: v1alpha1.RunSpec{
					Repo: v1alpha1.RepoSpec{
						URL:    "https://github.com/example/repo.git",
						Commit: "abcdef1234567890",
					},
				},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Evals: []v1alpha1.EvalStatus{
						{
							ID:    "kind-task",
							Phase: v1alpha1.EvalPhasePending,
						},
					},
				},
			}

			kubeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&v1alpha1.Run{}).
				WithObjects(run).
				Build()

			reconciler := &RunReconciler{
				Client:              kubeClient,
				Scheme:              scheme,
				ControllerNamespace: "eval-runner",
				SandboxNamespace:    "custom-sandbox-ns",
			}
			if testCase.servicePortal {
				reconciler.ServicePortalClient = &fakeServicePortalClient{}
			}
			reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

			request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
			if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
				t.Fatalf("Reconcile failed: %v", err)
			}

			var bootstrapConfigMap corev1.ConfigMap
			configMapKey := types.NamespacedName{Namespace: "custom-sandbox-ns", Name: kindbootstrap.ConfigMapName}
			configMapError := kubeClient.Get(t.Context(), configMapKey, &bootstrapConfigMap)

			var createdSandbox sandboxv1beta1.Sandbox
			sandboxKey := types.NamespacedName{
				Namespace: "custom-sandbox-ns",
				Name:      discovery.EvalSandboxNameForRun(run.Name, "kind-task"),
			}
			if err := kubeClient.Get(t.Context(), sandboxKey, &createdSandbox); err != nil {
				t.Fatalf("expected task sandbox to be created: %v", err)
			}

			if testCase.wantBootstrapAsset {
				if configMapError != nil {
					t.Fatalf("expected %s ConfigMap to be created in sandbox namespace: %v", kindbootstrap.ConfigMapName, configMapError)
				}
				if bootstrapConfigMap.Data[kindbootstrap.KindConfigKey] != kindbootstrap.KindConfigYAML() ||
					bootstrapConfigMap.Data[kindbootstrap.ServicePortalCAPolicyKey] != kindbootstrap.ServicePortalCAPolicyYAML() ||
					bootstrapConfigMap.Data[kindbootstrap.TrustServicePortalScriptKey] != kindbootstrap.TrustServicePortalScript() {
					t.Errorf("unexpected bootstrap ConfigMap data: %+v", bootstrapConfigMap.Data)
				}
				assertSandboxHasKindBootstrap(t, &createdSandbox, true)
			} else {
				if !apierrors.IsNotFound(configMapError) {
					t.Errorf("expected %s ConfigMap to be absent, got err=%v", kindbootstrap.ConfigMapName, configMapError)
				}
				assertSandboxHasKindBootstrap(t, &createdSandbox, false)
			}
		})
	}
}

func TestKindBootstrapConfigMapReconciliation_PrebuildSandbox(t *testing.T) {
	testCases := []struct {
		name               string
		kindCluster        bool
		servicePortal      bool
		wantBootstrapAsset bool
	}{
		{
			name:               "kind-cluster prebuild with service portal ensures bootstrap ConfigMap and wires sandbox",
			kindCluster:        true,
			servicePortal:      true,
			wantBootstrapAsset: true,
		},
		{
			name:               "kind-cluster prebuild without service portal skips bootstrap ConfigMap and mount",
			kindCluster:        true,
			servicePortal:      false,
			wantBootstrapAsset: false,
		},
		{
			name:               "non-kind prebuild with service portal skips bootstrap ConfigMap and mount",
			kindCluster:        false,
			servicePortal:      true,
			wantBootstrapAsset: false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			resources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
			if testCase.kindCluster {
				resources = append(resources, v1alpha1.ManifestResource{Type: v1alpha1.ResourceTypeKindCluster})
			}

			manifest := &v1alpha1.Manifest{
				Prebuilds: map[string]v1alpha1.ManifestPrebuild{
					"kind-images": {
						Image:     "builder:v1",
						Command:   []string{"./build.sh"},
						Resources: resources,
					},
				},
				Evals: []v1alpha1.ManifestEval{
					{
						ID:       "task-1",
						Image:    "kube-agents-eval:v1",
						Command:  []string{"./run.sh"},
						Prebuild: "kind-images",
						Resources: []v1alpha1.ManifestResource{
							{Type: v1alpha1.ResourceTypeSandbox},
						},
					},
				},
			}

			run := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{
					Name:       "run-prebuild-kind-bootstrap",
					Namespace:  "eval-runner",
					Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
				},
				Spec: v1alpha1.RunSpec{
					Repo: v1alpha1.RepoSpec{
						URL:    "https://github.com/example/repo.git",
						Commit: "abcdef1234567890",
					},
				},
				Status: v1alpha1.RunStatus{
					Phase: v1alpha1.RunPhaseRunning,
					Prebuilds: []v1alpha1.PrebuildStatus{
						{
							Name:  "kind-images",
							Phase: v1alpha1.PrebuildPhasePending,
						},
					},
					Evals: []v1alpha1.EvalStatus{
						{
							ID:    "task-1",
							Phase: v1alpha1.EvalPhasePending,
						},
					},
				},
			}

			kubeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithStatusSubresource(&v1alpha1.Run{}).
				WithObjects(run).
				Build()

			reconciler := &RunReconciler{
				Client:              kubeClient,
				Scheme:              scheme,
				ControllerNamespace: "eval-runner",
				SandboxNamespace:    "custom-sandbox-ns",
			}
			if testCase.servicePortal {
				reconciler.ServicePortalClient = &fakeServicePortalClient{}
			}
			reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

			request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
			if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
				t.Fatalf("Reconcile failed: %v", err)
			}

			var bootstrapConfigMap corev1.ConfigMap
			configMapKey := types.NamespacedName{Namespace: "custom-sandbox-ns", Name: kindbootstrap.ConfigMapName}
			configMapError := kubeClient.Get(t.Context(), configMapKey, &bootstrapConfigMap)

			var createdSandbox sandboxv1beta1.Sandbox
			sandboxKey := types.NamespacedName{
				Namespace: "custom-sandbox-ns",
				Name:      discovery.PrebuildSandboxNameForRun(run.Name, "kind-images"),
			}
			if err := kubeClient.Get(t.Context(), sandboxKey, &createdSandbox); err != nil {
				t.Fatalf("expected prebuild sandbox to be created: %v", err)
			}

			if testCase.wantBootstrapAsset {
				if configMapError != nil {
					t.Fatalf("expected %s ConfigMap to be created in sandbox namespace: %v", kindbootstrap.ConfigMapName, configMapError)
				}
				assertSandboxHasKindBootstrap(t, &createdSandbox, true)
			} else {
				if !apierrors.IsNotFound(configMapError) {
					t.Errorf("expected %s ConfigMap to be absent, got err=%v", kindbootstrap.ConfigMapName, configMapError)
				}
				assertSandboxHasKindBootstrap(t, &createdSandbox, false)
			}
		})
	}
}

func assertSandboxHasKindBootstrap(t *testing.T, sandbox *sandboxv1beta1.Sandbox, want bool) {
	t.Helper()
	podSpec := sandbox.Spec.PodTemplate.Spec
	taskContainer := podSpec.Containers[0]

	environmentVariables := make(map[string]string, len(taskContainer.Env))
	for _, environmentVariable := range taskContainer.Env {
		environmentVariables[environmentVariable.Name] = environmentVariable.Value
	}

	hasMount := false
	for _, mount := range taskContainer.VolumeMounts {
		if mount.Name == kindbootstrap.VolumeName && mount.MountPath == kindbootstrap.MountPath && mount.ReadOnly {
			hasMount = true
		}
	}

	hasVolume := false
	for _, volume := range podSpec.Volumes {
		if volume.Name == kindbootstrap.VolumeName && volume.ConfigMap != nil && volume.ConfigMap.Name == kindbootstrap.ConfigMapName {
			hasVolume = true
		}
	}

	if want {
		if !hasMount {
			t.Errorf("expected read-only mount %s at %s on task container", kindbootstrap.VolumeName, kindbootstrap.MountPath)
		}
		if !hasVolume {
			t.Errorf("expected ConfigMap volume %s referencing %s", kindbootstrap.VolumeName, kindbootstrap.ConfigMapName)
		}
		for _, expectedVariable := range kindbootstrap.EnvironmentVariables() {
			if got := environmentVariables[expectedVariable.Name]; got != expectedVariable.Value {
				t.Errorf("task env %s = %q, want %q", expectedVariable.Name, got, expectedVariable.Value)
			}
		}
	} else {
		if hasMount {
			t.Errorf("did not expect mount %s on task container", kindbootstrap.VolumeName)
		}
		if hasVolume {
			t.Errorf("did not expect ConfigMap volume %s on pod", kindbootstrap.VolumeName)
		}
		for _, unexpectedVariable := range kindbootstrap.EnvironmentVariables() {
			if _, exists := environmentVariables[unexpectedVariable.Name]; exists {
				t.Errorf("did not expect task env %s", unexpectedVariable.Name)
			}
		}
	}
}
