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
	"encoding/json"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
)

func markRepoRegistryReady(t *testing.T, kubeClient client.Client, run *v1alpha1.Run, namespace string) {
	t.Helper()
	deploymentName := registryportal.ServiceName(buildkitcache.RepoKey(run))
	var deployment appsv1.Deployment
	key := types.NamespacedName{Namespace: namespace, Name: deploymentName}
	if err := kubeClient.Get(t.Context(), key, &deployment); err != nil {
		t.Fatalf("get repo registry deployment %s: %v", key, err)
	}
	deployment.Status.ReadyReplicas = 1
	deployment.Status.AvailableReplicas = 1
	if err := kubeClient.Status().Update(t.Context(), &deployment); err != nil {
		t.Fatalf("mark repo registry deployment ready: %v", err)
	}
}

func envMapForContainer(container corev1.Container) map[string]string {
	environment := make(map[string]string, len(container.Env))
	for _, envVar := range container.Env {
		environment[envVar.Name] = envVar.Value
	}
	return environment
}

func TestManifestImages_SynthesizesDockerPrebuildGatesEvalsAndRewritesReferences(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{
			{
				Name: "support-agent-env:v12",
				ManifestImageBuild: v1alpha1.ManifestImageBuild{
					Context:        "hack/env",
					Dockerfile:     "hack/env/Dockerfile",
					Target:         "runtime",
					BuildArgs:      map[string]string{"PY_VERSION": "3.12"},
					TimeoutSeconds: 600,
				},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "eval-a",
				Spec:      "eval.py@a",
				Image:     "support-agent-env:v12",
				Command:   []string{"run-eval", "a"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:        "eval-b",
				Spec:      "eval.py@b",
				Image:     "base-runner:v1",
				Images:    []string{"support-agent-env:v12"},
				Command:   []string{"run-eval", "b"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-manifest-image", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-abc1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	servicePortalOptions := ServicePortalOptions{
		RegistryServicePortalEnabled: true,
		ServicePortalsNamespace:      registryportal.DefaultNamespace,
	}
	registryHost := servicePortalOptions.RegistryServicePortalHostForRun(run)
	pullRegistryPrefix := servicePortalOptions.RegistryPullProxyPrefixForRun(run)
	wantResolvedImage := resolvedManifestImageReference(registryHost, run, "support-agent-env:v12")
	wantPullImage := resolvedManifestImageReference(pullRegistryPrefix, run, "support-agent-env:v12")
	wantPrebuildName := syntheticImagePrebuildName("support-agent-env:v12")

	pollState := sandboxclient.AsyncTaskRunning
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: pollState, ExitCode: 0}, nil
		},
	}

	servicePortalClient := &fakeServicePortalClient{}
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		InstanceID:          "controller-1",
		SandboxNamespace:    "eval-runner-sandbox",
		SandboxClient:       fakeSandboxClient,
		ServicePortalClient: servicePortalClient,
		ArtifactSink:        sink,
		Now:                 func() time.Time { return now },
		Config: ClusterConfig{
			PollProgressInterval: 5 * time.Second,
			ServicePortal:        servicePortalOptions,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: initializes synthetic Prebuild in Run.Status.Prebuilds, lazily provisions per-repo registry.
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	markRepoRegistryReady(t, kubeClient, run, registryportal.DefaultNamespace)

	// Turn 2: creates 1 prebuild sandbox with docker DinD sidecar (not kind node selector) and gates evals.
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 1 {
		t.Fatalf("expected 1 synthetic prebuild sandbox, got %d", len(prebuildSandboxes.Items))
	}
	prebuildSandbox := prebuildSandboxes.Items[0]
	if prebuildSandbox.Annotations[discovery.AnnotationPrebuildName] != wantPrebuildName {
		t.Errorf("AnnotationPrebuildName = %q, want %q", prebuildSandbox.Annotations[discovery.AnnotationPrebuildName], wantPrebuildName)
	}
	if len(prebuildSandbox.Spec.PodTemplate.Spec.Containers) != 2 {
		t.Fatalf("expected main + dind sidecar containers, got %d", len(prebuildSandbox.Spec.PodTemplate.Spec.Containers))
	}
	if prebuildSandbox.Spec.PodTemplate.Spec.NodeSelector[discovery.KindNodeSelectorLabel] != "true" {
		t.Errorf("docker image prebuild NodeSelector = %v, want %s=true", prebuildSandbox.Spec.PodTemplate.Spec.NodeSelector, discovery.KindNodeSelectorLabel)
	}
	wantDinDTolerations := []corev1.Toleration{{
		Key:      discovery.KindNodeSelectorLabel,
		Operator: corev1.TolerationOpEqual,
		Value:    "true",
		Effect:   corev1.TaintEffectNoSchedule,
	}}
	if !reflect.DeepEqual(prebuildSandbox.Spec.PodTemplate.Spec.Tolerations, wantDinDTolerations) {
		t.Errorf("docker image prebuild Tolerations = %+v, want %+v", prebuildSandbox.Spec.PodTemplate.Spec.Tolerations, wantDinDTolerations)
	}
	prebuildEnv := envMapForContainer(prebuildSandbox.Spec.PodTemplate.Spec.Containers[0])
	if prebuildEnv[discovery.EvalImageRegistryEnvironmentVariable] != registryHost {
		t.Errorf("EVAL_IMAGE_REGISTRY = %q, want %q", prebuildEnv[discovery.EvalImageRegistryEnvironmentVariable], registryHost)
	}
	if prebuildEnv[buildkitcache.EvalBuildKitCacheModeEnvironmentVariable] != string(buildkitcache.ModeReadWrite) {
		t.Errorf("EVAL_BUILDKIT_CACHE_MODE = %q, want %q", prebuildEnv[buildkitcache.EvalBuildKitCacheModeEnvironmentVariable], buildkitcache.ModeReadWrite)
	}

	var evalSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &evalSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list eval sandboxes: %v", err)
	}
	if len(evalSandboxes.Items) != 0 {
		t.Fatalf("expected 0 eval sandboxes while image prebuild is running, got %d", len(evalSandboxes.Items))
	}

	createReadySandboxPodWithNode(t, kubeClient, prebuildSandbox.Name, "prebuild-pod-uid-1", "node-1", "10.244.0.30")

	// Turn 3: binds service portal policy and starts async docker buildx command.
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}
	startCall := fakeSandboxClient.StartAsyncCalls[0]
	if startCall.Config.Cwd != "repo" {
		t.Errorf("StartAsync Cwd = %q, want repo", startCall.Config.Cwd)
	}
	if !slices.Contains(startCall.Config.Command, wantResolvedImage) {
		t.Errorf("expected buildx command argv to include target image %q, got %v", wantResolvedImage, startCall.Config.Command)
	}

	// Turn 4: complete synthetic prebuild -> persists marker, cleans up prebuild sandbox, launches both evals with rewritten image + EVAL_IMAGES.
	pollState = sandboxclient.AsyncTaskCompleted
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), request.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted || updatedRun.Status.Prebuilds[0].Name != wantPrebuildName {
		t.Fatalf("unexpected Prebuilds status: %+v", updatedRun.Status.Prebuilds)
	}

	markerTarget := artifacts.PrebuildMarkerTarget(sink, run.Spec.Repo.Commit, wantPrebuildName)
	if _, err := sink.Load(t.Context(), markerTarget); err != nil {
		t.Fatalf("expected prebuild completion marker at %s: %v", markerTarget, err)
	}

	if err := kubeClient.List(t.Context(), &evalSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list eval sandboxes after completion: %v", err)
	}
	if len(evalSandboxes.Items) != 2 {
		t.Fatalf("expected 2 eval sandboxes after image prebuild completed, got %d", len(evalSandboxes.Items))
	}
	byEvalID := make(map[string]sandboxv1beta1.Sandbox, 2)
	for _, sandbox := range evalSandboxes.Items {
		byEvalID[sandbox.Annotations[discovery.AnnotationEvalID]] = sandbox
	}

	sandboxA := byEvalID["eval-a"]
	if sandboxA.Spec.PodTemplate.Spec.Containers[0].Image != wantPullImage {
		t.Errorf("eval-a image = %q, want pull-proxy %q", sandboxA.Spec.PodTemplate.Spec.Containers[0].Image, wantPullImage)
	}
	envA := envMapForContainer(sandboxA.Spec.PodTemplate.Spec.Containers[0])
	var decodedA map[string]string
	if err := json.Unmarshal([]byte(envA[discovery.EvalImagesEnvironmentVariable]), &decodedA); err != nil {
		t.Fatalf("unmarshal eval-a EVAL_IMAGES: %v", err)
	}
	if decodedA["support-agent-env:v12"] != wantResolvedImage {
		t.Errorf("eval-a EVAL_IMAGES = %+v, want %q", decodedA, wantResolvedImage)
	}

	sandboxB := byEvalID["eval-b"]
	if sandboxB.Spec.PodTemplate.Spec.Containers[0].Image != "base-runner:v1" {
		t.Errorf("eval-b image = %q, want base-runner:v1", sandboxB.Spec.PodTemplate.Spec.Containers[0].Image)
	}
	envB := envMapForContainer(sandboxB.Spec.PodTemplate.Spec.Containers[0])
	var decodedB map[string]string
	if err := json.Unmarshal([]byte(envB[discovery.EvalImagesEnvironmentVariable]), &decodedB); err != nil {
		t.Fatalf("unmarshal eval-b EVAL_IMAGES: %v", err)
	}
	if decodedB["support-agent-env:v12"] != wantResolvedImage {
		t.Errorf("eval-b EVAL_IMAGES = %+v, want %q", decodedB, wantResolvedImage)
	}

	// Custom prebuild and warm evalSet container images also rewrite to the 127.0.0.1 pull proxy,
	// while EVAL_IMAGES inside the sandbox stays on the in-cluster Service Portal host.
	manifestWithPrebuildAndSet := manifest.DeepCopy()
	manifestWithPrebuildAndSet.Prebuilds = map[string]v1alpha1.ManifestPrebuild{
		"custom-step": {
			Image:     "support-agent-env:v12",
			Command:   []string{"echo", "custom"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		},
	}
	manifestWithPrebuildAndSet.EvalSets = []v1alpha1.ManifestEvalSet{
		{
			Name:      "pooled-suite",
			Image:     "support-agent-env:v12",
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Evals:     []v1alpha1.ManifestEval{{ID: "suite/one", Command: []string{"echo"}}},
		},
	}
	customPrebuildSpec, isSynthetic, err := reconciler.resolvePrebuildSpec(run, manifestWithPrebuildAndSet, "custom-step")
	if err != nil || isSynthetic || customPrebuildSpec.Image != wantPullImage {
		t.Errorf("custom prebuild resolve = (%q, synthetic=%v, err=%v), want pull-proxy %q", customPrebuildSpec.Image, isSynthetic, err, wantPullImage)
	}
	evalSetImage, evalSetNamed := reconciler.resolveEvalSetSandboxImages(
		run,
		[]v1alpha1.EvalStatus{{ID: "suite/one", Phase: v1alpha1.EvalPhasePending}},
		buildEvalSetPlan(manifestWithPrebuildAndSet),
		manifestWithPrebuildAndSet.EvalSets[0],
	)
	if evalSetImage != wantPullImage || evalSetNamed["support-agent-env:v12"] != wantResolvedImage {
		t.Errorf("evalSet images = (%q, %+v), want (%q, %q)", evalSetImage, evalSetNamed, wantPullImage, wantResolvedImage)
	}
}

func TestManifestImages_ExternalRegistrySkipsInClusterRegistryAndReusesCommitMarker(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{
			{Name: "support-agent-env:v12", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "hack/env"}},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "eval-a",
				Spec:      "eval.py@a",
				Image:     "support-agent-env:v12",
				Command:   []string{"run-eval"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-external-registry", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-cached123"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	externalRegistry := "us-central1-docker.pkg.dev/my-proj/eval-images"
	prebuildName := syntheticImagePrebuildName("support-agent-env:v12")
	wantResolvedImage := resolvedManifestImageReference(externalRegistry, run, "support-agent-env:v12")

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	markerBytes, err := json.Marshal(artifacts.PrebuildCompletionMarker{
		Commit:       run.Spec.Repo.Commit,
		PrebuildName: prebuildName,
		CompletedAt:  now.Add(-time.Hour),
	})
	if err != nil {
		t.Fatalf("marshal marker: %v", err)
	}
	if _, err := artifacts.StorePrebuildMarker(t.Context(), sink, run.Spec.Repo.Commit, prebuildName, markerBytes); err != nil {
		t.Fatalf("store marker: %v", err)
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
		Config: ClusterConfig{
			ImageRegistry: externalRegistry,
			ServicePortal: ServicePortalOptions{
				RegistryServicePortalEnabled: true,
				ServicePortalsNamespace:      registryportal.DefaultNamespace,
			},
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("reconcile error: %v", err)
	}

	// External imageRegistry must not provision an in-cluster per-repo registry Deployment.
	var deployments appsv1.DeploymentList
	if err := kubeClient.List(t.Context(), &deployments, client.InNamespace(registryportal.DefaultNamespace)); err != nil {
		t.Fatalf("list deployments: %v", err)
	}
	if len(deployments.Items) != 0 {
		t.Errorf("expected 0 in-cluster registry deployments with external imageRegistry, got %d", len(deployments.Items))
	}

	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 0 {
		t.Fatalf("expected 0 prebuild sandboxes on commit marker hit, got %d", len(prebuildSandboxes.Items))
	}

	var evalSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &evalSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list eval sandboxes: %v", err)
	}
	if len(evalSandboxes.Items) != 1 {
		t.Fatalf("expected 1 eval sandbox launched immediately on cache hit, got %d", len(evalSandboxes.Items))
	}
	if evalSandboxes.Items[0].Spec.PodTemplate.Spec.Containers[0].Image != wantResolvedImage {
		t.Errorf("eval sandbox image = %q, want %q", evalSandboxes.Items[0].Spec.PodTemplate.Spec.Containers[0].Image, wantResolvedImage)
	}
}

func TestManifestImages_FailureIsolationAndMissingRegistry(t *testing.T) {
	t.Run("build failure fails dependent eval and preserves independent eval", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			Images: []v1alpha1.ManifestImage{{Name: "broken-env:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "hack/broken"}}},
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "eval-dependent",
					Spec:      "eval.py@dep",
					Image:     "broken-env:v1",
					Command:   []string{"run-eval"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				},
				{
					ID:        "eval-independent",
					Spec:      "eval.py@indep",
					Image:     "prebuilt:v1",
					Command:   []string{"run-eval"},
					Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				},
			},
		}

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-image-fail", Namespace: "eval-runner"},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-fail123"},
				Model: "mockllm/model",
			},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		fakeSandboxClient := &sandboxclient.FakeClient{
			PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{
					State:    sandboxclient.AsyncTaskCompleted,
					ExitCode: 1,
					Stdout:   "ERROR: failed to solve: missing base image",
				}, nil
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeSandboxClient,
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
			Config:           ClusterConfig{ImageRegistry: "registry.example.com/evals"},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		sandboxName := discovery.PrebuildSandboxNameForRun(run.Name, syntheticImagePrebuildName("broken-env:v1"))
		createReadySandboxPodWithNode(t, kubeClient, sandboxName, "fail-pod-uid", "node-1", "10.244.0.31")

		if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}

		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), request.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
			t.Fatalf("expected Failed synthetic prebuild, got %+v", updatedRun.Status.Prebuilds)
		}
		if !strings.Contains(updatedRun.Status.Prebuilds[0].Message, "failed to solve: missing base image") {
			t.Errorf("unexpected failure message: %q", updatedRun.Status.Prebuilds[0].Message)
		}

		evalByID := make(map[string]v1alpha1.EvalStatus)
		for _, evalStatus := range updatedRun.Status.Evals {
			evalByID[evalStatus.ID] = evalStatus
		}
		if evalByID["eval-dependent"].Phase != v1alpha1.EvalPhaseFailed {
			t.Errorf("eval-dependent phase = %q, want Failed", evalByID["eval-dependent"].Phase)
		}
		if evalByID["eval-independent"].Phase != v1alpha1.EvalPhaseRunning {
			t.Errorf("eval-independent phase = %q, want Running", evalByID["eval-independent"].Phase)
		}
	})

	t.Run("missing registry fails cleanly", func(t *testing.T) {
		scheme := setupScheme(t)
		now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

		manifest := &v1alpha1.Manifest{
			Images: []v1alpha1.ManifestImage{{Name: "env:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "hack/env"}}},
			Evals: []v1alpha1.ManifestEval{{
				ID:        "eval-a",
				Spec:      "eval.py@a",
				Image:     "env:v1",
				Command:   []string{"run-eval"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-no-registry", Namespace: "eval-runner"},
			Spec: v1alpha1.RunSpec{
				Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-noreg"},
				Model: "mockllm/model",
			},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			InstanceID:       "controller-1",
			SandboxNamespace: "eval-runner-sandbox",
			ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			Now:              func() time.Time { return now },
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("reconcile error: %v", err)
		}

		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), request.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("get run: %v", err)
		}
		if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseFailed {
			t.Fatalf("expected Failed synthetic prebuild, got %+v", updatedRun.Status.Prebuilds)
		}
		if !strings.Contains(updatedRun.Status.Prebuilds[0].Message, "no image registry configured") {
			t.Errorf("unexpected error message: %q", updatedRun.Status.Prebuilds[0].Message)
		}
		if len(updatedRun.Status.Evals) != 1 || updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
			t.Errorf("expected dependent eval to fail, got %+v", updatedRun.Status.Evals)
		}
	})
}

func TestManifestImages_GatesEvalSetOnAllActiveImagesRewritesPrebuildAndAvoidsSlotStarvation(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	manifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{
			{Name: "env:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "hack/env"}},
			{Name: "sidecar:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "hack/sidecar"}},
		},
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"prep": {
				Image:   "env:v1",
				Command: []string{"./prep.sh"},
			},
		},
		EvalSets: []v1alpha1.ManifestEvalSet{
			{
				Name:      "suite-a",
				Image:     "env:v1",
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Evals: []v1alpha1.ManifestEval{
					{ID: "suite-a/eval-1", Spec: "eval.py@e1", Command: []string{"run-eval", "1"}},
					{ID: "suite-a/eval-2", Spec: "eval.py@e2", Images: []string{"sidecar:v1"}, Command: []string{"run-eval", "2"}},
				},
			},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:        "standalone-prep",
				Spec:      "eval.py@sp",
				Image:     "base:v1",
				Prebuild:  "prep",
				Command:   []string{"run-eval"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}
	if err := discovery.ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-gate-evalset", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-set1234"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	registry := "registry.internal.example/evals"
	envResolved := resolvedManifestImageReference(registry, run, "env:v1")
	sidecarResolved := resolvedManifestImageReference(registry, run, "sidecar:v1")
	envPrebuildName := syntheticImagePrebuildName("env:v1")
	sidecarPrebuildName := syntheticImagePrebuildName("sidecar:v1")

	sidecarState := sandboxclient.AsyncTaskRunning
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if executionID == prebuildExecutionID(run.Name, sidecarPrebuildName) {
				return &sandboxclient.AsyncTaskStatus{State: sidecarState, ExitCode: 0}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config:           ClusterConfig{ImageRegistry: registry},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Verify Service Portal egress policy allows configured external imageRegistry host.
	policy := reconciler.servicePortalPolicyForPrebuild(run)
	if policy.Match(portalsv1.ProtocolHTTPS, "registry.internal.example", 443) == nil {
		t.Errorf("expected configured imageRegistry host to be allowed in prebuild Service Portal policy")
	}

	// Turn 1: creates 2 synthetic image prebuild sandboxes; user prebuild "prep" stays gated on env:v1.
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	var prebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &prebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list prebuild sandboxes: %v", err)
	}
	if len(prebuildSandboxes.Items) != 2 {
		t.Fatalf("expected 2 synthetic image prebuild sandboxes (user prebuild gated), got %d", len(prebuildSandboxes.Items))
	}

	createReadySandboxPodWithNode(t, kubeClient, discovery.PrebuildSandboxNameForRun(run.Name, envPrebuildName), "uid-env", "node-1", "10.244.1.1")
	createReadySandboxPodWithNode(t, kubeClient, discovery.PrebuildSandboxNameForRun(run.Name, sidecarPrebuildName), "uid-sidecar", "node-1", "10.244.1.2")

	// Turn 2: starts both synthetic image builds.
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}

	// Turn 3: env:v1 completes while sidecar:v1 is still running.
	// Turn 4: user prebuild "prep" starts with rewritten envResolved, while suite-a warm sandbox stays gated on sidecar:v1!
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var prepSandbox sandboxv1beta1.Sandbox
	prepKey := types.NamespacedName{Namespace: "eval-runner-sandbox", Name: discovery.PrebuildSandboxNameForRun(run.Name, "prep")}
	if err := kubeClient.Get(t.Context(), prepKey, &prepSandbox); err != nil {
		t.Fatalf("expected user prebuild sandbox %s once env:v1 completed: %v", prepKey, err)
	}
	if prepSandbox.Spec.PodTemplate.Spec.Containers[0].Image != envResolved {
		t.Errorf("user prebuild image = %q, want rewritten %q", prepSandbox.Spec.PodTemplate.Spec.Containers[0].Image, envResolved)
	}

	var evalSetSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &evalSetSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleEvalSet,
	}); err != nil {
		t.Fatalf("list evalSet sandboxes while sidecar still building: %v", err)
	}
	if len(evalSetSandboxes.Items) != 0 {
		t.Fatalf("expected 0 warm evalSet sandboxes while suite-a/eval-2 image sidecar:v1 is still running, got %d", len(evalSetSandboxes.Items))
	}

	// Turn 5: sidecar:v1 completes -> warm evalSet sandboxes boot with BOTH env:v1 and sidecar:v1 in EVAL_IMAGES!
	sidecarState = sandboxclient.AsyncTaskCompleted
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 5 error: %v", err)
	}

	if err := kubeClient.List(t.Context(), &evalSetSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleEvalSet,
	}); err != nil {
		t.Fatalf("list evalSet sandboxes after all images completed: %v", err)
	}
	if len(evalSetSandboxes.Items) == 0 {
		t.Fatalf("expected warm evalSet sandboxes after all suite images completed, got 0")
	}
	for _, warmSandbox := range evalSetSandboxes.Items {
		warmContainer := warmSandbox.Spec.PodTemplate.Spec.Containers[0]
		if warmContainer.Image != envResolved {
			t.Errorf("warm evalSet container image = %q, want rewritten %q", warmContainer.Image, envResolved)
		}
		warmEnv := envMapForContainer(warmContainer)
		var warmImages map[string]string
		if err := json.Unmarshal([]byte(warmEnv[discovery.EvalImagesEnvironmentVariable]), &warmImages); err != nil {
			t.Fatalf("unmarshal warm EVAL_IMAGES: %v", err)
		}
		if warmImages["env:v1"] != envResolved || warmImages["sidecar:v1"] != sidecarResolved {
			t.Errorf("unexpected warm EVAL_IMAGES: %+v", warmImages)
		}
	}

	// Also verify blocked standalone eval waiting on a synthetic image prebuild does not starve a ready evalSet.
	slotManifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{{Name: "slow-env:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "hack/slow"}}},
		EvalSets: []v1alpha1.ManifestEvalSet{{
			Name:      "ready-suite",
			Image:     "prebuilt:v1",
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Evals: []v1alpha1.ManifestEval{
				{ID: "ready-suite/e1", Spec: "eval.py@e1", Command: []string{"run-eval"}},
				{ID: "ready-suite/e2", Spec: "eval.py@e2", Command: []string{"run-eval"}},
			},
		}},
		Evals: []v1alpha1.ManifestEval{{
			ID:        "blocked-standalone",
			Spec:      "eval.py@blocked",
			Image:     "slow-env:v1",
			Command:   []string{"run-eval"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
		}},
	}
	if err := discovery.ValidateManifest(slotManifest); err != nil {
		t.Fatalf("ValidateManifest(slotManifest): %v", err)
	}
	slotRun := &v1alpha1.Run{
		Status: v1alpha1.RunStatus{
			Prebuilds: []v1alpha1.PrebuildStatus{{Name: syntheticImagePrebuildName("slow-env:v1"), Phase: v1alpha1.PrebuildPhaseRunning}},
			Evals: []v1alpha1.EvalStatus{
				{ID: "blocked-standalone", Phase: v1alpha1.EvalPhasePending},
				{ID: "ready-suite/e1", Phase: v1alpha1.EvalPhasePending},
				{ID: "ready-suite/e2", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}
	allocations := reconciler.planSlotAllocations(slotRun, buildEvalSetPlan(slotManifest), fullEvalSlotBudget(2), nil, nil)
	if allocations.standaloneSlots != 0 || len(allocations.taskSetBootOrder) != 2 {
		t.Errorf("allocations = %+v, want standaloneSlots=0 and 2 ready-suite slots", allocations)
	}
}

func resolvedScopedImageReference(registry string, run *v1alpha1.Run, spec v1alpha1.ManifestImageBuild) string {
	return resolvedManifestImageReference(registry, run, scopedImageRepositoryPrefix+discovery.ImageBuildSpecFingerprint(spec))
}

func TestManifestImages_PerEvalSubsetDeduplicationCrossSubsetCacheAndPreStartFailure(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	sharedBuildSpec := v1alpha1.ManifestImageBuild{
		Context:        "tasks/regex-log/environment",
		Dockerfile:     "Dockerfile",
		Target:         "runtime",
		Platform:       "linux/amd64",
		BuildArgs:      map[string]string{"PYTHON_VERSION": "3.12"},
		TimeoutSeconds: 600,
	}
	sharedBuildSpecLongerTimeout := *sharedBuildSpec.DeepCopy()
	sharedBuildSpecLongerTimeout.TimeoutSeconds = 1200

	manifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{
			{Name: "unused-top:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "docker/unused"}},
		},
		Evals: []v1alpha1.ManifestEval{
			{
				ID:         "tb/regex-log",
				Spec:       "tb/regex-log",
				ImageBuild: &sharedBuildSpec,
				Command:    []string{"bash", "run-task.sh", "regex-log"},
				Resources:  []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:         "tb/regex-log/oracle",
				Spec:       "tb/regex-log/oracle",
				ImageBuild: &sharedBuildSpecLongerTimeout,
				Command:    []string{"bash", "run-task.sh", "regex-log", "oracle"},
				Resources:  []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
			{
				ID:         "tb/unselected",
				Spec:       "tb/unselected",
				ImageBuild: &v1alpha1.ManifestImageBuild{Context: "tasks/unselected/environment"},
				Command:    []string{"bash", "run-task.sh", "unselected"},
				Resources:  []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			},
		},
	}

	registry := "registry.example.com/evals"
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-per-eval-subset", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/bench.git", Commit: "commit-per-eval"},
			Model: "mockllm/model",
			Evals: []string{"tb/regex-log", "tb/regex-log/oracle"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	wantPrebuildName := syntheticScopedImagePrebuildName(sharedBuildSpec)
	wantImageRef := resolvedScopedImageReference(registry, run, sharedBuildSpec)

	pollState := sandboxclient.AsyncTaskRunning
	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: pollState, ExitCode: 0}, nil
		},
	}

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     sink,
		Now:              func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelEvals:     4,
			PollProgressInterval: 5 * time.Second,
			ImageRegistry:        registry,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Verify merged max timeout on the deduplicated synthetic prebuild spec.
	resolvedSpec, isSynthetic, err := reconciler.resolvePrebuildSpec(run, manifest, wantPrebuildName)
	if err != nil || !isSynthetic {
		t.Fatalf("resolvePrebuildSpec = (%+v, %v, %v), want synthetic prebuild", resolvedSpec, isSynthetic, err)
	}
	if resolvedSpec.TimeoutSeconds != 1200 {
		t.Errorf("deduplicated timeoutSeconds = %d, want 1200", resolvedSpec.TimeoutSeconds)
	}

	// Turn 1: initializes ONLY ONE deduplicated synthetic prebuild (not tb/unselected or unused-top).
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), request.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 1 || updatedRun.Status.Prebuilds[0].Name != wantPrebuildName {
		t.Fatalf("Status.Prebuilds = %+v, want single %q", updatedRun.Status.Prebuilds, wantPrebuildName)
	}

	// Simulate pre-start failure on tb/regex-log (StartedAt == nil, non-prebuild failure message).
	// The fingerprint-keyed synthetic prebuild must remain stable so tb/regex-log/oracle does not deadlock.
	for index := range updatedRun.Status.Evals {
		if updatedRun.Status.Evals[index].ID == "tb/regex-log" {
			updatedRun.Status.Evals[index].Phase = v1alpha1.EvalPhaseFailed
			updatedRun.Status.Evals[index].Message = "rejected before start: unsupported model"
		}
	}
	if err := kubeClient.Status().Update(t.Context(), &updatedRun); err != nil {
		t.Fatalf("update run with pre-start failure: %v", err)
	}

	prebuildSandboxName := discovery.PrebuildSandboxNameForRun(run.Name, wantPrebuildName)
	createReadySandboxPodWithNode(t, kubeClient, prebuildSandboxName, "img-build-pod-1", "node-1", "10.244.0.60")

	// Turn 2 starts build command; Turn 3 completes build and writes commit marker; Turn 4 launches oracle eval.
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if len(fakeSandboxClient.StartAsyncCalls) != 1 {
		t.Fatalf("expected 1 StartAsync call, got %d", len(fakeSandboxClient.StartAsyncCalls))
	}
	buildCommand := fakeSandboxClient.StartAsyncCalls[0].Config.Command
	for _, wantArg := range []string{wantImageRef, "tasks/regex-log/environment", "Dockerfile", "runtime", "linux/amd64", "PYTHON_VERSION=3.12"} {
		if !slices.Contains(buildCommand, wantArg) {
			t.Errorf("build command missing %q: %v", wantArg, buildCommand)
		}
	}

	pollState = sandboxclient.AsyncTaskCompleted
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}

	var evalSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &evalSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: run.Name,
		discovery.LabelRole:    discovery.RoleSample,
	}); err != nil {
		t.Fatalf("list eval sandboxes: %v", err)
	}
	if len(evalSandboxes.Items) != 1 {
		t.Fatalf("expected 1 eval sandbox for tb/regex-log/oracle, got %d", len(evalSandboxes.Items))
	}
	if gotImage := evalSandboxes.Items[0].Spec.PodTemplate.Spec.Containers[0].Image; gotImage != wantImageRef {
		t.Errorf("oracle sandbox image = %q, want %q", gotImage, wantImageRef)
	}

	// Cross-subset cache reuse: a second Run selecting ONLY tb/regex-log/oracle on the same commit
	// must resolve the exact same synthetic prebuild name and hit the completion marker without building.
	otherSubsetRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-other-subset", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  run.Spec.Repo,
			Model: "mockllm/model",
			Evals: []string{"tb/regex-log/oracle"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	if err := kubeClient.Create(t.Context(), otherSubsetRun); err != nil {
		t.Fatalf("create second subset run: %v", err)
	}
	reconciler.SetCachedManifest(otherSubsetRun.Namespace, otherSubsetRun.Name, manifest)
	otherRequest := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: otherSubsetRun.Namespace, Name: otherSubsetRun.Name}}
	if _, err := reconciler.Reconcile(t.Context(), otherRequest); err != nil {
		t.Fatalf("second subset reconcile error: %v", err)
	}

	var updatedOtherRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), otherRequest.NamespacedName, &updatedOtherRun); err != nil {
		t.Fatalf("get second subset run: %v", err)
	}
	if len(updatedOtherRun.Status.Prebuilds) != 1 || updatedOtherRun.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseCompleted {
		t.Fatalf("expected cached Completed synthetic prebuild on second subset run, got %+v", updatedOtherRun.Status.Prebuilds)
	}
	var secondRunPrebuildSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &secondRunPrebuildSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: otherSubsetRun.Name,
		discovery.LabelRole:    discovery.RolePrebuild,
	}); err != nil {
		t.Fatalf("list second run prebuild sandboxes: %v", err)
	}
	if len(secondRunPrebuildSandboxes.Items) != 0 {
		t.Fatalf("expected 0 prebuild sandboxes on cross-subset cache hit, got %d", len(secondRunPrebuildSandboxes.Items))
	}
}

func TestManifestImages_PerEvalSetBuildsOnlySelectedEvalSetAndRespectsLexicalShadowing(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	manifest, err := discovery.ParseManifest([]byte(`{
  "images": [
    {"name": "db-mock", "context": "top/db-mock"}
  ],
  "evalSets": [
    {
      "name": "django-suite",
      "imageBuild": {"context": "envs/django", "dockerfile": "Dockerfile"},
      "imageBuilds": [
        {"name": "db-mock", "context": "envs/django/db"}
      ],
      "setupCommand": ["./setup.sh"],
      "resources": [{"type": "sandbox"}],
      "evals": [
        {"id": "django/1", "spec": "django/1", "command": ["pytest", "t1.py"]},
        {"id": "django/2", "spec": "django/2", "command": ["pytest", "t2.py"]}
      ]
    },
    {
      "name": "flask-suite",
      "imageBuild": {"context": "envs/flask"},
      "resources": [{"type": "sandbox"}],
      "evals": [
        {"id": "flask/1", "spec": "flask/1", "command": ["pytest", "f1.py"]}
      ]
    }
  ]
}`))
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if err := discovery.ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}

	registry := "registry.example.com/evals"
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-evalset-scoped-images", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/swebench.git", Commit: "commit-evalset-1"},
			Model: "mockllm/model",
			Evals: []string{"django/1", "django/2"},
		},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	djangoBuild := v1alpha1.ManifestImageBuild{Context: "envs/django", Dockerfile: "Dockerfile"}
	djangoDBBuild := v1alpha1.ManifestImageBuild{Context: "envs/django/db"}
	flaskBuild := v1alpha1.ManifestImageBuild{Context: "envs/flask"}

	wantDjangoPrebuild := syntheticScopedImagePrebuildName(djangoBuild)
	wantDjangoDBPrebuild := syntheticScopedImagePrebuildName(djangoDBBuild)
	unwantedFlaskPrebuild := syntheticScopedImagePrebuildName(flaskBuild)
	unwantedTopDBPrebuild := syntheticImagePrebuildName("db-mock")

	wantDjangoImageRef := resolvedScopedImageReference(registry, run, djangoBuild)
	wantDjangoDBImageRef := resolvedScopedImageReference(registry, run, djangoDBBuild)

	fakeSandboxClient := &sandboxclient.FakeClient{
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandboxClient,
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now:              func() time.Time { return now },
		Config: ClusterConfig{
			MaxParallelEvals:     4,
			PollProgressInterval: 5 * time.Second,
			ImageRegistry:        registry,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: initializes ONLY django-suite's two scoped image builds (not flask-suite or shadowed top-level db-mock).
	if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), request.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	if len(updatedRun.Status.Prebuilds) != 2 {
		t.Fatalf("expected 2 synthetic prebuilds for django-suite only, got %+v", updatedRun.Status.Prebuilds)
	}
	for _, prebuildStatus := range updatedRun.Status.Prebuilds {
		if prebuildStatus.Name == unwantedFlaskPrebuild || prebuildStatus.Name == unwantedTopDBPrebuild {
			t.Fatalf("unexpected prebuild initialized: %q", prebuildStatus.Name)
		}
		if prebuildStatus.Name != wantDjangoPrebuild && prebuildStatus.Name != wantDjangoDBPrebuild {
			t.Fatalf("unexpected prebuild name %q", prebuildStatus.Name)
		}
	}

	// Warm evalSet sandbox must stay gated until both builds complete.
	var evalSetSandboxes sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &evalSetSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleEvalSet,
	}); err != nil {
		t.Fatalf("list evalSet sandboxes: %v", err)
	}
	if len(evalSetSandboxes.Items) != 0 {
		t.Fatalf("expected 0 warm evalSet sandboxes while image builds are running, got %d", len(evalSetSandboxes.Items))
	}

	createReadySandboxPodWithNode(t, kubeClient, discovery.PrebuildSandboxNameForRun(run.Name, wantDjangoPrebuild), "django-pod-1", "node-1", "10.244.0.70")
	createReadySandboxPodWithNode(t, kubeClient, discovery.PrebuildSandboxNameForRun(run.Name, wantDjangoDBPrebuild), "django-db-pod-1", "node-1", "10.244.0.71")

	for turn := 2; turn <= 4; turn++ {
		if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("turn %d error: %v", turn, err)
		}
	}

	if err := kubeClient.List(t.Context(), &evalSetSandboxes, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRole: discovery.RoleEvalSet,
	}); err != nil {
		t.Fatalf("list warm evalSet sandboxes: %v", err)
	}
	if len(evalSetSandboxes.Items) == 0 {
		t.Fatalf("expected warm evalSet sandbox to boot after image builds completed")
	}
	warmContainer := evalSetSandboxes.Items[0].Spec.PodTemplate.Spec.Containers[0]
	if warmContainer.Image != wantDjangoImageRef {
		t.Errorf("warm sandbox image = %q, want %q", warmContainer.Image, wantDjangoImageRef)
	}
	warmEnvironment := envMapForContainer(warmContainer)
	var warmResolvedImages map[string]string
	if err := json.Unmarshal([]byte(warmEnvironment[discovery.EvalImagesEnvironmentVariable]), &warmResolvedImages); err != nil {
		t.Fatalf("unmarshal warm EVAL_IMAGES: %v", err)
	}
	if warmResolvedImages["db-mock"] != wantDjangoDBImageRef {
		t.Errorf("warm EVAL_IMAGES[db-mock] = %q, want scoped %q", warmResolvedImages["db-mock"], wantDjangoDBImageRef)
	}
}

func TestManifestImages_EvalShadowingEvalSetImageBuildsAndOverridingNamedEvalSetImage(t *testing.T) {
	manifest, err := discovery.ParseManifest([]byte(`{
  "images": [
    {"name": "shared-base", "context": "envs/shared-base"}
  ],
  "evalSets": [
    {
      "name": "app-suite",
      "image": "shared-base",
      "imageBuilds": [
        {"name": "db-mock", "context": "envs/app/db"}
      ],
      "resources": [{"type": "sandbox"}],
      "evals": [
        {
          "id": "app/default",
          "spec": "app/default",
          "command": ["pytest", "default.py"]
        },
        {
          "id": "app/override",
          "spec": "app/override",
          "image": "python:3.12-slim",
          "imageBuilds": [
            {"name": "db-mock", "context": "envs/custom/db"}
          ],
          "command": ["pytest", "override.py"]
        }
      ]
    }
  ]
}`))
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if err := discovery.ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}

	customDBBuild := v1alpha1.ManifestImageBuild{Context: "envs/custom/db"}
	wantCustomDBPrebuild := syntheticScopedImagePrebuildName(customDBBuild)

	prebuilds := initializePrebuilds([]v1alpha1.EvalStatus{
		{ID: "app/override", Phase: v1alpha1.EvalPhasePending},
	}, manifest)
	if len(prebuilds) != 1 || prebuilds[0].Name != wantCustomDBPrebuild {
		t.Fatalf("initializePrebuilds for app/override = %+v, want only [%q] (shadowed evalSet.imageBuilds and overridden evalSet.image must not be built)", prebuilds, wantCustomDBPrebuild)
	}

	registry := "registry.example.com/evals"
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-shadow-override", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/app.git", Commit: "commit-shadow-1"},
		},
	}
	reconciler := &RunReconciler{
		Config: ClusterConfig{ImageRegistry: registry},
	}
	catalog := buildManifestImageCatalog(manifest)

	var overrideEval *v1alpha1.ManifestEval
	for index := range manifest.Evals {
		if manifest.Evals[index].ID == "app/override" {
			overrideEval = &manifest.Evals[index]
			break
		}
	}
	containerImage, resolvedNamed := reconciler.resolveEvalSandboxImages(run, catalog, overrideEval)
	if containerImage != "python:3.12-slim" {
		t.Errorf("app/override containerImage = %q, want %q", containerImage, "python:3.12-slim")
	}
	wantCustomDBRef := resolvedScopedImageReference(registry, run, customDBBuild)
	if len(resolvedNamed) != 1 || resolvedNamed["db-mock"] != wantCustomDBRef {
		t.Errorf("app/override EVAL_IMAGES = %+v, want only {db-mock: %q}", resolvedNamed, wantCustomDBRef)
	}
}

func TestManifestImages_EvalSetMockImageBuilds(t *testing.T) {
	manifest, err := discovery.ParseManifest([]byte(`{
  "images": [{"name": "named-mock:v1", "context": "mocks/named"}],
  "evalSets": [
    {
      "name": "mock-suite", "image": "eval-base:v1", "resources": [{"type": "sandbox"}],
      "mocks": [
        {"name": "github", "image": "ghcr.io/example/mock-github:v1", "routes": [{"protocol": "https", "hostnames": ["api.github.com"], "targetPort": 8080}]},
        {"name": "token-broker", "imageBuild": {"context": "mocks/token-broker", "dockerfile": "Dockerfile"}, "routes": [{"protocol": "http", "hostnames": ["tokens.test"], "port": 8080, "targetPort": 8080}]},
        {"name": "named-service", "image": "named-mock:v1", "routes": [{"protocol": "http", "hostnames": ["named.test"], "targetPort": 9090}]}
      ],
      "evals": [
        {"id": "mock/pooled", "spec": "mock/pooled", "command": ["pytest", "pooled.py"]},
        {"id": "mock/override", "spec": "mock/override", "image": "python:3.12-slim", "command": ["pytest", "override.py"]}
      ]
    },
    {
      "name": "other-suite", "image": "eval-base:v1", "resources": [{"type": "sandbox"}],
      "mocks": [{"name": "unused", "imageBuild": {"context": "mocks/unused"}, "routes": [{"protocol": "http", "hostnames": ["unused.test"], "targetPort": 8080}]}],
      "evals": [{"id": "other/1", "spec": "other/1", "command": ["pytest", "other.py"]}]
    }
  ]
}`))
	if err != nil || discovery.ValidateManifest(manifest) != nil {
		t.Fatalf("ParseManifest/ValidateManifest failed: parse=%v validate=%v", err, discovery.ValidateManifest(manifest))
	}

	tokenBuild := v1alpha1.ManifestImageBuild{Context: "mocks/token-broker", Dockerfile: "Dockerfile"}
	wantPrebuilds := []string{syntheticImagePrebuildName("named-mock:v1"), syntheticScopedImagePrebuildName(tokenBuild)}
	slices.Sort(wantPrebuilds)

	plan := buildEvalSetPlan(manifest)
	if !plan.isPooledTask("mock/pooled") || plan.isPooledTask("mock/override") {
		t.Fatalf("unexpected pool eligibility: pooled=%v override=%v", plan.isPooledTask("mock/pooled"), plan.isPooledTask("mock/override"))
	}
	if got := initializePrebuilds([]v1alpha1.EvalStatus{{ID: "mock/override", Phase: v1alpha1.EvalPhasePending}}, manifest); len(got) != 0 {
		t.Fatalf("expected no mock prebuilds for non-pooled override eval, got %+v", got)
	}
	pooledEvals := []v1alpha1.EvalStatus{{ID: "mock/pooled", Phase: v1alpha1.EvalPhasePending}}
	var gotPrebuilds []string
	for _, status := range initializePrebuilds(pooledEvals, manifest) {
		gotPrebuilds = append(gotPrebuilds, status.Name)
	}
	if !reflect.DeepEqual(gotPrebuilds, wantPrebuilds) {
		t.Fatalf("initializePrebuilds(mock/pooled) = %v, want %v", gotPrebuilds, wantPrebuilds)
	}

	mockSuite := plan.taskSetsByName["mock-suite"]
	if active := activeEvalSetImagePrebuilds(pooledEvals, plan, mockSuite); !reflect.DeepEqual(active, wantPrebuilds) {
		t.Fatalf("activeEvalSetImagePrebuilds = %v, want %v", active, wantPrebuilds)
	}
	phases := map[string]v1alpha1.PrebuildPhase{wantPrebuilds[0]: v1alpha1.PrebuildPhaseCompleted, wantPrebuilds[1]: v1alpha1.PrebuildPhaseRunning}
	if readyCounts, _ := countReadyPendingTasksByTaskSet(pooledEvals, plan, phases); readyCounts["mock-suite"] != 0 {
		t.Fatalf("expected mock-suite gated while mock prebuild running, got %+v", readyCounts)
	}
	phases[wantPrebuilds[1]] = v1alpha1.PrebuildPhaseCompleted
	if readyCounts, _ := countReadyPendingTasksByTaskSet(pooledEvals, plan, phases); readyCounts["mock-suite"] != 1 {
		t.Fatalf("expected mock-suite ready once mock prebuilds complete, got %+v", readyCounts)
	}

	portalOptions := ServicePortalOptions{RegistryServicePortalEnabled: true, ServicePortalsNamespace: registryportal.DefaultNamespace}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-evalset-mock-images", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "commit-mock-1"}},
		Status:     v1alpha1.RunStatus{Evals: pooledEvals},
	}
	reconciler := &RunReconciler{InstanceID: "controller-1", SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{ServicePortal: portalOptions}}
	if image, named := reconciler.resolveEvalSetSandboxImages(run, pooledEvals, plan, mockSuite); image != "eval-base:v1" || len(named) != 0 {
		t.Errorf("resolveEvalSetSandboxImages = (%q, %+v), want (eval-base:v1, empty)", image, named)
	}
	pullPrefix := portalOptions.RegistryPullProxyPrefixForRun(run)
	wantMockImages := map[string]string{
		"github":        "ghcr.io/example/mock-github:v1",
		"token-broker":  resolvedScopedImageReference(pullPrefix, run, tokenBuild),
		"named-service": resolvedManifestImageReference(pullPrefix, run, "named-mock:v1"),
	}
	if got := reconciler.resolveEvalSetMockImages(run, plan, mockSuite); !reflect.DeepEqual(got, wantMockImages) {
		t.Errorf("resolveEvalSetMockImages = %+v, want %+v", got, wantMockImages)
	}
	warmSandbox := reconciler.buildTaskSetSandbox(run, plan, mockSuite, "1", discovery.EvalSetSandboxNameForRun(run.Name, mockSuite.Name, "1"), "token", nil)
	if _, leaked := envMapForContainer(warmSandbox.Spec.PodTemplate.Spec.Containers[0])[discovery.EvalImagesEnvironmentVariable]; leaked {
		t.Errorf("mock images should not be injected into sandbox EVAL_IMAGES")
	}
	wantFingerprint := discovery.EvalSetCompatibilityFingerprint(discovery.EvalSetCompatibilitySpec{
		RepoURL: run.Spec.Repo.URL, RepoCommit: run.Spec.Repo.Commit, EvalSetName: mockSuite.Name,
		Image: mockSuite.Image, Resources: mockSuite.Resources, ImageRegistry: portalOptions.RegistryServicePortalHostForRun(run),
		Mocks: mockSuite.Mocks, ResolvedMockImages: wantMockImages,
	})
	if got := warmSandbox.Annotations[discovery.AnnotationEvalSetFingerprint]; got != wantFingerprint {
		t.Errorf("warm sandbox fingerprint = %q, want %q", got, wantFingerprint)
	}
}
