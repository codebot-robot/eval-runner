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
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestPendingKindSlotsNeeded(t *testing.T) {
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	reconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 2, ImageRegistry: "registry.test"}}

	pooledManifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"kind-img": {Image: "builder:v1", Command: []string{"make"}, Resources: kindResources}},
		EvalSets:  []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "agent:v1", Resources: kindResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "k1", Spec: "e@k1", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set", Prebuild: "kind-img"},
			{ID: "k2", Spec: "e@k2", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set", Prebuild: "kind-img"},
		},
	}
	standaloneManifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{
			{ID: "p1", Spec: "e@p1", Image: "plain:v1", Command: []string{"./run"}, Resources: plainResources},
			{ID: "p2", Spec: "e@p2", Image: "plain:v1", Command: []string{"./run"}, Resources: plainResources},
			{ID: "k1", Spec: "e@k1", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources},
		},
	}
	imageDependentManifest := &v1alpha1.Manifest{
		Images:    []v1alpha1.ManifestImage{{Name: "app:v1", ManifestImageBuild: v1alpha1.ManifestImageBuild{Dockerfile: "Dockerfile", Context: "."}}},
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"kind-setup": {Image: "app:v1", Command: []string{"setup"}, Resources: kindResources}},
	}
	pendingEvals := func(ids ...string) []v1alpha1.EvalStatus {
		statuses := make([]v1alpha1.EvalStatus, len(ids))
		for index, id := range ids {
			statuses[index] = v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhasePending}
		}
		return statuses
	}

	tests := []struct {
		name     string
		status   v1alpha1.RunStatus
		manifest *v1alpha1.Manifest
		want     int
	}{
		{"pending DinD prebuild blocks pooled evals", v1alpha1.RunStatus{Prebuilds: []v1alpha1.PrebuildStatus{{Name: "kind-img", Phase: v1alpha1.PrebuildPhasePending}}, Evals: pendingEvals("k1", "k2")}, pooledManifest, 1},
		{"running DinD prebuild leaves evals gated", v1alpha1.RunStatus{Prebuilds: []v1alpha1.PrebuildStatus{{Name: "kind-img", Phase: v1alpha1.PrebuildPhaseRunning}}, Evals: pendingEvals("k1")}, pooledManifest, 0},
		{"completed prebuild enables pooled evals", v1alpha1.RunStatus{Prebuilds: []v1alpha1.PrebuildStatus{{Name: "kind-img", Phase: v1alpha1.PrebuildPhaseCompleted}}, Evals: pendingEvals("k1", "k2")}, pooledManifest, 2},
		{"gated on pending image prebuild counts once", v1alpha1.RunStatus{Prebuilds: []v1alpha1.PrebuildStatus{{Name: syntheticImagePrebuildName("app:v1"), Phase: v1alpha1.PrebuildPhasePending}, {Name: "kind-setup", Phase: v1alpha1.PrebuildPhasePending}}}, imageDependentManifest, 1},
		{"standalone kind behind non-kind filling slots", v1alpha1.RunStatus{Evals: pendingEvals("p1", "p2", "k1")}, standaloneManifest, 0},
		{"standalone kind within availableSlots window", v1alpha1.RunStatus{Evals: pendingEvals("p1", "k1")}, standaloneManifest, 1},
		{"non-kind PR needs zero", v1alpha1.RunStatus{Evals: pendingEvals("p1")}, standaloneManifest, 0},
	}
	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if got := reconciler.pendingKindSlotsNeeded(&v1alpha1.Run{Status: testCase.status}, testCase.manifest); got != testCase.want {
				t.Fatalf("pendingKindSlotsNeeded() = %d, want %d", got, testCase.want)
			}
		})
	}
}

func TestPRPendingKindDemandFiltering(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	expiredDeadline := metav1.NewTime(now.Add(-time.Minute))
	kindManifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{ID: "k1", Spec: "e@k1", Image: "agent:v1", Command: []string{"./run"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}}},
	}
	makeRun := func(name string, labels map[string]string, phase v1alpha1.RunPhase) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", Labels: labels},
			Spec:       v1alpha1.RunSpec{Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: phase, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}}},
		}
	}

	baseline := makeRun("base", map[string]string{consumer.LabelBranch: "main"}, v1alpha1.RunPhaseRunning)
	manual := makeRun("manual", nil, v1alpha1.RunPhaseRunning)
	discoveredPR := makeRun("pr-disc", map[string]string{consumer.LabelPR: "1"}, v1alpha1.RunPhaseDiscovered)
	completedPR := makeRun("pr-done", map[string]string{consumer.LabelPR: "2"}, v1alpha1.RunPhaseCompleted)
	expiredPR := makeRun("pr-exp", map[string]string{consumer.LabelPR: "3"}, v1alpha1.RunPhaseRunning)
	expiredPR.Status.ExecutionDeadline = &expiredDeadline
	supersededPR := makeRun("pr-sup", map[string]string{consumer.LabelPR: "4"}, v1alpha1.RunPhaseRunning)
	supersededPR.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionTypeSuperseded, Status: metav1.ConditionTrue}}
	activePR := makeRun("pr-active", map[string]string{consumer.LabelPR: "5"}, v1alpha1.RunPhaseRunning)

	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline, manual, discoveredPR, completedPR, expiredPR, supersededPR).Build()
	reconciler := &RunReconciler{Client: kubeClient, Now: func() time.Time { return now }, Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 2}}
	for _, run := range []*v1alpha1.Run{discoveredPR, completedPR, expiredPR, supersededPR, activePR} {
		reconciler.SetCachedManifest(run.Namespace, run.Name, kindManifest)
	}

	if got, err := reconciler.prPendingKindDemand(t.Context(), baseline, 2); err != nil || got != 0 {
		t.Fatalf("inactive PRs: demand=%d err=%v, want 0 nil", got, err)
	}
	if err := kubeClient.Create(t.Context(), activePR); err != nil {
		t.Fatalf("create active PR: %v", err)
	}
	if got, err := reconciler.prPendingKindDemand(t.Context(), baseline, 2); err != nil || got != 1 {
		t.Fatalf("active PR for baseline: demand=%d err=%v, want 1 nil", got, err)
	}
	if got, err := reconciler.prPendingKindDemand(t.Context(), manual, 2); err != nil || got != 0 {
		t.Fatalf("manual run must not defer: demand=%d err=%v, want 0 nil", got, err)
	}
}

func TestKindSlotPriority_ReconcileFlow(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 12, 19, 12, 0, 0, 0, time.UTC)
	startedAt := metav1.NewTime(now.Add(-30 * time.Second))
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	isController := true

	makeWarmSandbox := func(name, sandboxID string) (*sandboxv1beta1.Sandbox, *corev1.Pod) {
		sandbox := &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "eval-runner-sandbox", UID: types.UID("uid-" + name),
				Labels:      map[string]string{discovery.LabelRunName: "baseline-main", discovery.LabelRunNamespace: "eval-runner", discovery.LabelRole: discovery.RoleEvalSet},
				Annotations: map[string]string{discovery.AnnotationEvalSetName: "kind-set", discovery.AnnotationEvalSetSandboxID: sandboxID, discovery.AnnotationControllerInstance: "controller-1"},
			},
			Spec: sandboxv1beta1.SandboxSpec{SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{PodTemplate: sandboxv1beta1.PodTemplate{Spec: corev1.PodSpec{NodeSelector: map[string]string{discovery.KindNodeSelectorLabel: "true"}}}}},
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", OwnerReferences: []metav1.OwnerReference{{Kind: "Sandbox", Name: name, UID: sandbox.UID, Controller: &isController}}},
			Status:     corev1.PodStatus{Phase: corev1.PodRunning, PodIP: "10.0.0.10", Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
		}
		return sandbox, pod
	}

	busyName := discovery.EvalSetSandboxNameForRun("baseline-main", "kind-set", "1")
	idleName := discovery.EvalSetSandboxNameForRun("baseline-main", "kind-set", "2")
	busySandbox, busyPod := makeWarmSandbox(busyName, "1")
	idleSandbox, idlePod := makeWarmSandbox(idleName, "2")

	baseline := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "baseline-main", Namespace: "eval-runner", UID: "uid-base", Labels: map[string]string{consumer.LabelBranch: "main"}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "base-sha"}, Model: "mockllm/model"},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{{Name: "base-img", Phase: v1alpha1.PrebuildPhasePending}},
			Evals: []v1alpha1.EvalStatus{
				{ID: "b1", Phase: v1alpha1.EvalPhaseRunning, StartedAt: &startedAt, ExecutionID: "exec-b1"},
				{ID: "b2", Phase: v1alpha1.EvalPhasePending},
				{ID: "b3", Phase: v1alpha1.EvalPhasePending},
				{ID: "plain-1", Phase: v1alpha1.EvalPhasePending},
			},
			EvalSetPools: []v1alpha1.EvalSetPoolStatus{{
				Name: "kind-set", NextSandboxSequence: 2,
				Sandboxes: []v1alpha1.EvalSetSandboxStatus{
					{SandboxID: "1", SandboxName: busyName, State: v1alpha1.EvalSetSandboxStateBusy, CurrentEvalID: "b1", ExecutionID: "exec-b1", StepStartedAt: &startedAt},
					{SandboxID: "2", SandboxName: idleName, State: v1alpha1.EvalSetSandboxStateIdle},
				},
			}},
		},
	}
	pullRequestRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", UID: "uid-pr", Labels: map[string]string{consumer.LabelPR: "42"}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "pr-sha"}, Model: "mockllm/model"},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{{Name: "pr-img", Phase: v1alpha1.PrebuildPhasePending}},
			Evals:     []v1alpha1.EvalStatus{{ID: "p1", Phase: v1alpha1.EvalPhasePending}, {ID: "p2", Phase: v1alpha1.EvalPhasePending}},
		},
	}

	fakeSandboxClient := &sandboxclient.FakeClient{}
	fakeSandboxClient.SetAsyncTaskStatus("exec-b1", sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning})
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline, pullRequestRun, busySandbox, busyPod, idleSandbox, idlePod).WithStatusSubresource(baseline, pullRequestRun).Build()
	reconciler := &RunReconciler{
		Client: kubeClient, Scheme: scheme, InstanceID: "controller-1", SandboxNamespace: "eval-runner-sandbox",
		SandboxClient: fakeSandboxClient, ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		Now: func() time.Time { return now }, Config: ClusterConfig{MaxParallelEvals: 8, MaxParallelKindSandboxes: 2},
	}
	reconciler.SetCachedManifest(baseline.Namespace, baseline.Name, &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"base-img": {Image: "builder:v1", Command: []string{"make"}, Resources: kindResources}},
		EvalSets:  []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "agent:v1", Resources: kindResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "b1", Spec: "e@b1", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "b2", Spec: "e@b2", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "b3", Spec: "e@b3", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "plain-1", Spec: "e@plain", Image: "plain:v1", Command: []string{"./run"}, Resources: plainResources},
		},
	})
	reconciler.SetCachedManifest(pullRequestRun.Namespace, pullRequestRun.Name, &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"pr-img": {Image: "builder:v1", Command: []string{"make"}, Resources: kindResources}},
		EvalSets:  []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "agent:v1", Resources: kindResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "p1", Spec: "e@p1", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set", Prebuild: "pr-img"},
			{ID: "p2", Spec: "e@p2", Image: "agent:v1", Command: []string{"./run"}, Resources: kindResources, EvalSet: "kind-set"},
		},
	})

	countKind := func(runName string) int {
		t.Helper()
		var list sandboxv1beta1.SandboxList
		options := []client.ListOption{client.InNamespace("eval-runner-sandbox")}
		if runName != "" {
			options = append(options, client.MatchingLabels{discovery.LabelRunName: runName})
		}
		if err := kubeClient.List(t.Context(), &list, options...); err != nil {
			t.Fatalf("list sandboxes: %v", err)
		}
		count := 0
		for i := range list.Items {
			if list.Items[i].DeletionTimestamp == nil && list.Items[i].Spec.PodTemplate.Spec.NodeSelector[discovery.KindNodeSelectorLabel] == "true" {
				count++
			}
		}
		return count
	}
	reconcile := func(request ctrl.Request) {
		t.Helper()
		if _, err := reconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("reconcile %s: %v", request.Name, err)
		}
	}

	baselineRequest := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: baseline.Namespace, Name: baseline.Name}}
	pullRequest := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: pullRequestRun.Namespace, Name: pullRequestRun.Name}}

	// 1. Cap=2 is full: PR cannot exceed cap.
	reconcile(pullRequest)
	if countKind(pullRequestRun.Name) != 0 {
		t.Fatalf("PR kind sandboxes while full = %d, want 0", countKind(pullRequestRun.Name))
	}

	// 2. Baseline keeps Busy b1, yields Idle warm sandbox, defers DinD prebuild, and starts plain-1.
	reconcile(baselineRequest)
	var updatedBaseline v1alpha1.Run
	if err := kubeClient.Get(t.Context(), baselineRequest.NamespacedName, &updatedBaseline); err != nil {
		t.Fatalf("get baseline: %v", err)
	}
	if updatedBaseline.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || updatedBaseline.Status.Prebuilds[0].Phase != v1alpha1.PrebuildPhasePending || updatedBaseline.Status.Evals[3].Phase != v1alpha1.EvalPhaseRunning || countKind(baseline.Name) != 1 {
		t.Fatalf("after idle yield: b1=%s prebuild=%s plain=%s kindSandboxes=%d", updatedBaseline.Status.Evals[0].Phase, updatedBaseline.Status.Prebuilds[0].Phase, updatedBaseline.Status.Evals[3].Phase, countKind(baseline.Name))
	}

	// 3. PR claims the freed slot without exceeding cap=2.
	reconcile(pullRequest)
	if countKind(pullRequestRun.Name) != 1 || countKind("") != 2 {
		t.Fatalf("after PR claim: pr=%d total=%d, want 1 and 2", countKind(pullRequestRun.Name), countKind(""))
	}

	// 4. Busy baseline b1 finishes -> newly completed warm sandbox yields; PR claims 2nd slot.
	fakeSandboxClient.SetAsyncTaskStatus("exec-b1", sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0})
	reconcile(baselineRequest)
	reconcile(pullRequest)
	if countKind(baseline.Name) != 0 || countKind(pullRequestRun.Name) != 2 || countKind("") != 2 {
		t.Fatalf("after Busy completion yield: base=%d pr=%d total=%d, want 0, 2, 2", countKind(baseline.Name), countKind(pullRequestRun.Name), countKind(""))
	}

	// 5. Once PR completes and cleans up, baseline scales back up to full cap=2.
	var latestPR v1alpha1.Run
	if err := kubeClient.Get(t.Context(), pullRequest.NamespacedName, &latestPR); err != nil {
		t.Fatalf("get PR: %v", err)
	}
	latestPR.Status.Phase = v1alpha1.RunPhaseCompleted
	if err := kubeClient.Status().Update(t.Context(), &latestPR); err != nil {
		t.Fatalf("complete PR: %v", err)
	}
	reconcile(pullRequest)
	reconcile(baselineRequest)
	if countKind(baseline.Name) != 2 {
		t.Fatalf("baseline kind sandboxes after PR completion = %d, want 2", countKind(baseline.Name))
	}
}
