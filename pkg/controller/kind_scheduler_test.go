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
	"strings"
	"sync"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	"github.com/go-logr/logr/funcr"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func TestKindSlotRanking_Pure(t *testing.T) {
	reconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 4}}
	manifestEval := v1alpha1.ManifestEval{ID: "k1", Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}}}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-5", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 5}}}
	topUpRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "topup-3", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main", consumer.LabelTopUp: "3"}}}

	prAction := reconciler.buildEvalKindAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0)
	baseAction := reconciler.buildEvalKindAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0)
	topUpAction := reconciler.buildEvalKindAction(topUpRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0)
	if baseAction.ExecutionCost != 5*prAction.ExecutionCost || scheduler.Score(prAction).ROI <= scheduler.Score(baseAction).ROI {
		t.Fatalf("unexpected sample-cost scaling: pr=(cost=%.1f roi=%.6f) base=(cost=%.1f roi=%.6f)", prAction.ExecutionCost, scheduler.Score(prAction).ROI, baseAction.ExecutionCost, scheduler.Score(baseAction).ROI)
	}
	if topUpAction.Origin != scheduler.OriginBranchTopUp || topUpAction.ExistingSamples != 0 {
		t.Fatalf("top-up action = (origin=%s existing=%d), want (branch-topup 0)", topUpAction.Origin, topUpAction.ExistingSamples)
	}
	competing := scheduler.Rank([]scheduler.Action{prAction}).Ranked
	if allowed, reason := allowedKindSlots(scheduler.Rank([]scheduler.Action{baseAction, baseAction, baseAction}).Ranked, competing, 3); allowed != 2 || reason == "" {
		t.Fatalf("allowedKindSlots(free=3, 1 higher) = (%d, %q), want (2, non-empty reason)", allowed, reason)
	}
	if allowed, _ := allowedKindSlots(competing, competing, 1); allowed != 1 {
		t.Fatalf("allowedKindSlots(equal ROI, free=1) = %d, want 1", allowed)
	}
}

func TestKindSlotRanking_Reserve(t *testing.T) {
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	baseManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "k1", Resources: kindResources}, {ID: "k2", Resources: kindResources}, {ID: "k3", Resources: kindResources}}}
	prManifest := &v1alpha1.Manifest{Evals: baseManifest.Evals[:1]}
	baseline := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "baseline", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}, {ID: "k2", Phase: v1alpha1.EvalPhasePending}, {ID: "k3", Phase: v1alpha1.EvalPhasePending}}},
	}
	zeroPendingRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-done", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "99"}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhaseRunning}}},
	}
	scheme := setupScheme(t)

	for _, testCase := range []struct {
		name              string
		prSuperseded      bool
		reservedKindSlots int
		wantGranted       int
	}{
		{name: "defers for PR and claims leftovers", wantGranted: 2},
		{name: "accounts for reservedKindSlots", reservedKindSlots: 1, wantGranted: 1},
		{name: "returns zero when cluster is full", reservedKindSlots: 3, wantGranted: 0},
		{name: "ignores superseded PR", prSuperseded: true, wantGranted: 3},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			prRun := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}}},
			}
			if testCase.prSuperseded {
				prRun.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionTypeSuperseded, Status: metav1.ConditionTrue, Reason: "Superseded"}}
			}
			reconciler := &RunReconciler{
				Client:            fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline.DeepCopy(), prRun, zeroPendingRun.DeepCopy()).Build(),
				SandboxNamespace:  "eval-runner-sandbox",
				Config:            ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 3},
				reservedKindSlots: testCase.reservedKindSlots,
			}
			reconciler.SetCachedManifest(baseline.Namespace, baseline.Name, baseManifest)
			reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
			granted, release, err := reconciler.reserveRankedKindEvalSlots(t.Context(), baseline, buildEvalSetPlan(baseManifest), 4, 3)
			if err != nil {
				t.Fatalf("reserveRankedKindEvalSlots: %v", err)
			}
			defer release()
			if granted != testCase.wantGranted {
				t.Fatalf("granted = %d, want %d", granted, testCase.wantGranted)
			}
		})
	}
}

func TestKindSlotRanking_PrebuildActions(t *testing.T) {
	reconciler := &RunReconciler{InstanceID: "inst-1", Config: ClusterConfig{MaxParallelEvals: 4, ImageRegistry: "registry.example.com/evals"}}
	setupTimeout := 300
	dockerResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeDocker}}
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	sandboxResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	manifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{{Name: "base-img", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "base"}}},
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"ready-kind":  {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: kindResources},
			"needs-base":  {Image: "base-img", Command: []string{"build"}, TimeoutSeconds: 120, Resources: dockerResources},
			"superseded":  {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: dockerResources},
			"has-sandbox": {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: dockerResources},
			"cpu-only":    {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: sandboxResources},
		},
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "eval:v1", Prebuild: "ready-kind", SetupCommand: []string{"setup"}, SetupTimeoutSeconds: &setupTimeout, Resources: kindResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "s1", EvalSet: "kind-set", Image: "eval:v1", Command: []string{"run"}, Resources: kindResources},
			{ID: "s2", EvalSet: "kind-set", Image: "eval:v1", Command: []string{"run"}, Resources: kindResources},
			{ID: "e-base", Image: "eval:v1", Command: []string{"run"}, Prebuild: "needs-base", Resources: sandboxResources},
			{ID: "e-sup", Image: "eval:v1", Command: []string{"run"}, Prebuild: "superseded", Resources: sandboxResources},
			{ID: "e-has", Image: "eval:v1", Command: []string{"run"}, Prebuild: "has-sandbox", Resources: sandboxResources},
			{ID: "e-cpu", Image: "eval:v1", Command: []string{"run"}, Prebuild: "cpu-only", Resources: sandboxResources},
		},
	}
	basePrebuild := syntheticImagePrebuildName("base-img")
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1"}},
		Status: v1alpha1.RunStatus{
			Prebuilds: []v1alpha1.PrebuildStatus{
				{Name: basePrebuild, Phase: v1alpha1.PrebuildPhasePending}, {Name: "ready-kind", Phase: v1alpha1.PrebuildPhasePending},
				{Name: "needs-base", Phase: v1alpha1.PrebuildPhasePending}, {Name: "superseded", Phase: v1alpha1.PrebuildPhasePending},
				{Name: "has-sandbox", Phase: v1alpha1.PrebuildPhasePending}, {Name: "cpu-only", Phase: v1alpha1.PrebuildPhasePending},
			},
			Evals: []v1alpha1.EvalStatus{
				{ID: "s1", EvalSet: "kind-set", Phase: v1alpha1.EvalPhasePending}, {ID: "s2", EvalSet: "kind-set", Phase: v1alpha1.EvalPhasePending},
				{ID: "e-base", Phase: v1alpha1.EvalPhasePending}, {ID: "e-sup", Phase: v1alpha1.EvalPhasePending},
				{ID: "e-has", Phase: v1alpha1.EvalPhasePending}, {ID: "e-cpu", Phase: v1alpha1.EvalPhasePending},
			},
		},
	}
	sandboxes := map[string]sandboxv1beta1.Sandbox{
		"has-sandbox": {ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{discovery.AnnotationControllerInstance: "inst-1"}}},
	}
	ranked := reconciler.collectPendingKindPrebuildActions(run, buildEvalSetPlan(manifest), map[string]string{"superseded": "newer"}, sandboxes)
	if len(ranked) != 2 {
		t.Fatalf("ranked = %d actions, want 2 (ready-kind and %s)", len(ranked), basePrebuild)
	}
	var readyAction *scheduler.Action
	for i := range ranked {
		if ranked[i].Action.ID == "eval-runner/pr-1/prebuild/ready-kind" {
			readyAction = &ranked[i].Action
		} else if ranked[i].Action.ID == "eval-runner/pr-1/prebuild/needs-base" {
			t.Fatalf("needs-base should be excluded until %s completes", basePrebuild)
		}
	}
	if readyAction == nil || len(readyAction.Unlocked) != 2 || readyAction.Unlocked[0].WarmSandbox || readyAction.Unlocked[0].SetupCost != 300 || !readyAction.Unlocked[1].WarmSandbox {
		t.Fatalf("ready-kind unlocked = %+v, want cold(300) then warm", readyAction)
	}
	run.Status.Prebuilds[0].Phase = v1alpha1.PrebuildPhaseCompleted
	if rankedAfter := reconciler.collectPendingKindPrebuildActions(run, buildEvalSetPlan(manifest), map[string]string{"superseded": "newer"}, sandboxes); len(rankedAfter) != 2 {
		t.Fatalf("after base complete: ranked = %d actions, want 2 (ready-kind and needs-base)", len(rankedAfter))
	}
}

func TestKindSlotRanking_PrebuildGating(t *testing.T) {
	scheme := setupScheme(t)
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	sandboxResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	baseManifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"p-many": {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: kindResources},
			"p-one":  {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: kindResources},
			"p-cpu":  {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: sandboxResources},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "k1", Prebuild: "p-many", Resources: kindResources}, {ID: "k2", Prebuild: "p-many", Resources: kindResources},
			{ID: "k3", Prebuild: "p-one", Resources: kindResources}, {ID: "c1", Prebuild: "p-cpu", Resources: sandboxResources},
		},
	}
	prManifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"pr-build": {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: kindResources}},
		Evals:     []v1alpha1.ManifestEval{{ID: "pr1", Prebuild: "pr-build", Resources: kindResources}, {ID: "pr2", Prebuild: "pr-build", Resources: kindResources}},
	}
	prRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{{Name: "pr-build", Phase: v1alpha1.PrebuildPhasePending}},
			Evals:     []v1alpha1.EvalStatus{{ID: "pr1", Phase: v1alpha1.EvalPhasePending}, {ID: "pr2", Phase: v1alpha1.EvalPhasePending}},
		},
	}

	// Competing PR with pending kind prebuild defers baseline kind evals.
	evalBaseline := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-eval", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}}},
	}
	evalManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "k1", Resources: kindResources}}}
	evalReconciler := &RunReconciler{
		Client:           fake.NewClientBuilder().WithScheme(scheme).WithObjects(evalBaseline, prRun.DeepCopy()).Build(),
		SandboxNamespace: "eval-runner-sandbox",
		Config:           ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 1},
	}
	evalReconciler.SetCachedManifest(evalBaseline.Namespace, evalBaseline.Name, evalManifest)
	evalReconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
	if granted, release, err := evalReconciler.reserveRankedKindEvalSlots(t.Context(), evalBaseline, buildEvalSetPlan(evalManifest), 4, 1); err != nil {
		t.Fatalf("reserveRankedKindEvalSlots: %v", err)
	} else {
		defer release()
		if granted != 0 {
			t.Fatalf("granted = %d, want 0 while higher-ROI PR prebuild is pending", granted)
		}
	}

	// reconcilePrebuilds gates lower-ROI kind prebuilds, logs reason at V(1), and leaves non-kind prebuilds untouched.
	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-prebuild", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}},
		Status: v1alpha1.RunStatus{
			Phase:     v1alpha1.RunPhaseRunning,
			Prebuilds: []v1alpha1.PrebuildStatus{{Name: "p-many", Phase: v1alpha1.PrebuildPhasePending}, {Name: "p-one", Phase: v1alpha1.PrebuildPhasePending}, {Name: "p-cpu", Phase: v1alpha1.PrebuildPhasePending}},
			Evals:     []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}, {ID: "k2", Phase: v1alpha1.EvalPhasePending}, {ID: "k3", Phase: v1alpha1.EvalPhasePending}, {ID: "c1", Phase: v1alpha1.EvalPhasePending}},
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(baseRun, prRun.DeepCopy()).Build()
	reconciler := &RunReconciler{Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 2}}
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
	var logMu sync.Mutex
	var logs []string
	ctx := log.IntoContext(t.Context(), funcr.New(func(prefix, args string) { logMu.Lock(); logs = append(logs, args); logMu.Unlock() }, funcr.Options{Verbosity: 1}))
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: baseRun.Namespace, Name: baseRun.Name}}
	result, err := reconciler.reconcilePrebuilds(ctx, req, baseRun, baseManifest, nil, false)
	if err != nil {
		t.Fatalf("reconcilePrebuilds: %v", err)
	}
	phases := prebuildPhaseByName(baseRun.Status.Prebuilds)
	if phases["p-many"] != v1alpha1.PrebuildPhaseRunning || phases["p-one"] != v1alpha1.PrebuildPhasePending || phases["p-cpu"] != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("phases = %v, want p-many=Running p-one=Pending p-cpu=Running", phases)
	}
	if !result.waitingForPod || reconciler.reservedKindSlots != 0 || !strings.Contains(strings.Join(logs, "\n"), "waiting eval-runner/pr-42/prebuild/pr-build") {
		t.Fatalf("waitingForPod=%v reserved=%d logs=%v", result.waitingForPod, reconciler.reservedKindSlots, logs)
	}
	// Without competing pending kind work, p-one launches unchanged.
	if err := kubeClient.Delete(t.Context(), prRun.DeepCopy()); err != nil {
		t.Fatalf("delete prRun: %v", err)
	}
	if _, err := reconciler.reconcilePrebuilds(ctx, req, baseRun, baseManifest, nil, false); err != nil {
		t.Fatalf("reconcilePrebuilds without competitor: %v", err)
	}
	if got := prebuildPhaseByName(baseRun.Status.Prebuilds)["p-one"]; got != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("p-one phase without competitor = %s, want Running", got)
	}
}
