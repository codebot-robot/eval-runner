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
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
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

	prAction := reconciler.buildEvalKindAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false)
	baseAction := reconciler.buildEvalKindAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false)
	topUpAction := reconciler.buildEvalKindAction(topUpRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false)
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

func TestWarmSandboxYield_Pure(t *testing.T) {
	reconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 4}}
	manifestEval := v1alpha1.ManifestEval{ID: "k1", Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1"}}}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}}

	warmHigh := scheduler.Score(reconciler.buildEvalKindAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 300, true))
	warmLow := scheduler.Score(reconciler.buildEvalKindAction(baseRun, v1alpha1.EvalStatus{ID: "k2", SamplesDone: 4}, manifestEval, 300, true))
	coldPRFast := scheduler.Score(reconciler.buildEvalKindAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false))
	coldPRSlow := scheduler.Score(reconciler.buildEvalKindAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 300, false))
	if warmHigh.MarginalCost != 120 || coldPRSlow.ROI >= warmHigh.ROI || coldPRFast.ROI <= warmHigh.ROI {
		t.Fatalf("unexpected warm/cold ROI: warmHigh=(cost=%.0f roi=%.5f) coldSlow=%.5f coldFast=%.5f", warmHigh.MarginalCost, warmHigh.ROI, coldPRSlow.ROI, coldPRFast.ROI)
	}
	candidates := []warmYieldCandidate{{index: 0, scored: warmHigh}, {index: 1, scored: warmLow}}
	if yielded := selectWarmSandboxesToYield(candidates, []scheduler.ScoredAction{coldPRFast}, 0); len(yielded) != 1 || yielded[1] == "" {
		t.Fatalf("yield(free=0, 1 fast PR) = %v, want only lowest-ROI index 1", yielded)
	}
	if yielded := selectWarmSandboxesToYield(candidates, []scheduler.ScoredAction{coldPRFast, coldPRSlow}, 1); len(yielded) != 1 || yielded[1] == "" {
		t.Fatalf("yield(free=1, fast+slow PR) = %v, want only index 1 yielded to slow PR", yielded)
	}
	if yielded := selectWarmSandboxesToYield(candidates, []scheduler.ScoredAction{coldPRFast}, 1); len(yielded) != 0 {
		t.Fatalf("yield(free=1 covers 1 PR) = %v, want empty", yielded)
	}
	if yielded := selectWarmSandboxesToYield([]warmYieldCandidate{{index: 0, scored: warmHigh}}, []scheduler.ScoredAction{warmHigh}, 0); len(yielded) != 0 {
		t.Fatalf("yield(equal ROI) = %v, want empty", yielded)
	}
}

func TestWarmSandboxYield_Reconcile(t *testing.T) {
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	baseManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{Name: "kind-set", Image: "img:v1", Resources: kindResources, SetupCommand: []string{"setup"}},
			{Name: "plain-set", Image: "img:v1", Resources: plainResources},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "k-high", Image: "img:v1", Command: []string{"run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "k-low", Image: "img:v1", Command: []string{"run"}, Resources: kindResources, EvalSet: "kind-set"},
			{ID: "plain-1", Image: "img:v1", Command: []string{"run"}, Resources: plainResources, EvalSet: "plain-set"},
		},
	}
	kindSandboxCR := func(name string) *sandboxv1beta1.Sandbox {
		return &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox"},
			Spec: sandboxv1beta1.SandboxSpec{SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				PodTemplate: sandboxv1beta1.PodTemplate{Spec: corev1.PodSpec{NodeSelector: map[string]string{discovery.KindNodeSelectorLabel: "true"}}},
			}},
		}
	}
	scheme := setupScheme(t)
	setup300 := 300

	for _, testCase := range []struct {
		name              string
		maxKind           int
		reservedKindSlots int
		lowSamplesDone    int
		prSetupSeconds    *int
		wantKeptEvals     []string
		wantDeletedLow    bool
		wantStateChanged  bool
	}{
		{name: "yields lowest warm-ROI sandbox when full", maxKind: 3, lowSamplesDone: 4, wantKeptEvals: []string{"k-high", "plain-1"}, wantDeletedLow: true, wantStateChanged: true},
		{name: "free slot covers competing PR", maxKind: 4, lowSamplesDone: 4, wantKeptEvals: []string{"k-high", "k-low", "plain-1"}},
		{name: "accounts for reservedKindSlots", maxKind: 4, reservedKindSlots: 1, lowSamplesDone: 4, wantKeptEvals: []string{"k-high", "plain-1"}, wantDeletedLow: true, wantStateChanged: true},
		{name: "keeps warm sandbox when competing cold setup lowers ROI", maxKind: 3, prSetupSeconds: &setup300, wantKeptEvals: []string{"k-high", "k-low", "plain-1"}},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			baseline := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "baseline", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
			}
			prRun := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}}},
			}
			prManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "k1", Image: "img:v1", Command: []string{"run"}, Resources: kindResources}}}
			if testCase.prSetupSeconds != nil {
				prManifest.EvalSets = []v1alpha1.ManifestEvalSet{{Name: "pr-kind", Image: "img:v1", Resources: kindResources, SetupCommand: []string{"setup"}, SetupTimeoutSeconds: testCase.prSetupSeconds}}
				prManifest.Evals[0].EvalSet = "pr-kind"
			}
			busyCR, highCR, lowCR := kindSandboxCR("sb-busy"), kindSandboxCR("sb-high"), kindSandboxCR("sb-low")
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline, prRun, busyCR, highCR, lowCR).Build()
			reconciler := &RunReconciler{
				Client: kubeClient, SandboxNamespace: "eval-runner-sandbox",
				Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: testCase.maxKind}, reservedKindSlots: testCase.reservedKindSlots,
			}
			reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)

			kindPool := &evalSetPool{taskSetName: "kind-set", sandboxes: map[string]*warmSandbox{
				"busy": {sandboxID: "busy", sandboxName: busyCR.Name, state: v1alpha1.EvalSetSandboxStateBusy},
				"high": {sandboxID: "high", sandboxName: highCR.Name, state: v1alpha1.EvalSetSandboxStateIdle},
				"low":  {sandboxID: "low", sandboxName: lowCR.Name, state: v1alpha1.EvalSetSandboxStateIdle},
			}}
			plainPool := &evalSetPool{taskSetName: "plain-set", sandboxes: map[string]*warmSandbox{"plain": {sandboxID: "plain", sandboxName: "sb-plain", state: v1alpha1.EvalSetSandboxStateIdle}}}
			dispatches := []pendingLeaseDispatch{
				{taskSetName: "kind-set", pool: kindPool, warm: kindPool.sandboxes["high"], kubernetesSandbox: highCR, selectedTask: v1alpha1.EvalStatus{ID: "k-high"}, manifestTask: baseManifest.Evals[0]},
				{taskSetName: "kind-set", pool: kindPool, warm: kindPool.sandboxes["low"], kubernetesSandbox: lowCR, selectedTask: v1alpha1.EvalStatus{ID: "k-low", SamplesDone: testCase.lowSamplesDone}, manifestTask: baseManifest.Evals[1]},
				{taskSetName: "plain-set", pool: plainPool, warm: plainPool.sandboxes["plain"], selectedTask: v1alpha1.EvalStatus{ID: "plain-1"}, manifestTask: baseManifest.Evals[2]},
			}
			var result evalSetReconcileResult
			kept, err := reconciler.yieldIdleWarmKindSandboxes(t.Context(), baseline, buildEvalSetPlan(baseManifest), dispatches, testCase.maxKind, &result)
			if err != nil {
				t.Fatalf("yieldIdleWarmKindSandboxes: %v", err)
			}
			if len(kept) != len(testCase.wantKeptEvals) || result.stateChanged != testCase.wantStateChanged {
				t.Fatalf("kept=%d (want %d), stateChanged=%v (want %v)", len(kept), len(testCase.wantKeptEvals), result.stateChanged, testCase.wantStateChanged)
			}
			for i, wantEval := range testCase.wantKeptEvals {
				if kept[i].selectedTask.ID != wantEval {
					t.Fatalf("kept[%d].eval = %q, want %q", i, kept[i].selectedTask.ID, wantEval)
				}
			}
			if _, busyKept := kindPool.sandboxes["busy"]; !busyKept {
				t.Fatal("busy sandbox was unexpectedly removed from pool")
			}
			_, lowInPool := kindPool.sandboxes["low"]
			getErr := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: lowCR.Name}, &sandboxv1beta1.Sandbox{})
			if testCase.wantDeletedLow != (!lowInPool && apierrors.IsNotFound(getErr)) {
				t.Fatalf("low-ROI sandbox deleted=%v (inPool=%v getErr=%v), want %v", !lowInPool && apierrors.IsNotFound(getErr), lowInPool, getErr, testCase.wantDeletedLow)
			}
		})
	}
}

func TestKindSlotRanking_PrebuildActionsAndGating(t *testing.T) {
	setupTimeout := 60
	dockerResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeDocker}}
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	sandboxResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	makePrebuild := func(image string, resources []v1alpha1.ManifestResource) v1alpha1.ManifestPrebuild {
		return v1alpha1.ManifestPrebuild{Image: image, Command: []string{"build"}, TimeoutSeconds: 120, Resources: resources}
	}
	makeEval := func(id, evalSet, prebuildName string, resources []v1alpha1.ManifestResource) v1alpha1.ManifestEval {
		return v1alpha1.ManifestEval{ID: id, EvalSet: evalSet, Image: "eval:v1", Command: []string{"run"}, Prebuild: prebuildName, Resources: resources}
	}

	// 1. Pure scoring: readiness filters, cold-once/warm-subsequent evalSet setup, base-image gating, and zero-ROI Skipped.
	baseImagePrebuild := syntheticImagePrebuildName("base-img")
	manifest := &v1alpha1.Manifest{
		Images: []v1alpha1.ManifestImage{{Name: "base-img", ManifestImageBuild: v1alpha1.ManifestImageBuild{Context: "base"}}},
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{
			"p-many": makePrebuild("builder:v1", kindResources), "p-one": makePrebuild("builder:v1", dockerResources),
			"p-zero": makePrebuild("builder:v1", dockerResources), "p-cpu": makePrebuild("builder:v1", sandboxResources),
			"needs-base": makePrebuild("base-img", dockerResources), "superseded": makePrebuild("builder:v1", dockerResources), "has-sandbox": makePrebuild("builder:v1", dockerResources),
		},
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "eval:v1", Prebuild: "p-many", SetupCommand: []string{"setup"}, SetupTimeoutSeconds: &setupTimeout, Resources: kindResources}},
		Evals: []v1alpha1.ManifestEval{
			makeEval("s1", "kind-set", "", kindResources), makeEval("s2", "kind-set", "", kindResources),
			makeEval("k3", "", "p-one", kindResources), makeEval("k-free", "", "", kindResources), makeEval("k-done", "", "p-zero", sandboxResources),
			makeEval("c1", "", "p-cpu", sandboxResources), makeEval("e-base", "", "needs-base", sandboxResources), makeEval("e-sup", "", "superseded", sandboxResources), makeEval("e-has", "", "has-sandbox", sandboxResources),
		},
	}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-run", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning}}
	for _, name := range []string{baseImagePrebuild, "p-many", "p-one", "p-zero", "p-cpu", "needs-base", "superseded", "has-sandbox"} {
		baseRun.Status.Prebuilds = append(baseRun.Status.Prebuilds, v1alpha1.PrebuildStatus{Name: name, Phase: v1alpha1.PrebuildPhasePending})
	}
	for _, manifestEval := range manifest.Evals {
		phase := v1alpha1.EvalPhasePending
		if manifestEval.ID == "k-done" {
			phase = v1alpha1.EvalPhaseCompleted
		}
		baseRun.Status.Evals = append(baseRun.Status.Evals, v1alpha1.EvalStatus{ID: manifestEval.ID, EvalSet: manifestEval.EvalSet, Phase: phase})
	}
	scheme := setupScheme(t)
	reconciler := &RunReconciler{InstanceID: "inst-1", Scheme: scheme, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 2, ImageRegistry: "registry.example.com/evals"}}
	sandboxes := map[string]sandboxv1beta1.Sandbox{"has-sandbox": {ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{discovery.AnnotationControllerInstance: "inst-1"}}}}
	ranked := reconciler.collectPendingKindPrebuildRank(baseRun, buildEvalSetPlan(manifest), map[string]string{"superseded": "newer"}, sandboxes)
	if len(ranked.Ranked) != 3 || len(ranked.Skipped) != 1 || ranked.Skipped[0].Action.ID != "eval-runner/base-run/prebuild/p-zero" {
		t.Fatalf("rank = (%d ranked, %+v skipped), want 3 ranked and [p-zero] skipped", len(ranked.Ranked), ranked.Skipped)
	}
	if many := ranked.Ranked[0].Action; many.ID != "eval-runner/base-run/prebuild/p-many" || len(many.Unlocked) != 2 || many.Unlocked[0].WarmSandbox || many.Unlocked[0].SetupCost != 60 || !many.Unlocked[1].WarmSandbox {
		t.Fatalf("top action = %+v, want p-many with cold(60) then warm", many)
	}
	baseRun.Status.Prebuilds[0].Phase = v1alpha1.PrebuildPhaseCompleted
	if after := reconciler.collectPendingKindPrebuildRank(baseRun, buildEvalSetPlan(manifest), map[string]string{"superseded": "newer"}, sandboxes); len(after.Ranked) != 3 || after.Ranked[2].Action.ID != "eval-runner/base-run/prebuild/p-one" {
		t.Fatalf("after base complete: ranked = %+v, want 3 including needs-base", after.Ranked)
	}

	// 2. Gating: competing PR prebuild defers baseline evals and lower-ROI/zero-ROI prebuilds while leaving non-kind and no-competitor unchanged.
	prManifest := &v1alpha1.Manifest{Prebuilds: map[string]v1alpha1.ManifestPrebuild{"pr-build": makePrebuild("builder:v1", kindResources)}, Evals: []v1alpha1.ManifestEval{makeEval("pr1", "", "pr-build", kindResources), makeEval("pr2", "", "pr-build", kindResources)}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Prebuilds: []v1alpha1.PrebuildStatus{{Name: "pr-build", Phase: v1alpha1.PrebuildPhasePending}}, Evals: []v1alpha1.EvalStatus{{ID: "pr1", Phase: v1alpha1.EvalPhasePending}, {ID: "pr2", Phase: v1alpha1.EvalPhasePending}}}}
	baseRun.Status.Prebuilds = baseRun.Status.Prebuilds[1:5]
	reconciler.Client = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(baseRun, prRun).Build()
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
	if granted, release, err := reconciler.reserveRankedKindEvalSlots(t.Context(), baseRun, buildEvalSetPlan(manifest), 4, 1); err != nil || granted != 0 {
		t.Fatalf("reserveRankedKindEvalSlots = (%d, %v), want (0, nil)", granted, err)
	} else {
		release()
	}
	var logMu sync.Mutex
	var logs []string
	ctx := log.IntoContext(t.Context(), funcr.New(func(prefix, args string) { logMu.Lock(); logs = append(logs, args); logMu.Unlock() }, funcr.Options{Verbosity: 1}))
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: baseRun.Namespace, Name: baseRun.Name}}
	prebuildResult, err := reconciler.reconcilePrebuilds(ctx, req, baseRun, manifest, nil, false)
	if err != nil {
		t.Fatalf("reconcilePrebuilds: %v", err)
	}
	phases, joinedLogs := prebuildPhaseByName(baseRun.Status.Prebuilds), strings.Join(logs, "\n")
	if phases["p-many"] != v1alpha1.PrebuildPhaseRunning || phases["p-one"] != v1alpha1.PrebuildPhasePending || phases["p-zero"] != v1alpha1.PrebuildPhasePending || phases["p-cpu"] != v1alpha1.PrebuildPhaseRunning ||
		!prebuildResult.waitingForPod || reconciler.reservedKindSlots != 0 || !strings.Contains(joinedLogs, "waiting eval-runner/pr-42/prebuild/pr-build") || !strings.Contains(joinedLogs, "no positive-value work unlocked") {
		t.Fatalf("phases=%v waitingForPod=%v reserved=%d logs=%v", phases, prebuildResult.waitingForPod, reconciler.reservedKindSlots, logs)
	}
	if err := reconciler.Delete(t.Context(), prRun); err != nil {
		t.Fatalf("delete prRun: %v", err)
	}
	if _, err := reconciler.reconcilePrebuilds(ctx, req, baseRun, manifest, nil, false); err != nil {
		t.Fatalf("reconcilePrebuilds without competitor: %v", err)
	}
	if phases = prebuildPhaseByName(baseRun.Status.Prebuilds); phases["p-one"] != v1alpha1.PrebuildPhaseRunning || phases["p-zero"] != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("phases without competitor = %v, want p-one and p-zero Running", phases)
	}
}
