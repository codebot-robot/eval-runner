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
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func TestResourceSlotRanking_Pure(t *testing.T) {
	reconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 4}}
	manifestEval := v1alpha1.ManifestEval{ID: "k1", Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}}}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-5", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 5}}}
	topUpRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "topup-3", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main", consumer.LabelTopUp: "3"}}}

	prAction := reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false)
	baseAction := reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false)
	topUpAction := reconciler.buildEvalAction(topUpRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false)
	if baseAction.ExecutionCost != 5*prAction.ExecutionCost || scheduler.Score(prAction).ROI <= scheduler.Score(baseAction).ROI {
		t.Fatalf("unexpected sample-cost scaling: pr=(cost=%.1f roi=%.6f) base=(cost=%.1f roi=%.6f)", prAction.ExecutionCost, scheduler.Score(prAction).ROI, baseAction.ExecutionCost, scheduler.Score(baseAction).ROI)
	}
	if topUpAction.Origin != scheduler.OriginBranchTopUp || topUpAction.ExistingSamples != 0 {
		t.Fatalf("top-up action = (origin=%s existing=%d), want (branch-topup 0)", topUpAction.Origin, topUpAction.ExistingSamples)
	}
	competing := scheduler.Rank([]scheduler.Action{prAction}).Ranked
	if allowed, reason := allowedPoolSlots(scheduler.Rank([]scheduler.Action{baseAction, baseAction, baseAction}).Ranked, competing, 3); allowed != 2 || reason == "" {
		t.Fatalf("allowedPoolSlots(free=3, 1 higher) = (%d, %q), want (2, non-empty reason)", allowed, reason)
	}
	if allowed, _ := allowedPoolSlots(competing, competing, 1); allowed != 1 {
		t.Fatalf("allowedPoolSlots(equal ROI, free=1) = %d, want 1", allowed)
	}
}

func TestResourceSlotRanking_Reserve(t *testing.T) {
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	baseManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{
		{ID: "k1", Resources: kindResources}, {ID: "k2", Resources: kindResources}, {ID: "k3", Resources: kindResources}, {ID: "p1", Resources: plainResources},
	}}
	prKindManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "k1", Resources: kindResources}}}
	prPlainManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "p1", Resources: plainResources}}}
	baseline := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "baseline", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{
			{ID: "k1", Phase: v1alpha1.EvalPhasePending}, {ID: "k2", Phase: v1alpha1.EvalPhasePending}, {ID: "k3", Phase: v1alpha1.EvalPhasePending}, {ID: "p1", Phase: v1alpha1.EvalPhasePending},
		}},
	}
	zeroPendingRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-done", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "99"}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhaseRunning}}},
	}
	scheme := setupScheme(t)

	for _, testCase := range []struct {
		name              string
		globalMax         int
		maxKind           int
		prManifest        *v1alpha1.Manifest
		prEvalID          string
		prSuperseded      bool
		reservedEvalSlots int
		reservedKindSlots int
		wantSandbox       int
		wantKind          int
		wantRunListCalls  int
		wantLogContains   []string
	}{
		{name: "dind defers for PR and claims leftovers", maxKind: 3, prManifest: prKindManifest, prEvalID: "k1", wantSandbox: 4, wantKind: 2, wantRunListCalls: 1, wantLogContains: []string{"dind", "waiting eval-runner/pr-42/eval/k1"}},
		{name: "dind accounts for reservedKindSlots", maxKind: 3, prManifest: prKindManifest, prEvalID: "k1", reservedKindSlots: 1, wantSandbox: 4, wantKind: 1, wantRunListCalls: 1},
		{name: "dind returns zero when cluster is full", maxKind: 3, prManifest: prKindManifest, prEvalID: "k1", reservedKindSlots: 3, wantSandbox: 4, wantKind: 0, wantRunListCalls: 1},
		{name: "dind ignores superseded PR", maxKind: 3, prManifest: prKindManifest, prEvalID: "k1", prSuperseded: true, wantSandbox: 4, wantKind: 3, wantRunListCalls: 1},
		{name: "sandbox defers for PR plain eval", globalMax: 3, prManifest: prPlainManifest, prEvalID: "p1", wantSandbox: 2, wantKind: 2, wantRunListCalls: 1, wantLogContains: []string{"sandbox", "waiting eval-runner/pr-42/eval/p1"}},
		{name: "sandbox accounts for reservedEvalSlots", globalMax: 3, prManifest: prPlainManifest, prEvalID: "p1", reservedEvalSlots: 1, wantSandbox: 1, wantKind: 1, wantRunListCalls: 1},
		{name: "both pools defer and scan runs once", globalMax: 3, maxKind: 2, prManifest: prKindManifest, prEvalID: "k1", wantSandbox: 2, wantKind: 1, wantRunListCalls: 1, wantLogContains: []string{"sandbox", "dind"}},
		{name: "unset limits skip run scan", prManifest: prKindManifest, prEvalID: "k1", wantSandbox: 4, wantKind: 4, wantRunListCalls: 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			prRun := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: testCase.prEvalID, Phase: v1alpha1.EvalPhasePending}}},
			}
			if testCase.prSuperseded {
				prRun.Status.Conditions = []metav1.Condition{{Type: v1alpha1.ConditionTypeSuperseded, Status: metav1.ConditionTrue, Reason: "Superseded"}}
			}
			runListCalls := 0
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline.DeepCopy(), prRun, zeroPendingRun.DeepCopy()).
				WithInterceptorFuncs(interceptor.Funcs{
					List: func(ctx context.Context, clientWithWatch client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
						if _, isRunList := list.(*v1alpha1.RunList); isRunList {
							runListCalls++
						}
						return clientWithWatch.List(ctx, list, opts...)
					},
				}).Build()
			reconciler := &RunReconciler{
				Client:            kubeClient,
				SandboxNamespace:  "eval-runner-sandbox",
				Config:            ClusterConfig{MaxParallelEvals: 4, GlobalMaxParallelEvals: testCase.globalMax, MaxParallelKindSandboxes: testCase.maxKind},
				reservedEvalSlots: testCase.reservedEvalSlots,
				reservedKindSlots: testCase.reservedKindSlots,
			}
			reconciler.SetCachedManifest(baseline.Namespace, baseline.Name, baseManifest)
			reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, testCase.prManifest)
			var logMu sync.Mutex
			var logs []string
			ctx := log.IntoContext(t.Context(), funcr.New(func(prefix, args string) { logMu.Lock(); logs = append(logs, args); logMu.Unlock() }, funcr.Options{Verbosity: 1}))
			poolScheduler := reconciler.newResourceScheduler(baseline)
			grantedSandbox, grantedKind, release, err := poolScheduler.reserveEvalSlots(ctx, buildEvalSetPlan(baseManifest), 4)
			if err != nil {
				t.Fatalf("reserveEvalSlots: %v", err)
			}
			defer release()
			if grantedSandbox != testCase.wantSandbox || grantedKind != testCase.wantKind || runListCalls != testCase.wantRunListCalls {
				t.Fatalf("got (sandbox=%d kind=%d runLists=%d), want (%d %d %d)", grantedSandbox, grantedKind, runListCalls, testCase.wantSandbox, testCase.wantKind, testCase.wantRunListCalls)
			}
			joinedLogs := strings.Join(logs, "\n")
			for _, snippet := range testCase.wantLogContains {
				if !strings.Contains(joinedLogs, snippet) {
					t.Fatalf("logs %q missing %q", joinedLogs, snippet)
				}
			}
		})
	}
}

func TestWarmSandboxYield_Pure(t *testing.T) {
	reconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 4}}
	manifestEval := v1alpha1.ManifestEval{ID: "k1", Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1"}}}
	baseRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}}

	warmHigh := scheduler.Score(reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 300, true))
	warmLow := scheduler.Score(reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "k2", SamplesDone: 4}, manifestEval, 300, true))
	coldPRFast := scheduler.Score(reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 0, false))
	coldPRSlow := scheduler.Score(reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, 300, false))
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
	evalSetSandboxCR := func(name string, kindNode bool) *sandboxv1beta1.Sandbox {
		var nodeSelector map[string]string
		if kindNode {
			nodeSelector = map[string]string{discovery.KindNodeSelectorLabel: "true"}
		}
		return &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: map[string]string{discovery.LabelRole: discovery.RoleEvalSet}},
			Spec: sandboxv1beta1.SandboxSpec{SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				PodTemplate: sandboxv1beta1.PodTemplate{Spec: corev1.PodSpec{NodeSelector: nodeSelector}},
			}},
		}
	}
	scheme := setupScheme(t)
	setup300 := 300

	for _, testCase := range []struct {
		name              string
		globalMax         int
		maxKind           int
		reservedKindSlots int
		lowSamplesDone    int
		plainSamplesDone  int
		prPlainOnly       bool
		prSetupSeconds    *int
		wantKeptEvals     []string
		wantDeletedCR     string
		wantStateChanged  bool
		wantLogPool       string
	}{
		{name: "dind yields lowest warm-ROI sandbox when full", maxKind: 3, lowSamplesDone: 4, wantKeptEvals: []string{"k-high", "plain-1"}, wantDeletedCR: "sb-low", wantStateChanged: true, wantLogPool: "dind"},
		{name: "dind free slot covers competing PR", maxKind: 4, lowSamplesDone: 4, wantKeptEvals: []string{"k-high", "k-low", "plain-1"}},
		{name: "dind accounts for reservedKindSlots", maxKind: 4, reservedKindSlots: 1, lowSamplesDone: 4, wantKeptEvals: []string{"k-high", "plain-1"}, wantDeletedCR: "sb-low", wantStateChanged: true, wantLogPool: "dind"},
		{name: "dind keeps warm sandbox when competing cold setup lowers ROI", maxKind: 3, prSetupSeconds: &setup300, wantKeptEvals: []string{"k-high", "k-low", "plain-1"}},
		{name: "sandbox yields lowest warm-ROI plain sandbox when full", globalMax: 4, plainSamplesDone: 4, prPlainOnly: true, wantKeptEvals: []string{"k-high", "k-low"}, wantDeletedCR: "sb-plain", wantStateChanged: true, wantLogPool: "sandbox"},
		{name: "both pools saturated yields single DinD sandbox without over-yielding plain", globalMax: 4, maxKind: 3, lowSamplesDone: 4, plainSamplesDone: 4, wantKeptEvals: []string{"k-high", "plain-1"}, wantDeletedCR: "sb-low", wantStateChanged: true, wantLogPool: "dind"},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			baseline := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "baseline", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
			}
			prRun := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "pr1", Phase: v1alpha1.EvalPhasePending}}},
			}
			prResources := kindResources
			if testCase.prPlainOnly {
				prResources = plainResources
			}
			prManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "pr1", Image: "img:v1", Command: []string{"run"}, Resources: prResources}}}
			if testCase.prSetupSeconds != nil {
				prManifest.EvalSets = []v1alpha1.ManifestEvalSet{{Name: "pr-kind", Image: "img:v1", Resources: prResources, SetupCommand: []string{"setup"}, SetupTimeoutSeconds: testCase.prSetupSeconds}}
				prManifest.Evals[0].EvalSet = "pr-kind"
			}
			busyCR, highCR, lowCR, plainCR := evalSetSandboxCR("sb-busy", true), evalSetSandboxCR("sb-high", true), evalSetSandboxCR("sb-low", true), evalSetSandboxCR("sb-plain", false)
			kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseline, prRun, busyCR, highCR, lowCR, plainCR).Build()
			reconciler := &RunReconciler{
				Client: kubeClient, SandboxNamespace: "eval-runner-sandbox",
				Config:            ClusterConfig{MaxParallelEvals: 4, GlobalMaxParallelEvals: testCase.globalMax, MaxParallelKindSandboxes: testCase.maxKind},
				reservedKindSlots: testCase.reservedKindSlots,
			}
			reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)

			kindPool := &evalSetPool{taskSetName: "kind-set", sandboxes: map[string]*warmSandbox{
				"busy": {sandboxID: "busy", sandboxName: busyCR.Name, state: v1alpha1.EvalSetSandboxStateBusy},
				"high": {sandboxID: "high", sandboxName: highCR.Name, state: v1alpha1.EvalSetSandboxStateIdle},
				"low":  {sandboxID: "low", sandboxName: lowCR.Name, state: v1alpha1.EvalSetSandboxStateIdle},
			}}
			plainPool := &evalSetPool{taskSetName: "plain-set", sandboxes: map[string]*warmSandbox{"plain": {sandboxID: "plain", sandboxName: plainCR.Name, state: v1alpha1.EvalSetSandboxStateIdle}}}
			dispatches := []pendingLeaseDispatch{
				{taskSetName: "kind-set", pool: kindPool, warm: kindPool.sandboxes["high"], kubernetesSandbox: highCR, selectedTask: v1alpha1.EvalStatus{ID: "k-high"}, manifestTask: baseManifest.Evals[0]},
				{taskSetName: "kind-set", pool: kindPool, warm: kindPool.sandboxes["low"], kubernetesSandbox: lowCR, selectedTask: v1alpha1.EvalStatus{ID: "k-low", SamplesDone: testCase.lowSamplesDone}, manifestTask: baseManifest.Evals[1]},
				{taskSetName: "plain-set", pool: plainPool, warm: plainPool.sandboxes["plain"], kubernetesSandbox: plainCR, selectedTask: v1alpha1.EvalStatus{ID: "plain-1", SamplesDone: testCase.plainSamplesDone}, manifestTask: baseManifest.Evals[2]},
			}
			var logMu sync.Mutex
			var logs []string
			ctx := log.IntoContext(t.Context(), funcr.New(func(prefix, args string) { logMu.Lock(); logs = append(logs, args); logMu.Unlock() }, funcr.Options{Verbosity: 1}))
			var result evalSetReconcileResult
			kept, err := reconciler.newResourceScheduler(baseline).yieldIdleWarmSandboxes(ctx, buildEvalSetPlan(baseManifest), dispatches, &result)
			if err != nil {
				t.Fatalf("yieldIdleWarmSandboxes: %v", err)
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
			if testCase.wantDeletedCR != "" {
				getErr := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: testCase.wantDeletedCR}, &sandboxv1beta1.Sandbox{})
				if !apierrors.IsNotFound(getErr) {
					t.Fatalf("expected sandbox %q to be deleted, getErr=%v", testCase.wantDeletedCR, getErr)
				}
				if joinedLogs := strings.Join(logs, "\n"); !strings.Contains(joinedLogs, testCase.wantLogPool) || !strings.Contains(joinedLogs, "waiting eval-runner/pr-42/eval/pr1") {
					t.Fatalf("yield logs %q missing pool %q or waiting reason", joinedLogs, testCase.wantLogPool)
				}
			}
		})
	}
}

func TestResourceSlotRanking_PrebuildActionsAndGating(t *testing.T) {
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
	reconciler := &RunReconciler{InstanceID: "inst-1", Scheme: scheme, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, GlobalMaxParallelEvals: 4, MaxParallelKindSandboxes: 2, ImageRegistry: "registry.example.com/evals"}}
	dindPool, _ := reconciler.newResourceScheduler(baseRun).poolByName(resourcePoolDinD)
	sandboxes := map[string]sandboxv1beta1.Sandbox{"has-sandbox": {ObjectMeta: metav1.ObjectMeta{Annotations: map[string]string{discovery.AnnotationControllerInstance: "inst-1"}}}}
	ranked := reconciler.collectPendingPrebuildRank(baseRun, buildEvalSetPlan(manifest), dindPool, map[string]string{"superseded": "newer"}, sandboxes)
	if len(ranked.Ranked) != 3 || len(ranked.Skipped) != 1 || ranked.Skipped[0].Action.ID != "eval-runner/base-run/prebuild/p-zero" {
		t.Fatalf("rank = (%d ranked, %+v skipped), want 3 ranked and [p-zero] skipped", len(ranked.Ranked), ranked.Skipped)
	}
	if many := ranked.Ranked[0].Action; many.ID != "eval-runner/base-run/prebuild/p-many" || len(many.Unlocked) != 2 || many.Unlocked[0].WarmSandbox || many.Unlocked[0].SetupCost != 60 || !many.Unlocked[1].WarmSandbox {
		t.Fatalf("top action = %+v, want p-many with cold(60) then warm", many)
	}
	baseRun.Status.Prebuilds[0].Phase = v1alpha1.PrebuildPhaseCompleted
	if after := reconciler.collectPendingPrebuildRank(baseRun, buildEvalSetPlan(manifest), dindPool, map[string]string{"superseded": "newer"}, sandboxes); len(after.Ranked) != 3 || after.Ranked[2].Action.ID != "eval-runner/base-run/prebuild/p-one" {
		t.Fatalf("after base complete: ranked = %+v, want 3 including needs-base", after.Ranked)
	}

	// 2. Gating: competing PR prebuild defers baseline evals and lower-ROI/zero-ROI DinD prebuilds while leaving non-DinD and no-competitor unchanged.
	prManifest := &v1alpha1.Manifest{Prebuilds: map[string]v1alpha1.ManifestPrebuild{"pr-build": makePrebuild("builder:v1", kindResources)}, Evals: []v1alpha1.ManifestEval{makeEval("pr1", "", "pr-build", kindResources), makeEval("pr2", "", "pr-build", kindResources)}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Prebuilds: []v1alpha1.PrebuildStatus{{Name: "pr-build", Phase: v1alpha1.PrebuildPhasePending}}, Evals: []v1alpha1.EvalStatus{{ID: "pr1", Phase: v1alpha1.EvalPhasePending}, {ID: "pr2", Phase: v1alpha1.EvalPhasePending}}}}
	baseRun.Status.Prebuilds = baseRun.Status.Prebuilds[1:5]
	reconciler.Client = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(baseRun, prRun).Build()
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
	reconciler.Config.MaxParallelKindSandboxes = 1
	if _, grantedKind, release, err := reconciler.newResourceScheduler(baseRun).reserveEvalSlots(t.Context(), buildEvalSetPlan(manifest), 4); err != nil || grantedKind != 0 {
		t.Fatalf("reserveEvalSlots = (kind=%d, %v), want (0, nil)", grantedKind, err)
	} else {
		release()
	}
	reconciler.Config.MaxParallelKindSandboxes = 2
	var logMu sync.Mutex
	var logs []string
	ctx := log.IntoContext(t.Context(), funcr.New(func(prefix, args string) { logMu.Lock(); logs = append(logs, args); logMu.Unlock() }, funcr.Options{Verbosity: 1}))
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: baseRun.Namespace, Name: baseRun.Name}}
	prebuildResult, err := reconciler.reconcilePrebuilds(ctx, req, baseRun, manifest, nil, false, reconciler.newResourceScheduler(baseRun))
	if err != nil {
		t.Fatalf("reconcilePrebuilds: %v", err)
	}
	phases, joinedLogs := prebuildPhaseByName(baseRun.Status.Prebuilds), strings.Join(logs, "\n")
	if phases["p-many"] != v1alpha1.PrebuildPhaseRunning || phases["p-one"] != v1alpha1.PrebuildPhasePending || phases["p-zero"] != v1alpha1.PrebuildPhasePending || phases["p-cpu"] != v1alpha1.PrebuildPhaseRunning ||
		!prebuildResult.waitingForPod || reconciler.reservedKindSlots != 0 || !strings.Contains(joinedLogs, "dind") || !strings.Contains(joinedLogs, "waiting eval-runner/pr-42/prebuild/pr-build") || !strings.Contains(joinedLogs, "no positive-value work unlocked") {
		t.Fatalf("phases=%v waitingForPod=%v reserved=%d logs=%v", phases, prebuildResult.waitingForPod, reconciler.reservedKindSlots, logs)
	}
	if err := reconciler.Delete(t.Context(), prRun); err != nil {
		t.Fatalf("delete prRun: %v", err)
	}
	if _, err := reconciler.reconcilePrebuilds(ctx, req, baseRun, manifest, nil, false, reconciler.newResourceScheduler(baseRun)); err != nil {
		t.Fatalf("reconcilePrebuilds without competitor: %v", err)
	}
	if phases = prebuildPhaseByName(baseRun.Status.Prebuilds); phases["p-one"] != v1alpha1.PrebuildPhaseRunning || phases["p-zero"] != v1alpha1.PrebuildPhaseRunning {
		t.Fatalf("phases without competitor = %v, want p-one and p-zero Running", phases)
	}
}
