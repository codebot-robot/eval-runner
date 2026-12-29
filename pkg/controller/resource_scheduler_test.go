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
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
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
	headRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-1", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}}}
	backfillRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-1-bf", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "1", LabelRole: RoleCandidateBackfill}}, Spec: v1alpha1.RunSpec{SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}}}
	topUpRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "topup-3", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main", consumer.LabelTopUp: "3"}}}

	prMatchedAction := reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, v1alpha1.ComparisonEvalAffinityMatched, nil, 0, false)
	prAction := reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, v1alpha1.ComparisonEvalAffinityAlways, nil, 0, false)
	prUnmatchedAction := reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, v1alpha1.ComparisonEvalAffinityUnmatched, nil, 0, false)
	baseAction := reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 0, false)
	headAction := reconciler.buildEvalAction(headRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 0, false)
	backfillAction := reconciler.buildEvalAction(backfillRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, v1alpha1.ComparisonEvalAffinityMatched, nil, 0, false)
	topUpAction := reconciler.buildEvalAction(topUpRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 0, false)
	if prUnknown := reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 0, false); prMatchedAction.Origin != scheduler.OriginPullRequestMatched || prAction.Origin != scheduler.OriginPullRequest || prUnknown.Origin != scheduler.OriginPullRequest || prUnmatchedAction.Origin != scheduler.OriginPullRequestUnmatched ||
		scheduler.Score(prMatchedAction).ROI <= scheduler.Score(prAction).ROI || scheduler.Score(prAction).ROI <= scheduler.Score(prUnmatchedAction).ROI || scheduler.Score(prUnmatchedAction).ROI <= scheduler.Score(headAction).ROI {
		t.Fatalf("unexpected PR affinity mapping/ROI: matched=%s always=%s unknown=%s unmatched=%s", prMatchedAction.Origin, prAction.Origin, prUnknown.Origin, prUnmatchedAction.Origin)
	}
	if baseAction.ExecutionCost != 5*prAction.ExecutionCost || scheduler.Score(prAction).ROI <= scheduler.Score(baseAction).ROI {
		t.Fatalf("unexpected sample-cost scaling: pr=(cost=%.1f roi=%.6f) base=(cost=%.1f roi=%.6f)", prAction.ExecutionCost, scheduler.Score(prAction).ROI, baseAction.ExecutionCost, scheduler.Score(baseAction).ROI)
	}
	if backfillAction.Origin != scheduler.OriginPullRequestBackfill || scheduler.Score(backfillAction).ROI >= scheduler.Score(headAction).ROI || scheduler.Score(backfillAction).ROI <= scheduler.Score(topUpAction).ROI {
		t.Fatalf("unexpected backfill ROI: backfill=(origin=%s roi=%.6f) head=%.6f topup=%.6f", backfillAction.Origin, scheduler.Score(backfillAction).ROI, scheduler.Score(headAction).ROI, scheduler.Score(topUpAction).ROI)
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
	prMixedManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "k1", Resources: kindResources}, {ID: "p1", Resources: plainResources}}}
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
		prEvalIDs         []string
		prSuperseded      bool
		reservedEvalSlots int
		reservedKindSlots int
		wantBudget        evalSlotBudget
		wantRunListCalls  int
		wantLogContains   []string
	}{
		{name: "dind defers for PR and claims leftovers", maxKind: 3, prManifest: prKindManifest, prEvalIDs: []string{"k1"}, wantBudget: evalSlotBudget{totalSlots: 4, plainSlots: 4, kindSlots: 2}, wantRunListCalls: 1, wantLogContains: []string{"dind", "waiting eval-runner/pr-42/eval/k1"}},
		{name: "dind accounts for reservedKindSlots", maxKind: 3, prManifest: prKindManifest, prEvalIDs: []string{"k1"}, reservedKindSlots: 1, wantBudget: evalSlotBudget{totalSlots: 4, plainSlots: 4, kindSlots: 1}, wantRunListCalls: 1},
		{name: "dind returns zero when cluster is full", maxKind: 3, prManifest: prKindManifest, prEvalIDs: []string{"k1"}, reservedKindSlots: 3, wantBudget: evalSlotBudget{totalSlots: 4, plainSlots: 4, kindSlots: 0}, wantRunListCalls: 1},
		{name: "dind ignores superseded PR", maxKind: 3, prManifest: prKindManifest, prEvalIDs: []string{"k1"}, prSuperseded: true, wantBudget: evalSlotBudget{totalSlots: 4, plainSlots: 4, kindSlots: 3}, wantRunListCalls: 1},
		{name: "sandbox defers for PR plain eval", globalMax: 3, prManifest: prPlainManifest, prEvalIDs: []string{"p1"}, wantBudget: fullEvalSlotBudget(2), wantRunListCalls: 1, wantLogContains: []string{"sandbox", "waiting eval-runner/pr-42/eval/p1"}},
		{name: "sandbox accounts for reservedEvalSlots", globalMax: 3, prManifest: prPlainManifest, prEvalIDs: []string{"p1"}, reservedEvalSlots: 1, wantBudget: fullEvalSlotBudget(1), wantRunListCalls: 1},
		{name: "both pools defer independently and scan runs once", globalMax: 1, maxKind: 2, prManifest: prMixedManifest, prEvalIDs: []string{"k1", "p1"}, wantBudget: evalSlotBudget{totalSlots: 1, plainSlots: 0, kindSlots: 1}, wantRunListCalls: 1, wantLogContains: []string{"sandbox", "dind"}},
		{name: "unset limits skip run scan", prManifest: prKindManifest, prEvalIDs: []string{"k1"}, wantBudget: fullEvalSlotBudget(4), wantRunListCalls: 0},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			prEvals := make([]v1alpha1.EvalStatus, len(testCase.prEvalIDs))
			for i, evalID := range testCase.prEvalIDs {
				prEvals[i] = v1alpha1.EvalStatus{ID: evalID, Phase: v1alpha1.EvalPhasePending}
			}
			prRun := &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}},
				Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: prEvals},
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
			budget, release, err := poolScheduler.reserveEvalSlots(ctx, buildEvalSetPlan(baseManifest), 4)
			if err != nil {
				t.Fatalf("reserveEvalSlots: %v", err)
			}
			defer release()
			if budget != testCase.wantBudget || runListCalls != testCase.wantRunListCalls {
				t.Fatalf("got (budget=%+v runLists=%d), want (%+v %d)", budget, runListCalls, testCase.wantBudget, testCase.wantRunListCalls)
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

	warmHigh := scheduler.Score(reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 300, true))
	warmLow := scheduler.Score(reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "k2", SamplesDone: 4}, manifestEval, "", nil, 300, true))
	coldPRFast := scheduler.Score(reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 0, false))
	coldPRSlow := scheduler.Score(reconciler.buildEvalAction(prRun, v1alpha1.EvalStatus{ID: "k1"}, manifestEval, "", nil, 300, false))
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
	ranked := reconciler.collectPendingPrebuildRank(baseRun, buildEvalSetPlan(manifest), dindPool, map[string]string{"superseded": "newer"}, sandboxes, nil, nil)
	if len(ranked.Ranked) != 3 || len(ranked.Skipped) != 1 || ranked.Skipped[0].Action.ID != "eval-runner/base-run/prebuild/p-zero" {
		t.Fatalf("rank = (%d ranked, %+v skipped), want 3 ranked and [p-zero] skipped", len(ranked.Ranked), ranked.Skipped)
	}
	if many := ranked.Ranked[0].Action; many.ID != "eval-runner/base-run/prebuild/p-many" || len(many.Unlocked) != 2 || many.Unlocked[0].WarmSandbox || many.Unlocked[0].SetupCost != 60 || !many.Unlocked[1].WarmSandbox {
		t.Fatalf("top action = %+v, want p-many with cold(60) then warm", many)
	}
	baseRun.Status.Prebuilds[0].Phase = v1alpha1.PrebuildPhaseCompleted
	if after := reconciler.collectPendingPrebuildRank(baseRun, buildEvalSetPlan(manifest), dindPool, map[string]string{"superseded": "newer"}, sandboxes, nil, nil); len(after.Ranked) != 3 || after.Ranked[2].Action.ID != "eval-runner/base-run/prebuild/p-one" {
		t.Fatalf("after base complete: ranked = %+v, want 3 including needs-base", after.Ranked)
	}

	// 2. Gating: competing PR prebuild defers baseline evals and lower-ROI/zero-ROI DinD prebuilds while leaving non-DinD and no-competitor unchanged.
	prManifest := &v1alpha1.Manifest{Prebuilds: map[string]v1alpha1.ManifestPrebuild{"pr-build": makePrebuild("builder:v1", kindResources)}, Evals: []v1alpha1.ManifestEval{makeEval("pr1", "", "pr-build", kindResources), makeEval("pr2", "", "pr-build", kindResources)}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Prebuilds: []v1alpha1.PrebuildStatus{{Name: "pr-build", Phase: v1alpha1.PrebuildPhasePending}}, Evals: []v1alpha1.EvalStatus{{ID: "pr1", Phase: v1alpha1.EvalPhasePending}, {ID: "pr2", Phase: v1alpha1.EvalPhasePending}}}}
	baseRun.Status.Prebuilds = baseRun.Status.Prebuilds[1:5]
	reconciler.Client = fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(baseRun, prRun).Build()
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
	reconciler.Config.MaxParallelKindSandboxes = 1
	if budget, release, err := reconciler.newResourceScheduler(baseRun).reserveEvalSlots(t.Context(), buildEvalSetPlan(manifest), 4); err != nil || budget.kindSlots != 0 {
		t.Fatalf("reserveEvalSlots = (kind=%d, %v), want (0, nil)", budget.kindSlots, err)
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

func TestPooledResourceScheduling(t *testing.T) {
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	scheme := setupScheme(t)
	gcpResources, gkeResources, plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeGCPProject}}, []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeGKECluster}}, []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	clusterOne, clusterTwo := "projects/eval-fleet/locations/us-central1/clusters/c1", "projects/eval-fleet/locations/us-central1/clusters/c2"
	makePooledResource := func(resourceType, resourceName, evalSet, sandboxName string, leased, labeled bool) *v1alpha1.PooledResource {
		resource := &v1alpha1.PooledResource{ObjectMeta: metav1.ObjectMeta{Name: PooledResourceName(resourceType, resourceName), Namespace: "eval-runner"}, Spec: v1alpha1.PooledResourceSpec{Type: resourceType, ResourceName: resourceName}, Status: v1alpha1.PooledResourceStatus{State: v1alpha1.PooledResourceStateAvailable}}
		if labeled {
			resource.Labels = map[string]string{v1alpha1.LabelPooledResourceType: resourceType}
		}
		if leased {
			resource.Status = v1alpha1.PooledResourceStatus{State: v1alpha1.PooledResourceStateLeased, RunName: "baseline", EvalSetName: evalSet, SandboxName: sandboxName}
		}
		return resource
	}
	baseManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "gcp-set", Image: "img:v1", Resources: gcpResources}, {Name: "gke-set", Image: "img:v1", Resources: gkeResources}, {Name: "plain-set", Image: "img:v1", Resources: plainResources}},
		Evals:    []v1alpha1.ManifestEval{{ID: "g1", Resources: gcpResources}, {ID: "g2", Resources: gcpResources}, {ID: "g-low", Image: "img:v1", Command: []string{"run"}, Resources: gcpResources, EvalSet: "gcp-set"}, {ID: "k-low", Image: "img:v1", Command: []string{"run"}, Resources: gkeResources, EvalSet: "gke-set"}, {ID: "p-low", Image: "img:v1", Command: []string{"run"}, Resources: plainResources, EvalSet: "plain-set"}},
	}
	prManifest, basePlan := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "pr-gcp", Resources: gcpResources}, {ID: "pr-gke", Resources: gkeResources}}}, buildEvalSetPlan(baseManifest)

	// 1. Live uncached (active, limit) snapshot, stale-cache fallback for config pools, and omitted empty types.
	availableProject := makePooledResource(v1alpha1.ResourceTypeGCPProject, "proj-2", "", "", false, false)
	liveClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(makePooledResource(v1alpha1.ResourceTypeGCPProject, "proj-1", "", "", true, true), availableProject).Build()
	staleReconciler := &RunReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).Build(), APIReader: liveClient, Config: ClusterConfig{GCPProjectPool: []string{"proj-1", "proj-2"}}, pooledResourcesSynced: true, pooledResourcesSyncedSignature: pooledResourcePoolSignature([]string{"proj-1", "proj-2"}, nil)}
	staleScheduler := staleReconciler.newResourceScheduler(&v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base", Namespace: "eval-runner"}})
	must(staleScheduler.ensurePools(t.Context()))
	gcpPool, gcpExists := staleScheduler.poolByName(v1alpha1.ResourceTypeGCPProject)
	_, gkeExists := staleScheduler.poolByName(v1alpha1.ResourceTypeGKECluster)
	freeBefore, limitBefore, errBefore := staleReconciler.resourcePoolRemainingSlots(t.Context(), gcpPool)
	must(liveClient.Delete(t.Context(), availableProject))
	freeAfter, limitAfter, errAfter := staleReconciler.resourcePoolRemainingSlots(t.Context(), gcpPool)
	allowedMissing, releaseMissing, errMissing := staleScheduler.reservePooledResourceLease(t.Context(), v1alpha1.ResourceTypeGKECluster, scheduler.Action{})
	releaseMissing()
	if !gcpExists || gkeExists || errBefore != nil || freeBefore != 1 || limitBefore != 2 || errAfter != nil || freeAfter != 0 || limitAfter != 1 || errMissing != nil || !allowedMissing {
		t.Fatalf("live usage/discovery: gcp=%v gke=%v before=(%d/%d %v) after=(%d/%d %v) missing=(%v %v)", gcpExists, gkeExists, freeBefore, limitBefore, errBefore, freeAfter, limitAfter, errAfter, allowedMissing, errMissing)
	}

	// 2. Lease gating (standalone gcp-project + warm evalSet gke-cluster) reuses single Run scan and logs V(1) reason.
	baseline := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "baseline", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "g1", Phase: v1alpha1.EvalPhasePending}, {ID: "g2", Phase: v1alpha1.EvalPhasePending}, {ID: "k-low", EvalSet: "gke-set", Phase: v1alpha1.EvalPhasePending}}}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "pr-gcp", Phase: v1alpha1.EvalPhasePending}, {ID: "pr-gke", Phase: v1alpha1.EvalPhasePending}}}}
	runListCalls := 0
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.PooledResource{}).WithObjects(baseline, prRun, makePooledResource(v1alpha1.ResourceTypeGCPProject, "proj-1", "", "", false, true), makePooledResource(v1alpha1.ResourceTypeGCPProject, "proj-2", "", "", false, true), makePooledResource(v1alpha1.ResourceTypeGKECluster, clusterOne, "", "", false, true)).WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, underlying client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
		if _, isRunList := list.(*v1alpha1.RunList); isRunList {
			runListCalls++
		}
		return underlying.List(ctx, list, opts...)
	}}).Build()
	reconciler := &RunReconciler{Client: kubeClient, APIReader: kubeClient, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, GlobalMaxParallelEvals: 6}}
	reconciler.SetCachedManifest(baseline.Namespace, baseline.Name, baseManifest)
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, prManifest)
	var logs []string
	ctx := log.IntoContext(t.Context(), funcr.New(func(_, args string) { logs = append(logs, args) }, funcr.Options{Verbosity: 1}))
	poolScheduler := reconciler.newResourceScheduler(baseline)
	_, releaseSandbox, errSandbox := poolScheduler.reserveEvalSlots(ctx, basePlan, 4)
	allowedFirst, releaseFirst, errFirst := poolScheduler.reservePooledResourceLease(ctx, v1alpha1.ResourceTypeGCPProject, reconciler.buildEvalAction(baseline, baseline.Status.Evals[0], baseManifest.Evals[0], "", nil, 0, false))
	allowedSecond, releaseSecond, errSecond := poolScheduler.reservePooledResourceLease(ctx, v1alpha1.ResourceTypeGCPProject, reconciler.buildEvalAction(baseline, baseline.Status.Evals[1], baseManifest.Evals[1], "", nil, 0, false))
	evalSetAction, ok := reconciler.evalSetBootAction(baseline, basePlan, "gke-set", &evalSetPool{taskSetName: "gke-set"}, nil, 0, nil, nil)
	allowedCluster, releaseCluster, errCluster := poolScheduler.reservePooledResourceLease(ctx, v1alpha1.ResourceTypeGKECluster, evalSetAction)
	baselineRunListCalls := runListCalls
	allowedPR, releasePR, errPR := reconciler.newResourceScheduler(prRun).reservePooledResourceLease(ctx, v1alpha1.ResourceTypeGKECluster, reconciler.buildEvalAction(prRun, prRun.Status.Evals[1], prManifest.Evals[1], "", nil, 0, false))
	combineReleases([]func(){releaseSandbox, releaseFirst, releaseSecond, releaseCluster, releasePR})()
	if joined := strings.Join(logs, "\n"); errSandbox != nil || errFirst != nil || errSecond != nil || errCluster != nil || errPR != nil || !ok || !allowedFirst || allowedSecond || allowedCluster || !allowedPR || baselineRunListCalls != 1 || !strings.Contains(joined, "gcp-project") || !strings.Contains(joined, "waiting eval-runner/pr-42/eval/pr-gcp") || !strings.Contains(joined, "gke-cluster") || !strings.Contains(joined, "waiting eval-runner/pr-42/eval/pr-gke") {
		t.Fatalf("gating=(first:%v second:%v cluster:%v pr:%v ok:%v runLists:%d errs:%v/%v/%v/%v/%v logs:%q)", allowedFirst, allowedSecond, allowedCluster, allowedPR, ok, baselineRunListCalls, errSandbox, errFirst, errSecond, errCluster, errPR, joined)
	}

	// 3. Saturated gcp-project/gke-cluster pools yield idle warm evalSet sandboxes, release leases, keep Busy/plain intact.
	newSandbox := func(name string) *sandboxv1beta1.Sandbox {
		return &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: map[string]string{discovery.LabelRole: discovery.RoleEvalSet}}}
	}
	busySandbox, gcpIdleSandbox, gkeIdleSandbox, plainSandbox := newSandbox("sb-busy"), newSandbox("sb-gcp-idle"), newSandbox("sb-gke-idle"), newSandbox("sb-plain")
	gcpIdleResource, gkeLeasedResource, gkeFreeResource := makePooledResource(v1alpha1.ResourceTypeGCPProject, "proj-idle", "gcp-set", gcpIdleSandbox.Name, true, true), makePooledResource(v1alpha1.ResourceTypeGKECluster, clusterOne, "gke-set", gkeIdleSandbox.Name, true, true), makePooledResource(v1alpha1.ResourceTypeGKECluster, clusterTwo, "", "", false, true)
	prRun.Status.Evals = []v1alpha1.EvalStatus{{ID: "pr-gcp", Phase: v1alpha1.EvalPhasePending}}
	yieldClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.PooledResource{}).WithObjects(baseline, prRun, busySandbox, gcpIdleSandbox, gkeIdleSandbox, plainSandbox, makePooledResource(v1alpha1.ResourceTypeGCPProject, "proj-busy", "gcp-set", busySandbox.Name, true, true), gcpIdleResource, gkeLeasedResource, gkeFreeResource).Build()
	reconciler.Client, reconciler.APIReader, reconciler.Config.GlobalMaxParallelEvals = yieldClient, yieldClient, 4
	gcpEvalSetPool := &evalSetPool{taskSetName: "gcp-set", sandboxes: map[string]*warmSandbox{"busy": {sandboxID: "busy", sandboxName: busySandbox.Name, state: v1alpha1.EvalSetSandboxStateBusy, gcpProject: "proj-busy"}, "idle": {sandboxID: "idle", sandboxName: gcpIdleSandbox.Name, state: v1alpha1.EvalSetSandboxStateIdle, gcpProject: "proj-idle"}}}
	gkeIdleWarm, plainIdleWarm := &warmSandbox{sandboxID: "idle", sandboxName: gkeIdleSandbox.Name, state: v1alpha1.EvalSetSandboxStateIdle, gkeCluster: clusterOne}, &warmSandbox{sandboxID: "idle", sandboxName: plainSandbox.Name, state: v1alpha1.EvalSetSandboxStateIdle}
	dispatches := []pendingLeaseDispatch{{taskSetName: "gcp-set", pool: gcpEvalSetPool, warm: gcpEvalSetPool.sandboxes["idle"], kubernetesSandbox: gcpIdleSandbox, selectedTask: v1alpha1.EvalStatus{ID: "g-low", SamplesDone: 4}, manifestTask: baseManifest.Evals[2]}, {taskSetName: "gke-set", pool: &evalSetPool{taskSetName: "gke-set", sandboxes: map[string]*warmSandbox{"idle": gkeIdleWarm}}, warm: gkeIdleWarm, kubernetesSandbox: gkeIdleSandbox, selectedTask: v1alpha1.EvalStatus{ID: "k-low", SamplesDone: 4}, manifestTask: baseManifest.Evals[3]}, {taskSetName: "plain-set", pool: &evalSetPool{taskSetName: "plain-set", sandboxes: map[string]*warmSandbox{"idle": plainIdleWarm}}, warm: plainIdleWarm, kubernetesSandbox: plainSandbox, selectedTask: v1alpha1.EvalStatus{ID: "p-low", SamplesDone: 4}, manifestTask: baseManifest.Evals[4]}}
	var gcpResult, gkeResult evalSetReconcileResult
	var released v1alpha1.PooledResource
	logs = nil
	keptGCP, errGCP := reconciler.newResourceScheduler(baseline).yieldIdleWarmSandboxes(ctx, basePlan, dispatches, &gcpResult)
	must(yieldClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: gcpIdleResource.Name}, &released))
	if errGCP != nil || !gcpResult.stateChanged || len(keptGCP) != 2 || keptGCP[0].selectedTask.ID != "k-low" || keptGCP[1].selectedTask.ID != "p-low" || gcpEvalSetPool.sandboxes["busy"] == nil || released.Status.State != v1alpha1.PooledResourceStateAvailable || !strings.Contains(strings.Join(logs, "\n"), "gcp-project") {
		t.Fatalf("gcp yield: kept=%d changed=%v busy=%v state=%q err=%v logs=%v", len(keptGCP), gcpResult.stateChanged, gcpEvalSetPool.sandboxes["busy"] != nil, released.Status.State, errGCP, logs)
	}
	prRun.Status.Evals, reconciler.Config.GlobalMaxParallelEvals = []v1alpha1.EvalStatus{{ID: "pr-gke", Phase: v1alpha1.EvalPhasePending}}, 0
	must(yieldClient.Status().Update(t.Context(), prRun))
	keptFree, errFree := reconciler.newResourceScheduler(baseline).yieldIdleWarmSandboxes(ctx, basePlan, dispatches[1:2], &evalSetReconcileResult{})
	must(yieldClient.Delete(t.Context(), gkeFreeResource))
	logs = nil
	keptGKE, errGKE := reconciler.newResourceScheduler(baseline).yieldIdleWarmSandboxes(ctx, basePlan, dispatches[1:2], &gkeResult)
	must(yieldClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: gkeLeasedResource.Name}, &released))
	if errFree != nil || len(keptFree) != 1 || errGKE != nil || !gkeResult.stateChanged || len(keptGKE) != 0 || released.Status.State != v1alpha1.PooledResourceStateAvailable || !strings.Contains(strings.Join(logs, "\n"), "gke-cluster") {
		t.Fatalf("gke yield: free=(%d %v) sat=(%d %v %v) state=%q logs=%v", len(keptFree), errFree, len(keptGKE), gkeResult.stateChanged, errGKE, released.Status.State, logs)
	}
}

func TestResourceScheduling_PullRequestAffinity(t *testing.T) {
	ctx, scheme, setup180 := t.Context(), setupScheme(t), 180
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	evalManifest := func(evalID string) *v1alpha1.Manifest {
		return &v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "img:v1", Resources: kindResources, SetupCommand: []string{"setup"}, SetupTimeoutSeconds: &setup180}}, Evals: []v1alpha1.ManifestEval{{ID: evalID, EvalSet: "kind-set", Image: "img:v1", Command: []string{"run"}, Resources: kindResources}}}
	}

	// Pure comparisonEvalAffinity edge cases: stale ObservedCandidateRun, head SHA mismatch, and FallbackReason.
	seedRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-30-newsha", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "30"}}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "newsha"}}}
	staleComparison := &v1alpha1.Comparison{Spec: v1alpha1.ComparisonSpec{Candidate: v1alpha1.ComparisonRunRef{Run: seedRun.Name}, PullRequest: &v1alpha1.PullRequestSpec{HeadSHA: "newsha"}}, Status: v1alpha1.ComparisonStatus{ObservedCandidateRun: "pr-30-oldsha", Evals: []v1alpha1.ComparisonEvalStatus{{ID: "e1", Affinity: v1alpha1.ComparisonEvalAffinityUnmatched}}}}
	if _, resolved := comparisonEvalAffinity(staleComparison, seedRun); resolved {
		t.Fatalf("stale ObservedCandidateRun should not resolve")
	}
	staleComparison.Status.ObservedCandidateRun, staleComparison.Spec.PullRequest.HeadSHA = seedRun.Name, "oldsha"
	if _, resolved := comparisonEvalAffinity(staleComparison, seedRun); resolved {
		t.Fatalf("mismatched HeadSHA should not resolve")
	}
	staleComparison.Spec.PullRequest.HeadSHA, staleComparison.Status.Affinity = "newsha", &v1alpha1.ComparisonAffinityStatus{FallbackReason: "github-error"}
	if affinities, resolved := comparisonEvalAffinity(staleComparison, seedRun); !resolved || len(affinities) != 0 {
		t.Fatalf("FallbackReason = (%v, %v), want (nil, true)", affinities, resolved)
	}

	// Slot allocation, prebuild ranking, warm-sandbox yielding, RoleBaseline exclusion, and seed cache fallback/eviction.
	matchedRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-10-aaaaaaa", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "10"}}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "aaaaaaa"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "e-matched", Phase: v1alpha1.EvalPhasePending}}}}
	otherSeedRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-11-ccccccc", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "11"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "e-always", Phase: v1alpha1.EvalPhasePending}}}}
	unmatchedRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-20-b2-cand", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "20", LabelComparison: "pr-20"}}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{Commit: "bbbbbbb"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "e-unmatched", Phase: v1alpha1.EvalPhasePending}}}}
	matchedComparison := &v1alpha1.Comparison{ObjectMeta: metav1.ObjectMeta{Name: "pr-10", Namespace: "eval-runner"}, Spec: v1alpha1.ComparisonSpec{Candidate: v1alpha1.ComparisonRunRef{Run: matchedRun.Name}}, Status: v1alpha1.ComparisonStatus{ObservedCandidateRun: matchedRun.Name, Evals: []v1alpha1.ComparisonEvalStatus{{ID: "e-matched", Affinity: v1alpha1.ComparisonEvalAffinityMatched}}}}
	unmatchedComparison := &v1alpha1.Comparison{ObjectMeta: metav1.ObjectMeta{Name: "pr-20", Namespace: "eval-runner"}, Status: v1alpha1.ComparisonStatus{Evals: []v1alpha1.ComparisonEvalStatus{{ID: "e-unmatched", Affinity: v1alpha1.ComparisonEvalAffinityUnmatched}}}}
	warmSandboxCR := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: "sb-warm", Namespace: "eval-runner-sandbox", Labels: map[string]string{discovery.LabelRole: discovery.RoleEvalSet}}, Spec: sandboxv1beta1.SandboxSpec{SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{PodTemplate: sandboxv1beta1.PodTemplate{Spec: corev1.PodSpec{NodeSelector: map[string]string{discovery.KindNodeSelectorLabel: "true"}}}}}}
	comparisonListCalls := 0
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(matchedRun, otherSeedRun, unmatchedRun, matchedComparison, unmatchedComparison).
		WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, underlying client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1alpha1.ComparisonList); ok {
				comparisonListCalls++
			}
			return underlying.List(ctx, list, opts...)
		}}).Build()
	reconciler := &RunReconciler{Client: kubeClient, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 1}}
	matchedManifest, alwaysManifest, unmatchedManifest := evalManifest("e-matched"), evalManifest("e-always"), evalManifest("e-unmatched")
	reconciler.SetCachedManifest(matchedRun.Namespace, matchedRun.Name, matchedManifest)
	reconciler.SetCachedManifest(otherSeedRun.Namespace, otherSeedRun.Name, alwaysManifest)
	reconciler.SetCachedManifest(unmatchedRun.Namespace, unmatchedRun.Name, unmatchedManifest)

	unmatchedBudget, releaseUnmatched, errUnmatched := reconciler.newResourceScheduler(unmatchedRun).reserveEvalSlots(ctx, buildEvalSetPlan(unmatchedManifest), 4)
	releaseUnmatched()
	unmatchedComparisonLists := comparisonListCalls
	matchedBudget, releaseMatched, errMatched := reconciler.newResourceScheduler(matchedRun).reserveEvalSlots(ctx, buildEvalSetPlan(matchedManifest), 4)
	releaseMatched()
	if errUnmatched != nil || errMatched != nil || unmatchedBudget.kindSlots != 0 || matchedBudget.kindSlots != 1 || unmatchedComparisonLists != 1 {
		t.Fatalf("slot affinity: unmatched=(%d %v) matched=(%d %v) comparisonLists=%d", unmatchedBudget.kindSlots, errUnmatched, matchedBudget.kindSlots, errMatched, unmatchedComparisonLists)
	}

	prebuildManifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"prebuild-unmatched": {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: kindResources}, "prebuild-matched": {Image: "builder:v1", Command: []string{"build"}, TimeoutSeconds: 120, Resources: kindResources}},
		Evals:     []v1alpha1.ManifestEval{{ID: "e-unmatched", Image: "img:v1", Command: []string{"run"}, Prebuild: "prebuild-unmatched", Resources: kindResources}, {ID: "e-matched", Image: "img:v1", Command: []string{"run"}, Prebuild: "prebuild-matched", Resources: kindResources}},
	}
	prebuildRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-10-prebuild", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "10"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Prebuilds: []v1alpha1.PrebuildStatus{{Name: "prebuild-unmatched", Phase: v1alpha1.PrebuildPhasePending}, {Name: "prebuild-matched", Phase: v1alpha1.PrebuildPhasePending}}, Evals: []v1alpha1.EvalStatus{{ID: "e-unmatched", Phase: v1alpha1.EvalPhasePending}, {ID: "e-matched", Phase: v1alpha1.EvalPhasePending}}}}
	dindPool, _ := reconciler.newResourceScheduler(prebuildRun).poolByName(resourcePoolDinD)
	if prebuildRank := reconciler.collectPendingPrebuildRank(prebuildRun, buildEvalSetPlan(prebuildManifest), dindPool, nil, nil, map[string]string{"e-matched": v1alpha1.ComparisonEvalAffinityMatched, "e-unmatched": v1alpha1.ComparisonEvalAffinityUnmatched}, nil); len(prebuildRank.Ranked) != 2 || prebuildRank.Ranked[0].Action.ID != "eval-runner/pr-10-prebuild/prebuild/prebuild-matched" || prebuildRank.Ranked[0].ROI <= prebuildRank.Ranked[1].ROI {
		t.Fatalf("prebuild affinity ranking = %+v, want prebuild-matched first", prebuildRank.Ranked)
	}

	if err := kubeClient.Create(ctx, warmSandboxCR.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	warmPool := &evalSetPool{taskSetName: "kind-set", sandboxes: map[string]*warmSandbox{"w": {sandboxID: "w", sandboxName: warmSandboxCR.Name, state: v1alpha1.EvalSetSandboxStateIdle}}}
	dispatch := []pendingLeaseDispatch{{taskSetName: "kind-set", pool: warmPool, warm: warmPool.sandboxes["w"], kubernetesSandbox: warmSandboxCR, selectedTask: v1alpha1.EvalStatus{ID: "e-unmatched"}, manifestTask: unmatchedManifest.Evals[0]}}
	var yieldResult evalSetReconcileResult
	if kept, err := reconciler.newResourceScheduler(unmatchedRun).yieldIdleWarmSandboxes(ctx, buildEvalSetPlan(unmatchedManifest), dispatch, &yieldResult); err != nil || len(kept) != 0 || !yieldResult.stateChanged {
		t.Fatalf("warm unmatched yield = (kept=%d changed=%v err=%v), want yielded", len(kept), yieldResult.stateChanged, err)
	}
	unmatchedComparison.Status.Evals[0].Affinity = v1alpha1.ComparisonEvalAffinityMatched
	if err := kubeClient.Update(ctx, unmatchedComparison); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Create(ctx, warmSandboxCR.DeepCopy()); err != nil {
		t.Fatal(err)
	}
	warmPool.sandboxes["w"] = &warmSandbox{sandboxID: "w", sandboxName: warmSandboxCR.Name, state: v1alpha1.EvalSetSandboxStateIdle}
	if kept, err := reconciler.newResourceScheduler(unmatchedRun).yieldIdleWarmSandboxes(ctx, buildEvalSetPlan(unmatchedManifest), dispatch, &evalSetReconcileResult{}); err != nil || len(kept) != 1 {
		t.Fatalf("warm matched yield = (kept=%d err=%v), want kept", len(kept), err)
	}

	baselineRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-20-b2-base", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "20", LabelComparison: "pr-20", LabelRole: RoleBaseline}}}
	reconciler.setCachedEvalAffinity(seedRun.Namespace+"/"+seedRun.Name, map[string]string{"e1": v1alpha1.ComparisonEvalAffinityMatched})
	if got := reconciler.newResourceScheduler(seedRun).evalAffinityForRun(ctx, seedRun)["e1"]; got != v1alpha1.ComparisonEvalAffinityMatched || reconciler.newResourceScheduler(baselineRun).evalAffinityForRun(ctx, baselineRun) != nil {
		t.Fatalf("seed cache / baseline guard failed: seed=%q", got)
	}
	reconciler.evictCachedManifest(seedRun.Namespace + "/" + seedRun.Name)
	if got := reconciler.getCachedEvalAffinity(seedRun.Namespace + "/" + seedRun.Name); got != nil {
		t.Fatalf("cached eval affinity not evicted: %v", got)
	}
}

func TestRankPendingEvals_WithinRun(t *testing.T) {
	ctx, scheme := t.Context(), setupScheme(t)
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	timeout60, timeout300 := 60, 300

	// 1. Pure ranking: affinity, execution cost, sample count, equal-ROI order preservation, immutability, and planSlotAllocations Phase 2.
	pureReconciler := &RunReconciler{Config: ClusterConfig{MaxParallelEvals: 4}}
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-50", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "50"}}}
	pureManifest := map[string]v1alpha1.ManifestEval{
		"z-unmatched": {ID: "z-unmatched", Resources: plainResources}, "z-equal": {ID: "z-equal", Resources: plainResources},
		"a-equal": {ID: "a-equal", Resources: plainResources}, "slow-matched": {ID: "slow-matched", TimeoutSeconds: &timeout300, Resources: plainResources},
		"fast-matched": {ID: "fast-matched", TimeoutSeconds: &timeout60, Resources: plainResources}, "sampled-matched": {ID: "sampled-matched", Resources: plainResources},
	}
	input := []v1alpha1.EvalStatus{
		{ID: "z-unmatched", Phase: v1alpha1.EvalPhasePending}, {ID: "z-equal", Phase: v1alpha1.EvalPhasePending},
		{ID: "a-equal", Phase: v1alpha1.EvalPhasePending}, {ID: "slow-matched", Phase: v1alpha1.EvalPhasePending},
		{ID: "fast-matched", Phase: v1alpha1.EvalPhasePending}, {ID: "sampled-matched", Phase: v1alpha1.EvalPhasePending, SamplesDone: 4},
	}
	affinities := map[string]string{
		"z-unmatched": v1alpha1.ComparisonEvalAffinityUnmatched, "z-equal": v1alpha1.ComparisonEvalAffinityAlways,
		"a-equal": v1alpha1.ComparisonEvalAffinityAlways, "slow-matched": v1alpha1.ComparisonEvalAffinityMatched,
		"fast-matched": v1alpha1.ComparisonEvalAffinityMatched, "sampled-matched": v1alpha1.ComparisonEvalAffinityMatched,
	}
	ranked := pureReconciler.rankPendingEvals(prRun, input, pureManifest, affinities, nil, true)
	gotIDs := make([]string, len(ranked))
	for i, evalStatus := range ranked {
		gotIDs[i] = evalStatus.ID
	}
	wantIDs := []string{"fast-matched", "z-equal", "a-equal", "slow-matched", "z-unmatched", "sampled-matched"}
	if !slices.Equal(gotIDs, wantIDs) || input[0].ID != "z-unmatched" {
		t.Fatalf("rankPendingEvals = %v (input[0]=%q), want %v", gotIDs, input[0].ID, wantIDs)
	}

	slotManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "plain-set", Image: "img:v1", Resources: plainResources}},
		Evals: []v1alpha1.ManifestEval{
			{ID: "pooled-1", EvalSet: "plain-set", Image: "img:v1", Command: []string{"run"}, Resources: plainResources},
			{ID: "standalone-plain", Image: "img:v1", Command: []string{"run"}, Resources: plainResources},
			{ID: "standalone-kind", Image: "img:v1", Command: []string{"run"}, Resources: kindResources},
		},
	}
	slotRun := &v1alpha1.Run{
		ObjectMeta: prRun.ObjectMeta,
		Status: v1alpha1.RunStatus{Evals: []v1alpha1.EvalStatus{
			{ID: "pooled-1", EvalSet: "plain-set", Phase: v1alpha1.EvalPhasePending},
			{ID: "standalone-plain", Phase: v1alpha1.EvalPhasePending}, {ID: "standalone-kind", Phase: v1alpha1.EvalPhasePending},
		}},
	}
	if allocations := pureReconciler.planSlotAllocations(slotRun, buildEvalSetPlan(slotManifest), evalSlotBudget{totalSlots: 2, plainSlots: 2, kindSlots: 1}, map[string]string{
		"standalone-plain": v1alpha1.ComparisonEvalAffinityUnmatched, "standalone-kind": v1alpha1.ComparisonEvalAffinityMatched,
	}, nil); allocations.standaloneSlots != 1 || allocations.standaloneKindSlots != 1 {
		t.Fatalf("planSlotAllocations = %+v, want standaloneSlots=1 standaloneKindSlots=1", allocations)
	}

	// 2. Single Reconcile exercises both idle warm evalSet dispatch and standalone launch with one shared Comparison lookup.
	manifest := &v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{{Name: "suite", Image: "img:v1", Resources: plainResources, SetupCommand: []string{"setup"}}}}
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-77-cand", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "77", LabelComparison: "pr-77"}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "aaaaaaa"}},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, EvalSetPools: []v1alpha1.EvalSetPoolStatus{{Name: "suite", Sandboxes: []v1alpha1.EvalSetSandboxStatus{
			{SandboxID: "1", SandboxName: "sandbox-1", State: v1alpha1.EvalSetSandboxStateIdle},
			{SandboxID: "2", SandboxName: "sandbox-2", State: v1alpha1.EvalSetSandboxStateIdle},
		}}}},
	}
	comparison := &v1alpha1.Comparison{ObjectMeta: metav1.ObjectMeta{Name: "pr-77", Namespace: "eval-runner"}}
	var wantOrder []string
	for _, group := range []struct{ prefix, evalSet string }{{"p-", "suite"}, {"s-", ""}} {
		for _, spec := range []struct{ suffix, affinity string }{
			{"unmatched", v1alpha1.ComparisonEvalAffinityUnmatched}, {"equal-z", v1alpha1.ComparisonEvalAffinityAlways},
			{"equal-a", v1alpha1.ComparisonEvalAffinityAlways}, {"matched", v1alpha1.ComparisonEvalAffinityMatched},
		} {
			evalID := group.prefix + spec.suffix
			wantOrder = append(wantOrder, evalID)
			manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: evalID, EvalSet: group.evalSet, Image: "img:v1", Command: []string{"run"}, Resources: plainResources})
			run.Status.Evals = append(run.Status.Evals, v1alpha1.EvalStatus{ID: evalID, EvalSet: group.evalSet, Phase: v1alpha1.EvalPhasePending})
			comparison.Status.Evals = append(comparison.Status.Evals, v1alpha1.ComparisonEvalStatus{ID: evalID, Affinity: spec.affinity})
		}
	}
	makeReadySandboxAndPod := func(name, ip string) (*sandboxv1beta1.Sandbox, *corev1.Pod) {
		return &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: map[string]string{discovery.LabelRunName: run.Name, discovery.LabelRunNamespace: run.Namespace, discovery.LabelRole: discovery.RoleEvalSet}}},
			&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox"}, Status: corev1.PodStatus{Phase: corev1.PodRunning, PodIP: ip, Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}}}
	}
	sandbox1, pod1 := makeReadySandboxAndPod("sandbox-1", "10.0.0.1")
	sandbox2, pod2 := makeReadySandboxAndPod("sandbox-2", "10.0.0.2")
	comparisonGets, comparisonLists := 0, 0
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&v1alpha1.Run{}).WithObjects(run, comparison, sandbox1, pod1, sandbox2, pod2).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, underlying client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				if _, ok := obj.(*v1alpha1.Comparison); ok {
					comparisonGets++
				}
				return underlying.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, underlying client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*v1alpha1.ComparisonList); ok {
					comparisonLists++
				}
				return underlying.List(ctx, list, opts...)
			},
		}).Build()
	reconciler := &RunReconciler{
		Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
		Config:        ClusterConfig{MaxParallelEvals: 4, GlobalMaxParallelEvals: 4},
		ClientFactory: &perPodSandboxClientFactory{onNew: func(string) *sandboxclient.FakeClient { return &sandboxclient.FakeClient{} }},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	request := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}
	if _, err := reconciler.Reconcile(ctx, request); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(ctx, request.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get updated run: %v", err)
	}
	var runningIDs, pendingIDs, gotOrder []string
	for _, evalStatus := range updatedRun.Status.Evals {
		gotOrder = append(gotOrder, evalStatus.ID)
		if evalStatus.Phase == v1alpha1.EvalPhaseRunning {
			runningIDs = append(runningIDs, evalStatus.ID)
		} else if evalStatus.Phase == v1alpha1.EvalPhasePending {
			pendingIDs = append(pendingIDs, evalStatus.ID)
		}
	}
	wantRunning := []string{"p-equal-z", "p-matched", "s-equal-z", "s-matched"}
	wantPending := []string{"p-unmatched", "p-equal-a", "s-unmatched", "s-equal-a"}
	if !slices.Equal(runningIDs, wantRunning) || !slices.Equal(pendingIDs, wantPending) || !slices.Equal(gotOrder, wantOrder) || comparisonGets != 1 || comparisonLists != 1 {
		t.Fatalf("running=%v pending=%v order=%v comparisonGets=%d comparisonLists=%d, want running=%v pending=%v unchanged order and 1 Get / 1 List", runningIDs, pendingIDs, gotOrder, comparisonGets, comparisonLists, wantRunning, wantPending)
	}
}

func TestParkedWarmSandboxPressureReclamation(t *testing.T) {
	ctx, scheme, baseTime := t.Context(), setupScheme(t), time.Date(2026, 12, 23, 17, 0, 0, 0, time.UTC)
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	makeSandbox := func(name string, kindNode bool, labels, annotations map[string]string) *sandboxv1beta1.Sandbox {
		sandbox := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: labels, Annotations: annotations}}
		if kindNode {
			sandbox.Spec.PodTemplate.Spec.NodeSelector = map[string]string{discovery.KindNodeSelectorLabel: "true"}
		}
		return sandbox
	}
	makeParked := func(name string, kindNode bool, idleSince time.Time) []client.Object {
		return []client.Object{
			makeSandbox(name, kindNode, map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelEvalSetParked: "true"}, map[string]string{
				discovery.AnnotationEvalSetName: "suite", discovery.AnnotationEvalSetSandboxID: name, discovery.AnnotationEvalSetIdleSince: idleSince.UTC().Format(time.RFC3339Nano),
			}),
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: discovery.EvalSetAuthSecretNameForSandbox(name), Namespace: "eval-runner"}},
			&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: pki.ServerSecretName(name), Namespace: "eval-runner-sandbox"}},
		}
	}
	parkedPlain, parkedKindOld, parkedKindNew := makeParked("parked-plain-oldest", false, baseTime), makeParked("parked-kind-old", true, baseTime.Add(time.Minute)), makeParked("parked-kind-new", true, baseTime.Add(2*time.Minute))
	activeKind := makeSandbox("active-kind", true, map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelRunName: "other-run"}, nil)
	baselineRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "baseline", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}}}}
	kindManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "k1", Resources: kindResources}}}
	var reconciler *RunReconciler
	assertUnlocked := func(operation string) {
		if reconciler == nil {
			return
		}
		if !reconciler.evalSlotsMu.TryLock() {
			t.Errorf("evalSlotsMu held during live Kubernetes %s RPC", operation)
			return
		}
		reconciler.evalSlotsMu.Unlock()
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(append(append(append([]client.Object{baselineRun, activeKind}, parkedPlain...), parkedKindOld...), parkedKindNew...)...).
		WithInterceptorFuncs(interceptor.Funcs{
			List: func(ctx context.Context, underlying client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				assertUnlocked("List")
				return underlying.List(ctx, list, opts...)
			},
			Delete: func(ctx context.Context, underlying client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
				assertUnlocked("Delete")
				return underlying.Delete(ctx, obj, opts...)
			},
		}).Build()
	assertExists := func(wantExists bool, groups ...[]client.Object) {
		t.Helper()
		for _, objects := range groups {
			for _, obj := range objects {
				if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object)); (wantExists && err != nil) || (!wantExists && !apierrors.IsNotFound(err)) {
					t.Fatalf("object %s wantExists=%v, err=%v", obj.GetName(), wantExists, err)
				}
			}
		}
	}
	reconciler = &RunReconciler{Client: kubeClient, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 3}}

	// 1. Counts include parked sandboxes; saturated dind pool reclaims oldest DinD parked sandbox + secrets without holding evalSlotsMu.
	evalCount, evalErr := reconciler.countActiveEvalSandboxes(ctx)
	kindCount, kindErr := reconciler.countActiveKindSandboxes(ctx)
	kindBudget, releaseKind, err := reconciler.newResourceScheduler(baselineRun).reserveEvalSlots(ctx, buildEvalSetPlan(kindManifest), 1)
	if evalErr != nil || evalCount != 4 || kindErr != nil || kindCount != 3 || err != nil || kindBudget.kindSlots != 1 {
		t.Fatalf("dind reserve = (eval=%d/%v kind=%d/%v granted=%d/%v), want (4, 3, 1)", evalCount, evalErr, kindCount, kindErr, kindBudget.kindSlots, err)
	}
	releaseKind()
	assertExists(false, parkedKindOld)
	assertExists(true, parkedPlain, parkedKindNew, []client.Object{activeKind})

	// 2. Saturated globalMaxParallelEvals reclaims parked sandboxes before ROI deferral, then preserves ROI deferral once none remain.
	prRun := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "42"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "p1", Phase: v1alpha1.EvalPhasePending}}}}
	plainManifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{{ID: "p1", Resources: plainResources}}}
	if err := kubeClient.Create(ctx, prRun); err != nil {
		t.Fatal(err)
	}
	baselineRun.Status.Evals = []v1alpha1.EvalStatus{{ID: "p1", Phase: v1alpha1.EvalPhasePending}}
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, plainManifest)
	reconciler.Config.MaxParallelKindSandboxes, reconciler.Config.GlobalMaxParallelEvals = 0, 3
	sandboxBudget, releaseSandbox, err := reconciler.newResourceScheduler(baselineRun).reserveEvalSlots(ctx, buildEvalSetPlan(plainManifest), 1)
	if err != nil || sandboxBudget.totalSlots != 1 {
		t.Fatalf("reserveEvalSlots(sandbox with parked + PR) = (%+v, %v), want totalSlots=1", sandboxBudget, err)
	}
	releaseSandbox()
	assertExists(false, parkedPlain, parkedKindNew)
	reconciler.Config.GlobalMaxParallelEvals = 2
	deferredBudget, releaseDeferred, err := reconciler.newResourceScheduler(baselineRun).reserveEvalSlots(ctx, buildEvalSetPlan(plainManifest), 1)
	if err != nil || deferredBudget.totalSlots != 0 {
		t.Fatalf("reserveEvalSlots(no parked + PR) = (%+v, %v), want totalSlots=0", deferredBudget, err)
	}
	releaseDeferred()

	// 3. yieldIdleWarmSandboxes reclaims parked sandbox before yielding active warm sandbox, then yields when none remain.
	parkedYield := makeParked("parked-kind-yield", true, baseTime)
	activeWarm := makeSandbox("active-warm", true, map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelRunName: baselineRun.Name}, nil)
	for _, obj := range append(parkedYield, activeWarm) {
		if err := kubeClient.Create(ctx, obj); err != nil {
			t.Fatal(err)
		}
	}
	prRun.Status.Evals = []v1alpha1.EvalStatus{{ID: "k1", Phase: v1alpha1.EvalPhasePending}}
	if err := kubeClient.Delete(ctx, activeKind); err != nil {
		t.Fatal(err)
	}
	if err := kubeClient.Update(ctx, prRun); err != nil {
		t.Fatal(err)
	}
	reconciler.SetCachedManifest(prRun.Namespace, prRun.Name, kindManifest)
	reconciler.Config.GlobalMaxParallelEvals, reconciler.Config.MaxParallelKindSandboxes = 0, 2
	yieldManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "img:v1", Resources: kindResources, SetupCommand: []string{"setup"}}},
		Evals:    []v1alpha1.ManifestEval{{ID: "k-low", EvalSet: "kind-set", Image: "img:v1", Command: []string{"run"}, Resources: kindResources}},
	}
	warmPool := &evalSetPool{taskSetName: "kind-set", sandboxes: map[string]*warmSandbox{"w": {sandboxID: "w", sandboxName: activeWarm.Name, state: v1alpha1.EvalSetSandboxStateIdle}}}
	dispatch := []pendingLeaseDispatch{{taskSetName: "kind-set", pool: warmPool, warm: warmPool.sandboxes["w"], kubernetesSandbox: activeWarm, selectedTask: v1alpha1.EvalStatus{ID: "k-low", SamplesDone: 4}, manifestTask: yieldManifest.Evals[0]}}
	var keepResult, yieldResult evalSetReconcileResult
	kept, keepErr := reconciler.newResourceScheduler(baselineRun).yieldIdleWarmSandboxes(ctx, buildEvalSetPlan(yieldManifest), dispatch, &keepResult)
	assertExists(false, parkedYield)
	assertExists(true, []client.Object{activeWarm})
	if err := kubeClient.Create(ctx, makeSandbox("active-kind-2", true, map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelRunName: "other-run"}, nil)); err != nil {
		t.Fatal(err)
	}
	keptAfter, yieldErr := reconciler.newResourceScheduler(baselineRun).yieldIdleWarmSandboxes(ctx, buildEvalSetPlan(yieldManifest), dispatch, &yieldResult)
	if keepErr != nil || len(kept) != 1 || keepResult.stateChanged || yieldErr != nil || len(keptAfter) != 0 || !yieldResult.stateChanged {
		t.Fatalf("yield = (withParked=%d/%v/%v withoutParked=%d/%v/%v)", len(kept), keepResult.stateChanged, keepErr, len(keptAfter), yieldResult.stateChanged, yieldErr)
	}
	assertExists(false, []client.Object{activeWarm})

	// 4. Concurrent releases on every retry safely defer with 0 granted instead of overbooking with a stale count.
	grantedStale, activeStale, releaseStale, err := reconciler.reserveGlobalSlots(ctx, &reconciler.reservedKindSlots, func(context.Context) (int, error) {
		reconciler.evalSlotsMu.Lock()
		reconciler.evalSlotsReleaseGeneration++
		reconciler.evalSlotsMu.Unlock()
		return 1, nil
	}, 1, 2, nil)
	if err != nil || grantedStale != 0 || activeStale != 1 {
		t.Fatalf("reserveGlobalSlots(concurrent releases) = (granted=%d active=%d err=%v), want (0, 1, nil)", grantedStale, activeStale, err)
	}
	releaseStale()
}

func TestResourceScheduler_IsolatedPlainAndDinDPools(t *testing.T) {
	ctx, scheme := t.Context(), setupScheme(t)
	plainResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	makeSandbox := func(name string, kindNode, parked bool) *sandboxv1beta1.Sandbox {
		labels := map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelRunName: "other-run"}
		var annotations map[string]string
		if parked {
			labels = map[string]string{discovery.LabelRole: discovery.RoleEvalSet, discovery.LabelEvalSetParked: "true"}
			annotations = map[string]string{discovery.AnnotationEvalSetName: "suite", discovery.AnnotationEvalSetSandboxID: name}
		}
		sandbox := &sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner-sandbox", Labels: labels, Annotations: annotations}}
		if kindNode {
			sandbox.Spec.PodTemplate.Spec.NodeSelector = map[string]string{discovery.KindNodeSelectorLabel: "true"}
		}
		return sandbox
	}
	makeRun := func(name string, evalIDs ...string) *v1alpha1.Run {
		evals := make([]v1alpha1.EvalStatus, len(evalIDs))
		for i, id := range evalIDs {
			evals[i] = v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhasePending}
		}
		return &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", Labels: map[string]string{consumer.LabelBranch: "main"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: evals}}
	}

	kindOnlyManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind-set", Image: "img:v1", Resources: kindResources}},
		Evals:    []v1alpha1.ManifestEval{{ID: "k1", EvalSet: "kind-set", Image: "img:v1", Command: []string{"run"}, Resources: kindResources}, {ID: "k2", EvalSet: "kind-set", Image: "img:v1", Command: []string{"run"}, Resources: kindResources}},
	}
	plainOnlyManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{{Name: "plain-set", Image: "img:v1", Resources: plainResources}},
		Evals:    []v1alpha1.ManifestEval{{ID: "p1", EvalSet: "plain-set", Image: "img:v1", Command: []string{"run"}, Resources: plainResources}, {ID: "p2", EvalSet: "plain-set", Image: "img:v1", Command: []string{"run"}, Resources: plainResources}},
	}
	mixedManifest := &v1alpha1.Manifest{
		EvalSets: []v1alpha1.ManifestEvalSet{
			{Name: "plain-set", Image: "img:v1", Resources: plainResources},
			{Name: "kind-set", Image: "img:v1", Resources: kindResources},
		},
		Evals: []v1alpha1.ManifestEval{
			{ID: "p-set", EvalSet: "plain-set", Image: "img:v1", Command: []string{"run"}, Resources: plainResources},
			{ID: "k-set", EvalSet: "kind-set", Image: "img:v1", Command: []string{"run"}, Resources: kindResources},
			{ID: "p-alone", Image: "img:v1", Command: []string{"run"}, Resources: plainResources},
			{ID: "k-alone", Image: "img:v1", Command: []string{"run"}, Resources: kindResources},
		},
	}

	// 1. Saturated plain pool does not block DinD slots, adoption, or mixed DinD launches; maxParallelKindSandboxes==0 keeps shared pool.
	plainFullClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		makeSandbox("plain-1", false, false), makeSandbox("plain-2", false, false), makeSandbox("plain-3", false, false), makeSandbox("parked-kind", true, true),
	).Build()
	reconciler := &RunReconciler{Client: plainFullClient, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, GlobalMaxParallelEvals: 2, MaxParallelKindSandboxes: 2}}
	kindRun := makeRun("kind-run", "k1", "k2")
	kindBudget, releaseKind, err := reconciler.newResourceScheduler(kindRun).reserveEvalSlots(ctx, buildEvalSetPlan(kindOnlyManifest), 4)
	if err != nil || kindBudget != (evalSlotBudget{totalSlots: 2, plainSlots: 0, kindSlots: 2}) {
		t.Fatalf("kind reserve with saturated plain = (%+v, %v), want total=2 plain=0 kind=2", kindBudget, err)
	}
	releaseKind()
	// Reclaiming for DinD only reclaims parked-kind; plain saturation does not block adopting a parked kind sandbox.
	if err := plainFullClient.Create(ctx, makeSandbox("parked-kind-2", true, true)); err != nil {
		t.Fatal(err)
	}
	if canAdopt, adoptErr := reconciler.newResourceScheduler(kindRun).canAdoptParkedEvalSetSandbox(ctx, buildEvalSetPlan(kindOnlyManifest), "kind-set", &evalSetPool{taskSetName: "kind-set"}, nil, 0); adoptErr != nil || !canAdopt {
		t.Fatalf("canAdoptParkedEvalSetSandbox(kind with saturated plain) = (%v, %v), want (true, nil)", canAdopt, adoptErr)
	}
	mixedRun := makeRun("mixed-run", "p-set", "k-set", "p-alone", "k-alone")
	mixedPlan := buildEvalSetPlan(mixedManifest)
	mixedBudget, releaseMixed, err := reconciler.newResourceScheduler(mixedRun).reserveEvalSlots(ctx, mixedPlan, 4)
	if err != nil || mixedBudget != (evalSlotBudget{totalSlots: 2, plainSlots: 0, kindSlots: 2}) {
		t.Fatalf("mixed reserve with saturated plain = (%+v, %v), want total=2 plain=0 kind=2", mixedBudget, err)
	}
	releaseMixed()
	alloc := reconciler.planSlotAllocations(mixedRun, mixedPlan, mixedBudget, nil, nil)
	if !slices.Equal(alloc.taskSetBootOrder, []string{"kind-set"}) || alloc.standaloneSlots != 1 || alloc.standalonePlainSlots != 0 || alloc.standaloneKindSlots != 1 {
		t.Fatalf("mixed planSlotAllocations(plain=0, kind=2) = %+v, want kind-set boot + 1 standalone kind", alloc)
	}
	if capped := capPendingStandaloneTasks(mixedRun.Status.Evals[2:], mixedPlan.manifestTasksByID, nil, nil, 0, 1); len(capped) != 1 || capped[0].ID != "k-alone" {
		t.Fatalf("capPendingStandaloneTasks(plain=0, kind=1) = %+v, want [k-alone]", capped)
	}
	// When maxParallelKindSandboxes == 0, globalMaxParallelEvals continues to cap all eval sandboxes together.
	reconciler.Config.MaxParallelKindSandboxes = 0
	sharedBudget, releaseShared, err := reconciler.newResourceScheduler(kindRun).reserveEvalSlots(ctx, buildEvalSetPlan(kindOnlyManifest), 4)
	if err != nil || sharedBudget != (evalSlotBudget{}) {
		t.Fatalf("shared-pool reserve with maxKind=0 = (%+v, %v), want zero budget", sharedBudget, err)
	}
	releaseShared()

	// 2. Saturated DinD pool does not block plain slots, adoption, or plain reclamation; per-Run availableSlots still caps total.
	kindFullClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		makeSandbox("kind-1", true, false), makeSandbox("kind-2", true, false),
		makeSandbox("plain-active", false, false), makeSandbox("parked-plain", false, true),
	).Build()
	reconciler.Client = kindFullClient
	reconciler.Config.GlobalMaxParallelEvals, reconciler.Config.MaxParallelKindSandboxes = 2, 2
	plainRun := makeRun("plain-run", "p1", "p2")
	// Plain pool is at 2/2 (plain-active + parked-plain), DinD is at 2/2; plain reserve reclaims parked-plain and ignores kind sandboxes.
	plainBudget, releasePlain, err := reconciler.newResourceScheduler(plainRun).reserveEvalSlots(ctx, buildEvalSetPlan(plainOnlyManifest), 4)
	if err != nil || plainBudget != (evalSlotBudget{totalSlots: 1, plainSlots: 1, kindSlots: 0}) {
		t.Fatalf("plain reserve with saturated DinD = (%+v, %v), want total=1 plain=1 kind=0", plainBudget, err)
	}
	releasePlain()
	if err := kindFullClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: "parked-plain"}, &sandboxv1beta1.Sandbox{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected parked-plain reclaimed, err=%v", err)
	}
	if err := kindFullClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner-sandbox", Name: "kind-1"}, &sandboxv1beta1.Sandbox{}); err != nil {
		t.Fatalf("expected kind-1 untouched, err=%v", err)
	}
	if err := kindFullClient.Create(ctx, makeSandbox("parked-plain-2", false, true)); err != nil {
		t.Fatal(err)
	}
	if canAdopt, adoptErr := reconciler.newResourceScheduler(plainRun).canAdoptParkedEvalSetSandbox(ctx, buildEvalSetPlan(plainOnlyManifest), "plain-set", &evalSetPool{taskSetName: "plain-set"}, nil, 0); adoptErr != nil || !canAdopt {
		t.Fatalf("canAdoptParkedEvalSetSandbox(plain with saturated DinD) = (%v, %v), want (true, nil)", canAdopt, adoptErr)
	}
	// Per-Run availableSlots still caps total slots when both separated pools have free capacity.
	reconciler.Client = fake.NewClientBuilder().WithScheme(scheme).Build()
	reconciler.Config.GlobalMaxParallelEvals, reconciler.Config.MaxParallelKindSandboxes = 4, 4
	cappedBudget, releaseCapped, err := reconciler.newResourceScheduler(mixedRun).reserveEvalSlots(ctx, mixedPlan, 3)
	if err != nil || cappedBudget != (evalSlotBudget{totalSlots: 3, plainSlots: 2, kindSlots: 2}) {
		t.Fatalf("mixed reserve capped by availableSlots=3 = (%+v, %v), want total=3 plain=2 kind=2", cappedBudget, err)
	}
	releaseCapped()

	// 3. Saturated plain pool yields only plain warm sandboxes and leaves DinD warm sandboxes intact.
	warmKind := makeSandbox("warm-kind", true, false)
	warmPlain := makeSandbox("warm-plain", false, false)
	warmKind.Labels[discovery.LabelRunName], warmPlain.Labels[discovery.LabelRunName] = mixedRun.Name, mixedRun.Name
	prPlain := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-plain", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelPR: "55"}}, Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "p1", Phase: v1alpha1.EvalPhasePending}}}}
	reconciler.Client = fake.NewClientBuilder().WithScheme(scheme).WithObjects(mixedRun, prPlain, warmKind, warmPlain).Build()
	reconciler.SetCachedManifest(prPlain.Namespace, prPlain.Name, plainOnlyManifest)
	reconciler.Config.GlobalMaxParallelEvals, reconciler.Config.MaxParallelKindSandboxes = 1, 1
	kindPool := &evalSetPool{taskSetName: "kind-set", sandboxes: map[string]*warmSandbox{"wk": {sandboxID: "wk", sandboxName: warmKind.Name, state: v1alpha1.EvalSetSandboxStateIdle}}}
	plainPool := &evalSetPool{taskSetName: "plain-set", sandboxes: map[string]*warmSandbox{"wp": {sandboxID: "wp", sandboxName: warmPlain.Name, state: v1alpha1.EvalSetSandboxStateIdle}}}
	dispatches := []pendingLeaseDispatch{
		{taskSetName: "kind-set", pool: kindPool, warm: kindPool.sandboxes["wk"], kubernetesSandbox: warmKind, selectedTask: v1alpha1.EvalStatus{ID: "k-set", SamplesDone: 4}, manifestTask: mixedManifest.Evals[1]},
		{taskSetName: "plain-set", pool: plainPool, warm: plainPool.sandboxes["wp"], kubernetesSandbox: warmPlain, selectedTask: v1alpha1.EvalStatus{ID: "p-set", SamplesDone: 4}, manifestTask: mixedManifest.Evals[0]},
	}
	var yieldResult evalSetReconcileResult
	kept, yieldErr := reconciler.newResourceScheduler(mixedRun).yieldIdleWarmSandboxes(ctx, mixedPlan, dispatches, &yieldResult)
	if yieldErr != nil || len(kept) != 1 || kept[0].selectedTask.ID != "k-set" || !yieldResult.stateChanged {
		t.Fatalf("yieldIdleWarmSandboxes(saturated plain) = (kept=%d, changed=%v, err=%v), want kept=[k-set]", len(kept), yieldResult.stateChanged, yieldErr)
	}
	if err := reconciler.Client.Get(ctx, client.ObjectKeyFromObject(warmPlain), &sandboxv1beta1.Sandbox{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected warm-plain yielded, err=%v", err)
	}
	if err := reconciler.Client.Get(ctx, client.ObjectKeyFromObject(warmKind), &sandboxv1beta1.Sandbox{}); err != nil {
		t.Fatalf("expected warm-kind preserved, err=%v", err)
	}
}

func TestResourceScheduler_HistoricalUncertaintyAndLatency(t *testing.T) {
	scheme := setupScheme(t)
	kindResources := []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeKindCluster}}
	baseTime := time.Date(2026, 12, 29, 12, 0, 0, 0, time.UTC)
	timedEval := func(id string, duration time.Duration, samples, successes int) v1alpha1.EvalStatus {
		start, end := metav1.NewTime(baseTime), metav1.NewTime(baseTime.Add(duration))
		return v1alpha1.EvalStatus{ID: id, Phase: v1alpha1.EvalPhaseCompleted, Samples: samples, Successes: successes, StartedAt: &start, FinishedAt: &end}
	}
	makeHistoryRun := func(name, branch, model string, commitAt time.Time, evals ...v1alpha1.EvalStatus) *v1alpha1.Run {
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: "eval-runner", CreationTimestamp: metav1.NewTime(commitAt),
				Labels:      map[string]string{consumer.LabelTargetRepo: "org_repo", consumer.LabelBranch: branch},
				Annotations: map[string]string{consumer.AnnotationCommitTime: commitAt.Format(time.RFC3339)},
			},
			Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: name}, Model: model},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Evals: evals},
		}
	}
	// Multi-sample historical runs: 3 samples in 90s => 30s/sample, 3 samples in 900s => 300s/sample.
	historyRun1 := makeHistoryRun("hist-1", "main", "model-a", baseTime.Add(-2*time.Hour),
		timedEval("fast-noisy", 90*time.Second, 3, 2), timedEval("fast-settled", 90*time.Second, 3, 3),
		timedEval("slow-noisy", 900*time.Second, 3, 2), timedEval("slow-settled", 900*time.Second, 3, 3),
	)
	historyRun1.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{{
		Name:   "boot-set",
		Timing: &v1alpha1.EvalSetTimingSummary{Setup: &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 45000}},
	}}
	historyRun2 := makeHistoryRun("hist-2", "main", "model-a", baseTime.Add(-time.Hour),
		timedEval("fast-noisy", 90*time.Second, 3, 1), timedEval("fast-settled", 90*time.Second, 3, 3),
		timedEval("slow-noisy", 900*time.Second, 3, 1), timedEval("slow-settled", 900*time.Second, 3, 3),
	)
	otherBranch := makeHistoryRun("hist-other", "release", "model-a", baseTime.Add(-30*time.Minute),
		timedEval("fast-settled", 1000*time.Second, 2, 1),
	)
	manifest := &v1alpha1.Manifest{Evals: []v1alpha1.ManifestEval{
		{ID: "slow-settled", Resources: kindResources}, {ID: "slow-noisy", Resources: kindResources},
		{ID: "fast-settled", Resources: kindResources}, {ID: "fast-noisy", Resources: kindResources},
		{ID: "unseen", Resources: kindResources},
	}}
	plan := buildEvalSetPlan(manifest)

	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-cur", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelTargetRepo: "org_repo", consumer.LabelBranch: "main"}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: "cur"}, Model: "model-a", SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}},
		Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{
			{ID: "slow-settled", Phase: v1alpha1.EvalPhasePending}, {ID: "slow-noisy", Phase: v1alpha1.EvalPhasePending},
			{ID: "fast-settled", Phase: v1alpha1.EvalPhasePending}, {ID: "fast-noisy", Phase: v1alpha1.EvalPhasePending},
			{ID: "unseen", Phase: v1alpha1.EvalPhasePending},
		}},
	}
	settledRun := baseRun.DeepCopy()
	settledRun.Name = "base-settled"
	settledRun.Status.Evals = []v1alpha1.EvalStatus{{ID: "slow-settled", Phase: v1alpha1.EvalPhasePending}}
	noisyRun := baseRun.DeepCopy()
	noisyRun.Name = "base-noisy"
	noisyRun.Status.Evals = []v1alpha1.EvalStatus{{ID: "fast-noisy", Phase: v1alpha1.EvalPhasePending}}
	prRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelTargetRepo: "org_repo", consumer.LabelPR: "42"}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/forkuser/repo.git", Commit: "prsha"}, Model: "model-a", SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning, Evals: []v1alpha1.EvalStatus{{ID: "fast-settled", Phase: v1alpha1.EvalPhasePending}}},
	}

	runListCalls := 0
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(historyRun1, historyRun2, otherBranch, baseRun, settledRun, noisyRun).WithInterceptorFuncs(interceptor.Funcs{
		List: func(ctx context.Context, underlying client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1alpha1.RunList); ok {
				runListCalls++
			}
			return underlying.List(ctx, list, opts...)
		},
	}).Build()
	reconciler := &RunReconciler{Client: kubeClient, SandboxNamespace: "eval-runner-sandbox", Config: ClusterConfig{MaxParallelEvals: 4, MaxParallelKindSandboxes: 1}}
	for _, run := range []*v1alpha1.Run{baseRun, settledRun, noisyRun, prRun} {
		reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	}
	ctx := t.Context()

	// 1. Within-run ranking, per-sample cost scaling, commandless setup timing, and branch/PR prior gating.
	poolScheduler := reconciler.newResourceScheduler(baseRun)
	history := poolScheduler.historyForRun(ctx, baseRun)
	if history == nil || history.RunCount != 2 || runListCalls != 1 {
		t.Fatalf("historyForRun = (%+v, runListCalls=%d), want RunCount=2 and 1 RunList", history, runListCalls)
	}
	ranked := reconciler.rankPendingEvals(baseRun, baseRun.Status.Evals, plan.manifestTasksByID, nil, history, false)
	gotIDs := make([]string, len(ranked))
	for i, evalStatus := range ranked {
		gotIDs[i] = evalStatus.ID
	}
	wantIDs := []string{"unseen", "fast-noisy", "fast-settled", "slow-noisy", "slow-settled"}
	if !slices.Equal(gotIDs, wantIDs) {
		t.Fatalf("rankPendingEvals = %v, want %v", gotIDs, wantIDs)
	}
	unseenAction := reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "unseen"}, plan.manifestTasksByID["unseen"], "", history, 0, false)
	noisyAction := reconciler.buildEvalAction(baseRun, v1alpha1.EvalStatus{ID: "fast-noisy"}, plan.manifestTasksByID["fast-noisy"], "", history, 0, false)
	if unseenAction.ExecutionCost != 120 || unseenAction.PriorSamples != 0 || unseenAction.ObservedRate != nil ||
		noisyAction.ExecutionCost != 30 || noisyAction.PriorSamples != 6 || noisyAction.ObservedRate == nil || *noisyAction.ObservedRate != 0.5 {
		t.Fatalf("unexpected actions: unseen=%+v noisy=%+v", unseenAction, noisyAction)
	}
	multiSampleRun := baseRun.DeepCopy()
	multiSampleRun.Spec.SampleRange = &v1alpha1.SampleRange{Start: 1, End: 4}
	if multiSampleAction := reconciler.buildEvalAction(multiSampleRun, v1alpha1.EvalStatus{ID: "fast-noisy"}, plan.manifestTasksByID["fast-noisy"], "", history, 0, false); multiSampleAction.ExecutionCost != 120 {
		t.Fatalf("multi-sample ExecutionCost = %v, want 120 (4 * 30s/sample)", multiSampleAction.ExecutionCost)
	}
	if setupCost := reconciler.evalSetSetupCost(v1alpha1.ManifestEvalSet{Name: "boot-set"}, nil, history); setupCost != 45 {
		t.Fatalf("evalSetSetupCost without SetupCommand = %v, want 45 from history", setupCost)
	}
	topUpRun := baseRun.DeepCopy()
	topUpRun.Labels[consumer.LabelTopUp] = "2"
	topUpRun.Spec.SampleRange = &v1alpha1.SampleRange{Start: 4, End: 4}
	if topUpAction := reconciler.buildEvalAction(topUpRun, v1alpha1.EvalStatus{ID: "fast-settled"}, plan.manifestTasksByID["fast-settled"], "", history, 0, false); topUpAction.ExistingSamples != 3 || topUpAction.PriorSamples != 3 {
		t.Fatalf("topUp action = (existing=%d prior=%g), want (3, 3)", topUpAction.ExistingSamples, topUpAction.PriorSamples)
	}
	branchlessBaseline := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-pr-pair", Namespace: "eval-runner", Labels: map[string]string{consumer.LabelTargetRepo: "org_repo", LabelRole: RoleBaseline}},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: "basesha"}, Model: "model-a", SampleRange: &v1alpha1.SampleRange{Start: 1, End: 1}},
	}
	branchlessAction := reconciler.buildEvalAction(branchlessBaseline, v1alpha1.EvalStatus{ID: "fast-settled"}, plan.manifestTasksByID["fast-settled"], "", poolScheduler.historyForRun(ctx, branchlessBaseline), 0, false)
	if branchlessAction.ExecutionCost != 30 || branchlessAction.PriorSamples != 0 || branchlessAction.ObservedRate != nil {
		t.Fatalf("branchless baseline action = %+v, want cost=30 and no branch prior", branchlessAction)
	}
	prMatchedAction := reconciler.buildEvalAction(prRun, prRun.Status.Evals[0], plan.manifestTasksByID["fast-settled"], v1alpha1.ComparisonEvalAffinityMatched, poolScheduler.historyForRun(ctx, prRun), 0, false)
	if prMatchedAction.ExecutionCost != 30 || prMatchedAction.PriorSamples != 0 || prMatchedAction.ObservedRate != nil || scheduler.Score(prMatchedAction).ROI <= scheduler.Score(unseenAction).ROI {
		t.Fatalf("PR matched action = %+v (roi=%.5f vs unseen=%.5f), want measured cost=30, no branch prior, and higher ROI", prMatchedAction, scheduler.Score(prMatchedAction).ROI, scheduler.Score(unseenAction).ROI)
	}

	// 2. Slot arbitration reuses the single RunList call: fast/noisy branch run beats slow/settled branch run, and PR-matched still beats branch runs.
	settledScheduler := reconciler.newResourceScheduler(settledRun)
	runListCalls = 0
	_ = settledScheduler.historyForRun(ctx, settledRun)
	budgetSettled, releaseSettled, err := settledScheduler.reserveEvalSlots(ctx, plan, 4)
	releaseSettled()
	if err != nil || budgetSettled.kindSlots != 0 || runListCalls != 1 {
		t.Fatalf("settled reserve = (kind=%d, runListCalls=%d, err=%v), want (0, 1, nil)", budgetSettled.kindSlots, runListCalls, err)
	}
	if err := kubeClient.Delete(ctx, baseRun); err != nil {
		t.Fatal(err)
	}
	budgetNoisy, releaseNoisy, err := reconciler.newResourceScheduler(noisyRun).reserveEvalSlots(ctx, plan, 4)
	releaseNoisy()
	if err != nil || budgetNoisy.kindSlots != 1 {
		t.Fatalf("noisy reserve against settled = (kind=%d, err=%v), want (1, nil)", budgetNoisy.kindSlots, err)
	}
	if err := kubeClient.Create(ctx, prRun); err != nil {
		t.Fatal(err)
	}
	reconciler.setCachedEvalAffinity(prRun.Namespace+"/"+prRun.Name, map[string]string{"fast-settled": v1alpha1.ComparisonEvalAffinityMatched})
	budgetNoisyVsPR, releaseNoisyVsPR, err := reconciler.newResourceScheduler(noisyRun).reserveEvalSlots(ctx, plan, 4)
	releaseNoisyVsPR()
	budgetPR, releasePR, errPR := reconciler.newResourceScheduler(prRun).reserveEvalSlots(ctx, plan, 4)
	releasePR()
	if err != nil || errPR != nil || budgetNoisyVsPR.kindSlots != 0 || budgetPR.kindSlots != 1 {
		t.Fatalf("PR vs noisy arbitration = (noisy=%d pr=%d errs=%v/%v), want (0, 1)", budgetNoisyVsPR.kindSlots, budgetPR.kindSlots, err, errPR)
	}
}
