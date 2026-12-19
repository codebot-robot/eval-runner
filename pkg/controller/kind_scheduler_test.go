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
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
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
