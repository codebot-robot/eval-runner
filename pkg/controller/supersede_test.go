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
	"maps"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func testBranchRun(name, commit string, commitTime time.Time, phase v1alpha1.RunPhase, evals ...v1alpha1.EvalStatus) v1alpha1.Run {
	return v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: "eval-runner", CreationTimestamp: metav1.NewTime(commitTime),
			Labels:      map[string]string{consumer.LabelTargetRepo: "org_repo", consumer.LabelBranch: "main", consumer.LabelHeadSHA: commit},
			Annotations: map[string]string{consumer.AnnotationCommitTime: commitTime.Format(time.RFC3339)},
		},
		Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo.git", Commit: commit}, Model: "google/gemini-2.5-pro"},
		Status: v1alpha1.RunStatus{Phase: phase, Evals: evals},
	}
}

func TestSelectSupersedeDecision(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	t1 := t0.Add(5 * time.Minute)
	oldSHA, newSHA := "1111111111111111111111111111111111111111", "2222222222222222222222222222222222222222"

	emptyManifest := &v1alpha1.Manifest{}
	setupManifest := &v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{{Name: "kind", SetupCommand: []string{"setup.sh"}}}}
	noSetupManifest := &v1alpha1.Manifest{EvalSets: []v1alpha1.ManifestEvalSet{{Name: "fast"}}}

	baseOld := testBranchRun("base-old", oldSHA, t0, v1alpha1.RunPhaseRunning)
	manualRun := testBranchRun("manual", oldSHA, t0, v1alpha1.RunPhaseRunning)
	delete(manualRun.Labels, consumer.LabelBranch)
	prRun := testBranchRun("pr-1", oldSHA, t0, v1alpha1.RunPhaseRunning)
	prRun.Labels[consumer.LabelPR] = "42"
	ownedRun := testBranchRun("base-old", oldSHA, t0, v1alpha1.RunPhaseRunning)
	ownedRun.OwnerReferences = []metav1.OwnerReference{{Kind: "Comparison", Name: "cmp-1"}}

	readyNewer := testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhasePending})
	replayNewer := testBranchRun("base-replay", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning})
	replayNewer.Annotations[discovery.AnnotationModelCacheMode] = "replay"
	settingUpNewer := testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", EvalSet: "kind", Phase: v1alpha1.EvalPhasePending})
	settingUpNewer.Status.Prebuilds = []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseCompleted}}
	settingUpNewer.Status.EvalSetPools = []v1alpha1.EvalSetPoolStatus{{Name: "kind", Sandboxes: []v1alpha1.EvalSetSandboxStatus{{SandboxID: "1", State: v1alpha1.EvalSetSandboxStateSettingUp}}}}
	idleWarmNewer := *settingUpNewer.DeepCopy()
	idleWarmNewer.Status.EvalSetPools[0].Sandboxes[0].State = v1alpha1.EvalSetSandboxStateIdle
	fastPoolNewer := testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", EvalSet: "fast", Phase: v1alpha1.EvalPhasePending})
	sameCommitTopUp := testBranchRun("base-old-topup-1", oldSHA, t1, v1alpha1.RunPhaseRunning, v1alpha1.EvalStatus{ID: "e1", Phase: v1alpha1.EvalPhaseRunning})

	prebuildRunningNewer := *readyNewer.DeepCopy()
	prebuildRunningNewer.Status.Prebuilds = []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseRunning}}

	activeComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	completedComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted}}}

	tests := []struct {
		name        string
		run         v1alpha1.Run
		other       v1alpha1.Run
		comparisons []v1alpha1.Comparison
		manifest    *v1alpha1.Manifest
		want        supersedeState
	}{
		{"manual run excluded", manualRun, readyNewer, nil, emptyManifest, supersedeNone},
		{"PR run excluded", prRun, readyNewer, nil, emptyManifest, supersedeNone},
		{"replay-arm newer run excluded", baseOld, replayNewer, nil, emptyManifest, supersedeNone},
		{"same commit top-up excluded", baseOld, sameCommitTopUp, nil, emptyManifest, supersedeNone},
		{"Comparison owner protected", ownedRun, readyNewer, nil, emptyManifest, supersedeNone},
		{"active Comparison protected", baseOld, readyNewer, activeComparison, emptyManifest, supersedeNone},
		{"completed Comparison not protected", baseOld, readyNewer, completedComparison, emptyManifest, supersedeDrain},
		{"newer discovering continues", baseOld, testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseDiscovering), nil, emptyManifest, supersedeNone},
		{"newer running prebuilds continues", baseOld, prebuildRunningNewer, nil, emptyManifest, supersedeNone},
		{"newer failed continues", baseOld, testBranchRun("base-new", newSHA, t1, v1alpha1.RunPhaseFailed), nil, emptyManifest, supersedeNone},
		{"empty prebuilds without manifest fails closed", baseOld, readyNewer, nil, nil, supersedeNone},
		{"setupCommand setting up yields", baseOld, settingUpNewer, nil, setupManifest, supersedeYield},
		{"setupCommand warm idle drains", baseOld, idleWarmNewer, nil, setupManifest, supersedeDrain},
		{"evalSet without setupCommand drains", baseOld, fastPoolNewer, nil, noSetupManifest, supersedeDrain},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			newer := filterRunsByModel(matchingNewerBranchBaselineRuns(&tc.run, []v1alpha1.Run{tc.run, tc.other}), tc.run.Spec.Model)
			got := selectSupersedeDecision(&tc.run, newer, tc.comparisons, func(*v1alpha1.Run) *v1alpha1.Manifest { return tc.manifest })
			if got.state != tc.want {
				t.Fatalf("state = %v, want %v", got.state, tc.want)
			}
		})
	}
}

func TestApplySupersededToRunStatus(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 18, 10, 10, 0, 0, time.UTC))
	status := &v1alpha1.RunStatus{
		Phase: v1alpha1.RunPhaseRunning,
		Evals: []v1alpha1.EvalStatus{
			{ID: "eval-done", Phase: v1alpha1.EvalPhaseCompleted, Samples: 5, Successes: 4},
			{ID: "eval-running", Phase: v1alpha1.EvalPhaseRunning},
			{ID: "eval-pending", Phase: v1alpha1.EvalPhasePending},
		},
	}
	applySupersededToRunStatus(status, 2, "base-new", now)
	if status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted || status.Evals[0].Samples != 5 {
		t.Fatalf("completed eval altered: %+v", status.Evals[0])
	}
	if status.Evals[1].Phase != v1alpha1.EvalPhaseRunning {
		t.Fatalf("running eval phase = %s, want Running", status.Evals[1].Phase)
	}
	if status.Evals[2].Phase != v1alpha1.EvalPhaseSkipped || status.Evals[2].FinishedAt == nil {
		t.Fatalf("pending eval = %+v, want Skipped with FinishedAt", status.Evals[2])
	}
	if !meta.IsStatusConditionTrue(status.Conditions, v1alpha1.ConditionTypeSuperseded) {
		t.Fatalf("expected Superseded=True condition")
	}
}

func withPrebuildState(run v1alpha1.Run, phase v1alpha1.PrebuildPhase, hashes map[string]string) v1alpha1.Run {
	copied := *run.DeepCopy()
	if phase != "" {
		copied.Status.Prebuilds = []v1alpha1.PrebuildStatus{{Name: "img", Phase: phase}}
	}
	if hashes != nil {
		copied.Status.Discovery = &v1alpha1.RunDiscoveryStatus{PrebuildInputHashes: hashes}
	}
	return copied
}

func TestSelectSupersededPrebuilds(t *testing.T) {
	t0 := time.Date(2026, 12, 18, 10, 0, 0, 0, time.UTC)
	t1, t2 := t0.Add(5*time.Minute), t0.Add(10*time.Minute)
	sha1, sha2, sha3 := "1111111111111111111111111111111111111111", "2222222222222222222222222222222222222222", "3333333333333333333333333333333333333333"

	oldRunning := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseRunning, map[string]string{"img": "hash-1"})
	oldPending := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-1"})
	oldCompleted := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseCompleted, map[string]string{"img": "hash-1"})
	oldWithoutHash := withPrebuildState(testBranchRun("base-old", sha1, t0, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhaseRunning, nil)

	manualOld := *oldRunning.DeepCopy()
	delete(manualOld.Labels, consumer.LabelBranch)
	prOld := *oldRunning.DeepCopy()
	prOld.Labels[consumer.LabelPR] = "42"
	ownedOld := *oldRunning.DeepCopy()
	ownedOld.OwnerReferences = []metav1.OwnerReference{{Kind: "Comparison", Name: "cmp-1"}}

	newerDifferentHash := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-2"})
	newerDifferentHashOtherModel := *newerDifferentHash.DeepCopy()
	newerDifferentHashOtherModel.Name = "base-new-other-model"
	newerDifferentHashOtherModel.Spec.Model = "anthropic/claude-sonnet-4"
	newerSameHash := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-1"})
	revertToOldHash := withPrebuildState(testBranchRun("base-revert", sha3, t2, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-1"})
	newerWithoutHash := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, nil)
	newerDiscovering := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseDiscovering), "", map[string]string{"img": "hash-2"})
	newerFailed := withPrebuildState(testBranchRun("base-new", sha2, t1, v1alpha1.RunPhaseFailed), v1alpha1.PrebuildPhaseFailed, map[string]string{"img": "hash-2"})
	sameCommit := withPrebuildState(testBranchRun("base-old-topup", sha1, t1, v1alpha1.RunPhaseRunning), v1alpha1.PrebuildPhasePending, map[string]string{"img": "hash-2"})
	replayNewer := *newerDifferentHash.DeepCopy()
	replayNewer.Annotations[discovery.AnnotationModelCacheMode] = "replay"

	activeComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseRunning}}}
	completedComparison := []v1alpha1.Comparison{{Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-old"}}, Status: v1alpha1.ComparisonStatus{Phase: v1alpha1.ComparisonPhaseCompleted}}}

	tests := []struct {
		name        string
		run         v1alpha1.Run
		others      []v1alpha1.Run
		comparisons []v1alpha1.Comparison
		want        map[string]string
	}{
		{"running prebuild different hash cancels", oldRunning, []v1alpha1.Run{newerDifferentHash}, nil, map[string]string{"img": "base-new"}},
		{"pending prebuild different hash cancels", oldPending, []v1alpha1.Run{newerDifferentHash}, nil, map[string]string{"img": "base-new"}},
		{"cross-model different hash cancels", oldRunning, []v1alpha1.Run{newerDifferentHashOtherModel}, nil, map[string]string{"img": "base-new-other-model"}},
		{"same hash keeps running", oldRunning, []v1alpha1.Run{newerSameHash}, nil, nil},
		{"newest revert restoring hash keeps running", oldRunning, []v1alpha1.Run{newerDifferentHash, revertToOldHash}, nil, nil},
		{"no hash on old run keeps running", oldWithoutHash, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"no hash on newer run keeps running", oldRunning, []v1alpha1.Run{newerWithoutHash}, nil, nil},
		{"newer discovering keeps running", oldRunning, []v1alpha1.Run{newerDiscovering}, nil, nil},
		{"newer failed keeps running", oldRunning, []v1alpha1.Run{newerFailed}, nil, nil},
		{"completed prebuild untouched", oldCompleted, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"manual run excluded", manualOld, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"PR run excluded", prOld, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"replay newer run excluded", oldRunning, []v1alpha1.Run{replayNewer}, nil, nil},
		{"same commit excluded", oldRunning, []v1alpha1.Run{sameCommit}, nil, nil},
		{"Comparison owner protected", ownedOld, []v1alpha1.Run{newerDifferentHash}, nil, nil},
		{"active Comparison protected", oldRunning, []v1alpha1.Run{newerDifferentHash}, activeComparison, nil},
		{"completed Comparison not protected", oldRunning, []v1alpha1.Run{newerDifferentHash}, completedComparison, map[string]string{"img": "base-new"}},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			allRuns := append([]v1alpha1.Run{tc.run}, tc.others...)
			newer := matchingNewerBranchBaselineRuns(&tc.run, allRuns)
			got := selectSupersededPrebuilds(&tc.run, newer, tc.comparisons)
			if !maps.Equal(got, tc.want) {
				t.Fatalf("selectSupersededPrebuilds = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestApplyPrebuildStatusUpdates_Superseded(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 18, 10, 15, 0, 0, time.UTC))
	manifest := &v1alpha1.Manifest{
		Prebuilds: map[string]v1alpha1.ManifestPrebuild{"img": {Image: "builder:v1", Command: []string{"build"}}},
		Evals:     []v1alpha1.ManifestEval{{ID: "eval-dependent", Prebuild: "img"}, {ID: "eval-independent"}},
	}
	skipUpdate := map[string]prebuildUpdate{
		"img": {phase: v1alpha1.PrebuildPhaseSkipped, finishedAt: &now, setFinished: true, message: "skipped: superseded by base-new (prebuild input hash changed)"},
	}

	// Partial: independent pending eval remains -> only dependent eval is skipped, Run is not yet Superseded.
	partial := &v1alpha1.RunStatus{
		Phase:     v1alpha1.RunPhaseRunning,
		Prebuilds: []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseRunning}},
		Evals:     []v1alpha1.EvalStatus{{ID: "eval-dependent", Phase: v1alpha1.EvalPhasePending}, {ID: "eval-independent", Phase: v1alpha1.EvalPhasePending}},
	}
	skipped := collectDependentEvalsForPrebuildPhase(partial.Evals, applyPrebuildUpdatesCopy(partial.Prebuilds, skipUpdate), manifest, v1alpha1.PrebuildPhaseSkipped, 512)
	applyPrebuildStatusUpdates(partial, 1, skipUpdate, nil, skipped, "base-new", now)
	if partial.Prebuilds[0].Phase != v1alpha1.PrebuildPhaseSkipped || partial.Evals[0].Phase != v1alpha1.EvalPhaseSkipped || partial.Evals[1].Phase != v1alpha1.EvalPhasePending {
		t.Fatalf("unexpected partial status: prebuilds=%+v evals=%+v", partial.Prebuilds, partial.Evals)
	}
	if meta.IsStatusConditionTrue(partial.Conditions, v1alpha1.ConditionTypeSuperseded) {
		t.Fatalf("expected Superseded condition to remain unset while independent eval is Pending")
	}

	// Complete: all remaining pending evals depended on the skipped prebuild -> Run marked Superseded.
	allDependent := &v1alpha1.RunStatus{
		Phase:     v1alpha1.RunPhaseRunning,
		Prebuilds: []v1alpha1.PrebuildStatus{{Name: "img", Phase: v1alpha1.PrebuildPhaseRunning}},
		Evals:     []v1alpha1.EvalStatus{{ID: "eval-dependent", Phase: v1alpha1.EvalPhasePending}},
	}
	skippedAll := collectDependentEvalsForPrebuildPhase(allDependent.Evals, applyPrebuildUpdatesCopy(allDependent.Prebuilds, skipUpdate), manifest, v1alpha1.PrebuildPhaseSkipped, 512)
	applyPrebuildStatusUpdates(allDependent, 2, skipUpdate, nil, skippedAll, "base-new", now)
	if !meta.IsStatusConditionTrue(allDependent.Conditions, v1alpha1.ConditionTypeSuperseded) {
		t.Fatalf("expected Superseded=True condition when no pending evals or active prebuilds remain")
	}
}

func TestCleanupPrebuildSandbox_Idempotent(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("add corev1 scheme: %v", err)
	}
	if err := sandboxv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("add sandbox scheme: %v", err)
	}

	sandboxName := discovery.PrebuildSandboxNameForRun("base-old", "kind-images")
	secretName := discovery.PrebuildAuthSecretNameForRun("base-old", "kind-images")
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&sandboxv1beta1.Sandbox{ObjectMeta: metav1.ObjectMeta{Name: sandboxName, Namespace: "eval-runner-sandbox"}},
		&corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: secretName, Namespace: "eval-runner"}},
	).Build()

	reconciler := &RunReconciler{Client: kubeClient, SandboxNamespace: "eval-runner-sandbox"}
	target := prebuildCleanupTarget{prebuildName: "kind-images"}

	// Deleting with sandbox == nil resolves the deterministic name and removes both sandbox and auth secret.
	reconciler.cleanupPrebuildSandbox(t.Context(), "eval-runner", "base-old", target)
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: sandboxName}, &sandboxv1beta1.Sandbox{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected prebuild sandbox deleted, got err=%v", err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: secretName}, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Fatalf("expected prebuild auth secret deleted, got err=%v", err)
	}

	// Retrying cleanup after resources are already gone succeeds cleanly.
	reconciler.cleanupPrebuildSandbox(t.Context(), "eval-runner", "base-old", target)
}
