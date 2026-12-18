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
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
			newer := matchingNewerBaselineRuns(&tc.run, []v1alpha1.Run{tc.run, tc.other})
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
