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
	"encoding/json"
	"fmt"
	"slices"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/internal/fakes"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestCandidateOnlyBackfill(t *testing.T) {
	scheme := setupScheme(t)
	const namespace, baseSHA, headSHA = "eval-runner", "bbbbbbb111111111111111111111111111111111", "aaaaaaa222222222222222222222222222222222"
	const baseManifestPath, candidateManifestPath = "gs://test-bucket/runs/base-bbbbbbb/manifest.json", "gs://test-bucket/runs/pr-10463-aaaaaaa/manifest.json"
	marshalManifest := func(evals ...v1alpha1.ManifestEval) []byte {
		data, err := json.Marshal(v1alpha1.Manifest{Evals: evals})
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		return data
	}
	baseManifest := marshalManifest(v1alpha1.ManifestEval{ID: "shared/eval-1", Spec: "shared.py"})
	candidateEvals := []v1alpha1.ManifestEval{{ID: "shared/eval-1", Spec: "shared.py"}, {ID: "new/unsupported", Resources: []v1alpha1.ManifestResource{{Type: "unsupported-gpu"}}}}
	for index := 1; index <= 11; index++ {
		candidateEvals = append(candidateEvals, v1alpha1.ManifestEval{ID: fmt.Sprintf("new/eval-%02d", index), Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}})
	}
	candidateManifest := marshalManifest(candidateEvals...)
	completedCandidateStatus := func(evals ...v1alpha1.EvalStatus) v1alpha1.RunStatus {
		return v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: candidateManifestPath}, Evals: evals}
	}
	reconcileAndList := func(t *testing.T, kubeClient client.Client, reconciler *ComparisonReconciler, times int) []v1alpha1.Run {
		t.Helper()
		for range times {
			if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: "pr-10463"}}); err != nil {
				t.Fatalf("reconcile: %v", err)
			}
		}
		var runList v1alpha1.RunList
		if err := kubeClient.List(t.Context(), &runList, client.InNamespace(namespace), client.MatchingLabels{LabelRole: RoleCandidateBackfill}); err != nil {
			t.Fatalf("list backfill runs: %v", err)
		}
		return runList.Items
	}
	newFixture := func(pullRequestState string, comparisonPhase v1alpha1.ComparisonPhase, status v1alpha1.RunStatus, comparisonEvals []string) (client.Client, *ComparisonReconciler) {
		fakeGCS := fakes.NewFakeStorageClient()
		fakeGCS.Objects["test-bucket/runs/base-bbbbbbb/manifest.json"] = fakes.FakeObject{Data: baseManifest}
		fakeGCS.Objects["test-bucket/runs/pr-10463-aaaaaaa/manifest.json"] = fakes.FakeObject{Data: candidateManifest}
		sink, err := gcs.New(t.Context(), "gs://test-bucket", gcs.WithStorageClient(fakeGCS))
		if err != nil {
			t.Fatalf("new gcs sink: %v", err)
		}
		baselinePhase := v1alpha1.RunPhaseCompleted
		if comparisonPhase == v1alpha1.ComparisonPhaseRunning {
			baselinePhase = v1alpha1.RunPhaseRunning
		}
		objects := []client.Object{
			&v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-bbbbbbb", Namespace: namespace}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: baseSHA}, Model: "mockllm/model"}, Status: v1alpha1.RunStatus{Phase: baselinePhase, Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: baseManifestPath}}},
			&v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-10463-aaaaaaa", Namespace: namespace, Labels: map[string]string{LabelPR: "10463", LabelHeadSHA: headSHA, LabelRepo: "gke-labs_kube-agents", LabelTargetRepo: "gke-labs_kube-agents"}}, Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git", Commit: headSHA}, Model: "mockllm/model", SampleRange: &v1alpha1.SampleRange{Start: 1, End: 4}}, Status: status},
			&v1alpha1.Comparison{ObjectMeta: metav1.ObjectMeta{Name: "pr-10463", Namespace: namespace, UID: "comp-uid-10463", Labels: map[string]string{LabelPR: "10463", LabelHeadSHA: headSHA, consumer.LabelPRState: pullRequestState}}, Spec: v1alpha1.ComparisonSpec{Baseline: v1alpha1.ComparisonRunRef{Run: "base-bbbbbbb"}, Candidate: v1alpha1.ComparisonRunRef{Run: "pr-10463-aaaaaaa"}, Evals: comparisonEvals, PullRequest: &v1alpha1.PullRequestSpec{Repository: "gke-labs/kube-agents", Number: 10463, HeadSHA: headSHA}}, Status: v1alpha1.ComparisonStatus{Phase: comparisonPhase, CompletionTime: ptr.To(metav1.Now()), ObservedBaselineRun: "base-bbbbbbb", ObservedCandidateRun: "pr-10463-aaaaaaa", Reporting: &v1alpha1.ComparisonReportingStatus{Message: "reported"}}},
		}
		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).WithStatusSubresource(objects...).Build()
		return kubeClient, &ComparisonReconciler{Client: kubeClient, Scheme: scheme, ArtifactSink: sink}
	}

	t.Run("bounded waves and duplicate avoidance", func(t *testing.T) {
		kubeClient, reconciler := newFixture(consumer.StateOpen, v1alpha1.ComparisonPhaseCompleted, completedCandidateStatus(
			v1alpha1.EvalStatus{ID: "shared/eval-1", Phase: v1alpha1.EvalPhaseCompleted},
			v1alpha1.EvalStatus{ID: "new/eval-01", Phase: v1alpha1.EvalPhaseCompleted},
			v1alpha1.EvalStatus{ID: "new/eval-02", Phase: v1alpha1.EvalPhaseSkipped},
		), nil)
		backfillRuns := reconcileAndList(t, kubeClient, reconciler, 2)
		wantWave1 := []string{"new/eval-02", "new/eval-03", "new/eval-04", "new/eval-05", "new/eval-06", "new/eval-07", "new/eval-08", "new/eval-09"}
		if len(backfillRuns) != 1 || !slices.Equal(backfillRuns[0].Spec.Evals, wantWave1) ||
			backfillRuns[0].Labels[LabelPR] != "10463" || backfillRuns[0].Labels[LabelHeadSHA] != headSHA || backfillRuns[0].Labels[LabelComparison] != "pr-10463" {
			t.Fatalf("unexpected wave 1 backfill runs: %+v", backfillRuns)
		}
		wave1Run := backfillRuns[0]
		wave1Run.Status.Phase = v1alpha1.RunPhaseCompleted
		if err := kubeClient.Status().Update(t.Context(), &wave1Run); err != nil {
			t.Fatalf("complete wave 1: %v", err)
		}
		backfillRuns = reconcileAndList(t, kubeClient, reconciler, 1)
		if len(backfillRuns) != 2 {
			t.Fatalf("expected 2 backfill runs, got %d", len(backfillRuns))
		}
		wave2Run := backfillRuns[0]
		if wave2Run.Name == wave1Run.Name {
			wave2Run = backfillRuns[1]
		}
		if !slices.Equal(wave2Run.Spec.Evals, []string{"new/eval-10", "new/eval-11"}) {
			t.Fatalf("unexpected wave 2 backfill runs: %+v", backfillRuns)
		}
		wave2Run.Status.Phase = v1alpha1.RunPhaseCompleted
		if err := kubeClient.Status().Update(t.Context(), &wave2Run); err != nil {
			t.Fatalf("complete wave 2: %v", err)
		}
		if got := reconcileAndList(t, kubeClient, reconciler, 1); len(got) != 2 {
			t.Fatalf("expected no further backfill runs, got %d", len(got))
		}
	})

	t.Run("skip guards and comparison.spec.evals", func(t *testing.T) {
		for _, testCase := range []struct {
			name, state string
			phase       v1alpha1.ComparisonPhase
			status      v1alpha1.RunStatus
			evals, want []string
		}{
			{"closed", consumer.StateClosed, v1alpha1.ComparisonPhaseCompleted, completedCandidateStatus(), nil, nil},
			{"merged", consumer.StateMerged, v1alpha1.ComparisonPhaseCompleted, completedCandidateStatus(), nil, nil},
			{"running", consumer.StateOpen, v1alpha1.ComparisonPhaseRunning, completedCandidateStatus(), nil, nil},
			{"failed-prebuild", consumer.StateOpen, v1alpha1.ComparisonPhaseCompleted, v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: candidateManifestPath}, Prebuilds: []v1alpha1.PrebuildStatus{{Name: "images", Phase: v1alpha1.PrebuildPhaseFailed}}}, nil, nil},
			{"failed-discovery", consumer.StateOpen, v1alpha1.ComparisonPhaseCompleted, v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: candidateManifestPath}, Conditions: []metav1.Condition{{Type: v1alpha1.ConditionTypeDiscovered, Status: metav1.ConditionFalse}}}, nil, nil},
			{"superseded", consumer.StateOpen, v1alpha1.ComparisonPhaseCompleted, v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseCompleted, Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: candidateManifestPath}, Conditions: []metav1.Condition{{Type: v1alpha1.ConditionTypeSuperseded, Status: metav1.ConditionTrue}}}, nil, nil},
			{"spec-evals", consumer.StateOpen, v1alpha1.ComparisonPhaseCompleted, completedCandidateStatus(v1alpha1.EvalStatus{ID: "new/eval-01", Phase: v1alpha1.EvalPhaseCompleted}), []string{"shared/eval-1", "new/eval-01", "new/eval-02"}, []string{"new/eval-02"}},
		} {
			kubeClient, reconciler := newFixture(testCase.state, testCase.phase, testCase.status, testCase.evals)
			got := reconcileAndList(t, kubeClient, reconciler, 1)
			if len(testCase.want) == 0 && len(got) != 0 {
				t.Fatalf("%s: expected 0 backfill runs, got %d", testCase.name, len(got))
			}
			if len(testCase.want) > 0 && (len(got) != 1 || !slices.Equal(got[0].Spec.Evals, testCase.want)) {
				t.Fatalf("%s: got %+v, want %v", testCase.name, got, testCase.want)
			}
		}
	})
}
