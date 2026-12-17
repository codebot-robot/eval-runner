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
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/stats"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func buildControllerLargeManifest() *v1alpha1.Manifest {
	manifest := &v1alpha1.Manifest{}
	// 4 failing, 6 uncertain, 30 passing = 40 evals total.
	for i := range 4 {
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: fmt.Sprintf("failing/eval-%02d", i)})
	}
	for i := range 6 {
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: fmt.Sprintf("uncertain/eval-%02d", i)})
	}
	for i := range 30 {
		manifest.Evals = append(manifest.Evals, v1alpha1.ManifestEval{ID: fmt.Sprintf("passing/eval-%02d", i)})
	}
	return manifest
}

func manifestSHA256(data []byte) string {
	sum := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(sum[:])
}

func buildHistoryBaselineRun(namespace, name, repoURL, branch, model string, createdAt time.Time, manifest *v1alpha1.Manifest) *v1alpha1.Run {
	created := metav1.NewTime(createdAt)
	evals := make([]v1alpha1.EvalStatus, 0, len(manifest.Evals))
	for _, evalEntry := range manifest.Evals {
		var rate float64
		var successes int
		switch {
		case strings.HasPrefix(evalEntry.ID, "failing/"):
			rate, successes = 0.20, 2
		case strings.HasPrefix(evalEntry.ID, "uncertain/"):
			rate, successes = 0.70, 7
		default:
			rate, successes = 1.00, 10
		}
		rateCopy := rate
		evals = append(evals, v1alpha1.EvalStatus{
			ID:          evalEntry.ID,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   successes,
			SuccessRate: &rateCopy,
		})
	}
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         namespace,
			CreationTimestamp: created,
			Labels: map[string]string{
				configkeys.LabelBranch: branch,
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: "1111111111111111111111111111111111111111"},
			Model: model,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{
				EvalCount: len(manifest.Evals),
			},
			Evals: evals,
		},
	}
}

func TestRunReconciler_EvalSubsetSelectionAndSuiteEstimateOnCompletion(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	const (
		namespace       = "default"
		repoURL         = "https://github.com/example/large-suite.git"
		candidateCommit = "2222222222222222222222222222222222222222"
	)
	baseTime := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	manifest := buildControllerLargeManifest()
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	manifestURI, err := artifacts.StoreManifest(ctx, sink, artifacts.RunMetadata{
		RunNamespace: namespace,
		RunName:      "candidate-new-model",
		Commit:       candidateCommit,
		EvalCount:    len(manifest.Evals),
	}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest: %v", err)
	}
	manifestHash := manifestSHA256(manifestBytes)

	// Sibling baseline Run created BEFORE candidateRun provides history for a brand-new candidate model.
	historyRun := buildHistoryBaselineRun(namespace, "baseline-main", repoURL, "main", "google/gemini-baseline", baseTime, manifest)

	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "candidate-new-model",
			Namespace:         namespace,
			CreationTimestamp: metav1.NewTime(baseTime.Add(5 * time.Minute)),
			Labels: map[string]string{
				configkeys.LabelBranch: "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: candidateCommit},
			Model: "google/gemini-new-candidate",
			EvalSubset: &v1alpha1.EvalSubsetSpec{
				MaxEvals: ptr.To(12),
				Seed:     ptr.To(int64(2026)),
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Discovery: &v1alpha1.RunDiscoveryStatus{
				ManifestPath: manifestURI,
				ManifestHash: manifestHash,
				EvalCount:    len(manifest.Evals),
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}).
		WithObjects(historyRun, candidateRun).
		Build()

	reconciler := &RunReconciler{
		Client:       kubeClient,
		Scheme:       scheme,
		ArtifactSink: sink,
	}

	// 1. Verify initializeTasksForRun selects a budgeted 12-eval stratified subset covering all 3 strata.
	selectedStatuses := reconciler.initializeTasksForRun(ctx, candidateRun, manifest)
	if len(selectedStatuses) != 12 {
		t.Fatalf("selected %d evals, want 12", len(selectedStatuses))
	}

	strataHit := map[string]int{}
	for i := range selectedStatuses {
		id := selectedStatuses[i].ID
		var rate float64
		switch {
		case strings.HasPrefix(id, "failing/"):
			strataHit["failing"]++
			rate = 0.20
		case strings.HasPrefix(id, "uncertain/"):
			strataHit["uncertain"]++
			rate = 0.70
		default:
			strataHit["passing"]++
			rate = 1.00
		}
		rateCopy := rate
		selectedStatuses[i].Phase = v1alpha1.EvalPhaseCompleted
		selectedStatuses[i].Samples = 10
		selectedStatuses[i].Successes = int(math.Round(rate * 10))
		selectedStatuses[i].SuccessRate = &rateCopy
	}
	if strataHit["failing"] == 0 || strataHit["uncertain"] == 0 || strataHit["passing"] == 0 {
		t.Fatalf("expected all 3 strata covered in 12-eval subset, got %v", strataHit)
	}

	// 2. Add a newer baseline Run created AFTER candidateRun with inverted outcomes (0% on passing)
	//    and clear the in-memory cache to verify CreationTimestamp anchoring prevents post-hoc strata drift.
	laterRun := buildHistoryBaselineRun(namespace, "later-baseline-main", repoURL, "main", "google/gemini-baseline", baseTime.Add(10*time.Minute), manifest)
	for i := range laterRun.Status.Evals {
		zero := 0.0
		laterRun.Status.Evals[i].Successes = 0
		laterRun.Status.Evals[i].SuccessRate = &zero
	}
	if err := kubeClient.Create(ctx, laterRun); err != nil {
		t.Fatalf("Create laterRun: %v", err)
	}
	reconciler.evictCachedSuiteHistory(namespace + "/" + candidateRun.Name)

	// 3. Persist completed evals on candidateRun and reconcile Running -> Completed to verify SuiteEstimate.
	candidateRun.Status.Evals = selectedStatuses
	if err := kubeClient.Status().Update(ctx, candidateRun); err != nil {
		t.Fatalf("status update: %v", err)
	}

	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: candidateRun.Name}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: candidateRun.Name}, &updated); err != nil {
		t.Fatalf("Get updated Run: %v", err)
	}
	if updated.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Phase = %q, want Completed", updated.Status.Phase)
	}
	if updated.Status.Summary == nil || updated.Status.Summary.SuiteEstimate == nil {
		t.Fatalf("expected Run.Status.Summary.SuiteEstimate to be populated")
	}

	estimate := updated.Status.Summary.SuiteEstimate
	// True full-suite score = (4*0.20 + 6*0.70 + 30*1.00) / 40 = 35 / 40 = 0.875.
	wantScore := 0.875
	if math.Abs(estimate.Score-wantScore) > 1e-6 {
		t.Errorf("SuiteEstimate.Score = %.5f, want %.5f", estimate.Score, wantScore)
	}
	if estimate.EvaluatedEvals != 12 || estimate.TotalEvals != 40 || !estimate.IsSubset {
		t.Errorf("unexpected coverage: %d/%d isSubset=%v", estimate.EvaluatedEvals, estimate.TotalEvals, estimate.IsSubset)
	}
	if !estimate.HasFullStrataCoverage || !estimate.UsedBaselineHistory {
		t.Errorf("expected full strata coverage and baseline history usage: %+v", estimate)
	}
	if estimate.Delta == nil || math.Abs(*estimate.Delta) > 1e-6 {
		t.Errorf("expected delta ~0 anchored to pre-creation history, got %+v", estimate.Delta)
	}
}

func TestComparisonReconciler_FullBaselineVsSubsetCandidateProducesSuiteEstimate(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	const (
		namespace       = "default"
		repoURL         = "https://github.com/example/large-suite.git"
		baselineCommit  = "1111111111111111111111111111111111111111"
		candidateCommit = "2222222222222222222222222222222222222222"
	)
	baseTime := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	manifest := buildControllerLargeManifest()
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	manifestURI, err := artifacts.StoreManifest(ctx, sink, artifacts.RunMetadata{
		RunNamespace: namespace,
		RunName:      "candidate-subset",
		Commit:       candidateCommit,
		EvalCount:    len(manifest.Evals),
	}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest: %v", err)
	}
	manifestHash := manifestSHA256(manifestBytes)

	// Build a full 40-eval baseline Run and a 12-eval stratified candidate Run.
	baselineRun := buildHistoryBaselineRun(namespace, "baseline-full", repoURL, "main", "google/gemini-base", baseTime, manifest)
	baselineRun.Status.Discovery.ManifestPath = manifestURI
	baselineRun.Status.Discovery.ManifestHash = manifestHash

	// Candidate evaluates 4 failing, 4 uncertain, 4 passing = 12 evals, improving failing 0.20 -> 0.70 (+0.50).
	// True full-suite baseline = 35/40 = 0.875; delta = +0.050; candidate = 0.925.
	selectedIDs := []string{
		"failing/eval-00", "failing/eval-01", "failing/eval-02", "failing/eval-03",
		"uncertain/eval-00", "uncertain/eval-01", "uncertain/eval-02", "uncertain/eval-03",
		"passing/eval-00", "passing/eval-01", "passing/eval-02", "passing/eval-03",
	}
	selectedSet := map[string]bool{}
	for _, id := range selectedIDs {
		selectedSet[id] = true
	}

	makeScores := func(passes, total int) []stats.SampleScore {
		scores := make([]stats.SampleScore, total)
		for i := range total {
			score := 0.0
			if i < passes {
				score = 1.0
			}
			scores[i] = stats.SampleScore{ID: fmt.Sprintf("s%d", i+1), Score: score}
		}
		return scores
	}

	for i := range baselineRun.Status.Evals {
		id := baselineRun.Status.Evals[i].ID
		if !selectedSet[id] {
			continue
		}
		passes := baselineRun.Status.Evals[i].Successes
		logData := makeSyntheticInspectLog(id, makeScores(passes, 10))
		location, err := artifacts.StoreEvalFile(ctx, sink, artifacts.RunMetadata{
			RunNamespace: namespace,
			RunName:      baselineRun.Name,
			Commit:       baselineCommit,
			EvalID:       id,
		}, "eval.json", logData)
		if err != nil {
			t.Fatalf("StoreEvalFile baseline %s: %v", id, err)
		}
		baselineRun.Status.Evals[i].LogPath = location
	}

	candidateEvals := make([]v1alpha1.EvalStatus, 0, len(selectedIDs))
	for _, id := range selectedIDs {
		var passes int
		switch {
		case strings.HasPrefix(id, "failing/"):
			passes = 7
		case strings.HasPrefix(id, "uncertain/"):
			passes = 7
		default:
			passes = 10
		}
		rate := float64(passes) / 10.0
		logData := makeSyntheticInspectLog(id, makeScores(passes, 10))
		location, err := artifacts.StoreEvalFile(ctx, sink, artifacts.RunMetadata{
			RunNamespace: namespace,
			RunName:      "candidate-subset",
			Commit:       candidateCommit,
			EvalID:       id,
		}, "eval.json", logData)
		if err != nil {
			t.Fatalf("StoreEvalFile candidate %s: %v", id, err)
		}
		candidateEvals = append(candidateEvals, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   passes,
			SuccessRate: &rate,
			LogPath:     location,
		})
	}

	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "candidate-subset",
			Namespace:         namespace,
			CreationTimestamp: metav1.NewTime(baseTime.Add(5 * time.Minute)),
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: candidateCommit},
			Model: "google/gemini-candidate",
			Evals: selectedIDs,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Discovery: &v1alpha1.RunDiscoveryStatus{
				ManifestPath: manifestURI,
				ManifestHash: manifestHash,
				EvalCount:    len(manifest.Evals),
			},
			Evals: candidateEvals,
		},
	}

	comparison := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "comparison-subset-model",
			Namespace:         namespace,
			CreationTimestamp: metav1.NewTime(baseTime.Add(6 * time.Minute)),
		},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:  v1alpha1.ComparisonRunRef{Run: baselineRun.Name},
			Candidate: v1alpha1.ComparisonRunRef{Run: candidateRun.Name},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.Comparison{}).
		WithObjects(baselineRun, candidateRun, comparison).
		Build()

	reconciler := &ComparisonReconciler{
		Client:       kubeClient,
		Scheme:       scheme,
		ArtifactSink: sink,
	}

	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: namespace, Name: comparison.Name}}); err != nil {
		t.Fatalf("Reconcile comparison: %v", err)
	}

	var updated v1alpha1.Comparison
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: comparison.Name}, &updated); err != nil {
		t.Fatalf("Get updated Comparison: %v", err)
	}
	if updated.Status.Phase != v1alpha1.ComparisonPhaseCompleted {
		t.Fatalf("Phase = %q, want Completed (message=%q)", updated.Status.Phase, updated.Status.Message)
	}
	if updated.Status.SuiteEstimate == nil {
		t.Fatalf("expected Comparison.Status.SuiteEstimate to be populated")
	}

	estimate := updated.Status.SuiteEstimate
	if estimate.EvaluatedEvals != 12 || estimate.TotalEvals != 40 || !estimate.IsSubset {
		t.Errorf("unexpected coverage: %d/%d isSubset=%v", estimate.EvaluatedEvals, estimate.TotalEvals, estimate.IsSubset)
	}
	if math.Abs(estimate.Score-0.925) > 1e-6 {
		t.Errorf("SuiteEstimate.Score = %.5f, want 0.92500", estimate.Score)
	}
	if estimate.BaselineScore == nil || math.Abs(*estimate.BaselineScore-0.875) > 1e-6 {
		t.Errorf("SuiteEstimate.BaselineScore = %+v, want 0.87500", estimate.BaselineScore)
	}
	if estimate.Delta == nil || math.Abs(*estimate.Delta-0.050) > 1e-6 {
		t.Errorf("SuiteEstimate.Delta = %+v, want +0.05000", estimate.Delta)
	}
	if estimate.DeltaCI == nil || estimate.DeltaCI.Lower > *estimate.Delta || estimate.DeltaCI.Upper < *estimate.Delta {
		t.Errorf("invalid DeltaCI %+v around delta %.4f", estimate.DeltaCI, *estimate.Delta)
	}
}
