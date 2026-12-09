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

func buildHistoryBaselineRun(namespace, name, repoURL, branch, model string, manifest *v1alpha1.Manifest) *v1alpha1.Run {
	now := metav1.NewTime(time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC))
	evals := make([]v1alpha1.EvalStatus, 0, len(manifest.Evals))
	for _, ev := range manifest.Evals {
		var rate float64
		var successes int
		switch {
		case ev.ID[:7] == "failing":
			rate, successes = 0.20, 2
		case ev.ID[:9] == "uncertain":
			rate, successes = 0.70, 7
		default:
			rate, successes = 1.00, 10
		}
		r := rate
		evals = append(evals, v1alpha1.EvalStatus{
			ID:          ev.ID,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   successes,
			SuccessRate: &r,
		})
	}
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			Namespace:         namespace,
			CreationTimestamp: now,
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
		ns      = "default"
		repoURL = "https://github.com/example/large-suite.git"
		commit  = "2222222222222222222222222222222222222222"
	)
	manifest := buildControllerLargeManifest()
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	sink := artifacts.NewInMemorySink()
	manifestURI, err := sink.StoreManifest(ctx, artifacts.RunMetadata{
		RunNamespace: ns,
		RunName:      "candidate-new-model",
		Commit:       commit,
		EvalCount:    len(manifest.Evals),
	}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest: %v", err)
	}
	manifestHash := manifestSHA256(manifestBytes)

	// Sibling baseline Run on main with baseline model provides history for a brand-new candidate model.
	historyRun := buildHistoryBaselineRun(ns, "baseline-main", repoURL, "main", "google/gemini-baseline", manifest)

	candidateRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "candidate-new-model",
			Namespace: ns,
			Labels: map[string]string{
				configkeys.LabelBranch: "main",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: commit},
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

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}).
		WithObjects(historyRun, candidateRun).
		Build()

	reconciler := &RunReconciler{
		Client:       c,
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
		case id[:7] == "failing":
			strataHit["failing"]++
			rate = 0.20
		case id[:9] == "uncertain":
			strataHit["uncertain"]++
			rate = 0.70
		default:
			strataHit["passing"]++
			rate = 1.00
		}
		r := rate
		selectedStatuses[i].Phase = v1alpha1.EvalPhaseCompleted
		selectedStatuses[i].Samples = 10
		selectedStatuses[i].Successes = int(math.Round(rate * 10))
		selectedStatuses[i].SuccessRate = &r
	}
	if strataHit["failing"] == 0 || strataHit["uncertain"] == 0 || strataHit["passing"] == 0 {
		t.Fatalf("expected all 3 strata covered in 12-eval subset, got %v", strataHit)
	}

	// 2. Persist completed evals on candidateRun and reconcile Running -> Completed to verify SuiteEstimate.
	candidateRun.Status.Evals = selectedStatuses
	if err := c.Status().Update(ctx, candidateRun); err != nil {
		t.Fatalf("status update: %v", err)
	}

	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: candidateRun.Name}}); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}

	var updated v1alpha1.Run
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: candidateRun.Name}, &updated); err != nil {
		t.Fatalf("Get updated Run: %v", err)
	}
	if updated.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("Phase = %q, want Completed", updated.Status.Phase)
	}
	if updated.Status.Summary == nil || updated.Status.Summary.SuiteEstimate == nil {
		t.Fatalf("expected Run.Status.Summary.SuiteEstimate to be populated")
	}

	est := updated.Status.Summary.SuiteEstimate
	// True full-suite score = (4*0.20 + 6*0.70 + 30*1.00) / 40 = 35 / 40 = 0.875.
	wantScore := 0.875
	if math.Abs(est.Score-wantScore) > 1e-6 {
		t.Errorf("SuiteEstimate.Score = %.5f, want %.5f", est.Score, wantScore)
	}
	if est.EvaluatedEvals != 12 || est.TotalEvals != 40 || !est.IsSubset {
		t.Errorf("unexpected coverage: %d/%d isSubset=%v", est.EvaluatedEvals, est.TotalEvals, est.IsSubset)
	}
	if !est.HasFullStrataCoverage || !est.UsedBaselineHistory {
		t.Errorf("expected full strata coverage and baseline history usage: %+v", est)
	}
	if est.Delta == nil || math.Abs(*est.Delta) > 1e-6 {
		t.Errorf("expected delta ~0, got %+v", est.Delta)
	}
}

func TestComparisonReconciler_FullBaselineVsSubsetCandidateProducesSuiteEstimate(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme: %v", err)
	}

	const (
		ns         = "default"
		repoURL    = "https://github.com/example/large-suite.git"
		baseCommit = "1111111111111111111111111111111111111111"
		candCommit = "2222222222222222222222222222222222222222"
	)
	manifest := buildControllerLargeManifest()
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}

	sink := artifacts.NewInMemorySink()
	manifestURI, err := sink.StoreManifest(ctx, artifacts.RunMetadata{
		RunNamespace: ns,
		RunName:      "cand-subset",
		Commit:       candCommit,
		EvalCount:    len(manifest.Evals),
	}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest: %v", err)
	}
	manifestHash := manifestSHA256(manifestBytes)

	// Build a full 40-eval baseline Run and a 12-eval stratified candidate Run.
	baseRun := buildHistoryBaselineRun(ns, "base-full", repoURL, "main", "google/gemini-base", manifest)
	baseRun.Status.Discovery.ManifestPath = manifestURI
	baseRun.Status.Discovery.ManifestHash = manifestHash

	// Candidate evaluates 4 failing, 4 uncertain, 4 passing = 12 evals, improving failing 0.20 -> 0.70 (+0.50).
	// True full-suite baseline = 35/40 = 0.875.
	// True full-suite delta = (4 * +0.50) / 40 = +0.050.
	// True full-suite candidate = 0.925.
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
		out := make([]stats.SampleScore, total)
		for i := range total {
			score := 0.0
			if i < passes {
				score = 1.0
			}
			out[i] = stats.SampleScore{ID: fmt.Sprintf("s%d", i+1), Score: score}
		}
		return out
	}

	// Store synthetic Inspect logs for the 12 compared evals on both baseline and candidate.
	for i := range baseRun.Status.Evals {
		id := baseRun.Status.Evals[i].ID
		if !selectedSet[id] {
			continue
		}
		passes := baseRun.Status.Evals[i].Successes
		logData := makeSyntheticInspectLog(id, makeScores(passes, 10))
		loc, err := sink.StoreEvalFile(ctx, artifacts.RunMetadata{
			RunNamespace: ns,
			RunName:      baseRun.Name,
			Commit:       baseCommit,
			EvalID:       id,
		}, "eval.json", logData)
		if err != nil {
			t.Fatalf("StoreEvalFile base %s: %v", id, err)
		}
		baseRun.Status.Evals[i].LogPath = loc
	}

	candEvals := make([]v1alpha1.EvalStatus, 0, len(selectedIDs))
	for _, id := range selectedIDs {
		var passes int
		switch {
		case id[:7] == "failing":
			passes = 7
		case id[:9] == "uncertain":
			passes = 7
		default:
			passes = 10
		}
		rate := float64(passes) / 10.0
		logData := makeSyntheticInspectLog(id, makeScores(passes, 10))
		loc, err := sink.StoreEvalFile(ctx, artifacts.RunMetadata{
			RunNamespace: ns,
			RunName:      "cand-subset",
			Commit:       candCommit,
			EvalID:       id,
		}, "eval.json", logData)
		if err != nil {
			t.Fatalf("StoreEvalFile cand %s: %v", id, err)
		}
		candEvals = append(candEvals, v1alpha1.EvalStatus{
			ID:          id,
			Phase:       v1alpha1.EvalPhaseCompleted,
			Samples:     10,
			Successes:   passes,
			SuccessRate: &rate,
			LogPath:     loc,
		})
	}

	candRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "cand-subset",
			Namespace: ns,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: candCommit},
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
			Evals: candEvals,
		},
	}

	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "comp-subset-model",
			Namespace: ns,
		},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:  v1alpha1.ComparisonRunRef{Run: baseRun.Name},
			Candidate: v1alpha1.ComparisonRunRef{Run: candRun.Name},
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.Comparison{}).
		WithObjects(baseRun, candRun, comp).
		Build()

	reconciler := &ComparisonReconciler{
		Client:       c,
		Scheme:       scheme,
		ArtifactSink: sink,
	}

	if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: comp.Name}}); err != nil {
		t.Fatalf("Reconcile comparison: %v", err)
	}

	var updated v1alpha1.Comparison
	if err := c.Get(ctx, types.NamespacedName{Namespace: ns, Name: comp.Name}, &updated); err != nil {
		t.Fatalf("Get updated Comparison: %v", err)
	}
	if updated.Status.Phase != v1alpha1.ComparisonPhaseCompleted {
		t.Fatalf("Phase = %q, want Completed (message=%q)", updated.Status.Phase, updated.Status.Message)
	}
	if updated.Status.SuiteEstimate == nil {
		t.Fatalf("expected Comparison.Status.SuiteEstimate to be populated")
	}

	est := updated.Status.SuiteEstimate
	if est.EvaluatedEvals != 12 || est.TotalEvals != 40 || !est.IsSubset {
		t.Errorf("unexpected coverage: %d/%d isSubset=%v", est.EvaluatedEvals, est.TotalEvals, est.IsSubset)
	}
	if math.Abs(est.Score-0.925) > 1e-6 {
		t.Errorf("SuiteEstimate.Score = %.5f, want 0.92500", est.Score)
	}
	if est.BaselineScore == nil || math.Abs(*est.BaselineScore-0.875) > 1e-6 {
		t.Errorf("SuiteEstimate.BaselineScore = %+v, want 0.87500", est.BaselineScore)
	}
	if est.Delta == nil || math.Abs(*est.Delta-0.050) > 1e-6 {
		t.Errorf("SuiteEstimate.Delta = %+v, want +0.05000", est.Delta)
	}
	if est.DeltaCI == nil || est.DeltaCI.Lower > *est.Delta || est.DeltaCI.Upper < *est.Delta {
		t.Errorf("invalid DeltaCI %+v around delta %.4f", est.DeltaCI, *est.Delta)
	}
}
