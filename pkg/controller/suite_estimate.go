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
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

func stratifiedSelectionOptionsFromSpec(spec *v1alpha1.EvalSubsetSpec, seedParts ...string) pooling.StratifiedSelectionOptions {
	if spec == nil {
		return pooling.StratifiedSelectionOptions{}
	}
	opts := pooling.StratifiedSelectionOptions{
		MinPassingFraction: spec.MinPassingFraction,
	}
	if spec.MaxEvals != nil && *spec.MaxEvals > 0 {
		opts.MaxEvals = *spec.MaxEvals
	}
	if spec.TimeBudget != nil && spec.TimeBudget.Duration > 0 {
		opts.TimeBudget = spec.TimeBudget.Duration
	}
	if spec.Seed != nil && *spec.Seed != 0 {
		opts.Seed = *spec.Seed
	} else {
		opts.Seed = pooling.DeriveStratifiedSeed(seedParts...)
	}
	return opts
}

func loadRepoHistoryEstimate(
	ctx context.Context,
	reader client.Reader,
	namespace, repoURL, branch, model, excludeRunName string,
) *pooling.HistoryEstimate {
	if reader == nil || namespace == "" {
		return nil
	}
	var runList v1alpha1.RunList
	if err := reader.List(ctx, &runList, client.InNamespace(namespace)); err != nil {
		return nil
	}
	runs := make([]*v1alpha1.Run, 0, len(runList.Items))
	for i := range runList.Items {
		item := &runList.Items[i]
		if item.Name == excludeRunName {
			continue
		}
		runs = append(runs, item)
	}
	if len(runs) == 0 {
		return nil
	}

	var repoRef forge.RepoRef
	if repoURL != "" {
		if parsed, ok := forge.ParseRepoURL(repoURL); ok {
			repoRef = parsed
		}
	}

	// Prefer exact (repo, branch, model) history, then fall back to any baseline model on
	// the same branch (important when evaluating a brand-new candidate model), and finally
	// repo-wide history across branches.
	candidates := []pooling.HistoryEstimateOptions{
		{Repository: repoRef, Branch: branch, Model: model},
	}
	if model != "" {
		candidates = append(candidates, pooling.HistoryEstimateOptions{Repository: repoRef, Branch: branch})
	}
	if branch != "" {
		candidates = append(candidates, pooling.HistoryEstimateOptions{Repository: repoRef})
	}

	for _, opt := range candidates {
		est := pooling.EstimateHistory(runs, opt)
		if est != nil && len(est.Evals) > 0 {
			return est
		}
	}
	return nil
}

func countManifestUniqueEvals(manifest *v1alpha1.Manifest) int {
	if manifest == nil {
		return 0
	}
	seen := make(map[string]bool, len(manifest.Evals))
	for _, ev := range manifest.Evals {
		if ev.ID != "" {
			seen[ev.ID] = true
		}
	}
	for _, set := range manifest.EvalSets {
		for _, ev := range set.Evals {
			if ev.ID != "" {
				seen[ev.ID] = true
			}
		}
	}
	return len(seen)
}

func hasScoredRunEval(evals []v1alpha1.EvalStatus) bool {
	for _, ev := range evals {
		if ev.Phase == v1alpha1.EvalPhaseCompleted && (ev.SuccessRate != nil || ev.MeanScore != nil) {
			return true
		}
	}
	return false
}

func shouldComputeRunSuiteEstimate(run *v1alpha1.Run, manifest *v1alpha1.Manifest, evals []v1alpha1.EvalStatus) bool {
	if run == nil || !hasScoredRunEval(evals) {
		return false
	}
	if run.Spec.EvalSubset != nil {
		return true
	}
	if manifest != nil {
		total := countManifestUniqueEvals(manifest)
		if total > 0 && len(evals) < total {
			return true
		}
	}
	if run.Status.Discovery != nil && run.Status.Discovery.EvalCount > len(evals) && len(evals) > 0 {
		return true
	}
	return false
}

func computeRunSuiteEstimateStatus(
	ctx context.Context,
	reader client.Reader,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.EvalStatus,
) *v1alpha1.SuiteEstimateStatus {
	if !shouldComputeRunSuiteEstimate(run, manifest, evals) {
		return nil
	}

	branch := ""
	if run.Labels != nil {
		branch = run.Labels[configkeys.LabelBranch]
	}
	history := loadRepoHistoryEstimate(ctx, reader, run.Namespace, run.Spec.Repo.URL, branch, run.Spec.Model, run.Name)

	runCopy := run.DeepCopy()
	runCopy.Status.Evals = evals
	est := pooling.EstimateRunSuiteScore(runCopy, manifest, history, stats.DefaultConfidence)
	if est == nil {
		return nil
	}
	if !est.IsSubset && run.Spec.EvalSubset == nil {
		return nil
	}
	return pooling.SuiteEstimateToStatus(est)
}

func countScoredComparisonEvals(evals []v1alpha1.ComparisonEvalStatus) int {
	count := 0
	for _, ev := range evals {
		if ev.BaseRate != nil && ev.CandidateRate != nil {
			count++
		}
	}
	return count
}

func shouldComputeComparisonSuiteEstimate(
	comp *v1alpha1.Comparison,
	baseRun, candRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.ComparisonEvalStatus,
) bool {
	if comp == nil {
		return false
	}
	scoredCount := countScoredComparisonEvals(evals)
	if scoredCount == 0 {
		return false
	}
	if comp.Spec.EvalSubset != nil {
		return true
	}
	totalSuite := countManifestUniqueEvals(manifest)
	if baseRun != nil {
		if len(baseRun.Status.Evals) > totalSuite {
			totalSuite = len(baseRun.Status.Evals)
		}
		if baseRun.Status.Discovery != nil && baseRun.Status.Discovery.EvalCount > totalSuite {
			totalSuite = baseRun.Status.Discovery.EvalCount
		}
	}
	if candRun != nil {
		if len(candRun.Status.Evals) > totalSuite {
			totalSuite = len(candRun.Status.Evals)
		}
		if candRun.Status.Discovery != nil && candRun.Status.Discovery.EvalCount > totalSuite {
			totalSuite = candRun.Status.Discovery.EvalCount
		}
	}
	return totalSuite > 0 && scoredCount < totalSuite
}

func computeComparisonSuiteEstimateStatus(
	ctx context.Context,
	reader client.Reader,
	comp *v1alpha1.Comparison,
	baseRun, candRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.ComparisonEvalStatus,
) *v1alpha1.SuiteEstimateStatus {
	if !shouldComputeComparisonSuiteEstimate(comp, baseRun, candRun, manifest, evals) {
		return nil
	}

	repoURL := ""
	branch := ""
	model := ""
	excludeRun := ""
	if baseRun != nil {
		repoURL = baseRun.Spec.Repo.URL
		model = baseRun.Spec.Model
		if baseRun.Labels != nil {
			branch = baseRun.Labels[configkeys.LabelBranch]
		}
	}
	if candRun != nil {
		if repoURL == "" {
			repoURL = candRun.Spec.Repo.URL
		}
		excludeRun = candRun.Name
	}

	history := loadRepoHistoryEstimate(ctx, reader, comp.Namespace, repoURL, branch, model, excludeRun)

	compCopy := comp.DeepCopy()
	compCopy.Status.Evals = evals
	est := pooling.EstimateComparisonSuiteScore(compCopy, baseRun, candRun, manifest, history, stats.DefaultConfidence)
	if est == nil {
		return nil
	}
	if !est.IsSubset && comp.Spec.EvalSubset == nil {
		return nil
	}
	return pooling.SuiteEstimateToStatus(est)
}

func (r *RunReconciler) selectStratifiedSubset(ctx context.Context, run *v1alpha1.Run, manifest *v1alpha1.Manifest) []string {
	if run == nil || run.Spec.EvalSubset == nil || manifest == nil {
		return nil
	}
	branch := ""
	if run.Labels != nil {
		branch = run.Labels[configkeys.LabelBranch]
	}
	history := loadRepoHistoryEstimate(ctx, r.Client, run.Namespace, run.Spec.Repo.URL, branch, run.Spec.Model, run.Name)
	opts := stratifiedSelectionOptionsFromSpec(run.Spec.EvalSubset, run.Namespace, run.Name, run.Spec.Repo.Commit)
	selection := pooling.SelectStratifiedEvals(manifest, history, opts)
	return selection.Evals
}

func (r *ComparisonReconciler) resolveComparisonEvalSubset(
	ctx context.Context,
	comp *v1alpha1.Comparison,
	baseRun, candRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
) []string {
	if comp == nil || len(comp.Spec.Evals) > 0 || comp.Spec.EvalSubset == nil {
		return nil
	}
	if manifest == nil {
		manifest = synthesizeManifestFromRuns(baseRun, candRun)
	}
	if manifest == nil {
		return nil
	}
	repoURL := ""
	branch := ""
	model := ""
	excludeRun := ""
	commit := ""
	if baseRun != nil {
		repoURL = baseRun.Spec.Repo.URL
		model = baseRun.Spec.Model
		if baseRun.Labels != nil {
			branch = baseRun.Labels[configkeys.LabelBranch]
		}
	}
	if candRun != nil {
		if repoURL == "" {
			repoURL = candRun.Spec.Repo.URL
		}
		excludeRun = candRun.Name
		commit = candRun.Spec.Repo.Commit
	}
	history := loadRepoHistoryEstimate(ctx, r.Client, comp.Namespace, repoURL, branch, model, excludeRun)
	if history == nil && baseRun != nil && len(baseRun.Status.Evals) > 0 {
		history = pooling.EstimateHistory([]*v1alpha1.Run{baseRun}, pooling.HistoryEstimateOptions{
			MaxRuns: 1,
		})
	}
	opts := stratifiedSelectionOptionsFromSpec(comp.Spec.EvalSubset, comp.Namespace, comp.Name, commit)
	selection := pooling.SelectStratifiedEvals(manifest, history, opts)
	return selection.Evals
}

func synthesizeManifestFromRuns(baseRun, candRun *v1alpha1.Run) *v1alpha1.Manifest {
	seen := make(map[string]bool)
	var evals []v1alpha1.ManifestEval
	add := func(id, evalSet string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		evals = append(evals, v1alpha1.ManifestEval{ID: id, EvalSet: evalSet})
	}
	if baseRun != nil {
		for _, ev := range baseRun.Status.Evals {
			add(ev.ID, ev.EvalSet)
		}
	}
	if candRun != nil {
		for _, ev := range candRun.Status.Evals {
			add(ev.ID, ev.EvalSet)
		}
	}
	if len(evals) == 0 {
		return nil
	}
	return &v1alpha1.Manifest{Evals: evals}
}

// loadManifestBestEffort returns the discovered manifest for a Comparison without failing reconciliation
// if artifact storage is unavailable or the manifest has not been written yet.
func (r *ComparisonReconciler) loadManifestBestEffort(ctx context.Context, candRun, baseRun *v1alpha1.Run) *v1alpha1.Manifest {
	loadCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	manifest, err := r.loadManifest(loadCtx, candRun, baseRun)
	if err != nil {
		return nil
	}
	return manifest
}
