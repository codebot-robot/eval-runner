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

type cachedSuiteHistory struct {
	estimate *pooling.HistoryEstimate
}

func stratifiedSelectionOptionsFromSpec(spec *v1alpha1.EvalSubsetSpec, seedParts ...string) pooling.StratifiedSelectionOptions {
	if spec == nil {
		return pooling.StratifiedSelectionOptions{}
	}
	options := pooling.StratifiedSelectionOptions{
		MinPassingFraction: spec.MinPassingFraction,
	}
	if spec.MaxEvals != nil && *spec.MaxEvals > 0 {
		options.MaxEvals = *spec.MaxEvals
	}
	if spec.Seed != nil && *spec.Seed != 0 {
		options.Seed = *spec.Seed
	} else {
		options.Seed = pooling.DeriveStratifiedSeed(seedParts...)
	}
	return options
}

// loadRepoHistoryEstimate loads historical Run estimates for a repository, strictly anchored to
// Runs created before beforeTime (when non-zero) so design strata remain immutable even if newer
// baseline Runs complete while the target Run or Comparison is in flight.
func loadRepoHistoryEstimate(
	ctx context.Context,
	reader client.Reader,
	namespace, repoURL, branch, model, excludeRunName string,
	beforeTime time.Time,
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
		if !beforeTime.IsZero() && (item.CreationTimestamp.IsZero() || !item.CreationTimestamp.Time.Before(beforeTime)) {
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

	for _, option := range candidates {
		estimate := pooling.EstimateHistory(runs, option)
		if estimate != nil && len(estimate.Evals) > 0 {
			return estimate
		}
	}
	return nil
}

func (r *RunReconciler) getOrLoadSuiteHistory(ctx context.Context, run *v1alpha1.Run) *pooling.HistoryEstimate {
	if run == nil {
		return nil
	}
	key := run.Namespace + "/" + run.Name
	r.suiteHistoryCacheLock.RLock()
	if r.suiteHistoryCache != nil {
		if entry, ok := r.suiteHistoryCache[key]; ok {
			r.suiteHistoryCacheLock.RUnlock()
			return entry.estimate
		}
	}
	r.suiteHistoryCacheLock.RUnlock()

	branch := ""
	if run.Labels != nil {
		branch = run.Labels[configkeys.LabelBranch]
	}
	history := loadRepoHistoryEstimate(
		ctx,
		r.runClient(),
		run.Namespace,
		run.Spec.Repo.URL,
		branch,
		run.Spec.Model,
		run.Name,
		run.CreationTimestamp.Time,
	)

	r.suiteHistoryCacheLock.Lock()
	if r.suiteHistoryCache == nil {
		r.suiteHistoryCache = make(map[string]cachedSuiteHistory)
	}
	r.suiteHistoryCache[key] = cachedSuiteHistory{estimate: history}
	r.suiteHistoryCacheLock.Unlock()
	return history
}

func (r *RunReconciler) evictCachedSuiteHistory(key string) {
	r.suiteHistoryCacheLock.Lock()
	defer r.suiteHistoryCacheLock.Unlock()
	if r.suiteHistoryCache != nil {
		delete(r.suiteHistoryCache, key)
	}
}

func hasScoredRunEval(evals []v1alpha1.EvalStatus) bool {
	for _, evalStatus := range evals {
		if evalStatus.Phase == v1alpha1.EvalPhaseCompleted && (evalStatus.SuccessRate != nil || evalStatus.MeanScore != nil) {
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
		total := pooling.CountManifestEvals(manifest)
		if total > 0 && len(evals) < total {
			return true
		}
	}
	if run.Status.Discovery != nil && run.Status.Discovery.EvalCount > len(evals) && len(evals) > 0 {
		return true
	}
	return false
}

func (r *RunReconciler) computeRunSuiteEstimateStatus(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.EvalStatus,
) *v1alpha1.SuiteEstimateStatus {
	if !shouldComputeRunSuiteEstimate(run, manifest, evals) {
		return nil
	}

	history := r.getOrLoadSuiteHistory(ctx, run)
	runCopy := run.DeepCopy()
	runCopy.Status.Evals = evals
	estimate := pooling.EstimateRunSuiteScore(runCopy, manifest, history, stats.DefaultConfidence)
	if estimate == nil {
		return nil
	}
	if !estimate.IsSubset && run.Spec.EvalSubset == nil {
		return nil
	}
	return pooling.SuiteEstimateToStatus(estimate)
}

func countScoredComparisonEvals(evals []v1alpha1.ComparisonEvalStatus) int {
	count := 0
	for _, evalStatus := range evals {
		if evalStatus.BaseRate != nil && evalStatus.CandidateRate != nil {
			count++
		}
	}
	return count
}

func shouldComputeComparisonSuiteEstimate(
	comparison *v1alpha1.Comparison,
	baselineRun, candidateRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.ComparisonEvalStatus,
) bool {
	if comparison == nil {
		return false
	}
	scoredCount := countScoredComparisonEvals(evals)
	if scoredCount == 0 {
		return false
	}
	totalSuite := pooling.CountManifestEvals(manifest)
	if baselineRun != nil {
		if len(baselineRun.Status.Evals) > totalSuite {
			totalSuite = len(baselineRun.Status.Evals)
		}
		if baselineRun.Status.Discovery != nil && baselineRun.Status.Discovery.EvalCount > totalSuite {
			totalSuite = baselineRun.Status.Discovery.EvalCount
		}
	}
	if candidateRun != nil {
		if len(candidateRun.Status.Evals) > totalSuite {
			totalSuite = len(candidateRun.Status.Evals)
		}
		if candidateRun.Status.Discovery != nil && candidateRun.Status.Discovery.EvalCount > totalSuite {
			totalSuite = candidateRun.Status.Discovery.EvalCount
		}
	}
	return totalSuite > 0 && scoredCount < totalSuite
}

func computeComparisonSuiteEstimateStatus(
	ctx context.Context,
	reader client.Reader,
	comparison *v1alpha1.Comparison,
	baselineRun, candidateRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	evals []v1alpha1.ComparisonEvalStatus,
) *v1alpha1.SuiteEstimateStatus {
	if !shouldComputeComparisonSuiteEstimate(comparison, baselineRun, candidateRun, manifest, evals) {
		return nil
	}

	repoURL := ""
	branch := ""
	model := ""
	excludeRun := ""
	var beforeTime time.Time
	if baselineRun != nil {
		repoURL = baselineRun.Spec.Repo.URL
		model = baselineRun.Spec.Model
		if baselineRun.Labels != nil {
			branch = baselineRun.Labels[configkeys.LabelBranch]
		}
	}
	if candidateRun != nil {
		if repoURL == "" {
			repoURL = candidateRun.Spec.Repo.URL
		}
		excludeRun = candidateRun.Name
		beforeTime = candidateRun.CreationTimestamp.Time
	}
	if beforeTime.IsZero() && comparison != nil {
		beforeTime = comparison.CreationTimestamp.Time
	}

	history := loadRepoHistoryEstimate(ctx, reader, comparison.Namespace, repoURL, branch, model, excludeRun, beforeTime)

	comparisonCopy := comparison.DeepCopy()
	comparisonCopy.Status.Evals = evals
	estimate := pooling.EstimateComparisonSuiteScore(comparisonCopy, baselineRun, candidateRun, manifest, history, stats.DefaultConfidence)
	if estimate == nil || !estimate.IsSubset {
		return nil
	}
	return pooling.SuiteEstimateToStatus(estimate)
}

func (r *RunReconciler) selectStratifiedSubset(ctx context.Context, run *v1alpha1.Run, manifest *v1alpha1.Manifest) []string {
	if run == nil || run.Spec.EvalSubset == nil || manifest == nil {
		return nil
	}
	history := r.getOrLoadSuiteHistory(ctx, run)
	options := stratifiedSelectionOptionsFromSpec(run.Spec.EvalSubset, run.Namespace, run.Name, run.Spec.Repo.Commit)
	selection := pooling.SelectStratifiedEvals(manifest, history, options)
	return selection.Evals
}

// loadManifestBestEffort returns the discovered manifest for a Comparison without failing reconciliation
// if artifact storage is unavailable or the manifest has not been written yet.
func (r *ComparisonReconciler) loadManifestBestEffort(ctx context.Context, candidateRun, baselineRun *v1alpha1.Run) *v1alpha1.Manifest {
	loadCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	manifest, err := r.loadManifest(loadCtx, candidateRun, baselineRun)
	if err != nil {
		return nil
	}
	return manifest
}
