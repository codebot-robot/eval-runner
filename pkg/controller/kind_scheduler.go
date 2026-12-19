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
	"cmp"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// allowedKindSlots returns how many of freeSlots ownRanked may claim without
// displacing strictly higher-ROI competing kind work, plus a deferral reason.
func allowedKindSlots(ownRanked, competingRanked []scheduler.ScoredAction, freeSlots int) (int, string) {
	allowed, deferredReason := 0, ""
	for _, own := range ownRanked {
		higherOther := 0
		for _, competing := range competingRanked {
			if competing.ROI <= own.ROI {
				break
			}
			higherOther++
		}
		if higherOther+allowed < freeSlots {
			allowed++
		} else if deferredReason == "" && higherOther > 0 {
			blocker := competingRanked[0]
			deferredReason = fmt.Sprintf("own=%s; waiting %s (%s)", own.Reason, blocker.Action.ID, blocker.Reason)
		}
	}
	return allowed, deferredReason
}

func hasPendingPrebuilds(prebuilds []v1alpha1.PrebuildStatus) bool {
	return slices.ContainsFunc(prebuilds, func(prebuild v1alpha1.PrebuildStatus) bool {
		return prebuild.Phase == v1alpha1.PrebuildPhasePending
	})
}

func (r *RunReconciler) listPrebuildSandboxesByRun(ctx context.Context, runNamespace string) (map[types.NamespacedName]map[string]sandboxv1beta1.Sandbox, error) {
	var sandboxList sandboxv1beta1.SandboxList
	if err := r.List(ctx, &sandboxList, client.InNamespace(r.sandboxNamespace()), client.MatchingLabels{
		discovery.LabelRunNamespace: runNamespace,
		discovery.LabelRole:         discovery.RolePrebuild,
	}); err != nil {
		return nil, fmt.Errorf("listing prebuild sandboxes for kind-slot scheduling: %w", err)
	}
	byRun := make(map[types.NamespacedName]map[string]sandboxv1beta1.Sandbox)
	for _, sandbox := range sandboxList.Items {
		runKey := types.NamespacedName{Namespace: sandbox.Labels[discovery.LabelRunNamespace], Name: sandbox.Labels[discovery.LabelRunName]}
		if prebuildName := sandbox.Annotations[discovery.AnnotationPrebuildName]; runKey.Name != "" && prebuildName != "" {
			if byRun[runKey] == nil {
				byRun[runKey] = make(map[string]sandboxv1beta1.Sandbox)
			}
			byRun[runKey][prebuildName] = sandbox
		}
	}
	return byRun, nil
}

func (r *RunReconciler) collectCompetingKindActions(ctx context.Context, run *v1alpha1.Run) ([]scheduler.ScoredAction, error) {
	var runList v1alpha1.RunList
	if err := r.runClient().List(ctx, &runList, client.InNamespace(run.Namespace)); err != nil {
		return nil, fmt.Errorf("listing active runs for kind-slot scheduling: %w", err)
	}
	logger := logf.FromContext(ctx)
	var prebuildSandboxesByRun map[types.NamespacedName]map[string]sandboxv1beta1.Sandbox
	loadedPrebuildSandboxes := false
	var competingRanked []scheduler.ScoredAction
	for i := range runList.Items {
		candidate := &runList.Items[i]
		if (candidate.Name == run.Name && candidate.Namespace == run.Namespace) || !candidate.DeletionTimestamp.IsZero() ||
			candidate.Status.Phase != v1alpha1.RunPhaseRunning || isRunSuperseded(candidate) || countPendingEvals(candidate.Status.Evals) == 0 {
			continue
		}
		manifest, err := r.getOrLoadManifest(ctx, candidate)
		if err != nil {
			logger.V(1).Info("Skipping competing run in kind-slot scheduling; manifest unavailable", "run", run.Name, "competingRun", candidate.Name, "error", err)
			continue
		}
		if manifest == nil {
			continue
		}
		candidatePlan := buildEvalSetPlan(manifest)
		competingRanked = append(competingRanked, r.collectPendingKindEvalActions(candidate, candidatePlan)...)
		if hasPendingPrebuilds(candidate.Status.Prebuilds) {
			if !loadedPrebuildSandboxes {
				if prebuildSandboxesByRun, err = r.listPrebuildSandboxesByRun(ctx, run.Namespace); err != nil {
					return nil, err
				}
				loadedPrebuildSandboxes = true
			}
			runKey := types.NamespacedName{Namespace: candidate.Namespace, Name: candidate.Name}
			competingRanked = append(competingRanked, r.collectPendingKindPrebuildActions(candidate, candidatePlan, nil, prebuildSandboxesByRun[runKey])...)
		}
	}
	slices.SortStableFunc(competingRanked, func(left, right scheduler.ScoredAction) int { return cmp.Compare(right.ROI, left.ROI) })
	return competingRanked, nil
}

func (r *RunReconciler) reserveRankedKindSlots(
	ctx context.Context, runName, kindLabel string, ownRanked, competingRanked []scheduler.ScoredAction, desiredKindSlots, maxKindSandboxes int,
) (int, func(), error) {
	var deferredReason string
	var grantedKindSlots, activeKindSandboxes int
	var release func()
	var err error
	if len(competingRanked) == 0 {
		grantedKindSlots, activeKindSandboxes, release, err = r.reserveGlobalKindSlots(ctx, desiredKindSlots, maxKindSandboxes)
	} else {
		desiredKindSlots = min(desiredKindSlots, len(ownRanked))
		grantedKindSlots, activeKindSandboxes, release, err = r.reserveGlobalSlots(
			ctx, &r.reservedKindSlots, r.countActiveKindSandboxes, desiredKindSlots, maxKindSandboxes,
			func(remaining int) int {
				allowed, reason := allowedKindSlots(ownRanked, competingRanked, remaining)
				deferredReason = reason
				return allowed
			},
		)
	}
	if err != nil {
		return 0, nil, err
	}
	logger := logf.FromContext(ctx)
	if deferredReason != "" && grantedKindSlots < desiredKindSlots {
		logger.V(1).Info("Deferring kind "+kindLabel+" launch; higher-ROI competing kind work waiting",
			"run", runName, "grantedKindSlots", grantedKindSlots, "activeKindSandboxes", activeKindSandboxes, "maxParallelKindSandboxes", maxKindSandboxes, "reason", deferredReason)
	} else if grantedKindSlots == 0 && desiredKindSlots > 0 {
		logger.V(1).Info("Deferring kind "+kindLabel+" launch; maxParallelKindSandboxes limit reached",
			"run", runName, "activeKindSandboxes", activeKindSandboxes, "maxParallelKindSandboxes", maxKindSandboxes)
	}
	return grantedKindSlots, release, nil
}

// reserveRankedKindEvalSlots reserves free kind slots for pending kind evals,
// deferring slots needed by strictly higher-ROI competing active Runs.
func (r *RunReconciler) reserveRankedKindEvalSlots(
	ctx context.Context, run *v1alpha1.Run, plan *evalSetPlan, availableSlots, maxKindSandboxes int,
) (int, func(), error) {
	pendingKindCount := countPendingKindEvals(run.Status.Evals, plan.manifestTasksByID)
	if pendingKindCount == 0 {
		return availableSlots, func() {}, nil
	}
	competingRanked, err := r.collectCompetingKindActions(ctx, run)
	if err != nil {
		return 0, nil, err
	}
	var ownRanked []scheduler.ScoredAction
	if len(competingRanked) > 0 {
		ownRanked = r.collectPendingKindEvalActions(run, plan)
	}
	return r.reserveRankedKindSlots(ctx, run.Name, "sandbox", ownRanked, competingRanked, min(availableSlots, pendingKindCount), maxKindSandboxes)
}

// reserveRankedKindPrebuildSlots reserves free kind slots for ready pending
// kind-node prebuilds when competing Runs also have pending kind work,
// returning the set of prebuild names that must defer sandbox creation.
func (r *RunReconciler) reserveRankedKindPrebuildSlots(
	ctx context.Context, run *v1alpha1.Run, manifest *v1alpha1.Manifest,
	supersededPrebuilds map[string]string, sandboxesByPrebuild map[string]sandboxv1beta1.Sandbox, maxKindSandboxes int,
) (map[string]bool, func(), error) {
	if maxKindSandboxes <= 0 || isRunSuperseded(run) || !hasPendingPrebuilds(run.Status.Prebuilds) {
		return nil, func() {}, nil
	}
	ownRanked := r.collectPendingKindPrebuildActions(run, buildEvalSetPlan(manifest), supersededPrebuilds, sandboxesByPrebuild)
	if len(ownRanked) == 0 {
		return nil, func() {}, nil
	}
	competingRanked, err := r.collectCompetingKindActions(ctx, run)
	if err != nil || len(competingRanked) == 0 {
		return nil, func() {}, err
	}
	grantedKindSlots, release, err := r.reserveRankedKindSlots(ctx, run.Name, "prebuild", ownRanked, competingRanked, len(ownRanked), maxKindSandboxes)
	if err != nil || grantedKindSlots >= len(ownRanked) {
		return nil, release, err
	}
	prefix := fmt.Sprintf("%s/%s/prebuild/", run.Namespace, run.Name)
	deferred := make(map[string]bool, len(ownRanked)-grantedKindSlots)
	for _, scored := range ownRanked[grantedKindSlots:] {
		deferred[strings.TrimPrefix(scored.Action.ID, prefix)] = true
	}
	return deferred, release, nil
}

func (r *RunReconciler) evalSetSetupCost(evalSet v1alpha1.ManifestEvalSet, pool *evalSetPool) float64 {
	if pool != nil && pool.timing != nil && pool.timing.Setup != nil &&
		pool.timing.Setup.TotalDurationMilliseconds > 0 && pool.timing.Setup.CompletedCount+pool.timing.Setup.FailedCount > 0 {
		return float64(pool.timing.Setup.TotalDurationMilliseconds) / float64(pool.timing.Setup.CompletedCount+pool.timing.Setup.FailedCount) / 1000.0
	}
	if len(evalSet.SetupCommand) > 0 {
		return max(r.effectiveEvalSetSetupTimeout(evalSet).Seconds(), 0)
	}
	return 0
}

// collectPendingKindPrebuildActions scores ready pending kind-node prebuilds
// based on the pending evals they unlock (counting cold evalSet setup once per
// evalSet and warm for subsequent unlocked evals in the same evalSet).
func (r *RunReconciler) collectPendingKindPrebuildActions(
	run *v1alpha1.Run, plan *evalSetPlan, supersededPrebuilds map[string]string, sandboxesByPrebuild map[string]sandboxv1beta1.Sandbox,
) []scheduler.ScoredAction {
	if plan == nil || plan.manifest == nil || isRunSuperseded(run) || len(run.Status.Prebuilds) == 0 {
		return nil
	}
	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	evalSetPools := evalSetPoolsFromStatus(run.Status.EvalSetPools)
	var candidates []scheduler.Action
	for _, prebuildStatus := range run.Status.Prebuilds {
		if prebuildStatus.Phase != v1alpha1.PrebuildPhasePending || supersededPrebuilds[prebuildStatus.Name] != "" {
			continue
		}
		if existing, exists := sandboxesByPrebuild[prebuildStatus.Name]; exists && existing.DeletionTimestamp.IsZero() &&
			existing.Annotations[discovery.AnnotationControllerInstance] == r.InstanceID {
			continue
		}
		manifestPrebuild, isSyntheticImage, specErr := r.resolvePrebuildSpec(run, plan.manifest, prebuildStatus.Name)
		if specErr != nil || !prebuildRequiresDinD(manifestPrebuild) {
			continue
		}
		if !isSyntheticImage {
			if requiredImagePrebuild := prebuildRequiredImagePrebuild(plan.manifest.Prebuilds[prebuildStatus.Name], plan.manifest); requiredImagePrebuild != "" &&
				prebuildPhases[requiredImagePrebuild] != v1alpha1.PrebuildPhaseCompleted {
				continue
			}
		}
		seenEvalSet := make(map[string]bool)
		var unlocked []scheduler.Action
		for _, evalStatus := range run.Status.Evals {
			manifestEval, exists := plan.manifestTasksByID[evalStatus.ID]
			if evalStatus.Phase != v1alpha1.EvalPhasePending || !exists || !slices.Contains(plan.requiredPrebuildsByEvalID[evalStatus.ID], prebuildStatus.Name) {
				continue
			}
			setupCost, warmSandbox := 0.0, false
			if evalSetName, pooled := plan.pooledTaskSetByTaskID[evalStatus.ID]; pooled {
				setupCost = r.evalSetSetupCost(plan.taskSetsByName[evalSetName], evalSetPools.pools[evalSetName])
				warmSandbox = seenEvalSet[evalSetName]
				seenEvalSet[evalSetName] = true
			}
			action := r.buildEvalKindAction(run, evalStatus, manifestEval, setupCost)
			action.WarmSandbox = warmSandbox
			unlocked = append(unlocked, action)
		}
		candidates = append(candidates, scheduler.Action{
			ID:            fmt.Sprintf("%s/%s/prebuild/%s", run.Namespace, run.Name, prebuildStatus.Name),
			Kind:          scheduler.ActionPrebuild,
			ExecutionCost: max(r.effectivePrebuildTimeout(manifestPrebuild).Seconds(), 1),
			Unlocked:      unlocked,
		})
	}
	return scheduler.Rank(candidates).Ranked
}

// collectPendingKindEvalActions scores and caps a Run's ready pending kind
// evals (pooled evalSets and standalone evals) to its remaining slot budget.
func (r *RunReconciler) collectPendingKindEvalActions(run *v1alpha1.Run, plan *evalSetPlan) []scheduler.ScoredAction {
	evalSetPools := evalSetPoolsFromStatus(run.Status.EvalSetPools)
	runningStandalone := 0
	for _, evalStatus := range run.Status.Evals {
		if evalStatus.Phase == v1alpha1.EvalPhaseRunning && !plan.isPooledTask(evalStatus.ID) {
			runningStandalone++
		}
	}
	runAvailable := r.maxParallelEvals() - runningStandalone - evalSetPools.activeSandboxCount()
	if runAvailable <= 0 {
		return nil
	}
	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	pendingReadyByEvalSet, readyEvalSetOrder := countReadyPendingTasksByTaskSet(run.Status.Evals, plan, prebuildPhases)
	neededByEvalSet := make(map[string]int, len(readyEvalSetOrder))
	setupCostByEvalSet := make(map[string]float64, len(readyEvalSetOrder))
	for _, evalSetName := range readyEvalSetOrder {
		evalSet := plan.taskSetsByName[evalSetName]
		if !evalSetRequiresDinD(evalSet) {
			continue
		}
		pool := evalSetPools.getOrCreatePool(evalSetName)
		if needed := min(desiredAdditionalTaskSetSandboxes(evalSet, pool, pendingReadyByEvalSet[evalSetName], r.maxEvalSetSetupFailures()), runAvailable); needed > 0 {
			neededByEvalSet[evalSetName] = needed
			setupCostByEvalSet[evalSetName] = r.evalSetSetupCost(evalSet, pool)
		}
	}
	var candidates []scheduler.Action
	for _, evalStatus := range run.Status.Evals {
		manifestEval, exists := plan.manifestTasksByID[evalStatus.ID]
		if evalStatus.Phase != v1alpha1.EvalPhasePending || !exists {
			continue
		}
		if evalSetName, pooled := plan.pooledTaskSetByTaskID[evalStatus.ID]; pooled {
			if neededByEvalSet[evalSetName] > 0 && isTaskPrebuildReady(evalStatus.ID, evalSetName, plan, prebuildPhases) {
				candidates = append(candidates, r.buildEvalKindAction(run, evalStatus, manifestEval, setupCostByEvalSet[evalSetName]))
				neededByEvalSet[evalSetName]--
			}
		} else if taskRequiresDinD(manifestEval) && arePrebuildsReady(plan.requiredPrebuildsByEvalID[evalStatus.ID], prebuildPhases) {
			candidates = append(candidates, r.buildEvalKindAction(run, evalStatus, manifestEval, 0))
		}
	}
	ranked := scheduler.Rank(candidates).Ranked
	return ranked[:min(len(ranked), runAvailable)]
}

func (r *RunReconciler) buildEvalKindAction(run *v1alpha1.Run, evalStatus v1alpha1.EvalStatus, manifestEval v1alpha1.ManifestEval, setupCost float64) scheduler.Action {
	origin := scheduler.OriginBranchHead
	if run.Labels[consumer.LabelPR] != "" {
		origin = scheduler.OriginPullRequest
	} else if run.Labels[consumer.LabelTopUp] != "" {
		origin = scheduler.OriginBranchTopUp
	}
	sampleRange := evalStatus.SampleRange
	if sampleRange == nil {
		sampleRange = EffectiveSampleRange(run.Spec)
	}
	existing := max(evalStatus.Samples, evalStatus.SamplesDone)
	if sampleRange != nil && sampleRange.Start > 1 {
		existing += sampleRange.Start - 1
	}
	additional := max(taskRequestedWindowSize(run.Spec, evalStatus), 1)
	perSampleCost := max(r.executionStepTimeout().Seconds(), 1)
	if manifestEval.TimeoutSeconds != nil && *manifestEval.TimeoutSeconds > 0 {
		perSampleCost = float64(*manifestEval.TimeoutSeconds)
	} else if manifestEval.Agent != nil && manifestEval.Agent.TimeoutSeconds != nil && *manifestEval.Agent.TimeoutSeconds > 0 {
		perSampleCost = float64(*manifestEval.Agent.TimeoutSeconds)
	}
	return scheduler.Action{
		ID: fmt.Sprintf("%s/%s/eval/%s", run.Namespace, run.Name, evalStatus.ID), Kind: scheduler.ActionEval,
		Origin: origin, ExistingSamples: existing, AdditionalSamples: additional,
		ExecutionCost: perSampleCost * float64(additional), SetupCost: setupCost, Superseded: isRunSuperseded(run),
	}
}
