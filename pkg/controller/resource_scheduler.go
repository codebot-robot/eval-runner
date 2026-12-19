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
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const resourcePoolDinD = "dind"

// resourcePool describes a finite cluster-wide resource cap governed by ROI scheduling.
type resourcePool struct {
	name            string
	limit           int
	reserved        *int
	countActive     func(context.Context) (int, error)
	matchesEval     func(v1alpha1.ManifestEval) bool
	matchesEvalSet  func(v1alpha1.ManifestEvalSet) bool
	matchesPrebuild func(v1alpha1.ManifestPrebuild) bool
}

// resourceScheduler coordinates ROI-based slot allocation, prebuild gating,
// and idle warm-sandbox yielding across configured finite resource pools for a
// single Run reconcile while scanning competing active Runs at most once.
type resourceScheduler struct {
	reconciler *RunReconciler
	run        *v1alpha1.Run
	pools      []resourcePool
	competing  map[string][]scheduler.ScoredAction
	scanned    bool
}

func (r *RunReconciler) newResourceScheduler(run *v1alpha1.Run) *resourceScheduler {
	var pools []resourcePool
	// List specialized pools before the universal sandbox pool so warm-sandbox
	// yielding frees narrow pools first and avoids over-yielding plain sandboxes.
	if maxKindSandboxes := r.maxParallelKindSandboxes(); maxKindSandboxes > 0 {
		pools = append(pools, resourcePool{
			name: resourcePoolDinD, limit: maxKindSandboxes, reserved: &r.reservedKindSlots,
			countActive: r.countActiveKindSandboxes, matchesEval: taskRequiresDinD, matchesEvalSet: evalSetRequiresDinD, matchesPrebuild: prebuildRequiresDinD,
		})
	}
	if globalMax := r.globalMaxParallelEvals(); globalMax > 0 {
		pools = append(pools, resourcePool{
			name: v1alpha1.ResourceTypeSandbox, limit: globalMax, reserved: &r.reservedEvalSlots,
			countActive: r.countActiveEvalSandboxes, matchesEval: func(v1alpha1.ManifestEval) bool { return true }, matchesEvalSet: func(v1alpha1.ManifestEvalSet) bool { return true },
		})
	}
	return &resourceScheduler{reconciler: r, run: run, pools: pools}
}

func (s *resourceScheduler) poolByName(name string) (resourcePool, bool) {
	for _, pool := range s.pools {
		if pool.name == name {
			return pool, true
		}
	}
	return resourcePool{}, false
}

func combineReleases(releases []func()) func() {
	return func() {
		for i := len(releases) - 1; i >= 0; i-- {
			releases[i]()
		}
	}
}

// allowedPoolSlots returns how many of freeSlots ownRanked may claim without
// displacing strictly higher-ROI competing work on a resource pool, plus a deferral reason.
func allowedPoolSlots(ownRanked, competingRanked []scheduler.ScoredAction, freeSlots int) (int, string) {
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

type warmYieldCandidate struct {
	index  int
	scored scheduler.ScoredAction
}

type warmYieldDecision struct {
	poolName  string
	freeSlots int
	limit     int
	reason    string
}

// selectWarmSandboxesToYield returns dispatch indices and reasons for idle
// warm sandboxes to tear down, yielding lowest warm-ROI candidates first
// only while strictly higher-ROI competing actions exceed freeSlots.
func selectWarmSandboxesToYield(candidates []warmYieldCandidate, competingRanked []scheduler.ScoredAction, freeSlots int) map[int]string {
	if len(candidates) == 0 || freeSlots >= len(competingRanked) {
		return nil
	}
	unsatisfied := competingRanked[max(freeSlots, 0):]
	ordered := slices.Clone(candidates)
	slices.SortStableFunc(ordered, func(left, right warmYieldCandidate) int { return cmp.Compare(left.scored.ROI, right.scored.ROI) })
	yielded := make(map[int]string)
	for i := 0; i < len(ordered) && i < len(unsatisfied); i++ {
		if unsatisfied[i].ROI <= ordered[i].scored.ROI {
			break
		}
		yielded[ordered[i].index] = fmt.Sprintf("warm=%s; waiting %s (%s)", ordered[i].scored.Reason, unsatisfied[i].Action.ID, unsatisfied[i].Reason)
	}
	return yielded
}

func (r *RunReconciler) freeResourcePoolSlots(ctx context.Context, pool resourcePool) (int, error) {
	r.evalSlotsMu.Lock()
	defer r.evalSlotsMu.Unlock()
	activeSandboxes, err := pool.countActive(ctx)
	if err != nil {
		return 0, err
	}
	return max(pool.limit-activeSandboxes-*pool.reserved, 0), nil
}

// yieldIdleWarmSandboxes tears down idle warm sandboxes about to lease their
// next eval when strictly higher-ROI competing work exceeds free capacity on
// any saturated resource pool they occupy, returning remaining dispatches.
func (s *resourceScheduler) yieldIdleWarmSandboxes(
	ctx context.Context, plan *evalSetPlan, dispatches []pendingLeaseDispatch, result *evalSetReconcileResult,
) ([]pendingLeaseDispatch, error) {
	if len(dispatches) == 0 || len(s.pools) == 0 {
		return dispatches, nil
	}
	yielded := make(map[int]warmYieldDecision)
	for _, pool := range s.pools {
		if pool.matchesEvalSet == nil {
			continue
		}
		var candidates []warmYieldCandidate
		freedFromPool := 0
		for i, dispatch := range dispatches {
			if !pool.matchesEvalSet(plan.taskSetsByName[dispatch.taskSetName]) {
				continue
			}
			if _, alreadyYielded := yielded[i]; alreadyYielded {
				freedFromPool++
				continue
			}
			candidates = append(candidates, warmYieldCandidate{index: i, scored: scheduler.Score(s.reconciler.buildEvalAction(s.run, dispatch.selectedTask, dispatch.manifestTask, 0, true))})
		}
		if len(candidates) == 0 {
			continue
		}
		competingRanked, err := s.competingActions(ctx, pool.name)
		if err != nil || len(competingRanked) == 0 {
			if err != nil {
				return nil, err
			}
			continue
		}
		freeSlots, err := s.reconciler.freeResourcePoolSlots(ctx, pool)
		if err != nil {
			return nil, err
		}
		effectiveFree := freeSlots + freedFromPool
		for index, reason := range selectWarmSandboxesToYield(candidates, competingRanked, effectiveFree) {
			yielded[index] = warmYieldDecision{poolName: pool.name, freeSlots: effectiveFree, limit: pool.limit, reason: reason}
		}
	}
	if len(yielded) == 0 {
		return dispatches, nil
	}
	logger := logf.FromContext(ctx)
	kept := make([]pendingLeaseDispatch, 0, len(dispatches)-len(yielded))
	for i, dispatch := range dispatches {
		if decision, shouldYield := yielded[i]; shouldYield {
			logger.V(1).Info("Yielding idle warm sandbox; higher-ROI competing work waiting",
				"run", s.run.Name, "resourcePool", decision.poolName, "evalSet", dispatch.taskSetName,
				"sandbox", dispatch.warm.sandboxName, "eval", dispatch.selectedTask.ID,
				"freeSlots", decision.freeSlots, "limit", decision.limit, "reason", decision.reason)
			s.reconciler.teardownWarmSandbox(ctx, s.run, dispatch.pool, dispatch.warm, dispatch.kubernetesSandbox)
			result.stateChanged = true
			continue
		}
		kept = append(kept, dispatch)
	}
	return kept, nil
}

// competingActions returns ROI-sorted pending competing actions for poolName,
// scanning active Runs at most once per reconcile across all configured pools.
func (s *resourceScheduler) competingActions(ctx context.Context, poolName string) ([]scheduler.ScoredAction, error) {
	if !s.scanned {
		if err := s.scanCompetingActions(ctx); err != nil {
			return nil, err
		}
	}
	return s.competing[poolName], nil
}

func (s *resourceScheduler) scanCompetingActions(ctx context.Context) error {
	var runList v1alpha1.RunList
	if err := s.reconciler.runClient().List(ctx, &runList, client.InNamespace(s.run.Namespace)); err != nil {
		return fmt.Errorf("listing active runs for resource scheduling: %w", err)
	}
	logger := logf.FromContext(ctx)
	needPrebuilds := slices.ContainsFunc(s.pools, func(pool resourcePool) bool { return pool.matchesPrebuild != nil })
	var prebuildSandboxesByRun map[string]map[string]sandboxv1beta1.Sandbox
	competingByPool := make(map[string][]scheduler.ScoredAction, len(s.pools))
	for i := range runList.Items {
		candidate := &runList.Items[i]
		if (candidate.Name == s.run.Name && candidate.Namespace == s.run.Namespace) || !candidate.DeletionTimestamp.IsZero() ||
			candidate.Status.Phase != v1alpha1.RunPhaseRunning || isRunSuperseded(candidate) || countPendingEvals(candidate.Status.Evals) == 0 {
			continue
		}
		if manifest, err := s.reconciler.getOrLoadManifest(ctx, candidate); err != nil {
			logger.V(1).Info("Skipping competing run in resource scheduling; manifest unavailable", "run", s.run.Name, "competingRun", candidate.Name, "error", err)
		} else if manifest != nil {
			candidatePlan := buildEvalSetPlan(manifest)
			pendingPrebuilds := needPrebuilds && hasPendingPrebuilds(candidate.Status.Prebuilds)
			if pendingPrebuilds && prebuildSandboxesByRun == nil {
				if prebuildSandboxesByRun, err = s.reconciler.listPrebuildSandboxesByRun(ctx, s.run.Namespace); err != nil {
					return err
				}
			}
			for _, pool := range s.pools {
				competingByPool[pool.name] = append(competingByPool[pool.name], s.reconciler.collectPendingEvalActions(candidate, candidatePlan, pool)...)
				if pendingPrebuilds && pool.matchesPrebuild != nil {
					competingByPool[pool.name] = append(competingByPool[pool.name], s.reconciler.collectPendingPrebuildRank(candidate, candidatePlan, pool, nil, prebuildSandboxesByRun[candidate.Name]).Ranked...)
				}
			}
		}
	}
	for poolName := range competingByPool {
		slices.SortStableFunc(competingByPool[poolName], func(left, right scheduler.ScoredAction) int { return cmp.Compare(right.ROI, left.ROI) })
	}
	s.competing, s.scanned = competingByPool, true
	return nil
}

func countMatchingPendingEvals(evals []v1alpha1.EvalStatus, manifestEvalsByID map[string]v1alpha1.ManifestEval, match func(v1alpha1.ManifestEval) bool) int {
	count := 0
	for _, evalStatus := range evals {
		if evalStatus.Phase == v1alpha1.EvalPhasePending && match(manifestEvalsByID[evalStatus.ID]) {
			count++
		}
	}
	return count
}

// reserveEvalSlots reserves free slots across configured finite resource pools
// for pending evals, returning permitted overall (sandbox) and DinD slot budgets.
func (s *resourceScheduler) reserveEvalSlots(ctx context.Context, plan *evalSetPlan, availableSlots int) (int, int, func(), error) {
	if availableSlots <= 0 {
		return 0, 0, func() {}, nil
	}
	var releases []func()
	grantedSandbox := availableSlots
	if pool, exists := s.poolByName(v1alpha1.ResourceTypeSandbox); exists {
		pendingCount := countMatchingPendingEvals(s.run.Status.Evals, plan.manifestTasksByID, pool.matchesEval)
		if pendingCount == 0 {
			return 0, 0, func() {}, nil
		}
		granted, release, err := s.reserveEvalPoolSlots(ctx, plan, pool, min(grantedSandbox, pendingCount))
		if err != nil {
			return 0, 0, nil, err
		}
		releases, grantedSandbox = append(releases, release), granted
	}
	if grantedSandbox <= 0 {
		return 0, 0, combineReleases(releases), nil
	}
	grantedKind := grantedSandbox
	if pool, exists := s.poolByName(resourcePoolDinD); exists {
		if pendingKindCount := countMatchingPendingEvals(s.run.Status.Evals, plan.manifestTasksByID, pool.matchesEval); pendingKindCount > 0 {
			granted, release, err := s.reserveEvalPoolSlots(ctx, plan, pool, min(grantedSandbox, pendingKindCount))
			if err != nil {
				combineReleases(releases)()
				return 0, 0, nil, err
			}
			releases, grantedKind = append(releases, release), granted
		}
	}
	return grantedSandbox, grantedKind, combineReleases(releases), nil
}

func (s *resourceScheduler) reserveEvalPoolSlots(ctx context.Context, plan *evalSetPlan, pool resourcePool, desiredSlots int) (int, func(), error) {
	competingRanked, err := s.competingActions(ctx, pool.name)
	if err != nil {
		return 0, nil, err
	}
	var ownRanked []scheduler.ScoredAction
	if len(competingRanked) > 0 {
		ownRanked = s.reconciler.collectPendingEvalActions(s.run, plan, pool)
	}
	return s.reservePoolSlots(ctx, pool, "eval sandbox", ownRanked, competingRanked, desiredSlots)
}

// reservePoolSlots atomically claims free pool slots against competing ROI work and logs deferrals at V(1).
func (s *resourceScheduler) reservePoolSlots(
	ctx context.Context, pool resourcePool, workloadLabel string, ownRanked, competingRanked []scheduler.ScoredAction, desiredSlots int,
) (int, func(), error) {
	var deferredReason string
	var budget func(int) int
	if len(competingRanked) > 0 {
		desiredSlots = min(desiredSlots, len(ownRanked))
		budget = func(remaining int) int {
			allowed, reason := allowedPoolSlots(ownRanked, competingRanked, remaining)
			deferredReason = reason
			return allowed
		}
	}
	if desiredSlots <= 0 {
		return 0, func() {}, nil
	}
	grantedSlots, activeSlots, release, err := s.reconciler.reserveGlobalSlots(ctx, pool.reserved, pool.countActive, desiredSlots, pool.limit, budget)
	if err != nil {
		return 0, nil, err
	}
	logger := logf.FromContext(ctx)
	if deferredReason != "" && grantedSlots < desiredSlots {
		logger.V(1).Info("Deferring "+workloadLabel+" launch; higher-ROI competing work waiting",
			"run", s.run.Name, "resourcePool", pool.name, "grantedSlots", grantedSlots, "activeSlots", activeSlots, "limit", pool.limit, "reason", deferredReason)
	} else if grantedSlots == 0 && desiredSlots > 0 {
		logger.V(1).Info("Deferring "+workloadLabel+" launch; resource pool limit reached",
			"run", s.run.Name, "resourcePool", pool.name, "activeSlots", activeSlots, "limit", pool.limit)
	}
	return grantedSlots, release, nil
}

// listPrebuildSandboxesByRun indexes namespace prebuild sandboxes once per reconcile so ready checks avoid per-Run Lists.
func (r *RunReconciler) listPrebuildSandboxesByRun(ctx context.Context, runNamespace string) (map[string]map[string]sandboxv1beta1.Sandbox, error) {
	var sandboxList sandboxv1beta1.SandboxList
	if err := r.List(ctx, &sandboxList, client.InNamespace(r.sandboxNamespace()), client.MatchingLabels{discovery.LabelRunNamespace: runNamespace, discovery.LabelRole: discovery.RolePrebuild}); err != nil {
		return nil, fmt.Errorf("listing prebuild sandboxes for resource scheduling: %w", err)
	}
	byRun := make(map[string]map[string]sandboxv1beta1.Sandbox)
	for _, sandbox := range sandboxList.Items {
		if runName, name := sandbox.Labels[discovery.LabelRunName], sandbox.Annotations[discovery.AnnotationPrebuildName]; runName != "" && name != "" {
			if byRun[runName] == nil {
				byRun[runName] = make(map[string]sandboxv1beta1.Sandbox)
			}
			byRun[runName][name] = sandbox
		}
	}
	return byRun, nil
}

func hasPendingPrebuilds(prebuilds []v1alpha1.PrebuildStatus) bool {
	return slices.ContainsFunc(prebuilds, func(prebuild v1alpha1.PrebuildStatus) bool { return prebuild.Phase == v1alpha1.PrebuildPhasePending })
}

// reservePrebuildSlots reserves free slots across configured finite resource
// pools for ready pending prebuilds when competing Runs have pending work on those pools.
func (s *resourceScheduler) reservePrebuildSlots(
	ctx context.Context, manifest *v1alpha1.Manifest, supersededPrebuilds map[string]string, sandboxesByPrebuild map[string]sandboxv1beta1.Sandbox,
) (map[string]bool, func(), error) {
	if !hasPendingPrebuilds(s.run.Status.Prebuilds) {
		return nil, func() {}, nil
	}
	var plan *evalSetPlan
	var deferred map[string]bool
	var releases []func()
	for _, pool := range s.pools {
		if pool.matchesPrebuild == nil {
			continue
		}
		if plan == nil {
			plan = buildEvalSetPlan(manifest)
		}
		ownResult := s.reconciler.collectPendingPrebuildRank(s.run, plan, pool, supersededPrebuilds, sandboxesByPrebuild)
		if len(ownResult.Ranked)+len(ownResult.Skipped) == 0 {
			continue
		}
		competingRanked, err := s.competingActions(ctx, pool.name)
		if err != nil {
			combineReleases(releases)()
			return nil, nil, err
		}
		if len(competingRanked) == 0 {
			continue
		}
		grantedSlots := 0
		if len(ownResult.Ranked) > 0 {
			var release func()
			if grantedSlots, release, err = s.reservePoolSlots(ctx, pool, "prebuild", ownResult.Ranked, competingRanked, len(ownResult.Ranked)); err != nil {
				combineReleases(releases)()
				return nil, nil, err
			}
			releases = append(releases, release)
		}
		deferredActions := slices.Concat(ownResult.Ranked[grantedSlots:], ownResult.Skipped)
		if len(deferredActions) == 0 {
			continue
		}
		if deferred == nil {
			deferred = make(map[string]bool, len(deferredActions))
		}
		prefix := fmt.Sprintf("%s/%s/prebuild/", s.run.Namespace, s.run.Name)
		for _, scored := range deferredActions {
			deferred[strings.TrimPrefix(scored.Action.ID, prefix)] = true
		}
		if len(ownResult.Skipped) > 0 {
			logf.FromContext(ctx).V(1).Info("Deferring prebuild launch; higher-ROI competing work waiting",
				"run", s.run.Name, "resourcePool", pool.name,
				"reason", fmt.Sprintf("own=%s; waiting %s (%s)", ownResult.Skipped[0].Reason, competingRanked[0].Action.ID, competingRanked[0].Reason))
		}
	}
	return deferred, combineReleases(releases), nil
}

// evalSetSetupCost estimates cold evalSet setup seconds from observed pool timing or setupTimeoutSeconds.
func (r *RunReconciler) evalSetSetupCost(evalSet v1alpha1.ManifestEvalSet, pool *evalSetPool) float64 {
	if pool != nil && pool.timing != nil && pool.timing.Setup != nil && pool.timing.Setup.TotalDurationMilliseconds > 0 && pool.timing.Setup.CompletedCount+pool.timing.Setup.FailedCount > 0 {
		return float64(pool.timing.Setup.TotalDurationMilliseconds) / float64(pool.timing.Setup.CompletedCount+pool.timing.Setup.FailedCount) / 1000.0
	}
	if len(evalSet.SetupCommand) > 0 {
		return max(r.effectiveEvalSetSetupTimeout(evalSet).Seconds(), 0)
	}
	return 0
}

// collectPendingPrebuildRank ranks ready pending prebuilds matching pool from unlocked pending evals (cold setup once per evalSet, warm thereafter).
func (r *RunReconciler) collectPendingPrebuildRank(
	run *v1alpha1.Run, plan *evalSetPlan, pool resourcePool, supersededPrebuilds map[string]string, sandboxesByPrebuild map[string]sandboxv1beta1.Sandbox,
) scheduler.Result {
	if pool.matchesPrebuild == nil {
		return scheduler.Result{}
	}
	prebuildPhases, evalSetPools := prebuildPhaseByName(run.Status.Prebuilds), evalSetPoolsFromStatus(run.Status.EvalSetPools)
	var candidates []scheduler.Action
	for _, prebuildStatus := range run.Status.Prebuilds {
		if prebuildStatus.Phase != v1alpha1.PrebuildPhasePending || supersededPrebuilds[prebuildStatus.Name] != "" {
			continue
		}
		if existing, exists := sandboxesByPrebuild[prebuildStatus.Name]; exists && existing.DeletionTimestamp.IsZero() && existing.Annotations[discovery.AnnotationControllerInstance] == r.InstanceID {
			continue
		}
		manifestPrebuild, isSyntheticImage, specErr := r.resolvePrebuildSpec(run, plan.manifest, prebuildStatus.Name)
		if specErr != nil || !pool.matchesPrebuild(manifestPrebuild) {
			continue
		}
		if required := prebuildRequiredImagePrebuild(plan.manifest.Prebuilds[prebuildStatus.Name], plan.manifest); !isSyntheticImage && required != "" && prebuildPhases[required] != v1alpha1.PrebuildPhaseCompleted {
			continue
		}
		seenEvalSet, unlocked := make(map[string]bool), []scheduler.Action(nil)
		for _, evalStatus := range run.Status.Evals {
			manifestEval, exists := plan.manifestTasksByID[evalStatus.ID]
			if evalStatus.Phase != v1alpha1.EvalPhasePending || !exists || !slices.Contains(plan.requiredPrebuildsByEvalID[evalStatus.ID], prebuildStatus.Name) {
				continue
			}
			setupCost, warmSandbox := 0.0, false
			if evalSetName, pooled := plan.pooledTaskSetByTaskID[evalStatus.ID]; pooled {
				setupCost, warmSandbox, seenEvalSet[evalSetName] = r.evalSetSetupCost(plan.taskSetsByName[evalSetName], evalSetPools.pools[evalSetName]), seenEvalSet[evalSetName], true
			}
			unlocked = append(unlocked, r.buildEvalAction(run, evalStatus, manifestEval, setupCost, warmSandbox))
		}
		candidates = append(candidates, scheduler.Action{ID: fmt.Sprintf("%s/%s/prebuild/%s", run.Namespace, run.Name, prebuildStatus.Name), Kind: scheduler.ActionPrebuild, ExecutionCost: max(r.effectivePrebuildTimeout(manifestPrebuild).Seconds(), 1), Unlocked: unlocked})
	}
	return scheduler.Rank(candidates)
}

// collectPendingEvalActions scores and caps a Run's ready pending evals
// matching pool (pooled evalSets and standalone evals) to its remaining slot budget.
func (r *RunReconciler) collectPendingEvalActions(run *v1alpha1.Run, plan *evalSetPlan, pool resourcePool) []scheduler.ScoredAction {
	if pool.matchesEval == nil && pool.matchesEvalSet == nil {
		return nil
	}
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
		if pool.matchesEvalSet == nil || !pool.matchesEvalSet(evalSet) {
			continue
		}
		evalSetPool := evalSetPools.getOrCreatePool(evalSetName)
		if needed := min(desiredAdditionalTaskSetSandboxes(evalSet, evalSetPool, pendingReadyByEvalSet[evalSetName], r.maxEvalSetSetupFailures()), runAvailable); needed > 0 {
			neededByEvalSet[evalSetName] = needed
			setupCostByEvalSet[evalSetName] = r.evalSetSetupCost(evalSet, evalSetPool)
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
				candidates = append(candidates, r.buildEvalAction(run, evalStatus, manifestEval, setupCostByEvalSet[evalSetName], false))
				neededByEvalSet[evalSetName]--
			}
		} else if pool.matchesEval != nil && pool.matchesEval(manifestEval) && arePrebuildsReady(plan.requiredPrebuildsByEvalID[evalStatus.ID], prebuildPhases) {
			candidates = append(candidates, r.buildEvalAction(run, evalStatus, manifestEval, 0, false))
		}
	}
	ranked := scheduler.Rank(candidates).Ranked
	return ranked[:min(len(ranked), runAvailable)]
}

func (r *RunReconciler) buildEvalAction(
	run *v1alpha1.Run, evalStatus v1alpha1.EvalStatus, manifestEval v1alpha1.ManifestEval, setupCost float64, warmSandbox bool,
) scheduler.Action {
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
		ExecutionCost: perSampleCost * float64(additional), SetupCost: setupCost, WarmSandbox: warmSandbox, Superseded: isRunSuperseded(run),
	}
}
