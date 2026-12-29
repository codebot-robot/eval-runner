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
	"math"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/scheduler"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

const resourcePoolDinD = "dind"

type runHistoryKey struct {
	repo   string
	branch string
	model  string
}

// resourcePool describes a finite cluster-wide resource cap governed by ROI scheduling.
type resourcePool struct {
	name            string
	limit           int
	reserved        *int
	countActive     func(context.Context) (int, error)
	countUsage      func(context.Context) (active int, limit int, err error)
	matchSandbox    func(*sandboxv1beta1.Sandbox) bool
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
	poolsReady bool
	competing  map[string][]scheduler.ScoredAction
	scanned    bool

	namespaceRuns       []*v1alpha1.Run
	namespaceRunsLoaded bool
	runHistories        map[runHistoryKey]*pooling.HistoryEstimate

	runAffinities             map[string]map[string]string
	comparisonsLoaded         bool
	comparisonsByCandidateRun map[string]*v1alpha1.Comparison
}

type evalSlotBudget struct {
	totalSlots int
	plainSlots int
	kindSlots  int
}

func fullEvalSlotBudget(slots int) evalSlotBudget {
	return evalSlotBudget{totalSlots: slots, plainSlots: slots, kindSlots: slots}
}

func (r *RunReconciler) newResourceScheduler(run *v1alpha1.Run) *resourceScheduler {
	var pools []resourcePool
	maxKindSandboxes := r.maxParallelKindSandboxes()
	if maxKindSandboxes > 0 {
		pools = append(pools, resourcePool{
			name: resourcePoolDinD, limit: maxKindSandboxes, reserved: &r.reservedKindSlots,
			countActive: r.countActiveKindSandboxes, matchSandbox: isActiveKindSandbox,
			matchesEval: taskRequiresDinD, matchesEvalSet: evalSetRequiresDinD, matchesPrebuild: prebuildRequiresDinD,
		})
	}
	if globalMax := r.globalMaxParallelEvals(); globalMax > 0 {
		sandboxPool := resourcePool{
			name: v1alpha1.ResourceTypeSandbox, limit: globalMax, reserved: &r.reservedEvalSlots,
			countActive: r.countActiveEvalSandboxes, matchSandbox: isActiveEvalSandbox,
			matchesEval:    func(v1alpha1.ManifestEval) bool { return true },
			matchesEvalSet: func(v1alpha1.ManifestEvalSet) bool { return true },
		}
		// When a dedicated DinD cap is configured, isolate the sandbox pool to
		// non-DinD sandboxes so plain-sandbox bursts do not starve DinD/kind nodes.
		if maxKindSandboxes > 0 {
			sandboxPool.countActive = r.countActivePlainEvalSandboxes
			sandboxPool.matchSandbox = isActivePlainEvalSandbox
			sandboxPool.matchesEval = func(eval v1alpha1.ManifestEval) bool { return !taskRequiresDinD(eval) }
			sandboxPool.matchesEvalSet = func(evalSet v1alpha1.ManifestEvalSet) bool { return !evalSetRequiresDinD(evalSet) }
		}
		pools = append(pools, sandboxPool)
	}
	return &resourceScheduler{reconciler: r, run: run, pools: pools}
}

func (r *RunReconciler) countPooledResources(ctx context.Context, reader client.Reader) (map[string][2]int, error) {
	var list v1alpha1.PooledResourceList
	if err := reader.List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return nil, fmt.Errorf("listing PooledResources for resource scheduling: %w", err)
	}
	counts := make(map[string][2]int, 2)
	for i := range list.Items {
		if item := &list.Items[i]; item.DeletionTimestamp.IsZero() {
			resourceType := cmp.Or(strings.TrimSpace(item.Labels[v1alpha1.LabelPooledResourceType]), strings.TrimSpace(item.Spec.Type))
			usage := counts[resourceType]
			usage[1]++
			if item.Status.State != "" && item.Status.State != v1alpha1.PooledResourceStateAvailable {
				usage[0]++
			}
			counts[resourceType] = usage
		}
	}
	return counts, nil
}

func (s *resourceScheduler) ensurePools(ctx context.Context) error {
	if s.poolsReady || s.reconciler.cachedReader() == nil {
		s.poolsReady = true
		return nil
	}
	r := s.reconciler
	if err := r.ensureConfigPooledResourcesSynced(ctx); err != nil {
		logf.FromContext(ctx).V(1).Info("Skipping config PooledResource sync during resource scheduling", "error", err)
	}
	r.cfgMu.RLock()
	hasConfigGCP, hasConfigGKE := len(r.Config.GCPProjectPool) > 0, len(r.Config.GKEClusterPool) > 0
	r.cfgMu.RUnlock()
	counts, err := r.countPooledResources(ctx, r.cachedReader())
	// Fall back to uncached APIReader if newly synced config pools are not yet in the informer cache.
	if err == nil && r.Client != nil && r.APIReader != nil && ((hasConfigGCP && counts[v1alpha1.ResourceTypeGCPProject][1] == 0) || (hasConfigGKE && counts[v1alpha1.ResourceTypeGKECluster][1] == 0)) {
		counts, err = r.countPooledResources(ctx, r.APIReader)
	}
	if err != nil {
		return err
	}
	var pooled []resourcePool
	for _, spec := range []resourcePool{
		{name: v1alpha1.ResourceTypeGCPProject, reserved: &r.reservedGCPProjectSlots, matchesEval: taskRequiresGCPProject, matchesEvalSet: evalSetRequiresGCPProject},
		{name: v1alpha1.ResourceTypeGKECluster, reserved: &r.reservedGKEClusterSlots, matchesEval: taskRequiresGKECluster, matchesEvalSet: evalSetRequiresGKECluster},
	} {
		if counts[spec.name][1] > 0 {
			resourceType := spec.name
			spec.countUsage = func(ctx context.Context) (int, int, error) {
				live, err := r.countPooledResources(ctx, r.uncachedReader())
				return live[resourceType][0], live[resourceType][1], err
			}
			pooled = append(pooled, spec)
		}
	}
	s.pools, s.poolsReady = append(pooled, s.pools...), true
	return nil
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

func countHigherROI(ranked []scheduler.ScoredAction, threshold float64) int {
	higher := 0
	for _, action := range ranked {
		if action.ROI <= threshold {
			break
		}
		higher++
	}
	return higher
}

// allowedPoolSlots returns how many of freeSlots ownRanked may claim without
// displacing strictly higher-ROI competing work on a resource pool, plus a deferral reason.
func allowedPoolSlots(ownRanked, competingRanked []scheduler.ScoredAction, freeSlots int) (int, string) {
	allowed, deferredReason := 0, ""
	for _, own := range ownRanked {
		higherOther := countHigherROI(competingRanked, own.ROI)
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

// warmYieldReclaimCount returns how many parked sandboxes must be reclaimed to
// avoid yielding any active idle warm sandbox candidate on a saturated pool.
func warmYieldReclaimCount(candidates []warmYieldCandidate, competingRanked []scheduler.ScoredAction, rawEffectiveFree int) int {
	if len(candidates) == 0 || len(competingRanked) == 0 {
		return 0
	}
	minCandidateROI := candidates[0].scored.ROI
	for _, candidate := range candidates[1:] {
		minCandidateROI = min(minCandidateROI, candidate.scored.ROI)
	}
	return max(countHigherROI(competingRanked, minCandidateROI)-rawEffectiveFree, 0)
}

func (r *RunReconciler) resourcePoolRemainingSlots(ctx context.Context, pool resourcePool) (int, int, error) {
	var activeSlots, limit int
	var err error
	if pool.countUsage != nil {
		activeSlots, limit, err = pool.countUsage(ctx)
	} else {
		activeSlots, err = pool.countActive(ctx)
		limit = pool.limit
	}
	if err != nil {
		return 0, limit, err
	}
	r.evalSlotsMu.Lock()
	reserved := *pool.reserved
	r.evalSlotsMu.Unlock()
	return limit - activeSlots - reserved, limit, nil
}

func (s *resourceScheduler) reclaimParkedSandboxesForPool(ctx context.Context, pool resourcePool, reclaimNeeded int, failOnZeroError bool) (int, error) {
	if reclaimNeeded <= 0 || pool.matchSandbox == nil {
		return 0, nil
	}
	reclaimed, err := s.reconciler.reclaimParkedWarmSandboxesForPool(ctx, pool.name, pool.matchSandbox, reclaimNeeded)
	if err != nil {
		if reclaimed == 0 && failOnZeroError {
			return 0, err
		}
		logf.FromContext(ctx).V(1).Info("Parked warm evalSet sandbox reclamation encountered error",
			"run", s.run.Name, "resourcePool", pool.name, "reclaimed", reclaimed, "error", err)
	}
	return reclaimed, nil
}

// yieldIdleWarmSandboxes tears down idle warm sandboxes about to lease their
// next eval when strictly higher-ROI competing work exceeds free capacity on
// any saturated resource pool they occupy (reclaiming parked warm sandboxes first),
// returning remaining dispatches.
func (s *resourceScheduler) yieldIdleWarmSandboxes(
	ctx context.Context, plan *evalSetPlan, dispatches []pendingLeaseDispatch, result *evalSetReconcileResult,
) ([]pendingLeaseDispatch, error) {
	if len(dispatches) == 0 {
		return dispatches, nil
	}
	if err := s.ensurePools(ctx); err != nil || len(s.pools) == 0 {
		return dispatches, err
	}
	yielded := make(map[int]warmYieldDecision)
	ownAffinity, ownHistory := s.evalAffinityForRun(ctx, s.run), s.historyForRun(ctx, s.run)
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
			candidates = append(candidates, warmYieldCandidate{index: i, scored: scheduler.Score(s.reconciler.buildEvalAction(s.run, dispatch.selectedTask, dispatch.manifestTask, ownAffinity[dispatch.selectedTask.ID], ownHistory, 0, true))})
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
		remaining, limit, err := s.reconciler.resourcePoolRemainingSlots(ctx, pool)
		if err != nil {
			return nil, err
		}
		effectiveFree := max(remaining, 0) + freedFromPool
		toYield := selectWarmSandboxesToYield(candidates, competingRanked, effectiveFree)
		if len(toYield) > 0 {
			reclaimed, reclaimErr := s.reclaimParkedSandboxesForPool(ctx, pool, warmYieldReclaimCount(candidates, competingRanked, remaining+freedFromPool), true)
			if reclaimErr != nil {
				return nil, reclaimErr
			}
			if reclaimed > 0 {
				if remaining, limit, err = s.reconciler.resourcePoolRemainingSlots(ctx, pool); err != nil {
					return nil, err
				}
				effectiveFree = max(remaining, 0) + freedFromPool
				toYield = selectWarmSandboxesToYield(candidates, competingRanked, effectiveFree)
			}
		}
		for index, reason := range toYield {
			yielded[index] = warmYieldDecision{poolName: pool.name, freeSlots: effectiveFree, limit: limit, reason: reason}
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

func (s *resourceScheduler) listNamespaceRuns(ctx context.Context) ([]*v1alpha1.Run, error) {
	if s == nil || s.reconciler == nil || s.run == nil || s.reconciler.runClient() == nil {
		return nil, nil
	}
	if s.namespaceRunsLoaded {
		return s.namespaceRuns, nil
	}
	var runList v1alpha1.RunList
	if err := s.reconciler.runClient().List(ctx, &runList, client.InNamespace(s.run.Namespace)); err != nil {
		return nil, fmt.Errorf("listing runs for resource scheduling: %w", err)
	}
	runs := make([]*v1alpha1.Run, len(runList.Items))
	for i := range runList.Items {
		runs[i] = &runList.Items[i]
	}
	s.namespaceRuns, s.namespaceRunsLoaded = runs, true
	return runs, nil
}

func (s *resourceScheduler) scanCompetingActions(ctx context.Context) error {
	if err := s.ensurePools(ctx); err != nil {
		return err
	}
	runs, err := s.listNamespaceRuns(ctx)
	if err != nil {
		return err
	}
	logger := logf.FromContext(ctx)
	needPrebuilds := slices.ContainsFunc(s.pools, func(pool resourcePool) bool { return pool.matchesPrebuild != nil })
	var prebuildSandboxesByRun map[string]map[string]sandboxv1beta1.Sandbox
	competingByPool := make(map[string][]scheduler.ScoredAction, len(s.pools))
	for _, candidate := range runs {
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
			candidateAffinity, candidateHistory := s.evalAffinityForRun(ctx, candidate), s.historyForRun(ctx, candidate)
			for _, pool := range s.pools {
				competingByPool[pool.name] = append(competingByPool[pool.name], s.reconciler.collectPendingEvalActions(candidate, candidatePlan, pool, candidateAffinity, candidateHistory)...)
				if pendingPrebuilds && pool.matchesPrebuild != nil {
					competingByPool[pool.name] = append(competingByPool[pool.name], s.reconciler.collectPendingPrebuildRank(candidate, candidatePlan, pool, nil, prebuildSandboxesByRun[candidate.Name], candidateAffinity, candidateHistory).Ranked...)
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
// for pending evals, returning permitted total, plain, and DinD slot budgets.
func (s *resourceScheduler) reserveEvalSlots(ctx context.Context, plan *evalSetPlan, availableSlots int) (evalSlotBudget, func(), error) {
	if availableSlots <= 0 {
		return evalSlotBudget{}, func() {}, nil
	}
	sandboxPool, hasSandboxPool := s.poolByName(v1alpha1.ResourceTypeSandbox)
	dindPool, hasDinDPool := s.poolByName(resourcePoolDinD)
	if !hasDinDPool {
		if !hasSandboxPool {
			return fullEvalSlotBudget(availableSlots), func() {}, nil
		}
		pendingCount := countMatchingPendingEvals(s.run.Status.Evals, plan.manifestTasksByID, sandboxPool.matchesEval)
		if pendingCount == 0 {
			return evalSlotBudget{}, func() {}, nil
		}
		granted, release, err := s.reserveEvalPoolSlots(ctx, plan, sandboxPool, min(availableSlots, pendingCount))
		if err != nil {
			return evalSlotBudget{}, nil, err
		}
		return fullEvalSlotBudget(granted), release, nil
	}

	var releases []func()
	grantedPlain := availableSlots
	if hasSandboxPool {
		if pendingPlainCount := countMatchingPendingEvals(s.run.Status.Evals, plan.manifestTasksByID, sandboxPool.matchesEval); pendingPlainCount > 0 {
			granted, release, err := s.reserveEvalPoolSlots(ctx, plan, sandboxPool, min(availableSlots, pendingPlainCount))
			if err != nil {
				return evalSlotBudget{}, nil, err
			}
			releases, grantedPlain = append(releases, release), granted
		} else {
			grantedPlain = 0
		}
	}
	grantedKind := 0
	if pendingKindCount := countMatchingPendingEvals(s.run.Status.Evals, plan.manifestTasksByID, dindPool.matchesEval); pendingKindCount > 0 {
		granted, release, err := s.reserveEvalPoolSlots(ctx, plan, dindPool, min(availableSlots, pendingKindCount))
		if err != nil {
			combineReleases(releases)()
			return evalSlotBudget{}, nil, err
		}
		releases, grantedKind = append(releases, release), granted
	}
	totalSlots := min(availableSlots, grantedPlain+grantedKind)
	return evalSlotBudget{
		totalSlots: totalSlots,
		plainSlots: min(grantedPlain, totalSlots),
		kindSlots:  min(grantedKind, totalSlots),
	}, combineReleases(releases), nil
}

func (s *resourceScheduler) reserveEvalPoolSlots(ctx context.Context, plan *evalSetPlan, pool resourcePool, desiredSlots int) (int, func(), error) {
	competingRanked, err := s.competingActions(ctx, pool.name)
	if err != nil {
		return 0, nil, err
	}
	var ownRanked []scheduler.ScoredAction
	if len(competingRanked) > 0 {
		ownRanked = s.reconciler.collectPendingEvalActions(s.run, plan, pool, s.evalAffinityForRun(ctx, s.run), s.historyForRun(ctx, s.run))
	}
	return s.reservePoolSlots(ctx, pool, "eval sandbox", ownRanked, competingRanked, desiredSlots)
}

// neededPoolSlots returns the minimum free slots required for ownRanked[:desiredSlots]
// to be granted without displacing strictly higher-ROI competing actions.
func neededPoolSlots(ownRanked, competingRanked []scheduler.ScoredAction, desiredSlots int) int {
	if desiredSlots <= 0 || len(competingRanked) == 0 || len(ownRanked) == 0 {
		return max(desiredSlots, 0)
	}
	needed := 0
	for i, own := range ownRanked[:min(desiredSlots, len(ownRanked))] {
		needed = max(needed, countHigherROI(competingRanked, own.ROI)+i+1)
	}
	return needed
}

// reservePoolSlots atomically claims free pool slots against competing ROI work,
// reclaiming oldest parked warm evalSet sandboxes occupying the pool before deferring.
func (s *resourceScheduler) reservePoolSlots(
	ctx context.Context, pool resourcePool, workloadLabel string, ownRanked, competingRanked []scheduler.ScoredAction, desiredSlots int,
) (int, func(), error) {
	if len(competingRanked) > 0 {
		desiredSlots = min(desiredSlots, len(ownRanked))
	}
	if desiredSlots <= 0 {
		return 0, func() {}, nil
	}
	var grantedSlots, activeSlots int
	var deferredReason string
	var releases []func()
	for attempt := range 2 {
		deferredReason = ""
		remainingDesired := desiredSlots - grantedSlots
		remainingOwn := ownRanked[min(grantedSlots, len(ownRanked)):]
		var budget func(int) int
		if len(competingRanked) > 0 {
			budget = func(remaining int) int {
				allowed, reason := allowedPoolSlots(remainingOwn, competingRanked, remaining)
				deferredReason = reason
				return allowed
			}
		}
		granted, active, release, err := s.reconciler.reserveGlobalSlots(ctx, pool.reserved, pool.countActive, remainingDesired, pool.limit, budget)
		if err != nil {
			combineReleases(releases)()
			return 0, nil, err
		}
		grantedSlots, activeSlots, releases = grantedSlots+granted, active, append(releases, release)
		if grantedSlots >= desiredSlots || attempt > 0 || pool.matchSandbox == nil {
			break
		}
		s.reconciler.evalSlotsMu.Lock()
		reserved := *pool.reserved
		s.reconciler.evalSlotsMu.Unlock()
		reclaimNeeded := neededPoolSlots(ownRanked[min(grantedSlots, len(ownRanked)):], competingRanked, desiredSlots-grantedSlots) - (pool.limit - activeSlots - reserved)
		reclaimed, reclaimErr := s.reclaimParkedSandboxesForPool(ctx, pool, reclaimNeeded, grantedSlots == 0)
		if reclaimErr != nil {
			combineReleases(releases)()
			return 0, nil, reclaimErr
		}
		if reclaimed == 0 {
			break
		}
	}
	logger := logf.FromContext(ctx)
	if deferredReason != "" && grantedSlots < desiredSlots {
		logger.V(1).Info("Deferring "+workloadLabel+" launch; higher-ROI competing work waiting",
			"run", s.run.Name, "resourcePool", pool.name, "grantedSlots", grantedSlots, "activeSlots", activeSlots, "limit", pool.limit, "reason", deferredReason)
	} else if grantedSlots == 0 && desiredSlots > 0 {
		logger.V(1).Info("Deferring "+workloadLabel+" launch; resource pool limit reached",
			"run", s.run.Name, "resourcePool", pool.name, "activeSlots", activeSlots, "limit", pool.limit)
	}
	return grantedSlots, combineReleases(releases), nil
}

// reservePooledResourceLease gates leasing a PooledResource of poolName against
// strictly higher-ROI competing actions while holding an in-memory reservation across the lease call.
func (s *resourceScheduler) reservePooledResourceLease(ctx context.Context, poolName string, action scheduler.Action) (bool, func(), error) {
	noop := func() {}
	if s == nil {
		return true, noop, nil
	}
	if err := s.ensurePools(ctx); err != nil {
		return false, nil, err
	}
	pool, exists := s.poolByName(poolName)
	if !exists {
		return true, noop, nil
	}
	competingRanked, err := s.competingActions(ctx, pool.name)
	ownScored := scheduler.Score(action)
	if err != nil || len(competingRanked) == 0 || competingRanked[0].ROI <= ownScored.ROI {
		return err == nil, noop, err
	}
	var deferredReason string
	granted, active, limit, release, err := s.reconciler.reservePoolCapacity(ctx, pool.reserved, pool.countUsage, 1, func(remaining int) int {
		allowed, reason := allowedPoolSlots([]scheduler.ScoredAction{ownScored}, competingRanked, remaining)
		deferredReason = reason
		return allowed
	})
	if err != nil {
		return false, nil, err
	}
	if granted <= 0 {
		if deferredReason == "" {
			_, deferredReason = allowedPoolSlots([]scheduler.ScoredAction{ownScored}, competingRanked, 0)
		}
		logf.FromContext(ctx).V(1).Info("Deferring pooled resource launch; higher-ROI competing work waiting",
			"run", s.run.Name, "resourcePool", pool.name, "activeSlots", active, "limit", limit, "reason", deferredReason)
		return false, noop, nil
	}
	return true, release, nil
}

func (s *resourceScheduler) gatePooledResourceLease(ctx context.Context, poolName string, action scheduler.Action, ownerKey, ownerName string) (func(), bool) {
	allowed, release, err := s.reservePooledResourceLease(ctx, poolName, action)
	if err != nil {
		logf.FromContext(ctx).Error(err, "Failed to schedule pooled resource lease; waiting", ownerKey, ownerName, "resourcePool", poolName)
		return nil, false
	}
	return release, allowed
}

// evalSetBootAction returns the bootIndex-th highest-ROI ready pending eval action for booting a cold sandbox in evalSetName.
func (r *RunReconciler) evalSetBootAction(run *v1alpha1.Run, plan *evalSetPlan, evalSetName string, pool *evalSetPool, prebuildPhases map[string]v1alpha1.PrebuildPhase, bootIndex int, evalAffinity map[string]string, history *pooling.HistoryEstimate) (scheduler.Action, bool) {
	return r.evalSetPoolAction(run, plan, evalSetName, pool, prebuildPhases, bootIndex, evalAffinity, history, false)
}

func (r *RunReconciler) evalSetPoolAction(run *v1alpha1.Run, plan *evalSetPlan, evalSetName string, pool *evalSetPool, prebuildPhases map[string]v1alpha1.PrebuildPhase, bootIndex int, evalAffinity map[string]string, history *pooling.HistoryEstimate, warmSandbox bool) (scheduler.Action, bool) {
	evalSet, exists := plan.taskSetsByName[evalSetName]
	if !exists {
		return scheduler.Action{}, false
	}
	setupCost := 0.0
	if !warmSandbox {
		setupCost = r.evalSetSetupCost(evalSet, pool, history)
	}
	var candidates []scheduler.Action
	for _, evalStatus := range run.Status.Evals {
		if manifestEval, ok := plan.manifestTasksByID[evalStatus.ID]; ok && evalStatus.Phase == v1alpha1.EvalPhasePending && plan.pooledTaskSetByTaskID[evalStatus.ID] == evalSetName && isTaskPrebuildReady(evalStatus.ID, evalSetName, plan, prebuildPhases) {
			candidates = append(candidates, r.buildEvalAction(run, evalStatus, manifestEval, evalAffinity[evalStatus.ID], history, setupCost, warmSandbox))
		}
	}
	result := scheduler.Rank(candidates)
	if len(result.Ranked) > 0 {
		return result.Ranked[min(bootIndex, len(result.Ranked)-1)].Action, true
	}
	if len(result.Skipped) > 0 {
		return result.Skipped[0].Action, true
	}
	return scheduler.Action{}, false
}

// canAdoptParkedEvalSetSandbox reports whether adopting an already-parked warm sandbox
// for evalSetName respects configured resource pool limits and competing ROI budgets.
// Because a parked sandbox is already counted in active pool usage, adopting it consumes
// zero additional slots, so adoption is permitted while remaining >= 0 and strictly
// higher-ROI competing actions do not exceed remaining free slots.
func (s *resourceScheduler) canAdoptParkedEvalSetSandbox(
	ctx context.Context, plan *evalSetPlan, evalSetName string, evalSetPool *evalSetPool, prebuildPhases map[string]v1alpha1.PrebuildPhase, adoptIndex int,
) (bool, error) {
	if s == nil || len(s.pools) == 0 {
		return true, nil
	}
	evalSet := plan.taskSetsByName[evalSetName]
	for _, pool := range s.pools {
		if pool.matchSandbox == nil || pool.matchesEvalSet == nil || !pool.matchesEvalSet(evalSet) {
			continue
		}
		remaining, _, err := s.reconciler.resourcePoolRemainingSlots(ctx, pool)
		if err != nil {
			return false, err
		}
		if remaining < 0 {
			return false, nil
		}
		competingRanked, err := s.competingActions(ctx, pool.name)
		if err != nil {
			return false, err
		}
		if len(competingRanked) == 0 {
			continue
		}
		warmAction, ok := s.reconciler.evalSetPoolAction(s.run, plan, evalSetName, evalSetPool, prebuildPhases, adoptIndex, s.evalAffinityForRun(ctx, s.run), s.historyForRun(ctx, s.run), true)
		if !ok {
			return false, nil
		}
		if countHigherROI(competingRanked, scheduler.Score(warmAction).ROI) > remaining {
			return false, nil
		}
	}
	return true, nil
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
		ownResult := s.reconciler.collectPendingPrebuildRank(s.run, plan, pool, supersededPrebuilds, sandboxesByPrebuild, s.evalAffinityForRun(ctx, s.run), s.historyForRun(ctx, s.run))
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

// evalSetSetupCost estimates cold evalSet setup seconds from observed pool timing,
// branch history, or setupTimeoutSeconds.
func (r *RunReconciler) evalSetSetupCost(evalSet v1alpha1.ManifestEvalSet, pool *evalSetPool, history *pooling.HistoryEstimate) float64 {
	if pool != nil && pool.timing != nil && pool.timing.Setup != nil && pool.timing.Setup.TotalDurationMilliseconds > 0 && pool.timing.Setup.CompletedCount+pool.timing.Setup.FailedCount > 0 {
		return float64(pool.timing.Setup.TotalDurationMilliseconds) / float64(pool.timing.Setup.CompletedCount+pool.timing.Setup.FailedCount) / 1000.0
	}
	if history != nil {
		if index := slices.IndexFunc(history.EvalSets, func(estimate pooling.EvalSetEstimate) bool { return estimate.Name == evalSet.Name }); index >= 0 &&
			history.EvalSets[index].ExpectedSetupDurationSeconds > 0 && !math.IsInf(history.EvalSets[index].ExpectedSetupDurationSeconds, 0) {
			return history.EvalSets[index].ExpectedSetupDurationSeconds
		}
	}
	if len(evalSet.SetupCommand) > 0 {
		return max(r.effectiveEvalSetSetupTimeout(evalSet).Seconds(), 0)
	}
	return 0
}

// collectPendingPrebuildRank ranks ready pending prebuilds matching pool from unlocked pending evals (cold setup once per evalSet, warm thereafter).
func (r *RunReconciler) collectPendingPrebuildRank(
	run *v1alpha1.Run, plan *evalSetPlan, pool resourcePool, supersededPrebuilds map[string]string, sandboxesByPrebuild map[string]sandboxv1beta1.Sandbox, evalAffinity map[string]string, history *pooling.HistoryEstimate,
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
				setupCost, warmSandbox, seenEvalSet[evalSetName] = r.evalSetSetupCost(plan.taskSetsByName[evalSetName], evalSetPools.pools[evalSetName], history), seenEvalSet[evalSetName], true
			}
			unlocked = append(unlocked, r.buildEvalAction(run, evalStatus, manifestEval, evalAffinity[evalStatus.ID], history, setupCost, warmSandbox))
		}
		candidates = append(candidates, scheduler.Action{ID: fmt.Sprintf("%s/%s/prebuild/%s", run.Namespace, run.Name, prebuildStatus.Name), Kind: scheduler.ActionPrebuild, ExecutionCost: max(r.effectivePrebuildTimeout(manifestPrebuild).Seconds(), 1), Unlocked: unlocked})
	}
	return scheduler.Rank(candidates)
}

// collectPendingEvalActions scores and caps a Run's ready pending evals
// matching pool (pooled evalSets and standalone evals) to its remaining slot budget.
func (r *RunReconciler) collectPendingEvalActions(run *v1alpha1.Run, plan *evalSetPlan, pool resourcePool, evalAffinity map[string]string, history *pooling.HistoryEstimate) []scheduler.ScoredAction {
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
			setupCostByEvalSet[evalSetName] = r.evalSetSetupCost(evalSet, evalSetPool, history)
		}
	}
	var candidates []scheduler.Action
	pooledByEvalSet := make(map[string][]scheduler.Action, len(neededByEvalSet))
	for _, evalStatus := range run.Status.Evals {
		manifestEval, exists := plan.manifestTasksByID[evalStatus.ID]
		if evalStatus.Phase != v1alpha1.EvalPhasePending || !exists {
			continue
		}
		if evalSetName, pooled := plan.pooledTaskSetByTaskID[evalStatus.ID]; pooled {
			if neededByEvalSet[evalSetName] > 0 && isTaskPrebuildReady(evalStatus.ID, evalSetName, plan, prebuildPhases) {
				pooledByEvalSet[evalSetName] = append(pooledByEvalSet[evalSetName], r.buildEvalAction(run, evalStatus, manifestEval, evalAffinity[evalStatus.ID], history, setupCostByEvalSet[evalSetName], false))
			}
		} else if pool.matchesEval != nil && pool.matchesEval(manifestEval) && arePrebuildsReady(plan.requiredPrebuildsByEvalID[evalStatus.ID], prebuildPhases) {
			candidates = append(candidates, r.buildEvalAction(run, evalStatus, manifestEval, evalAffinity[evalStatus.ID], history, 0, false))
		}
	}
	for _, evalSetName := range readyEvalSetOrder {
		if rankedActions := scheduler.Rank(pooledByEvalSet[evalSetName]).Ranked; len(rankedActions) > 0 {
			for _, scored := range rankedActions[:min(len(rankedActions), neededByEvalSet[evalSetName])] {
				candidates = append(candidates, scored.Action)
			}
		}
	}
	ranked := scheduler.Rank(candidates).Ranked
	return ranked[:min(len(ranked), runAvailable)]
}

// evalAffinityForRun resolves PR eval affinity once per Run per reconcile from the
// owning Comparison status via the informer cache, falling back to cached seed PR
// affinity when Comparison status is not yet populated or stale.
func (s *resourceScheduler) evalAffinityForRun(ctx context.Context, run *v1alpha1.Run) map[string]string {
	if s == nil || s.reconciler == nil || s.run == nil || run == nil ||
		run.Labels[LabelRole] == RoleCandidateBackfill || run.Labels[LabelRole] == RoleBaseline || run.Labels[consumer.LabelPR] == "" {
		return nil
	}
	runKey := run.Namespace + "/" + run.Name
	if cached, exists := s.runAffinities[runKey]; exists {
		return cached
	}
	affinities, resolved := comparisonEvalAffinity(s.findComparisonForRun(ctx, run), run)
	if !resolved {
		affinities = s.reconciler.getCachedEvalAffinity(runKey)
	}
	if s.runAffinities == nil {
		s.runAffinities = make(map[string]map[string]string)
	}
	s.runAffinities[runKey] = affinities
	return affinities
}

func (s *resourceScheduler) findComparisonForRun(ctx context.Context, run *v1alpha1.Run) *v1alpha1.Comparison {
	reader := s.reconciler.cachedReader()
	if reader == nil {
		return nil
	}
	namespace := cmp.Or(run.Namespace, s.run.Namespace)
	if comparisonName := strings.TrimSpace(run.Labels[LabelComparison]); comparisonName != "" {
		var comparison v1alpha1.Comparison
		if err := reader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: comparisonName}, &comparison); err != nil {
			if !apierrors.IsNotFound(err) && !meta.IsNoMatchError(err) {
				logf.FromContext(ctx).V(1).Info("Unable to read Comparison for PR affinity scheduling; falling back to default PR priority", "run", run.Name, "comparison", comparisonName, "error", err)
			}
			return nil
		}
		if comparison.DeletionTimestamp.IsZero() {
			return &comparison
		}
		return nil
	}
	if namespace != s.run.Namespace {
		return nil
	}
	if !s.comparisonsLoaded {
		s.comparisonsLoaded = true
		var comparisonList v1alpha1.ComparisonList
		if err := reader.List(ctx, &comparisonList, client.InNamespace(s.run.Namespace)); err != nil {
			if !meta.IsNoMatchError(err) {
				logf.FromContext(ctx).V(1).Info("Unable to list Comparisons for PR affinity scheduling; falling back to default PR priority", "run", s.run.Name, "error", err)
			}
			return nil
		}
		s.comparisonsByCandidateRun = make(map[string]*v1alpha1.Comparison, len(comparisonList.Items))
		for i := range comparisonList.Items {
			comparison := &comparisonList.Items[i]
			candidateRun := comparison.Spec.Candidate.Run
			if existing := s.comparisonsByCandidateRun[candidateRun]; comparison.DeletionTimestamp.IsZero() && candidateRun != "" && (existing == nil || comparison.CreationTimestamp.After(existing.CreationTimestamp.Time)) {
				s.comparisonsByCandidateRun[candidateRun] = comparison
			}
		}
	}
	return s.comparisonsByCandidateRun[run.Name]
}

// comparisonEvalAffinity extracts per-eval affinity from Comparison status.
// Stale ObservedCandidateRun or head SHA returns resolved=false so callers can fall
// back to the seed cache, while FallbackReason returns (nil, true) so degraded
// Comparisons explicitly use default PR priority instead of stale cached affinity.
func comparisonEvalAffinity(comparison *v1alpha1.Comparison, run *v1alpha1.Run) (map[string]string, bool) {
	if comparison == nil || !comparison.DeletionTimestamp.IsZero() {
		return nil, false
	}
	observedCandidate := comparison.Status.ObservedCandidateRun
	if observedCandidate == "" && len(comparison.Status.Batches) > 0 {
		observedCandidate = comparison.Status.Batches[0].CandidateRun
	}
	if (observedCandidate != "" && comparison.Spec.Candidate.Run != "" && observedCandidate != comparison.Spec.Candidate.Run) ||
		(comparison.Spec.PullRequest != nil && comparison.Spec.PullRequest.HeadSHA != "" && run.Spec.Repo.Commit != "" && !strings.EqualFold(comparison.Spec.PullRequest.HeadSHA, run.Spec.Repo.Commit)) {
		return nil, false
	}
	if comparison.Status.Affinity != nil && comparison.Status.Affinity.FallbackReason != "" {
		return nil, true
	}
	affinities := make(map[string]string, len(comparison.Status.Evals))
	for _, evalStatus := range comparison.Status.Evals {
		if evalStatus.ID != "" && evalStatus.Affinity != "" {
			affinities[evalStatus.ID] = evalStatus.Affinity
		}
	}
	return affinities, len(affinities) > 0
}

// historyForRun computes historical branch estimates at most once per
// (repo, branch, model) per reconcile from informer-cached namespace Runs.
func (s *resourceScheduler) historyForRun(ctx context.Context, run *v1alpha1.Run) *pooling.HistoryEstimate {
	if s == nil || s.reconciler == nil || s.run == nil || run == nil {
		return nil
	}
	model := strings.TrimSpace(run.Spec.Model)
	repo := resolveHistoryRepoRef(run)
	if model == "" || repo.IsZero() {
		return nil
	}
	branch := strings.TrimSpace(run.Labels[consumer.LabelBranch])
	key := runHistoryKey{repo: strings.ToLower(repo.String()), branch: branch, model: model}
	if cached, exists := s.runHistories[key]; exists {
		return cached
	}
	runs, err := s.listNamespaceRuns(ctx)
	if err != nil {
		logf.FromContext(ctx).V(1).Info("Unable to list Runs for historical scheduling; falling back to timeouts", "run", run.Name, "error", err)
		return nil
	}
	var estimate *pooling.HistoryEstimate
	if len(runs) > 0 {
		estimate = pooling.EstimateHistory(runs, pooling.HistoryEstimateOptions{Repository: repo, Branch: branch, Model: model})
		if estimate != nil && estimate.RunCount == 0 {
			estimate = nil
		}
	}
	if s.runHistories == nil {
		s.runHistories = make(map[runHistoryKey]*pooling.HistoryEstimate)
	}
	s.runHistories[key] = estimate
	return estimate
}

func resolveHistoryRepoRef(run *v1alpha1.Run) forge.RepoRef {
	if run == nil {
		return forge.RepoRef{}
	}
	parsed, ok := forge.ParseRepoURL(run.Spec.Repo.URL)
	if !ok {
		parsed, ok = forge.RepoRefFromOwnerName(run.Spec.Repo.URL)
	}
	if run.Labels[consumer.LabelPR] != "" && strings.TrimSpace(run.Labels[consumer.LabelTargetRepo]) != "" {
		if target := resolveRunRepoRef(run); !target.IsZero() && (!ok || !parsed.Equal(target)) {
			return target
		}
	}
	if ok {
		return parsed
	}
	return resolveRunRepoRef(run)
}

func (r *RunReconciler) buildEvalAction(
	run *v1alpha1.Run, evalStatus v1alpha1.EvalStatus, manifestEval v1alpha1.ManifestEval, evalAffinity string, history *pooling.HistoryEstimate, setupCost float64, warmSandbox bool,
) scheduler.Action {
	origin := scheduler.OriginBranchHead
	if run.Labels[LabelRole] == RoleCandidateBackfill {
		origin = scheduler.OriginPullRequestBackfill
	} else if run.Labels[consumer.LabelPR] != "" {
		switch evalAffinity {
		case v1alpha1.ComparisonEvalAffinityMatched:
			origin = scheduler.OriginPullRequestMatched
		case v1alpha1.ComparisonEvalAffinityUnmatched:
			origin = scheduler.OriginPullRequestUnmatched
		default:
			origin = scheduler.OriginPullRequest
		}
	} else if run.Labels[consumer.LabelTopUp] != "" {
		origin = scheduler.OriginBranchTopUp
	}
	sampleRange := evalStatus.SampleRange
	if sampleRange == nil {
		sampleRange = EffectiveSampleRange(run.Spec)
	}
	rangeOffset := 0
	if sampleRange != nil && sampleRange.Start > 1 {
		rangeOffset = sampleRange.Start - 1
	}
	existing := max(evalStatus.Samples, evalStatus.SamplesDone) + rangeOffset
	additional := max(taskRequestedWindowSize(run.Spec, evalStatus), 1)
	perSampleCost := max(r.executionStepTimeout().Seconds(), 1)
	if manifestEval.TimeoutSeconds != nil && *manifestEval.TimeoutSeconds > 0 {
		perSampleCost = float64(*manifestEval.TimeoutSeconds)
	} else if manifestEval.Agent != nil && manifestEval.Agent.TimeoutSeconds != nil && *manifestEval.Agent.TimeoutSeconds > 0 {
		perSampleCost = float64(*manifestEval.Agent.TimeoutSeconds)
	}
	var priorSamples float64
	var observedRate *float64
	if history != nil && evalStatus.ID != "" {
		evalEstimate := history.Eval(evalStatus.ID)
		sampleDuration := evalEstimate.ExpectedSampleDurationSeconds
		if sampleDuration <= 0 {
			sampleDuration = evalEstimate.ExpectedDurationSeconds
		}
		if sampleDuration > 0 && !math.IsInf(sampleDuration, 0) {
			perSampleCost = sampleDuration
		}
		if run.Labels[consumer.LabelPR] == "" && strings.TrimSpace(run.Labels[consumer.LabelBranch]) != "" && evalEstimate.Samples > 0 {
			priorSamples = float64(max(evalEstimate.Samples-rangeOffset, 0))
			totalSamples := evalEstimate.Samples
			totalSuccesses := max(evalEstimate.Samples-evalEstimate.Failures, 0)
			if evalStatus.Samples > 0 {
				totalSamples += evalStatus.Samples
				totalSuccesses += min(max(evalStatus.Successes, 0), evalStatus.Samples)
			}
			rate := float64(totalSuccesses) / float64(totalSamples)
			observedRate = &rate
		}
	}
	return scheduler.Action{
		ID: fmt.Sprintf("%s/%s/eval/%s", run.Namespace, run.Name, evalStatus.ID), Kind: scheduler.ActionEval,
		Origin: origin, ExistingSamples: existing, PriorSamples: priorSamples, AdditionalSamples: additional,
		ObservedRate: observedRate, ExecutionCost: perSampleCost * float64(additional), SetupCost: setupCost,
		WarmSandbox: warmSandbox, Superseded: isRunSuperseded(run),
	}
}

// rankPendingEvals returns a copy of evals with pending items ordered by
// descending scheduler ROI while preserving existing slice order on equal ROI.
func (r *RunReconciler) rankPendingEvals(
	run *v1alpha1.Run,
	evals []v1alpha1.EvalStatus,
	manifestEvalsByID map[string]v1alpha1.ManifestEval,
	evalAffinity map[string]string,
	history *pooling.HistoryEstimate,
	warmSandbox bool,
) []v1alpha1.EvalStatus {
	if countPendingEvals(evals) <= 1 {
		return evals
	}
	type scoredEval struct {
		eval v1alpha1.EvalStatus
		roi  float64
	}
	scored := make([]scoredEval, len(evals))
	for i, evalStatus := range evals {
		roi := 0.0
		if evalStatus.Phase == v1alpha1.EvalPhasePending {
			roi = scheduler.Score(r.buildEvalAction(run, evalStatus, manifestEvalsByID[evalStatus.ID], evalAffinity[evalStatus.ID], history, 0, warmSandbox)).ROI
		}
		scored[i] = scoredEval{eval: evalStatus, roi: roi}
	}
	slices.SortStableFunc(scored, func(left, right scoredEval) int {
		return cmp.Compare(right.roi, left.roi)
	})
	ranked := make([]v1alpha1.EvalStatus, len(evals))
	for i, item := range scored {
		ranked[i] = item.eval
	}
	return ranked
}
