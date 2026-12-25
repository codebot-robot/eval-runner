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
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

// supersedeState represents how an older Run should react when superseded or
// when its pull request is closed or merged.
// Yielding is distinct from draining so an older Run frees warm-sandbox
// capacity before deadlocking a newer Run on maxParallelKindSandboxes or node
// limits, while keeping pending evals intact in case the newer Run fails setup.
type supersedeState int

const (
	// supersedeNone lets the older Run continue dispatching normally while
	// no newer Run is ready to start warm sandboxes or execute evals.
	supersedeNone supersedeState = iota
	// supersedeYield stops launching new sandboxes/evals and tears down
	// non-Busy warm sandboxes so the newer Run is not starved during setup,
	// without skipping pending evals yet.
	supersedeYield
	// supersedeDrain skips remaining pending evals, lets already-Running
	// evals finish, tears down warm sandboxes once idle, and marks the Run
	// Completed with ConditionTypeSuperseded.
	supersedeDrain
)

// supersedeDecision pairs the resolved supersession action with optional
// metadata (superseding Run name, condition reason, and status messages).
type supersedeDecision struct {
	state          supersedeState
	supersedingRun string
	reason         string
	runMessage     string
	evalMessage    string
	// supersededPrebuilds maps prebuildName -> supersedingRunName for active prebuilds
	// whose input hash changed on a newer tracked-branch commit.
	supersededPrebuilds map[string]string
}

// isRunSuperseded reports whether the Run has already entered the superseded
// drain state. Once set, subsequent reconciles stay in drain mode even if the
// newer Run finishes or is deleted.
func isRunSuperseded(run *v1alpha1.Run) bool {
	return run != nil && meta.IsStatusConditionTrue(run.Status.Conditions, v1alpha1.ConditionTypeSuperseded)
}

// isTrackedBranchBaselineRun identifies live tracked-branch baseline Runs that
// participate in supersession. Manual Runs (no branch label), PR Runs,
// discovery-only Runs (empty Model), and non-gating replay-arm Runs (excluded
// from pooling) are excluded so they neither get drained nor supersede live
// baseline Runs.
func isTrackedBranchBaselineRun(run *v1alpha1.Run) bool {
	return run != nil && run.DeletionTimestamp.IsZero() &&
		run.Labels != nil && run.Labels[consumer.LabelBranch] != "" &&
		run.Labels[consumer.LabelPR] == "" && run.Spec.Model != "" &&
		!strings.EqualFold(strings.TrimSpace(run.Annotations[discovery.AnnotationModelCacheMode]), "replay")
}

// isPRCandidateRun identifies active PR candidate Runs (seed, batch, and
// backfill) eligible for PR supersession or closed/merged draining.
func isPRCandidateRun(run *v1alpha1.Run) bool {
	return run != nil && run.DeletionTimestamp.IsZero() &&
		strings.TrimSpace(run.Labels[consumer.LabelPR]) != "" &&
		strings.TrimSpace(run.Labels[consumer.LabelBranch]) == "" &&
		strings.TrimSpace(run.Labels[LabelRole]) != RoleBaseline
}

// hasComparisonOwnerReference reports whether the Run is owned by a Comparison,
// which permanently exempts it from branch-baseline draining regardless of the
// Comparison's phase.
func hasComparisonOwnerReference(run *v1alpha1.Run) bool {
	return slices.ContainsFunc(run.OwnerReferences, func(owner metav1.OwnerReference) bool {
		return owner.Kind == "Comparison"
	})
}

func isProtectedByComparison(run *v1alpha1.Run, comparisons []v1alpha1.Comparison, includeCandidate bool) bool {
	for i := range comparisons {
		comparison := &comparisons[i]
		if !comparison.DeletionTimestamp.IsZero() || comparison.Status.Phase == v1alpha1.ComparisonPhaseCompleted {
			continue
		}
		if comparison.Spec.Baseline.Run == run.Name || comparison.Status.ObservedBaselineRun == run.Name ||
			(comparison.Status.FallbackBaseline != nil && comparison.Status.FallbackBaseline.Run == run.Name) ||
			(includeCandidate && (comparison.Spec.Candidate.Run == run.Name || comparison.Status.ObservedCandidateRun == run.Name)) ||
			slices.ContainsFunc(comparison.Status.Batches, func(batch v1alpha1.ComparisonBatchStatus) bool {
				return batch.BaselineRun == run.Name || (includeCandidate && batch.CandidateRun == run.Name)
			}) {
			return true
		}
	}
	return false
}

// isDrainProtectedByComparison reports whether draining run would disrupt an
// active Comparison. Both owner references and all active (non-completed)
// Comparison spec, observed, and batch run references are checked because
// Comparisons can adopt pre-existing baseline Runs without owning them.
func isDrainProtectedByComparison(run *v1alpha1.Run, comparisons []v1alpha1.Comparison) bool {
	return hasComparisonOwnerReference(run) || isProtectedByComparison(run, comparisons, true)
}

// isStrictlyNewerCommit orders candidate against current by commit timestamp.
// Empty or identical SHAs return false so seed and top-up Runs at the same
// commit never supersede one another; CreationTimestamp breaks ties when two
// distinct commits share the same second-granularity commit timestamp.
func isStrictlyNewerCommit(candidate, current *v1alpha1.Run) bool {
	currentCommit, candidateCommit := pooling.RunCommitSHA(current), pooling.RunCommitSHA(candidate)
	if currentCommit == "" || candidateCommit == "" || currentCommit == candidateCommit {
		return false
	}
	currentTime, _ := pooling.RunCommitTime(current)
	candidateTime, _ := pooling.RunCommitTime(candidate)
	if !candidateTime.Equal(currentTime) {
		return candidateTime.After(currentTime)
	}
	return candidate.CreationTimestamp.Time.After(current.CreationTimestamp.Time)
}

// classifySupersedingRun determines whether a strictly newer baseline Run is
// still setting up (supersedeNone), ready to boot warm sandboxes
// (supersedeYield), or ready to execute evals (supersedeDrain).
//
// An already-superseded Completed Run is ignored to avoid cascading drains from
// a zero-sample drained Run. A warm sandbox reaching Idle/Busy/Resetting (or a
// pool recording completed setup timing) proves setup succeeded. When Prebuilds
// is empty and the manifest cannot be loaded, we fail closed (supersedeNone)
// because Prebuilds may not have been initialized yet; similarly, an unavailable
// manifest for pending pooled evals falls back to supersedeYield rather than
// prematurely skipping pending evals on the older Run.
func classifySupersedingRun(newer *v1alpha1.Run, loadManifest func(*v1alpha1.Run) *v1alpha1.Manifest) supersedeState {
	if newer == nil || !newer.DeletionTimestamp.IsZero() {
		return supersedeNone
	}
	if newer.Status.Phase == v1alpha1.RunPhaseCompleted {
		if isRunSuperseded(newer) {
			return supersedeNone
		}
		return supersedeDrain
	}
	if newer.Status.Phase != v1alpha1.RunPhaseRunning || len(newer.Status.Evals) == 0 {
		return supersedeNone
	}

	hasPending, hasPendingPooled := false, false
	for _, eval := range newer.Status.Evals {
		switch eval.Phase {
		case v1alpha1.EvalPhaseRunning, v1alpha1.EvalPhaseCompleted:
			return supersedeDrain
		case v1alpha1.EvalPhasePending:
			hasPending = true
			hasPendingPooled = hasPendingPooled || eval.EvalSet != ""
		}
	}
	for _, pool := range newer.Status.EvalSetPools {
		if (pool.Timing != nil && pool.Timing.Setup != nil && pool.Timing.Setup.CompletedCount > 0) ||
			slices.ContainsFunc(pool.Sandboxes, func(sandbox v1alpha1.EvalSetSandboxStatus) bool {
				return sandbox.State == v1alpha1.EvalSetSandboxStateIdle ||
					sandbox.State == v1alpha1.EvalSetSandboxStateBusy ||
					sandbox.State == v1alpha1.EvalSetSandboxStateResetting
			}) {
			return supersedeDrain
		}
	}
	if !hasPending || slices.ContainsFunc(newer.Status.Prebuilds, func(prebuild v1alpha1.PrebuildStatus) bool {
		return prebuild.Phase != v1alpha1.PrebuildPhaseCompleted
	}) {
		return supersedeNone
	}

	var newerManifest *v1alpha1.Manifest
	if loadManifest != nil && (hasPendingPooled || len(newer.Status.Prebuilds) == 0) {
		newerManifest = loadManifest(newer)
	}
	if len(newer.Status.Prebuilds) == 0 && (newerManifest == nil || len(initializePrebuilds(newer.Status.Evals, newerManifest)) > 0) {
		return supersedeNone
	}
	if hasPendingPooled {
		if newerManifest == nil || slices.ContainsFunc(newer.Status.Evals, func(eval v1alpha1.EvalStatus) bool {
			return eval.Phase == v1alpha1.EvalPhasePending && eval.EvalSet != "" &&
				slices.ContainsFunc(newerManifest.EvalSets, func(evalSet v1alpha1.ManifestEvalSet) bool {
					return evalSet.Name == eval.EvalSet && len(evalSet.SetupCommand) > 0
				})
		}) {
			return supersedeYield
		}
	}
	return supersedeDrain
}

func hasActivePrebuildsWithInputHash(run *v1alpha1.Run) bool {
	if run == nil || run.Status.Discovery == nil || len(run.Status.Discovery.PrebuildInputHashes) == 0 {
		return false
	}
	return slices.ContainsFunc(run.Status.Prebuilds, func(prebuild v1alpha1.PrebuildStatus) bool {
		return (prebuild.Phase == v1alpha1.PrebuildPhasePending || prebuild.Phase == v1alpha1.PrebuildPhaseRunning) &&
			prebuildInputHash(run, prebuild.Name) != ""
	})
}

// canSupersedePrebuild reports whether candidate has finished discovery without
// failing or being superseded, so its declared prebuild input hashes reflect an
// active newer commit.
func canSupersedePrebuild(candidate *v1alpha1.Run) bool {
	if candidate == nil || !candidate.DeletionTimestamp.IsZero() || isRunSuperseded(candidate) {
		return false
	}
	return candidate.Status.Phase == v1alpha1.RunPhaseDiscovered ||
		candidate.Status.Phase == v1alpha1.RunPhaseRunning ||
		candidate.Status.Phase == v1alpha1.RunPhaseCompleted
}

// matchingNewerBranchBaselineRuns returns strictly newer tracked-branch baseline
// Runs for the same (repository, branch) across all models; prebuilds are shared
// across models by input hash, while eval draining filters further by model.
func matchingNewerBranchBaselineRuns(run *v1alpha1.Run, runs []v1alpha1.Run) []*v1alpha1.Run {
	branch, repoRef := run.Labels[consumer.LabelBranch], resolveRunRepoRef(run)
	if repoRef.IsZero() {
		return nil
	}
	var newerRuns []*v1alpha1.Run
	for i := range runs {
		candidate := &runs[i]
		if (candidate.Name == run.Name && candidate.Namespace == run.Namespace) ||
			!isTrackedBranchBaselineRun(candidate) ||
			candidate.Labels[consumer.LabelBranch] != branch ||
			!repoRef.Equal(resolveRunRepoRef(candidate)) ||
			!isStrictlyNewerCommit(candidate, run) {
			continue
		}
		newerRuns = append(newerRuns, candidate)
	}
	return newerRuns
}

func filterRunsByModel(runs []*v1alpha1.Run, model string) []*v1alpha1.Run {
	var matched []*v1alpha1.Run
	for _, candidate := range runs {
		if candidate.Spec.Model == model {
			matched = append(matched, candidate)
		}
	}
	return matched
}

// selectSupersededPrebuilds identifies active prebuilds whose non-empty
// prebuildInputHash differs from the newest discovered commit on the same
// (repository, branch). It preserves in-flight work when the newest commit's
// hash matches (including reverts restoring the hash), conservatively skips
// prebuilds where either Run declares no hash, and honors active-Comparison
// protection.
func selectSupersededPrebuilds(
	run *v1alpha1.Run,
	newerBranchRuns []*v1alpha1.Run,
	comparisons []v1alpha1.Comparison,
) map[string]string {
	if !isTrackedBranchBaselineRun(run) || len(newerBranchRuns) == 0 || !hasActivePrebuildsWithInputHash(run) || isDrainProtectedByComparison(run, comparisons) {
		return nil
	}
	var superseded map[string]string
	for _, prebuild := range run.Status.Prebuilds {
		if prebuild.Phase != v1alpha1.PrebuildPhasePending && prebuild.Phase != v1alpha1.PrebuildPhaseRunning {
			continue
		}
		oldHash := prebuildInputHash(run, prebuild.Name)
		if oldHash == "" {
			continue
		}
		var newestRun *v1alpha1.Run
		var newestHash string
		for _, candidate := range newerBranchRuns {
			if !canSupersedePrebuild(candidate) {
				continue
			}
			candidateHash := prebuildInputHash(candidate, prebuild.Name)
			if candidateHash == "" {
				continue
			}
			if newestRun == nil ||
				isStrictlyNewerCommit(candidate, newestRun) ||
				(pooling.RunCommitSHA(candidate) == pooling.RunCommitSHA(newestRun) && candidate.Name < newestRun.Name) {
				newestRun = candidate
				newestHash = candidateHash
			}
		}
		if newestRun != nil && newestHash != oldHash {
			if superseded == nil {
				superseded = make(map[string]string)
			}
			superseded[prebuild.Name] = newestRun.Name
		}
	}
	return superseded
}

// selectSupersedeDecision chooses the strongest supersession action across all
// matching newer Runs. Higher-severity state wins over commit order so an
// already-ready newer Run drains the older Run even when an even newer commit
// is still discovering; ties prefer the newest commit for accurate reporting.
func selectSupersedeDecision(
	run *v1alpha1.Run,
	newerRuns []*v1alpha1.Run,
	comparisons []v1alpha1.Comparison,
	loadManifest func(*v1alpha1.Run) *v1alpha1.Manifest,
) supersedeDecision {
	if !isTrackedBranchBaselineRun(run) || len(newerRuns) == 0 || isDrainProtectedByComparison(run, comparisons) {
		return supersedeDecision{}
	}
	var bestDecision supersedeDecision
	var bestRun *v1alpha1.Run
	for _, candidate := range newerRuns {
		state := classifySupersedingRun(candidate, loadManifest)
		if state > bestDecision.state || (state != supersedeNone && state == bestDecision.state && bestRun != nil && isStrictlyNewerCommit(candidate, bestRun)) {
			bestDecision = supersedeDecision{state: state, supersedingRun: candidate.Name}
			bestRun = candidate
		}
	}
	return bestDecision
}

func normalizedRepoKey(raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	if ref, ok := pullRequestRepoRef(raw); ok {
		switch {
		case strings.EqualFold(ref.Host, "github.com") || ref.Host == "":
			raw = ref.Owner + "/" + ref.Name
		case ref.Owner == "-":
			raw = ref.Host + "/" + ref.Name
		default:
			raw = ref.String()
		}
	}
	return strings.TrimPrefix(strings.ToLower(consumer.SanitizeLabelValue(raw)), "github.com_")
}

func matchingComparisonForPRRun(run *v1alpha1.Run, comparisons []v1alpha1.Comparison) *v1alpha1.Comparison {
	pullRequestNumber := strings.TrimSpace(run.Labels[consumer.LabelPR])
	repoKey := normalizedRepoKey(cmp.Or(run.Labels[consumer.LabelTargetRepo], run.Labels[consumer.LabelRepo], run.Spec.Repo.URL))
	if pullRequestNumber == "" || repoKey == "" {
		return nil
	}
	var matched *v1alpha1.Comparison
	for i := range comparisons {
		comparison := &comparisons[i]
		comparisonPullRequest, comparisonRepo := strings.TrimSpace(comparison.Labels[consumer.LabelPR]), ""
		if comparison.Spec.PullRequest != nil {
			if comparison.Spec.PullRequest.Number > 0 {
				comparisonPullRequest = strconv.Itoa(comparison.Spec.PullRequest.Number)
			}
			comparisonRepo = comparison.Spec.PullRequest.Repository
		}
		comparisonRepo = cmp.Or(comparisonRepo, comparison.Labels[consumer.LabelTargetRepo], comparison.Labels[consumer.LabelRepo])
		if !comparison.DeletionTimestamp.IsZero() || comparisonPullRequest != pullRequestNumber || normalizedRepoKey(comparisonRepo) != repoKey {
			continue
		}
		if matched == nil || comparison.CreationTimestamp.After(matched.CreationTimestamp.Time) ||
			(comparison.CreationTimestamp.Equal(&matched.CreationTimestamp) && comparison.Name > matched.Name) {
			matched = comparison
		}
	}
	return matched
}

func prHeadSupersededDecision(pullRequestNumber, comparisonName, comparisonHeadSHA, candidateRun, runName string) supersedeDecision {
	supersedingRun := ""
	if candidateRun != "" && candidateRun != runName {
		supersedingRun = candidateRun
	}
	target, source := "candidate run "+supersedingRun, ""
	if comparisonHeadSHA != "" {
		target = "head " + consumer.ShortSHA(comparisonHeadSHA)
		source = " (comparison " + comparisonName + ")"
		if supersedingRun != "" {
			source = " (run " + supersedingRun + ")"
		}
	}
	return supersedeDecision{
		state: supersedeDrain, supersedingRun: supersedingRun, reason: v1alpha1.ConditionReasonSupersededByNewerCommit,
		runMessage:  fmt.Sprintf("Superseded by newer PR #%s %s%s", pullRequestNumber, target, source),
		evalMessage: fmt.Sprintf("skipped: superseded by PR #%s %s", pullRequestNumber, target),
	}
}

// selectPRSupersedeDecision drains an active PR candidate Run when its matching
// PR Comparison transitioned to closed/merged or moved to a different head commit.
func selectPRSupersedeDecision(run *v1alpha1.Run, comparisons []v1alpha1.Comparison) supersedeDecision {
	if !isPRCandidateRun(run) || isProtectedByComparison(run, comparisons, false) {
		return supersedeDecision{}
	}
	comparison := matchingComparisonForPRRun(run, comparisons)
	if comparison == nil {
		return supersedeDecision{}
	}
	pullRequestNumber := strings.TrimSpace(run.Labels[consumer.LabelPR])
	if pullRequestState := strings.ToLower(strings.TrimSpace(comparison.Labels[consumer.LabelPRState])); pullRequestState == consumer.StateClosed || pullRequestState == consumer.StateMerged {
		return supersedeDecision{
			state: supersedeDrain, reason: v1alpha1.ConditionReasonPullRequestClosed,
			runMessage:  fmt.Sprintf("PR #%s is %s (comparison %s)", pullRequestNumber, pullRequestState, comparison.Name),
			evalMessage: fmt.Sprintf("skipped: PR #%s is %s", pullRequestNumber, pullRequestState),
		}
	}
	comparisonHeadSHA := ""
	if comparison.Spec.PullRequest != nil {
		comparisonHeadSHA = strings.TrimSpace(comparison.Spec.PullRequest.HeadSHA)
	}
	comparisonHeadSHA = cmp.Or(comparisonHeadSHA, strings.TrimSpace(comparison.Labels[consumer.LabelHeadSHA]))
	runCommit, candidateRun := strings.TrimSpace(pooling.RunCommitSHA(run)), strings.TrimSpace(comparison.Spec.Candidate.Run)
	if comparisonHeadSHA != "" && runCommit != "" {
		if strings.EqualFold(comparisonHeadSHA, runCommit) {
			return supersedeDecision{}
		}
		return prHeadSupersededDecision(pullRequestNumber, comparison.Name, comparisonHeadSHA, candidateRun, run.Name)
	}
	if candidateRun != "" && candidateRun != run.Name {
		role := strings.TrimSpace(run.Labels[LabelRole])
		if comparisonHeadSHA == "" && (role == RoleCandidate || role == RoleCandidateBackfill ||
			slices.ContainsFunc(comparison.Status.Batches, func(batch v1alpha1.ComparisonBatchStatus) bool { return batch.CandidateRun == run.Name })) {
			return supersedeDecision{}
		}
		return prHeadSupersededDecision(pullRequestNumber, comparison.Name, comparisonHeadSHA, candidateRun, run.Name)
	}
	return supersedeDecision{}
}

// evaluateRunSupersession computes the supersession decision for run from
// cluster state. Comparisons are listed for active PR candidate Runs and for
// tracked-branch baseline Runs only after matching newer branch Runs are found;
// meta.IsNoMatchError is tolerated when Comparison CRDs are absent from a
// minimal client scheme.
func (r *RunReconciler) evaluateRunSupersession(ctx context.Context, run *v1alpha1.Run) (supersedeDecision, error) {
	alreadySuperseded := isRunSuperseded(run)
	checkPrebuilds := isTrackedBranchBaselineRun(run) && !hasComparisonOwnerReference(run) && hasActivePrebuildsWithInputHash(run)
	var decision supersedeDecision
	if alreadySuperseded {
		decision.state = supersedeDrain
		if !checkPrebuilds {
			return decision, nil
		}
	}
	if !alreadySuperseded && isPRCandidateRun(run) {
		if r.Client == nil {
			return decision, nil
		}
		var comparisonList v1alpha1.ComparisonList
		if err := r.List(ctx, &comparisonList, client.InNamespace(run.Namespace)); err != nil {
			if meta.IsNoMatchError(err) {
				return decision, nil
			}
			return supersedeDecision{}, fmt.Errorf("listing comparisons for PR supersession check: %w", err)
		}
		return selectPRSupersedeDecision(run, comparisonList.Items), nil
	}
	if !isTrackedBranchBaselineRun(run) || hasComparisonOwnerReference(run) {
		return decision, nil
	}
	var runList v1alpha1.RunList
	if err := r.runClient().List(ctx, &runList, client.InNamespace(run.Namespace), client.MatchingLabels{
		consumer.LabelBranch: run.Labels[consumer.LabelBranch],
	}); err != nil {
		return supersedeDecision{}, fmt.Errorf("listing branch runs for supersession check: %w", err)
	}
	newerBranchRuns := matchingNewerBranchBaselineRuns(run, runList.Items)
	if len(newerBranchRuns) == 0 {
		return decision, nil
	}
	var newerModelRuns []*v1alpha1.Run
	if !alreadySuperseded {
		newerModelRuns = filterRunsByModel(newerBranchRuns, run.Spec.Model)
	}
	if len(newerModelRuns) == 0 && !checkPrebuilds {
		return decision, nil
	}

	var comparisons []v1alpha1.Comparison
	if r.Client != nil {
		var comparisonList v1alpha1.ComparisonList
		if err := r.List(ctx, &comparisonList, client.InNamespace(run.Namespace)); err != nil && !meta.IsNoMatchError(err) {
			return supersedeDecision{}, fmt.Errorf("listing comparisons for supersession check: %w", err)
		}
		comparisons = comparisonList.Items
	}

	if !alreadySuperseded {
		logger := logf.FromContext(ctx)
		decision = selectSupersedeDecision(run, newerModelRuns, comparisons, func(candidate *v1alpha1.Run) *v1alpha1.Manifest {
			manifest, err := r.getOrLoadManifest(ctx, candidate)
			if err != nil {
				logger.V(1).Info("Unable to load manifest for newer branch run during supersession check",
					"run", run.Name, "newerRun", candidate.Name, "error", err)
				return nil
			}
			return manifest
		})
	}
	if checkPrebuilds {
		decision.supersededPrebuilds = selectSupersededPrebuilds(run, newerBranchRuns, comparisons)
	}
	return decision, nil
}

// applySupersededToRunStatus transitions only Pending evals to Skipped so
// already-Running evals finish normally and retain their scored observations.
// Supersession is recorded via ConditionTypeSuperseded rather than a Failed
// phase so pooling, HeadTopUpRunner, and branch-head reporting do not treat a
// drained Run (even with zero scored samples) as a failure.
func applySupersededToRunStatus(status *v1alpha1.RunStatus, generation int64, decision supersedeDecision, now metav1.Time) {
	reason := cmp.Or(decision.reason, v1alpha1.ConditionReasonSupersededByNewerCommit)
	defaultRunMessage, defaultEvalMessage := "Superseded by newer branch baseline run", "skipped: superseded by newer branch baseline run"
	if decision.supersedingRun != "" {
		defaultRunMessage = fmt.Sprintf("Superseded by newer branch baseline run %s", decision.supersedingRun)
		defaultEvalMessage = fmt.Sprintf("skipped: superseded by %s", decision.supersedingRun)
	} else if existing := meta.FindStatusCondition(status.Conditions, v1alpha1.ConditionTypeSuperseded); existing != nil && existing.Status == metav1.ConditionTrue && existing.Message != "" {
		defaultEvalMessage = "skipped: " + existing.Message
	}
	runMessage, evalMessage := cmp.Or(decision.runMessage, defaultRunMessage), cmp.Or(decision.evalMessage, defaultEvalMessage)
	for i := range status.Evals {
		if status.Evals[i].Phase != v1alpha1.EvalPhasePending {
			continue
		}
		finishedAt := now
		status.Evals[i].Phase = v1alpha1.EvalPhaseSkipped
		status.Evals[i].FinishedAt = &finishedAt
		status.Evals[i].Message = evalMessage
	}
	if !meta.IsStatusConditionTrue(status.Conditions, v1alpha1.ConditionTypeSuperseded) {
		meta.SetStatusCondition(&status.Conditions, metav1.Condition{
			Type:               v1alpha1.ConditionTypeSuperseded,
			Status:             metav1.ConditionTrue,
			Reason:             reason,
			Message:            runMessage,
			ObservedGeneration: generation,
		})
		status.Message = runMessage
	}
	if len(status.Evals) > 0 {
		status.Summary = ComputeRunSummary(status.Evals)
	}
}
