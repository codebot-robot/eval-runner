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
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// defaultCandidateBackfillMaxEvals caps evals per backfill Run so spare capacity is consumed in bounded waves.
const defaultCandidateBackfillMaxEvals = 8

// reconcileCandidateOnlyBackfill schedules one bounded backfill Run at a time for eligible
// candidate-only evals that were not executed on a completed open PR Comparison's candidate Run.
func (r *ComparisonReconciler) reconcileCandidateOnlyBackfill(
	ctx context.Context, comparison *v1alpha1.Comparison, baselineRun, candidateRun *v1alpha1.Run,
) error {
	if r.ArtifactSink == nil || comparison == nil || !comparison.DeletionTimestamp.IsZero() || comparison.Spec.PullRequest == nil {
		return nil
	}
	if state := strings.ToLower(strings.TrimSpace(comparison.Labels[consumer.LabelPRState])); state == consumer.StateClosed || state == consumer.StateMerged {
		return nil
	}
	for _, target := range []struct {
		slot **v1alpha1.Run
		name string
	}{{&baselineRun, comparison.EffectiveBaselineRun()}, {&candidateRun, comparison.Spec.Candidate.Run}} {
		if *target.slot == nil {
			var fetched v1alpha1.Run
			if err := r.runClient().Get(ctx, types.NamespacedName{Namespace: comparison.Namespace, Name: target.name}, &fetched); err != nil {
				if apierrors.IsNotFound(err) {
					return nil
				}
				return fmt.Errorf("failed to get run %s for backfill: %w", target.name, err)
			}
			*target.slot = &fetched
		}
	}
	if candidateRun.Status.Phase != v1alpha1.RunPhaseCompleted || strings.TrimSpace(candidateRun.Spec.Model) == "" ||
		isRunSuperseded(candidateRun) || hasFailedDiscoveryOrPrebuild(candidateRun) ||
		meta.IsStatusConditionFalse(baselineRun.Status.Conditions, v1alpha1.ConditionTypeDiscovered) {
		return nil
	}
	headSHA, pullRequestNumber := strings.TrimSpace(pooling.RunCommitSHA(candidateRun)), strings.TrimSpace(comparison.Labels[LabelPR])
	if pullRequestNumber == "" && comparison.Spec.PullRequest.Number > 0 {
		pullRequestNumber = strconv.Itoa(comparison.Spec.PullRequest.Number)
	}
	if headSHA == "" || pullRequestNumber == "" || (comparison.Spec.PullRequest.HeadSHA != "" && !strings.EqualFold(comparison.Spec.PullRequest.HeadSHA, headSHA)) {
		return nil
	}
	candidateManifest, candidateErr := r.loadManifest(ctx, candidateRun, nil)
	baselineManifest, baselineErr := r.loadManifest(ctx, baselineRun, nil)
	if candidateErr != nil || baselineErr != nil || candidateManifest == nil || baselineManifest == nil {
		if err := errors.Join(candidateErr, baselineErr); err != nil {
			log.FromContext(ctx).V(1).Info("skipping candidate backfill: failed loading manifests", "comparison", comparison.Name, "error", err)
		}
		return nil
	}
	covered := make(map[string]struct{})
	markExecutedEvals(covered, candidateRun)
	remaining := unrunCandidateOnlyEvals(comparison, baselineManifest, candidateManifest, covered)
	if len(remaining) == 0 {
		return nil
	}

	var runList v1alpha1.RunList
	if err := r.runClient().List(ctx, &runList, client.InNamespace(comparison.Namespace), client.MatchingLabels{LabelPR: pullRequestNumber}); err != nil {
		return fmt.Errorf("failed listing runs for PR #%s candidate backfill: %w", pullRequestNumber, err)
	}
	backfillCount, existingNames := 0, make(map[string]bool, len(runList.Items))
	for i := range runList.Items {
		run := &runList.Items[i]
		existingNames[run.Name] = true
		if run.DeletionTimestamp != nil || run.Spec.Model != candidateRun.Spec.Model || !strings.EqualFold(strings.TrimSpace(pooling.RunCommitSHA(run)), headSHA) {
			continue
		}
		isTerminal := run.Status.Phase == v1alpha1.RunPhaseCompleted || run.Status.Phase == v1alpha1.RunPhaseFailed
		isBackfill := run.Labels[LabelRole] == RoleCandidateBackfill
		if isBackfill {
			backfillCount++
			hasCompleted := slices.ContainsFunc(run.Status.Evals, func(status v1alpha1.EvalStatus) bool { return status.Phase == v1alpha1.EvalPhaseCompleted })
			if !isTerminal || hasFailedDiscoveryOrPrebuild(run) || (run.Status.Phase == v1alpha1.RunPhaseFailed && !hasCompleted) {
				return nil
			}
		}
		if isBackfill || !isTerminal {
			for _, id := range run.Spec.Evals {
				covered[id] = struct{}{}
			}
		}
		markExecutedEvals(covered, run)
	}
	remaining = slices.DeleteFunc(remaining, func(id string) bool { _, ok := covered[id]; return ok })
	if len(remaining) == 0 {
		return nil
	}
	remaining = remaining[:min(len(remaining), defaultCandidateBackfillMaxEvals)]

	shortSHA, runName := strings.ToLower(headSHA[:min(len(headSHA), 7)]), ""
	for wave := backfillCount + 1; ; wave++ {
		suffix := fmt.Sprintf("-bf-%s-%d", shortSHA, wave)
		if candidateName := strings.TrimRight(comparison.Name[:min(len(comparison.Name), 63-len(suffix))], "-") + suffix; !existingNames[candidateName] {
			runName = candidateName
			break
		}
	}
	spec := candidateRun.Spec.DeepCopy()
	spec.Evals, spec.EvalSubset = remaining, nil
	labels := map[string]string{LabelComparison: comparison.Name, LabelRole: RoleCandidateBackfill, LabelPR: pullRequestNumber, LabelHeadSHA: headSHA}
	if repo := candidateRun.Labels[LabelRepo]; repo != "" {
		labels[LabelRepo] = repo
	}
	if targetRepo := candidateRun.Labels[LabelTargetRepo]; targetRepo != "" {
		labels[LabelTargetRepo] = targetRepo
	} else if comparison.Spec.PullRequest.Repository != "" {
		labels[LabelTargetRepo] = consumer.SanitizeLabelValue(comparison.Spec.PullRequest.Repository)
	}
	backfillRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: runName, Namespace: comparison.Namespace, Labels: labels,
			OwnerReferences: []metav1.OwnerReference{{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Comparison", Name: comparison.Name, UID: comparison.UID, Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true)}},
		},
		Spec: *spec,
	}
	if err := r.runClient().Create(ctx, backfillRun); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("failed creating candidate backfill run %q: %w", runName, err)
	}
	log.FromContext(ctx).Info("created candidate-only backfill run", "comparison", comparison.Name, "run", runName, "pr", pullRequestNumber, "headSHA", headSHA, "evals", len(remaining))
	return nil
}

// unrunCandidateOnlyEvals returns eligible eval IDs present in candidateManifest, absent from
// baselineManifest, allowed by comparison.Spec.Evals when set, and not already in covered.
func unrunCandidateOnlyEvals(comparison *v1alpha1.Comparison, baselineManifest, candidateManifest *v1alpha1.Manifest, covered map[string]struct{}) []string {
	baselineIDs := make(map[string]struct{}, len(baselineManifest.Evals))
	for _, eval := range baselineManifest.Evals {
		baselineIDs[eval.ID] = struct{}{}
	}
	var unrun []string
	for _, eval := range candidateManifest.Evals {
		if eval.ID == "" || discovery.ValidateEvalAgent(eval) != nil ||
			(len(eval.Resources) > 0 && (!isSandboxTask(eval) || validateTaskTimeoutSeconds(eval) != nil || discovery.ValidateEvalResources(eval) != nil)) {
			continue
		}
		if _, inBaseline := baselineIDs[eval.ID]; inBaseline || (len(comparison.Spec.Evals) > 0 && !slices.Contains(comparison.Spec.Evals, eval.ID)) {
			continue
		}
		if _, alreadyCovered := covered[eval.ID]; !alreadyCovered && !slices.Contains(unrun, eval.ID) {
			unrun = append(unrun, eval.ID)
		}
	}
	return unrun
}

func hasFailedDiscoveryOrPrebuild(run *v1alpha1.Run) bool {
	return meta.IsStatusConditionFalse(run.Status.Conditions, v1alpha1.ConditionTypeDiscovered) ||
		slices.ContainsFunc(run.Status.Prebuilds, func(prebuild v1alpha1.PrebuildStatus) bool { return prebuild.Phase == v1alpha1.PrebuildPhaseFailed })
}

func markExecutedEvals(covered map[string]struct{}, run *v1alpha1.Run) {
	for _, evalStatus := range run.Status.Evals {
		if evalStatus.ID != "" && evalStatus.Phase != v1alpha1.EvalPhaseSkipped {
			covered[evalStatus.ID] = struct{}{}
		}
	}
}
