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
	"fmt"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

func isPullRequestRun(run *v1alpha1.Run) bool {
	return run != nil && run.DeletionTimestamp.IsZero() && run.Labels[consumer.LabelPR] != ""
}

func isBranchBaselineRun(run *v1alpha1.Run) bool {
	return run != nil && run.DeletionTimestamp.IsZero() && run.Labels[consumer.LabelBranch] != "" && run.Labels[consumer.LabelPR] == ""
}

func resourcesRequireDinD(resources []v1alpha1.ManifestResource) bool {
	return resourcesRequire(resources, v1alpha1.ResourceTypeDocker) || resourcesRequire(resources, v1alpha1.ResourceTypeKindCluster)
}

func hasPendingKindEval(evals []v1alpha1.EvalStatus, plan *evalSetPlan) bool {
	if plan == nil {
		return false
	}
	for _, eval := range evals {
		if eval.Phase != v1alpha1.EvalPhasePending {
			continue
		}
		if evalSetName, pooled := plan.pooledTaskSetByTaskID[eval.ID]; pooled && evalSetRequiresDinD(plan.taskSetsByName[evalSetName]) {
			return true
		}
		if taskRequiresDinD(plan.manifestTasksByID[eval.ID]) {
			return true
		}
	}
	return false
}

func hasActiveDinDWarmSandbox(pools []v1alpha1.EvalSetPoolStatus, plan *evalSetPlan) bool {
	if plan == nil {
		return false
	}
	for _, pool := range pools {
		if !evalSetRequiresDinD(plan.taskSetsByName[pool.Name]) {
			continue
		}
		for _, sandbox := range pool.Sandboxes {
			if sandbox.State != v1alpha1.EvalSetSandboxStateDeleting && sandbox.State != v1alpha1.EvalSetSandboxStateUnhealthy {
				return true
			}
		}
	}
	return false
}

func (r *RunReconciler) pendingDinDPrebuildCount(run *v1alpha1.Run, manifest *v1alpha1.Manifest) int {
	if run == nil || manifest == nil || len(run.Status.Prebuilds) == 0 {
		return 0
	}
	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	needed := 0
	for _, prebuild := range run.Status.Prebuilds {
		if prebuild.Phase != v1alpha1.PrebuildPhasePending {
			continue
		}
		spec, isSynthetic, err := r.resolvePrebuildSpec(run, manifest, prebuild.Name)
		if err != nil {
			continue
		}
		if !isSynthetic {
			requiredImagePrebuild := prebuildRequiredImagePrebuild(manifest.Prebuilds[prebuild.Name], manifest)
			if requiredImagePrebuild != "" && prebuildPhases[requiredImagePrebuild] != v1alpha1.PrebuildPhaseCompleted {
				continue
			}
		}
		if resourcesRequireDinD(spec.Resources) {
			needed++
		}
	}
	return needed
}

func (r *RunReconciler) pendingKindEvalDemand(run *v1alpha1.Run, plan *evalSetPlan, availableSlots int) int {
	if run == nil || plan == nil || availableSlots <= 0 {
		return 0
	}
	allocations := r.planSlotAllocations(run, plan, availableSlots, availableSlots)
	needed := 0
	for _, evalSetName := range allocations.taskSetBootOrder {
		if evalSetRequiresDinD(plan.taskSetsByName[evalSetName]) {
			needed++
		}
	}
	if allocations.standaloneSlots > 0 {
		prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
		readyStandalone := 0
		for _, eval := range run.Status.Evals {
			if eval.Phase != v1alpha1.EvalPhasePending || plan.isPooledTask(eval.ID) || !isTaskPrebuildReady(eval.ID, "", plan, prebuildPhases) {
				continue
			}
			readyStandalone++
			if taskRequiresDinD(plan.manifestTasksByID[eval.ID]) {
				needed++
			}
			if readyStandalone >= allocations.standaloneSlots {
				break
			}
		}
	}
	return needed
}

// pendingKindSlotsNeeded computes how many additional DinD/kind sandbox slots an
// initialized Run can immediately claim across ready prebuilds, pooled evalSets,
// and standalone evals, respecting per-Run maxParallelEvals and prebuild gating.
func (r *RunReconciler) pendingKindSlotsNeeded(run *v1alpha1.Run, manifest *v1alpha1.Manifest) int {
	if run == nil || manifest == nil {
		return 0
	}
	plan := buildEvalSetPlan(manifest)
	runningStandalone := 0
	for _, eval := range run.Status.Evals {
		if eval.Phase == v1alpha1.EvalPhaseRunning && !plan.isPooledTask(eval.ID) {
			runningStandalone++
		}
	}
	availableSlots := r.maxParallelEvals() - runningStandalone - evalSetPoolsFromStatus(run.Status.EvalSetPools).activeSandboxCount()
	return r.pendingDinDPrebuildCount(run, manifest) + r.pendingKindEvalDemand(run, plan, availableSlots)
}

func (r *RunReconciler) runHasDinDWork(run *v1alpha1.Run, manifest *v1alpha1.Manifest, plan *evalSetPlan) bool {
	return hasPendingKindEval(run.Status.Evals, plan) || r.pendingDinDPrebuildCount(run, manifest) > 0 || hasActiveDinDWarmSandbox(run.Status.EvalSetPools, plan)
}

// prPendingKindDemand returns the number of additional DinD/kind sandbox slots
// currently needed by active pull request Runs in run's namespace, capped at
// maxKindSandboxes. It returns 0 for non-baseline Runs or when no PR Run is
// waiting for kind capacity.
func (r *RunReconciler) prPendingKindDemand(ctx context.Context, run *v1alpha1.Run, maxKindSandboxes int) (int, error) {
	if maxKindSandboxes <= 0 || !isBranchBaselineRun(run) {
		return 0, nil
	}
	var runList v1alpha1.RunList
	if err := r.runClient().List(ctx, &runList, client.InNamespace(run.Namespace), client.HasLabels{consumer.LabelPR}); err != nil {
		return 0, fmt.Errorf("listing PR runs for kind slot priority: %w", err)
	}
	logger := log.FromContext(ctx)
	total := 0
	for i := range runList.Items {
		other := &runList.Items[i]
		if !isPullRequestRun(other) || other.Name == run.Name || other.Spec.Model == "" || other.Status.Phase != v1alpha1.RunPhaseRunning {
			continue
		}
		if isRunSuperseded(other) || r.isExecutionDeadlineExceeded(other.Status.ExecutionDeadline) {
			continue
		}
		otherManifest, err := r.getOrLoadManifest(ctx, other)
		if err != nil {
			logger.V(1).Info("Skipping PR run in kind slot priority check; manifest unavailable", "prRun", other.Name, "error", err)
			continue
		}
		if total += r.pendingKindSlotsNeeded(other, otherManifest); total >= maxKindSandboxes {
			return maxKindSandboxes, nil
		}
	}
	return total, nil
}
