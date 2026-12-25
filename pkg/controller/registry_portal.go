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
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
)

type repoRegistryCacheKey struct {
	namespace   string
	repoKey     string
	storageSize string
}

func taskNeedsRegistry(manifestTask *v1alpha1.ManifestEval) bool {
	if manifestTask == nil {
		return false
	}
	return strings.TrimSpace(manifestTask.Prebuild) != "" ||
		resourcesRequire(manifestTask.Resources, v1alpha1.ResourceTypeDocker) ||
		taskRequiresKindCluster(*manifestTask)
}

func evalNeedsInClusterRepoRegistry(manifestEval *v1alpha1.ManifestEval, hasManifestImages bool, isInClusterImageRegistry bool) bool {
	if taskNeedsRegistry(manifestEval) {
		return true
	}
	return isInClusterImageRegistry && hasManifestImages
}

func evalSetNeedsRegistry(plan *evalSetPlan, taskSet v1alpha1.ManifestEvalSet) bool {
	if strings.TrimSpace(taskSet.Prebuild) != "" ||
		resourcesRequire(taskSet.Resources, v1alpha1.ResourceTypeDocker) ||
		evalSetRequiresKindCluster(taskSet) {
		return true
	}
	if plan == nil {
		return false
	}
	for _, task := range plan.manifestTasksByID {
		if task.EvalSet == taskSet.Name && strings.TrimSpace(task.Prebuild) != "" {
			return true
		}
	}
	return false
}

func evalSetNeedsInClusterRepoRegistry(plan *evalSetPlan, evalSet v1alpha1.ManifestEvalSet, isInClusterImageRegistry bool) bool {
	if evalSetNeedsRegistry(plan, evalSet) {
		return true
	}
	if !isInClusterImageRegistry || plan == nil {
		return false
	}
	return evalSetHasDeclaredImages(plan, evalSet)
}

func (r *RunReconciler) resetReadyRepoRegistries() {
	r.readyRepoRegistriesMu.Lock()
	defer r.readyRepoRegistriesMu.Unlock()
	r.readyRepoRegistries = nil
}

func (r *RunReconciler) evictReadyRepoRegistry(namespace, repoKey string) {
	effectiveNamespace, normalizedRepoKey := registryportal.EffectiveNamespace(namespace), strings.TrimSpace(repoKey)
	r.readyRepoRegistriesMu.Lock()
	defer r.readyRepoRegistriesMu.Unlock()
	for key := range r.readyRepoRegistries {
		if key.namespace == effectiveNamespace && key.repoKey == normalizedRepoKey {
			delete(r.readyRepoRegistries, key)
		}
	}
}

func (r *RunReconciler) getRegistryGCRearmChannel() <-chan struct{} {
	r.cfgMu.Lock()
	defer r.cfgMu.Unlock()
	if r.registryGCRearmChannel == nil {
		r.registryGCRearmChannel = make(chan struct{}, 1)
	}
	return r.registryGCRearmChannel
}

func (r *RunReconciler) registryGCSettings() (bool, time.Duration, string) {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	portal := r.Config.ServicePortal
	return portal.RegistryServicePortalEnabled, portal.RegistryServicePortalGCInterval, portal.EffectiveServicePortalsNamespace()
}

// RegistryGCRunnable periodically prunes stale image tags and triggers Recreate GC rollouts
// for idle per-repository OCI registries on the elected controller leader.
type RegistryGCRunnable struct {
	Reconciler    *RunReconciler
	PruneOptions  registryportal.PruneOptions
	PruneRegistry func(ctx context.Context, registryURL string, options registryportal.PruneOptions) (registryportal.PruneSummary, error)
}

var _ manager.LeaderElectionRunnable = (*RegistryGCRunnable)(nil)

func (*RegistryGCRunnable) NeedLeaderElection() bool { return true }

func (g *RegistryGCRunnable) Start(ctx context.Context) error {
	if g == nil || g.Reconciler == nil {
		return nil
	}
	rearmChannel := g.Reconciler.getRegistryGCRearmChannel()
	var ticker *time.Ticker
	var tickerChannel <-chan time.Time
	resetTicker := func() {
		if ticker != nil {
			ticker.Stop()
			ticker, tickerChannel = nil, nil
		}
		if enabled, interval, _ := g.Reconciler.registryGCSettings(); enabled && interval > 0 {
			ticker = time.NewTicker(interval)
			tickerChannel = ticker.C
		}
	}
	defer func() {
		if ticker != nil {
			ticker.Stop()
		}
	}()
	resetTicker()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-rearmChannel:
			resetTicker()
		case <-tickerChannel:
			if err := g.RunOnce(ctx); err != nil && ctx.Err() == nil {
				log.FromContext(ctx).Error(err, "periodic per-repository registry GC pass failed")
			}
		}
	}
}

// RunOnce executes a single idle per-repository registry pruning and GC rollout pass.
func (g *RegistryGCRunnable) RunOnce(ctx context.Context) error {
	if g == nil || g.Reconciler == nil || g.Reconciler.Client == nil {
		return nil
	}
	enabled, interval, namespace := g.Reconciler.registryGCSettings()
	if !enabled || interval <= 0 {
		return nil
	}
	var deployments appsv1.DeploymentList
	if err := g.Reconciler.Client.List(ctx, &deployments, client.InNamespace(namespace), client.MatchingLabels{
		registryportal.ComponentLabelKey: registryportal.ComponentLabelValue,
		registryportal.ManagedByLabelKey: registryportal.ManagedByLabelValue,
	}); err != nil {
		return fmt.Errorf("listing per-repository registry deployments: %w", err)
	}
	if len(deployments.Items) == 0 {
		return nil
	}
	activeRepos, err := g.listActiveRegistryRepos(ctx)
	if err != nil {
		return err
	}

	logger := log.FromContext(ctx)
	pruneRegistry := g.PruneRegistry
	if pruneRegistry == nil {
		pruneRegistry = registryportal.PruneRegistry
	}
	pruneOptions := g.PruneOptions
	if pruneOptions.KeepRecent == 0 && pruneOptions.MaxAge == 0 {
		pruneOptions.KeepRecent, pruneOptions.MaxAge = DefaultRegistryServicePortalPruneKeepRecent, DefaultRegistryServicePortalPruneMaxAge
	}
	if pruneOptions.Now == nil {
		pruneOptions.Now = g.Reconciler.now
	}
	if pruneOptions.Logger.GetSink() == nil {
		pruneOptions.Logger = logger
	}

	var errs []error
	for i := range deployments.Items {
		deployment := &deployments.Items[i]
		repoKey := cmp.Or(
			strings.TrimSpace(deployment.Annotations[registryportal.RepoKeyAnnotation]),
			strings.TrimSpace(deployment.Spec.Template.Annotations[registryportal.RepoKeyAnnotation]),
		)
		backendURL := registryportal.BackendURL(repoKey, namespace)
		if !deployment.DeletionTimestamp.IsZero() || backendURL == "" {
			continue
		}
		if _, active := activeRepos[repoKey]; active {
			logger.V(1).Info("skipping registry GC while repository has active Runs", "namespace", namespace, "name", deployment.Name, "repoKey", repoKey)
			continue
		}
		summary, pruneErr := pruneRegistry(ctx, backendURL, pruneOptions)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		fields := []any{
			"namespace", namespace, "name", deployment.Name, "repoKey", repoKey,
			"repositoriesScanned", summary.RepositoriesScanned, "tagsScanned", summary.TagsScanned,
			"manifestsDeleted", summary.ManifestsDeleted, "skipped", summary.Skipped, "errors", summary.Errors,
		}
		if pruneErr != nil {
			logger.Error(pruneErr, "idle registry prune encountered errors", fields...)
			errs = append(errs, fmt.Errorf("pruning registry %s (%s): %w", deployment.Name, repoKey, pruneErr))
		} else {
			logger.Info("pruned idle per-repository registry", fields...)
		}
		// Re-check active Runs right before triggering a Recreate rollout so a Run started during pruning is not interrupted.
		refreshedActiveRepos, listErr := g.listActiveRegistryRepos(ctx)
		if listErr != nil {
			errs = append(errs, listErr)
			continue
		}
		activeRepos = refreshedActiveRepos
		if _, active := activeRepos[repoKey]; active {
			logger.V(1).Info("skipping registry GC rollout because repository became active during prune", "namespace", namespace, "name", deployment.Name, "repoKey", repoKey)
			continue
		}
		patch := client.MergeFrom(deployment.DeepCopy())
		if deployment.Spec.Template.Annotations == nil {
			deployment.Spec.Template.Annotations = make(map[string]string)
		}
		deployment.Spec.Template.Annotations[registryportal.LastGCAtAnnotation] = g.Reconciler.now().UTC().Format(time.RFC3339)
		if patchErr := g.Reconciler.Client.Patch(ctx, deployment, patch); patchErr != nil {
			errs = append(errs, fmt.Errorf("patching GC rollout annotation on %s/%s: %w", namespace, deployment.Name, patchErr))
			continue
		}
		g.Reconciler.evictReadyRepoRegistry(namespace, repoKey)
	}
	return errors.Join(errs...)
}

func (g *RegistryGCRunnable) listActiveRegistryRepos(ctx context.Context) (map[string]struct{}, error) {
	var runs v1alpha1.RunList
	if err := g.Reconciler.uncachedRunReader().List(ctx, &runs, client.InNamespace(g.Reconciler.controllerNamespace())); err != nil {
		return nil, fmt.Errorf("listing runs for registry GC: %w", err)
	}
	activeRepos := make(map[string]struct{})
	for i := range runs.Items {
		run := &runs.Items[i]
		if run.Status.Phase == v1alpha1.RunPhaseCompleted || run.Status.Phase == v1alpha1.RunPhaseFailed ||
			(run.Status.Phase == v1alpha1.RunPhaseDiscovered && strings.TrimSpace(run.Spec.Model) == "") {
			continue
		}
		if repoKey := buildkitcache.RepoKey(run); repoKey != "" {
			activeRepos[repoKey] = struct{}{}
		}
	}
	return activeRepos, nil
}

// ensureRepoRegistry lazily reconciles run's isolated OCI registry PVC, Deployment,
// and Service when RegistryServicePortalEnabled is true, caching ready state in memory
// by (namespace, repoKey, storageSize) to avoid repeated uncached API lookups per task.
// Returns (false, nil) while a newly created or updating registry Deployment is not yet ready.
func (r *RunReconciler) ensureRepoRegistry(ctx context.Context, run *v1alpha1.Run) (bool, error) {
	if r.Client == nil || run == nil {
		return true, nil
	}
	r.cfgMu.RLock()
	enabled := r.Config.ServicePortal.RegistryServicePortalEnabled
	namespace := r.Config.ServicePortal.EffectiveServicePortalsNamespace()
	storageSize := r.Config.ServicePortal.EffectiveRegistryServicePortalStorageSize()
	r.cfgMu.RUnlock()
	if !enabled {
		return true, nil
	}
	repoKey := buildkitcache.RepoKey(run)
	if repoKey == "" {
		return true, nil
	}
	cacheKey := repoRegistryCacheKey{
		namespace:   namespace,
		repoKey:     repoKey,
		storageSize: storageSize,
	}

	r.readyRepoRegistriesMu.Lock()
	_, cachedReady := r.readyRepoRegistries[cacheKey]
	r.readyRepoRegistriesMu.Unlock()
	if cachedReady {
		return true, nil
	}

	logger := log.FromContext(ctx)
	ready, err := registryportal.ReconcileRepoRegistry(ctx, r.Client, repoKey, namespace, storageSize, logger)
	if err != nil {
		return false, err
	}
	if !ready {
		logger.V(1).Info("waiting for per-repository registry Deployment to become ready",
			"namespace", namespace,
			"name", registryportal.ServiceName(repoKey),
			"repoKey", repoKey,
		)
		return false, nil
	}

	r.readyRepoRegistriesMu.Lock()
	if r.readyRepoRegistries == nil {
		r.readyRepoRegistries = make(map[repoRegistryCacheKey]struct{})
	}
	r.readyRepoRegistries[cacheKey] = struct{}{}
	r.readyRepoRegistriesMu.Unlock()
	return true, nil
}
