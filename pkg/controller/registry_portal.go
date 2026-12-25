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
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"sigs.k8s.io/controller-runtime/pkg/log"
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
