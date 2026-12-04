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
	namespace    string
	repoKey      string
	sidecarImage string
}

func taskNeedsRegistry(manifestTask *v1alpha1.ManifestTask) bool {
	if manifestTask == nil {
		return false
	}
	return strings.TrimSpace(manifestTask.Prebuild) != "" || taskRequiresKindCluster(*manifestTask)
}

func taskSetNeedsRegistry(plan *taskSetPlan, taskSet v1alpha1.ManifestTaskSet) bool {
	if taskSetRequiresKindCluster(taskSet) {
		return true
	}
	if plan == nil {
		return false
	}
	for _, task := range plan.manifestTasksByID {
		if task.TaskSet == taskSet.Name && strings.TrimSpace(task.Prebuild) != "" {
			return true
		}
	}
	return false
}

func (r *RunReconciler) effectiveRegistrySidecarImage() string {
	if trimmed := strings.TrimSpace(r.RegistrySidecarImage); trimmed != "" {
		return trimmed
	}
	return registryportal.DefaultSidecarImage
}

func (r *RunReconciler) resetReadyRepoRegistries() {
	r.readyRepoRegistriesMu.Lock()
	defer r.readyRepoRegistriesMu.Unlock()
	r.readyRepoRegistries = nil
}

// ensureRepoRegistry lazily reconciles run's isolated OCI registry PVC, Deployment,
// and Service when RegistryServicePortalEnabled is true, caching ready state in memory
// by (namespace, repoKey, sidecarImage) to avoid repeated uncached API lookups per task.
// Returns (false, nil) while a newly created or updating registry Deployment is not yet ready.
func (r *RunReconciler) ensureRepoRegistry(ctx context.Context, run *v1alpha1.Run) (bool, error) {
	if r.Client == nil || run == nil {
		return true, nil
	}
	r.cfgMu.RLock()
	enabled := r.Config.ServicePortal.RegistryServicePortalEnabled
	namespace := r.Config.ServicePortal.EffectiveServicePortalsNamespace()
	r.cfgMu.RUnlock()
	if !enabled {
		return true, nil
	}
	repoKey := buildkitcache.RepoKey(run)
	if repoKey == "" {
		return true, nil
	}
	sidecarImage := r.effectiveRegistrySidecarImage()
	cacheKey := repoRegistryCacheKey{
		namespace:    namespace,
		repoKey:      repoKey,
		sidecarImage: sidecarImage,
	}

	r.readyRepoRegistriesMu.Lock()
	_, cachedReady := r.readyRepoRegistries[cacheKey]
	r.readyRepoRegistriesMu.Unlock()
	if cachedReady {
		return true, nil
	}

	logger := log.FromContext(ctx)
	ready, err := registryportal.ReconcileRepoRegistry(ctx, r.Client, repoKey, namespace, sidecarImage, logger)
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
