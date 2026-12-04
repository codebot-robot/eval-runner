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
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/go-logr/logr"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

// ReconcileConfiguredRepoRegistries ensures that each configured repository in cfg
// has its own isolated registry PVC, Deployment, and Service in the service portals
// namespace when RegistryServicePortalEnabled is true.
func ReconcileConfiguredRepoRegistries(
	ctx context.Context,
	kubeClient client.Client,
	cfg ClusterConfig,
	proxyImage string,
	logger logr.Logger,
) error {
	if kubeClient == nil || !cfg.ServicePortal.RegistryServicePortalEnabled {
		return nil
	}
	namespace := cfg.ServicePortal.EffectiveServicePortalsNamespace()
	seen := make(map[string]struct{}, len(cfg.Repositories))
	var errs []error
	for _, repo := range cfg.Repositories {
		repoKey := registryportal.RepoKeyForRepoRef(repo.Ref)
		if repoKey == "" {
			continue
		}
		if _, alreadyReconciled := seen[repoKey]; alreadyReconciled {
			continue
		}
		seen[repoKey] = struct{}{}
		if err := registryportal.ReconcileRepoRegistry(ctx, kubeClient, repoKey, namespace, proxyImage, logger); err != nil {
			errs = append(errs, fmt.Errorf("repo %q: %w", repo.Name, err))
		}
	}
	return errors.Join(errs...)
}

func (r *RunReconciler) effectiveRegistryProxyImage() string {
	if trimmed := strings.TrimSpace(r.RegistryProxyImage); trimmed != "" {
		return trimmed
	}
	return registryportal.DefaultProxyImage
}

// ensureRepoRegistry idempotently ensures that run's target repository has its own
// isolated OCI registry PVC, Deployment, and Service when RegistryServicePortalEnabled is true.
func (r *RunReconciler) ensureRepoRegistry(ctx context.Context, run *v1alpha1.Run) error {
	if r.Client == nil || run == nil {
		return nil
	}
	r.cfgMu.RLock()
	enabled := r.Config.ServicePortal.RegistryServicePortalEnabled
	namespace := r.Config.ServicePortal.EffectiveServicePortalsNamespace()
	r.cfgMu.RUnlock()
	if !enabled {
		return nil
	}
	repoKey := buildkitcache.RepoKey(run)
	if repoKey == "" {
		return nil
	}
	return registryportal.ReconcileRepoRegistry(
		ctx,
		r.Client,
		repoKey,
		namespace,
		r.effectiveRegistryProxyImage(),
		log.FromContext(ctx),
	)
}
