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

package registryportal

import (
	"context"
	"fmt"
	"maps"
	"reflect"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ReconcileRepoRegistry idempotently ensures that the PVC, Deployment, and Service
// for repoKey's isolated OCI registry exist and match the desired configuration in namespace.
func ReconcileRepoRegistry(
	ctx context.Context,
	kubeClient client.Client,
	repoKey string,
	namespace string,
	proxyImage string,
	logger logr.Logger,
) error {
	if kubeClient == nil {
		return nil
	}
	serviceName := ServiceName(repoKey)
	if serviceName == "" {
		return fmt.Errorf("cannot reconcile registry service portal: empty repository key")
	}
	effectiveNamespace := EffectiveNamespace(namespace)
	key := types.NamespacedName{Namespace: effectiveNamespace, Name: serviceName}

	if err := ensurePVC(ctx, kubeClient, key, RenderPVC(repoKey, effectiveNamespace), logger); err != nil {
		return fmt.Errorf("failed to reconcile registry PVC %s: %w", key, err)
	}
	if err := ensureDeployment(ctx, kubeClient, key, RenderDeployment(repoKey, effectiveNamespace, proxyImage), logger); err != nil {
		return fmt.Errorf("failed to reconcile registry Deployment %s: %w", key, err)
	}
	if err := ensureService(ctx, kubeClient, key, RenderService(repoKey, effectiveNamespace), logger); err != nil {
		return fmt.Errorf("failed to reconcile registry Service %s: %w", key, err)
	}
	return nil
}

func ensurePVC(
	ctx context.Context,
	kubeClient client.Client,
	key types.NamespacedName,
	desired *corev1.PersistentVolumeClaim,
	logger logr.Logger,
) error {
	var existing corev1.PersistentVolumeClaim
	err := kubeClient.Get(ctx, key, &existing)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	if createErr := kubeClient.Create(ctx, desired); createErr != nil {
		if apierrors.IsAlreadyExists(createErr) {
			return nil
		}
		return createErr
	}
	logger.Info("created per-repository registry PVC", "namespace", key.Namespace, "name", key.Name)
	return nil
}

func ensureDeployment(
	ctx context.Context,
	kubeClient client.Client,
	key types.NamespacedName,
	desired *appsv1.Deployment,
	logger logr.Logger,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var existing appsv1.Deployment
		err := kubeClient.Get(ctx, key, &existing)
		if apierrors.IsNotFound(err) {
			if createErr := kubeClient.Create(ctx, desired.DeepCopy()); createErr != nil {
				if !apierrors.IsAlreadyExists(createErr) {
					return createErr
				}
				if getErr := kubeClient.Get(ctx, key, &existing); getErr != nil {
					return getErr
				}
			} else {
				logger.Info("created per-repository registry Deployment", "namespace", key.Namespace, "name", key.Name)
				return nil
			}
		} else if err != nil {
			return err
		}

		if deploymentMatchesDesired(&existing, desired) {
			return nil
		}

		existing.Labels = mergeMaps(existing.Labels, desired.Labels)
		existing.Annotations = mergeMaps(existing.Annotations, desired.Annotations)
		existing.Spec.Replicas = desired.Spec.Replicas
		existing.Spec.Strategy = desired.Spec.Strategy
		existing.Spec.Selector = desired.Spec.Selector
		existing.Spec.Template = desired.Spec.Template

		if updateErr := kubeClient.Update(ctx, &existing); updateErr != nil {
			return updateErr
		}
		logger.Info("updated per-repository registry Deployment", "namespace", key.Namespace, "name", key.Name)
		return nil
	})
}

func deploymentMatchesDesired(existing *appsv1.Deployment, desired *appsv1.Deployment) bool {
	if !hasAllEntries(existing.Labels, desired.Labels) || !hasAllEntries(existing.Annotations, desired.Annotations) {
		return false
	}
	if !equality.Semantic.DeepEqual(existing.Spec.Replicas, desired.Spec.Replicas) {
		return false
	}
	if existing.Spec.Strategy.Type != desired.Spec.Strategy.Type {
		return false
	}
	if !equality.Semantic.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) {
		return false
	}
	if !hasAllEntries(existing.Spec.Template.Labels, desired.Spec.Template.Labels) ||
		!hasAllEntries(existing.Spec.Template.Annotations, desired.Spec.Template.Annotations) {
		return false
	}
	return equality.Semantic.DeepDerivative(desired.Spec.Template.Spec, existing.Spec.Template.Spec) &&
		len(existing.Spec.Template.Spec.Containers) == len(desired.Spec.Template.Spec.Containers)
}

func ensureService(
	ctx context.Context,
	kubeClient client.Client,
	key types.NamespacedName,
	desired *corev1.Service,
	logger logr.Logger,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var existing corev1.Service
		err := kubeClient.Get(ctx, key, &existing)
		if apierrors.IsNotFound(err) {
			if createErr := kubeClient.Create(ctx, desired.DeepCopy()); createErr != nil {
				if !apierrors.IsAlreadyExists(createErr) {
					return createErr
				}
				if getErr := kubeClient.Get(ctx, key, &existing); getErr != nil {
					return getErr
				}
			} else {
				logger.Info("created per-repository registry Service", "namespace", key.Namespace, "name", key.Name)
				return nil
			}
		} else if err != nil {
			return err
		}

		if hasAllEntries(existing.Labels, desired.Labels) &&
			hasAllEntries(existing.Annotations, desired.Annotations) &&
			reflect.DeepEqual(existing.Spec.Selector, desired.Spec.Selector) &&
			servicePortsEqual(existing.Spec.Ports, desired.Spec.Ports) {
			return nil
		}

		existing.Labels = mergeMaps(existing.Labels, desired.Labels)
		existing.Annotations = mergeMaps(existing.Annotations, desired.Annotations)
		existing.Spec.Selector = desired.Spec.Selector
		existing.Spec.Ports = desired.Spec.Ports

		if updateErr := kubeClient.Update(ctx, &existing); updateErr != nil {
			return updateErr
		}
		logger.Info("updated per-repository registry Service", "namespace", key.Namespace, "name", key.Name)
		return nil
	})
}

func servicePortsEqual(actual []corev1.ServicePort, desired []corev1.ServicePort) bool {
	if len(actual) != len(desired) {
		return false
	}
	for i := range desired {
		if actual[i].Name != desired[i].Name ||
			actual[i].Port != desired[i].Port ||
			actual[i].TargetPort != desired[i].TargetPort ||
			actual[i].Protocol != desired[i].Protocol {
			return false
		}
	}
	return true
}

func hasAllEntries(actual map[string]string, required map[string]string) bool {
	for k, v := range required {
		if actual[k] != v {
			return false
		}
	}
	return true
}

func mergeMaps(existing map[string]string, required map[string]string) map[string]string {
	merged := make(map[string]string, len(existing)+len(required))
	maps.Copy(merged, existing)
	maps.Copy(merged, required)
	return merged
}
