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

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

// ReconcileRepoRegistry idempotently ensures that the PVC, Deployment, and Service
// for repoKey's isolated OCI registry exist and match the desired configuration in namespace.
// It returns ready=true only when the reconciled Deployment has at least one ready replica.
func ReconcileRepoRegistry(
	ctx context.Context,
	kubeClient client.Client,
	repoKey string,
	namespace string,
	storageSize string,
	logger logr.Logger,
) (bool, error) {
	if kubeClient == nil {
		return true, nil
	}
	serviceName := ServiceName(repoKey)
	if serviceName == "" {
		return false, fmt.Errorf("cannot reconcile registry service portal: empty repository key")
	}
	effectiveNamespace := EffectiveNamespace(namespace)
	key := types.NamespacedName{Namespace: effectiveNamespace, Name: serviceName}

	desiredPVC, err := RenderPVC(repoKey, effectiveNamespace, storageSize)
	if err != nil {
		return false, fmt.Errorf("failed to render registry PVC %s: %w", key, err)
	}
	if err := ensurePVC(ctx, kubeClient, key, desiredPVC, logger); err != nil {
		return false, fmt.Errorf("failed to reconcile registry PVC %s: %w", key, err)
	}

	desiredDeployment := RenderDeployment(repoKey, effectiveNamespace)
	var reconciledDeployment *appsv1.Deployment
	if err := retry.OnError(retry.DefaultRetry, isConflictOrAlreadyExists, func() error {
		actualDeployment := &appsv1.Deployment{ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: effectiveNamespace}}
		result, reconcileErr := controllerutil.CreateOrUpdate(ctx, kubeClient, actualDeployment, func() error {
			lastGCAt := actualDeployment.Spec.Template.Annotations[LastGCAtAnnotation]
			actualDeployment.Labels = mergeMaps(actualDeployment.Labels, desiredDeployment.Labels)
			actualDeployment.Annotations = mergeMaps(actualDeployment.Annotations, desiredDeployment.Annotations)
			actualDeployment.Spec.Replicas = desiredDeployment.Spec.Replicas
			actualDeployment.Spec.Strategy = desiredDeployment.Spec.Strategy
			actualDeployment.Spec.Selector = desiredDeployment.Spec.Selector
			actualDeployment.Spec.Template = *desiredDeployment.Spec.Template.DeepCopy()
			if lastGCAt != "" {
				actualDeployment.Spec.Template.Annotations[LastGCAtAnnotation] = lastGCAt
			}
			return nil
		})
		if reconcileErr == nil {
			reconciledDeployment = actualDeployment
			if result != controllerutil.OperationResultNone {
				logger.Info("reconciled per-repository registry Deployment", "namespace", effectiveNamespace, "name", serviceName, "operation", result)
			}
		}
		return reconcileErr
	}); err != nil {
		return false, fmt.Errorf("failed to reconcile registry Deployment %s: %w", key, err)
	}

	desiredService := RenderService(repoKey, effectiveNamespace)
	if err := retry.OnError(retry.DefaultRetry, isConflictOrAlreadyExists, func() error {
		actualService := &corev1.Service{ObjectMeta: metav1.ObjectMeta{Name: serviceName, Namespace: effectiveNamespace}}
		result, reconcileErr := controllerutil.CreateOrUpdate(ctx, kubeClient, actualService, func() error {
			actualService.Labels = mergeMaps(actualService.Labels, desiredService.Labels)
			actualService.Annotations = mergeMaps(actualService.Annotations, desiredService.Annotations)
			actualService.Spec.Selector = desiredService.Spec.Selector
			actualService.Spec.Ports = desiredService.Spec.Ports
			return nil
		})
		if reconcileErr == nil && result != controllerutil.OperationResultNone {
			logger.Info("reconciled per-repository registry Service", "namespace", effectiveNamespace, "name", serviceName, "operation", result)
		}
		return reconcileErr
	}); err != nil {
		return false, fmt.Errorf("failed to reconcile registry Service %s: %w", key, err)
	}

	return isDeploymentReady(reconciledDeployment), nil
}

func isConflictOrAlreadyExists(err error) bool {
	return apierrors.IsConflict(err) || apierrors.IsAlreadyExists(err)
}

func isDeploymentReady(deployment *appsv1.Deployment) bool {
	if deployment == nil {
		return false
	}
	if deployment.Status.ObservedGeneration != 0 && deployment.Status.ObservedGeneration < deployment.Generation {
		return false
	}
	if deployment.Status.ReadyReplicas >= 1 {
		return true
	}
	for _, condition := range deployment.Status.Conditions {
		if condition.Type == appsv1.DeploymentAvailable && condition.Status == corev1.ConditionTrue {
			return true
		}
	}
	return false
}

// isPVCExpansionRejected reports permanent API/admission rejections of PVC resize
// (for example, a StorageClass with allowVolumeExpansion=false). These are logged
// while keeping the existing PVC usable; Conflict and transient API errors still
// retry or fail reconciliation normally.
func isPVCExpansionRejected(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsInvalid(err) || apierrors.IsBadRequest(err)
}

func ensurePVC(
	ctx context.Context,
	kubeClient client.Client,
	key types.NamespacedName,
	desired *corev1.PersistentVolumeClaim,
	logger logr.Logger,
) error {
	desiredStorage := desired.Spec.Resources.Requests[corev1.ResourceStorage]
	return retry.OnError(retry.DefaultRetry, isConflictOrAlreadyExists, func() error {
		var existing corev1.PersistentVolumeClaim
		err := kubeClient.Get(ctx, key, &existing)
		if apierrors.IsNotFound(err) {
			if createErr := kubeClient.Create(ctx, desired.DeepCopy()); createErr != nil {
				return createErr
			}
			logger.Info("created per-repository registry PVC",
				"namespace", key.Namespace,
				"name", key.Name,
				"storageSize", desiredStorage.String(),
			)
			return nil
		}
		if err != nil {
			return err
		}

		currentStorage := existing.Spec.Resources.Requests[corev1.ResourceStorage]
		if currentStorage.Cmp(desiredStorage) >= 0 {
			return nil
		}

		if existing.Spec.Resources.Requests == nil {
			existing.Spec.Resources.Requests = corev1.ResourceList{}
		}
		existing.Spec.Resources.Requests[corev1.ResourceStorage] = desiredStorage.DeepCopy()
		if updateErr := kubeClient.Update(ctx, &existing); updateErr != nil {
			if isPVCExpansionRejected(updateErr) {
				logger.Error(updateErr, "cluster rejected per-repository registry PVC expansion; keeping existing size",
					"namespace", key.Namespace,
					"name", key.Name,
					"currentStorageSize", currentStorage.String(),
					"desiredStorageSize", desiredStorage.String(),
				)
				return nil
			}
			return updateErr
		}
		logger.Info("expanded per-repository registry PVC",
			"namespace", key.Namespace,
			"name", key.Name,
			"previousStorageSize", currentStorage.String(),
			"storageSize", desiredStorage.String(),
		)
		return nil
	})
}

func mergeMaps(existing map[string]string, required map[string]string) map[string]string {
	merged := make(map[string]string, len(existing)+len(required))
	maps.Copy(merged, existing)
	maps.Copy(merged, required)
	return merged
}
