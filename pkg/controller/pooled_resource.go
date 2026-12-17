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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	defaultPooledResourceAcquireGracePeriod = 2 * time.Minute
	defaultPooledResourceReclaimInterval    = 1 * time.Minute
	maxKubernetesNameLength                 = 63
)

type pooledResourceLeaseOwner struct {
	runName     string
	taskID      string
	taskSetName string
	sandboxName string
}

type pooledResourceIdentity struct {
	resourceType string
	resourceName string
}

type desiredPooledResource struct {
	resourceType string
	resourceName string
	endpoint     string
}

func parsePooledGKEClusterResource(pooledResource *v1alpha1.PooledResource) (GKEClusterPoolEntry, error) {
	raw := strings.TrimSpace(pooledResource.Spec.ResourceName)
	if endpoint := strings.TrimSpace(pooledResource.Spec.Endpoint); endpoint != "" {
		raw = raw + "=" + endpoint
	}
	return ParseGKEClusterPoolEntry(raw)
}

type gcpProjectLease struct {
	projectID     string
	projectNumber string
}

func parsePooledGCPProjectResource(pooledResource *v1alpha1.PooledResource) (gcpProjectLease, error) {
	projectID := strings.TrimSpace(pooledResource.Spec.ResourceName)
	if projectID == "" {
		return gcpProjectLease{}, fmt.Errorf("pooled gcp-project %s/%s has empty resourceName", pooledResource.Namespace, pooledResource.Name)
	}
	projectNumber := strings.TrimSpace(pooledResource.Spec.GCPProjectNumber)
	if projectNumber != "" && !isValidGCPProjectNumber(projectNumber) {
		return gcpProjectLease{}, fmt.Errorf("pooled gcp-project %s/%s has invalid gcpProjectNumber %q: expected non-empty ASCII digits", pooledResource.Namespace, pooledResource.Name, projectNumber)
	}
	return gcpProjectLease{
		projectID:     projectID,
		projectNumber: projectNumber,
	}, nil
}

func sanitizePooledResourceSlug(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var builder strings.Builder
	builder.Grow(len(lower))
	lastHyphen := false
	for i := 0; i < len(lower); i++ {
		character := lower[i]
		if (character >= 'a' && character <= 'z') || (character >= '0' && character <= '9') {
			builder.WriteByte(character)
			lastHyphen = false
		} else if !lastHyphen && builder.Len() > 0 {
			builder.WriteByte('-')
			lastHyphen = true
		}
	}
	return strings.Trim(builder.String(), "-")
}

func shortPooledResourceHash(resourceType, resourceName string) string {
	sum := sha256.Sum256([]byte(resourceType + "\x00" + resourceName))
	return hex.EncodeToString(sum[:4])
}

func boundedPooledResourceName(prefix, slug, resourceType, resourceName string, forceHash bool) string {
	if slug == "" {
		return prefix + shortPooledResourceHash(resourceType, resourceName)
	}
	candidate := prefix + slug
	if !forceHash && len(candidate) <= maxKubernetesNameLength {
		return candidate
	}
	hash := shortPooledResourceHash(resourceType, resourceName)
	maxSlugLength := maxKubernetesNameLength - len(prefix) - 1 - len(hash)
	if maxSlugLength <= 0 {
		return prefix + hash
	}
	trimmedSlug := slug
	if len(trimmedSlug) > maxSlugLength {
		trimmedSlug = strings.TrimRight(trimmedSlug[:maxSlugLength], "-")
	}
	if trimmedSlug == "" {
		return prefix + hash
	}
	return prefix + trimmedSlug + "-" + hash
}

func gkeClusterNameSlug(resourceName string) (string, bool) {
	segments := strings.Split(resourceName, "/")
	if len(segments) != 6 || segments[0] != "projects" || segments[2] != "locations" || segments[4] != "clusters" {
		return "", false
	}
	if segments[1] == "" || segments[3] == "" || segments[5] == "" {
		return "", false
	}
	return sanitizePooledResourceSlug(segments[1] + "-" + segments[3] + "-" + segments[5]), true
}

func pooledResourceNameWithHash(resourceType, resourceName string, forceHash bool) string {
	trimmed := strings.TrimSpace(resourceName)
	prefix := sanitizePooledResourceSlug(resourceType) + "-"
	switch resourceType {
	case v1alpha1.ResourceTypeGCPProject:
		slug := sanitizePooledResourceSlug(trimmed)
		return boundedPooledResourceName(prefix, slug, resourceType, trimmed, forceHash || slug != strings.ToLower(trimmed))
	case v1alpha1.ResourceTypeGKECluster:
		if slug, ok := gkeClusterNameSlug(trimmed); ok {
			return boundedPooledResourceName(prefix, slug, resourceType, trimmed, forceHash)
		}
		slug := sanitizePooledResourceSlug(trimmed)
		return boundedPooledResourceName(prefix, slug, resourceType, trimmed, true)
	default:
		slug := sanitizePooledResourceSlug(trimmed)
		return boundedPooledResourceName(prefix, slug, resourceType, trimmed, true)
	}
}

// PooledResourceName returns a deterministic, DNS-1123-compatible Kubernetes object name
// for a config-managed PooledResource CR.
func PooledResourceName(resourceType, resourceName string) string {
	return pooledResourceNameWithHash(resourceType, resourceName, false)
}

func disambiguatedPooledResourceName(resourceType, resourceName string) string {
	return pooledResourceNameWithHash(resourceType, resourceName, true)
}

func pooledResourcePoolSignature(gcpProjectPool, gkeClusterPool []string) string {
	return strings.Join(gcpProjectPool, "\x00") + "\x01" + strings.Join(gkeClusterPool, "\x00")
}

func buildDesiredPooledResources(
	gcpProjectPool []string,
	gkeClusterPool []string,
) ([]desiredPooledResource, map[pooledResourceIdentity]desiredPooledResource, error) {
	desiredEntries := make([]desiredPooledResource, 0, len(gcpProjectPool)+len(gkeClusterPool))
	desiredSet := make(map[pooledResourceIdentity]desiredPooledResource, len(gcpProjectPool)+len(gkeClusterPool))

	for _, rawProjectID := range gcpProjectPool {
		projectID := strings.TrimSpace(rawProjectID)
		if projectID == "" {
			continue
		}
		identity := pooledResourceIdentity{
			resourceType: v1alpha1.ResourceTypeGCPProject,
			resourceName: projectID,
		}
		if _, exists := desiredSet[identity]; exists {
			continue
		}
		entry := desiredPooledResource{
			resourceType: identity.resourceType,
			resourceName: identity.resourceName,
		}
		desiredSet[identity] = entry
		desiredEntries = append(desiredEntries, entry)
	}

	parsedGKEEntries, err := ParseGKEClusterPool(gkeClusterPool)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid gkeClusterPool: %w", err)
	}
	for _, gkeEntry := range parsedGKEEntries {
		identity := pooledResourceIdentity{
			resourceType: v1alpha1.ResourceTypeGKECluster,
			resourceName: gkeEntry.ResourceName,
		}
		if _, exists := desiredSet[identity]; exists {
			continue
		}
		entry := desiredPooledResource{
			resourceType: identity.resourceType,
			resourceName: identity.resourceName,
			endpoint:     gkeEntry.Endpoint,
		}
		desiredSet[identity] = entry
		desiredEntries = append(desiredEntries, entry)
	}

	return desiredEntries, desiredSet, nil
}

func updateConfigManagedPooledResource(
	ctx context.Context,
	kubeClient client.Client,
	reader client.Reader,
	namespace string,
	existing *v1alpha1.PooledResource,
	desired desiredPooledResource,
) error {
	if existing.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
		return nil
	}

	key := types.NamespacedName{Namespace: namespace, Name: existing.Name}
	current := existing
	needsSpecUpdate := existing.Spec.Endpoint != desired.endpoint ||
		existing.Spec.ResourceName != desired.resourceName ||
		existing.Labels[v1alpha1.LabelPooledResourceType] != desired.resourceType
	if needsSpecUpdate {
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest v1alpha1.PooledResource
			if getErr := reader.Get(ctx, key, &latest); getErr != nil {
				if apierrors.IsNotFound(getErr) {
					current = nil
					return nil
				}
				return getErr
			}
			if latest.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
				current = &latest
				return nil
			}
			if latest.Spec.Endpoint == desired.endpoint &&
				latest.Spec.ResourceName == desired.resourceName &&
				latest.Labels[v1alpha1.LabelPooledResourceType] == desired.resourceType {
				current = &latest
				return nil
			}
			if latest.Labels == nil {
				latest.Labels = make(map[string]string)
			}
			latest.Labels[v1alpha1.LabelPooledResourceType] = desired.resourceType
			latest.Spec.ResourceName = desired.resourceName
			latest.Spec.Endpoint = desired.endpoint
			if updateErr := kubeClient.Update(ctx, &latest); updateErr != nil {
				return updateErr
			}
			current = &latest
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to update PooledResource %s/%s: %w", namespace, existing.Name, err)
		}
	}

	if current != nil && current.Status.State == "" {
		statusCopy := current.DeepCopy()
		statusCopy.Status.State = v1alpha1.PooledResourceStateAvailable
		if err := kubeClient.Status().Update(ctx, statusCopy); err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to initialize PooledResource status %s/%s: %w", namespace, statusCopy.Name, err)
		}
	}
	return nil
}

func createConfigManagedPooledResource(
	ctx context.Context,
	kubeClient client.Client,
	namespace string,
	desired desiredPooledResource,
	existingByIdentity map[pooledResourceIdentity]*v1alpha1.PooledResource,
	existingByName map[string]*v1alpha1.PooledResource,
	logger logr.Logger,
) error {
	identity := pooledResourceIdentity{
		resourceType: desired.resourceType,
		resourceName: desired.resourceName,
	}
	name := PooledResourceName(desired.resourceType, desired.resourceName)
	if occupant, occupied := existingByName[name]; occupied {
		occupantIdentity := pooledResourceIdentity{
			resourceType: occupant.Spec.Type,
			resourceName: strings.TrimSpace(occupant.Spec.ResourceName),
		}
		if occupantIdentity != identity {
			name = disambiguatedPooledResourceName(desired.resourceType, desired.resourceName)
		}
	}

	pooledResource := &v1alpha1.PooledResource{
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: namespace,
			Labels: map[string]string{
				v1alpha1.LabelPooledResourceManagedBy: v1alpha1.PooledResourceManagedByConfigMap,
				v1alpha1.LabelPooledResourceType:      desired.resourceType,
			},
		},
		Spec: v1alpha1.PooledResourceSpec{
			Type:         desired.resourceType,
			ResourceName: desired.resourceName,
			Endpoint:     desired.endpoint,
		},
	}
	if err := kubeClient.Create(ctx, pooledResource); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("failed to create PooledResource %s/%s: %w", namespace, name, err)
	}
	existingByName[name] = pooledResource
	existingByIdentity[identity] = pooledResource

	pooledResource.Status.State = v1alpha1.PooledResourceStateAvailable
	if err := kubeClient.Status().Update(ctx, pooledResource); err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
		return fmt.Errorf("failed to initialize PooledResource status %s/%s: %w", namespace, name, err)
	}
	logger.Info("Created config-managed PooledResource", "namespace", namespace, "name", name, "type", desired.resourceType, "resourceName", desired.resourceName)
	return nil
}

func pruneRemovedConfigManagedPooledResources(
	ctx context.Context,
	kubeClient client.Client,
	namespace string,
	items []v1alpha1.PooledResource,
	desiredSet map[pooledResourceIdentity]desiredPooledResource,
	logger logr.Logger,
) error {
	for i := range items {
		item := &items[i]
		if item.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
			continue
		}
		identity := pooledResourceIdentity{
			resourceType: item.Spec.Type,
			resourceName: strings.TrimSpace(item.Spec.ResourceName),
		}
		if _, wanted := desiredSet[identity]; wanted {
			continue
		}
		if item.Status.State == v1alpha1.PooledResourceStateLeased {
			continue
		}
		if err := kubeClient.Delete(ctx, item, client.Preconditions{ResourceVersion: &item.ResourceVersion}); err != nil && !apierrors.IsNotFound(err) && !apierrors.IsConflict(err) {
			return fmt.Errorf("failed to delete removed config-managed PooledResource %s/%s: %w", namespace, item.Name, err)
		}
		logger.Info("Deleted removed config-managed PooledResource", "namespace", namespace, "name", item.Name, "type", item.Spec.Type, "resourceName", item.Spec.ResourceName)
	}
	return nil
}

// SyncPooledResourcesFromConfig reconciles gcpProjectPool and gkeClusterPool ConfigMap entries
// into PooledResource CRs in the target namespace while leaving manually created PooledResource CRs untouched.
func SyncPooledResourcesFromConfig(
	ctx context.Context,
	kubeClient client.Client,
	reader client.Reader,
	namespace string,
	gcpProjectPool []string,
	gkeClusterPool []string,
	logger logr.Logger,
) error {
	if kubeClient == nil {
		return nil
	}
	if reader == nil {
		reader = kubeClient
	}

	desiredEntries, desiredSet, err := buildDesiredPooledResources(gcpProjectPool, gkeClusterPool)
	if err != nil {
		return err
	}

	var existingList v1alpha1.PooledResourceList
	if err := reader.List(ctx, &existingList, client.InNamespace(namespace)); err != nil {
		return fmt.Errorf("failed to list PooledResources in %s: %w", namespace, err)
	}

	existingByIdentity := make(map[pooledResourceIdentity]*v1alpha1.PooledResource, len(existingList.Items))
	existingByName := make(map[string]*v1alpha1.PooledResource, len(existingList.Items))
	for i := range existingList.Items {
		item := &existingList.Items[i]
		existingByName[item.Name] = item
		identity := pooledResourceIdentity{
			resourceType: item.Spec.Type,
			resourceName: strings.TrimSpace(item.Spec.ResourceName),
		}
		if _, exists := existingByIdentity[identity]; !exists {
			existingByIdentity[identity] = item
		}
	}

	for _, desired := range desiredEntries {
		identity := pooledResourceIdentity{
			resourceType: desired.resourceType,
			resourceName: desired.resourceName,
		}
		if existing, exists := existingByIdentity[identity]; exists {
			if err := updateConfigManagedPooledResource(ctx, kubeClient, reader, namespace, existing, desired); err != nil {
				return err
			}
			continue
		}
		if err := createConfigManagedPooledResource(ctx, kubeClient, namespace, desired, existingByIdentity, existingByName, logger); err != nil {
			return err
		}
	}

	return pruneRemovedConfigManagedPooledResources(ctx, kubeClient, namespace, existingList.Items, desiredSet, logger)
}

func (r *RunReconciler) cachedReader() client.Reader {
	if r.Client != nil {
		return r.Client
	}
	return r.APIReader
}

func (r *RunReconciler) pooledResourceAcquireGracePeriod() time.Duration {
	if r.PooledResourceAcquireGracePeriod > 0 {
		return r.PooledResourceAcquireGracePeriod
	}
	return defaultPooledResourceAcquireGracePeriod
}

func (r *RunReconciler) resetPooledResourcesSynced() {
	r.pooledResourceSyncMu.Lock()
	r.pooledResourcesSynced = false
	r.pooledResourcesSyncedSignature = ""
	r.pooledResourceSyncMu.Unlock()
}

func (r *RunReconciler) isRemovedConfigManagedPooledResource(pooledResource *v1alpha1.PooledResource) bool {
	if pooledResource.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
		return false
	}
	resourceName := strings.TrimSpace(pooledResource.Spec.ResourceName)
	r.cfgMu.RLock()
	gcpPool := append([]string(nil), r.Config.GCPProjectPool...)
	gkePool := append([]string(nil), r.Config.GKEClusterPool...)
	r.cfgMu.RUnlock()

	switch pooledResource.Spec.Type {
	case v1alpha1.ResourceTypeGCPProject:
		for _, projectID := range gcpPool {
			if strings.TrimSpace(projectID) == resourceName {
				return false
			}
		}
		return true
	case v1alpha1.ResourceTypeGKECluster:
		parsedEntries, err := ParseGKEClusterPool(gkePool)
		if err != nil {
			return false
		}
		for _, entry := range parsedEntries {
			if entry.ResourceName == resourceName {
				return false
			}
		}
		return true
	default:
		return false
	}
}

// SyncPooledResourcesFromConfig reconciles the currently configured gcpProjectPool and
// gkeClusterPool entries into PooledResource CRs in the controller namespace.
func (r *RunReconciler) SyncPooledResourcesFromConfig(ctx context.Context) error {
	if r.Client == nil {
		return nil
	}
	r.cfgMu.RLock()
	gcpPool := append([]string(nil), r.Config.GCPProjectPool...)
	gkePool := append([]string(nil), r.Config.GKEClusterPool...)
	r.cfgMu.RUnlock()

	signature := pooledResourcePoolSignature(gcpPool, gkePool)
	r.pooledResourceSyncMu.Lock()
	defer r.pooledResourceSyncMu.Unlock()

	if err := SyncPooledResourcesFromConfig(ctx, r.Client, r.uncachedReader(), r.controllerNamespace(), gcpPool, gkePool, log.FromContext(ctx)); err != nil {
		return err
	}
	r.pooledResourcesSynced = true
	r.pooledResourcesSyncedSignature = signature
	return nil
}

func (r *RunReconciler) ensureConfigPooledResourcesSynced(ctx context.Context) error {
	if r.Client == nil {
		return nil
	}
	r.cfgMu.RLock()
	gcpPool := append([]string(nil), r.Config.GCPProjectPool...)
	gkePool := append([]string(nil), r.Config.GKEClusterPool...)
	r.cfgMu.RUnlock()

	signature := pooledResourcePoolSignature(gcpPool, gkePool)

	r.pooledResourceSyncMu.Lock()
	defer r.pooledResourceSyncMu.Unlock()

	if r.pooledResourcesSynced && r.pooledResourcesSyncedSignature == signature {
		return nil
	}
	if !r.pooledResourcesSynced && len(gcpPool) == 0 && len(gkePool) == 0 {
		r.pooledResourcesSynced = true
		r.pooledResourcesSyncedSignature = signature
		return nil
	}
	if err := SyncPooledResourcesFromConfig(ctx, r.Client, r.uncachedReader(), r.controllerNamespace(), gcpPool, gkePool, log.FromContext(ctx)); err != nil {
		return err
	}
	r.pooledResourcesSynced = true
	r.pooledResourcesSyncedSignature = signature
	return nil
}

func (r *RunReconciler) hasPooledResources(ctx context.Context, resourceType string) (bool, error) {
	reader := r.cachedReader()
	if reader == nil {
		return false, nil
	}
	var list v1alpha1.PooledResourceList
	if err := reader.List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return false, err
	}
	for i := range list.Items {
		if list.Items[i].Spec.Type == resourceType {
			return true, nil
		}
	}
	return false, nil
}

func samePooledResourceOwner(status v1alpha1.PooledResourceStatus, owner pooledResourceLeaseOwner) bool {
	if status.State != v1alpha1.PooledResourceStateLeased || owner.runName == "" {
		return false
	}
	if status.RunName != owner.runName {
		return false
	}
	if owner.taskID != "" {
		return status.EvalID == owner.taskID
	}
	if owner.taskSetName != "" {
		return status.EvalSetName == owner.taskSetName && status.SandboxName == owner.sandboxName
	}
	return false
}

func ownerMatchesForRelease(status v1alpha1.PooledResourceStatus, owner pooledResourceLeaseOwner) bool {
	if status.State != v1alpha1.PooledResourceStateLeased {
		return false
	}
	if owner.runName == "" || (owner.taskID == "" && owner.taskSetName == "" && owner.sandboxName == "") {
		return false
	}
	if status.RunName != owner.runName {
		return false
	}
	if owner.taskID != "" && status.EvalID != owner.taskID {
		return false
	}
	if owner.taskSetName != "" && status.EvalSetName != owner.taskSetName {
		return false
	}
	if owner.taskID == "" && owner.taskSetName == "" {
		return status.SandboxName == owner.sandboxName
	}
	if owner.sandboxName != "" && status.SandboxName != "" && status.SandboxName != owner.sandboxName {
		return false
	}
	return true
}

func (r *RunReconciler) acquirePooledResource(
	ctx context.Context,
	resourceType string,
	owner pooledResourceLeaseOwner,
) (*v1alpha1.PooledResource, bool, error) {
	if err := r.ensureConfigPooledResourcesSynced(ctx); err != nil {
		return nil, false, err
	}

	var list v1alpha1.PooledResourceList
	if err := r.uncachedReader().List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return nil, false, fmt.Errorf("failed to list PooledResources for %s leasing: %w", resourceType, err)
	}

	matching := make([]v1alpha1.PooledResource, 0, len(list.Items))
	for i := range list.Items {
		if list.Items[i].Spec.Type == resourceType {
			matching = append(matching, list.Items[i])
		}
	}
	slices.SortFunc(matching, func(left, right v1alpha1.PooledResource) int {
		return strings.Compare(left.Name, right.Name)
	})

	// Reuse an existing lease already held by this exact owner (idempotent retry after crash).
	for i := range matching {
		if samePooledResourceOwner(matching[i].Status, owner) {
			return matching[i].DeepCopy(), true, nil
		}
	}

	tryClaim := func(candidates []v1alpha1.PooledResource) (*v1alpha1.PooledResource, bool, error) {
		for i := range candidates {
			item := &candidates[i]
			if item.Status.State != "" && item.Status.State != v1alpha1.PooledResourceStateAvailable {
				continue
			}
			candidate := item.DeepCopy()
			leasedAt := metav1.NewTime(r.now())
			candidate.Status = v1alpha1.PooledResourceStatus{
				State:       v1alpha1.PooledResourceStateLeased,
				RunName:     owner.runName,
				EvalID:      owner.taskID,
				EvalSetName: owner.taskSetName,
				SandboxName: owner.sandboxName,
				LeasedAt:    &leasedAt,
			}
			err := r.Status().Update(ctx, candidate)
			if err == nil {
				return candidate, true, nil
			}
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				continue
			}
			return nil, false, fmt.Errorf("failed to claim PooledResource %s/%s: %w", candidate.Namespace, candidate.Name, err)
		}
		return nil, false, nil
	}

	if claimed, ok, err := tryClaim(matching); err != nil || ok {
		return claimed, ok, err
	}

	// No available resource was claimed; check for orphaned leases that can be reclaimed immediately.
	reclaimed, err := r.reclaimOrphanedPooledResourcesFromList(ctx, matching)
	if err != nil {
		return nil, false, err
	}
	if len(reclaimed) > 0 {
		return tryClaim(reclaimed)
	}
	return nil, false, nil
}

func (r *RunReconciler) releasePooledResourceByKey(
	ctx context.Context,
	key types.NamespacedName,
	matches func(v1alpha1.PooledResourceStatus) bool,
) error {
	return retry.RetryOnConflict(retry.DefaultRetry, func() error {
		var latest v1alpha1.PooledResource
		if getErr := r.uncachedReader().Get(ctx, key, &latest); getErr != nil {
			if apierrors.IsNotFound(getErr) {
				return nil
			}
			return getErr
		}
		if !matches(latest.Status) {
			return nil
		}
		if r.isRemovedConfigManagedPooledResource(&latest) {
			if deleteErr := r.Delete(ctx, &latest, client.Preconditions{ResourceVersion: &latest.ResourceVersion}); deleteErr != nil && !apierrors.IsNotFound(deleteErr) {
				return deleteErr
			}
			log.FromContext(ctx).Info("Deleted removed config-managed PooledResource on lease release",
				"namespace", latest.Namespace,
				"name", latest.Name,
				"type", latest.Spec.Type,
				"resourceName", latest.Spec.ResourceName,
			)
			return nil
		}
		latest.Status = v1alpha1.PooledResourceStatus{
			State: v1alpha1.PooledResourceStateAvailable,
		}
		return r.Status().Update(ctx, &latest)
	})
}

func (r *RunReconciler) releasePooledResource(
	ctx context.Context,
	resourceType string,
	resourceName string,
	owner pooledResourceLeaseOwner,
) error {
	trimmedName := strings.TrimSpace(resourceName)
	if trimmedName == "" || (r.Client == nil && r.APIReader == nil) {
		return nil
	}

	var list v1alpha1.PooledResourceList
	if err := r.uncachedReader().List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return fmt.Errorf("failed to list PooledResources for %s release: %w", resourceType, err)
	}

	var errs []error
	for i := range list.Items {
		item := &list.Items[i]
		if item.Spec.Type != resourceType || strings.TrimSpace(item.Spec.ResourceName) != trimmedName {
			continue
		}
		if !ownerMatchesForRelease(item.Status, owner) {
			continue
		}
		key := types.NamespacedName{Namespace: item.Namespace, Name: item.Name}
		err := r.releasePooledResourceByKey(ctx, key, func(status v1alpha1.PooledResourceStatus) bool {
			return ownerMatchesForRelease(status, owner)
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to release PooledResource %s/%s: %w", item.Namespace, item.Name, err))
		}
	}
	return errors.Join(errs...)
}

// releaseAllPooledResourcesForRun releases every PooledResource leased to runName using the
// informer cache for the initial list and an uncached Get inside RetryOnConflict for actual releases.
// It also returns the set of pooled GCP project IDs observed in the controller namespace so callers
// can avoid re-listing per task.
func (r *RunReconciler) releaseAllPooledResourcesForRun(ctx context.Context, runName string) (map[string]struct{}, error) {
	reader := r.cachedReader()
	if reader == nil {
		return nil, nil
	}

	var list v1alpha1.PooledResourceList
	if err := reader.List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return nil, fmt.Errorf("failed to list PooledResources for run %s release: %w", runName, err)
	}

	pooledGCPProjects := make(map[string]struct{})
	var errs []error
	for i := range list.Items {
		item := &list.Items[i]
		if item.Spec.Type == v1alpha1.ResourceTypeGCPProject {
			if projectID := strings.TrimSpace(item.Spec.ResourceName); projectID != "" {
				pooledGCPProjects[projectID] = struct{}{}
			}
		}
		if runName == "" || item.Status.State != v1alpha1.PooledResourceStateLeased || item.Status.RunName != runName {
			continue
		}
		key := types.NamespacedName{Namespace: item.Namespace, Name: item.Name}
		err := r.releasePooledResourceByKey(ctx, key, func(status v1alpha1.PooledResourceStatus) bool {
			return status.State == v1alpha1.PooledResourceStateLeased && status.RunName == runName
		})
		if err != nil {
			errs = append(errs, fmt.Errorf("failed to release PooledResource %s/%s for run %s: %w", item.Namespace, item.Name, runName, err))
		}
	}
	return pooledGCPProjects, errors.Join(errs...)
}

// ReclaimOrphanedPooledResources inspects all Leased PooledResources in the controller
// namespace and transitions any whose owning Run/task/warm sandbox is gone or terminal
// back to Available (or deletes removed config-managed PooledResources).
func (r *RunReconciler) ReclaimOrphanedPooledResources(ctx context.Context) error {
	if r.Client == nil && r.APIReader == nil {
		return nil
	}
	var list v1alpha1.PooledResourceList
	if err := r.uncachedReader().List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return fmt.Errorf("failed to list PooledResources for orphan reclamation: %w", err)
	}
	_, err := r.reclaimOrphanedPooledResourcesFromList(ctx, list.Items)
	return err
}

func (r *RunReconciler) reclaimOrphanedPooledResourcesFromList(
	ctx context.Context,
	items []v1alpha1.PooledResource,
) ([]v1alpha1.PooledResource, error) {
	logger := log.FromContext(ctx)
	runCache := make(map[string]*v1alpha1.Run)
	var reclaimed []v1alpha1.PooledResource

	for i := range items {
		item := &items[i]
		if item.Status.State != v1alpha1.PooledResourceStateLeased {
			continue
		}
		orphaned, reason, err := r.isPooledResourceLeaseOrphaned(ctx, item, runCache)
		if err != nil {
			return reclaimed, err
		}
		if !orphaned {
			continue
		}
		if r.isRemovedConfigManagedPooledResource(item) {
			if err := r.Delete(ctx, item, client.Preconditions{ResourceVersion: &item.ResourceVersion}); err != nil {
				if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
					continue
				}
				return reclaimed, fmt.Errorf("failed to delete orphaned removed PooledResource %s/%s: %w", item.Namespace, item.Name, err)
			}
			logger.Info("Deleted orphaned removed config-managed PooledResource",
				"name", item.Name,
				"type", item.Spec.Type,
				"resourceName", item.Spec.ResourceName,
				"previousRun", item.Status.RunName,
				"reason", reason,
			)
			continue
		}
		candidate := item.DeepCopy()
		candidate.Status = v1alpha1.PooledResourceStatus{
			State: v1alpha1.PooledResourceStateAvailable,
		}
		if err := r.Status().Update(ctx, candidate); err != nil {
			if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
				continue
			}
			return reclaimed, fmt.Errorf("failed to reclaim orphaned PooledResource %s/%s: %w", item.Namespace, item.Name, err)
		}
		logger.Info("Reclaimed orphaned PooledResource lease",
			"name", item.Name,
			"type", item.Spec.Type,
			"resourceName", item.Spec.ResourceName,
			"previousRun", item.Status.RunName,
			"previousTaskID", item.Status.EvalID,
			"previousTaskSet", item.Status.EvalSetName,
			"previousSandbox", item.Status.SandboxName,
			"reason", reason,
		)
		reclaimed = append(reclaimed, *candidate)
	}
	return reclaimed, nil
}

func (r *RunReconciler) fetchRunForOrphanCheck(
	ctx context.Context,
	namespace string,
	runName string,
	runCache map[string]*v1alpha1.Run,
) (*v1alpha1.Run, bool, error) {
	if run, cached := runCache[runName]; cached {
		return run, run != nil, nil
	}
	var fetched v1alpha1.Run
	err := r.uncachedRunReader().Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      runName,
	}, &fetched)
	if apierrors.IsNotFound(err) {
		runCache[runName] = nil
		return nil, false, nil
	}
	if err != nil {
		return nil, false, fmt.Errorf("failed to get Run %s/%s during PooledResource reclamation: %w", namespace, runName, err)
	}
	runCache[runName] = &fetched
	return &fetched, true, nil
}

func isTaskLeaseOrphaned(run *v1alpha1.Run, pooledResource *v1alpha1.PooledResource, leasePastGrace bool) (bool, string) {
	resourceName := strings.TrimSpace(pooledResource.Spec.ResourceName)
	taskID := pooledResource.Status.EvalID
	for _, task := range run.Status.Evals {
		if task.ID != taskID {
			continue
		}
		switch task.Phase {
		case v1alpha1.EvalPhaseCompleted, v1alpha1.EvalPhaseFailed, v1alpha1.EvalPhaseSkipped:
			return true, fmt.Sprintf("owning task %s is %s", task.ID, task.Phase)
		case v1alpha1.EvalPhaseRunning:
			if taskHoldsPooledResource(task, pooledResource.Spec.Type, resourceName) {
				return false, ""
			}
			return true, fmt.Sprintf("owning task %s no longer holds resource", task.ID)
		case v1alpha1.EvalPhasePending:
			if leasePastGrace {
				return true, fmt.Sprintf("owning task %s remained Pending past acquire grace period", task.ID)
			}
			return false, ""
		}
	}
	if leasePastGrace {
		return true, fmt.Sprintf("owning task %s not found on Run", taskID)
	}
	return false, ""
}

func isEvalSetSandboxLeaseOrphaned(run *v1alpha1.Run, pooledResource *v1alpha1.PooledResource, leasePastGrace bool) (bool, string) {
	resourceName := strings.TrimSpace(pooledResource.Spec.ResourceName)
	status := pooledResource.Status
	for _, pool := range run.Status.EvalSetPools {
		if pool.Name != status.EvalSetName {
			continue
		}
		for _, sandbox := range pool.Sandboxes {
			if status.SandboxName != "" && sandbox.SandboxName != status.SandboxName {
				continue
			}
			if warmSandboxHoldsPooledResource(sandbox, pooledResource.Spec.Type, resourceName) {
				return false, ""
			}
			if status.SandboxName != "" {
				return true, fmt.Sprintf("owning warm sandbox %s no longer holds resource", status.SandboxName)
			}
		}
	}
	if leasePastGrace {
		return true, fmt.Sprintf("owning warm sandbox %s not present in Run evalSetPools past acquire grace period", status.SandboxName)
	}
	return false, ""
}

func isUnscopedRunLeaseOrphaned(run *v1alpha1.Run, pooledResource *v1alpha1.PooledResource, leasePastGrace bool) (bool, string) {
	resourceName := strings.TrimSpace(pooledResource.Spec.ResourceName)
	for _, task := range run.Status.Evals {
		if task.Phase == v1alpha1.EvalPhaseRunning && taskHoldsPooledResource(task, pooledResource.Spec.Type, resourceName) {
			return false, ""
		}
	}
	for _, pool := range run.Status.EvalSetPools {
		for _, sandbox := range pool.Sandboxes {
			if warmSandboxHoldsPooledResource(sandbox, pooledResource.Spec.Type, resourceName) {
				return false, ""
			}
		}
	}
	if leasePastGrace {
		return true, "no active task or warm sandbox holds resource"
	}
	return false, ""
}

func (r *RunReconciler) isPooledResourceLeaseOrphaned(
	ctx context.Context,
	pooledResource *v1alpha1.PooledResource,
	runCache map[string]*v1alpha1.Run,
) (bool, string, error) {
	status := pooledResource.Status
	if status.RunName == "" {
		return true, "empty runName", nil
	}

	run, found, err := r.fetchRunForOrphanCheck(ctx, pooledResource.Namespace, status.RunName, runCache)
	if err != nil {
		return false, "", err
	}
	if !found {
		return true, "owning Run not found", nil
	}
	if run.Status.Phase == v1alpha1.RunPhaseCompleted || run.Status.Phase == v1alpha1.RunPhaseFailed {
		return true, fmt.Sprintf("owning Run is %s", run.Status.Phase), nil
	}

	leasePastGrace := status.LeasedAt == nil || !r.now().Before(status.LeasedAt.Time.Add(r.pooledResourceAcquireGracePeriod()))
	if status.EvalID != "" {
		orphaned, reason := isTaskLeaseOrphaned(run, pooledResource, leasePastGrace)
		return orphaned, reason, nil
	}
	if status.EvalSetName != "" {
		orphaned, reason := isEvalSetSandboxLeaseOrphaned(run, pooledResource, leasePastGrace)
		return orphaned, reason, nil
	}
	orphaned, reason := isUnscopedRunLeaseOrphaned(run, pooledResource, leasePastGrace)
	return orphaned, reason, nil
}

func taskHoldsPooledResource(task v1alpha1.EvalStatus, resourceType, resourceName string) bool {
	switch resourceType {
	case v1alpha1.ResourceTypeGCPProject:
		return strings.TrimSpace(task.GCPProject) == resourceName
	case v1alpha1.ResourceTypeGKECluster:
		return strings.TrimSpace(task.GKECluster) == resourceName
	default:
		return false
	}
}

func warmSandboxHoldsPooledResource(sandbox v1alpha1.EvalSetSandboxStatus, resourceType, resourceName string) bool {
	switch resourceType {
	case v1alpha1.ResourceTypeGCPProject:
		return strings.TrimSpace(sandbox.GCPProject) == resourceName
	case v1alpha1.ResourceTypeGKECluster:
		return strings.TrimSpace(sandbox.GKECluster) == resourceName
	default:
		return false
	}
}

// StartPooledResourceReclaimer syncs ConfigMap pool entries into PooledResource CRs and
// periodically reclaims orphaned PooledResource leases and prunes removed config-managed CRs
// until ctx is canceled.
func (r *RunReconciler) StartPooledResourceReclaimer(ctx context.Context, interval time.Duration) error {
	logger := log.FromContext(ctx).WithName("pooled-resource-reclaimer")
	if interval <= 0 {
		interval = defaultPooledResourceReclaimInterval
	}
	if err := r.SyncPooledResourcesFromConfig(ctx); err != nil {
		logger.Error(err, "failed initial PooledResource sync from config")
	}
	if err := r.ReclaimOrphanedPooledResources(ctx); err != nil {
		logger.Error(err, "failed initial PooledResource orphan reclamation")
	}

	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			if err := r.ReclaimOrphanedPooledResources(ctx); err != nil {
				logger.Error(err, "failed periodic PooledResource orphan reclamation")
			}
			if err := r.SyncPooledResourcesFromConfig(ctx); err != nil {
				logger.Error(err, "failed periodic PooledResource sync from config")
			}
		}
	}
}
