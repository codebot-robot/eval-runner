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

func canonicalPooledResourceName(resourceType, resourceName string) string {
	trimmed := strings.TrimSpace(resourceName)
	if trimmed == "" {
		return ""
	}
	if resourceType == v1alpha1.ResourceTypeGKECluster {
		segments := strings.Split(trimmed, "/")
		if len(segments) == 3 && segments[0] != "" && segments[1] != "" && segments[2] != "" {
			return fmt.Sprintf("projects/%s/locations/%s/clusters/%s", segments[0], segments[1], segments[2])
		}
	}
	return trimmed
}

func parsePooledGKEClusterResource(pooledResource *v1alpha1.PooledResource) (GKEClusterPoolEntry, error) {
	canonicalName := canonicalPooledResourceName(v1alpha1.ResourceTypeGKECluster, pooledResource.Spec.ResourceName)
	raw := canonicalName
	if endpoint := strings.TrimSpace(pooledResource.Spec.Endpoint); endpoint != "" {
		raw = canonicalName + "=" + endpoint
	}
	return ParseGKEClusterPoolEntry(raw)
}

func sanitizePooledResourceSlug(raw string) string {
	lower := strings.ToLower(strings.TrimSpace(raw))
	var builder strings.Builder
	builder.Grow(len(lower))
	lastHyphen := false
	for i := 0; i < len(lower); i++ {
		ch := lower[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= '0' && ch <= '9') {
			builder.WriteByte(ch)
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

func gkeClusterNameSlug(canonical string) (string, bool) {
	segments := strings.Split(canonical, "/")
	if len(segments) != 6 || segments[0] != "projects" || segments[2] != "locations" || segments[4] != "clusters" {
		return "", false
	}
	if segments[1] == "" || segments[3] == "" || segments[5] == "" {
		return "", false
	}
	return sanitizePooledResourceSlug(segments[1] + "-" + segments[3] + "-" + segments[5]), true
}

// PooledResourceName returns a deterministic, DNS-1123-compatible Kubernetes object name
// for a config-managed PooledResource CR.
func PooledResourceName(resourceType, resourceName string) string {
	canonical := canonicalPooledResourceName(resourceType, resourceName)
	prefix := sanitizePooledResourceSlug(resourceType) + "-"
	switch resourceType {
	case v1alpha1.ResourceTypeGCPProject:
		slug := sanitizePooledResourceSlug(canonical)
		return boundedPooledResourceName(prefix, slug, resourceType, canonical, slug != strings.ToLower(canonical))
	case v1alpha1.ResourceTypeGKECluster:
		if slug, ok := gkeClusterNameSlug(canonical); ok {
			return boundedPooledResourceName(prefix, slug, resourceType, canonical, false)
		}
		slug := sanitizePooledResourceSlug(canonical)
		return boundedPooledResourceName(prefix, slug, resourceType, canonical, true)
	default:
		slug := sanitizePooledResourceSlug(canonical)
		return boundedPooledResourceName(prefix, slug, resourceType, canonical, true)
	}
}

func disambiguatedPooledResourceName(resourceType, resourceName string) string {
	canonical := canonicalPooledResourceName(resourceType, resourceName)
	prefix := sanitizePooledResourceSlug(resourceType) + "-"
	slug := sanitizePooledResourceSlug(canonical)
	if resourceType == v1alpha1.ResourceTypeGKECluster {
		if gkeSlug, ok := gkeClusterNameSlug(canonical); ok {
			slug = gkeSlug
		}
	}
	return boundedPooledResourceName(prefix, slug, resourceType, canonical, true)
}

func pooledResourcePoolSignature(gcpProjectPool, gkeClusterPool []string) string {
	return strings.Join(gcpProjectPool, "\x00") + "\x01" + strings.Join(gkeClusterPool, "\x00")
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
		return fmt.Errorf("invalid gkeClusterPool: %w", err)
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
			resourceName: canonicalPooledResourceName(item.Spec.Type, item.Spec.ResourceName),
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
			if existing.Labels[v1alpha1.LabelPooledResourceManagedBy] == v1alpha1.PooledResourceManagedByConfigMap {
				needsUpdate := existing.Spec.Endpoint != desired.endpoint ||
					existing.Spec.ResourceName != desired.resourceName ||
					existing.Labels[v1alpha1.LabelPooledResourceType] != desired.resourceType
				if needsUpdate {
					updated := existing.DeepCopy()
					if updated.Labels == nil {
						updated.Labels = make(map[string]string)
					}
					updated.Labels[v1alpha1.LabelPooledResourceType] = desired.resourceType
					updated.Spec.ResourceName = desired.resourceName
					updated.Spec.Endpoint = desired.endpoint
					if err := kubeClient.Update(ctx, updated); err != nil && !apierrors.IsConflict(err) {
						return fmt.Errorf("failed to update PooledResource %s/%s: %w", namespace, updated.Name, err)
					}
					existing = updated
				}
				if existing.Status.State == "" {
					statusCopy := existing.DeepCopy()
					statusCopy.Status.State = v1alpha1.PooledResourceStateAvailable
					if err := kubeClient.Status().Update(ctx, statusCopy); err != nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
						return fmt.Errorf("failed to initialize PooledResource status %s/%s: %w", namespace, statusCopy.Name, err)
					}
				}
			}
			continue
		}

		name := PooledResourceName(desired.resourceType, desired.resourceName)
		if occupant, occupied := existingByName[name]; occupied {
			occupantIdentity := pooledResourceIdentity{
				resourceType: occupant.Spec.Type,
				resourceName: canonicalPooledResourceName(occupant.Spec.Type, occupant.Spec.ResourceName),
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
				continue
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
	}

	for i := range existingList.Items {
		item := &existingList.Items[i]
		if item.Labels[v1alpha1.LabelPooledResourceManagedBy] != v1alpha1.PooledResourceManagedByConfigMap {
			continue
		}
		identity := pooledResourceIdentity{
			resourceType: item.Spec.Type,
			resourceName: canonicalPooledResourceName(item.Spec.Type, item.Spec.ResourceName),
		}
		if _, wanted := desiredSet[identity]; wanted {
			continue
		}
		if item.Status.State == v1alpha1.PooledResourceStateLeased {
			continue
		}
		if err := kubeClient.Delete(ctx, item); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete removed config-managed PooledResource %s/%s: %w", namespace, item.Name, err)
		}
		logger.Info("Deleted removed config-managed PooledResource", "namespace", namespace, "name", item.Name, "type", item.Spec.Type, "resourceName", item.Spec.ResourceName)
	}

	return nil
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
	if r.Client == nil && r.APIReader == nil {
		return false, nil
	}
	var list v1alpha1.PooledResourceList
	if err := r.uncachedReader().List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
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
		return status.TaskID == owner.taskID
	}
	if owner.taskSetName != "" {
		return status.TaskSetName == owner.taskSetName && status.SandboxName == owner.sandboxName
	}
	return false
}

func ownerMatchesForRelease(status v1alpha1.PooledResourceStatus, owner pooledResourceLeaseOwner) bool {
	if status.State != v1alpha1.PooledResourceStateLeased {
		return false
	}
	if owner.runName != "" && status.RunName != owner.runName {
		return false
	}
	if owner.taskID != "" && status.TaskID != owner.taskID {
		return false
	}
	if owner.taskSetName != "" && status.TaskSetName != owner.taskSetName {
		return false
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
				TaskID:      owner.taskID,
				TaskSetName: owner.taskSetName,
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

func (r *RunReconciler) releasePooledResource(
	ctx context.Context,
	resourceType string,
	resourceName string,
	owner pooledResourceLeaseOwner,
) error {
	canonicalName := canonicalPooledResourceName(resourceType, resourceName)
	if canonicalName == "" || (r.Client == nil && r.APIReader == nil) {
		return nil
	}

	var list v1alpha1.PooledResourceList
	if err := r.uncachedReader().List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return fmt.Errorf("failed to list PooledResources for %s release: %w", resourceType, err)
	}

	var firstErr error
	for i := range list.Items {
		item := &list.Items[i]
		if item.Spec.Type != resourceType {
			continue
		}
		if canonicalPooledResourceName(item.Spec.Type, item.Spec.ResourceName) != canonicalName {
			continue
		}
		if !ownerMatchesForRelease(item.Status, owner) {
			continue
		}
		key := types.NamespacedName{Namespace: item.Namespace, Name: item.Name}
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest v1alpha1.PooledResource
			if getErr := r.uncachedReader().Get(ctx, key, &latest); getErr != nil {
				if apierrors.IsNotFound(getErr) {
					return nil
				}
				return getErr
			}
			if !ownerMatchesForRelease(latest.Status, owner) {
				return nil
			}
			latest.Status = v1alpha1.PooledResourceStatus{
				State: v1alpha1.PooledResourceStateAvailable,
			}
			return r.Status().Update(ctx, &latest)
		})
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("failed to release PooledResource %s/%s: %w", item.Namespace, item.Name, err)
		}
	}
	return firstErr
}

func (r *RunReconciler) releaseAllPooledResourcesForRun(ctx context.Context, runName string) error {
	if runName == "" || (r.Client == nil && r.APIReader == nil) {
		return nil
	}

	var list v1alpha1.PooledResourceList
	if err := r.uncachedReader().List(ctx, &list, client.InNamespace(r.controllerNamespace())); err != nil {
		return fmt.Errorf("failed to list PooledResources for run %s release: %w", runName, err)
	}

	var firstErr error
	for i := range list.Items {
		item := &list.Items[i]
		if item.Status.State != v1alpha1.PooledResourceStateLeased || item.Status.RunName != runName {
			continue
		}
		key := types.NamespacedName{Namespace: item.Namespace, Name: item.Name}
		err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
			var latest v1alpha1.PooledResource
			if getErr := r.uncachedReader().Get(ctx, key, &latest); getErr != nil {
				if apierrors.IsNotFound(getErr) {
					return nil
				}
				return getErr
			}
			if latest.Status.State != v1alpha1.PooledResourceStateLeased || latest.Status.RunName != runName {
				return nil
			}
			latest.Status = v1alpha1.PooledResourceStatus{
				State: v1alpha1.PooledResourceStateAvailable,
			}
			return r.Status().Update(ctx, &latest)
		})
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("failed to release PooledResource %s/%s for run %s: %w", item.Namespace, item.Name, runName, err)
		}
	}
	return firstErr
}

// ReclaimOrphanedPooledResources inspects all Leased PooledResources in the controller
// namespace and transitions any whose owning Run/task/warm sandbox is gone or terminal
// back to Available.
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
			"previousTaskID", item.Status.TaskID,
			"previousTaskSet", item.Status.TaskSetName,
			"previousSandbox", item.Status.SandboxName,
			"reason", reason,
		)
		reclaimed = append(reclaimed, *candidate)
	}
	return reclaimed, nil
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

	run, cached := runCache[status.RunName]
	if !cached {
		var fetched v1alpha1.Run
		err := r.uncachedReader().Get(ctx, types.NamespacedName{
			Namespace: pooledResource.Namespace,
			Name:      status.RunName,
		}, &fetched)
		if apierrors.IsNotFound(err) {
			runCache[status.RunName] = nil
			return true, "owning Run not found", nil
		}
		if err != nil {
			return false, "", fmt.Errorf("failed to get Run %s/%s during PooledResource reclamation: %w", pooledResource.Namespace, status.RunName, err)
		}
		run = &fetched
		runCache[status.RunName] = run
	}
	if run == nil {
		return true, "owning Run not found", nil
	}

	if run.Status.Phase == v1alpha1.RunPhaseCompleted || run.Status.Phase == v1alpha1.RunPhaseFailed {
		return true, fmt.Sprintf("owning Run is %s", run.Status.Phase), nil
	}

	canonicalName := canonicalPooledResourceName(pooledResource.Spec.Type, pooledResource.Spec.ResourceName)
	leasePastGrace := status.LeasedAt == nil || !r.now().Before(status.LeasedAt.Time.Add(r.pooledResourceAcquireGracePeriod()))

	if status.TaskID != "" {
		for _, task := range run.Status.Tasks {
			if task.ID != status.TaskID {
				continue
			}
			switch task.Phase {
			case v1alpha1.TaskPhaseCompleted, v1alpha1.TaskPhaseFailed, v1alpha1.TaskPhaseSkipped:
				return true, fmt.Sprintf("owning task %s is %s", task.ID, task.Phase), nil
			case v1alpha1.TaskPhaseRunning:
				if taskHoldsPooledResource(task, pooledResource.Spec.Type, canonicalName) {
					return false, "", nil
				}
				return true, fmt.Sprintf("owning task %s no longer holds resource", task.ID), nil
			case v1alpha1.TaskPhasePending:
				if leasePastGrace {
					return true, fmt.Sprintf("owning task %s remained Pending past acquire grace period", task.ID), nil
				}
				return false, "", nil
			}
		}
		if leasePastGrace {
			return true, fmt.Sprintf("owning task %s not found on Run", status.TaskID), nil
		}
		return false, "", nil
	}

	if status.TaskSetName != "" {
		for _, pool := range run.Status.TaskSetPools {
			if pool.Name != status.TaskSetName {
				continue
			}
			for _, sandbox := range pool.Sandboxes {
				if status.SandboxName != "" && sandbox.SandboxName != status.SandboxName {
					continue
				}
				if warmSandboxHoldsPooledResource(sandbox, pooledResource.Spec.Type, canonicalName) {
					return false, "", nil
				}
				if status.SandboxName != "" {
					return true, fmt.Sprintf("owning warm sandbox %s no longer holds resource", status.SandboxName), nil
				}
			}
		}
		if leasePastGrace {
			return true, fmt.Sprintf("owning warm sandbox %s not present in Run taskSetPools past acquire grace period", status.SandboxName), nil
		}
		return false, "", nil
	}

	for _, task := range run.Status.Tasks {
		if task.Phase == v1alpha1.TaskPhaseRunning && taskHoldsPooledResource(task, pooledResource.Spec.Type, canonicalName) {
			return false, "", nil
		}
	}
	for _, pool := range run.Status.TaskSetPools {
		for _, sandbox := range pool.Sandboxes {
			if warmSandboxHoldsPooledResource(sandbox, pooledResource.Spec.Type, canonicalName) {
				return false, "", nil
			}
		}
	}
	if leasePastGrace {
		return true, "no active task or warm sandbox holds resource", nil
	}
	return false, "", nil
}

func taskHoldsPooledResource(task v1alpha1.TaskStatus, resourceType, canonicalName string) bool {
	switch resourceType {
	case v1alpha1.ResourceTypeGCPProject:
		return strings.TrimSpace(task.GCPProject) == canonicalName
	case v1alpha1.ResourceTypeGKECluster:
		return canonicalPooledResourceName(v1alpha1.ResourceTypeGKECluster, task.GKECluster) == canonicalName
	default:
		return false
	}
}

func warmSandboxHoldsPooledResource(sandbox v1alpha1.TaskSetSandboxStatus, resourceType, canonicalName string) bool {
	switch resourceType {
	case v1alpha1.ResourceTypeGCPProject:
		return strings.TrimSpace(sandbox.GCPProject) == canonicalName
	case v1alpha1.ResourceTypeGKECluster:
		return canonicalPooledResourceName(v1alpha1.ResourceTypeGKECluster, sandbox.GKECluster) == canonicalName
	default:
		return false
	}
}

// StartPooledResourceReclaimer syncs ConfigMap pool entries into PooledResource CRs and
// periodically reclaims orphaned PooledResource leases until ctx is canceled.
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
		}
	}
}
