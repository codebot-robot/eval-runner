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
	"path"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	// DefaultMaxTaskSetSetupFailures is the default maximum number of consecutive
	// warm sandbox boot/setup failures allowed for a taskSet before failing
	// remaining pending tasks in that set.
	DefaultMaxTaskSetSetupFailures = 3

	// clearWorkspaceOutScript removes all contents inside /workspace/out without
	// unlinking the /workspace/out directory inode itself so the /out SubPath
	// volume mount stays bound to the same directory.
	clearWorkspaceOutScript = `mkdir -p /workspace/out && for entry in /workspace/out/* /workspace/out/.[!.]* /workspace/out/..?*; do [ -e "$entry" ] || [ -L "$entry" ] || continue; rm -rf -- "$entry"; done`
)

type runTaskSetPools struct {
	pools map[string]*taskSetPool
}

type taskSetPool struct {
	taskSetName              string
	nextSandboxSequence      int32
	consecutiveSetupFailures int32
	lastSetupFailureMessage  string
	sandboxes                map[string]*warmSandbox
}

type warmSandbox struct {
	sandboxID        string
	sandboxName      string
	state            v1alpha1.TaskSetSandboxState
	createdAt        *metav1.Time
	podUID           types.UID
	currentTaskID    string
	executionID      string
	stepStartedAt    *metav1.Time
	resetCount       int32
	lastErrorMessage string
}

type taskSetPlan struct {
	taskSetsByName        map[string]v1alpha1.ManifestTaskSet
	manifestTasksByID     map[string]v1alpha1.ManifestTask
	pooledTaskSetByTaskID map[string]string
}

type taskSetReconcileResult struct {
	activeWarmSandboxCount int
	hasStatusUpdates       bool
	stateChanged           bool
	waitingInGracePeriod   bool
	waitingForPod          bool
	pollingAsync           bool
	minGraceRemaining      time.Duration
	deadlineExceeded       bool
}

type completedWarmTaskTransition struct {
	pool             *taskSetPool
	sandbox          *warmSandbox
	taskSet          v1alpha1.ManifestTaskSet
	kubernetesObject *sandboxv1beta1.Sandbox
	pod              *corev1.Pod
	markUnhealthy    bool
}

type taskSetTaskStartUpdate struct {
	executionID    string
	timeoutSeconds int
	resources      *v1alpha1.TaskResources
	failureMessage string
}

func clearWorkspaceOutCommand() []string {
	return []string{"/bin/sh", "-c", clearWorkspaceOutScript}
}

func buildTaskSetPlan(manifest *v1alpha1.Manifest) *taskSetPlan {
	plan := &taskSetPlan{
		taskSetsByName:        make(map[string]v1alpha1.ManifestTaskSet),
		manifestTasksByID:     make(map[string]v1alpha1.ManifestTask),
		pooledTaskSetByTaskID: make(map[string]string),
	}
	if manifest == nil {
		return plan
	}
	for _, taskSet := range manifest.TaskSets {
		plan.taskSetsByName[taskSet.Name] = taskSet
	}
	for _, manifestTask := range manifest.Tasks {
		plan.manifestTasksByID[manifestTask.ID] = manifestTask
		if manifestTask.TaskSet == "" {
			continue
		}
		taskSet, exists := plan.taskSetsByName[manifestTask.TaskSet]
		if !exists {
			continue
		}
		if isTaskEligibleForTaskSetPool(manifestTask, taskSet) {
			plan.pooledTaskSetByTaskID[manifestTask.ID] = taskSet.Name
		}
	}
	return plan
}

func (plan *taskSetPlan) hasPooledTasks() bool {
	return plan != nil && len(plan.pooledTaskSetByTaskID) > 0
}

func (plan *taskSetPlan) isPooledTask(taskID string) bool {
	if plan == nil {
		return false
	}
	_, pooled := plan.pooledTaskSetByTaskID[taskID]
	return pooled
}

func isTaskEligibleForTaskSetPool(manifestTask v1alpha1.ManifestTask, taskSet v1alpha1.ManifestTaskSet) bool {
	if strings.TrimSpace(taskSet.Image) == "" {
		return false
	}
	if !isCommandOnlySandboxTask(&manifestTask) {
		return false
	}
	if taskRequiresGCPProject(manifestTask) {
		return false
	}
	if manifestTask.Image != taskSet.Image {
		return false
	}
	taskKindCluster := taskRequiresKindCluster(manifestTask)
	taskSetKindCluster := taskSetRequiresKindCluster(taskSet)
	if taskKindCluster != taskSetKindCluster {
		return false
	}
	if !equality.Semantic.DeepEqual(discovery.TaskResourceLimits(manifestTask), discovery.TaskSetResourceLimits(taskSet)) {
		return false
	}
	if taskKindCluster && !equality.Semantic.DeepEqual(discovery.KindClusterResourceLimits(manifestTask), discovery.TaskSetKindClusterResourceLimits(taskSet)) {
		return false
	}
	return true
}

func taskSetRequiresKindCluster(taskSet v1alpha1.ManifestTaskSet) bool {
	for _, manifestResource := range taskSet.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeKindCluster {
			return true
		}
	}
	return false
}

func taskSetCommandWorkingDirectory(run *v1alpha1.Run, workdir string) string {
	baseDirectory := "repo"
	if run.Spec.Repo.URL == "" {
		baseDirectory = "/workspace"
	}
	trimmedWorkdir := strings.TrimSpace(workdir)
	if trimmedWorkdir == "" {
		return baseDirectory
	}
	return path.Join(baseDirectory, trimmedWorkdir)
}

func (r *RunReconciler) maxTaskSetSetupFailures() int {
	if r.MaxTaskSetSetupFailures > 0 {
		return r.MaxTaskSetSetupFailures
	}
	return DefaultMaxTaskSetSetupFailures
}

func (r *RunReconciler) effectiveTaskSetSetupTimeout(taskSet v1alpha1.ManifestTaskSet) time.Duration {
	if taskSet.SetupTimeoutSeconds != nil && *taskSet.SetupTimeoutSeconds > 0 {
		return time.Duration(*taskSet.SetupTimeoutSeconds) * time.Second
	}
	return r.executionStepTimeout()
}

func (r *RunReconciler) effectiveTaskSetResetTimeout(taskSet v1alpha1.ManifestTaskSet) time.Duration {
	if taskSet.ResetTimeoutSeconds != nil && *taskSet.ResetTimeoutSeconds > 0 {
		return time.Duration(*taskSet.ResetTimeoutSeconds) * time.Second
	}
	return r.executionStepTimeout()
}

func taskSetPoolsFromStatus(statuses []v1alpha1.TaskSetPoolStatus) *runTaskSetPools {
	runPools := &runTaskSetPools{
		pools: make(map[string]*taskSetPool, len(statuses)),
	}
	for _, poolStatus := range statuses {
		pool := &taskSetPool{
			taskSetName:              poolStatus.Name,
			nextSandboxSequence:      poolStatus.NextSandboxSequence,
			consecutiveSetupFailures: poolStatus.ConsecutiveSetupFailures,
			lastSetupFailureMessage:  poolStatus.LastSetupFailureMessage,
			sandboxes:                make(map[string]*warmSandbox, len(poolStatus.Sandboxes)),
		}
		for _, sandboxStatus := range poolStatus.Sandboxes {
			pool.sandboxes[sandboxStatus.SandboxID] = &warmSandbox{
				sandboxID:        sandboxStatus.SandboxID,
				sandboxName:      sandboxStatus.SandboxName,
				state:            sandboxStatus.State,
				createdAt:        sandboxStatus.CreatedAt.DeepCopy(),
				currentTaskID:    sandboxStatus.CurrentTaskID,
				executionID:      sandboxStatus.ExecutionID,
				stepStartedAt:    sandboxStatus.StepStartedAt.DeepCopy(),
				resetCount:       sandboxStatus.ResetCount,
				lastErrorMessage: sandboxStatus.LastErrorMessage,
			}
		}
		runPools.pools[poolStatus.Name] = pool
	}
	return runPools
}

func (runPools *runTaskSetPools) toStatus() []v1alpha1.TaskSetPoolStatus {
	if runPools == nil || len(runPools.pools) == 0 {
		return nil
	}
	poolNames := runPools.sortedPoolNames()
	statuses := make([]v1alpha1.TaskSetPoolStatus, 0, len(poolNames))
	for _, taskSetName := range poolNames {
		pool := runPools.pools[taskSetName]
		if pool.nextSandboxSequence == 0 &&
			pool.consecutiveSetupFailures == 0 &&
			pool.lastSetupFailureMessage == "" &&
			len(pool.sandboxes) == 0 {
			continue
		}
		sandboxIDs := pool.sortedSandboxIDs()
		var sandboxes []v1alpha1.TaskSetSandboxStatus
		if len(sandboxIDs) > 0 {
			sandboxes = make([]v1alpha1.TaskSetSandboxStatus, 0, len(sandboxIDs))
			for _, sandboxID := range sandboxIDs {
				warm := pool.sandboxes[sandboxID]
				sandboxes = append(sandboxes, v1alpha1.TaskSetSandboxStatus{
					SandboxID:        warm.sandboxID,
					SandboxName:      warm.sandboxName,
					State:            warm.state,
					CreatedAt:        warm.createdAt.DeepCopy(),
					CurrentTaskID:    warm.currentTaskID,
					ExecutionID:      warm.executionID,
					StepStartedAt:    warm.stepStartedAt.DeepCopy(),
					ResetCount:       warm.resetCount,
					LastErrorMessage: warm.lastErrorMessage,
				})
			}
		}
		statuses = append(statuses, v1alpha1.TaskSetPoolStatus{
			Name:                     pool.taskSetName,
			NextSandboxSequence:      pool.nextSandboxSequence,
			ConsecutiveSetupFailures: pool.consecutiveSetupFailures,
			LastSetupFailureMessage:  pool.lastSetupFailureMessage,
			Sandboxes:                sandboxes,
		})
	}
	if len(statuses) == 0 {
		return nil
	}
	return statuses
}

func cloneTaskSetPoolStatuses(statuses []v1alpha1.TaskSetPoolStatus) []v1alpha1.TaskSetPoolStatus {
	if len(statuses) == 0 {
		return nil
	}
	cloned := make([]v1alpha1.TaskSetPoolStatus, len(statuses))
	for i := range statuses {
		statuses[i].DeepCopyInto(&cloned[i])
	}
	return cloned
}

func hasActiveTaskSetPoolSandboxes(pools []v1alpha1.TaskSetPoolStatus) bool {
	for _, pool := range pools {
		if len(pool.Sandboxes) > 0 {
			return true
		}
	}
	return false
}

func clearTaskSetPoolSandboxes(status *v1alpha1.RunStatus) {
	for i := range status.TaskSetPools {
		status.TaskSetPools[i].Sandboxes = nil
	}
}

func (r *RunReconciler) persistTaskSetPoolsStatus(
	ctx context.Context,
	runKey types.NamespacedName,
	run *v1alpha1.Run,
	runPools *runTaskSetPools,
) error {
	desired := runPools.toStatus()
	if equality.Semantic.DeepEqual(run.Status.TaskSetPools, desired) {
		return nil
	}
	if err := r.updateRunStatus(ctx, runKey, func(status *v1alpha1.RunStatus, generation int64) {
		status.TaskSetPools = cloneTaskSetPoolStatuses(desired)
	}); err != nil {
		return err
	}
	run.Status.TaskSetPools = desired
	return nil
}

func (runPools *runTaskSetPools) getOrCreatePool(taskSetName string) *taskSetPool {
	pool, exists := runPools.pools[taskSetName]
	if !exists {
		pool = &taskSetPool{
			taskSetName: taskSetName,
			sandboxes:   make(map[string]*warmSandbox),
		}
		runPools.pools[taskSetName] = pool
	}
	return pool
}

func (runPools *runTaskSetPools) activeSandboxCount() int {
	total := 0
	for _, pool := range runPools.pools {
		for _, sandbox := range pool.sandboxes {
			if sandbox.state != v1alpha1.TaskSetSandboxStateDeleting && sandbox.state != v1alpha1.TaskSetSandboxStateUnhealthy {
				total++
			}
		}
	}
	return total
}

func (pool *taskSetPool) nonBusySandboxCount() int {
	count := 0
	for _, sandbox := range pool.sandboxes {
		switch sandbox.state {
		case v1alpha1.TaskSetSandboxStateBooting, v1alpha1.TaskSetSandboxStateSettingUp, v1alpha1.TaskSetSandboxStateIdle, v1alpha1.TaskSetSandboxStateResetting:
			count++
		}
	}
	return count
}

func (pool *taskSetPool) bootingOrSettingUpCount() int {
	count := 0
	for _, sandbox := range pool.sandboxes {
		if sandbox.state == v1alpha1.TaskSetSandboxStateBooting || sandbox.state == v1alpha1.TaskSetSandboxStateSettingUp {
			count++
		}
	}
	return count
}

func (pool *taskSetPool) sortedSandboxIDs() []string {
	ids := make([]string, 0, len(pool.sandboxes))
	for sandboxID := range pool.sandboxes {
		ids = append(ids, sandboxID)
	}
	slices.Sort(ids)
	return ids
}

func (runPools *runTaskSetPools) sortedPoolNames() []string {
	names := make([]string, 0, len(runPools.pools))
	for taskSetName := range runPools.pools {
		names = append(names, taskSetName)
	}
	slices.Sort(names)
	return names
}

func (r *RunReconciler) ensureTaskSetAuthToken(
	ctx context.Context,
	run *v1alpha1.Run,
	taskSetName string,
	sandboxID string,
	sandboxKey types.NamespacedName,
) (string, error) {
	if token, ok := r.getAuthToken(sandboxKey.String()); ok && token != "" {
		return token, nil
	}

	secretNamespace := run.Namespace
	if secretNamespace == "" {
		secretNamespace = discovery.DefaultControllerNamespace
	}
	secretName := discovery.TaskSetAuthSecretNameForRun(run.Name, taskSetName, sandboxID)
	secretKey := types.NamespacedName{Namespace: secretNamespace, Name: secretName}

	reader := r.uncachedReader()
	var secret corev1.Secret
	if err := reader.Get(ctx, secretKey, &secret); err == nil {
		if tokenBytes, ok := secret.Data["token"]; ok && len(tokenBytes) > 0 {
			token := string(tokenBytes)
			r.setAuthToken(sandboxKey.String(), token)
			return token, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", fmt.Errorf("failed to get taskSet auth secret: %w", err)
	}

	token, err := generateAuthToken()
	if err != nil {
		return "", err
	}

	secret = corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      secretName,
			Namespace: secretNamespace,
		},
		Type: corev1.SecretTypeOpaque,
		Data: map[string][]byte{
			"token": []byte(token),
		},
	}
	if r.Scheme != nil {
		if err := controllerutil.SetControllerReference(run, &secret, r.Scheme); err != nil {
			return "", fmt.Errorf("failed to set controller reference on taskSet auth secret: %w", err)
		}
	}

	if err := r.Create(ctx, &secret); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return "", fmt.Errorf("failed to create taskSet auth secret: %w", err)
		}
		if getErr := reader.Get(ctx, secretKey, &secret); getErr != nil {
			return "", fmt.Errorf("failed to get existing taskSet auth secret: %w", getErr)
		}
		tokenBytes, ok := secret.Data["token"]
		if !ok || len(tokenBytes) == 0 {
			return "", fmt.Errorf("existing taskSet auth secret %s lacks a token", secretKey)
		}
		token = string(tokenBytes)
	}

	r.setAuthToken(sandboxKey.String(), token)
	return token, nil
}

func (r *RunReconciler) cleanupTaskSetAuthToken(
	ctx context.Context,
	runNamespace string,
	runName string,
	taskSetName string,
	sandboxID string,
	sandboxKey types.NamespacedName,
) {
	r.deleteAuthToken(sandboxKey.String())
	if err := r.pki().DeleteServerCertSecret(ctx, sandboxKey.Name); err != nil {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete taskSet server cert secret", "sandbox", sandboxKey.Name, "error", err)
	}
	if runNamespace == "" {
		runNamespace = discovery.DefaultControllerNamespace
	}
	if taskSetName == "" || sandboxID == "" {
		return
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      discovery.TaskSetAuthSecretNameForRun(runName, taskSetName, sandboxID),
			Namespace: runNamespace,
		},
	}
	if err := r.Delete(ctx, secret); err != nil && !apierrors.IsNotFound(err) {
		logger := log.FromContext(ctx)
		logger.V(1).Info("Failed to delete taskSet auth secret", "secret", secret.Name, "error", err)
	}
}

func (r *RunReconciler) buildTaskSetSandbox(
	run *v1alpha1.Run,
	taskSet v1alpha1.ManifestTaskSet,
	sandboxID string,
	sandboxName string,
	authToken string,
) *sandboxv1beta1.Sandbox {
	var kindClusterLimits corev1.ResourceList
	requiresKindCluster := taskSetRequiresKindCluster(taskSet)
	if requiresKindCluster {
		kindClusterLimits = discovery.TaskSetKindClusterResourceLimits(taskSet)
	}

	r.cfgMu.RLock()
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()

	return discovery.BuildTaskSetSandbox(run, taskSet.Name, sandboxID, discovery.TaskSandboxConfig{
		Namespace:              r.sandboxNamespace(),
		ControllerInstance:     r.InstanceID,
		Image:                  taskSet.Image,
		AuthTokenDigest:        discovery.AuthTokenDigest(authToken),
		ServerCertSecret:       pki.ServerSecretName(sandboxName),
		CAConfigMap:            pki.DefaultCAConfigMapName,
		SandboxdImage:          r.sandboxdImage(),
		CloneRepo:              run.Spec.Repo.URL != "",
		StepTimeoutSeconds:     int(r.executionStepTimeout().Seconds()),
		SandboxTask:            true,
		KindCluster:            requiresKindCluster,
		KindClusterLimits:      kindClusterLimits,
		Limits:                 discovery.TaskSetResourceLimits(taskSet),
		ServicePortalIntercept: r.ServicePortalClient != nil,
		ImageRegistry:          servicePortalOptions.RegistryServicePortalHost(),
	})
}

func (r *RunReconciler) newTaskSetSandboxClient(
	ctx context.Context,
	run *v1alpha1.Run,
	taskSetName string,
	sandboxID string,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) (sandboxclient.Client, error) {
	authToken, err := r.ensureTaskSetAuthToken(ctx, run, taskSetName, sandboxID, types.NamespacedName{
		Namespace: sandbox.Namespace,
		Name:      sandbox.Name,
	})
	if err != nil {
		return nil, fmt.Errorf("failed to get taskSet auth token: %w", err)
	}
	if r.SandboxClient != nil {
		return r.SandboxClient, nil
	}
	var options []sandboxclient.Option
	if authToken != "" {
		options = append(options, sandboxclient.WithAuthToken(authToken))
	}
	if tlsConfig := r.pki().ClientTLSConfig(sandbox.Name, sandbox.Namespace); tlsConfig != nil {
		options = append(options, sandboxclient.WithTLSConfig(tlsConfig))
	}
	factory := r.ClientFactory
	if factory == nil {
		factory = sandboxclient.DefaultFactory()
	}
	sandboxClient, err := factory.NewClient(pod.Status.PodIP, options...)
	if err != nil {
		return nil, fmt.Errorf("failed to create taskSet sandbox client: %w", err)
	}
	return sandboxClient, nil
}

func (r *RunReconciler) teardownWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	kubernetesSandbox *sandboxv1beta1.Sandbox,
) bool {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", pool.taskSetName, "sandbox", warm.sandboxName)
	warm.state = v1alpha1.TaskSetSandboxStateDeleting
	if warm.podUID == "" && r.ServicePortalClient != nil && kubernetesSandbox != nil {
		podName := kubernetesSandbox.Name
		if annotatedPodName := kubernetesSandbox.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; annotatedPodName != "" {
			podName = annotatedPodName
		}
		var pod corev1.Pod
		if err := r.Get(ctx, types.NamespacedName{Namespace: kubernetesSandbox.Namespace, Name: podName}, &pod); err != nil {
			if !apierrors.IsNotFound(err) {
				logger.V(1).Info("Failed to look up warm taskSet sandbox pod UID during teardown", "pod", podName, "error", err)
			}
		} else {
			warm.podUID = pod.UID
		}
	}
	if warm.podUID != "" {
		r.unmarkServicePortalPodBound(warm.podUID)
	}

	sandboxNamespace := r.sandboxNamespace()
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: warm.sandboxName}
	target := kubernetesSandbox
	if target == nil {
		target = &sandboxv1beta1.Sandbox{
			ObjectMeta: metav1.ObjectMeta{
				Name:      warm.sandboxName,
				Namespace: sandboxNamespace,
			},
		}
	}

	deleteErr := r.Delete(ctx, target)
	if deleteErr != nil && !apierrors.IsNotFound(deleteErr) {
		logger.Error(deleteErr, "Failed to delete warm taskSet sandbox")
		return false
	}

	r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, pool.taskSetName, warm.sandboxID, sandboxKey)
	delete(pool.sandboxes, warm.sandboxID)
	logger.Info("Deleted warm taskSet sandbox")
	return true
}

func (r *RunReconciler) recordTaskSetSetupFailure(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	kubernetesSandbox *sandboxv1beta1.Sandbox,
	reason string,
) {
	boundedReason := truncateMessage(reason, r.maxMessageBytes())
	pool.consecutiveSetupFailures++
	pool.lastSetupFailureMessage = boundedReason
	warm.lastErrorMessage = boundedReason
	r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
}

func (r *RunReconciler) ensureTaskSetServicePortalBound(
	ctx context.Context,
	run *v1alpha1.Run,
	pod *corev1.Pod,
) (bool, error) {
	if r.ServicePortalClient == nil || pod == nil || r.isServicePortalPodBound(pod.UID) {
		return false, nil
	}
	if pod.Spec.NodeName == "" {
		return true, nil
	}
	r.cfgMu.RLock()
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()

	bindContext, bindCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	policy, secrets, modelCredential, prepareErr := r.prepareServicePortalBindingForTaskSet(bindContext, run, servicePortalOptions)
	if prepareErr != nil {
		bindCancel()
		return false, prepareErr
	}
	bindErr := r.bindServicePortalPolicy(bindContext, string(pod.UID), policy, secrets, modelCredential)
	bindCancel()
	if bindErr != nil {
		return false, bindErr
	}
	r.markServicePortalPodBound(pod.UID)
	return false, nil
}

func countReadyPendingTasksByTaskSet(
	tasks []v1alpha1.TaskStatus,
	plan *taskSetPlan,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
) map[string]int {
	counts := make(map[string]int)
	for _, task := range tasks {
		if task.Phase != v1alpha1.TaskPhasePending {
			continue
		}
		taskSetName, pooled := plan.pooledTaskSetByTaskID[task.ID]
		if !pooled {
			continue
		}
		if !isTaskPrebuildReady(task.ID, taskSetName, plan, prebuildPhases) {
			continue
		}
		counts[taskSetName]++
	}
	return counts
}

func isTaskPrebuildReady(
	taskID string,
	taskSetName string,
	plan *taskSetPlan,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
) bool {
	if taskSet, exists := plan.taskSetsByName[taskSetName]; exists && taskSet.Prebuild != "" {
		if prebuildPhases[taskSet.Prebuild] != v1alpha1.PrebuildPhaseCompleted {
			return false
		}
	}
	if manifestTask, exists := plan.manifestTasksByID[taskID]; exists && manifestTask.Prebuild != "" {
		if prebuildPhases[manifestTask.Prebuild] != v1alpha1.PrebuildPhaseCompleted {
			return false
		}
	}
	return true
}

func (r *RunReconciler) observeTaskSetSandboxAndPod(
	ctx context.Context,
	warm *warmSandbox,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
) (*sandboxv1beta1.Sandbox, *corev1.Pod, error) {
	var sandboxPointer *sandboxv1beta1.Sandbox
	if listed, exists := sandboxesByName[warm.sandboxName]; exists {
		sandboxCopy := listed
		sandboxPointer = &sandboxCopy
	} else {
		var fetched sandboxv1beta1.Sandbox
		sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: warm.sandboxName}
		if err := r.uncachedReader().Get(ctx, sandboxKey, &fetched); err == nil {
			sandboxPointer = &fetched
		} else if !apierrors.IsNotFound(err) {
			return nil, nil, err
		}
	}
	if sandboxPointer == nil {
		return nil, nil, nil
	}

	podName := sandboxPointer.Name
	if annotatedPodName := sandboxPointer.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; annotatedPodName != "" {
		podName = annotatedPodName
	}
	var pod corev1.Pod
	podKey := types.NamespacedName{Namespace: sandboxPointer.Namespace, Name: podName}
	if err := r.Get(ctx, podKey, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return sandboxPointer, nil, nil
		}
		return sandboxPointer, nil, err
	}
	if !isUsableSandboxPod(&pod, sandboxPointer.UID) {
		return sandboxPointer, nil, nil
	}
	warm.podUID = pod.UID
	return sandboxPointer, &pod, nil
}

func warmSandboxPodFailureReason(sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod) string {
	if sandbox == nil {
		return "warm taskSet sandbox missing"
	}
	if !sandbox.DeletionTimestamp.IsZero() {
		return "warm taskSet sandbox is terminating"
	}
	if pod == nil {
		return "warm taskSet pod missing or terminating"
	}
	if initFailure := taskPodInitFailureMessage(pod); initFailure != "" {
		return initFailure
	}
	if pod.Status.Phase == corev1.PodFailed {
		return taskPodFailureMessage(pod)
	}
	if pod.Status.Phase == corev1.PodSucceeded {
		return "warm taskSet pod succeeded unexpectedly"
	}
	finishedCondition := meta.FindStatusCondition(sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionFinished))
	if finishedCondition != nil && finishedCondition.Status == metav1.ConditionTrue {
		return fmt.Sprintf("warm taskSet sandbox finished unexpectedly: %s", finishedCondition.Message)
	}
	return ""
}

func collectTrackedTaskSetSandboxNames(runPools *runTaskSetPools) map[string]struct{} {
	trackedNames := make(map[string]struct{})
	for _, pool := range runPools.pools {
		for _, warm := range pool.sandboxes {
			trackedNames[warm.sandboxName] = struct{}{}
		}
	}
	return trackedNames
}

func (r *RunReconciler) reconcileExistingTaskSetPools(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	plan *taskSetPlan,
) (taskSetReconcileResult, error) {
	var result taskSetReconcileResult
	if !plan.hasPooledTasks() && len(run.Status.TaskSetPools) == 0 {
		return result, nil
	}

	logger := log.FromContext(ctx).WithValues("run", run.Name)
	runPools := taskSetPoolsFromStatus(run.Status.TaskSetPools)

	// 1. List existing RoleTaskSet sandboxes in the sandbox namespace.
	// Adopt tracked sandboxes from run.Status.TaskSetPools regardless of AnnotationControllerInstance
	// so warm sandboxes survive controller restarts; delete only genuinely untracked orphaned sandboxes.
	var taskSetSandboxList sandboxv1beta1.SandboxList
	if err := r.List(ctx, &taskSetSandboxList, client.InNamespace(r.sandboxNamespace()), client.MatchingLabels{
		discovery.LabelRunName:      run.Name,
		discovery.LabelRunNamespace: run.Namespace,
		discovery.LabelRole:         discovery.RoleTaskSet,
	}); err != nil {
		return result, err
	}

	trackedNames := collectTrackedTaskSetSandboxNames(runPools)
	hasUntrackedSandbox := false
	for i := range taskSetSandboxList.Items {
		if _, isTracked := trackedNames[taskSetSandboxList.Items[i].Name]; !isTracked {
			hasUntrackedSandbox = true
			break
		}
	}

	if hasUntrackedSandbox {
		var freshRun v1alpha1.Run
		if err := r.uncachedReader().Get(ctx, req.NamespacedName, &freshRun); err != nil {
			if apierrors.IsNotFound(err) {
				return result, nil
			}
			return result, err
		}
		if !freshRun.DeletionTimestamp.IsZero() || freshRun.Status.Phase != v1alpha1.RunPhaseRunning {
			freshRun.DeepCopyInto(run)
			result.stateChanged = true
			return result, nil
		}
		if freshRun.ResourceVersion != run.ResourceVersion || !equality.Semantic.DeepEqual(freshRun.Status, run.Status) {
			freshRun.DeepCopyInto(run)
			runPools = taskSetPoolsFromStatus(run.Status.TaskSetPools)
			trackedNames = collectTrackedTaskSetSandboxNames(runPools)
		}
	}

	now := r.now()
	gracePeriod := r.taskGracePeriod()
	sandboxesByName := make(map[string]sandboxv1beta1.Sandbox, len(taskSetSandboxList.Items))
	for i := range taskSetSandboxList.Items {
		sandbox := taskSetSandboxList.Items[i]
		_, isTracked := trackedNames[sandbox.Name]
		if !isTracked {
			taskSetName := sandbox.Annotations[discovery.AnnotationTaskSetName]
			if !sandbox.CreationTimestamp.IsZero() {
				sandboxAge := now.Sub(sandbox.CreationTimestamp.Time)
				if sandboxAge < gracePeriod {
					remaining := gracePeriod - sandboxAge
					if remaining > gracePeriod {
						remaining = gracePeriod
					}
					result.waitingInGracePeriod = true
					if result.minGraceRemaining == 0 || remaining < result.minGraceRemaining {
						result.minGraceRemaining = remaining
					}
					logger.V(1).Info("Untracked taskSet sandbox within grace period; deferring orphan cleanup",
						"sandbox", sandbox.Name, "taskSet", taskSetName, "age", sandboxAge, "gracePeriod", gracePeriod)
					continue
				}
			}
			sandboxKey := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}
			sandboxID := sandbox.Annotations[discovery.AnnotationTaskSetSandboxID]
			if err := r.Delete(ctx, &sandbox); err != nil && !apierrors.IsNotFound(err) {
				logger.Error(err, "Failed to delete orphaned taskSet sandbox", "sandbox", sandbox.Name)
			}
			r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, sandboxID, sandboxKey)
			logger.Info("Deleted orphaned taskSet sandbox", "sandbox", sandbox.Name, "taskSet", taskSetName)
			continue
		}
		sandboxesByName[sandbox.Name] = sandbox
	}

	// 2. Recover any Running pooled tasks that are not owned by an active Busy warm sandbox.
	ownedRunningTasks := make(map[string]struct{})
	for _, pool := range runPools.pools {
		for _, warm := range pool.sandboxes {
			if warm.state == v1alpha1.TaskSetSandboxStateBusy && warm.currentTaskID != "" {
				ownedRunningTasks[warm.currentTaskID] = struct{}{}
			}
		}
	}

	orphanDecisions := make(map[string]runningTaskDecision)
	for _, task := range run.Status.Tasks {
		if task.Phase != v1alpha1.TaskPhaseRunning || !plan.isPooledTask(task.ID) {
			continue
		}
		if _, owned := ownedRunningTasks[task.ID]; owned {
			continue
		}
		rescued, rescueErr := r.probeTaskRescue(ctx, run, task)
		if rescueErr != nil {
			logger.V(1).Info("Failed to probe artifact sink for pooled task rescue", "task", task.ID, "error", rescueErr)
		}
		if rescued != nil {
			orphanDecisions[task.ID] = runningTaskDecision{
				action:  runningTaskActionRescue,
				rescued: rescued,
			}
		} else {
			orphanDecisions[task.ID] = runningTaskDecision{
				action:          runningTaskActionRestart,
				restartReason:   "controller restart",
				countsAsFailure: false,
			}
		}
	}
	if len(orphanDecisions) > 0 {
		statusNow := metav1.NewTime(r.now())
		if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyRunningTaskDecisions(status, orphanDecisions, statusNow)
		}); err != nil {
			return result, err
		}
		applyRunningTaskDecisions(&run.Status, orphanDecisions, statusNow)
		result.hasStatusUpdates = true
	}

	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	pendingReadyByTaskSet := countReadyPendingTasksByTaskSet(run.Status.Tasks, plan, prebuildPhases)
	tasksByID := make(map[string]v1alpha1.TaskStatus, len(run.Status.Tasks))
	for _, task := range run.Status.Tasks {
		tasksByID[task.ID] = task
	}

	now = r.now()
	maxMessageBytes := r.maxMessageBytes()

	busyTaskDecisions := make(map[string]runningTaskDecision)
	completedTaskResults := make(map[string]taskExecutionResult)
	var completedTransitions []completedWarmTaskTransition

	// 3. Advance every existing warm sandbox.
	for _, taskSetName := range runPools.sortedPoolNames() {
		pool := runPools.pools[taskSetName]
		taskSet, taskSetExists := plan.taskSetsByName[taskSetName]
		if !taskSetExists {
			for _, sandboxID := range pool.sortedSandboxIDs() {
				warm := pool.sandboxes[sandboxID]
				var kubernetesSandbox *sandboxv1beta1.Sandbox
				if listed, exists := sandboxesByName[warm.sandboxName]; exists {
					copied := listed
					kubernetesSandbox = &copied
				}
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				result.stateChanged = true
			}
			continue
		}

		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm, exists := pool.sandboxes[sandboxID]
			if !exists {
				continue
			}

			switch warm.state {
			case v1alpha1.TaskSetSandboxStateDeleting, v1alpha1.TaskSetSandboxStateUnhealthy:
				var kubernetesSandbox *sandboxv1beta1.Sandbox
				if listed, ok := sandboxesByName[warm.sandboxName]; ok {
					copied := listed
					kubernetesSandbox = &copied
				}
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				result.stateChanged = true

			case v1alpha1.TaskSetSandboxStateBooting:
				if pendingReadyByTaskSet[taskSetName] == 0 {
					var kubernetesSandbox *sandboxv1beta1.Sandbox
					if listed, ok := sandboxesByName[warm.sandboxName]; ok {
						copied := listed
						kubernetesSandbox = &copied
					}
					r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
					result.stateChanged = true
					continue
				}
				r.reconcileBootingWarmSandbox(ctx, run, pool, warm, taskSet, sandboxesByName, now, gracePeriod, &result)

			case v1alpha1.TaskSetSandboxStateSettingUp:
				if pendingReadyByTaskSet[taskSetName] == 0 {
					var kubernetesSandbox *sandboxv1beta1.Sandbox
					if listed, ok := sandboxesByName[warm.sandboxName]; ok {
						copied := listed
						kubernetesSandbox = &copied
					}
					r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
					result.stateChanged = true
					continue
				}
				r.reconcileSettingUpWarmSandbox(ctx, run, pool, warm, taskSet, sandboxesByName, now, &result)

			case v1alpha1.TaskSetSandboxStateBusy:
				transition := r.reconcileBusyWarmSandbox(
					ctx,
					run,
					pool,
					warm,
					taskSet,
					plan,
					tasksByID,
					sandboxesByName,
					now,
					maxMessageBytes,
					busyTaskDecisions,
					completedTaskResults,
					&result,
				)
				if transition != nil {
					completedTransitions = append(completedTransitions, *transition)
				}

			case v1alpha1.TaskSetSandboxStateResetting:
				if pendingReadyByTaskSet[taskSetName] == 0 {
					var kubernetesSandbox *sandboxv1beta1.Sandbox
					if listed, ok := sandboxesByName[warm.sandboxName]; ok {
						copied := listed
						kubernetesSandbox = &copied
					}
					r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
					result.stateChanged = true
					continue
				}
				r.reconcileResettingWarmSandbox(ctx, run, pool, warm, taskSet, sandboxesByName, now, &result)

			case v1alpha1.TaskSetSandboxStateIdle:
				kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
				if observeErr != nil {
					logger.Error(observeErr, "Failed to observe idle warm taskSet sandbox", "sandbox", warm.sandboxName)
					result.waitingForPod = true
					continue
				}
				if reason := warmSandboxPodFailureReason(kubernetesSandbox, pod); reason != "" {
					logger.Info("Idle warm taskSet sandbox became unhealthy; deleting", "sandbox", warm.sandboxName, "reason", reason)
					r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
					result.stateChanged = true
					continue
				}
				waitingForNode, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, pod)
				if waitingForNode {
					result.waitingForPod = true
					continue
				}
				if bindErr != nil {
					logger.Error(bindErr, "Failed to bind service portal policy for idle taskSet sandbox; deleting", "sandbox", warm.sandboxName, "podUID", pod.UID)
					r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
					result.stateChanged = true
					continue
				}
			}
		}
	}

	// 4. Persist task restarts/failures and execution results FIRST before resetting or draining sandboxes.
	if len(busyTaskDecisions) > 0 {
		desiredPools := runPools.toStatus()
		statusNow := metav1.NewTime(r.now())
		if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyRunningTaskDecisions(status, busyTaskDecisions, statusNow)
			status.TaskSetPools = cloneTaskSetPoolStatuses(desiredPools)
		}); err != nil {
			return result, err
		}
		applyRunningTaskDecisions(&run.Status, busyTaskDecisions, statusNow)
		run.Status.TaskSetPools = desiredPools
		result.hasStatusUpdates = true
	}

	if len(completedTaskResults) > 0 {
		executionDecisions := decideExecutionResults(run.Status.Tasks, completedTaskResults)
		deadlineExceeded := r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline)
		desiredPools := runPools.toStatus()
		statusNow := metav1.NewTime(r.now())
		if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
			applyExecutionResultDecisions(status, run.Spec, executionDecisions, statusNow)
			status.TaskSetPools = cloneTaskSetPoolStatuses(desiredPools)
			if deadlineExceeded {
				r.markDeadlineCutOff(status, generation, completedTaskResults)
			}
		}); err != nil {
			return result, err
		}
		applyExecutionResultDecisions(&run.Status, run.Spec, executionDecisions, statusNow)
		run.Status.TaskSetPools = desiredPools
		result.hasStatusUpdates = true
		if deadlineExceeded {
			r.markDeadlineCutOff(&run.Status, run.Generation, completedTaskResults)
			result.deadlineExceeded = true
			return result, nil
		}
	}

	// Recompute pending ready counts now that completed/restarted task statuses are persisted.
	pendingReadyByTaskSet = countReadyPendingTasksByTaskSet(run.Status.Tasks, plan, prebuildPhases)

	// 5. Transition sandboxes whose tasks just completed into Resetting, Idle, or Drained.
	for _, transition := range completedTransitions {
		warm := transition.sandbox
		warm.currentTaskID = ""
		warm.executionID = ""
		warm.stepStartedAt = nil

		if transition.markUnhealthy {
			r.teardownWarmSandbox(ctx, run, transition.pool, warm, transition.kubernetesObject)
			result.stateChanged = true
			continue
		}

		if pendingReadyByTaskSet[transition.taskSet.Name] == 0 {
			r.teardownWarmSandbox(ctx, run, transition.pool, warm, transition.kubernetesObject)
			result.stateChanged = true
			continue
		}

		if len(transition.taskSet.ResetCommand) == 0 {
			warm.state = v1alpha1.TaskSetSandboxStateIdle
			result.stateChanged = true
			continue
		}

		r.startWarmSandboxReset(ctx, run, transition.pool, warm, transition.taskSet, transition.kubernetesObject, transition.pod, &result)
	}

	// 6. Fail remaining pending tasks for any taskSet that has exhausted consecutive setup failures.
	if err := r.failExhaustedTaskSets(ctx, req, run, runPools, plan, sandboxesByName, maxMessageBytes, &result); err != nil {
		return result, err
	}

	// Recompute pending ready counts after failing exhausted taskSets.
	pendingReadyByTaskSet = countReadyPendingTasksByTaskSet(run.Status.Tasks, plan, prebuildPhases)

	// 7. Lease eligible ready pending tasks to Idle warm sandboxes, and drain excess Idle sandboxes.
	if !r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		if err := r.leasePendingTasksToIdleSandboxes(ctx, req, run, runPools, plan, prebuildPhases, sandboxesByName, &result); err != nil {
			return result, err
		}
	}

	// 8. Final drain sweep: delete any non-Busy warm sandboxes for taskSets with zero remaining ready pending tasks.
	pendingReadyByTaskSet = countReadyPendingTasksByTaskSet(run.Status.Tasks, plan, prebuildPhases)
	for _, taskSetName := range runPools.sortedPoolNames() {
		if pendingReadyByTaskSet[taskSetName] > 0 {
			continue
		}
		pool := runPools.pools[taskSetName]
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm := pool.sandboxes[sandboxID]
			if warm.state == v1alpha1.TaskSetSandboxStateBusy {
				continue
			}
			var kubernetesSandbox *sandboxv1beta1.Sandbox
			if listed, ok := sandboxesByName[warm.sandboxName]; ok {
				copied := listed
				kubernetesSandbox = &copied
			}
			r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
			result.stateChanged = true
		}
	}

	if err := r.persistTaskSetPoolsStatus(ctx, req.NamespacedName, run, runPools); err != nil {
		return result, err
	}

	result.activeWarmSandboxCount = runPools.activeSandboxCount()
	return result, nil
}

func (r *RunReconciler) reconcileBootingWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestTaskSet,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	gracePeriod time.Duration,
	result *taskSetReconcileResult,
) {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe booting warm taskSet sandbox")
		result.waitingForPod = true
		return
	}
	if kubernetesSandbox == nil {
		elapsed := gracePeriod
		if warm.createdAt != nil && !warm.createdAt.IsZero() {
			elapsed = now.Sub(warm.createdAt.Time)
		}
		if elapsed < gracePeriod {
			remaining := gracePeriod - elapsed
			result.waitingInGracePeriod = true
			if result.minGraceRemaining == 0 || remaining < result.minGraceRemaining {
				result.minGraceRemaining = remaining
			}
			return
		}
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, nil, fmt.Sprintf("taskSet %q sandbox missing while booting", taskSet.Name))
		result.stateChanged = true
		return
	}
	if pod == nil {
		result.waitingForPod = true
		return
	}

	// Bind service portal egress policy before waiting on pod readiness.
	waitingForNode, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, pod)
	if waitingForNode {
		result.waitingForPod = true
		return
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for taskSet sandbox", "podUID", pod.UID)
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, bindErr.Error())
		result.stateChanged = true
		return
	}

	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, failureReason)
		result.stateChanged = true
		return
	}

	sandboxReady := meta.IsStatusConditionTrue(kubernetesSandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionReady))
	if (!sandboxReady && !isPodReady(pod)) || pod.Status.PodIP == "" {
		result.waitingForPod = true
		return
	}

	// Pod is Ready with a PodIP.
	if len(taskSet.SetupCommand) == 0 {
		warm.state = v1alpha1.TaskSetSandboxStateIdle
		warm.executionID = ""
		warm.stepStartedAt = nil
		pool.consecutiveSetupFailures = 0
		pool.lastSetupFailureMessage = ""
		result.stateChanged = true
		return
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		logger.Error(clientErr, "Failed to connect to warm taskSet sandbox for setupCommand")
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("failed to connect to taskSet %q sandbox: %v", taskSet.Name, clientErr))
		result.stateChanged = true
		return
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after starting setup", "error", closeErr)
		}
	}()

	setupExecutionID := fmt.Sprintf("%s-setup", warm.sandboxName)
	workingDirectory := taskSetCommandWorkingDirectory(run, taskSet.Workdir)
	startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	startErr := sandboxClient.StartAsync(startContext, setupExecutionID, sandboxclient.ProcessConfig{
		Command: taskSet.SetupCommand,
		Cwd:     workingDirectory,
	})
	startCancel()
	if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
		logger.Error(startErr, "Failed to start taskSet setupCommand", "executionID", setupExecutionID)
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("failed to start taskSet %q setupCommand: %v", taskSet.Name, startErr))
		result.stateChanged = true
		return
	}

	logger.Info("Started async taskSet setupCommand", "executionID", setupExecutionID, "command", taskSet.SetupCommand, "cwd", workingDirectory)
	stepStartedAt := metav1.NewTime(r.now())
	warm.state = v1alpha1.TaskSetSandboxStateSettingUp
	warm.executionID = setupExecutionID
	warm.stepStartedAt = &stepStartedAt
	result.pollingAsync = true
}

func (r *RunReconciler) reconcileSettingUpWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestTaskSet,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	result *taskSetReconcileResult,
) {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe setting-up warm taskSet sandbox")
		result.waitingForPod = true
		return
	}
	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, failureReason)
		result.stateChanged = true
		return
	}
	waitingForNode, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, pod)
	if waitingForNode {
		result.waitingForPod = true
		return
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for setting-up taskSet sandbox", "podUID", pod.UID)
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, bindErr.Error())
		result.stateChanged = true
		return
	}

	setupTimeout := r.effectiveTaskSetSetupTimeout(taskSet)
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() && !now.Before(warm.stepStartedAt.Add(setupTimeout)) {
		failureMessage := fmt.Sprintf("taskSet %q setupCommand timed out after %s", taskSet.Name, formatTaskDuration(setupTimeout))
		logger.Info("Warm taskSet sandbox setupCommand timed out", "timeout", setupTimeout)
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, failureMessage)
		result.stateChanged = true
		return
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("failed to connect to taskSet %q sandbox during setup: %v", taskSet.Name, clientErr))
		result.stateChanged = true
		return
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after polling setup", "error", closeErr)
		}
	}()

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, warm.executionID)
	pollCancel()
	if pollErr != nil {
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("failed to poll taskSet %q setupCommand: %v", taskSet.Name, pollErr))
		result.stateChanged = true
		return
	}
	if pollStatus == nil {
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("empty poll status for taskSet %q setupCommand", taskSet.Name))
		result.stateChanged = true
		return
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		result.pollingAsync = true
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			stderrTail := extractStderrTail(pollStatus.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			failureMessage := fmt.Sprintf("taskSet %q setupCommand exited with code %d", taskSet.Name, pollStatus.ExitCode)
			if stderrTail != "" {
				failureMessage = fmt.Sprintf("%s: %s", failureMessage, stderrTail)
			}
			logger.Info("Warm taskSet sandbox setupCommand failed", "exitCode", pollStatus.ExitCode)
			r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, failureMessage)
			result.stateChanged = true
			return
		}
		logger.Info("Warm taskSet sandbox setupCommand completed successfully")
		warm.state = v1alpha1.TaskSetSandboxStateIdle
		warm.executionID = ""
		warm.stepStartedAt = nil
		pool.consecutiveSetupFailures = 0
		pool.lastSetupFailureMessage = ""
		result.stateChanged = true
	case sandboxclient.AsyncTaskNotFound:
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("taskSet %q setupCommand execution %q not found in sandbox", taskSet.Name, warm.executionID))
		result.stateChanged = true
	default:
		r.recordTaskSetSetupFailure(ctx, run, pool, warm, kubernetesSandbox, fmt.Sprintf("unexpected async state %q for taskSet %q setupCommand", pollStatus.State, taskSet.Name))
		result.stateChanged = true
	}
}

func (r *RunReconciler) reconcileBusyWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestTaskSet,
	plan *taskSetPlan,
	tasksByID map[string]v1alpha1.TaskStatus,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	maxMessageBytes int,
	busyTaskDecisions map[string]runningTaskDecision,
	completedTaskResults map[string]taskExecutionResult,
	result *taskSetReconcileResult,
) *completedWarmTaskTransition {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName, "task", warm.currentTaskID)
	task, taskExists := tasksByID[warm.currentTaskID]
	if !taskExists || task.Phase != v1alpha1.TaskPhaseRunning {
		kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
		markUnhealthy := observeErr != nil || warmSandboxPodFailureReason(kubernetesSandbox, pod) != ""
		if observeErr != nil {
			logger.Error(observeErr, "Failed to observe warm taskSet sandbox for non-running task; marking unhealthy")
		}
		return &completedWarmTaskTransition{
			pool:             pool,
			sandbox:          warm,
			taskSet:          taskSet,
			kubernetesObject: kubernetesSandbox,
			pod:              pod,
			markUnhealthy:    markUnhealthy,
		}
	}

	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe busy warm taskSet sandbox")
		result.waitingForPod = true
		return nil
	}

	handleInfrastructureFailure := func(reason string) *completedWarmTaskTransition {
		logger.Info("Busy warm taskSet sandbox became unhealthy; tearing down and retrying task", "reason", reason)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		busyTaskDecisions[task.ID] = decideInfrastructureFailure(task, reason, nil, nil, false, maxMessageBytes)
		result.stateChanged = true
		return nil
	}

	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		return handleInfrastructureFailure(failureReason)
	}
	waitingForNode, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, pod)
	if waitingForNode {
		result.waitingForPod = true
		return nil
	}
	if bindErr != nil {
		return handleInfrastructureFailure(bindErr.Error())
	}

	if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		result.deadlineExceeded = true
		return nil
	}

	manifestTask, manifestExists := plan.manifestTasksByID[task.ID]
	if !manifestExists {
		finishedAt := metav1.NewTime(now)
		completedTaskResults[task.ID] = taskExecutionResult{
			taskID:      task.ID,
			phase:       v1alpha1.TaskPhaseFailed,
			message:     fmt.Sprintf("task %q not found in manifest", task.ID),
			sampleRange: EffectiveSampleRange(run.Spec),
			finishedAt:  &finishedAt,
		}
		return &completedWarmTaskTransition{
			pool:             pool,
			sandbox:          warm,
			taskSet:          taskSet,
			kubernetesObject: kubernetesSandbox,
			pod:              pod,
		}
	}

	effectiveRange := EffectiveSampleRange(run.Spec)
	cohort := manifestTask.Cohort
	if cohort == "" {
		cohort = v1alpha1.DefaultCohort
	}
	effectiveTimeoutSeconds := task.TimeoutSeconds
	if effectiveTimeoutSeconds <= 0 {
		effectiveTimeoutSeconds = r.effectiveTaskCommandTimeoutSeconds(manifestTask, run.Status.ExecutionDeadline)
	}
	effectiveResources := &v1alpha1.TaskResources{Limits: discovery.TaskResourceLimits(manifestTask)}

	recordTaskResult := func(taskResult taskExecutionResult, markUnhealthy bool) *completedWarmTaskTransition {
		taskResult.taskID = task.ID
		taskResult.cohort = cohort
		if taskResult.timeoutSeconds == 0 {
			taskResult.timeoutSeconds = effectiveTimeoutSeconds
		}
		if taskResult.resources == nil {
			taskResult.resources = effectiveResources
		}
		if taskResult.sampleRange == nil {
			taskResult.sampleRange = effectiveRange
		}
		if taskResult.finishedAt == nil {
			finishedAt := metav1.NewTime(r.now())
			taskResult.finishedAt = &finishedAt
		}
		if taskResult.phase == v1alpha1.TaskPhaseFailed && r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			taskResult.cutOff = true
		}
		completedTaskResults[task.ID] = taskResult
		return &completedWarmTaskTransition{
			pool:             pool,
			sandbox:          warm,
			taskSet:          taskSet,
			kubernetesObject: kubernetesSandbox,
			pod:              pod,
			markUnhealthy:    markUnhealthy,
		}
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		if status.Code(clientErr) == codes.Unauthenticated {
			return recordTaskResult(taskExecutionResult{
				phase:   v1alpha1.TaskPhaseFailed,
				message: fmt.Sprintf("step task command failed: unauthenticated: %v", clientErr),
			}, true)
		}
		return handleInfrastructureFailure(fmt.Sprintf("failed to connect to taskSet sandbox: %v", clientErr))
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after polling task", "error", closeErr)
		}
	}()

	// Enforce per-task timeout.
	taskTimeout := r.executionStepTimeout()
	if task.TimeoutSeconds > 0 {
		taskTimeout = time.Duration(task.TimeoutSeconds) * time.Second
	} else if manifestTask.TimeoutSeconds != nil {
		taskTimeout = time.Duration(*manifestTask.TimeoutSeconds) * time.Second
	}
	var startTime time.Time
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() {
		startTime = warm.stepStartedAt.Time
	} else if task.StartedAt != nil {
		startTime = task.StartedAt.Time
	}
	if !startTime.IsZero() && !now.Before(startTime.Add(taskTimeout)) {
		timedOutResult := taskExecutionResult{
			phase:     v1alpha1.TaskPhaseFailed,
			message:   "step task command failed: sandbox did not report completion",
			artifacts: r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient),
		}
		// Mark sandbox unhealthy after task timeout so a still-running background process
		// cannot pollute subsequent tasks.
		return recordTaskResult(timedOutResult, true)
	}

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, warm.executionID)
	pollCancel()
	if pollErr != nil {
		if r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return recordTaskResult(taskExecutionResult{phase: v1alpha1.TaskPhaseFailed, cutOff: true}, true)
		}
		if status.Code(pollErr) == codes.Unauthenticated {
			return recordTaskResult(taskExecutionResult{
				phase:   v1alpha1.TaskPhaseFailed,
				message: fmt.Sprintf("step task command failed: unauthenticated: %v", pollErr),
			}, true)
		}
		return handleInfrastructureFailure(fmt.Sprintf("failed to poll async task %q: %v", warm.executionID, pollErr))
	}
	if pollStatus == nil {
		return handleInfrastructureFailure(fmt.Sprintf("empty poll status for async task %q", warm.executionID))
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		result.pollingAsync = true
		return nil
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			executeResult := &sandboxclient.ExecuteResult{
				ExitCode: pollStatus.ExitCode,
				Stdout:   pollStatus.Stdout,
				Stderr:   pollStatus.Stderr,
			}
			failedResult, _ := r.handleStepExecutionFailure(ctx, run.Name, "task command", false, executeResult, nil, task.ID, effectiveRange)
			failedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
			return recordTaskResult(failedResult, false)
		}
		if startTime.IsZero() {
			startTime = now
		}
		finalizedResult := r.finalizeSandboxTaskResult(
			ctx,
			run,
			task.ID,
			sandboxClient,
			effectiveRange,
			startTime,
			effectiveTimeoutSeconds,
			effectiveResources,
			agentPhaseOutcome{},
			nil,
		)
		finalizedResult.artifacts = r.captureTaskExtraArtifacts(ctx, run, task.ID, sandboxClient)
		return recordTaskResult(finalizedResult, false)
	case sandboxclient.AsyncTaskNotFound:
		return handleInfrastructureFailure(fmt.Sprintf("async task %q not found in warm sandbox", warm.executionID))
	default:
		return handleInfrastructureFailure(fmt.Sprintf("unexpected async task state %q for %q", pollStatus.State, warm.executionID))
	}
}

func (r *RunReconciler) startWarmSandboxReset(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestTaskSet,
	kubernetesSandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
	result *taskSetReconcileResult,
) {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		logger.Info("Warm taskSet sandbox unhealthy before reset; deleting", "reason", failureReason)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		logger.Error(clientErr, "Failed to connect to warm taskSet sandbox for resetCommand; deleting")
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after starting reset", "error", closeErr)
		}
	}()

	warm.resetCount++
	resetExecutionID := fmt.Sprintf("%s-reset-%d", warm.sandboxName, warm.resetCount)
	workingDirectory := taskSetCommandWorkingDirectory(run, taskSet.Workdir)
	startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	startErr := sandboxClient.StartAsync(startContext, resetExecutionID, sandboxclient.ProcessConfig{
		Command: taskSet.ResetCommand,
		Cwd:     workingDirectory,
	})
	startCancel()
	if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
		logger.Error(startErr, "Failed to start taskSet resetCommand; deleting sandbox", "executionID", resetExecutionID)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}

	logger.Info("Started async taskSet resetCommand", "executionID", resetExecutionID, "command", taskSet.ResetCommand, "cwd", workingDirectory)
	stepStartedAt := metav1.NewTime(r.now())
	warm.state = v1alpha1.TaskSetSandboxStateResetting
	warm.executionID = resetExecutionID
	warm.stepStartedAt = &stepStartedAt
	result.pollingAsync = true
}

func (r *RunReconciler) reconcileResettingWarmSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	pool *taskSetPool,
	warm *warmSandbox,
	taskSet v1alpha1.ManifestTaskSet,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	now time.Time,
	result *taskSetReconcileResult,
) {
	logger := log.FromContext(ctx).WithValues("run", run.Name, "taskSet", taskSet.Name, "sandbox", warm.sandboxName)
	kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
	if observeErr != nil {
		logger.Error(observeErr, "Failed to observe resetting warm taskSet sandbox")
		result.waitingForPod = true
		return
	}
	if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
		logger.Info("Resetting warm taskSet sandbox became unhealthy; deleting", "reason", failureReason)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}
	waitingForNode, bindErr := r.ensureTaskSetServicePortalBound(ctx, run, pod)
	if waitingForNode {
		result.waitingForPod = true
		return
	}
	if bindErr != nil {
		logger.Error(bindErr, "Failed to bind service portal policy for resetting taskSet sandbox; deleting", "podUID", pod.UID)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}

	resetTimeout := r.effectiveTaskSetResetTimeout(taskSet)
	if warm.stepStartedAt != nil && !warm.stepStartedAt.IsZero() && !now.Before(warm.stepStartedAt.Add(resetTimeout)) {
		logger.Info("Warm taskSet sandbox resetCommand timed out; deleting sandbox", "timeout", resetTimeout)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}

	clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSet.Name, warm.sandboxID, kubernetesSandbox, pod)
	clientCancel()
	if clientErr != nil {
		logger.Error(clientErr, "Failed to connect to resetting warm taskSet sandbox; deleting")
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.V(1).Info("Failed to close taskSet sandbox client after polling reset", "error", closeErr)
		}
	}()

	pollContext, pollCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	pollStatus, pollErr := sandboxClient.PollAsync(pollContext, warm.executionID)
	pollCancel()
	if pollErr != nil {
		logger.Error(pollErr, "Failed to poll taskSet resetCommand; deleting sandbox")
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}
	if pollStatus == nil {
		logger.Info("Empty poll status for taskSet resetCommand; deleting sandbox")
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
		return
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		result.pollingAsync = true
	case sandboxclient.AsyncTaskCompleted:
		if pollStatus.ExitCode != 0 {
			stderrTail := extractStderrTail(pollStatus.Stderr, r.maxStderrLines(), discovery.MaxStderrTailBytes)
			logger.Info("Warm taskSet sandbox resetCommand failed; tearing down for replacement", "exitCode", pollStatus.ExitCode, "stderr", stderrTail)
			r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
			result.stateChanged = true
			return
		}
		logger.Info("Warm taskSet sandbox resetCommand completed successfully")
		warm.state = v1alpha1.TaskSetSandboxStateIdle
		warm.executionID = ""
		warm.stepStartedAt = nil
		result.stateChanged = true
	case sandboxclient.AsyncTaskNotFound:
		logger.Info("Warm taskSet sandbox resetCommand execution not found; deleting sandbox", "executionID", warm.executionID)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
	default:
		logger.Info("Unexpected async state for taskSet resetCommand; deleting sandbox", "state", pollStatus.State)
		r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
		result.stateChanged = true
	}
}

func (r *RunReconciler) failExhaustedTaskSets(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	runPools *runTaskSetPools,
	plan *taskSetPlan,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	maxMessageBytes int,
	result *taskSetReconcileResult,
) error {
	maxSetupFailures := r.maxTaskSetSetupFailures()
	failedTasks := make(map[string]string)

	for _, taskSetName := range runPools.sortedPoolNames() {
		pool := runPools.pools[taskSetName]
		if int(pool.consecutiveSetupFailures) < maxSetupFailures {
			continue
		}
		failureMessage := fmt.Sprintf("taskSet %q setup failed after %d attempts", taskSetName, pool.consecutiveSetupFailures)
		if pool.lastSetupFailureMessage != "" {
			failureMessage = fmt.Sprintf("%s: %s", failureMessage, pool.lastSetupFailureMessage)
		}
		boundedMessage := truncateMessage(failureMessage, maxMessageBytes)

		for _, task := range run.Status.Tasks {
			if task.Phase != v1alpha1.TaskPhasePending {
				continue
			}
			if plan.pooledTaskSetByTaskID[task.ID] == taskSetName {
				failedTasks[task.ID] = boundedMessage
			}
		}

		// Drain any non-busy sandboxes in this exhausted pool.
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm := pool.sandboxes[sandboxID]
			if warm.state == v1alpha1.TaskSetSandboxStateBusy {
				continue
			}
			var kubernetesSandbox *sandboxv1beta1.Sandbox
			if listed, ok := sandboxesByName[warm.sandboxName]; ok {
				copied := listed
				kubernetesSandbox = &copied
			}
			r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
			result.stateChanged = true
		}
	}

	if len(failedTasks) == 0 {
		return nil
	}

	desiredPools := runPools.toStatus()
	statusNow := metav1.NewTime(r.now())
	if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
		applyTaskSetSetupFailureTasks(status, failedTasks, statusNow)
		status.TaskSetPools = cloneTaskSetPoolStatuses(desiredPools)
	}); err != nil {
		return err
	}
	applyTaskSetSetupFailureTasks(&run.Status, failedTasks, statusNow)
	run.Status.TaskSetPools = desiredPools
	result.hasStatusUpdates = true
	return nil
}

func applyTaskSetSetupFailureTasks(status *v1alpha1.RunStatus, failedTasks map[string]string, now metav1.Time) {
	for i := range status.Tasks {
		failureMessage, shouldFail := failedTasks[status.Tasks[i].ID]
		if !shouldFail || status.Tasks[i].Phase != v1alpha1.TaskPhasePending {
			continue
		}
		status.Tasks[i].Phase = v1alpha1.TaskPhaseFailed
		status.Tasks[i].FinishedAt = &now
		status.Tasks[i].Message = failureMessage
	}
	status.Summary = ComputeRunSummary(status.Tasks)
}

func (r *RunReconciler) leasePendingTasksToIdleSandboxes(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	runPools *runTaskSetPools,
	plan *taskSetPlan,
	prebuildPhases map[string]v1alpha1.PrebuildPhase,
	sandboxesByName map[string]sandboxv1beta1.Sandbox,
	result *taskSetReconcileResult,
) error {
	logger := log.FromContext(ctx).WithValues("run", run.Name)
	maxMessageBytes := r.maxMessageBytes()
	startUpdates := make(map[string]taskSetTaskStartUpdate)
	claimedTasks := make(map[string]struct{})

	for _, taskSetName := range runPools.sortedPoolNames() {
		pool := runPools.pools[taskSetName]
		var idleSandboxes []*warmSandbox
		for _, sandboxID := range pool.sortedSandboxIDs() {
			warm := pool.sandboxes[sandboxID]
			if warm.state == v1alpha1.TaskSetSandboxStateIdle {
				idleSandboxes = append(idleSandboxes, warm)
			}
		}
		if len(idleSandboxes) == 0 {
			continue
		}

		// Collect eligible ready Pending tasks for this taskSet in run.Status.Tasks order.
		var pendingTasks []v1alpha1.TaskStatus
		for _, task := range run.Status.Tasks {
			if task.Phase != v1alpha1.TaskPhasePending {
				continue
			}
			if _, claimed := claimedTasks[task.ID]; claimed {
				continue
			}
			if plan.pooledTaskSetByTaskID[task.ID] != taskSetName {
				continue
			}
			if !isTaskPrebuildReady(task.ID, taskSetName, plan, prebuildPhases) {
				continue
			}
			pendingTasks = append(pendingTasks, task)
		}

		taskIndex := 0
		for _, warm := range idleSandboxes {
			// Skip any tasks that fail local manifest validation before leasing.
			var selectedTask *v1alpha1.TaskStatus
			var selectedManifestTask v1alpha1.ManifestTask
			for taskIndex < len(pendingTasks) {
				candidate := pendingTasks[taskIndex]
				taskIndex++
				manifestTask, exists := plan.manifestTasksByID[candidate.ID]
				if !exists {
					claimedTasks[candidate.ID] = struct{}{}
					startUpdates[candidate.ID] = taskSetTaskStartUpdate{
						failureMessage: truncateMessage(fmt.Sprintf("task %q not found in manifest", candidate.ID), maxMessageBytes),
					}
					continue
				}
				if err := validateTaskTimeoutSeconds(manifestTask); err != nil {
					claimedTasks[candidate.ID] = struct{}{}
					startUpdates[candidate.ID] = taskSetTaskStartUpdate{
						failureMessage: truncateMessage(err.Error(), maxMessageBytes),
					}
					continue
				}
				if err := discovery.ValidateTaskResources(manifestTask); err != nil {
					claimedTasks[candidate.ID] = struct{}{}
					startUpdates[candidate.ID] = taskSetTaskStartUpdate{
						failureMessage: truncateMessage(err.Error(), maxMessageBytes),
					}
					continue
				}
				selectedTask = &candidate
				selectedManifestTask = manifestTask
				break
			}

			kubernetesSandbox, pod, observeErr := r.observeTaskSetSandboxAndPod(ctx, warm, sandboxesByName)
			if selectedTask == nil {
				// No more pending tasks for this taskSet; drain this excess idle sandbox.
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				result.stateChanged = true
				continue
			}
			if observeErr != nil {
				logger.Error(observeErr, "Failed to observe idle warm taskSet sandbox before leasing task", "sandbox", warm.sandboxName, "task", selectedTask.ID)
				taskIndex--
				result.waitingForPod = true
				continue
			}
			if failureReason := warmSandboxPodFailureReason(kubernetesSandbox, pod); failureReason != "" {
				logger.Info("Idle warm taskSet sandbox unhealthy before leasing task; deleting", "sandbox", warm.sandboxName, "reason", failureReason)
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				taskIndex--
				result.stateChanged = true
				continue
			}

			clientContext, clientCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
			sandboxClient, clientErr := r.newTaskSetSandboxClient(clientContext, run, taskSetName, warm.sandboxID, kubernetesSandbox, pod)
			clientCancel()
			if clientErr != nil {
				logger.Error(clientErr, "Failed to connect to idle warm taskSet sandbox; deleting", "sandbox", warm.sandboxName, "task", selectedTask.ID)
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				taskIndex--
				result.stateChanged = true
				continue
			}

			// Clear /workspace/out contents before starting the task so results.json and
			// /workspace/out/logs/ never leak from the previous task.
			cleanContext, cleanCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
			cleanResult, cleanErr := executeSandboxWithTimeout(cleanContext, sandboxClient, sandboxclient.ProcessConfig{
				Command: clearWorkspaceOutCommand(),
			})
			cleanCancel()
			if cleanErr != nil || cleanResult == nil || cleanResult.ExitCode != 0 {
				exitCode := 0
				if cleanResult != nil {
					exitCode = cleanResult.ExitCode
				}
				logger.Info("Failed to clean /workspace/out on warm taskSet sandbox; deleting sandbox", "sandbox", warm.sandboxName, "exitCode", exitCode, "error", cleanErr)
				if closeErr := sandboxClient.Close(); closeErr != nil {
					logger.V(1).Info("Failed to close taskSet sandbox client after clean failure", "error", closeErr)
				}
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				taskIndex--
				result.stateChanged = true
				continue
			}

			executionID := asyncTaskExecutionID(run.Name, *selectedTask)
			workingDirectory := taskSetCommandWorkingDirectory(run, selectedManifestTask.Workdir)
			startContext, startCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
			startErr := sandboxClient.StartAsync(startContext, executionID, sandboxclient.ProcessConfig{
				Command: selectedManifestTask.Command,
				Cwd:     workingDirectory,
			})
			startCancel()
			if closeErr := sandboxClient.Close(); closeErr != nil {
				logger.V(1).Info("Failed to close taskSet sandbox client after starting task", "error", closeErr)
			}

			if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
				if status.Code(startErr) == codes.Unauthenticated {
					claimedTasks[selectedTask.ID] = struct{}{}
					startUpdates[selectedTask.ID] = taskSetTaskStartUpdate{
						failureMessage: truncateMessage(fmt.Sprintf("step task command failed: unauthenticated: %v", startErr), maxMessageBytes),
					}
					r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
					result.stateChanged = true
					continue
				}
				logger.Error(startErr, "Failed to start async task on warm taskSet sandbox; deleting sandbox", "sandbox", warm.sandboxName, "task", selectedTask.ID)
				r.teardownWarmSandbox(ctx, run, pool, warm, kubernetesSandbox)
				taskIndex--
				result.stateChanged = true
				continue
			}

			effectiveTimeoutSeconds := r.effectiveTaskCommandTimeoutSeconds(selectedManifestTask, run.Status.ExecutionDeadline)
			effectiveResources := &v1alpha1.TaskResources{Limits: discovery.TaskResourceLimits(selectedManifestTask)}
			stepStartedAt := metav1.NewTime(r.now())
			warm.state = v1alpha1.TaskSetSandboxStateBusy
			warm.currentTaskID = selectedTask.ID
			warm.executionID = executionID
			warm.stepStartedAt = &stepStartedAt

			claimedTasks[selectedTask.ID] = struct{}{}
			startUpdates[selectedTask.ID] = taskSetTaskStartUpdate{
				executionID:    executionID,
				timeoutSeconds: effectiveTimeoutSeconds,
				resources:      effectiveResources,
			}
			result.pollingAsync = true
			logger.Info("Dispatched task to warm taskSet sandbox", "taskSet", taskSetName, "sandbox", warm.sandboxName, "task", selectedTask.ID, "executionID", executionID, "cwd", workingDirectory)
		}
	}

	if len(startUpdates) == 0 {
		return nil
	}

	desiredPools := runPools.toStatus()
	statusNow := metav1.NewTime(r.now())
	if err := r.updateRunStatus(ctx, req.NamespacedName, func(status *v1alpha1.RunStatus, generation int64) {
		applyTaskSetTaskStartUpdates(status, startUpdates, statusNow)
		status.TaskSetPools = cloneTaskSetPoolStatuses(desiredPools)
	}); err != nil {
		return err
	}
	applyTaskSetTaskStartUpdates(&run.Status, startUpdates, statusNow)
	run.Status.TaskSetPools = desiredPools
	result.hasStatusUpdates = true
	return nil
}

func applyTaskSetTaskStartUpdates(status *v1alpha1.RunStatus, updates map[string]taskSetTaskStartUpdate, now metav1.Time) {
	for i := range status.Tasks {
		update, hasUpdate := updates[status.Tasks[i].ID]
		if !hasUpdate || status.Tasks[i].Phase != v1alpha1.TaskPhasePending {
			continue
		}
		if update.failureMessage != "" {
			status.Tasks[i].Phase = v1alpha1.TaskPhaseFailed
			status.Tasks[i].FinishedAt = &now
			status.Tasks[i].Message = update.failureMessage
			status.Tasks[i].ExecutionID = ""
			continue
		}
		status.Tasks[i].Phase = v1alpha1.TaskPhaseRunning
		status.Tasks[i].StartedAt = &now
		status.Tasks[i].FinishedAt = nil
		status.Tasks[i].ExecutionID = update.executionID
		status.Tasks[i].TimeoutSeconds = update.timeoutSeconds
		status.Tasks[i].Resources = update.resources
	}
	status.Summary = ComputeRunSummary(status.Tasks)
}

func (r *RunReconciler) planSlotAllocations(
	run *v1alpha1.Run,
	plan *taskSetPlan,
	availableSlots int,
) (int, map[string]int) {
	if availableSlots <= 0 {
		return 0, nil
	}
	if !plan.hasPooledTasks() {
		return availableSlots, nil
	}

	runPools := taskSetPoolsFromStatus(run.Status.TaskSetPools)
	prebuildPhases := prebuildPhaseByName(run.Status.Prebuilds)
	pendingReadyByTaskSet := countReadyPendingTasksByTaskSet(run.Status.Tasks, plan, prebuildPhases)
	maxSetupFailures := r.maxTaskSetSetupFailures()

	neededByTaskSet := make(map[string]int, len(pendingReadyByTaskSet))
	for taskSetName, pendingCount := range pendingReadyByTaskSet {
		pool := runPools.getOrCreatePool(taskSetName)
		if int(pool.consecutiveSetupFailures) >= maxSetupFailures {
			continue
		}
		needed := pendingCount - pool.nonBusySandboxCount()
		if needed <= 0 {
			continue
		}
		// While recovering from consecutive setup failures, probe with at most one
		// booting/setting-up sandbox at a time up to the remaining retry budget.
		if pool.consecutiveSetupFailures > 0 {
			remainingRetries := maxSetupFailures - int(pool.consecutiveSetupFailures)
			inFlightSetup := pool.bootingOrSettingUpCount()
			allowedNew := min(1, remainingRetries) - inFlightSetup
			if allowedNew <= 0 {
				continue
			}
			if needed > allowedNew {
				needed = allowedNew
			}
		}
		neededByTaskSet[taskSetName] = needed
	}

	standaloneSlots := 0
	taskSetBoots := make(map[string]int)
	remainingSlots := availableSlots

	for _, task := range run.Status.Tasks {
		if remainingSlots <= 0 {
			break
		}
		if task.Phase != v1alpha1.TaskPhasePending {
			continue
		}
		if taskSetName, pooled := plan.pooledTaskSetByTaskID[task.ID]; pooled {
			if neededByTaskSet[taskSetName] > 0 {
				taskSetBoots[taskSetName]++
				neededByTaskSet[taskSetName]--
				remainingSlots--
			}
			continue
		}
		if manifestTask, exists := plan.manifestTasksByID[task.ID]; exists && manifestTask.Prebuild != "" {
			if prebuildPhases[manifestTask.Prebuild] != v1alpha1.PrebuildPhaseCompleted {
				continue
			}
		}
		standaloneSlots++
		remainingSlots--
	}

	return standaloneSlots, taskSetBoots
}

type pendingTaskSetSandboxBoot struct {
	taskSetName    string
	taskSet        v1alpha1.ManifestTaskSet
	pool           *taskSetPool
	sandboxID      string
	sandboxName    string
	sandboxKey     types.NamespacedName
	desiredSandbox *sandboxv1beta1.Sandbox
}

func (r *RunReconciler) bootTaskSetSandboxes(
	ctx context.Context,
	req ctrl.Request,
	run *v1alpha1.Run,
	plan *taskSetPlan,
	bootsByTaskSet map[string]int,
	result *taskSetReconcileResult,
) error {
	if len(bootsByTaskSet) == 0 {
		return nil
	}

	logger := log.FromContext(ctx).WithValues("run", run.Name)
	runPools := taskSetPoolsFromStatus(run.Status.TaskSetPools)
	maxMessageBytes := r.maxMessageBytes()

	taskSetNames := make([]string, 0, len(bootsByTaskSet))
	for taskSetName := range bootsByTaskSet {
		taskSetNames = append(taskSetNames, taskSetName)
	}
	slices.Sort(taskSetNames)

	var pendingBoots []pendingTaskSetSandboxBoot

	for _, taskSetName := range taskSetNames {
		count := bootsByTaskSet[taskSetName]
		taskSet, exists := plan.taskSetsByName[taskSetName]
		if !exists || count <= 0 {
			continue
		}
		pool := runPools.getOrCreatePool(taskSetName)

		for i := 0; i < count; i++ {
			pool.nextSandboxSequence++
			sandboxID := strconv.FormatInt(int64(pool.nextSandboxSequence), 10)
			sandboxName := discovery.TaskSetSandboxNameForRun(run.Name, taskSetName, sandboxID)
			sandboxKey := types.NamespacedName{Namespace: r.sandboxNamespace(), Name: sandboxName}

			authToken, tokenErr := r.ensureTaskSetAuthToken(ctx, run, taskSetName, sandboxID, sandboxKey)
			if tokenErr != nil {
				logger.Error(tokenErr, "Failed to ensure taskSet auth token", "taskSet", taskSetName, "sandbox", sandboxName)
				pool.consecutiveSetupFailures++
				pool.lastSetupFailureMessage = truncateMessage(fmt.Sprintf("failed to ensure taskSet auth token: %v", tokenErr), maxMessageBytes)
				result.stateChanged = true
				break
			}
			if _, certErr := r.pki().EnsureServerCertSecret(ctx, sandboxName, r.executionDeadline()+time.Hour); certErr != nil {
				logger.Error(certErr, "Failed to ensure taskSet TLS server cert", "taskSet", taskSetName, "sandbox", sandboxName)
				r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, sandboxID, sandboxKey)
				pool.consecutiveSetupFailures++
				pool.lastSetupFailureMessage = truncateMessage(fmt.Sprintf("failed to ensure taskSet TLS server cert: %v", certErr), maxMessageBytes)
				result.stateChanged = true
				break
			}
			if taskSetRequiresKindCluster(taskSet) && r.ServicePortalClient != nil {
				if bootstrapErr := r.ensureKindBootstrapConfigMap(ctx); bootstrapErr != nil {
					logger.Error(bootstrapErr, "Failed to ensure kind bootstrap configmap for taskSet", "taskSet", taskSetName, "sandbox", sandboxName)
					r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, taskSetName, sandboxID, sandboxKey)
					pool.consecutiveSetupFailures++
					pool.lastSetupFailureMessage = truncateMessage(fmt.Sprintf("failed to ensure kind bootstrap configmap: %v", bootstrapErr), maxMessageBytes)
					result.stateChanged = true
					break
				}
			}

			desiredSandbox := r.buildTaskSetSandbox(run, taskSet, sandboxID, sandboxName, authToken)
			createdAt := metav1.NewTime(r.now())
			pool.sandboxes[sandboxID] = &warmSandbox{
				sandboxID:   sandboxID,
				sandboxName: sandboxName,
				state:       v1alpha1.TaskSetSandboxStateBooting,
				createdAt:   &createdAt,
			}
			pendingBoots = append(pendingBoots, pendingTaskSetSandboxBoot{
				taskSetName:    taskSetName,
				taskSet:        taskSet,
				pool:           pool,
				sandboxID:      sandboxID,
				sandboxName:    sandboxName,
				sandboxKey:     sandboxKey,
				desiredSandbox: desiredSandbox,
			})
		}
	}

	// Write-ahead persist reserved Booting sandbox entries before creating Sandbox CRs so
	// watch-triggered reconciles cannot observe a newly-created RoleTaskSet Sandbox before it is tracked.
	if len(pendingBoots) > 0 {
		if err := r.persistTaskSetPoolsStatus(ctx, req.NamespacedName, run, runPools); err != nil {
			for _, boot := range pendingBoots {
				r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, boot.taskSetName, boot.sandboxID, boot.sandboxKey)
			}
			return err
		}

		failedTaskSets := make(map[string]bool)
		for _, boot := range pendingBoots {
			if failedTaskSets[boot.taskSetName] {
				r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, boot.taskSetName, boot.sandboxID, boot.sandboxKey)
				delete(boot.pool.sandboxes, boot.sandboxID)
				continue
			}

			if createErr := r.Create(ctx, boot.desiredSandbox); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
				logger.Error(createErr, "Failed to create warm taskSet sandbox", "taskSet", boot.taskSetName, "sandbox", boot.sandboxName)
				r.cleanupTaskSetAuthToken(ctx, run.Namespace, run.Name, boot.taskSetName, boot.sandboxID, boot.sandboxKey)
				delete(boot.pool.sandboxes, boot.sandboxID)
				boot.pool.consecutiveSetupFailures++
				boot.pool.lastSetupFailureMessage = truncateMessage(fmt.Sprintf("failed to create taskSet sandbox: %v", createErr), maxMessageBytes)
				result.stateChanged = true
				failedTaskSets[boot.taskSetName] = true
				continue
			}

			result.waitingForPod = true
			logger.Info("Created warm taskSet sandbox", "taskSet", boot.taskSetName, "sandbox", boot.sandboxName, "image", boot.taskSet.Image)
		}
	}

	// If any sandbox creation immediately pushed a taskSet over its setup failure budget, fail remaining pending tasks now.
	if err := r.failExhaustedTaskSets(ctx, req, run, runPools, plan, nil, maxMessageBytes, result); err != nil {
		return err
	}

	if err := r.persistTaskSetPoolsStatus(ctx, req.NamespacedName, run, runPools); err != nil {
		return err
	}

	result.activeWarmSandboxCount = runPools.activeSandboxCount()
	return nil
}
