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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const backgroundEventBufferSize = 256

type backgroundTaskKey struct {
	run    types.NamespacedName
	taskID string
}

type backgroundTaskExecution struct {
	sandboxUID  types.UID
	sandboxName string
	podUID      types.UID
	podName     string
	podIP       string
	restarts    int
	cancel      context.CancelFunc
	doneCh      chan struct{}
	done        bool
	result      taskExecutionResult
}

func (execution *backgroundTaskExecution) matches(sandbox *sandboxv1beta1.Sandbox, pod *corev1.Pod, restarts int) bool {
	if sandbox == nil || pod == nil {
		return false
	}
	return execution.sandboxUID == sandbox.UID &&
		execution.sandboxName == sandbox.Name &&
		execution.podUID == pod.UID &&
		execution.podName == pod.Name &&
		execution.podIP == pod.Status.PodIP &&
		execution.restarts == restarts
}

func (r *RunReconciler) setBackgroundBaseContext(ctx context.Context) {
	r.backgroundTasksMu.Lock()
	r.backgroundBaseCtx = ctx
	r.backgroundTasksMu.Unlock()
}

func (r *RunReconciler) backgroundBaseContext(reconcileCtx context.Context) context.Context {
	r.backgroundTasksMu.Lock()
	baseCtx := r.backgroundBaseCtx
	r.backgroundTasksMu.Unlock()
	if baseCtx != nil {
		return log.IntoContext(baseCtx, log.FromContext(reconcileCtx))
	}
	return context.WithoutCancel(reconcileCtx)
}

func (r *RunReconciler) backgroundEventChannel() chan event.GenericEvent {
	r.backgroundTasksMu.Lock()
	defer r.backgroundTasksMu.Unlock()
	if r.backgroundEvents == nil {
		r.backgroundEvents = make(chan event.GenericEvent, backgroundEventBufferSize)
	}
	return r.backgroundEvents
}

func (r *RunReconciler) notifyBackgroundTaskDone(runKey types.NamespacedName) {
	r.backgroundTasksMu.Lock()
	eventChannel := r.backgroundEvents
	r.backgroundTasksMu.Unlock()
	if eventChannel == nil {
		return
	}
	genericEvent := event.GenericEvent{
		Object: &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: runKey.Namespace,
				Name:      runKey.Name,
			},
		},
	}
	select {
	case eventChannel <- genericEvent:
	default:
	}
}

// reconcileBackgroundTask dispatches non-command-only tasks (inspect eval and
// controller-hosted agent loops) onto a background goroutine so they do not
// hold controller-runtime Reconcile worker goroutines. Subsequent reconciles
// observe in-flight progress non-blockingly and harvest the completed result
// once the background goroutine finishes.
func (r *RunReconciler) reconcileBackgroundTask(
	ctx context.Context,
	runKey types.NamespacedName,
	run *v1alpha1.Run,
	task v1alpha1.TaskStatus,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) (*backgroundTaskExecution, taskExecutionResult, bool) {
	key := backgroundTaskKey{run: runKey, taskID: task.ID}
	baseCtx := r.backgroundBaseContext(ctx)

	var staleCancel context.CancelFunc
	var stalePodUID types.UID

	r.backgroundTasksMu.Lock()
	if existing, exists := r.backgroundTasks[key]; exists {
		if existing.matches(sandbox, pod, task.Restarts) {
			if existing.done {
				result := existing.result
				r.backgroundTasksMu.Unlock()
				return existing, result, true
			}
			r.backgroundTasksMu.Unlock()
			return existing, taskExecutionResult{}, false
		}
		staleCancel = existing.cancel
		stalePodUID = existing.podUID
		delete(r.backgroundTasks, key)
	}

	taskCtx, cancel := context.WithCancel(baseCtx)
	execution := &backgroundTaskExecution{
		sandboxUID:  sandbox.UID,
		sandboxName: sandbox.Name,
		podUID:      pod.UID,
		podName:     pod.Name,
		podIP:       pod.Status.PodIP,
		restarts:    task.Restarts,
		cancel:      cancel,
		doneCh:      make(chan struct{}),
	}
	if r.backgroundTasks == nil {
		r.backgroundTasks = make(map[backgroundTaskKey]*backgroundTaskExecution)
	}
	r.backgroundTasks[key] = execution
	r.backgroundTasksMu.Unlock()

	if staleCancel != nil {
		staleCancel()
	}
	if stalePodUID != "" && stalePodUID != pod.UID {
		r.unmarkServicePortalPodBound(stalePodUID)
	}

	runSnapshot := run.DeepCopy()
	sandboxSnapshot := sandbox.DeepCopy()
	podSnapshot := pod.DeepCopy()
	taskID := task.ID

	go func() {
		defer cancel()
		result := r.executeTask(taskCtx, runSnapshot, taskID, sandboxSnapshot, podSnapshot)
		r.completeBackgroundTask(key, execution, result)
	}()

	return execution, taskExecutionResult{}, false
}

func (r *RunReconciler) completeBackgroundTask(
	key backgroundTaskKey,
	execution *backgroundTaskExecution,
	result taskExecutionResult,
) {
	r.backgroundTasksMu.Lock()
	execution.result = result
	execution.done = true
	stillTracked := r.backgroundTasks[key] == execution
	close(execution.doneCh)
	r.backgroundTasksMu.Unlock()

	if stillTracked {
		r.notifyBackgroundTaskDone(key.run)
	}
}

func (r *RunReconciler) completedBackgroundTaskIfSucceeded(
	key backgroundTaskKey,
	restarts int,
) (*backgroundTaskExecution, taskExecutionResult, bool) {
	r.backgroundTasksMu.Lock()
	defer r.backgroundTasksMu.Unlock()

	execution, exists := r.backgroundTasks[key]
	if !exists || !execution.done || execution.restarts != restarts {
		return nil, taskExecutionResult{}, false
	}
	if execution.result.phase != v1alpha1.TaskPhaseCompleted {
		return nil, taskExecutionResult{}, false
	}
	return execution, execution.result, true
}

func (r *RunReconciler) deleteBackgroundTask(key backgroundTaskKey, execution *backgroundTaskExecution) {
	r.backgroundTasksMu.Lock()
	if r.backgroundTasks[key] == execution {
		delete(r.backgroundTasks, key)
	}
	r.backgroundTasksMu.Unlock()
}

func (r *RunReconciler) cancelBackgroundTask(key backgroundTaskKey) {
	r.backgroundTasksMu.Lock()
	execution, exists := r.backgroundTasks[key]
	if exists {
		delete(r.backgroundTasks, key)
	}
	r.backgroundTasksMu.Unlock()
	if exists {
		if execution.cancel != nil {
			execution.cancel()
		}
		if execution.podUID != "" {
			r.unmarkServicePortalPodBound(execution.podUID)
		}
	}
}

func (r *RunReconciler) cancelBackgroundTasksForRun(runKey types.NamespacedName) {
	r.backgroundTasksMu.Lock()
	var cancelled []*backgroundTaskExecution
	for key, execution := range r.backgroundTasks {
		if key.run == runKey {
			cancelled = append(cancelled, execution)
			delete(r.backgroundTasks, key)
		}
	}
	r.backgroundTasksMu.Unlock()
	for _, execution := range cancelled {
		if execution.cancel != nil {
			execution.cancel()
		}
		if execution.podUID != "" {
			r.unmarkServicePortalPodBound(execution.podUID)
		}
	}
}

func (r *RunReconciler) cancelAllBackgroundTasks() {
	r.backgroundTasksMu.Lock()
	cancelled := make([]*backgroundTaskExecution, 0, len(r.backgroundTasks))
	for key, execution := range r.backgroundTasks {
		cancelled = append(cancelled, execution)
		delete(r.backgroundTasks, key)
	}
	r.backgroundTasksMu.Unlock()
	for _, execution := range cancelled {
		if execution.cancel != nil {
			execution.cancel()
		}
		if execution.podUID != "" {
			r.unmarkServicePortalPodBound(execution.podUID)
		}
	}
}
