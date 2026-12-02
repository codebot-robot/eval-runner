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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

func (r *RunReconciler) waitForBackgroundTasks(ctx context.Context, runKey types.NamespacedName) error {
	r.backgroundTasksMu.Lock()
	var doneChannels []<-chan struct{}
	for key, execution := range r.backgroundTasks {
		if key.run == runKey {
			doneChannels = append(doneChannels, execution.doneCh)
		}
	}
	r.backgroundTasksMu.Unlock()

	for _, doneCh := range doneChannels {
		select {
		case <-doneCh:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

type blockingAgentModel struct {
	started  chan struct{}
	release  <-chan struct{}
	canceled chan struct{}
}

func (model *blockingAgentModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	if model.started != nil {
		select {
		case model.started <- struct{}{}:
		default:
		}
	}
	select {
	case <-model.release:
		return &agent.Response{
			Text:         "Done",
			InputTokens:  100,
			OutputTokens: 25,
		}, nil
	case <-ctx.Done():
		if model.canceled != nil {
			select {
			case model.canceled <- struct{}{}:
			default:
			}
		}
		return nil, ctx.Err()
	}
}

// boundedReconcilePool mirrors controller-runtime's MaxConcurrentReconciles worker pool.
type boundedReconcilePool struct {
	reconciler *RunReconciler
	requests   chan reconcileJob
	wg         sync.WaitGroup
}

type reconcileJob struct {
	ctx  context.Context
	req  ctrl.Request
	done chan reconcileOutcome
}

type reconcileOutcome struct {
	res ctrl.Result
	err error
}

func newBoundedReconcilePool(reconciler *RunReconciler, workers int) *boundedReconcilePool {
	pool := &boundedReconcilePool{
		reconciler: reconciler,
		requests:   make(chan reconcileJob, workers*4),
	}
	for range workers {
		pool.wg.Add(1)
		go func() {
			defer pool.wg.Done()
			for job := range pool.requests {
				res, err := pool.reconciler.Reconcile(job.ctx, job.req)
				job.done <- reconcileOutcome{res: res, err: err}
			}
		}()
	}
	return pool
}

func (pool *boundedReconcilePool) submit(ctx context.Context, req ctrl.Request) <-chan reconcileOutcome {
	done := make(chan reconcileOutcome, 1)
	pool.requests <- reconcileJob{ctx: ctx, req: req, done: done}
	return done
}

func (pool *boundedReconcilePool) reconcileWithTimeout(t *testing.T, ctx context.Context, req ctrl.Request, timeout time.Duration) (ctrl.Result, error) {
	t.Helper()
	done := pool.submit(ctx, req)
	select {
	case outcome := <-done:
		return outcome.res, outcome.err
	case <-time.After(timeout):
		t.Fatalf("reconcile for %s timed out after %v (worker pool starved)", req.NamespacedName, timeout)
		return ctrl.Result{}, nil
	}
}

func (pool *boundedReconcilePool) close() {
	close(pool.requests)
	pool.wg.Wait()
}

func createReadyPodsForRun(t *testing.T, kubeClient client.Client, runName string) []sandboxv1beta1.Sandbox {
	t.Helper()
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"), client.MatchingLabels{
		discovery.LabelRunName: runName,
		discovery.LabelRole:    discovery.RoleSample,
	}); err != nil {
		t.Fatalf("failed to list sandboxes for %s: %v", runName, err)
	}
	for index, sandbox := range sandboxList.Items {
		var existing corev1.Pod
		key := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}
		if err := kubeClient.Get(t.Context(), key, &existing); err == nil {
			continue
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{
				Name:      sandbox.Name,
				Namespace: sandbox.Namespace,
				UID:       types.UID(fmt.Sprintf("pod-uid-%s-%d", sandbox.Name, index)),
			},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: fmt.Sprintf("10.244.1.%d", index+10),
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		}
		if err := kubeClient.Create(t.Context(), pod); err != nil {
			t.Fatalf("failed to create pod %s: %v", pod.Name, err)
		}
	}
	return sandboxList.Items
}

func TestReconcile_SlowInspectEvalDoesNotStarveConcurrentRuns(t *testing.T) {
	scheme := setupScheme(t)

	const blockingRuns = 4
	evalStarted := make(chan string, blockingRuns)
	releaseEval := make(chan struct{})
	defer func() {
		select {
		case <-releaseEval:
		default:
			close(releaseEval)
		}
	}()

	validInspectLog := []byte(`{
		"version": 2,
		"status": "success",
		"eval": {"task": "slow-inspect", "scorers": [{"name": "choice"}]},
		"samples": [{"id": 1, "scores": {"choice": {"value": "C"}}}]
	}`)
	validResultsJSON := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`)

	var objects []client.Object
	var blockingReqs []ctrl.Request
	for i := range blockingRuns {
		runName := fmt.Sprintf("run-slow-inspect-%d", i)
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		objects = append(objects, run)
		blockingReqs = append(blockingReqs, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: runName}})
	}

	fastRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-fast-5th", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	objects = append(objects, fastRun)
	fastReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: fastRun.Name}}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.Run{}).
		Build()

	var fastCompleted atomic.Bool
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "inspect" {
				evalStarted <- cfg.Command[2]
				select {
				case <-releaseEval:
					return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "log.json\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if fastCompleted.Load() {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return validResultsJSON, nil
			}
			return validInspectLog, nil
		},
	}

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandbox,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Config:           ClusterConfig{PollProgressInterval: 50 * time.Millisecond},
	}
	eventChannel := reconciler.backgroundEventChannel()

	for i := range blockingRuns {
		runName := fmt.Sprintf("run-slow-inspect-%d", i)
		reconciler.SetCachedManifest("eval-runner", runName, &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{ID: "slow-inspect", Spec: fmt.Sprintf("eval.py@task%d", i)}},
		})
	}
	reconciler.SetCachedManifest("eval-runner", fastRun.Name, &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{
			ID:        "fast-oracle",
			Spec:      "oracle.py@fast",
			Image:     "oracle:v1",
			Command:   []string{"run-oracle.sh"},
			Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
		}},
	})

	pool := newBoundedReconcilePool(reconciler, blockingRuns)
	defer pool.close()

	// Step 1: Create sandboxes and ready pods for all 4 blocking inspect runs.
	for i, req := range blockingReqs {
		if _, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second); err != nil {
			t.Fatalf("blocking run %d turn 1 error: %v", i, err)
		}
		createReadyPodsForRun(t, kubeClient, req.Name)
	}

	// Step 2: Reconcile all 4 blocking inspect runs. All 4 must return without blocking.
	for i, req := range blockingReqs {
		res, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second)
		if err != nil {
			t.Fatalf("blocking run %d turn 2 error: %v", i, err)
		}
		if res.RequeueAfter == 0 {
			t.Errorf("blocking run %d expected RequeueAfter while inspect eval runs in background", i)
		}
	}

	// Confirm all 4 inspect eval tasks are actively blocked in flight simultaneously.
	for i := range blockingRuns {
		select {
		case <-evalStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for blocking inspect eval %d/%d to start", i+1, blockingRuns)
		}
	}

	// Step 3: While all 4 inspect eval executions are still blocked, drive the 5th Run
	// all the way through the same 4-worker pool to RunPhaseCompleted.
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 1 error: %v", err)
	}
	createReadyPodsForRun(t, kubeClient, fastRun.Name)
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 2 (StartAsync) error: %v", err)
	}
	fastCompleted.Store(true)
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 3 (PollAsync complete) error: %v", err)
	}
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 4 (finalize Run) error: %v", err)
	}

	var completedFastRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), fastReq.NamespacedName, &completedFastRun); err != nil {
		t.Fatalf("failed to get fast run: %v", err)
	}
	if completedFastRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected 5th Run to reach Completed while 4 inspect eval Runs are blocked, got %s", completedFastRun.Status.Phase)
	}

	// Step 4: Release all 4 inspect eval executions and verify completion events and final statuses.
	close(releaseEval)
	notifiedRuns := make(map[string]bool)
	for range blockingRuns {
		select {
		case ev := <-eventChannel:
			notifiedRuns[ev.Object.GetName()] = true
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for background completion event; received %v", notifiedRuns)
		}
	}
	if len(notifiedRuns) != blockingRuns {
		t.Errorf("expected %d distinct Run completion notifications, got %v", blockingRuns, notifiedRuns)
	}

	for i, req := range blockingReqs {
		if err := reconciler.waitForBackgroundTasks(t.Context(), req.NamespacedName); err != nil {
			t.Fatalf("blocking run %d wait error: %v", i, err)
		}
		if _, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second); err != nil {
			t.Fatalf("blocking run %d harvest error: %v", i, err)
		}
		if _, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second); err != nil {
			t.Fatalf("blocking run %d finalize error: %v", i, err)
		}
		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("failed to get blocking run %d: %v", i, err)
		}
		if updatedRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Errorf("expected blocking run %d Completed, got %s (msg: %s)", i, updatedRun.Status.Phase, updatedRun.Status.Message)
		}
	}
}

func TestReconcile_SlowAgentLoopDoesNotStarveConcurrentRuns(t *testing.T) {
	scheme := setupScheme(t)

	const blockingRuns = 4
	agentStarted := make(chan struct{}, blockingRuns)
	releaseAgent := make(chan struct{})
	defer func() {
		select {
		case <-releaseAgent:
		default:
			close(releaseAgent)
		}
	}()

	validResultsJSON := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`)
	timeoutSeconds := 600

	var objects []client.Object
	var blockingReqs []ctrl.Request
	for i := range blockingRuns {
		runName := fmt.Sprintf("run-slow-agent-%d", i)
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: runName, Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "google/gemini-2.5-flash"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}
		objects = append(objects, run)
		blockingReqs = append(blockingReqs, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: runName}})
	}

	fastRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-fast-after-agents", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}
	objects = append(objects, fastRun)
	fastReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: fastRun.Name}}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.Run{}).
		Build()

	var fastCompleted atomic.Bool
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if fastCompleted.Load() {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return validResultsJSON, nil
			}
			if path == "/out/inst.md" || path == "out/inst.md" {
				return []byte("solve the task"), nil
			}
			return nil, fmt.Errorf("unexpected file read: %s", path)
		},
	}

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandbox,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Config:           ClusterConfig{PollProgressInterval: 50 * time.Millisecond},
		NewAgentModel: func(run *v1alpha1.Run) (agent.Model, error) {
			return &blockingAgentModel{
				started: agentStarted,
				release: releaseAgent,
			}, nil
		},
	}

	for i := range blockingRuns {
		runName := fmt.Sprintf("run-slow-agent-%d", i)
		reconciler.SetCachedManifest("eval-runner", runName, &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{
				ID:        "slow-agent",
				Spec:      "agent.py@slow",
				Image:     "agent-task:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestTaskAgent{
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &timeoutSeconds,
				},
			}},
		})
	}
	reconciler.SetCachedManifest("eval-runner", fastRun.Name, &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{
			ID:        "fast-oracle",
			Spec:      "oracle.py@fast",
			Image:     "oracle:v1",
			Command:   []string{"run-oracle.sh"},
			Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
		}},
	})

	pool := newBoundedReconcilePool(reconciler, blockingRuns)
	defer pool.close()

	for i, req := range blockingReqs {
		if _, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second); err != nil {
			t.Fatalf("agent run %d turn 1 error: %v", i, err)
		}
		createReadyPodsForRun(t, kubeClient, req.Name)
	}

	for i, req := range blockingReqs {
		res, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second)
		if err != nil {
			t.Fatalf("agent run %d turn 2 error: %v", i, err)
		}
		if res.RequeueAfter == 0 {
			t.Errorf("agent run %d expected RequeueAfter while agent loop runs in background", i)
		}
	}

	for i := range blockingRuns {
		select {
		case <-agentStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for blocking agent loop %d/%d to start", i+1, blockingRuns)
		}
	}

	// Drive the 5th Run to completion while all 4 agent loops remain blocked.
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 1 error: %v", err)
	}
	createReadyPodsForRun(t, kubeClient, fastRun.Name)
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 2 error: %v", err)
	}
	fastCompleted.Store(true)
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 3 error: %v", err)
	}
	if _, err := pool.reconcileWithTimeout(t, t.Context(), fastReq, 2*time.Second); err != nil {
		t.Fatalf("fast run turn 4 error: %v", err)
	}

	var completedFastRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), fastReq.NamespacedName, &completedFastRun); err != nil {
		t.Fatalf("failed to get fast run: %v", err)
	}
	if completedFastRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected 5th Run Completed while 4 agent Runs are blocked, got %s", completedFastRun.Status.Phase)
	}

	// Release all 4 agent loops and verify they complete cleanly.
	close(releaseAgent)
	for i, req := range blockingReqs {
		if err := reconciler.waitForBackgroundTasks(t.Context(), req.NamespacedName); err != nil {
			t.Fatalf("agent run %d wait error: %v", i, err)
		}
		if _, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second); err != nil {
			t.Fatalf("agent run %d harvest error: %v", i, err)
		}
		if _, err := pool.reconcileWithTimeout(t, t.Context(), req, 2*time.Second); err != nil {
			t.Fatalf("agent run %d finalize error: %v", i, err)
		}
		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("failed to get agent run %d: %v", i, err)
		}
		if updatedRun.Status.Phase != v1alpha1.RunPhaseCompleted {
			t.Errorf("expected agent run %d Completed, got %s (msg: %s)", i, updatedRun.Status.Phase, updatedRun.Status.Message)
		}
		if len(updatedRun.Status.Tasks) != 1 || updatedRun.Status.Tasks[0].Tokens == nil || updatedRun.Status.Tasks[0].Tokens.Total != 125 {
			t.Errorf("expected agent run %d tokens Total=125, got %+v", i, updatedRun.Status.Tasks)
		}
	}
}

func TestReconcile_SlowInspectEvalDoesNotStarveAsyncTasksInSameRun(t *testing.T) {
	scheme := setupScheme(t)

	evalStarted := make(chan struct{}, 1)
	releaseEval := make(chan struct{})
	defer func() {
		select {
		case <-releaseEval:
		default:
			close(releaseEval)
		}
	}()

	validInspectLog := []byte(`{
		"version": 2,
		"status": "success",
		"eval": {"task": "task-slow-inspect", "scorers": [{"name": "choice"}]},
		"samples": [{"id": 1, "scores": {"choice": {"value": "C"}}}]
	}`)
	validResultsJSON := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mixed-inspect-oracle", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{ID: "task-slow-inspect", Spec: "eval.py@slow"},
			{
				ID:        "task-fast-oracle-1",
				Spec:      "oracle.py@fast1",
				Image:     "oracle:v1",
				Command:   []string{"oracle-1.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
			},
			{
				ID:        "task-fast-oracle-2",
				Spec:      "oracle.py@fast2",
				Image:     "oracle:v1",
				Command:   []string{"oracle-2.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
			},
		},
	}

	var asyncMu sync.Mutex
	completedAsync := make(map[string]bool)
	startedExecIDs := make(map[string]string)

	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "inspect" {
				select {
				case evalStarted <- struct{}{}:
				default:
				}
				select {
				case <-releaseEval:
					return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "log.json\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			asyncMu.Lock()
			startedExecIDs[cfg.Command[0]] = executionID
			asyncMu.Unlock()
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			asyncMu.Lock()
			done := completedAsync[executionID]
			asyncMu.Unlock()
			if done {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return validResultsJSON, nil
			}
			return validInspectLog, nil
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandbox,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Config: ClusterConfig{
			MaxParallelTasks:     2,
			PollProgressInterval: 50 * time.Millisecond,
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: Starts task-slow-inspect and task-fast-oracle-1 (respecting MaxParallelTasks=2).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createReadyPodsForRun(t, kubeClient, run.Name)

	// Turn 2: Dispatches task-slow-inspect to background and calls StartAsync for task-fast-oracle-1.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	select {
	case <-evalStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for task-slow-inspect to start")
	}

	// Mark task-fast-oracle-1 completed while task-slow-inspect is STILL blocked.
	asyncMu.Lock()
	oracle1ExecID := startedExecIDs["oracle-1.sh"]
	completedAsync[oracle1ExecID] = true
	asyncMu.Unlock()
	if oracle1ExecID == "" {
		t.Fatalf("expected oracle-1.sh to have started via StartAsync")
	}

	// Turn 3: Polls task-fast-oracle-1 -> Completed (and deletes its sandbox) while task-slow-inspect remains blocked.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	var midRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
		t.Fatalf("failed to get midRun: %v", err)
	}
	taskPhases := make(map[string]v1alpha1.TaskPhase)
	for _, task := range midRun.Status.Tasks {
		taskPhases[task.ID] = task.Phase
	}
	if taskPhases["task-fast-oracle-1"] != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected task-fast-oracle-1 Completed while inspect eval is blocked, got %s", taskPhases["task-fast-oracle-1"])
	}
	if taskPhases["task-slow-inspect"] != v1alpha1.TaskPhaseRunning {
		t.Fatalf("expected task-slow-inspect still Running, got %s", taskPhases["task-slow-inspect"])
	}

	// Turn 4: Freed slot starts task-fast-oracle-2 while task-slow-inspect is STILL blocked!
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	createReadyPodsForRun(t, kubeClient, run.Name)

	// Turn 5: StartAsync for task-fast-oracle-2
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 5 error: %v", err)
	}
	asyncMu.Lock()
	oracle2ExecID := startedExecIDs["oracle-2.sh"]
	completedAsync[oracle2ExecID] = true
	asyncMu.Unlock()
	if oracle2ExecID == "" {
		t.Fatalf("expected oracle-2.sh to have started in freed slot while inspect eval is blocked")
	}

	// Turn 6: PollAsync completes task-fast-oracle-2 while task-slow-inspect is STILL blocked.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 6 error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
		t.Fatalf("failed to get midRun after oracle-2: %v", err)
	}
	for _, task := range midRun.Status.Tasks {
		taskPhases[task.ID] = task.Phase
	}
	if taskPhases["task-fast-oracle-2"] != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected task-fast-oracle-2 Completed while inspect eval is blocked, got %s", taskPhases["task-fast-oracle-2"])
	}

	// Now unblock task-slow-inspect and finish the Run.
	close(releaseEval)
	if err := reconciler.waitForBackgroundTasks(t.Context(), req.NamespacedName); err != nil {
		t.Fatalf("waitForBackgroundTasks error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("harvest inspect error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("finalize run error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("failed to get finalRun: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected Run Completed, got %s (msg: %s)", finalRun.Status.Phase, finalRun.Status.Message)
	}
}

func TestReconcile_SlowAgentLoopDoesNotStarveAsyncTasksInSameRun(t *testing.T) {
	scheme := setupScheme(t)

	agentStarted := make(chan struct{}, 1)
	releaseAgent := make(chan struct{})
	defer func() {
		select {
		case <-releaseAgent:
		default:
			close(releaseAgent)
		}
	}()

	timeoutSeconds := 600
	validResultsJSON := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mixed-agent-oracle", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "google/gemini-2.5-flash"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{
			{
				ID:        "task-slow-agent",
				Spec:      "agent.py@slow",
				Image:     "agent:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestTaskAgent{
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &timeoutSeconds,
				},
			},
			{
				ID:        "task-fast-oracle",
				Spec:      "oracle.py@fast",
				Image:     "oracle:v1",
				Command:   []string{"oracle.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
			},
		},
	}

	var oracleDone atomic.Bool
	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if oracleDone.Load() {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/results.json" {
				return validResultsJSON, nil
			}
			if path == "/out/inst.md" || path == "out/inst.md" {
				return []byte("solve the task"), nil
			}
			return nil, fmt.Errorf("unexpected read: %s", path)
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandbox,
		ArtifactSink:     artifacts.NewInMemorySink(),
		Config:           ClusterConfig{PollProgressInterval: 50 * time.Millisecond},
		NewAgentModel: func(run *v1alpha1.Run) (agent.Model, error) {
			return &blockingAgentModel{
				started: agentStarted,
				release: releaseAgent,
			}, nil
		},
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: Creates sandboxes for both tasks.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createReadyPodsForRun(t, kubeClient, run.Name)

	// Turn 2: Dispatches slow agent task to background and calls StartAsync for oracle.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	select {
	case <-agentStarted:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for agent loop to start")
	}

	// Mark oracle done and reconcile while agent loop is still blocked.
	oracleDone.Store(true)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 3 error: %v", err)
	}

	var midRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
		t.Fatalf("failed to get midRun: %v", err)
	}
	phases := make(map[string]v1alpha1.TaskPhase)
	for _, task := range midRun.Status.Tasks {
		phases[task.ID] = task.Phase
	}
	if phases["task-fast-oracle"] != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected task-fast-oracle Completed while agent loop is blocked, got %s", phases["task-fast-oracle"])
	}
	if phases["task-slow-agent"] != v1alpha1.TaskPhaseRunning {
		t.Fatalf("expected task-slow-agent still Running, got %s", phases["task-slow-agent"])
	}

	// Unblock agent loop and verify Run completes.
	close(releaseAgent)
	if err := reconciler.waitForBackgroundTasks(t.Context(), req.NamespacedName); err != nil {
		t.Fatalf("waitForBackgroundTasks error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("harvest agent error: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("finalize run error: %v", err)
	}

	var finalRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
		t.Fatalf("failed to get finalRun: %v", err)
	}
	if finalRun.Status.Phase != v1alpha1.RunPhaseCompleted {
		t.Fatalf("expected Run Completed, got %s", finalRun.Status.Phase)
	}
}

func TestReconcile_BackgroundTaskCancellationOnDeleteDeadlineAndPodFailure(t *testing.T) {
	t.Run("RunDeletionCancelsInFlightTask", func(t *testing.T) {
		scheme := setupScheme(t)
		started := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)
		release := make(chan struct{})
		defer close(release)

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "run-delete-cancel",
				Namespace:  "eval-runner",
				Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
			},
			Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status: v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		fakeSandbox := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				if len(cfg.Command) > 0 && cfg.Command[0] == "inspect" {
					select {
					case started <- struct{}{}:
					default:
					}
					select {
					case <-ctx.Done():
						select {
						case canceled <- struct{}{}:
						default:
						}
						return nil, ctx.Err()
					case <-release:
						return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
					}
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeSandbox,
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{ID: "task-1", Spec: "eval.py@t1"}},
		})
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		createReadyPodsForRun(t, kubeClient, run.Name)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for background task to start")
		}

		// Delete Run -> fake client sets DeletionTimestamp because of finalizer.
		var latest v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &latest); err != nil {
			t.Fatalf("get run error: %v", err)
		}
		if err := kubeClient.Delete(t.Context(), &latest); err != nil {
			t.Fatalf("delete run error: %v", err)
		}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("delete reconcile error: %v", err)
		}

		select {
		case <-canceled:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected in-flight background task context to be cancelled on Run deletion")
		}
	})

	t.Run("ExecutionDeadlineCancelsInFlightTask", func(t *testing.T) {
		scheme := setupScheme(t)
		started := make(chan struct{}, 1)
		canceled := make(chan struct{}, 1)
		release := make(chan struct{})
		defer close(release)

		var timeMu sync.Mutex
		now := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
		deadline := metav1.NewTime(now.Add(10 * time.Minute))

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-deadline-cancel", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "google/gemini-2.5-flash"},
			Status: v1alpha1.RunStatus{
				Phase:             v1alpha1.RunPhaseRunning,
				ExecutionDeadline: &deadline,
			},
		}
		timeoutSeconds := 600
		fakeSandbox := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				return []byte("instruction"), nil
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeSandbox,
			Now: func() time.Time {
				timeMu.Lock()
				defer timeMu.Unlock()
				return now
			},
			NewAgentModel: func(run *v1alpha1.Run) (agent.Model, error) {
				return &blockingAgentModel{started: started, release: release, canceled: canceled}, nil
			},
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{
				ID:        "task-agent",
				Spec:      "agent.py@t1",
				Image:     "agent:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
				Agent: &v1alpha1.ManifestTaskAgent{
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &timeoutSeconds,
				},
			}},
		})
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		createReadyPodsForRun(t, kubeClient, run.Name)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		select {
		case <-started:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for agent loop to start")
		}

		// Advance clock past ExecutionDeadline and reconcile.
		timeMu.Lock()
		now = deadline.Add(1 * time.Second)
		timeMu.Unlock()

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("deadline reconcile error: %v", err)
		}

		select {
		case <-canceled:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected in-flight agent loop context to be cancelled on ExecutionDeadline")
		}

		var failedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &failedRun); err != nil {
			t.Fatalf("get run error: %v", err)
		}
		if failedRun.Status.Phase != v1alpha1.RunPhaseFailed {
			t.Errorf("expected Run Failed on deadline, got %s", failedRun.Status.Phase)
		}
	})

	t.Run("PodFailureCancelsInFlightTaskAndRestarts", func(t *testing.T) {
		scheme := setupScheme(t)
		firstStarted := make(chan struct{}, 1)
		firstCanceled := make(chan struct{}, 1)
		releaseFirst := make(chan struct{})
		defer close(releaseFirst)

		var inspectCalls atomic.Int32
		validInspectLog := []byte(`{
			"version": 2,
			"status": "success",
			"eval": {"task": "task-1", "scorers": [{"name": "choice"}]},
			"samples": [{"id": 1, "scores": {"choice": {"value": "C"}}}]
		}`)

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-pod-fail-restart", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		fakeSandbox := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				if len(cfg.Command) > 0 && cfg.Command[0] == "inspect" {
					attempt := inspectCalls.Add(1)
					if attempt == 1 {
						select {
						case firstStarted <- struct{}{}:
						default:
						}
						select {
						case <-ctx.Done():
							select {
							case firstCanceled <- struct{}{}:
							default:
							}
							return nil, ctx.Err()
						case <-releaseFirst:
							return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
						}
					}
					return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
				}
				if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
					return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "log.json\n"}, nil
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				return validInspectLog, nil
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeSandbox,
			ArtifactSink:     artifacts.NewInMemorySink(),
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{ID: "task-1", Spec: "eval.py@t1"}},
		})
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Attempt 0: create sandbox, ready pod, launch background inspect eval.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		sandboxes := createReadyPodsForRun(t, kubeClient, run.Name)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		select {
		case <-firstStarted:
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for first inspect attempt to start")
		}

		// Transition Pod to PodFailed -> Reconcile should cancel attempt 0 and restart task.
		var pod corev1.Pod
		if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: sandboxes[0].Namespace, Name: sandboxes[0].Name}, &pod); err != nil {
			t.Fatalf("get pod error: %v", err)
		}
		pod.Status.Phase = corev1.PodFailed
		pod.Status.Reason = "Evicted"
		if err := kubeClient.Status().Update(t.Context(), &pod); err != nil {
			t.Fatalf("update pod status error: %v", err)
		}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("pod failure reconcile error: %v", err)
		}

		select {
		case <-firstCanceled:
		case <-time.After(2 * time.Second):
			t.Fatalf("expected first background task context to be cancelled on PodFailed")
		}

		// Clean up old pod object (in real cluster GC deletes pod with sandbox).
		_ = kubeClient.Delete(t.Context(), &pod)

		// Attempt 1: create fresh sandbox, ready pod, execute and complete.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("restart turn 1 error: %v", err)
		}
		createReadyPodsForRun(t, kubeClient, run.Name)
		if _, err := reconcileBackgroundExecution(t, reconciler, req); err != nil {
			t.Fatalf("restart turn 2 error: %v", err)
		}

		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("get run error: %v", err)
		}
		if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseCompleted {
			t.Fatalf("expected restarted task Completed, got %s (msg: %s)", updatedRun.Status.Tasks[0].Phase, updatedRun.Status.Tasks[0].Message)
		}
		if updatedRun.Status.Tasks[0].Restarts != 1 {
			t.Errorf("expected Restarts=1, got %d", updatedRun.Status.Tasks[0].Restarts)
		}
	})

	t.Run("CompletedResultHarvestedEvenIfPodFailsBeforeNextReconcile", func(t *testing.T) {
		scheme := setupScheme(t)
		validInspectLog := []byte(`{
			"version": 2,
			"status": "success",
			"eval": {"task": "task-1", "scorers": [{"name": "choice"}]},
			"samples": [{"id": 1, "scores": {"choice": {"value": "C"}}}]
		}`)

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-completed-before-pod-fail", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		fakeSandbox := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
					return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "log.json\n"}, nil
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				return validInspectLog, nil
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run).Build()
		reconciler := &RunReconciler{
			Client:           kubeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeSandbox,
			ArtifactSink:     artifacts.NewInMemorySink(),
		}
		reconciler.SetCachedManifest(run.Namespace, run.Name, &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{ID: "task-1", Spec: "eval.py@t1"}},
		})
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		sandboxes := createReadyPodsForRun(t, kubeClient, run.Name)
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		if err := reconciler.waitForBackgroundTasks(t.Context(), req.NamespacedName); err != nil {
			t.Fatalf("waitForBackgroundTasks error: %v", err)
		}

		// Pod gets evicted after background execution already succeeded.
		var pod corev1.Pod
		if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: sandboxes[0].Namespace, Name: sandboxes[0].Name}, &pod); err != nil {
			t.Fatalf("get pod error: %v", err)
		}
		pod.Status.Phase = corev1.PodFailed
		pod.Status.Reason = "Evicted"
		if err := kubeClient.Status().Update(t.Context(), &pod); err != nil {
			t.Fatalf("update pod error: %v", err)
		}

		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("harvest reconcile error: %v", err)
		}

		var updatedRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("get run error: %v", err)
		}
		if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseCompleted {
			t.Fatalf("expected Completed result harvested despite subsequent PodFailed, got %s", updatedRun.Status.Tasks[0].Phase)
		}
		if updatedRun.Status.Tasks[0].Restarts != 0 {
			t.Errorf("expected Restarts=0 when completed result harvested, got %d", updatedRun.Status.Tasks[0].Restarts)
		}
	})
}

func TestReconcile_CompletedBackgroundTaskPreservedAcrossTransientStatusWriteError(t *testing.T) {
	scheme := setupScheme(t)

	var inspectCalls atomic.Int32
	var failNextStatusUpdate atomic.Bool
	validInspectLog := []byte(`{
		"version": 2,
		"status": "success",
		"eval": {"task": "task-1", "scorers": [{"name": "choice"}]},
		"samples": [{"id": 1, "scores": {"choice": {"value": "C"}}}]
	}`)

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-transient-status-err", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "abc1234"}, Model: "mockllm/model"},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, c client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" && failNextStatusUpdate.CompareAndSwap(true, false) {
					return errors.New("transient apiserver error")
				}
				return c.Status().Update(ctx, obj, opts...)
			},
		}).
		Build()

	fakeSandbox := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) > 0 && cfg.Command[0] == "inspect" {
				inspectCalls.Add(1)
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			}
			if len(cfg.Command) > 0 && cfg.Command[0] == "ls" {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: "log.json\n"}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			return validInspectLog, nil
		},
	}

	reconciler := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeSandbox,
		ArtifactSink:     artifacts.NewInMemorySink(),
	}
	reconciler.SetCachedManifest(run.Namespace, run.Name, &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{ID: "task-1", Spec: "eval.py@t1"}},
	})
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Turn 1: create sandbox & ready pod.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 1 error: %v", err)
	}
	createReadyPodsForRun(t, kubeClient, run.Name)

	// Turn 2: dispatch background task and wait for it to finish.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 2 error: %v", err)
	}
	if err := reconciler.waitForBackgroundTasks(t.Context(), req.NamespacedName); err != nil {
		t.Fatalf("waitForBackgroundTasks error: %v", err)
	}

	// Turn 3: inject transient status write failure while harvesting completed background task.
	failNextStatusUpdate.Store(true)
	if _, err := reconciler.Reconcile(t.Context(), req); err == nil {
		t.Fatalf("expected transient status update error on turn 3")
	}

	// Turn 4: retry succeeds using cached completed result without re-executing inspect eval.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("turn 4 error: %v", err)
	}
	if got := inspectCalls.Load(); got != 1 {
		t.Errorf("expected inspect eval to execute exactly once across status retry, got %d", got)
	}

	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run error: %v", err)
	}
	if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseCompleted {
		t.Errorf("expected task Completed after retry, got %s", updatedRun.Status.Tasks[0].Phase)
	}
}
