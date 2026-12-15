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
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/workqueue"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/go-logr/logr/funcr"
)

type funcModel func(ctx context.Context, request agent.Request) (*agent.Response, error)

func (f funcModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	return f(ctx, request)
}

type blockingSessionModel struct {
	started chan struct{}
	release chan struct{}
	resp    *agent.Response
	err     error
}

func newBlockingSessionModel(resp *agent.Response, err error) *blockingSessionModel {
	return &blockingSessionModel{
		started: make(chan struct{}, 8),
		release: make(chan struct{}),
		resp:    resp,
		err:     err,
	}
}

func (m *blockingSessionModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	select {
	case m.started <- struct{}{}:
	default:
	}

	select {
	case <-m.release:
		return m.resp, m.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestSessionMessageReconciler_UserAssistantToolStateTransitions(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "session-transitions",
			Namespace: "eval-runner",
			UID:       types.UID("uid-transitions"),
		},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "run a step",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
	}

	turn1Model := newBlockingSessionModel(&agent.Response{
		Text:         "calling bash",
		ToolCalls:    []agent.ToolCall{{ID: "call-1", Command: "echo step"}},
		InputTokens:  10,
		OutputTokens: 5,
	}, nil)
	turn2Model := newBlockingSessionModel(&agent.Response{
		Text:         "all done",
		InputTokens:  12,
		OutputTokens: 4,
	}, nil)

	var modelCalls atomic.Int32
	routingModel := funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
		if modelCalls.Add(1) == 1 {
			return turn1Model.Generate(ctx, request)
		}
		return turn2Model.Generate(ctx, request)
	})

	var specUpdates atomic.Int32
	fakeClient := sandboxclient.NewFakeClient()
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if _, ok := obj.(*v1alpha1.SessionMessage); ok {
					specUpdates.Add(1)
				}
				return cl.Update(ctx, obj, opts...)
			},
		}).
		Build()

	sessionReconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxClient:    fakeClient,
		AgentModel:       routingModel,
		ToolPollInterval: 10 * time.Millisecond,
	}
	sessionReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

	// SessionReconciler creates seq 0 (user).
	if _, err := sessionReconciler.Reconcile(t.Context(), sessionReq); err != nil {
		t.Fatalf("session reconcile 1: %v", err)
	}
	msg0Key := types.NamespacedName{Namespace: session.Namespace, Name: SessionMessageName(session.Name, 0)}
	if _, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg0Key}); err != nil {
		t.Fatalf("message reconcile msg0: %v", err)
	}
	var msg0 v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), msg0Key, &msg0); err != nil {
		t.Fatalf("get msg0: %v", err)
	}
	if msg0.Status.Phase != v1alpha1.SessionMessagePhaseCompleted || msg0.Status.StartedAt == nil || msg0.Status.FinishedAt == nil {
		t.Fatalf("expected msg0 Completed with timestamps, got %+v", msg0.Status)
	}

	// SessionReconciler creates seq 1 (assistant).
	if _, err := sessionReconciler.Reconcile(t.Context(), sessionReq); err != nil {
		t.Fatalf("session reconcile 2: %v", err)
	}
	msg1Key := types.NamespacedName{Namespace: session.Namespace, Name: SessionMessageName(session.Name, 1)}

	// Run msg1 reconcile in a worker goroutine so we can observe Pending -> Running before model returns.
	msg1Done := make(chan error, 1)
	go func() {
		_, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg1Key})
		msg1Done <- err
	}()
	<-turn1Model.started

	var msg1 v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), msg1Key, &msg1); err != nil {
		t.Fatalf("get msg1 while running: %v", err)
	}
	if msg1.Status.Phase != v1alpha1.SessionMessagePhaseRunning || msg1.Status.StartedAt == nil {
		t.Fatalf("expected msg1 Running while model call active, got %+v", msg1.Status)
	}

	// SessionReconciler stays non-blocking while msg1 is Running.
	if _, err := sessionReconciler.Reconcile(t.Context(), sessionReq); err != nil {
		t.Fatalf("session reconcile while msg1 running: %v", err)
	}

	// Unblock turn 1 model and verify single atomic Status persistence.
	close(turn1Model.release)
	if err := <-msg1Done; err != nil {
		t.Fatalf("msg1 reconcile: %v", err)
	}
	if err := kubeClient.Get(t.Context(), msg1Key, &msg1); err != nil {
		t.Fatalf("get msg1 after completion: %v", err)
	}
	if msg1.Status.Phase != v1alpha1.SessionMessagePhaseCompleted || msg1.Status.Text != "calling bash" || len(msg1.Status.ToolCalls) != 1 {
		t.Fatalf("expected msg1 Completed with status text and 1 tool call, got %+v", msg1.Status)
	}

	// SessionReconciler creates seq 2 (tool).
	if _, err := sessionReconciler.Reconcile(t.Context(), sessionReq); err != nil {
		t.Fatalf("session reconcile 3: %v", err)
	}
	msg2Key := types.NamespacedName{Namespace: session.Namespace, Name: SessionMessageName(session.Name, 2)}

	// Reconcile msg2: calls StartAsync and transitions to Running with ActiveToolExecution persisted.
	if res, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg2Key}); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("msg2 start reconcile: res=%+v err=%v", res, err)
	}
	var msg2 v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), msg2Key, &msg2); err != nil {
		t.Fatalf("get msg2 after start: %v", err)
	}
	if msg2.Status.Phase != v1alpha1.SessionMessagePhaseRunning || msg2.Status.ActiveToolExecution == nil {
		t.Fatalf("expected msg2 Running with ActiveToolExecution, got %+v", msg2.Status)
	}
	execID := msg2.Status.ActiveToolExecution.ExecutionID
	if len(fakeClient.StartAsyncCalls) != 1 || fakeClient.StartAsyncCalls[0].ExecutionID != execID {
		t.Fatalf("expected 1 StartAsync call for %q, got %+v", execID, fakeClient.StartAsyncCalls)
	}
	if fakeClient.CallCount != 0 {
		t.Fatalf("expected 0 synchronous Execute calls, got %d", fakeClient.CallCount)
	}

	// Reconcile msg2 while still running -> stays Running and requeues.
	if res, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg2Key}); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("msg2 poll running: res=%+v err=%v", res, err)
	}
	if len(fakeClient.PollAsyncCalls) != 1 {
		t.Fatalf("expected 1 PollAsync call, got %d", len(fakeClient.PollAsyncCalls))
	}

	// Complete async task -> msg2 transitions to Completed with Status.ToolResults populated and ActiveToolExecution cleared.
	fakeClient.SetAsyncTaskStatus(execID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
		Stdout:   "step\n",
	})
	if res, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg2Key}); err != nil || res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("msg2 poll completed: res=%+v err=%v", res, err)
	}
	if err := kubeClient.Get(t.Context(), msg2Key, &msg2); err != nil {
		t.Fatalf("get msg2 after completion: %v", err)
	}
	if msg2.Status.Phase != v1alpha1.SessionMessagePhaseCompleted || msg2.Status.ActiveToolExecution != nil {
		t.Fatalf("expected msg2 Completed with cleared ActiveToolExecution, got %+v", msg2.Status)
	}
	if len(msg2.Status.ToolResults) != 1 || msg2.Status.ToolResults[0].Output != "step\n" {
		t.Fatalf("expected recorded Status.ToolResults 'step\n', got %+v", msg2.Status.ToolResults)
	}

	// Finish turn 2 and verify zero Spec updates occurred across the entire lifecycle.
	close(turn2Model.release)
	terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 10)
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
	if specUpdates.Load() != 0 {
		t.Fatalf("expected 0 SessionMessage Spec updates (all outputs must go through Status), got %d", specUpdates.Load())
	}
}

func TestSessionMessageReconciler_SkipsDeletedOrTerminalParentSession(t *testing.T) {
	testCases := []struct {
		name    string
		session *v1alpha1.Session
	}{
		{
			name:    "DeletedParentSession",
			session: nil,
		},
		{
			name: "SucceededParentSession",
			session: &v1alpha1.Session{
				ObjectMeta: metav1.ObjectMeta{Name: "session-succeeded", Namespace: "eval-runner"},
				Spec:       v1alpha1.SessionSpec{Model: "google/gemini-2.5-flash", Instruction: "hi", Sandbox: v1alpha1.SessionSandboxReference{Name: "sb"}},
				Status:     v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseSucceeded, Outcome: v1alpha1.SessionOutcomeCompleted},
			},
		},
		{
			name: "CanceledParentSession",
			session: &v1alpha1.Session{
				ObjectMeta: metav1.ObjectMeta{Name: "session-canceled", Namespace: "eval-runner"},
				Spec:       v1alpha1.SessionSpec{Model: "google/gemini-2.5-flash", Instruction: "hi", Sandbox: v1alpha1.SessionSandboxReference{Name: "sb"}},
				Status:     v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseCanceled, Outcome: v1alpha1.SessionOutcomeCanceled},
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			sessionName := "missing-session"
			var objects []client.Object
			if testCase.session != nil {
				sessionName = testCase.session.Name
				objects = append(objects, testCase.session)
			}
			msg := &v1alpha1.SessionMessage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      SessionMessageName(sessionName, 1),
					Namespace: "eval-runner",
					Labels:    map[string]string{v1alpha1.LabelSession: sessionName},
				},
				Spec: v1alpha1.SessionMessageSpec{
					SessionName: sessionName,
					Sequence:    1,
					Turn:        1,
					Role:        v1alpha1.SessionMessageRoleAssistant,
				},
			}
			objects = append(objects, msg)

			kubeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(objects...).
				WithStatusSubresource(&v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
				Build()

			var modelCalls atomic.Int32
			reconciler := &SessionMessageReconciler{
				Client: kubeClient,
				Scheme: scheme,
				AgentModel: funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
					modelCalls.Add(1)
					return &agent.Response{Text: "should not be called"}, nil
				}),
			}

			res, err := reconciler.Reconcile(t.Context(), ctrl.Request{
				NamespacedName: types.NamespacedName{Namespace: msg.Namespace, Name: msg.Name},
			})
			if err != nil || res.Requeue || res.RequeueAfter != 0 {
				t.Fatalf("expected no-op reconcile, got res=%+v err=%v", res, err)
			}
			if modelCalls.Load() != 0 {
				t.Fatalf("expected 0 model calls when parent session deleted/terminal, got %d", modelCalls.Load())
			}
			var updated v1alpha1.SessionMessage
			if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: msg.Namespace, Name: msg.Name}, &updated); err != nil {
				t.Fatalf("get msg: %v", err)
			}
			if updated.Status.Phase != "" {
				t.Fatalf("expected message phase unchanged, got %s", updated.Status.Phase)
			}
		})
	}
}

func TestSessionMessageReconciler_ConcurrentSlowAssistantCallsWithoutBlockingSessionReconciler(t *testing.T) {
	scheme := setupScheme(t)

	// Create 4 slow LLM sessions, 1 slow async tool session, and 1 fast session.
	// Slow assistant messages run in parallel SessionMessageReconciler worker goroutines
	// without ever blocking SessionReconciler or preventing the fast session from finishing.
	const slowCount = 4
	slowModels := make(map[string]*blockingSessionModel, slowCount)
	var objects []client.Object
	for i := 0; i < slowCount; i++ {
		name := fmt.Sprintf("session-slow-%d", i)
		slowModels[name] = newBlockingSessionModel(&agent.Response{Text: fmt.Sprintf("slow-%d-done", i)}, nil)
		objects = append(objects, &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner"},
			Spec: v1alpha1.SessionSpec{
				Model:       "google/gemini-2.5-flash",
				Instruction: fmt.Sprintf("slow instruction %d", i),
				Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			},
		})
	}
	slowToolSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-slow-tool", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "mockllm/model",
			Instruction: "```scripted-bash\nsleep 30\n```",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
	}
	fastSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-fast", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "mockllm/model",
			Instruction: "```scripted-bash\necho fast\n```",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
	}
	objects = append(objects, slowToolSession, fastSession)

	var slowToolCompleted atomic.Bool
	fakeClient := &sandboxclient.FakeClient{
		StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			if strings.HasPrefix(executionID, slowToolSession.Name) && !slowToolCompleted.Load() {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
			}
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok\n"}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		Build()

	sessionReconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		NewAgentModel: func(session *v1alpha1.Session) (agent.Model, error) {
			if m, ok := slowModels[session.Name]; ok {
				return m, nil
			}
			return agent.NewScriptedModel(), nil
		},
	}

	// Create seq 0 (user), complete seq 0, and create seq 1 (assistant) for each slow LLM session.
	// Then dispatch all 4 slow assistant messages concurrently on SessionMessageReconciler workers.
	var slowWorkers sync.WaitGroup
	slowErrs := make(chan error, slowCount)
	for i := 0; i < slowCount; i++ {
		name := fmt.Sprintf("session-slow-%d", i)
		sReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: name}}
		if _, err := sessionReconciler.Reconcile(t.Context(), sReq); err != nil {
			t.Fatalf("%s reconcile 1: %v", name, err)
		}
		if _, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: SessionMessageName(name, 0)}}); err != nil {
			t.Fatalf("%s msg0 reconcile: %v", name, err)
		}
		if _, err := sessionReconciler.Reconcile(t.Context(), sReq); err != nil {
			t.Fatalf("%s reconcile 2: %v", name, err)
		}
		msg1Key := types.NamespacedName{Namespace: "eval-runner", Name: SessionMessageName(name, 1)}
		slowWorkers.Add(1)
		go func(key types.NamespacedName) {
			defer slowWorkers.Done()
			if _, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
				slowErrs <- fmt.Errorf("slow worker %s: %w", key.Name, err)
			}
		}(msg1Key)
	}

	// Confirm all 4 slow models are actively running in parallel.
	for name, model := range slowModels {
		select {
		case <-model.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("slow model %s did not start concurrently", name)
		}
	}

	// Advance slowToolSession until its async tool command is Running in the sandbox.
	slowToolReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: slowToolSession.Namespace, Name: slowToolSession.Name}}
	for _, step := range []struct {
		msgSeq int32
	}{
		{msgSeq: 0},
		{msgSeq: 1},
		{msgSeq: 2},
	} {
		if _, err := sessionReconciler.Reconcile(t.Context(), slowToolReq); err != nil {
			t.Fatalf("slow-tool session reconcile before seq %d: %v", step.msgSeq, err)
		}
		msgKey := types.NamespacedName{Namespace: slowToolSession.Namespace, Name: SessionMessageName(slowToolSession.Name, step.msgSeq)}
		if _, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msgKey}); err != nil {
			t.Fatalf("slow-tool msg%d reconcile: %v", step.msgSeq, err)
		}
	}
	var slowToolMsg v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: slowToolSession.Namespace, Name: SessionMessageName(slowToolSession.Name, 2)}, &slowToolMsg); err != nil {
		t.Fatalf("get slow-tool msg2: %v", err)
	}
	if slowToolMsg.Status.Phase != v1alpha1.SessionMessagePhaseRunning || slowToolMsg.Status.ActiveToolExecution == nil {
		t.Fatalf("expected slow-tool msg2 Running with ActiveToolExecution, got %+v", slowToolMsg.Status)
	}

	// SessionReconciler returns immediately for all slow sessions while their models/tools are in flight.
	start := time.Now()
	for i := 0; i < slowCount; i++ {
		sReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: fmt.Sprintf("session-slow-%d", i)}}
		if _, err := sessionReconciler.Reconcile(t.Context(), sReq); err != nil {
			t.Fatalf("slow-%d session reconcile while running: %v", i, err)
		}
	}
	if _, err := sessionReconciler.Reconcile(t.Context(), slowToolReq); err != nil {
		t.Fatalf("slow-tool session reconcile while running: %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("SessionReconciler blocked for %v while slow messages were in flight", elapsed)
	}

	// Meanwhile, the fast session completes end-to-end while all slow models and slow tool remain blocked.
	fastTerminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, fastSession.Namespace, fastSession.Name, 20)
	if fastTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || fastTerminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected fast session Succeeded/Completed, got %s/%s", fastTerminal.Status.Phase, fastTerminal.Status.Outcome)
	}

	// Release all slow models and complete the slow tool command.
	slowToolCompleted.Store(true)
	for _, model := range slowModels {
		close(model.release)
	}
	slowWorkers.Wait()
	close(slowErrs)
	for err := range slowErrs {
		t.Fatal(err)
	}

	for i := 0; i < slowCount; i++ {
		name := fmt.Sprintf("session-slow-%d", i)
		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, "eval-runner", name, 10)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected %s Succeeded/Completed, got %s/%s", name, terminal.Status.Phase, terminal.Status.Outcome)
		}
	}
	slowToolTerminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, slowToolSession.Namespace, slowToolSession.Name, 15)
	if slowToolTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || slowToolTerminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected slow-tool Succeeded/Completed, got %s/%s", slowToolTerminal.Status.Phase, slowToolTerminal.Status.Outcome)
	}
}

func TestSessionMessageReconciler_ConflictRetryPersistsModelResponseWithoutReinvokingModel(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-conflict", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "say hello",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}
	msg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(session.Name, 0),
			Namespace: session.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{
			SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "say hello",
		},
		Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
	}
	msg1 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(session.Name, 1),
			Namespace: session.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{
			SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant,
		},
	}

	var remainingConflicts atomic.Int32
	remainingConflicts.Store(2)
	var conflictRetriesObserved atomic.Int32

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session, msg0, msg1).
		WithStatusSubresource(session, msg0, msg1).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if msg, ok := obj.(*v1alpha1.SessionMessage); ok && subResourceName == "status" && msg.Status.Phase == v1alpha1.SessionMessagePhaseCompleted {
					if remainingConflicts.Add(-1) >= 0 {
						conflictRetriesObserved.Add(1)
						return apierrors.NewConflict(
							schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "sessionmessages"},
							msg.Name,
							errors.New("object has been modified"),
						)
					}
				}
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()

	var modelCalls atomic.Int32
	model := funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
		modelCalls.Add(1)
		return &agent.Response{
			Text:         "hello back",
			ToolCalls:    []agent.ToolCall{{ID: "c1", Command: "echo hi"}},
			InputTokens:  25,
			OutputTokens: 10,
		}, nil
	})

	reconciler := &SessionMessageReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: model,
	}

	msg1Key := types.NamespacedName{Namespace: msg1.Namespace, Name: msg1.Name}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg1Key}); err != nil {
		t.Fatalf("expected conflict retry to succeed without error, got: %v", err)
	}
	if modelCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 model call across 409 conflict retries, got %d", modelCalls.Load())
	}
	if conflictRetriesObserved.Load() != 2 {
		t.Fatalf("expected 2 injected 409 conflicts to be retried, observed %d", conflictRetriesObserved.Load())
	}

	var updated v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), msg1Key, &updated); err != nil {
		t.Fatalf("get msg1: %v", err)
	}
	if updated.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
		t.Fatalf("expected msg1 Completed, got %s", updated.Status.Phase)
	}
	if updated.Status.Text != "hello back" {
		t.Errorf("expected Status.Text='hello back', got %q", updated.Status.Text)
	}
	if len(updated.Status.ToolCalls) != 1 || updated.Status.ToolCalls[0].Command != "echo hi" {
		t.Errorf("expected persisted Status.ToolCalls, got %+v", updated.Status.ToolCalls)
	}
	if updated.Status.Tokens == nil || updated.Status.Tokens.Total != 35 {
		t.Errorf("expected persisted Status.Tokens total=35, got %+v", updated.Status.Tokens)
	}
}

func TestSessionMessageReconciler_TransientKubernetesAPIErrorsRetryWithoutFailingMessage(t *testing.T) {
	testCases := []struct {
		name         string
		failTarget   string
		transientErr error
	}{
		{
			name:         "SandboxGetTransientError",
			failTarget:   "Sandbox",
			transientErr: apierrors.NewServiceUnavailable("apiserver temporarily unavailable"),
		},
		{
			name:         "PodGetTransientError",
			failTarget:   "Pod",
			transientErr: apierrors.NewInternalError(errors.New("etcd timeout")),
		},
		{
			name:         "SecretGetTransientError",
			failTarget:   "Secret",
			transientErr: apierrors.NewTooManyRequests("rate limited", 1),
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			sandbox := &sandboxv1beta1.Sandbox{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "task-sb-transient",
					Namespace: "eval-runner-sandbox",
				},
			}
			pod := &corev1.Pod{
				ObjectMeta: metav1.ObjectMeta{
					Name:      sandbox.Name,
					Namespace: sandbox.Namespace,
				},
				Status: corev1.PodStatus{
					Phase:      corev1.PodRunning,
					PodIP:      "10.244.0.91",
					Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
				},
			}
			authSecret := &corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "task-auth-transient",
					Namespace: "eval-runner",
				},
				Data: map[string][]byte{"token": []byte("bearer-secret")},
			}
			session := &v1alpha1.Session{
				ObjectMeta: metav1.ObjectMeta{
					Name:      "session-transient-" + strings.ToLower(testCase.failTarget),
					Namespace: "eval-runner",
				},
				Spec: v1alpha1.SessionSpec{
					Model:       "mockllm/model",
					Instruction: "```scripted-bash\necho ok\n```",
					Sandbox: v1alpha1.SessionSandboxReference{
						Name:           sandbox.Name,
						Namespace:      sandbox.Namespace,
						AuthSecretName: authSecret.Name,
					},
				},
			}

			var remainingFailures atomic.Int32
			remainingFailures.Store(2)

			kubeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(sandbox, pod, authSecret, session).
				WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
				WithInterceptorFuncs(interceptor.Funcs{
					Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
						matches := false
						switch obj.(type) {
						case *sandboxv1beta1.Sandbox:
							matches = testCase.failTarget == "Sandbox"
						case *corev1.Pod:
							matches = testCase.failTarget == "Pod"
						case *corev1.Secret:
							matches = testCase.failTarget == "Secret"
						}
						if matches && remainingFailures.Add(-1) >= 0 {
							return testCase.transientErr
						}
						return cl.Get(ctx, key, obj, opts...)
					},
				}).
				Build()

			fakeSandboxClient := &sandboxclient.FakeClient{
				StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					return nil
				},
				PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
					return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok\n"}, nil
				},
			}

			sessionReconciler := &SessionReconciler{
				Client: kubeClient,
				Scheme: scheme,
			}
			messageReconciler := &SessionMessageReconciler{
				Client:           kubeClient,
				Scheme:           scheme,
				SandboxNamespace: sandbox.Namespace,
				ClientFactory:    fakeSandboxClient,
				AgentModel:       agent.NewScriptedModel(),
			}

			sessionReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}
			var transientErrorsSeen int
			for i := 0; i < 30; i++ {
				if _, err := sessionReconciler.Reconcile(t.Context(), sessionReq); err != nil {
					t.Fatalf("session reconcile %d: %v", i+1, err)
				}
				var current v1alpha1.Session
				if getErr := kubeClient.Get(t.Context(), sessionReq.NamespacedName, &current); getErr != nil {
					t.Fatalf("get session: %v", getErr)
				}
				if current.Status.Phase.IsTerminal() {
					if current.Status.Phase != v1alpha1.SessionPhaseSucceeded || current.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
						t.Fatalf("expected Succeeded/Completed after transient errors recovered, got %s/%s (msg=%q)",
							current.Status.Phase, current.Status.Outcome, current.Status.Message)
					}
					if transientErrorsSeen != 2 {
						t.Fatalf("expected 2 transient errors retried via controller-runtime backoff, saw %d", transientErrorsSeen)
					}
					if fakeSandboxClient.LastAuthToken != "bearer-secret" {
						t.Errorf("expected auth token to be passed to sandbox client, got %q", fakeSandboxClient.LastAuthToken)
					}
					return
				}

				messages, err := listSessionMessages(t.Context(), kubeClient, session.Namespace, session.Name)
				if err != nil {
					t.Fatalf("list messages: %v", err)
				}
				for _, msg := range messages {
					if msg.Status.Phase.IsTerminal() {
						continue
					}
					msgKey := types.NamespacedName{Namespace: msg.Namespace, Name: msg.Name}
					_, recErr := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msgKey})
					if recErr != nil {
						if !errors.Is(recErr, testCase.transientErr) {
							t.Fatalf("unexpected error on message reconcile %d: %v", i+1, recErr)
						}
						transientErrorsSeen++
						var updatedMsg v1alpha1.SessionMessage
						if err := kubeClient.Get(t.Context(), msgKey, &updatedMsg); err != nil {
							t.Fatalf("get message after transient error: %v", err)
						}
						if updatedMsg.Status.Phase == v1alpha1.SessionMessagePhaseFailed {
							t.Fatalf("expected SessionMessage not to fail permanently on transient %s error", testCase.failTarget)
						}
					}
				}
			}
			t.Fatalf("session did not recover and finish after transient %s errors", testCase.failTarget)
		})
	}
}

func TestSessionMessageReconciler_RestartRecovery(t *testing.T) {
	t.Run("RunningToolWithActiveExecutionPollsWithoutDuplicatingStartAsync", func(t *testing.T) {
		scheme := setupScheme(t)
		startedAt := metav1.NewTime(time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC))
		startedAtMicro := metav1.NewMicroTime(startedAt.Time)
		session := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "session-restart-poll", Namespace: "eval-runner"},
			Spec: v1alpha1.SessionSpec{
				Model:       "google/gemini-2.5-flash",
				Instruction: "run tool",
				Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			},
			Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning, StartedAt: &startedAt},
		}
		execID := sessionToolExecutionID(session.Name, 2, 0)
		msg0 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      SessionMessageName(session.Name, 0),
				Namespace: session.Namespace,
				Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "run tool"},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
		}
		msg1 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      SessionMessageName(session.Name, 1),
				Namespace: session.Namespace,
				Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:     v1alpha1.SessionMessagePhaseCompleted,
				ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "echo once"}},
			},
		}
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name:      SessionMessageName(session.Name, 2),
				Namespace: session.Namespace,
				Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:     v1alpha1.SessionMessagePhaseRunning,
				StartedAt: &startedAt,
				ActiveToolExecution: &v1alpha1.SessionToolExecution{
					CallIndex:   0,
					ExecutionID: execID,
					StartedAt:   &startedAtMicro,
				},
			},
		}

		fakeClient := sandboxclient.NewFakeClient()
		fakeClient.SetAsyncTaskStatus(execID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
			Stdout:   "once\n",
		})
		model := &fakeSessionModel{
			responses: []func(request agent.Request) (*agent.Response, error){
				func(request agent.Request) (*agent.Response, error) {
					return &agent.Response{Text: "done after restart"}, nil
				},
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(session, msg0, msg1, msg2).
			WithStatusSubresource(session, msg0, msg1, msg2).
			Build()

		sessionReconciler := &SessionReconciler{Client: kubeClient, Scheme: scheme}
		messageReconciler := &SessionMessageReconciler{
			Client:        kubeClient,
			Scheme:        scheme,
			SandboxClient: fakeClient,
			AgentModel:    model,
		}
		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 15)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
		}
		if len(fakeClient.StartAsyncCalls) != 0 {
			t.Errorf("expected 0 StartAsync calls on restart when ActiveToolExecution already persisted, got %d", len(fakeClient.StartAsyncCalls))
		}
		if len(fakeClient.PollAsyncCalls) != 1 || fakeClient.PollAsyncCalls[0] != execID {
			t.Errorf("expected 1 PollAsync call for %q, got %v", execID, fakeClient.PollAsyncCalls)
		}
		if model.calls != 1 {
			t.Errorf("expected exactly 1 model call (turn 2), got %d", model.calls)
		}
	})

	t.Run("CrashAfterStartAsyncBeforeStatusPersistHandlesAlreadyExists", func(t *testing.T) {
		scheme := setupScheme(t)
		startedAt := metav1.NewTime(time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC))
		session := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "session-restart-exists", Namespace: "eval-runner"},
			Spec: v1alpha1.SessionSpec{
				Model:       "google/gemini-2.5-flash",
				Instruction: "run tool",
				Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			},
			Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning, StartedAt: &startedAt},
		}
		execID := sessionToolExecutionID(session.Name, 2, 0)
		msg0 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 0), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "run tool"},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
		}
		msg1 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:     v1alpha1.SessionMessagePhaseCompleted,
				ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "echo once"}},
			},
		}
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhasePending},
		}

		fakeClient := sandboxclient.NewFakeClient()
		fakeClient.SetAsyncTaskStatus(execID, sandboxclient.AsyncTaskStatus{
			State:    sandboxclient.AsyncTaskCompleted,
			ExitCode: 0,
			Stdout:   "already-ran\n",
		})
		model := &fakeSessionModel{
			responses: []func(request agent.Request) (*agent.Response, error){
				func(request agent.Request) (*agent.Response, error) {
					return &agent.Response{Text: "recovered"}, nil
				},
			},
		}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(session, msg0, msg1, msg2).
			WithStatusSubresource(session, msg0, msg1, msg2).
			Build()
		sessionReconciler := &SessionReconciler{Client: kubeClient, Scheme: scheme}
		messageReconciler := &SessionMessageReconciler{
			Client: kubeClient, Scheme: scheme, SandboxClient: fakeClient, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 15)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected Succeeded/Completed after ErrAsyncTaskAlreadyExists recovery, got %s/%s (msg=%q)", terminal.Status.Phase, terminal.Status.Outcome, terminal.Status.Message)
		}
		if len(fakeClient.PollAsyncCalls) != 1 || fakeClient.PollAsyncCalls[0] != execID {
			t.Errorf("expected PollAsync for %q, got %v", execID, fakeClient.PollAsyncCalls)
		}
	})

	t.Run("MultiToolCallBatchCrashBetweenCallsResumesRemainingOnly", func(t *testing.T) {
		scheme := setupScheme(t)
		startedAt := metav1.NewTime(time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC))
		session := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "session-restart-batch", Namespace: "eval-runner"},
			Spec: v1alpha1.SessionSpec{
				Model:       "google/gemini-2.5-flash",
				Instruction: "run two tools",
				Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			},
			Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning, StartedAt: &startedAt},
		}
		msg0 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 0), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "run two tools"},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
		}
		msg1 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase: v1alpha1.SessionMessagePhaseCompleted,
				ToolCalls: []v1alpha1.SessionToolCall{
					{ID: "c1", Command: "echo first"},
					{ID: "c2", Command: "echo second"},
				},
			},
		}
		// Tool call 0 already recorded in Status.ToolResults and ActiveToolExecution cleared.
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:     v1alpha1.SessionMessagePhaseRunning,
				StartedAt: &startedAt,
				ToolResults: []v1alpha1.SessionToolResult{
					{ID: "c1", Command: "echo first", Output: "first\n", ExitCode: 0},
				},
			},
		}

		var startedCommands [][]string
		fakeClient := &sandboxclient.FakeClient{
			StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
				startedCommands = append(startedCommands, cfg.Command)
				return nil
			},
			PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "second\n"}, nil
			},
		}
		model := &fakeSessionModel{
			responses: []func(request agent.Request) (*agent.Response, error){
				func(request agent.Request) (*agent.Response, error) {
					return &agent.Response{Text: "both done"}, nil
				},
			},
		}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(session, msg0, msg1, msg2).
			WithStatusSubresource(session, msg0, msg1, msg2).
			Build()
		sessionReconciler := &SessionReconciler{Client: kubeClient, Scheme: scheme}
		messageReconciler := &SessionMessageReconciler{
			Client: kubeClient, Scheme: scheme, SandboxClient: fakeClient, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 20)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
		}
		if len(startedCommands) != 1 || !reflect.DeepEqual(startedCommands[0], []string{"bash", "-c", "echo second"}) {
			t.Fatalf("expected only second tool call to execute on resume, got %v", startedCommands)
		}
	})

	t.Run("RunningAssistantMessageResumesWithoutDuplicatingPriorTurns", func(t *testing.T) {
		scheme := setupScheme(t)
		startedAt := metav1.NewTime(time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC))
		session := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "session-restart-assistant", Namespace: "eval-runner"},
			Spec: v1alpha1.SessionSpec{
				Model:       "google/gemini-2.5-flash",
				Instruction: "solve",
				Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			},
			Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning, StartedAt: &startedAt},
		}
		msg0 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 0), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "solve"},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
		}
		msg1 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:     v1alpha1.SessionMessagePhaseCompleted,
				ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "echo 1"}},
				Tokens:    &v1alpha1.EvalTokens{Input: 40, Output: 10, Total: 50},
			},
		}
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool,
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:       v1alpha1.SessionMessagePhaseCompleted,
				ToolResults: []v1alpha1.SessionToolResult{{ID: "c1", Command: "echo 1", Output: "1\n", ExitCode: 0}},
			},
		}
		// Controller restarted while turn 2 assistant message was Running (in-flight model call lost).
		msg3 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 3), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 3, Turn: 2, Role: v1alpha1.SessionMessageRoleAssistant},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseRunning, StartedAt: &startedAt},
		}

		var observedHistoryLen int
		model := &fakeSessionModel{
			responses: []func(request agent.Request) (*agent.Response, error){
				func(request agent.Request) (*agent.Response, error) {
					observedHistoryLen = len(request.Messages)
					return &agent.Response{Text: "finished on turn 2", InputTokens: 60, OutputTokens: 15}, nil
				},
			},
		}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(session, msg0, msg1, msg2, msg3).
			WithStatusSubresource(session, msg0, msg1, msg2, msg3).
			Build()
		sessionReconciler := &SessionReconciler{Client: kubeClient, Scheme: scheme}
		messageReconciler := &SessionMessageReconciler{
			Client: kubeClient, Scheme: scheme, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 10)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
		}
		if model.calls != 1 {
			t.Errorf("expected 1 model call (re-dispatched turn 2 only), got %d", model.calls)
		}
		if observedHistoryLen != 3 {
			t.Errorf("expected 3 completed messages in history (user, assistant, tool), got %d", observedHistoryLen)
		}
		if terminal.Status.MessageCount != 4 {
			t.Errorf("expected 4 total SessionMessages (no duplicates), got %d", terminal.Status.MessageCount)
		}
	})
}

func TestSessionMessageReconciler_AsyncToolCommandTimeout(t *testing.T) {
	testCases := []struct {
		name               string
		maxOutputBytes     int32
		cancelFn           func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error)
		wantOutputContains []string
	}{
		{
			name:           "captures bounded partial output and cancels process group",
			maxOutputBytes: 120,
			cancelFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{
					State:  sandboxclient.AsyncTaskCompleted,
					Stdout: "Setting up packages...\n" + strings.Repeat("x", 200) + "\n",
					Stderr: "debconf: waiting for lock\n",
				}, nil
			},
			wantOutputContains: []string{
				"Setting up packages...",
				"[...",
				"debconf: waiting for lock",
				"command timed out after 5s",
			},
		},
		{
			name: "logs cancel error without aborting turn",
			cancelFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return nil, errors.New("sandboxd unreachable")
			},
			wantOutputContains: []string{"command timed out after 5s"},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scheme := setupScheme(t)
			baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
			currentTime := baseTime

			session := &v1alpha1.Session{
				ObjectMeta: metav1.ObjectMeta{Name: "session-cmd-timeout", Namespace: "eval-runner"},
				Spec: v1alpha1.SessionSpec{
					Model:                 "google/gemini-2.5-flash",
					Instruction:           "run slow command",
					Sandbox:               v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
					CommandTimeoutSeconds: 5,
					MaxOutputBytes:        testCase.maxOutputBytes,
				},
			}

			var secondRequest agent.Request
			model := &fakeSessionModel{
				responses: []func(request agent.Request) (*agent.Response, error){
					func(request agent.Request) (*agent.Response, error) {
						return &agent.Response{
							ToolCalls: []agent.ToolCall{{ID: "c1", Command: "sleep 60"}},
						}, nil
					},
					func(request agent.Request) (*agent.Response, error) {
						secondRequest = request
						return &agent.Response{Text: "handled timeout"}, nil
					},
				},
			}

			pollCount := 0
			fakeClient := &sandboxclient.FakeClient{
				StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
					return nil
				},
				PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
					pollCount++
					if pollCount == 1 {
						currentTime = currentTime.Add(2 * time.Second)
					} else {
						currentTime = currentTime.Add(4 * time.Second) // total 6s >= 5s CommandTimeoutSeconds
					}
					return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
				},
				CancelAsyncFn: testCase.cancelFn,
			}

			kubeClient := fake.NewClientBuilder().
				WithScheme(scheme).
				WithObjects(session).
				WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
				Build()
			nowFn := func() time.Time { return currentTime }
			sessionReconciler := &SessionReconciler{
				Client: kubeClient,
				Scheme: scheme,
				Now:    nowFn,
			}
			messageReconciler := &SessionMessageReconciler{
				Client:        kubeClient,
				Scheme:        scheme,
				SandboxClient: fakeClient,
				AgentModel:    model,
				Now:           nowFn,
			}

			terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 25)
			if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
				t.Fatalf("expected Succeeded/Completed after tool command timeout, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
			}
			expectedExecutionID := sessionToolExecutionID(session.Name, 2, 0)
			if len(fakeClient.CancelAsyncCalls) != 1 || fakeClient.CancelAsyncCalls[0] != expectedExecutionID {
				t.Errorf("expected 1 CancelAsync call for %q, got %v", expectedExecutionID, fakeClient.CancelAsyncCalls)
			}
			if len(secondRequest.Messages) != 3 || len(secondRequest.Messages[2].ToolResults) != 1 {
				t.Fatalf("expected tool timeout result passed to next model turn, got %+v", secondRequest.Messages)
			}
			toolResult := secondRequest.Messages[2].ToolResults[0]
			if toolResult.ExitCode != 1 {
				t.Errorf("expected ExitCode 1, got %d", toolResult.ExitCode)
			}
			for _, expectedSubstring := range testCase.wantOutputContains {
				if !strings.Contains(toolResult.Output, expectedSubstring) {
					t.Errorf("expected tool output to contain %q, got %q", expectedSubstring, toolResult.Output)
				}
			}
		})
	}
}

func TestSessionMessageReconciler_ManagerContextCancellationLeavesMessageRunning(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-mgr-cancel", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "long task",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}
	msg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name: SessionMessageName(session.Name, 0), Namespace: session.Namespace,
			Labels: map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "long task"},
		Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
	}
	msg1 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace,
			Labels: map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant},
	}

	started := make(chan struct{})
	modelCtxCanceled := make(chan struct{})
	var callNum atomic.Int32
	model := funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
		if callNum.Add(1) == 1 {
			close(started)
			<-ctx.Done()
			close(modelCtxCanceled)
			return nil, ctx.Err()
		}
		return &agent.Response{Text: "resumed after shutdown"}, nil
	})

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session, msg0, msg1).
		WithStatusSubresource(session, msg0, msg1).
		Build()

	reconciler := &SessionMessageReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: model,
	}

	mgrCtx, cancelMgr := context.WithCancel(t.Context())
	msg1Key := types.NamespacedName{Namespace: msg1.Namespace, Name: msg1.Name}
	errCh := make(chan error, 1)
	go func() {
		_, err := reconciler.Reconcile(mgrCtx, ctrl.Request{NamespacedName: msg1Key})
		errCh <- err
	}()

	<-started
	cancelMgr()

	select {
	case <-modelCtxCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected model call context to be canceled on manager shutdown")
	}

	if err := <-errCh; !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context.Canceled from Reconcile on manager shutdown, got %v", err)
	}

	var updated v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), msg1Key, &updated); err != nil {
		t.Fatalf("get msg1: %v", err)
	}
	if updated.Status.Phase != v1alpha1.SessionMessagePhaseRunning {
		t.Fatalf("expected msg1 to remain Running after manager shutdown cancellation, got %s", updated.Status.Phase)
	}

	// Next controller instance reconciles msg1 cleanly to Completed.
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg1Key}); err != nil {
		t.Fatalf("resume reconcile after shutdown: %v", err)
	}
	if err := kubeClient.Get(t.Context(), msg1Key, &updated); err != nil {
		t.Fatalf("get msg1 after resume: %v", err)
	}
	if updated.Status.Phase != v1alpha1.SessionMessagePhaseCompleted || updated.Status.Text != "resumed after shutdown" {
		t.Fatalf("expected msg1 Completed after resume, got %+v", updated.Status)
	}
}

func TestSessionMessageReconciler_SessionDeadlineCancelsInFlightModelCall(t *testing.T) {
	scheme := setupScheme(t)
	// Use a whole-second deadline so metav1.Time serialization preserves it verbatim,
	// and offset the reconciler clock to start 40ms before that deadline.
	deadlineTime := time.Now().UTC().Truncate(time.Second).Add(10 * time.Second)
	deadline := metav1.NewTime(deadlineTime)
	realStart := time.Now()
	nowFn := func() time.Time {
		return deadlineTime.Add(-40 * time.Millisecond).Add(time.Since(realStart))
	}

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-deadline-cancel", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "long task",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			Deadline:    &deadline,
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}
	msg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name: SessionMessageName(session.Name, 0), Namespace: session.Namespace,
			Labels: map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "long task"},
		Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
	}
	msg1 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace,
			Labels: map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant},
	}

	modelCtxExpired := make(chan error, 1)
	model := funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
		<-ctx.Done()
		modelCtxExpired <- ctx.Err()
		return nil, ctx.Err()
	})

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session, msg0, msg1).
		WithStatusSubresource(session, msg0, msg1).
		Build()

	sessionReconciler := &SessionReconciler{Client: kubeClient, Scheme: scheme, Now: nowFn}
	messageReconciler := &SessionMessageReconciler{Client: kubeClient, Scheme: scheme, AgentModel: model, Now: nowFn}

	msg1Key := types.NamespacedName{Namespace: msg1.Namespace, Name: msg1.Name}
	if _, err := messageReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: msg1Key}); err != nil {
		t.Fatalf("msg1 reconcile: %v", err)
	}

	select {
	case ctxErr := <-modelCtxExpired:
		if !errors.Is(ctxErr, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded in model call, got %v", ctxErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected model call context to expire at Session.Spec.Deadline")
	}

	var updatedMsg v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), msg1Key, &updatedMsg); err != nil {
		t.Fatalf("get msg1: %v", err)
	}
	if updatedMsg.Status.Phase != v1alpha1.SessionMessagePhaseFailed || updatedMsg.Status.Message != sessionTimeoutMessage {
		t.Fatalf("expected msg1 Failed with timeout message, got %+v", updatedMsg.Status)
	}

	sessionKey := types.NamespacedName{Namespace: session.Namespace, Name: session.Name}
	if _, err := sessionReconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: sessionKey}); err != nil {
		t.Fatalf("session reconcile after deadline failure: %v", err)
	}
	var updatedSession v1alpha1.Session
	if err := kubeClient.Get(t.Context(), sessionKey, &updatedSession); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if updatedSession.Status.Phase != v1alpha1.SessionPhaseFailed || updatedSession.Status.Outcome != v1alpha1.SessionOutcomeDeadlineExceeded {
		t.Fatalf("expected Session Failed/DeadlineExceeded, got %s/%s", updatedSession.Status.Phase, updatedSession.Status.Outcome)
	}
}

func TestSessionMessageReconciler_ModelCacheIntegration(t *testing.T) {
	ctx := t.Context()
	cacheDir := t.TempDir()
	store := modelcache.NewDirStore(cacheDir)
	var upstreamCalls atomic.Int32
	baseModel := funcModel(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		upstreamCalls.Add(1)
		return &agent.Response{Text: "answer for 550e8400-e29b-41d4-a716-446655440000"}, nil
	})
	session := &v1alpha1.Session{
		Spec: v1alpha1.SessionSpec{Model: "google/gemini-2.5-flash"},
	}

	reconciler := &SessionMessageReconciler{
		AgentModel:      baseModel,
		ModelCacheStore: store,
		ModelCacheMode:  modelcache.ModeOff,
	}

	// Off mode: does not write to cache.
	offModel, err := reconciler.agentModelForSession(ctx, session)
	if err != nil {
		t.Fatalf("agentModelForSession(off): %v", err)
	}
	if _, err := offModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "pod 550e8400-e29b-41d4-a716-446655440000"}}}); err != nil {
		t.Fatalf("off Generate: %v", err)
	}
	if got := countModelCacheEntries(t, cacheDir); got != 0 || upstreamCalls.Load() != 1 {
		t.Fatalf("off mode: store=%d calls=%d, want 0/1", got, upstreamCalls.Load())
	}

	// Record mode: calls upstream and populates cache.
	reconciler.UpdateModelCacheMode(modelcache.ModeRecord)
	recordModel, err := reconciler.agentModelForSession(ctx, session)
	if err != nil {
		t.Fatalf("agentModelForSession(record): %v", err)
	}
	if _, err := recordModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "pod 550e8400-e29b-41d4-a716-446655440000"}}}); err != nil {
		t.Fatalf("record Generate: %v", err)
	}
	if got := countModelCacheEntries(t, cacheDir); got != 1 || upstreamCalls.Load() != 2 {
		t.Fatalf("record mode: store=%d calls=%d, want 1/2", got, upstreamCalls.Load())
	}

	// Replay mode with fresh UUID: cache hit with restored UUID and no upstream call.
	reconciler.UpdateModelCacheMode(modelcache.ModeReplay)
	replayModel, err := reconciler.agentModelForSession(ctx, session)
	if err != nil {
		t.Fatalf("agentModelForSession(replay): %v", err)
	}
	freshUUID := "11111111-2222-3333-4444-555555555555"
	resp, err := replayModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "pod " + freshUUID}}})
	if err != nil {
		t.Fatalf("replay Generate: %v", err)
	}
	if resp.Text != "answer for "+freshUUID {
		t.Errorf("replay response text = %q, want %q", resp.Text, "answer for "+freshUUID)
	}
	if upstreamCalls.Load() != 2 {
		t.Errorf("upstreamCalls after replay hit = %d, want 2", upstreamCalls.Load())
	}
}

func TestSessionMessageReconciler_PerSessionModelCacheModeOverride(t *testing.T) {
	ctx := t.Context()
	cacheDir := t.TempDir()
	store := modelcache.NewDirStore(cacheDir)

	var logMu sync.Mutex
	var logLines []string
	captureLogger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	var upstreamCalls atomic.Int32
	baseModel := funcModel(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		upstreamCalls.Add(1)
		return &agent.Response{Text: "answer for 550e8400-e29b-41d4-a716-446655440000"}, nil
	})

	// Cluster mode stays off while individual Sessions opt into record/replay.
	reconciler := &SessionMessageReconciler{
		AgentModel:      baseModel,
		ModelCacheStore: store,
		ModelCacheMode:  modelcache.ModeOff,
		Logger:          captureLogger,
	}

	recordSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name: "session-record",
			Annotations: map[string]string{
				discovery.AnnotationModelCacheMode: string(modelcache.ModeRecord),
			},
		},
		Spec: v1alpha1.SessionSpec{
			RunName: "run-record",
			Model:   "google/gemini-2.5-flash",
		},
	}
	recordModel, err := reconciler.agentModelForSession(ctx, recordSession)
	if err != nil {
		t.Fatalf("agentModelForSession(record override): %v", err)
	}
	if _, err := recordModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "pod 550e8400-e29b-41d4-a716-446655440000"}}}); err != nil {
		t.Fatalf("record override Generate: %v", err)
	}
	if got := countModelCacheEntries(t, cacheDir); got != 1 || upstreamCalls.Load() != 1 {
		t.Fatalf("record override: store=%d calls=%d, want 1/1", got, upstreamCalls.Load())
	}

	replaySession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name: "session-replay",
			Annotations: map[string]string{
				discovery.AnnotationModelCacheMode: string(modelcache.ModeReplay),
			},
		},
		Spec: v1alpha1.SessionSpec{
			RunName: "run-replay",
			Model:   "google/gemini-2.5-flash",
		},
	}
	replayModel, err := reconciler.agentModelForSession(ctx, replaySession)
	if err != nil {
		t.Fatalf("agentModelForSession(replay override): %v", err)
	}
	freshUUID := "11111111-2222-3333-4444-555555555555"
	resp, err := replayModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "pod " + freshUUID}}})
	if err != nil {
		t.Fatalf("replay override Generate: %v", err)
	}
	if resp.Text != "answer for "+freshUUID {
		t.Errorf("replay override text = %q, want %q", resp.Text, "answer for "+freshUUID)
	}
	if upstreamCalls.Load() != 1 {
		t.Errorf("upstreamCalls after replay override hit = %d, want 1", upstreamCalls.Load())
	}

	// Explicit "off" annotation overrides a non-off cluster mode.
	reconciler.UpdateModelCacheMode(modelcache.ModeRecord)
	offSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name: "session-off",
			Annotations: map[string]string{
				discovery.AnnotationModelCacheMode: string(modelcache.ModeOff),
			},
		},
		Spec: v1alpha1.SessionSpec{
			RunName: "run-off",
			Model:   "google/gemini-2.5-flash",
		},
	}
	offModel, err := reconciler.agentModelForSession(ctx, offSession)
	if err != nil {
		t.Fatalf("agentModelForSession(off override): %v", err)
	}
	if _, err := offModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "uncached prompt"}}}); err != nil {
		t.Fatalf("off override Generate: %v", err)
	}
	if got := countModelCacheEntries(t, cacheDir); got != 1 || upstreamCalls.Load() != 2 {
		t.Fatalf("off override: store=%d calls=%d, want 1/2", got, upstreamCalls.Load())
	}

	// Invalid annotation logs a warning and falls back to cluster mode (ModeRecord).
	invalidSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name: "session-invalid",
			Annotations: map[string]string{
				discovery.AnnotationModelCacheMode: "not-a-valid-mode",
			},
		},
		Spec: v1alpha1.SessionSpec{
			RunName: "run-invalid",
			Model:   "google/gemini-2.5-flash",
		},
	}
	invalidModel, err := reconciler.agentModelForSession(ctx, invalidSession)
	if err != nil {
		t.Fatalf("agentModelForSession(invalid override): %v", err)
	}
	if _, err := invalidModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "prompt for fallback record"}}}); err != nil {
		t.Fatalf("invalid override fallback Generate: %v", err)
	}
	if got := countModelCacheEntries(t, cacheDir); got != 2 || upstreamCalls.Load() != 3 {
		t.Fatalf("invalid override fallback: store=%d calls=%d, want 2/3", got, upstreamCalls.Load())
	}

	logMu.Lock()
	allLogs := strings.Join(logLines, "\n")
	logMu.Unlock()
	for _, want := range []string{
		"modelcache: record",
		"modelcache: hit",
		`"runName"="run-record"`,
		`"runName"="run-replay"`,
		"invalid mode annotation; falling back to cluster mode",
	} {
		if !strings.Contains(allLogs, want) {
			t.Errorf("expected log substring %q in:\n%s", want, allLogs)
		}
	}
}

func TestSessionMessageReconciler_ToolPollingReusesSandboxClientAndSkipsHistoryList(t *testing.T) {
	scheme := setupScheme(t)
	sandbox := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-cache", Namespace: "eval-runner-sandbox"},
	}
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: sandbox.Name, Namespace: sandbox.Namespace},
		Status: corev1.PodStatus{
			Phase:      corev1.PodRunning,
			PodIP:      "10.244.0.42",
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
	authSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "sb-cache-auth", Namespace: "eval-runner"},
		Data:       map[string][]byte{"token": []byte("tok")},
	}
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-poll-cache", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "run ls",
			Sandbox: v1alpha1.SessionSandboxReference{
				Name:           sandbox.Name,
				Namespace:      sandbox.Namespace,
				AuthSecretName: authSecret.Name,
			},
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}
	msg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{Name: SessionMessageName(session.Name, 0), Namespace: session.Namespace, Labels: map[string]string{v1alpha1.LabelSession: session.Name}},
		Spec:       v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 0, Turn: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "run ls"},
		Status:     v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
	}
	msg1 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace, Labels: map[string]string{v1alpha1.LabelSession: session.Name}},
		Spec:       v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant},
		Status: v1alpha1.SessionMessageStatus{
			Phase:     v1alpha1.SessionMessagePhaseCompleted,
			ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "ls -la"}},
		},
	}
	msg2 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace, Labels: map[string]string{v1alpha1.LabelSession: session.Name}},
		Spec:       v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool},
	}

	var listCalls, cachedSandboxGets, cachedPodGets, uncachedSandboxGets, uncachedPodGets, secretGets atomic.Int32
	baseObjects := []client.Object{sandbox, pod, authSecret, session, msg0, msg1, msg2}
	cachedClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(baseObjects...).
		WithStatusSubresource(session, msg0, msg1, msg2).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *sandboxv1beta1.Sandbox:
					cachedSandboxGets.Add(1)
				case *corev1.Pod:
					cachedPodGets.Add(1)
				}
				return cl.Get(ctx, key, obj, opts...)
			},
			List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
				if _, ok := list.(*v1alpha1.SessionMessageList); ok {
					listCalls.Add(1)
				}
				return cl.List(ctx, list, opts...)
			},
		}).
		Build()
	apiReader := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(baseObjects...).
		WithInterceptorFuncs(interceptor.Funcs{
			Get: func(ctx context.Context, cl client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
				switch obj.(type) {
				case *sandboxv1beta1.Sandbox:
					uncachedSandboxGets.Add(1)
				case *corev1.Pod:
					uncachedPodGets.Add(1)
				case *corev1.Secret:
					secretGets.Add(1)
				}
				return cl.Get(ctx, key, obj, opts...)
			},
		}).
		Build()

	var dials, closes, pollCount atomic.Int32
	factory := sandboxclient.FactoryFunc(func(podIP string, opts ...sandboxclient.Option) (sandboxclient.Client, error) {
		dials.Add(1)
		return &sandboxclient.FakeClient{
			StartAsyncFn: func(ctx context.Context, executionID string, cfg sandboxclient.ProcessConfig) error {
				return nil
			},
			PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				n := pollCount.Add(1)
				switch {
				case n <= 3:
					return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskRunning}, nil
				case n == 4:
					return nil, errors.New("connection reset by peer")
				default:
					return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok\n"}, nil
				}
			},
			CloseFn: func() error {
				closes.Add(1)
				return nil
			},
		}, nil
	})

	reconciler := &SessionMessageReconciler{
		Client:           cachedClient,
		APIReader:        apiReader,
		SessionClient:    cachedClient,
		Scheme:           scheme,
		SandboxNamespace: sandbox.Namespace,
		ClientFactory:    factory,
		ToolPollInterval: 10 * time.Millisecond,
	}
	msg2Req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: msg2.Namespace, Name: msg2.Name}}

	// StartAsync + 3 Running PollAsync reconciles should dial once and reuse the cached client.
	for i := 0; i < 4; i++ {
		if res, err := reconciler.Reconcile(t.Context(), msg2Req); err != nil || res.RequeueAfter == 0 {
			t.Fatalf("reconcile %d: res=%+v err=%v", i, res, err)
		}
	}
	if dials.Load() != 1 || closes.Load() != 0 {
		t.Fatalf("expected 1 dial and 0 closes across 4 tool reconciles, got dials=%d closes=%d", dials.Load(), closes.Load())
	}
	if cachedSandboxGets.Load() != 1 || cachedPodGets.Load() != 1 || secretGets.Load() != 1 {
		t.Fatalf("expected 1 cached Sandbox/Pod and 1 Secret Get, got sandbox=%d pod=%d secret=%d",
			cachedSandboxGets.Load(), cachedPodGets.Load(), secretGets.Load())
	}
	if uncachedSandboxGets.Load() != 0 || uncachedPodGets.Load() != 0 {
		t.Fatalf("expected 0 uncached Sandbox/Pod Gets, got sandbox=%d pod=%d", uncachedSandboxGets.Load(), uncachedPodGets.Load())
	}

	// Poll 4 returns a transient RPC error -> evicts and closes the cached client.
	if _, err := reconciler.Reconcile(t.Context(), msg2Req); err == nil {
		t.Fatal("expected transient poll error on poll 4")
	}
	if closes.Load() != 1 {
		t.Fatalf("expected cached client closed on RPC error, got closes=%d", closes.Load())
	}

	// Retry re-dials a fresh client and completes the tool message without listing full history.
	if res, err := reconciler.Reconcile(t.Context(), msg2Req); err != nil || res.RequeueAfter != 0 {
		t.Fatalf("recovery poll reconcile: res=%+v err=%v", res, err)
	}
	if dials.Load() != 2 {
		t.Fatalf("expected 2 total dials after error recovery, got %d", dials.Load())
	}
	if listCalls.Load() != 0 {
		t.Fatalf("expected 0 full-history SessionMessageList calls during tool polling, got %d", listCalls.Load())
	}

	// Closing on session finalization releases the second cached client.
	reconciler.CloseSandboxClient(types.NamespacedName{Namespace: session.Namespace, Name: session.Name})
	if closes.Load() != 2 {
		t.Fatalf("expected second cached client closed on finalization, got closes=%d", closes.Load())
	}
}

func TestSessionMessageReconciler_FastWorkerRedirectsAssistantMessage(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-redirect", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "hi",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}
	msg1 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace, Labels: map[string]string{v1alpha1.LabelSession: session.Name}},
		Spec:       v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant},
	}
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session, msg1).
		WithStatusSubresource(session, msg1).
		Build()

	var modelCalls atomic.Int32
	assistantEvents := NewRequestSource()
	assistantQueue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(assistantQueue.ShutDown)
	if err := assistantEvents.Start(t.Context(), assistantQueue); err != nil {
		t.Fatalf("start assistant RequestSource: %v", err)
	}
	reconciler := &SessionMessageReconciler{
		Client:                 kubeClient,
		Scheme:                 scheme,
		AssistantMessageEvents: assistantEvents,
		AgentModel: funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
			modelCalls.Add(1)
			return &agent.Response{Text: "done"}, nil
		}),
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: msg1.Namespace, Name: msg1.Name}}
	if _, err := reconciler.reconcile(t.Context(), req, false); err != nil {
		t.Fatalf("fast reconcile returned error: %v", err)
	}
	if modelCalls.Load() != 0 {
		t.Fatalf("expected fast worker not to invoke model, got %d calls", modelCalls.Load())
	}
	if assistantQueue.Len() != 1 {
		t.Fatalf("expected 1 redirected assistant request, got %d", assistantQueue.Len())
	}
	redirected, _ := assistantQueue.Get()
	assistantQueue.Done(redirected)
	if redirected.Name != msg1.Name {
		t.Fatalf("redirected request name = %q, want %q", redirected.Name, msg1.Name)
	}
}
