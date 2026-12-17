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
	"sort"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func reconcileSessionUntilTerminal(
	t *testing.T,
	sessionReconciler *SessionReconciler,
	messageReconciler *SessionMessageReconciler,
	namespace string,
	name string,
	maxIterations int,
) v1alpha1.Session {
	t.Helper()
	key := types.NamespacedName{Namespace: namespace, Name: name}
	sessionRequest := ctrl.Request{NamespacedName: key}
	for i := 0; i < maxIterations; i++ {
		if _, err := sessionReconciler.Reconcile(t.Context(), sessionRequest); err != nil {
			t.Fatalf("session reconcile iteration %d failed: %v", i+1, err)
		}
		var session v1alpha1.Session
		if err := sessionReconciler.Get(t.Context(), key, &session); err != nil {
			t.Fatalf("get session after iteration %d: %v", i+1, err)
		}
		if session.Status.Phase.IsTerminal() {
			return session
		}
		if messageReconciler == nil {
			continue
		}
		messages, err := listSessionMessages(t.Context(), sessionReconciler.Client, namespace, name)
		if err != nil {
			t.Fatalf("list session messages after iteration %d: %v", i+1, err)
		}
		for _, msg := range messages {
			if msg.Status.Phase.IsTerminal() {
				continue
			}
			msgReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: msg.Namespace, Name: msg.Name}}
			if _, err := messageReconciler.Reconcile(t.Context(), msgReq); err != nil {
				t.Fatalf("sessionMessage %s reconcile iteration %d failed: %v", msg.Name, i+1, err)
			}
		}
	}
	var session v1alpha1.Session
	_ = sessionReconciler.Get(t.Context(), key, &session)
	t.Fatalf("session %s did not reach terminal phase within %d reconciles (phase=%s, turns=%d)", name, maxIterations, session.Status.Phase, session.Status.Turns)
	return session
}

type fakeSessionModel struct {
	calls     int
	responses []func(request agent.Request) (*agent.Response, error)
}

func (model *fakeSessionModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	index := model.calls
	model.calls++
	if index >= len(model.responses) {
		return &agent.Response{Text: "default-done"}, nil
	}
	return model.responses[index](request)
}

func TestSessionReconciler_MultiTurnSuccess(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC)
	currentTime := baseTime

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "session-multi-turn",
			Namespace: "eval-runner",
			UID:       types.UID("session-uid-1"),
		},
		Spec: v1alpha1.SessionSpec{
			RunName:      "run-1",
			EvalID:       "terminal-bench/hello",
			Model:        "google/gemini-2.5-flash",
			SystemPrompt: "Be concise.",
			Instruction:  "Create hello.txt",
			Sandbox: v1alpha1.SessionSandboxReference{
				Name:      "task-sandbox-1",
				Namespace: "eval-runner-sandbox",
			},
			WorkingDir: "repo",
			Env:        map[string]string{"FOO": "bar"},
		},
	}

	var receivedRequests []agent.Request
	model := &fakeSessionModel{
		responses: []func(request agent.Request) (*agent.Response, error){
			func(request agent.Request) (*agent.Response, error) {
				receivedRequests = append(receivedRequests, request)
				currentTime = currentTime.Add(250 * time.Millisecond)
				return &agent.Response{
					Text: "Running shell command",
					ToolCalls: []agent.ToolCall{
						{ID: "call-1", Command: "echo hello > hello.txt", Opaque: "sig-1"},
					},
					InputTokens:     120,
					OutputTokens:    80,
					ReasoningTokens: 50,
					CacheReadTokens: 40,
				}, nil
			},
			func(request agent.Request) (*agent.Response, error) {
				receivedRequests = append(receivedRequests, request)
				currentTime = currentTime.Add(150 * time.Millisecond)
				return &agent.Response{
					Text:            "Created hello.txt.",
					InputTokens:     180,
					OutputTokens:    40,
					ReasoningTokens: 20,
					CacheReadTokens: 90,
				}, nil
			},
		},
	}

	var executedConfig sandboxclient.ProcessConfig
	fakeClient := &sandboxclient.FakeClient{
		StartAsyncFn: func(ctx context.Context, executionID string, config sandboxclient.ProcessConfig) error {
			executedConfig = config
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			currentTime = currentTime.Add(100 * time.Millisecond)
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok\n"}, nil
		},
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

	terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 20)
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded {
		t.Fatalf("expected phase Succeeded, got %s (msg=%q)", terminal.Status.Phase, terminal.Status.Message)
	}
	if terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected outcome Completed, got %s", terminal.Status.Outcome)
	}
	if terminal.Status.Turns != 2 {
		t.Errorf("expected 2 turns, got %d", terminal.Status.Turns)
	}
	if terminal.Status.MessageCount != 4 {
		t.Errorf("expected 4 messages, got %d", terminal.Status.MessageCount)
	}
	if terminal.Status.Tokens == nil || terminal.Status.Tokens.Input != 300 || terminal.Status.Tokens.Output != 120 ||
		terminal.Status.Tokens.Total != 420 || terminal.Status.Tokens.Reasoning != 70 || terminal.Status.Tokens.CacheRead != 130 {
		t.Errorf("expected tokens Input=300 Output=120 Total=420 Reasoning=70 CacheRead=130, got %+v", terminal.Status.Tokens)
	}
	if terminal.Status.ModelDurationMilliseconds != 400 {
		t.Errorf("expected modelDurationMilliseconds=400, got %d", terminal.Status.ModelDurationMilliseconds)
	}
	if terminal.Status.ToolDurationMilliseconds != 100 {
		t.Errorf("expected toolDurationMilliseconds=100, got %d", terminal.Status.ToolDurationMilliseconds)
	}
	if terminal.Status.DurationMilliseconds != 500 {
		t.Errorf("expected durationMilliseconds=500, got %d", terminal.Status.DurationMilliseconds)
	}

	if !reflect.DeepEqual(executedConfig.Command, []string{"bash", "-c", "echo hello > hello.txt"}) {
		t.Errorf("unexpected sandbox command: %v", executedConfig.Command)
	}
	if executedConfig.Cwd != "repo" || executedConfig.Env["FOO"] != "bar" {
		t.Errorf("unexpected sandbox cwd/env: cwd=%q env=%v", executedConfig.Cwd, executedConfig.Env)
	}
	if len(receivedRequests) != 2 || receivedRequests[0].SystemInstruction != "Be concise." {
		t.Fatalf("expected 2 model requests with system prompt, got %d", len(receivedRequests))
	}
	if len(receivedRequests[1].Messages) != 3 {
		t.Fatalf("expected 3 messages in second model request (user, assistant, tool), got %d", len(receivedRequests[1].Messages))
	}
	if receivedRequests[1].Messages[1].ToolCalls[0].Opaque != "sig-1" {
		t.Errorf("expected Opaque metadata preserved in history, got %q", receivedRequests[1].Messages[1].ToolCalls[0].Opaque)
	}

	var messageList v1alpha1.SessionMessageList
	if err := kubeClient.List(t.Context(), &messageList, client.InNamespace(session.Namespace), client.MatchingLabels{v1alpha1.LabelSession: session.Name}); err != nil {
		t.Fatalf("list session messages: %v", err)
	}
	sort.Slice(messageList.Items, func(i, j int) bool {
		return messageList.Items[i].Spec.Sequence < messageList.Items[j].Spec.Sequence
	})
	if len(messageList.Items) != 4 {
		t.Fatalf("expected 4 persisted SessionMessages, got %d", len(messageList.Items))
	}
	wantRoles := []v1alpha1.SessionMessageRole{
		v1alpha1.SessionMessageRoleUser,
		v1alpha1.SessionMessageRoleAssistant,
		v1alpha1.SessionMessageRoleTool,
		v1alpha1.SessionMessageRoleAssistant,
	}
	for i, message := range messageList.Items {
		if message.Spec.Sequence != int32(i) {
			t.Errorf("message[%d] sequence = %d, want %d", i, message.Spec.Sequence, i)
		}
		if message.Spec.Role != wantRoles[i] {
			t.Errorf("message[%d] role = %s, want %s", i, message.Spec.Role, wantRoles[i])
		}
		if message.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
			t.Errorf("message[%d] status phase = %s, want Completed", i, message.Status.Phase)
		}
		if len(message.OwnerReferences) != 1 || message.OwnerReferences[0].UID != session.UID {
			t.Errorf("message[%d] missing controller ownerRef to session: %+v", i, message.OwnerReferences)
		}
		if message.Labels[v1alpha1.LabelSessionRun] != "run-1" {
			t.Errorf("message[%d] missing run label: %+v", i, message.Labels)
		}
	}
	// Verify outputs are stored in Status and Spec remains immutable inputs.
	if messageList.Items[0].Spec.Text != "Create hello.txt" {
		t.Errorf("expected user prompt in Spec.Text, got %q", messageList.Items[0].Spec.Text)
	}
	if messageList.Items[1].Spec.Text != "" || messageList.Items[1].Status.Text != "Running shell command" || len(messageList.Items[1].Status.ToolCalls) != 1 {
		t.Errorf("expected assistant outputs in Status, got spec.Text=%q status=%+v", messageList.Items[1].Spec.Text, messageList.Items[1].Status)
	}
	if len(messageList.Items[2].Status.ToolResults) != 1 || messageList.Items[2].Status.ToolResults[0].Output != "ok\n" {
		t.Errorf("expected tool output in Status.ToolResults, got %+v", messageList.Items[2].Status.ToolResults)
	}
	if messageList.Items[3].Status.Text != "Created hello.txt." {
		t.Errorf("expected final assistant text in Status.Text, got %q", messageList.Items[3].Status.Text)
	}

	outcome := buildAgentOutcomeFromSession(&terminal, messageList.Items)
	if outcome.result == nil || len(outcome.result.Steps) != 2 {
		t.Fatalf("expected 2 steps in reconstructed agent.Result, got %+v", outcome.result)
	}
	if outcome.result.InputTokens != 300 || outcome.result.OutputTokens != 120 ||
		outcome.result.ReasoningTokens != 70 || outcome.result.CacheReadTokens != 130 {
		t.Errorf("unexpected reconstructed agent.Result tokens: %+v", outcome.result)
	}
	if outcome.result.Steps[0].Text != "Running shell command" || len(outcome.result.Steps[0].ToolCalls) != 1 || len(outcome.result.Steps[0].ToolResults) != 1 ||
		outcome.result.Steps[0].ReasoningTokens != 50 || outcome.result.Steps[0].CacheReadTokens != 40 {
		t.Errorf("unexpected step 0 in reconstructed agent.Result: %+v", outcome.result.Steps[0])
	}
	if outcome.result.Steps[1].Text != "Created hello.txt." ||
		outcome.result.Steps[1].ReasoningTokens != 20 || outcome.result.Steps[1].CacheReadTokens != 90 {
		t.Errorf("unexpected step 1 in reconstructed agent.Result: %+v", outcome.result.Steps[1])
	}
}

func TestSessionReconciler_MaxStepsReached(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-max-steps", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "mockllm/model",
			Instruction: "```scripted-bash\necho 1\necho 2\necho 3\n```",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			MaxSteps:    2,
		},
	}

	fakeClient := &sandboxclient.FakeClient{
		StartAsyncFn: func(ctx context.Context, executionID string, config sandboxclient.ProcessConfig) error {
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok"}, nil
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(session).WithStatusSubresource(session, &v1alpha1.SessionMessage{}).Build()
	sessionReconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		AgentModel:    agent.NewScriptedModel(),
	}

	terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 20)
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded {
		t.Fatalf("expected phase Succeeded, got %s", terminal.Status.Phase)
	}
	if terminal.Status.Outcome != v1alpha1.SessionOutcomeMaxSteps {
		t.Fatalf("expected outcome MaxSteps, got %s", terminal.Status.Outcome)
	}
	if terminal.Status.Turns != 2 {
		t.Errorf("expected 2 turns, got %d", terminal.Status.Turns)
	}
}

func TestSessionReconciler_ModelError(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-model-err", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "Do something",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
	}
	model := &fakeSessionModel{
		responses: []func(request agent.Request) (*agent.Response, error){
			func(request agent.Request) (*agent.Response, error) {
				return nil, errors.New("upstream 503 unavailable")
			},
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(session).WithStatusSubresource(session, &v1alpha1.SessionMessage{}).Build()
	sessionReconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: model,
	}

	terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 10)
	if terminal.Status.Phase != v1alpha1.SessionPhaseFailed {
		t.Fatalf("expected phase Failed, got %s", terminal.Status.Phase)
	}
	if terminal.Status.Outcome != v1alpha1.SessionOutcomeModelError {
		t.Fatalf("expected outcome ModelError, got %s", terminal.Status.Outcome)
	}
	if !strings.Contains(terminal.Status.Message, "upstream 503 unavailable") {
		t.Errorf("expected error message to include cause, got %q", terminal.Status.Message)
	}
}

func TestSessionReconciler_ResumeAfterRestart(t *testing.T) {
	scheme := setupScheme(t)
	startedAt := metav1.NewTime(time.Date(2026, 12, 2, 10, 0, 0, 0, time.UTC))

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-resume", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "Check file",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
		Status: v1alpha1.SessionStatus{
			Phase:     v1alpha1.SessionPhaseRunning,
			StartedAt: &startedAt,
		},
	}
	// Pre-populate seq 0 (user) and seq 1 (assistant with pending tool call) as if controller crashed before executing tools.
	msg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(session.Name, 0),
			Namespace: session.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{
			SessionName: session.Name,
			Sequence:    0,
			Turn:        0,
			Role:        v1alpha1.SessionMessageRoleUser,
			Text:        "Check file",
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
			SessionName: session.Name,
			Sequence:    1,
			Turn:        1,
			Role:        v1alpha1.SessionMessageRoleAssistant,
		},
		Status: v1alpha1.SessionMessageStatus{
			Phase:     v1alpha1.SessionMessagePhaseCompleted,
			ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "ls -la"}},
			Tokens:    &v1alpha1.EvalTokens{Input: 50, Output: 10, Total: 60},
		},
	}

	model := &fakeSessionModel{
		responses: []func(request agent.Request) (*agent.Response, error){
			func(request agent.Request) (*agent.Response, error) {
				return &agent.Response{Text: "All checked", InputTokens: 70, OutputTokens: 15}, nil
			},
		},
	}
	var executedCommands [][]string
	fakeClient := &sandboxclient.FakeClient{
		StartAsyncFn: func(ctx context.Context, executionID string, config sandboxclient.ProcessConfig) error {
			executedCommands = append(executedCommands, config.Command)
			return nil
		},
		PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
			return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "file.txt\n"}, nil
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session, msg0, msg1).
		WithStatusSubresource(session, msg0, msg1).
		Build()

	sessionReconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		AgentModel:    model,
	}

	terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 20)
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
	if model.calls != 1 {
		t.Errorf("expected exactly 1 model call on resume (turn 2 only), got %d", model.calls)
	}
	if len(executedCommands) != 1 || !reflect.DeepEqual(executedCommands[0], []string{"bash", "-c", "ls -la"}) {
		t.Errorf("expected resumed tool command 'ls -la' to execute once, got %v", executedCommands)
	}
	if terminal.Status.Tokens == nil || terminal.Status.Tokens.Total != 145 {
		t.Errorf("expected combined tokens from pre-restart and post-restart turns (145), got %+v", terminal.Status.Tokens)
	}
}

func TestSessionReconciler_MissingSandboxFailsSession(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-missing-sb", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "mockllm/model",
			Instruction: "```scripted-bash\necho hi\n```",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "missing-sb", Namespace: "eval-runner-sandbox"},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		Build()

	sessionReconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: agent.NewScriptedModel(),
	}

	terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, session.Namespace, session.Name, 10)
	if terminal.Status.Phase != v1alpha1.SessionPhaseFailed || terminal.Status.Outcome != v1alpha1.SessionOutcomeFailed {
		t.Fatalf("expected Failed/Failed when sandbox missing, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
	if !strings.Contains(terminal.Status.Message, "not found") {
		t.Errorf("expected message to mention sandbox not found, got %q", terminal.Status.Message)
	}
}

func TestSessionReconciler_DeadlineFinalizesWhileMessageInFlight(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	currentTime := baseTime
	deadline := metav1.NewTime(baseTime.Add(30 * time.Second))

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-deadline-wait", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "long task",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
			Deadline:    &deadline,
		},
	}
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		Build()

	reconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
		Now:    func() time.Time { return currentTime },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

	// Reconcile 1: creates seq 0 (user) and returns RequeueAfter matching remaining deadline.
	res, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	if res.RequeueAfter != 30*time.Second {
		t.Fatalf("expected RequeueAfter=30s while waiting before deadline, got %+v", res)
	}

	// Advance clock past deadline while seq 0 is still not completed -> SessionReconciler finalizes Session.
	currentTime = baseTime.Add(31 * time.Second)
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile after deadline: %v", err)
	}
	var updated v1alpha1.Session
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if updated.Status.Phase != v1alpha1.SessionPhaseFailed || updated.Status.Outcome != v1alpha1.SessionOutcomeDeadlineExceeded {
		t.Fatalf("expected Failed/DeadlineExceeded, got %s/%s", updated.Status.Phase, updated.Status.Outcome)
	}
}

func TestSessionReconciler_NoRedundantStatusUpdatesWhileWaiting(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	currentTime := baseTime
	startedAt := metav1.NewTime(baseTime)

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-quiet", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "quiet test",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
		Status: v1alpha1.SessionStatus{
			Phase:        v1alpha1.SessionPhaseRunning,
			MessageCount: 1,
			StartedAt:    &startedAt,
			ObservedAt:   &startedAt,
		},
	}
	msg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(session.Name, 0),
			Namespace: session.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: session.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{
			SessionName: session.Name,
			Sequence:    0,
			Turn:        0,
			Role:        v1alpha1.SessionMessageRoleUser,
			Text:        "quiet test",
		},
		Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseRunning},
	}

	var statusUpdates atomic.Int32
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session, msg0).
		WithStatusSubresource(session, msg0).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if _, ok := obj.(*v1alpha1.Session); ok && subResourceName == "status" {
					statusUpdates.Add(1)
				}
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()

	reconciler := &SessionReconciler{
		Client: kubeClient,
		Scheme: scheme,
		Now:    func() time.Time { return currentTime },
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

	currentTime = baseTime.Add(5 * time.Second)
	res, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("reconcile: %v", err)
	}
	if res.Requeue || res.RequeueAfter != 0 {
		t.Fatalf("expected empty ctrl.Result{} with no deadline, got %+v", res)
	}
	if statusUpdates.Load() != 0 {
		t.Fatalf("expected 0 redundant Session status updates when metrics unchanged, got %d", statusUpdates.Load())
	}
}

func TestRunReconciler_AgentSession_RestartSafetyAndDeadlineCancel(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	currentTime := baseTime
	deadline := metav1.NewTime(baseTime.Add(10 * time.Minute))

	timeout := 600
	manifest := &v1alpha1.Manifest{
		Evals: []v1alpha1.ManifestEval{{
			ID:        "task-agent-session",
			Spec:      "eval.py@agent",
			Image:     "task-image:v1",
			Command:   []string{"verify.sh"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Agent: &v1alpha1.ManifestEvalAgent{
				InstructionPath: "/workspace/out/inst.md",
				TimeoutSeconds:  &timeout,
			},
		}},
	}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-agent-restart",
			Namespace: "eval-runner",
			UID:       types.UID("run-uid-agent-1"),
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase:             v1alpha1.RunPhaseRunning,
			ExecutionDeadline: &deadline,
		},
	}

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, config sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
		ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
			if path == "/out/inst.md" || path == "out/inst.md" {
				return []byte("```scripted-bash\ntrue\n```"), nil
			}
			return nil, fmt.Errorf("unexpected read: %s", path)
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
		Build()

	reconciler1 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-instance-1",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return currentTime },
	}
	reconciler1.SetCachedManifest(run.Namespace, run.Name, manifest)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// Reconcile 1: create sandbox
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1 error: %v", err)
	}
	var sandboxList sandboxv1beta1.SandboxList
	if err := kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil {
		t.Fatalf("list sandboxes: %v", err)
	}
	if len(sandboxList.Items) != 1 {
		t.Fatalf("expected 1 sandbox, got %d", len(sandboxList.Items))
	}
	createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.88")

	// Reconcile 2: RunReconciler creates Session and records SessionName
	if _, err := reconciler1.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 2 error: %v", err)
	}
	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run: %v", err)
	}
	sessionName := updatedRun.Status.Evals[0].SessionName
	if sessionName == "" {
		t.Fatalf("expected SessionName to be recorded on task status")
	}

	var createdSession v1alpha1.Session
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &createdSession); err != nil {
		t.Fatalf("get created session: %v", err)
	}
	if len(createdSession.OwnerReferences) != 1 || createdSession.OwnerReferences[0].UID != run.UID {
		t.Errorf("expected session ownerRef to Run UID %s, got %+v", run.UID, createdSession.OwnerReferences)
	}
	if createdSession.Spec.MaxSteps != 0 {
		t.Errorf("expected session spec.maxSteps 0 when agent.maxSteps is omitted, got %d", createdSession.Spec.MaxSteps)
	}
	if createdSession.Spec.Deadline == nil || !createdSession.Spec.Deadline.Time.Equal(baseTime.Add(time.Duration(timeout)*time.Second)) {
		t.Errorf("expected session deadline %v, got %v", baseTime.Add(time.Duration(timeout)*time.Second), createdSession.Spec.Deadline)
	}

	// Simulate controller restart with a new InstanceID: sandbox must NOT be marked dirty/restarted while Session is active.
	reconciler2 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-instance-2",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     &artifacts.LocalDirStore{BaseDir: t.TempDir()},
		AgentModel:       agent.NewScriptedModel(),
		Now:              func() time.Time { return currentTime },
	}
	reconciler2.SetCachedManifest(run.Namespace, run.Name, manifest)

	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile after restart error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get run after restart: %v", err)
	}
	if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseRunning || updatedRun.Status.Evals[0].Restarts != 0 {
		t.Fatalf("expected task to stay Running with 0 restarts across controller restart, got phase=%s restarts=%d", updatedRun.Status.Evals[0].Phase, updatedRun.Status.Evals[0].Restarts)
	}

	// Advance clock past Run execution deadline: RunReconciler must cancel the active Session.
	currentTime = baseTime.Add(15 * time.Minute)
	if _, err := reconciler2.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile after deadline error: %v", err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &createdSession); err != nil {
		t.Fatalf("get session after deadline: %v", err)
	}
	if createdSession.Status.Phase != v1alpha1.SessionPhaseCanceled || createdSession.Status.Outcome != v1alpha1.SessionOutcomeCanceled {
		t.Errorf("expected Session to be Canceled on Run deadline, got %s/%s", createdSession.Status.Phase, createdSession.Status.Outcome)
	}
}

func TestRunReconciler_AgentSession_ModelErrorAndMaxSteps(t *testing.T) {
	t.Run("model error fails task without running verify", func(t *testing.T) {
		scheme := setupScheme(t)
		timeout := 600
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{
				ID:        "task-agent-err",
				Spec:      "eval.py@agent",
				Image:     "task-image:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestEvalAgent{
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &timeout,
				},
			}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-agent-model-err", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "google/gemini-2.5-flash"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		verifyRan := false
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, config sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				if len(config.Command) > 0 && config.Command[0] == "verify.sh" {
					verifyRan = true
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				if path == "/out/inst.md" || path == "out/inst.md" {
					return []byte("solve"), nil
				}
				return nil, fmt.Errorf("unexpected read: %s", path)
			},
		}
		failingModel := &fakeSessionModel{
			responses: []func(request agent.Request) (*agent.Response, error){
				func(request agent.Request) (*agent.Response, error) {
					return nil, errors.New("quota exceeded")
				},
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).Build()
		runReconciler := &RunReconciler{
			Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
			SandboxClient: fakeClient, ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()}, AgentModel: failingModel,
		}
		sessionReconciler := &SessionReconciler{
			Client: kubeClient, Scheme: scheme,
		}
		messageReconciler := &SessionMessageReconciler{
			Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
			SandboxClient: fakeClient, AgentModel: failingModel,
		}
		runReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		var sandboxList sandboxv1beta1.SandboxList
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.89")

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		var updatedRun v1alpha1.Run
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		sessionName := updatedRun.Status.Evals[0].SessionName
		if sessionName == "" {
			t.Fatal("expected SessionName to be recorded")
		}

		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, run.Namespace, sessionName, 10)
		if terminal.Status.Outcome != v1alpha1.SessionOutcomeModelError {
			t.Fatalf("expected ModelError outcome, got %s", terminal.Status.Outcome)
		}

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}
		if verifyRan {
			t.Errorf("expected verify.sh not to run after SessionOutcomeModelError")
		}
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseFailed {
			t.Errorf("expected task Failed, got %s", updatedRun.Status.Evals[0].Phase)
		}
		if !strings.Contains(updatedRun.Status.Evals[0].Message, "agent model error: quota exceeded") {
			t.Errorf("expected model error message, got %q", updatedRun.Status.Evals[0].Message)
		}
	})

	t.Run("max steps proceeds to verify with loop-ending message", func(t *testing.T) {
		scheme := setupScheme(t)
		timeout := 600
		maxSteps := 1
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{{
				ID:        "task-agent-maxsteps",
				Spec:      "eval.py@agent",
				Image:     "task-image:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestEvalAgent{
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &timeout,
					MaxSteps:        &maxSteps,
				},
			}},
		}
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: "run-agent-maxsteps", Namespace: "eval-runner"},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git://repo", Commit: "commit1"}, Model: "mockllm/model"},
			Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseRunning},
		}

		verifyRan := false
		fakeClient := &sandboxclient.FakeClient{
			ExecFn: func(call int, ctx context.Context, config sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			StartAsyncFn: func(ctx context.Context, executionID string, config sandboxclient.ProcessConfig) error {
				if len(config.Command) > 0 && config.Command[0] == "verify.sh" {
					verifyRan = true
				}
				return nil
			},
			PollAsyncFn: func(ctx context.Context, executionID string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0}, nil
			},
			ReadFileFn: func(ctx context.Context, path string) ([]byte, error) {
				if path == "/out/results.json" {
					return []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": true, "score": 1.0}]}`), nil
				}
				if path == "/out/inst.md" || path == "out/inst.md" {
					return []byte("```scripted-bash\necho 1\necho 2\necho 3\n```"), nil
				}
				return nil, fmt.Errorf("unexpected read: %s", path)
			},
		}

		kubeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(run).WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).Build()
		runReconciler := &RunReconciler{
			Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
			SandboxClient: fakeClient, ArtifactSink: &artifacts.LocalDirStore{BaseDir: t.TempDir()}, AgentModel: agent.NewScriptedModel(),
		}
		sessionReconciler := &SessionReconciler{
			Client: kubeClient, Scheme: scheme,
		}
		messageReconciler := &SessionMessageReconciler{
			Client: kubeClient, Scheme: scheme, SandboxNamespace: "eval-runner-sandbox",
			SandboxClient: fakeClient, AgentModel: agent.NewScriptedModel(),
		}
		runReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 1 error: %v", err)
		}
		var sandboxList sandboxv1beta1.SandboxList
		_ = kubeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox"))
		createReadySandboxPod(t, kubeClient, sandboxList.Items[0].Name, "10.244.0.90")

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 2 error: %v", err)
		}
		var updatedRun v1alpha1.Run
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		sessionName := updatedRun.Status.Evals[0].SessionName

		var session v1alpha1.Session
		_ = kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &session)
		if session.Spec.MaxSteps != 1 {
			t.Fatalf("expected session spec.maxSteps 1 from agent.maxSteps, got %d", session.Spec.MaxSteps)
		}
		if session.Spec.Deadline == nil {
			t.Fatalf("expected session spec.deadline to be preserved from agent.timeoutSeconds")
		}

		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, run.Namespace, sessionName, 15)
		if terminal.Status.Outcome != v1alpha1.SessionOutcomeMaxSteps {
			t.Fatalf("expected MaxSteps outcome, got %s", terminal.Status.Outcome)
		}

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}
		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 4 error: %v", err)
		}
		if !verifyRan {
			t.Errorf("expected verify.sh to run after SessionOutcomeMaxSteps")
		}
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		if updatedRun.Status.Evals[0].Phase != v1alpha1.EvalPhaseCompleted {
			t.Errorf("expected task Completed, got %s (msg=%q)", updatedRun.Status.Evals[0].Phase, updatedRun.Status.Evals[0].Message)
		}
		if !strings.Contains(updatedRun.Status.Evals[0].Message, "agent loop stopped: step bound reached") {
			t.Errorf("expected loop-ending message, got %q", updatedRun.Status.Evals[0].Message)
		}
	})
}

func startTestRequestSource(t *testing.T) (*RequestSource, workqueue.TypedRateLimitingInterface[reconcile.Request]) {
	t.Helper()
	requestSource := NewRequestSource()
	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(queue.ShutDown)
	if err := requestSource.Start(t.Context(), queue); err != nil {
		t.Fatalf("start RequestSource: %v", err)
	}
	return requestSource, queue
}

func TestSessionControllers_ThrottledNudgesAndDroppedWakeRecovery(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 4, 15, 12, 0, 0, 0, time.UTC)

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-recovery", Namespace: "eval-runner", UID: types.UID("uid-session")},
		Spec: v1alpha1.SessionSpec{
			RunName:     "run-recovery",
			Model:       "mockllm/model",
			Instruction: "No tool calls needed.",
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		Build()

	runEvents, runQueue := startTestRequestSource(t)
	sessionEvents, sessionQueue := startTestRequestSource(t)
	sessionMessageEvents, messageQueue := startTestRequestSource(t)
	assistantMessageEvents, assistantQueue := startTestRequestSource(t)

	runReconciler := &RunReconciler{
		SessionEvents: sessionEvents,
		Now:           func() time.Time { return now },
	}
	sessionReconciler := &SessionReconciler{
		Client: kubeClient, Scheme: scheme,
		SessionEvents: sessionEvents, SessionMessageEvents: sessionMessageEvents,
		AssistantMessageEvents: assistantMessageEvents, RunEvents: runEvents,
		Now: func() time.Time { return now },
	}
	messageReconciler := &SessionMessageReconciler{
		Client: kubeClient, Scheme: scheme,
		SessionMessageEvents: sessionMessageEvents, AssistantMessageEvents: assistantMessageEvents,
		SessionEvents: sessionEvents,
		AgentModel:    agent.NewScriptedModel(),
		Now:           func() time.Time { return now },
	}

	// First observation after controller restart nudges immediately.
	runReconciler.nudgeSessionIfDue("eval-runner", "run-recovery", session.Namespace, session.Name)
	if sessionQueue.Len() != 1 {
		t.Fatalf("expected 1 initial recovery nudge, got %d", sessionQueue.Len())
	}
	// Repeated observations within the 30s throttle window are suppressed.
	now = now.Add(defaultSessionRecoveryNudgeInterval - time.Second)
	runReconciler.nudgeSessionIfDue("eval-runner", "run-recovery", session.Namespace, session.Name)
	if sessionQueue.Len() != 1 {
		t.Fatalf("expected nudge within throttle window to be suppressed, got %d", sessionQueue.Len())
	}

	// Process the initial nudge: SessionReconciler creates message 0 and enqueues it.
	sessionRequest, _ := sessionQueue.Get()
	sessionQueue.Done(sessionRequest)
	sessionKey := sessionRequest.NamespacedName
	if _, err := sessionReconciler.Reconcile(t.Context(), sessionRequest); err != nil {
		t.Fatalf("initial session reconcile error: %v", err)
	}
	if messageQueue.Len() != 1 {
		t.Fatalf("expected SessionMessage event after creating message 0, got %d", messageQueue.Len())
	}
	// Intentionally drop wake event to simulate a lost in-memory wake.
	dropped, _ := messageQueue.Get()
	messageQueue.Done(dropped)

	// Advancing past the throttle interval re-nudges SessionReconciler, which recovers the pending message.
	now = now.Add(time.Second)
	runReconciler.nudgeSessionIfDue("eval-runner", "run-recovery", session.Namespace, session.Name)
	if sessionQueue.Len() != 1 {
		t.Fatalf("expected recovery nudge after throttle interval, got %d", sessionQueue.Len())
	}

	// Drive remaining Session -> SessionMessage (fast + assistant) -> Session -> Run handoffs strictly from workqueues.
	wokeRun := false
	sawAssistantRoute := false
	for step := 0; step < 15 && !wokeRun; step++ {
		switch {
		case sessionQueue.Len() > 0:
			req, _ := sessionQueue.Get()
			sessionQueue.Done(req)
			if _, err := sessionReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("session reconcile step %d error: %v", step, err)
			}
		case messageQueue.Len() > 0:
			req, _ := messageQueue.Get()
			messageQueue.Done(req)
			if _, err := messageReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("message reconcile step %d error: %v", step, err)
			}
		case assistantQueue.Len() > 0:
			sawAssistantRoute = true
			req, _ := assistantQueue.Get()
			assistantQueue.Done(req)
			if _, err := messageReconciler.Reconcile(t.Context(), req); err != nil {
				t.Fatalf("assistant reconcile step %d error: %v", step, err)
			}
		case runQueue.Len() > 0:
			req, _ := runQueue.Get()
			runQueue.Done(req)
			if req.Name != "run-recovery" {
				t.Fatalf("expected Run wake for run-recovery, got %q", req.Name)
			}
			wokeRun = true
		default:
			t.Fatalf("stalled at step %d with no pending workqueue items", step)
		}
	}
	if !wokeRun {
		t.Fatal("did not receive Run completion wake event")
	}
	if !sawAssistantRoute {
		t.Fatal("expected assistant SessionMessage to route through AssistantMessageEvents")
	}

	// Forgetting a finished Session clears its throttle entry.
	runReconciler.forgetSessionNudge(sessionKey)
	if len(runReconciler.sessionNudges) != 0 {
		t.Errorf("expected sessionNudges map empty after forget, got %d entries", len(runReconciler.sessionNudges))
	}
}

func TestRequestSource_BuffersBeforeStartAndNeverDrops(t *testing.T) {
	requestSource := NewRequestSource()
	firstKey := types.NamespacedName{Namespace: "eval-runner", Name: "session-a"}
	secondKey := types.NamespacedName{Namespace: "eval-runner", Name: "session-b"}

	// Enqueues before Start are buffered and deduplicated.
	requestSource.Enqueue(firstKey)
	requestSource.Enqueue(firstKey)
	requestSource.Enqueue(secondKey)

	queue := workqueue.NewTypedRateLimitingQueue(workqueue.DefaultTypedControllerRateLimiter[reconcile.Request]())
	t.Cleanup(queue.ShutDown)
	if err := requestSource.Start(t.Context(), queue); err != nil {
		t.Fatalf("start RequestSource: %v", err)
	}
	if queue.Len() != 2 {
		t.Fatalf("expected 2 flushed pre-start requests, got %d", queue.Len())
	}

	// Enqueuing a large burst after Start adds directly to the unbounded workqueue without blocking or dropping.
	const burstSize = 5000
	for i := 0; i < burstSize; i++ {
		requestSource.Enqueue(types.NamespacedName{Namespace: "eval-runner", Name: fmt.Sprintf("burst-%d", i)})
	}
	if queue.Len() != 2+burstSize {
		t.Fatalf("expected %d queued items, got %d", 2+burstSize, queue.Len())
	}
}
