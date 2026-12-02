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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func waitForInFlightSession(ctx context.Context, r *SessionReconciler, sessionKey types.NamespacedName) {
	r.inFlightMu.Lock()
	var waitChannels []chan struct{}
	for _, call := range r.inFlightModels {
		if call.sessionKey == sessionKey {
			waitChannels = append(waitChannels, call.doneCh)
		}
	}
	r.inFlightMu.Unlock()

	for _, doneCh := range waitChannels {
		select {
		case <-doneCh:
		case <-ctx.Done():
			return
		}
	}
}

func reconcileSessionUntilTerminal(
	t *testing.T,
	sessionReconciler *SessionReconciler,
	namespace string,
	name string,
	maxIterations int,
) v1alpha1.Session {
	t.Helper()
	key := types.NamespacedName{Namespace: namespace, Name: name}
	request := ctrl.Request{NamespacedName: key}
	for i := 0; i < maxIterations; i++ {
		if _, err := sessionReconciler.Reconcile(t.Context(), request); err != nil {
			t.Fatalf("session reconcile iteration %d failed: %v", i+1, err)
		}
		var session v1alpha1.Session
		if err := sessionReconciler.Get(t.Context(), key, &session); err != nil {
			t.Fatalf("get session after iteration %d: %v", i+1, err)
		}
		if session.Status.Phase.IsTerminal() {
			return session
		}
		waitForInFlightSession(t.Context(), sessionReconciler, key)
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
			TaskID:       "terminal-bench/hello",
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
					InputTokens:  120,
					OutputTokens: 30,
				}, nil
			},
			func(request agent.Request) (*agent.Response, error) {
				receivedRequests = append(receivedRequests, request)
				currentTime = currentTime.Add(150 * time.Millisecond)
				return &agent.Response{
					Text:         "Created hello.txt.",
					InputTokens:  180,
					OutputTokens: 20,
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

	reconciler := &SessionReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		AgentModel:    model,
		Now:           func() time.Time { return currentTime },
	}

	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 20)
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
	if terminal.Status.Tokens == nil || terminal.Status.Tokens.Input != 300 || terminal.Status.Tokens.Output != 50 || terminal.Status.Tokens.Total != 350 {
		t.Errorf("expected tokens Input=300 Output=50 Total=350, got %+v", terminal.Status.Tokens)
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
		if message.Spec.Sequence != i {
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
	reconciler := &SessionReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		AgentModel:    agent.NewScriptedModel(),
	}

	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 20)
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
	reconciler := &SessionReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: model,
	}

	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 5)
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
			ToolCalls:   []v1alpha1.SessionToolCall{{ID: "c1", Command: "ls -la"}},
		},
		Status: v1alpha1.SessionMessageStatus{
			Phase:  v1alpha1.SessionMessagePhaseCompleted,
			Tokens: &v1alpha1.TaskTokens{Input: 50, Output: 10, Total: 60},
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

	reconciler := &SessionReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		AgentModel:    model,
	}

	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 20)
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

	reconciler := &SessionReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: agent.NewScriptedModel(),
	}

	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 10)
	if terminal.Status.Phase != v1alpha1.SessionPhaseFailed || terminal.Status.Outcome != v1alpha1.SessionOutcomeFailed {
		t.Fatalf("expected Failed/Failed when sandbox missing, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
	if !strings.Contains(terminal.Status.Message, "not found") {
		t.Errorf("expected message to mention sandbox not found, got %q", terminal.Status.Message)
	}
}

func TestRunReconciler_AgentSession_RestartSafetyAndDeadlineCancel(t *testing.T) {
	scheme := setupScheme(t)
	baseTime := time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC)
	currentTime := baseTime
	deadline := metav1.NewTime(baseTime.Add(10 * time.Minute))

	timeout := 600
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{
			ID:        "task-agent-session",
			Spec:      "eval.py@agent",
			Image:     "task-image:v1",
			Command:   []string{"verify.sh"},
			Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
			Agent: &v1alpha1.ManifestTaskAgent{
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
		ArtifactSink:     artifacts.NewInMemorySink(),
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
	sessionName := updatedRun.Status.Tasks[0].SessionName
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

	// Simulate controller restart with a new InstanceID: sandbox must NOT be marked dirty/restarted while Session is active.
	reconciler2 := &RunReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		InstanceID:       "controller-instance-2",
		SandboxNamespace: "eval-runner-sandbox",
		SandboxClient:    fakeClient,
		ArtifactSink:     artifacts.NewInMemorySink(),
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
	if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseRunning || updatedRun.Status.Tasks[0].Restarts != 0 {
		t.Fatalf("expected task to stay Running with 0 restarts across controller restart, got phase=%s restarts=%d", updatedRun.Status.Tasks[0].Phase, updatedRun.Status.Tasks[0].Restarts)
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
			Tasks: []v1alpha1.ManifestTask{{
				ID:        "task-agent-err",
				Spec:      "eval.py@agent",
				Image:     "task-image:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestTaskAgent{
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
			SandboxClient: fakeClient, ArtifactSink: artifacts.NewInMemorySink(), AgentModel: failingModel,
		}
		sessionReconciler := &SessionReconciler{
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
		sessionName := updatedRun.Status.Tasks[0].SessionName
		if sessionName == "" {
			t.Fatal("expected SessionName to be recorded")
		}

		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, run.Namespace, sessionName, 5)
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
		if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseFailed {
			t.Errorf("expected task Failed, got %s", updatedRun.Status.Tasks[0].Phase)
		}
		if !strings.Contains(updatedRun.Status.Tasks[0].Message, "agent model error: quota exceeded") {
			t.Errorf("expected model error message, got %q", updatedRun.Status.Tasks[0].Message)
		}
	})

	t.Run("max steps proceeds to verify with loop-ending message", func(t *testing.T) {
		scheme := setupScheme(t)
		timeout := 600
		manifest := &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{{
				ID:        "task-agent-maxsteps",
				Spec:      "eval.py@agent",
				Image:     "task-image:v1",
				Command:   []string{"verify.sh"},
				Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
				Agent: &v1alpha1.ManifestTaskAgent{
					InstructionPath: "/workspace/out/inst.md",
					TimeoutSeconds:  &timeout,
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
				if len(config.Command) > 0 && config.Command[0] == "verify.sh" {
					verifyRan = true
				}
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			StartAsyncFn: func(ctx context.Context, executionID string, config sandboxclient.ProcessConfig) error {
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
			SandboxClient: fakeClient, ArtifactSink: artifacts.NewInMemorySink(), AgentModel: agent.NewScriptedModel(),
		}
		sessionReconciler := &SessionReconciler{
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
		sessionName := updatedRun.Status.Tasks[0].SessionName

		// Lower maxSteps on the created Session to trigger SessionOutcomeMaxSteps in 1 turn.
		var session v1alpha1.Session
		_ = kubeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &session)
		session.Spec.MaxSteps = 1
		if err := kubeClient.Update(t.Context(), &session); err != nil {
			t.Fatalf("update session maxSteps: %v", err)
		}

		terminal := reconcileSessionUntilTerminal(t, sessionReconciler, run.Namespace, sessionName, 15)
		if terminal.Status.Outcome != v1alpha1.SessionOutcomeMaxSteps {
			t.Fatalf("expected MaxSteps outcome, got %s", terminal.Status.Outcome)
		}

		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("turn 3 error: %v", err)
		}
		if !verifyRan {
			t.Errorf("expected verify.sh to run after SessionOutcomeMaxSteps")
		}
		_ = kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun)
		if updatedRun.Status.Tasks[0].Phase != v1alpha1.TaskPhaseCompleted {
			t.Errorf("expected task Completed, got %s (msg=%q)", updatedRun.Status.Tasks[0].Phase, updatedRun.Status.Tasks[0].Message)
		}
		if !strings.Contains(updatedRun.Status.Tasks[0].Message, "agent loop stopped: step bound reached") {
			t.Errorf("expected loop-ending message, got %q", updatedRun.Status.Tasks[0].Message)
		}
	})
}

type blockingSessionModel struct {
	mu      sync.Mutex
	started chan struct{}
	release chan struct{}
	calls   int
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
	m.mu.Lock()
	m.calls++
	m.mu.Unlock()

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

func (m *blockingSessionModel) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls
}

func TestSessionReconciler_AsyncMessageStateTransitions(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "session-transitions",
			Namespace: "eval-runner",
			UID:       types.UID("uid-transitions"),
		},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "run a slow step",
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

	fakeClient := sandboxclient.NewFakeClient()
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		Build()

	reconciler := &SessionReconciler{
		Client:           kubeClient,
		Scheme:           scheme,
		SandboxClient:    fakeClient,
		AgentModel:       routingModel,
		ToolPollInterval: 10 * time.Millisecond,
	}
	t.Cleanup(reconciler.cancelAllInFlight)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

	// Reconcile 1: creates seq 0 (user Completed) and seq 1 (assistant Pending).
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || !res.Requeue {
		t.Fatalf("reconcile 1: res=%+v err=%v", res, err)
	}
	var msg1 v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: session.Namespace, Name: SessionMessageName(session.Name, 1)}, &msg1); err != nil {
		t.Fatalf("get msg1 after reconcile 1: %v", err)
	}
	if msg1.Status.Phase != v1alpha1.SessionMessagePhasePending {
		t.Fatalf("expected msg1 Pending, got %s", msg1.Status.Phase)
	}

	// Reconcile 2: transitions seq 1 to Running and returns immediately while model is still blocked.
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("reconcile 2: res=%+v err=%v", res, err)
	}
	<-turn1Model.started
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: session.Namespace, Name: msg1.Name}, &msg1); err != nil {
		t.Fatalf("get msg1 after reconcile 2: %v", err)
	}
	if msg1.Status.Phase != v1alpha1.SessionMessagePhaseRunning {
		t.Fatalf("expected msg1 Running, got %s", msg1.Status.Phase)
	}

	// Reconcile while still blocked must return immediately without duplicating the model call.
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("reconcile while model running: res=%+v err=%v", res, err)
	}
	if turn1Model.callCount() != 1 {
		t.Fatalf("expected 1 in-flight model call, got %d", turn1Model.callCount())
	}

	// Unblock turn 1 model and wait for background goroutine to record completion.
	close(turn1Model.release)
	waitForInFlightSession(t.Context(), reconciler, req.NamespacedName)

	// Reconcile 3: persists seq 1 Spec + Status Completed.
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || !res.Requeue {
		t.Fatalf("reconcile 3: res=%+v err=%v", res, err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: session.Namespace, Name: msg1.Name}, &msg1); err != nil {
		t.Fatalf("get msg1 after reconcile 3: %v", err)
	}
	if msg1.Status.Phase != v1alpha1.SessionMessagePhaseCompleted || len(msg1.Spec.ToolCalls) != 1 {
		t.Fatalf("expected msg1 Completed with 1 tool call, got phase=%s calls=%d", msg1.Status.Phase, len(msg1.Spec.ToolCalls))
	}

	// Reconcile 4: creates seq 2 (tool Pending).
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || !res.Requeue {
		t.Fatalf("reconcile 4: res=%+v err=%v", res, err)
	}
	var msg2 v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: session.Namespace, Name: SessionMessageName(session.Name, 2)}, &msg2); err != nil {
		t.Fatalf("get msg2 after reconcile 4: %v", err)
	}
	if msg2.Status.Phase != v1alpha1.SessionMessagePhasePending {
		t.Fatalf("expected msg2 Pending, got %s", msg2.Status.Phase)
	}

	// Reconcile 5: calls StartAsync and transitions seq 2 to Running with ActiveToolExecution persisted.
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("reconcile 5: res=%+v err=%v", res, err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: session.Namespace, Name: msg2.Name}, &msg2); err != nil {
		t.Fatalf("get msg2 after reconcile 5: %v", err)
	}
	if msg2.Status.Phase != v1alpha1.SessionMessagePhaseRunning || msg2.Status.ActiveToolExecution == nil {
		t.Fatalf("expected msg2 Running with ActiveToolExecution, got phase=%s active=%+v", msg2.Status.Phase, msg2.Status.ActiveToolExecution)
	}
	execID := msg2.Status.ActiveToolExecution.ExecutionID
	if len(fakeClient.StartAsyncCalls) != 1 || fakeClient.StartAsyncCalls[0].ExecutionID != execID {
		t.Fatalf("expected 1 StartAsync call for %q, got %+v", execID, fakeClient.StartAsyncCalls)
	}
	if fakeClient.CallCount != 0 {
		t.Fatalf("expected 0 synchronous Execute calls, got %d", fakeClient.CallCount)
	}

	// Reconcile 6: polls while task is still running -> stays Running and requeues.
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("reconcile 6 (tool running): res=%+v err=%v", res, err)
	}
	if len(fakeClient.PollAsyncCalls) != 1 {
		t.Fatalf("expected 1 PollAsync call, got %d", len(fakeClient.PollAsyncCalls))
	}

	// Complete the async sandbox task and reconcile 7 -> seq 2 becomes Completed with ActiveToolExecution cleared.
	fakeClient.SetAsyncTaskStatus(execID, sandboxclient.AsyncTaskStatus{
		State:    sandboxclient.AsyncTaskCompleted,
		ExitCode: 0,
		Stdout:   "step\n",
	})
	if res, err := reconciler.Reconcile(t.Context(), req); err != nil || !res.Requeue {
		t.Fatalf("reconcile 7 (tool completed): res=%+v err=%v", res, err)
	}
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: session.Namespace, Name: msg2.Name}, &msg2); err != nil {
		t.Fatalf("get msg2 after reconcile 7: %v", err)
	}
	if msg2.Status.Phase != v1alpha1.SessionMessagePhaseCompleted || msg2.Status.ActiveToolExecution != nil {
		t.Fatalf("expected msg2 Completed with cleared ActiveToolExecution, got phase=%s active=%+v", msg2.Status.Phase, msg2.Status.ActiveToolExecution)
	}
	if len(msg2.Spec.ToolResults) != 1 || msg2.Spec.ToolResults[0].Output != "step\n" {
		t.Fatalf("expected recorded tool result 'step\\n', got %+v", msg2.Spec.ToolResults)
	}

	// Unblock turn 2 and finish session.
	close(turn2Model.release)
	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 10)
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
}

type funcModel func(ctx context.Context, request agent.Request) (*agent.Response, error)

func (f funcModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	return f(ctx, request)
}

func TestSessionReconciler_NonBlockingConcurrentSlowSessions(t *testing.T) {
	scheme := setupScheme(t)

	// Create 4 slow LLM sessions (simulating slow responses / 503 retries), 1 slow sandbox tool session
	// (running an async command that stays in AsyncTaskRunning), and 1 fast session running on the same
	// SessionReconciler. Reconciling all slow sessions must never block reconcile workers, allowing the
	// fast session to complete end-to-end while slow sessions stay in flight.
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

	reconciler := &SessionReconciler{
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
	t.Cleanup(reconciler.cancelAllInFlight)

	// Dispatch all 4 slow LLM sessions through Pending -> Running and verify Reconcile returns promptly.
	start := time.Now()
	for i := 0; i < slowCount; i++ {
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: fmt.Sprintf("session-slow-%d", i)}}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("slow-%d reconcile 1: %v", i, err)
		}
		if res, err := reconciler.Reconcile(t.Context(), req); err != nil || res.RequeueAfter == 0 {
			t.Fatalf("slow-%d reconcile 2: res=%+v err=%v", i, res, err)
		}
	}
	// Advance slowToolSession until its async tool command is actively Running in the sandbox.
	slowToolReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: slowToolSession.Namespace, Name: slowToolSession.Name}}
	for i := 0; i < 6; i++ {
		if _, err := reconciler.Reconcile(t.Context(), slowToolReq); err != nil {
			t.Fatalf("slow-tool reconcile %d: %v", i+1, err)
		}
		waitForInFlightSession(t.Context(), reconciler, slowToolReq.NamespacedName)
	}
	var slowToolMsg v1alpha1.SessionMessage
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: slowToolSession.Namespace, Name: SessionMessageName(slowToolSession.Name, 2)}, &slowToolMsg); err != nil {
		t.Fatalf("get slow-tool msg2: %v", err)
	}
	if slowToolMsg.Status.Phase != v1alpha1.SessionMessagePhaseRunning || slowToolMsg.Status.ActiveToolExecution == nil {
		t.Fatalf("expected slow-tool msg2 Running with ActiveToolExecution, got phase=%s active=%+v", slowToolMsg.Status.Phase, slowToolMsg.Status.ActiveToolExecution)
	}
	if elapsed := time.Since(start); elapsed > 2*time.Second {
		t.Fatalf("reconciling %d slow LLM sessions + slow tool session blocked for %v; expected non-blocking dispatch", slowCount, elapsed)
	}
	// Confirm all 4 slow models are actively running in parallel goroutines.
	for name, model := range slowModels {
		select {
		case <-model.started:
		case <-time.After(2 * time.Second):
			t.Fatalf("slow model %s did not start in background", name)
		}
	}

	// Re-reconciling the blocked slow LLM sessions and running slow tool session must return immediately.
	for i := 0; i < slowCount; i++ {
		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: fmt.Sprintf("session-slow-%d", i)}}
		res, err := reconciler.Reconcile(t.Context(), req)
		if err != nil || res.RequeueAfter == 0 {
			t.Fatalf("slow-%d poll reconcile: res=%+v err=%v", i, res, err)
		}
	}
	if res, err := reconciler.Reconcile(t.Context(), slowToolReq); err != nil || res.RequeueAfter == 0 {
		t.Fatalf("slow-tool poll reconcile: res=%+v err=%v", res, err)
	}

	// Meanwhile, the fast session completes end-to-end while all slow sessions remain blocked.
	fastTerminal := reconcileSessionUntilTerminal(t, reconciler, fastSession.Namespace, fastSession.Name, 20)
	if fastTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || fastTerminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected fast session Succeeded/Completed, got %s/%s", fastTerminal.Status.Phase, fastTerminal.Status.Outcome)
	}

	// Verify all slow sessions are still Running (not blocked or failed).
	for i := 0; i < slowCount; i++ {
		var slow v1alpha1.Session
		key := types.NamespacedName{Namespace: "eval-runner", Name: fmt.Sprintf("session-slow-%d", i)}
		if err := kubeClient.Get(t.Context(), key, &slow); err != nil {
			t.Fatalf("get %s: %v", key.Name, err)
		}
		if slow.Status.Phase != v1alpha1.SessionPhaseRunning {
			t.Fatalf("expected %s still Running, got %s", key.Name, slow.Status.Phase)
		}
	}

	// Release all slow models and complete the slow tool command, then verify every session finishes cleanly.
	slowToolCompleted.Store(true)
	for _, model := range slowModels {
		close(model.release)
	}
	for i := 0; i < slowCount; i++ {
		name := fmt.Sprintf("session-slow-%d", i)
		terminal := reconcileSessionUntilTerminal(t, reconciler, "eval-runner", name, 10)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected %s Succeeded/Completed, got %s/%s", name, terminal.Status.Phase, terminal.Status.Outcome)
		}
	}
	slowToolTerminal := reconcileSessionUntilTerminal(t, reconciler, slowToolSession.Namespace, slowToolSession.Name, 15)
	if slowToolTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || slowToolTerminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected slow-tool Succeeded/Completed, got %s/%s", slowToolTerminal.Status.Phase, slowToolTerminal.Status.Outcome)
	}
}

func TestSessionReconciler_TransientKubernetesAPIErrorsRetryWithoutFailingSession(t *testing.T) {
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

			reconciler := &SessionReconciler{
				Client:           kubeClient,
				Scheme:           scheme,
				SandboxNamespace: sandbox.Namespace,
				ClientFactory:    fakeSandboxClient,
				AgentModel:       agent.NewScriptedModel(),
			}

			req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

			// Drive until we hit the transient API errors (during tool execution lookup).
			var transientErrorsSeen int
			for i := 0; i < 30; i++ {
				_, err := reconciler.Reconcile(t.Context(), req)
				if err != nil {
					if !errors.Is(err, testCase.transientErr) {
						t.Fatalf("unexpected error on reconcile %d: %v", i+1, err)
					}
					transientErrorsSeen++
					// Session MUST remain Running (never permanently Failed) on transient API errors.
					var current v1alpha1.Session
					if getErr := kubeClient.Get(t.Context(), req.NamespacedName, &current); getErr != nil {
						t.Fatalf("get session after transient error: %v", getErr)
					}
					if current.Status.Phase != v1alpha1.SessionPhaseRunning {
						t.Fatalf("expected Session to remain Running during transient %s error, got phase=%s outcome=%s msg=%q",
							testCase.failTarget, current.Status.Phase, current.Status.Outcome, current.Status.Message)
					}
					continue
				}
				var current v1alpha1.Session
				if getErr := kubeClient.Get(t.Context(), req.NamespacedName, &current); getErr != nil {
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
				waitForInFlightSession(t.Context(), reconciler, req.NamespacedName)
			}
			t.Fatalf("session did not recover and finish after transient %s errors", testCase.failTarget)
		})
	}
}

func TestSessionReconciler_RestartRecovery(t *testing.T) {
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
				ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "echo once"}},
			},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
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

		// Fresh SessionReconciler instance simulating a controller restart.
		reconciler := &SessionReconciler{
			Client:        kubeClient,
			Scheme:        scheme,
			SandboxClient: fakeClient,
			AgentModel:    model,
		}
		terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 15)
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
				ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "echo once"}},
			},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
		}
		// Tool message is Pending (controller crashed right after StartAsync before updating Status).
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhasePending},
		}

		// Sandbox already has execID running/completed, so StartAsync returns ErrAsyncTaskAlreadyExists.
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
		reconciler := &SessionReconciler{
			Client: kubeClient, Scheme: scheme, SandboxClient: fakeClient, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 15)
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
				ToolCalls: []v1alpha1.SessionToolCall{
					{ID: "c1", Command: "echo first"},
					{ID: "c2", Command: "echo second"},
				},
			},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
		}
		startedAtMicro := metav1.NewMicroTime(startedAt.Time)
		// Tool call 0 already recorded in Spec.ToolResults, but controller crashed before clearing ActiveToolExecution.
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool,
				ToolResults: []v1alpha1.SessionToolResult{
					{ID: "c1", Command: "echo first", Output: "first\n", ExitCode: 0},
				},
			},
			Status: v1alpha1.SessionMessageStatus{
				Phase:     v1alpha1.SessionMessagePhaseRunning,
				StartedAt: &startedAt,
				ActiveToolExecution: &v1alpha1.SessionToolExecution{
					CallIndex:   0,
					ExecutionID: sessionToolExecutionID(session.Name, 2, 0),
					StartedAt:   &startedAtMicro,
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
		reconciler := &SessionReconciler{
			Client: kubeClient, Scheme: scheme, SandboxClient: fakeClient, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 20)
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
				ToolCalls: []v1alpha1.SessionToolCall{{ID: "c1", Command: "echo 1"}},
			},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted, Tokens: &v1alpha1.TaskTokens{Input: 40, Output: 10, Total: 50}},
		}
		msg2 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 2), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec: v1alpha1.SessionMessageSpec{
				SessionName: session.Name, Sequence: 2, Turn: 1, Role: v1alpha1.SessionMessageRoleTool,
				ToolResults: []v1alpha1.SessionToolResult{{ID: "c1", Command: "echo 1", Output: "1\n", ExitCode: 0}},
			},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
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
		reconciler := &SessionReconciler{
			Client: kubeClient, Scheme: scheme, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 10)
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

	t.Run("RunningAssistantMessageWithSpecPersistedCompletesWithoutRecallingModel", func(t *testing.T) {
		scheme := setupScheme(t)
		startedAt := metav1.NewTime(time.Date(2026, 12, 2, 11, 0, 0, 0, time.UTC))
		session := &v1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{Name: "session-restart-spec-written", Namespace: "eval-runner"},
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
		// Controller crashed after writing Spec.Text on msg1 before updating Status to Completed.
		msg1 := &v1alpha1.SessionMessage{
			ObjectMeta: metav1.ObjectMeta{
				Name: SessionMessageName(session.Name, 1), Namespace: session.Namespace,
				Labels: map[string]string{v1alpha1.LabelSession: session.Name},
			},
			Spec:   v1alpha1.SessionMessageSpec{SessionName: session.Name, Sequence: 1, Turn: 1, Role: v1alpha1.SessionMessageRoleAssistant, Text: "already computed answer"},
			Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseRunning, StartedAt: &startedAt},
		}

		model := &fakeSessionModel{}
		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(session, msg0, msg1).
			WithStatusSubresource(session, msg0, msg1).
			Build()
		reconciler := &SessionReconciler{
			Client: kubeClient, Scheme: scheme, AgentModel: model,
		}
		terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 5)
		if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
			t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
		}
		if model.calls != 0 {
			t.Errorf("expected 0 model calls when assistant Spec was already persisted, got %d", model.calls)
		}
	})
}

func TestSessionReconciler_AsyncToolCommandTimeout(t *testing.T) {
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
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		Build()
	reconciler := &SessionReconciler{
		Client:        kubeClient,
		Scheme:        scheme,
		SandboxClient: fakeClient,
		AgentModel:    model,
		Now:           func() time.Time { return currentTime },
	}

	terminal := reconcileSessionUntilTerminal(t, reconciler, session.Namespace, session.Name, 25)
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected Succeeded/Completed after tool command timeout, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
	if len(secondRequest.Messages) != 3 || len(secondRequest.Messages[2].ToolResults) != 1 {
		t.Fatalf("expected tool timeout result passed to next model turn, got %+v", secondRequest.Messages)
	}
	toolResult := secondRequest.Messages[2].ToolResults[0]
	if toolResult.ExitCode != 1 || !strings.Contains(toolResult.Output, "context deadline exceeded") {
		t.Errorf("expected timeout tool result (exitCode=1, context deadline exceeded), got %+v", toolResult)
	}
}

func TestSessionReconciler_SessionCancellationCancelsInFlightModel(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-cancel-inflight", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "long task",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
	}

	modelCtxCanceled := make(chan struct{})
	started := make(chan struct{})
	model := funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
		close(started)
		<-ctx.Done()
		close(modelCtxCanceled)
		return nil, ctx.Err()
	})

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		Build()
	reconciler := &SessionReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: model,
	}
	t.Cleanup(reconciler.cancelAllInFlight)
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}
	<-started

	// Mark session Canceled (as RunReconciler does on Run deadline) and reconcile.
	var current v1alpha1.Session
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &current); err != nil {
		t.Fatalf("get session: %v", err)
	}
	current.Status.Phase = v1alpha1.SessionPhaseCanceled
	current.Status.Outcome = v1alpha1.SessionOutcomeCanceled
	if err := kubeClient.Status().Update(t.Context(), &current); err != nil {
		t.Fatalf("update session status to Canceled: %v", err)
	}
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile after cancel: %v", err)
	}

	select {
	case <-modelCtxCanceled:
	case <-time.After(2 * time.Second):
		t.Fatal("expected in-flight model call context to be canceled when Session becomes Canceled")
	}
}

func TestSessionReconciler_ModelEventNotificationAndPersistenceRetry(t *testing.T) {
	scheme := setupScheme(t)
	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-model-event", Namespace: "eval-runner"},
		Spec: v1alpha1.SessionSpec{
			Model:       "google/gemini-2.5-flash",
			Instruction: "say hello",
			Sandbox:     v1alpha1.SessionSandboxReference{Name: "sb", Namespace: "eval-runner-sandbox"},
		},
	}

	var updateFailures atomic.Int32
	updateFailures.Store(1)
	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(session).
		WithStatusSubresource(session, &v1alpha1.SessionMessage{}).
		WithInterceptorFuncs(interceptor.Funcs{
			Update: func(ctx context.Context, cl client.WithWatch, obj client.Object, opts ...client.UpdateOption) error {
				if msg, ok := obj.(*v1alpha1.SessionMessage); ok && msg.Spec.Role == v1alpha1.SessionMessageRoleAssistant && updateFailures.Add(-1) >= 0 {
					return apierrors.NewServiceUnavailable("transient update failure")
				}
				return cl.Update(ctx, obj, opts...)
			},
		}).
		Build()

	var calls atomic.Int32
	model := funcModel(func(ctx context.Context, request agent.Request) (*agent.Response, error) {
		calls.Add(1)
		return &agent.Response{Text: "hello back", InputTokens: 10, OutputTokens: 5}, nil
	})

	reconciler := &SessionReconciler{
		Client:     kubeClient,
		Scheme:     scheme,
		AgentModel: model,
	}
	events := reconciler.ensureModelEvents()
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: session.Namespace, Name: session.Name}}

	// Reconcile 1: create seq 0 (user) and seq 1 (assistant Pending).
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 1: %v", err)
	}
	// Reconcile 2: start async model call.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 2: %v", err)
	}

	// Background goroutine should push a GenericEvent to wake up the controller immediately.
	select {
	case ev := <-events:
		if ev.Object.GetName() != session.Name || ev.Object.GetNamespace() != session.Namespace {
			t.Fatalf("unexpected event object: %s/%s", ev.Object.GetNamespace(), ev.Object.GetName())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("expected GenericEvent on modelEvents channel when background model call finished")
	}

	// Reconcile 3: hits transient Update error when persisting assistant Spec -> must return error and keep response cached.
	if _, err := reconciler.Reconcile(t.Context(), req); err == nil {
		t.Fatal("expected transient update error on reconcile 3")
	}

	// Reconcile 4: retries persistence and succeeds WITHOUT calling the model a second time.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("reconcile 4: %v", err)
	}
	if calls.Load() != 1 {
		t.Fatalf("expected exactly 1 model call across persistence retry, got %d", calls.Load())
	}

	var terminal v1alpha1.Session
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &terminal); err != nil {
		t.Fatalf("get session: %v", err)
	}
	if terminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || terminal.Status.Outcome != v1alpha1.SessionOutcomeCompleted {
		t.Fatalf("expected Succeeded/Completed, got %s/%s", terminal.Status.Phase, terminal.Status.Outcome)
	}
}
