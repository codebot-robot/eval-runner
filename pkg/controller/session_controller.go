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
	"sort"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlcontroller "sigs.k8s.io/controller-runtime/pkg/controller"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/modelclient/gemini"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

const (
	sessionControllerMaxConcurrentReconciles = 16
	sessionSandboxPollInterval               = time.Second
)

// SessionReconciler reconciles Session objects by advancing controller-hosted agent loops
// one step per reconcile and persisting each turn as immutable SessionMessage resources.
type SessionReconciler struct {
	client.Client
	APIReader client.Reader
	Scheme    *runtime.Scheme

	ClientFactory sandboxclient.Factory
	// SandboxClient allows injecting a fake sandbox client directly in unit tests.
	SandboxClient sandboxclient.Client

	PKIManager *pki.Manager
	pkiMutex   sync.Mutex

	ControllerNamespace string
	SandboxNamespace    string

	// AgentModel overrides model construction in unit tests.
	AgentModel agent.Model
	// NewAgentModel constructs the agent model for a Session from its spec.model.
	NewAgentModel func(session *v1alpha1.Session) (agent.Model, error)

	// Now overrides the current clock for deterministic unit tests.
	Now func() time.Time

	// ArtifactSink is used to load Run manifests and recorded baseline trajectories for replay.
	ArtifactSink        artifacts.ArtifactSink
	ArtifactSinkTimeout time.Duration

	// ReplayManager coordinates trajectory recording, replay serving, and metrics shared with RunReconciler.
	// If nil, a default ReplayManager is lazily initialized when replay or recording is active.
	ReplayManager   *ReplayManager
	replayManagerMu sync.Mutex

	MaxMessageBytes      int
	ExecutionStepTimeout time.Duration
}

// DefaultSessionModelConstructor constructs the agent model for a Session from its spec.model.
func DefaultSessionModelConstructor(geminiAPIKey string) func(session *v1alpha1.Session) (agent.Model, error) {
	return func(session *v1alpha1.Session) (agent.Model, error) {
		if session == nil {
			return nil, errors.New("session is required")
		}
		return newAgentModelForName(session.Spec.Model, geminiAPIKey)
	}
}

func newAgentModelForName(modelName, geminiAPIKey string) (agent.Model, error) {
	if isMockModel(modelName) {
		return agent.NewScriptedModel(), nil
	}
	if !gemini.IsGeminiModel(modelName) {
		return nil, fmt.Errorf("unsupported model %q for agent task: only Gemini models are supported", modelName)
	}
	if geminiAPIKey == "" {
		return nil, errors.New("controller has no model credential")
	}
	return gemini.New(gemini.Options{
		Model:  modelName,
		APIKey: geminiAPIKey,
	})
}

// SessionMessageName deterministically names a SessionMessage for a parent Session and zero-based sequence index.
func SessionMessageName(sessionName string, sequence int) string {
	return fmt.Sprintf("%s-%04d", sessionName, sequence)
}

func (r *SessionReconciler) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

func (r *SessionReconciler) controllerNamespace() string {
	if r.ControllerNamespace != "" {
		return r.ControllerNamespace
	}
	return discovery.DefaultControllerNamespace
}

func (r *SessionReconciler) sandboxNamespace() string {
	if r.SandboxNamespace != "" {
		return r.SandboxNamespace
	}
	return discovery.DefaultSandboxNamespace
}

func (r *SessionReconciler) maxMessageBytes() int {
	if r.MaxMessageBytes > 0 {
		return r.MaxMessageBytes
	}
	return discovery.MaxMessageBytes
}

func (r *SessionReconciler) uncachedReader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

func (r *SessionReconciler) pki() *pki.Manager {
	r.pkiMutex.Lock()
	defer r.pkiMutex.Unlock()
	if r.PKIManager == nil {
		r.PKIManager = pki.NewManager(r.Client, r.controllerNamespace(), r.sandboxNamespace())
	}
	return r.PKIManager
}

func (r *SessionReconciler) agentModelForSession(session *v1alpha1.Session) (agent.Model, error) {
	if r.AgentModel != nil {
		return r.AgentModel, nil
	}
	if r.NewAgentModel == nil {
		return nil, errors.New("no agent model configured")
	}
	return r.NewAgentModel(session)
}

// SetupWithManager registers the Session controller with the controller-runtime manager.
func (r *SessionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: sessionControllerMaxConcurrentReconciles}).
		For(&v1alpha1.Session{}).
		Owns(&v1alpha1.SessionMessage{}).
		Complete(r)
}

// Reconcile advances a single non-terminal Session by one model turn or one tool-execution batch.
func (r *SessionReconciler) Reconcile(ctx context.Context, request reconcile.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("session", request.NamespacedName)

	var session v1alpha1.Session
	if err := r.uncachedReader().Get(ctx, request.NamespacedName, &session); err != nil {
		if apierrors.IsNotFound(err) {
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !session.DeletionTimestamp.IsZero() || session.Status.Phase.IsTerminal() {
		return ctrl.Result{}, nil
	}

	if session.Status.Phase == "" || session.Status.Phase == v1alpha1.SessionPhasePending {
		startedAt := metav1.NewTime(r.now())
		session.Status.Phase = v1alpha1.SessionPhaseRunning
		if session.Status.StartedAt == nil {
			session.Status.StartedAt = &startedAt
		}
		session.Status.ObservedAt = &startedAt
		if err := r.Status().Update(ctx, &session); err != nil {
			return ctrl.Result{}, err
		}
	}

	messages, err := r.listSessionMessages(ctx, session.Namespace, session.Name)
	if err != nil {
		return ctrl.Result{}, err
	}

	if len(messages) == 0 {
		timestamp := metav1.NewTime(r.now())
		initialMessage, createErr := r.ensureSessionMessage(ctx, &session, v1alpha1.SessionMessageSpec{
			SessionName: session.Name,
			RunName:     session.Spec.RunName,
			Sequence:    0,
			Turn:        0,
			Role:        v1alpha1.SessionMessageRoleUser,
			Text:        session.Spec.Instruction,
		}, v1alpha1.SessionMessageStatus{
			Phase:      v1alpha1.SessionMessagePhaseCompleted,
			StartedAt:  &timestamp,
			FinishedAt: &timestamp,
		})
		if createErr != nil {
			return ctrl.Result{}, createErr
		}
		messages = append(messages, *initialMessage)
	}

	if r.isSessionDeadlineExceeded(&session) {
		return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, "agent loop stopped: timeout")
	}

	maxSteps := session.Spec.MaxSteps
	if maxSteps <= 0 {
		maxSteps = agent.DefaultMaxSteps
	}

	lastMessage := messages[len(messages)-1]
	switch lastMessage.Spec.Role {
	case v1alpha1.SessionMessageRoleAssistant:
		if len(lastMessage.Spec.ToolCalls) == 0 {
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeCompleted, "")
		}
		return r.reconcileToolCalls(ctx, &session, messages, lastMessage, maxSteps)

	case v1alpha1.SessionMessageRoleUser, v1alpha1.SessionMessageRoleTool:
		if countAssistantTurns(messages) >= maxSteps {
			return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeMaxSteps, "agent loop stopped: step bound reached")
		}
		return r.reconcileModelTurn(ctx, &session, messages, lastMessage)

	default:
		logger.Info("Unexpected last message role in session", "role", lastMessage.Spec.Role, "sequence", lastMessage.Spec.Sequence)
		return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected message role %q", lastMessage.Spec.Role))
	}
}

func (r *SessionReconciler) reconcileModelTurn(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	lastMessage v1alpha1.SessionMessage,
) (ctrl.Result, error) {
	agentModel, err := r.agentModelForSession(session)
	if err != nil {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeModelError, truncateMessage(err.Error(), r.maxMessageBytes()))
	}
	agentModel, err = r.wrapAgentModelWithReplay(ctx, session, countAssistantTurns(messages), agentModel)
	if err != nil {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeModelError, truncateMessage(err.Error(), r.maxMessageBytes()))
	}

	callContext, cancel := r.deadlineContext(ctx, session)
	defer cancel()
	if callContext.Err() != nil && ctx.Err() == nil {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, "agent loop stopped: timeout")
	}

	history := buildAgentMessagesFromSessionMessages(messages)
	modelStart := r.now()
	response, generateErr := agentModel.Generate(callContext, agent.Request{
		SystemInstruction: session.Spec.SystemPrompt,
		Messages:          history,
	})
	modelFinish := r.now()
	modelDuration := modelFinish.Sub(modelStart)
	if modelDuration < 0 {
		modelDuration = 0
	}

	if ctx.Err() != nil {
		return ctrl.Result{}, ctx.Err()
	}
	if callContext.Err() != nil {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, "agent loop stopped: timeout")
	}
	if generateErr != nil || response == nil {
		if generateErr == nil {
			generateErr = errors.New("model returned nil response")
		}
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeModelError, truncateMessage(generateErr.Error(), r.maxMessageBytes()))
	}

	var toolCalls []v1alpha1.SessionToolCall
	if len(response.ToolCalls) > 0 {
		toolCalls = make([]v1alpha1.SessionToolCall, len(response.ToolCalls))
		for i, toolCall := range response.ToolCalls {
			toolCalls[i] = v1alpha1.SessionToolCall{
				ID:      toolCall.ID,
				Command: toolCall.Command,
				Opaque:  toolCall.Opaque,
			}
		}
	}

	var messageTokens *v1alpha1.TaskTokens
	if response.InputTokens > 0 || response.OutputTokens > 0 {
		messageTokens = &v1alpha1.TaskTokens{
			Input:  response.InputTokens,
			Output: response.OutputTokens,
			Total:  response.InputTokens + response.OutputTokens,
		}
	}

	startedAt := metav1.NewTime(modelStart)
	finishedAt := metav1.NewTime(modelFinish)
	assistantMessage, createErr := r.ensureSessionMessage(ctx, session, v1alpha1.SessionMessageSpec{
		SessionName: session.Name,
		RunName:     session.Spec.RunName,
		Sequence:    lastMessage.Spec.Sequence + 1,
		Turn:        countAssistantTurns(messages) + 1,
		Role:        v1alpha1.SessionMessageRoleAssistant,
		Text:        response.Text,
		ToolCalls:   toolCalls,
	}, v1alpha1.SessionMessageStatus{
		Phase:                     v1alpha1.SessionMessagePhaseCompleted,
		ModelDurationMilliseconds: modelDuration.Milliseconds(),
		Tokens:                    messageTokens,
		StartedAt:                 &startedAt,
		FinishedAt:                &finishedAt,
	})
	if createErr != nil {
		return ctrl.Result{}, createErr
	}
	messages = append(messages, *assistantMessage)

	if len(toolCalls) == 0 {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeCompleted, "")
	}

	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionReconciler) reconcileToolCalls(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	maxSteps int,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("session", session.Name, "turn", assistantMessage.Spec.Turn)

	sandboxClient, ready, clientErr := r.newSandboxClient(ctx, session)
	if clientErr != nil {
		if status.Code(clientErr) == codes.Unauthenticated {
			return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeFailed, truncateMessage(fmt.Sprintf("sandbox authentication failed: %v", clientErr), r.maxMessageBytes()))
		}
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeFailed, truncateMessage(clientErr.Error(), r.maxMessageBytes()))
	}
	if !ready {
		return ctrl.Result{RequeueAfter: sessionSandboxPollInterval}, nil
	}
	defer func() {
		if closeErr := sandboxClient.Close(); closeErr != nil {
			logger.Error(closeErr, "failed to close session sandbox client")
		}
	}()

	commandTimeout := agent.DefaultCommandTimeout
	if session.Spec.CommandTimeoutSeconds > 0 {
		commandTimeout = time.Duration(session.Spec.CommandTimeoutSeconds) * time.Second
	}
	maxOutputBytes := session.Spec.MaxOutputBytes
	if maxOutputBytes <= 0 {
		maxOutputBytes = agent.DefaultMaxOutputBytes
	}

	sessionContext, sessionCancel := r.deadlineContext(ctx, session)
	defer sessionCancel()
	if sessionContext.Err() != nil && ctx.Err() == nil {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, "agent loop stopped: timeout")
	}

	executor := &sandboxAgentExecutor{
		client: sandboxClient,
		cwd:    session.Spec.WorkingDir,
		env:    session.Spec.Env,
	}

	toolBatchStart := r.now()
	toolResults := make([]v1alpha1.SessionToolResult, 0, len(assistantMessage.Spec.ToolCalls))
	for _, call := range assistantMessage.Spec.ToolCalls {
		if r.isSessionDeadlineExceeded(session) {
			if len(toolResults) > 0 {
				partialToolMessage, persistErr := r.persistToolResultsMessage(ctx, session, assistantMessage, toolResults, toolBatchStart, r.now())
				if persistErr != nil {
					return ctrl.Result{}, persistErr
				}
				messages = append(messages, *partialToolMessage)
			}
			return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, "agent loop stopped: timeout")
		}

		commandStart := r.now()
		commandContext, commandCancel := context.WithTimeout(sessionContext, commandTimeout)
		executeResult, executeErr := executor.Execute(commandContext, call.Command)
		commandCancel()
		commandDuration := r.now().Sub(commandStart)
		if commandDuration < 0 {
			commandDuration = 0
		}

		if ctx.Err() != nil {
			return ctrl.Result{}, ctx.Err()
		}
		if sessionContext.Err() != nil {
			if len(toolResults) > 0 {
				partialToolMessage, persistErr := r.persistToolResultsMessage(ctx, session, assistantMessage, toolResults, toolBatchStart, r.now())
				if persistErr != nil {
					return ctrl.Result{}, persistErr
				}
				messages = append(messages, *partialToolMessage)
			}
			return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, "agent loop stopped: timeout")
		}

		formatted := agent.FormatToolResult(agent.ToolCall{
			ID:      call.ID,
			Command: call.Command,
			Opaque:  call.Opaque,
		}, executeResult, executeErr, commandDuration, maxOutputBytes)
		toolResults = append(toolResults, v1alpha1.SessionToolResult{
			ID:                   formatted.ID,
			Command:              formatted.Command,
			Output:               formatted.Output,
			ExitCode:             formatted.ExitCode,
			DurationMilliseconds: formatted.DurationMilliseconds,
		})
	}

	toolMessage, createErr := r.persistToolResultsMessage(ctx, session, assistantMessage, toolResults, toolBatchStart, r.now())
	if createErr != nil {
		return ctrl.Result{}, createErr
	}
	messages = append(messages, *toolMessage)

	if countAssistantTurns(messages) >= maxSteps {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeMaxSteps, "agent loop stopped: step bound reached")
	}

	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionReconciler) persistToolResultsMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	assistantMessage v1alpha1.SessionMessage,
	toolResults []v1alpha1.SessionToolResult,
	started time.Time,
	finished time.Time,
) (*v1alpha1.SessionMessage, error) {
	startedAt := metav1.NewTime(started)
	finishedAt := metav1.NewTime(finished)
	return r.ensureSessionMessage(ctx, session, v1alpha1.SessionMessageSpec{
		SessionName: session.Name,
		RunName:     session.Spec.RunName,
		Sequence:    assistantMessage.Spec.Sequence + 1,
		Turn:        assistantMessage.Spec.Turn,
		Role:        v1alpha1.SessionMessageRoleTool,
		ToolResults: toolResults,
	}, v1alpha1.SessionMessageStatus{
		Phase:      v1alpha1.SessionMessagePhaseCompleted,
		StartedAt:  &startedAt,
		FinishedAt: &finishedAt,
	})
}

func (r *SessionReconciler) ensureSessionMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	spec v1alpha1.SessionMessageSpec,
	desiredStatus v1alpha1.SessionMessageStatus,
) (*v1alpha1.SessionMessage, error) {
	messageName := SessionMessageName(session.Name, spec.Sequence)
	message := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      messageName,
			Namespace: session.Namespace,
			Labels:    spec.Labels(),
		},
		Spec: spec,
	}
	if r.Scheme != nil {
		if err := controllerutil.SetControllerReference(session, message, r.Scheme); err != nil {
			return nil, fmt.Errorf("set controller reference on SessionMessage %s: %w", messageName, err)
		}
	}

	if err := r.Create(ctx, message); err != nil {
		if !apierrors.IsAlreadyExists(err) {
			return nil, fmt.Errorf("create SessionMessage %s: %w", messageName, err)
		}
		var existing v1alpha1.SessionMessage
		if getErr := r.uncachedReader().Get(ctx, types.NamespacedName{Namespace: session.Namespace, Name: messageName}, &existing); getErr != nil {
			return nil, fmt.Errorf("get existing SessionMessage %s: %w", messageName, getErr)
		}
		if existing.Status.Phase != "" {
			return &existing, nil
		}
		message = &existing
	}

	message.Status = desiredStatus
	if err := r.Status().Update(ctx, message); err != nil {
		return nil, fmt.Errorf("update SessionMessage %s status: %w", messageName, err)
	}
	return message, nil
}

func (r *SessionReconciler) listSessionMessages(ctx context.Context, namespace, sessionName string) ([]v1alpha1.SessionMessage, error) {
	var messageList v1alpha1.SessionMessageList
	if err := r.uncachedReader().List(ctx, &messageList,
		client.InNamespace(namespace),
		client.MatchingLabels{v1alpha1.LabelSession: sessionName},
	); err != nil {
		return nil, fmt.Errorf("list SessionMessages for session %s: %w", sessionName, err)
	}
	sort.Slice(messageList.Items, func(i, j int) bool {
		if messageList.Items[i].Spec.Sequence != messageList.Items[j].Spec.Sequence {
			return messageList.Items[i].Spec.Sequence < messageList.Items[j].Spec.Sequence
		}
		return messageList.Items[i].Name < messageList.Items[j].Name
	})
	return messageList.Items, nil
}

func (r *SessionReconciler) updateRunningSessionStatus(ctx context.Context, session *v1alpha1.Session, messages []v1alpha1.SessionMessage) error {
	now := r.now()
	observedAt := metav1.NewTime(now)
	applySessionMetrics(&session.Status, messages, now)
	session.Status.Phase = v1alpha1.SessionPhaseRunning
	session.Status.ObservedAt = &observedAt
	return r.Status().Update(ctx, session)
}

func (r *SessionReconciler) finalizeSession(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	phase v1alpha1.SessionPhase,
	outcome v1alpha1.SessionOutcome,
	message string,
) error {
	now := r.now()
	finishedAt := metav1.NewTime(now)
	if session.Status.StartedAt == nil {
		session.Status.StartedAt = &finishedAt
	}
	applySessionMetrics(&session.Status, messages, now)
	session.Status.Phase = phase
	session.Status.Outcome = outcome
	session.Status.Message = message
	session.Status.FinishedAt = &finishedAt
	session.Status.ObservedAt = &finishedAt
	return r.Status().Update(ctx, session)
}

func applySessionMetrics(sessionStatus *v1alpha1.SessionStatus, messages []v1alpha1.SessionMessage, now time.Time) {
	turns := 0
	var inputTokens, outputTokens int
	var modelDurationMilliseconds, toolDurationMilliseconds int64

	for _, message := range messages {
		if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant {
			turns++
		}
		if message.Status.Tokens != nil {
			inputTokens += message.Status.Tokens.Input
			outputTokens += message.Status.Tokens.Output
		}
		modelDurationMilliseconds += message.Status.ModelDurationMilliseconds
		for _, toolResult := range message.Spec.ToolResults {
			toolDurationMilliseconds += toolResult.DurationMilliseconds
		}
	}

	sessionStatus.Turns = turns
	sessionStatus.MessageCount = len(messages)
	if inputTokens > 0 || outputTokens > 0 {
		sessionStatus.Tokens = &v1alpha1.TaskTokens{
			Input:  inputTokens,
			Output: outputTokens,
			Total:  inputTokens + outputTokens,
		}
	} else {
		sessionStatus.Tokens = nil
	}
	sessionStatus.ModelDurationMilliseconds = modelDurationMilliseconds
	sessionStatus.ToolDurationMilliseconds = toolDurationMilliseconds
	if sessionStatus.StartedAt != nil {
		elapsed := now.Sub(sessionStatus.StartedAt.Time)
		if elapsed < 0 {
			elapsed = 0
		}
		sessionStatus.DurationMilliseconds = elapsed.Milliseconds()
	}
}

func (r *SessionReconciler) isSessionDeadlineExceeded(session *v1alpha1.Session) bool {
	return session.Spec.Deadline != nil && !r.now().Before(session.Spec.Deadline.Time)
}

func (r *SessionReconciler) deadlineContext(ctx context.Context, session *v1alpha1.Session) (context.Context, context.CancelFunc) {
	if session.Spec.Deadline == nil {
		return context.WithCancel(ctx)
	}
	remaining := session.Spec.Deadline.Time.Sub(r.now())
	if remaining <= 0 {
		expiredContext, cancel := context.WithTimeout(ctx, 0)
		return expiredContext, cancel
	}
	return context.WithTimeout(ctx, remaining)
}

func (r *SessionReconciler) newSandboxClient(ctx context.Context, session *v1alpha1.Session) (sandboxclient.Client, bool, error) {
	if r.SandboxClient != nil {
		return r.SandboxClient, true, nil
	}
	if session.Spec.Sandbox.Name == "" {
		return nil, false, errors.New("session spec.sandbox.name is required")
	}

	sandboxNamespace := session.Spec.Sandbox.Namespace
	if sandboxNamespace == "" {
		sandboxNamespace = r.sandboxNamespace()
	}

	var sandbox sandboxv1beta1.Sandbox
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: session.Spec.Sandbox.Name}
	if err := r.uncachedReader().Get(ctx, sandboxKey, &sandbox); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, fmt.Errorf("target sandbox %s not found", sandboxKey)
		}
		return nil, false, fmt.Errorf("get target sandbox %s: %w", sandboxKey, err)
	}

	podName := sandbox.Name
	if annotatedPodName := sandbox.Annotations[sandboxv1beta1.SandboxPodNameAnnotation]; annotatedPodName != "" {
		podName = annotatedPodName
	}
	var pod corev1.Pod
	podKey := types.NamespacedName{Namespace: sandboxNamespace, Name: podName}
	if err := r.uncachedReader().Get(ctx, podKey, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("get target sandbox pod %s: %w", podKey, err)
	}

	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		return nil, false, fmt.Errorf("target sandbox pod %s terminated with phase %s", podKey, pod.Status.Phase)
	}
	if pod.Status.PodIP == "" || !isPodReady(&pod) {
		return nil, false, nil
	}

	var clientOptions []sandboxclient.Option
	authSecretName := session.Spec.Sandbox.AuthSecretName
	if authSecretName == "" && session.Spec.RunName != "" && session.Spec.TaskID != "" {
		authSecretName = discovery.TaskAuthSecretNameForRun(session.Spec.RunName, session.Spec.TaskID)
	}
	if authSecretName != "" {
		var secret corev1.Secret
		secretKey := types.NamespacedName{Namespace: session.Namespace, Name: authSecretName}
		if err := r.uncachedReader().Get(ctx, secretKey, &secret); err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, false, fmt.Errorf("get sandbox auth secret %s: %w", secretKey, err)
			}
		} else if tokenBytes, ok := secret.Data["token"]; ok && len(tokenBytes) > 0 {
			clientOptions = append(clientOptions, sandboxclient.WithAuthToken(string(tokenBytes)))
		}
	}

	if tlsConfig := r.pki().ClientTLSConfig(sandbox.Name, sandbox.Namespace); tlsConfig != nil {
		clientOptions = append(clientOptions, sandboxclient.WithTLSConfig(tlsConfig))
	}

	factory := r.ClientFactory
	if factory == nil {
		factory = sandboxclient.DefaultFactory()
	}
	sandboxClient, err := factory.NewClient(pod.Status.PodIP, clientOptions...)
	if err != nil {
		return nil, false, fmt.Errorf("create sandbox client for %s: %w", podKey, err)
	}
	return sandboxClient, true, nil
}

func countAssistantTurns(messages []v1alpha1.SessionMessage) int {
	turns := 0
	for _, message := range messages {
		if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant {
			turns++
		}
	}
	return turns
}

func buildAgentMessagesFromSessionMessages(messages []v1alpha1.SessionMessage) []agent.Message {
	history := make([]agent.Message, 0, len(messages))
	for _, message := range messages {
		switch message.Spec.Role {
		case v1alpha1.SessionMessageRoleUser:
			history = append(history, agent.Message{
				Role: agent.RoleUser,
				Text: message.Spec.Text,
			})
		case v1alpha1.SessionMessageRoleAssistant:
			var toolCalls []agent.ToolCall
			if len(message.Spec.ToolCalls) > 0 {
				toolCalls = make([]agent.ToolCall, len(message.Spec.ToolCalls))
				for i, call := range message.Spec.ToolCalls {
					toolCalls[i] = agent.ToolCall{
						ID:      call.ID,
						Command: call.Command,
						Opaque:  call.Opaque,
					}
				}
			}
			history = append(history, agent.Message{
				Role:      agent.RoleAssistant,
				Text:      message.Spec.Text,
				ToolCalls: toolCalls,
			})
		case v1alpha1.SessionMessageRoleTool:
			var toolResults []agent.ToolResult
			if len(message.Spec.ToolResults) > 0 {
				toolResults = make([]agent.ToolResult, len(message.Spec.ToolResults))
				for i, result := range message.Spec.ToolResults {
					toolResults[i] = agent.ToolResult{
						ID:                   result.ID,
						Command:              result.Command,
						Output:               result.Output,
						ExitCode:             result.ExitCode,
						DurationMilliseconds: result.DurationMilliseconds,
					}
				}
			}
			history = append(history, agent.Message{
				Role:        agent.RoleTool,
				ToolResults: toolResults,
			})
		}
	}
	return history
}

// buildAgentOutcomeFromSession reconstructs the agentPhaseOutcome and agent.Result
// from a terminal Session and its ordered SessionMessage list so artifact storage and
// results.json enrichment match the existing agent record format.
func buildAgentOutcomeFromSession(session *v1alpha1.Session, messages []v1alpha1.SessionMessage) agentPhaseOutcome {
	sorted := append([]v1alpha1.SessionMessage(nil), messages...)
	sort.Slice(sorted, func(i, j int) bool {
		if sorted[i].Spec.Sequence != sorted[j].Spec.Sequence {
			return sorted[i].Spec.Sequence < sorted[j].Spec.Sequence
		}
		return sorted[i].Name < sorted[j].Name
	})

	result := &agent.Result{
		StopReason: sessionOutcomeToStopReason(session.Status.Outcome),
	}
	for i := 0; i < len(sorted); i++ {
		message := sorted[i]
		if message.Spec.Role != v1alpha1.SessionMessageRoleAssistant {
			continue
		}
		step := agent.Step{
			Text:                      message.Spec.Text,
			ModelDurationMilliseconds: message.Status.ModelDurationMilliseconds,
		}
		if message.Status.Tokens != nil {
			step.InputTokens = message.Status.Tokens.Input
			step.OutputTokens = message.Status.Tokens.Output
			result.InputTokens += message.Status.Tokens.Input
			result.OutputTokens += message.Status.Tokens.Output
		}
		if len(message.Spec.ToolCalls) > 0 {
			step.ToolCalls = make([]agent.ToolCall, len(message.Spec.ToolCalls))
			for j, call := range message.Spec.ToolCalls {
				step.ToolCalls[j] = agent.ToolCall{
					ID:      call.ID,
					Command: call.Command,
					Opaque:  call.Opaque,
				}
			}
		}
		if i+1 < len(sorted) && sorted[i+1].Spec.Role == v1alpha1.SessionMessageRoleTool {
			toolMessage := sorted[i+1]
			if len(toolMessage.Spec.ToolResults) > 0 {
				step.ToolResults = make([]agent.ToolResult, len(toolMessage.Spec.ToolResults))
				for j, toolResult := range toolMessage.Spec.ToolResults {
					step.ToolResults[j] = agent.ToolResult{
						ID:                   toolResult.ID,
						Command:              toolResult.Command,
						Output:               toolResult.Output,
						ExitCode:             toolResult.ExitCode,
						DurationMilliseconds: toolResult.DurationMilliseconds,
					}
				}
			}
		}
		result.Steps = append(result.Steps, step)
	}

	var duration time.Duration
	if session.Status.StartedAt != nil && session.Status.FinishedAt != nil {
		duration = session.Status.FinishedAt.Sub(session.Status.StartedAt.Time)
		if duration < 0 {
			duration = 0
		}
	} else if session.Status.DurationMilliseconds > 0 {
		duration = time.Duration(session.Status.DurationMilliseconds) * time.Millisecond
	}

	outcome := agentPhaseOutcome{
		instruction: session.Spec.Instruction,
		duration:    duration,
		result:      result,
	}
	switch session.Status.Outcome {
	case v1alpha1.SessionOutcomeMaxSteps:
		outcome.loopEndingMessage = "agent loop stopped: step bound reached"
	case v1alpha1.SessionOutcomeDeadlineExceeded, v1alpha1.SessionOutcomeCanceled:
		outcome.loopEndingMessage = "agent loop stopped: timeout"
	}
	return outcome
}

func sessionOutcomeToStopReason(outcome v1alpha1.SessionOutcome) agent.StopReason {
	switch outcome {
	case v1alpha1.SessionOutcomeCompleted:
		return agent.StopReasonCompleted
	case v1alpha1.SessionOutcomeMaxSteps:
		return agent.StopReasonMaxSteps
	case v1alpha1.SessionOutcomeDeadlineExceeded, v1alpha1.SessionOutcomeCanceled:
		return agent.StopReasonContextDone
	default:
		return agent.StopReasonModelError
	}
}
