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
	"errors"
	"fmt"
	"reflect"
	"sort"
	"strings"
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
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/manager"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
	"sigs.k8s.io/controller-runtime/pkg/source"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/modelclient/gemini"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

const (
	sessionControllerMaxConcurrentReconciles = 16
	sessionSandboxPollInterval               = time.Second
	sessionToolPollInterval                  = 500 * time.Millisecond
	sessionModelPollInterval                 = 5 * time.Second
	sessionDefaultRPCTimeout                 = 30 * time.Second
	sessionModelEventBufferSize              = 256
	sessionTimeoutMessage                    = "agent loop stopped: timeout"
	sessionMaxStepsMessage                   = "agent loop stopped: step bound reached"
)

// permanentSessionError marks errors that should permanently fail a Session rather than
// triggering controller-runtime backoff retries.
type permanentSessionError struct {
	err error
}

func (e *permanentSessionError) Error() string {
	return e.err.Error()
}

func (e *permanentSessionError) Unwrap() error {
	return e.err
}

func newPermanentSessionError(err error) error {
	if err == nil {
		return nil
	}
	return &permanentSessionError{err: err}
}

func isPermanentSessionError(err error) bool {
	var target *permanentSessionError
	return errors.As(err, &target)
}

type inFlightModelSnapshot struct {
	startedAt      time.Time
	finishedAt     time.Time
	done           bool
	response       *agent.Response
	err            error
	deadlineHit    bool
	parentCanceled bool
}

type inFlightModelCall struct {
	mu             sync.Mutex
	sessionKey     types.NamespacedName
	messageKey     types.NamespacedName
	startedAt      time.Time
	cancel         context.CancelFunc
	doneCh         chan struct{}
	done           bool
	response       *agent.Response
	err            error
	finishedAt     time.Time
	deadlineHit    bool
	parentCanceled bool
}

func (c *inFlightModelCall) snapshot() inFlightModelSnapshot {
	c.mu.Lock()
	defer c.mu.Unlock()
	return inFlightModelSnapshot{
		startedAt:      c.startedAt,
		finishedAt:     c.finishedAt,
		done:           c.done,
		response:       c.response,
		err:            c.err,
		deadlineHit:    c.deadlineHit,
		parentCanceled: c.parentCanceled,
	}
}

// SessionReconciler reconciles Session objects by advancing controller-hosted agent loops
// asynchronously through SessionMessage state transitions without blocking reconcile workers.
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

	MaxMessageBytes      int
	ExecutionStepTimeout time.Duration

	// Poll intervals override defaults for unit tests.
	SandboxPollInterval time.Duration
	ToolPollInterval    time.Duration
	ModelPollInterval   time.Duration

	inFlightMu     sync.Mutex
	inFlightModels map[types.NamespacedName]*inFlightModelCall
	modelEvents    chan event.GenericEvent
	baseCtx        context.Context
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

func sessionToolExecutionID(sessionName string, sequence, callIndex int) string {
	suffix := fmt.Sprintf("-%04d-t%02d", sequence, callIndex)
	const maxBaseAndSuffix = 120
	base := sessionName
	if len(base)+len(suffix) > maxBaseAndSuffix {
		sum := sha256.Sum256([]byte(sessionName))
		prefixLen := maxBaseAndSuffix - len(suffix) - 9
		if prefixLen < 1 {
			prefixLen = 1
		}
		trimmed := strings.TrimRight(base[:prefixLen], ".-")
		if trimmed == "" {
			trimmed = "s"
		}
		base = fmt.Sprintf("%s-%x", trimmed, sum[:4])
	}
	return base + suffix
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

func (r *SessionReconciler) rpcTimeout() time.Duration {
	if r.ExecutionStepTimeout > 0 {
		return r.ExecutionStepTimeout
	}
	return sessionDefaultRPCTimeout
}

func (r *SessionReconciler) sandboxPollInterval() time.Duration {
	if r.SandboxPollInterval > 0 {
		return r.SandboxPollInterval
	}
	return sessionSandboxPollInterval
}

func (r *SessionReconciler) toolPollInterval() time.Duration {
	if r.ToolPollInterval > 0 {
		return r.ToolPollInterval
	}
	return sessionToolPollInterval
}

func (r *SessionReconciler) modelPollInterval() time.Duration {
	if r.ModelPollInterval > 0 {
		return r.ModelPollInterval
	}
	return sessionModelPollInterval
}

func (r *SessionReconciler) effectivePollInterval(session *v1alpha1.Session, baseInterval time.Duration, commandStartedAt *time.Time) time.Duration {
	return r.effectivePollIntervalAt(session, baseInterval, commandStartedAt, r.now())
}

func (r *SessionReconciler) effectivePollIntervalAt(session *v1alpha1.Session, baseInterval time.Duration, commandStartedAt *time.Time, now time.Time) time.Duration {
	interval := baseInterval
	if session.Spec.Deadline != nil {
		if remaining := session.Spec.Deadline.Time.Sub(now); remaining > 0 && remaining < interval {
			interval = remaining
		}
	}
	if commandStartedAt != nil {
		commandTimeout := r.commandTimeout(session)
		if remaining := commandStartedAt.Add(commandTimeout).Sub(now); remaining > 0 && remaining < interval {
			interval = remaining
		}
	}
	if interval <= 0 {
		return time.Millisecond
	}
	return interval
}

func (r *SessionReconciler) commandTimeout(session *v1alpha1.Session) time.Duration {
	if session.Spec.CommandTimeoutSeconds > 0 {
		return time.Duration(session.Spec.CommandTimeoutSeconds) * time.Second
	}
	return agent.DefaultCommandTimeout
}

func (r *SessionReconciler) maxOutputBytes(session *v1alpha1.Session) int {
	if session.Spec.MaxOutputBytes > 0 {
		return session.Spec.MaxOutputBytes
	}
	return agent.DefaultMaxOutputBytes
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

func (r *SessionReconciler) ensureModelEvents() chan event.GenericEvent {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	if r.modelEvents == nil {
		r.modelEvents = make(chan event.GenericEvent, sessionModelEventBufferSize)
	}
	return r.modelEvents
}

func (r *SessionReconciler) setBaseContext(ctx context.Context) {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	r.baseCtx = ctx
}

func (r *SessionReconciler) getInFlightModelCall(messageKey types.NamespacedName) *inFlightModelCall {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	return r.inFlightModels[messageKey]
}

func (r *SessionReconciler) removeInFlightModelCall(messageKey types.NamespacedName) {
	r.inFlightMu.Lock()
	defer r.inFlightMu.Unlock()
	delete(r.inFlightModels, messageKey)
}

func (r *SessionReconciler) cancelAndRemoveInFlightModelCall(messageKey types.NamespacedName) {
	r.inFlightMu.Lock()
	call := r.inFlightModels[messageKey]
	delete(r.inFlightModels, messageKey)
	r.inFlightMu.Unlock()
	if call != nil {
		call.cancel()
	}
}

func (r *SessionReconciler) cancelInFlightForSession(sessionKey types.NamespacedName) {
	r.inFlightMu.Lock()
	var toCancel []context.CancelFunc
	for key, call := range r.inFlightModels {
		if call.sessionKey == sessionKey {
			toCancel = append(toCancel, call.cancel)
			delete(r.inFlightModels, key)
		}
	}
	r.inFlightMu.Unlock()
	for _, cancel := range toCancel {
		cancel()
	}
}

func (r *SessionReconciler) cancelAllInFlight() {
	r.inFlightMu.Lock()
	var toCancel []context.CancelFunc
	for key, call := range r.inFlightModels {
		toCancel = append(toCancel, call.cancel)
		delete(r.inFlightModels, key)
	}
	r.inFlightMu.Unlock()
	for _, cancel := range toCancel {
		cancel()
	}
}

func (r *SessionReconciler) startInFlightModelCall(
	session *v1alpha1.Session,
	messageKey types.NamespacedName,
	agentModel agent.Model,
	history []agent.Message,
	startedAt time.Time,
) *inFlightModelCall {
	sessionKey := types.NamespacedName{Namespace: session.Namespace, Name: session.Name}
	systemPrompt := session.Spec.SystemPrompt

	r.inFlightMu.Lock()
	if r.inFlightModels == nil {
		r.inFlightModels = make(map[types.NamespacedName]*inFlightModelCall)
	}
	if existing, ok := r.inFlightModels[messageKey]; ok {
		r.inFlightMu.Unlock()
		return existing
	}
	baseCtx := r.baseCtx
	if baseCtx == nil {
		baseCtx = context.Background()
	}
	callCtx, cancel := r.deadlineContext(baseCtx, session)
	call := &inFlightModelCall{
		sessionKey: sessionKey,
		messageKey: messageKey,
		startedAt:  startedAt,
		cancel:     cancel,
		doneCh:     make(chan struct{}),
	}
	r.inFlightModels[messageKey] = call
	modelEvents := r.modelEvents
	r.inFlightMu.Unlock()

	go func() {
		defer cancel()
		defer close(call.doneCh)

		response, generateErr := agentModel.Generate(callCtx, agent.Request{
			SystemInstruction: systemPrompt,
			Messages:          history,
		})
		finishedAt := r.now()

		parentCanceled := baseCtx.Err() != nil
		deadlineHit := !parentCanceled && callCtx.Err() != nil

		call.mu.Lock()
		call.response = response
		call.err = generateErr
		call.finishedAt = finishedAt
		call.deadlineHit = deadlineHit
		call.parentCanceled = parentCanceled
		call.done = true
		call.mu.Unlock()

		if modelEvents != nil {
			select {
			case modelEvents <- event.GenericEvent{
				Object: &v1alpha1.Session{
					ObjectMeta: metav1.ObjectMeta{
						Namespace: sessionKey.Namespace,
						Name:      sessionKey.Name,
					},
				},
			}:
			default:
			}
		}
	}()

	return call
}

// SetupWithManager registers the Session controller with the controller-runtime manager.
func (r *SessionReconciler) SetupWithManager(mgr ctrl.Manager) error {
	events := r.ensureModelEvents()
	if err := mgr.Add(manager.RunnableFunc(func(ctx context.Context) error {
		r.setBaseContext(ctx)
		<-ctx.Done()
		r.cancelAllInFlight()
		return nil
	})); err != nil {
		return err
	}
	return ctrl.NewControllerManagedBy(mgr).
		WithOptions(ctrlcontroller.Options{MaxConcurrentReconciles: sessionControllerMaxConcurrentReconciles}).
		For(&v1alpha1.Session{}).
		Owns(&v1alpha1.SessionMessage{}).
		WatchesRawSource(source.Channel(events, &handler.EnqueueRequestForObject{})).
		Complete(r)
}

// Reconcile advances a single non-terminal Session asynchronously through SessionMessage state transitions.
func (r *SessionReconciler) Reconcile(ctx context.Context, request reconcile.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("session", request.NamespacedName)

	var session v1alpha1.Session
	if err := r.uncachedReader().Get(ctx, request.NamespacedName, &session); err != nil {
		if apierrors.IsNotFound(err) {
			r.cancelInFlightForSession(request.NamespacedName)
			return ctrl.Result{}, nil
		}
		return ctrl.Result{}, err
	}

	if !session.DeletionTimestamp.IsZero() || session.Status.Phase.IsTerminal() {
		r.cancelInFlightForSession(request.NamespacedName)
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

	maxSteps := session.Spec.MaxSteps
	if maxSteps <= 0 {
		maxSteps = agent.DefaultMaxSteps
	}

	lastMessage := messages[len(messages)-1]
	switch lastMessage.Spec.Role {
	case v1alpha1.SessionMessageRoleUser:
		if lastMessage.Status.Phase == "" || lastMessage.Status.Phase == v1alpha1.SessionMessagePhasePending {
			timestamp := metav1.NewTime(r.now())
			lastMessage.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
			if lastMessage.Status.StartedAt == nil {
				lastMessage.Status.StartedAt = &timestamp
			}
			lastMessage.Status.FinishedAt = &timestamp
			if err := r.Status().Update(ctx, &lastMessage); err != nil {
				return ctrl.Result{}, err
			}
			messages[len(messages)-1] = lastMessage
		}
		return r.scheduleNextModelTurn(ctx, &session, messages, lastMessage, maxSteps)

	case v1alpha1.SessionMessageRoleAssistant:
		return r.reconcileAssistantMessage(ctx, &session, messages, lastMessage)

	case v1alpha1.SessionMessageRoleTool:
		return r.reconcileToolMessage(ctx, &session, messages, lastMessage, maxSteps)

	default:
		logger.Info("Unexpected last message role in session", "role", lastMessage.Spec.Role, "sequence", lastMessage.Spec.Sequence)
		return ctrl.Result{}, r.finalizeSession(ctx, &session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected message role %q", lastMessage.Spec.Role))
	}
}

func (r *SessionReconciler) scheduleNextModelTurn(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	lastMessage v1alpha1.SessionMessage,
	maxSteps int,
) (ctrl.Result, error) {
	if r.isSessionDeadlineExceeded(session) {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
	}
	if countCompletedAssistantTurns(messages) >= maxSteps {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeMaxSteps, sessionMaxStepsMessage)
	}

	assistantMessage, err := r.ensureSessionMessage(ctx, session, v1alpha1.SessionMessageSpec{
		SessionName: session.Name,
		RunName:     session.Spec.RunName,
		Sequence:    lastMessage.Spec.Sequence + 1,
		Turn:        countCompletedAssistantTurns(messages) + 1,
		Role:        v1alpha1.SessionMessageRoleAssistant,
	}, v1alpha1.SessionMessageStatus{
		Phase: v1alpha1.SessionMessagePhasePending,
	})
	if err != nil {
		return ctrl.Result{}, err
	}
	messages = append(messages, *assistantMessage)
	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionReconciler) reconcileAssistantMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
) (ctrl.Result, error) {
	messageKey := types.NamespacedName{Namespace: assistantMessage.Namespace, Name: assistantMessage.Name}

	switch assistantMessage.Status.Phase {
	case "", v1alpha1.SessionMessagePhasePending:
		if r.isSessionDeadlineExceeded(session) {
			return r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage, r.now())
		}

		agentModel, err := r.agentModelForSession(session)
		if err != nil {
			return r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeModelError, truncateMessage(err.Error(), r.maxMessageBytes()), r.now())
		}

		startTime := r.now()
		startedAt := metav1.NewTime(startTime)
		assistantMessage.Status.Phase = v1alpha1.SessionMessagePhaseRunning
		if assistantMessage.Status.StartedAt == nil {
			assistantMessage.Status.StartedAt = &startedAt
		}
		if err := r.Status().Update(ctx, &assistantMessage); err != nil {
			return ctrl.Result{}, err
		}

		history := buildAgentMessagesFromSessionMessages(messages[:len(messages)-1])
		requeueAfter := r.effectivePollIntervalAt(session, r.modelPollInterval(), nil, startTime)
		r.startInFlightModelCall(session, messageKey, agentModel, history, startTime)
		return ctrl.Result{RequeueAfter: requeueAfter}, nil

	case v1alpha1.SessionMessagePhaseRunning:
		return r.reconcileRunningAssistantMessage(ctx, session, messages, assistantMessage, messageKey)

	case v1alpha1.SessionMessagePhaseCompleted:
		r.removeInFlightModelCall(messageKey)
		if len(assistantMessage.Spec.ToolCalls) == 0 {
			return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeCompleted, "")
		}
		if r.isSessionDeadlineExceeded(session) {
			return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
		}
		toolMessage, err := r.ensureSessionMessage(ctx, session, v1alpha1.SessionMessageSpec{
			SessionName: session.Name,
			RunName:     session.Spec.RunName,
			Sequence:    assistantMessage.Spec.Sequence + 1,
			Turn:        assistantMessage.Spec.Turn,
			Role:        v1alpha1.SessionMessageRoleTool,
		}, v1alpha1.SessionMessageStatus{
			Phase: v1alpha1.SessionMessagePhasePending,
		})
		if err != nil {
			return ctrl.Result{}, err
		}
		messages = append(messages, *toolMessage)
		if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil

	case v1alpha1.SessionMessagePhaseFailed:
		r.cancelAndRemoveInFlightModelCall(messageKey)
		outcome := v1alpha1.SessionOutcomeModelError
		if assistantMessage.Status.Message == sessionTimeoutMessage || r.isSessionDeadlineExceeded(session) {
			outcome = v1alpha1.SessionOutcomeDeadlineExceeded
		}
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, outcome, assistantMessage.Status.Message)

	default:
		return r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected assistant message phase %q", assistantMessage.Status.Phase), r.now())
	}
}

func (r *SessionReconciler) reconcileRunningAssistantMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	messageKey types.NamespacedName,
) (ctrl.Result, error) {
	call := r.getInFlightModelCall(messageKey)

	// Crash recovery: Spec was already persisted by a prior reconcile before Status became Completed.
	if assistantMessage.Spec.Text != "" || len(assistantMessage.Spec.ToolCalls) > 0 {
		finishedTime := r.now()
		var modelDuration time.Duration
		if assistantMessage.Status.StartedAt != nil {
			modelDuration = max(finishedTime.Sub(assistantMessage.Status.StartedAt.Time), 0)
		}
		var messageTokens *v1alpha1.TaskTokens
		if call != nil {
			snapshot := call.snapshot()
			if snapshot.done && snapshot.response != nil {
				finishedTime = snapshot.finishedAt
				modelDuration = max(snapshot.finishedAt.Sub(snapshot.startedAt), 0)
				messageTokens = tokensFromAgentResponse(snapshot.response)
			}
		}
		finishedAt := metav1.NewTime(finishedTime)
		assistantMessage.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
		if assistantMessage.Status.ModelDurationMilliseconds == 0 {
			assistantMessage.Status.ModelDurationMilliseconds = modelDuration.Milliseconds()
		}
		if assistantMessage.Status.Tokens == nil && messageTokens != nil {
			assistantMessage.Status.Tokens = messageTokens
		}
		assistantMessage.Status.FinishedAt = &finishedAt
		if err := r.Status().Update(ctx, &assistantMessage); err != nil {
			return ctrl.Result{}, err
		}
		r.removeInFlightModelCall(messageKey)
		messages[len(messages)-1] = assistantMessage

		if len(assistantMessage.Spec.ToolCalls) == 0 {
			return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeCompleted, "")
		}
		if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
			return ctrl.Result{}, err
		}
		return ctrl.Result{Requeue: true}, nil
	}

	if call == nil {
		// Controller restarted while this assistant message was Running; re-dispatch cleanly.
		if r.isSessionDeadlineExceeded(session) {
			return r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage, r.now())
		}
		agentModel, err := r.agentModelForSession(session)
		if err != nil {
			return r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeModelError, truncateMessage(err.Error(), r.maxMessageBytes()), r.now())
		}
		history := buildAgentMessagesFromSessionMessages(messages[:len(messages)-1])
		startTime := r.now()
		requeueAfter := r.effectivePollIntervalAt(session, r.modelPollInterval(), nil, startTime)
		r.startInFlightModelCall(session, messageKey, agentModel, history, startTime)
		return ctrl.Result{RequeueAfter: requeueAfter}, nil
	}

	snapshot := call.snapshot()
	if !snapshot.done {
		if r.isSessionDeadlineExceeded(session) {
			r.cancelAndRemoveInFlightModelCall(messageKey)
			return r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage, r.now())
		}
		return ctrl.Result{RequeueAfter: r.effectivePollInterval(session, r.modelPollInterval(), nil)}, nil
	}

	if snapshot.parentCanceled {
		r.removeInFlightModelCall(messageKey)
		return ctrl.Result{}, context.Canceled
	}

	if snapshot.deadlineHit || r.isSessionDeadlineExceeded(session) {
		finishedTime := snapshot.finishedAt
		if finishedTime.IsZero() {
			finishedTime = r.now()
		}
		result, err := r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage, finishedTime)
		if err == nil {
			r.removeInFlightModelCall(messageKey)
		}
		return result, err
	}

	if snapshot.err != nil || snapshot.response == nil {
		generateErr := snapshot.err
		if generateErr == nil {
			generateErr = errors.New("model returned nil response")
		}
		finishedTime := snapshot.finishedAt
		if finishedTime.IsZero() {
			finishedTime = r.now()
		}
		result, err := r.failAssistantMessageAndSession(ctx, session, messages, assistantMessage, v1alpha1.SessionOutcomeModelError, truncateMessage(generateErr.Error(), r.maxMessageBytes()), finishedTime)
		if err == nil {
			r.removeInFlightModelCall(messageKey)
		}
		return result, err
	}

	toolCalls := sessionToolCallsFromAgent(snapshot.response.ToolCalls)
	if assistantMessage.Spec.Text != snapshot.response.Text || !reflect.DeepEqual(assistantMessage.Spec.ToolCalls, toolCalls) {
		assistantMessage.Spec.Text = snapshot.response.Text
		assistantMessage.Spec.ToolCalls = toolCalls
		if err := r.Update(ctx, &assistantMessage); err != nil {
			// Keep completed result cached in memory so retry does not duplicate the model call.
			return ctrl.Result{}, err
		}
	}

	modelDuration := max(snapshot.finishedAt.Sub(snapshot.startedAt), 0)
	finishedAt := metav1.NewTime(snapshot.finishedAt)
	assistantMessage.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
	assistantMessage.Status.ModelDurationMilliseconds = modelDuration.Milliseconds()
	assistantMessage.Status.Tokens = tokensFromAgentResponse(snapshot.response)
	if assistantMessage.Status.StartedAt == nil {
		startedAt := metav1.NewTime(snapshot.startedAt)
		assistantMessage.Status.StartedAt = &startedAt
	}
	assistantMessage.Status.FinishedAt = &finishedAt
	if err := r.Status().Update(ctx, &assistantMessage); err != nil {
		return ctrl.Result{}, err
	}
	r.removeInFlightModelCall(messageKey)
	messages[len(messages)-1] = assistantMessage

	if len(toolCalls) == 0 {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeCompleted, "")
	}

	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionReconciler) failAssistantMessageAndSession(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	outcome v1alpha1.SessionOutcome,
	failureMessage string,
	finishedTime time.Time,
) (ctrl.Result, error) {
	finishedAt := metav1.NewTime(finishedTime)
	assistantMessage.Status.Phase = v1alpha1.SessionMessagePhaseFailed
	assistantMessage.Status.Message = failureMessage
	if assistantMessage.Status.StartedAt == nil {
		assistantMessage.Status.StartedAt = &finishedAt
	}
	assistantMessage.Status.FinishedAt = &finishedAt
	if err := r.Status().Update(ctx, &assistantMessage); err != nil {
		return ctrl.Result{}, err
	}
	messages[len(messages)-1] = assistantMessage
	return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, outcome, failureMessage)
}

func (r *SessionReconciler) reconcileToolMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	toolMessage v1alpha1.SessionMessage,
	maxSteps int,
) (ctrl.Result, error) {
	logger := log.FromContext(ctx).WithValues("session", session.Name, "turn", toolMessage.Spec.Turn, "sequence", toolMessage.Spec.Sequence)

	switch toolMessage.Status.Phase {
	case v1alpha1.SessionMessagePhaseCompleted:
		return r.scheduleNextModelTurn(ctx, session, messages, toolMessage, maxSteps)

	case v1alpha1.SessionMessagePhaseFailed:
		outcome := v1alpha1.SessionOutcomeFailed
		if toolMessage.Status.Message == sessionTimeoutMessage || r.isSessionDeadlineExceeded(session) {
			outcome = v1alpha1.SessionOutcomeDeadlineExceeded
		}
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, outcome, toolMessage.Status.Message)

	case "", v1alpha1.SessionMessagePhasePending, v1alpha1.SessionMessagePhaseRunning:
		assistantMessage, found := findPrecedingAssistantMessage(messages, toolMessage.Spec.Sequence)
		if !found || len(assistantMessage.Spec.ToolCalls) == 0 {
			return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("missing preceding assistant tool calls for sequence %d", toolMessage.Spec.Sequence))
		}

		completedCount := len(toolMessage.Spec.ToolResults)
		if completedCount >= len(assistantMessage.Spec.ToolCalls) {
			return r.completeToolMessage(ctx, session, messages, toolMessage, maxSteps)
		}

		if r.isSessionDeadlineExceeded(session) {
			return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
		}

		sandboxClient, ready, clientErr := r.newSandboxClient(ctx, session)
		if clientErr != nil {
			if isPermanentSessionError(clientErr) {
				return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, truncateMessage(clientErr.Error(), r.maxMessageBytes()))
			}
			// Transient Kubernetes API or sandbox connection error: retry with controller-runtime backoff.
			return ctrl.Result{}, clientErr
		}
		if !ready {
			return ctrl.Result{RequeueAfter: r.effectivePollInterval(session, r.sandboxPollInterval(), nil)}, nil
		}
		defer func() {
			if closeErr := sandboxClient.Close(); closeErr != nil {
				logger.Error(closeErr, "failed to close session sandbox client")
			}
		}()

		active := toolMessage.Status.ActiveToolExecution
		if active == nil || active.CallIndex < completedCount {
			return r.startNextAsyncToolCall(ctx, session, messages, toolMessage, assistantMessage, completedCount, sandboxClient)
		}

		return r.pollActiveAsyncToolCall(ctx, session, messages, toolMessage, assistantMessage, completedCount, maxSteps, sandboxClient)

	default:
		return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected tool message phase %q", toolMessage.Status.Phase))
	}
}

func (r *SessionReconciler) startNextAsyncToolCall(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	toolMessage v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	callIndex int,
	sandboxClient sandboxclient.Client,
) (ctrl.Result, error) {
	call := assistantMessage.Spec.ToolCalls[callIndex]
	executionID := sessionToolExecutionID(session.Name, toolMessage.Spec.Sequence, callIndex)

	rpcCtx, rpcCancel := r.rpcContext(ctx, session)
	startErr := sandboxClient.StartAsync(rpcCtx, executionID, sandboxclient.ProcessConfig{
		Command: []string{"bash", "-c", call.Command},
		Cwd:     session.Spec.WorkingDir,
		Env:     session.Spec.Env,
	})
	rpcCancel()

	if startErr != nil && !errors.Is(startErr, sandboxclient.ErrAsyncTaskAlreadyExists) {
		if ctx.Err() != nil {
			return ctrl.Result{}, ctx.Err()
		}
		if r.isSessionDeadlineExceeded(session) {
			return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
		}
		if status.Code(startErr) == codes.Unauthenticated {
			return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, truncateMessage(fmt.Sprintf("sandbox authentication failed: %v", startErr), r.maxMessageBytes()))
		}
		return ctrl.Result{}, fmt.Errorf("start async tool execution %q: %w", executionID, startErr)
	}

	startTime := r.now()
	startedAt := metav1.NewTime(startTime)
	startedAtMicro := metav1.NewMicroTime(startTime)
	toolMessage.Status.Phase = v1alpha1.SessionMessagePhaseRunning
	if toolMessage.Status.StartedAt == nil {
		toolMessage.Status.StartedAt = &startedAt
	}
	toolMessage.Status.ActiveToolExecution = &v1alpha1.SessionToolExecution{
		CallIndex:   callIndex,
		ExecutionID: executionID,
		StartedAt:   &startedAtMicro,
	}
	if err := r.Status().Update(ctx, &toolMessage); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{RequeueAfter: r.effectivePollIntervalAt(session, r.toolPollInterval(), &startTime, startTime)}, nil
}

func (r *SessionReconciler) pollActiveAsyncToolCall(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	toolMessage v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	callIndex int,
	maxSteps int,
	sandboxClient sandboxclient.Client,
) (ctrl.Result, error) {
	active := toolMessage.Status.ActiveToolExecution
	call := assistantMessage.Spec.ToolCalls[callIndex]

	rpcCtx, rpcCancel := r.rpcContext(ctx, session)
	pollStatus, pollErr := sandboxClient.PollAsync(rpcCtx, active.ExecutionID)
	rpcCancel()

	if pollErr != nil {
		if ctx.Err() != nil {
			return ctrl.Result{}, ctx.Err()
		}
		if r.isSessionDeadlineExceeded(session) {
			return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeDeadlineExceeded, sessionTimeoutMessage)
		}
		if status.Code(pollErr) == codes.Unauthenticated {
			return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, truncateMessage(fmt.Sprintf("sandbox authentication failed: %v", pollErr), r.maxMessageBytes()))
		}
		return ctrl.Result{}, fmt.Errorf("poll async tool execution %q: %w", active.ExecutionID, pollErr)
	}
	if pollStatus == nil {
		return ctrl.Result{}, fmt.Errorf("empty poll status for async tool execution %q", active.ExecutionID)
	}

	maxOutputBytes := r.maxOutputBytes(session)
	agentCall := agent.ToolCall{
		ID:      call.ID,
		Command: call.Command,
		Opaque:  call.Opaque,
	}

	switch pollStatus.State {
	case sandboxclient.AsyncTaskRunning:
		var startedAtTime *time.Time
		if active.StartedAt != nil {
			t := active.StartedAt.Time
			startedAtTime = &t
			elapsed := r.now().Sub(t)
			if elapsed >= r.commandTimeout(session) {
				formatted := agent.FormatToolResult(agentCall, agent.ExecuteResult{}, context.DeadlineExceeded, elapsed, maxOutputBytes)
				return r.recordToolResultAndAdvance(ctx, session, messages, toolMessage, assistantMessage, formatted, maxSteps)
			}
		}
		return ctrl.Result{RequeueAfter: r.effectivePollInterval(session, r.toolPollInterval(), startedAtTime)}, nil

	case sandboxclient.AsyncTaskCompleted:
		var elapsed time.Duration
		if active.StartedAt != nil {
			elapsed = max(r.now().Sub(active.StartedAt.Time), 0)
		}
		formatted := agent.FormatToolResult(agentCall, agent.ExecuteResult{
			ExitCode: pollStatus.ExitCode,
			Stdout:   pollStatus.Stdout,
			Stderr:   pollStatus.Stderr,
		}, nil, elapsed, maxOutputBytes)
		return r.recordToolResultAndAdvance(ctx, session, messages, toolMessage, assistantMessage, formatted, maxSteps)

	case sandboxclient.AsyncTaskNotFound:
		return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("async tool execution %q not found in sandbox", active.ExecutionID))

	default:
		return r.failToolMessageAndSession(ctx, session, messages, toolMessage, v1alpha1.SessionOutcomeFailed, fmt.Sprintf("unexpected async tool execution state %q for %q", pollStatus.State, active.ExecutionID))
	}
}

func (r *SessionReconciler) recordToolResultAndAdvance(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	toolMessage v1alpha1.SessionMessage,
	assistantMessage v1alpha1.SessionMessage,
	formatted agent.ToolResult,
	maxSteps int,
) (ctrl.Result, error) {
	toolMessage.Spec.ToolResults = append(toolMessage.Spec.ToolResults, v1alpha1.SessionToolResult{
		ID:                   formatted.ID,
		Command:              formatted.Command,
		Output:               formatted.Output,
		ExitCode:             formatted.ExitCode,
		DurationMilliseconds: formatted.DurationMilliseconds,
	})
	if err := r.Update(ctx, &toolMessage); err != nil {
		return ctrl.Result{}, err
	}

	if len(toolMessage.Spec.ToolResults) >= len(assistantMessage.Spec.ToolCalls) {
		return r.completeToolMessage(ctx, session, messages, toolMessage, maxSteps)
	}

	toolMessage.Status.Phase = v1alpha1.SessionMessagePhaseRunning
	toolMessage.Status.ActiveToolExecution = nil
	if err := r.Status().Update(ctx, &toolMessage); err != nil {
		return ctrl.Result{}, err
	}
	messages[len(messages)-1] = toolMessage
	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionReconciler) completeToolMessage(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	toolMessage v1alpha1.SessionMessage,
	maxSteps int,
) (ctrl.Result, error) {
	finishedAt := metav1.NewTime(r.now())
	toolMessage.Status.Phase = v1alpha1.SessionMessagePhaseCompleted
	toolMessage.Status.ActiveToolExecution = nil
	if toolMessage.Status.StartedAt == nil {
		toolMessage.Status.StartedAt = &finishedAt
	}
	if toolMessage.Status.FinishedAt == nil {
		toolMessage.Status.FinishedAt = &finishedAt
	}
	if err := r.Status().Update(ctx, &toolMessage); err != nil {
		return ctrl.Result{}, err
	}
	messages[len(messages)-1] = toolMessage

	if countCompletedAssistantTurns(messages) >= maxSteps {
		return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseSucceeded, v1alpha1.SessionOutcomeMaxSteps, sessionMaxStepsMessage)
	}

	if err := r.updateRunningSessionStatus(ctx, session, messages); err != nil {
		return ctrl.Result{}, err
	}
	return ctrl.Result{Requeue: true}, nil
}

func (r *SessionReconciler) failToolMessageAndSession(
	ctx context.Context,
	session *v1alpha1.Session,
	messages []v1alpha1.SessionMessage,
	toolMessage v1alpha1.SessionMessage,
	outcome v1alpha1.SessionOutcome,
	failureMessage string,
) (ctrl.Result, error) {
	finishedAt := metav1.NewTime(r.now())
	toolMessage.Status.Phase = v1alpha1.SessionMessagePhaseFailed
	toolMessage.Status.Message = failureMessage
	toolMessage.Status.ActiveToolExecution = nil
	if toolMessage.Status.StartedAt == nil {
		toolMessage.Status.StartedAt = &finishedAt
	}
	toolMessage.Status.FinishedAt = &finishedAt
	if err := r.Status().Update(ctx, &toolMessage); err != nil {
		return ctrl.Result{}, err
	}
	messages[len(messages)-1] = toolMessage
	return ctrl.Result{}, r.finalizeSession(ctx, session, messages, v1alpha1.SessionPhaseFailed, outcome, failureMessage)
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
	r.cancelInFlightForSession(types.NamespacedName{Namespace: session.Namespace, Name: session.Name})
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
		if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant &&
			message.Status.Phase == v1alpha1.SessionMessagePhaseCompleted {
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

func (r *SessionReconciler) rpcContext(ctx context.Context, session *v1alpha1.Session) (context.Context, context.CancelFunc) {
	timeout := r.rpcTimeout()
	if session.Spec.Deadline != nil {
		remaining := session.Spec.Deadline.Time.Sub(r.now())
		if remaining <= 0 {
			return context.WithTimeout(ctx, 0)
		}
		if remaining < timeout {
			timeout = remaining
		}
	}
	return context.WithTimeout(ctx, timeout)
}

func (r *SessionReconciler) newSandboxClient(ctx context.Context, session *v1alpha1.Session) (sandboxclient.Client, bool, error) {
	if r.SandboxClient != nil {
		return r.SandboxClient, true, nil
	}
	if session.Spec.Sandbox.Name == "" {
		return nil, false, newPermanentSessionError(errors.New("session spec.sandbox.name is required"))
	}

	sandboxNamespace := session.Spec.Sandbox.Namespace
	if sandboxNamespace == "" {
		sandboxNamespace = r.sandboxNamespace()
	}

	var sandbox sandboxv1beta1.Sandbox
	sandboxKey := types.NamespacedName{Namespace: sandboxNamespace, Name: session.Spec.Sandbox.Name}
	if err := r.uncachedReader().Get(ctx, sandboxKey, &sandbox); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, newPermanentSessionError(fmt.Errorf("target sandbox %s not found", sandboxKey))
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
		return nil, false, newPermanentSessionError(fmt.Errorf("target sandbox pod %s terminated with phase %s", podKey, pod.Status.Phase))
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
		if status.Code(err) == codes.Unauthenticated {
			return nil, false, newPermanentSessionError(fmt.Errorf("sandbox authentication failed: %w", err))
		}
		return nil, false, fmt.Errorf("create sandbox client for %s: %w", podKey, err)
	}
	return sandboxClient, true, nil
}

func countCompletedAssistantTurns(messages []v1alpha1.SessionMessage) int {
	turns := 0
	for _, message := range messages {
		if message.Spec.Role == v1alpha1.SessionMessageRoleAssistant &&
			message.Status.Phase == v1alpha1.SessionMessagePhaseCompleted {
			turns++
		}
	}
	return turns
}

func findPrecedingAssistantMessage(messages []v1alpha1.SessionMessage, toolSequence int) (v1alpha1.SessionMessage, bool) {
	for i := len(messages) - 1; i >= 0; i-- {
		if messages[i].Spec.Sequence < toolSequence && messages[i].Spec.Role == v1alpha1.SessionMessageRoleAssistant {
			return messages[i], true
		}
	}
	return v1alpha1.SessionMessage{}, false
}

func sessionToolCallsFromAgent(calls []agent.ToolCall) []v1alpha1.SessionToolCall {
	if len(calls) == 0 {
		return nil
	}
	toolCalls := make([]v1alpha1.SessionToolCall, len(calls))
	for i, toolCall := range calls {
		toolCalls[i] = v1alpha1.SessionToolCall{
			ID:      toolCall.ID,
			Command: toolCall.Command,
			Opaque:  toolCall.Opaque,
		}
	}
	return toolCalls
}

func tokensFromAgentResponse(response *agent.Response) *v1alpha1.TaskTokens {
	if response == nil || (response.InputTokens <= 0 && response.OutputTokens <= 0) {
		return nil
	}
	return &v1alpha1.TaskTokens{
		Input:  response.InputTokens,
		Output: response.OutputTokens,
		Total:  response.InputTokens + response.OutputTokens,
	}
}

func buildAgentMessagesFromSessionMessages(messages []v1alpha1.SessionMessage) []agent.Message {
	history := make([]agent.Message, 0, len(messages))
	for _, message := range messages {
		if message.Status.Phase != "" && message.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
			continue
		}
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
		if message.Status.Phase != "" && message.Status.Phase != v1alpha1.SessionMessagePhaseCompleted {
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
		outcome.loopEndingMessage = sessionMaxStepsMessage
	case v1alpha1.SessionOutcomeDeadlineExceeded, v1alpha1.SessionOutcomeCanceled:
		outcome.loopEndingMessage = sessionTimeoutMessage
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
