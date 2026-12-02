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

package v1alpha1

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// LabelSession records the parent Session name on Session-owned resources such as SessionMessage.
	LabelSession = "evalrunner.gke-labs.dev/session"

	// LabelSessionRun records the owning Run name associated with a Session or SessionMessage.
	LabelSessionRun = "evalrunner.gke-labs.dev/run-name"
)

// SessionPhase represents the lifecycle phase of a Session.
type SessionPhase string

const (
	// SessionPhasePending indicates the session was created and has not started executing yet.
	SessionPhasePending SessionPhase = "Pending"

	// SessionPhaseRunning indicates the session's controller-hosted agent loop is actively executing.
	SessionPhaseRunning SessionPhase = "Running"

	// SessionPhaseSucceeded indicates the session completed without a fatal model or infrastructure error.
	SessionPhaseSucceeded SessionPhase = "Succeeded"

	// SessionPhaseFailed indicates the session terminated due to a model, infrastructure, or deadline error.
	SessionPhaseFailed SessionPhase = "Failed"

	// SessionPhaseCanceled indicates the session was canceled before completing.
	SessionPhaseCanceled SessionPhase = "Canceled"
)

// IsTerminal reports whether the session phase is terminal.
func (p SessionPhase) IsTerminal() bool {
	switch p {
	case SessionPhaseSucceeded, SessionPhaseFailed, SessionPhaseCanceled:
		return true
	default:
		return false
	}
}

// SessionOutcome classifies why a Session reached a terminal phase.
type SessionOutcome string

const (
	// SessionOutcomeCompleted indicates the model returned a turn without tool calls.
	SessionOutcomeCompleted SessionOutcome = "Completed"

	// SessionOutcomeMaxSteps indicates the session reached its configured maximum turn limit.
	SessionOutcomeMaxSteps SessionOutcome = "MaxSteps"

	// SessionOutcomeDeadlineExceeded indicates the session reached its deadline before completing.
	SessionOutcomeDeadlineExceeded SessionOutcome = "DeadlineExceeded"

	// SessionOutcomeModelError indicates the model returned an error or invalid response.
	SessionOutcomeModelError SessionOutcome = "ModelError"

	// SessionOutcomeCanceled indicates the session was canceled before completing.
	SessionOutcomeCanceled SessionOutcome = "Canceled"

	// SessionOutcomeFailed indicates the session failed due to an infrastructure or configuration error.
	SessionOutcomeFailed SessionOutcome = "Failed"
)

// SessionSandboxReference identifies the target Sandbox backing tool execution for a Session.
type SessionSandboxReference struct {
	// Name is the name of the target Sandbox resource.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Namespace is the namespace containing the target Sandbox resource.
	// If empty, defaults to the controller's configured sandbox namespace.
	// +optional
	Namespace string `json:"namespace,omitempty"`

	// AuthSecretName is the name of the Secret in the Session's namespace holding the sandboxd auth token.
	// +optional
	AuthSecretName string `json:"authSecretName,omitempty"`
}

// SessionSpec defines the immutable desired inputs for running a controller-hosted agent Session.
type SessionSpec struct {
	// RunName is the name of the owning Run resource in the same namespace, if any.
	// +optional
	RunName string `json:"runName,omitempty"`

	// TaskID is the manifest task identifier within the owning Run, if any.
	// +optional
	TaskID string `json:"taskID,omitempty"`

	// TaskAttempt is the zero-based task restart attempt index for this Session.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TaskAttempt int `json:"taskAttempt,omitempty"`

	// Model is the LLM model identifier used for this session (for example, google/gemini-2.5-flash or mockllm/model).
	// +kubebuilder:validation:Required
	Model string `json:"model"`

	// SystemPrompt is the optional system instruction provided to the model on every turn.
	// +optional
	SystemPrompt string `json:"systemPrompt,omitempty"`

	// Instruction is the initial user prompt assigned to the agent session.
	// +kubebuilder:validation:Required
	Instruction string `json:"instruction"`

	// Sandbox identifies the target Sandbox where agent tool commands are executed.
	// +kubebuilder:validation:Required
	Sandbox SessionSandboxReference `json:"sandbox"`

	// WorkingDir is the working directory inside the sandbox for agent tool commands.
	// +optional
	WorkingDir string `json:"workingDir,omitempty"`

	// Env specifies additional environment variables passed to agent tool commands in the sandbox.
	// +optional
	Env map[string]string `json:"env,omitempty"`

	// MaxSteps limits the maximum number of model turns for this session (0 uses agent.DefaultMaxSteps).
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxSteps int `json:"maxSteps,omitempty"`

	// MaxOutputBytes limits the byte budget for each tool command output before truncation (0 uses agent.DefaultMaxOutputBytes).
	// +kubebuilder:validation:Minimum=0
	// +optional
	MaxOutputBytes int `json:"maxOutputBytes,omitempty"`

	// CommandTimeoutSeconds limits the duration in seconds for each individual tool command (0 uses agent.DefaultCommandTimeout).
	// +kubebuilder:validation:Minimum=0
	// +optional
	CommandTimeoutSeconds int `json:"commandTimeoutSeconds,omitempty"`

	// Deadline is the absolute time by which the session must stop.
	// +optional
	Deadline *metav1.Time `json:"deadline,omitempty"`
}

// Labels returns the standard Kubernetes labels for a Session with this spec.
func (s SessionSpec) Labels() map[string]string {
	labels := make(map[string]string, 1)
	if s.RunName != "" {
		labels[LabelSessionRun] = s.RunName
	}
	return labels
}

// SessionStatus defines the observed progress, resource usage, and terminal outcome of a Session.
type SessionStatus struct {
	// Phase is the current lifecycle phase of the session.
	// +optional
	Phase SessionPhase `json:"phase,omitempty"`

	// Outcome classifies why the session reached a terminal phase.
	// +optional
	Outcome SessionOutcome `json:"outcome,omitempty"`

	// Message provides human-readable details about the current phase, error, or terminal outcome.
	// +optional
	Message string `json:"message,omitempty"`

	// Conditions track high-level readiness and state transitions of the session.
	// +optional
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Turns is the number of assistant model turns completed by this session so far.
	// +optional
	Turns int `json:"turns,omitempty"`

	// MessageCount is the total number of SessionMessage objects recorded for this session.
	// +optional
	MessageCount int `json:"messageCount,omitempty"`

	// Tokens records cumulative token usage across all model turns in this session.
	// +optional
	Tokens *TaskTokens `json:"tokens,omitempty"`

	// ModelDurationMilliseconds is the cumulative wall-clock time spent waiting on model generation calls.
	// +optional
	ModelDurationMilliseconds int64 `json:"modelDurationMilliseconds,omitempty"`

	// ToolDurationMilliseconds is the cumulative wall-clock time spent executing sandbox tool commands.
	// +optional
	ToolDurationMilliseconds int64 `json:"toolDurationMilliseconds,omitempty"`

	// DurationMilliseconds is the total elapsed wall-clock duration of the session in milliseconds.
	// +optional
	DurationMilliseconds int64 `json:"durationMilliseconds,omitempty"`

	// StartedAt is the time when the session began executing.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// FinishedAt is the time when the session reached a terminal phase.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`

	// ObservedAt is the time when the session controller last updated status for this session.
	// +optional
	ObservedAt *metav1.Time `json:"observedAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=sess
// +kubebuilder:printcolumn:name="Run",type=string,JSONPath=`.spec.runName`
// +kubebuilder:printcolumn:name="Task",type=string,JSONPath=`.spec.taskID`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Outcome",type=string,JSONPath=`.status.outcome`
// +kubebuilder:printcolumn:name="Turns",type=integer,JSONPath=`.status.turns`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// Session is the Schema for the sessions API.
type Session struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SessionSpec   `json:"spec,omitempty"`
	Status SessionStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SessionList contains a list of Session.
type SessionList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Session `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Session{}, &SessionList{})
}
