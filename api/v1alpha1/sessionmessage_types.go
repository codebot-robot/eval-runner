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

// SessionMessageRole identifies the sender role of a SessionMessage in the conversation.
type SessionMessageRole string

const (
	// SessionMessageRoleUser represents a user instruction or follow-up message.
	SessionMessageRoleUser SessionMessageRole = "user"

	// SessionMessageRoleAssistant represents a model-generated assistant turn.
	SessionMessageRoleAssistant SessionMessageRole = "assistant"

	// SessionMessageRoleTool represents the results of executing tool calls requested by an assistant turn.
	SessionMessageRoleTool SessionMessageRole = "tool"
)

// SessionMessagePhase represents the lifecycle phase of a SessionMessage.
type SessionMessagePhase string

const (
	// SessionMessagePhasePending indicates the message has been created and is awaiting processing.
	SessionMessagePhasePending SessionMessagePhase = "Pending"

	// SessionMessagePhaseRunning indicates the message is currently being executed.
	SessionMessagePhaseRunning SessionMessagePhase = "Running"

	// SessionMessagePhaseCompleted indicates the message has been finalized and persisted.
	SessionMessagePhaseCompleted SessionMessagePhase = "Completed"

	// SessionMessagePhaseFailed indicates processing of this message failed.
	SessionMessagePhaseFailed SessionMessagePhase = "Failed"
)

// IsTerminal reports whether the message phase is terminal.
func (p SessionMessagePhase) IsTerminal() bool {
	switch p {
	case SessionMessagePhaseCompleted, SessionMessagePhaseFailed:
		return true
	default:
		return false
	}
}

// SessionToolCall represents a bash command execution requested by the model in an assistant message.
type SessionToolCall struct {
	// ID is the provider-assigned identifier correlating this call with its tool result.
	// +optional
	ID string `json:"id,omitempty"`

	// Command is the shell command requested by the model.
	// +kubebuilder:validation:Required
	Command string `json:"command"`

	// Opaque preserves provider-specific metadata (such as thought signatures) required when replaying history to the model.
	// +optional
	Opaque string `json:"opaque,omitempty"`
}

// SessionToolResult represents the outcome of executing one tool call in the target sandbox.
type SessionToolResult struct {
	// ID correlates this result with the corresponding SessionToolCall.ID.
	// +optional
	ID string `json:"id,omitempty"`

	// Command is the shell command that was executed.
	// +optional
	Command string `json:"command,omitempty"`

	// Output is the combined stdout/stderr output (truncated to MaxOutputBytes if necessary).
	// +optional
	Output string `json:"output,omitempty"`

	// ExitCode is the process exit status returned by the sandbox command.
	ExitCode int `json:"exitCode"`

	// DurationMilliseconds is the wall-clock duration of the command execution in milliseconds.
	// +optional
	DurationMilliseconds int64 `json:"durationMilliseconds,omitempty"`
}

// SessionToolExecution tracks an in-flight asynchronous sandbox command for a tool SessionMessage.
type SessionToolExecution struct {
	// CallIndex is the zero-based index into the preceding assistant message's status.toolCalls currently executing.
	// +kubebuilder:validation:Minimum=0
	CallIndex int `json:"callIndex"`

	// ExecutionID is the deterministic sandboxd async execution identifier passed to StartAsync/PollAsync.
	// +kubebuilder:validation:Required
	ExecutionID string `json:"executionID"`

	// StartedAt is the time when this tool command was started via StartAsync.
	// +optional
	StartedAt *metav1.MicroTime `json:"startedAt,omitempty"`
}

// SessionMessageSpec defines the immutable inputs for a conversation entry recorded for a Session.
type SessionMessageSpec struct {
	// SessionName is the name of the parent Session resource in the same namespace.
	// +kubebuilder:validation:Required
	SessionName string `json:"sessionName"`

	// RunName is the name of the Run owning the parent Session, if any.
	// +optional
	RunName string `json:"runName,omitempty"`

	// Sequence is the zero-based monotonically increasing index of this message within the Session.
	// +kubebuilder:validation:Minimum=0
	Sequence int `json:"sequence"`

	// Turn is the one-based agent loop turn number associated with this message (0 for the initial user prompt).
	// +kubebuilder:validation:Minimum=0
	// +optional
	Turn int `json:"turn,omitempty"`

	// Role identifies whether this message is from the user, assistant, or tool executor.
	// +kubebuilder:validation:Enum=user;assistant;tool
	Role SessionMessageRole `json:"role"`

	// Text holds the natural-language prompt content of a user message.
	// +optional
	Text string `json:"text,omitempty"`
}

// Labels returns the standard Kubernetes labels for a SessionMessage with this spec.
func (s SessionMessageSpec) Labels() map[string]string {
	labels := make(map[string]string, 2)
	if s.SessionName != "" {
		labels[LabelSession] = s.SessionName
	}
	if s.RunName != "" {
		labels[LabelSessionRun] = s.RunName
	}
	return labels
}

// SessionMessageStatus records the observed processing state, controller-produced outputs, and metrics for a SessionMessage.
type SessionMessageStatus struct {
	// Phase is the current lifecycle phase of this message.
	// +optional
	Phase SessionMessagePhase `json:"phase,omitempty"`

	// Message provides human-readable status or error details for this message.
	// +optional
	Message string `json:"message,omitempty"`

	// Text holds the natural-language content generated by the model for an assistant message.
	// +optional
	Text string `json:"text,omitempty"`

	// ToolCalls holds the ordered shell commands requested by an assistant message.
	// +optional
	ToolCalls []SessionToolCall `json:"toolCalls,omitempty"`

	// ToolResults holds the ordered command outputs produced for a tool message.
	// +optional
	ToolResults []SessionToolResult `json:"toolResults,omitempty"`

	// ModelDurationMilliseconds is the wall-clock latency of the model generation call that produced an assistant message.
	// +optional
	ModelDurationMilliseconds int64 `json:"modelDurationMilliseconds,omitempty"`

	// Tokens records token usage for the model call that produced an assistant message.
	// +optional
	Tokens *TaskTokens `json:"tokens,omitempty"`

	// ActiveToolExecution records the currently running asynchronous sandbox command for a tool message.
	// Cleared once all tool calls in the message have finished.
	// +optional
	ActiveToolExecution *SessionToolExecution `json:"activeToolExecution,omitempty"`

	// StartedAt is the time when processing of this message started.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// FinishedAt is the time when processing of this message finished.
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=smsg
// +kubebuilder:printcolumn:name="Session",type=string,JSONPath=`.spec.sessionName`
// +kubebuilder:printcolumn:name="Seq",type=integer,JSONPath=`.spec.sequence`
// +kubebuilder:printcolumn:name="Turn",type=integer,JSONPath=`.spec.turn`
// +kubebuilder:printcolumn:name="Role",type=string,JSONPath=`.spec.role`
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// SessionMessage is the Schema for the sessionmessages API.
// Each SessionMessage represents a conversation entry owned by a Session.
type SessionMessage struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   SessionMessageSpec   `json:"spec,omitempty"`
	Status SessionMessageStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// SessionMessageList contains a list of SessionMessage.
type SessionMessageList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []SessionMessage `json:"items"`
}

func init() {
	SchemeBuilder.Register(&SessionMessage{}, &SessionMessageList{})
}
