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
	"encoding/json"
	"reflect"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

var (
	_ client.Object  = (*Session)(nil)
	_ client.Object  = (*SessionMessage)(nil)
	_ runtime.Object = (*SessionList)(nil)
	_ runtime.Object = (*SessionMessageList)(nil)
)

func TestSessionPhaseIsTerminal(t *testing.T) {
	testCases := []struct {
		phase    SessionPhase
		terminal bool
	}{
		{phase: "", terminal: false},
		{phase: SessionPhasePending, terminal: false},
		{phase: SessionPhaseRunning, terminal: false},
		{phase: SessionPhaseSucceeded, terminal: true},
		{phase: SessionPhaseFailed, terminal: true},
		{phase: SessionPhaseCanceled, terminal: true},
	}

	for _, testCase := range testCases {
		if got := testCase.phase.IsTerminal(); got != testCase.terminal {
			t.Errorf("SessionPhase(%q).IsTerminal() = %v, want %v", testCase.phase, got, testCase.terminal)
		}
	}
}

func TestSessionMessagePhaseIsTerminal(t *testing.T) {
	testCases := []struct {
		phase    SessionMessagePhase
		terminal bool
	}{
		{phase: "", terminal: false},
		{phase: SessionMessagePhasePending, terminal: false},
		{phase: SessionMessagePhaseRunning, terminal: false},
		{phase: SessionMessagePhaseCompleted, terminal: true},
		{phase: SessionMessagePhaseFailed, terminal: true},
	}

	for _, testCase := range testCases {
		if got := testCase.phase.IsTerminal(); got != testCase.terminal {
			t.Errorf("SessionMessagePhase(%q).IsTerminal() = %v, want %v", testCase.phase, got, testCase.terminal)
		}
	}
}

func TestSessionSpecLabels(t *testing.T) {
	spec := SessionSpec{RunName: "run-123"}
	want := map[string]string{LabelSessionRun: "run-123"}
	if got := spec.Labels(); !reflect.DeepEqual(got, want) {
		t.Errorf("SessionSpec.Labels() = %v, want %v", got, want)
	}

	empty := SessionSpec{}
	if got := empty.Labels(); len(got) != 0 {
		t.Errorf("empty SessionSpec.Labels() = %v, want empty map", got)
	}
}

func TestSessionMessageSpecLabels(t *testing.T) {
	spec := SessionMessageSpec{
		SessionName: "session-1",
		RunName:     "run-123",
	}
	want := map[string]string{
		LabelSession:    "session-1",
		LabelSessionRun: "run-123",
	}
	if got := spec.Labels(); !reflect.DeepEqual(got, want) {
		t.Errorf("SessionMessageSpec.Labels() = %v, want %v", got, want)
	}
}

func TestSessionAndMessageDeepCopy(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC))
	session := &Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-1", Namespace: "eval-runner"},
		Spec: SessionSpec{
			RunName:     "run-1",
			EvalID:      "eval/one",
			Model:       "mockllm/model",
			Instruction: "solve",
			Sandbox:     SessionSandboxReference{Name: "eval-sb", Namespace: "eval-runner-sandbox"},
			Env:         map[string]string{"KEY": "VAL"},
			Deadline:    &now,
		},
		Status: SessionStatus{
			Phase:  SessionPhaseRunning,
			Tokens: &EvalTokens{Input: 10, Output: 5, Total: 15},
		},
	}

	copiedSession := session.DeepCopy()
	copiedSession.Spec.Env["KEY"] = "MUTATED"
	copiedSession.Status.Tokens.Input = 99
	if session.Spec.Env["KEY"] != "VAL" {
		t.Errorf("DeepCopy mutated original Env")
	}
	if session.Status.Tokens.Input != 10 {
		t.Errorf("DeepCopy mutated original Tokens")
	}

	nowMicro := metav1.NewMicroTime(now.Time)
	message := &SessionMessage{
		ObjectMeta: metav1.ObjectMeta{Name: "session-1-0001", Namespace: "eval-runner"},
		Spec: SessionMessageSpec{
			SessionName: "session-1",
			Sequence:    1,
			Turn:        1,
			Role:        SessionMessageRoleAssistant,
		},
		Status: SessionMessageStatus{
			Phase:       SessionMessagePhaseRunning,
			Text:        "assistant response",
			ToolCalls:   []SessionToolCall{{ID: "1", Command: "echo hi"}},
			ToolResults: []SessionToolResult{{ID: "1", Output: "hi", ExitCode: 0}},
			Tokens:      &EvalTokens{Input: 10, Output: 5, Total: 15},
			ActiveToolExecution: &SessionToolExecution{
				CallIndex:   0,
				ExecutionID: "session-1-0002-t00",
				StartedAt:   &nowMicro,
			},
		},
	}

	copiedMessage := message.DeepCopy()
	copiedMessage.Status.ToolCalls[0].Command = "mutated"
	copiedMessage.Status.ToolResults[0].Output = "mutated"
	copiedMessage.Status.Tokens.Output = 42
	copiedMessage.Status.ActiveToolExecution.ExecutionID = "mutated-exec"
	later := metav1.NewMicroTime(now.Add(time.Minute))
	*copiedMessage.Status.ActiveToolExecution.StartedAt = later
	if message.Status.ToolCalls[0].Command != "echo hi" {
		t.Errorf("DeepCopy mutated original Status.ToolCalls")
	}
	if message.Status.ToolResults[0].Output != "hi" {
		t.Errorf("DeepCopy mutated original Status.ToolResults")
	}
	if message.Status.Tokens.Output != 5 {
		t.Errorf("DeepCopy mutated original Status.Tokens")
	}
	if message.Status.ActiveToolExecution.ExecutionID != "session-1-0002-t00" {
		t.Errorf("DeepCopy mutated original ActiveToolExecution.ExecutionID")
	}
	if !message.Status.ActiveToolExecution.StartedAt.Equal(&nowMicro) {
		t.Errorf("DeepCopy mutated original ActiveToolExecution.StartedAt")
	}

	if _, ok := session.DeepCopyObject().(*Session); !ok {
		t.Errorf("Session.DeepCopyObject() did not return *Session")
	}
	if _, ok := message.DeepCopyObject().(*SessionMessage); !ok {
		t.Errorf("SessionMessage.DeepCopyObject() did not return *SessionMessage")
	}
}

func TestSessionAndMessageJSONWireCompatibility(t *testing.T) {
	started := metav1.NewTime(time.Date(2026, 12, 2, 12, 0, 0, 0, time.UTC))
	deadline := metav1.NewTime(time.Date(2026, 12, 2, 12, 30, 0, 0, time.UTC))
	startedMicro := metav1.NewMicroTime(time.Date(2026, 12, 2, 12, 0, 1, 250000000, time.UTC))

	session := &Session{
		TypeMeta:   metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "Session"},
		ObjectMeta: metav1.ObjectMeta{Name: "session-1", Namespace: "eval-runner"},
		Spec: SessionSpec{
			RunName:               "run-1",
			EvalID:                "eval/one",
			EvalAttempt:           2,
			Model:                 "google/gemini-2.5-flash",
			SystemPrompt:          "Be concise.",
			Instruction:           "Solve task.",
			Sandbox:               SessionSandboxReference{Name: "sb-1", Namespace: "eval-runner-sandbox", AuthSecretName: "auth-1"},
			WorkingDir:            "/workspace",
			Env:                   map[string]string{"FOO": "BAR"},
			MaxSteps:              10,
			MaxOutputBytes:        4096,
			CommandTimeoutSeconds: 60,
			Deadline:              &deadline,
		},
		Status: SessionStatus{
			Phase:                     SessionPhaseRunning,
			Outcome:                   SessionOutcomeCompleted,
			Message:                   "active",
			Turns:                     2,
			MessageCount:              4,
			Tokens:                    &EvalTokens{Input: 100, Output: 50, Total: 150, CacheRead: 20},
			ModelDurationMilliseconds: 1200,
			ToolDurationMilliseconds:  300,
			DurationMilliseconds:      1500,
			StartedAt:                 &started,
		},
	}

	sessionJSON, err := json.Marshal(session)
	if err != nil {
		t.Fatalf("json.Marshal(session): %v", err)
	}

	var sessionRaw map[string]any
	if err := json.Unmarshal(sessionJSON, &sessionRaw); err != nil {
		t.Fatalf("json.Unmarshal(sessionJSON): %v", err)
	}
	specRaw := sessionRaw["spec"].(map[string]any)
	if got := specRaw["evalID"]; got != "eval/one" {
		t.Errorf("spec.evalID = %v, want %q", got, "eval/one")
	}
	if got := specRaw["deadline"]; got != "2026-12-02T12:30:00Z" {
		t.Errorf("spec.deadline = %v, want RFC3339 timestamp", got)
	}
	sandboxRaw := specRaw["sandbox"].(map[string]any)
	if got := sandboxRaw["authSecretName"]; got != "auth-1" {
		t.Errorf("spec.sandbox.authSecretName = %v, want %q", got, "auth-1")
	}
	statusRaw := sessionRaw["status"].(map[string]any)
	if got := statusRaw["phase"]; got != "Running" {
		t.Errorf("status.phase = %v, want %q", got, "Running")
	}
	if got := statusRaw["outcome"]; got != "Completed" {
		t.Errorf("status.outcome = %v, want %q", got, "Completed")
	}
	if got := statusRaw["startedAt"]; got != "2026-12-02T12:00:00Z" {
		t.Errorf("status.startedAt = %v, want RFC3339 timestamp", got)
	}

	var roundTrippedSession Session
	if err := json.Unmarshal(sessionJSON, &roundTrippedSession); err != nil {
		t.Fatalf("json.Unmarshal(sessionJSON, &roundTrippedSession): %v", err)
	}
	if !equality.Semantic.DeepEqual(&roundTrippedSession, session) {
		t.Errorf("Session JSON round-trip mismatch:\ngot:  %+v\nwant: %+v", &roundTrippedSession, session)
	}

	message := &SessionMessage{
		TypeMeta:   metav1.TypeMeta{APIVersion: GroupVersion.String(), Kind: "SessionMessage"},
		ObjectMeta: metav1.ObjectMeta{Name: "session-1-0000", Namespace: "eval-runner"},
		Spec: SessionMessageSpec{
			SessionName: "session-1",
			RunName:     "run-1",
			Sequence:    0,
			Turn:        0,
			Role:        SessionMessageRoleUser,
			Text:        "Solve task.",
		},
		Status: SessionMessageStatus{
			Phase:       SessionMessagePhasePending,
			ToolCalls:   []SessionToolCall{{ID: "call-1", Command: "ls"}},
			ToolResults: []SessionToolResult{{ID: "call-1", Command: "ls", Output: "ok", ExitCode: 0}},
			ActiveToolExecution: &SessionToolExecution{
				CallIndex:   0,
				ExecutionID: "session-1-0002-t00",
				StartedAt:   &startedMicro,
			},
			StartedAt: &started,
		},
	}

	messageJSON, err := json.Marshal(message)
	if err != nil {
		t.Fatalf("json.Marshal(message): %v", err)
	}

	var messageRaw map[string]any
	if err := json.Unmarshal(messageJSON, &messageRaw); err != nil {
		t.Fatalf("json.Unmarshal(messageJSON): %v", err)
	}
	msgSpecRaw := messageRaw["spec"].(map[string]any)
	if got, exists := msgSpecRaw["sequence"]; !exists || got != float64(0) {
		t.Errorf("spec.sequence = %v (exists=%v), want 0", got, exists)
	}
	if got := msgSpecRaw["role"]; got != "user" {
		t.Errorf("spec.role = %v, want %q", got, "user")
	}
	msgStatusRaw := messageRaw["status"].(map[string]any)
	if got := msgStatusRaw["phase"]; got != "Pending" {
		t.Errorf("status.phase = %v, want %q", got, "Pending")
	}
	toolResultsRaw := msgStatusRaw["toolResults"].([]any)
	firstResult := toolResultsRaw[0].(map[string]any)
	if got, exists := firstResult["exitCode"]; !exists || got != float64(0) {
		t.Errorf("status.toolResults[0].exitCode = %v (exists=%v), want 0", got, exists)
	}
	activeExecRaw := msgStatusRaw["activeToolExecution"].(map[string]any)
	if got, exists := activeExecRaw["callIndex"]; !exists || got != float64(0) {
		t.Errorf("status.activeToolExecution.callIndex = %v (exists=%v), want 0", got, exists)
	}
	if got := activeExecRaw["executionID"]; got != "session-1-0002-t00" {
		t.Errorf("status.activeToolExecution.executionID = %v, want %q", got, "session-1-0002-t00")
	}
	if got := activeExecRaw["startedAt"]; got != "2026-12-02T12:00:01.250000Z" {
		t.Errorf("status.activeToolExecution.startedAt = %v, want RFC3339 microsecond timestamp", got)
	}

	var roundTrippedMessage SessionMessage
	if err := json.Unmarshal(messageJSON, &roundTrippedMessage); err != nil {
		t.Fatalf("json.Unmarshal(messageJSON, &roundTrippedMessage): %v", err)
	}
	if !equality.Semantic.DeepEqual(&roundTrippedMessage, message) {
		t.Errorf("SessionMessage JSON round-trip mismatch:\ngot:  %+v\nwant: %+v", &roundTrippedMessage, message)
	}
}
