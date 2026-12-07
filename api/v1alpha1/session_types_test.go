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
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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
}
