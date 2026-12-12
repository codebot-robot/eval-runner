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
	"testing"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestSessionAndMessageProtoRoundTrip(t *testing.T) {
	now := timestamppb.New(time.Date(2026, 12, 12, 12, 0, 0, 123456000, time.UTC))
	controller := true
	blockOwnerDeletion := true

	session := &Session{
		Metadata: &ObjectMeta{
			Name:              "session-1",
			Namespace:         "eval-runner",
			Uid:               "uid-session-1",
			ResourceVersion:   "42",
			Generation:        1,
			CreationTimestamp: now,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/run-name": "run-1"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/model-cache": "replay"},
			OwnerReferences: []*OwnerReference{
				{
					ApiVersion:         "evalrunner.gke-labs.dev/v1alpha1",
					Kind:               "Run",
					Name:               "run-1",
					Uid:                "uid-run-1",
					Controller:         &controller,
					BlockOwnerDeletion: &blockOwnerDeletion,
				},
			},
			Finalizers: []string{"evalrunner.gke-labs.dev/cleanup"},
		},
		Spec: &SessionSpec{
			RunName:               "run-1",
			EvalId:                "eval/one",
			EvalAttempt:           1,
			Model:                 "google/gemini-2.5-flash",
			SystemPrompt:          "system",
			Instruction:           "solve the task",
			Sandbox:               &SessionSandboxReference{Name: "sb-1", Namespace: "eval-runner-sandbox", AuthSecretName: "sb-auth"},
			WorkingDir:            "/workspace",
			Env:                   map[string]string{"KEY": "VALUE"},
			MaxSteps:              20,
			MaxOutputBytes:        65536,
			CommandTimeoutSeconds: 60,
			Deadline:              now,
		},
		Status: &SessionStatus{
			Phase:   SessionPhase_SESSION_PHASE_SUCCEEDED,
			Outcome: SessionOutcome_SESSION_OUTCOME_COMPLETED,
			Message: "done",
			Conditions: []*Condition{
				{
					Type:               "Ready",
					Status:             "True",
					ObservedGeneration: 1,
					LastTransitionTime: now,
					Reason:             "Completed",
					Message:            "finished",
				},
			},
			Turns:                     2,
			MessageCount:              4,
			Tokens:                    &EvalTokens{Input: 100, Output: 50, Total: 150, Reasoning: 10, CacheRead: 20, CacheWrite: 5},
			ModelDurationMilliseconds: 1200,
			ToolDurationMilliseconds:  300,
			DurationMilliseconds:      1500,
			StartedAt:                 now,
			FinishedAt:                now,
			ObservedAt:                now,
		},
	}

	message := &SessionMessage{
		Metadata: &ObjectMeta{
			Name:            "session-1-0001",
			Namespace:       "eval-runner",
			Uid:             "uid-msg-1",
			ResourceVersion: "43",
			Labels:          map[string]string{"evalrunner.gke-labs.dev/session": "session-1"},
		},
		Spec: &SessionMessageSpec{
			SessionName: "session-1",
			RunName:     "run-1",
			Sequence:    1,
			Turn:        1,
			Role:        SessionMessageRole_SESSION_MESSAGE_ROLE_ASSISTANT,
			Text:        "prompt",
		},
		Status: &SessionMessageStatus{
			Phase:                     SessionMessagePhase_SESSION_MESSAGE_PHASE_COMPLETED,
			Message:                   "",
			Text:                      "running command",
			ToolCalls:                 []*SessionToolCall{{Id: "call-1", Command: "echo hi", Opaque: "sig"}},
			ToolResults:               []*SessionToolResult{{Id: "call-1", Command: "echo hi", Output: "hi", ExitCode: 0, DurationMilliseconds: 15}},
			ModelDurationMilliseconds: 500,
			Tokens:                    &EvalTokens{Input: 10, Output: 5, Total: 15},
			ActiveToolExecution:       &SessionToolExecution{CallIndex: 0, ExecutionId: "session-1-0002-t00", StartedAt: now},
			StartedAt:                 now,
			FinishedAt:                now,
		},
	}

	cases := []struct {
		name       string
		message    proto.Message
		newMessage func() proto.Message
	}{
		{
			name:       "SessionList",
			message:    &SessionList{Metadata: &ListMeta{ResourceVersion: "42"}, Items: []*Session{session}},
			newMessage: func() proto.Message { return &SessionList{} },
		},
		{
			name:       "SessionMessageList",
			message:    &SessionMessageList{Metadata: &ListMeta{ResourceVersion: "43"}, Items: []*SessionMessage{message}},
			newMessage: func() proto.Message { return &SessionMessageList{} },
		},
		{
			name:       "WatchEventSession",
			message:    &WatchEvent{Type: WatchEventType_WATCH_EVENT_TYPE_MODIFIED, Object: &WatchEvent_Session{Session: session}},
			newMessage: func() proto.Message { return &WatchEvent{} },
		},
		{
			name:       "WatchEventSessionMessage",
			message:    &WatchEvent{Type: WatchEventType_WATCH_EVENT_TYPE_ADDED, Object: &WatchEvent_SessionMessage{SessionMessage: message}},
			newMessage: func() proto.Message { return &WatchEvent{} },
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			data, err := proto.Marshal(testCase.message)
			if err != nil {
				t.Fatalf("proto.Marshal(%s): %v", testCase.name, err)
			}
			got := testCase.newMessage()
			if err := proto.Unmarshal(data, got); err != nil {
				t.Fatalf("proto.Unmarshal(%s): %v", testCase.name, err)
			}
			if !proto.Equal(testCase.message, got) {
				t.Errorf("round-trip mismatch for %s: got %v, want %v", testCase.name, got, testCase.message)
			}
		})
	}
}
