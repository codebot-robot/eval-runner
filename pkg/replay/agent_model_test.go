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

package replay

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/agent"
)

type stubAgentModel struct {
	mu    sync.Mutex
	calls int
	fn    func(ctx context.Context, request agent.Request, callIndex int) (*agent.Response, error)
}

func (model *stubAgentModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	model.mu.Lock()
	callIndex := model.calls
	model.calls++
	model.mu.Unlock()
	return model.fn(ctx, request, callIndex)
}

func (model *stubAgentModel) callCount() int {
	model.mu.Lock()
	defer model.mu.Unlock()
	return model.calls
}

func TestAgentModelRecordReplayCustomRulesAndMissFallthrough(t *testing.T) {
	normalizer, err := NewNormalizer(WithRules(append(DefaultRules(), Rule{
		Name:    "cluster_id",
		Pattern: `eval-cluster-[0-9]{6}`,
	})...))
	if err != nil {
		t.Fatalf("NewNormalizer: %v", err)
	}

	recordStore := NewStore(normalizer)
	metrics := NewMetricsTracker()
	var events []LogEvent
	logger := func(event LogEvent) {
		events = append(events, event)
	}

	liveBaseModel := &stubAgentModel{
		fn: func(_ context.Context, request agent.Request, callIndex int) (*agent.Response, error) {
			if callIndex == 0 {
				return &agent.Response{
					ToolCalls: []agent.ToolCall{{
						ID:      "call-1",
						Command: "kubectl --context eval-cluster-123456 get pods",
					}},
					InputTokens:  120,
					OutputTokens: 30,
				}, nil
			}
			return &agent.Response{
				Text:         "cluster eval-cluster-123456 is healthy",
				InputTokens:  200,
				OutputTokens: 40,
			}, nil
		},
	}

	recordingModel, err := NewAgentModel(liveBaseModel, AgentModelOptions{
		RunID:       "base-deadbee",
		TaskID:      "check-cluster",
		SampleID:    "check-cluster",
		Model:       "google/gemini-2.5-flash",
		Mode:        ModeRecord,
		RecordStore: recordStore,
		Metrics:     metrics,
		Logger:      logger,
	})
	if err != nil {
		t.Fatalf("NewAgentModel(record): %v", err)
	}

	// Turn 1 (record)
	req1 := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Inspect eval-cluster-123456"},
		},
	}
	resp1, err := recordingModel.Generate(t.Context(), req1)
	if err != nil {
		t.Fatalf("record Generate(1): %v", err)
	}
	if len(resp1.ToolCalls) != 1 || resp1.ToolCalls[0].Command != "kubectl --context eval-cluster-123456 get pods" {
		t.Fatalf("unexpected record turn 1 response: %+v", resp1)
	}

	// Turn 2 (record) — tool result includes volatile DurationMilliseconds.
	req2 := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Inspect eval-cluster-123456"},
			{Role: agent.RoleAssistant, ToolCalls: resp1.ToolCalls},
			{Role: agent.RoleTool, ToolResults: []agent.ToolResult{{
				ID:                   "call-1",
				Command:              resp1.ToolCalls[0].Command,
				Output:               "pod-a Running",
				ExitCode:             0,
				DurationMilliseconds: 412,
			}}},
		},
	}
	resp2, err := recordingModel.Generate(t.Context(), req2)
	if err != nil {
		t.Fatalf("record Generate(2): %v", err)
	}
	if resp2.Text != "cluster eval-cluster-123456 is healthy" {
		t.Fatalf("unexpected record turn 2 response: %+v", resp2)
	}

	// Import recorded trajectory into replay store.
	replayStore := NewStore(normalizer)
	if err := replayStore.Import(recordStore.Export()); err != nil {
		t.Fatalf("Import: %v", err)
	}

	liveReplayFallback := &stubAgentModel{
		fn: func(_ context.Context, _ agent.Request, _ int) (*agent.Response, error) {
			return &agent.Response{
				Text:         "live fallback detected pod crash",
				InputTokens:  250,
				OutputTokens: 55,
			}, nil
		},
	}

	replayModel, err := NewAgentModel(liveReplayFallback, AgentModelOptions{
		RunID:        "pr-99-replay",
		TaskID:       "check-cluster",
		SampleID:     "check-cluster",
		Model:        "google/gemini-2.5-flash",
		Mode:         ModeReplay,
		RecordStore:  replayStore, // Must be ignored in replay mode!
		ReplayStore:  replayStore,
		AllowedRuns:  []string{"base-deadbee"},
		RestrictRuns: true,
		Metrics:      metrics,
		Logger:       logger,
	})
	if err != nil {
		t.Fatalf("NewAgentModel(replay): %v", err)
	}

	// Replay Turn 1 with a different cluster ID -> exact normalized hit, placeholder restored!
	replayReq1 := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Inspect eval-cluster-999999"},
		},
	}
	replayResp1, err := replayModel.Generate(t.Context(), replayReq1)
	if err != nil {
		t.Fatalf("replay Generate(1): %v", err)
	}
	if liveReplayFallback.callCount() != 0 {
		t.Fatalf("expected 0 live calls on replay hit, got %d", liveReplayFallback.callCount())
	}
	if len(replayResp1.ToolCalls) != 1 || replayResp1.ToolCalls[0].Command != "kubectl --context eval-cluster-999999 get pods" {
		t.Fatalf("expected restored cluster_id in tool command, got %+v", replayResp1.ToolCalls)
	}

	// Replay Turn 2 with different DurationMilliseconds (should still hit!).
	replayReq2Hit := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Inspect eval-cluster-999999"},
			{Role: agent.RoleAssistant, ToolCalls: replayResp1.ToolCalls},
			{Role: agent.RoleTool, ToolResults: []agent.ToolResult{{
				ID:                   "call-1",
				Command:              replayResp1.ToolCalls[0].Command,
				Output:               "pod-a Running",
				ExitCode:             0,
				DurationMilliseconds: 9999,
			}}},
		},
	}
	replayResp2Hit, err := replayModel.Generate(t.Context(), replayReq2Hit)
	if err != nil {
		t.Fatalf("replay Generate(2 hit): %v", err)
	}
	if liveReplayFallback.callCount() != 0 {
		t.Fatalf("expected 0 live calls when only DurationMilliseconds changed, got %d", liveReplayFallback.callCount())
	}
	if replayResp2Hit.Text != "cluster eval-cluster-999999 is healthy" {
		t.Fatalf("expected restored cluster_id in final answer, got %q", replayResp2Hit.Text)
	}

	// Replay Turn 2 with DIVERGENT tool output -> misses, falls through to live model, never records!
	replayReq2Miss := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Inspect eval-cluster-999999"},
			{Role: agent.RoleAssistant, ToolCalls: replayResp1.ToolCalls},
			{Role: agent.RoleTool, ToolResults: []agent.ToolResult{{
				ID:       "call-1",
				Command:  replayResp1.ToolCalls[0].Command,
				Output:   "pod-a CrashLoopBackOff",
				ExitCode: 0,
			}}},
		},
	}
	for attempt := 0; attempt < 2; attempt++ {
		missResp, err := replayModel.Generate(t.Context(), replayReq2Miss)
		if err != nil {
			t.Fatalf("attempt %d: replay Generate(miss): %v", attempt, err)
		}
		if missResp.Text != "live fallback detected pod crash" {
			t.Fatalf("attempt %d: unexpected fallback text %q", attempt, missResp.Text)
		}
	}
	if liveReplayFallback.callCount() != 2 {
		t.Fatalf("expected 2 live fallback calls (replay must never record misses), got %d", liveReplayFallback.callCount())
	}
	if gotKeys := len(replayStore.Export().Entries); gotKeys != 2 {
		t.Fatalf("expected replayStore key count unchanged at 2, got %d", gotKeys)
	}

	// Verify per-Run metrics and closest-miss context.
	replayMetrics, ok := metrics.Snapshot("pr-99-replay")
	if !ok {
		t.Fatalf("expected replay metrics for pr-99-replay")
	}
	if replayMetrics.Hits != 2 || replayMetrics.Misses != 2 || replayMetrics.TotalRequests != 4 {
		t.Fatalf("unexpected replay metrics: %+v", replayMetrics)
	}
	if replayMetrics.ReplayTokens.InputTokens != 320 || replayMetrics.ReplayTokens.OutputTokens != 70 {
		t.Fatalf("unexpected replay token counts: %+v", replayMetrics.ReplayTokens)
	}
	if replayMetrics.LiveTokens.InputTokens != 500 || replayMetrics.LiveTokens.OutputTokens != 110 {
		t.Fatalf("unexpected live token counts: %+v", replayMetrics.LiveTokens)
	}
	if replayMetrics.FirstMiss == nil || replayMetrics.FirstMiss.ClosestMatch == nil {
		t.Fatalf("expected FirstMiss with ClosestMatch, got %+v", replayMetrics.FirstMiss)
	}
	if replayMetrics.FirstMiss.ClosestMatch.FirstDifferencePath == "" {
		t.Fatalf("expected non-empty FirstDifferencePath: %+v", replayMetrics.FirstMiss.ClosestMatch)
	}

	// Verify by default only the first miss per Run runs O(store) DiagnoseMiss.
	var missEvents []LogEvent
	for _, event := range events {
		if event.RunID == "pr-99-replay" && event.Event == "miss" {
			missEvents = append(missEvents, event)
		}
	}
	if len(missEvents) != 2 {
		t.Fatalf("expected 2 logged miss events, got %d", len(missEvents))
	}
	if missEvents[0].Miss == nil || missEvents[0].Miss.ClosestMatch == nil {
		t.Fatalf("expected first miss to include ClosestMatch, got %+v", missEvents[0].Miss)
	}
	if missEvents[1].Miss == nil || missEvents[1].Miss.ClosestMatch != nil {
		t.Fatalf("expected second miss to skip ClosestMatch by default, got %+v", missEvents[1].Miss)
	}
}

func TestAgentModelDiagnoseAllMissesOptIn(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	store := NewStore(normalizer)
	if _, err := store.Record(convertAgentRequest("google/gemini-2.5-flash", agent.Request{
		Messages: []agent.Message{{Role: agent.RoleUser, Text: "recorded prompt"}},
	}), Response{StatusCode: 200, Text: "ok"}, RecordMetadata{RunID: "base-1"}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	diagnoseAll := true
	var missEvents []LogEvent
	replayModel, err := NewAgentModel(&stubAgentModel{
		fn: func(_ context.Context, _ agent.Request, _ int) (*agent.Response, error) {
			return &agent.Response{Text: "fallback"}, nil
		},
	}, AgentModelOptions{
		RunID:             "pr-agent-optin",
		Model:             "google/gemini-2.5-flash",
		Mode:              ModeReplay,
		ReplayStore:       store,
		DiagnoseAllMisses: &diagnoseAll,
		Logger: func(event LogEvent) {
			if event.Event == "miss" {
				missEvents = append(missEvents, event)
			}
		},
	})
	if err != nil {
		t.Fatalf("NewAgentModel: %v", err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		if _, err := replayModel.Generate(t.Context(), agent.Request{
			Messages: []agent.Message{{Role: agent.RoleUser, Text: "missed prompt"}},
		}); err != nil {
			t.Fatalf("attempt %d: Generate: %v", attempt, err)
		}
	}
	if len(missEvents) != 2 {
		t.Fatalf("expected 2 miss events, got %d", len(missEvents))
	}
	for i, event := range missEvents {
		if event.Miss == nil || event.Miss.ClosestMatch == nil {
			t.Fatalf("miss %d: expected ClosestMatch when DiagnoseAllMisses=true, got %+v", i, event.Miss)
		}
	}
}

func TestAgentModelRecordDoesNotAlterErrorsAndRejectsInvalidResponses(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	recordStore := NewStore(normalizer)
	metrics := NewMetricsTracker()
	wantErr := errors.New("upstream timeout")

	inner := &stubAgentModel{
		fn: func(_ context.Context, _ agent.Request, callIndex int) (*agent.Response, error) {
			if callIndex == 0 {
				return nil, wantErr
			}
			// Empty response (no text and no tool calls) is rejected by ValidateResponse,
			// but must still be returned untouched to the live Run!
			return &agent.Response{}, nil
		},
	}

	recordingModel, err := NewAgentModel(inner, AgentModelOptions{
		RunID:       "base-err",
		Model:       "google/gemini-2.5-flash",
		Mode:        ModeRecord,
		RecordStore: recordStore,
		Metrics:     metrics,
	})
	if err != nil {
		t.Fatalf("NewAgentModel: %v", err)
	}

	_, err = recordingModel.Generate(t.Context(), agent.Request{
		Messages: []agent.Message{{Role: agent.RoleUser, Text: "hi"}},
	})
	if !errors.Is(err, wantErr) {
		t.Fatalf("got err %v, want %v", err, wantErr)
	}

	emptyResp, err := recordingModel.Generate(t.Context(), agent.Request{
		Messages: []agent.Message{{Role: agent.RoleUser, Text: "hi"}},
	})
	if err != nil || emptyResp == nil {
		t.Fatalf("expected untouched empty response with nil error, got (%+v, %v)", emptyResp, err)
	}
	if gotKeys := len(recordStore.Export().Entries); gotKeys != 0 {
		t.Fatalf("expected 0 recorded keys for error/empty responses, got %d", gotKeys)
	}
	snapshot, ok := metrics.Snapshot("base-err")
	if !ok || snapshot.RecordRejected != 2 || snapshot.Recorded != 0 {
		t.Fatalf("unexpected rejection metrics: %+v", snapshot)
	}
}
