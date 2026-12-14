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

package modelcache

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/go-logr/logr/funcr"
)

type fakeModel struct {
	calls int
	fn    func(ctx context.Context, request agent.Request) (*agent.Response, error)
}

func (model *fakeModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	model.calls++
	return model.fn(ctx, request)
}

type failingStore struct {
	getErr error
	putErr error
}

func (store *failingStore) Get(_ context.Context, _ string) ([]byte, bool, error) {
	return nil, false, store.getErr
}

func (store *failingStore) Put(_ context.Context, _ string, _ []byte) error {
	return store.putErr
}

func TestParseMode(t *testing.T) {
	tests := []struct {
		input   string
		want    Mode
		wantErr bool
	}{
		{input: "", want: ModeOff},
		{input: "off", want: ModeOff},
		{input: " OFF ", want: ModeOff},
		{input: "record", want: ModeRecord},
		{input: "ReCoRd", want: ModeRecord},
		{input: "replay", want: ModeReplay},
		{input: "invalid", wantErr: true},
	}
	for _, tc := range tests {
		got, err := ParseMode(tc.input)
		if tc.wantErr {
			if err == nil {
				t.Errorf("ParseMode(%q) error = nil, want error", tc.input)
			}
			continue
		}
		if err != nil {
			t.Errorf("ParseMode(%q) unexpected error: %v", tc.input, err)
		}
		if got != tc.want {
			t.Errorf("ParseMode(%q) = %q, want %q", tc.input, got, tc.want)
		}

		var unmarshaled Mode
		if err := unmarshaled.UnmarshalText([]byte(tc.input)); err != nil {
			t.Errorf("UnmarshalText(%q) unexpected error: %v", tc.input, err)
		} else if unmarshaled != tc.want {
			t.Errorf("UnmarshalText(%q) = %q, want %q", tc.input, unmarshaled, tc.want)
		}
		marshaled, err := unmarshaled.MarshalText()
		if err != nil {
			t.Errorf("MarshalText(%q) unexpected error: %v", unmarshaled, err)
		} else if string(marshaled) != string(tc.want) {
			t.Errorf("MarshalText(%q) = %q, want %q", unmarshaled, string(marshaled), tc.want)
		}
	}

	var empty Mode
	if marshaled, err := empty.MarshalText(); err != nil || string(marshaled) != string(ModeOff) {
		t.Errorf("empty Mode.MarshalText() = (%q, %v), want (%q, nil)", string(marshaled), err, ModeOff)
	}
	var bad Mode
	if err := bad.UnmarshalText([]byte("invalid")); err == nil {
		t.Errorf("UnmarshalText(invalid) = nil, want error")
	}
}

func TestStore_Backends(t *testing.T) {
	ctx := t.Context()

	t.Run("MemoryStore", func(t *testing.T) {
		store := NewMemoryStore()
		if _, ok, err := store.Get(ctx, "gemini/abc.json"); err != nil || ok {
			t.Fatalf("empty Get = (%v, %v), want (false, nil)", ok, err)
		}
		payload := []byte(`{"text":"hello"}`)
		if err := store.Put(ctx, "gemini/abc.json", payload); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
		// Mutate input slice to verify defensive copy.
		payload[0] = 'X'

		got, ok, err := store.Get(ctx, "gemini/abc.json")
		if err != nil || !ok {
			t.Fatalf("Get = (%v, %v), want (true, nil)", ok, err)
		}
		if string(got) != `{"text":"hello"}` {
			t.Fatalf("Get payload = %q, want %q", string(got), `{"text":"hello"}`)
		}
		if store.Len() != 1 {
			t.Fatalf("Len() = %d, want 1", store.Len())
		}
	})

	t.Run("DirStore", func(t *testing.T) {
		store := NewDirStore(t.TempDir())
		if _, ok, err := store.Get(ctx, "gemini-2.5/abc.json"); err != nil || ok {
			t.Fatalf("empty Get = (%v, %v), want (false, nil)", ok, err)
		}
		if err := store.Put(ctx, "gemini-2.5/abc.json", []byte(`{"text":"disk"}`)); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
		got, ok, err := store.Get(ctx, "gemini-2.5/abc.json")
		if err != nil || !ok {
			t.Fatalf("Get = (%v, %v), want (true, nil)", ok, err)
		}
		if string(got) != `{"text":"disk"}` {
			t.Fatalf("Get payload = %q, want %q", string(got), `{"text":"disk"}`)
		}
		if _, _, err := store.Get(ctx, "../escape.json"); err == nil {
			t.Fatalf("expected error for traversal key")
		}
	})

	t.Run("ReloadableArtifactSinkStore", func(t *testing.T) {
		sinkA := artifacts.NewInMemorySink()
		sinkB := artifacts.NewInMemorySink()
		reloadable := artifacts.NewReloadableSink(sinkA)
		store := NewArtifactSinkStore(reloadable)

		if err := store.Put(ctx, "model/key1.json", []byte(`{"v":1}`)); err != nil {
			t.Fatalf("Put sinkA failed: %v", err)
		}
		got, ok, err := store.Get(ctx, "model/key1.json")
		if err != nil || !ok || string(got) != `{"v":1}` {
			t.Fatalf("Get sinkA = (%q, %v, %v), want ({v:1}, true, nil)", string(got), ok, err)
		}

		reloadable.Swap(sinkB)
		if _, ok, err := store.Get(ctx, "model/key1.json"); err != nil || ok {
			t.Fatalf("Get after swap to empty sinkB = (%v, %v), want (false, nil)", ok, err)
		}
	})
}

func TestWrapModel_Off(t *testing.T) {
	store := NewMemoryStore()
	upstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{Text: "live"}, nil
		},
	}

	wrapped := WrapModel(upstream, ModelOptions{
		Mode:  ModeOff,
		Model: "google/gemini-2.5-flash",
		Store: store,
	})
	if wrapped != upstream {
		t.Fatalf("WrapModel in ModeOff should return base model directly")
	}

	resp, err := wrapped.Generate(t.Context(), agent.Request{
		Messages: []agent.Message{{Role: agent.RoleUser, Text: "hi"}},
	})
	if err != nil || resp.Text != "live" {
		t.Fatalf("Generate = (%+v, %v), want live", resp, err)
	}
	if upstream.calls != 1 {
		t.Fatalf("upstream calls = %d, want 1", upstream.calls)
	}
	if store.Len() != 0 {
		t.Fatalf("store.Len() = %d, want 0 in ModeOff", store.Len())
	}
}

func TestWrapModel_RecordAndReplayWithPlaceholderRestoration(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()

	recordUUID := "550e8400-e29b-41d4-a716-446655440000"
	recordHexID := "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
	replayUUID := "11111111-2222-3333-4444-555555555555"
	replayHexID := "f0e1d2c3b4a5968778695a4b3c2d1e0f"

	recordUpstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{
				Text: "Inspecting pod " + recordUUID + " on node " + recordHexID,
				ToolCalls: []agent.ToolCall{
					{
						ID:      "call_1",
						Command: "kubectl describe pod pod-" + recordUUID + " --label=" + recordHexID,
						Opaque:  "sig-turn-2",
					},
				},
				InputTokens:     120,
				OutputTokens:    85,
				ReasoningTokens: 40,
				CacheReadTokens: 60,
			}, nil
		},
	}

	recorder := WrapModel(recordUpstream, ModelOptions{
		Mode:  ModeRecord,
		Model: "google/gemini-2.5-flash",
		Store: store,
	})

	recordReq := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Check failing pods."},
			{Role: agent.RoleAssistant, ToolCalls: []agent.ToolCall{{ID: "call_0", Command: "kubectl get pods"}}},
			{Role: agent.RoleTool, ToolResults: []agent.ToolResult{{
				ID:                   "call_0",
				Command:              "kubectl get pods",
				Output:               "pod-" + recordUUID + " CrashLoopBackOff node-" + recordHexID,
				ExitCode:             0,
				DurationMilliseconds: 150,
			}}},
		},
	}

	recordedResp, err := recorder.Generate(ctx, recordReq)
	if err != nil {
		t.Fatalf("record Generate failed: %v", err)
	}
	if recordUpstream.calls != 1 {
		t.Fatalf("record upstream calls = %d, want 1", recordUpstream.calls)
	}
	if recordedResp.Text != "Inspecting pod "+recordUUID+" on node "+recordHexID {
		t.Fatalf("record response text = %q", recordedResp.Text)
	}
	if store.Len() != 1 {
		t.Fatalf("store.Len() = %d, want 1", store.Len())
	}

	// Verify stored entry uses normalized placeholders rather than raw volatile IDs.
	for key, raw := range store.entries {
		if !strings.HasPrefix(key, "google_gemini-2.5-flash/") || !strings.HasSuffix(key, ".json") {
			t.Errorf("unexpected cache key format %q", key)
		}
		if strings.Contains(string(raw), recordUUID) || strings.Contains(string(raw), recordHexID) {
			t.Errorf("cached entry leaked raw volatile IDs: %s", string(raw))
		}
		if !strings.Contains(string(raw), "{{REPLAY:uuid:1}}") || !strings.Contains(string(raw), "{{REPLAY:hex_id:1}}") {
			t.Errorf("cached entry missing normalized placeholders: %s", string(raw))
		}
	}

	// Replay with fresh volatile IDs and different tool duration jitter.
	replayUpstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			t.Fatalf("unexpected upstream call on cache hit")
			return nil, nil
		},
	}

	replayer := WrapModel(replayUpstream, ModelOptions{
		Mode:  ModeReplay,
		Model: "google/gemini-2.5-flash",
		Store: store,
	})

	replayReq := agent.Request{
		SystemInstruction: "You are a cluster debugger.",
		Messages: []agent.Message{
			{Role: agent.RoleUser, Text: "Check failing pods."},
			{Role: agent.RoleAssistant, ToolCalls: []agent.ToolCall{{ID: "call_0", Command: "kubectl get pods"}}},
			{Role: agent.RoleTool, ToolResults: []agent.ToolResult{{
				ID:                   "call_0",
				Command:              "kubectl get pods",
				Output:               "pod-" + replayUUID + " CrashLoopBackOff node-" + replayHexID,
				ExitCode:             0,
				DurationMilliseconds: 9999,
			}}},
		},
	}

	replayedResp, err := replayer.Generate(ctx, replayReq)
	if err != nil {
		t.Fatalf("replay Generate failed: %v", err)
	}
	if replayUpstream.calls != 0 {
		t.Fatalf("replay upstream calls = %d, want 0", replayUpstream.calls)
	}
	wantText := "Inspecting pod " + replayUUID + " on node " + replayHexID
	if replayedResp.Text != wantText {
		t.Errorf("replayed text = %q, want %q", replayedResp.Text, wantText)
	}
	wantCmd := "kubectl describe pod pod-" + replayUUID + " --label=" + replayHexID
	if len(replayedResp.ToolCalls) != 1 || replayedResp.ToolCalls[0].Command != wantCmd {
		t.Errorf("replayed toolCalls = %+v, want command %q", replayedResp.ToolCalls, wantCmd)
	}
	if replayedResp.ToolCalls[0].Opaque != "sig-turn-2" {
		t.Errorf("replayed opaque = %q, want sig-turn-2", replayedResp.ToolCalls[0].Opaque)
	}
	if replayedResp.InputTokens != 120 || replayedResp.OutputTokens != 85 ||
		replayedResp.ReasoningTokens != 40 || replayedResp.CacheReadTokens != 60 {
		t.Errorf("replayed tokens = (%d, %d, %d, %d), want (120, 85, 40, 60)",
			replayedResp.InputTokens, replayedResp.OutputTokens, replayedResp.ReasoningTokens, replayedResp.CacheReadTokens)
	}
}

func TestWrapModel_ReplayMissFallthroughWithoutWriteBack(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()
	upstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{Text: "from-upstream"}, nil
		},
	}

	replayer := WrapModel(upstream, ModelOptions{
		Mode:  ModeReplay,
		Model: "google/gemini-2.5-flash",
		Store: store,
	})

	req := agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "uncached prompt"}}}
	for i := 1; i <= 2; i++ {
		resp, err := replayer.Generate(ctx, req)
		if err != nil {
			t.Fatalf("call %d unexpected error: %v", i, err)
		}
		if resp.Text != "from-upstream" {
			t.Fatalf("call %d text = %q, want from-upstream", i, resp.Text)
		}
		if store.Len() != 0 {
			t.Fatalf("call %d store.Len() = %d, want 0 (replay miss must not write back)", i, store.Len())
		}
	}
	if upstream.calls != 2 {
		t.Fatalf("upstream calls = %d, want 2", upstream.calls)
	}
}

func TestWrapModel_UpstreamErrorsPassThroughUnchanged(t *testing.T) {
	ctx := t.Context()
	sentinel := errors.New("upstream 503 service unavailable")

	for _, mode := range []Mode{ModeRecord, ModeReplay} {
		t.Run(string(mode), func(t *testing.T) {
			store := NewMemoryStore()
			upstream := &fakeModel{
				fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
					return nil, sentinel
				},
			}
			wrapped := WrapModel(upstream, ModelOptions{
				Mode:  mode,
				Model: "google/gemini-2.5-flash",
				Store: store,
			})
			resp, err := wrapped.Generate(ctx, agent.Request{
				Messages: []agent.Message{{Role: agent.RoleUser, Text: "hello"}},
			})
			if !errors.Is(err, sentinel) {
				t.Fatalf("err = %v, want %v", err, sentinel)
			}
			if resp != nil {
				t.Fatalf("resp = %+v, want nil", resp)
			}
			if store.Len() != 0 {
				t.Fatalf("store.Len() = %d, want 0 after upstream error", store.Len())
			}
		})
	}
}

func TestWrapModel_UnboundPlaceholderFallsThrough(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()

	// Record a response that introduces a fresh UUID not present in the request.
	recorder := WrapModel(&fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{Text: "created 99999999-8888-7777-6666-555555555555"}, nil
		},
	}, ModelOptions{
		Mode:  ModeRecord,
		Model: "google/gemini-2.5-flash",
		Store: store,
	})

	req := agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "create resource"}}}
	if _, err := recorder.Generate(ctx, req); err != nil {
		t.Fatalf("record Generate failed: %v", err)
	}
	if store.Len() != 1 {
		t.Fatalf("store.Len() = %d, want 1", store.Len())
	}

	// On replay, {{uuid_1}} is unbound in request -> must fall through to upstream.
	replayUpstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{Text: "live-fallback"}, nil
		},
	}
	replayer := WrapModel(replayUpstream, ModelOptions{
		Mode:  ModeReplay,
		Model: "google/gemini-2.5-flash",
		Store: store,
	})

	resp, err := replayer.Generate(ctx, req)
	if err != nil {
		t.Fatalf("replay Generate failed: %v", err)
	}
	if resp.Text != "live-fallback" || replayUpstream.calls != 1 {
		t.Fatalf("got (%q, calls=%d), want (live-fallback, calls=1)", resp.Text, replayUpstream.calls)
	}
}

func TestWrapModel_StoreErrorsDoNotBreakCalls(t *testing.T) {
	ctx := t.Context()
	upstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{Text: "ok"}, nil
		},
	}
	req := agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "ping"}}}

	recorder := WrapModel(upstream, ModelOptions{
		Mode:  ModeRecord,
		Model: "google/gemini-2.5-flash",
		Store: &failingStore{putErr: errors.New("disk full")},
	})
	resp, err := recorder.Generate(ctx, req)
	if err != nil || resp.Text != "ok" {
		t.Fatalf("record with failing Put = (%+v, %v), want (ok, nil)", resp, err)
	}

	replayer := WrapModel(upstream, ModelOptions{
		Mode:  ModeReplay,
		Model: "google/gemini-2.5-flash",
		Store: &failingStore{getErr: errors.New("gcs timeout")},
	})
	resp, err = replayer.Generate(ctx, req)
	if err != nil || resp.Text != "ok" {
		t.Fatalf("replay with failing Get = (%+v, %v), want (ok, nil)", resp, err)
	}
	if upstream.calls != 2 {
		t.Fatalf("upstream calls = %d, want 2", upstream.calls)
	}
}

func TestWrapModel_StructuredInfoLogs(t *testing.T) {
	ctx := t.Context()
	store := NewMemoryStore()

	var logMu sync.Mutex
	var logLines []string
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	upstream := &fakeModel{
		fn: func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			return &agent.Response{Text: "answer"}, nil
		},
	}

	recorder := WrapModel(upstream, ModelOptions{
		Mode:    ModeRecord,
		Model:   "google/gemini-2.5-flash",
		RunName: "run-record-log",
		Store:   store,
		Logger:  logger,
	})
	if _, err := recorder.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "hello"}}}); err != nil {
		t.Fatalf("record Generate: %v", err)
	}

	replayer := WrapModel(upstream, ModelOptions{
		Mode:    ModeReplay,
		Model:   "google/gemini-2.5-flash",
		RunName: "run-replay-log",
		Store:   store,
		Logger:  logger,
	})
	if _, err := replayer.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "hello"}}}); err != nil {
		t.Fatalf("replay hit Generate: %v", err)
	}
	if _, err := replayer.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "uncached"}}}); err != nil {
		t.Fatalf("replay miss Generate: %v", err)
	}

	logMu.Lock()
	lines := append([]string(nil), logLines...)
	logMu.Unlock()
	if len(lines) != 3 {
		t.Fatalf("expected 3 log lines (record, hit, miss), got %d:\n%s", len(lines), strings.Join(lines, "\n"))
	}

	assertLine := func(line string, event string, mode string, runName string) {
		t.Helper()
		for _, want := range []string{
			`"msg"="modelcache: ` + event + `"`,
			`"source"="model"`,
			`"mode"="` + mode + `"`,
			`"model"="google/gemini-2.5-flash"`,
			`"key"="`,
			`"runName"="` + runName + `"`,
		} {
			if !strings.Contains(line, want) {
				t.Errorf("log line missing %q:\n%s", want, line)
			}
		}
	}
	assertLine(lines[0], "record", "record", "run-record-log")
	assertLine(lines[1], "hit", "replay", "run-replay-log")
	assertLine(lines[2], "miss", "replay", "run-replay-log")
}
