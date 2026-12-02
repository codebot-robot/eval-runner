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
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
)

func TestModelPortalRecordReplayMissFallthroughAndNoSelfFeed(t *testing.T) {
	const realUpstreamKey = "real-secret-gemini-api-key-do-not-leak"

	var upstreamCalls atomic.Int64
	var lastReceivedAPIKey atomic.Value
	var lastReceivedSpoofHeader atomic.Value

	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		lastReceivedAPIKey.Store(request.Header.Get("x-goog-api-key"))
		lastReceivedSpoofHeader.Store(request.Header.Get("X-Eval-Runner-Run"))

		body, _ := io.ReadAll(request.Body)
		writer.Header().Set("Content-Type", "application/json")
		writer.Header().Set("X-Request-Id", "550e8400-e29b-41d4-a716-446655449999")

		if strings.Contains(string(body), "diverged-output") {
			_, _ = writer.Write([]byte(`{
				"candidates": [{"content": {"role": "model", "parts": [{"text": "live fallback answer"}]}, "finishReason": "STOP"}],
				"usageMetadata": {"promptTokenCount": 50, "candidatesTokenCount": 15, "totalTokenCount": 65}
			}`))
			return
		}

		// Echo back the UUID from the request so placeholder normalization and restoration are verified.
		uuid := "11111111-2222-3333-4444-555555555555"
		if strings.Contains(string(body), "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee") {
			uuid = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
		}
		_, _ = writer.Write([]byte(`{
			"candidates": [{"content": {"role": "model", "parts": [{"text": "inspecting ` + uuid + `"}]}, "finishReason": "STOP"}],
			"usageMetadata": {"promptTokenCount": 100, "candidatesTokenCount": 25, "totalTokenCount": 125}
		}`))
	}))
	defer upstream.Close()

	var logsMu sync.Mutex
	var events []LogEvent
	portal := NewModelPortal(ModelPortalOptions{
		Logger: func(event LogEvent) {
			logsMu.Lock()
			events = append(events, event)
			logsMu.Unlock()
		},
	})
	portalServer := httptest.NewServer(portal)
	defer portalServer.Close()

	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	recordStore := NewStore(normalizer)

	recordToken, err := portal.RegisterSession(PortalSession{
		RunID:          "base-abc1234",
		TaskID:         "task-1",
		SampleID:       "sample-1",
		Model:          "google/gemini-2.5-flash",
		Mode:           ModeRecord,
		UpstreamURL:    upstream.URL,
		UpstreamHeader: "x-goog-api-key",
		UpstreamAPIKey: realUpstreamKey,
		RecordStore:    recordStore,
	})
	if err != nil {
		t.Fatalf("RegisterSession(record): %v", err)
	}

	// Step 1: Live baseline Run sends request through portal (service portal injected recordToken).
	baseReqBody := `{"contents":[{"role":"user","parts":[{"text":"debug pod 11111111-2222-3333-4444-555555555555"}]}]}`
	httpReq, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(baseReqBody))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("x-goog-api-key", recordToken)
	httpReq.Header.Set("X-Eval-Runner-Run", "spoofed-run-id")

	resp, err := http.DefaultClient.Do(httpReq)
	if err != nil {
		t.Fatalf("record request failed: %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("record status = %d, want 200; body=%s", resp.StatusCode, string(respBody))
	}
	if !strings.Contains(string(respBody), "inspecting 11111111-2222-3333-4444-555555555555") {
		t.Fatalf("unexpected record response body: %s", string(respBody))
	}
	if gotKey, _ := lastReceivedAPIKey.Load().(string); gotKey != realUpstreamKey {
		t.Fatalf("upstream received API key %q, want %q", gotKey, realUpstreamKey)
	}
	if gotSpoof, _ := lastReceivedSpoofHeader.Load().(string); gotSpoof != "" {
		t.Fatalf("expected X-Eval-Runner-Run header to be stripped before upstream, got %q", gotSpoof)
	}

	recordMetrics, ok := portal.Metrics().Snapshot("base-abc1234")
	if !ok {
		t.Fatalf("expected metrics for base-abc1234")
	}
	if recordMetrics.Recorded != 1 || recordMetrics.LiveTokens.InputTokens != 100 || recordMetrics.LiveTokens.OutputTokens != 25 {
		t.Fatalf("unexpected record metrics: %+v", recordMetrics)
	}

	// Step 2: Export recording and import into a fresh replay store.
	recording := recordStore.Export()
	replayStore := NewStore(normalizer)
	if err := replayStore.Import(recording); err != nil {
		t.Fatalf("Import: %v", err)
	}

	replayToken, err := portal.RegisterSession(PortalSession{
		RunID:          "pr-42-replay",
		TaskID:         "task-1",
		SampleID:       "sample-1",
		Model:          "google/gemini-2.5-flash",
		Mode:           ModeReplay,
		UpstreamURL:    upstream.URL,
		UpstreamHeader: "x-goog-api-key",
		UpstreamAPIKey: realUpstreamKey,
		RecordStore:    replayStore, // Must be ignored/cleared in replay mode!
		ReplayStore:    replayStore,
		AllowedRuns:    []string{"base-abc1234"},
		RestrictRuns:   true,
	})
	if err != nil {
		t.Fatalf("RegisterSession(replay): %v", err)
	}

	// Step 3: Exact normalized-key hit with a different UUID -> served from replay without calling upstream.
	callsBeforeHit := upstreamCalls.Load()
	replayHitBody := `{"contents":[{"role":"user","parts":[{"text":"debug pod aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}]}]}`
	hitReq, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(replayHitBody))
	if err != nil {
		t.Fatalf("NewRequest(hit): %v", err)
	}
	hitReq.Header.Set("Content-Type", "application/json")
	hitReq.Header.Set("x-goog-api-key", replayToken)
	hitReq.Header.Set("X-Eval-Runner-Run", "base-abc1234") // Spoof attempt must be ignored!

	hitResp, err := http.DefaultClient.Do(hitReq)
	if err != nil {
		t.Fatalf("replay hit request failed: %v", err)
	}
	hitRespBody, _ := io.ReadAll(hitResp.Body)
	_ = hitResp.Body.Close()

	if hitResp.StatusCode != http.StatusOK {
		t.Fatalf("replay hit status = %d, want 200; body=%s", hitResp.StatusCode, string(hitRespBody))
	}
	if upstreamCalls.Load() != callsBeforeHit {
		t.Fatalf("expected 0 upstream calls on replay hit, got %d", upstreamCalls.Load()-callsBeforeHit)
	}
	if !strings.Contains(string(hitRespBody), "inspecting aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee") {
		t.Fatalf("expected restored UUID in replayed response, got: %s", string(hitRespBody))
	}

	// Step 4: Divergent request misses, logs closest-miss context, falls through to live model, and NEVER records.
	missBody := `{"contents":[{"role":"user","parts":[{"text":"diverged-output pod aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}]}]}`
	for attempt := 0; attempt < 2; attempt++ {
		callsBeforeMiss := upstreamCalls.Load()
		missReq, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(missBody))
		if err != nil {
			t.Fatalf("NewRequest(miss): %v", err)
		}
		missReq.Header.Set("Content-Type", "application/json")
		missReq.Header.Set("x-goog-api-key", replayToken)

		missResp, err := http.DefaultClient.Do(missReq)
		if err != nil {
			t.Fatalf("replay miss request failed: %v", err)
		}
		missRespBody, _ := io.ReadAll(missResp.Body)
		_ = missResp.Body.Close()

		if missResp.StatusCode != http.StatusOK {
			t.Fatalf("attempt %d: miss status = %d, want 200", attempt, missResp.StatusCode)
		}
		if upstreamCalls.Load() != callsBeforeMiss+1 {
			t.Fatalf("attempt %d: expected live fallthrough call on miss (replay must never self-feed cache)", attempt)
		}
		if !strings.Contains(string(missRespBody), "live fallback answer") {
			t.Fatalf("attempt %d: unexpected miss fallback body: %s", attempt, string(missRespBody))
		}
	}

	// Verify store was NOT mutated during replay misses.
	if gotKeys := len(replayStore.Export().Entries); gotKeys != 1 {
		t.Fatalf("expected replayStore to remain unmodified with 1 key, got %d", gotKeys)
	}

	// Verify per-Run hit/miss, token counts, and first-miss closest-match diagnostics.
	replayMetrics, ok := portal.Metrics().Snapshot("pr-42-replay")
	if !ok {
		t.Fatalf("expected metrics for pr-42-replay")
	}
	if replayMetrics.TotalRequests != 3 || replayMetrics.Hits != 1 || replayMetrics.Misses != 2 {
		t.Fatalf("unexpected replay metrics counts: %+v", replayMetrics)
	}
	if replayMetrics.ReplayTokens.InputTokens != 100 || replayMetrics.ReplayTokens.OutputTokens != 25 {
		t.Fatalf("unexpected replay tokens: %+v", replayMetrics.ReplayTokens)
	}
	if replayMetrics.LiveTokens.InputTokens != 100 || replayMetrics.LiveTokens.OutputTokens != 30 {
		t.Fatalf("unexpected live fallback tokens: %+v", replayMetrics.LiveTokens)
	}
	if replayMetrics.FirstMiss == nil || replayMetrics.FirstMiss.ClosestMatch == nil {
		t.Fatalf("expected FirstMiss with ClosestMatch diagnosis, got %+v", replayMetrics.FirstMiss)
	}
	if replayMetrics.FirstMiss.ClosestMatch.FirstDifferencePath == "" {
		t.Fatalf("expected FirstDifferencePath in closest match: %+v", replayMetrics.FirstMiss.ClosestMatch)
	}

	// Verify hit and miss events were logged: by default only the first miss per Run runs ClosestMatch diagnosis.
	logsMu.Lock()
	var sawHit bool
	var missEvents []LogEvent
	for _, event := range events {
		if event.RunID == "pr-42-replay" && event.Event == "hit" {
			sawHit = true
		}
		if event.RunID == "pr-42-replay" && event.Event == "miss" {
			missEvents = append(missEvents, event)
		}
	}
	logsMu.Unlock()
	if !sawHit {
		t.Fatalf("expected logged hit event")
	}
	if len(missEvents) != 2 {
		t.Fatalf("expected 2 logged miss events, got %d", len(missEvents))
	}
	if missEvents[0].Miss == nil || missEvents[0].Miss.ClosestMatch == nil {
		t.Fatalf("expected first miss to include ClosestMatch diagnosis, got %+v", missEvents[0].Miss)
	}
	if missEvents[1].Miss == nil || missEvents[1].Miss.ClosestMatch != nil {
		t.Fatalf("expected second miss to skip O(store) ClosestMatch diagnosis by default, got %+v", missEvents[1].Miss)
	}
}

func TestModelPortalDiagnoseAllMissesOptIn(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		_, _ = writer.Write([]byte(`{
			"candidates": [{"content": {"role": "model", "parts": [{"text": "fallback"}]}, "finishReason": "STOP"}],
			"usageMetadata": {"promptTokenCount": 10, "candidatesTokenCount": 5, "totalTokenCount": 15}
		}`))
	}))
	defer upstream.Close()

	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	store := NewStore(normalizer)
	recordedReq, err := BuildHTTPRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", "", "google/gemini-2.5-flash",
		[]byte(`{"contents":[{"role":"user","parts":[{"text":"recorded prompt"}]}]}`))
	if err != nil {
		t.Fatalf("BuildHTTPRequest: %v", err)
	}
	if _, err := store.Record(recordedReq, Response{
		StatusCode: http.StatusOK,
		RawBody:    json.RawMessage(`{"candidates":[{"content":{"role":"model","parts":[{"text":"ok"}]},"finishReason":"STOP"}]}`),
	}, RecordMetadata{RunID: "base-1"}); err != nil {
		t.Fatalf("Record: %v", err)
	}

	diagnoseAll := true
	var eventsMu sync.Mutex
	var missEvents []LogEvent
	portal := NewModelPortal(ModelPortalOptions{
		DiagnoseAllMisses: &diagnoseAll,
		Logger: func(event LogEvent) {
			if event.Event == "miss" {
				eventsMu.Lock()
				missEvents = append(missEvents, event)
				eventsMu.Unlock()
			}
		},
	})
	portalServer := httptest.NewServer(portal)
	defer portalServer.Close()

	token, err := portal.RegisterSession(PortalSession{
		RunID:          "pr-optin",
		Model:          "google/gemini-2.5-flash",
		Mode:           ModeReplay,
		UpstreamURL:    upstream.URL,
		UpstreamHeader: "x-goog-api-key",
		UpstreamAPIKey: "real-key",
		ReplayStore:    store,
	})
	if err != nil {
		t.Fatalf("RegisterSession: %v", err)
	}

	for attempt := 0; attempt < 2; attempt++ {
		req, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent",
			strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"missed prompt"}]}]}`))
		if err != nil {
			t.Fatalf("NewRequest: %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-goog-api-key", token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("Do: %v", err)
		}
		_ = resp.Body.Close()
	}

	eventsMu.Lock()
	defer eventsMu.Unlock()
	if len(missEvents) != 2 {
		t.Fatalf("expected 2 miss events, got %d", len(missEvents))
	}
	for i, event := range missEvents {
		if event.Miss == nil || event.Miss.ClosestMatch == nil {
			t.Fatalf("miss %d: expected ClosestMatch when DiagnoseAllMisses=true, got %+v", i, event.Miss)
		}
	}
}

func TestModelPortalAuthenticationRejectsUntrustedOrPlaceholderRequests(t *testing.T) {
	var upstreamCalls atomic.Int64
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	portal := NewModelPortal(ModelPortalOptions{})
	portalServer := httptest.NewServer(portal)
	defer portalServer.Close()

	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	token, err := portal.RegisterSession(PortalSession{
		RunID:          "base-1111111",
		Model:          "google/gemini-2.5-flash",
		Mode:           ModeRecord,
		UpstreamURL:    upstream.URL,
		UpstreamHeader: "x-goog-api-key",
		UpstreamAPIKey: "real-key",
		RecordStore:    NewStore(normalizer),
	})
	if err != nil {
		t.Fatalf("RegisterSession: %v", err)
	}

	testCases := []struct {
		name    string
		headers map[string]string
	}{
		{
			name:    "noAuthHeader",
			headers: map[string]string{"X-Eval-Runner-Run": "base-1111111"},
		},
		{
			name: "placeholderCredentialNotReplaced",
			headers: map[string]string{
				"x-goog-api-key":    "placeholder-model-credential",
				"X-Eval-Runner-Run": "base-1111111",
			},
		},
		{
			name: "wrongHeaderForSession",
			headers: map[string]string{
				"Authorization": "Bearer " + token,
			},
		},
		{
			name: "unknownToken",
			headers: map[string]string{
				"x-goog-api-key": "forged-token",
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent", bytes.NewBufferString(`{"contents":[]}`))
			if err != nil {
				t.Fatalf("NewRequest: %v", err)
			}
			for key, value := range testCase.headers {
				req.Header.Set(key, value)
			}
			resp, err := http.DefaultClient.Do(req)
			if err != nil {
				t.Fatalf("Do: %v", err)
			}
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusUnauthorized {
				t.Fatalf("status = %d, want 401", resp.StatusCode)
			}
		})
	}

	if upstreamCalls.Load() != 0 {
		t.Fatalf("expected 0 upstream calls for unauthorized requests, got %d", upstreamCalls.Load())
	}

	// Unregistering Run sessions immediately revokes the token.
	portal.UnregisterRunSessions("base-1111111")
	req, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent", bytes.NewBufferString(`{"contents":[]}`))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("x-goog-api-key", token)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("expected 401 after UnregisterRunSessions, got %d", resp.StatusCode)
	}
}

func TestModelPortalRecordPreservesInvalidUpstreamResponseWithoutRecording(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusTooManyRequests)
		_, _ = writer.Write([]byte(`{"error":{"code":429,"message":"rate limited"}}`))
	}))
	defer upstream.Close()

	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	recordStore := NewStore(normalizer)
	portal := NewModelPortal(ModelPortalOptions{})
	portalServer := httptest.NewServer(portal)
	defer portalServer.Close()

	token, err := portal.RegisterSession(PortalSession{
		RunID:          "base-err",
		Model:          "openai/gpt-4.1",
		Mode:           ModeRecord,
		UpstreamURL:    upstream.URL,
		UpstreamHeader: "Authorization",
		UpstreamPrefix: "Bearer ",
		UpstreamAPIKey: "sk-real",
		RecordStore:    recordStore,
	})
	if err != nil {
		t.Fatalf("RegisterSession: %v", err)
	}

	req, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1/chat/completions", strings.NewReader(`{"model":"gpt-4.1","messages":[{"role":"user","content":"hi"}]}`))
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()

	if resp.StatusCode != http.StatusTooManyRequests {
		t.Fatalf("status = %d, want 429", resp.StatusCode)
	}
	if !strings.Contains(string(body), "rate limited") {
		t.Fatalf("expected untouched upstream error body, got %s", string(body))
	}
	if gotKeys := len(recordStore.Export().Entries); gotKeys != 0 {
		t.Fatalf("expected invalid 429 response not to be recorded, got %d keys", gotKeys)
	}
	metrics, ok := portal.Metrics().Snapshot("base-err")
	if !ok || metrics.RecordRejected != 1 || metrics.Recorded != 0 {
		t.Fatalf("unexpected record rejection metrics: %+v", metrics)
	}
}

func TestExtractTokenUsageFromRawBody(t *testing.T) {
	testCases := []struct {
		name      string
		body      string
		wantInput int
		wantOut   int
		wantTotal int
	}{
		{
			name:      "gemini",
			body:      `{"usageMetadata":{"promptTokenCount":40,"candidatesTokenCount":12,"totalTokenCount":52}}`,
			wantInput: 40, wantOut: 12, wantTotal: 52,
		},
		{
			name:      "openai",
			body:      `{"usage":{"prompt_tokens":30,"completion_tokens":10,"total_tokens":40}}`,
			wantInput: 30, wantOut: 10, wantTotal: 40,
		},
		{
			name:      "anthropic",
			body:      `{"usage":{"input_tokens":18,"output_tokens":7}}`,
			wantInput: 18, wantOut: 7, wantTotal: 25,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			got := ExtractTokenUsageFromRawBody([]byte(testCase.body))
			if got.InputTokens != testCase.wantInput || got.OutputTokens != testCase.wantOut || got.TotalTokens != testCase.wantTotal {
				t.Fatalf("got %+v, want input=%d output=%d total=%d", got, testCase.wantInput, testCase.wantOut, testCase.wantTotal)
			}
		})
	}
}

func TestBuildHTTPRequestStripsSecretQueryParams(t *testing.T) {
	req1, err := BuildHTTPRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", "key=secret-a&alt=json", "", []byte(`{"contents":[{"parts":[{"text":"hello"}]}]}`))
	if err != nil {
		t.Fatalf("BuildHTTPRequest(1): %v", err)
	}
	req2, err := BuildHTTPRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", "key=secret-b&alt=json", "", []byte(`{"contents":[{"parts":[{"text":"hello"}]}]}`))
	if err != nil {
		t.Fatalf("BuildHTTPRequest(2): %v", err)
	}

	raw1, _ := json.Marshal(req1)
	if strings.Contains(string(raw1), "secret-a") {
		t.Fatalf("expected API key query param stripped from replay.Request: %s", string(raw1))
	}

	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer: %v", err)
	}
	_, key1, _, err := normalizer.NormalizeRequest(req1)
	if err != nil {
		t.Fatalf("NormalizeRequest(1): %v", err)
	}
	_, key2, _, err := normalizer.NormalizeRequest(req2)
	if err != nil {
		t.Fatalf("NormalizeRequest(2): %v", err)
	}
	if key1 != key2 {
		t.Fatalf("expected identical keys when only secret query param differs: %q != %q", key1, key2)
	}
}
