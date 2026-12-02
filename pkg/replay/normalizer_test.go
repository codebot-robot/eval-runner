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
	"encoding/json"
	"errors"
	"strings"
	"testing"
)

func TestExactNormalizerMatchesOnlyExactRequests(t *testing.T) {
	normalizer := ExactNormalizer()
	if len(normalizer.Rules()) != 0 {
		t.Fatalf("expected 0 rules for ExactNormalizer, got %d", len(normalizer.Rules()))
	}

	firstRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are a helpful assistant.",
		Messages: []Message{
			{Role: "user", Text: "Inspect 550e8400-e29b-41d4-a716-446655440000 at 2026-12-01T10:00:00Z"},
		},
	}
	secondRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are a helpful assistant.",
		Messages: []Message{
			{Role: "user", Text: "Inspect 660e8400-e29b-41d4-a716-446655440001 at 2026-12-01T11:00:00Z"},
		},
	}

	normalizedFirst, firstKey, firstBindings, err := normalizer.NormalizeRequest(firstRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(first) failed: %v", err)
	}
	if firstBindings.Len() != 0 {
		t.Fatalf("expected 0 bindings for exact normalizer, got %d", firstBindings.Len())
	}
	if normalizedFirst.Messages[0].Text != firstRequest.Messages[0].Text {
		t.Fatalf("expected text to stay unchanged, got %q", normalizedFirst.Messages[0].Text)
	}

	_, secondKey, _, err := normalizer.NormalizeRequest(secondRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(second) failed: %v", err)
	}
	if firstKey == secondKey {
		t.Fatalf("expected different keys in exact mode when UUID/timestamp differs, both were %s", firstKey)
	}

	_, repeatKey, _, err := normalizer.NormalizeRequest(firstRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(repeat) failed: %v", err)
	}
	if firstKey != repeatKey {
		t.Fatalf("expected identical key for identical request, got %s vs %s", firstKey, repeatKey)
	}
}

func TestDefaultNormalizerBuiltinRulesAndSafety(t *testing.T) {
	defaultRules := DefaultRules()
	if len(defaultRules) != 2 || defaultRules[0].Name != RuleNameUUID || defaultRules[1].Name != RuleNameLongHexID {
		t.Fatalf("expected DefaultRules to contain only [%s, %s], got %+v", RuleNameUUID, RuleNameLongHexID, defaultRules)
	}

	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer() failed: %v", err)
	}

	runOneRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes cluster.",
		Messages: []Message{
			{
				Role: "user",
				Text: "Check pod 550e8400-e29b-41d4-a716-446655440000 and sibling 660e8400-e29b-41d4-a716-446655440001, commit a1b2c3d4e5f6a1b2c3d4e5f6a1b2c3d4e5f6a1b2, digest sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855.",
			},
			{
				Role: "assistant",
				ToolCalls: []ToolCall{
					{ID: "call_1", Name: "bash", Command: "kubectl get pod 550e8400-e29b-41d4-a716-446655440000"},
				},
			},
			{
				Role: "tool",
				ToolResults: []ToolResult{
					{
						ID:       "call_1",
						Output:   "status=CrashLoopBackOff restarts=3 version=v1.31.2 date=2026-12-01 short=a1b2c3d lastTransitionTime=2026-12-01T15:04:06Z",
						ExitCode: 0,
					},
				},
			},
		},
	}

	runTwoRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes cluster.",
		Messages: []Message{
			{
				Role: "user",
				Text: "Check pod aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee and sibling 11111111-2222-3333-4444-555555555555, commit 9999888877776666555544443333222211110000, digest sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef.",
			},
			{
				Role: "assistant",
				ToolCalls: []ToolCall{
					{ID: "call_1", Name: "bash", Command: "kubectl get pod aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"},
				},
			},
			{
				Role: "tool",
				ToolResults: []ToolResult{
					{
						ID:       "call_1",
						Output:   "status=CrashLoopBackOff restarts=3 version=v1.31.2 date=2026-12-01 short=a1b2c3d lastTransitionTime=2026-12-01T15:04:06Z",
						ExitCode: 0,
					},
				},
			},
		},
	}

	normalizedOne, keyOne, bindingsOne, err := normalizer.NormalizeRequest(runOneRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(runOne) failed: %v", err)
	}
	normalizedTwo, keyTwo, bindingsTwo, err := normalizer.NormalizeRequest(runTwoRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(runTwo) failed: %v", err)
	}

	if keyOne != keyTwo {
		t.Fatalf("expected identical keys across runs with only UUID/long-hex changes:\nkey1=%s\nkey2=%s\nnorm1=%+v\nnorm2=%+v", keyOne, keyTwo, normalizedOne, normalizedTwo)
	}

	// Verify agent-reasoned values (including ISO-8601 timestamps) were NOT normalized.
	toolOutput := normalizedOne.Messages[2].ToolResults[0].Output
	for _, literal := range []string{
		"status=CrashLoopBackOff",
		"restarts=3",
		"version=v1.31.2",
		"date=2026-12-01",
		"short=a1b2c3d",
		"lastTransitionTime=2026-12-01T15:04:06Z",
	} {
		if !strings.Contains(toolOutput, literal) {
			t.Errorf("expected literal %q to remain unnormalized in %q", literal, toolOutput)
		}
	}

	// Verify repeated UUID reused {{REPLAY:uuid:1}}.
	if got := normalizedOne.Messages[1].ToolCalls[0].Command; got != "kubectl get pod {{REPLAY:uuid:1}}" {
		t.Errorf("expected repeated UUID to reuse placeholder 1, got %q", got)
	}

	// Verify bindings map back to each run's respective values.
	if got, ok := bindingsOne.Lookup("{{REPLAY:uuid:1}}"); !ok || got != "550e8400-e29b-41d4-a716-446655440000" {
		t.Errorf("unexpected bindingsOne uuid:1 = (%q, %v)", got, ok)
	}
	if got, ok := bindingsTwo.Lookup("{{REPLAY:uuid:1}}"); !ok || got != "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee" {
		t.Errorf("unexpected bindingsTwo uuid:1 = (%q, %v)", got, ok)
	}
}

func TestDefaultNormalizerPreservesISO8601TimestampsUnlessOptedIn(t *testing.T) {
	defaultNormalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer() failed: %v", err)
	}

	expiredCertRequest := Request{
		Model: "google/gemini-2.5-flash",
		Messages: []Message{
			{Role: "user", Text: "Cert notAfter=2025-01-01T00:00:00Z lastTransitionTime=2025-01-01T00:05:00+00:00"},
		},
	}
	validCertRequest := Request{
		Model: "google/gemini-2.5-flash",
		Messages: []Message{
			{Role: "user", Text: "Cert notAfter=2027-06-15T12:00:00Z lastTransitionTime=2026-12-01T10:00:00+00:00"},
		},
	}

	normalizedExpired, expiredKey, _, err := defaultNormalizer.NormalizeRequest(expiredCertRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(expired) failed: %v", err)
	}
	_, validKey, _, err := defaultNormalizer.NormalizeRequest(validCertRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(valid) failed: %v", err)
	}
	if expiredKey == validKey {
		t.Fatalf("expected DefaultNormalizer to distinguish requests with different ISO-8601 timestamps")
	}
	if normalizedExpired.Messages[0].Text != expiredCertRequest.Messages[0].Text {
		t.Fatalf("expected ISO-8601 timestamps to stay literal under DefaultNormalizer, got %q", normalizedExpired.Messages[0].Text)
	}

	// Suites that explicitly want timestamp normalization can opt in via custom rules.
	optInNormalizer, err := DefaultNormalizer(Rule{
		Name:                          "iso8601_timestamp",
		Pattern:                       `\d{4}-(?:0[1-9]|1[0-2])-(?:0[1-9]|[12]\d|3[01])[Tt](?:[01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:[Zz]|[+-](?:[01]\d|2[0-3]):?[0-5]\d)`,
		RequireAlphanumericBoundaries: true,
	})
	if err != nil {
		t.Fatalf("DefaultNormalizer(optIn) failed: %v", err)
	}
	_, optInKeyOne, _, err := optInNormalizer.NormalizeRequest(expiredCertRequest)
	if err != nil {
		t.Fatalf("optIn NormalizeRequest(1) failed: %v", err)
	}
	_, optInKeyTwo, _, err := optInNormalizer.NormalizeRequest(validCertRequest)
	if err != nil {
		t.Fatalf("optIn NormalizeRequest(2) failed: %v", err)
	}
	if optInKeyOne != optInKeyTwo {
		t.Fatalf("expected opt-in custom timestamp rule to produce matching keys, got %s vs %s", optInKeyOne, optInKeyTwo)
	}
}

func TestDefaultNormalizerPreservesStructuralIdentityAndBoundaries(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer() failed: %v", err)
	}

	// Distinct UUIDs referenced differently must NOT produce the same key.
	requestA := Request{
		Messages: []Message{{
			Role: "user",
			Text: "first=550e8400-e29b-41d4-a716-446655440000 second=660e8400-e29b-41d4-a716-446655440001 target=550e8400-e29b-41d4-a716-446655440000",
		}},
	}
	requestB := Request{
		Messages: []Message{{
			Role: "user",
			Text: "first=550e8400-e29b-41d4-a716-446655440000 second=660e8400-e29b-41d4-a716-446655440001 target=660e8400-e29b-41d4-a716-446655440001",
		}},
	}
	_, keyA, _, err := normalizer.NormalizeRequest(requestA)
	if err != nil {
		t.Fatalf("NormalizeRequest(A) failed: %v", err)
	}
	_, keyB, _, err := normalizer.NormalizeRequest(requestB)
	if err != nil {
		t.Fatalf("NormalizeRequest(B) failed: %v", err)
	}
	if keyA == keyB {
		t.Fatalf("expected different keys when target refers to different UUIDs")
	}

	// Boundary checks: adjacent comma-separated UUIDs both normalize; embedded inside alphanumeric tokens do not.
	boundaryRequest := Request{
		Messages: []Message{{
			Role: "user",
			Text: "pair=550e8400-e29b-41d4-a716-446655440000,660e8400-e29b-41d4-a716-446655440001 embedded=abc550e8400-e29b-41d4-a716-446655440000xyz hexEmbedded=z0123456789abcdef0123456789abcdef",
		}},
	}
	normalized, _, _, err := normalizer.NormalizeRequest(boundaryRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(boundary) failed: %v", err)
	}
	expected := "pair={{REPLAY:uuid:1}},{{REPLAY:uuid:2}} embedded=abc550e8400-e29b-41d4-a716-446655440000xyz hexEmbedded=z0123456789abcdef0123456789abcdef"
	if normalized.Messages[0].Text != expected {
		t.Fatalf("unexpected boundary normalization:\n got: %q\nwant: %q", normalized.Messages[0].Text, expected)
	}
}

func TestCustomRulesAndCaptureGroupRestoration(t *testing.T) {
	customRules := []Rule{
		{
			Name:         "project_id",
			Pattern:      `project=([a-z0-9-]+)`,
			CaptureGroup: 1,
			Description:  "Per-run GCP project identifier",
		},
		{
			Name:        "calendar_date",
			Pattern:     `\b20\d{2}-\d{2}-\d{2}\b`,
			Description: "Suite-approved calendar date in system prompt",
		},
	}
	normalizer, err := DefaultNormalizer(customRules...)
	if err != nil {
		t.Fatalf("DefaultNormalizer(custom) failed: %v", err)
	}

	runOneRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "Today is 2026-12-01. Inspect project=eval-proj-101.",
		Messages: []Message{
			{Role: "user", Text: "List buckets in project=eval-proj-101"},
		},
	}
	runTwoRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "Today is 2026-12-05. Inspect project=eval-proj-202.",
		Messages: []Message{
			{Role: "user", Text: "List buckets in project=eval-proj-202"},
		},
	}

	normalizedOne, keyOne, bindingsOne, err := normalizer.NormalizeRequest(runOneRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(runOne) failed: %v", err)
	}
	_, keyTwo, bindingsTwo, err := normalizer.NormalizeRequest(runTwoRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(runTwo) failed: %v", err)
	}
	if keyOne != keyTwo {
		t.Fatalf("expected matching keys with custom rules, got %s vs %s", keyOne, keyTwo)
	}
	if normalizedOne.SystemPrompt != "Today is {{REPLAY:calendar_date:1}}. Inspect project={{REPLAY:project_id:1}}." {
		t.Fatalf("unexpected normalized system prompt: %q", normalizedOne.SystemPrompt)
	}

	// Response mentions bare "eval-proj-101" without "project=" prefix.
	recordedAnswer := Response{
		StatusCode: 200,
		Text:       "Listing buckets for eval-proj-101 on 2026-12-01.",
		ToolCalls: []ToolCall{
			{
				ID:        "call_1",
				Name:      "bash",
				Command:   "gcloud storage buckets list --project eval-proj-101",
				Arguments: map[string]any{"command": "gcloud storage buckets list --project eval-proj-101"},
			},
		},
		RawBody: json.RawMessage(`{"text":"project \"eval-proj-101\" on 2026-12-01"}`),
		Headers: map[string]string{"X-Project": "eval-proj-101"},
	}

	normalizedAnswer, err := normalizer.NormalizeResponse(recordedAnswer, bindingsOne)
	if err != nil {
		t.Fatalf("NormalizeResponse failed: %v", err)
	}
	if !strings.Contains(normalizedAnswer.Text, "{{REPLAY:project_id:1}}") {
		t.Fatalf("expected capture-bound value normalized in response text, got %q", normalizedAnswer.Text)
	}

	restored, unbound, err := RestoreResponse(normalizedAnswer, bindingsTwo)
	if err != nil {
		t.Fatalf("RestoreResponse failed: %v (unbound=%v)", err, unbound)
	}
	if restored.Text != "Listing buckets for eval-proj-202 on 2026-12-05." {
		t.Fatalf("unexpected restored text: %q", restored.Text)
	}
	if restored.ToolCalls[0].Command != "gcloud storage buckets list --project eval-proj-202" {
		t.Fatalf("unexpected restored tool command: %q", restored.ToolCalls[0].Command)
	}
	if restored.ToolCalls[0].Arguments["command"] != "gcloud storage buckets list --project eval-proj-202" {
		t.Fatalf("unexpected restored tool arguments: %#v", restored.ToolCalls[0].Arguments)
	}
	if restored.Headers["X-Project"] != "eval-proj-202" {
		t.Fatalf("unexpected restored header: %q", restored.Headers["X-Project"])
	}
	var decodedRaw map[string]string
	if err := json.Unmarshal(restored.RawBody, &decodedRaw); err != nil {
		t.Fatalf("restored RawBody is not valid JSON: %v (%s)", err, string(restored.RawBody))
	}
	if decodedRaw["text"] != `project "eval-proj-202" on 2026-12-05` {
		t.Fatalf("unexpected restored RawBody text: %q", decodedRaw["text"])
	}
}

func TestRestoreResponseEscapesSpecialCharactersInRawBody(t *testing.T) {
	normalizer, err := NewNormalizer(WithRules(Rule{
		Name:         "label",
		Pattern:      `label=<([^>]+)>`,
		CaptureGroup: 1,
	}))
	if err != nil {
		t.Fatalf("NewNormalizer failed: %v", err)
	}

	requestOne := Request{Messages: []Message{{Role: "user", Text: `label=<alpha>`}}}
	requestTwo := Request{Messages: []Message{{Role: "user", Text: "label=<quote\"and\nnewline>"}}}

	_, _, bindingsOne, err := normalizer.NormalizeRequest(requestOne)
	if err != nil {
		t.Fatalf("NormalizeRequest(1) failed: %v", err)
	}
	_, _, bindingsTwo, err := normalizer.NormalizeRequest(requestTwo)
	if err != nil {
		t.Fatalf("NormalizeRequest(2) failed: %v", err)
	}

	normalizedResponse, err := normalizer.NormalizeResponse(Response{
		RawBody: json.RawMessage(`{"content":"seen label=<alpha>"}`),
	}, bindingsOne)
	if err != nil {
		t.Fatalf("NormalizeResponse failed: %v", err)
	}

	restored, _, err := RestoreResponse(normalizedResponse, bindingsTwo)
	if err != nil {
		t.Fatalf("RestoreResponse failed: %v", err)
	}
	var payload map[string]string
	if err := json.Unmarshal(restored.RawBody, &payload); err != nil {
		t.Fatalf("restored RawBody must remain valid JSON, got error %v for %s", err, string(restored.RawBody))
	}
	if payload["content"] != "seen label=<quote\"and\nnewline>" {
		t.Fatalf("unexpected restored JSON content: %q", payload["content"])
	}
}

func TestRestoreResponseRejectsUnboundPlaceholders(t *testing.T) {
	bindings := newBindings()
	bindings.bind("uuid", "550e8400-e29b-41d4-a716-446655440000", false)

	recorded := Response{
		Text: "Use {{REPLAY:uuid:1}} and {{REPLAY:uuid:2}}",
		ToolCalls: []ToolCall{
			{Command: "echo {{REPLAY:pod_name:1}}"},
		},
		RawBody: json.RawMessage(`{"msg":"{{REPLAY:hex_id:3}}"}`),
	}

	_, unbound, err := RestoreResponse(recorded, bindings)
	if !errors.Is(err, ErrUnboundPlaceholder) {
		t.Fatalf("expected ErrUnboundPlaceholder, got %v", err)
	}
	expectedUnbound := []string{"{{REPLAY:hex_id:3}}", "{{REPLAY:pod_name:1}}", "{{REPLAY:uuid:2}}"}
	if len(unbound) != len(expectedUnbound) {
		t.Fatalf("expected unbound %v, got %v", expectedUnbound, unbound)
	}
	for i := range expectedUnbound {
		if unbound[i] != expectedUnbound[i] {
			t.Fatalf("expected unbound[%d]=%q, got %q", i, expectedUnbound[i], unbound[i])
		}
	}
}

func TestEarlierPlaceholdersAreNotCorruptedByLaterRules(t *testing.T) {
	normalizer, err := NewNormalizer(WithRules(
		Rule{Name: "token", Pattern: `tok_[a-z0-9]+`},
		Rule{Name: "broad_upper", Pattern: `[A-Z0-9_]+`},
	))
	if err != nil {
		t.Fatalf("NewNormalizer failed: %v", err)
	}

	normalized, _, bindings, err := normalizer.NormalizeRequest(Request{
		Messages: []Message{{Role: "user", Text: "value=tok_abc123 code=XYZ_9"}},
	})
	if err != nil {
		t.Fatalf("NormalizeRequest failed: %v", err)
	}
	expected := "value={{REPLAY:token:1}} code={{REPLAY:broad_upper:1}}"
	if normalized.Messages[0].Text != expected {
		t.Fatalf("expected %q, got %q", expected, normalized.Messages[0].Text)
	}
	if value, ok := bindings.Lookup("{{REPLAY:token:1}}"); !ok || value != "tok_abc123" {
		t.Fatalf("unexpected token:1 binding (%q, %v)", value, ok)
	}
	if value, ok := bindings.Lookup("{{REPLAY:broad_upper:1}}"); !ok || value != "XYZ_9" {
		t.Fatalf("unexpected broad_upper:1 binding (%q, %v)", value, ok)
	}
}

func TestWholeTrajectoryKeySensitivityAndCanonicalization(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}

	baseRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "Be concise.",
		Tools:        []json.RawMessage{json.RawMessage(`{"name":"bash","parameters":{"type":"object","required":["command"]}}`)},
		Settings:     map[string]any{"temperature": 0, "maxTokens": 1024},
		ModelConfig:  map[string]any{"provider": "gemini", "thinkingBudget": 0},
		Messages: []Message{
			{Role: "user", Text: "Run ls"},
			{Role: "assistant", ToolCalls: []ToolCall{{ID: "call_1", Command: "ls"}}},
			{Role: "tool", ToolResults: []ToolResult{{ID: "call_1", Output: "main.go\n", ExitCode: 0}}},
		},
		Extra: map[string]any{"safety": "default"},
	}

	_, baseKey, _, err := normalizer.NormalizeRequest(baseRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(base) failed: %v", err)
	}

	// Canonical equivalence: reordered JSON tool keys + float64(0) instead of int(0).
	equivalentRequest := baseRequest
	equivalentRequest.Tools = []json.RawMessage{json.RawMessage(`{ "parameters": { "required": ["command"], "type": "object" }, "name": "bash" }`)}
	equivalentRequest.Settings = map[string]any{"maxTokens": float64(1024), "temperature": float64(0.0)}
	_, equivalentKey, _, err := normalizer.NormalizeRequest(equivalentRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(equivalent) failed: %v", err)
	}
	if baseKey != equivalentKey {
		t.Fatalf("expected canonical equivalent requests to share key, got %s vs %s", baseKey, equivalentKey)
	}

	// Every component of the request must affect the key.
	mutations := []struct {
		name   string
		mutate func(Request) Request
	}{
		{"model", func(request Request) Request { request.Model = "google/gemini-2.5-pro"; return request }},
		{"systemPrompt", func(request Request) Request { request.SystemPrompt = "Be verbose."; return request }},
		{"tools", func(request Request) Request {
			request.Tools = []json.RawMessage{json.RawMessage(`{"name":"read"}`)}
			return request
		}},
		{"settings", func(request Request) Request {
			request.Settings = map[string]any{"temperature": 0.5, "maxTokens": 1024}
			return request
		}},
		{"modelConfig", func(request Request) Request {
			request.ModelConfig = map[string]any{"provider": "gemini", "thinkingBudget": 512}
			return request
		}},
		{"messageText", func(request Request) Request {
			request.Messages = append([]Message(nil), request.Messages...)
			request.Messages[0].Text = "Run pwd"
			return request
		}},
		{"toolResultOutput", func(request Request) Request {
			request.Messages = append([]Message(nil), request.Messages...)
			request.Messages[2].ToolResults = []ToolResult{{ID: "call_1", Output: "main.go\nother.go\n", ExitCode: 0}}
			return request
		}},
		{"toolResultExitCode", func(request Request) Request {
			request.Messages = append([]Message(nil), request.Messages...)
			request.Messages[2].ToolResults = []ToolResult{{ID: "call_1", Output: "main.go\n", ExitCode: 1}}
			return request
		}},
		{"extra", func(request Request) Request { request.Extra = map[string]any{"safety": "strict"}; return request }},
	}

	for _, testCase := range mutations {
		t.Run(testCase.name, func(t *testing.T) {
			mutated := testCase.mutate(baseRequest)
			_, mutatedKey, _, err := normalizer.NormalizeRequest(mutated)
			if err != nil {
				t.Fatalf("NormalizeRequest(%s) failed: %v", testCase.name, err)
			}
			if mutatedKey == baseKey {
				t.Fatalf("changing %s did not change lookup key", testCase.name)
			}
		})
	}

	// Normalizer version change must change lookup key even with identical rules.
	v2Normalizer, err := NewNormalizer(WithVersion("v2"), WithRules(DefaultRules()...))
	if err != nil {
		t.Fatalf("NewNormalizer(v2) failed: %v", err)
	}
	_, v2Key, _, err := v2Normalizer.NormalizeRequest(baseRequest)
	if err != nil {
		t.Fatalf("NormalizeRequest(v2) failed: %v", err)
	}
	if v2Key == baseKey {
		t.Fatalf("changing normalizer version did not change lookup key")
	}
}

func TestNewNormalizerRejectsInvalidRules(t *testing.T) {
	cases := []struct {
		name  string
		rules []Rule
	}{
		{"emptyName", []Rule{{Name: "", Pattern: "abc"}}},
		{"badNameChars", []Rule{{Name: "bad:name", Pattern: "abc"}}},
		{"duplicateName", []Rule{{Name: "dup", Pattern: "a"}, {Name: "dup", Pattern: "b"}}},
		{"emptyPattern", []Rule{{Name: "empty", Pattern: ""}}},
		{"invalidRegex", []Rule{{Name: "broken", Pattern: "[unclosed"}}},
		{"negativeCaptureGroup", []Rule{{Name: "neg", Pattern: "(a)", CaptureGroup: -1}}},
		{"captureGroupOutOfRange", []Rule{{Name: "oob", Pattern: "(a)", CaptureGroup: 2}}},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := NewNormalizer(WithRules(testCase.rules...))
			if !errors.Is(err, ErrInvalidRule) {
				t.Fatalf("expected ErrInvalidRule for %s, got %v", testCase.name, err)
			}
		})
	}
}

func TestNilBindingsReceiver(t *testing.T) {
	var bindings *Bindings

	if got := bindings.Len(); got != 0 {
		t.Fatalf("expected Len()=0 for nil Bindings, got %d", got)
	}
	if value, ok := bindings.Lookup("{{REPLAY:uuid:1}}"); ok || value != "" {
		t.Fatalf("expected Lookup()=(\"\", false) for nil Bindings, got (%q, %v)", value, ok)
	}
	values := bindings.Values()
	if values == nil || len(values) != 0 {
		t.Fatalf("expected non-nil empty map from Values() for nil Bindings, got %#v", values)
	}
}
