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
	"strings"
	"testing"
)

func TestMissDiagnosticsEmptyStore(t *testing.T) {
	store := NewStore(ExactNormalizer())
	result, err := store.Lookup(Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "hello"}},
	}, LookupContext{RunID: "pr-1", SampleID: "s-1"})
	if err != nil {
		t.Fatalf("Lookup failed: %v", err)
	}
	if result.Hit {
		t.Fatalf("expected miss on empty store")
	}
	if result.Miss == nil || result.Miss.Reason != MissReasonNotFound {
		t.Fatalf("expected MissReasonNotFound, got %+v", result.Miss)
	}
	if result.Miss.ClosestMatch != nil {
		t.Fatalf("expected nil ClosestMatch on empty store, got %+v", result.Miss.ClosestMatch)
	}
}

func TestMissDiagnosticsSelectsClosestRecordedRequestAndReportsDiff(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}
	store := NewStore(normalizer)

	unrelatedRequest := Request{
		Model:        "openai/gpt-5",
		SystemPrompt: "Completely unrelated prompt about SQL queries.",
		Messages: []Message{
			{Role: "user", Text: "Write a SELECT query for orders table"},
		},
	}
	unrelatedRecord, err := store.Record(unrelatedRequest, Response{StatusCode: 200, Text: "SELECT * FROM orders;"}, RecordMetadata{RunID: "base-1"})
	if err != nil {
		t.Fatalf("Record(unrelated) failed: %v", err)
	}

	closeRecordedRequest := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "Today is 2026-12-01. You are debugging Kubernetes workloads.",
		Settings:     map[string]any{"temperature": 0},
		Messages: []Message{
			{Role: "user", Text: "Inspect deployment api-server"},
			{Role: "assistant", ToolCalls: []ToolCall{{ID: "call_1", Command: "kubectl get deploy api-server"}}},
			{Role: "tool", ToolResults: []ToolResult{{ID: "call_1", Output: "READY 1/1", ExitCode: 0}}},
		},
	}
	closeRecord, err := store.Record(closeRecordedRequest, Response{StatusCode: 200, Text: "Deployment is healthy."}, RecordMetadata{RunID: "base-1"})
	if err != nil {
		t.Fatalf("Record(close) failed: %v", err)
	}

	// Missed request differs only by calendar date in systemPrompt (not normalized by built-in defaults).
	missedRequest := closeRecordedRequest
	missedRequest.SystemPrompt = "Today is 2026-12-02. You are debugging Kubernetes workloads."

	lookupResult, err := store.Lookup(missedRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"})
	if err != nil {
		t.Fatalf("Lookup failed: %v", err)
	}
	if lookupResult.Hit {
		t.Fatalf("expected miss when bare calendar date changed")
	}
	closest := lookupResult.Miss.ClosestMatch
	if closest == nil {
		t.Fatalf("expected ClosestMatch on miss")
	}
	if closest.Key != closeRecord.Key {
		t.Fatalf("expected closest key %s (not unrelated %s), got %s", closeRecord.Key, unrelatedRecord.Key, closest.Key)
	}
	if closest.Similarity <= 0.8 {
		t.Fatalf("expected high similarity (> 0.8), got %.3f", closest.Similarity)
	}
	if closest.FirstDifferencePath != "systemPrompt" {
		t.Fatalf("expected FirstDifferencePath=systemPrompt, got %q", closest.FirstDifferencePath)
	}
	if len(closest.FieldDiffs) == 0 || closest.FieldDiffs[0].Path != "systemPrompt" {
		t.Fatalf("expected systemPrompt in FieldDiffs, got %+v", closest.FieldDiffs)
	}
	if !strings.Contains(closest.UnifiedDiff, "2026-12-01") || !strings.Contains(closest.UnifiedDiff, "2026-12-02") {
		t.Fatalf("expected unified diff to highlight changed date, got:\n%s", closest.UnifiedDiff)
	}
	if !strings.Contains(closest.Summary, "systemPrompt") {
		t.Fatalf("expected summary to mention systemPrompt, got %q", closest.Summary)
	}
}

func TestMissDiagnosticsReportsNormalizerVersionMismatch(t *testing.T) {
	v1Normalizer, err := NewNormalizer(WithVersion("v1"), WithRules(DefaultRules()...))
	if err != nil {
		t.Fatalf("NewNormalizer(v1) failed: %v", err)
	}
	v2Normalizer, err := NewNormalizer(WithVersion("v2"), WithRules(DefaultRules()...))
	if err != nil {
		t.Fatalf("NewNormalizer(v2) failed: %v", err)
	}

	request := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Inspect 550e8400-e29b-41d4-a716-446655440000"}},
	}
	v1Store := NewStore(v1Normalizer)
	if _, err := v1Store.Record(request, Response{StatusCode: 200, Text: "ok"}, RecordMetadata{RunID: "base-1"}); err != nil {
		t.Fatalf("v1 Record failed: %v", err)
	}

	v2Store := NewStore(v2Normalizer)
	if err := v2Store.Import(v1Store.Export()); err != nil {
		t.Fatalf("v2 Import failed: %v", err)
	}

	result, err := v2Store.Lookup(request, LookupContext{RunID: "pr-1", SampleID: "s-1"})
	if err != nil {
		t.Fatalf("v2 Lookup failed: %v", err)
	}
	if result.Hit {
		t.Fatalf("expected miss when normalizer version changed")
	}
	if result.Miss == nil || result.Miss.ClosestMatch == nil {
		t.Fatalf("expected closest match diagnostic on normalizer version mismatch")
	}
	if result.Miss.ClosestMatch.FirstDifferencePath != "normalizerVersion" {
		t.Fatalf("expected FirstDifferencePath=normalizerVersion, got %q", result.Miss.ClosestMatch.FirstDifferencePath)
	}
	if result.Miss.ClosestMatch.Similarity != 1.0 {
		t.Fatalf("expected similarity 1.0 when only normalizerVersion differs, got %.3f", result.Miss.ClosestMatch.Similarity)
	}
}
