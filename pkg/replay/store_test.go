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
	"errors"
	"fmt"
	"math"
	"sync"
	"testing"
	"time"
)

func TestStoreRecordAndLookupMultiTurnTrajectoryDivergence(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}
	store := NewStore(normalizer)

	// Step 1 recorded on baseline run 1.
	step1Baseline := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes pod.",
		Messages: []Message{
			{Role: "user", Text: "Debug pod 550e8400-e29b-41d4-a716-446655440000"},
		},
	}
	step1Response := Response{
		StatusCode: 200,
		ToolCalls:  []ToolCall{{ID: "call_1", Command: "kubectl logs 550e8400-e29b-41d4-a716-446655440000"}},
	}
	if _, err := store.Record(step1Baseline, step1Response, RecordMetadata{RunID: "base-1", Outcome: OutcomePass}); err != nil {
		t.Fatalf("Record(step1) failed: %v", err)
	}

	// Step 2 recorded on baseline run 1 after tool execution.
	step2Baseline := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes pod.",
		Messages: []Message{
			{Role: "user", Text: "Debug pod 550e8400-e29b-41d4-a716-446655440000"},
			{Role: "assistant", ToolCalls: step1Response.ToolCalls},
			{Role: "tool", ToolResults: []ToolResult{{ID: "call_1", Output: "OOMKilled", ExitCode: 0}}},
		},
	}
	step2Response := Response{
		StatusCode: 200,
		Text:       "Pod 550e8400-e29b-41d4-a716-446655440000 ran out of memory.",
	}
	if _, err := store.Record(step2Baseline, step2Response, RecordMetadata{RunID: "base-1", Outcome: OutcomePass}); err != nil {
		t.Fatalf("Record(step2) failed: %v", err)
	}

	// Replay run with a new UUID: step 1 hits and restores the new UUID.
	step1Replay := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes pod.",
		Messages: []Message{
			{Role: "user", Text: "Debug pod 99999999-8888-7777-6666-555555555555"},
		},
	}
	lookupStep1, err := store.Lookup(step1Replay, LookupContext{RunID: "pr-1", SampleID: "sample-1"})
	if err != nil {
		t.Fatalf("Lookup(step1) failed: %v", err)
	}
	if !lookupStep1.Hit {
		t.Fatalf("expected step 1 hit, got miss: %+v", lookupStep1.Miss)
	}
	if got := lookupStep1.Response.ToolCalls[0].Command; got != "kubectl logs 99999999-8888-7777-6666-555555555555" {
		t.Fatalf("expected restored UUID in step 1 tool call, got %q", got)
	}

	// Step 2 with unchanged tool output: hits and restores the new UUID.
	step2SameOutput := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes pod.",
		Messages: []Message{
			{Role: "user", Text: "Debug pod 99999999-8888-7777-6666-555555555555"},
			{Role: "assistant", ToolCalls: lookupStep1.Response.ToolCalls},
			{Role: "tool", ToolResults: []ToolResult{{ID: "call_1", Output: "OOMKilled", ExitCode: 0}}},
		},
	}
	lookupStep2Hit, err := store.Lookup(step2SameOutput, LookupContext{RunID: "pr-1", SampleID: "sample-1"})
	if err != nil {
		t.Fatalf("Lookup(step2SameOutput) failed: %v", err)
	}
	if !lookupStep2Hit.Hit {
		t.Fatalf("expected step 2 hit, got miss: %+v", lookupStep2Hit.Miss)
	}
	if lookupStep2Hit.Response.Text != "Pod 99999999-8888-7777-6666-555555555555 ran out of memory." {
		t.Fatalf("unexpected step 2 restored text: %q", lookupStep2Hit.Response.Text)
	}

	// Step 2 with diverged tool output (PR changed behavior): MUST miss!
	step2Diverged := Request{
		Model:        "google/gemini-2.5-flash",
		SystemPrompt: "You are debugging a Kubernetes pod.",
		Messages: []Message{
			{Role: "user", Text: "Debug pod 99999999-8888-7777-6666-555555555555"},
			{Role: "assistant", ToolCalls: lookupStep1.Response.ToolCalls},
			{Role: "tool", ToolResults: []ToolResult{{ID: "call_1", Output: "Segmentation fault", ExitCode: 139}}},
		},
	}
	lookupStep2Miss, err := store.Lookup(step2Diverged, LookupContext{RunID: "pr-1", SampleID: "sample-1"})
	if err != nil {
		t.Fatalf("Lookup(step2Diverged) failed: %v", err)
	}
	if lookupStep2Miss.Hit {
		t.Fatalf("expected step 2 miss when tool output diverged")
	}
	if lookupStep2Miss.Miss == nil || lookupStep2Miss.Miss.Reason != MissReasonNotFound {
		t.Fatalf("expected MissReasonNotFound, got %+v", lookupStep2Miss.Miss)
	}
	if lookupStep2Miss.Miss.ClosestMatch != nil {
		t.Fatalf("expected default Lookup to leave ClosestMatch nil, got %+v", lookupStep2Miss.Miss.ClosestMatch)
	}
	closest, err := store.DiagnoseMiss(step2Diverged)
	if err != nil {
		t.Fatalf("DiagnoseMiss(step2Diverged) failed: %v", err)
	}
	if closest == nil {
		t.Fatalf("expected closest match diagnostic from DiagnoseMiss")
	}
	if closest.FirstDifferencePath != "messages[2].toolResults[0].output" {
		t.Fatalf("expected first diff at messages[2].toolResults[0].output, got %q", closest.FirstDifferencePath)
	}
}

func TestStoreRejectsUnboundPlaceholderResponseOnLookup(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}
	store := NewStore(normalizer)

	request := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Inspect 550e8400-e29b-41d4-a716-446655440000"}},
	}
	// Model response invents a brand-new UUID that was NOT present in the request.
	responseWithInventedUUID := Response{
		StatusCode: 200,
		Text:       "Linked 550e8400-e29b-41d4-a716-446655440000 to newly generated 770e8400-e29b-41d4-a716-446655440099.",
	}
	if _, err := store.Record(request, responseWithInventedUUID, RecordMetadata{RunID: "base-1"}); err != nil {
		t.Fatalf("Record failed: %v", err)
	}

	replayRequest := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Inspect aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"}},
	}
	result, err := store.Lookup(replayRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"})
	if err != nil {
		t.Fatalf("Lookup returned unexpected error: %v", err)
	}
	if result.Hit {
		t.Fatalf("expected miss when recorded answer has unbound placeholder, but got hit with %+v", result.Response)
	}
	if result.Miss == nil || result.Miss.Reason != MissReasonUnboundPlaceholder {
		t.Fatalf("expected MissReasonUnboundPlaceholder, got %+v", result.Miss)
	}
	if len(result.Miss.UnboundPlaceholders) != 1 || result.Miss.UnboundPlaceholders[0] != "{{REPLAY:uuid:2}}" {
		t.Fatalf("expected unbound placeholder {{REPLAY:uuid:2}}, got %v", result.Miss.UnboundPlaceholders)
	}
}

func TestStoreNeverRecordsInvalidResponses(t *testing.T) {
	store := NewStore(nil)
	request := Request{Model: "google/gemini-2.5-flash", Messages: []Message{{Role: "user", Text: "hi"}}}

	invalidResponses := []Response{
		{StatusCode: 500, Text: "internal server error"},
		{StatusCode: 429, Text: "quota exceeded"},
		{StatusCode: 200, Error: "stream interrupted"},
		{StatusCode: 200, Truncated: true, Text: "partial"},
		{StatusCode: 200, Filtered: true, Text: "blocked"},
		{StatusCode: 200, FinishReason: "MAX_TOKENS", Text: "cut"},
		{StatusCode: 200, FinishReason: "SAFETY", Text: "blocked"},
	}

	for i, invalid := range invalidResponses {
		result, err := store.Record(request, invalid, RecordMetadata{RunID: "base-1"})
		if !errors.Is(err, ErrInvalidResponse) {
			t.Fatalf("case %d: expected ErrInvalidResponse, got %v", i, err)
		}
		if result.Recorded {
			t.Fatalf("case %d: expected Recorded=false", i)
		}
	}

	if store.KeyCount() != 0 {
		t.Fatalf("expected empty store after invalid recordings, got %d keys", store.KeyCount())
	}
}

func TestStoreMultiAnswerWeightedDrawDistributionDeterminismAndOrderIndependence(t *testing.T) {
	request := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Choose a strategy"}},
	}
	answerPass := Response{StatusCode: 200, Text: "strategy-A"}
	answerFail := Response{StatusCode: 200, Text: "strategy-B"}

	// Store 1 records [A, A, A, B] (3 passing, 1 failing => 75% / 25%).
	storeOne := NewStore(ExactNormalizer())
	for i := 0; i < 3; i++ {
		if _, err := storeOne.Record(request, answerPass, RecordMetadata{
			RunID:   fmt.Sprintf("base-%d", i),
			Outcome: OutcomePass,
		}); err != nil {
			t.Fatalf("Record(pass %d) failed: %v", i, err)
		}
	}
	if _, err := storeOne.Record(request, answerFail, RecordMetadata{
		RunID:   "base-fail",
		Outcome: OutcomeFail,
	}); err != nil {
		t.Fatalf("Record(fail) failed: %v", err)
	}

	// Store 2 records the same distribution in a different order: [B, A] with Weight 3 on A.
	storeTwo := NewStore(ExactNormalizer())
	if _, err := storeTwo.Record(request, answerFail, RecordMetadata{RunID: "base-fail", Outcome: OutcomeFail}); err != nil {
		t.Fatalf("storeTwo Record(fail) failed: %v", err)
	}
	if _, err := storeTwo.Record(request, answerPass, RecordMetadata{RunID: "base-pass", Outcome: OutcomePass, Weight: 3}); err != nil {
		t.Fatalf("storeTwo Record(pass) failed: %v", err)
	}

	// Verify determinism and order independence across 2000 (run, sample) draws.
	const totalDraws = 2000
	counts := map[string]int{}
	for i := 0; i < totalDraws; i++ {
		lookupContext := LookupContext{
			RunID:    fmt.Sprintf("replay-run-%d", i/20),
			SampleID: fmt.Sprintf("sample-%d", i%20),
		}
		firstDraw, err := storeOne.Lookup(request, lookupContext)
		if err != nil || !firstDraw.Hit {
			t.Fatalf("draw %d failed: hit=%v err=%v", i, firstDraw.Hit, err)
		}
		repeatDraw, err := storeOne.Lookup(request, lookupContext)
		if err != nil || !repeatDraw.Hit {
			t.Fatalf("repeat draw %d failed: hit=%v err=%v", i, repeatDraw.Hit, err)
		}
		if firstDraw.Response.Text != repeatDraw.Response.Text {
			t.Fatalf("non-deterministic draw for %+v: %q vs %q", lookupContext, firstDraw.Response.Text, repeatDraw.Response.Text)
		}
		orderIndependentDraw, err := storeTwo.Lookup(request, lookupContext)
		if err != nil || !orderIndependentDraw.Hit {
			t.Fatalf("storeTwo draw %d failed: hit=%v err=%v", i, orderIndependentDraw.Hit, err)
		}
		if firstDraw.Response.Text != orderIndependentDraw.Response.Text {
			t.Fatalf("draw depended on insertion order for %+v: %q vs %q", lookupContext, firstDraw.Response.Text, orderIndependentDraw.Response.Text)
		}
		if firstDraw.CandidateCount != 2 || firstDraw.TotalWeight != 4 {
			t.Fatalf("expected CandidateCount=2 TotalWeight=4, got %d/%d", firstDraw.CandidateCount, firstDraw.TotalWeight)
		}
		counts[firstDraw.Response.Text]++
	}

	passFraction := float64(counts["strategy-A"]) / float64(totalDraws)
	if math.Abs(passFraction-0.75) > 0.04 {
		t.Fatalf("expected strategy-A draw fraction near 0.75, got %.4f (counts=%v)", passFraction, counts)
	}
	if counts["strategy-B"] == 0 {
		t.Fatalf("expected failing-run answer strategy-B to be drawn, got 0")
	}

	// Verify seed boundary framing prevents ("ab", "c") vs ("a", "bc") collision.
	seedOne := ComputeDrawSeed(LookupContext{RunID: "ab", SampleID: "c"}, "sha256:123")
	seedTwo := ComputeDrawSeed(LookupContext{RunID: "a", SampleID: "bc"}, "sha256:123")
	if seedOne == seedTwo {
		t.Fatalf("expected distinct draw seeds for (\"ab\", \"c\") and (\"a\", \"bc\")")
	}
}

func TestRecordingSerializationMergeAndRoundTrip(t *testing.T) {
	customRule := Rule{Name: "workspace", Pattern: `/tmp/ws-[a-z0-9]+`}
	normalizer, err := DefaultNormalizer(customRule)
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}

	requestOne := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Inspect /tmp/ws-alpha1"}},
	}
	requestTwo := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Inspect /tmp/ws-beta2"}},
	}

	earlyTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	lateTime := time.Date(2026, 12, 1, 12, 0, 0, 0, time.UTC)

	runOneStore := NewStore(normalizer)
	if _, err := runOneStore.Record(requestOne, Response{StatusCode: 200, Text: "OK /tmp/ws-alpha1"}, RecordMetadata{
		RunID:      "base-1",
		SampleID:   "sample-a",
		TaskID:     "task-1",
		Outcome:    OutcomePass,
		RecordedAt: earlyTime,
	}); err != nil {
		t.Fatalf("runOne Record failed: %v", err)
	}

	runTwoStore := NewStore(normalizer)
	if _, err := runTwoStore.Record(requestTwo, Response{StatusCode: 200, Text: "OK /tmp/ws-beta2"}, RecordMetadata{
		RunID:      "base-2",
		SampleID:   "sample-b",
		TaskID:     "task-1",
		Outcome:    OutcomePass,
		RecordedAt: lateTime,
	}); err != nil {
		t.Fatalf("runTwo Record(pass) failed: %v", err)
	}
	if _, err := runTwoStore.Record(requestTwo, Response{StatusCode: 200, Text: "ERR /tmp/ws-beta2"}, RecordMetadata{
		RunID:      "base-2",
		SampleID:   "sample-c",
		TaskID:     "task-2",
		Outcome:    OutcomeFail,
		RecordedAt: lateTime,
	}); err != nil {
		t.Fatalf("runTwo Record(fail) failed: %v", err)
	}

	merged, err := MergeRecordings(runOneStore.Export(), runTwoStore.Export())
	if err != nil {
		t.Fatalf("MergeRecordings failed: %v", err)
	}

	var buffer bytes.Buffer
	if err := WriteRecording(&buffer, merged); err != nil {
		t.Fatalf("WriteRecording failed: %v", err)
	}
	roundTripped, err := ReadRecording(&buffer)
	if err != nil {
		t.Fatalf("ReadRecording failed: %v", err)
	}

	if len(roundTripped.RunIDs) != 2 || roundTripped.RunIDs[0] != "base-1" || roundTripped.RunIDs[1] != "base-2" {
		t.Fatalf("expected round-tripped RunIDs [base-1 base-2], got %v", roundTripped.RunIDs)
	}
	if len(roundTripped.Entries) != 1 {
		t.Fatalf("expected 1 merged key entry, got %d", len(roundTripped.Entries))
	}
	answers := roundTripped.Entries[0].Answers
	if len(answers) != 2 {
		t.Fatalf("expected 2 distinct answers, got %d", len(answers))
	}

	var foundOK, foundErr bool
	for _, answer := range answers {
		switch answer.Response.Text {
		case "OK {{REPLAY:workspace:1}}":
			foundOK = true
			if answer.Weight != 2 || answer.Count != 2 || answer.PassCount != 2 || answer.FailCount != 0 {
				t.Fatalf("unexpected merged counts for OK answer: %+v", answer)
			}
			if !answer.FirstRecordedAt.Equal(earlyTime) || !answer.LastRecordedAt.Equal(lateTime) {
				t.Fatalf("unexpected merged timestamps: first=%v last=%v", answer.FirstRecordedAt, answer.LastRecordedAt)
			}
			if len(answer.Sources) != 2 || answer.Sources[0].RunID != "base-1" || answer.Sources[1].RunID != "base-2" {
				t.Fatalf("unexpected provenance sources for OK answer: %+v", answer.Sources)
			}
			if len(answer.Sources[0].SampleIDs) != 1 || answer.Sources[0].SampleIDs[0] != "sample-a" ||
				len(answer.Sources[0].TaskIDs) != 1 || answer.Sources[0].TaskIDs[0] != "task-1" {
				t.Fatalf("unexpected base-1 provenance metadata: %+v", answer.Sources[0])
			}
		case "ERR {{REPLAY:workspace:1}}":
			foundErr = true
			if answer.Weight != 1 || answer.Count != 1 || answer.PassCount != 0 || answer.FailCount != 1 {
				t.Fatalf("unexpected merged counts for ERR answer: %+v", answer)
			}
			if len(answer.Sources) != 1 || answer.Sources[0].RunID != "base-2" {
				t.Fatalf("unexpected provenance sources for ERR answer: %+v", answer.Sources)
			}
			if len(answer.Sources[0].SampleIDs) != 1 || answer.Sources[0].SampleIDs[0] != "sample-c" ||
				len(answer.Sources[0].TaskIDs) != 1 || answer.Sources[0].TaskIDs[0] != "task-2" {
				t.Fatalf("unexpected base-2 ERR provenance metadata: %+v", answer.Sources[0])
			}
		}
	}
	if !foundOK || !foundErr {
		t.Fatalf("expected both merged answers, foundOK=%v foundErr=%v", foundOK, foundErr)
	}

	reloadedStore, err := StoreFromRecording(roundTripped)
	if err != nil {
		t.Fatalf("StoreFromRecording failed: %v", err)
	}
	if !reloadedStore.HasRun("base-1") || !reloadedStore.HasRun("base-2") || reloadedStore.HasRun("base-3") {
		t.Fatalf("unexpected reloadedStore HasRun results: runIDs=%v", reloadedStore.RunIDs())
	}
	replayResult, err := reloadedStore.Lookup(Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "Inspect /tmp/ws-gamma3"}},
	}, LookupContext{RunID: "pr-99", SampleID: "sample-1"})
	if err != nil || !replayResult.Hit {
		t.Fatalf("expected hit from reloaded store, got hit=%v err=%v miss=%+v", replayResult.Hit, err, replayResult.Miss)
	}
	if replayResult.Response.Text != "OK /tmp/ws-gamma3" && replayResult.Response.Text != "ERR /tmp/ws-gamma3" {
		t.Fatalf("unexpected restored response from reloaded store: %q", replayResult.Response.Text)
	}
}

func TestStoreProvenanceRemoveRunAndFilterRuns(t *testing.T) {
	store := NewStore(ExactNormalizer())

	sharedRequest := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "shared prompt"}},
	}
	badOnlyRequest := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "bad-only prompt"}},
	}
	unattributedRequest := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "unattributed prompt"}},
	}

	early := time.Date(2026, 12, 1, 8, 0, 0, 0, time.UTC)
	middle := time.Date(2026, 12, 1, 9, 0, 0, 0, time.UTC)
	late := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	// Record good run 1 (two samples with same answer).
	if _, err := store.Record(sharedRequest, Response{StatusCode: 200, Text: "good-answer"}, RecordMetadata{
		RunID: "base-good-1", SampleID: "s-2", TaskID: "t-1", Outcome: OutcomePass, RecordedAt: middle,
	}); err != nil {
		t.Fatalf("Record(good-1 s-2) failed: %v", err)
	}
	if _, err := store.Record(sharedRequest, Response{StatusCode: 200, Text: "good-answer"}, RecordMetadata{
		RunID: "base-good-1", SampleID: "s-1", TaskID: "t-1", Outcome: OutcomePass, RecordedAt: middle,
	}); err != nil {
		t.Fatalf("Record(good-1 s-1) failed: %v", err)
	}

	// Record bad baseline run on both the shared answer, a bad answer on shared key, and an exclusive key.
	if _, err := store.Record(sharedRequest, Response{StatusCode: 200, Text: "good-answer"}, RecordMetadata{
		RunID: "base-bad", SampleID: "s-bad", TaskID: "t-1", Outcome: OutcomePass, Weight: 5, RecordedAt: early,
	}); err != nil {
		t.Fatalf("Record(bad shared) failed: %v", err)
	}
	if _, err := store.Record(sharedRequest, Response{StatusCode: 200, Text: "poisoned-answer"}, RecordMetadata{
		RunID: "base-bad", SampleID: "s-bad", TaskID: "t-1", Outcome: OutcomeFail, Weight: 10, RecordedAt: late,
	}); err != nil {
		t.Fatalf("Record(bad poisoned) failed: %v", err)
	}
	if _, err := store.Record(badOnlyRequest, Response{StatusCode: 200, Text: "bad-only-answer"}, RecordMetadata{
		RunID: "base-bad", SampleID: "s-bad", TaskID: "t-2", Outcome: OutcomeFail, RecordedAt: late,
	}); err != nil {
		t.Fatalf("Record(bad only) failed: %v", err)
	}

	// Record unattributed answer (empty RunID).
	if _, err := store.Record(unattributedRequest, Response{StatusCode: 200, Text: "unattributed-answer"}, RecordMetadata{}); err != nil {
		t.Fatalf("Record(unattributed) failed: %v", err)
	}

	if got := store.RunIDs(); len(got) != 2 || got[0] != "base-bad" || got[1] != "base-good-1" {
		t.Fatalf("expected RunIDs [base-bad base-good-1], got %v", got)
	}

	// Restricting Lookup to trusted runs serves only base-good-1's weight and excludes base-bad and unattributed entries.
	trustedLookup, err := store.Lookup(sharedRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"}, WithAllowedRuns("base-good-1"))
	if err != nil || !trustedLookup.Hit {
		t.Fatalf("expected trusted lookup hit, got hit=%v err=%v", trustedLookup.Hit, err)
	}
	if trustedLookup.Response.Text != "good-answer" || trustedLookup.CandidateCount != 1 || trustedLookup.TotalWeight != 2 {
		t.Fatalf("expected only good-answer (count=1 weight=2), got text=%q count=%d weight=%d",
			trustedLookup.Response.Text, trustedLookup.CandidateCount, trustedLookup.TotalWeight)
	}

	badOnlyTrustedLookup, err := store.Lookup(badOnlyRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"}, WithAllowedRuns("base-good-1"))
	if err != nil {
		t.Fatalf("badOnly trusted Lookup failed: %v", err)
	}
	if badOnlyTrustedLookup.Hit {
		t.Fatalf("expected miss on badOnlyRequest when restricted to base-good-1")
	}

	unattributedRestrictedLookup, err := store.Lookup(unattributedRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"}, WithAllowedRuns("base-good-1"))
	if err != nil {
		t.Fatalf("unattributed restricted Lookup failed: %v", err)
	}
	if unattributedRestrictedLookup.Hit {
		t.Fatalf("expected unattributed answer to be rejected when WithAllowedRuns is set")
	}

	emptyAllowedLookup, err := store.Lookup(sharedRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"}, WithAllowedRuns())
	if err != nil {
		t.Fatalf("empty allowed Lookup failed: %v", err)
	}
	if emptyAllowedLookup.Hit {
		t.Fatalf("expected miss when WithAllowedRuns() is empty")
	}

	// FilterRuns returns a new store restricted to trusted runs without mutating the original store.
	filteredStore := store.FilterRuns("base-good-1")
	if filteredStore.KeyCount() != 1 {
		t.Fatalf("expected filteredStore KeyCount=1, got %d", filteredStore.KeyCount())
	}
	if got := filteredStore.RunIDs(); len(got) != 1 || got[0] != "base-good-1" {
		t.Fatalf("expected filteredStore RunIDs [base-good-1], got %v", got)
	}
	if store.KeyCount() != 3 || !store.HasRun("base-bad") {
		t.Fatalf("FilterRuns must not mutate original store")
	}

	filteredExport := filteredStore.Export()
	if len(filteredExport.Entries) != 1 || len(filteredExport.Entries[0].Answers) != 1 {
		t.Fatalf("unexpected filtered export entries: %+v", filteredExport.Entries)
	}
	filteredAnswer := filteredExport.Entries[0].Answers[0]
	if filteredAnswer.Weight != 2 || filteredAnswer.Count != 2 || filteredAnswer.PassCount != 2 || filteredAnswer.FailCount != 0 {
		t.Fatalf("unexpected filtered answer aggregates: %+v", filteredAnswer)
	}
	if !filteredAnswer.FirstRecordedAt.Equal(middle) || !filteredAnswer.LastRecordedAt.Equal(middle) {
		t.Fatalf("expected filtered timestamps to reflect only base-good-1 (%v), got first=%v last=%v",
			middle, filteredAnswer.FirstRecordedAt, filteredAnswer.LastRecordedAt)
	}
	if len(filteredAnswer.Sources) != 1 || len(filteredAnswer.Sources[0].SampleIDs) != 2 ||
		filteredAnswer.Sources[0].SampleIDs[0] != "s-1" || filteredAnswer.Sources[0].SampleIDs[1] != "s-2" {
		t.Fatalf("expected sorted deduplicated SampleIDs [s-1 s-2], got %+v", filteredAnswer.Sources)
	}

	// RemoveRun removes base-bad in place, pruning badOnlyRequest and recomputing sharedRequest.
	if store.RemoveRun("") {
		t.Fatalf("expected RemoveRun(\"\") to return false")
	}
	if store.RemoveRun("nonexistent") {
		t.Fatalf("expected RemoveRun(\"nonexistent\") to return false")
	}
	if !store.RemoveRun("base-bad") {
		t.Fatalf("expected RemoveRun(\"base-bad\") to return true")
	}
	if store.RemoveRun("base-bad") {
		t.Fatalf("expected second RemoveRun(\"base-bad\") to return false")
	}
	if store.HasRun("base-bad") {
		t.Fatalf("expected HasRun(\"base-bad\")=false after RemoveRun")
	}
	if store.KeyCount() != 2 {
		t.Fatalf("expected KeyCount=2 after removing base-bad (shared + unattributed), got %d", store.KeyCount())
	}

	afterRemoveLookup, err := store.Lookup(sharedRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"})
	if err != nil || !afterRemoveLookup.Hit {
		t.Fatalf("expected hit on sharedRequest after removing base-bad, got hit=%v err=%v", afterRemoveLookup.Hit, err)
	}
	if afterRemoveLookup.Response.Text != "good-answer" || afterRemoveLookup.CandidateCount != 1 || afterRemoveLookup.TotalWeight != 2 {
		t.Fatalf("expected only good-answer (count=1 weight=2) after RemoveRun, got text=%q count=%d weight=%d",
			afterRemoveLookup.Response.Text, afterRemoveLookup.CandidateCount, afterRemoveLookup.TotalWeight)
	}
	badAfterRemoveLookup, err := store.Lookup(badOnlyRequest, LookupContext{RunID: "pr-1", SampleID: "s-1"})
	if err != nil || badAfterRemoveLookup.Hit {
		t.Fatalf("expected badOnlyRequest to miss after RemoveRun, got hit=%v err=%v", badAfterRemoveLookup.Hit, err)
	}
}

func TestStoreImportAndMergeRecordingsAreIdempotent(t *testing.T) {
	request := Request{
		Model:    "google/gemini-2.5-flash",
		Messages: []Message{{Role: "user", Text: "diagnose cluster"}},
	}

	buildRunRecording := func(runID string, answerText string, outcome Outcome) Recording {
		runStore := NewStore(ExactNormalizer())
		if _, err := runStore.Record(request, Response{StatusCode: 200, Text: answerText}, RecordMetadata{
			RunID:    runID,
			SampleID: "sample-1",
			TaskID:   "task-1",
			Outcome:  outcome,
		}); err != nil {
			t.Fatalf("Record(%s) failed: %v", runID, err)
		}
		return runStore.Export()
	}

	recordingOne := buildRunRecording("base-1", "answer-A", OutcomePass)
	recordingTwo := buildRunRecording("base-2", "answer-A", OutcomePass)
	recordingThree := buildRunRecording("base-3", "answer-B", OutcomeFail)

	// Importing the same single-run recording twice does not double-count weight or counts.
	targetStore := NewStore(ExactNormalizer())
	if err := targetStore.Import(recordingOne); err != nil {
		t.Fatalf("first Import(recordingOne) failed: %v", err)
	}
	if err := targetStore.Import(recordingOne); err != nil {
		t.Fatalf("second Import(recordingOne) failed: %v", err)
	}
	// Importing a store's own Export is also idempotent.
	if err := targetStore.Import(targetStore.Export()); err != nil {
		t.Fatalf("self Import failed: %v", err)
	}

	exportedAfterDuplicate := targetStore.Export()
	if len(exportedAfterDuplicate.RunIDs) != 1 || exportedAfterDuplicate.RunIDs[0] != "base-1" {
		t.Fatalf("expected RunIDs [base-1], got %v", exportedAfterDuplicate.RunIDs)
	}
	answer := exportedAfterDuplicate.Entries[0].Answers[0]
	if answer.Weight != 1 || answer.Count != 1 || answer.PassCount != 1 || len(answer.Sources) != 1 {
		t.Fatalf("duplicate Import must not double-count: %+v", answer)
	}

	// MergeRecordings is idempotent when a recording is passed multiple times.
	mergedOnce, err := MergeRecordings(recordingOne, recordingTwo)
	if err != nil {
		t.Fatalf("MergeRecordings(recordingOne, recordingTwo) failed: %v", err)
	}
	mergedWithDuplicate, err := MergeRecordings(recordingOne, recordingTwo, recordingOne, recordingTwo)
	if err != nil {
		t.Fatalf("MergeRecordings(recordingOne, recordingTwo, recordingOne, recordingTwo) failed: %v", err)
	}
	bytesOnce, err := MarshalRecording(mergedOnce)
	if err != nil {
		t.Fatalf("MarshalRecording(mergedOnce) failed: %v", err)
	}
	bytesDuplicate, err := MarshalRecording(mergedWithDuplicate)
	if err != nil {
		t.Fatalf("MarshalRecording(mergedWithDuplicate) failed: %v", err)
	}
	if !bytes.Equal(bytesOnce, bytesDuplicate) {
		t.Fatalf("expected identical serialized recordings for duplicate merges:\nonce:\n%s\nduplicate:\n%s", string(bytesOnce), string(bytesDuplicate))
	}

	// Partial-overlap merges (base-1+base-2 merged with base-2+base-3) skip base-2 and add base-3.
	mergedTwoThree, err := MergeRecordings(recordingTwo, recordingThree)
	if err != nil {
		t.Fatalf("MergeRecordings(recordingTwo, recordingThree) failed: %v", err)
	}
	mergedAllThree, err := MergeRecordings(mergedOnce, mergedTwoThree)
	if err != nil {
		t.Fatalf("MergeRecordings(mergedOnce, mergedTwoThree) failed: %v", err)
	}
	if len(mergedAllThree.RunIDs) != 3 || mergedAllThree.RunIDs[0] != "base-1" || mergedAllThree.RunIDs[1] != "base-2" || mergedAllThree.RunIDs[2] != "base-3" {
		t.Fatalf("expected RunIDs [base-1 base-2 base-3], got %v", mergedAllThree.RunIDs)
	}
	for _, mergedAnswer := range mergedAllThree.Entries[0].Answers {
		switch mergedAnswer.Response.Text {
		case "answer-A":
			if mergedAnswer.Weight != 2 || mergedAnswer.Count != 2 || len(mergedAnswer.Sources) != 2 {
				t.Fatalf("expected answer-A weight=2 (base-1 + base-2 without double-counting base-2), got %+v", mergedAnswer)
			}
		case "answer-B":
			if mergedAnswer.Weight != 1 || mergedAnswer.Count != 1 || len(mergedAnswer.Sources) != 1 || mergedAnswer.Sources[0].RunID != "base-3" {
				t.Fatalf("expected answer-B weight=1 from base-3, got %+v", mergedAnswer)
			}
		default:
			t.Fatalf("unexpected answer %+v", mergedAnswer)
		}
	}

	// Legacy recording with top-level RunIDs and no per-answer Sources is also idempotent on repeated Import.
	legacyRecording := Recording{
		SchemaVersion:     CurrentRecordingSchemaVersion,
		NormalizerVersion: ExactNormalizer().Version(),
		RunIDs:            []string{"base-legacy"},
		Entries: []KeyEntry{
			{
				Key:               recordingOne.Entries[0].Key,
				NormalizerVersion: ExactNormalizer().Version(),
				NormalizedRequest: recordingOne.Entries[0].NormalizedRequest,
				Answers: []AnswerEntry{
					{
						ResponseHash: recordingOne.Entries[0].Answers[0].ResponseHash,
						Response:     recordingOne.Entries[0].Answers[0].Response,
						Weight:       2,
						Count:        2,
					},
				},
			},
		},
	}
	legacyStore := NewStore(ExactNormalizer())
	if err := legacyStore.Import(legacyRecording); err != nil {
		t.Fatalf("first Import(legacy) failed: %v", err)
	}
	if err := legacyStore.Import(legacyRecording); err != nil {
		t.Fatalf("second Import(legacy) failed: %v", err)
	}
	legacyExport := legacyStore.Export()
	if legacyExport.Entries[0].Answers[0].Weight != 2 {
		t.Fatalf("expected legacy recording weight=2 after duplicate import, got %d", legacyExport.Entries[0].Answers[0].Weight)
	}

	// Empty recording carrying RunIDs still tracks merged Run IDs cleanly.
	emptyRunRecording := Recording{
		SchemaVersion:     CurrentRecordingSchemaVersion,
		NormalizerVersion: ExactNormalizer().Version(),
		RunIDs:            []string{"base-empty"},
		Entries:           []KeyEntry{},
	}
	if err := legacyStore.Import(emptyRunRecording); err != nil {
		t.Fatalf("Import(emptyRunRecording) failed: %v", err)
	}
	if !legacyStore.HasRun("base-empty") {
		t.Fatalf("expected HasRun(\"base-empty\")=true after importing empty recording")
	}
}

func TestUnmarshalRecordingValidationErrors(t *testing.T) {
	cases := []struct {
		name string
		json string
	}{
		{"unsupportedSchema", `{"schemaVersion":99,"normalizerVersion":"v1:exact","entries":[]}`},
		{"missingNormalizerVersion", `{"schemaVersion":1,"entries":[]}`},
		{"emptyRunID", `{"schemaVersion":1,"normalizerVersion":"v1:exact","runIds":[""],"entries":[]}`},
		{"emptyKey", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"","answers":[{"responseHash":"h","response":{"text":"ok"},"weight":1}]}]}`},
		{"noAnswers", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"k","answers":[]}]}`},
		{"zeroWeight", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"k","answers":[{"responseHash":"h","response":{"text":"ok"},"weight":0}]}]}`},
		{"invalidStoredResponse", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"k","answers":[{"responseHash":"h","response":{"statusCode":500,"text":"boom"},"weight":1}]}]}`},
		{"nonPositiveSourceWeight", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"k","answers":[{"responseHash":"h","response":{"text":"ok"},"weight":1,"sources":[{"runId":"base-1","weight":0}]}]}]}`},
		{"duplicateSourceRunID", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"k","answers":[{"responseHash":"h","response":{"text":"ok"},"weight":2,"sources":[{"runId":"base-1","weight":1},{"runId":"base-1","weight":1}]}]}]}`},
		{"mismatchedSourceWeightSum", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[{"key":"k","answers":[{"responseHash":"h","response":{"text":"ok"},"weight":3,"sources":[{"runId":"base-1","weight":1}]}]}]}`},
		{"trailingJSON", `{"schemaVersion":1,"normalizerVersion":"v1:exact","entries":[]}{"extra":1}`},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := UnmarshalRecording([]byte(testCase.json))
			if !errors.Is(err, ErrInvalidRecording) {
				t.Fatalf("expected ErrInvalidRecording for %s, got %v", testCase.name, err)
			}
		})
	}
}

func TestMergeRecordingsRejectsMismatchedNormalizerVersions(t *testing.T) {
	storeV1 := NewStore(ExactNormalizer())
	normalizerV2, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}
	storeV2 := NewStore(normalizerV2)

	_, err = MergeRecordings(storeV1.Export(), storeV2.Export())
	if !errors.Is(err, ErrInvalidRecording) {
		t.Fatalf("expected ErrInvalidRecording on version mismatch, got %v", err)
	}
}

func TestStoreConcurrentAccessIsRaceFree(t *testing.T) {
	normalizer, err := DefaultNormalizer()
	if err != nil {
		t.Fatalf("DefaultNormalizer failed: %v", err)
	}
	store := NewStore(normalizer)

	var waitGroup sync.WaitGroup
	for worker := 0; worker < 8; worker++ {
		waitGroup.Add(1)
		go func(workerID int) {
			defer waitGroup.Done()
			for step := 0; step < 25; step++ {
				request := Request{
					Model:    "google/gemini-2.5-flash",
					Messages: []Message{{Role: "user", Text: fmt.Sprintf("step %d id 550e8400-e29b-41d4-a716-%012d", step%5, workerID*100+step)}},
				}
				_, _ = store.Record(request, Response{StatusCode: 200, Text: fmt.Sprintf("reply-%d", workerID%3)}, RecordMetadata{
					RunID:    fmt.Sprintf("run-%d", workerID),
					SampleID: fmt.Sprintf("sample-%d", step),
					TaskID:   fmt.Sprintf("task-%d", step%2),
					Outcome:  OutcomePass,
				})
				_, _ = store.Lookup(request, LookupContext{RunID: fmt.Sprintf("run-%d", workerID), SampleID: fmt.Sprintf("sample-%d", step)})
				_, _ = store.Lookup(request, LookupContext{RunID: fmt.Sprintf("run-%d", workerID), SampleID: fmt.Sprintf("sample-%d", step)}, WithAllowedRuns(fmt.Sprintf("run-%d", workerID)))
				missRequest := Request{Model: "google/gemini-2.5-flash", Messages: []Message{{Role: "user", Text: "unrecorded miss"}}}
				_, _ = store.Lookup(missRequest, LookupContext{RunID: "miss", SampleID: "0"})
				_, _ = store.DiagnoseMiss(missRequest)
				_ = store.RunIDs()
				_ = store.HasRun(fmt.Sprintf("run-%d", workerID))
				_ = store.FilterRuns(fmt.Sprintf("run-%d", workerID))
				exported := store.Export()
				_ = store.Import(exported)
			}
		}(worker)
	}
	waitGroup.Wait()

	if store.KeyCount() != 5 {
		t.Fatalf("expected 5 distinct normalized keys, got %d", store.KeyCount())
	}
}
