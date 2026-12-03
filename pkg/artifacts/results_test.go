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

package artifacts

import (
	"reflect"
	"strings"
	"testing"
)

func TestParseSandboxResults_ValidExample(t *testing.T) {
	data := []byte(`{"schemaVersion": 1, "samples": [{"id": "sample-1", "passed": true, "score": 1.0, "message": ""}]}`)

	aggregate, summaries, err := ParseSandboxResults(data)
	if err != nil {
		t.Fatalf("ParseSandboxResults failed: %v", err)
	}

	if aggregate.Samples != 1 {
		t.Errorf("Expected 1 sample, got %d", aggregate.Samples)
	}
	if aggregate.Successes != 1 {
		t.Errorf("Expected 1 success, got %d", aggregate.Successes)
	}
	if aggregate.MeanScore == nil || *aggregate.MeanScore != 1.0 {
		t.Errorf("Expected meanScore 1.0, got %v", aggregate.MeanScore)
	}
	if len(summaries) != 1 {
		t.Fatalf("Expected 1 summary, got %d", len(summaries))
	}
	if summaries[0].ID != "sample-1" {
		t.Errorf("Expected summary ID 'sample-1', got %q", summaries[0].ID)
	}
	if summaries[0].Status != "pass" {
		t.Errorf("Expected summary Status 'pass', got %q", summaries[0].Status)
	}
	if summaries[0].Score == nil || *summaries[0].Score != 1.0 {
		t.Errorf("Expected summary Score 1.0, got %v", summaries[0].Score)
	}
}

func TestParseSandboxResults_MultipleSamplesWithDefaults(t *testing.T) {
	data := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "s1", "passed": true},
			{"id": "s2", "passed": false},
			{"id": "s3", "passed": false, "score": 0.5, "message": "partial credit"}
		]
	}`)

	aggregate, summaries, err := ParseSandboxResults(data)
	if err != nil {
		t.Fatalf("ParseSandboxResults failed: %v", err)
	}

	if aggregate.Samples != 3 {
		t.Errorf("Expected 3 samples, got %d", aggregate.Samples)
	}
	if aggregate.Successes != 1 {
		t.Errorf("Expected 1 success, got %d", aggregate.Successes)
	}
	// Scores are 1.0, 0.0, 0.5 -> sum 1.5 -> mean 0.5
	if aggregate.MeanScore == nil || *aggregate.MeanScore != 0.5 {
		t.Errorf("Expected meanScore 0.5, got %v", aggregate.MeanScore)
	}

	expectedStatuses := []string{"pass", "fail", "fail"}
	expectedScores := []float64{1.0, 0.0, 0.5}
	for i, summary := range summaries {
		if summary.Status != expectedStatuses[i] {
			t.Errorf("Summary %d: expected status %q, got %q", i, expectedStatuses[i], summary.Status)
		}
		if summary.Score == nil || *summary.Score != expectedScores[i] {
			t.Errorf("Summary %d: expected score %f, got %v", i, expectedScores[i], summary.Score)
		}
	}
}

func TestParseSandboxResults_RejectsWrongSchemaVersion(t *testing.T) {
	data := []byte(`{"schemaVersion": 2, "samples": [{"id": "sample-1", "passed": true}]}`)

	_, _, err := ParseSandboxResults(data)
	if err == nil {
		t.Fatalf("Expected error for schemaVersion 2, got nil")
	}
	if !strings.Contains(err.Error(), "unsupported results schemaVersion 2") {
		t.Errorf("Expected error to mention unsupported schemaVersion 2, got: %v", err)
	}
}

func TestParseSandboxResults_RejectsMalformedJSON(t *testing.T) {
	data := []byte(`{"schemaVersion": 1, "samples": [bad json]}`)

	_, _, err := ParseSandboxResults(data)
	if err == nil {
		t.Fatalf("Expected error for malformed JSON, got nil")
	}
	if !strings.Contains(err.Error(), "failed to unmarshal results JSON") {
		t.Errorf("Expected unmarshal error, got: %v", err)
	}
}

func TestParseSandboxResults_RejectsEmptyData(t *testing.T) {
	_, _, err := ParseSandboxResults([]byte("   "))
	if err == nil {
		t.Fatalf("Expected error for empty data, got nil")
	}
	if !strings.Contains(err.Error(), "empty results data") {
		t.Errorf("Expected empty results data error, got: %v", err)
	}
}

func TestParseSandboxResults_RejectsMissingPassedField(t *testing.T) {
	data := []byte(`{"schemaVersion": 1, "samples": [{"id": "sample-1", "score": 1.0}]}`)

	_, _, err := ParseSandboxResults(data)
	if err == nil {
		t.Fatalf("Expected error for missing passed field, got nil")
	}
	if !strings.Contains(err.Error(), "missing required 'passed' field") {
		t.Errorf("Expected missing passed field error, got: %v", err)
	}
}

func TestParseSandboxResults_RejectsOutOfRangeScore(t *testing.T) {
	data := []byte(`{"schemaVersion": 1, "samples": [{"id": "sample-1", "passed": true, "score": 1.5}]}`)

	_, _, err := ParseSandboxResults(data)
	if err == nil {
		t.Fatalf("Expected error for score out of range, got nil")
	}
	if !strings.Contains(err.Error(), "out of range [0, 1]") {
		t.Errorf("Expected out of range error, got: %v", err)
	}
}

func TestParseSandboxResults_RejectsEmptyID(t *testing.T) {
	data := []byte(`{"schemaVersion": 1, "samples": [{"id": "  ", "passed": true}]}`)

	_, _, err := ParseSandboxResults(data)
	if err == nil {
		t.Fatalf("Expected error for empty id, got nil")
	}
	if !strings.Contains(err.Error(), "empty id") {
		t.Errorf("Expected empty id error, got: %v", err)
	}
}

func TestClassifyArtifact(t *testing.T) {
	testCases := []struct {
		name         string
		data         []byte
		expectedKind ArtifactKind
	}{
		{
			name:         "EmptyBytes",
			data:         []byte(""),
			expectedKind: ArtifactKindUnknown,
		},
		{
			name:         "WhitespaceOnly",
			data:         []byte("   \n\t  "),
			expectedKind: ArtifactKindUnknown,
		},
		{
			name:         "ResultsFileSchemaVersion1",
			data:         []byte(`{"schemaVersion": 1, "samples": [{"id": "sample-1", "passed": true}]}`),
			expectedKind: ArtifactKindResultsFile,
		},
		{
			name:         "ResultsFileSchemaVersion2",
			data:         []byte(`{"schemaVersion": 2, "samples": []}`),
			expectedKind: ArtifactKindResultsFile,
		},
		{
			name:         "InspectLogVersion2",
			data:         []byte(`{"version": 2, "eval": {"task": "test"}, "samples": []}`),
			expectedKind: ArtifactKindInspectLog,
		},
		{
			name:         "GenericJSONWithoutSchemaVersion",
			data:         []byte(`{"name": "eval", "samples": []}`),
			expectedKind: ArtifactKindInspectLog,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			actualKind := ClassifyArtifact(testCase.data)
			if actualKind != testCase.expectedKind {
				t.Errorf("expected %q, got %q", testCase.expectedKind, actualKind)
			}
		})
	}
}

func TestParseResultsSamples_Valid(t *testing.T) {
	data := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "sample-1", "passed": true, "score": 1.0, "message": "all tests passed"},
			{"id": "sample-2", "passed": false, "message": "assertion error"},
			{"id": "sample-3", "passed": true},
			{"id": "sample-4", "passed": false, "score": 0.5, "message": "partial credit"}
		]
	}`)

	parsedSamples, err := ParseResultsSamples(data)
	if err != nil {
		t.Fatalf("ParseResultsSamples failed: %v", err)
	}

	if len(parsedSamples) != 4 {
		t.Fatalf("expected 4 samples, got %d", len(parsedSamples))
	}

	// sample-1
	if parsedSamples[0].ID != "sample-1" || parsedSamples[0].Status != "pass" || !parsedSamples[0].HasScore ||
		parsedSamples[0].Score == nil || *parsedSamples[0].Score != 1.0 || parsedSamples[0].ScoreStr != "1.00" ||
		parsedSamples[0].Explanation != "all tests passed" {
		t.Errorf("sample-1 mismatch: %+v", parsedSamples[0])
	}

	// sample-2 (default score for failed sample is 0.0)
	if parsedSamples[1].ID != "sample-2" || parsedSamples[1].Status != "fail" || !parsedSamples[1].HasScore ||
		parsedSamples[1].Score == nil || *parsedSamples[1].Score != 0.0 || parsedSamples[1].ScoreStr != "0.00" ||
		parsedSamples[1].Explanation != "assertion error" {
		t.Errorf("sample-2 mismatch: %+v", parsedSamples[1])
	}

	// sample-3 (default score for passed sample is 1.0, empty message)
	if parsedSamples[2].ID != "sample-3" || parsedSamples[2].Status != "pass" || !parsedSamples[2].HasScore ||
		parsedSamples[2].Score == nil || *parsedSamples[2].Score != 1.0 || parsedSamples[2].ScoreStr != "1.00" ||
		parsedSamples[2].Explanation != "" {
		t.Errorf("sample-3 mismatch: %+v", parsedSamples[2])
	}

	// sample-4 (explicit score 0.5 with passed: false)
	if parsedSamples[3].ID != "sample-4" || parsedSamples[3].Status != "fail" || !parsedSamples[3].HasScore ||
		parsedSamples[3].Score == nil || *parsedSamples[3].Score != 0.5 || parsedSamples[3].ScoreStr != "0.50" ||
		parsedSamples[3].Explanation != "partial credit" {
		t.Errorf("sample-4 mismatch: %+v", parsedSamples[3])
	}
}

func TestParseResultsSamples_TranscriptAndUsage(t *testing.T) {
	data := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{
				"id": "hello-world",
				"passed": true,
				"score": 1.0,
				"message": "all assertions passed",
				"input": "Create /app/hello.txt",
				"output": "Created /app/hello.txt.",
				"latencySeconds": 12.5,
				"inputTokens": 1200,
				"outputTokens": 350,
				"transcript": [
					{"kind": "user", "content": "Create /app/hello.txt"},
					{"kind": "tool_call", "content": "echo hello > /app/hello.txt"},
					{"kind": "tool", "content": ""},
					{"kind": "assistant", "content": "Created /app/hello.txt."}
				]
			},
			{"id": "minimal", "passed": false}
		]
	}`)

	parsedSamples, err := ParseResultsSamples(data)
	if err != nil {
		t.Fatalf("ParseResultsSamples failed: %v", err)
	}

	fullScore := 1.0
	fullLatency := 12.5
	minimalScore := 0.0
	expected := []ParsedInspectSample{
		{
			ID:           "hello-world",
			Status:       "pass",
			Score:        &fullScore,
			HasScore:     true,
			ScoreStr:     "1.00",
			Input:        "Create /app/hello.txt",
			Explanation:  "all assertions passed",
			Output:       "Created /app/hello.txt.",
			Latency:      &fullLatency,
			TotalTokens:  1550,
			InputTokens:  1200,
			OutputTokens: 350,
			Transcript: []InspectTranscriptRow{
				{Kind: "user", Content: "Create /app/hello.txt"},
				{Kind: "tool_call", Content: "echo hello > /app/hello.txt"},
				{Kind: "tool", Content: ""},
				{Kind: "assistant", Content: "Created /app/hello.txt."},
			},
		},
		{
			ID:       "minimal",
			Status:   "fail",
			Score:    &minimalScore,
			HasScore: true,
			ScoreStr: "0.00",
		},
	}

	if !reflect.DeepEqual(parsedSamples, expected) {
		t.Errorf("parsed samples mismatch:\ngot:  %+v\nwant: %+v", parsedSamples, expected)
	}
}

func TestParseResultsSamples_EmptySamples(t *testing.T) {
	data := []byte(`{"schemaVersion": 1, "samples": []}`)
	parsedSamples, err := ParseResultsSamples(data)
	if err != nil {
		t.Fatalf("expected nil error for empty samples, got %v", err)
	}
	if len(parsedSamples) != 0 {
		t.Errorf("expected 0 samples, got %d", len(parsedSamples))
	}
}

func TestParseResultsSamples_ValidationErrors(t *testing.T) {
	testCases := []struct {
		name          string
		data          []byte
		expectedError string
	}{
		{
			name:          "EmptyData",
			data:          []byte("   "),
			expectedError: "empty results data",
		},
		{
			name:          "MalformedJSON",
			data:          []byte("{invalid"),
			expectedError: "failed to unmarshal results JSON",
		},
		{
			name:          "WrongSchemaVersion",
			data:          []byte(`{"schemaVersion": 2, "samples": [{"id": "sample-1", "passed": true}]}`),
			expectedError: "unsupported results schemaVersion 2",
		},
		{
			name:          "EmptyID",
			data:          []byte(`{"schemaVersion": 1, "samples": [{"id": "", "passed": true}]}`),
			expectedError: "empty id",
		},
		{
			name:          "MissingPassed",
			data:          []byte(`{"schemaVersion": 1, "samples": [{"id": "sample-1", "score": 1.0}]}`),
			expectedError: "missing required 'passed' field",
		},
		{
			name:          "OutOfRangeScore",
			data:          []byte(`{"schemaVersion": 1, "samples": [{"id": "sample-1", "passed": true, "score": 1.5}]}`),
			expectedError: "out of range [0, 1]",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := ParseResultsSamples(testCase.data)
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", testCase.expectedError)
			}
			if !strings.Contains(err.Error(), testCase.expectedError) {
				t.Errorf("expected error containing %q, got: %v", testCase.expectedError, err)
			}
		})
	}
}

func TestParseSandboxResults_ExplicitSampleError(t *testing.T) {
	data := []byte(`{
		"schemaVersion": 1,
		"samples": [
			{"id": "sample-1", "passed": true, "output": "ok"},
			{
				"id": "sample-2",
				"passed": false,
				"error": "HTTP 429 RESOURCE_EXHAUSTED\nQuota exceeded for model gemini-2.5-pro",
				"output": "partial output"
			}
		]
	}`)

	aggregate, summaries, err := ParseSandboxResults(data)
	if err != nil {
		t.Fatalf("ParseSandboxResults failed: %v", err)
	}
	if aggregate.Samples != 2 || aggregate.Successes != 1 {
		t.Errorf("aggregate samples/successes = %d/%d, want 2/1", aggregate.Samples, aggregate.Successes)
	}
	if aggregate.ErrorSamples != 1 {
		t.Errorf("aggregate.ErrorSamples = %d, want 1", aggregate.ErrorSamples)
	}
	wantSummary := "HTTP 429 RESOURCE_EXHAUSTED Quota exceeded for model gemini-2.5-pro"
	if aggregate.ErrorSummary != wantSummary {
		t.Errorf("aggregate.ErrorSummary = %q, want %q", aggregate.ErrorSummary, wantSummary)
	}
	if summaries[0].Status != "pass" || summaries[0].Error != "" {
		t.Errorf("summary 0 = %+v, want pass with empty error", summaries[0])
	}
	if summaries[1].Status != "error" || summaries[1].Error != wantSummary {
		t.Errorf("summary 1 = %+v, want error with %q", summaries[1], wantSummary)
	}

	parsedSamples, err := ParseResultsSamples(data)
	if err != nil {
		t.Fatalf("ParseResultsSamples failed: %v", err)
	}
	if len(parsedSamples) != 2 {
		t.Fatalf("len(parsedSamples) = %d, want 2", len(parsedSamples))
	}
	if parsedSamples[1].Status != "error" || !strings.Contains(parsedSamples[1].Error, "HTTP 429 RESOURCE_EXHAUSTED") {
		t.Errorf("parsedSamples[1] = %+v, want error status and error text", parsedSamples[1])
	}
}

func TestParseSandboxResults_FallbackOutputErrorDetection(t *testing.T) {
	testCases := []struct {
		name             string
		passed           bool
		output           string
		wantErrorSamples int
		wantSummarySub   string
		wantStatus       string
	}{
		{
			name:             "FailedHTTP429",
			passed:           false,
			output:           "Running agent...\nError: HTTP 429 RESOURCE_EXHAUSTED: quota exceeded\nDone",
			wantErrorSamples: 1,
			wantSummarySub:   "HTTP 429 RESOURCE_EXHAUSTED",
			wantStatus:       "error",
		},
		{
			name:             "FailedHTTP503",
			passed:           false,
			output:           "google.genai.errors.ServerError: 503 UNAVAILABLE. model overloaded",
			wantErrorSamples: 1,
			wantSummarySub:   "503 UNAVAILABLE",
			wantStatus:       "error",
		},
		{
			name:             "FailedAPICallFailed",
			passed:           false,
			output:           "API call failed: upstream connection reset",
			wantErrorSamples: 1,
			wantSummarySub:   "API call failed",
			wantStatus:       "error",
		},
		{
			name:             "FailedOperationInterruptedRetrying",
			passed:           false,
			output:           "Operation interrupted: retrying API call (attempt 3)",
			wantErrorSamples: 1,
			wantSummarySub:   "Operation interrupted: retrying API call",
			wantStatus:       "error",
		},
		{
			name:             "FailedOperationInterruptedWaiting",
			passed:           false,
			output:           "Operation interrupted: waiting for model response",
			wantErrorSamples: 1,
			wantSummarySub:   "Operation interrupted: waiting for model response",
			wantStatus:       "error",
		},
		{
			name:             "PassingSampleWith429MentionNotMisclassified",
			passed:           true,
			output:           "HTTP 429 RESOURCE_EXHAUSTED means rate limited. Operation interrupted: retrying API call.",
			wantErrorSamples: 0,
			wantStatus:       "pass",
		},
		{
			name:             "OrdinaryWrongAnswerNotMisclassified",
			passed:           false,
			output:           "The answer is 42. The service was unavailable in 2020 and returned 429 items in 503 ms.",
			wantErrorSamples: 0,
			wantStatus:       "fail",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			passedLiteral := "false"
			if testCase.passed {
				passedLiteral = "true"
			}
			// Escape newlines and quotes for JSON string literal.
			escapedOutput := strings.ReplaceAll(testCase.output, "\n", `\n`)
			data := []byte(`{"schemaVersion": 1, "samples": [{"id": "s1", "passed": ` + passedLiteral + `, "output": "` + escapedOutput + `"}]}`)

			aggregate, summaries, err := ParseSandboxResults(data)
			if err != nil {
				t.Fatalf("ParseSandboxResults failed: %v", err)
			}
			if aggregate.ErrorSamples != testCase.wantErrorSamples {
				t.Errorf("aggregate.ErrorSamples = %d, want %d (summary=%q)", aggregate.ErrorSamples, testCase.wantErrorSamples, aggregate.ErrorSummary)
			}
			if testCase.wantSummarySub != "" && !strings.Contains(aggregate.ErrorSummary, testCase.wantSummarySub) {
				t.Errorf("aggregate.ErrorSummary = %q, want substring %q", aggregate.ErrorSummary, testCase.wantSummarySub)
			}
			if testCase.wantErrorSamples == 0 && aggregate.ErrorSummary != "" {
				t.Errorf("aggregate.ErrorSummary = %q, want empty", aggregate.ErrorSummary)
			}
			if summaries[0].Status != testCase.wantStatus {
				t.Errorf("summaries[0].Status = %q, want %q", summaries[0].Status, testCase.wantStatus)
			}

			parsedSamples, err := ParseResultsSamples(data)
			if err != nil {
				t.Fatalf("ParseResultsSamples failed: %v", err)
			}
			if parsedSamples[0].Status != testCase.wantStatus {
				t.Errorf("parsedSamples[0].Status = %q, want %q", parsedSamples[0].Status, testCase.wantStatus)
			}
		})
	}
}
