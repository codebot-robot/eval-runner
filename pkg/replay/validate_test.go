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
	"testing"
)

func TestValidateResponseAcceptsValidResponses(t *testing.T) {
	cases := []struct {
		name     string
		response Response
	}{
		{
			name:     "inProcessTextOnly",
			response: Response{Text: "Done."},
		},
		{
			name: "http200WithToolCall",
			response: Response{
				StatusCode:   200,
				FinishReason: "tool_calls",
				ToolCalls:    []ToolCall{{ID: "call_1", Command: "ls -la"}},
			},
		},
		{
			name: "openAIValidRawBody",
			response: Response{
				StatusCode: 200,
				RawBody:    json.RawMessage(`{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}]}`),
			},
		},
		{
			name: "geminiValidRawBody",
			response: Response{
				StatusCode: 200,
				RawBody:    json.RawMessage(`{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"ok"}]}}]}`),
			},
		},
		{
			name: "anthropicValidRawBody",
			response: Response{
				StatusCode: 200,
				RawBody:    json.RawMessage(`{"stop_reason":"end_turn","content":[{"type":"text","text":"ok"}]}`),
			},
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			if err := ValidateResponse(testCase.response); err != nil {
				t.Fatalf("expected valid response for %s, got error: %v", testCase.name, err)
			}
		})
	}
}

func TestValidateResponseRejectsInvalidResponses(t *testing.T) {
	cases := []struct {
		name     string
		response Response
	}{
		{"status400", Response{StatusCode: 400, Text: "bad request"}},
		{"status429", Response{StatusCode: 429, Text: "rate limited"}},
		{"status500", Response{StatusCode: 500, Text: "internal error"}},
		{"status204", Response{StatusCode: 204, Text: "no content"}},
		{"explicitError", Response{StatusCode: 200, Error: "context deadline exceeded", Text: "partial"}},
		{"explicitTruncated", Response{StatusCode: 200, Truncated: true, Text: "cut off"}},
		{"explicitFiltered", Response{StatusCode: 200, Filtered: true, Text: "blocked"}},
		{"finishReasonLength", Response{StatusCode: 200, FinishReason: "length", Text: "cut off"}},
		{"finishReasonMaxTokens", Response{StatusCode: 200, FinishReason: "MAX_TOKENS", Text: "cut off"}},
		{"finishReasonContentFilter", Response{StatusCode: 200, FinishReason: "content_filter", Text: "blocked"}},
		{"finishReasonSafety", Response{StatusCode: 200, FinishReason: "SAFETY", Text: "blocked"}},
		{"finishReasonRecitation", Response{StatusCode: 200, FinishReason: "RECITATION", Text: "blocked"}},
		{"finishReasonRefusal", Response{StatusCode: 200, FinishReason: "refusal", Text: "cannot comply"}},
		{"finishReasonError", Response{StatusCode: 200, FinishReason: "error", Text: "failed"}},
		{"finishReasonMalformedFunctionCall", Response{StatusCode: 200, FinishReason: "MALFORMED_FUNCTION_CALL", Text: "bad"}},
		{"emptyResponse", Response{StatusCode: 200}},
		{"malformedRawBody", Response{StatusCode: 200, RawBody: json.RawMessage(`{not-json`)}},
		{"rawBodyErrorObject", Response{StatusCode: 200, RawBody: json.RawMessage(`{"error":{"message":"overloaded"}}`)}},
		{"rawBodyOpenAITruncated", Response{StatusCode: 200, RawBody: json.RawMessage(`{"choices":[{"finish_reason":"length","message":{"content":"partial"}}]}`)}},
		{"rawBodyOpenAIFiltered", Response{StatusCode: 200, RawBody: json.RawMessage(`{"choices":[{"finish_reason":"content_filter","message":{"content":""}}]}`)}},
		{"rawBodyGeminiTruncated", Response{StatusCode: 200, RawBody: json.RawMessage(`{"candidates":[{"finishReason":"MAX_TOKENS","content":{"parts":[{"text":"partial"}]}}]}`)}},
		{"rawBodyGeminiFiltered", Response{StatusCode: 200, RawBody: json.RawMessage(`{"candidates":[{"finishReason":"SAFETY"}]}`)}},
		{"rawBodyGeminiPromptBlocked", Response{StatusCode: 200, RawBody: json.RawMessage(`{"promptFeedback":{"blockReason":"SAFETY"}}`)}},
		{"rawBodyAnthropicTruncated", Response{StatusCode: 200, RawBody: json.RawMessage(`{"stop_reason":"max_tokens","content":[{"type":"text","text":"partial"}]}`)}},
		{"rawBodyAnthropicRefusal", Response{StatusCode: 200, RawBody: json.RawMessage(`{"stop_reason":"refusal","content":[{"type":"text","text":"no"}]}`)}},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			err := ValidateResponse(testCase.response)
			if !errors.Is(err, ErrInvalidResponse) {
				t.Fatalf("expected ErrInvalidResponse for %s, got %v", testCase.name, err)
			}
		})
	}
}
