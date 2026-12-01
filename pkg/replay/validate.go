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
	"fmt"
	"strings"
)

var (
	truncatedFinishReasons = map[string]struct{}{
		"length":            {},
		"max_tokens":        {},
		"max_output_tokens": {},
		"truncated":         {},
	}

	filteredFinishReasons = map[string]struct{}{
		"content_filter":     {},
		"filtered":           {},
		"safety":             {},
		"recitation":         {},
		"blocklist":          {},
		"prohibited_content": {},
		"spii":               {},
		"image_safety":       {},
		"refusal":            {},
	}

	errorFinishReasons = map[string]struct{}{
		"error":                   {},
		"malformed_function_call": {},
		"unexpected_tool_call":    {},
		"timeout":                 {},
	}
)

// ValidateResponse checks whether a model response represents a complete,
// recordable answer. Non-200 HTTP responses, errors, truncated replies,
// safety-filtered replies, empty replies, and malformed JSON bodies are rejected
// with an error wrapping ErrInvalidResponse.
func ValidateResponse(response Response) error {
	if response.StatusCode != 0 && response.StatusCode != 200 {
		return fmt.Errorf("%w: non-200 status code %d", ErrInvalidResponse, response.StatusCode)
	}
	if strings.TrimSpace(response.Error) != "" {
		return fmt.Errorf("%w: response contains error: %s", ErrInvalidResponse, strings.TrimSpace(response.Error))
	}
	if response.Truncated {
		return fmt.Errorf("%w: response is truncated", ErrInvalidResponse)
	}
	if response.Filtered {
		return fmt.Errorf("%w: response is filtered", ErrInvalidResponse)
	}
	if err := validateFinishReason(response.FinishReason); err != nil {
		return err
	}

	trimmedRawBody := bytes.TrimSpace(response.RawBody)
	if response.Text == "" && len(response.ToolCalls) == 0 && len(trimmedRawBody) == 0 {
		return fmt.Errorf("%w: response has no text, tool calls, or raw body", ErrInvalidResponse)
	}

	if len(trimmedRawBody) > 0 {
		if err := validateRawBody(trimmedRawBody); err != nil {
			return err
		}
	}

	return nil
}

func validateFinishReason(finishReason string) error {
	normalized := strings.ToLower(strings.TrimSpace(finishReason))
	if normalized == "" {
		return nil
	}
	if _, truncated := truncatedFinishReasons[normalized]; truncated {
		return fmt.Errorf("%w: truncated finish reason %q", ErrInvalidResponse, finishReason)
	}
	if _, filtered := filteredFinishReasons[normalized]; filtered {
		return fmt.Errorf("%w: filtered finish reason %q", ErrInvalidResponse, finishReason)
	}
	if _, failed := errorFinishReasons[normalized]; failed {
		return fmt.Errorf("%w: error finish reason %q", ErrInvalidResponse, finishReason)
	}
	return nil
}

func validateRawBody(rawBody []byte) error {
	var envelope struct {
		Error      json.RawMessage `json:"error"`
		StopReason string          `json:"stop_reason"`
		Choices    []struct {
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Candidates []struct {
			FinishReason string `json:"finishReason"`
		} `json:"candidates"`
		PromptFeedback *struct {
			BlockReason string `json:"blockReason"`
		} `json:"promptFeedback"`
	}
	if err := json.Unmarshal(rawBody, &envelope); err != nil {
		return fmt.Errorf("%w: malformed raw JSON body: %v", ErrInvalidResponse, err)
	}
	if trimmedError := bytes.TrimSpace(envelope.Error); len(trimmedError) > 0 && !bytes.Equal(trimmedError, []byte("null")) {
		return fmt.Errorf("%w: raw JSON body contains error field", ErrInvalidResponse)
	}
	if envelope.PromptFeedback != nil && strings.TrimSpace(envelope.PromptFeedback.BlockReason) != "" {
		return fmt.Errorf("%w: raw JSON body prompt blocked (%s)", ErrInvalidResponse, envelope.PromptFeedback.BlockReason)
	}
	if err := validateFinishReason(envelope.StopReason); err != nil {
		return err
	}
	for _, choice := range envelope.Choices {
		if err := validateFinishReason(choice.FinishReason); err != nil {
			return err
		}
	}
	for _, candidate := range envelope.Candidates {
		if err := validateFinishReason(candidate.FinishReason); err != nil {
			return err
		}
	}
	return nil
}
