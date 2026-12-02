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
	"net/url"
	"sort"
	"strings"
)

// BuildHTTPRequest constructs a normalized-key replay.Request from a provider HTTP
// model generation request (Gemini, OpenAI, Anthropic, or compatible JSON endpoints).
// Secret query parameters such as "key" are stripped before building the request so
// credentials never enter the replay key or diagnostics.
func BuildHTTPRequest(method string, rawPath string, rawQuery string, fallbackModel string, body []byte) (Request, error) {
	trimmedBody := bytes.TrimSpace(body)
	if len(trimmedBody) == 0 {
		return Request{}, fmt.Errorf("empty HTTP model request body")
	}

	decoded, err := decodeJSONValue(trimmedBody)
	if err != nil {
		return Request{}, fmt.Errorf("decode HTTP model request body: %w", err)
	}

	bodyMap, ok := decoded.(map[string]any)
	if !ok {
		return Request{}, fmt.Errorf("HTTP model request body must be a JSON object")
	}

	model := extractModelFromHTTPRequest(rawPath, bodyMap, fallbackModel)

	modelConfig := map[string]any{
		"executionPath": ExecutionPathServicePortal,
		"method":        strings.ToUpper(strings.TrimSpace(method)),
		"path":          rawPath,
	}
	if sanitizedQuery := sanitizeModelQuery(rawQuery); sanitizedQuery != "" {
		modelConfig["query"] = sanitizedQuery
	}

	return Request{
		Model:       model,
		ModelConfig: modelConfig,
		Extra:       bodyMap,
	}, nil
}

// IsStreamingRequest reports whether an HTTP model request asks for a streaming
// response (for example Gemini streamGenerateContent / alt=sse or JSON "stream": true).
func IsStreamingRequest(rawPath string, rawQuery string, body []byte) bool {
	lowerPath := strings.ToLower(rawPath)
	if strings.Contains(lowerPath, "streamgeneratecontent") {
		return true
	}
	if strings.TrimSpace(rawQuery) != "" {
		values, err := url.ParseQuery(rawQuery)
		if err != nil {
			lowerQuery := strings.ToLower(rawQuery)
			if strings.Contains(lowerQuery, "alt=sse") {
				return true
			}
		} else if strings.EqualFold(strings.TrimSpace(values.Get("alt")), "sse") {
			return true
		}
	}
	var envelope struct {
		Stream bool `json:"stream"`
	}
	if len(bytes.TrimSpace(body)) > 0 && json.Unmarshal(body, &envelope) == nil && envelope.Stream {
		return true
	}
	return false
}

// ExtractTokenUsageFromRawBody parses token usage counts from Gemini, OpenAI, or
// Anthropic JSON model response bodies.
func ExtractTokenUsageFromRawBody(rawBody []byte) TokenUsage {
	trimmed := bytes.TrimSpace(rawBody)
	if len(trimmed) == 0 {
		return TokenUsage{}
	}
	var envelope struct {
		UsageMetadata *struct {
			PromptTokenCount     int `json:"promptTokenCount"`
			CandidatesTokenCount int `json:"candidatesTokenCount"`
			TotalTokenCount      int `json:"totalTokenCount"`
		} `json:"usageMetadata"`
		Usage *struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
			InputTokens      int `json:"input_tokens"`
			OutputTokens     int `json:"output_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(trimmed, &envelope); err != nil {
		return TokenUsage{}
	}

	var usage TokenUsage
	if envelope.UsageMetadata != nil {
		usage.InputTokens = max(envelope.UsageMetadata.PromptTokenCount, 0)
		usage.OutputTokens = max(envelope.UsageMetadata.CandidatesTokenCount, 0)
		usage.TotalTokens = max(envelope.UsageMetadata.TotalTokenCount, 0)
	} else if envelope.Usage != nil {
		if envelope.Usage.PromptTokens > 0 || envelope.Usage.CompletionTokens > 0 {
			usage.InputTokens = max(envelope.Usage.PromptTokens, 0)
			usage.OutputTokens = max(envelope.Usage.CompletionTokens, 0)
		} else {
			usage.InputTokens = max(envelope.Usage.InputTokens, 0)
			usage.OutputTokens = max(envelope.Usage.OutputTokens, 0)
		}
		usage.TotalTokens = max(envelope.Usage.TotalTokens, 0)
	}
	if usage.TotalTokens == 0 && (usage.InputTokens > 0 || usage.OutputTokens > 0) {
		usage.TotalTokens = usage.InputTokens + usage.OutputTokens
	}
	return usage
}

func extractModelFromHTTPRequest(rawPath string, bodyMap map[string]any, fallbackModel string) string {
	if rawModel, ok := bodyMap["model"].(string); ok && strings.TrimSpace(rawModel) != "" {
		return strings.TrimSpace(rawModel)
	}
	if idx := strings.Index(rawPath, "/models/"); idx >= 0 {
		remainder := rawPath[idx+len("/models/"):]
		if colonIdx := strings.Index(remainder, ":"); colonIdx > 0 {
			return strings.TrimSpace(remainder[:colonIdx])
		}
		if slashIdx := strings.Index(remainder, "/"); slashIdx > 0 {
			return strings.TrimSpace(remainder[:slashIdx])
		}
		if strings.TrimSpace(remainder) != "" {
			return strings.TrimSpace(remainder)
		}
	}
	return strings.TrimSpace(fallbackModel)
}

func sanitizeModelQuery(rawQuery string) string {
	if strings.TrimSpace(rawQuery) == "" {
		return ""
	}
	values, err := url.ParseQuery(rawQuery)
	if err != nil {
		return ""
	}
	for param := range values {
		if strings.EqualFold(param, "key") || strings.EqualFold(param, "api_key") {
			delete(values, param)
		}
	}
	if len(values) == 0 {
		return ""
	}
	keys := make([]string, 0, len(values))
	for param := range values {
		keys = append(keys, param)
	}
	sort.Strings(keys)
	normalized := url.Values{}
	for _, param := range keys {
		copied := append([]string(nil), values[param]...)
		sort.Strings(copied)
		normalized[param] = copied
	}
	return normalized.Encode()
}
