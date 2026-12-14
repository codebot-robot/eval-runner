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

// Package gemini implements a Gemini generate-content model client for the agent loop.
package gemini

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/modelclient"
)

const (
	defaultBaseURL               = "https://generativelanguage.googleapis.com"
	defaultHTTPTimeout           = 2 * time.Minute
	defaultEmptyCandidateBackoff = 1 * time.Second
	maxEmptyCandidateBackoff     = 60 * time.Second
	maxEmptyCandidateRetries     = 2
	maxErrorResponseBodyBytes    = 4096
	bashToolName                 = "bash"
	apiKeyHeaderName             = "x-goog-api-key"
)

var errEmptyCandidates = errors.New("gemini API returned empty candidates")

type emptyCandidatesError struct {
	message string
}

func (err emptyCandidatesError) Error() string {
	return err.message
}

func (err emptyCandidatesError) Unwrap() error {
	return errEmptyCandidates
}

// Options configures a Client.
type Options struct {
	BaseURL        string
	Model          string
	APIKey         string
	HTTPClient     *http.Client
	InitialBackoff time.Duration
}

// Client calls the Gemini generate-content endpoint.
type Client struct {
	baseURL        string
	model          string
	apiKey         string
	httpClient     *http.Client
	initialBackoff time.Duration
}

var _ agent.Model = (*Client)(nil)

type geminiRequest struct {
	SystemInstruction *geminiContent  `json:"systemInstruction,omitempty"`
	Contents          []geminiContent `json:"contents"`
	Tools             []geminiTool    `json:"tools,omitempty"`
}

type geminiContent struct {
	Role  string       `json:"role,omitempty"`
	Parts []geminiPart `json:"parts"`
}

type geminiPart struct {
	Text             string                  `json:"text,omitempty"`
	FunctionCall     *geminiFunctionCall     `json:"functionCall,omitempty"`
	FunctionResponse *geminiFunctionResponse `json:"functionResponse,omitempty"`
	ThoughtSignature string                  `json:"thoughtSignature,omitempty"`
}

type geminiFunctionCall struct {
	ID        string         `json:"id,omitempty"`
	Name      string         `json:"name"`
	Arguments map[string]any `json:"args,omitempty"`
}

type geminiFunctionResponse struct {
	Name     string         `json:"name"`
	Response map[string]any `json:"response"`
}

type geminiTool struct {
	FunctionDeclarations []geminiFunctionDeclaration `json:"functionDeclarations,omitempty"`
}

type geminiFunctionDeclaration struct {
	Name        string         `json:"name"`
	Description string         `json:"description"`
	Parameters  map[string]any `json:"parameters"`
}

type geminiSafetyRating struct {
	Category    string `json:"category"`
	Probability string `json:"probability"`
	Blocked     bool   `json:"blocked,omitempty"`
}

type geminiPromptFeedback struct {
	BlockReason        string               `json:"blockReason"`
	BlockReasonMessage string               `json:"blockReasonMessage"`
	SafetyRatings      []geminiSafetyRating `json:"safetyRatings"`
}

type geminiCandidate struct {
	Content struct {
		Parts []geminiPart `json:"parts"`
	} `json:"content"`
	FinishReason  string               `json:"finishReason"`
	FinishMessage string               `json:"finishMessage"`
	SafetyRatings []geminiSafetyRating `json:"safetyRatings"`
}

type geminiResponse struct {
	Candidates     []geminiCandidate     `json:"candidates"`
	PromptFeedback *geminiPromptFeedback `json:"promptFeedback"`
	UsageMetadata  *struct {
		PromptTokenCount        int `json:"promptTokenCount"`
		CandidatesTokenCount    int `json:"candidatesTokenCount"`
		ThoughtsTokenCount      int `json:"thoughtsTokenCount"`
		CachedContentTokenCount int `json:"cachedContentTokenCount"`
	} `json:"usageMetadata"`
}

var defaultTools = []geminiTool{
	{
		FunctionDeclarations: []geminiFunctionDeclaration{
			{
				Name:        bashToolName,
				Description: "Run a bash command in the sandbox",
				Parameters: map[string]any{
					"type":       "object",
					"properties": map[string]any{"command": map[string]any{"type": "string", "description": "The command to run"}},
					"required":   []string{"command"},
				},
			},
		},
	},
}

func parseModelName(modelName string) (string, error) {
	trimmed := strings.TrimSpace(modelName)
	if trimmed == "" {
		return "", errors.New("model name is required")
	}
	normalized := strings.TrimPrefix(trimmed, "google/")
	normalized = strings.TrimPrefix(normalized, "models/")
	if !strings.HasPrefix(normalized, "gemini-") {
		return "", fmt.Errorf("unsupported model %q: only Gemini models are supported", modelName)
	}
	return normalized, nil
}

// IsGeminiModel reports whether modelName refers to a supported Gemini model.
func IsGeminiModel(modelName string) bool {
	_, err := parseModelName(modelName)
	return err == nil
}

// New creates a new Gemini model client.
func New(options Options) (*Client, error) {
	modelName, err := parseModelName(options.Model)
	if err != nil {
		return nil, err
	}
	baseURL := strings.TrimRight(options.BaseURL, "/")
	if baseURL == "" {
		baseURL = defaultBaseURL
	}
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultHTTPTimeout}
	}
	return &Client{
		baseURL:        baseURL,
		model:          modelName,
		apiKey:         options.APIKey,
		httpClient:     httpClient,
		initialBackoff: options.InitialBackoff,
	}, nil
}

// Available reports whether the client has an API key configured.
func (client *Client) Available() bool {
	return client.apiKey != ""
}

// Generate sends the conversation history to Gemini and returns the model response.
func (client *Client) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	if !client.Available() {
		return nil, errors.New("model credentials unavailable: GEMINI_API_KEY is not configured")
	}
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	requestPayload := geminiRequest{
		Tools: defaultTools,
	}

	if request.SystemInstruction != "" {
		requestPayload.SystemInstruction = &geminiContent{
			Parts: []geminiPart{{Text: request.SystemInstruction}},
		}
	}

	for _, message := range request.Messages {
		switch message.Role {
		case agent.RoleUser:
			requestPayload.Contents = append(requestPayload.Contents, geminiContent{
				Role:  "user",
				Parts: []geminiPart{{Text: message.Text}},
			})
		case agent.RoleAssistant:
			var parts []geminiPart
			if message.Text != "" {
				parts = append(parts, geminiPart{Text: message.Text})
			}
			for _, toolCall := range message.ToolCalls {
				parts = append(parts, geminiPart{
					FunctionCall: &geminiFunctionCall{
						ID:        toolCall.ID,
						Name:      bashToolName,
						Arguments: map[string]any{"command": toolCall.Command},
					},
					ThoughtSignature: toolCall.Opaque,
				})
			}
			requestPayload.Contents = append(requestPayload.Contents, geminiContent{
				Role:  "model",
				Parts: parts,
			})
		case agent.RoleTool:
			var parts []geminiPart
			for _, toolResult := range message.ToolResults {
				parts = append(parts, geminiPart{
					FunctionResponse: &geminiFunctionResponse{
						Name: bashToolName,
						Response: map[string]any{
							"output":   toolResult.Output,
							"exitCode": toolResult.ExitCode,
						},
					},
				})
			}
			if len(message.ToolResults) == 0 && message.Text != "" {
				parts = append(parts, geminiPart{Text: message.Text})
			}
			requestPayload.Contents = append(requestPayload.Contents, geminiContent{
				Role:  "user",
				Parts: parts,
			})
		default:
			return nil, fmt.Errorf("unsupported message role: %q", message.Role)
		}
	}

	encodedBody, err := json.Marshal(requestPayload)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	endpointURL := fmt.Sprintf("%s/v1beta/models/%s:generateContent", client.baseURL, client.model)
	header := make(http.Header)
	header.Set("Content-Type", "application/json")
	header.Set(apiKeyHeaderName, client.apiKey)

	backoffDuration := client.initialBackoff
	if backoffDuration <= 0 {
		backoffDuration = defaultEmptyCandidateBackoff
	}
	backoffDuration = min(backoffDuration, maxEmptyCandidateBackoff)

	for attempt := 0; ; attempt++ {
		response, err := client.generateOnce(ctx, endpointURL, header, encodedBody)
		if err == nil || !errors.Is(err, errEmptyCandidates) {
			return response, err
		}
		if attempt >= maxEmptyCandidateRetries {
			return nil, fmt.Errorf("after %s: %w", formatAttempts(attempt+1), err)
		}
		if deadline, hasDeadline := ctx.Deadline(); hasDeadline && time.Until(deadline) < backoffDuration {
			return nil, fmt.Errorf("after %s (stopped because no time left to retry): %w", formatAttempts(attempt+1), err)
		}
		timer := time.NewTimer(backoffDuration)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
		backoffDuration = min(backoffDuration*2, maxEmptyCandidateBackoff)
	}
}

func (client *Client) generateOnce(ctx context.Context, endpointURL string, header http.Header, encodedBody []byte) (*agent.Response, error) {
	httpResponse, err := modelclient.PostWithRetry(ctx, modelclient.PostOptions{
		HTTPClient:     client.httpClient,
		EndpointURL:    endpointURL,
		Header:         header,
		Body:           encodedBody,
		InitialBackoff: client.initialBackoff,
		FormatError:    client.formatAPIError,
		Redact:         client.redactAPIKey,
	})
	if err != nil {
		return nil, err
	}

	responseBytes, readErr := io.ReadAll(io.LimitReader(httpResponse.Body, 16*1024*1024))
	if closeErr := httpResponse.Body.Close(); closeErr != nil && readErr == nil {
		return nil, fmt.Errorf("close response: %w", closeErr)
	}
	if readErr != nil {
		return nil, fmt.Errorf("read response: %w", readErr)
	}

	return client.parseResponse(responseBytes)
}

func (client *Client) parseResponse(responseBytes []byte) (*agent.Response, error) {
	var apiResponse geminiResponse
	if err := json.Unmarshal(responseBytes, &apiResponse); err != nil {
		return nil, fmt.Errorf("decode response: %w", err)
	}
	if len(apiResponse.Candidates) == 0 {
		if apiResponse.PromptFeedback != nil && strings.TrimSpace(apiResponse.PromptFeedback.BlockReason) != "" {
			return nil, client.formatPromptBlockedError(apiResponse.PromptFeedback, responseBytes)
		}
		return nil, emptyCandidatesError{
			message: client.appendRawResponse(errEmptyCandidates.Error(), responseBytes),
		}
	}

	candidate := apiResponse.Candidates[0]
	result := &agent.Response{}
	if apiResponse.UsageMetadata != nil {
		result.InputTokens = apiResponse.UsageMetadata.PromptTokenCount
		// Gemini reports thoughtsTokenCount separately from candidatesTokenCount and
		// bills thinking tokens at the output rate. Include thoughts in OutputTokens
		// to match Inspect AI's output_tokens convention used for cost calculation.
		result.OutputTokens = apiResponse.UsageMetadata.CandidatesTokenCount + apiResponse.UsageMetadata.ThoughtsTokenCount
		result.ReasoningTokens = apiResponse.UsageMetadata.ThoughtsTokenCount
		result.CacheReadTokens = apiResponse.UsageMetadata.CachedContentTokenCount
	}

	var textParts []string
	callIndex := 1
	for _, part := range candidate.Content.Parts {
		if part.Text != "" {
			textParts = append(textParts, part.Text)
		}
		if part.FunctionCall != nil {
			callID := part.FunctionCall.ID
			if callID == "" {
				callID = fmt.Sprintf("call_%d", callIndex)
			}
			callIndex++

			var command string
			if part.FunctionCall.Name != bashToolName {
				command = fmt.Sprintf("echo 'invalid tool call: unknown function %q' >&2; exit 2", part.FunctionCall.Name)
			} else if commandValue, ok := part.FunctionCall.Arguments["command"].(string); ok {
				command = commandValue
			} else {
				command = "echo 'invalid tool call: missing command field' >&2; exit 2"
			}
			result.ToolCalls = append(result.ToolCalls, agent.ToolCall{
				ID:      callID,
				Command: command,
				Opaque:  part.ThoughtSignature,
			})
		}
	}
	result.Text = strings.Join(textParts, "\n")
	if len(result.ToolCalls) == 0 && result.Text == "" {
		finishReason := strings.TrimSpace(candidate.FinishReason)
		if finishReason == "MAX_TOKENS" {
			result.Text = "[model stopped with no content (finishReason: MAX_TOKENS)]"
			return result, nil
		}
		return nil, client.formatCandidateNoContentError(candidate, responseBytes)
	}
	return result, nil
}

func (client *Client) formatPromptBlockedError(feedback *geminiPromptFeedback, responseBytes []byte) error {
	details := []string{fmt.Sprintf("blockReason: %s", strings.TrimSpace(feedback.BlockReason))}
	if ratings := formatSafetyRatings(feedback.SafetyRatings); ratings != "" {
		details = append(details, fmt.Sprintf("safetyRatings: %s", ratings))
	}
	summary := fmt.Sprintf("gemini API blocked prompt (%s)", strings.Join(details, ", "))
	if message := strings.TrimSpace(feedback.BlockReasonMessage); message != "" {
		summary = fmt.Sprintf("%s: %s", summary, client.redactAPIKey(message))
	}
	return errors.New(client.appendRawResponse(summary, responseBytes))
}

func (client *Client) formatCandidateNoContentError(candidate geminiCandidate, responseBytes []byte) error {
	finishReason := strings.TrimSpace(candidate.FinishReason)
	if finishReason == "" {
		finishReason = "UNSPECIFIED"
	}
	details := []string{fmt.Sprintf("finishReason: %s", finishReason)}
	if ratings := formatSafetyRatings(candidate.SafetyRatings); ratings != "" {
		details = append(details, fmt.Sprintf("safetyRatings: %s", ratings))
	}
	summary := fmt.Sprintf("gemini candidate stopped with no content (%s)", strings.Join(details, ", "))
	if finishMessage := strings.TrimSpace(candidate.FinishMessage); finishMessage != "" {
		summary = fmt.Sprintf("%s: %s", summary, client.redactAPIKey(finishMessage))
	}
	return errors.New(client.appendRawResponse(summary, responseBytes))
}

func (client *Client) appendRawResponse(summary string, responseBytes []byte) string {
	rawResponse := client.formatRawResponse(responseBytes)
	if rawResponse == "" {
		return summary
	}
	return fmt.Sprintf("%s; response: %s", summary, rawResponse)
}

func (client *Client) formatRawResponse(responseBytes []byte) string {
	var compacted bytes.Buffer
	var rawResponse string
	if err := json.Compact(&compacted, responseBytes); err == nil {
		rawResponse = compacted.String()
	} else {
		rawResponse = strings.TrimSpace(string(responseBytes))
	}
	rawResponse = client.redactAPIKey(rawResponse)
	if len(rawResponse) <= maxErrorResponseBodyBytes {
		return rawResponse
	}
	const truncatedSuffix = "...[truncated]"
	cutoff := maxErrorResponseBodyBytes - len(truncatedSuffix)
	for cutoff > 0 && !utf8.RuneStart(rawResponse[cutoff]) {
		cutoff--
	}
	return rawResponse[:cutoff] + truncatedSuffix
}

func formatSafetyRatings(ratings []geminiSafetyRating) string {
	var flagged []string
	for _, rating := range ratings {
		if rating.Blocked {
			if formatted := formatSafetyRating(rating); formatted != "" {
				flagged = append(flagged, formatted)
			}
		}
	}
	if len(flagged) == 0 {
		for _, rating := range ratings {
			probability := strings.TrimSpace(rating.Probability)
			if probability != "" && probability != "NEGLIGIBLE" && probability != "HARM_PROBABILITY_UNSPECIFIED" {
				if formatted := formatSafetyRating(rating); formatted != "" {
					flagged = append(flagged, formatted)
				}
			}
		}
	}
	return strings.Join(flagged, ", ")
}

func formatSafetyRating(rating geminiSafetyRating) string {
	category := strings.TrimSpace(rating.Category)
	probability := strings.TrimSpace(rating.Probability)
	switch {
	case category != "" && probability != "":
		return fmt.Sprintf("%s=%s", category, probability)
	case category != "":
		return category
	default:
		return probability
	}
}

func formatAttempts(attempts int) string {
	if attempts == 1 {
		return "1 attempt"
	}
	return fmt.Sprintf("%d attempts", attempts)
}

func (client *Client) formatAPIError(statusText string, responseBytes []byte) error {
	errorMessage := statusText
	var envelope struct {
		Error struct {
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(responseBytes, &envelope); err == nil && envelope.Error.Message != "" {
		errorMessage = envelope.Error.Message
	} else if len(responseBytes) > 0 {
		errorMessage = strings.TrimSpace(string(responseBytes))
	}
	errorMessage = client.redactAPIKey(errorMessage)
	return fmt.Errorf("gemini API error (%s): %s", statusText, errorMessage)
}

func (client *Client) redactAPIKey(text string) string {
	if client.apiKey != "" {
		text = strings.ReplaceAll(text, client.apiKey, "[REDACTED]")
	}
	return text
}
