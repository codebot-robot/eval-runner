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

	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/go-logr/logr"
)

// ModelOptions configures the WrapModel decorator.
type ModelOptions struct {
	Mode       Mode
	Model      string
	RunName    string
	Store      Store
	Normalizer *replay.Normalizer
	Logger     logr.Logger
}

type cachedModel struct {
	base       agent.Model
	mode       Mode
	model      string
	runName    string
	store      Store
	normalizer *replay.Normalizer
	logger     logr.Logger
}

// WrapModel decorates an agent.Model with content-addressed response caching.
// In ModeOff (or when base/store is nil), WrapModel returns base directly.
func WrapModel(base agent.Model, options ModelOptions) agent.Model {
	if base == nil || options.Store == nil || options.Mode == "" || options.Mode == ModeOff {
		return base
	}
	normalizer := options.Normalizer
	if normalizer == nil {
		normalizer = defaultNormalizer()
	}
	logger := options.Logger
	if logger.GetSink() == nil {
		logger = logr.Discard()
	}
	return &cachedModel{
		base:       base,
		mode:       options.Mode,
		model:      options.Model,
		runName:    options.RunName,
		store:      options.Store,
		normalizer: normalizer,
		logger:     logger,
	}
}

func (model *cachedModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	if model.mode == ModeOff {
		return model.base.Generate(ctx, request)
	}

	_, requestKey, bindings, err := model.normalizer.NormalizeRequest(agentRequestToReplay(model.model, request))
	if err != nil {
		model.logger.Error(err, "modelcache: normalize request failed; falling back to upstream", "model", model.model)
		return model.base.Generate(ctx, request)
	}
	key := cacheKey(model.model, requestKey)

	if model.mode == ModeReplay {
		if restored, ok := lookupEntry(ctx, model.store, key, bindings, model.logger); ok {
			logCacheEvent(model.logger, "hit", "model", model.mode, model.model, key, model.runName)
			return replayResponseToAgent(restored), nil
		}
		logCacheEvent(model.logger, "miss", "model", model.mode, model.model, key, model.runName)
		return model.base.Generate(ctx, request)
	}

	response, generateErr := model.base.Generate(ctx, request)
	if generateErr != nil || response == nil {
		return response, generateErr
	}
	if model.mode == ModeRecord {
		if recordEntry(ctx, model.store, model.normalizer, key, agentResponseToReplay(response), bindings, model.logger) {
			logCacheEvent(model.logger, "record", "model", model.mode, model.model, key, model.runName)
		}
	}
	return response, nil
}

func agentRequestToReplay(modelName string, request agent.Request) replay.Request {
	messages := make([]replay.Message, len(request.Messages))
	for i, message := range request.Messages {
		converted := replay.Message{
			Role:      string(message.Role),
			Text:      message.Text,
			ToolCalls: agentToolCallsToReplay(message.ToolCalls),
		}
		if len(message.ToolResults) > 0 {
			converted.ToolResults = make([]replay.ToolResult, len(message.ToolResults))
			for j, toolResult := range message.ToolResults {
				converted.ToolResults[j] = replay.ToolResult{
					ID:       toolResult.ID,
					Command:  toolResult.Command,
					Output:   toolResult.Output,
					ExitCode: toolResult.ExitCode,
				}
			}
		}
		messages[i] = converted
	}
	return replay.Request{Model: modelName, SystemPrompt: request.SystemInstruction, Messages: messages}
}

func agentResponseToReplay(response *agent.Response) replay.Response {
	return replay.Response{
		StatusCode: 200,
		Text:       response.Text,
		ToolCalls:  agentToolCallsToReplay(response.ToolCalls),
		Usage: replay.TokenUsage{
			InputTokens:     response.InputTokens,
			OutputTokens:    response.OutputTokens,
			TotalTokens:     response.InputTokens + response.OutputTokens,
			ReasoningTokens: response.ReasoningTokens,
			CacheReadTokens: response.CacheReadTokens,
		},
	}
}

func replayResponseToAgent(response replay.Response) *agent.Response {
	converted := &agent.Response{
		Text:            response.Text,
		InputTokens:     response.Usage.InputTokens,
		OutputTokens:    response.Usage.OutputTokens,
		ReasoningTokens: response.Usage.ReasoningTokens,
		CacheReadTokens: response.Usage.CacheReadTokens,
	}
	if len(response.ToolCalls) > 0 {
		converted.ToolCalls = make([]agent.ToolCall, len(response.ToolCalls))
		for i, toolCall := range response.ToolCalls {
			converted.ToolCalls[i] = agent.ToolCall{ID: toolCall.ID, Command: toolCall.Command, Opaque: toolCall.Opaque}
		}
	}
	return converted
}

func agentToolCallsToReplay(toolCalls []agent.ToolCall) []replay.ToolCall {
	if len(toolCalls) == 0 {
		return nil
	}
	converted := make([]replay.ToolCall, len(toolCalls))
	for i, toolCall := range toolCalls {
		converted[i] = replay.ToolCall{ID: toolCall.ID, Command: toolCall.Command, Opaque: toolCall.Opaque}
	}
	return converted
}
