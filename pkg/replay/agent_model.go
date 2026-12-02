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
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/gke-labs/eval-runner/pkg/agent"
)

// AgentModelOptions configures an AgentModel decorator around an agent.Model.
type AgentModelOptions struct {
	RunID               string
	TaskID              string
	SampleID            string
	Model               string
	Mode                Mode
	RecordStore         *Store
	ReplayStore         *Store
	AllowedRuns         []string
	RestrictRuns        bool
	Metrics             *MetricsTracker
	Logger              EventLogger
	Now                 func() time.Time
	DiagnoseAllMisses   *bool
	InitialRequestIndex int
}

// AgentModel decorates an agent.Model to support trajectory recording (for live
// baseline Runs) and trajectory replay with live miss fallthrough (for replay Runs).
type AgentModel struct {
	inner             agent.Model
	runID             string
	taskID            string
	sampleID          string
	model             string
	mode              Mode
	recordStore       *Store
	replayStore       *Store
	allowedRuns       []string
	restrictRuns      bool
	metrics           *MetricsTracker
	logger            EventLogger
	now               func() time.Time
	diagnoseAllMisses bool
	requestIndex      atomic.Int64
}

var _ agent.Model = (*AgentModel)(nil)

// NewAgentModel wraps inner with trajectory recording or replay according to options.
func NewAgentModel(inner agent.Model, options AgentModelOptions) (*AgentModel, error) {
	if inner == nil {
		return nil, errors.New("inner agent model is required")
	}

	effectiveMode := options.Mode
	if effectiveMode == "" {
		effectiveMode = ModePassthrough
	}
	switch effectiveMode {
	case ModePassthrough, ModeRecord, ModeReplay:
	default:
		return nil, fmt.Errorf("unsupported replay mode %q", effectiveMode)
	}
	if effectiveMode == ModeRecord && options.RecordStore == nil {
		return nil, errors.New("record mode agent model requires a non-nil RecordStore")
	}

	// Structurally prevent replay mode from ever recording answers.
	recordStore := options.RecordStore
	if effectiveMode == ModeReplay {
		recordStore = nil
	}

	metrics := options.Metrics
	if metrics == nil {
		metrics = NewMetricsTracker()
	}
	nowFunc := options.Now
	if nowFunc == nil {
		nowFunc = time.Now
	}
	diagnoseAllMisses := false
	if options.DiagnoseAllMisses != nil {
		diagnoseAllMisses = *options.DiagnoseAllMisses
	}

	agentModel := &AgentModel{
		inner:             inner,
		runID:             options.RunID,
		taskID:            options.TaskID,
		sampleID:          options.SampleID,
		model:             options.Model,
		mode:              effectiveMode,
		recordStore:       recordStore,
		replayStore:       options.ReplayStore,
		allowedRuns:       append([]string(nil), options.AllowedRuns...),
		restrictRuns:      options.RestrictRuns,
		metrics:           metrics,
		logger:            options.Logger,
		now:               nowFunc,
		diagnoseAllMisses: diagnoseAllMisses,
	}
	if options.InitialRequestIndex > 0 {
		agentModel.requestIndex.Store(int64(options.InitialRequestIndex))
	}
	return agentModel, nil
}

// Generate implements agent.Model.
func (model *AgentModel) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	switch model.mode {
	case ModeRecord:
		return model.generateRecord(ctx, request)
	case ModeReplay:
		return model.generateReplay(ctx, request)
	default:
		return model.inner.Generate(ctx, request)
	}
}

func (model *AgentModel) generateRecord(ctx context.Context, request agent.Request) (*agent.Response, error) {
	response, err := model.inner.Generate(ctx, request)
	if err != nil {
		model.metrics.RecordLiveRejection(model.runID, TokenUsage{})
		model.emitLog(LogEvent{
			RunID:        model.runID,
			TaskID:       model.taskID,
			SampleID:     model.sampleID,
			Mode:         ModeRecord,
			Path:         ExecutionPathAgent,
			Event:        "record_rejected",
			RejectReason: err.Error(),
		})
		return response, err
	}

	if response == nil {
		model.metrics.RecordLiveRejection(model.runID, TokenUsage{})
		model.emitLog(LogEvent{
			RunID:        model.runID,
			TaskID:       model.taskID,
			SampleID:     model.sampleID,
			Mode:         ModeRecord,
			Path:         ExecutionPathAgent,
			Event:        "record_rejected",
			RejectReason: "nil agent response",
		})
		return nil, nil
	}

	replayRequest := convertAgentRequest(model.model, request)
	replayResponse := convertAgentResponse(response)
	usage := replayResponse.Usage

	recordResult, recordErr := model.recordStore.Record(replayRequest, replayResponse, RecordMetadata{
		RunID:      model.runID,
		TaskID:     model.taskID,
		SampleID:   model.sampleID,
		RecordedAt: model.now(),
	})
	if recordErr != nil {
		model.metrics.RecordLiveRejection(model.runID, usage)
		model.emitLog(LogEvent{
			RunID:        model.runID,
			TaskID:       model.taskID,
			SampleID:     model.sampleID,
			Mode:         ModeRecord,
			Path:         ExecutionPathAgent,
			Event:        "record_rejected",
			Usage:        usage,
			RejectReason: recordErr.Error(),
		})
		// Never modify live Run outcomes if recording fails or rejects a response.
		return response, nil
	}

	model.metrics.RecordLiveCapture(model.runID, usage)
	model.emitLog(LogEvent{
		RunID:    model.runID,
		TaskID:   model.taskID,
		SampleID: model.sampleID,
		Mode:     ModeRecord,
		Path:     ExecutionPathAgent,
		Event:    "recorded",
		Key:      recordResult.Key,
		Usage:    usage,
	})
	return response, nil
}

func (model *AgentModel) generateReplay(ctx context.Context, request agent.Request) (*agent.Response, error) {
	replayRequest := convertAgentRequest(model.model, request)
	requestIndex := int(model.requestIndex.Add(1) - 1)

	var lookupOptions []LookupOption
	if model.restrictRuns {
		lookupOptions = append(lookupOptions, WithAllowedRuns(model.allowedRuns...))
	}

	var lookupResult LookupResult
	var lookupErr error
	if model.replayStore != nil {
		lookupResult, lookupErr = model.replayStore.Lookup(replayRequest, LookupContext{
			RunID:        model.runID,
			SampleID:     model.sampleID,
			RequestIndex: requestIndex,
		}, lookupOptions...)
	} else {
		lookupResult = LookupResult{
			Hit: false,
			Miss: &MissDiagnostic{
				Reason: MissReasonNotFound,
			},
		}
	}

	if lookupErr == nil && lookupResult.Hit && lookupResult.Response != nil {
		restored := lookupResult.Response
		model.metrics.RecordHit(model.runID, restored.Usage)
		model.emitLog(LogEvent{
			RunID:              model.runID,
			TaskID:             model.taskID,
			SampleID:           model.sampleID,
			Mode:               ModeReplay,
			Path:               ExecutionPathAgent,
			Event:              "hit",
			Key:                lookupResult.Key,
			SelectedAnswerHash: lookupResult.SelectedAnswerHash,
			CandidateCount:     lookupResult.CandidateCount,
			Usage:              restored.Usage,
		})
		return convertReplayResponseToAgent(restored), nil
	}

	miss := lookupResult.Miss
	if miss == nil {
		miss = &MissDiagnostic{
			Reason:     MissReasonNotFound,
			RequestKey: lookupResult.Key,
		}
	}
	if lookupErr == nil && miss.Reason == MissReasonNotFound && miss.ClosestMatch == nil && model.replayStore != nil {
		if model.diagnoseAllMisses || !model.metrics.HasFirstMiss(model.runID) {
			closest, diagnoseErr := model.replayStore.DiagnoseMiss(replayRequest, lookupOptions...)
			if diagnoseErr != nil {
				model.emitLog(LogEvent{
					RunID:        model.runID,
					TaskID:       model.taskID,
					SampleID:     model.sampleID,
					Mode:         ModeReplay,
					Path:         ExecutionPathAgent,
					Event:        "diagnose_error",
					Key:          lookupResult.Key,
					RejectReason: diagnoseErr.Error(),
				})
			} else {
				miss.ClosestMatch = closest
			}
		}
	}

	// Miss fallthrough: call live inner model and NEVER record.
	response, err := model.inner.Generate(ctx, request)
	var liveUsage TokenUsage
	if err == nil && response != nil {
		liveUsage = TokenUsage{
			InputTokens:  response.InputTokens,
			OutputTokens: response.OutputTokens,
			TotalTokens:  response.InputTokens + response.OutputTokens,
		}
	}
	model.metrics.RecordMiss(model.runID, liveUsage, miss)
	model.emitLog(LogEvent{
		RunID:    model.runID,
		TaskID:   model.taskID,
		SampleID: model.sampleID,
		Mode:     ModeReplay,
		Path:     ExecutionPathAgent,
		Event:    "miss",
		Key:      lookupResult.Key,
		Usage:    liveUsage,
		Miss:     miss,
	})
	return response, err
}

func (model *AgentModel) emitLog(event LogEvent) {
	if model.logger != nil {
		model.logger(event)
	}
}

func convertAgentRequest(modelName string, request agent.Request) Request {
	messages := make([]Message, len(request.Messages))
	for i, message := range request.Messages {
		converted := Message{
			Role: string(message.Role),
			Text: message.Text,
		}
		if len(message.ToolCalls) > 0 {
			converted.ToolCalls = make([]ToolCall, len(message.ToolCalls))
			for j, toolCall := range message.ToolCalls {
				converted.ToolCalls[j] = ToolCall{
					ID:      toolCall.ID,
					Name:    "bash",
					Command: toolCall.Command,
					Opaque:  toolCall.Opaque,
				}
			}
		}
		if len(message.ToolResults) > 0 {
			converted.ToolResults = make([]ToolResult, len(message.ToolResults))
			for j, toolResult := range message.ToolResults {
				// DurationMilliseconds is intentionally omitted so wall-clock jitter does not cause replay misses.
				converted.ToolResults[j] = ToolResult{
					ID:       toolResult.ID,
					Name:     "bash",
					Command:  toolResult.Command,
					Output:   toolResult.Output,
					ExitCode: toolResult.ExitCode,
				}
			}
		}
		messages[i] = converted
	}
	return Request{
		Model:        modelName,
		SystemPrompt: request.SystemInstruction,
		ModelConfig: map[string]any{
			"executionPath": ExecutionPathAgent,
		},
		Messages: messages,
	}
}

func convertAgentResponse(response *agent.Response) Response {
	toolCalls := make([]ToolCall, len(response.ToolCalls))
	for i, toolCall := range response.ToolCalls {
		toolCalls[i] = ToolCall{
			ID:      toolCall.ID,
			Name:    "bash",
			Command: toolCall.Command,
			Opaque:  toolCall.Opaque,
		}
	}
	return Response{
		StatusCode: 200,
		Text:       response.Text,
		ToolCalls:  toolCalls,
		Usage: TokenUsage{
			InputTokens:  response.InputTokens,
			OutputTokens: response.OutputTokens,
			TotalTokens:  response.InputTokens + response.OutputTokens,
		},
	}
}

func convertReplayResponseToAgent(response *Response) *agent.Response {
	toolCalls := make([]agent.ToolCall, len(response.ToolCalls))
	for i, toolCall := range response.ToolCalls {
		toolCalls[i] = agent.ToolCall{
			ID:      toolCall.ID,
			Command: toolCall.Command,
			Opaque:  toolCall.Opaque,
		}
	}
	return &agent.Response{
		Text:         response.Text,
		ToolCalls:    toolCalls,
		InputTokens:  response.Usage.InputTokens,
		OutputTokens: response.Usage.OutputTokens,
	}
}
