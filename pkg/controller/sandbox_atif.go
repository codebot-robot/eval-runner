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

package controller

import (
	"bytes"
	"cmp"
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	atifv2 "github.com/gke-labs/eval-runner/proto/atif/v2"
	"github.com/go-logr/logr"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/structpb"
	"google.golang.org/protobuf/types/known/timestamppb"
)

const atifTrajectoryFilename = "trajectory.atif.jsonl"

var atifStopReasons = map[agent.StopReason]string{
	agent.StopReasonCompleted: "completed", agent.StopReasonMaxSteps: "max_steps",
	agent.StopReasonContextDone: "timeout", agent.StopReasonModelError: "failed",
}

// buildAgentATIFDocument converts a completed controller-driven agent outcome
// into a consolidated ATIF v2.0 document, sanitizing all strings to valid UTF-8
// because protojson rejects invalid UTF-8 bytes from sandbox tool output.
func buildAgentATIFDocument(evalID, model string, agentOutcome agentPhaseOutcome, createdAt time.Time) *artifacts.ATIFDocument {
	agentResult := agentOutcome.result
	if agentResult == nil {
		return nil
	}
	toUTF8 := func(value string) string { return strings.ToValidUTF8(value, "\uFFFD") }
	positiveInt64 := func(value int) *int64 {
		if value > 0 {
			return proto.Int64(int64(value))
		}
		return nil
	}
	toTimestamp := func(value *time.Time) *timestamppb.Timestamp {
		if value != nil && !value.IsZero() {
			return timestamppb.New(value.UTC())
		}
		return nil
	}

	var steps []*atifv2.Step
	if instruction := toUTF8(agentOutcome.instruction); instruction != "" {
		steps = append(steps, &atifv2.Step{
			StepId: proto.Int32(1), Source: "user", StartTime: toTimestamp(agentOutcome.startedAt),
			Content: []*atifv2.ContentPart{{Type: "text", Payload: &atifv2.ContentPart_Text{Text: instruction}}},
		})
	}
	var lastAgentStep *atifv2.Step
	for _, agentStep := range agentResult.Steps {
		stepID := int32(len(steps) + 1)
		text, actions := toUTF8(agentStep.Text), buildATIFActionsFromAgentStep(stepID, agentStep)
		if text == "" && len(actions) == 0 && agentStep.InputTokens <= 0 && agentStep.OutputTokens <= 0 && agentStep.ReasoningTokens <= 0 && agentStep.CacheReadTokens <= 0 && agentStep.ModelDurationMilliseconds <= 0 {
			continue
		}
		step := &atifv2.Step{StepId: proto.Int32(stepID), Source: "agent", Actions: actions}
		if text != "" {
			step.Content = []*atifv2.ContentPart{{Type: "text", Payload: &atifv2.ContentPart_Text{Text: text}}}
		}
		if agentStep.InputTokens > 0 || agentStep.OutputTokens > 0 || agentStep.ReasoningTokens > 0 || agentStep.CacheReadTokens > 0 || agentStep.ModelDurationMilliseconds > 0 {
			step.Metrics = &atifv2.StepMetrics{
				InputTokens: positiveInt64(agentStep.InputTokens), OutputTokens: positiveInt64(agentStep.OutputTokens),
				ReasoningTokens: positiveInt64(agentStep.ReasoningTokens), CacheReadTokens: positiveInt64(agentStep.CacheReadTokens),
			}
			if agentStep.ModelDurationMilliseconds > 0 {
				step.Metrics.DurationMs = proto.Float64(float64(agentStep.ModelDurationMilliseconds))
			}
		}
		steps, lastAgentStep = append(steps, step), step
	}
	status := atifStopReasons[agentResult.StopReason]
	if lastAgentStep != nil {
		lastAgentStep.StopReason, lastAgentStep.EndTime = status, toTimestamp(agentOutcome.finishedAt)
	}

	var modelMetadata *atifv2.ModelMetadata
	if trimmedModel := toUTF8(strings.TrimSpace(model)); trimmedModel != "" {
		if provider, name, hasSlash := strings.Cut(trimmedModel, "/"); hasSlash && provider != "" && name != "" {
			modelMetadata = &atifv2.ModelMetadata{Name: name, Provider: provider}
		} else {
			modelMetadata = &atifv2.ModelMetadata{Name: trimmedModel}
		}
	}
	metadata := &atifv2.Trajectory{
		Title: toUTF8(evalID), Status: status,
		StartTime: toTimestamp(agentOutcome.startedAt), EndTime: toTimestamp(agentOutcome.finishedAt),
		Agent: &atifv2.AgentMetadata{Name: "eval-runner", Model: modelMetadata},
	}
	if len(steps) > 0 {
		metadata.StepCount, metadata.FirstStepId = proto.Int32(int32(len(steps))), proto.Int32(1)
	}
	if agentResult.InputTokens > 0 || agentResult.OutputTokens > 0 || agentResult.ReasoningTokens > 0 || agentResult.CacheReadTokens > 0 || len(steps) > 0 || agentOutcome.duration > 0 {
		finalMetrics := &atifv2.FinalMetrics{
			TotalInputTokens: positiveInt64(agentResult.InputTokens), TotalOutputTokens: positiveInt64(agentResult.OutputTokens),
			TotalReasoningTokens: positiveInt64(agentResult.ReasoningTokens), TotalCacheReadTokens: positiveInt64(agentResult.CacheReadTokens),
		}
		if len(steps) > 0 {
			finalMetrics.TotalSteps = proto.Int32(int32(len(steps)))
		}
		if len(agentResult.Steps) > 0 {
			finalMetrics.TotalLlmCalls = proto.Int32(int32(len(agentResult.Steps)))
		}
		if agentOutcome.duration > 0 {
			finalMetrics.TotalDurationMs = proto.Float64(float64(agentOutcome.duration.Milliseconds()))
		}
		metadata.FinalMetrics = finalMetrics
	}
	sessionID := toUTF8(strings.TrimSpace(agentOutcome.sessionName))
	return &artifacts.ATIFDocument{
		Meta: &atifv2.DocumentMeta{SchemaVersion: artifacts.ATIFSchemaVersionV2, DocumentType: artifacts.ATIFDocumentTypeTrajectories, CreateTime: toTimestamp(&createdAt)},
		Trajectories: []*artifacts.ATIFTrajectory{{
			SessionID: sessionID, TrajectoryID: cmp.Or(sessionID, toUTF8(strings.TrimSpace(evalID)), "trajectory-1"),
			Metadata: metadata, Steps: steps,
		}},
	}
}

// buildATIFActionsFromAgentStep pairs tool calls with execution results by ID
// first, falls back to positional matching when providers omit call IDs, and
// preserves unmatched results so no command output is silently dropped.
func buildATIFActionsFromAgentStep(stepID int32, step agent.Step) []*atifv2.Action {
	usedResults := make([]bool, len(step.ToolResults))
	actions := make([]*atifv2.Action, 0, max(len(step.ToolCalls), len(step.ToolResults)))
	appendAction := func(actionID, command string, result *agent.ToolResult) {
		if command == "" && result != nil {
			command = result.Command
		}
		command = strings.ToValidUTF8(command, "\uFFFD")
		shellCommand := &atifv2.CanonicalShellCommand{Command: command}
		action := &atifv2.Action{
			ActionId: cmp.Or(actionID, fmt.Sprintf("step-%d-action-%d", stepID, len(actions)+1)),
			Type:     "tool", Executor: "environment", Name: bashToolName,
			Canonical: &atifv2.CanonicalAction{Type: "shell_command", Action: &atifv2.CanonicalAction_ShellCommand{ShellCommand: shellCommand}},
		}
		if command != "" {
			action.Arguments = &structpb.Struct{Fields: map[string]*structpb.Value{"command": structpb.NewStringValue(command)}}
		}
		if result != nil {
			shellCommand.ExitCode = proto.Int32(result.ExitCode)
			if output := strings.ToValidUTF8(result.Output, "\uFFFD"); output != "" {
				action.Output = []*atifv2.ContentPart{{Type: "text", Payload: &atifv2.ContentPart_Text{Text: output}}}
			}
			if result.ExitCode != 0 {
				action.Errored, action.Error = proto.Bool(true), &atifv2.ErrorInfo{Code: "non_zero_exit", Message: fmt.Sprintf("exit %d", result.ExitCode)}
			}
			if result.DurationMilliseconds > 0 {
				action.Metrics = &atifv2.StepMetrics{DurationMs: proto.Float64(float64(result.DurationMilliseconds))}
			}
		}
		actions = append(actions, action)
	}
	for callIndex, toolCall := range step.ToolCalls {
		var matchedResult *agent.ToolResult
		for i := range step.ToolResults {
			if !usedResults[i] && toolCall.ID != "" && step.ToolResults[i].ID == toolCall.ID {
				usedResults[i], matchedResult = true, &step.ToolResults[i]
				break
			}
		}
		if matchedResult == nil && callIndex < len(step.ToolResults) && !usedResults[callIndex] && (toolCall.ID == "" || step.ToolResults[callIndex].ID == "") {
			usedResults[callIndex], matchedResult = true, &step.ToolResults[callIndex]
		}
		appendAction(toolCall.ID, toolCall.Command, matchedResult)
	}
	for i := range step.ToolResults {
		if !usedResults[i] {
			appendAction(step.ToolResults[i].ID, step.ToolResults[i].Command, &step.ToolResults[i])
		}
	}
	return actions
}

// storeAgentATIFArtifact writes trajectory.atif.jsonl as an optional sidecar so
// serialization or storage errors are logged without failing an otherwise passing eval.
func (r *RunReconciler) storeAgentATIFArtifact(ctx context.Context, logger logr.Logger, run *v1alpha1.Run, evalID string, agentOutcome agentPhaseOutcome, createdAt time.Time) (v1alpha1.EvalArtifact, bool) {
	sink, document := r.artifactSink(), buildAgentATIFDocument(evalID, run.Spec.Model, agentOutcome, createdAt)
	if sink == nil || document == nil {
		return v1alpha1.EvalArtifact{}, false
	}
	var buffer bytes.Buffer
	if err := artifacts.WriteATIFTrajectories(&buffer, document); err != nil {
		logger.Error(err, "Failed to serialize ATIF trajectory artifact", "eval", evalID)
		return v1alpha1.EvalArtifact{}, false
	}
	data := buffer.Bytes()
	runMetadata := artifacts.RunMetadata{RunName: run.Name, RunNamespace: run.Namespace, EvalID: evalID, Model: run.Spec.Model, Commit: run.Spec.Repo.Commit}
	sinkContext, cancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
	storedPath, err := artifacts.StoreEvalFileWithTimeout(sinkContext, sink, runMetadata, atifTrajectoryFilename, data)
	cancel()
	if err != nil {
		logger.Error(err, "Failed to store ATIF trajectory artifact", "eval", evalID, "file", atifTrajectoryFilename)
		return v1alpha1.EvalArtifact{}, false
	}
	return v1alpha1.EvalArtifact{Name: atifTrajectoryFilename, Path: storedPath, SizeBytes: int64(len(data))}, storedPath != ""
}
