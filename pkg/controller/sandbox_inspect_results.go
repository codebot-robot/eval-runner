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
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
)

const (
	defaultInspectVersion = 2
	defaultSandboxScorer  = "sandbox"
	defaultAgentModelKey  = "agent"
	bashToolName          = "bash"
)

// enrichSandboxResultsAsInspectLog converts or enriches a sandbox task's /out/results.json
// payload (either Inspect AI JSON version 2 or legacy schemaVersion 1) into an Inspect AI
// JSON (version 2) document carrying the controller-driven agent Session conversation,
// token usage, latency, and verifier scores.
func enrichSandboxResultsAsInspectLog(
	resultsBytes []byte,
	artifactKind artifacts.ArtifactKind,
	taskID string,
	model string,
	agentOutcome agentPhaseOutcome,
) ([]byte, error) {
	if agentOutcome.result == nil {
		return resultsBytes, nil
	}

	switch artifactKind {
	case artifacts.ArtifactKindInspectLog:
		var inspectLog artifacts.InspectLog
		if err := json.Unmarshal(resultsBytes, &inspectLog); err != nil {
			return nil, err
		}
		if inspectLog.Version <= 0 {
			inspectLog.Version = defaultInspectVersion
		}
		if inspectLog.Status == "" {
			inspectLog.Status = "success"
		}
		if inspectLog.Eval.Task == "" && taskID != "" {
			inspectLog.Eval.Task = taskID
		}
		if inspectLog.Eval.Model == "" && model != "" {
			inspectLog.Eval.Model = model
		}
		if inspectLog.Eval.Dataset == nil && len(inspectLog.Samples) > 0 {
			inspectLog.Eval.Dataset = map[string]any{"samples": len(inspectLog.Samples)}
		}
		enrichInspectLogWithAgentOutcome(&inspectLog, model, agentOutcome, false)
		return json.Marshal(inspectLog)

	case artifacts.ArtifactKindResultsFile:
		var resultsFile artifacts.ResultsFile
		if err := json.Unmarshal(resultsBytes, &resultsFile); err != nil {
			return nil, err
		}
		verifierProvidedLatency := len(resultsFile.Samples) == 1 && resultsFile.Samples[0].LatencySeconds != nil
		inspectLog := convertResultsFileToInspectLog(resultsFile, taskID, model)
		enrichInspectLogWithAgentOutcome(&inspectLog, model, agentOutcome, verifierProvidedLatency)
		return json.Marshal(inspectLog)

	default:
		return nil, fmt.Errorf("unsupported artifact kind %q for agent enrichment", artifactKind)
	}
}

func convertResultsFileToInspectLog(resultsFile artifacts.ResultsFile, taskID string, model string) artifacts.InspectLog {
	modelKey := inspectModelUsageKey(model, "")
	samples := make([]artifacts.InspectSample, 0, len(resultsFile.Samples))

	var scoredSamples int
	var totalScore float64
	var totalInputTokens int
	var totalOutputTokens int

	for _, sample := range resultsFile.Samples {
		scoreValue := 0.0
		if sample.Score != nil {
			scoreValue = *sample.Score
		} else if sample.Passed != nil && *sample.Passed {
			scoreValue = 1.0
		}
		scoredSamples++
		totalScore += scoreValue

		scoreEntry := artifacts.InspectSampleScore{
			Value: scoreValue,
		}
		if sample.Message != "" {
			scoreEntry.Explanation = sample.Message
		}

		inspectSample := artifacts.InspectSample{
			ID:    sample.ID,
			Epoch: 1,
			Scores: map[string]artifacts.InspectSampleScore{
				defaultSandboxScorer: scoreEntry,
			},
		}
		if sampleError := strings.TrimSpace(sample.Error); sampleError != "" {
			inspectSample.Error = &artifacts.InspectError{Message: sampleError}
		}
		if sample.Input != "" {
			inspectSample.Input = sample.Input
		}
		if sample.Output != "" {
			inspectSample.Output = buildInspectModelOutput(model, sample.Output)
		}
		if sample.LatencySeconds != nil && *sample.LatencySeconds >= 0 {
			inspectSample.TotalTime = *sample.LatencySeconds
		}
		if sample.InputTokens > 0 || sample.OutputTokens > 0 {
			inspectSample.ModelUsage = map[string]artifacts.InspectModelUsage{
				modelKey: {
					InputTokens:  sample.InputTokens,
					OutputTokens: sample.OutputTokens,
					TotalTokens:  sample.InputTokens + sample.OutputTokens,
				},
			}
			totalInputTokens += sample.InputTokens
			totalOutputTokens += sample.OutputTokens
		}
		if len(sample.Transcript) > 0 {
			inspectSample.Messages = convertResultsTranscriptToInspectMessages(sample.Transcript)
		}

		samples = append(samples, inspectSample)
	}

	inspectLog := artifacts.InspectLog{
		Version: defaultInspectVersion,
		Status:  "success",
		Eval: artifacts.InspectEval{
			Task:    taskID,
			Model:   model,
			Scorers: []artifacts.InspectScorer{{Name: defaultSandboxScorer}},
			Dataset: map[string]any{"samples": len(samples)},
		},
		Samples: samples,
	}

	if len(samples) > 0 {
		results := &artifacts.InspectResults{
			TotalSamples:     len(samples),
			CompletedSamples: len(samples),
		}
		if scoredSamples > 0 {
			results.Scores = []artifacts.InspectScoreSummary{
				{
					Name:          defaultSandboxScorer,
					Scorer:        defaultSandboxScorer,
					ScoredSamples: scoredSamples,
					Metrics: map[string]artifacts.InspectMetric{
						"accuracy": {
							Name:  "accuracy",
							Value: totalScore / float64(scoredSamples),
						},
					},
				},
			}
		}
		inspectLog.Results = results
	}

	if totalInputTokens > 0 || totalOutputTokens > 0 {
		inspectLog.Stats = &artifacts.InspectStats{
			ModelUsage: map[string]artifacts.InspectModelUsage{
				modelKey: {
					InputTokens:  totalInputTokens,
					OutputTokens: totalOutputTokens,
					TotalTokens:  totalInputTokens + totalOutputTokens,
				},
			},
		}
	}

	return inspectLog
}

func enrichInspectLogWithAgentOutcome(
	inspectLog *artifacts.InspectLog,
	model string,
	agentOutcome agentPhaseOutcome,
	verifierProvidedLatency bool,
) {
	agentResult := agentOutcome.result
	if agentResult == nil {
		return
	}

	effectiveModel := model
	if effectiveModel == "" {
		effectiveModel = inspectLog.Eval.Model
	}
	modelKey := inspectModelUsageKey(model, inspectLog.Eval.Model)

	hasAgentTokens := agentResult.InputTokens > 0 || agentResult.OutputTokens > 0 ||
		agentResult.ReasoningTokens > 0 || agentResult.CacheReadTokens > 0
	agentUsage := artifacts.InspectModelUsage{
		InputTokens:          agentResult.InputTokens,
		OutputTokens:         agentResult.OutputTokens,
		TotalTokens:          agentResult.InputTokens + agentResult.OutputTokens,
		ReasoningTokens:      agentResult.ReasoningTokens,
		InputTokensCacheRead: agentResult.CacheReadTokens,
	}

	if len(inspectLog.Samples) == 1 {
		sample := &inspectLog.Samples[0]
		if isInspectValueEmpty(sample.Input) && agentOutcome.instruction != "" {
			sample.Input = agentOutcome.instruction
		}
		if isInspectValueEmpty(sample.Output) {
			if finalOutput := lastAgentStepText(agentResult.Steps); finalOutput != "" {
				sample.Output = buildInspectModelOutput(effectiveModel, finalOutput)
			}
		}
		if !verifierProvidedLatency && sample.TotalTime <= 0 && !hasValidSampleTimestamps(*sample) {
			if agentOutcome.duration > 0 {
				sample.TotalTime = agentOutcome.duration.Seconds()
			}
			if agentOutcome.startedAt != nil && agentOutcome.finishedAt != nil && !agentOutcome.finishedAt.Before(*agentOutcome.startedAt) {
				sample.StartedAt = agentOutcome.startedAt.UTC().Format(time.RFC3339Nano)
				sample.CompletedAt = agentOutcome.finishedAt.UTC().Format(time.RFC3339Nano)
			}
		}
		if len(sample.Messages) == 0 {
			sample.Messages = buildInspectMessagesFromAgent(agentOutcome.instruction, agentResult.Steps)
		}
		if hasAgentTokens && !hasInspectModelUsage(sample.ModelUsage) && (inspectLog.Stats == nil || !hasInspectModelUsage(inspectLog.Stats.ModelUsage)) {
			sample.ModelUsage = map[string]artifacts.InspectModelUsage{
				modelKey: agentUsage,
			}
			if inspectLog.Stats == nil {
				inspectLog.Stats = &artifacts.InspectStats{}
			}
			inspectLog.Stats.ModelUsage = map[string]artifacts.InspectModelUsage{
				modelKey: agentUsage,
			}
		}
		return
	}

	if hasAgentTokens && (inspectLog.Stats == nil || !hasInspectModelUsage(inspectLog.Stats.ModelUsage)) {
		anySampleHasUsage := false
		for _, sample := range inspectLog.Samples {
			if hasInspectModelUsage(sample.ModelUsage) {
				anySampleHasUsage = true
				break
			}
		}
		if !anySampleHasUsage {
			if inspectLog.Stats == nil {
				inspectLog.Stats = &artifacts.InspectStats{}
			}
			inspectLog.Stats.ModelUsage = map[string]artifacts.InspectModelUsage{
				modelKey: agentUsage,
			}
		}
	}
}

func buildInspectMessagesFromAgent(instruction string, steps []agent.Step) []artifacts.InspectMessage {
	var messages []artifacts.InspectMessage
	if instruction != "" {
		messages = append(messages, artifacts.InspectMessage{
			Role:    "user",
			Content: instruction,
		})
	}
	for _, step := range steps {
		if step.Text != "" || len(step.ToolCalls) > 0 {
			assistantMessage := artifacts.InspectMessage{
				Role: "assistant",
			}
			if step.Text != "" {
				assistantMessage.Content = step.Text
			}
			if len(step.ToolCalls) > 0 {
				assistantMessage.ToolCalls = make([]artifacts.InspectToolCall, len(step.ToolCalls))
				for i, toolCall := range step.ToolCalls {
					assistantMessage.ToolCalls[i] = artifacts.InspectToolCall{
						ID:        toolCall.ID,
						Type:      "function",
						Function:  bashToolName,
						Arguments: map[string]any{"command": toolCall.Command},
					}
				}
			}
			messages = append(messages, assistantMessage)
		}
		for _, toolResult := range step.ToolResults {
			toolMessage := artifacts.InspectMessage{
				Role:       "tool",
				ToolCallID: toolResult.ID,
				Function:   bashToolName,
				Content:    formatAgentToolResult(toolResult),
			}
			if toolResult.ExitCode != 0 {
				toolMessage.Error = map[string]any{
					"type":    "unknown",
					"message": fmt.Sprintf("exit %d", toolResult.ExitCode),
				}
			}
			messages = append(messages, toolMessage)
		}
	}
	return messages
}

func convertResultsTranscriptToInspectMessages(rows []artifacts.SampleTranscriptRow) []artifacts.InspectMessage {
	messages := make([]artifacts.InspectMessage, 0, len(rows))
	for _, row := range rows {
		kind := strings.ToLower(strings.TrimSpace(row.Kind))
		switch kind {
		case "tool_call":
			messages = append(messages, artifacts.InspectMessage{
				Role: "assistant",
				ToolCalls: []artifacts.InspectToolCall{
					{
						Type:      "function",
						Arguments: row.Content,
					},
				},
			})
		case "tool":
			messages = append(messages, artifacts.InspectMessage{
				Role:    "tool",
				Content: row.Content,
			})
		case "":
			continue
		default:
			messages = append(messages, artifacts.InspectMessage{
				Role:    kind,
				Content: row.Content,
			})
		}
	}
	return messages
}

func formatAgentToolResult(toolResult agent.ToolResult) string {
	if toolResult.ExitCode == 0 {
		return toolResult.Output
	}
	if toolResult.Output == "" {
		return fmt.Sprintf("exit %d", toolResult.ExitCode)
	}
	return fmt.Sprintf("exit %d\n%s", toolResult.ExitCode, toolResult.Output)
}

func buildInspectModelOutput(model string, completion string) map[string]any {
	output := map[string]any{
		"completion": completion,
	}
	if model != "" {
		output["model"] = model
	}
	return output
}

func inspectModelUsageKey(model string, fallbackModel string) string {
	if trimmed := strings.TrimSpace(model); trimmed != "" {
		return trimmed
	}
	if trimmed := strings.TrimSpace(fallbackModel); trimmed != "" {
		return trimmed
	}
	return defaultAgentModelKey
}

func lastAgentStepText(steps []agent.Step) string {
	for i := len(steps) - 1; i >= 0; i-- {
		if steps[i].Text != "" {
			return steps[i].Text
		}
	}
	return ""
}

func isInspectValueEmpty(value any) bool {
	if value == nil {
		return true
	}
	switch typed := value.(type) {
	case string:
		return typed == ""
	case []any:
		return len(typed) == 0
	case map[string]any:
		return len(typed) == 0
	default:
		return false
	}
}

func hasInspectModelUsage(modelUsage map[string]artifacts.InspectModelUsage) bool {
	for _, usage := range modelUsage {
		if usage.TotalTokens > 0 || usage.InputTokens > 0 || usage.OutputTokens > 0 ||
			usage.ReasoningTokens > 0 || usage.InputTokensCacheRead > 0 || usage.InputTokensCacheWrite > 0 {
			return true
		}
	}
	return false
}

func hasValidSampleTimestamps(sample artifacts.InspectSample) bool {
	if sample.StartedAt == "" || sample.CompletedAt == "" {
		return false
	}
	startedAt, okStart := parseInspectTimestamp(sample.StartedAt)
	completedAt, okEnd := parseInspectTimestamp(sample.CompletedAt)
	return okStart && okEnd && !completedAt.Before(startedAt)
}

func parseInspectTimestamp(raw string) (time.Time, bool) {
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		parsed, err = time.Parse(time.RFC3339, raw)
		if err != nil {
			return time.Time{}, false
		}
	}
	return parsed, true
}
