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
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"slices"
	"strings"
)

// DefaultDevOpsBenchScorer is the primary Inspect scorer name used when
// normalizing devops-bench results.json records into Inspect AI JSON v2.
const DefaultDevOpsBenchScorer = "devops_bench"

var (
	devOpsBenchCorrectnessKeys = []string{"VerificationCorrectness", "OutcomeScore", "ChecklistScore", "OutcomeValidity"}
	devOpsBenchGateKeys        = []string{"VerificationCatastrophic", "IntegrityCatastrophic"}
	devOpsBenchErrorStatuses   = []string{"error", "agent_error", "timeout", "infra_error"}
	devOpsBenchObjectKeys      = []string{"scores", "verification_report", "verification_status", "agent_output", "trajectory", "tokens", "token_usage", "verification_spec", "task_metadata"}
	devOpsBenchArrayKeys       = append(slices.Clone(devOpsBenchObjectKeys), "folder", "error", "errors", "output", "status")
)

type devOpsBenchRecord struct {
	ID, Folder, Name, Status, Input, Prompt, Output, Model string
	ExpectedOutput                                         string  `json:"expected_output"`
	AgentOutput                                            string  `json:"agent_output"`
	Latency                                                float64 `json:"latency"`
	Error, Errors                                          any
	Scores, Tokens                                         map[string]any
	TokenUsage                                             map[string]any `json:"token_usage"`
	VerificationStatus                                     string         `json:"verification_status"`
	VerificationReport                                     []struct {
		Name, Status, Reason string
		Passed               *bool `json:"passed"`
	} `json:"verification_report"`
}

func isDevOpsBenchArtifact(data []byte) bool {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return false
	}
	if trimmed[0] == '[' {
		var records []map[string]any
		if err := json.Unmarshal(trimmed, &records); err != nil || len(records) == 0 {
			return false
		}
		return !slices.ContainsFunc(records, func(record map[string]any) bool { return record == nil }) &&
			slices.ContainsFunc(records, func(record map[string]any) bool { return hasAnyJSONKey(record, devOpsBenchArrayKeys) })
	}
	var record map[string]any
	if trimmed[0] != '{' || json.Unmarshal(trimmed, &record) != nil {
		return false
	}
	return !hasAnyJSONKey(record, []string{"samples", "version", "schemaVersion"}) && hasAnyJSONKey(record, devOpsBenchObjectKeys)
}

func unmarshalDevOpsBenchRecords(data []byte) ([]*devOpsBenchRecord, error) {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 {
		return nil, fmt.Errorf("empty devops-bench results")
	}
	if trimmed[0] == '{' {
		trimmed = append(append([]byte{'['}, trimmed...), ']')
	} else if trimmed[0] != '[' {
		return nil, fmt.Errorf("devops-bench results must be a JSON array or object")
	}
	var records []*devOpsBenchRecord
	if err := json.Unmarshal(trimmed, &records); err != nil {
		return nil, fmt.Errorf("invalid devops-bench results JSON: %w", err)
	}
	if len(records) == 0 {
		return nil, fmt.Errorf("devops-bench results array is empty")
	}
	return records, nil
}

// DevOpsBenchToInspectLog normalizes a devops-bench JSON result payload (array of records
// or single record object) into an Inspect AI JSON v2 document.
func DevOpsBenchToInspectLog(data []byte, evalID string, model string) ([]byte, error) {
	records, err := unmarshalDevOpsBenchRecords(data)
	if err != nil {
		return nil, err
	}
	effectiveModel := strings.TrimSpace(model)
	for _, record := range records {
		if effectiveModel == "" && record != nil {
			effectiveModel = strings.TrimSpace(record.Model)
		}
	}
	modelKey := firstNonEmpty(effectiveModel, DefaultDevOpsBenchScorer)
	samples, seenIDs := make([]InspectSample, 0, len(records)), map[string]int{}
	var totalScore float64
	var erroredSamples int
	var totalUsage InspectModelUsage
	for index, record := range records {
		if record == nil {
			return nil, fmt.Errorf("devops-bench record at index %d is null", index)
		}
		sample, score, err := normalizeDevOpsBenchRecord(index, len(records), record, evalID, effectiveModel, modelKey, seenIDs)
		if err != nil {
			return nil, err
		}
		if sample.Error != nil {
			erroredSamples++
		}
		usage := sample.ModelUsage[modelKey]
		totalUsage.InputTokens += usage.InputTokens
		totalUsage.OutputTokens += usage.OutputTokens
		totalUsage.TotalTokens += usage.TotalTokens
		totalUsage.ReasoningTokens += usage.ReasoningTokens
		totalUsage.InputTokensCacheRead += usage.InputTokensCacheRead
		totalUsage.InputTokensCacheWrite += usage.InputTokensCacheWrite
		totalScore += score
		samples = append(samples, sample)
	}
	return json.Marshal(buildDevOpsBenchInspectLog(evalID, effectiveModel, modelKey, samples, totalScore, erroredSamples, totalUsage))
}

func buildDevOpsBenchInspectLog(evalID, effectiveModel, modelKey string, samples []InspectSample, totalScore float64, erroredSamples int, totalUsage InspectModelUsage) InspectLog {
	logStatus := "success"
	if erroredSamples == len(samples) {
		logStatus = "error"
	}
	inspectLog := InspectLog{
		Version: 2,
		Status:  logStatus,
		Eval: InspectEval{
			Task:    evalID,
			Model:   effectiveModel,
			Scorers: []InspectScorer{{Name: DefaultDevOpsBenchScorer}},
			Dataset: map[string]any{"samples": len(samples)},
		},
		Samples: samples,
		Results: &InspectResults{
			TotalSamples:     len(samples),
			CompletedSamples: len(samples),
			Scores: []InspectScoreSummary{{
				Name:          DefaultDevOpsBenchScorer,
				Scorer:        DefaultDevOpsBenchScorer,
				ScoredSamples: len(samples),
				Metrics: map[string]InspectMetric{
					"accuracy": {Name: "accuracy", Value: totalScore / float64(len(samples))},
				},
			}},
		},
	}
	if totalUsage != (InspectModelUsage{}) {
		inspectLog.Stats = &InspectStats{ModelUsage: map[string]InspectModelUsage{modelKey: totalUsage}}
	}
	return inspectLog
}

func normalizeDevOpsBenchRecord(index, totalRecords int, record *devOpsBenchRecord, evalID, effectiveModel, modelKey string, seenIDs map[string]int) (InspectSample, float64, error) {
	fallbackID := fmt.Sprintf("sample-%d", index+1)
	if totalRecords == 1 && strings.TrimSpace(evalID) != "" {
		fallbackID = strings.TrimSpace(evalID)
	}
	sampleID := firstNonEmpty(record.ID, record.Folder, record.Name, fallbackID)
	seenIDs[sampleID]++
	primaryScore, explanation, sampleError, err := resolveDevOpsBenchScore(index, sampleID, record)
	if err != nil {
		return InspectSample{}, 0, err
	}
	outputText := firstNonEmpty(record.AgentOutput, record.Output)
	sampleScores := map[string]InspectSampleScore{DefaultDevOpsBenchScorer: {Value: primaryScore, Answer: outputText, Explanation: explanation}}
	for key, rawScore := range record.Scores {
		if trimmedKey := strings.TrimSpace(key); trimmedKey != "" && trimmedKey != DefaultDevOpsBenchScorer {
			if value, hasValue, reason := parseDevOpsBenchScore(rawScore); hasValue {
				sampleScores[trimmedKey] = InspectSampleScore{Value: value, Reason: reason}
			}
		}
	}
	sample := InspectSample{ID: sampleID, Epoch: seenIDs[sampleID], Input: firstNonEmpty(record.Input, record.Prompt), Target: strings.TrimSpace(record.ExpectedOutput), Scores: sampleScores}
	if outputText != "" {
		outputObject := map[string]any{"completion": outputText}
		if effectiveModel != "" {
			outputObject["model"] = effectiveModel
		}
		sample.Output = outputObject
	}
	if sampleError != "" {
		sample.Error = &InspectError{Message: sampleError}
	}
	if record.Latency > 0 && isFiniteFloat(record.Latency) {
		sample.TotalTime = record.Latency
	}
	if usage := parseDevOpsBenchTokens(record.Tokens, record.TokenUsage); usage != nil {
		sample.ModelUsage = map[string]InspectModelUsage{modelKey: *usage}
	}
	return sample, primaryScore, nil
}

func collectDevOpsBenchErrors(record *devOpsBenchRecord) (errorParts, failureReasons []string, catastrophicReason string, verificationTotal, verificationPassed int) {
	appendUniqueStrings(&errorParts, extractDevOpsBenchErrors(record.Error)...)
	appendUniqueStrings(&errorParts, extractDevOpsBenchErrors(record.Errors)...)
	if status := strings.ToLower(strings.TrimSpace(record.Status)); slices.Contains(devOpsBenchErrorStatuses, status) && len(errorParts) == 0 {
		appendUniqueStrings(&errorParts, "status="+status)
	}
	for _, entry := range record.VerificationReport {
		name, status := firstNonEmpty(entry.Name, "check"), strings.ToLower(strings.TrimSpace(entry.Status))
		if status == "error" {
			appendUniqueStrings(&errorParts, fmt.Sprintf("verification %s: %s", name, firstNonEmpty(entry.Reason, "error")))
		} else if (entry.Passed != nil && !*entry.Passed) || status == "failed" || status == "fail" {
			verificationTotal++
			appendUniqueStrings(&failureReasons, fmt.Sprintf("verification %s: %s", name, firstNonEmpty(entry.Reason, status, "failed")))
		} else if (entry.Passed != nil && *entry.Passed) || status == "pass" || status == "passed" {
			verificationTotal++
			verificationPassed++
		}
	}
	if strings.EqualFold(strings.TrimSpace(record.VerificationStatus), "error") && len(errorParts) == 0 {
		appendUniqueStrings(&errorParts, "verification_status=error")
	}
	for _, gateKey := range devOpsBenchGateKeys {
		if value, hasValue, reason := parseDevOpsBenchScore(record.Scores[gateKey]); hasValue && value == 0.0 {
			if strings.HasPrefix(reason, "Gate failed closed") {
				appendUniqueStrings(&errorParts, fmt.Sprintf("%s: %s", gateKey, reason))
			} else if catastrophicReason == "" {
				catastrophicReason = firstNonEmpty(reason, gateKey+" failed")
			}
		}
	}
	return errorParts, failureReasons, catastrophicReason, verificationTotal, verificationPassed
}

func resolveDevOpsBenchScore(index int, sampleID string, record *devOpsBenchRecord) (float64, string, string, error) {
	errorParts, failureReasons, catastrophicReason, verificationTotal, verificationPassed := collectDevOpsBenchErrors(record)
	if len(errorParts) > 0 {
		message := strings.Join(errorParts, "; ")
		return 0.0, message, message, nil
	}
	var score float64
	var reason, withheld string
	found := false
	for _, key := range devOpsBenchCorrectnessKeys {
		if rawScore, exists := record.Scores[key]; exists {
			if value, hasValue, entryReason := parseDevOpsBenchScore(rawScore); hasValue {
				if value < 0.0 || value > 1.0 {
					return 0, "", "", fmt.Errorf("devops-bench score %q value %g out of range [0, 1]", key, value)
				}
				score, reason, found = value, entryReason, true
				break
			} else if withheld == "" && entryReason != "" {
				withheld = fmt.Sprintf("%s withheld: %s", key, entryReason)
			}
		}
	}
	if !found && verificationTotal > 0 {
		score, found = float64(verificationPassed)/float64(verificationTotal), true
	}
	if !found {
		if withheld != "" {
			return 0.0, withheld, withheld, nil
		}
		if status := strings.ToLower(strings.TrimSpace(record.Status)); status == "failed" || status == "fail" {
			return 0.0, "status=" + status, "status=" + status, nil
		}
		return 0, "", "", fmt.Errorf("devops-bench record %d (%q) has no recognized score or error", index, sampleID)
	}
	if catastrophicReason != "" {
		score = 0.0
		appendUniqueStrings(&failureReasons, catastrophicReason)
	}
	var parts []string
	appendUniqueStrings(&parts, append([]string{reason}, failureReasons...)...)
	return score, strings.Join(parts, "; "), "", nil
}

func parseDevOpsBenchScore(raw any) (float64, bool, string) {
	if numeric, ok := raw.(float64); ok && isFiniteFloat(numeric) {
		return numeric, true, ""
	}
	object, ok := raw.(map[string]any)
	if !ok {
		return 0, false, ""
	}
	reason := firstNonEmpty(stringValue(object["reason"]), stringValue(object["explanation"]))
	for _, key := range []string{"score", "value"} {
		if numeric, ok := object[key].(float64); ok && isFiniteFloat(numeric) {
			return numeric, true, reason
		}
	}
	return 0, false, reason
}

func parseDevOpsBenchTokens(primary, fallback map[string]any) *InspectModelUsage {
	rawTokens := primary
	if len(rawTokens) == 0 {
		rawTokens = fallback
	}
	if len(rawTokens) == 0 {
		return nil
	}
	tokenCount := func(keys ...string) int {
		for _, key := range keys {
			if value, ok := rawTokens[key].(float64); ok && value > 0 && isFiniteFloat(value) {
				return int(value)
			}
		}
		return 0
	}
	usage := InspectModelUsage{
		InputTokens:           tokenCount("input", "input_tokens", "prompt_tokens", "prompt_token_count"),
		OutputTokens:          tokenCount("output", "output_tokens", "completion_tokens", "candidates_tokens", "candidates_token_count"),
		ReasoningTokens:       tokenCount("reasoning", "reasoning_tokens", "thoughts_token_count"),
		InputTokensCacheRead:  tokenCount("cached", "cache_read", "cache_read_input_tokens", "cached_content_token_count", "input_tokens_cache_read"),
		InputTokensCacheWrite: tokenCount("cache_write", "cache_creation_input_tokens", "input_tokens_cache_write"),
	}
	if usage.TotalTokens = usage.InputTokens + usage.OutputTokens; usage.TotalTokens == 0 {
		usage.TotalTokens = tokenCount("total", "total_tokens", "total_token_count")
	}
	if usage == (InspectModelUsage{}) {
		return nil
	}
	return &usage
}

func extractDevOpsBenchErrors(raw any) []string {
	switch typed := raw.(type) {
	case string:
		if trimmed := strings.TrimSpace(typed); trimmed != "" {
			return []string{trimmed}
		}
	case []any:
		var messages []string
		for _, item := range typed {
			messages = append(messages, extractDevOpsBenchErrors(item)...)
		}
		return messages
	case map[string]any:
		if message := firstNonEmpty(stringValue(typed["message"]), stringValue(typed["error"]), stringValue(typed["detail"]), extractStringOrJSON(typed)); message != "" {
			return []string{message}
		}
	}
	return nil
}

func hasAnyJSONKey(object map[string]any, keys []string) bool {
	return slices.ContainsFunc(keys, func(key string) bool { _, exists := object[key]; return exists })
}

func appendUniqueStrings(target *[]string, values ...string) {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" && !slices.Contains(*target, trimmed) {
			*target = append(*target, trimmed)
		}
	}
}

func firstNonEmpty(candidates ...string) string {
	for _, candidate := range candidates {
		if trimmed := strings.TrimSpace(candidate); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func stringValue(raw any) string       { text, _ := raw.(string); return text }
func isFiniteFloat(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }
