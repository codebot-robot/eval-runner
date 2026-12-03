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
	"regexp"
	"strings"
)

// sandboxOutputErrorPattern matches clear API or model interruption errors in a failed
// sandbox sample's output when an explicit sample.error field was not recorded.
var sandboxOutputErrorPattern = regexp.MustCompile(
	`(?i)(?:\bapi call failed\b|\bhttp\s*429\b|\bhttp\s*503\b|\b429\s+resource_exhausted\b|\b429\s+too many requests\b|\b503\s+unavailable\b|\b503\s+service unavailable\b|\bresource_exhausted\b|\boperation interrupted:\s*(?:retrying api call|waiting for model response)|\boperation interrupted:)` +
		`|(?:"status"\s*:\s*"UNAVAILABLE"|'status'\s*:\s*'UNAVAILABLE'|\b(?:status|code)\s*[:=]\s*UNAVAILABLE\b|\bUNAVAILABLE:)`,
)

// ResultsFile represents the schema of /out/results.json written by sandbox task execution.
type ResultsFile struct {
	SchemaVersion int            `json:"schemaVersion"`
	Samples       []SampleResult `json:"samples"`
}

// SampleTranscriptRow represents a single typed transcript entry within a SampleResult.
type SampleTranscriptRow struct {
	Kind    string `json:"kind"`
	Content string `json:"content"`
}

// SampleResult represents an individual sample result within /out/results.json.
type SampleResult struct {
	ID             string                `json:"id"`
	Passed         *bool                 `json:"passed"`
	Score          *float64              `json:"score,omitempty"`
	Message        string                `json:"message,omitempty"`
	Error          string                `json:"error,omitempty"`
	Input          string                `json:"input,omitempty"`
	Output         string                `json:"output,omitempty"`
	LatencySeconds *float64              `json:"latencySeconds,omitempty"`
	InputTokens    int                   `json:"inputTokens,omitempty"`
	OutputTokens   int                   `json:"outputTokens,omitempty"`
	Transcript     []SampleTranscriptRow `json:"transcript,omitempty"`
}

func detectOutputError(output string) string {
	if strings.TrimSpace(output) == "" {
		return ""
	}
	for _, line := range strings.Split(output, "\n") {
		trimmed := strings.TrimSpace(line)
		if trimmed == "" {
			continue
		}
		if sandboxOutputErrorPattern.MatchString(trimmed) {
			return trimmed
		}
	}
	return ""
}

func detectSandboxSampleError(sample SampleResult) string {
	if explicitError := strings.TrimSpace(sample.Error); explicitError != "" {
		return explicitError
	}
	if sample.Passed != nil && !*sample.Passed {
		return detectOutputError(sample.Output)
	}
	return ""
}

// ParseSandboxResults parses raw JSON bytes from /out/results.json, validates the schema,
// and computes TaskAggregates and per-sample TaskSampleSummary entries.
func ParseSandboxResults(data []byte) (*TaskAggregates, []TaskSampleSummary, error) {
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, nil, fmt.Errorf("empty results data")
	}

	var file ResultsFile
	if err := json.Unmarshal(data, &file); err != nil {
		return nil, nil, fmt.Errorf("failed to unmarshal results JSON: %w", err)
	}

	if file.SchemaVersion != 1 {
		return nil, nil, fmt.Errorf("unsupported results schemaVersion %d, expected 1", file.SchemaVersion)
	}

	totalSamples := len(file.Samples)
	successes := 0
	errorSamples := 0
	errorSummary := ""
	scores := make([]float64, totalSamples)
	summaries := make([]TaskSampleSummary, totalSamples)

	for i, sample := range file.Samples {
		if strings.TrimSpace(sample.ID) == "" {
			return nil, nil, fmt.Errorf("sample at index %d has empty id", i)
		}
		if sample.Passed == nil {
			return nil, nil, fmt.Errorf("sample %q missing required 'passed' field", sample.ID)
		}
		if sample.Score != nil && (*sample.Score < 0.0 || *sample.Score > 1.0) {
			return nil, nil, fmt.Errorf("sample %q score %f out of range [0, 1]", sample.ID, *sample.Score)
		}

		var scoreValue float64
		if sample.Score != nil {
			scoreValue = *sample.Score
		} else if *sample.Passed {
			scoreValue = 1.0
		} else {
			scoreValue = 0.0
		}
		scores[i] = scoreValue

		sampleError := detectSandboxSampleError(sample)
		formattedSampleError := FormatErrorSummary(sampleError, MaxErrorSummaryBytes)
		if formattedSampleError != "" {
			errorSamples++
			if errorSummary == "" {
				errorSummary = formattedSampleError
			}
		}

		status := "fail"
		if *sample.Passed {
			successes++
			status = "pass"
		} else if formattedSampleError != "" {
			status = "error"
		}

		summaries[i] = TaskSampleSummary{
			ID:     sample.ID,
			Score:  &scores[i],
			Status: status,
			Error:  formattedSampleError,
		}
	}

	var meanScore *float64
	if totalSamples > 0 {
		var sum float64
		for _, score := range scores {
			sum += score
		}
		mean := sum / float64(totalSamples)
		meanScore = &mean
	}

	aggregate := &TaskAggregates{
		Samples:      totalSamples,
		Successes:    successes,
		MeanScore:    meanScore,
		Scores:       scores,
		ErrorSamples: errorSamples,
		ErrorSummary: errorSummary,
	}

	return aggregate, summaries, nil
}

// ArtifactKind classifies the format of a stored task evaluation artifact.
type ArtifactKind string

const (
	// ArtifactKindInspectLog identifies an Inspect JSON evaluation log.
	ArtifactKindInspectLog ArtifactKind = "inspect"
	// ArtifactKindResultsFile identifies a sandbox task results.json file.
	ArtifactKindResultsFile ArtifactKind = "results"
	// ArtifactKindUnknown identifies an unrecognized or empty artifact format.
	ArtifactKindUnknown ArtifactKind = "unknown"
)

// ClassifyArtifact inspects raw artifact data to determine whether it is a sandbox task
// results.json artifact or an Inspect evaluation log.
//
// Sandbox tasks write /out/results.json conforming to ResultsFile, which declares a
// top-level numeric schemaVersion field (currently schemaVersion: 1). Inspect evaluation
// logs declare a top-level numeric version field instead (e.g. version: 2) and do not
// contain a schemaVersion field.
func ClassifyArtifact(data []byte) ArtifactKind {
	trimmed := strings.TrimSpace(string(data))
	if len(trimmed) == 0 {
		return ArtifactKindUnknown
	}

	var header struct {
		SchemaVersion int `json:"schemaVersion"`
	}
	if err := json.Unmarshal(data, &header); err == nil && header.SchemaVersion > 0 {
		return ArtifactKindResultsFile
	}

	return ArtifactKindInspectLog
}

// ParseResultsSamples parses raw JSON bytes from a sandbox task results.json file,
// validates the schema, and returns ParsedInspectSample records for UI display.
func ParseResultsSamples(data []byte) ([]ParsedInspectSample, error) {
	return ParseResultsSamplesStream(bytes.NewReader(data))
}

func convertResultsSample(index int, sample SampleResult) (ParsedInspectSample, error) {
	if strings.TrimSpace(sample.ID) == "" {
		return ParsedInspectSample{}, fmt.Errorf("sample at index %d has empty id", index)
	}
	if sample.Passed == nil {
		return ParsedInspectSample{}, fmt.Errorf("sample %q missing required 'passed' field", sample.ID)
	}
	if sample.Score != nil && (*sample.Score < 0.0 || *sample.Score > 1.0) {
		return ParsedInspectSample{}, fmt.Errorf("sample %q score %f out of range [0, 1]", sample.ID, *sample.Score)
	}

	sampleError := detectSandboxSampleError(sample)

	status := "fail"
	if *sample.Passed {
		status = "pass"
	} else if sampleError != "" {
		status = "error"
	}

	var scoreValue float64
	if sample.Score != nil {
		scoreValue = *sample.Score
	} else if *sample.Passed {
		scoreValue = 1.0
	}

	var latency *float64
	if sample.LatencySeconds != nil {
		latencySeconds := *sample.LatencySeconds
		latency = &latencySeconds
	}

	var transcript []InspectTranscriptRow
	if len(sample.Transcript) > 0 {
		transcript = make([]InspectTranscriptRow, len(sample.Transcript))
		for i, row := range sample.Transcript {
			transcript[i] = InspectTranscriptRow{
				Kind:    row.Kind,
				Content: row.Content,
			}
		}
	}

	return ParsedInspectSample{
		ID:           sample.ID,
		Status:       status,
		Error:        sampleError,
		Score:        &scoreValue,
		HasScore:     true,
		ScoreStr:     fmt.Sprintf("%.2f", scoreValue),
		Input:        sample.Input,
		Explanation:  sample.Message,
		Output:       sample.Output,
		Latency:      latency,
		TotalTokens:  sample.InputTokens + sample.OutputTokens,
		InputTokens:  sample.InputTokens,
		OutputTokens: sample.OutputTokens,
		Transcript:   transcript,
	}, nil
}
