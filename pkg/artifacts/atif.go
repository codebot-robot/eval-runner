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
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"

	"google.golang.org/protobuf/encoding/protojson"

	atifv2 "github.com/gke-labs/eval-runner/proto/atif/v2"
)

const (
	// ATIFSchemaVersionV2 is the required schema_version for ATIF v2.0 documents.
	ATIFSchemaVersionV2 = "ATIF-v2.0"

	// ATIFDocumentTypeTrajectories identifies consolidated ATIF v2.0 trajectory documents.
	ATIFDocumentTypeTrajectories = "trajectories"

	// ATIFMaxLineBytes is the minimum single-line buffer limit required by the
	// ATIF v2.0 specification (16 MiB).
	ATIFMaxLineBytes = 16 << 20
)

// ATIFTrajectory holds one consolidated trajectory record, its ordered steps,
// and resolved token usage (preferring FinalMetrics, falling back to summed step metrics).
type ATIFTrajectory struct {
	SessionID    string
	TrajectoryID string
	Metadata     *atifv2.Trajectory
	Steps        []*atifv2.Step
	Tokens       *EvalTokens
}

// ATIFDocument holds the parsed contents of a consolidated ATIF v2.0
// trajectories NDJSON document (.atif.jsonl).
type ATIFDocument struct {
	Meta         *atifv2.DocumentMeta
	Trajectories []*ATIFTrajectory
	Tokens       *EvalTokens
}

// ReadATIFTrajectoriesStream reads a consolidated ATIF v2.0 NDJSON trajectory
// document line-by-line from reader, validating the line-1 meta header and each
// record envelope before invoking handle.
func ReadATIFTrajectoriesStream(reader io.Reader, handle func(*atifv2.AtifRecord) error) error {
	if reader == nil {
		return fmt.Errorf("ATIF reader is nil")
	}

	scanner := bufio.NewScanner(reader)
	scanner.Buffer(make([]byte, 64*1024), ATIFMaxLineBytes+2)

	unmarshaler := protojson.UnmarshalOptions{DiscardUnknown: true}
	lineNumber := 0
	sawMeta := false

	for scanner.Scan() {
		lineNumber++
		line := bytes.TrimSpace(scanner.Bytes())
		if len(line) == 0 {
			continue
		}
		if !sawMeta && lineNumber != 1 {
			return fmt.Errorf("line %d: ATIF meta record must be on line 1", lineNumber)
		}

		record := &atifv2.AtifRecord{}
		if err := unmarshaler.Unmarshal(line, record); err != nil {
			return fmt.Errorf("line %d: invalid ATIF JSON: %w", lineNumber, err)
		}

		if !sawMeta {
			if err := validateATIFMetaRecord(record); err != nil {
				return fmt.Errorf("line %d: %w", lineNumber, err)
			}
			sawMeta = true
		} else if err := validateATIFBodyRecord(record); err != nil {
			return fmt.Errorf("line %d: %w", lineNumber, err)
		}

		if handle != nil {
			if err := handle(record); err != nil {
				return err
			}
		}
	}

	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return fmt.Errorf("line %d: ATIF record exceeds %d byte limit: %w", lineNumber+1, ATIFMaxLineBytes, err)
		}
		return fmt.Errorf("reading ATIF stream: %w", err)
	}
	if !sawMeta {
		return fmt.Errorf("empty ATIF document")
	}
	return nil
}

// ParseATIFTrajectories parses a consolidated ATIF v2.0 NDJSON document into
// trajectory metadata, steps, and aggregate token metrics.
func ParseATIFTrajectories(reader io.Reader) (*ATIFDocument, error) {
	document := &ATIFDocument{}
	trajectoriesByID := make(map[string]*ATIFTrajectory)

	err := ReadATIFTrajectoriesStream(reader, func(record *atifv2.AtifRecord) error {
		switch record.Type {
		case "meta":
			document.Meta = record.GetMeta()
		case "trajectory":
			trajectoryID := record.GetTrajectoryId()
			if _, exists := trajectoriesByID[trajectoryID]; exists {
				return fmt.Errorf("duplicate ATIF trajectory_id %q", trajectoryID)
			}
			trajectory := &ATIFTrajectory{
				SessionID:    record.GetSessionId(),
				TrajectoryID: trajectoryID,
				Metadata:     record.GetTrajectory(),
			}
			trajectoriesByID[trajectoryID] = trajectory
			document.Trajectories = append(document.Trajectories, trajectory)
		case "step":
			trajectoryID := record.GetTrajectoryId()
			trajectory, exists := trajectoriesByID[trajectoryID]
			if !exists {
				return fmt.Errorf("ATIF step references unknown trajectory_id %q", trajectoryID)
			}
			trajectory.Steps = append(trajectory.Steps, record.GetStep())
		}
		return nil
	})
	if err != nil {
		return nil, err
	}

	for _, trajectory := range document.Trajectories {
		trajectory.Tokens = extractATIFTokens(trajectory)
		document.Tokens = addEvalTokens(document.Tokens, trajectory.Tokens)
	}
	return document, nil
}

func validateATIFMetaRecord(record *atifv2.AtifRecord) error {
	if record.Type != "meta" {
		return fmt.Errorf("expected ATIF meta record, got %q", record.Type)
	}
	meta := record.GetMeta()
	if meta == nil {
		return fmt.Errorf("ATIF meta record missing payload")
	}
	if meta.SchemaVersion != ATIFSchemaVersionV2 {
		return fmt.Errorf("unsupported ATIF schema_version %q, expected %q", meta.SchemaVersion, ATIFSchemaVersionV2)
	}
	if meta.DocumentType != ATIFDocumentTypeTrajectories {
		return fmt.Errorf("unsupported ATIF document_type %q, expected %q", meta.DocumentType, ATIFDocumentTypeTrajectories)
	}
	return nil
}

func validateATIFBodyRecord(record *atifv2.AtifRecord) error {
	switch record.Type {
	case "session":
		if record.GetSession() == nil || strings.TrimSpace(record.GetSessionId()) == "" {
			return fmt.Errorf("ATIF session record requires session_id and payload")
		}
	case "trajectory":
		if record.GetTrajectory() == nil || strings.TrimSpace(record.GetTrajectoryId()) == "" {
			return fmt.Errorf("ATIF trajectory record requires trajectory_id and payload")
		}
	case "step":
		if record.GetStep() == nil || strings.TrimSpace(record.GetTrajectoryId()) == "" {
			return fmt.Errorf("ATIF step record requires trajectory_id and payload")
		}
	case "extension":
		if record.GetExtension() == nil {
			return fmt.Errorf("ATIF extension record missing payload")
		}
	default:
		return fmt.Errorf("unexpected ATIF record type %q", record.Type)
	}
	return nil
}

func extractATIFTokens(trajectory *ATIFTrajectory) *EvalTokens {
	if metrics := trajectory.Metadata.GetFinalMetrics(); metrics != nil {
		if tokens := accumulateATIFTokens(nil, metrics.TotalInputTokens, metrics.TotalOutputTokens, metrics.TotalReasoningTokens, metrics.TotalCacheReadTokens, metrics.TotalCacheWriteTokens); tokens != nil {
			return tokens
		}
	}
	var tokens *EvalTokens
	for _, step := range trajectory.Steps {
		if metrics := step.GetMetrics(); metrics != nil {
			tokens = accumulateATIFTokens(tokens, metrics.InputTokens, metrics.OutputTokens, metrics.ReasoningTokens, metrics.CacheReadTokens, metrics.CacheWriteTokens)
		}
		for _, action := range step.GetActions() {
			if metrics := action.GetMetrics(); metrics != nil {
				tokens = accumulateATIFTokens(tokens, metrics.InputTokens, metrics.OutputTokens, metrics.ReasoningTokens, metrics.CacheReadTokens, metrics.CacheWriteTokens)
			}
		}
	}
	return tokens
}

func accumulateATIFTokens(destination *EvalTokens, input, output, reasoning, cacheRead, cacheWrite *int64) *EvalTokens {
	if input == nil && output == nil && reasoning == nil && cacheRead == nil && cacheWrite == nil {
		return destination
	}
	return addEvalTokens(destination, &EvalTokens{
		Input:      derefInt64(input),
		Output:     derefInt64(output),
		Reasoning:  derefInt64(reasoning),
		CacheRead:  derefInt64(cacheRead),
		CacheWrite: derefInt64(cacheWrite),
	})
}

func derefInt64(value *int64) int {
	if value == nil {
		return 0
	}
	return int(*value)
}

func addEvalTokens(destination *EvalTokens, source *EvalTokens) *EvalTokens {
	if source == nil {
		return destination
	}
	if destination == nil {
		destination = &EvalTokens{}
	}
	destination.Input += source.Input
	destination.Output += source.Output
	destination.Total = destination.Input + destination.Output
	destination.Reasoning += source.Reasoning
	destination.CacheRead += source.CacheRead
	destination.CacheWrite += source.CacheWrite
	return destination
}
