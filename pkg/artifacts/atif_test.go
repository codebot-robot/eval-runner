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
	"fmt"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	atifv2 "github.com/gke-labs/eval-runner/proto/atif/v2"
)

func TestParseATIFTrajectories_ValidDocuments(t *testing.T) {
	t.Run("FinalMetricsPreferred", func(t *testing.T) {
		input := `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories","create_time":"2026-10-30T18:00:07Z"}}
{"type":"session","session_id":"sess-1","session":{"title":"auth-fix"}}
{"type":"trajectory","session_id":"sess-1","trajectory_id":"traj-1","trajectory":{"agent":{"name":"claude-code","model":{"name":"claude-sonnet-4-5"}},"status":"completed","step_count":2,"first_step_id":1,"final_metrics":{"total_input_tokens":2500,"total_output_tokens":65,"total_cache_read_tokens":2200,"total_reasoning_tokens":15}}}
{"type":"step","session_id":"sess-1","trajectory_id":"traj-1","step":{"step_id":1,"source":"user","content":[{"type":"text","text":"Run pytest"}]}}
{"type":"step","session_id":"sess-1","trajectory_id":"traj-1","step":{"step_id":2,"source":"agent","content":[{"type":"text","text":"All tests pass."}],"metrics":{"input_tokens":100,"output_tokens":10}}}
{"type":"extension","session_id":"sess-1","trajectory_id":"traj-1","extension":{"namespace":"com.example.note","data":{"ok":true}}}
`

		document, err := ParseATIFTrajectories(strings.NewReader(input))
		if err != nil {
			t.Fatalf("ParseATIFTrajectories failed: %v", err)
		}
		if document.Meta.GetSchemaVersion() != ATIFSchemaVersionV2 || document.Meta.GetDocumentType() != ATIFDocumentTypeTrajectories {
			t.Fatalf("unexpected meta: %+v", document.Meta)
		}
		if len(document.Trajectories) != 1 {
			t.Fatalf("len(Trajectories) = %d, want 1", len(document.Trajectories))
		}
		trajectory := document.Trajectories[0]
		if trajectory.SessionID != "sess-1" || trajectory.TrajectoryID != "traj-1" || trajectory.Metadata.GetAgent().GetName() != "claude-code" || len(trajectory.Steps) != 2 {
			t.Errorf("unexpected trajectory: ids=(%q,%q) agent=%q steps=%d", trajectory.SessionID, trajectory.TrajectoryID, trajectory.Metadata.GetAgent().GetName(), len(trajectory.Steps))
		}
		wantTokens := &EvalTokens{Input: 2500, Output: 65, Total: 2565, Reasoning: 15, CacheRead: 2200}
		if diff := cmp.Diff(wantTokens, trajectory.Tokens); diff != "" {
			t.Errorf("trajectory.Tokens mismatch (-want +got): %s", diff)
		}
		if diff := cmp.Diff(wantTokens, document.Tokens); diff != "" {
			t.Errorf("document.Tokens mismatch (-want +got): %s", diff)
		}
	})

	t.Run("SumsStepAndActionMetricsFallback", func(t *testing.T) {
		input := `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-1","trajectory":{"agent":{"name":"minimal-agent"},"status":"completed"}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":1,"source":"agent","actions":[{"action_id":"a1","type":"tool","name":"helper","metrics":{"input_tokens":50,"output_tokens":5}}],"metrics":{"input_tokens":1000,"output_tokens":40,"cache_read_tokens":800,"cache_write_tokens":100,"reasoning_tokens":12}}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":2,"source":"agent","metrics":{"input_tokens":500,"output_tokens":20}}}`

		document, err := ParseATIFTrajectories(strings.NewReader(input))
		if err != nil {
			t.Fatalf("ParseATIFTrajectories failed: %v", err)
		}
		wantTokens := &EvalTokens{Input: 1550, Output: 65, Total: 1615, Reasoning: 12, CacheRead: 800, CacheWrite: 100}
		if diff := cmp.Diff(wantTokens, document.Tokens); diff != "" {
			t.Errorf("document.Tokens mismatch (-want +got): %s", diff)
		}
	})
}

func TestReadATIFTrajectoriesStream_LineOver64KiB(t *testing.T) {
	largeText := strings.Repeat("a", 128*1024)
	input := fmt.Sprintf(`{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-large","trajectory":{"agent":{"name":"test-agent"}}}
{"type":"step","trajectory_id":"traj-large","step":{"step_id":1,"source":"agent","content":[{"type":"text","text":%q}]}}`, largeText)

	var recordTypes []string
	err := ReadATIFTrajectoriesStream(strings.NewReader(input), func(record *atifv2.AtifRecord) error {
		recordTypes = append(recordTypes, record.Type)
		if record.Type == "step" && len(record.GetStep().GetContent()[0].GetText()) != len(largeText) {
			t.Errorf("step text length = %d, want %d", len(record.GetStep().GetContent()[0].GetText()), len(largeText))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("ReadATIFTrajectoriesStream failed on >64 KiB line: %v", err)
	}
	if diff := cmp.Diff([]string{"meta", "trajectory", "step"}, recordTypes); diff != "" {
		t.Errorf("record types mismatch (-want +got): %s", diff)
	}
}

func TestParseATIFTrajectories_Errors(t *testing.T) {
	testCases := []struct {
		name    string
		input   string
		wantErr string
	}{
		{
			name:    "empty input",
			input:   "   ",
			wantErr: "empty ATIF document",
		},
		{
			name:    "missing meta on line 1",
			input:   `{"type":"trajectory","trajectory_id":"t1","trajectory":{"agent":{"name":"a"}}}`,
			wantErr: "expected ATIF meta record",
		},
		{
			name: "meta after blank line",
			input: `
{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}`,
			wantErr: "must be on line 1",
		},
		{
			name:    "wrong schema_version",
			input:   `{"type":"meta","meta":{"schema_version":"ATIF-v1.0","document_type":"trajectories"}}`,
			wantErr: "unsupported ATIF schema_version",
		},
		{
			name:    "wrong document_type",
			input:   `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"events"}}`,
			wantErr: "unsupported ATIF document_type",
		},
		{
			name: "malformed JSON line",
			input: `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory", bad json`,
			wantErr: "line 2: invalid ATIF JSON",
		},
		{
			name: "unexpected event record",
			input: `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"event","trajectory_id":"t1","event":{"event_id":"ev-1"}}`,
			wantErr: `line 2: unexpected ATIF record type "event"`,
		},
		{
			name: "duplicate meta record",
			input: `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}`,
			wantErr: `line 2: unexpected ATIF record type "meta"`,
		},
		{
			name: "step for unknown trajectory",
			input: `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"step","trajectory_id":"missing","step":{"step_id":1,"source":"user"}}`,
			wantErr: `unknown trajectory_id "missing"`,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			_, err := ParseATIFTrajectories(strings.NewReader(testCase.input))
			if err == nil {
				t.Fatalf("expected error containing %q, got nil", testCase.wantErr)
			}
			if !strings.Contains(err.Error(), testCase.wantErr) {
				t.Errorf("error = %q, want substring %q", err.Error(), testCase.wantErr)
			}
		})
	}
}
