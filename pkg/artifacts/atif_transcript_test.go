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
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"

	atifv2 "github.com/gke-labs/eval-runner/proto/atif/v2"
)

func TestATIFDocumentToTranscript_StepsAndActions(t *testing.T) {
	input := `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-1","trajectory":{"agent":{"name":"claude-code"}}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":1,"source":"system","content":[{"type":"text","text":"Follow repo conventions."}]}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":2,"source":"user","content":[{"type":"text","text":"Fix the failing test."}]}}
{"type":"step","trajectory_id":"traj-1","step":{"step_id":3,"source":"agent","content":[{"type":"reasoning","reasoning":{"text":"Inspecting test output first."}},{"type":"action","action_id":"a1"},{"type":"text","text":"Applying the fix."}],"actions":[{"action_id":"a1","type":"tool","name":"bash","canonical":{"type":"shell_command","shell_command":{"command":"go test ./...","cwd":"/app","exit_code":1}},"output":[{"type":"text","text":"FAIL: TestAuth"}],"errored":true},{"action_id":"a1b","type":"tool","canonical":{"type":"shell_command","shell_command":{"command":"pwd"}}},{"action_id":"a2","type":"tool","canonical":{"type":"file_read","file_read":{"path":"auth.go","line_start":1,"line_end":20}},"output":[{"type":"text","text":"package auth"}]},{"action_id":"a3","type":"tool","canonical":{"type":"file_write","file_write":{"path":"auth.go","operation":"edit","diff":" func ok() bool {\n-return false\n+return true"}}},{"action_id":"a4","type":"tool","canonical":{"type":"script_exec","script_exec":{"language":"python","path":"verify.py","arguments":["--strict"],"exit_code":0}}},{"action_id":"a5","type":"tool","canonical":{"type":"skill_activate","skill_activate":{"skill_name":"k8s-debug","prompt":"Check pods"}}},{"action_id":"a6","type":"tool","name":"lookup_ticket","arguments":{"id":"INC-42"},"output":[{"type":"data","data":{"status":"missing"}}],"error":{"code":"NOT_FOUND","message":"ticket missing"}}]}}
`
	document, err := ParseATIFTrajectories(strings.NewReader(input))
	if err != nil {
		t.Fatalf("ParseATIFTrajectories failed: %v", err)
	}
	want := []SampleTranscriptRow{
		{Kind: "system", Content: "Follow repo conventions."},
		{Kind: "user", Content: "Fix the failing test."},
		{Kind: "reasoning", Content: "Inspecting test output first."},
		{Kind: "tool_call", Content: `bash(command="go test ./...", cwd="/app")`},
		{Kind: "tool", Content: "FAIL: TestAuth\nexit_code=1"},
		{Kind: "assistant", Content: "Applying the fix."},
		{Kind: "tool_call", Content: `shell_command(command="pwd")`},
		{Kind: "tool_call", Content: `file_read(line_end=20, line_start=1, path="auth.go")`},
		{Kind: "tool", Content: "package auth"},
		{Kind: "tool_call", Content: `file_write(operation="edit", path="auth.go")` + "\n func ok() bool {\n-return false\n+return true"},
		{Kind: "tool_call", Content: `script_exec(arguments=["--strict"], language="python", path="verify.py")`},
		{Kind: "tool", Content: "exit_code=0"},
		{Kind: "tool_call", Content: `skill_activate(prompt="Check pods", skill="k8s-debug")`},
		{Kind: "tool_call", Content: `lookup_ticket(id="INC-42")`},
		{Kind: "tool", Content: `{"status":"missing"}` + "\nerror (NOT_FOUND): ticket missing"},
	}
	if diff := cmp.Diff(want, ATIFDocumentToTranscript(document)); diff != "" {
		t.Errorf("ATIFDocumentToTranscript mismatch (-want +got): %s", diff)
	}
}

func TestATIFDocumentToTranscript_MultiTrajectoryAndNilSafety(t *testing.T) {
	input := `{"type":"meta","meta":{"schema_version":"ATIF-v2.0","document_type":"trajectories"}}
{"type":"trajectory","trajectory_id":"traj-root","trajectory":{"agent":{"name":"orchestrator"}}}
{"type":"step","trajectory_id":"traj-root","step":{"step_id":1,"source":"agent","actions":[{"action_id":"sub-1","type":"tool","canonical":{"type":"subagent","subagent":{"agent_name":"reviewer","trajectory_id":"traj-sub","prompt":"Audit auth.go"}}}]}}
{"type":"trajectory","trajectory_id":"traj-sub","trajectory":{"parent_trajectory_id":"traj-root","parent_reason":"subagent","agent":{"name":"reviewer"}}}
{"type":"step","trajectory_id":"traj-sub","step":{"step_id":1,"source":"user","content":[{"type":"text","text":"Audit auth.go"}]}}
{"type":"step","trajectory_id":"traj-sub","step":{"step_id":2,"source":"agent","content":[{"type":"text","text":"No issues found."}]}}
`
	document, err := ParseATIFTrajectories(strings.NewReader(input))
	if err != nil {
		t.Fatalf("ParseATIFTrajectories failed: %v", err)
	}
	wantSubagent := []SampleTranscriptRow{
		{Kind: "system", Content: "trajectory traj-root (agent: orchestrator)"},
		{Kind: "tool_call", Content: `subagent(agent="reviewer", prompt="Audit auth.go", trajectory_id="traj-sub")`},
		{Kind: "system", Content: "subagent trajectory traj-sub (agent: reviewer, parent: traj-root)"},
		{Kind: "user", Content: "Audit auth.go"},
		{Kind: "assistant", Content: "No issues found."},
	}
	if diff := cmp.Diff(wantSubagent, ATIFDocumentToTranscript(document)); diff != "" {
		t.Errorf("multi-trajectory mismatch (-want +got): %s", diff)
	}

	if got := ATIFDocumentToTranscript(nil); got != nil {
		t.Fatalf("ATIFDocumentToTranscript(nil) = %+v, want nil", got)
	}
	errored := true
	nilDoc := &ATIFDocument{Trajectories: []*ATIFTrajectory{nil, {
		TrajectoryID: "traj-nil-safe",
		Steps: []*atifv2.Step{nil, {
			Source: "agent",
			Content: []*atifv2.ContentPart{
				nil, {Payload: &atifv2.ContentPart_Reasoning{}}, {Payload: (*atifv2.ContentPart_Reasoning)(nil)},
				{Payload: &atifv2.ContentPart_Data{}}, {Payload: &atifv2.ContentPart_Source{}},
				{Payload: (*atifv2.ContentPart_ActionId)(nil)}, {Payload: &atifv2.ContentPart_Text{Text: "Still works."}},
			},
			Actions: []*atifv2.Action{
				nil,
				{Name: "shell", Canonical: &atifv2.CanonicalAction{Action: &atifv2.CanonicalAction_ShellCommand{}}},
				{Canonical: &atifv2.CanonicalAction{Type: "script_exec", Action: &atifv2.CanonicalAction_ScriptExec{}}},
				{Canonical: &atifv2.CanonicalAction{Type: "file_read", Action: (*atifv2.CanonicalAction_FileRead)(nil)}},
				{Canonical: &atifv2.CanonicalAction{Type: "file_write", Action: &atifv2.CanonicalAction_FileWrite{}}},
				{Canonical: &atifv2.CanonicalAction{Type: "skill_activate", Action: &atifv2.CanonicalAction_SkillActivate{}}, Errored: &errored},
				{Canonical: &atifv2.CanonicalAction{Type: "subagent", Action: &atifv2.CanonicalAction_Subagent{}}},
			},
		}},
	}}}
	wantNilSafe := []SampleTranscriptRow{
		{Kind: "assistant", Content: "Still works."},
		{Kind: "tool_call", Content: "shell()"}, {Kind: "tool_call", Content: "script_exec()"},
		{Kind: "tool_call", Content: "file_read()"}, {Kind: "tool_call", Content: "file_write()"},
		{Kind: "tool_call", Content: "skill_activate()"}, {Kind: "tool", Content: "error"},
		{Kind: "tool_call", Content: "subagent()"},
	}
	if diff := cmp.Diff(wantNilSafe, ATIFDocumentToTranscript(nilDoc)); diff != "" {
		t.Errorf("nil-payload mismatch (-want +got): %s", diff)
	}
}
