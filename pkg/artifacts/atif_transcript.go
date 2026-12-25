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
	"encoding/json"
	"fmt"
	"strings"

	atifv2 "github.com/gke-labs/eval-runner/proto/atif/v2"
)

// ATIFDocumentToTranscript converts a parsed consolidated ATIF v2.0 document
// into ordered SampleTranscriptRow entries suitable for eval-runner-ui.
func ATIFDocumentToTranscript(document *ATIFDocument) []SampleTranscriptRow {
	if document == nil {
		return nil
	}
	var trajectories []*ATIFTrajectory
	for _, trajectory := range document.Trajectories {
		if trajectory != nil {
			trajectories = append(trajectories, trajectory)
		}
	}
	var rows []SampleTranscriptRow
	for _, trajectory := range trajectories {
		if len(trajectories) > 1 {
			rows = append(rows, SampleTranscriptRow{Kind: "system", Content: formatATIFTrajectoryHeader(trajectory)})
		}
		for _, step := range trajectory.Steps {
			rows = append(rows, convertATIFStepToTranscriptRows(step)...)
		}
		if trajectoryError := formatATIFError(trajectory.Metadata.GetError()); trajectoryError != "" {
			rows = append(rows, SampleTranscriptRow{Kind: "system", Content: trajectoryError})
		}
	}
	return rows
}

func formatATIFTrajectoryHeader(trajectory *ATIFTrajectory) string {
	metadata := trajectory.Metadata
	header := strings.TrimSpace(strings.TrimSpace(metadata.GetParentReason()) + " trajectory " + strings.TrimSpace(trajectory.TrajectoryID))
	var details []string
	for _, pair := range [][2]string{{"agent", metadata.GetAgent().GetName()}, {"parent", metadata.GetParentTrajectoryId()}} {
		if value := strings.TrimSpace(pair[1]); value != "" {
			details = append(details, pair[0]+": "+value)
		}
	}
	if len(details) > 0 {
		return header + " (" + strings.Join(details, ", ") + ")"
	}
	return header
}

// ATIF steps may interleave ContentPart action_id placeholders with text and
// reasoning or list actions only in Step.actions. Emit referenced actions in
// content order first, then append any remaining actions so none are dropped.
func convertATIFStepToTranscriptRows(step *atifv2.Step) []SampleTranscriptRow {
	if step == nil {
		return nil
	}
	role := strings.ToLower(strings.TrimSpace(step.GetSource()))
	if role == "agent" || role == "" {
		role = "assistant"
	}
	actionsByID, emitted := map[string]*atifv2.Action{}, map[*atifv2.Action]bool{}
	for _, action := range step.GetActions() {
		if action != nil && action.GetActionId() != "" {
			actionsByID[action.GetActionId()] = action
		}
	}
	var rows []SampleTranscriptRow
	emitAction := func(action *atifv2.Action) {
		if action != nil && !emitted[action] {
			emitted[action] = true
			rows = append(rows, convertATIFActionToTranscriptRows(action)...)
		}
	}
	for _, part := range step.GetContent() {
		if actionPart, ok := part.GetPayload().(*atifv2.ContentPart_ActionId); ok {
			if actionPart != nil {
				emitAction(actionsByID[actionPart.ActionId])
			}
		} else if kind, content := formatATIFContentPart(part, role); content != "" {
			rows = append(rows, SampleTranscriptRow{Kind: kind, Content: content})
		}
	}
	for _, action := range step.GetActions() {
		emitAction(action)
	}
	if stepError := formatATIFError(step.GetError()); stepError != "" {
		rows = append(rows, SampleTranscriptRow{Kind: role, Content: stepError})
	}
	return rows
}

func formatATIFContentPart(part *atifv2.ContentPart, defaultKind string) (string, string) {
	switch payload := part.GetPayload().(type) {
	case *atifv2.ContentPart_Text:
		if payload != nil && strings.TrimSpace(payload.Text) != "" {
			return defaultKind, payload.Text
		}
	case *atifv2.ContentPart_Reasoning:
		if payload != nil && strings.TrimSpace(payload.Reasoning.GetText()) != "" {
			return "reasoning", payload.Reasoning.GetText()
		}
	case *atifv2.ContentPart_Data:
		if payload != nil && len(payload.Data.GetFields()) > 0 {
			data := payload.Data.AsMap()
			encoded, err := json.Marshal(data)
			if err != nil {
				return defaultKind, fmt.Sprint(data)
			}
			return defaultKind, string(encoded)
		}
	case *atifv2.ContentPart_Source:
		if payload != nil && payload.Source != nil {
			label := firstNonEmptyString(part.GetType(), payload.Source.GetMediaType(), "media")
			target := firstNonEmptyString(payload.Source.GetFilename(), payload.Source.GetUri(), payload.Source.GetDigest())
			return defaultKind, fmt.Sprintf("[%s]", strings.TrimSuffix(label+": "+target, ": "))
		}
	}
	return "", ""
}

func convertATIFActionToTranscriptRows(action *atifv2.Action) []SampleTranscriptRow {
	call, exitCode := formatATIFCanonicalAction(action.GetName(), action.GetCanonical())
	if call == "" {
		name := firstNonEmptyString(action.GetName(), action.GetCanonical().GetType(), action.GetCanonical().GetMcp().GetToolName(), action.GetType())
		var arguments any
		if len(action.GetArguments().GetFields()) > 0 {
			arguments = action.GetArguments().AsMap()
		} else if uri := strings.TrimSpace(action.GetUri()); uri != "" {
			arguments = map[string]any{"uri": uri}
		}
		call = formatToolCall(name, arguments)
	}
	rows := []SampleTranscriptRow{{Kind: "tool_call", Content: call}}
	var parts []string
	for _, part := range action.GetOutput() {
		if _, content := formatATIFContentPart(part, "tool"); content != "" {
			parts = append(parts, content)
		}
	}
	if exitCode != nil && (*exitCode != 0 || (len(parts) == 0 && action.GetError() == nil && !action.GetErrored())) {
		parts = append(parts, fmt.Sprintf("exit_code=%d", *exitCode))
	}
	if actionError := formatATIFError(action.GetError()); actionError != "" {
		parts = append(parts, actionError)
	} else if action.GetErrored() && (exitCode == nil || *exitCode == 0) {
		if len(parts) == 0 {
			parts = []string{"error"}
		} else {
			parts[0] = "error: " + parts[0]
		}
	}
	if len(parts) > 0 {
		rows = append(rows, SampleTranscriptRow{Kind: "tool", Content: strings.Join(parts, "\n")})
	}
	return rows
}

func formatATIFCanonicalAction(actionName string, canonical *atifv2.CanonicalAction) (string, *int32) {
	arguments := map[string]any{}
	var name, suffix string
	var exitCode *int32
	switch detail := canonical.GetAction().(type) {
	case *atifv2.CanonicalAction_ShellCommand:
		if detail != nil && detail.ShellCommand != nil {
			name, exitCode = "shell_command", detail.ShellCommand.ExitCode
			addArguments(arguments, "command", detail.ShellCommand.GetCommand(), "cwd", detail.ShellCommand.GetCwd())
		}
	case *atifv2.CanonicalAction_ScriptExec:
		if detail != nil && detail.ScriptExec != nil {
			name, exitCode = "script_exec", detail.ScriptExec.ExitCode
			addArguments(arguments, "language", detail.ScriptExec.GetLanguage(), "path", detail.ScriptExec.GetPath(), "source", detail.ScriptExec.GetSource())
			if len(detail.ScriptExec.GetArguments()) > 0 {
				arguments["arguments"] = detail.ScriptExec.GetArguments()
			}
		}
	case *atifv2.CanonicalAction_FileRead:
		if detail != nil && detail.FileRead != nil {
			name = "file_read"
			addArguments(arguments, "path", detail.FileRead.GetPath())
			if detail.FileRead.LineStart != nil {
				arguments["line_start"] = detail.FileRead.GetLineStart()
			}
			if detail.FileRead.LineEnd != nil {
				arguments["line_end"] = detail.FileRead.GetLineEnd()
			}
		}
	case *atifv2.CanonicalAction_FileWrite:
		if detail != nil && detail.FileWrite != nil {
			name = "file_write"
			addArguments(arguments, "path", detail.FileWrite.GetPath(), "operation", detail.FileWrite.GetOperation())
			if diff := detail.FileWrite.GetDiff(); strings.TrimSpace(diff) != "" {
				suffix = "\n" + strings.Trim(diff, "\r\n")
			}
		}
	case *atifv2.CanonicalAction_SkillActivate:
		if detail != nil && detail.SkillActivate != nil {
			name = "skill_activate"
			addArguments(arguments, "skill", firstNonEmptyString(detail.SkillActivate.GetSkillName(), detail.SkillActivate.GetSkillIdentifier()), "prompt", detail.SkillActivate.GetPrompt())
		}
	case *atifv2.CanonicalAction_Subagent:
		if detail != nil && detail.Subagent != nil {
			name = "subagent"
			addArguments(arguments, "agent", detail.Subagent.GetAgentName(), "trajectory_id", detail.Subagent.GetTrajectoryId(), "prompt", detail.Subagent.GetPrompt())
		}
	}
	if name == "" || (len(arguments) == 0 && suffix == "") {
		return "", exitCode
	}
	return formatToolCall(firstNonEmptyString(actionName, name), arguments) + suffix, exitCode
}

func formatATIFError(errorInfo *atifv2.ErrorInfo) string {
	code, message := strings.TrimSpace(errorInfo.GetCode()), strings.TrimSpace(errorInfo.GetMessage())
	switch {
	case code != "" && message != "":
		return fmt.Sprintf("error (%s): %s", code, message)
	case message != "":
		return "error: " + message
	case code != "":
		return fmt.Sprintf("error (%s)", code)
	}
	return ""
}

func addArguments(arguments map[string]any, keyValues ...string) {
	for i := 0; i+1 < len(keyValues); i += 2 {
		if trimmed := strings.TrimSpace(keyValues[i+1]); trimmed != "" {
			arguments[keyValues[i]] = trimmed
		}
	}
}

func firstNonEmptyString(values ...string) string {
	for _, value := range values {
		if trimmed := strings.TrimSpace(value); trimmed != "" {
			return trimmed
		}
	}
	return ""
}
