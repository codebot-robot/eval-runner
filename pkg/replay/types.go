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

// Package replay implements normalized LLM request/response trajectory recording
// and replay with deterministic placeholder restoration, whole-trajectory keying,
// seeded weighted multi-answer selection, miss diagnostics, and serializable
// recording snapshots.
package replay

import (
	"encoding/json"
	"errors"
	"time"
)

const (
	// CurrentRecordingSchemaVersion is the schema version written to serialized recordings.
	CurrentRecordingSchemaVersion = 1

	// BuiltinNormalizerVersion is the default normalizer version identifier.
	BuiltinNormalizerVersion = "v1"
)

var (
	// ErrInvalidResponse is returned when a model response is not eligible for
	// recording (for example non-200 status, error, truncated, filtered, or empty).
	ErrInvalidResponse = errors.New("invalid response for replay recording")

	// ErrUnboundPlaceholder is returned when restoring a recorded response
	// encounters a placeholder that was not bound during request normalization.
	ErrUnboundPlaceholder = errors.New("recorded response contains unbound placeholder")

	// ErrInvalidRule is returned when a normalization rule has an invalid name,
	// regular expression pattern, or capture group index.
	ErrInvalidRule = errors.New("invalid normalization rule")

	// ErrInvalidRecording is returned when deserializing or importing a malformed
	// or unsupported recording snapshot.
	ErrInvalidRecording = errors.New("invalid replay recording")
)

// Request represents a complete model request covering the full trajectory up to
// the current turn plus model configuration and settings.
//
// Callers may populate structured fields (Model, SystemPrompt, Tools, Settings,
// ModelConfig, Messages) and/or Extra for provider-specific or raw JSON fields.
// Every populated field is recursively normalized and hashed into the lookup key.
type Request struct {
	// Model identifies the requested model (for example "google/gemini-2.5-flash").
	Model string `json:"model,omitempty"`

	// SystemPrompt holds the system instruction or system prompt text.
	SystemPrompt string `json:"systemPrompt,omitempty"`

	// Tools holds tool or function declarations supplied to the model.
	Tools []json.RawMessage `json:"tools,omitempty"`

	// Settings holds model generation settings (for example temperature, topP, maxTokens).
	Settings map[string]any `json:"settings,omitempty"`

	// ModelConfig holds provider-level or client-level configuration that affects
	// model behavior (for example provider, endpoint path, thinking budget).
	ModelConfig map[string]any `json:"modelConfig,omitempty"`

	// Messages holds every conversation message and tool result accumulated so far.
	Messages []Message `json:"messages,omitempty"`

	// Extra holds any additional provider-specific request fields (such as raw
	// decoded HTTP JSON payload fields).
	Extra map[string]any `json:"extra,omitempty"`
}

// Message represents one turn in a conversation trajectory.
type Message struct {
	Role        string       `json:"role"`
	Text        string       `json:"text,omitempty"`
	ToolCalls   []ToolCall   `json:"toolCalls,omitempty"`
	ToolResults []ToolResult `json:"toolResults,omitempty"`
	Parts       []any        `json:"parts,omitempty"`
}

// ToolCall represents a tool invocation emitted by the model.
type ToolCall struct {
	ID        string         `json:"id,omitempty"`
	Name      string         `json:"name,omitempty"`
	Command   string         `json:"command,omitempty"`
	Arguments map[string]any `json:"arguments,omitempty"`
	Opaque    string         `json:"opaque,omitempty"`
}

// ToolResult represents the output returned to the model after executing a tool.
type ToolResult struct {
	ID       string `json:"id,omitempty"`
	Name     string `json:"name,omitempty"`
	Command  string `json:"command,omitempty"`
	Output   string `json:"output,omitempty"`
	ExitCode int    `json:"exitCode"`
	IsError  bool   `json:"isError,omitempty"`
}

// NormalizedRequest holds a canonicalized, placeholder-substituted Request.
type NormalizedRequest struct {
	Model        string         `json:"model,omitempty"`
	SystemPrompt string         `json:"systemPrompt,omitempty"`
	Tools        []any          `json:"tools,omitempty"`
	Settings     map[string]any `json:"settings,omitempty"`
	ModelConfig  map[string]any `json:"modelConfig,omitempty"`
	Messages     []Message      `json:"messages,omitempty"`
	Extra        map[string]any `json:"extra,omitempty"`
}

// TokenUsage records token counts for a single model response.
type TokenUsage struct {
	InputTokens  int `json:"inputTokens,omitempty"`
	OutputTokens int `json:"outputTokens,omitempty"`
	TotalTokens  int `json:"totalTokens,omitempty"`
}

// Response represents a model answer suitable for recording and replay.
type Response struct {
	// StatusCode is the HTTP status code returned by the model provider.
	// Zero is treated as 200 OK for in-process callers (such as agent.Model).
	StatusCode int `json:"statusCode,omitempty"`

	// FinishReason is the provider's stop reason (for example "stop",
	// "tool_calls", "length", "MAX_TOKENS", "content_filter", "SAFETY").
	FinishReason string `json:"finishReason,omitempty"`

	// Error holds any transport or provider error message. Non-empty Error marks
	// the response invalid for recording.
	Error string `json:"error,omitempty"`

	// Truncated explicitly marks a response as truncated.
	Truncated bool `json:"truncated,omitempty"`

	// Filtered explicitly marks a response as filtered or safety-blocked.
	Filtered bool `json:"filtered,omitempty"`

	// Text is the assistant's text reply.
	Text string `json:"text,omitempty"`

	// ToolCalls are tool invocations requested by the model.
	ToolCalls []ToolCall `json:"toolCalls,omitempty"`

	// Usage holds the token usage reported for this response.
	Usage TokenUsage `json:"usage,omitempty"`

	// RawBody optionally holds the raw JSON response body for HTTP proxy replay.
	RawBody json.RawMessage `json:"rawBody,omitempty"`

	// Headers optionally holds response headers worth preserving for HTTP proxy replay.
	Headers map[string]string `json:"headers,omitempty"`
}

// Outcome records the evaluation outcome of the run/sample that produced a recording.
// Both passing and failing runs are retained in the store to preserve live-like variance.
type Outcome string

const (
	// OutcomeUnknown indicates the outcome was not specified.
	OutcomeUnknown Outcome = ""
	// OutcomePass indicates the recording came from a passing run/sample.
	OutcomePass Outcome = "pass"
	// OutcomeFail indicates the recording came from a failing run/sample.
	OutcomeFail Outcome = "fail"
)

// RecordMetadata carries optional provenance metadata for a recorded response.
type RecordMetadata struct {
	RunID      string    `json:"runId,omitempty"`
	SampleID   string    `json:"sampleId,omitempty"`
	TaskID     string    `json:"taskId,omitempty"`
	Outcome    Outcome   `json:"outcome,omitempty"`
	RecordedAt time.Time `json:"recordedAt,omitempty"`
	// Weight overrides the default weight of 1 for this recorded answer.
	// Zero defaults to 1; negative values are rejected.
	Weight int64 `json:"weight,omitempty"`
}

// RecordResult reports the outcome of Store.Record.
type RecordResult struct {
	Key          string `json:"key"`
	ResponseHash string `json:"responseHash,omitempty"`
	Recorded     bool   `json:"recorded"`
	RejectReason string `json:"rejectReason,omitempty"`
}

// LookupContext identifies the current evaluation context used to seed
// deterministic weighted selection when multiple answers exist for a key.
type LookupContext struct {
	// RunID identifies the current Run.
	RunID string

	// SampleID identifies the current sample within the task/run.
	SampleID string

	// RequestIndex optionally disambiguates repeated identical requests within
	// the same (RunID, SampleID).
	RequestIndex int
}

// MissReason explains why a replay lookup did not serve a recorded answer.
type MissReason string

const (
	// MissReasonNotFound indicates no recorded entry matched the normalized request key.
	MissReasonNotFound MissReason = "not_found"

	// MissReasonUnboundPlaceholder indicates a key matched, but the selected recorded
	// answer contained one or more placeholders not bound by the current request.
	MissReasonUnboundPlaceholder MissReason = "unbound_placeholder"
)

// FieldDiff describes a structural difference at a specific request path.
type FieldDiff struct {
	Path     string `json:"path"`
	Recorded string `json:"recorded,omitempty"`
	Actual   string `json:"actual,omitempty"`
}

// ClosestMatch identifies the recorded request most similar to a missed lookup
// along with a compact diff summary for diagnosing normalization gaps.
type ClosestMatch struct {
	// Key is the lookup key of the closest recorded request.
	Key string `json:"key"`

	// Similarity is a score in [0, 1] where 1.0 indicates identical normalized text.
	Similarity float64 `json:"similarity"`

	// NormalizerVersion is the effective normalizer version stored with this entry.
	NormalizerVersion string `json:"normalizerVersion,omitempty"`

	// FirstDifferencePath points to the first structural field where the missed
	// request diverges from the closest recorded request.
	FirstDifferencePath string `json:"firstDifferencePath,omitempty"`

	// FieldDiffs lists bounded structured differences between the requests.
	FieldDiffs []FieldDiff `json:"fieldDiffs,omitempty"`

	// UnifiedDiff is a bounded unified diff between canonical JSON representations.
	UnifiedDiff string `json:"unifiedDiff,omitempty"`

	// Summary is a concise human-readable summary of the closest miss.
	Summary string `json:"summary"`
}

// MissDiagnostic captures diagnostic context when a replay lookup misses.
type MissDiagnostic struct {
	Reason              MissReason    `json:"reason"`
	RequestKey          string        `json:"requestKey"`
	UnboundPlaceholders []string      `json:"unboundPlaceholders,omitempty"`
	ClosestMatch        *ClosestMatch `json:"closestMatch,omitempty"`
}

// LookupResult describes the outcome of Store.Lookup.
type LookupResult struct {
	// Hit is true when a recorded answer was selected and safely restored.
	Hit bool

	// Key is the computed normalized lookup key for the request.
	Key string

	// Response is the restored model answer when Hit is true.
	Response *Response

	// SelectedAnswerHash identifies the recorded answer chosen by the weighted draw.
	SelectedAnswerHash string

	// CandidateCount is the number of distinct recorded answers stored for Key.
	CandidateCount int

	// TotalWeight is the sum of weights across all recorded answers stored for Key.
	TotalWeight int64

	// Miss is populated when Hit is false to explain why the lookup missed.
	Miss *MissDiagnostic
}

// AnswerSource records the contribution of a single source Run to an AnswerEntry.
// Retaining per-Run provenance enables removing a bad baseline Run's answers,
// restricting serving to trusted Runs, and making recording imports idempotent.
type AnswerSource struct {
	RunID           string    `json:"runId,omitempty"`
	SampleIDs       []string  `json:"sampleIds,omitempty"`
	TaskIDs         []string  `json:"taskIds,omitempty"`
	Weight          int64     `json:"weight"`
	Count           int64     `json:"count"`
	PassCount       int64     `json:"passCount,omitempty"`
	FailCount       int64     `json:"failCount,omitempty"`
	FirstRecordedAt time.Time `json:"firstRecordedAt,omitempty"`
	LastRecordedAt  time.Time `json:"lastRecordedAt,omitempty"`
}

// AnswerEntry stores one distinct normalized model response, its accumulated
// weight and counts, and per-Run provenance sources.
type AnswerEntry struct {
	ResponseHash    string         `json:"responseHash"`
	Response        Response       `json:"response"`
	Weight          int64          `json:"weight"`
	Count           int64          `json:"count"`
	PassCount       int64          `json:"passCount,omitempty"`
	FailCount       int64          `json:"failCount,omitempty"`
	FirstRecordedAt time.Time      `json:"firstRecordedAt,omitempty"`
	LastRecordedAt  time.Time      `json:"lastRecordedAt,omitempty"`
	Sources         []AnswerSource `json:"sources,omitempty"`
}

// KeyEntry stores a normalized request and all valid recorded answers for its key.
type KeyEntry struct {
	Key               string            `json:"key"`
	NormalizerVersion string            `json:"normalizerVersion"`
	NormalizedRequest NormalizedRequest `json:"normalizedRequest"`
	Answers           []AnswerEntry     `json:"answers"`
}

// Recording is a versioned, deterministic serializable snapshot of recorded
// trajectories suitable for persisting to ArtifactSink.
type Recording struct {
	SchemaVersion     int        `json:"schemaVersion"`
	NormalizerVersion string     `json:"normalizerVersion"`
	RunIDs            []string   `json:"runIds,omitempty"`
	Rules             []Rule     `json:"rules,omitempty"`
	Entries           []KeyEntry `json:"entries"`
}
