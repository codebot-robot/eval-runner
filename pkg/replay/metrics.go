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
	"fmt"
	"strings"
	"sync"
)

// Mode controls whether a model execution path passes requests through, records live answers,
// or replays recorded answers with live miss fallthrough.
type Mode string

const (
	// ModePassthrough forwards all requests directly to the live model without recording or replaying.
	ModePassthrough Mode = "passthrough"
	// ModeRecord forwards all requests to the live model and records valid responses without altering live results.
	ModeRecord Mode = "record"
	// ModeReplay serves recorded responses on exact normalized-key hits, falls through to the live model on misses,
	// and never records responses.
	ModeReplay Mode = "replay"
)

const (
	// ExecutionPathServicePortal identifies model calls flowing through the service-portal HTTP model backend.
	ExecutionPathServicePortal = "service-portal"
	// ExecutionPathAgent identifies model calls flowing through the controller-hosted agent.Model decorator.
	ExecutionPathAgent = "agent"
)

const maxMissSummaryBytes = 512

// TokenCounts aggregates token counts across model requests.
type TokenCounts struct {
	InputTokens  int64 `json:"inputTokens,omitempty"`
	OutputTokens int64 `json:"outputTokens,omitempty"`
	TotalTokens  int64 `json:"totalTokens,omitempty"`
}

func (counts *TokenCounts) add(usage TokenUsage) {
	inputTokens := max(usage.InputTokens, 0)
	outputTokens := max(usage.OutputTokens, 0)
	totalTokens := usage.TotalTokens
	if totalTokens <= 0 {
		totalTokens = inputTokens + outputTokens
	}
	counts.InputTokens += int64(inputTokens)
	counts.OutputTokens += int64(outputTokens)
	counts.TotalTokens += int64(totalTokens)
}

// RunMetrics captures per-Run model call hit/miss counts, token accounting,
// and first-miss diagnostic context.
type RunMetrics struct {
	RunID          string          `json:"runId"`
	Mode           Mode            `json:"mode"`
	TotalRequests  int64           `json:"totalRequests"`
	Hits           int64           `json:"hits"`
	Misses         int64           `json:"misses"`
	Recorded       int64           `json:"recorded,omitempty"`
	RecordRejected int64           `json:"recordRejected,omitempty"`
	ReplayTokens   TokenCounts     `json:"replayTokens,omitempty"`
	LiveTokens     TokenCounts     `json:"liveTokens,omitempty"`
	FirstMiss      *MissDiagnostic `json:"firstMiss,omitempty"`
}

// LogEvent describes a single model request outcome emitted by the replay layer.
type LogEvent struct {
	RunID              string
	TaskID             string
	SampleID           string
	Mode               Mode
	Path               string
	Event              string // "hit", "miss", "recorded", "record_rejected", "passthrough"
	Key                string
	SelectedAnswerHash string
	CandidateCount     int
	Usage              TokenUsage
	Miss               *MissDiagnostic
	RejectReason       string
}

// EventLogger receives structured model request replay/recording log events.
type EventLogger func(event LogEvent)

// MetricsTracker tracks concurrency-safe per-Run replay and recording metrics.
type MetricsTracker struct {
	mu   sync.RWMutex
	runs map[string]*RunMetrics
}

// NewMetricsTracker constructs an empty MetricsTracker.
func NewMetricsTracker() *MetricsTracker {
	return &MetricsTracker{
		runs: make(map[string]*RunMetrics),
	}
}

func (tracker *MetricsTracker) ensureRunLocked(runID string, mode Mode) *RunMetrics {
	if tracker.runs == nil {
		tracker.runs = make(map[string]*RunMetrics)
	}
	metrics, exists := tracker.runs[runID]
	if !exists {
		metrics = &RunMetrics{
			RunID: runID,
			Mode:  mode,
		}
		tracker.runs[runID] = metrics
	} else if metrics.Mode == "" && mode != "" {
		metrics.Mode = mode
	}
	return metrics
}

// RecordHit increments hit and replayed token counters for a Run.
func (tracker *MetricsTracker) RecordHit(runID string, usage TokenUsage) {
	if tracker == nil || runID == "" {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	metrics := tracker.ensureRunLocked(runID, ModeReplay)
	metrics.TotalRequests++
	metrics.Hits++
	metrics.ReplayTokens.add(usage)
}

// RecordMiss increments miss and live fallthrough token counters for a Run,
// retaining the first miss diagnostic encountered for the Run.
func (tracker *MetricsTracker) RecordMiss(runID string, liveUsage TokenUsage, miss *MissDiagnostic) {
	if tracker == nil || runID == "" {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	metrics := tracker.ensureRunLocked(runID, ModeReplay)
	metrics.TotalRequests++
	metrics.Misses++
	metrics.LiveTokens.add(liveUsage)
	if metrics.FirstMiss == nil && miss != nil {
		metrics.FirstMiss = cloneMissDiagnostic(miss)
	}
}

// HasFirstMiss reports whether a first miss has already been recorded for the Run.
func (tracker *MetricsTracker) HasFirstMiss(runID string) bool {
	if tracker == nil || runID == "" {
		return false
	}
	tracker.mu.RLock()
	defer tracker.mu.RUnlock()
	metrics, exists := tracker.runs[runID]
	return exists && metrics.FirstMiss != nil
}

// RecordLiveCapture records a live model call that was successfully captured in record mode.
func (tracker *MetricsTracker) RecordLiveCapture(runID string, usage TokenUsage) {
	if tracker == nil || runID == "" {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	metrics := tracker.ensureRunLocked(runID, ModeRecord)
	metrics.TotalRequests++
	metrics.Recorded++
	metrics.LiveTokens.add(usage)
}

// RecordLiveRejection records a live model call whose response was rejected by validation in record mode.
func (tracker *MetricsTracker) RecordLiveRejection(runID string, usage TokenUsage) {
	if tracker == nil || runID == "" {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	metrics := tracker.ensureRunLocked(runID, ModeRecord)
	metrics.TotalRequests++
	metrics.RecordRejected++
	metrics.LiveTokens.add(usage)
}

// Snapshot returns a copy of the tracked metrics for a Run.
func (tracker *MetricsTracker) Snapshot(runID string) (RunMetrics, bool) {
	if tracker == nil || runID == "" {
		return RunMetrics{}, false
	}
	tracker.mu.RLock()
	defer tracker.mu.RUnlock()
	metrics, exists := tracker.runs[runID]
	if !exists {
		return RunMetrics{}, false
	}
	copied := *metrics
	if metrics.FirstMiss != nil {
		copied.FirstMiss = cloneMissDiagnostic(metrics.FirstMiss)
	}
	return copied, true
}

// Delete removes tracked metrics for a Run.
func (tracker *MetricsTracker) Delete(runID string) {
	if tracker == nil || runID == "" {
		return
	}
	tracker.mu.Lock()
	defer tracker.mu.Unlock()
	delete(tracker.runs, runID)
}

func cloneMissDiagnostic(miss *MissDiagnostic) *MissDiagnostic {
	if miss == nil {
		return nil
	}
	copied := *miss
	if len(miss.UnboundPlaceholders) > 0 {
		copied.UnboundPlaceholders = append([]string(nil), miss.UnboundPlaceholders...)
	}
	if miss.ClosestMatch != nil {
		closestCopy := *miss.ClosestMatch
		if len(miss.ClosestMatch.FieldDiffs) > 0 {
			closestCopy.FieldDiffs = append([]FieldDiff(nil), miss.ClosestMatch.FieldDiffs...)
		}
		copied.ClosestMatch = &closestCopy
	}
	return &copied
}

// FormatMissSummary builds a concise, bounded summary of a miss diagnostic and its closest recorded request.
func FormatMissSummary(miss *MissDiagnostic) string {
	if miss == nil {
		return ""
	}
	var parts []string
	if miss.Reason != "" {
		parts = append(parts, fmt.Sprintf("reason=%s", miss.Reason))
	}
	if len(miss.UnboundPlaceholders) > 0 {
		parts = append(parts, fmt.Sprintf("unbound=%s", strings.Join(miss.UnboundPlaceholders, ",")))
	}
	if miss.ClosestMatch != nil {
		if miss.ClosestMatch.FirstDifferencePath != "" {
			parts = append(parts, fmt.Sprintf("firstDiff=%s", miss.ClosestMatch.FirstDifferencePath))
		}
		parts = append(parts, fmt.Sprintf("similarity=%.2f", miss.ClosestMatch.Similarity))
		if len(miss.ClosestMatch.FieldDiffs) > 0 {
			firstDiff := miss.ClosestMatch.FieldDiffs[0]
			parts = append(parts, fmt.Sprintf("recorded=%q actual=%q", truncateString(firstDiff.Recorded, 80), truncateString(firstDiff.Actual, 80)))
		} else if miss.ClosestMatch.Summary != "" {
			parts = append(parts, miss.ClosestMatch.Summary)
		}
	}
	summary := strings.Join(parts, "; ")
	if len(summary) > maxMissSummaryBytes {
		return truncateString(summary, maxMissSummaryBytes)
	}
	return summary
}
