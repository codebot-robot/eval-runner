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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
)

// Store is a concurrency-safe multi-answer trajectory recording and replay store.
// It keys entries by the full normalized request (including normalizer version),
// retains all valid recorded answers from both passing and failing runs, selects
// answers via a deterministic seeded weighted draw, enforces unbound-placeholder
// rejection on restoration, and reports closest-miss diagnostics.
type Store struct {
	normalizer *Normalizer

	mutex   sync.RWMutex
	entries map[string]*KeyEntry
}

// NewStore creates a new empty replay Store using the supplied normalizer.
// If normalizer is nil, ExactNormalizer() is used.
func NewStore(normalizer *Normalizer) *Store {
	if normalizer == nil {
		normalizer = ExactNormalizer()
	}
	return &Store{
		normalizer: normalizer,
		entries:    make(map[string]*KeyEntry),
	}
}

// StoreFromRecording creates a Store initialized with the normalizer rules and
// recorded entries from recording.
func StoreFromRecording(recording Recording) (*Store, error) {
	if err := validateRecording(recording); err != nil {
		return nil, err
	}
	baseVersion := extractBaseVersion(recording.NormalizerVersion)
	normalizer, err := NewNormalizer(WithVersion(baseVersion), WithRules(recording.Rules...))
	if err != nil {
		return nil, fmt.Errorf("construct normalizer from recording: %v: %w", err, ErrInvalidRecording)
	}
	store := NewStore(normalizer)
	if err := store.Import(recording); err != nil {
		return nil, err
	}
	return store, nil
}

func extractBaseVersion(effectiveVersion string) string {
	for i := 0; i < len(effectiveVersion); i++ {
		if effectiveVersion[i] == ':' {
			return effectiveVersion[:i]
		}
	}
	return effectiveVersion
}

// Normalizer returns the store's configured Normalizer.
func (store *Store) Normalizer() *Normalizer {
	return store.normalizer
}

// KeyCount returns the number of distinct normalized request keys recorded.
func (store *Store) KeyCount() int {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	return len(store.entries)
}

// Record validates, normalizes, and stores a model response for request.
// Invalid responses (non-200, error, truncated, filtered, empty, or malformed)
// are never stored and return an error wrapping ErrInvalidResponse.
// Valid responses from both passing and failing runs are retained and weighted.
func (store *Store) Record(request Request, response Response, metadata RecordMetadata) (RecordResult, error) {
	if metadata.Weight < 0 {
		return RecordResult{}, fmt.Errorf("record weight must be non-negative, got %d", metadata.Weight)
	}
	weight := metadata.Weight
	if weight == 0 {
		weight = 1
	}

	if err := ValidateResponse(response); err != nil {
		return RecordResult{
			Recorded:     false,
			RejectReason: err.Error(),
		}, err
	}

	normalizedRequest, key, bindings, err := store.normalizer.NormalizeRequest(request)
	if err != nil {
		return RecordResult{}, fmt.Errorf("normalize request: %w", err)
	}

	normalizedResponse, err := store.normalizer.NormalizeResponse(response, bindings)
	if err != nil {
		return RecordResult{}, fmt.Errorf("normalize response: %w", err)
	}

	responseHash, err := ComputeResponseHash(normalizedResponse)
	if err != nil {
		return RecordResult{}, err
	}

	var passIncrement, failIncrement int64
	switch metadata.Outcome {
	case OutcomePass:
		passIncrement = 1
	case OutcomeFail:
		failIncrement = 1
	}

	answerEntry := AnswerEntry{
		ResponseHash:    responseHash,
		Response:        normalizedResponse,
		Weight:          weight,
		Count:           1,
		PassCount:       passIncrement,
		FailCount:       failIncrement,
		FirstRecordedAt: metadata.RecordedAt,
		LastRecordedAt:  metadata.RecordedAt,
	}

	store.mutex.Lock()
	defer store.mutex.Unlock()

	existingEntry, exists := store.entries[key]
	if !exists {
		store.entries[key] = &KeyEntry{
			Key:               key,
			NormalizerVersion: store.normalizer.Version(),
			NormalizedRequest: normalizedRequest,
			Answers:           []AnswerEntry{answerEntry},
		}
	} else {
		mergeAnswerIntoEntry(existingEntry, answerEntry)
	}

	return RecordResult{
		Key:          key,
		ResponseHash: responseHash,
		Recorded:     true,
	}, nil
}

// Lookup normalizes request, searches for recorded answers under its
// whole-trajectory key, performs a deterministic weighted draw seeded by
// (lookupContext, key), and restores bound placeholders into the selected answer.
//
// If no entry matches, Lookup returns Hit=false with closest-miss diagnostics.
// If the selected answer contains any unbound placeholder, Lookup rejects it and
// returns Hit=false with MissReasonUnboundPlaceholder rather than serving it.
func (store *Store) Lookup(request Request, lookupContext LookupContext) (LookupResult, error) {
	normalizedRequest, key, bindings, err := store.normalizer.NormalizeRequest(request)
	if err != nil {
		return LookupResult{}, fmt.Errorf("normalize request: %w", err)
	}

	store.mutex.RLock()
	entry, found := store.entries[key]
	var answersCopy []AnswerEntry
	var diagnosticCandidates []diagnosticCandidate
	if found {
		answersCopy = cloneAnswerEntries(entry.Answers)
	} else if len(store.entries) > 0 {
		diagnosticCandidates = make([]diagnosticCandidate, 0, len(store.entries))
		for _, candidate := range store.entries {
			diagnosticCandidates = append(diagnosticCandidates, diagnosticCandidate{
				key:               candidate.Key,
				normalizerVersion: candidate.NormalizerVersion,
				normalizedRequest: candidate.NormalizedRequest,
			})
		}
	}
	store.mutex.RUnlock()

	if !found {
		closest := diagnoseClosestMiss(normalizedRequest, store.normalizer.Version(), diagnosticCandidates)
		return LookupResult{
			Hit: false,
			Key: key,
			Miss: &MissDiagnostic{
				Reason:       MissReasonNotFound,
				RequestKey:   key,
				ClosestMatch: closest,
			},
		}, nil
	}

	selected, totalWeight, err := SelectWeightedAnswer(lookupContext, key, answersCopy)
	if err != nil {
		return LookupResult{}, fmt.Errorf("select weighted answer for key %s: %w", key, err)
	}

	restored, unboundPlaceholders, restoreErr := RestoreResponse(selected.Response, bindings)
	if restoreErr != nil {
		if errors.Is(restoreErr, ErrUnboundPlaceholder) {
			return LookupResult{
				Hit:                false,
				Key:                key,
				SelectedAnswerHash: selected.ResponseHash,
				CandidateCount:     len(answersCopy),
				TotalWeight:        totalWeight,
				Miss: &MissDiagnostic{
					Reason:              MissReasonUnboundPlaceholder,
					RequestKey:          key,
					UnboundPlaceholders: unboundPlaceholders,
				},
			}, nil
		}
		return LookupResult{}, fmt.Errorf("restore response for key %s: %w", key, restoreErr)
	}

	return LookupResult{
		Hit:                true,
		Key:                key,
		Response:           &restored,
		SelectedAnswerHash: selected.ResponseHash,
		CandidateCount:     len(answersCopy),
		TotalWeight:        totalWeight,
	}, nil
}

// Export returns a deterministic, deep-copied Recording snapshot suitable for
// persisting to artifacts.Store.
func (store *Store) Export() Recording {
	store.mutex.RLock()
	defer store.mutex.RUnlock()

	entries := make([]KeyEntry, 0, len(store.entries))
	for _, entry := range store.entries {
		entries = append(entries, cloneKeyEntry(*entry))
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Key < entries[j].Key
	})

	return Recording{
		SchemaVersion:     CurrentRecordingSchemaVersion,
		NormalizerVersion: store.normalizer.Version(),
		Rules:             store.normalizer.Rules(),
		Entries:           entries,
	}
}

// Import validates and merges all entries from recording into store. Matching
// (key, responseHash) answers have their weights and counts summed so recordings
// from multiple baseline runs can be combined cleanly.
func (store *Store) Import(recording Recording) error {
	if err := validateRecording(recording); err != nil {
		return err
	}

	clonedEntries := make([]KeyEntry, len(recording.Entries))
	for i, entry := range recording.Entries {
		clonedEntries[i] = cloneKeyEntry(entry)
	}

	store.mutex.Lock()
	defer store.mutex.Unlock()

	for _, entry := range clonedEntries {
		existing, exists := store.entries[entry.Key]
		if !exists {
			entryCopy := entry
			sortAnswers(entryCopy.Answers)
			store.entries[entry.Key] = &entryCopy
			continue
		}
		for _, answer := range entry.Answers {
			mergeAnswerIntoEntry(existing, answer)
		}
	}
	return nil
}

// MarshalRecording serializes recording to deterministic indented JSON bytes.
func MarshalRecording(recording Recording) ([]byte, error) {
	if err := validateRecording(recording); err != nil {
		return nil, err
	}
	normalized := Recording{
		SchemaVersion:     recording.SchemaVersion,
		NormalizerVersion: recording.NormalizerVersion,
		Rules:             append([]Rule(nil), recording.Rules...),
		Entries:           make([]KeyEntry, len(recording.Entries)),
	}
	for i, entry := range recording.Entries {
		cloned := cloneKeyEntry(entry)
		sortAnswers(cloned.Answers)
		normalized.Entries[i] = cloned
	}
	sort.Slice(normalized.Entries, func(i, j int) bool {
		return normalized.Entries[i].Key < normalized.Entries[j].Key
	})

	encoded, err := json.MarshalIndent(normalized, "", "  ")
	if err != nil {
		return nil, fmt.Errorf("marshal recording: %w", err)
	}
	encoded = append(encoded, '\n')
	return encoded, nil
}

// UnmarshalRecording parses and validates a serialized Recording snapshot.
func UnmarshalRecording(data []byte) (Recording, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()

	var recording Recording
	if err := decoder.Decode(&recording); err != nil {
		return Recording{}, fmt.Errorf("decode JSON: %v: %w", err, ErrInvalidRecording)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return Recording{}, fmt.Errorf("unexpected trailing JSON data: %w", ErrInvalidRecording)
		}
		return Recording{}, fmt.Errorf("invalid trailing JSON data: %v: %w", err, ErrInvalidRecording)
	}
	if err := validateRecording(recording); err != nil {
		return Recording{}, err
	}
	return recording, nil
}

// WriteRecording writes a serialized Recording snapshot to writer.
func WriteRecording(writer io.Writer, recording Recording) error {
	data, err := MarshalRecording(recording)
	if err != nil {
		return err
	}
	_, err = writer.Write(data)
	return err
}

// ReadRecording reads and validates a serialized Recording snapshot from reader.
func ReadRecording(reader io.Reader) (Recording, error) {
	data, err := io.ReadAll(reader)
	if err != nil {
		return Recording{}, fmt.Errorf("read recording: %w", err)
	}
	return UnmarshalRecording(data)
}

// MergeRecordings combines multiple validated Recordings that share the same
// normalizer version into a single deterministic Recording snapshot with
// summed weights and counts for matching (key, responseHash) entries.
func MergeRecordings(recordings ...Recording) (Recording, error) {
	if len(recordings) == 0 {
		return Recording{}, fmt.Errorf("at least one recording is required to merge: %w", ErrInvalidRecording)
	}
	if err := validateRecording(recordings[0]); err != nil {
		return Recording{}, err
	}
	baseVersion := recordings[0].NormalizerVersion
	mergedStore, err := StoreFromRecording(recordings[0])
	if err != nil {
		return Recording{}, err
	}
	for i := 1; i < len(recordings); i++ {
		if err := validateRecording(recordings[i]); err != nil {
			return Recording{}, fmt.Errorf("recordings[%d]: %w", i, err)
		}
		if recordings[i].NormalizerVersion != baseVersion {
			return Recording{}, fmt.Errorf("recordings[%d] normalizerVersion %q does not match %q: %w", i, recordings[i].NormalizerVersion, baseVersion, ErrInvalidRecording)
		}
		if err := mergedStore.Import(recordings[i]); err != nil {
			return Recording{}, fmt.Errorf("recordings[%d]: %w", i, err)
		}
	}
	return mergedStore.Export(), nil
}

func validateRecording(recording Recording) error {
	if recording.SchemaVersion != CurrentRecordingSchemaVersion {
		return fmt.Errorf("unsupported schemaVersion %d (expected %d): %w", recording.SchemaVersion, CurrentRecordingSchemaVersion, ErrInvalidRecording)
	}
	if recording.NormalizerVersion == "" {
		return fmt.Errorf("normalizerVersion is required: %w", ErrInvalidRecording)
	}
	for i, entry := range recording.Entries {
		if entry.Key == "" {
			return fmt.Errorf("entries[%d] key must not be empty: %w", i, ErrInvalidRecording)
		}
		if len(entry.Answers) == 0 {
			return fmt.Errorf("entries[%d] (%s) must have at least one answer: %w", i, entry.Key, ErrInvalidRecording)
		}
		for j, answer := range entry.Answers {
			if answer.ResponseHash == "" {
				return fmt.Errorf("entries[%d].answers[%d] responseHash must not be empty: %w", i, j, ErrInvalidRecording)
			}
			if answer.Weight <= 0 {
				return fmt.Errorf("entries[%d].answers[%d] weight must be positive, got %d: %w", i, j, answer.Weight, ErrInvalidRecording)
			}
			if err := ValidateResponse(answer.Response); err != nil {
				return fmt.Errorf("entries[%d].answers[%d]: %v: %w", i, j, err, ErrInvalidRecording)
			}
		}
	}
	return nil
}

func mergeAnswerIntoEntry(entry *KeyEntry, incoming AnswerEntry) {
	for i := range entry.Answers {
		if entry.Answers[i].ResponseHash == incoming.ResponseHash {
			entry.Answers[i].Weight += incoming.Weight
			entry.Answers[i].Count += incoming.Count
			entry.Answers[i].PassCount += incoming.PassCount
			entry.Answers[i].FailCount += incoming.FailCount
			if !incoming.FirstRecordedAt.IsZero() && (entry.Answers[i].FirstRecordedAt.IsZero() || incoming.FirstRecordedAt.Before(entry.Answers[i].FirstRecordedAt)) {
				entry.Answers[i].FirstRecordedAt = incoming.FirstRecordedAt
			}
			if !incoming.LastRecordedAt.IsZero() && incoming.LastRecordedAt.After(entry.Answers[i].LastRecordedAt) {
				entry.Answers[i].LastRecordedAt = incoming.LastRecordedAt
			}
			return
		}
	}
	entry.Answers = append(entry.Answers, cloneAnswerEntry(incoming))
	sortAnswers(entry.Answers)
}

func sortAnswers(answers []AnswerEntry) {
	sort.Slice(answers, func(i, j int) bool {
		return answers[i].ResponseHash < answers[j].ResponseHash
	})
}

func cloneKeyEntry(entry KeyEntry) KeyEntry {
	return KeyEntry{
		Key:               entry.Key,
		NormalizerVersion: entry.NormalizerVersion,
		NormalizedRequest: cloneNormalizedRequest(entry.NormalizedRequest),
		Answers:           cloneAnswerEntries(entry.Answers),
	}
}

func cloneNormalizedRequest(request NormalizedRequest) NormalizedRequest {
	cloned := NormalizedRequest{
		Model:        request.Model,
		SystemPrompt: request.SystemPrompt,
		Tools:        cloneAnySlice(request.Tools),
		Settings:     cloneAnyMap(request.Settings),
		ModelConfig:  cloneAnyMap(request.ModelConfig),
		Extra:        cloneAnyMap(request.Extra),
	}
	if request.Messages != nil {
		cloned.Messages = make([]Message, len(request.Messages))
		for i, message := range request.Messages {
			clonedMessage := Message{
				Role:  message.Role,
				Text:  message.Text,
				Parts: cloneAnySlice(message.Parts),
			}
			if message.ToolCalls != nil {
				clonedMessage.ToolCalls = make([]ToolCall, len(message.ToolCalls))
				for j, toolCall := range message.ToolCalls {
					clonedMessage.ToolCalls[j] = cloneToolCall(toolCall)
				}
			}
			if message.ToolResults != nil {
				clonedMessage.ToolResults = append([]ToolResult(nil), message.ToolResults...)
			}
			cloned.Messages[i] = clonedMessage
		}
	}
	return cloned
}

func cloneToolCall(toolCall ToolCall) ToolCall {
	return ToolCall{
		ID:        toolCall.ID,
		Name:      toolCall.Name,
		Command:   toolCall.Command,
		Arguments: cloneAnyMap(toolCall.Arguments),
		Opaque:    toolCall.Opaque,
	}
}

func cloneAnyMap(input map[string]any) map[string]any {
	if input == nil {
		return nil
	}
	cloned := make(map[string]any, len(input))
	for key, value := range input {
		cloned[key] = cloneAnyValue(value)
	}
	return cloned
}

func cloneAnySlice(input []any) []any {
	if input == nil {
		return nil
	}
	cloned := make([]any, len(input))
	for i, element := range input {
		cloned[i] = cloneAnyValue(element)
	}
	return cloned
}

func cloneAnyValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return cloneAnyMap(typed)
	case []any:
		return cloneAnySlice(typed)
	case json.RawMessage:
		return append(json.RawMessage(nil), typed...)
	default:
		return typed
	}
}

func cloneAnswerEntries(answers []AnswerEntry) []AnswerEntry {
	cloned := make([]AnswerEntry, len(answers))
	for i, answer := range answers {
		cloned[i] = cloneAnswerEntry(answer)
	}
	return cloned
}

func cloneAnswerEntry(answer AnswerEntry) AnswerEntry {
	cloned := answer
	cloned.Response = cloneResponse(answer.Response)
	return cloned
}

func cloneResponse(response Response) Response {
	cloned := response
	if response.ToolCalls != nil {
		cloned.ToolCalls = make([]ToolCall, len(response.ToolCalls))
		for i, toolCall := range response.ToolCalls {
			cloned.ToolCalls[i] = cloneToolCall(toolCall)
		}
	}
	if response.RawBody != nil {
		cloned.RawBody = append(json.RawMessage(nil), response.RawBody...)
	}
	if response.Headers != nil {
		cloned.Headers = make(map[string]string, len(response.Headers))
		for key, value := range response.Headers {
			cloned.Headers[key] = value
		}
	}
	return cloned
}
