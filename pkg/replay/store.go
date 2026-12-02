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
	"slices"
	"sort"
	"sync"
	"time"
)

// LookupOption configures optional behavior for Store.Lookup and Store.DiagnoseMiss.
type LookupOption func(*lookupConfig)

type lookupConfig struct {
	diagnoseClosestMiss bool
	restrictRuns        bool
	allowedRuns         map[string]struct{}
}

// WithClosestMissDiagnosis enables O(store) closest-miss scanning and diffing
// when Store.Lookup misses with MissReasonNotFound. By default, Store.Lookup
// skips closest-miss diagnosis to keep hot-path misses O(1).
func WithClosestMissDiagnosis() LookupOption {
	return func(config *lookupConfig) {
		config.diagnoseClosestMiss = true
	}
}

// WithAllowedRuns restricts Store.Lookup or Store.DiagnoseMiss to consider only
// answers recorded by the specified trusted Run IDs. Passing no Run IDs
// restricts serving to the empty set so no recorded answers are eligible.
func WithAllowedRuns(runIDs ...string) LookupOption {
	return func(config *lookupConfig) {
		config.restrictRuns = true
		config.allowedRuns = make(map[string]struct{}, len(runIDs))
		for _, runID := range runIDs {
			if runID != "" {
				config.allowedRuns[runID] = struct{}{}
			}
		}
	}
}

func applyLookupOptions(options []LookupOption) lookupConfig {
	var config lookupConfig
	for _, option := range options {
		if option != nil {
			option(&config)
		}
	}
	return config
}

// Store is a concurrency-safe multi-answer trajectory recording and replay store.
// It keys entries by the full normalized request (including normalizer version),
// retains all valid recorded answers from both passing and failing runs along
// with per-Run provenance, selects answers via a deterministic seeded weighted
// draw, enforces unbound-placeholder rejection on restoration, and supports
// opt-in closest-miss diagnostics.
type Store struct {
	normalizer *Normalizer

	mutex   sync.RWMutex
	entries map[string]*KeyEntry
	runIDs  map[string]struct{}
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
		runIDs:     make(map[string]struct{}),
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
		return nil, fmt.Errorf("%w: construct normalizer from recording: %v", ErrInvalidRecording, err)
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

// RunIDs returns the sorted list of source Run IDs currently tracked in the store.
func (store *Store) RunIDs() []string {
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	return sortedRunIDSet(store.runIDs)
}

// HasRun reports whether runID has been recorded or imported into the store.
func (store *Store) HasRun(runID string) bool {
	if runID == "" {
		return false
	}
	store.mutex.RLock()
	defer store.mutex.RUnlock()
	_, exists := store.runIDs[runID]
	return exists
}

// RemoveRun removes all recorded answer contributions attributed to runID,
// recomputing weights and counts on shared answers, pruning answers and keys
// that no longer have any remaining sources, and removing runID from the tracked
// Run ID set. It returns true if runID was present in the store.
func (store *Store) RemoveRun(runID string) bool {
	if runID == "" {
		return false
	}

	store.mutex.Lock()
	defer store.mutex.Unlock()

	_, removed := store.runIDs[runID]
	delete(store.runIDs, runID)

	for key, entry := range store.entries {
		remainingAnswers := make([]AnswerEntry, 0, len(entry.Answers))
		for _, answer := range entry.Answers {
			remainingSources := make([]AnswerSource, 0, len(answer.Sources))
			answerModified := false
			for _, source := range answer.Sources {
				if source.RunID == runID {
					answerModified = true
					removed = true
					continue
				}
				remainingSources = append(remainingSources, source)
			}
			if !answerModified {
				remainingAnswers = append(remainingAnswers, answer)
				continue
			}
			if len(remainingSources) == 0 {
				continue
			}
			answer.Sources = remainingSources
			recomputeAnswerAggregates(&answer)
			remainingAnswers = append(remainingAnswers, answer)
		}
		if len(remainingAnswers) == 0 {
			delete(store.entries, key)
		} else {
			entry.Answers = remainingAnswers
		}
	}

	return removed
}

// FilterRuns returns a new Store containing only answer contributions attributed
// to allowedRunIDs, leaving the receiver unchanged. Unattributed answers are not
// included in the filtered store.
func (store *Store) FilterRuns(allowedRunIDs ...string) *Store {
	allowedSet := make(map[string]struct{}, len(allowedRunIDs))
	for _, runID := range allowedRunIDs {
		if runID != "" {
			allowedSet[runID] = struct{}{}
		}
	}

	store.mutex.RLock()
	defer store.mutex.RUnlock()

	filtered := NewStore(store.normalizer)
	for runID := range store.runIDs {
		if _, allowed := allowedSet[runID]; allowed {
			filtered.runIDs[runID] = struct{}{}
		}
	}

	for key, entry := range store.entries {
		filteredAnswers := filterAnswersByRuns(entry.Answers, allowedSet)
		if len(filteredAnswers) == 0 {
			continue
		}
		filtered.entries[key] = &KeyEntry{
			Key:               entry.Key,
			NormalizerVersion: entry.NormalizerVersion,
			NormalizedRequest: cloneNormalizedRequest(entry.NormalizedRequest),
			Answers:           filteredAnswers,
		}
		for _, answer := range filteredAnswers {
			for _, source := range answer.Sources {
				if source.RunID != "" {
					filtered.runIDs[source.RunID] = struct{}{}
				}
			}
		}
	}

	return filtered
}

// Record validates, normalizes, and stores a model response for request along
// with its source Run provenance. Invalid responses (non-200, error, truncated,
// filtered, empty, or malformed) are never stored and return an error wrapping
// ErrInvalidResponse. Valid responses from both passing and failing runs are
// retained and weighted.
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

	source := AnswerSource{
		RunID:           metadata.RunID,
		Weight:          weight,
		Count:           1,
		PassCount:       passIncrement,
		FailCount:       failIncrement,
		FirstRecordedAt: metadata.RecordedAt,
		LastRecordedAt:  metadata.RecordedAt,
	}
	if metadata.SampleID != "" {
		source.SampleIDs = []string{metadata.SampleID}
	}
	if metadata.TaskID != "" {
		source.TaskIDs = []string{metadata.TaskID}
	}

	answerEntry := AnswerEntry{
		ResponseHash: responseHash,
		Response:     normalizedResponse,
		Sources:      []AnswerSource{source},
	}
	recomputeAnswerAggregates(&answerEntry)

	store.mutex.Lock()
	defer store.mutex.Unlock()

	if metadata.RunID != "" {
		store.runIDs[metadata.RunID] = struct{}{}
	}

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
// By default, Lookup skips O(store) closest-miss diagnosis on a miss so hot-path
// misses stay O(1). Pass WithClosestMissDiagnosis() or call DiagnoseMiss
// explicitly when closest-miss diffs are needed for reporting or debugging.
// Pass WithAllowedRuns(...) to restrict serving to answers from trusted Runs.
//
// If the selected answer contains any unbound placeholder, Lookup rejects it and
// returns Hit=false with MissReasonUnboundPlaceholder rather than serving it.
func (store *Store) Lookup(request Request, lookupContext LookupContext, options ...LookupOption) (LookupResult, error) {
	config := applyLookupOptions(options)

	normalizedRequest, key, bindings, err := store.normalizer.NormalizeRequest(request)
	if err != nil {
		return LookupResult{}, fmt.Errorf("normalize request: %w", err)
	}

	store.mutex.RLock()
	entry, found := store.entries[key]
	var answersCopy []AnswerEntry
	if found {
		if config.restrictRuns {
			answersCopy = filterAnswersByRuns(entry.Answers, config.allowedRuns)
			if len(answersCopy) == 0 {
				found = false
			}
		} else {
			answersCopy = cloneAnswerEntries(entry.Answers)
		}
	}
	var diagnosticCandidates []diagnosticCandidate
	if !found && config.diagnoseClosestMiss && len(store.entries) > 0 {
		diagnosticCandidates = store.collectDiagnosticCandidatesLocked(config)
	}
	store.mutex.RUnlock()

	if !found {
		var closest *ClosestMatch
		if config.diagnoseClosestMiss {
			closest = diagnoseClosestMiss(normalizedRequest, store.normalizer.Version(), diagnosticCandidates)
		}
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

// DiagnoseMiss normalizes request and performs an O(store) search to find the
// closest recorded request along with structural and unified diff diagnostics.
// Callers on the hot model path should call Lookup without closest-miss
// diagnosis and invoke DiagnoseMiss only when reporting or debugging a miss.
//
// Pass WithAllowedRuns(...) to restrict candidate entries to trusted Runs.
func (store *Store) DiagnoseMiss(request Request, options ...LookupOption) (*ClosestMatch, error) {
	config := applyLookupOptions(options)

	normalizedRequest, _, _, err := store.normalizer.NormalizeRequest(request)
	if err != nil {
		return nil, fmt.Errorf("normalize request: %w", err)
	}

	store.mutex.RLock()
	diagnosticCandidates := store.collectDiagnosticCandidatesLocked(config)
	store.mutex.RUnlock()

	return diagnoseClosestMiss(normalizedRequest, store.normalizer.Version(), diagnosticCandidates), nil
}

func (store *Store) collectDiagnosticCandidatesLocked(config lookupConfig) []diagnosticCandidate {
	if len(store.entries) == 0 {
		return nil
	}
	candidates := make([]diagnosticCandidate, 0, len(store.entries))
	for _, candidate := range store.entries {
		if config.restrictRuns && !entryHasAllowedRun(candidate.Answers, config.allowedRuns) {
			continue
		}
		candidates = append(candidates, diagnosticCandidate{
			key:               candidate.Key,
			normalizerVersion: candidate.NormalizerVersion,
			normalizedRequest: candidate.NormalizedRequest,
		})
	}
	return candidates
}

// Export returns a deterministic, deep-copied Recording snapshot suitable for
// persisting to ArtifactSink.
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
		RunIDs:            sortedRunIDSet(store.runIDs),
		Rules:             store.normalizer.Rules(),
		Entries:           entries,
	}
}

// Import validates and merges entries from recording into store. Importing a
// Recording whose Run ID(s) have already been merged is idempotent: contributions
// from already-merged Run IDs are skipped so retries or duplicate imports do not
// double-count weights or counts.
func (store *Store) Import(recording Recording) error {
	if err := validateRecording(recording); err != nil {
		return err
	}

	incomingRunIDs := collectRecordingRunIDs(recording)
	preparedEntries := make([]KeyEntry, len(recording.Entries))
	hasUnattributedSources := false
	for i, entry := range recording.Entries {
		cloned := cloneKeyEntry(entry)
		for j := range cloned.Answers {
			sources := normalizeImportedAnswerSources(cloned.Answers[j], recording.RunIDs)
			for _, source := range sources {
				if source.RunID == "" {
					hasUnattributedSources = true
				}
			}
			cloned.Answers[j].Sources = sources
			recomputeAnswerAggregates(&cloned.Answers[j])
		}
		preparedEntries[i] = cloned
	}

	store.mutex.Lock()
	defer store.mutex.Unlock()

	// If this recording carries explicit Run IDs and every Run ID it represents
	// has already been merged (with no unattributed answers left over), skip the
	// entire import immediately.
	if len(incomingRunIDs) > 0 && !hasUnattributedSources && allRunIDsPresent(store.runIDs, incomingRunIDs) {
		return nil
	}

	// Also skip a legacy multi-run recording without per-answer sources if every
	// top-level Run ID in recording.RunIDs is already merged.
	if len(recording.RunIDs) > 0 && allRunIDsPresent(store.runIDs, incomingRunIDs) && allEntriesLackExplicitSources(recording.Entries) {
		return nil
	}

	for _, entry := range preparedEntries {
		for _, answer := range entry.Answers {
			filteredSources := make([]AnswerSource, 0, len(answer.Sources))
			for _, source := range answer.Sources {
				if source.RunID != "" {
					if _, alreadyMerged := store.runIDs[source.RunID]; alreadyMerged {
						continue
					}
				}
				filteredSources = append(filteredSources, source)
			}
			if len(filteredSources) == 0 {
				continue
			}
			answer.Sources = filteredSources
			recomputeAnswerAggregates(&answer)

			existing, exists := store.entries[entry.Key]
			if !exists {
				store.entries[entry.Key] = &KeyEntry{
					Key:               entry.Key,
					NormalizerVersion: entry.NormalizerVersion,
					NormalizedRequest: cloneNormalizedRequest(entry.NormalizedRequest),
					Answers:           []AnswerEntry{cloneAnswerEntry(answer)},
				}
			} else {
				mergeAnswerIntoEntry(existing, answer)
			}
		}
	}

	for _, runID := range incomingRunIDs {
		store.runIDs[runID] = struct{}{}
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
		RunIDs:            collectRecordingRunIDs(recording),
		Rules:             append([]Rule(nil), recording.Rules...),
		Entries:           make([]KeyEntry, len(recording.Entries)),
	}
	for i, entry := range recording.Entries {
		cloned := cloneKeyEntry(entry)
		for j := range cloned.Answers {
			for k := range cloned.Answers[j].Sources {
				cloned.Answers[j].Sources[k].SampleIDs = mergeSortedUniqueStrings(nil, cloned.Answers[j].Sources[k].SampleIDs)
				cloned.Answers[j].Sources[k].TaskIDs = mergeSortedUniqueStrings(nil, cloned.Answers[j].Sources[k].TaskIDs)
			}
			sortSources(cloned.Answers[j].Sources)
		}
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
		return Recording{}, fmt.Errorf("%w: decode JSON: %v", ErrInvalidRecording, err)
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return Recording{}, fmt.Errorf("%w: unexpected trailing JSON data", ErrInvalidRecording)
		}
		return Recording{}, fmt.Errorf("%w: invalid trailing JSON data: %v", ErrInvalidRecording, err)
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
// normalizer version into a single deterministic Recording snapshot. Merging is
// idempotent with respect to source Run IDs so repeated recordings from the same
// Run are not double-counted.
func MergeRecordings(recordings ...Recording) (Recording, error) {
	if len(recordings) == 0 {
		return Recording{}, fmt.Errorf("%w: at least one recording is required to merge", ErrInvalidRecording)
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
			return Recording{}, fmt.Errorf("%w: recordings[%d] normalizerVersion %q does not match %q", ErrInvalidRecording, i, recordings[i].NormalizerVersion, baseVersion)
		}
		if err := mergedStore.Import(recordings[i]); err != nil {
			return Recording{}, fmt.Errorf("recordings[%d]: %w", i, err)
		}
	}
	return mergedStore.Export(), nil
}

func validateRecording(recording Recording) error {
	if recording.SchemaVersion != CurrentRecordingSchemaVersion {
		return fmt.Errorf("%w: unsupported schemaVersion %d (expected %d)", ErrInvalidRecording, recording.SchemaVersion, CurrentRecordingSchemaVersion)
	}
	if recording.NormalizerVersion == "" {
		return fmt.Errorf("%w: normalizerVersion is required", ErrInvalidRecording)
	}
	for i, runID := range recording.RunIDs {
		if runID == "" {
			return fmt.Errorf("%w: runIds[%d] must not be empty", ErrInvalidRecording, i)
		}
	}
	for i, entry := range recording.Entries {
		if entry.Key == "" {
			return fmt.Errorf("%w: entries[%d] key must not be empty", ErrInvalidRecording, i)
		}
		if len(entry.Answers) == 0 {
			return fmt.Errorf("%w: entries[%d] (%s) must have at least one answer", ErrInvalidRecording, i, entry.Key)
		}
		for j, answer := range entry.Answers {
			if answer.ResponseHash == "" {
				return fmt.Errorf("%w: entries[%d].answers[%d] responseHash must not be empty", ErrInvalidRecording, i, j)
			}
			if answer.Weight <= 0 {
				return fmt.Errorf("%w: entries[%d].answers[%d] weight must be positive, got %d", ErrInvalidRecording, i, j, answer.Weight)
			}
			if err := ValidateResponse(answer.Response); err != nil {
				return fmt.Errorf("%w: entries[%d].answers[%d]: %v", ErrInvalidRecording, i, j, err)
			}
			if len(answer.Sources) > 0 {
				var sourceWeightSum int64
				seenSourceRuns := make(map[string]struct{}, len(answer.Sources))
				for k, source := range answer.Sources {
					if source.Weight <= 0 {
						return fmt.Errorf("%w: entries[%d].answers[%d].sources[%d] weight must be positive, got %d", ErrInvalidRecording, i, j, k, source.Weight)
					}
					if source.Count < 0 || source.PassCount < 0 || source.FailCount < 0 {
						return fmt.Errorf("%w: entries[%d].answers[%d].sources[%d] counts must be non-negative", ErrInvalidRecording, i, j, k)
					}
					if _, duplicate := seenSourceRuns[source.RunID]; duplicate {
						return fmt.Errorf("%w: entries[%d].answers[%d].sources[%d] duplicate runId %q", ErrInvalidRecording, i, j, k, source.RunID)
					}
					seenSourceRuns[source.RunID] = struct{}{}
					sourceWeightSum += source.Weight
				}
				if sourceWeightSum != answer.Weight {
					return fmt.Errorf("%w: entries[%d].answers[%d] weight %d does not match sum of source weights %d", ErrInvalidRecording, i, j, answer.Weight, sourceWeightSum)
				}
			}
		}
	}
	return nil
}

func collectRecordingRunIDs(recording Recording) []string {
	runIDSet := make(map[string]struct{}, len(recording.RunIDs))
	for _, runID := range recording.RunIDs {
		if runID != "" {
			runIDSet[runID] = struct{}{}
		}
	}
	for _, entry := range recording.Entries {
		for _, answer := range entry.Answers {
			for _, source := range answer.Sources {
				if source.RunID != "" {
					runIDSet[source.RunID] = struct{}{}
				}
			}
		}
	}
	return sortedRunIDSet(runIDSet)
}

func sortedRunIDSet(runIDSet map[string]struct{}) []string {
	if len(runIDSet) == 0 {
		return nil
	}
	result := make([]string, 0, len(runIDSet))
	for runID := range runIDSet {
		result = append(result, runID)
	}
	slices.Sort(result)
	return result
}

func allRunIDsPresent(existing map[string]struct{}, incoming []string) bool {
	for _, runID := range incoming {
		if _, exists := existing[runID]; !exists {
			return false
		}
	}
	return true
}

func allEntriesLackExplicitSources(entries []KeyEntry) bool {
	for _, entry := range entries {
		for _, answer := range entry.Answers {
			if len(answer.Sources) > 0 {
				return false
			}
		}
	}
	return true
}

func normalizeImportedAnswerSources(answer AnswerEntry, recordingRunIDs []string) []AnswerSource {
	if len(answer.Sources) > 0 {
		sources := cloneAnswerSources(answer.Sources)
		for i := range sources {
			sources[i].SampleIDs = mergeSortedUniqueStrings(nil, sources[i].SampleIDs)
			sources[i].TaskIDs = mergeSortedUniqueStrings(nil, sources[i].TaskIDs)
		}
		sortSources(sources)
		return sources
	}
	runID := ""
	if len(recordingRunIDs) == 1 {
		runID = recordingRunIDs[0]
	}
	return []AnswerSource{
		{
			RunID:           runID,
			Weight:          answer.Weight,
			Count:           answer.Count,
			PassCount:       answer.PassCount,
			FailCount:       answer.FailCount,
			FirstRecordedAt: answer.FirstRecordedAt,
			LastRecordedAt:  answer.LastRecordedAt,
		},
	}
}

func filterAnswersByRuns(answers []AnswerEntry, allowedRuns map[string]struct{}) []AnswerEntry {
	if len(allowedRuns) == 0 {
		return nil
	}
	var filtered []AnswerEntry
	for _, answer := range answers {
		var keptSources []AnswerSource
		for _, source := range answer.Sources {
			if source.RunID == "" {
				continue
			}
			if _, allowed := allowedRuns[source.RunID]; allowed {
				keptSources = append(keptSources, cloneAnswerSource(source))
			}
		}
		if len(keptSources) == 0 {
			continue
		}
		cloned := cloneAnswerEntry(answer)
		cloned.Sources = keptSources
		recomputeAnswerAggregates(&cloned)
		filtered = append(filtered, cloned)
	}
	sortAnswers(filtered)
	return filtered
}

func entryHasAllowedRun(answers []AnswerEntry, allowedRuns map[string]struct{}) bool {
	if len(allowedRuns) == 0 {
		return false
	}
	for _, answer := range answers {
		for _, source := range answer.Sources {
			if source.RunID == "" {
				continue
			}
			if _, allowed := allowedRuns[source.RunID]; allowed {
				return true
			}
		}
	}
	return false
}

func mergeAnswerIntoEntry(entry *KeyEntry, incoming AnswerEntry) {
	for i := range entry.Answers {
		if entry.Answers[i].ResponseHash == incoming.ResponseHash {
			mergeAnswerSources(&entry.Answers[i], incoming.Sources)
			recomputeAnswerAggregates(&entry.Answers[i])
			return
		}
	}
	cloned := cloneAnswerEntry(incoming)
	recomputeAnswerAggregates(&cloned)
	entry.Answers = append(entry.Answers, cloned)
	sortAnswers(entry.Answers)
}

func mergeAnswerSources(target *AnswerEntry, incomingSources []AnswerSource) {
	for _, incoming := range incomingSources {
		merged := false
		for i := range target.Sources {
			if target.Sources[i].RunID == incoming.RunID {
				mergeAnswerSource(&target.Sources[i], incoming)
				merged = true
				break
			}
		}
		if !merged {
			target.Sources = append(target.Sources, cloneAnswerSource(incoming))
		}
	}
	sortSources(target.Sources)
}

func mergeAnswerSource(target *AnswerSource, incoming AnswerSource) {
	target.Weight += incoming.Weight
	target.Count += incoming.Count
	target.PassCount += incoming.PassCount
	target.FailCount += incoming.FailCount
	target.SampleIDs = mergeSortedUniqueStrings(target.SampleIDs, incoming.SampleIDs)
	target.TaskIDs = mergeSortedUniqueStrings(target.TaskIDs, incoming.TaskIDs)
	if !incoming.FirstRecordedAt.IsZero() && (target.FirstRecordedAt.IsZero() || incoming.FirstRecordedAt.Before(target.FirstRecordedAt)) {
		target.FirstRecordedAt = incoming.FirstRecordedAt
	}
	if !incoming.LastRecordedAt.IsZero() && incoming.LastRecordedAt.After(target.LastRecordedAt) {
		target.LastRecordedAt = incoming.LastRecordedAt
	}
}

func recomputeAnswerAggregates(answer *AnswerEntry) {
	if len(answer.Sources) == 0 {
		return
	}
	sortSources(answer.Sources)
	var weight, count, passCount, failCount int64
	var firstRecordedAt, lastRecordedAt time.Time
	for _, source := range answer.Sources {
		weight += source.Weight
		count += source.Count
		passCount += source.PassCount
		failCount += source.FailCount
		if !source.FirstRecordedAt.IsZero() && (firstRecordedAt.IsZero() || source.FirstRecordedAt.Before(firstRecordedAt)) {
			firstRecordedAt = source.FirstRecordedAt
		}
		if !source.LastRecordedAt.IsZero() && source.LastRecordedAt.After(lastRecordedAt) {
			lastRecordedAt = source.LastRecordedAt
		}
	}
	answer.Weight = weight
	answer.Count = count
	answer.PassCount = passCount
	answer.FailCount = failCount
	answer.FirstRecordedAt = firstRecordedAt
	answer.LastRecordedAt = lastRecordedAt
}

func mergeSortedUniqueStrings(existing []string, incoming []string) []string {
	if len(existing) == 0 && len(incoming) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(existing)+len(incoming))
	for _, value := range existing {
		if value != "" {
			seen[value] = struct{}{}
		}
	}
	for _, value := range incoming {
		if value != "" {
			seen[value] = struct{}{}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	result := make([]string, 0, len(seen))
	for value := range seen {
		result = append(result, value)
	}
	slices.Sort(result)
	return result
}

func sortAnswers(answers []AnswerEntry) {
	sort.Slice(answers, func(i, j int) bool {
		return answers[i].ResponseHash < answers[j].ResponseHash
	})
}

func sortSources(sources []AnswerSource) {
	sort.Slice(sources, func(i, j int) bool {
		return sources[i].RunID < sources[j].RunID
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
	cloned.Sources = cloneAnswerSources(answer.Sources)
	return cloned
}

func cloneAnswerSources(sources []AnswerSource) []AnswerSource {
	if sources == nil {
		return nil
	}
	cloned := make([]AnswerSource, len(sources))
	for i, source := range sources {
		cloned[i] = cloneAnswerSource(source)
	}
	return cloned
}

func cloneAnswerSource(source AnswerSource) AnswerSource {
	cloned := source
	if source.SampleIDs != nil {
		cloned.SampleIDs = append([]string(nil), source.SampleIDs...)
	}
	if source.TaskIDs != nil {
		cloned.TaskIDs = append([]string(nil), source.TaskIDs...)
	}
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
