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

// Package modelcache provides a minimal content-addressed LLM response cache
// for agent.Model.Generate and an optional HTTP reverse-proxy handler for
// service-portals BackendUrl routing.
package modelcache

import (
	"context"
	"encoding"
	"encoding/json"
	"fmt"
	"strings"
	"sync"

	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/go-logr/logr"
)

// Mode controls how the content-addressed LLM response cache operates.
type Mode string

var (
	_ encoding.TextUnmarshaler = (*Mode)(nil)
	_ encoding.TextMarshaler   = Mode("")
)

const (
	// ModeOff passes all requests directly to upstream with no cache reads or writes.
	ModeOff Mode = "off"
	// ModeRecord forwards requests to upstream and writes successful responses to the cache.
	ModeRecord Mode = "record"
	// ModeReplay serves cached responses on hit and falls through to upstream on miss without writing back.
	ModeReplay Mode = "replay"
)

// ParseMode parses a model cache mode string. Empty string defaults to ModeOff.
func ParseMode(raw string) (Mode, error) {
	switch Mode(strings.ToLower(strings.TrimSpace(raw))) {
	case "", ModeOff:
		return ModeOff, nil
	case ModeRecord:
		return ModeRecord, nil
	case ModeReplay:
		return ModeReplay, nil
	default:
		return "", fmt.Errorf("invalid model cache mode %q: must be one of %q, %q, or %q", raw, ModeOff, ModeRecord, ModeReplay)
	}
}

// UnmarshalText parses a model cache mode string using ParseMode.
func (mode *Mode) UnmarshalText(text []byte) error {
	parsed, err := ParseMode(string(text))
	if err != nil {
		return err
	}
	*mode = parsed
	return nil
}

// MarshalText formats the model cache mode, defaulting empty values to ModeOff.
func (mode Mode) MarshalText() ([]byte, error) {
	if mode == "" {
		return []byte(ModeOff), nil
	}
	return []byte(mode), nil
}

// Store persists and retrieves content-addressed cache entries by relative key.
type Store interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Put(ctx context.Context, key string, value []byte) error
}

// MemoryStore is a concurrency-safe in-memory Store intended for unit tests.
type MemoryStore struct {
	mu      sync.RWMutex
	entries map[string][]byte
}

var _ Store = (*MemoryStore)(nil)

// NewMemoryStore creates an empty MemoryStore.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{entries: make(map[string][]byte)}
}

// Get returns a defensive copy of the cached bytes for key, or ok=false on miss.
func (store *MemoryStore) Get(_ context.Context, key string) ([]byte, bool, error) {
	store.mu.RLock()
	value, ok := store.entries[key]
	store.mu.RUnlock()
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), value...), true, nil
}

// Put stores a defensive copy of value under key.
func (store *MemoryStore) Put(_ context.Context, key string, value []byte) error {
	store.mu.Lock()
	store.entries[key] = append([]byte(nil), value...)
	store.mu.Unlock()
	return nil
}

// Len returns the number of entries stored in memory.
func (store *MemoryStore) Len() int {
	store.mu.RLock()
	defer store.mu.RUnlock()
	return len(store.entries)
}

// ArtifactSinkStore backs a Store with an artifacts.ArtifactSink implementing
// artifacts.ModelCacheStore (GCSSink, LocalDirSink, InMemorySink, or ReloadableSink).
type ArtifactSinkStore struct {
	sink artifacts.ArtifactSink
}

var _ Store = (*ArtifactSinkStore)(nil)

// NewArtifactSinkStore creates a Store backed by sink under the model-cache/ prefix.
func NewArtifactSinkStore(sink artifacts.ArtifactSink) *ArtifactSinkStore {
	return &ArtifactSinkStore{sink: sink}
}

// NewDirStore creates a filesystem-backed Store rooted at baseDir using LocalDirSink.
func NewDirStore(baseDir string) *ArtifactSinkStore {
	return NewArtifactSinkStore(&artifacts.LocalDirSink{BaseDir: baseDir})
}

func (store *ArtifactSinkStore) backend() (artifacts.ModelCacheStore, error) {
	if store == nil || store.sink == nil {
		return nil, artifacts.ErrNoSinkConfigured
	}
	backend, ok := store.sink.(artifacts.ModelCacheStore)
	if !ok {
		return nil, fmt.Errorf("artifact sink %T does not support model cache storage", store.sink)
	}
	return backend, nil
}

// Get loads model-cache/<key> from the underlying ArtifactSink.
func (store *ArtifactSinkStore) Get(ctx context.Context, key string) ([]byte, bool, error) {
	backend, err := store.backend()
	if err != nil {
		return nil, false, err
	}
	return backend.LoadModelCache(ctx, key)
}

// Put writes model-cache/<key> to the underlying ArtifactSink.
func (store *ArtifactSinkStore) Put(ctx context.Context, key string, value []byte) error {
	backend, err := store.backend()
	if err != nil {
		return err
	}
	return backend.StoreModelCache(ctx, key, value)
}

func defaultNormalizer() *replay.Normalizer {
	normalizer, err := replay.DefaultNormalizer()
	if err != nil {
		panic(fmt.Sprintf("modelcache: build default normalizer: %v", err))
	}
	return normalizer
}

func cacheKey(model string, requestKey string) string {
	digest := strings.TrimPrefix(strings.TrimSpace(requestKey), "sha256:")
	return fmt.Sprintf("%s/%s.json", sanitizeModelSegment(model), digest)
}

func sanitizeModelSegment(model string) string {
	trimmed := strings.TrimSpace(model)
	if trimmed == "" {
		return "default"
	}
	var builder strings.Builder
	builder.Grow(len(trimmed))
	for _, r := range trimmed {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			builder.WriteRune(r)
		} else {
			builder.WriteByte('_')
		}
	}
	sanitized := strings.Trim(builder.String(), "._")
	if sanitized == "" || strings.Contains(sanitized, "..") {
		return "default"
	}
	return sanitized
}

func lookupEntry(ctx context.Context, store Store, key string, bindings *replay.Bindings, logger logr.Logger) (replay.Response, bool) {
	encoded, found, err := store.Get(ctx, key)
	if err != nil {
		logger.Error(err, "modelcache: store lookup failed; falling back to upstream", "key", key)
		return replay.Response{}, false
	}
	if !found {
		return replay.Response{}, false
	}
	var recorded replay.Response
	if err := json.Unmarshal(encoded, &recorded); err != nil {
		logger.Error(err, "modelcache: decode cached response failed; treating as miss", "key", key)
		return replay.Response{}, false
	}
	restored, unbound, err := replay.RestoreResponse(recorded, bindings)
	if err != nil {
		logger.Info("modelcache: restore cached response failed; treating as miss", "key", key, "unbound", unbound, "error", err.Error())
		return replay.Response{}, false
	}
	return restored, true
}

func recordEntry(ctx context.Context, store Store, normalizer *replay.Normalizer, key string, response replay.Response, bindings *replay.Bindings, logger logr.Logger) bool {
	if err := replay.ValidateResponse(response); err != nil {
		logger.V(1).Info("modelcache: skipping non-recordable response", "key", key, "reason", err.Error())
		return false
	}
	normalized, err := normalizer.NormalizeResponse(response, bindings)
	if err != nil {
		logger.Error(err, "modelcache: normalize response failed; skipping write", "key", key)
		return false
	}
	encoded, err := json.Marshal(normalized)
	if err != nil {
		logger.Error(err, "modelcache: encode normalized response failed; skipping write", "key", key)
		return false
	}
	if err := store.Put(ctx, key, encoded); err != nil {
		logger.Error(err, "modelcache: store write failed", "key", key)
		return false
	}
	return true
}

func logCacheEvent(logger logr.Logger, event string, source string, mode Mode, model string, key string, runName string) {
	fields := make([]any, 0, 10)
	fields = append(fields,
		"source", source,
		"mode", string(mode),
		"model", model,
		"key", key,
	)
	if runName != "" {
		fields = append(fields, "runName", runName)
	}
	logger.Info("modelcache: "+event, fields...)
}
