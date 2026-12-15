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
	"context"
	"fmt"
	"io"
)

// SinkInterceptor wraps an ArtifactSink with optional hooks for injecting
// errors, delays, or call recording in tests. Any nil hook delegates to Sink.
type SinkInterceptor struct {
	Sink ArtifactSink

	// Before runs before every storage operation. Returning a non-nil error
	// short-circuits the operation without calling Sink or the per-operation hook.
	Before func(ctx context.Context, operation string) error

	OnStoreArtifact func(ctx context.Context, metadata RunMetadata, filename string, data []byte) (StoredArtifact, error)
	OnStoreEvalFile func(ctx context.Context, metadata RunMetadata, filename string, data []byte) (string, error)
	OnStoreManifest func(ctx context.Context, metadata RunMetadata, data []byte) (string, error)
	OnLoad          func(ctx context.Context, path string) ([]byte, error)
	OnOpenStream    func(ctx context.Context, path string, hash string) (io.ReadCloser, error)
}

var _ ArtifactSink = (*SinkInterceptor)(nil)
var _ EvalFileStorer = (*SinkInterceptor)(nil)
var _ EvalArtifactPather = (*SinkInterceptor)(nil)

func (interceptor *SinkInterceptor) runBefore(ctx context.Context, operation string) error {
	if interceptor.Before != nil {
		return interceptor.Before(ctx, operation)
	}
	return nil
}

// StoreArtifact implements ArtifactSink.
func (interceptor *SinkInterceptor) StoreArtifact(ctx context.Context, metadata RunMetadata, filename string, data []byte) (StoredArtifact, error) {
	if err := interceptor.runBefore(ctx, "StoreArtifact"); err != nil {
		return StoredArtifact{}, err
	}
	if interceptor.OnStoreArtifact != nil {
		return interceptor.OnStoreArtifact(ctx, metadata, filename, data)
	}
	if interceptor.Sink == nil {
		return StoredArtifact{}, ErrNoSinkConfigured
	}
	return interceptor.Sink.StoreArtifact(ctx, metadata, filename, data)
}

// StoreEvalFile implements EvalFileStorer.
func (interceptor *SinkInterceptor) StoreEvalFile(ctx context.Context, metadata RunMetadata, filename string, data []byte) (string, error) {
	if err := interceptor.runBefore(ctx, "StoreEvalFile"); err != nil {
		return "", err
	}
	if interceptor.OnStoreEvalFile != nil {
		return interceptor.OnStoreEvalFile(ctx, metadata, filename, data)
	}
	if interceptor.Sink == nil {
		return "", ErrNoSinkConfigured
	}
	storer, ok := interceptor.Sink.(EvalFileStorer)
	if !ok {
		return "", fmt.Errorf("artifact sink %T does not support StoreEvalFile", interceptor.Sink)
	}
	return storer.StoreEvalFile(ctx, metadata, filename, data)
}

// StoreComparison implements ArtifactSink.
func (interceptor *SinkInterceptor) StoreComparison(ctx context.Context, comparisonName string, data []byte) (string, error) {
	if err := interceptor.runBefore(ctx, "StoreComparison"); err != nil {
		return "", err
	}
	if interceptor.Sink == nil {
		return "", ErrNoSinkConfigured
	}
	return interceptor.Sink.StoreComparison(ctx, comparisonName, data)
}

// StoreManifest implements ArtifactSink.
func (interceptor *SinkInterceptor) StoreManifest(ctx context.Context, metadata RunMetadata, data []byte) (string, error) {
	if err := interceptor.runBefore(ctx, "StoreManifest"); err != nil {
		return "", err
	}
	if interceptor.OnStoreManifest != nil {
		return interceptor.OnStoreManifest(ctx, metadata, data)
	}
	if interceptor.Sink == nil {
		return "", ErrNoSinkConfigured
	}
	return interceptor.Sink.StoreManifest(ctx, metadata, data)
}

// Load implements ArtifactSink.
func (interceptor *SinkInterceptor) Load(ctx context.Context, path string) ([]byte, error) {
	if err := interceptor.runBefore(ctx, "Load"); err != nil {
		return nil, err
	}
	if interceptor.OnLoad != nil {
		return interceptor.OnLoad(ctx, path)
	}
	if interceptor.Sink == nil {
		return nil, ErrNoSinkConfigured
	}
	return interceptor.Sink.Load(ctx, path)
}

// OpenStream implements ArtifactSink.
func (interceptor *SinkInterceptor) OpenStream(ctx context.Context, path string, hash string) (io.ReadCloser, error) {
	if err := interceptor.runBefore(ctx, "OpenStream"); err != nil {
		return nil, err
	}
	if interceptor.OnOpenStream != nil {
		return interceptor.OnOpenStream(ctx, path, hash)
	}
	if interceptor.Sink == nil {
		return nil, ErrNoSinkConfigured
	}
	return interceptor.Sink.OpenStream(ctx, path, hash)
}

// ArtifactPrefix implements ArtifactSink.
func (interceptor *SinkInterceptor) ArtifactPrefix(commit string) string {
	if interceptor.Sink == nil {
		return ""
	}
	return interceptor.Sink.ArtifactPrefix(commit)
}

// EvalArtifactPath implements EvalArtifactPather.
func (interceptor *SinkInterceptor) EvalArtifactPath(commit, runName, evalID, filename string) string {
	if pather, ok := interceptor.Sink.(EvalArtifactPather); ok {
		return pather.EvalArtifactPath(commit, runName, evalID, filename)
	}
	return ""
}

// IsDurable implements ArtifactSink.
func (interceptor *SinkInterceptor) IsDurable() bool {
	if interceptor.Sink == nil {
		return false
	}
	return interceptor.Sink.IsDurable()
}

// Close implements ArtifactSink.
func (interceptor *SinkInterceptor) Close() error {
	if interceptor.Sink == nil {
		return nil
	}
	return interceptor.Sink.Close()
}
