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

	OnPut        func(ctx context.Context, key string, data []byte, opts PutOptions) (string, error)
	OnLoad       func(ctx context.Context, path string) ([]byte, error)
	OnOpenStream func(ctx context.Context, path string, hash string) (io.ReadCloser, error)
}

var _ ArtifactSink = (*SinkInterceptor)(nil)
var _ ModelCacheStore = (*SinkInterceptor)(nil)

func (interceptor *SinkInterceptor) runBefore(ctx context.Context, operation string) error {
	if interceptor.Before != nil {
		return interceptor.Before(ctx, operation)
	}
	return nil
}

// Put implements ArtifactSink.
func (interceptor *SinkInterceptor) Put(ctx context.Context, key string, data []byte, opts PutOptions) (string, error) {
	if err := interceptor.runBefore(ctx, "Put"); err != nil {
		return "", err
	}
	if interceptor.OnPut != nil {
		return interceptor.OnPut(ctx, key, data, opts)
	}
	if interceptor.Sink == nil {
		return "", ErrNoSinkConfigured
	}
	return interceptor.Sink.Put(ctx, key, data, opts)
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

// LoadModelCache implements ModelCacheStore.
func (interceptor *SinkInterceptor) LoadModelCache(ctx context.Context, key string) ([]byte, bool, error) {
	if err := interceptor.runBefore(ctx, "LoadModelCache"); err != nil {
		return nil, false, err
	}
	if interceptor.Sink == nil {
		return nil, false, ErrNoSinkConfigured
	}
	store, ok := interceptor.Sink.(ModelCacheStore)
	if !ok {
		return nil, false, fmt.Errorf("artifact sink %T does not support LoadModelCache", interceptor.Sink)
	}
	return store.LoadModelCache(ctx, key)
}

// StoreModelCache implements ModelCacheStore.
func (interceptor *SinkInterceptor) StoreModelCache(ctx context.Context, key string, data []byte) error {
	if err := interceptor.runBefore(ctx, "StoreModelCache"); err != nil {
		return err
	}
	if interceptor.Sink == nil {
		return ErrNoSinkConfigured
	}
	store, ok := interceptor.Sink.(ModelCacheStore)
	if !ok {
		return fmt.Errorf("artifact sink %T does not support StoreModelCache", interceptor.Sink)
	}
	return store.StoreModelCache(ctx, key, data)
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
