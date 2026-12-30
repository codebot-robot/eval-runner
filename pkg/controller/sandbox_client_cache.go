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

package controller

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/go-logr/logr"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/manager"

	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/scoped"
)

const defaultSandboxClientIdleTTL = 10 * time.Minute

// SandboxClientCacheOptions configures a SandboxClientCache.
type SandboxClientCacheOptions struct {
	// IdleTTL is the duration after which an unused cached client is evicted and closed.
	// Defaults to 10 minutes when <= 0.
	IdleTTL time.Duration
	// Now overrides the current clock for deterministic tests. Defaults to time.Now.
	Now func() time.Time
	// Logger logs errors encountered while closing evicted or invalidated clients.
	Logger logr.Logger
}

// CachedSandboxClient is a handle to a cached sandboxclient.Client entry.
// Callers invoke Invalidate on RPC errors so only the failing entry is evicted and closed
// without disturbing a newer replacement dialed concurrently.
type CachedSandboxClient struct {
	cache    *SandboxClientCache
	key      types.NamespacedName
	client   sandboxclient.Client
	lastUsed time.Time
}

// Client returns the underlying sandboxclient.Client, or nil if the handle is nil.
func (e *CachedSandboxClient) Client() sandboxclient.Client {
	if e == nil {
		return nil
	}
	return e.client
}

// Invalidate removes and closes this cached client if it is still the active entry for its key.
func (e *CachedSandboxClient) Invalidate() {
	if e == nil || e.cache == nil {
		return
	}
	e.cache.closeIf(e.key, e)
}

// SandboxClientCache caches sandboxclient.Client connections keyed by Kubernetes NamespacedName
// with idle TTL eviction, handle-scoped RPC-error invalidation, explicit close, and shutdown cleanup.
type SandboxClientCache struct {
	mu              sync.Mutex
	entries         map[types.NamespacedName]*CachedSandboxClient
	idleTTLDuration time.Duration
	nowFunc         func() time.Time
	logger          logr.Logger
}

var _ manager.Runnable = (*SandboxClientCache)(nil)

// NewSandboxClientCache returns a SandboxClientCache configured with options.
func NewSandboxClientCache(options SandboxClientCacheOptions) *SandboxClientCache {
	return &SandboxClientCache{
		idleTTLDuration: options.IdleTTL,
		nowFunc:         options.Now,
		logger:          options.Logger,
	}
}

func (c *SandboxClientCache) idleTTL() time.Duration {
	if c.idleTTLDuration > 0 {
		return c.idleTTLDuration
	}
	return defaultSandboxClientIdleTTL
}

func (c *SandboxClientCache) now() time.Time {
	if c.nowFunc != nil {
		return c.nowFunc()
	}
	return time.Now()
}

func (c *SandboxClientCache) loggerFor(ctx context.Context) logr.Logger {
	if ctx != nil {
		if logger, err := logr.FromContext(ctx); err == nil && logger.GetSink() != nil {
			return logger
		}
	}
	if c.logger.GetSink() != nil {
		return c.logger
	}
	return scoped.Log(context.Background())
}

// Get returns a cached client for key, dialing a fresh one via dial on a cache miss
// or when the existing entry has exceeded IdleTTL.
// If dial returns (nil, nil), Get returns (nil, nil) without populating the cache.
func (c *SandboxClientCache) Get(
	ctx context.Context,
	key types.NamespacedName,
	dial func(context.Context) (sandboxclient.Client, error),
) (*CachedSandboxClient, error) {
	if dial == nil {
		return nil, errors.New("sandbox client dial function is required")
	}

	idleTTL := c.idleTTL()
	now := c.now()

	var expiredClient sandboxclient.Client
	c.mu.Lock()
	if entry, ok := c.entries[key]; ok {
		if now.Sub(entry.lastUsed) < idleTTL {
			entry.lastUsed = now
			c.mu.Unlock()
			return entry, nil
		}
		expiredClient = entry.client
		delete(c.entries, key)
	}
	c.mu.Unlock()

	if expiredClient != nil {
		c.closeClient(ctx, expiredClient)
	}

	dialedClient, err := dial(ctx)
	if err != nil || dialedClient == nil {
		return nil, err
	}

	now = c.now()
	var toClose []sandboxclient.Client
	var activeEntry *CachedSandboxClient

	c.mu.Lock()
	if c.entries == nil {
		c.entries = make(map[types.NamespacedName]*CachedSandboxClient)
	}
	for existingKey, entry := range c.entries {
		if now.Sub(entry.lastUsed) >= idleTTL {
			toClose = append(toClose, entry.client)
			delete(c.entries, existingKey)
		}
	}
	if existing, ok := c.entries[key]; ok {
		existing.lastUsed = now
		activeEntry = existing
		toClose = append(toClose, dialedClient)
	} else {
		activeEntry = &CachedSandboxClient{
			cache:    c,
			key:      key,
			client:   dialedClient,
			lastUsed: now,
		}
		c.entries[key] = activeEntry
	}
	c.mu.Unlock()

	for _, staleClient := range toClose {
		c.closeClient(ctx, staleClient)
	}
	return activeEntry, nil
}

// Close closes and removes any cached sandbox client for key.
func (c *SandboxClientCache) Close(key types.NamespacedName) {
	if c == nil {
		return
	}
	c.closeIf(key, nil)
}

// CloseAll closes and removes all cached sandbox clients.
func (c *SandboxClientCache) CloseAll() {
	if c == nil {
		return
	}
	c.mu.Lock()
	entries := c.entries
	c.entries = nil
	c.mu.Unlock()
	for _, entry := range entries {
		c.closeClient(nil, entry.client)
	}
}

// Start blocks until ctx is canceled and then closes all cached sandbox clients.
func (c *SandboxClientCache) Start(ctx context.Context) error {
	<-ctx.Done()
	c.CloseAll()
	return nil
}

func (c *SandboxClientCache) closeIf(key types.NamespacedName, expected *CachedSandboxClient) {
	c.mu.Lock()
	entry, ok := c.entries[key]
	if ok && (expected == nil || entry == expected) {
		delete(c.entries, key)
	} else {
		ok = false
	}
	c.mu.Unlock()
	if ok {
		c.closeClient(nil, entry.client)
	}
}

func (c *SandboxClientCache) closeClient(ctx context.Context, cached sandboxclient.Client) {
	if cached == nil {
		return
	}
	if err := cached.Close(); err != nil {
		c.loggerFor(ctx).Error(err, "failed to close cached sandbox client")
	}
}
