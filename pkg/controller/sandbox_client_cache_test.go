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
	"sync/atomic"
	"testing"
	"time"

	"k8s.io/apimachinery/pkg/types"

	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func TestSandboxClientCache_ReuseInvalidateAndStaleHandleProtection(t *testing.T) {
	cache := NewSandboxClientCache(SandboxClientCacheOptions{})
	key := types.NamespacedName{Namespace: "eval-runner", Name: "session-1"}

	// Returning (nil, nil) from dial leaves the cache empty (e.g., sandbox not yet ready).
	if entry, err := cache.Get(t.Context(), key, func(context.Context) (sandboxclient.Client, error) {
		return nil, nil
	}); err != nil || entry != nil {
		t.Fatalf("Get(not ready) = (%v, %v), want (nil, nil)", entry, err)
	}

	// Dial errors are returned and not cached.
	dialErr := errors.New("dial failed")
	if entry, err := cache.Get(t.Context(), key, func(context.Context) (sandboxclient.Client, error) {
		return nil, dialErr
	}); !errors.Is(err, dialErr) || entry != nil {
		t.Fatalf("Get(error) = (%v, %v), want (nil, %v)", entry, err, dialErr)
	}

	var firstCloses, secondCloses, dialCount atomic.Int32
	firstClient := &sandboxclient.FakeClient{CloseFn: func() error { firstCloses.Add(1); return nil }}
	secondClient := &sandboxclient.FakeClient{CloseFn: func() error { secondCloses.Add(1); return nil }}
	dial := func(context.Context) (sandboxclient.Client, error) {
		if dialCount.Add(1) == 1 {
			return firstClient, nil
		}
		return secondClient, nil
	}

	firstEntry, err := cache.Get(t.Context(), key, dial)
	if err != nil {
		t.Fatalf("first Get: %v", err)
	}
	reusedEntry, err := cache.Get(t.Context(), key, dial)
	if err != nil {
		t.Fatalf("second Get: %v", err)
	}
	if firstEntry != reusedEntry || reusedEntry.Client() != firstClient || dialCount.Load() != 1 {
		t.Fatalf("expected cache hit reusing first client; dials=%d", dialCount.Load())
	}

	// Invalidating firstEntry closes firstClient once and causes the next Get to dial secondClient.
	firstEntry.Invalidate()
	if firstCloses.Load() != 1 {
		t.Fatalf("firstCloses after Invalidate = %d, want 1", firstCloses.Load())
	}

	secondEntry, err := cache.Get(t.Context(), key, dial)
	if err != nil {
		t.Fatalf("third Get after Invalidate: %v", err)
	}
	if secondEntry.Client() != secondClient || dialCount.Load() != 2 {
		t.Fatalf("expected fresh second client after Invalidate; dials=%d", dialCount.Load())
	}

	// Re-invalidating the stale handle must neither double-close firstClient nor evict secondEntry.
	firstEntry.Invalidate()
	if firstCloses.Load() != 1 || secondCloses.Load() != 0 {
		t.Fatalf("stale Invalidate had unexpected closes: first=%d second=%d", firstCloses.Load(), secondCloses.Load())
	}
	stillCached, err := cache.Get(t.Context(), key, dial)
	if err != nil || stillCached != secondEntry || dialCount.Load() != 2 {
		t.Fatalf("expected secondEntry to remain cached after stale Invalidate; dials=%d err=%v", dialCount.Load(), err)
	}

	// Explicit Close releases the active entry once.
	cache.Close(key)
	cache.Close(key)
	if secondCloses.Load() != 1 {
		t.Fatalf("secondCloses after Close = %d, want 1", secondCloses.Load())
	}
}

func TestSandboxClientCache_IdleTTLEviction(t *testing.T) {
	now := time.Date(2026, 12, 14, 12, 0, 0, 0, time.UTC)
	cache := NewSandboxClientCache(SandboxClientCacheOptions{
		IdleTTL: 10 * time.Minute,
		Now:     func() time.Time { return now },
	})

	keyA := types.NamespacedName{Namespace: "eval-runner", Name: "session-a"}
	keyB := types.NamespacedName{Namespace: "eval-runner", Name: "session-b"}
	keyC := types.NamespacedName{Namespace: "eval-runner", Name: "session-c"}

	var closesA1, closesA2, closesB, closesC atomic.Int32
	clientA1 := &sandboxclient.FakeClient{CloseFn: func() error { closesA1.Add(1); return nil }}
	clientA2 := &sandboxclient.FakeClient{CloseFn: func() error { closesA2.Add(1); return nil }}
	clientB := &sandboxclient.FakeClient{CloseFn: func() error { closesB.Add(1); return nil }}
	clientC := &sandboxclient.FakeClient{CloseFn: func() error { closesC.Add(1); return nil }}

	if _, err := cache.Get(t.Context(), keyA, func(context.Context) (sandboxclient.Client, error) { return clientA1, nil }); err != nil {
		t.Fatalf("Get(A1): %v", err)
	}
	if _, err := cache.Get(t.Context(), keyB, func(context.Context) (sandboxclient.Client, error) { return clientB, nil }); err != nil {
		t.Fatalf("Get(B): %v", err)
	}

	// Touch B at +6m so B stays fresh while A becomes stale at +11m.
	now = now.Add(6 * time.Minute)
	if entry, err := cache.Get(t.Context(), keyB, func(context.Context) (sandboxclient.Client, error) {
		t.Fatal("unexpected dial for fresh keyB")
		return nil, nil
	}); err != nil || entry.Client() != clientB {
		t.Fatalf("Get(B refresh) = (%v, %v)", entry, err)
	}

	// At +11m, inserting C sweeps expired A while keeping B.
	now = now.Add(5 * time.Minute)
	if _, err := cache.Get(t.Context(), keyC, func(context.Context) (sandboxclient.Client, error) { return clientC, nil }); err != nil {
		t.Fatalf("Get(C): %v", err)
	}
	if closesA1.Load() != 1 {
		t.Fatalf("expected stale keyA evicted on insert, closesA1=%d", closesA1.Load())
	}
	if closesB.Load() != 0 {
		t.Fatalf("expected refreshed keyB kept, closesB=%d", closesB.Load())
	}

	// Re-inserting A and then letting A itself expire should evict and re-dial on next Get(A).
	if _, err := cache.Get(t.Context(), keyA, func(context.Context) (sandboxclient.Client, error) { return clientA2, nil }); err != nil {
		t.Fatalf("Get(A2): %v", err)
	}
	now = now.Add(10 * time.Minute)
	clientA3 := &sandboxclient.FakeClient{}
	entryA3, err := cache.Get(t.Context(), keyA, func(context.Context) (sandboxclient.Client, error) { return clientA3, nil })
	if err != nil {
		t.Fatalf("Get(A3): %v", err)
	}
	if entryA3.Client() != clientA3 || closesA2.Load() != 1 {
		t.Fatalf("expected expired keyA re-dialed and previous client closed; closesA2=%d", closesA2.Load())
	}
	if closesB.Load() != 1 || closesC.Load() != 1 {
		t.Fatalf("expected remaining stale entries swept; closesB=%d closesC=%d", closesB.Load(), closesC.Load())
	}
}

func TestSandboxClientCache_ConcurrentMissClosesDuplicateAndStartClosesAll(t *testing.T) {
	cache := NewSandboxClientCache(SandboxClientCacheOptions{})
	key := types.NamespacedName{Namespace: "eval-runner", Name: "session-race"}

	enteredDial := make(chan struct{}, 2)
	releaseDial := make(chan struct{})
	var totalCloses atomic.Int32
	var totalDials atomic.Int32

	dial := func(context.Context) (sandboxclient.Client, error) {
		totalDials.Add(1)
		enteredDial <- struct{}{}
		<-releaseDial
		return &sandboxclient.FakeClient{
			CloseFn: func() error {
				totalCloses.Add(1)
				return nil
			},
		}, nil
	}

	results := make([]*CachedSandboxClient, 2)
	errs := make([]error, 2)
	var waitGroup sync.WaitGroup
	for i := 0; i < 2; i++ {
		waitGroup.Add(1)
		go func(index int) {
			defer waitGroup.Done()
			results[index], errs[index] = cache.Get(t.Context(), key, dial)
		}(i)
	}

	<-enteredDial
	<-enteredDial
	close(releaseDial)
	waitGroup.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("goroutine %d Get error: %v", i, err)
		}
	}
	if totalDials.Load() != 2 {
		t.Fatalf("expected 2 concurrent dials, got %d", totalDials.Load())
	}
	if results[0] == nil || results[0] != results[1] {
		t.Fatalf("expected both callers to converge on the same cached entry, got %p and %p", results[0], results[1])
	}
	if totalCloses.Load() != 1 {
		t.Fatalf("expected duplicate dialed client closed immediately, got closes=%d", totalCloses.Load())
	}

	// Start blocks until context cancellation and closes remaining cached clients on shutdown.
	runCtx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() {
		done <- cache.Start(runCtx)
	}()
	cancel()
	if err := <-done; err != nil {
		t.Fatalf("Start returned error: %v", err)
	}
	if totalCloses.Load() != 2 {
		t.Fatalf("expected winning client closed on shutdown, got totalCloses=%d", totalCloses.Load())
	}
}
