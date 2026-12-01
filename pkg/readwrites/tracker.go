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

// Package readwrites provides a read-your-writes ResourceVersion guard for
// controller-runtime reconcilers reading from an informer cache.
package readwrites

import (
	"strconv"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultRequeueAfter is the default delay returned when a cached object's
	// ResourceVersion lags behind the most recently written ResourceVersion.
	DefaultRequeueAfter = 100 * time.Millisecond

	// DefaultFallbackTimeout is the maximum duration a tracked ResourceVersion
	// expectation is enforced before expiring, preventing a controller from
	// wedging if ResourceVersion semantics change or a watch event is lost.
	DefaultFallbackTimeout = 5 * time.Second
)

// Options configures a Tracker. Zero values fall back to package defaults.
type Options struct {
	// RequeueAfter is the delay returned by Check while waiting for the cache
	// to catch up. Defaults to DefaultRequeueAfter when <= 0.
	RequeueAfter time.Duration

	// FallbackTimeout bounds how long Check waits for a recorded
	// ResourceVersion before clearing the expectation and allowing reconcile
	// to proceed. Defaults to DefaultFallbackTimeout when <= 0.
	FallbackTimeout time.Duration

	// Now returns the current time. Defaults to time.Now when nil.
	Now func() time.Time
}

type trackedVersion struct {
	resourceVersion string
	numericVersion  uint64
	isNumeric       bool
	recordedAt      time.Time
}

// Tracker records the minimum expected ResourceVersion written by a reconciler
// per object key and guards subsequent reconciles against acting on stale
// informer cache snapshots.
//
// A zero-value Tracker is ready for concurrent use with DefaultRequeueAfter
// and DefaultFallbackTimeout.
type Tracker struct {
	mutex           sync.Mutex
	entries         map[types.NamespacedName]trackedVersion
	requeueAfter    time.Duration
	fallbackTimeout time.Duration
	now             func() time.Time
}

// NewTracker constructs a Tracker with the given options.
func NewTracker(options Options) *Tracker {
	return &Tracker{
		requeueAfter:    options.RequeueAfter,
		fallbackTimeout: options.FallbackTimeout,
		now:             options.Now,
	}
}

// Record stores the ResourceVersion observed after a successful write for key.
//
// Empty resourceVersion values are ignored. When both the existing and new
// ResourceVersions are base-10 unsigned integers, Record preserves monotonic
// progress and never downgrades to a smaller or equal ResourceVersion.
func (tracker *Tracker) Record(key types.NamespacedName, resourceVersion string) {
	if resourceVersion == "" {
		return
	}

	numericVersion, isNumeric := parseNumericResourceVersion(resourceVersion)

	tracker.mutex.Lock()
	defer tracker.mutex.Unlock()

	if tracker.entries == nil {
		tracker.entries = make(map[types.NamespacedName]trackedVersion)
	}

	if existing, found := tracker.entries[key]; found {
		if existing.isNumeric && isNumeric {
			if numericVersion <= existing.numericVersion {
				return
			}
		} else if resourceVersion == existing.resourceVersion {
			return
		}
	}

	tracker.entries[key] = trackedVersion{
		resourceVersion: resourceVersion,
		numericVersion:  numericVersion,
		isNumeric:       isNumeric,
		recordedAt:      tracker.currentTime(),
	}
}

// RecordObject records the ResourceVersion of object using its NamespacedName key.
func (tracker *Tracker) RecordObject(object client.Object) {
	if object == nil {
		return
	}
	tracker.Record(client.ObjectKeyFromObject(object), object.GetResourceVersion())
}

// Check verifies whether cachedResourceVersion has reached the last recorded
// ResourceVersion for key.
//
// If no expectation is tracked, if cachedResourceVersion is caught up, or if
// the bounded fallback timeout has elapsed, Check clears any tracked entry and
// returns (0, false) so reconciliation can proceed. Otherwise Check returns
// (requeueAfter, true).
func (tracker *Tracker) Check(key types.NamespacedName, cachedResourceVersion string) (time.Duration, bool) {
	tracker.mutex.Lock()
	defer tracker.mutex.Unlock()

	expected, found := tracker.entries[key]
	if !found {
		return 0, false
	}

	if isResourceVersionCaughtUp(cachedResourceVersion, expected) {
		delete(tracker.entries, key)
		return 0, false
	}

	fallbackTimeout := tracker.effectiveFallbackTimeout()
	elapsed := tracker.currentTime().Sub(expected.recordedAt)
	if elapsed >= fallbackTimeout {
		delete(tracker.entries, key)
		return 0, false
	}

	requeueAfter := tracker.effectiveRequeueAfter()
	remaining := fallbackTimeout - elapsed
	if remaining < requeueAfter {
		requeueAfter = remaining
	}
	return requeueAfter, true
}

// CheckObject checks whether object's cached ResourceVersion has caught up to
// the last recorded ResourceVersion for its NamespacedName key.
func (tracker *Tracker) CheckObject(object client.Object) (time.Duration, bool) {
	if object == nil {
		return 0, false
	}
	return tracker.Check(client.ObjectKeyFromObject(object), object.GetResourceVersion())
}

// Forget removes any tracked ResourceVersion expectation for key. Call this
// when the object is deleted or not found.
func (tracker *Tracker) Forget(key types.NamespacedName) {
	tracker.mutex.Lock()
	defer tracker.mutex.Unlock()
	delete(tracker.entries, key)
}

// Len returns the number of object keys currently tracked.
func (tracker *Tracker) Len() int {
	tracker.mutex.Lock()
	defer tracker.mutex.Unlock()
	return len(tracker.entries)
}

func (tracker *Tracker) effectiveRequeueAfter() time.Duration {
	if tracker.requeueAfter > 0 {
		return tracker.requeueAfter
	}
	return DefaultRequeueAfter
}

func (tracker *Tracker) effectiveFallbackTimeout() time.Duration {
	if tracker.fallbackTimeout > 0 {
		return tracker.fallbackTimeout
	}
	return DefaultFallbackTimeout
}

func (tracker *Tracker) currentTime() time.Time {
	if tracker.now != nil {
		return tracker.now()
	}
	return time.Now()
}

func parseNumericResourceVersion(resourceVersion string) (uint64, bool) {
	value, err := strconv.ParseUint(resourceVersion, 10, 64)
	if err != nil {
		return 0, false
	}
	return value, true
}

func isResourceVersionCaughtUp(cachedResourceVersion string, expected trackedVersion) bool {
	if expected.isNumeric {
		if cachedNumeric, cachedIsNumeric := parseNumericResourceVersion(cachedResourceVersion); cachedIsNumeric {
			return cachedNumeric >= expected.numericVersion
		}
		return false
	}
	return cachedResourceVersion == expected.resourceVersion
}
