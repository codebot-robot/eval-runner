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

package readwrites

import (
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

func TestTrackerStaleReturnsRequeueAfterAndCaughtUpClears(t *testing.T) {
	currentTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tracker := NewTracker(Options{
		RequeueAfter:    150 * time.Millisecond,
		FallbackTimeout: 5 * time.Second,
		Now:             func() time.Time { return currentTime },
	})
	key := types.NamespacedName{Namespace: "default", Name: "sample"}

	if requeueAfter, wait := tracker.Check(key, "1"); wait || requeueAfter != 0 {
		t.Fatalf("unrecorded key Check = (%v, %v), want (0, false)", requeueAfter, wait)
	}

	tracker.Record(key, "100")
	if tracker.Len() != 1 {
		t.Fatalf("Len() = %d, want 1", tracker.Len())
	}

	// Verify numeric comparison ("99" < "100", not lexicographical "99" > "100").
	requeueAfter, wait := tracker.Check(key, "99")
	if !wait || requeueAfter != 150*time.Millisecond {
		t.Fatalf("stale Check(99) = (%v, %v), want (150ms, true)", requeueAfter, wait)
	}
	if tracker.Len() != 1 {
		t.Fatalf("Len() after stale Check = %d, want 1", tracker.Len())
	}

	// Empty cached ResourceVersion is also treated as stale.
	requeueAfter, wait = tracker.Check(key, "")
	if !wait || requeueAfter != 150*time.Millisecond {
		t.Fatalf("stale Check(empty) = (%v, %v), want (150ms, true)", requeueAfter, wait)
	}

	// Reaching the recorded ResourceVersion clears the entry and proceeds.
	requeueAfter, wait = tracker.Check(key, "100")
	if wait || requeueAfter != 0 {
		t.Fatalf("caught-up Check(100) = (%v, %v), want (0, false)", requeueAfter, wait)
	}
	if tracker.Len() != 0 {
		t.Fatalf("Len() after caught-up Check = %d, want 0", tracker.Len())
	}

	// Subsequent Check with an older ResourceVersion proceeds because entry was cleared.
	requeueAfter, wait = tracker.Check(key, "50")
	if wait || requeueAfter != 0 {
		t.Fatalf("Check after clear = (%v, %v), want (0, false)", requeueAfter, wait)
	}
}

func TestTrackerCaughtUpGreaterThanRecorded(t *testing.T) {
	currentTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tracker := NewTracker(Options{
		Now: func() time.Time { return currentTime },
	})
	key := types.NamespacedName{Namespace: "default", Name: "sample"}

	tracker.Record(key, "10")
	if requeueAfter, wait := tracker.Check(key, "12"); wait || requeueAfter != 0 {
		t.Fatalf("Check(12) for recorded 10 = (%v, %v), want (0, false)", requeueAfter, wait)
	}
	if tracker.Len() != 0 {
		t.Fatalf("Len() = %d, want 0", tracker.Len())
	}
}

func TestTrackerMonotonicRecord(t *testing.T) {
	currentTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tracker := NewTracker(Options{
		RequeueAfter:    100 * time.Millisecond,
		FallbackTimeout: 5 * time.Second,
		Now:             func() time.Time { return currentTime },
	})
	key := types.NamespacedName{Namespace: "default", Name: "sample"}

	tracker.Record(key, "10")

	// Advance clock and record a higher ResourceVersion: updates expectation and timestamp.
	currentTime = currentTime.Add(2 * time.Second)
	tracker.Record(key, "12")

	// Advance clock and attempt to record older and equal ResourceVersions: must be ignored
	// without downgrading the expectation or extending the timeout.
	currentTime = currentTime.Add(2 * time.Second)
	tracker.Record(key, "11")
	tracker.Record(key, "12")
	tracker.Record(key, "")

	// "11" is still stale relative to "12".
	requeueAfter, wait := tracker.Check(key, "11")
	if !wait || requeueAfter != 100*time.Millisecond {
		t.Fatalf("Check(11) = (%v, %v), want (100ms, true)", requeueAfter, wait)
	}

	// Timeout is anchored at t=2s (when "12" was first recorded), not t=4s (when "12" was repeated).
	// At t=7s (5s after t=2s), the fallback timeout must expire.
	currentTime = currentTime.Add(3 * time.Second)
	requeueAfter, wait = tracker.Check(key, "11")
	if wait || requeueAfter != 0 {
		t.Fatalf("Check(11) at timeout boundary = (%v, %v), want (0, false)", requeueAfter, wait)
	}
	if tracker.Len() != 0 {
		t.Fatalf("Len() after timeout = %d, want 0", tracker.Len())
	}
}

func TestTrackerBoundedFallbackTimeout(t *testing.T) {
	currentTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tracker := NewTracker(Options{
		RequeueAfter:    100 * time.Millisecond,
		FallbackTimeout: 1 * time.Second,
		Now:             func() time.Time { return currentTime },
	})
	key := types.NamespacedName{Namespace: "default", Name: "sample"}

	tracker.Record(key, "20")

	// Well before timeout: returns full RequeueAfter.
	currentTime = currentTime.Add(500 * time.Millisecond)
	requeueAfter, wait := tracker.Check(key, "19")
	if !wait || requeueAfter != 100*time.Millisecond {
		t.Fatalf("Check at 500ms = (%v, %v), want (100ms, true)", requeueAfter, wait)
	}

	// Near timeout: caps RequeueAfter to the remaining timeout window.
	currentTime = currentTime.Add(460 * time.Millisecond) // elapsed = 960ms, remaining = 40ms
	requeueAfter, wait = tracker.Check(key, "19")
	if !wait || requeueAfter != 40*time.Millisecond {
		t.Fatalf("Check at 960ms = (%v, %v), want (40ms, true)", requeueAfter, wait)
	}

	// At timeout: expires, clears entry, and proceeds.
	currentTime = currentTime.Add(40 * time.Millisecond) // elapsed = 1000ms
	requeueAfter, wait = tracker.Check(key, "19")
	if wait || requeueAfter != 0 {
		t.Fatalf("Check at 1000ms = (%v, %v), want (0, false)", requeueAfter, wait)
	}
	if tracker.Len() != 0 {
		t.Fatalf("Len() after expiration = %d, want 0", tracker.Len())
	}
}

func TestTrackerForgetAndKeyIsolation(t *testing.T) {
	currentTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tracker := NewTracker(Options{
		Now: func() time.Time { return currentTime },
	})
	keyFirst := types.NamespacedName{Namespace: "ns-a", Name: "obj-1"}
	keySecond := types.NamespacedName{Namespace: "ns-a", Name: "obj-2"}

	// Forgetting an untracked key is a safe no-op.
	tracker.Forget(keyFirst)

	tracker.Record(keyFirst, "10")
	tracker.Record(keySecond, "20")
	if tracker.Len() != 2 {
		t.Fatalf("Len() = %d, want 2", tracker.Len())
	}

	tracker.Forget(keyFirst)
	if tracker.Len() != 1 {
		t.Fatalf("Len() after Forget(keyFirst) = %d, want 1", tracker.Len())
	}

	if requeueAfter, wait := tracker.Check(keyFirst, "1"); wait || requeueAfter != 0 {
		t.Fatalf("Check(keyFirst) after Forget = (%v, %v), want (0, false)", requeueAfter, wait)
	}
	if requeueAfter, wait := tracker.Check(keySecond, "19"); !wait || requeueAfter != DefaultRequeueAfter {
		t.Fatalf("Check(keySecond) = (%v, %v), want (%v, true)", requeueAfter, wait, DefaultRequeueAfter)
	}
}

func TestTrackerOpaqueResourceVersions(t *testing.T) {
	currentTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	tracker := NewTracker(Options{
		RequeueAfter:    50 * time.Millisecond,
		FallbackTimeout: 500 * time.Millisecond,
		Now:             func() time.Time { return currentTime },
	})
	key := types.NamespacedName{Namespace: "default", Name: "opaque"}

	tracker.Record(key, "rev-b")

	// Mismatched opaque RV waits.
	requeueAfter, wait := tracker.Check(key, "rev-a")
	if !wait || requeueAfter != 50*time.Millisecond {
		t.Fatalf("Check(rev-a) = (%v, %v), want (50ms, true)", requeueAfter, wait)
	}

	// Exact match clears.
	requeueAfter, wait = tracker.Check(key, "rev-b")
	if wait || requeueAfter != 0 {
		t.Fatalf("Check(rev-b) = (%v, %v), want (0, false)", requeueAfter, wait)
	}

	// If an external writer advances an opaque RV past ours, fallback timeout prevents wedging.
	tracker.Record(key, "rev-c")
	requeueAfter, wait = tracker.Check(key, "rev-d")
	if !wait || requeueAfter != 50*time.Millisecond {
		t.Fatalf("Check(rev-d) before timeout = (%v, %v), want (50ms, true)", requeueAfter, wait)
	}
	currentTime = currentTime.Add(500 * time.Millisecond)
	requeueAfter, wait = tracker.Check(key, "rev-d")
	if wait || requeueAfter != 0 {
		t.Fatalf("Check(rev-d) after timeout = (%v, %v), want (0, false)", requeueAfter, wait)
	}
}

func TestTrackerObjectHelpersAndZeroValue(t *testing.T) {
	var tracker Tracker
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       "default",
			Name:            "worker",
			ResourceVersion: "42",
		},
	}

	tracker.RecordObject(nil)
	if requeueAfter, wait := tracker.CheckObject(nil); wait || requeueAfter != 0 {
		t.Fatalf("CheckObject(nil) = (%v, %v), want (0, false)", requeueAfter, wait)
	}

	tracker.RecordObject(pod)

	stalePod := pod.DeepCopy()
	stalePod.ResourceVersion = "41"
	requeueAfter, wait := tracker.CheckObject(stalePod)
	if !wait || requeueAfter <= 0 || requeueAfter > DefaultRequeueAfter {
		t.Fatalf("CheckObject(stale) = (%v, %v), want (0 < d <= %v, true)", requeueAfter, wait, DefaultRequeueAfter)
	}

	if requeueAfter, wait := tracker.CheckObject(pod); wait || requeueAfter != 0 {
		t.Fatalf("CheckObject(caught-up) = (%v, %v), want (0, false)", requeueAfter, wait)
	}
}

func TestTrackerEmptyRecordIgnored(t *testing.T) {
	var tracker Tracker
	key := types.NamespacedName{Namespace: "default", Name: "empty"}
	tracker.Record(key, "")
	if tracker.Len() != 0 {
		t.Fatalf("Len() after empty Record = %d, want 0", tracker.Len())
	}
}

func TestTrackerConcurrentAccess(t *testing.T) {
	var tracker Tracker
	var waitGroup sync.WaitGroup
	for workerIndex := 0; workerIndex < 8; workerIndex++ {
		waitGroup.Add(1)
		go func(worker int) {
			defer waitGroup.Done()
			key := types.NamespacedName{Namespace: "default", Name: fmt.Sprintf("obj-%d", worker%3)}
			for step := 1; step <= 100; step++ {
				tracker.Record(key, fmt.Sprintf("%d", step))
				tracker.Check(key, fmt.Sprintf("%d", step-1))
				tracker.Check(key, fmt.Sprintf("%d", step))
				if step%25 == 0 {
					tracker.Forget(key)
				}
				_ = tracker.Len()
			}
		}(workerIndex)
	}
	waitGroup.Wait()
}
