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
	"errors"
	"strings"
	"testing"
)

func TestStoreTrajectoryRecordingSinks(t *testing.T) {
	ctx := t.Context()
	payload := []byte(`{"schemaVersion":1,"entries":[]}`)

	t.Run("inMemorySink", func(t *testing.T) {
		sink := NewInMemorySink()
		location, err := StoreTrajectoryRecordingWithTimeout(ctx, sink, "abc1234", "base-abc1234", payload)
		if err != nil {
			t.Fatalf("StoreTrajectoryRecordingWithTimeout: %v", err)
		}
		if location != "mem://runs/abc1234/trajectories/base-abc1234.json" {
			t.Fatalf("location = %q, want mem://runs/abc1234/trajectories/base-abc1234.json", location)
		}
		loaded, err := LoadWithTimeout(ctx, sink, location)
		if err != nil {
			t.Fatalf("LoadWithTimeout: %v", err)
		}
		if string(loaded) != string(payload) {
			t.Fatalf("loaded = %q, want %q", string(loaded), string(payload))
		}
	})

	t.Run("localDirSink", func(t *testing.T) {
		sink := &LocalDirSink{BaseDir: t.TempDir()}
		location, err := StoreTrajectoryRecordingWithTimeout(ctx, sink, "abc1234", "base-abc1234", payload)
		if err != nil {
			t.Fatalf("StoreTrajectoryRecordingWithTimeout: %v", err)
		}
		if !strings.HasSuffix(location, "/runs/abc1234/trajectories/base-abc1234.json") {
			t.Fatalf("unexpected local location %q", location)
		}
		loaded, err := LoadWithTimeout(ctx, sink, location)
		if err != nil {
			t.Fatalf("LoadWithTimeout: %v", err)
		}
		if string(loaded) != string(payload) {
			t.Fatalf("loaded = %q, want %q", string(loaded), string(payload))
		}
	})

	t.Run("rejectUnsafeComponents", func(t *testing.T) {
		sink := &LocalDirSink{BaseDir: t.TempDir()}
		if _, err := sink.StoreTrajectoryRecording(ctx, "../escape", "base-1", payload); err == nil {
			t.Fatalf("expected error for unsafe commit component")
		}
		if _, err := sink.StoreTrajectoryRecording(ctx, "abc1234", "../escape", payload); err == nil {
			t.Fatalf("expected error for unsafe runName component")
		}
	})

	t.Run("reloadableSinkAndNoopAndUnavailable", func(t *testing.T) {
		inner := NewInMemorySink()
		reloadable := NewReloadableSink(inner)
		location, err := StoreTrajectoryRecordingWithTimeout(ctx, reloadable, "abc1234", "base-reload", payload)
		if err != nil {
			t.Fatalf("ReloadableSink StoreTrajectoryRecording: %v", err)
		}
		if location == "" {
			t.Fatalf("expected non-empty location")
		}

		noop := &NoopSink{}
		noopLoc, err := StoreTrajectoryRecordingWithTimeout(ctx, noop, "abc1234", "base-noop", payload)
		if err != nil || noopLoc != "" {
			t.Fatalf("NoopSink got (%q, %v), want (%q, nil)", noopLoc, err, "")
		}

		unavailable := NewUnavailableSink("test-bucket", errors.New("offline"))
		if _, err := StoreTrajectoryRecordingWithTimeout(ctx, unavailable, "abc1234", "base-unavail", payload); err == nil {
			t.Fatalf("expected error from UnavailableSink")
		}
	})
}
