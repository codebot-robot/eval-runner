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

package artifacts_test

import (
	"context"
	"errors"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/pkg/artifacts"
)

func TestTimeoutWrappers_CancelPromptly(t *testing.T) {
	sink := &artifacts.SinkInterceptor{
		Sink: &artifacts.LocalDirSink{BaseDir: t.TempDir()},
		Before: func(ctx context.Context, _ string) error {
			<-ctx.Done()
			return ctx.Err()
		},
	}
	meta := artifacts.RunMetadata{
		RunName: "test-run",
		Commit:  "abcdef",
	}

	t.Run("StoreManifestWithTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := artifacts.StoreManifestWithTimeout(ctx, sink, meta, []byte("{}"))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 1*time.Second {
			t.Fatalf("StoreManifestWithTimeout took too long: %v", elapsed)
		}
	})

	t.Run("StoreArtifactWithTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := artifacts.StoreArtifactWithTimeout(ctx, sink, meta, "eval.json", []byte("{}"))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 1*time.Second {
			t.Fatalf("StoreArtifactWithTimeout took too long: %v", elapsed)
		}
	})

	t.Run("StoreComparisonWithTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := artifacts.StoreComparisonWithTimeout(ctx, sink, "comp", []byte("{}"))
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 1*time.Second {
			t.Fatalf("StoreComparisonWithTimeout took too long: %v", elapsed)
		}
	})

	t.Run("LoadWithTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		start := time.Now()
		_, err := artifacts.LoadWithTimeout(ctx, sink, "gs://bucket/runs/abcdef/manifest.json")
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected context.DeadlineExceeded, got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 1*time.Second {
			t.Fatalf("LoadWithTimeout took too long: %v", elapsed)
		}
	})

	t.Run("NilSink", func(t *testing.T) {
		ctx := t.Context()
		if _, err := artifacts.StoreManifestWithTimeout(ctx, nil, meta, []byte("{}")); !errors.Is(err, artifacts.ErrNoSinkConfigured) {
			t.Errorf("expected ErrNoSinkConfigured, got %v", err)
		}
		if _, err := artifacts.StoreArtifactWithTimeout(ctx, nil, meta, "f", []byte("{}")); !errors.Is(err, artifacts.ErrNoSinkConfigured) {
			t.Errorf("expected ErrNoSinkConfigured, got %v", err)
		}
		if _, err := artifacts.StoreComparisonWithTimeout(ctx, nil, "c", []byte("{}")); !errors.Is(err, artifacts.ErrNoSinkConfigured) {
			t.Errorf("expected ErrNoSinkConfigured, got %v", err)
		}
		if _, err := artifacts.LoadWithTimeout(ctx, nil, "p"); !errors.Is(err, artifacts.ErrNoSinkConfigured) {
			t.Errorf("expected ErrNoSinkConfigured, got %v", err)
		}
	})
}

func TestTimeoutWrappers_TimeoutMessageNamesTargetAndCause(t *testing.T) {
	baseDir := t.TempDir()
	hung := make(chan struct{})
	defer close(hung)
	sink := &artifacts.SinkInterceptor{
		Sink: &artifacts.LocalDirSink{BaseDir: baseDir},
		Before: func(context.Context, string) error {
			<-hung
			return errors.New("test finished")
		},
	}
	meta := artifacts.RunMetadata{
		RunName: "test-run",
		Commit:  "abcdef12",
		EvalID:  "task-abc",
	}

	t.Run("StoreManifestWithTimeout names operation and target", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.StoreManifestWithTimeout(ctx, sink, meta, []byte("{}"))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		errMsg := err.Error()
		wantPrefix := "store manifest for " + filepath.Join(baseDir, "runs", "abcdef12", "manifest.json") + ":"
		if !strings.HasPrefix(errMsg, wantPrefix) {
			t.Errorf("expected error to start with %q, got: %v", wantPrefix, errMsg)
		}
		if !strings.Contains(errMsg, "sink did not report completion within deadline") {
			t.Errorf("expected error to indicate sink completion deadline, got: %v", errMsg)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected wrapped context.DeadlineExceeded, got: %v", err)
		}
	})

	t.Run("StoreArtifactWithTimeout names operation and target", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.StoreArtifactWithTimeout(ctx, sink, meta, "eval.json", []byte("{}"))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		errMsg := err.Error()
		wantPrefix := "store artifact for " + filepath.Join(baseDir, "runs", "abcdef12", "test-run", "task-abc", "eval.json") + ":"
		if !strings.HasPrefix(errMsg, wantPrefix) {
			t.Errorf("expected error to start with %q, got: %v", wantPrefix, errMsg)
		}
		if !strings.Contains(errMsg, "sink did not report completion within deadline") {
			t.Errorf("expected error to indicate sink completion deadline, got: %v", errMsg)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected wrapped context.DeadlineExceeded, got: %v", err)
		}
	})

	t.Run("StoreComparisonWithTimeout names operation and target", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.StoreComparisonWithTimeout(ctx, sink, "comp-xyz", []byte("{}"))
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		errMsg := err.Error()
		wantPrefix := "store comparison for " + filepath.Join(baseDir, "comparisons", "comp-xyz.json") + ":"
		if !strings.HasPrefix(errMsg, wantPrefix) {
			t.Errorf("expected error to start with %q, got: %v", wantPrefix, errMsg)
		}
		if !strings.Contains(errMsg, "sink did not report completion within deadline") {
			t.Errorf("expected error to indicate sink completion deadline, got: %v", errMsg)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected wrapped context.DeadlineExceeded, got: %v", err)
		}
	})

	t.Run("LoadWithTimeout names operation and target", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		loadPath := filepath.Join(baseDir, "runs", "abcdef12", "manifest.json")
		_, err := artifacts.LoadWithTimeout(ctx, sink, loadPath)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		errMsg := err.Error()
		wantPrefix := "load artifact from " + loadPath + ":"
		if !strings.HasPrefix(errMsg, wantPrefix) {
			t.Errorf("expected error to start with %q, got: %v", wantPrefix, errMsg)
		}
		if !strings.Contains(errMsg, "sink did not report completion within deadline") {
			t.Errorf("expected error to indicate sink completion deadline, got: %v", errMsg)
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("expected wrapped context.DeadlineExceeded, got: %v", err)
		}
	})
}

func TestTimeoutWrappers_GraceWindowPrefersSinkError(t *testing.T) {
	sinkErr := errors.New("gcs retry exhausted: dial tcp 169.254.169.254:80: connect: connection refused")
	sink := &artifacts.SinkInterceptor{
		Sink: &artifacts.LocalDirSink{BaseDir: t.TempDir()},
		Before: func(ctx context.Context, _ string) error {
			<-ctx.Done()
			time.Sleep(10 * time.Millisecond)
			return sinkErr
		},
	}
	meta := artifacts.RunMetadata{
		RunName: "test-run",
		Commit:  "abcdef12",
		EvalID:  "task-abc",
	}

	t.Run("StoreManifestWithTimeout returns sink error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.StoreManifestWithTimeout(ctx, sink, meta, []byte("{}"))
		if !errors.Is(err, sinkErr) {
			t.Fatalf("expected sink error %v within grace window, got: %v", sinkErr, err)
		}
	})

	t.Run("StoreArtifactWithTimeout returns sink error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.StoreArtifactWithTimeout(ctx, sink, meta, "eval.json", []byte("{}"))
		if !errors.Is(err, sinkErr) {
			t.Fatalf("expected sink error %v within grace window, got: %v", sinkErr, err)
		}
	})

	t.Run("StoreComparisonWithTimeout returns sink error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.StoreComparisonWithTimeout(ctx, sink, "comp-xyz", []byte("{}"))
		if !errors.Is(err, sinkErr) {
			t.Fatalf("expected sink error %v within grace window, got: %v", sinkErr, err)
		}
	})

	t.Run("LoadWithTimeout returns sink error", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
		defer cancel()
		_, err := artifacts.LoadWithTimeout(ctx, sink, "gs://bucket/runs/abcdef12/manifest.json")
		if !errors.Is(err, sinkErr) {
			t.Fatalf("expected sink error %v within grace window, got: %v", sinkErr, err)
		}
	})
}

func TestArtifactTarget(t *testing.T) {
	memSink := artifacts.NewInMemorySink()
	gotMem := artifacts.ArtifactTarget(memSink, "c0ffee1", "run-a", "task-1", "summary.json")
	wantMem := "mem://runs/c0ffee1/run-a/task-1/summary.json"
	if gotMem != wantMem {
		t.Errorf("ArtifactTarget(memSink, run-a) = %q, want %q", gotMem, wantMem)
	}
	gotMemLegacy := artifacts.ArtifactTarget(memSink, "c0ffee1", "", "task-1", "summary.json")
	wantMemLegacy := "mem://runs/c0ffee1/task-1/summary.json"
	if gotMemLegacy != wantMemLegacy {
		t.Errorf("ArtifactTarget(memSink, legacy) = %q, want %q", gotMemLegacy, wantMemLegacy)
	}

	localSink := &artifacts.LocalDirSink{BaseDir: "/tmp/eval-artifacts"}
	gotLocal := artifacts.ArtifactTarget(localSink, "c0ffee1", "run-a", "docs/readme_comprehension", "summary.json")
	wantLocal := "/tmp/eval-artifacts/runs/c0ffee1/run-a/docs%2Freadme_comprehension/summary.json"
	if gotLocal != wantLocal {
		t.Errorf("ArtifactTarget(localSink, run-a) = %q, want %q", gotLocal, wantLocal)
	}
	gotLocalLegacy := artifacts.ArtifactTarget(localSink, "c0ffee1", "", "docs/readme_comprehension", "summary.json")
	wantLocalLegacy := "/tmp/eval-artifacts/runs/c0ffee1/docs%2Freadme_comprehension/summary.json"
	if gotLocalLegacy != wantLocalLegacy {
		t.Errorf("ArtifactTarget(localSink, legacy) = %q, want %q", gotLocalLegacy, wantLocalLegacy)
	}

	gotNil := artifacts.ArtifactTarget(nil, "c0ffee1", "run-a", "task-1", "summary.json")
	wantNil := "c0ffee1/run-a/task-1/summary.json"
	if gotNil != wantNil {
		t.Errorf("ArtifactTarget(nil, run-a) = %q, want %q", gotNil, wantNil)
	}
	gotNilLegacy := artifacts.ArtifactTarget(nil, "c0ffee1", "", "task-1", "summary.json")
	wantNilLegacy := "c0ffee1/task-1/summary.json"
	if gotNilLegacy != wantNilLegacy {
		t.Errorf("ArtifactTarget(nil, legacy) = %q, want %q", gotNilLegacy, wantNilLegacy)
	}
}
