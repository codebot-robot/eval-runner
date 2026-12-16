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
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

const defaultGraceWindow = 250 * time.Millisecond

func manifestTarget(sink ArtifactSink, commit string) string {
	if sink != nil {
		if prefix := sink.ArtifactPrefix(commit); prefix != "" {
			return prefix + "manifest.json"
		}
	}
	return commit
}

// ArtifactTarget resolves the storage target or URI for an eval artifact.
// When runName is non-empty, the path is scoped under runs/<commit>/<runName>/<evalID>/<filename>.
// When runName is empty, the legacy path runs/<commit>/<evalID>/<filename> is used.
func ArtifactTarget(sink ArtifactSink, commit, runName, evalID, filename string) string {
	if sink != nil {
		if prefix := sink.ArtifactPrefix(commit); prefix != "" {
			segment := evalIDSegment(sink, evalID)
			if runName != "" {
				return fmt.Sprintf("%s%s/%s/%s", prefix, runName, segment, filename)
			}
			return fmt.Sprintf("%s%s/%s", prefix, segment, filename)
		}
	}
	if commit != "" && evalID != "" {
		if runName != "" {
			return fmt.Sprintf("%s/%s/%s/%s", commit, runName, evalID, filename)
		}
		return fmt.Sprintf("%s/%s/%s", commit, evalID, filename)
	}
	if evalID != "" {
		return fmt.Sprintf("%s/%s", evalID, filename)
	}
	if commit != "" {
		if runName != "" {
			return fmt.Sprintf("%s/%s/%s", commit, runName, filename)
		}
		return fmt.Sprintf("%s/%s", commit, filename)
	}
	return filename
}

func comparisonTarget(sink ArtifactSink, compName string) string {
	if sink != nil {
		if prefix := sink.ArtifactPrefix("_"); prefix != "" && strings.HasSuffix(prefix, "runs/_/") {
			return strings.TrimSuffix(prefix, "runs/_/") + fmt.Sprintf("comparisons/%s.json", compName)
		}
	}
	return fmt.Sprintf("comparisons/%s.json", compName)
}

// PrebuildMarkerTarget resolves the storage target or URI for a per-commit prebuild
// completion marker (runs/<commit>/prebuilds/<prebuildName>/done.json).
func PrebuildMarkerTarget(sink ArtifactSink, commit, prebuildName string) string {
	trimmedCommit := strings.TrimSpace(commit)
	trimmedPrebuildName := strings.TrimSpace(prebuildName)
	if trimmedCommit == "" || trimmedPrebuildName == "" {
		return ""
	}
	if sink != nil {
		if prefix := sink.ArtifactPrefix(trimmedCommit); prefix != "" {
			return fmt.Sprintf("%sprebuilds/%s/%s", prefix, trimmedPrebuildName, PrebuildMarkerFilename)
		}
	}
	return fmt.Sprintf("runs/%s/prebuilds/%s/%s", trimmedCommit, trimmedPrebuildName, PrebuildMarkerFilename)
}

// PrebuildInputMarkerTarget resolves the storage target or URI for a path-hash keyed
// prebuild completion marker (prebuilds/<repoKey>/<prebuildName>/<inputHash>/done.json).
func PrebuildInputMarkerTarget(sink ArtifactSink, repoKey, prebuildName, inputHash string) string {
	trimmedRepoKey := strings.TrimSpace(repoKey)
	trimmedPrebuildName := strings.TrimSpace(prebuildName)
	trimmedInputHash := strings.TrimSpace(inputHash)
	if trimmedRepoKey == "" || trimmedPrebuildName == "" || trimmedInputHash == "" {
		return ""
	}
	relativeKey := fmt.Sprintf("prebuilds/%s/%s/%s/%s", trimmedRepoKey, trimmedPrebuildName, trimmedInputHash, PrebuildMarkerFilename)
	if sink != nil {
		if prefix := sink.ArtifactPrefix("_"); prefix != "" && strings.HasSuffix(prefix, "runs/_/") {
			return strings.TrimSuffix(prefix, "runs/_/") + relativeKey
		}
	}
	return relativeKey
}

// RunTarget resolves the storage target or URI for a persisted Run snapshot
// (runs/<commit>/<runName>/run.json).
func RunTarget(sink ArtifactSink, commit, runName string) string {
	trimmedCommit := strings.TrimSpace(commit)
	trimmedRunName := strings.TrimSpace(runName)
	if trimmedCommit == "" || trimmedRunName == "" {
		return ""
	}
	if sink != nil {
		if prefix := sink.ArtifactPrefix(trimmedCommit); prefix != "" {
			return fmt.Sprintf("%s%s/%s", prefix, trimmedRunName, RunSnapshotFilename)
		}
	}
	return fmt.Sprintf("runs/%s/%s/%s", trimmedCommit, trimmedRunName, RunSnapshotFilename)
}

func storeWithTimeout[T any](ctx context.Context, op, target string, fn func() (T, error)) (T, error) {
	type result struct {
		val T
		err error
	}
	ch := make(chan result, 1)
	go func() {
		val, err := fn()
		ch <- result{val: val, err: err}
	}()

	select {
	case r := <-ch:
		return r.val, r.err
	case <-ctx.Done():
		select {
		case r := <-ch:
			return r.val, r.err
		case <-time.After(defaultGraceWindow):
			var zero T
			return zero, fmt.Errorf("%s for %s: sink did not report completion within deadline: %w", op, target, ctx.Err())
		}
	}
}

// StoreManifestWithTimeout executes StoreManifest concurrently, returning immediately if ctx expires.
func StoreManifestWithTimeout(ctx context.Context, sink ArtifactSink, meta RunMetadata, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	target := manifestTarget(sink, meta.Commit)
	return storeWithTimeout(ctx, "store manifest", target, func() (string, error) {
		return StoreManifest(ctx, sink, meta, data)
	})
}

// StoreArtifactWithTimeout executes StoreArtifact concurrently, returning immediately if ctx expires.
func StoreArtifactWithTimeout(ctx context.Context, sink ArtifactSink, meta RunMetadata, filename string, data []byte) (StoredArtifact, error) {
	if sink == nil {
		return StoredArtifact{}, ErrNoSinkConfigured
	}
	target := ArtifactTarget(sink, meta.Commit, meta.RunName, meta.EvalID, filename)
	return storeWithTimeout(ctx, "store artifact", target, func() (StoredArtifact, error) {
		return StoreArtifact(ctx, sink, meta, filename, data)
	})
}

// StoreEvalFileWithTimeout executes StoreEvalFile concurrently, returning immediately if ctx expires.
func StoreEvalFileWithTimeout(ctx context.Context, sink ArtifactSink, meta RunMetadata, filename string, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	target := ArtifactTarget(sink, meta.Commit, meta.RunName, meta.EvalID, filename)
	return storeWithTimeout(ctx, "store task file "+filename, target, func() (string, error) {
		return StoreEvalFile(ctx, sink, meta, filename, data)
	})
}

// StorePrebuildMarkerWithTimeout executes StorePrebuildMarker concurrently,
// returning immediately if ctx expires.
func StorePrebuildMarkerWithTimeout(ctx context.Context, sink ArtifactSink, commit, prebuildName string, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	target := PrebuildMarkerTarget(sink, commit, prebuildName)
	return storeWithTimeout(ctx, "store prebuild marker", target, func() (string, error) {
		return StorePrebuildMarker(ctx, sink, commit, prebuildName, data)
	})
}

// StorePrebuildInputMarkerWithTimeout executes StorePrebuildInputMarker concurrently,
// returning immediately if ctx expires.
func StorePrebuildInputMarkerWithTimeout(ctx context.Context, sink ArtifactSink, repoKey, prebuildName, inputHash string, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	target := PrebuildInputMarkerTarget(sink, repoKey, prebuildName, inputHash)
	return storeWithTimeout(ctx, "store prebuild marker", target, func() (string, error) {
		return StorePrebuildInputMarker(ctx, sink, repoKey, prebuildName, inputHash, data)
	})
}

// StoreComparisonWithTimeout executes StoreComparison concurrently, returning immediately if ctx expires.
func StoreComparisonWithTimeout(ctx context.Context, sink ArtifactSink, compName string, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	target := comparisonTarget(sink, compName)
	return storeWithTimeout(ctx, "store comparison", target, func() (string, error) {
		return StoreComparison(ctx, sink, compName, data)
	})
}

// StoreRunWithTimeout executes StoreRun concurrently, returning immediately if ctx expires.
func StoreRunWithTimeout(ctx context.Context, sink ArtifactSink, run *v1alpha1.Run) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	if run == nil {
		return "", fmt.Errorf("run must not be nil")
	}
	target := RunTarget(sink, run.Spec.Repo.Commit, run.Name)
	return storeWithTimeout(ctx, "store run snapshot", target, func() (string, error) {
		return StoreRun(ctx, sink, run)
	})
}

// LoadWithTimeout executes sink.Load concurrently, returning immediately if ctx expires.
func LoadWithTimeout(ctx context.Context, sink ArtifactSink, path string) ([]byte, error) {
	if sink == nil {
		return nil, ErrNoSinkConfigured
	}
	type result struct {
		data []byte
		err  error
	}
	ch := make(chan result, 1)
	go func() {
		data, err := sink.Load(ctx, path)
		ch <- result{data: data, err: err}
	}()

	select {
	case r := <-ch:
		return r.data, r.err
	case <-ctx.Done():
		select {
		case r := <-ch:
			return r.data, r.err
		case <-time.After(defaultGraceWindow):
			return nil, fmt.Errorf("load artifact from %s: sink did not report completion within deadline: %w", path, ctx.Err())
		}
	}
}
