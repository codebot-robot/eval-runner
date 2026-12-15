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
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

// ArtifactHash returns the sha256 checksum (in sha256:<hex> format) of artifact content.
func ArtifactHash(data []byte) string {
	h := sha256.Sum256(data)
	return "sha256:" + hex.EncodeToString(h[:])
}

const (
	// DefaultMaxLoadBytes is the default cap on loaded artifact size (10 MiB).
	DefaultMaxLoadBytes int64 = 10 * 1024 * 1024
)

// LocalDirSink is an ArtifactSink that writes artifacts to a local directory hierarchy.
// Set NonDurable to true when backed by a temporary directory that does not persist across restarts.
type LocalDirSink struct {
	BaseDir    string
	NonDurable bool
}

var _ ArtifactSink = (*LocalDirSink)(nil)
var _ ModelCacheStore = (*LocalDirSink)(nil)

func (s *LocalDirSink) resolveModelCachePath(key string) (string, error) {
	if strings.TrimSpace(s.BaseDir) == "" {
		return "", fmt.Errorf("base directory must not be empty")
	}
	if err := ValidateModelCacheKey(key); err != nil {
		return "", err
	}
	targetPath := filepath.Join(s.BaseDir, "model-cache", filepath.FromSlash(key))
	cleanTarget := filepath.Clean(targetPath)
	rel, err := filepath.Rel(filepath.Clean(s.BaseDir), cleanTarget)
	if err != nil || strings.HasPrefix(rel, "..") || rel == "." {
		return "", fmt.Errorf("model cache path %q escapes base directory %q", targetPath, s.BaseDir)
	}
	return cleanTarget, nil
}

// LoadModelCache implements ModelCacheStore for LocalDirSink, reading model-cache/<key>.
func (s *LocalDirSink) LoadModelCache(ctx context.Context, key string) ([]byte, bool, error) {
	cleanTarget, err := s.resolveModelCachePath(key)
	if err != nil {
		return nil, false, err
	}
	data, err := os.ReadFile(cleanTarget)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if int64(len(data)) > DefaultMaxLoadBytes {
		return nil, false, fmt.Errorf("model cache entry size %d exceeds maximum allowed size of %d bytes", len(data), DefaultMaxLoadBytes)
	}
	return data, true, nil
}

// StoreModelCache implements ModelCacheStore for LocalDirSink, writing model-cache/<key>.
func (s *LocalDirSink) StoreModelCache(ctx context.Context, key string, data []byte) error {
	cleanTarget, err := s.resolveModelCachePath(key)
	if err != nil {
		return err
	}
	if int64(len(data)) > DefaultMaxLoadBytes {
		return fmt.Errorf("model cache entry size %d exceeds maximum allowed size of %d bytes", len(data), DefaultMaxLoadBytes)
	}
	targetDir := filepath.Dir(cleanTarget)
	if err := os.MkdirAll(targetDir, 0755); err != nil {
		return err
	}
	tempFile, err := os.CreateTemp(targetDir, ".modelcache-*")
	if err != nil {
		return err
	}
	tempName := tempFile.Name()
	if _, err := tempFile.Write(data); err != nil {
		return errors.Join(err, tempFile.Close(), os.Remove(tempName))
	}
	if err := tempFile.Close(); err != nil {
		return errors.Join(err, os.Remove(tempName))
	}
	if err := os.Rename(tempName, cleanTarget); err != nil {
		return errors.Join(err, os.Remove(tempName))
	}
	return nil
}

// Put implements ArtifactSink for LocalDirSink, writing raw bytes under BaseDir/<key>.
func (s *LocalDirSink) Put(ctx context.Context, key string, data []byte, opts PutOptions) (string, error) {
	if strings.TrimSpace(s.BaseDir) == "" {
		return "", fmt.Errorf("base directory must not be empty")
	}
	if err := validateSlashSeparatedPath("artifact key", key); err != nil {
		return "", err
	}

	targetPath := filepath.Join(s.BaseDir, filepath.FromSlash(key))
	cleanBase := filepath.Clean(s.BaseDir)
	cleanTarget := filepath.Clean(targetPath)
	rel, err := filepath.Rel(cleanBase, cleanTarget)
	if err != nil || strings.HasPrefix(rel, "..") || rel == "." {
		return "", fmt.Errorf("artifact path %q escapes base directory %q", targetPath, s.BaseDir)
	}

	if err := os.MkdirAll(filepath.Dir(cleanTarget), 0755); err != nil {
		return "", err
	}
	if err := os.WriteFile(cleanTarget, data, 0644); err != nil {
		return "", err
	}
	return cleanTarget, nil
}

// IsDurable implements ArtifactSink for LocalDirSink.
func (s *LocalDirSink) IsDurable() bool {
	return !s.NonDurable
}

// validatePath checks that path does not escape s.BaseDir and has a valid runs/ or comparisons/ prefix.
func (s *LocalDirSink) validatePath(path string) (string, error) {
	if strings.TrimSpace(s.BaseDir) == "" {
		return "", fmt.Errorf("base directory must not be empty")
	}
	if strings.TrimSpace(path) == "" {
		return "", fmt.Errorf("artifact path must not be empty")
	}

	cleanBase := filepath.Clean(s.BaseDir)
	cleanPath := filepath.Clean(path)
	rel, err := filepath.Rel(cleanBase, cleanPath)
	if err != nil || strings.HasPrefix(rel, "..") || rel == "." {
		return "", fmt.Errorf("artifact path %q escapes base directory %q", path, s.BaseDir)
	}
	if !strings.HasPrefix(rel, "runs"+string(filepath.Separator)) && rel != "runs" &&
		!strings.HasPrefix(rel, "comparisons"+string(filepath.Separator)) && rel != "comparisons" {
		return "", fmt.Errorf("artifact path %q does not have required 'runs/' or 'comparisons/' prefix", path)
	}

	return cleanPath, nil
}

// Load implements ArtifactSink for LocalDirSink.
func (s *LocalDirSink) Load(ctx context.Context, path string) ([]byte, error) {
	cleanPath, err := s.validatePath(path)
	if err != nil {
		return nil, err
	}

	f, err := os.Open(cleanPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%v: %w", err, ErrNotFound)
		}
		return nil, err
	}

	limit := DefaultMaxLoadBytes
	data, err := io.ReadAll(io.LimitReader(f, limit+1))
	closeErr := f.Close()
	if err != nil {
		return nil, errors.Join(err, closeErr)
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if int64(len(data)) > limit {
		return nil, fmt.Errorf("artifact %q exceeds maximum load size of %d bytes", path, limit)
	}

	return data, nil
}

// OpenStream implements ArtifactSink for LocalDirSink, opening the local artifact file as a stream.
func (s *LocalDirSink) OpenStream(ctx context.Context, path string, hash string) (io.ReadCloser, error) {
	cleanPath, err := s.validatePath(path)
	if err != nil {
		return nil, err
	}

	file, err := os.Open(cleanPath)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, fmt.Errorf("%v: %w", err, ErrNotFound)
		}
		return nil, err
	}

	return file, nil
}

// ArtifactPrefix implements ArtifactSink for LocalDirSink.
func (s *LocalDirSink) ArtifactPrefix(commit string) string {
	if s.BaseDir == "" || strings.TrimSpace(commit) == "" {
		return ""
	}
	return filepath.Join(s.BaseDir, "runs", commit) + "/"
}

// Close implements ArtifactSink for LocalDirSink.
func (s *LocalDirSink) Close() error {
	return nil
}

func isLocalDirSink(sink ArtifactSink) bool {
	for interceptor, ok := sink.(*SinkInterceptor); ok && interceptor != nil; interceptor, ok = sink.(*SinkInterceptor) {
		sink = interceptor.Sink
	}
	_, ok := sink.(*LocalDirSink)
	return ok
}

// evalIDSegment returns evalID formatted as a path segment for sink.
// LocalDirSink flattens slashes in evalID with url.QueryEscape to keep a single directory per eval.
func evalIDSegment(sink ArtifactSink, evalID string) string {
	if isLocalDirSink(sink) {
		return url.QueryEscape(evalID)
	}
	return evalID
}

func evalRelativeKey(sink ArtifactSink, meta RunMetadata, filename string) (string, error) {
	segment := evalIDSegment(sink, meta.EvalID)
	if meta.Commit != "" {
		if meta.RunName != "" {
			return fmt.Sprintf("runs/%s/%s/%s/%s", meta.Commit, meta.RunName, segment, filename), nil
		}
		return fmt.Sprintf("runs/%s/%s/%s", meta.Commit, segment, filename), nil
	}
	if !isLocalDirSink(sink) {
		return "", fmt.Errorf("commit must not be empty")
	}
	return fmt.Sprintf("%s/%s/%s/%s", meta.RunNamespace, meta.RunName, segment, filename), nil
}

// StoreComparison persists comparison summary data as comparisons/<comparisonName>.json
// and returns the storage path or URI.
func StoreComparison(ctx context.Context, sink ArtifactSink, comparisonName string, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	if err := ValidateSafeComponent("comparisonName", comparisonName); err != nil {
		return "", err
	}

	key := fmt.Sprintf("comparisons/%s.json", comparisonName)
	location, err := sink.Put(ctx, key, data, PutOptions{ContentType: "application/json"})
	if err != nil {
		var tooLarge *ArtifactTooLargeError
		if errors.As(err, &tooLarge) {
			return "", tooLarge
		}
		return "", fmt.Errorf("store comparison to %s: %w", comparisonTarget(sink, comparisonName), err)
	}
	return location, nil
}

// StoreManifest persists the discovered manifest JSON as runs/<commit>/manifest.json
// and returns the storage path or URI. Writing the same content twice for the same commit
// is a no-op when the existing object matches.
func StoreManifest(ctx context.Context, sink ArtifactSink, meta RunMetadata, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	if err := ValidateSafeComponent("commit", meta.Commit); err != nil {
		return "", err
	}
	if int64(len(data)) > DefaultMaxLoadBytes {
		return "", fmt.Errorf("manifest size %d exceeds maximum allowed size of %d bytes", len(data), DefaultMaxLoadBytes)
	}

	target := manifestTarget(sink, meta.Commit)
	if prefix := sink.ArtifactPrefix(meta.Commit); prefix != "" {
		existingPath := prefix + "manifest.json"
		existing, err := sink.Load(ctx, existingPath)
		if err == nil {
			if bytes.Equal(existing, data) {
				return existingPath, nil
			}
		} else if !IsNotFound(err) {
			return "", fmt.Errorf("store manifest to %s: failed to check existing manifest: %w", existingPath, err)
		}
	}

	key := fmt.Sprintf("runs/%s/manifest.json", meta.Commit)
	location, err := sink.Put(ctx, key, data, PutOptions{
		ContentType: "application/json",
		Metadata: map[string]string{
			"run":        meta.RunName,
			"commit":     meta.Commit,
			"eval-count": strconv.Itoa(meta.EvalCount),
		},
	})
	if err != nil {
		var tooLarge *ArtifactTooLargeError
		if errors.As(err, &tooLarge) {
			return "", fmt.Errorf("manifest size %d exceeds maximum upload size of %d bytes: %w", tooLarge.Size, tooLarge.Limit, tooLarge)
		}
		return "", fmt.Errorf("store manifest to %s: %w", target, err)
	}
	return location, nil
}

// StoreRun persists a finalized Run snapshot as runs/<commit>/<runName>/run.json
// and returns the storage path or URI.
func StoreRun(ctx context.Context, sink ArtifactSink, run *v1alpha1.Run) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	if run == nil {
		return "", fmt.Errorf("run must not be nil")
	}
	commit := run.Spec.Repo.Commit
	if err := ValidateSafeComponent("commit", commit); err != nil {
		return "", err
	}
	if err := ValidateSafeComponent("runName", run.Name); err != nil {
		return "", err
	}

	snapshot := run.DeepCopy()
	if snapshot.APIVersion == "" {
		snapshot.APIVersion = v1alpha1.GroupVersion.String()
	}
	if snapshot.Kind == "" {
		snapshot.Kind = "Run"
	}
	snapshot.ManagedFields = nil

	data, err := json.MarshalIndent(snapshot, "", "  ")
	if err != nil {
		return "", fmt.Errorf("marshal run snapshot %s/%s: %w", run.Namespace, run.Name, err)
	}
	data = append(data, '\n')
	if int64(len(data)) > DefaultMaxLoadBytes {
		return "", fmt.Errorf("run snapshot size %d exceeds maximum allowed size of %d bytes", len(data), DefaultMaxLoadBytes)
	}

	key := fmt.Sprintf("runs/%s/%s/%s", commit, run.Name, RunSnapshotFilename)
	location, err := sink.Put(ctx, key, data, PutOptions{
		ContentType: "application/json",
		Metadata: map[string]string{
			"run":       run.Name,
			"namespace": run.Namespace,
			"commit":    commit,
			"phase":     string(run.Status.Phase),
		},
	})
	if err != nil {
		var tooLarge *ArtifactTooLargeError
		if errors.As(err, &tooLarge) {
			return "", fmt.Errorf("run snapshot size %d exceeds maximum upload size of %d bytes: %w", tooLarge.Size, tooLarge.Limit, tooLarge)
		}
		return "", fmt.Errorf("store run snapshot to %s: %w", RunTarget(sink, commit, run.Name), err)
	}
	return location, nil
}

// StorePrebuildMarker persists a per-commit prebuild completion marker at
// runs/<commit>/prebuilds/<prebuildName>/done.json and returns its path or URI.
func StorePrebuildMarker(ctx context.Context, sink ArtifactSink, commit, prebuildName string, data []byte) (string, error) {
	if sink == nil {
		return "", ErrNoSinkConfigured
	}
	if err := ValidateSafeComponent("commit", commit); err != nil {
		return "", err
	}
	if err := ValidateSafeComponent("prebuildName", prebuildName); err != nil {
		return "", err
	}
	if int64(len(data)) > DefaultMaxLoadBytes {
		return "", fmt.Errorf("prebuild marker size %d exceeds maximum allowed size of %d bytes", len(data), DefaultMaxLoadBytes)
	}

	key := fmt.Sprintf("runs/%s/prebuilds/%s/%s", commit, prebuildName, PrebuildMarkerFilename)
	location, err := sink.Put(ctx, key, data, PutOptions{
		ContentType: "application/json",
		Metadata: map[string]string{
			"commit":       commit,
			"prebuildName": prebuildName,
		},
	})
	if err != nil {
		var tooLarge *ArtifactTooLargeError
		if errors.As(err, &tooLarge) {
			return "", fmt.Errorf("prebuild marker size %d exceeds maximum upload size of %d bytes: %w", tooLarge.Size, tooLarge.Limit, tooLarge)
		}
		return "", fmt.Errorf("store prebuild marker to %s: %w", PrebuildMarkerTarget(sink, commit, prebuildName), err)
	}
	return location, nil
}

func storeEvalFile(ctx context.Context, sink ArtifactSink, meta RunMetadata, filename string, data []byte) (StoredArtifact, error) {
	if sink == nil {
		return StoredArtifact{}, ErrNoSinkConfigured
	}
	if err := ValidateArtifact(meta, filename); err != nil {
		return StoredArtifact{}, err
	}

	key, err := evalRelativeKey(sink, meta, filename)
	if err != nil {
		return StoredArtifact{}, err
	}

	hash := ArtifactHash(data)
	location, err := sink.Put(ctx, key, data, PutOptions{
		ContentType: "application/json",
		Compress:    true,
		Metadata: map[string]string{
			"sha256": hash,
		},
	})
	if err != nil {
		var tooLarge *ArtifactTooLargeError
		if errors.As(err, &tooLarge) {
			return StoredArtifact{}, &ArtifactTooLargeError{
				Eval:  meta.EvalID,
				File:  filename,
				Size:  tooLarge.Size,
				Limit: tooLarge.Limit,
			}
		}
		return StoredArtifact{}, fmt.Errorf("store artifact to %s: %w", ArtifactTarget(sink, meta.Commit, meta.RunName, meta.EvalID, filename), err)
	}
	return StoredArtifact{Location: location, Hash: hash}, nil
}

// StoreEvalFile writes an auxiliary file next to eval artifacts without modifying summary.json.
func StoreEvalFile(ctx context.Context, sink ArtifactSink, meta RunMetadata, filename string, data []byte) (string, error) {
	stored, err := storeEvalFile(ctx, sink, meta, filename, data)
	return stored.Location, err
}

// StoreArtifact persists the raw eval log bytes and summary.json and returns the stored location and content hash.
func StoreArtifact(ctx context.Context, sink ArtifactSink, meta RunMetadata, filename string, data []byte) (StoredArtifact, error) {
	stored, err := storeEvalFile(ctx, sink, meta, filename, data)
	if err != nil {
		return StoredArtifact{}, err
	}

	sampleList := meta.Samples
	samplesTruncated := meta.SamplesTruncated
	if len(sampleList) > MaxSummarySamples {
		sampleList = sampleList[:MaxSummarySamples]
		samplesTruncated = true
	}

	summary := EvalSummary{
		SchemaVersion:     1,
		EvalID:            meta.EvalID,
		Model:             meta.Model,
		Commit:            meta.Commit,
		LogFilename:       filename,
		LogHash:           stored.Hash,
		RunName:           meta.RunName,
		RunNamespace:      meta.RunNamespace,
		ControllerVersion: meta.ControllerVersion,
		Scorer:            meta.Scorer,
		SampleCount:       meta.SampleCount,
		Samples:           sampleList,
		SamplesTruncated:  samplesTruncated,
		Successes:         meta.Successes,
		MeanScore:         meta.MeanScore,
		SuccessRate:       meta.SuccessRate,
		SuccessRateCI:     meta.SuccessRateCI,
		SuccessRateSD:     meta.SuccessRateSD,
		StartedAt:         meta.StartedAt,
		FinishedAt:        meta.FinishedAt,
		SampleRange:       meta.SampleRange,
		Tokens:            meta.Tokens,
		Latency:           meta.Latency,
		CostUSD:           meta.CostUSD,
		CostSource:        meta.CostSource,
		PossibleSamples:   meta.PossibleSamples,
	}

	summaryBytes, err := json.MarshalIndent(summary, "", "  ")
	if err != nil {
		return StoredArtifact{}, fmt.Errorf("failed to marshal summary.json: %w", err)
	}
	summaryBytes = append(summaryBytes, '\n')

	summaryKey, err := evalRelativeKey(sink, meta, "summary.json")
	if err != nil {
		return StoredArtifact{}, err
	}
	if _, err := sink.Put(ctx, summaryKey, summaryBytes, PutOptions{
		ContentType: "application/json",
		SkipSizeCap: true,
	}); err != nil {
		return StoredArtifact{}, fmt.Errorf("store summary to %s: %w", ArtifactTarget(sink, meta.Commit, meta.RunName, meta.EvalID, "summary.json"), err)
	}

	return stored, nil
}
