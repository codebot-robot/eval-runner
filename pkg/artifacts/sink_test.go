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
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"iter"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/internal/fakes"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLocalDirStore(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "artifacts-test-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	sink := &artifacts.LocalDirStore{BaseDir: tempDir}
	meta := artifacts.RunMetadata{
		RunName:      "run-123",
		RunNamespace: "test-ns",
		EvalID:       "docs/readme_comprehension",
		Model:        "mockllm/model",
		Commit:       "abc1234",
		SampleCount:  11,
		SampleRange:  &artifacts.SampleRange{Start: 5, End: 15},
	}

	payload := []byte(`{"version": 2}`)
	saved, err := artifacts.StoreArtifact(t.Context(), sink, meta, "result.json", payload)
	if err != nil {
		t.Fatalf("StoreArtifact failed: %v", err)
	}

	expectedHash := artifacts.ArtifactHash(payload)
	if saved.Hash != expectedHash {
		t.Errorf("Expected hash %q, got %q", expectedHash, saved.Hash)
	}

	expectedPath := filepath.Join(tempDir, "runs", "abc1234", "run-123", "docs%2Freadme_comprehension", "result.json")
	if saved.Location != expectedPath {
		t.Errorf("Expected path %q, got %q", expectedPath, saved.Location)
	}

	readBytes, err := os.ReadFile(saved.Location)
	if err != nil {
		t.Fatalf("Failed to read saved file: %v", err)
	}
	if string(readBytes) != string(payload) {
		t.Errorf("Expected content %s, got %s", payload, readBytes)
	}

	// Verify known test vector pinning the sha256:<hex> literal format for empty input
	if emptyHash := artifacts.ArtifactHash([]byte("")); emptyHash != "sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855" {
		t.Errorf("ArtifactHash of empty input = %q, want sha256:e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", emptyHash)
	}

	// Verify summary.json was written with SampleRange and LogHash
	summaryPath := filepath.Join(tempDir, "runs", "abc1234", "run-123", "docs%2Freadme_comprehension", "summary.json")
	summaryBytes, err := os.ReadFile(summaryPath)
	if err != nil {
		t.Fatalf("Failed to read summary.json: %v", err)
	}
	var summary artifacts.EvalSummary
	if err := json.Unmarshal(summaryBytes, &summary); err != nil {
		t.Fatalf("Failed to unmarshal summary.json: %v", err)
	}
	if summary.LogFilename != "result.json" {
		t.Errorf("Expected summary.LogFilename 'result.json', got %q", summary.LogFilename)
	}
	if summary.LogHash != expectedHash {
		t.Errorf("Expected summary.LogHash %q, got %q", expectedHash, summary.LogHash)
	}
	if summary.SampleRange == nil || summary.SampleRange.Start != 5 || summary.SampleRange.End != 15 {
		t.Errorf("Expected summary.SampleRange {5, 15}, got %+v", summary.SampleRange)
	}
}

func TestLocalDirStore_DirectoryTraversalRejected(t *testing.T) {
	tempDir := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: tempDir}

	for _, tt := range fakes.ArtifactPathValidationTestCases() {
		t.Run(tt.Name, func(t *testing.T) {
			_, err := artifacts.StoreArtifact(t.Context(), sink, tt.Meta, tt.Filename, []byte("data"))
			if err == nil {
				t.Errorf("Expected error for %s, got nil", tt.Name)
			}
		})
	}
}

func TestLocalDirStore_StoreComparisonAndLoad(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "artifacts-comp-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	sink := &artifacts.LocalDirStore{BaseDir: tempDir}
	payload := []byte(`{"comparison": "comp-1"}`)

	savedPath, err := artifacts.StoreComparison(t.Context(), sink, "comp-1", payload)
	if err != nil {
		t.Fatalf("StoreComparison failed: %v", err)
	}

	expectedPath := filepath.Join(tempDir, "comparisons", "comp-1.json")
	if savedPath != expectedPath {
		t.Errorf("Expected path %q, got %q", expectedPath, savedPath)
	}

	// Create and load a valid run artifact under runs/
	runDir := filepath.Join(tempDir, "runs", "commit-1", "task-1")
	if err := os.MkdirAll(runDir, 0755); err != nil {
		t.Fatalf("Failed to create runDir: %v", err)
	}
	runPath := filepath.Join(runDir, "log.json")
	runPayload := []byte(`{"version": 2, "samples": []}`)
	if err := os.WriteFile(runPath, runPayload, 0644); err != nil {
		t.Fatalf("Failed to write runPath: %v", err)
	}

	loaded, err := sink.Load(t.Context(), runPath)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if string(loaded) != string(runPayload) {
		t.Errorf("Expected content %s, got %s", runPayload, loaded)
	}

	// Load comparison artifact succeeds
	loadedComp, err := sink.Load(t.Context(), savedPath)
	if err != nil {
		t.Fatalf("Load comparison failed: %v", err)
	}
	if string(loadedComp) != string(payload) {
		t.Errorf("Expected content %s, got %s", payload, loadedComp)
	}

	// Reject loading artifacts outside runs/ or comparisons/
	otherDir := filepath.Join(tempDir, "other")
	if err := os.MkdirAll(otherDir, 0755); err != nil {
		t.Fatalf("Failed to create otherDir: %v", err)
	}
	otherPath := filepath.Join(otherDir, "file.json")
	if err := os.WriteFile(otherPath, []byte("{}"), 0644); err != nil {
		t.Fatalf("Failed to write otherPath: %v", err)
	}
	if _, err := sink.Load(t.Context(), otherPath); err == nil {
		t.Errorf("Expected error loading path outside runs/ or comparisons/, got nil")
	}

	// Test empty BaseDir in Load
	emptySink := &artifacts.LocalDirStore{BaseDir: ""}
	if _, err := emptySink.Load(t.Context(), runPath); err == nil {
		t.Errorf("Expected error on empty BaseDir in Load")
	}

	// Test traversal in StoreComparison
	if _, err := artifacts.StoreComparison(t.Context(), sink, "../escape", payload); err == nil {
		t.Errorf("Expected error on directory traversal in comparison name")
	}

	// Test traversal in Load
	if _, err := sink.Load(t.Context(), filepath.Join(tempDir, "../../../etc/passwd")); err == nil {
		t.Errorf("Expected error on escaping base directory in Load")
	}
}

func TestLocalDirStore_StoreManifest(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "artifacts-manifest-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	sink := &artifacts.LocalDirStore{BaseDir: tempDir}
	if !sink.IsDurable() {
		t.Errorf("Expected LocalDirStore to be durable")
	}
	nonDurableSink := &artifacts.LocalDirStore{BaseDir: tempDir, NonDurable: true}
	if nonDurableSink.IsDurable() {
		t.Errorf("Expected NonDurable LocalDirStore to report IsDurable() == false")
	}

	meta := artifacts.RunMetadata{
		RunName:   "run-1",
		Commit:    "abcd123",
		EvalCount: 3,
	}

	payload := []byte(`{"evals":[{"id":"t1","spec":"s1"}]}`)
	uri, err := artifacts.StoreManifest(t.Context(), sink, meta, payload)
	if err != nil {
		t.Fatalf("StoreManifest failed: %v", err)
	}

	expectedPath := filepath.Join(tempDir, "runs", "abcd123", "manifest.json")
	if uri != expectedPath {
		t.Errorf("Expected URI %q, got %q", expectedPath, uri)
	}

	// Read and verify
	loaded, err := sink.Load(t.Context(), uri)
	if err != nil {
		t.Fatalf("Load failed: %v", err)
	}
	if string(loaded) != string(payload) {
		t.Errorf("Expected %s, got %s", payload, loaded)
	}

	// Idempotency: second write with same content returns same path
	uri2, err := artifacts.StoreManifest(t.Context(), sink, meta, payload)
	if err != nil {
		t.Fatalf("Second StoreManifest failed: %v", err)
	}
	if uri2 != uri {
		t.Errorf("Expected matching URI on idempotent write, got %q vs %q", uri2, uri)
	}

	// Missing file returns ErrNotFound
	_, err = sink.Load(t.Context(), filepath.Join(tempDir, "runs", "abcd123", "missing.json"))
	if !artifacts.IsNotFound(err) {
		t.Errorf("Expected IsNotFound(err) to be true for missing file, got: %v", err)
	}
}

func TestLocalDirStore_StoreEvalFile(t *testing.T) {
	tempDir, err := os.MkdirTemp("", "artifacts-task-file-*")
	if err != nil {
		t.Fatalf("Failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tempDir)

	sink := &artifacts.LocalDirStore{BaseDir: tempDir}
	meta := artifacts.RunMetadata{Commit: "c123456", EvalID: "bench/task-1"}
	payload := []byte(`{"steps":[]}`)
	path, err := artifacts.StoreEvalFile(t.Context(), sink, meta, "agent.json", payload)
	if err != nil {
		t.Fatalf("StoreEvalFile failed: %v", err)
	}
	if loaded, err := os.ReadFile(path); err != nil || string(loaded) != string(payload) {
		t.Fatalf("unexpected content: %s (err: %v)", loaded, err)
	}
	// Verify summary.json was NOT created
	summaryPath := filepath.Join(filepath.Dir(path), "summary.json")
	if _, err := os.Stat(summaryPath); !os.IsNotExist(err) {
		t.Errorf("expected summary.json not to exist, got stat err: %v", err)
	}
}

func TestIsNotFound_ErrorsIsOnly(t *testing.T) {
	if artifacts.IsNotFound(nil) {
		t.Errorf("Expected IsNotFound(nil) to be false")
	}

	notFoundErr := fmt.Errorf("wrapped error: %w", artifacts.ErrNotFound)
	if !artifacts.IsNotFound(notFoundErr) {
		t.Errorf("Expected IsNotFound(wrapped ErrNotFound) to be true")
	}

	// Transient error on a commit whose hex contains 404
	transientErrWith404 := errors.New("rpc error: code = Unavailable desc = connection error for runs/c0404ab/manifest.json: 404")
	if artifacts.IsNotFound(transientErrWith404) {
		t.Errorf("Expected transient error containing 404 in commit hex to NOT be classified as not-found")
	}

	transientErrWithNotFoundString := errors.New("network transient failure: host not found")
	if artifacts.IsNotFound(transientErrWithNotFoundString) {
		t.Errorf("Expected transient error containing 'not found' text to NOT be classified as not-found")
	}

	transientErrNoSuchFile := errors.New("temporary failure: no such file or directory (transient mount blip)")
	if artifacts.IsNotFound(transientErrNoSuchFile) {
		t.Errorf("Expected transient error containing 'no such file or directory' to NOT be classified as not-found")
	}
}

func TestSinkClose(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	if err := sink.Close(); err != nil {
		t.Errorf("LocalDirStore Close returned unexpected error: %v", err)
	}
}

func TestLocalDirStore_SummaryJSON_RoundTripAndTruncation(t *testing.T) {
	tempDir := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: tempDir}

	rate := 0.85
	ci := &v1alpha1.ConfidenceInterval{
		Lower:      0.65,
		Upper:      0.95,
		Confidence: 0.95,
		Method:     "wilson",
	}
	sd := 0.12
	latencySec := 1.25
	score1 := 1.0
	score2 := 0.0
	costUSD := 0.05

	samples := []artifacts.EvalSampleSummary{
		{
			ID:             "sample-1",
			Epoch:          1,
			Score:          &score1,
			Status:         "pass",
			LatencySeconds: &latencySec,
			Tokens: &artifacts.EvalSampleTokens{
				Input:  100,
				Output: 20,
			},
		},
		{
			ID:             "sample-2",
			Epoch:          1,
			Score:          &score2,
			Status:         "fail",
			LatencySeconds: &latencySec,
			Tokens: &artifacts.EvalSampleTokens{
				Input:  80,
				Output: 15,
			},
		},
	}

	meta := artifacts.RunMetadata{
		RunName:           "my-run",
		RunNamespace:      "eval-runner",
		EvalID:            "docs/readme_comprehension",
		Model:             "mockllm/model",
		Commit:            "abc1234",
		ControllerVersion: "v1.2.3",
		Scorer:            "choice",
		SampleCount:       len(samples),
		SuccessRate:       &rate,
		SuccessRateCI:     ci,
		SuccessRateSD:     &sd,
		CostUSD:           &costUSD,
		CostSource:        v1alpha1.CostSourceConfigMap,
		Samples:           samples,
		Successes:         1,
	}

	saved, err := artifacts.StoreArtifact(t.Context(), sink, meta, "result.json", []byte(`{}`))
	if err != nil {
		t.Fatalf("StoreArtifact failed: %v", err)
	}

	// Verify using ReadEvalSummary
	summary, err := artifacts.ReadEvalSummary(t.Context(), sink, saved.Location)
	if err != nil {
		t.Fatalf("ReadEvalSummary failed: %v", err)
	}

	if summary.SchemaVersion != 1 {
		t.Errorf("Expected SchemaVersion=1, got %d", summary.SchemaVersion)
	}
	if summary.RunName != "my-run" {
		t.Errorf("Expected RunName=my-run, got %q", summary.RunName)
	}
	if summary.RunNamespace != "eval-runner" {
		t.Errorf("Expected RunNamespace=eval-runner, got %q", summary.RunNamespace)
	}
	if summary.ControllerVersion != "v1.2.3" {
		t.Errorf("Expected ControllerVersion=v1.2.3, got %q", summary.ControllerVersion)
	}
	if summary.Scorer != "choice" {
		t.Errorf("Expected Scorer=choice, got %q", summary.Scorer)
	}
	if summary.SuccessRate == nil || *summary.SuccessRate != 0.85 {
		t.Errorf("Expected SuccessRate=0.85, got %v", summary.SuccessRate)
	}
	if summary.SuccessRateCI == nil || summary.SuccessRateCI.Method != "wilson" {
		t.Errorf("Expected SuccessRateCI.Method=wilson, got %+v", summary.SuccessRateCI)
	}
	if summary.SuccessRateSD == nil || *summary.SuccessRateSD != 0.12 {
		t.Errorf("Expected SuccessRateSD=0.12, got %v", summary.SuccessRateSD)
	}
	if summary.CostUSD == nil || *summary.CostUSD != 0.05 {
		t.Errorf("Expected CostUSD=0.05, got %v", summary.CostUSD)
	}
	if summary.CostSource != v1alpha1.CostSourceConfigMap {
		t.Errorf("Expected CostSource=configmap, got %q", summary.CostSource)
	}
	if len(summary.Samples) != 2 {
		t.Fatalf("Expected 2 samples, got %d", len(summary.Samples))
	}
	if summary.Samples[0].ID != "sample-1" || summary.Samples[0].Status != "pass" {
		t.Errorf("Sample[0] mismatch: %+v", summary.Samples[0])
	}
	if summary.Samples[1].ID != "sample-2" || summary.Samples[1].Status != "fail" {
		t.Errorf("Sample[1] mismatch: %+v", summary.Samples[1])
	}
	if summary.SamplesTruncated {
		t.Errorf("Expected SamplesTruncated=false for 2 samples, got true")
	}
	if summary.SampleCount != 2 {
		t.Errorf("Expected SampleCount=2, got %d", summary.SampleCount)
	}

	// Verify truncation at MaxSummarySamples (10,000)
	largeSamples := make([]artifacts.EvalSampleSummary, 10005)
	for i := range largeSamples {
		largeSamples[i] = artifacts.EvalSampleSummary{ID: fmt.Sprintf("sample-%d", i+1)}
	}
	meta.Samples = largeSamples
	meta.SampleCount = len(largeSamples)
	savedLarge, err := artifacts.StoreArtifact(t.Context(), sink, meta, "result-large.json", []byte(`{}`))
	if err != nil {
		t.Fatalf("StoreArtifact failed: %v", err)
	}
	largeSummary, err := artifacts.ReadEvalSummary(t.Context(), sink, savedLarge.Location)
	if err != nil {
		t.Fatalf("ReadEvalSummary failed: %v", err)
	}
	if !largeSummary.SamplesTruncated {
		t.Errorf("Expected SamplesTruncated=true for 10005 samples, got false")
	}
	if largeSummary.SampleCount != 10005 {
		t.Errorf("Expected SampleCount=10005, got %d", largeSummary.SampleCount)
	}
	if len(largeSummary.Samples) != artifacts.MaxSummarySamples {
		t.Errorf("Expected %d samples, got %d", artifacts.MaxSummarySamples, len(largeSummary.Samples))
	}
}

func TestReadEvalSummary_ValidationAndLegacyShape(t *testing.T) {
	tempDir := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: tempDir}

	// 1. Unsupported schemaVersion (e.g. 2) rejected by ReadEvalSummary
	badSchemaJSON := []byte(`{
		"schemaVersion": 2,
		"evalId": "docs/readme_comprehension"
	}`)
	badPath := filepath.Join(tempDir, "runs", "commit1", "docs%2Freadme_comprehension", "summary.json")
	if err := os.MkdirAll(filepath.Dir(badPath), 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(badPath, badSchemaJSON, 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	_, err := artifacts.ReadEvalSummary(t.Context(), sink, badPath)
	if err == nil {
		t.Fatalf("Expected error reading schemaVersion 2, got nil")
	}
	if !strings.Contains(err.Error(), "unsupported schemaVersion") {
		t.Errorf("Expected unsupported schemaVersion error, got: %v", err)
	}

	// 2. Legacy unversioned shape: "samples" is integer 10, no schemaVersion
	legacyJSON := []byte(`{
		"evalId": "docs/readme_comprehension",
		"model": "google/gemini-3.5-flash-lite",
		"commit": "abcdef123456",
		"samples": 10,
		"successes": 8,
		"meanScore": 0.8,
		"capped": false
	}`)
	legacyPath := filepath.Join(tempDir, "runs", "commit2", "docs%2Freadme_comprehension", "summary.json")
	if err := os.MkdirAll(filepath.Dir(legacyPath), 0755); err != nil {
		t.Fatalf("MkdirAll failed: %v", err)
	}
	if err := os.WriteFile(legacyPath, legacyJSON, 0644); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	legacySummary, err := artifacts.ReadEvalSummary(t.Context(), sink, legacyPath)
	if err != nil {
		t.Fatalf("Expected legacy summary to load successfully, got: %v", err)
	}
	if legacySummary.SchemaVersion != 0 {
		t.Errorf("Expected SchemaVersion=0 for legacy summary, got %d", legacySummary.SchemaVersion)
	}
	if legacySummary.SampleCount != 10 {
		t.Errorf("Expected SampleCount=10 mapped from legacy samples int, got %d", legacySummary.SampleCount)
	}
	if legacySummary.Successes != 8 {
		t.Errorf("Expected Successes=8, got %d", legacySummary.Successes)
	}
	if legacySummary.MeanScore == nil || *legacySummary.MeanScore != 0.8 {
		t.Errorf("Expected MeanScore=0.8, got %v", legacySummary.MeanScore)
	}
	if len(legacySummary.Samples) != 0 {
		t.Errorf("Expected empty Samples slice for legacy summary, got %d items", len(legacySummary.Samples))
	}
}

func TestLocalDirStore_OpenStream(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	content := []byte(`{"stream": "data"}`)
	metadata := artifacts.RunMetadata{Commit: "commit123", EvalID: "task1"}
	stored, err := artifacts.StoreArtifact(t.Context(), sink, metadata, "output.json", content)
	if err != nil {
		t.Fatalf("StoreArtifact failed: %v", err)
	}

	stream, err := sink.OpenStream(t.Context(), stored.Location, stored.Hash)
	if err != nil {
		t.Fatalf("OpenStream failed: %v", err)
	}
	retrievedContent, err := io.ReadAll(stream)
	if err != nil {
		t.Fatalf("ReadAll failed: %v", err)
	}
	if closeError := stream.Close(); closeError != nil {
		t.Fatalf("Close failed: %v", closeError)
	}
	if string(retrievedContent) != string(content) {
		t.Errorf("got %q, want %q", retrievedContent, content)
	}

	// Not found
	_, err = sink.OpenStream(t.Context(), stored.Location+"-missing", "")
	if !artifacts.IsNotFound(err) {
		t.Errorf("expected IsNotFound, got %v", err)
	}
}

func TestPrebuildMarker_StoreAndLoad(t *testing.T) {
	baseDirectory := t.TempDir()
	marker := artifacts.PrebuildCompletionMarker{
		Commit:       "abcdef123456",
		PrebuildName: "kind-images",
		CompletedAt:  time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC),
	}
	markerBytes, err := json.Marshal(marker)
	if err != nil {
		t.Fatalf("marshal marker: %v", err)
	}

	sink := &artifacts.LocalDirStore{BaseDir: baseDirectory}
	expectedTarget := filepath.Join(baseDirectory, "runs", "abcdef123456", "prebuilds", "kind-images", "done.json")

	target := artifacts.PrebuildMarkerTarget(sink, marker.Commit, marker.PrebuildName)
	if target != expectedTarget {
		t.Fatalf("PrebuildMarkerTarget = %q, want %q", target, expectedTarget)
	}

	if _, err := artifacts.LoadWithTimeout(t.Context(), sink, target); !artifacts.IsNotFound(err) {
		t.Fatalf("expected IsNotFound before store, got %v", err)
	}

	storedPath, err := artifacts.StorePrebuildMarkerWithTimeout(t.Context(), sink, marker.Commit, marker.PrebuildName, markerBytes)
	if err != nil {
		t.Fatalf("StorePrebuildMarkerWithTimeout failed: %v", err)
	}
	if storedPath != expectedTarget {
		t.Errorf("storedPath = %q, want %q", storedPath, expectedTarget)
	}

	loadedBytes, err := artifacts.LoadWithTimeout(t.Context(), sink, target)
	if err != nil {
		t.Fatalf("LoadWithTimeout failed: %v", err)
	}
	var loaded artifacts.PrebuildCompletionMarker
	if err := json.Unmarshal(loadedBytes, &loaded); err != nil {
		t.Fatalf("unmarshal loaded marker: %v", err)
	}
	if loaded.Commit != marker.Commit || loaded.PrebuildName != marker.PrebuildName || !loaded.CompletedAt.Equal(marker.CompletedAt) {
		t.Errorf("loaded marker = %+v, want %+v", loaded, marker)
	}
}

func TestPerEvalArtifactIsolationByRunName(t *testing.T) {
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	fakes.AssertPerEvalArtifactIsolationByRunName(t, sink)
}

func TestStoreRun(t *testing.T) {
	baseDirectory := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: baseDirectory}

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sample-run-1",
			Namespace: "eval-runner",
			ManagedFields: []metav1.ManagedFieldsEntry{
				{Manager: "eval-runner-controller"},
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner",
				Commit: "abcdef123456",
			},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Summary: &v1alpha1.RunSummary{
				EvalsTotal:     1,
				EvalsCompleted: 1,
			},
		},
	}

	expectedTarget := filepath.Join(baseDirectory, "runs", "abcdef123456", "sample-run-1", "run.json")
	if target := artifacts.RunTarget(sink, run.Spec.Repo.Commit, run.Name); target != expectedTarget {
		t.Fatalf("RunTarget = %q, want %q", target, expectedTarget)
	}

	storedPath, err := artifacts.StoreRunWithTimeout(t.Context(), sink, run)
	if err != nil {
		t.Fatalf("StoreRunWithTimeout failed: %v", err)
	}
	if storedPath != expectedTarget {
		t.Errorf("storedPath = %q, want %q", storedPath, expectedTarget)
	}

	loadedBytes, err := artifacts.LoadWithTimeout(t.Context(), sink, storedPath)
	if err != nil {
		t.Fatalf("LoadWithTimeout failed: %v", err)
	}
	var loaded v1alpha1.Run
	if err := json.Unmarshal(loadedBytes, &loaded); err != nil {
		t.Fatalf("unmarshal loaded run: %v", err)
	}
	if loaded.APIVersion != v1alpha1.GroupVersion.String() || loaded.Kind != "Run" {
		t.Errorf("loaded TypeMeta = %s/%s, want %s/Run", loaded.APIVersion, loaded.Kind, v1alpha1.GroupVersion.String())
	}
	if loaded.Name != run.Name || loaded.Namespace != run.Namespace {
		t.Errorf("loaded metadata = %s/%s, want %s/%s", loaded.Namespace, loaded.Name, run.Namespace, run.Name)
	}
	if len(loaded.ManagedFields) != 0 {
		t.Errorf("expected ManagedFields to be stripped, got %d entries", len(loaded.ManagedFields))
	}
	if loaded.Status.Phase != v1alpha1.RunPhaseCompleted || loaded.Status.Summary == nil || loaded.Status.Summary.EvalsCompleted != 1 {
		t.Errorf("loaded status = %+v, want Completed with 1 eval completed", loaded.Status)
	}

	if _, err := artifacts.StoreRun(t.Context(), nil, run); !errors.Is(err, artifacts.ErrNoSinkConfigured) {
		t.Errorf("nil sink error = %v, want ErrNoSinkConfigured", err)
	}
	if _, err := artifacts.StoreRun(t.Context(), sink, nil); err == nil {
		t.Errorf("expected error for nil run")
	}

	unsafeRun := run.DeepCopy()
	unsafeRun.Spec.Repo.Commit = "../escape"
	if _, err := artifacts.StoreRun(t.Context(), sink, unsafeRun); err == nil {
		t.Errorf("expected error for unsafe commit")
	}

	hung := make(chan struct{})
	defer close(hung)
	hangingSink := &artifacts.StoreInterceptor{
		Store: sink,
		OnPut: func(ctx context.Context, key string, data []byte, opts artifacts.PutOptions) (string, error) {
			<-hung
			return "", nil
		},
	}
	timeoutContext, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := artifacts.StoreRunWithTimeout(timeoutContext, hangingSink, run); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("StoreRunWithTimeout error = %v, want context.DeadlineExceeded", err)
	}
}

func TestLocalDirStore_ModelCache(t *testing.T) {
	ctx := t.Context()
	baseDir := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: baseDir}
	intercepted := &artifacts.StoreInterceptor{Store: sink}
	key := "gemini-2.5-flash/deadbeef.json"
	payload := []byte(`{"statusCode":200,"text":"cached"}`)

	if _, found, err := artifacts.LoadModelCache(ctx, intercepted, key); err != nil || found {
		t.Fatalf("LoadModelCache miss = (%v, %v), want (false, nil)", found, err)
	}
	if err := artifacts.StoreModelCache(ctx, intercepted, key, payload); err != nil {
		t.Fatalf("StoreModelCache failed: %v", err)
	}
	if got, found, err := artifacts.LoadModelCache(ctx, intercepted, key); err != nil || !found || string(got) != string(payload) {
		t.Fatalf("LoadModelCache hit = (%q, %v, %v), want (%q, true, nil)", string(got), found, err, string(payload))
	}
	fullPath := filepath.Join(baseDir, "model-cache", filepath.FromSlash(key))
	if got, err := sink.Load(ctx, fullPath); err != nil || string(got) != string(payload) {
		t.Fatalf("Load full path = (%q, %v), want (%q, nil)", string(got), err, string(payload))
	}
	if err := artifacts.StoreModelCache(ctx, sink, "../escape.json", payload); err == nil {
		t.Errorf("expected error for traversal key")
	}
	if _, err := sink.Load(ctx, "model-cache/../escape.json"); err == nil {
		t.Errorf("expected error for traversal key in Load")
	}
	if err := artifacts.StoreModelCache(ctx, sink, key, make([]byte, artifacts.DefaultMaxLoadBytes+1)); err == nil {
		t.Errorf("expected error for oversized model cache entry")
	}
}

func collectList(sequence iter.Seq2[string, error]) ([]string, error) {
	var paths []string
	for path, err := range sequence {
		if err != nil {
			return paths, err
		}
		paths = append(paths, path)
	}
	return paths, nil
}

func TestLocalDirStore_List(t *testing.T) {
	ctx := t.Context()
	baseDirectory := t.TempDir()
	sink := &artifacts.LocalDirStore{BaseDir: baseDirectory}

	if empty, err := collectList(sink.List(ctx, "runs/")); err != nil || len(empty) != 0 {
		t.Fatalf("List missing prefix = (%v, %v), want ([], nil)", empty, err)
	}

	storedPaths := make(map[string]string)
	for key, content := range map[string]string{
		"runs/commit-a/run-2/run.json":   `{"run":"2"}`,
		"runs/commit-a/run-1/run.json":   `{"run":"1"}`,
		"runs/commit-a-2/run-3/run.json": `{"run":"3"}`,
		"runs/commit-b/manifest.json":    `{"evals":[]}`,
		"comparisons/comp-1.json":        `{"comparison":"comp-1"}`,
	} {
		stored, err := sink.Put(ctx, key, []byte(content), artifacts.PutOptions{})
		if err != nil {
			t.Fatalf("Put(%q) failed: %v", key, err)
		}
		storedPaths[key] = stored
	}

	outsideFile := filepath.Join(t.TempDir(), "secret.json")
	if err := os.WriteFile(outsideFile, []byte(`{"secret":true}`), 0644); err != nil {
		t.Fatalf("WriteFile outside file failed: %v", err)
	}
	if err := os.Symlink(outsideFile, filepath.Join(baseDirectory, "runs", "commit-a", "escape.json")); err != nil {
		t.Fatalf("Symlink failed: %v", err)
	}

	gotCommitA, err := collectList(sink.List(ctx, "runs/commit-a/"))
	wantCommitA := []string{storedPaths["runs/commit-a/run-1/run.json"], storedPaths["runs/commit-a/run-2/run.json"]}
	if err != nil || !slices.Equal(gotCommitA, wantCommitA) {
		t.Fatalf("List(runs/commit-a/) = (%v, %v), want (%v, nil)", gotCommitA, err, wantCommitA)
	}
	for _, path := range gotCommitA {
		if _, err := sink.Load(ctx, path); err != nil {
			t.Errorf("Load(%q) failed: %v", path, err)
		}
	}

	var firstOnly []string
	for path, err := range sink.List(ctx, "runs/commit-a/") {
		if err != nil {
			t.Fatalf("List early break error = %v", err)
		}
		firstOnly = append(firstOnly, path)
		break
	}
	if !slices.Equal(firstOnly, wantCommitA[:1]) {
		t.Fatalf("List early break = %v, want %v", firstOnly, wantCommitA[:1])
	}

	gotPartial, err := collectList(sink.List(ctx, "runs/commit-a"))
	wantPartial := []string{
		storedPaths["runs/commit-a/run-1/run.json"],
		storedPaths["runs/commit-a/run-2/run.json"],
		storedPaths["runs/commit-a-2/run-3/run.json"],
	}
	if err != nil || !slices.Equal(gotPartial, wantPartial) {
		t.Fatalf("List(runs/commit-a) = (%v, %v), want (%v, nil)", gotPartial, err, wantPartial)
	}

	for _, invalidPrefix := range []string{"", "/runs/", "runs/../etc", "runs//a"} {
		if _, err := collectList(sink.List(ctx, invalidPrefix)); err == nil {
			t.Errorf("List(%q) = nil, want error", invalidPrefix)
		}
	}

	canceledContext, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := collectList(sink.List(canceledContext, "runs/")); !errors.Is(err, context.Canceled) {
		t.Errorf("List with canceled context error = %v, want context.Canceled", err)
	}

	var sawOperation string
	intercepted := &artifacts.StoreInterceptor{
		Store: sink,
		Before: func(_ context.Context, operation string) error {
			sawOperation = operation
			return nil
		},
	}
	gotIntercepted, err := collectList(intercepted.List(ctx, "comparisons/"))
	if err != nil || sawOperation != "List" || !slices.Equal(gotIntercepted, []string{storedPaths["comparisons/comp-1.json"]}) {
		t.Fatalf("StoreInterceptor.List = (%v, %v, operation=%q), want ([%s], nil, operation=List)", gotIntercepted, err, sawOperation, storedPaths["comparisons/comp-1.json"])
	}
}

func TestLocalDirStore_PrebuildInputMarker(t *testing.T) {
	ctx := t.Context()
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	payload := []byte(`{"repo":"gke-labs-kube-agents","prebuildName":"kind-images","inputHash":"0123456789abcdef"}`)

	target := artifacts.PrebuildInputMarkerTarget(sink, "gke-labs-kube-agents", "kind-images", "0123456789abcdef")
	location, err := artifacts.StorePrebuildInputMarkerWithTimeout(ctx, sink, "gke-labs-kube-agents", "kind-images", "0123456789abcdef", payload)
	if err != nil || location != target {
		t.Fatalf("StorePrebuildInputMarkerWithTimeout = (%q, %v), want (%q, nil)", location, err, target)
	}
	if loaded, err := sink.Load(ctx, target); err != nil || string(loaded) != string(payload) {
		t.Fatalf("Load(%q) = (%q, %v), want (%q, nil)", target, string(loaded), err, string(payload))
	}
	if _, err := artifacts.StorePrebuildInputMarker(ctx, sink, "../escape", "kind-images", "0123456789abcdef", payload); err == nil {
		t.Errorf("expected error for traversal repoKey")
	}
}
