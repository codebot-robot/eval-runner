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
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

const (
	detectContainerWorkdirCommand = `cd /proc/1/cwd 2>/dev/null && pwd -P`

	maxVerifyBundleBytes = artifacts.DefaultMaxLoadBytes
	maxVerifyBundleFiles = 2000
	maxVerifyBundleDepth = 64
)

type evalExecutionPhase int

const (
	evalPhasePrepare evalExecutionPhase = iota
	evalPhaseAgent
	evalPhaseVerify
	evalPhaseCommand
)

type stagedVerifyState struct {
	bundle      []byte
	instruction string
}

func effectiveRepoCheckoutMode(mode v1alpha1.ManifestRepoCheckoutMode) v1alpha1.ManifestRepoCheckoutMode {
	if mode == "" {
		return v1alpha1.RepoCheckoutAlways
	}
	return mode
}

func shouldCloneRepo(run *v1alpha1.Run, mode v1alpha1.ManifestRepoCheckoutMode) bool {
	if run == nil || run.Spec.Repo.URL == "" {
		return false
	}
	return effectiveRepoCheckoutMode(mode) != v1alpha1.RepoCheckoutNone
}

func needsAgentRepoIsolation(run *v1alpha1.Run, eval v1alpha1.ManifestEval) bool {
	if run == nil || run.Spec.Repo.URL == "" || eval.Agent == nil {
		return false
	}
	mode := effectiveRepoCheckoutMode(eval.RepoCheckout)
	if mode == v1alpha1.RepoCheckoutVerifyOnly {
		return true
	}
	return mode == v1alpha1.RepoCheckoutAlways && len(eval.VerifyPaths) > 0
}

func detectContainerWorkingDir(ctx context.Context, sandboxClient sandboxclient.Client) string {
	if sandboxClient == nil {
		return "/workspace"
	}
	result, err := executeSandboxWithTimeout(ctx, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"/bin/sh", "-c", detectContainerWorkdirCommand},
	})
	if err != nil || result == nil || result.ExitCode != 0 {
		return "/workspace"
	}
	detected := strings.TrimSpace(result.Stdout)
	if detected == "" || !path.IsAbs(detected) {
		return "/workspace"
	}
	return path.Clean(detected)
}

func resolveEvalWorkingDir(
	ctx context.Context,
	run *v1alpha1.Run,
	eval v1alpha1.ManifestEval,
	phase evalExecutionPhase,
	sandboxClient sandboxclient.Client,
) string {
	trimmedWorkdir := strings.TrimSpace(eval.Workdir)
	if trimmedWorkdir != "" {
		if path.IsAbs(trimmedWorkdir) {
			return path.Clean(trimmedWorkdir)
		}
		if shouldCloneRepo(run, eval.RepoCheckout) {
			cleaned := path.Clean(trimmedWorkdir)
			if cleaned == "." {
				return "repo"
			}
			return path.Join("repo", cleaned)
		}
		return "/workspace"
	}

	repoPresent := shouldCloneRepo(run, eval.RepoCheckout)
	if phase == evalPhaseAgent && effectiveRepoCheckoutMode(eval.RepoCheckout) == v1alpha1.RepoCheckoutVerifyOnly {
		repoPresent = false
	}
	if repoPresent {
		return "repo"
	}
	return detectContainerWorkingDir(ctx, sandboxClient)
}

func stagedVerifyCacheKey(run *v1alpha1.Run, taskID string, attempt int) string {
	return fmt.Sprintf("%s/%s/%s/%d", run.Namespace, run.Name, taskID, attempt)
}

func verifyBundleArtifactFilename(attempt int) string {
	return fmt.Sprintf("verify-bundle-%d.tar.gz", attempt)
}

func stagedInstructionArtifactFilename(attempt int) string {
	return fmt.Sprintf("agent-instruction-%d.txt", attempt)
}

func (r *RunReconciler) setStagedVerifyState(run *v1alpha1.Run, taskID string, attempt int, state stagedVerifyState) {
	r.stagedVerifyMu.Lock()
	defer r.stagedVerifyMu.Unlock()
	if r.stagedVerify == nil {
		r.stagedVerify = make(map[string]stagedVerifyState)
	}
	r.stagedVerify[stagedVerifyCacheKey(run, taskID, attempt)] = stagedVerifyState{
		bundle:      slices.Clone(state.bundle),
		instruction: state.instruction,
	}
}

func (r *RunReconciler) getStagedVerifyState(run *v1alpha1.Run, taskID string, attempt int) (stagedVerifyState, bool) {
	r.stagedVerifyMu.Lock()
	defer r.stagedVerifyMu.Unlock()
	state, ok := r.stagedVerify[stagedVerifyCacheKey(run, taskID, attempt)]
	if !ok {
		return stagedVerifyState{}, false
	}
	return stagedVerifyState{
		bundle:      slices.Clone(state.bundle),
		instruction: state.instruction,
	}, true
}

func (r *RunReconciler) evictStagedVerifyState(run *v1alpha1.Run, taskID string, attempt int) {
	r.stagedVerifyMu.Lock()
	defer r.stagedVerifyMu.Unlock()
	delete(r.stagedVerify, stagedVerifyCacheKey(run, taskID, attempt))
}

func (r *RunReconciler) loadStagedInstruction(ctx context.Context, run *v1alpha1.Run, taskID string, attempt int) (string, bool, error) {
	if state, ok := r.getStagedVerifyState(run, taskID, attempt); ok {
		return state.instruction, true, nil
	}
	if r.ArtifactSink == nil {
		return "", false, nil
	}
	target := artifacts.ArtifactTarget(r.ArtifactSink, run.Spec.Repo.Commit, run.Name, taskID, stagedInstructionArtifactFilename(attempt))
	if target == "" {
		return "", false, nil
	}
	loadContext, loadCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
	data, err := artifacts.LoadWithTimeout(loadContext, r.ArtifactSink, target)
	loadCancel()
	if err != nil {
		if artifacts.IsNotFound(err) {
			return "", false, nil
		}
		return "", false, fmt.Errorf("load staged agent instruction: %w", err)
	}
	return string(data), true, nil
}

func (r *RunReconciler) stageAndIsolateRepoForAgent(
	ctx context.Context,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	targetTask v1alpha1.ManifestEval,
	sandboxClient sandboxclient.Client,
	instruction string,
) error {
	stageContext, stageCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	defer stageCancel()

	bundle, err := buildVerifyBundle(stageContext, sandboxClient, targetTask.VerifyPaths)
	if err != nil {
		return fmt.Errorf("stage verification files from /workspace/repo: %w", err)
	}

	if r.ArtifactSink != nil {
		meta := artifacts.RunMetadata{
			RunName:      run.Name,
			RunNamespace: run.Namespace,
			EvalID:       task.ID,
			Commit:       run.Spec.Repo.Commit,
		}
		sinkContext, sinkCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
		_, bundleStoreErr := artifacts.StoreEvalFileWithTimeout(sinkContext, r.ArtifactSink, meta, verifyBundleArtifactFilename(task.Restarts), bundle)
		sinkCancel()
		if bundleStoreErr != nil && r.ArtifactSink.IsDurable() {
			return fmt.Errorf("store verification bundle in artifact sink: %w", bundleStoreErr)
		}

		instructionContext, instructionCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
		_, instructionStoreErr := artifacts.StoreEvalFileWithTimeout(instructionContext, r.ArtifactSink, meta, stagedInstructionArtifactFilename(task.Restarts), []byte(instruction))
		instructionCancel()
		if instructionStoreErr != nil && r.ArtifactSink.IsDurable() {
			return fmt.Errorf("store staged agent instruction in artifact sink: %w", instructionStoreErr)
		}
	}

	r.setStagedVerifyState(run, task.ID, task.Restarts, stagedVerifyState{
		bundle:      bundle,
		instruction: instruction,
	})

	if err := ensureIsolatedPathsDeleted(stageContext, targetTask, sandboxClient); err != nil {
		return fmt.Errorf("isolate repository files before agent session: %w", err)
	}
	return nil
}

func (r *RunReconciler) restoreStagedRepoForVerify(
	ctx context.Context,
	run *v1alpha1.Run,
	task v1alpha1.EvalStatus,
	targetTask v1alpha1.ManifestEval,
	sandboxClient sandboxclient.Client,
) error {
	var bundle []byte
	if state, ok := r.getStagedVerifyState(run, task.ID, task.Restarts); ok {
		bundle = state.bundle
	} else if r.ArtifactSink != nil {
		target := artifacts.ArtifactTarget(r.ArtifactSink, run.Spec.Repo.Commit, run.Name, task.ID, verifyBundleArtifactFilename(task.Restarts))
		if target != "" {
			loadContext, loadCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
			loaded, err := artifacts.LoadWithTimeout(loadContext, r.ArtifactSink, target)
			loadCancel()
			if err != nil {
				return fmt.Errorf("load staged verification bundle: %w", err)
			}
			bundle = loaded
		}
	}
	if len(bundle) == 0 {
		return fmt.Errorf("staged verification bundle not found for eval %q attempt %d", task.ID, task.Restarts)
	}

	restoreContext, restoreCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	defer restoreCancel()

	// Wipe any files or symlinks the agent may have created at isolated paths before restoring authentic verify files.
	if err := ensureIsolatedPathsDeleted(restoreContext, targetTask, sandboxClient); err != nil {
		return fmt.Errorf("clean isolated paths before verify restore: %w", err)
	}
	if err := extractVerifyBundle(restoreContext, sandboxClient, bundle); err != nil {
		return fmt.Errorf("restore verification files into /workspace/repo: %w", err)
	}
	r.evictStagedVerifyState(run, task.ID, task.Restarts)
	return nil
}

func ensureIsolatedPathsDeleted(
	ctx context.Context,
	targetTask v1alpha1.ManifestEval,
	sandboxClient sandboxclient.Client,
) error {
	if effectiveRepoCheckoutMode(targetTask.RepoCheckout) == v1alpha1.RepoCheckoutVerifyOnly {
		return deleteSandboxPathIfExists(ctx, sandboxClient, "repo", true)
	}
	for _, rawPath := range targetTask.VerifyPaths {
		cleanPath := path.Clean(rawPath)
		if err := deleteSandboxPathIfExists(ctx, sandboxClient, path.Join("repo", cleanPath), true); err != nil {
			return err
		}
	}
	return nil
}

func deleteSandboxPathIfExists(ctx context.Context, sandboxClient sandboxclient.Client, targetPath string, recursive bool) error {
	if err := sandboxClient.DeleteFile(ctx, targetPath, recursive); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("delete %q: %w", targetPath, err)
	}
	return nil
}

type verifyBundleBuilder struct {
	sandboxClient sandboxclient.Client
	tarWriter     *tar.Writer
	totalBytes    int64
	fileCount     int
	seenPaths     map[string]struct{}
}

func buildVerifyBundle(ctx context.Context, sandboxClient sandboxclient.Client, verifyPaths []string) ([]byte, error) {
	var archiveBuffer bytes.Buffer
	gzipWriter := gzip.NewWriter(&archiveBuffer)
	tarWriter := tar.NewWriter(gzipWriter)

	builder := &verifyBundleBuilder{
		sandboxClient: sandboxClient,
		tarWriter:     tarWriter,
		seenPaths:     make(map[string]struct{}),
	}

	if len(verifyPaths) == 0 {
		if err := builder.archiveDir(ctx, ".", 0, true); err != nil {
			return nil, err
		}
	} else {
		for _, rawPath := range verifyPaths {
			cleanPath := path.Clean(rawPath)
			if err := builder.archiveNamedPath(ctx, cleanPath); err != nil {
				return nil, err
			}
		}
	}

	if err := tarWriter.Close(); err != nil {
		return nil, fmt.Errorf("finalize verification tar: %w", err)
	}
	if err := gzipWriter.Close(); err != nil {
		return nil, fmt.Errorf("finalize verification gzip: %w", err)
	}
	return archiveBuffer.Bytes(), nil
}

func (b *verifyBundleBuilder) archiveNamedPath(ctx context.Context, relPath string) error {
	parentDir := path.Dir(relPath)
	baseName := path.Base(relPath)
	parentSandboxDir := "repo"
	if parentDir != "." {
		parentSandboxDir = path.Join("repo", parentDir)
	}
	entries, err := b.sandboxClient.ListDir(ctx, parentSandboxDir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("verifyPath %q not found in /workspace/repo", relPath)
		}
		return fmt.Errorf("list parent directory for verifyPath %q: %w", relPath, err)
	}
	var matched *sandboxclient.FileEntry
	for i := range entries {
		if entries[i].Name == baseName {
			matched = &entries[i]
			break
		}
	}
	if matched == nil {
		return fmt.Errorf("verifyPath %q not found in /workspace/repo", relPath)
	}
	if matched.Type == "directory" {
		if err := b.writeDirHeader(relPath, parseSandboxFileMode(matched.Mode, 0o755)); err != nil {
			return err
		}
		return b.archiveDir(ctx, relPath, 1, false)
	}
	return b.archiveFile(ctx, relPath, parseSandboxFileMode(matched.Mode, 0o644))
}

func (b *verifyBundleBuilder) archiveDir(ctx context.Context, relDir string, depth int, skipGit bool) error {
	if depth > maxVerifyBundleDepth {
		return fmt.Errorf("verification path %q exceeds maximum directory depth (%d)", relDir, maxVerifyBundleDepth)
	}
	sandboxDir := "repo"
	if relDir != "." {
		sandboxDir = path.Join("repo", relDir)
	}
	entries, err := b.sandboxClient.ListDir(ctx, sandboxDir)
	if err != nil {
		return fmt.Errorf("list %q: %w", sandboxDir, err)
	}
	sort.Slice(entries, func(i, j int) bool {
		return entries[i].Name < entries[j].Name
	})
	for _, entry := range entries {
		if entry.Name == "" || entry.Name == "." || entry.Name == ".." || strings.Contains(entry.Name, "/") {
			continue
		}
		if skipGit && relDir == "." && entry.Name == ".git" {
			continue
		}
		childRel := entry.Name
		if relDir != "." {
			childRel = path.Join(relDir, entry.Name)
		}
		if entry.Type == "directory" {
			if err := b.writeDirHeader(childRel, parseSandboxFileMode(entry.Mode, 0o755)); err != nil {
				return err
			}
			if err := b.archiveDir(ctx, childRel, depth+1, false); err != nil {
				return err
			}
			continue
		}
		if err := b.archiveFile(ctx, childRel, parseSandboxFileMode(entry.Mode, 0o644)); err != nil {
			return err
		}
	}
	return nil
}

func (b *verifyBundleBuilder) writeDirHeader(relDir string, mode os.FileMode) error {
	cleanDir := path.Clean(relDir)
	if _, exists := b.seenPaths["dir:"+cleanDir]; exists {
		return nil
	}
	b.seenPaths["dir:"+cleanDir] = struct{}{}
	return b.tarWriter.WriteHeader(&tar.Header{
		Name:     cleanDir + "/",
		Typeflag: tar.TypeDir,
		Mode:     int64(mode.Perm()),
	})
}

func (b *verifyBundleBuilder) archiveFile(ctx context.Context, relPath string, mode os.FileMode) error {
	cleanPath := path.Clean(relPath)
	if _, exists := b.seenPaths["file:"+cleanPath]; exists {
		return nil
	}
	b.seenPaths["file:"+cleanPath] = struct{}{}

	b.fileCount++
	if b.fileCount > maxVerifyBundleFiles {
		return fmt.Errorf("repository files exceed verify bundle file limit (%d files); specify verifyPaths to stage only the files needed for verification", maxVerifyBundleFiles)
	}

	data, err := b.sandboxClient.ReadFile(ctx, path.Join("repo", cleanPath))
	if err != nil {
		return fmt.Errorf("read %q: %w", path.Join("repo", cleanPath), err)
	}
	b.totalBytes += int64(len(data))
	if b.totalBytes > maxVerifyBundleBytes {
		return fmt.Errorf("repository files exceed verify bundle limit (%d MiB); specify verifyPaths to stage only the files needed for verification", maxVerifyBundleBytes/(1024*1024))
	}

	header := &tar.Header{
		Name:     cleanPath,
		Typeflag: tar.TypeReg,
		Mode:     int64(mode.Perm()),
		Size:     int64(len(data)),
	}
	if err := b.tarWriter.WriteHeader(header); err != nil {
		return fmt.Errorf("write tar header for %q: %w", cleanPath, err)
	}
	if _, err := b.tarWriter.Write(data); err != nil {
		return fmt.Errorf("write tar body for %q: %w", cleanPath, err)
	}
	return nil
}

func extractVerifyBundle(ctx context.Context, sandboxClient sandboxclient.Client, bundle []byte) (returnErr error) {
	gzipReader, err := gzip.NewReader(bytes.NewReader(bundle))
	if err != nil {
		return fmt.Errorf("open verification gzip: %w", err)
	}
	defer func() {
		if closeErr := gzipReader.Close(); closeErr != nil && returnErr == nil {
			returnErr = fmt.Errorf("close verification gzip: %w", closeErr)
		}
	}()

	tarReader := tar.NewReader(gzipReader)
	var totalBytes int64
	var fileCount int
	declaredDirs := make(map[string]struct{})
	populatedDirs := make(map[string]struct{})

	for {
		header, err := tarReader.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("read verification tar: %w", err)
		}

		cleanName, err := validateVerifyBundleEntryName(header.Name)
		if err != nil {
			return err
		}

		switch header.Typeflag {
		case tar.TypeDir:
			declaredDirs[cleanName] = struct{}{}
		case tar.TypeReg, tar.TypeRegA:
			fileCount++
			if fileCount > maxVerifyBundleFiles {
				return fmt.Errorf("verification bundle exceeds maximum file count (%d)", maxVerifyBundleFiles)
			}
			if header.Size < 0 || totalBytes+header.Size > maxVerifyBundleBytes {
				return fmt.Errorf("verification bundle exceeds maximum size (%d bytes)", maxVerifyBundleBytes)
			}
			data, readErr := io.ReadAll(io.LimitReader(tarReader, maxVerifyBundleBytes-totalBytes+1))
			if readErr != nil {
				return fmt.Errorf("read tar entry %q: %w", cleanName, readErr)
			}
			totalBytes += int64(len(data))
			if totalBytes > maxVerifyBundleBytes {
				return fmt.Errorf("verification bundle exceeds maximum size (%d bytes)", maxVerifyBundleBytes)
			}
			mode := os.FileMode(header.Mode).Perm()
			if mode == 0 {
				mode = 0o644
			}
			if writeErr := sandboxClient.WriteFile(ctx, path.Join("repo", cleanName), data, mode); writeErr != nil {
				return fmt.Errorf("write %q: %w", path.Join("repo", cleanName), writeErr)
			}
			for parent := path.Dir(cleanName); parent != "." && parent != "/"; parent = path.Dir(parent) {
				populatedDirs[parent] = struct{}{}
			}
		default:
			return fmt.Errorf("verification bundle entry %q has unsupported tar type %q", header.Name, header.Typeflag)
		}
	}

	var emptyDirs []string
	for dir := range declaredDirs {
		if _, populated := populatedDirs[dir]; !populated {
			emptyDirs = append(emptyDirs, path.Join("/workspace/repo", dir))
		}
	}
	if len(emptyDirs) > 0 {
		sort.Strings(emptyDirs)
		command := append([]string{"mkdir", "-p"}, emptyDirs...)
		result, execErr := executeSandboxWithTimeout(ctx, sandboxClient, sandboxclient.ProcessConfig{
			Command: command,
		})
		if execErr != nil {
			return fmt.Errorf("create empty verify directories: %w", execErr)
		}
		if result != nil && result.ExitCode != 0 {
			return fmt.Errorf("create empty verify directories failed with exit code %d: %s", result.ExitCode, strings.TrimSpace(result.Stderr))
		}
	}
	return nil
}

func validateVerifyBundleEntryName(rawName string) (string, error) {
	trimmed := strings.TrimSuffix(rawName, "/")
	if trimmed == "" || path.IsAbs(trimmed) || strings.ContainsRune(trimmed, '\\') {
		return "", fmt.Errorf("invalid verification bundle entry %q", rawName)
	}
	for _, segment := range strings.Split(trimmed, "/") {
		if segment == ".." {
			return "", fmt.Errorf("invalid verification bundle entry %q: path traversal not allowed", rawName)
		}
	}
	cleanName := path.Clean(trimmed)
	if cleanName == "." || cleanName == ".." || strings.HasPrefix(cleanName, "../") {
		return "", fmt.Errorf("invalid verification bundle entry %q", rawName)
	}
	return cleanName, nil
}

func parseSandboxFileMode(rawMode string, defaultMode os.FileMode) os.FileMode {
	trimmed := strings.TrimSpace(rawMode)
	if trimmed == "" {
		return defaultMode
	}
	parsed, err := strconv.ParseUint(trimmed, 8, 32)
	if err != nil {
		return defaultMode
	}
	perm := os.FileMode(parsed).Perm()
	if perm == 0 {
		return defaultMode
	}
	return perm
}
