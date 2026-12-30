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
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/scoped"
)

const gitMirrorMaxArchiveBytes = int64(128 * 1024 * 1024)

type mirrorTarget struct {
	url, commit, key, directory string
}

// EnsureCommit initializes or reuses the bare mirror for repositoryURL and performs an
// incremental git fetch only when commit is not already present locally.
func (mirror *GitMirror) EnsureCommit(ctx context.Context, repositoryURL, commit string) error {
	target, cached, unlock, err := mirror.prepareMirrorCall(ctx, repositoryURL, commit, true)
	if err != nil {
		return err
	}
	defer unlock()

	_, decodeErr := hex.DecodeString(target.commit)
	fullSHA := (len(target.commit) == 40 || len(target.commit) == 64) && decodeErr == nil
	if fullSHA {
		if present, checkErr := mirror.hasCommit(ctx, cached, target); checkErr != nil || present {
			return checkErr
		}
	}
	if _, err := mirror.runGit(ctx, cached, "init mirror "+target.key, "init", "--bare", "--", target.directory); err != nil {
		return err
	}
	return mirror.fetchCommit(ctx, cached, target, fullSHA)
}

func (mirror *GitMirror) fetchCommit(ctx context.Context, cached *CachedSandboxClient, target mirrorTarget, fullSHA bool) error {
	gitDirectoryFlag := "--git-dir=" + target.directory
	if fullSHA {
		result, err := mirror.executeGit(ctx, cached, "-c", "gc.auto=0", gitDirectoryFlag, "fetch", "--no-tags", "--", target.url, target.commit+":refs/mirror/"+target.commit)
		if err != nil {
			return fmt.Errorf("fetch commit %s for %s: %w", target.commit, target.key, err)
		}
		if result.ExitCode == 0 {
			if present, checkErr := mirror.hasCommit(ctx, cached, target); checkErr != nil || present {
				return checkErr
			}
		} else if discovery.IsPermanentGitCloneError(result.Stderr) || discovery.IsTransientGitCloneError(result.Stderr) {
			return fmt.Errorf("fetch commit %s for %s failed (exit %d): %s", target.commit, target.key, result.ExitCode, strings.TrimSpace(result.Stderr))
		}
	}
	if _, err := mirror.runGit(ctx, cached, "fetch refs for "+target.key, "-c", "gc.auto=0", gitDirectoryFlag, "fetch", "--prune", "--", target.url, "+refs/heads/*:refs/heads/*", "+refs/tags/*:refs/tags/*"); err != nil {
		return err
	}
	if present, err := mirror.hasCommit(ctx, cached, target); err != nil {
		return err
	} else if !present {
		return fmt.Errorf("commit %q not found in mirror %s after fetch", target.commit, target.key)
	}
	return nil
}

// ReadFile reads a single file blob from the mirrored repository at commit without executing repo code.
func (mirror *GitMirror) ReadFile(ctx context.Context, repositoryURL, commit, filePath string) ([]byte, error) {
	cleanPath, err := validateGitMirrorRelativePath(filePath)
	if err != nil {
		return nil, err
	}
	target, cached, unlock, err := mirror.prepareMirrorCall(ctx, repositoryURL, commit, false)
	if err != nil {
		return nil, err
	}
	defer unlock()

	result, err := mirror.executeGit(ctx, cached, "--git-dir="+target.directory, "cat-file", "blob", target.commit+":"+cleanPath)
	if err != nil {
		return nil, fmt.Errorf("read %q at %s from mirror %s: %w", cleanPath, target.commit, target.key, err)
	}
	if result.ExitCode != 0 {
		stderrText := strings.TrimSpace(result.Stderr)
		lowerStderr := strings.ToLower(stderrText)
		if strings.Contains(lowerStderr, "does not exist in") || strings.Contains(lowerStderr, "exists on disk, but not in") ||
			strings.Contains(lowerStderr, "not a valid object name") || strings.Contains(lowerStderr, "bad file") {
			return nil, fmt.Errorf("read %q at %s from mirror %s: %w", cleanPath, target.commit, target.key, os.ErrNotExist)
		}
		return nil, fmt.Errorf("read %q at %s from mirror %s failed (exit %d): %s", cleanPath, target.commit, target.key, result.ExitCode, stderrText)
	}
	return []byte(result.Stdout), nil
}

// ListTree returns the raw NUL-delimited `git ls-tree -r -z` output for commit from the mirrored repository.
func (mirror *GitMirror) ListTree(ctx context.Context, repositoryURL, commit string) ([]byte, error) {
	target, cached, unlock, err := mirror.prepareMirrorCall(ctx, repositoryURL, commit, false)
	if err != nil {
		return nil, err
	}
	defer unlock()

	stdout, err := mirror.runGit(ctx, cached, "list tree "+target.commit+" from "+target.key, "--git-dir="+target.directory, "ls-tree", "-r", "-z", target.commit)
	if err != nil {
		return nil, err
	}
	return []byte(stdout), nil
}

// DiffChangedFiles returns repository-relative file paths changed between baseCommit and headCommit.
func (mirror *GitMirror) DiffChangedFiles(ctx context.Context, repositoryURL, baseCommit, headCommit string) ([]string, error) {
	trimmedBase := strings.TrimSpace(baseCommit)
	if err := validateGitMirrorCommit(trimmedBase); err != nil {
		return nil, err
	}
	target, cached, unlock, err := mirror.prepareMirrorCall(ctx, repositoryURL, headCommit, false)
	if err != nil {
		return nil, err
	}
	defer unlock()

	stdout, err := mirror.runGit(ctx, cached, "diff "+trimmedBase+".."+target.commit+" in "+target.key,
		"--git-dir="+target.directory, "diff", "--no-renames", "--name-only", "-z", trimmedBase, target.commit, "--")
	if err != nil {
		return nil, err
	}
	var files []string
	for file := range strings.SplitSeq(stdout, "\x00") {
		if file != "" {
			files = append(files, file)
		}
	}
	return files, nil
}

// Archive streams a git archive tarball for commit (optionally scoped to archivePaths) to writer.
func (mirror *GitMirror) Archive(ctx context.Context, repositoryURL, commit string, archivePaths []string, writer io.Writer) error {
	if writer == nil {
		return errors.New("archive destination writer is required")
	}
	cleanPaths := make([]string, 0, len(archivePaths))
	for _, rawPath := range archivePaths {
		cleanPath, pathErr := validateGitMirrorRelativePath(rawPath)
		if pathErr != nil {
			return pathErr
		}
		cleanPaths = append(cleanPaths, cleanPath)
	}
	target, cached, unlock, err := mirror.prepareMirrorCall(ctx, repositoryURL, commit, false)
	if err != nil {
		return err
	}
	defer unlock()

	randomBytes := make([]byte, 12)
	if _, err := rand.Read(randomBytes); err != nil {
		return fmt.Errorf("generate temporary archive name: %w", err)
	}
	archiveRelativePath := ".archive-" + hex.EncodeToString(randomBytes) + ".tar"
	archiveAbsolutePath := path.Join(discovery.DefaultGitMirrorMountPath, archiveRelativePath)
	cleanupClient := cached.Client()
	defer func() { mirror.cleanupArchiveFile(ctx, cleanupClient, archiveAbsolutePath) }()

	args := []string{"--git-dir=" + target.directory, "archive", "--format=tar", "--output=" + archiveAbsolutePath, target.commit}
	if len(cleanPaths) > 0 {
		args = append(append(args, "--"), cleanPaths...)
	}
	if _, err := mirror.runGit(ctx, cached, "archive "+target.commit+" from "+target.key, args...); err != nil {
		cleanupClient = nil
		return err
	}
	if _, err := cached.Client().ReadFileTo(ctx, archiveRelativePath, writer, gitMirrorMaxArchiveBytes); err != nil {
		var limitErr *discovery.LimitError
		if !errors.As(err, &limitErr) && !errors.Is(err, os.ErrNotExist) {
			cached.Invalidate()
			cleanupClient = nil
		}
		return fmt.Errorf("stream archive for %s from mirror %s: %w", target.commit, target.key, err)
	}
	return nil
}

// ExtractArchiveToSandbox streams a git archive tarball for commit (optionally scoped to archivePaths)
// from the mirror into targetClient and extracts it into targetDirectory, removing the temporary archive.
func (mirror *GitMirror) ExtractArchiveToSandbox(ctx context.Context, targetClient sandboxclient.Client, repositoryURL, commit string, archivePaths []string, targetDirectory string) error {
	if targetClient == nil {
		return errors.New("target sandbox client is required")
	}
	cleanTargetDirectory, err := validateSandboxExtractDirectory(targetDirectory)
	if err != nil {
		return err
	}
	randomBytes := make([]byte, 12)
	if _, err := rand.Read(randomBytes); err != nil {
		return fmt.Errorf("generate temporary sandbox archive name: %w", err)
	}
	tempArchiveName := ".git-mirror-" + hex.EncodeToString(randomBytes) + ".tar"

	if err := mirror.streamArchiveToSandbox(ctx, targetClient, repositoryURL, commit, archivePaths, tempArchiveName); err != nil {
		return err
	}

	extractResult, extractErr := targetClient.Execute(ctx, sandboxclient.ProcessConfig{
		Command: []string{
			"/bin/sh", "-c",
			`rm -rf -- "$2" && mkdir -p -- "$2" && tar -xf "$1" -C "$2"; status=$?; rm -f -- "$1"; exit "$status"`,
			"_", tempArchiveName, cleanTargetDirectory,
		},
	})
	if extractErr != nil {
		if !isUnavailableOrDialTimeout(extractErr) {
			cleanupTargetSandboxFile(ctx, targetClient, tempArchiveName)
		}
		return fmt.Errorf("extract git-mirror archive into %s: %w", cleanTargetDirectory, extractErr)
	}
	if extractResult == nil {
		return fmt.Errorf("extract git-mirror archive into %s: sandboxd execute returned nil result", cleanTargetDirectory)
	}
	if extractResult.ExitCode != 0 {
		return fmt.Errorf("extract git-mirror archive into %s failed (exit %d): %s", cleanTargetDirectory, extractResult.ExitCode, strings.TrimSpace(extractResult.Stderr))
	}
	return nil
}

func (mirror *GitMirror) streamArchiveToSandbox(ctx context.Context, targetClient sandboxclient.Client, repositoryURL, commit string, archivePaths []string, tempArchiveName string) error {
	streamCtx, cancelStream := context.WithCancel(ctx)
	defer cancelStream()

	pipeReader, pipeWriter := io.Pipe()
	archiveErrCh := make(chan error, 1)
	go func() {
		archiveErr := mirror.Archive(streamCtx, repositoryURL, commit, archivePaths, pipeWriter)
		if closeErr := pipeWriter.CloseWithError(archiveErr); closeErr != nil {
			scoped.Log(ctx).V(1).Info("failed to close git-mirror archive pipe writer", "error", closeErr)
		}
		archiveErrCh <- archiveErr
	}()

	writeErr := targetClient.WriteFileFrom(streamCtx, tempArchiveName, pipeReader, 0o600)
	if closeErr := pipeReader.CloseWithError(writeErr); closeErr != nil {
		scoped.Log(ctx).V(1).Info("failed to close git-mirror archive pipe reader", "error", closeErr)
	}
	if writeErr != nil {
		cancelStream()
	}
	archiveErr := <-archiveErrCh
	if (archiveErr != nil || writeErr != nil) && (writeErr == nil || !isUnavailableOrDialTimeout(writeErr)) {
		cleanupTargetSandboxFile(ctx, targetClient, tempArchiveName)
	}
	if archiveErr != nil && (writeErr == nil || errors.Is(writeErr, archiveErr) || (!errors.Is(archiveErr, writeErr) && !errors.Is(archiveErr, context.Canceled))) {
		return archiveErr
	}
	if writeErr != nil {
		return fmt.Errorf("upload git-mirror archive to sandbox: %w", writeErr)
	}
	return nil
}

func cleanupTargetSandboxFile(ctx context.Context, targetClient sandboxclient.Client, filePath string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if _, removeErr := targetClient.Execute(cleanupCtx, sandboxclient.ProcessConfig{
		Command: []string{"rm", "-f", "--", filePath},
	}); removeErr != nil {
		scoped.Log(ctx).V(1).Info("failed to remove temporary sandbox archive", "path", filePath, "error", removeErr)
	}
}

func (mirror *GitMirror) cleanupArchiveFile(ctx context.Context, liveClient sandboxclient.Client, archiveAbsolutePath string) {
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 15*time.Second)
	defer cancel()
	if liveClient == nil {
		reconnected, err := mirror.ensureCachedClient(cleanupCtx)
		if err != nil {
			scoped.Log(ctx).V(1).Info("skipping temporary git-mirror archive cleanup", "path", archiveAbsolutePath, "error", err)
			return
		}
		liveClient = reconnected.Client()
	}
	if _, removeErr := liveClient.Execute(cleanupCtx, sandboxclient.ProcessConfig{Command: []string{"rm", "-f", "--", archiveAbsolutePath}}); removeErr != nil {
		scoped.Log(ctx).V(1).Info("failed to remove temporary git-mirror archive", "path", archiveAbsolutePath, "error", removeErr)
	}
}

// GitMirrorRepoKey maps a repository URL to a deterministic bare-repository directory key.
func GitMirrorRepoKey(repositoryURL string) (string, error) {
	trimmed := strings.TrimSpace(repositoryURL)
	if trimmed == "" || strings.HasPrefix(trimmed, "-") || strings.IndexFunc(repositoryURL, isControlRune) >= 0 {
		return "", fmt.Errorf("invalid repository URL %q", repositoryURL)
	}
	canonical := trimmed
	if strings.Contains(trimmed, "://") {
		parsed, err := url.Parse(trimmed)
		if err != nil {
			return "", fmt.Errorf("parse repository URL %q: %w", repositoryURL, err)
		}
		parsed.Scheme, parsed.Host = strings.ToLower(parsed.Scheme), strings.ToLower(parsed.Host)
		canonical = parsed.String()
	}
	canonical = strings.TrimRight(canonical, "/")
	if len(canonical) >= 4 && strings.EqualFold(canonical[len(canonical)-4:], ".git") {
		canonical = strings.TrimRight(canonical[:len(canonical)-4], "/")
	}
	digest := sha256.Sum256([]byte(canonical))
	return "repo-" + hex.EncodeToString(digest[:16]), nil
}

func (mirror *GitMirror) prepareMirrorCall(ctx context.Context, repositoryURL, commit string, exclusive bool) (mirrorTarget, *CachedSandboxClient, func(), error) {
	trimmedURL, trimmedCommit := strings.TrimSpace(repositoryURL), strings.TrimSpace(commit)
	key, err := GitMirrorRepoKey(trimmedURL)
	if err != nil {
		return mirrorTarget{}, nil, nil, err
	}
	if err := validateGitMirrorCommit(trimmedCommit); err != nil {
		return mirrorTarget{}, nil, nil, err
	}
	mirror.repositoryLocksMu.Lock()
	if mirror.repositoryLocks == nil {
		mirror.repositoryLocks = make(map[string]*sync.RWMutex)
	}
	mutex, ok := mirror.repositoryLocks[key]
	if !ok {
		mutex = &sync.RWMutex{}
		mirror.repositoryLocks[key] = mutex
	}
	mirror.repositoryLocksMu.Unlock()

	unlock := mutex.RUnlock
	if exclusive {
		mutex.Lock()
		unlock = mutex.Unlock
	} else {
		mutex.RLock()
	}
	cached, err := mirror.ensureCachedClient(ctx)
	if err != nil {
		unlock()
		return mirrorTarget{}, nil, nil, err
	}
	target := mirrorTarget{url: trimmedURL, commit: trimmedCommit, key: key, directory: path.Join(discovery.DefaultGitMirrorMountPath, key+".git")}
	return target, cached, unlock, nil
}

func (mirror *GitMirror) hasCommit(ctx context.Context, cached *CachedSandboxClient, target mirrorTarget) (bool, error) {
	result, err := mirror.executeGit(ctx, cached, "--git-dir="+target.directory, "cat-file", "-e", target.commit+"^{commit}")
	if err != nil {
		return false, fmt.Errorf("check commit %s in %s: %w", target.commit, target.directory, err)
	}
	return result.ExitCode == 0, nil
}

func (mirror *GitMirror) runGit(ctx context.Context, cached *CachedSandboxClient, action string, gitArgs ...string) (string, error) {
	result, err := mirror.executeGit(ctx, cached, gitArgs...)
	if err != nil {
		return "", fmt.Errorf("%s: %w", action, err)
	}
	if result.ExitCode != 0 {
		return "", fmt.Errorf("%s failed (exit %d): %s", action, result.ExitCode, strings.TrimSpace(result.Stderr))
	}
	return result.Stdout, nil
}

func (mirror *GitMirror) executeGit(ctx context.Context, cached *CachedSandboxClient, gitArgs ...string) (*sandboxclient.ExecuteResult, error) {
	result, err := cached.Client().Execute(ctx, sandboxclient.ProcessConfig{
		Command: append([]string{"git", "-c", "core.hooksPath=/dev/null"}, gitArgs...),
		Env:     map[string]string{"GIT_TERMINAL_PROMPT": "0", "GIT_CONFIG_NOSYSTEM": "1"},
	})
	if err != nil {
		var limitErr *discovery.LimitError
		if !errors.As(err, &limitErr) {
			cached.Invalidate()
		}
		return nil, err
	}
	if result == nil {
		return nil, errors.New("sandboxd execute returned nil result")
	}
	return result, nil
}

func isControlRune(char rune) bool { return char < 0x20 || char == 0x7f }

func validateGitMirrorCommit(commit string) error {
	if commit == "" || strings.HasPrefix(commit, "-") || strings.HasSuffix(commit, ".lock") ||
		strings.Contains(commit, "..") || strings.Contains(commit, "@{") ||
		strings.IndexFunc(commit, isControlRune) >= 0 || strings.ContainsAny(commit, " :~^*?[") || strings.ContainsRune(commit, 0x5c) {
		return fmt.Errorf("invalid commit reference %q", commit)
	}
	return nil
}

func validateGitMirrorRelativePath(rawPath string) (string, error) {
	trimmed := strings.TrimSpace(rawPath)
	if trimmed == "" || strings.IndexFunc(rawPath, isControlRune) >= 0 ||
		strings.HasPrefix(trimmed, "/") || strings.HasPrefix(trimmed, "-") || strings.HasPrefix(trimmed, ":") {
		return "", fmt.Errorf("invalid repository path %q", rawPath)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", fmt.Errorf("invalid repository path %q: escapes repository root", rawPath)
	}
	return cleaned, nil
}

func validateSandboxExtractDirectory(rawDirectory string) (string, error) {
	trimmed := strings.TrimSpace(rawDirectory)
	if trimmed == "" || strings.IndexFunc(rawDirectory, isControlRune) >= 0 || strings.HasPrefix(trimmed, "-") {
		return "", fmt.Errorf("invalid target directory %q", rawDirectory)
	}
	cleaned := path.Clean(trimmed)
	if cleaned == "." || cleaned == ".." || cleaned == "/" || strings.HasPrefix(cleaned, "../") {
		return "", fmt.Errorf("invalid target directory %q", rawDirectory)
	}
	return cleaned, nil
}
