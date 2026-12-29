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
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
)

const (
	// MaxVerifyArchiveBytes is the maximum allowed size of a staged verify-only archive (64 MiB).
	MaxVerifyArchiveBytes int64 = 64 * 1024 * 1024

	detectContainerWorkdirCommand = `cd /proc/1/cwd 2>/dev/null && pwd -P`
	sandboxVerifyArchiveName      = ".eval-runner-verify.tar.gz"
	sandboxVerifyArchivePath      = discovery.SandboxWorkspaceRoot + "/" + sandboxVerifyArchiveName
)

var errStagedVerifyInputMissing = errors.New("staged verification input not found")

type evalExecutionPhase int

const (
	evalPhasePrepare evalExecutionPhase = iota
	evalPhaseAgent
	evalPhaseVerify
	evalPhaseCommand
)

type repoIsolationError struct {
	transient bool
	err       error
}

func (e *repoIsolationError) Error() string { return e.err.Error() }
func (e *repoIsolationError) Unwrap() error { return e.err }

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
	return effectiveRepoCheckoutMode(mode) == v1alpha1.RepoCheckoutAlways
}

func needsAgentRepoIsolation(run *v1alpha1.Run, manifestEval v1alpha1.ManifestEval) bool {
	if run == nil || run.Spec.Repo.URL == "" || manifestEval.Agent == nil {
		return false
	}
	return effectiveRepoCheckoutMode(manifestEval.RepoCheckout) == v1alpha1.RepoCheckoutVerifyOnly
}

func detectContainerWorkingDir(ctx context.Context, sandboxClient sandboxclient.Client) string {
	if sandboxClient == nil {
		return discovery.SandboxWorkspaceRoot
	}
	result, err := executeSandboxWithTimeout(ctx, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"/bin/sh", "-c", detectContainerWorkdirCommand},
	})
	if err != nil || result == nil || result.ExitCode != 0 {
		return discovery.SandboxWorkspaceRoot
	}
	detected := strings.TrimSpace(result.Stdout)
	if detected == "" || !path.IsAbs(detected) {
		return discovery.SandboxWorkspaceRoot
	}
	return path.Clean(detected)
}

func resolveSandboxWorkingDir(
	ctx context.Context,
	run *v1alpha1.Run,
	repoCheckout v1alpha1.ManifestRepoCheckoutMode,
	workdir string,
	phase evalExecutionPhase,
	sandboxClient sandboxclient.Client,
) string {
	trimmedWorkdir := strings.TrimSpace(workdir)
	if trimmedWorkdir != "" {
		if path.IsAbs(trimmedWorkdir) {
			return path.Clean(trimmedWorkdir)
		}
		cleaned := path.Clean(trimmedWorkdir)
		baseDirectory := discovery.SandboxWorkspaceRoot
		if shouldCloneRepo(run, repoCheckout) {
			baseDirectory = "repo"
		}
		if cleaned == "." {
			return baseDirectory
		}
		return path.Join(baseDirectory, cleaned)
	}

	repoPresent := shouldCloneRepo(run, repoCheckout)
	if !repoPresent && run != nil && run.Spec.Repo.URL != "" &&
		phase == evalPhaseVerify && effectiveRepoCheckoutMode(repoCheckout) == v1alpha1.RepoCheckoutVerifyOnly {
		repoPresent = true
	}
	if repoPresent {
		return "repo"
	}
	return detectContainerWorkingDir(ctx, sandboxClient)
}

func (r *RunReconciler) verifyStagingRoot() string {
	if strings.TrimSpace(r.VerifyStagingDir) != "" {
		return r.VerifyStagingDir
	}
	return filepath.Join(os.TempDir(), "eval-runner-verify")
}

func stagingKeyHash(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:16])
}

func (r *RunReconciler) runVerifyStagingDir(runKey string) string {
	return filepath.Join(r.verifyStagingRoot(), stagingKeyHash(runKey))
}

func verifyPathsArchiveKey(verifyPaths []string) string {
	if len(verifyPaths) == 0 {
		return stagingKeyHash(".")
	}
	cleaned := make([]string, len(verifyPaths))
	for i, rawPath := range verifyPaths {
		cleaned[i] = path.Clean(rawPath)
	}
	sort.Strings(cleaned)
	return stagingKeyHash(strings.Join(cleaned, "\n"))
}

func (r *RunReconciler) stagedVerifyArchivePath(run *v1alpha1.Run, verifyPaths []string) string {
	runKey := run.Namespace + "/" + run.Name
	return filepath.Join(r.runVerifyStagingDir(runKey), fmt.Sprintf("bundle-%s.tar.gz", verifyPathsArchiveKey(verifyPaths)))
}

func (r *RunReconciler) stagedRepoInstructionPath(run *v1alpha1.Run, instructionPath string) string {
	runKey := run.Namespace + "/" + run.Name
	cacheKey := path.Clean(instructionPath)
	if relativePath, ok := discovery.ResolveRepoRelativeInstructionPath(instructionPath); ok {
		cacheKey = relativePath
	}
	return filepath.Join(r.runVerifyStagingDir(runKey), fmt.Sprintf("instruction-%s.txt", stagingKeyHash(cacheKey)))
}

func (r *RunReconciler) cleanupRunVerifyStaging(runKey string) {
	stagingDir := r.runVerifyStagingDir(runKey)
	if err := os.RemoveAll(stagingDir); err != nil && !os.IsNotExist(err) {
		scoped.Log(context.Background()).V(1).Info("failed to remove run verify staging directory", "path", stagingDir, "error", err)
	}
}

func writeFileAtomically(targetPath string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return err
	}
	tempFile, err := os.CreateTemp(filepath.Dir(targetPath), ".stage-*")
	if err != nil {
		return err
	}
	tempPath := tempFile.Name()
	if _, err := tempFile.Write(data); err != nil {
		return errors.Join(err, tempFile.Close(), os.Remove(tempPath))
	}
	if err := tempFile.Close(); err != nil {
		return errors.Join(err, os.Remove(tempPath))
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		return errors.Join(err, os.Remove(tempPath))
	}
	return nil
}

func buildVerifyTarCommand(verifyPaths []string) []string {
	// tar without -h records symlinks without dereferencing, preventing cyclic symlink traversal.
	command := []string{"tar", "-czf", sandboxVerifyArchivePath, "--exclude=.git", "-C", discovery.SandboxRepoDirectory}
	if len(verifyPaths) == 0 {
		return append(command, ".")
	}
	for _, rawPath := range verifyPaths {
		command = append(command, path.Clean(rawPath))
	}
	return command
}

type requiredVerifyStaging struct {
	archivesByKey     map[string][]string
	instructionsByKey map[string]string // canonical sandbox relative path (repo/...) -> manifest instructionPath
}

func collectRequiredVerifyStaging(
	run *v1alpha1.Run,
	evalStatuses []v1alpha1.EvalStatus,
	manifest *v1alpha1.Manifest,
) requiredVerifyStaging {
	required := requiredVerifyStaging{
		archivesByKey:     make(map[string][]string),
		instructionsByKey: make(map[string]string),
	}
	if run == nil || manifest == nil {
		return required
	}
	evalsByID := make(map[string]v1alpha1.ManifestEval, len(manifest.Evals))
	for _, manifestEval := range manifest.Evals {
		evalsByID[manifestEval.ID] = manifestEval
	}
	for _, evalStatus := range evalStatuses {
		if evalStatus.Phase == v1alpha1.EvalPhaseCompleted || evalStatus.Phase == v1alpha1.EvalPhaseFailed || evalStatus.Phase == v1alpha1.EvalPhaseSkipped {
			continue
		}
		manifestEval, exists := evalsByID[evalStatus.ID]
		if !exists || !needsAgentRepoIsolation(run, manifestEval) {
			continue
		}
		archiveKey := verifyPathsArchiveKey(manifestEval.VerifyPaths)
		if _, seen := required.archivesByKey[archiveKey]; !seen {
			required.archivesByKey[archiveKey] = manifestEval.VerifyPaths
		}
		if evalStatus.SessionName == "" {
			if relativePath, isRepoPath := discovery.ResolveRepoRelativeInstructionPath(manifestEval.Agent.InstructionPath); isRepoPath {
				if _, seen := required.instructionsByKey[relativePath]; !seen {
					required.instructionsByKey[relativePath] = manifestEval.Agent.InstructionPath
				}
			}
		}
	}
	return required
}

func (r *RunReconciler) hasRunVerifyStaging(
	run *v1alpha1.Run,
	evalStatuses []v1alpha1.EvalStatus,
	manifest *v1alpha1.Manifest,
) bool {
	required := collectRequiredVerifyStaging(run, evalStatuses, manifest)
	for _, verifyPaths := range required.archivesByKey {
		if _, err := os.Stat(r.stagedVerifyArchivePath(run, verifyPaths)); err != nil {
			return false
		}
	}
	for _, instructionPath := range required.instructionsByKey {
		if _, err := os.Stat(r.stagedRepoInstructionPath(run, instructionPath)); err != nil {
			return false
		}
	}
	return true
}

func (r *RunReconciler) stageVerifyOnlyInputsFromDiscovery(
	ctx context.Context,
	run *v1alpha1.Run,
	evalStatuses []v1alpha1.EvalStatus,
	manifest *v1alpha1.Manifest,
	sandboxClient sandboxclient.Client,
) error {
	required := collectRequiredVerifyStaging(run, evalStatuses, manifest)
	if len(required.archivesByKey) == 0 && len(required.instructionsByKey) == 0 {
		return nil
	}

	deadline := run.Status.DiscoveryDeadline
	if run.Status.Phase == v1alpha1.RunPhaseRunning {
		deadline = run.Status.ExecutionDeadline
	}

	archiveKeys := make([]string, 0, len(required.archivesByKey))
	for archiveKey := range required.archivesByKey {
		archiveKeys = append(archiveKeys, archiveKey)
	}
	sort.Strings(archiveKeys)
	for _, archiveKey := range archiveKeys {
		if err := r.stageSingleVerifyArchive(ctx, run, deadline, required.archivesByKey[archiveKey], sandboxClient); err != nil {
			return err
		}
	}
	for relativePath, instructionPath := range required.instructionsByKey {
		if err := r.stageSingleRepoInstruction(ctx, run, deadline, instructionPath, relativePath, sandboxClient); err != nil {
			return err
		}
	}
	return nil
}

func formatVerifyPaths(verifyPaths []string) string {
	quoted := make([]string, len(verifyPaths))
	for i, rawPath := range verifyPaths {
		quoted[i] = strconv.Quote(path.Clean(rawPath))
	}
	return "[" + strings.Join(quoted, ", ") + "]"
}

func formatVerifyArchiveLimitError(verifyPaths []string, limit int64) error {
	if len(verifyPaths) == 0 {
		return fmt.Errorf("verification archive exceeds limit (%d bytes); specify verifyPaths to stage only the files needed for verification", limit)
	}
	return fmt.Errorf("verification archive for verifyPaths %s exceeds limit (%d bytes); reduce the files matched by verifyPaths", formatVerifyPaths(verifyPaths), limit)
}

func (r *RunReconciler) stageSingleVerifyArchive(
	ctx context.Context,
	run *v1alpha1.Run,
	deadline *metav1.Time,
	verifyPaths []string,
	sandboxClient sandboxclient.Client,
) error {
	stageContext, stageCancel := r.stepContext(ctx, deadline, r.executionStepTimeout())
	defer stageCancel()

	tarResult, tarErr := executeSandboxWithTimeout(stageContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: buildVerifyTarCommand(verifyPaths),
	})
	if tarErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("archive verification files: %w", tarErr)}
	}
	if tarResult != nil && tarResult.ExitCode != 0 {
		return fmt.Errorf("archive verification files failed (exit %d): %s", tarResult.ExitCode, strings.TrimSpace(tarResult.Stderr))
	}

	targetPath := r.stagedVerifyArchivePath(run, verifyPaths)
	if err := os.MkdirAll(filepath.Dir(targetPath), 0o700); err != nil {
		return fmt.Errorf("save staged verification archive: %w", err)
	}
	tempFile, err := os.CreateTemp(filepath.Dir(targetPath), ".stage-*")
	if err != nil {
		return fmt.Errorf("save staged verification archive: %w", err)
	}
	tempPath := tempFile.Name()
	if _, readErr := sandboxClient.ReadFileTo(stageContext, sandboxVerifyArchiveName, tempFile, MaxVerifyArchiveBytes); readErr != nil {
		if cleanupErr := errors.Join(tempFile.Close(), os.Remove(tempPath)); cleanupErr != nil {
			scoped.Log(ctx).V(1).Info("failed to clean up temporary verify archive", "path", tempPath, "error", cleanupErr)
		}
		var limitErr *discovery.LimitError
		if errors.As(readErr, &limitErr) {
			return formatVerifyArchiveLimitError(verifyPaths, limitErr.Limit)
		}
		return &repoIsolationError{transient: true, err: fmt.Errorf("read staged verification archive: %w", readErr)}
	}
	if err := tempFile.Close(); err != nil {
		return fmt.Errorf("save staged verification archive: %w", errors.Join(err, os.Remove(tempPath)))
	}
	if err := os.Rename(tempPath, targetPath); err != nil {
		return fmt.Errorf("save staged verification archive: %w", errors.Join(err, os.Remove(tempPath)))
	}

	if _, cleanupErr := executeSandboxWithTimeout(stageContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"rm", "-f", "--", sandboxVerifyArchivePath},
	}); cleanupErr != nil {
		scoped.Log(ctx).V(1).Info("failed to remove temporary verify archive in discovery sandbox", "error", cleanupErr)
	}
	return nil
}

func (r *RunReconciler) stageSingleRepoInstruction(
	ctx context.Context,
	run *v1alpha1.Run,
	deadline *metav1.Time,
	instructionPath string,
	relativePath string,
	sandboxClient sandboxclient.Client,
) error {
	readContext, readCancel := r.stepContext(ctx, deadline, r.executionStepTimeout())
	defer readCancel()

	data, readErr := readFileWithTimeout(readContext, sandboxClient, relativePath)
	if readErr != nil {
		if errors.Is(readErr, os.ErrNotExist) {
			return fmt.Errorf("instruction file %q not found in repository: %w", instructionPath, readErr)
		}
		var limitErr *discovery.LimitError
		if errors.As(readErr, &limitErr) {
			return fmt.Errorf("instruction file %q exceeds %d byte limit: %w", instructionPath, limitErr.Limit, readErr)
		}
		return &repoIsolationError{transient: true, err: fmt.Errorf("read instruction file %q: %w", instructionPath, readErr)}
	}
	if len(data) > MaxInstructionBytes {
		return fmt.Errorf("instruction file %q exceeds %d byte limit (%d bytes)", instructionPath, MaxInstructionBytes, len(data))
	}
	if err := writeFileAtomically(r.stagedRepoInstructionPath(run, instructionPath), data); err != nil {
		return fmt.Errorf("save staged instruction %q: %w", instructionPath, err)
	}
	return nil
}

func (r *RunReconciler) loadStagedRepoInstruction(run *v1alpha1.Run, instructionPath string) (string, error) {
	data, err := os.ReadFile(r.stagedRepoInstructionPath(run, instructionPath))
	if err != nil {
		if os.IsNotExist(err) {
			return "", errStagedVerifyInputMissing
		}
		return "", fmt.Errorf("read staged instruction %q: %w", instructionPath, err)
	}
	return string(data), nil
}

func removeSandboxRepoNonFollowing(ctx context.Context, sandboxClient sandboxclient.Client) error {
	// Use rm -rf (which never follows target symlinks) rather than sandboxd REST DELETE
	// so an adversarial symlink at SandboxRepoDirectory cannot wipe /out or fail with HTTP 403.
	result, err := executeSandboxWithTimeout(ctx, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"rm", "-rf", "--", discovery.SandboxRepoDirectory, sandboxVerifyArchivePath},
	})
	if err != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("remove %s: %w", discovery.SandboxRepoDirectory, err)}
	}
	if result != nil && result.ExitCode != 0 {
		return fmt.Errorf("remove %s failed (exit %d): %s", discovery.SandboxRepoDirectory, result.ExitCode, strings.TrimSpace(result.Stderr))
	}
	return nil
}

func (r *RunReconciler) pushStagedVerifyArchive(
	ctx context.Context,
	run *v1alpha1.Run,
	manifestEval v1alpha1.ManifestEval,
	sandboxClient sandboxclient.Client,
) (returnErr error) {
	archiveFile, err := os.Open(r.stagedVerifyArchivePath(run, manifestEval.VerifyPaths))
	if err != nil {
		if os.IsNotExist(err) {
			return errStagedVerifyInputMissing
		}
		return fmt.Errorf("open staged verification archive: %w", err)
	}
	defer func() {
		if closeErr := archiveFile.Close(); closeErr != nil && returnErr == nil {
			returnErr = fmt.Errorf("close staged verification archive: %w", closeErr)
		}
	}()

	restoreContext, restoreCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.executionStepTimeout())
	defer restoreCancel()

	if err := removeSandboxRepoNonFollowing(restoreContext, sandboxClient); err != nil {
		return err
	}
	mkdirResult, mkdirErr := executeSandboxWithTimeout(restoreContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"mkdir", "-p", discovery.SandboxRepoDirectory},
	})
	if mkdirErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("recreate %s: %w", discovery.SandboxRepoDirectory, mkdirErr)}
	}
	if mkdirResult != nil && mkdirResult.ExitCode != 0 {
		return fmt.Errorf("recreate %s failed (exit %d): %s", discovery.SandboxRepoDirectory, mkdirResult.ExitCode, strings.TrimSpace(mkdirResult.Stderr))
	}

	if writeErr := sandboxClient.WriteFileFrom(restoreContext, sandboxVerifyArchiveName, archiveFile, 0o600); writeErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("upload verification archive: %w", writeErr)}
	}

	extractResult, extractErr := executeSandboxWithTimeout(restoreContext, sandboxClient, sandboxclient.ProcessConfig{
		Command: []string{"/bin/sh", "-c", `tar -xzf "$1" -C "$2" && rm -f -- "$1"`, "_", sandboxVerifyArchivePath, discovery.SandboxRepoDirectory},
	})
	if extractErr != nil {
		return &repoIsolationError{transient: true, err: fmt.Errorf("extract verification archive: %w", extractErr)}
	}
	if extractResult != nil && extractResult.ExitCode != 0 {
		return fmt.Errorf("extract verification archive failed (exit %d): %s", extractResult.ExitCode, strings.TrimSpace(extractResult.Stderr))
	}
	return nil
}

// ensureRunVerifyStaging verifies that all staged verify-only archives and repo-hosted
// instructions needed by non-terminal evals exist on disk. If ephemeral /tmp staging was
// lost (for example after a controller pod restart), it re-stages once using a short-lived
// discovery sandbox so in-flight and completed agent Sessions continue without restarting.
func (r *RunReconciler) ensureRunVerifyStaging(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
) (bool, ctrl.Result, error) {
	if r.hasRunVerifyStaging(run, run.Status.Evals, manifest) {
		return true, ctrl.Result{}, nil
	}

	logger := scoped.Log(ctx).WithValues("run", run.Name)
	sandbox, findErr := r.findDiscoverySandbox(ctx, run)
	if findErr != nil {
		return false, ctrl.Result{}, fmt.Errorf("find restage sandbox: %w", findErr)
	}
	if sandbox == nil {
		logger.Info("Staged verify-only inputs missing (e.g. after controller restart); creating staging sandbox")
		if err := r.recreateDiscoverySandbox(ctx, run); err != nil {
			return false, ctrl.Result{}, err
		}
		return false, ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	sandboxKey := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}
	var pod corev1.Pod
	podErr := r.Get(ctx, sandboxKey, &pod)
	if apierrors.IsNotFound(podErr) || !isUsableSandboxPod(&pod, sandbox.UID) {
		return false, ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}
	if podErr != nil {
		return false, ctrl.Result{}, fmt.Errorf("get restage sandbox pod: %w", podErr)
	}
	if pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded {
		if deleteErr := r.Delete(ctx, sandbox); deleteErr != nil && !apierrors.IsNotFound(deleteErr) {
			return false, ctrl.Result{}, fmt.Errorf("delete failed restage sandbox: %w", deleteErr)
		}
		return false, ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	sandboxReady := meta.IsStatusConditionTrue(sandbox.Status.Conditions, string(sandboxv1beta1.SandboxConditionReady))
	if !sandboxReady && !isPodReady(&pod) {
		return false, ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	return r.restageVerifyInputsFromSandbox(ctx, run, manifest, sandbox, &pod)
}

func (r *RunReconciler) restageVerifyInputsFromSandbox(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	sandbox *sandboxv1beta1.Sandbox,
	pod *corev1.Pod,
) (bool, ctrl.Result, error) {
	logger := scoped.Log(ctx).WithValues("run", run.Name)
	sandboxKey := types.NamespacedName{Namespace: sandbox.Namespace, Name: sandbox.Name}

	endpoint, resolvedPod := r.resolveSandboxEndpoint(ctx, sandbox)
	if resolvedPod == nil {
		resolvedPod = pod
	}
	if endpoint == "" && r.SandboxClient == nil {
		return false, ctrl.Result{RequeueAfter: 2 * time.Second}, nil
	}

	sandboxClient, clientErr := r.createSandboxClient(ctx, run, sandbox.Name, sandbox.Namespace, endpoint, resolvedPod)
	if clientErr != nil {
		return false, ctrl.Result{}, fmt.Errorf("create restage sandbox client: %w", clientErr)
	}
	defer func() {
		if sandboxClient != nil && sandboxClient != r.SandboxClient {
			if closeErr := sandboxClient.Close(); closeErr != nil {
				logger.Error(closeErr, "failed to close restage sandbox client")
			}
		}
	}()

	fetchResult, cloneErr := r.fetchOrCloneRepository(ctx, sandboxClient, run.Status.ExecutionDeadline, r.discoveryStepTimeout(), run.Spec.Repo.URL, run.Spec.Repo.Commit)
	if cloneErr != nil || fetchResult.timedOut || (fetchResult.executeResult != nil && fetchResult.executeResult.ExitCode != 0) {
		logger.Info("Restage git clone failed; will retry", "error", cloneErr, "timedOut", fetchResult.timedOut)
		return false, ctrl.Result{RequeueAfter: 5 * time.Second}, nil
	}

	if run.Spec.Repo.Commit != "" {
		checkoutContext, checkoutCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.discoveryStepTimeout())
		checkoutResult, checkoutErr := executeSandboxWithTimeout(checkoutContext, sandboxClient, checkoutRepositoryProcessConfig(run.Spec.Repo.Commit, fetchResult.shallowFetched))
		checkoutCancel()
		if checkoutErr != nil || isStepTimeout(checkoutContext, checkoutErr) {
			logger.Info("Restage git checkout encountered transient error; will retry", "error", checkoutErr)
			return false, ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		if checkoutResult == nil || checkoutResult.ExitCode != 0 {
			stderr := ""
			if checkoutResult != nil {
				stderr = strings.TrimSpace(checkoutResult.Stderr)
			}
			failResult, failErr := r.failRun(ctx, run, sandbox, fmt.Sprintf("step restage git checkout failed: %s", stderr))
			return false, failResult, failErr
		}
	}

	if stageErr := r.stageVerifyOnlyInputsFromDiscovery(ctx, run, run.Status.Evals, manifest, sandboxClient); stageErr != nil {
		var isolationErr *repoIsolationError
		if errors.As(stageErr, &isolationErr) && isolationErr.transient {
			return false, ctrl.Result{RequeueAfter: 5 * time.Second}, nil
		}
		failResult, failErr := r.failRun(ctx, run, sandbox, fmt.Sprintf("step restage verification files failed: %v", stageErr))
		return false, failResult, failErr
	}

	if deleteErr := r.Delete(ctx, sandbox); deleteErr != nil && !apierrors.IsNotFound(deleteErr) {
		logger.Error(deleteErr, "failed to delete restage sandbox", "sandbox", sandbox.Name)
	}
	r.cleanupAuthToken(ctx, run.Namespace, run.Name, sandboxKey)
	return true, ctrl.Result{}, nil
}
