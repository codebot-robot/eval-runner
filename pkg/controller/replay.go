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
	"encoding/json"
	"fmt"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	replaySessionCredentialName = "replay-session-token"
	maxReplaySourceRuns         = 20
)

// IsReplayRun reports whether run is explicitly marked as a trajectory replay Run.
func IsReplayRun(run *v1alpha1.Run) bool {
	return pooling.IsReplayRun(run)
}

// IsLiveBaselineRun reports whether run is a live (non-replay) baseline Run eligible to record trajectories.
func IsLiveBaselineRun(run *v1alpha1.Run) bool {
	if run == nil || IsReplayRun(run) {
		return false
	}
	return strings.HasPrefix(run.Name, "base-")
}

// ReplayModeForRun determines the effective trajectory replay mode for a Run:
//   - Marked replay Runs ALWAYS execute in ModeReplay (even if named "base-*") and NEVER record.
//   - Unmarked live "base-*" Runs execute in ModeRecord.
//   - All other Runs execute in ModePassthrough.
func ReplayModeForRun(run *v1alpha1.Run) replay.Mode {
	if IsReplayRun(run) {
		return replay.ModeReplay
	}
	if IsLiveBaselineRun(run) {
		return replay.ModeRecord
	}
	return replay.ModePassthrough
}

// NormalizerFromManifest constructs the replay.Normalizer configured by a suite's
// optional Manifest.Replay rules. Suite-specific rules are evaluated before built-in
// DefaultRules so compound identifiers containing a UUID or long hex ID take precedence.
// When manifest or manifest.Replay is nil, the conservative DefaultNormalizer is returned.
func NormalizerFromManifest(manifest *v1alpha1.Manifest) (*replay.Normalizer, error) {
	if manifest == nil || manifest.Replay == nil {
		return replay.DefaultNormalizer()
	}
	customRules := make([]replay.Rule, 0, len(manifest.Replay.Rules))
	for _, manifestRule := range manifest.Replay.Rules {
		customRules = append(customRules, replay.Rule{
			Name:                          manifestRule.Name,
			Pattern:                       manifestRule.Pattern,
			CaptureGroup:                  manifestRule.CaptureGroup,
			RequireAlphanumericBoundaries: manifestRule.RequireAlphanumericBoundaries,
		})
	}
	if manifest.Replay.DisableDefaultRules {
		return replay.NewNormalizer(replay.WithRules(customRules...))
	}
	return replay.DefaultNormalizer(customRules...)
}

// ReplaySourceRecording pairs a trusted source Run ID with its loaded Recording.
type ReplaySourceRecording struct {
	RunID     string
	Recording replay.Recording
}

// ReplaySourceLoader loads trusted recorded trajectories for a replay Run.
type ReplaySourceLoader func(ctx context.Context, run *v1alpha1.Run) ([]ReplaySourceRecording, error)

// ReplayManagerOptions configures a ReplayManager.
type ReplayManagerOptions struct {
	HTTPClient        *http.Client
	Logger            logr.Logger
	Now               func() time.Time
	DiagnoseAllMisses *bool
	EventLogger       replay.EventLogger
}

type loadedReplayStore struct {
	store       *replay.Store
	allowedRuns []string
}

// ReplayManager coordinates trajectory recording stores, replay stores, per-Run metrics,
// cached suite manifests, and the service-portal HTTP ModelPortal across both
// sandbox/Inspect (RunReconciler) and controller-hosted agent loop (SessionReconciler) paths.
type ReplayManager struct {
	portal            *replay.ModelPortal
	metrics           *replay.MetricsTracker
	logger            logr.Logger
	eventLogger       replay.EventLogger
	now               func() time.Time
	diagnoseAllMisses *bool

	mu           sync.Mutex
	recordStores map[string]*replay.Store
	replayStores map[string]*loadedReplayStore
	runManifests map[string]*v1alpha1.Manifest
}

// NewReplayManager creates a ReplayManager backed by a shared MetricsTracker and ModelPortal.
func NewReplayManager(options ReplayManagerOptions) *ReplayManager {
	logger := options.Logger
	if logger.GetSink() == nil {
		logger = ctrl.Log.WithName("replay")
	}
	eventLogger := options.EventLogger
	if eventLogger == nil {
		eventLogger = newLogrEventLogger(logger)
	}
	metrics := replay.NewMetricsTracker()
	portal := replay.NewModelPortal(replay.ModelPortalOptions{
		HTTPClient:        options.HTTPClient,
		Metrics:           metrics,
		Logger:            eventLogger,
		Now:               options.Now,
		DiagnoseAllMisses: options.DiagnoseAllMisses,
	})
	return &ReplayManager{
		portal:            portal,
		metrics:           metrics,
		logger:            logger,
		eventLogger:       eventLogger,
		now:               options.Now,
		diagnoseAllMisses: options.DiagnoseAllMisses,
		recordStores:      make(map[string]*replay.Store),
		replayStores:      make(map[string]*loadedReplayStore),
		runManifests:      make(map[string]*v1alpha1.Manifest),
	}
}

// Handler returns the HTTP handler for the service-portal model replay backend.
func (manager *ReplayManager) Handler() http.Handler {
	return manager.portal
}

// Portal returns the underlying ModelPortal.
func (manager *ReplayManager) Portal() *replay.ModelPortal {
	return manager.portal
}

// Metrics returns the shared per-Run MetricsTracker.
func (manager *ReplayManager) Metrics() *replay.MetricsTracker {
	return manager.metrics
}

func replayRunKey(run *v1alpha1.Run) string {
	return run.Namespace + "/" + run.Name
}

// SetRunManifest caches a Run's discovered manifest so both RunReconciler and SessionReconciler
// share its optional Manifest.Replay normalizer rules without redundant artifact reads.
func (manager *ReplayManager) SetRunManifest(runKey string, manifest *v1alpha1.Manifest) {
	if manager == nil || runKey == "" || manifest == nil {
		return
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.runManifests == nil {
		manager.runManifests = make(map[string]*v1alpha1.Manifest)
	}
	manager.runManifests[runKey] = manifest
}

// GetRunManifest retrieves a previously cached manifest for a Run, if present.
func (manager *ReplayManager) GetRunManifest(run *v1alpha1.Run) *v1alpha1.Manifest {
	if manager == nil || run == nil {
		return nil
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	return manager.runManifests[replayRunKey(run)]
}

// EnsureRecordStore returns (or creates) the per-Run recording store for a live baseline Run.
func (manager *ReplayManager) EnsureRecordStore(run *v1alpha1.Run, manifest *v1alpha1.Manifest) (*replay.Store, error) {
	if ReplayModeForRun(run) != replay.ModeRecord {
		return nil, fmt.Errorf("run %q is not eligible for trajectory recording (mode=%s)", run.Name, ReplayModeForRun(run))
	}
	key := replayRunKey(run)

	manager.mu.Lock()
	defer manager.mu.Unlock()
	if existing, ok := manager.recordStores[key]; ok {
		return existing, nil
	}
	normalizer, err := NormalizerFromManifest(manifest)
	if err != nil {
		return nil, err
	}
	store := replay.NewStore(normalizer)
	manager.recordStores[key] = store
	return store, nil
}

// EnsureReplayStore returns (or creates and populates) the per-Run replay store for a marked replay Run.
func (manager *ReplayManager) EnsureReplayStore(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	loader ReplaySourceLoader,
) (*replay.Store, []string, error) {
	if ReplayModeForRun(run) != replay.ModeReplay {
		return nil, nil, fmt.Errorf("run %q is not marked for trajectory replay (mode=%s)", run.Name, ReplayModeForRun(run))
	}
	key := replayRunKey(run)

	manager.mu.Lock()
	if existing, ok := manager.replayStores[key]; ok {
		allowed := append([]string(nil), existing.allowedRuns...)
		manager.mu.Unlock()
		return existing.store, allowed, nil
	}
	manager.mu.Unlock()

	normalizer, err := NormalizerFromManifest(manifest)
	if err != nil {
		return nil, nil, err
	}
	store := replay.NewStore(normalizer)
	var allowedRuns []string
	seenAllowed := make(map[string]struct{})

	if loader != nil {
		sources, loadErr := loader(ctx, run)
		if loadErr != nil {
			manager.logger.Error(loadErr, "Failed to load recorded trajectories for replay Run; continuing with live miss fallthrough", "run", run.Name)
		} else {
			for _, source := range sources {
				if len(source.Recording.Entries) == 0 {
					continue
				}
				if importErr := store.Import(source.Recording); importErr != nil {
					manager.logger.Info("Skipping incompatible trajectory recording during replay store load",
						"run", run.Name,
						"sourceRun", source.RunID,
						"error", importErr.Error(),
					)
					continue
				}
				if source.RunID != "" {
					if _, exists := seenAllowed[source.RunID]; !exists {
						seenAllowed[source.RunID] = struct{}{}
						allowedRuns = append(allowedRuns, source.RunID)
					}
				}
			}
		}
	}

	manager.mu.Lock()
	defer manager.mu.Unlock()
	if existing, ok := manager.replayStores[key]; ok {
		return existing.store, append([]string(nil), existing.allowedRuns...), nil
	}
	loaded := &loadedReplayStore{
		store:       store,
		allowedRuns: allowedRuns,
	}
	manager.replayStores[key] = loaded
	return store, append([]string(nil), allowedRuns...), nil
}

// SetReplayStore pre-populates the replay store for a Run (for testing or custom callers).
func (manager *ReplayManager) SetReplayStore(run *v1alpha1.Run, store *replay.Store, allowedRuns []string) {
	if run == nil || store == nil {
		return
	}
	manager.mu.Lock()
	defer manager.mu.Unlock()
	manager.replayStores[replayRunKey(run)] = &loadedReplayStore{
		store:       store,
		allowedRuns: append([]string(nil), allowedRuns...),
	}
}

// ExportRunRecording returns the recorded trajectories for a live baseline Run if any exist.
// Marked replay Runs always return (empty, false).
func (manager *ReplayManager) ExportRunRecording(run *v1alpha1.Run) (replay.Recording, bool) {
	if !IsLiveBaselineRun(run) {
		return replay.Recording{}, false
	}
	manager.mu.Lock()
	store := manager.recordStores[replayRunKey(run)]
	manager.mu.Unlock()
	if store == nil {
		return replay.Recording{}, false
	}
	recording := store.Export()
	if len(recording.Entries) == 0 {
		return replay.Recording{}, false
	}
	return recording, true
}

// BuildRunReplayStatus constructs the RunReplayStatus snapshot from tracked metrics and recording path.
func (manager *ReplayManager) BuildRunReplayStatus(run *v1alpha1.Run, recordingPath string) *v1alpha1.RunReplayStatus {
	if run == nil {
		return nil
	}
	mode := ReplayModeForRun(run)
	metrics, hasMetrics := manager.metrics.Snapshot(run.Name)
	if !hasMetrics && recordingPath == "" && mode != replay.ModeReplay {
		return nil
	}
	status := &v1alpha1.RunReplayStatus{
		Mode:               string(mode),
		RecordingPath:      recordingPath,
		TotalRequests:      metrics.TotalRequests,
		Hits:               metrics.Hits,
		Misses:             metrics.Misses,
		Recorded:           metrics.Recorded,
		ReplayInputTokens:  metrics.ReplayTokens.InputTokens,
		ReplayOutputTokens: metrics.ReplayTokens.OutputTokens,
		LiveInputTokens:    metrics.LiveTokens.InputTokens,
		LiveOutputTokens:   metrics.LiveTokens.OutputTokens,
	}
	if metrics.FirstMiss != nil {
		status.FirstMissReason = string(metrics.FirstMiss.Reason)
		status.FirstMissSummary = replay.FormatMissSummary(metrics.FirstMiss)
	}
	return status
}

// CleanupRun unregisters all service-portal sessions and releases in-memory stores, manifests, and metrics for a Run.
func (manager *ReplayManager) CleanupRun(run *v1alpha1.Run) {
	if manager == nil || run == nil {
		return
	}
	manager.portal.UnregisterRunSessions(run.Name)
	key := replayRunKey(run)
	manager.mu.Lock()
	delete(manager.recordStores, key)
	delete(manager.replayStores, key)
	delete(manager.runManifests, key)
	manager.mu.Unlock()
	manager.metrics.Delete(run.Name)
}

func newLogrEventLogger(logger logr.Logger) replay.EventLogger {
	return func(event replay.LogEvent) {
		switch event.Event {
		case "hit":
			logger.Info("Replay model hit",
				"run", event.RunID,
				"task", event.TaskID,
				"path", event.Path,
				"key", event.Key,
				"selectedAnswerHash", event.SelectedAnswerHash,
				"candidateCount", event.CandidateCount,
				"inputTokens", event.Usage.InputTokens,
				"outputTokens", event.Usage.OutputTokens,
			)
		case "miss":
			fields := []any{
				"run", event.RunID,
				"task", event.TaskID,
				"path", event.Path,
				"key", event.Key,
				"inputTokens", event.Usage.InputTokens,
				"outputTokens", event.Usage.OutputTokens,
			}
			if event.Miss != nil {
				fields = append(fields, "reason", string(event.Miss.Reason))
				if len(event.Miss.UnboundPlaceholders) > 0 {
					fields = append(fields, "unboundPlaceholders", strings.Join(event.Miss.UnboundPlaceholders, ","))
				}
				if event.Miss.ClosestMatch != nil {
					fields = append(fields,
						"closestKey", event.Miss.ClosestMatch.Key,
						"closestSimilarity", event.Miss.ClosestMatch.Similarity,
						"firstDifferencePath", event.Miss.ClosestMatch.FirstDifferencePath,
						"closestSummary", event.Miss.ClosestMatch.Summary,
					)
				}
			}
			logger.Info("Replay model miss", fields...)
		case "recorded":
			logger.V(1).Info("Recorded model trajectory response",
				"run", event.RunID,
				"task", event.TaskID,
				"path", event.Path,
				"key", event.Key,
				"inputTokens", event.Usage.InputTokens,
				"outputTokens", event.Usage.OutputTokens,
			)
		case "record_rejected":
			logger.V(1).Info("Skipped recording invalid model response",
				"run", event.RunID,
				"task", event.TaskID,
				"path", event.Path,
				"reason", event.RejectReason,
			)
		}
	}
}

func (r *RunReconciler) replayManager() *ReplayManager {
	r.replayManagerMu.Lock()
	defer r.replayManagerMu.Unlock()
	if r.ReplayManager == nil {
		r.ReplayManager = NewReplayManager(ReplayManagerOptions{
			Now: r.Now,
		})
	}
	return r.ReplayManager
}

// ModelReplayHandler returns the HTTP handler serving service-portal-routed model
// recording and replay traffic for sandbox/Inspect tasks.
func (r *RunReconciler) ModelReplayHandler() http.Handler {
	return r.replayManager().Handler()
}

func (r *SessionReconciler) replayManager() *ReplayManager {
	r.replayManagerMu.Lock()
	defer r.replayManagerMu.Unlock()
	if r.ReplayManager == nil {
		r.ReplayManager = NewReplayManager(ReplayManagerOptions{
			Now: r.Now,
		})
	}
	return r.ReplayManager
}

func (r *SessionReconciler) artifactSink() artifacts.ArtifactSink {
	if r.ArtifactSink != nil {
		return r.ArtifactSink
	}
	return &artifacts.NoopSink{}
}

func (r *SessionReconciler) artifactSinkTimeout() time.Duration {
	if r.ArtifactSinkTimeout > 0 {
		return r.ArtifactSinkTimeout
	}
	return DefaultArtifactSinkTimeout
}

func (r *SessionReconciler) wrapAgentModelWithReplay(
	ctx context.Context,
	session *v1alpha1.Session,
	turnIndex int,
	baseModel agent.Model,
) (agent.Model, error) {
	if session == nil || baseModel == nil || strings.TrimSpace(session.Spec.RunName) == "" {
		return baseModel, nil
	}
	reader := r.uncachedReader()
	if reader == nil {
		return baseModel, nil
	}

	var run v1alpha1.Run
	runKey := types.NamespacedName{Namespace: session.Namespace, Name: session.Spec.RunName}
	if err := reader.Get(ctx, runKey, &run); err != nil {
		if apierrors.IsNotFound(err) {
			return baseModel, nil
		}
		return nil, fmt.Errorf("get owning run %s for session replay: %w", runKey, err)
	}

	mode := ReplayModeForRun(&run)
	if mode == replay.ModePassthrough {
		return baseModel, nil
	}

	manager := r.replayManager()
	manifest := loadManifestForRun(ctx, manager, r.artifactSink(), r.artifactSinkTimeout(), &run)
	modelName := strings.TrimSpace(session.Spec.Model)
	if modelName == "" {
		modelName = run.Spec.Model
	}
	sampleID := strings.TrimSpace(session.Spec.TaskID)
	if sampleID == "" {
		sampleID = session.Name
	}

	return wrapAgentModelForRunWithReplay(
		ctx,
		manager,
		reader,
		r.artifactSink(),
		r.artifactSinkTimeout(),
		&run,
		manifest,
		session.Spec.TaskID,
		sampleID,
		modelName,
		turnIndex,
		baseModel,
	)
}

func wrapAgentModelForRunWithReplay(
	ctx context.Context,
	manager *ReplayManager,
	reader client.Reader,
	sink artifacts.ArtifactSink,
	sinkTimeout time.Duration,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	taskID string,
	sampleID string,
	modelName string,
	initialRequestIndex int,
	baseModel agent.Model,
) (agent.Model, error) {
	mode := ReplayModeForRun(run)
	if mode == replay.ModePassthrough || baseModel == nil {
		return baseModel, nil
	}

	options := replay.AgentModelOptions{
		RunID:               run.Name,
		TaskID:              taskID,
		SampleID:            sampleID,
		Model:               modelName,
		Mode:                mode,
		Metrics:             manager.metrics,
		Logger:              manager.eventLogger,
		Now:                 manager.now,
		DiagnoseAllMisses:   manager.diagnoseAllMisses,
		InitialRequestIndex: initialRequestIndex,
	}

	switch mode {
	case replay.ModeRecord:
		recordStore, err := manager.EnsureRecordStore(run, manifest)
		if err != nil {
			return nil, fmt.Errorf("initialize agent trajectory recording store: %w", err)
		}
		options.RecordStore = recordStore
	case replay.ModeReplay:
		loader := func(loadCtx context.Context, targetRun *v1alpha1.Run) ([]ReplaySourceRecording, error) {
			return loadReplayRecordings(loadCtx, reader, sink, sinkTimeout, targetRun)
		}
		replayStore, allowedRuns, err := manager.EnsureReplayStore(ctx, run, manifest, loader)
		if err != nil {
			return nil, fmt.Errorf("initialize agent trajectory replay store: %w", err)
		}
		options.ReplayStore = replayStore
		options.AllowedRuns = allowedRuns
		options.RestrictRuns = len(allowedRuns) > 0
	}

	return replay.NewAgentModel(baseModel, options)
}

func loadManifestForRun(
	ctx context.Context,
	manager *ReplayManager,
	sink artifacts.ArtifactSink,
	sinkTimeout time.Duration,
	run *v1alpha1.Run,
) *v1alpha1.Manifest {
	if run == nil {
		return nil
	}
	if cached := manager.GetRunManifest(run); cached != nil {
		return cached
	}
	if run.Status.Discovery == nil || strings.TrimSpace(run.Status.Discovery.ManifestPath) == "" || sink == nil {
		return nil
	}
	loadCtx, cancel := context.WithTimeout(ctx, sinkTimeout)
	data, err := artifacts.LoadWithTimeout(loadCtx, sink, strings.TrimSpace(run.Status.Discovery.ManifestPath))
	cancel()
	if err != nil {
		log.FromContext(ctx).V(1).Info("Failed to load manifest from artifact sink for replay normalizer; falling back to default normalizer",
			"run", run.Name,
			"manifestPath", run.Status.Discovery.ManifestPath,
			"error", err.Error(),
		)
		return nil
	}
	var manifest v1alpha1.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		log.FromContext(ctx).V(1).Info("Failed to parse manifest JSON for replay normalizer; falling back to default normalizer",
			"run", run.Name,
			"manifestPath", run.Status.Discovery.ManifestPath,
			"error", err.Error(),
		)
		return nil
	}
	manager.SetRunManifest(replayRunKey(run), &manifest)
	return &manifest
}

func (r *RunReconciler) loadReplayRecordingsForRun(ctx context.Context, run *v1alpha1.Run) ([]ReplaySourceRecording, error) {
	return loadReplayRecordings(ctx, r.uncachedReader(), r.artifactSink(), r.artifactSinkTimeout(), run)
}

func loadReplayRecordings(
	ctx context.Context,
	reader client.Reader,
	sink artifacts.ArtifactSink,
	sinkTimeout time.Duration,
	run *v1alpha1.Run,
) ([]ReplaySourceRecording, error) {
	if run == nil || reader == nil {
		return nil, nil
	}

	var runList v1alpha1.RunList
	if err := reader.List(ctx, &runList, client.InNamespace(run.Namespace)); err != nil {
		return nil, fmt.Errorf("list runs for replay store: %w", err)
	}

	targetRepo := strings.TrimSpace(run.Spec.Repo.URL)
	targetModel := strings.TrimSpace(run.Spec.Model)
	targetCommit := strings.TrimSpace(run.Spec.Repo.Commit)

	var candidates []v1alpha1.Run
	for i := range runList.Items {
		candidate := runList.Items[i]
		if candidate.Name == run.Name {
			continue
		}
		if !IsLiveBaselineRun(&candidate) {
			continue
		}
		if candidate.Status.Replay == nil || strings.TrimSpace(candidate.Status.Replay.RecordingPath) == "" {
			continue
		}
		if strings.TrimSpace(candidate.Spec.Repo.URL) != targetRepo {
			continue
		}
		if strings.TrimSpace(candidate.Spec.Model) != targetModel {
			continue
		}
		candidates = append(candidates, candidate)
	}

	sort.Slice(candidates, func(i, j int) bool {
		sameCommitI := targetCommit != "" && strings.TrimSpace(candidates[i].Spec.Repo.Commit) == targetCommit
		sameCommitJ := targetCommit != "" && strings.TrimSpace(candidates[j].Spec.Repo.Commit) == targetCommit
		if sameCommitI != sameCommitJ {
			return sameCommitI
		}
		if !candidates[i].CreationTimestamp.Equal(&candidates[j].CreationTimestamp) {
			return candidates[j].CreationTimestamp.Before(&candidates[i].CreationTimestamp)
		}
		return candidates[i].Name < candidates[j].Name
	})

	if len(candidates) > maxReplaySourceRuns {
		candidates = candidates[:maxReplaySourceRuns]
	}

	logger := log.FromContext(ctx)
	var results []ReplaySourceRecording
	for i := range candidates {
		candidate := candidates[i]
		recordingPath := strings.TrimSpace(candidate.Status.Replay.RecordingPath)
		loadCtx, cancel := context.WithTimeout(ctx, sinkTimeout)
		data, err := artifacts.LoadWithTimeout(loadCtx, sink, recordingPath)
		cancel()
		if err != nil {
			logger.Info("Failed to load recorded trajectory artifact from baseline Run; skipping",
				"run", run.Name,
				"sourceRun", candidate.Name,
				"recordingPath", recordingPath,
				"error", err.Error(),
			)
			continue
		}
		recording, err := replay.UnmarshalRecording(data)
		if err != nil {
			logger.Info("Failed to parse recorded trajectory artifact from baseline Run; skipping",
				"run", run.Name,
				"sourceRun", candidate.Name,
				"recordingPath", recordingPath,
				"error", err.Error(),
			)
			continue
		}
		results = append(results, ReplaySourceRecording{
			RunID:     candidate.Name,
			Recording: recording,
		})
	}
	return results, nil
}

// finalizeRunReplay persists any recorded trajectories for a live baseline Run to ArtifactSink
// without changing the Run's outcome, snapshots per-Run replay status (including live comparison
// verdict for marked replay Runs), and releases session state.
func (r *RunReconciler) finalizeRunReplay(ctx context.Context, run *v1alpha1.Run, finalPhase v1alpha1.RunPhase) *v1alpha1.RunReplayStatus {
	if run == nil {
		return nil
	}
	logger := log.FromContext(ctx)

	r.replayManagerMu.Lock()
	manager := r.ReplayManager
	r.replayManagerMu.Unlock()
	if manager == nil {
		if IsReplayRun(run) {
			status := &v1alpha1.RunReplayStatus{
				Mode:           string(replay.ModeReplay),
				Arm:            strings.TrimSpace(run.Labels[configkeys.LabelReplayArm]),
				LiveComparison: r.buildReplayLiveComparison(ctx, run, finalPhase),
			}
			logReplayMeasurementSummary(logger, run, status)
			return status
		}
		return nil
	}

	var recordingPath string

	// Only live baseline Runs persist recordings; marked replay Runs never record.
	if IsLiveBaselineRun(run) {
		if recording, ok := manager.ExportRunRecording(run); ok {
			commit := strings.TrimSpace(run.Spec.Repo.Commit)
			if commit != "" && artifacts.ValidateSafeComponent("commit", commit) == nil && artifacts.ValidateSafeComponent("runName", run.Name) == nil {
				data, marshalErr := replay.MarshalRecording(recording)
				if marshalErr != nil {
					logger.Error(marshalErr, "Failed to marshal recorded trajectories for live baseline Run; continuing without failing Run", "run", run.Name)
				} else {
					storeCtx, cancel := context.WithTimeout(ctx, r.artifactSinkTimeout())
					storedPath, storeErr := artifacts.StoreTrajectoryRecordingWithTimeout(storeCtx, r.artifactSink(), commit, run.Name, data)
					cancel()
					if storeErr != nil {
						logger.Error(storeErr, "Failed to persist recorded trajectories for live baseline Run; continuing without failing Run", "run", run.Name)
					} else {
						recordingPath = storedPath
					}
				}
			}
		}
	}

	replayStatus := manager.BuildRunReplayStatus(run, recordingPath)
	manager.portal.UnregisterRunSessions(run.Name)
	if IsReplayRun(run) {
		if replayStatus == nil {
			replayStatus = &v1alpha1.RunReplayStatus{Mode: string(replay.ModeReplay)}
		}
		replayStatus.Arm = strings.TrimSpace(run.Labels[configkeys.LabelReplayArm])
		replayStatus.LiveComparison = r.buildReplayLiveComparison(ctx, run, finalPhase)
		logReplayMeasurementSummary(logger, run, replayStatus)
	}
	return replayStatus
}

func (r *RunReconciler) cleanupRunReplay(run *v1alpha1.Run) {
	r.replayManagerMu.Lock()
	manager := r.ReplayManager
	r.replayManagerMu.Unlock()
	if manager != nil {
		manager.CleanupRun(run)
	}
}

func (r *RunReconciler) registerServicePortalReplaySession(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	taskID string,
	options ServicePortalOptions,
	credential ServicePortalModelCredential,
	realAPIKey []byte,
) (*ServicePortalModelCredential, map[string][]byte, error) {
	mode := ReplayModeForRun(run)
	manager := r.replayManager()

	upstreamURL := strings.TrimSpace(options.ModelBaseURL)
	if upstreamURL == "" {
		upstreamURL = fmt.Sprintf("%s://%s", credential.Protocol, credential.Host)
		if credential.Port > 0 && !((credential.Protocol == "http" && credential.Port == 80) || (credential.Protocol == "https" && credential.Port == 443)) {
			upstreamURL = fmt.Sprintf("%s:%d", upstreamURL, credential.Port)
		}
	}

	session := replay.PortalSession{
		RunID:          run.Name,
		RunNamespace:   run.Namespace,
		TaskID:         taskID,
		SampleID:       taskID,
		Commit:         run.Spec.Repo.Commit,
		Model:          run.Spec.Model,
		Mode:           mode,
		UpstreamURL:    upstreamURL,
		UpstreamHeader: credential.Header,
		UpstreamPrefix: credential.Prefix,
		UpstreamAPIKey: string(realAPIKey),
	}

	switch mode {
	case replay.ModeRecord:
		recordStore, err := manager.EnsureRecordStore(run, manifest)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize service portal trajectory recording store: %w", err)
		}
		session.RecordStore = recordStore
	case replay.ModeReplay:
		replayStore, allowedRuns, err := manager.EnsureReplayStore(ctx, run, manifest, r.loadReplayRecordingsForRun)
		if err != nil {
			return nil, nil, fmt.Errorf("initialize service portal trajectory replay store: %w", err)
		}
		session.ReplayStore = replayStore
		session.AllowedRuns = allowedRuns
		session.RestrictRuns = len(allowedRuns) > 0
	default:
		return nil, nil, fmt.Errorf("unexpected service portal replay mode %q", mode)
	}

	sessionToken, err := manager.Portal().RegisterSession(session)
	if err != nil {
		return nil, nil, fmt.Errorf("register service portal replay session: %w", err)
	}

	portalCredential := credential
	portalCredential.CredentialName = replaySessionCredentialName
	portalCredential.BackendURL = strings.TrimSpace(options.ModelReplayBackendURL)

	// Only the opaque per-pod Run-identity session token is bound into service portal secrets;
	// the real upstream model API key never leaves controller memory.
	return &portalCredential, map[string][]byte{
		replaySessionCredentialName: []byte(sessionToken),
	}, nil
}
