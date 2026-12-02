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
	"encoding/binary"
	"fmt"
	"math"
	"sort"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const maxKubernetesResourceNameLen = 63

// IsLivePRSeedRun reports whether run is a live (non-replay) seed pr-* Run eligible
// for non-gating replay measurement sampling. Follow-up adaptive batch Runs are excluded.
func IsLivePRSeedRun(run *v1alpha1.Run) bool {
	if run == nil || IsReplayRun(run) {
		return false
	}
	if !strings.HasPrefix(run.Name, "pr-") {
		return false
	}
	if run.Labels != nil {
		if run.Labels[LabelBatch] != "" || run.Labels[LabelComparison] != "" {
			return false
		}
	}
	return true
}

// ShouldSamplePRReplay deterministically decides whether a live pr-* Run is selected
// for the non-gating replay measurement arm at the configured percentage (0-100).
func ShouldSamplePRReplay(run *v1alpha1.Run, samplePercent int) bool {
	if run == nil || samplePercent <= 0 {
		return false
	}
	if samplePercent >= 100 {
		return true
	}
	key := strings.Join([]string{
		strings.TrimSpace(run.Spec.Repo.URL),
		strings.TrimSpace(pooling.RunCommitSHA(run)),
		run.Name,
	}, "|")
	sum := sha256.Sum256([]byte(key))
	bucket := binary.BigEndian.Uint64(sum[:8]) % 100
	return int(bucket) < samplePercent
}

// ReplayPRRunName returns the deterministic Kubernetes name for the companion
// non-gating replay Run associated with a live pr-* Run.
func ReplayPRRunName(liveRunName string) string {
	return boundedReplayRunName(liveRunName, "-replay")
}

func boundedReplayRunName(baseName, suffix string) string {
	if len(baseName)+len(suffix) <= maxKubernetesResourceNameLen {
		return baseName + suffix
	}
	maxPrefix := maxKubernetesResourceNameLen - len(suffix)
	if maxPrefix < 1 {
		return strings.TrimLeft(suffix, "-")
	}
	prefix := strings.TrimRight(baseName[:maxPrefix], "-")
	if prefix == "" {
		prefix = baseName[:maxPrefix]
	}
	return prefix + suffix
}

func (r *RunReconciler) replayPRSamplePercent() int {
	r.cfgMu.RLock()
	defer r.cfgMu.RUnlock()
	return r.Config.ReplayPRSamplePercent
}

// maybeSchedulePRReplayRun schedules a marked non-gating replay Run for a sampled completed
// live pr-* seed Run once recorded baseline trajectories exist for the same repository and model.
func (r *RunReconciler) maybeSchedulePRReplayRun(ctx context.Context, run *v1alpha1.Run) (*v1alpha1.Run, error) {
	if r == nil || r.Client == nil || run == nil {
		return nil, nil
	}
	samplePercent := r.replayPRSamplePercent()
	if samplePercent <= 0 {
		return nil, nil
	}
	if run.Status.Phase != v1alpha1.RunPhaseCompleted {
		return nil, nil
	}
	if !IsLivePRSeedRun(run) {
		return nil, nil
	}
	if !ShouldSamplePRReplay(run, samplePercent) {
		return nil, nil
	}

	replayName := ReplayPRRunName(run.Name)
	var existing v1alpha1.Run
	err := r.Get(ctx, types.NamespacedName{Namespace: run.Namespace, Name: replayName}, &existing)
	if err == nil {
		return nil, nil
	}
	if !apierrors.IsNotFound(err) {
		return nil, fmt.Errorf("checking existing PR replay run %s/%s: %w", run.Namespace, replayName, err)
	}

	hasBaselineRecording, err := r.hasRecordedBaselineForRun(ctx, run)
	if err != nil {
		return nil, err
	}
	if !hasBaselineRecording {
		return nil, nil
	}

	labels := make(map[string]string)
	for _, k := range []string{consumer.LabelPR, consumer.LabelRepo, consumer.LabelTargetRepo, consumer.LabelHeadSHA} {
		if run.Labels != nil && run.Labels[k] != "" {
			labels[k] = run.Labels[k]
		}
	}
	if labels[consumer.LabelHeadSHA] == "" {
		if sha := pooling.RunCommitSHA(run); sha != "" {
			labels[consumer.LabelHeadSHA] = sha
		}
	}
	labels[configkeys.LabelReplay] = configkeys.LabelReplayValueTrue
	labels[configkeys.LabelReplayArm] = configkeys.ReplayArmPRSample
	labels[configkeys.LabelReplaySourceRun] = run.Name

	specCopy := run.Spec.DeepCopy()
	replayRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      replayName,
			Namespace: run.Namespace,
			Labels:    labels,
		},
		Spec: *specCopy,
	}

	if err := r.Create(ctx, replayRun); err != nil {
		if apierrors.IsAlreadyExists(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("creating sampled PR replay run %s/%s: %w", run.Namespace, replayName, err)
	}

	log.FromContext(ctx).Info("scheduled non-gating PR replay run",
		"replayRun", replayRun.Name,
		"sourceRun", run.Name,
		"commit", pooling.RunCommitSHA(run),
		"arm", configkeys.ReplayArmPRSample,
		"samplePercent", samplePercent,
	)
	return replayRun, nil
}

func (r *RunReconciler) hasRecordedBaselineForRun(ctx context.Context, run *v1alpha1.Run) (bool, error) {
	if r == nil || r.Client == nil || run == nil {
		return false, nil
	}
	var runList v1alpha1.RunList
	if err := r.List(ctx, &runList, client.InNamespace(run.Namespace)); err != nil {
		return false, fmt.Errorf("listing runs to check recorded baseline trajectories: %w", err)
	}
	targetRepo := strings.TrimSpace(run.Spec.Repo.URL)
	targetModel := strings.TrimSpace(run.Spec.Model)
	for i := range runList.Items {
		cand := &runList.Items[i]
		if !IsLiveBaselineRun(cand) {
			continue
		}
		if cand.Status.Phase != v1alpha1.RunPhaseCompleted {
			continue
		}
		if cand.Status.Replay == nil || strings.TrimSpace(cand.Status.Replay.RecordingPath) == "" {
			continue
		}
		if strings.TrimSpace(cand.Spec.Repo.URL) != targetRepo {
			continue
		}
		if strings.TrimSpace(cand.Spec.Model) != targetModel {
			continue
		}
		return true, nil
	}
	return false, nil
}

// ComputeReplayLiveComparison compares a marked replay Run's completed task outcomes against
// all completed live Runs of the same commit, repository, and model.
// The returned verdict is purely informational (non-gating).
func ComputeReplayLiveComparison(replayRun *v1alpha1.Run, replayPhase v1alpha1.RunPhase, allRuns []*v1alpha1.Run) *v1alpha1.RunReplayLiveComparison {
	if replayRun == nil {
		return nil
	}

	targetCommit := strings.TrimSpace(pooling.RunCommitSHA(replayRun))
	targetRepo := strings.TrimSpace(replayRun.Spec.Repo.URL)
	targetModel := strings.TrimSpace(replayRun.Spec.Model)

	var matchedLiveRuns []*v1alpha1.Run
	var liveRunNames []string
	for _, cand := range allRuns {
		if cand == nil || IsReplayRun(cand) {
			continue
		}
		if cand.Name == replayRun.Name && cand.Namespace == replayRun.Namespace {
			continue
		}
		if cand.Status.Phase != v1alpha1.RunPhaseCompleted {
			continue
		}
		if targetCommit != "" && !strings.EqualFold(strings.TrimSpace(pooling.RunCommitSHA(cand)), targetCommit) {
			continue
		}
		if strings.TrimSpace(cand.Spec.Repo.URL) != targetRepo {
			continue
		}
		if strings.TrimSpace(cand.Spec.Model) != targetModel {
			continue
		}
		matchedLiveRuns = append(matchedLiveRuns, cand)
		liveRunNames = append(liveRunNames, cand.Name)
	}
	sort.Strings(liveRunNames)

	if len(matchedLiveRuns) == 0 {
		return &v1alpha1.RunReplayLiveComparison{
			Verdict: v1alpha1.ReplayVerdictNoLiveRuns,
			Message: "no completed live Runs found on the same commit",
		}
	}

	livePool := pooling.PoolCommitRuns(matchedLiveRuns, targetCommit)

	if replayPhase == v1alpha1.RunPhaseFailed {
		comp := &v1alpha1.RunReplayLiveComparison{
			Verdict:  v1alpha1.ReplayVerdictDiverged,
			LiveRuns: liveRunNames,
			Message:  fmt.Sprintf("replay Run failed while %d live Run(s) on the same commit completed", len(liveRunNames)),
		}
		if livePool.TotalSamples > 0 {
			liveEst := livePool.OverallEstimate()
			liveRate := liveEst.Point
			comp.LiveSuccessRate = &liveRate
			comp.LiveSamples = liveEst.N
		}
		return comp
	}

	replayByTask := make(map[string]stats.TaskCounts)
	for _, t := range replayRun.Status.Tasks {
		if t.ID == "" {
			continue
		}
		if tc, ok := pooling.ExtractTaskCounts(t); ok {
			existing := replayByTask[t.ID]
			existing.Samples += tc.Samples
			existing.Successes += tc.Successes
			replayByTask[t.ID] = existing
		}
	}

	var overlapTaskIDs []string
	for taskID := range replayByTask {
		if livePool.SamplesPerTask[taskID] > 0 {
			overlapTaskIDs = append(overlapTaskIDs, taskID)
		}
	}
	sort.Strings(overlapTaskIDs)

	if len(overlapTaskIDs) == 0 {
		return &v1alpha1.RunReplayLiveComparison{
			Verdict:  v1alpha1.ReplayVerdictNoLiveRuns,
			LiveRuns: liveRunNames,
			Message:  fmt.Sprintf("no overlapping completed tasks between replay Run and %d live Run(s) on the same commit", len(liveRunNames)),
		}
	}

	replayCounts := make([]stats.TaskCounts, 0, len(overlapTaskIDs))
	liveCounts := make([]stats.TaskCounts, 0, len(overlapTaskIDs))
	exactTaskMatch := true
	for _, taskID := range overlapTaskIDs {
		rTC := replayByTask[taskID]
		replayCounts = append(replayCounts, rTC)

		var liveTaskSucc, liveTaskSamples int
		for _, lTC := range livePool.TaskCounts[taskID] {
			liveCounts = append(liveCounts, lTC)
			liveTaskSucc += lTC.Successes
			liveTaskSamples += lTC.Samples
		}
		rRate := float64(rTC.Successes) / float64(rTC.Samples)
		lRate := float64(liveTaskSucc) / float64(liveTaskSamples)
		if math.Abs(rRate-lRate) > 1e-9 {
			exactTaskMatch = false
		}
	}

	replayEst := stats.PooledWilson(replayCounts, 0.95)
	liveEst := stats.PooledWilson(liveCounts, 0.95)
	deltaEst := stats.DifferenceUnpaired(replayEst, liveEst, 0.95)

	replayRate := replayEst.Point
	liveRate := liveEst.Point
	deltaVal := deltaEst.Delta
	deltaCI := &v1alpha1.ConfidenceInterval{
		Lower:      deltaEst.CI.Lower,
		Upper:      deltaEst.CI.Upper,
		Confidence: deltaEst.Confidence,
		Method:     deltaEst.Method,
	}

	var verdict string
	switch {
	case deltaEst.CI.Lower > 0 || deltaEst.CI.Upper < 0:
		verdict = v1alpha1.ReplayVerdictDiverged
	case exactTaskMatch || (deltaEst.CI.Lower >= -stats.DefaultEquivalenceMargin && deltaEst.CI.Upper <= stats.DefaultEquivalenceMargin):
		verdict = v1alpha1.ReplayVerdictMatch
	default:
		verdict = v1alpha1.ReplayVerdictInconclusive
	}

	msg := fmt.Sprintf("replay %.1f%% (n=%d) vs live %.1f%% (n=%d, %d run(s)): delta %+.1f%% [95%% CI %+.1f%%, %+.1f%%]",
		replayRate*100, replayEst.N,
		liveRate*100, liveEst.N, len(liveRunNames),
		deltaVal*100, deltaEst.CI.Lower*100, deltaEst.CI.Upper*100,
	)

	return &v1alpha1.RunReplayLiveComparison{
		Verdict:           verdict,
		LiveRuns:          liveRunNames,
		ReplaySuccessRate: &replayRate,
		ReplaySamples:     replayEst.N,
		LiveSuccessRate:   &liveRate,
		LiveSamples:       liveEst.N,
		Delta:             &deltaVal,
		DeltaCI:           deltaCI,
		Message:           msg,
	}
}

func (r *RunReconciler) buildReplayLiveComparison(ctx context.Context, replayRun *v1alpha1.Run, replayPhase v1alpha1.RunPhase) *v1alpha1.RunReplayLiveComparison {
	if r == nil || r.Client == nil || replayRun == nil {
		return nil
	}
	var runList v1alpha1.RunList
	if err := r.List(ctx, &runList, client.InNamespace(replayRun.Namespace)); err != nil {
		log.FromContext(ctx).Error(err, "failed to list runs for replay live comparison", "run", replayRun.Name)
		return nil
	}
	allRuns := make([]*v1alpha1.Run, len(runList.Items))
	for i := range runList.Items {
		allRuns[i] = &runList.Items[i]
	}
	return ComputeReplayLiveComparison(replayRun, replayPhase, allRuns)
}

func logReplayMeasurementSummary(logger logr.Logger, run *v1alpha1.Run, status *v1alpha1.RunReplayStatus) {
	if run == nil || status == nil || !IsReplayRun(run) {
		return
	}
	args := []any{
		"run", run.Name,
		"commit", pooling.RunCommitSHA(run),
		"arm", status.Arm,
		"totalRequests", status.TotalRequests,
		"hits", status.Hits,
		"misses", status.Misses,
		"replayInputTokens", status.ReplayInputTokens,
		"replayOutputTokens", status.ReplayOutputTokens,
		"liveInputTokens", status.LiveInputTokens,
		"liveOutputTokens", status.LiveOutputTokens,
	}
	if status.FirstMissReason != "" {
		args = append(args, "firstMissReason", status.FirstMissReason)
	}
	if status.FirstMissSummary != "" {
		args = append(args, "firstMissSummary", status.FirstMissSummary)
	}
	if status.LiveComparison != nil {
		args = append(args,
			"liveVerdict", status.LiveComparison.Verdict,
			"liveRuns", status.LiveComparison.LiveRuns,
			"liveComparisonMessage", status.LiveComparison.Message,
		)
	}
	logger.Info("replay measurement run finalized", args...)
}
