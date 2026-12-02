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
	"fmt"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/replay"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestShouldSamplePRReplay_DeterministicAndBounded(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "pr-42-abcdef1", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "abcdef1234567890"},
		},
	}

	if ShouldSamplePRReplay(run, 0) {
		t.Fatalf("0%% sampling must never select a run")
	}
	if !ShouldSamplePRReplay(run, 100) {
		t.Fatalf("100%% sampling must always select a run")
	}
	if ShouldSamplePRReplay(nil, 100) {
		t.Fatalf("nil run must never be selected")
	}

	// Verify deterministic repeat calls and reasonable distribution across 200 PR commits at 25%.
	selected := 0
	for i := 0; i < 200; i++ {
		r := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("pr-%d-deadbe%02x", i, i)},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "https://github.com/gke-labs/eval-runner.git",
					Commit: fmt.Sprintf("deadbeef0000000000000000000000000000%04x", i),
				},
			},
		}
		first := ShouldSamplePRReplay(r, 25)
		second := ShouldSamplePRReplay(r, 25)
		if first != second {
			t.Fatalf("ShouldSamplePRReplay is non-deterministic for %s", r.Name)
		}
		if first {
			selected++
		}
	}
	if selected == 0 || selected == 200 {
		t.Fatalf("expected non-degenerate 25%% sampling across 200 runs, got %d/200", selected)
	}
}

func TestMaybeSchedulePRReplayRun(t *testing.T) {
	s := setupScheme(t)
	ctx := t.Context()

	const (
		ns    = "eval-runner"
		repo  = "https://github.com/gke-labs/eval-runner.git"
		model = "google/gemini-2.5-flash"
	)

	livePR := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-42-1234567",
			Namespace: ns,
			Labels: map[string]string{
				consumer.LabelPR:         "42",
				consumer.LabelRepo:       "gke-labs-eval-runner",
				consumer.LabelTargetRepo: "gke-labs-eval-runner",
				consumer.LabelHeadSHA:    "1234567890abcdef",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:        v1alpha1.RepoSpec{URL: repo, Commit: "1234567890abcdef"},
			Model:       model,
			SampleRange: &v1alpha1.SampleRange{Start: 1, End: 8},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-1", Phase: v1alpha1.TaskPhaseCompleted, Samples: 8, Successes: 7},
			},
		},
	}

	// Without any recorded live baseline Run, no PR replay Run should be scheduled.
	clNoBase := fake.NewClientBuilder().WithScheme(s).WithObjects(livePR).WithStatusSubresource(&v1alpha1.Run{}).Build()
	cfg := DefaultClusterConfig()
	cfg.ReplayPRSamplePercent = 100
	recNoBase := &RunReconciler{Client: clNoBase, Scheme: s, Config: cfg}
	scheduled, err := recNoBase.maybeSchedulePRReplayRun(ctx, livePR)
	if err != nil {
		t.Fatalf("maybeSchedulePRReplayRun (no baseline): %v", err)
	}
	if scheduled != nil {
		t.Fatalf("expected no PR replay run when no recorded baseline exists, got %s", scheduled.Name)
	}

	// Add a completed live baseline Run with recorded trajectories.
	recordedBase := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-aaaaaaa",
			Namespace: ns,
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repo, Commit: "aaaaaaa123456789"},
			Model: model,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Replay: &v1alpha1.RunReplayStatus{
				Mode:          "record",
				Recorded:      5,
				RecordingPath: "gs://bucket/runs/aaaaaaa123456789/replay/base-aaaaaaa/recordings.json",
			},
		},
	}

	// Also add a follow-up batch PR run which must NOT spawn a replay run.
	batchPR := livePR.DeepCopy()
	batchPR.Name = "pr-42-b2-cand"
	batchPR.Labels[LabelBatch] = "2"
	batchPR.Labels[LabelComparison] = "pr-42"

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(livePR, recordedBase, batchPR).WithStatusSubresource(&v1alpha1.Run{}).Build()
	rec := &RunReconciler{Client: cl, Scheme: s, Config: cfg}

	// Follow-up batch PR run is skipped.
	if batchReplay, err := rec.maybeSchedulePRReplayRun(ctx, batchPR); err != nil || batchReplay != nil {
		t.Fatalf("expected batch PR run to be skipped, got (%v, %v)", batchReplay, err)
	}

	// Reconciling the terminal Completed live PR run schedules pr-42-1234567-replay.
	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: livePR.Name}}); err != nil {
		t.Fatalf("Reconcile(livePR): %v", err)
	}

	var replayPR v1alpha1.Run
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: "pr-42-1234567-replay"}, &replayPR); err != nil {
		t.Fatalf("expected sampled PR replay run pr-42-1234567-replay to be created: %v", err)
	}
	if !IsReplayRun(&replayPR) {
		t.Fatalf("expected replay PR run to carry replay marker label")
	}
	if replayPR.Labels[configkeys.LabelReplayArm] != configkeys.ReplayArmPRSample {
		t.Fatalf("expected replay arm %q, got %q", configkeys.ReplayArmPRSample, replayPR.Labels[configkeys.LabelReplayArm])
	}
	if replayPR.Labels[configkeys.LabelReplaySourceRun] != livePR.Name {
		t.Fatalf("expected source run %q, got %q", livePR.Name, replayPR.Labels[configkeys.LabelReplaySourceRun])
	}
	if replayPR.Spec.Repo.Commit != livePR.Spec.Repo.Commit || replayPR.Spec.Model != livePR.Spec.Model {
		t.Fatalf("replay PR spec mismatch: %+v", replayPR.Spec)
	}
	if replayPR.Spec.SampleRange == nil || replayPR.Spec.SampleRange.Start != 1 || replayPR.Spec.SampleRange.End != 8 {
		t.Fatalf("replay PR sampleRange mismatch: %+v", replayPR.Spec.SampleRange)
	}

	// Idempotent: second call does not fail or create another run.
	second, err := rec.maybeSchedulePRReplayRun(ctx, livePR)
	if err != nil || second != nil {
		t.Fatalf("expected idempotent nil on second schedule attempt, got (%v, %v)", second, err)
	}

	// Reconciling the replay PR run itself once completed must never schedule a nested replay-replay run.
	replayPR.Status.Phase = v1alpha1.RunPhaseCompleted
	if err := cl.Status().Update(ctx, &replayPR); err != nil {
		t.Fatalf("update replayPR status: %v", err)
	}
	if nested, err := rec.maybeSchedulePRReplayRun(ctx, &replayPR); err != nil || nested != nil {
		t.Fatalf("replay PR run must never schedule another replay run, got (%v, %v)", nested, err)
	}
}

func TestComputeReplayLiveComparison_Verdicts(t *testing.T) {
	const (
		repo   = "https://github.com/gke-labs/eval-runner.git"
		commit = "abcdef1234567890"
		model  = "google/gemini-2.5-flash"
	)

	makeRun := func(name string, replayMarked bool, phase v1alpha1.RunPhase, succ, samp int) *v1alpha1.Run {
		labels := map[string]string{consumer.LabelHeadSHA: commit}
		if replayMarked {
			labels[configkeys.LabelReplay] = configkeys.LabelReplayValueTrue
		}
		var tasks []v1alpha1.TaskStatus
		if samp > 0 {
			tasks = []v1alpha1.TaskStatus{
				{ID: "task-1", Phase: v1alpha1.TaskPhaseCompleted, Samples: samp, Successes: succ},
			}
		}
		return &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "eval-runner", Labels: labels},
			Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: repo, Commit: commit}, Model: model},
			Status:     v1alpha1.RunStatus{Phase: phase, Tasks: tasks},
		}
	}

	t.Run("exact match next to live run", func(t *testing.T) {
		live := makeRun("base-abcdef1", false, v1alpha1.RunPhaseCompleted, 6, 8)
		otherReplay := makeRun("base-abcdef1-replay-old", true, v1alpha1.RunPhaseCompleted, 0, 8)
		currReplay := makeRun("base-abcdef1-replay-1", true, v1alpha1.RunPhaseCompleted, 6, 8)

		comp := ComputeReplayLiveComparison(currReplay, v1alpha1.RunPhaseCompleted, []*v1alpha1.Run{live, otherReplay, currReplay})
		if comp == nil || comp.Verdict != v1alpha1.ReplayVerdictMatch {
			t.Fatalf("expected MATCH verdict, got %+v", comp)
		}
		// Must exclude otherReplay from LiveRuns and live pooling.
		if len(comp.LiveRuns) != 1 || comp.LiveRuns[0] != "base-abcdef1" {
			t.Fatalf("expected only live run in LiveRuns, got %v", comp.LiveRuns)
		}
		if comp.LiveSamples != 8 || comp.ReplaySamples != 8 {
			t.Fatalf("expected 8 live and 8 replay samples, got live=%d replay=%d", comp.LiveSamples, comp.ReplaySamples)
		}
		if comp.Delta == nil || *comp.Delta != 0 {
			t.Fatalf("expected delta=0, got %+v", comp.Delta)
		}
	})

	t.Run("statistically significant divergence", func(t *testing.T) {
		live := makeRun("base-abcdef1", false, v1alpha1.RunPhaseCompleted, 8, 8)
		currReplay := makeRun("base-abcdef1-replay-1", true, v1alpha1.RunPhaseCompleted, 0, 8)

		comp := ComputeReplayLiveComparison(currReplay, v1alpha1.RunPhaseCompleted, []*v1alpha1.Run{live, currReplay})
		if comp == nil || comp.Verdict != v1alpha1.ReplayVerdictDiverged {
			t.Fatalf("expected DIVERGED verdict, got %+v", comp)
		}
		if comp.Delta == nil || *comp.Delta >= 0 {
			t.Fatalf("expected negative delta, got %+v", comp.Delta)
		}
		if comp.DeltaCI == nil || comp.DeltaCI.Upper >= 0 {
			t.Fatalf("expected 95%% CI strictly below zero, got %+v", comp.DeltaCI)
		}
	})

	t.Run("small non-significant difference is inconclusive", func(t *testing.T) {
		live := makeRun("pr-42-abcdef1", false, v1alpha1.RunPhaseCompleted, 6, 8)
		currReplay := makeRun("pr-42-abcdef1-replay", true, v1alpha1.RunPhaseCompleted, 7, 8)

		comp := ComputeReplayLiveComparison(currReplay, v1alpha1.RunPhaseCompleted, []*v1alpha1.Run{live, currReplay})
		if comp == nil || comp.Verdict != v1alpha1.ReplayVerdictInconclusive {
			t.Fatalf("expected INCONCLUSIVE verdict, got %+v", comp)
		}
	})

	t.Run("failed replay run against completed live run is diverged", func(t *testing.T) {
		live := makeRun("base-abcdef1", false, v1alpha1.RunPhaseCompleted, 8, 8)
		currReplay := makeRun("base-abcdef1-replay-1", true, v1alpha1.RunPhaseFailed, 0, 0)

		comp := ComputeReplayLiveComparison(currReplay, v1alpha1.RunPhaseFailed, []*v1alpha1.Run{live, currReplay})
		if comp == nil || comp.Verdict != v1alpha1.ReplayVerdictDiverged {
			t.Fatalf("expected DIVERGED verdict when replay failed and live succeeded, got %+v", comp)
		}
	})

	t.Run("no live runs on same commit", func(t *testing.T) {
		currReplay := makeRun("base-abcdef1-replay-1", true, v1alpha1.RunPhaseCompleted, 6, 8)
		comp := ComputeReplayLiveComparison(currReplay, v1alpha1.RunPhaseCompleted, []*v1alpha1.Run{currReplay})
		if comp == nil || comp.Verdict != v1alpha1.ReplayVerdictNoLiveRuns {
			t.Fatalf("expected NO_LIVE_RUNS verdict, got %+v", comp)
		}
	})
}

func TestFinalizeRunReplay_ReportsMetricsAndLiveComparisonWithoutRecording(t *testing.T) {
	s := setupScheme(t)
	ctx := t.Context()
	sink := artifacts.NewInMemorySink()

	const (
		ns     = "eval-runner"
		repo   = "https://github.com/gke-labs/eval-runner.git"
		commit = "feedbeef12345678"
		model  = "google/gemini-2.5-flash"
	)

	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-feedbee",
			Namespace: ns,
			Labels:    map[string]string{consumer.LabelHeadSHA: commit},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repo, Commit: commit},
			Model: model,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "agent-task", Phase: v1alpha1.TaskPhaseCompleted, Samples: 8, Successes: 6},
			},
		},
	}
	replayRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-feedbee-replay-1",
			Namespace: ns,
			Labels: map[string]string{
				consumer.LabelHeadSHA:           commit,
				configkeys.LabelReplay:          configkeys.LabelReplayValueTrue,
				configkeys.LabelReplayArm:       configkeys.ReplayArmBaseTopUp,
				configkeys.LabelReplaySourceRun: baseRun.Name,
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repo, Commit: commit},
			Model: model,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "agent-task", Phase: v1alpha1.TaskPhaseCompleted, Samples: 8, Successes: 6},
			},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).WithObjects(baseRun, replayRun).WithStatusSubresource(&v1alpha1.Run{}).Build()
	reconciler := &RunReconciler{
		Client:       cl,
		Scheme:       s,
		ArtifactSink: sink,
	}

	// Step 1: Live baseline records 1 model turn and finalizes.
	baseModel, err := wrapAgentModelForRunWithReplay(ctx, reconciler.replayManager(), cl, sink, reconciler.artifactSinkTimeout(), baseRun, nil, "agent-task", "agent-task", model, 0, agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		return &agent.Response{Text: "recorded answer", InputTokens: 120, OutputTokens: 30}, nil
	}))
	if err != nil {
		t.Fatalf("wrapAgentModelForRunWithReplay(base): %v", err)
	}
	if _, err := baseModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "prompt A"}}}); err != nil {
		t.Fatalf("base Generate: %v", err)
	}
	baseStatus := reconciler.finalizeRunReplay(ctx, baseRun, v1alpha1.RunPhaseCompleted)
	if baseStatus == nil || baseStatus.RecordingPath == "" {
		t.Fatalf("expected recording path for live baseline Run, got %+v", baseStatus)
	}
	baseRun.Status.Replay = baseStatus
	if err := cl.Status().Update(ctx, baseRun); err != nil {
		t.Fatalf("update baseRun status: %v", err)
	}

	// Step 2: Marked replay Run gets 1 replay hit + 1 live miss fallback.
	replayModel, err := wrapAgentModelForRunWithReplay(ctx, reconciler.replayManager(), cl, sink, reconciler.artifactSinkTimeout(), replayRun, nil, "agent-task", "agent-task", model, 0, agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		return &agent.Response{Text: "live fallback answer", InputTokens: 80, OutputTokens: 20}, nil
	}))
	if err != nil {
		t.Fatalf("wrapAgentModelForRunWithReplay(replay): %v", err)
	}
	if _, err := replayModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "prompt A"}}}); err != nil {
		t.Fatalf("replay Generate hit: %v", err)
	}
	if _, err := replayModel.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "divergent prompt B"}}}); err != nil {
		t.Fatalf("replay Generate miss: %v", err)
	}

	status := reconciler.finalizeRunReplay(ctx, replayRun, v1alpha1.RunPhaseCompleted)
	if status == nil {
		t.Fatalf("expected non-nil RunReplayStatus")
	}
	if status.Mode != string(replay.ModeReplay) {
		t.Fatalf("expected mode=replay, got %q", status.Mode)
	}
	if status.Arm != configkeys.ReplayArmBaseTopUp {
		t.Fatalf("expected arm=%q, got %q", configkeys.ReplayArmBaseTopUp, status.Arm)
	}
	if status.RecordingPath != "" || status.Recorded != 0 {
		t.Fatalf("marked replay Run must NEVER record answers, got %+v", status)
	}
	if status.TotalRequests != 2 || status.Hits != 1 || status.Misses != 1 {
		t.Fatalf("expected 2 requests (1 hit, 1 miss), got %+v", status)
	}
	if status.ReplayInputTokens != 120 || status.ReplayOutputTokens != 30 {
		t.Fatalf("expected replay tokens 120/30, got %d/%d", status.ReplayInputTokens, status.ReplayOutputTokens)
	}
	if status.LiveInputTokens != 80 || status.LiveOutputTokens != 20 {
		t.Fatalf("expected live tokens 80/20, got %d/%d", status.LiveInputTokens, status.LiveOutputTokens)
	}
	if status.FirstMissReason == "" {
		t.Fatalf("expected FirstMissReason to be populated on miss")
	}
	if status.LiveComparison == nil {
		t.Fatalf("expected LiveComparison to be populated on finalized replay Run")
	}
	if status.LiveComparison.Verdict != v1alpha1.ReplayVerdictMatch {
		t.Fatalf("expected LiveComparison.Verdict=MATCH, got %+v", status.LiveComparison)
	}
	if len(status.LiveComparison.LiveRuns) != 1 || status.LiveComparison.LiveRuns[0] != baseRun.Name {
		t.Fatalf("expected LiveRuns=[%s], got %v", baseRun.Name, status.LiveComparison.LiveRuns)
	}
	if status.LiveComparison.DeltaCI == nil || status.LiveComparison.DeltaCI.Lower >= 0 {
		t.Fatalf("expected DeltaCI with negative lower bound, got %+v", status.LiveComparison.DeltaCI)
	}

	// Re-invoking finalizeRunReplay before cleanupRunReplay (e.g. after a transient Status().Update retry)
	// must preserve the accumulated replay metrics instead of zeroing them out.
	retryStatus := reconciler.finalizeRunReplay(ctx, replayRun, v1alpha1.RunPhaseCompleted)
	if retryStatus == nil || retryStatus.Hits != 1 || retryStatus.Misses != 1 || retryStatus.ReplayInputTokens != 120 {
		t.Fatalf("expected retry finalizeRunReplay to preserve metrics before cleanup, got %+v", retryStatus)
	}
	reconciler.cleanupRunReplay(replayRun)
}

func TestComparisonReconciler_ExcludesReplayRunsFromBaselinePairingAndDecide(t *testing.T) {
	s := setupScheme(t)
	ctx := t.Context()
	sink := artifacts.NewInMemorySink()

	const (
		ns     = "eval-runner"
		repo   = "https://github.com/gke-labs/eval-runner.git"
		commit = "1234567890abcdef"
		model  = "google/gemini-2.5-flash"
	)

	window := v1alpha1.SampleRange{Start: 1, End: 8}
	tasks := []string{"task-1"}
	batchKey := ComputeBatchKey(repo, commit, model, tasks, window)

	// 1. findCompletedBaselineRun must skip marked replay Runs even when batch-key and logs match.
	replayBase := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-1234567-replay-1",
			Namespace: ns,
			Labels: map[string]string{
				LabelBatchKey:          batchKey,
				configkeys.LabelReplay: configkeys.LabelReplayValueTrue,
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:        v1alpha1.RepoSpec{URL: repo, Commit: commit},
			Model:       model,
			Tasks:       tasks,
			SampleRange: &window,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Tasks: []v1alpha1.TaskStatus{
				{
					ID:      "task-1",
					Phase:   v1alpha1.TaskPhaseCompleted,
					Samples: 8,
					LogPath: sink.ArtifactPrefix(commit) + "task-1/inspect.json",
				},
			},
		},
	}

	// 2. A Comparison directly referencing a marked replay candidate Run must NOT pair or call stats.Decide.
	liveBase := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-1234567",
			Namespace: ns,
		},
		Spec: v1alpha1.RunSpec{
			Repo:        v1alpha1.RepoSpec{URL: repo, Commit: commit},
			Model:       model,
			Tasks:       tasks,
			SampleRange: &window,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-1", Phase: v1alpha1.TaskPhaseCompleted, Samples: 8, Successes: 4},
			},
		},
	}
	replayCand := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-99-abcdef0-replay",
			Namespace: ns,
			Labels: map[string]string{
				configkeys.LabelReplay:    configkeys.LabelReplayValueTrue,
				configkeys.LabelReplayArm: configkeys.ReplayArmPRSample,
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:        v1alpha1.RepoSpec{URL: repo, Commit: "abcdef0123456789"},
			Model:       model,
			Tasks:       tasks,
			SampleRange: &window,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Tasks: []v1alpha1.TaskStatus{
				{ID: "task-1", Phase: v1alpha1.TaskPhaseCompleted, Samples: 8, Successes: 8},
			},
		},
	}
	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "comp-replay-guard", Namespace: ns},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:  v1alpha1.ComparisonRunRef{Run: liveBase.Name},
			Candidate: v1alpha1.ComparisonRunRef{Run: replayCand.Name},
		},
	}

	cl := fake.NewClientBuilder().WithScheme(s).
		WithObjects(replayBase, liveBase, replayCand, comp).
		WithStatusSubresource(&v1alpha1.Run{}, &v1alpha1.Comparison{}).
		Build()
	rec := &ComparisonReconciler{
		Client:       cl,
		Scheme:       s,
		ArtifactSink: sink,
	}

	reused, err := rec.findCompletedBaselineRun(ctx, ns, repo, commit, model, tasks, window)
	if err != nil {
		t.Fatalf("findCompletedBaselineRun: %v", err)
	}
	if reused != nil {
		t.Fatalf("expected marked replay Run to be excluded from baseline pairing, got %q", reused.Name)
	}

	if _, err := rec.Reconcile(ctx, ctrl.Request{NamespacedName: types.NamespacedName{Namespace: ns, Name: comp.Name}}); err != nil {
		t.Fatalf("ComparisonReconciler.Reconcile: %v", err)
	}
	var updated v1alpha1.Comparison
	if err := cl.Get(ctx, types.NamespacedName{Namespace: ns, Name: comp.Name}, &updated); err != nil {
		t.Fatalf("get updated comparison: %v", err)
	}
	if updated.Status.Phase != v1alpha1.ComparisonPhaseCompleted {
		t.Fatalf("expected Completed phase, got %q", updated.Status.Phase)
	}
	if updated.Status.Verdict != v1alpha1.ComparisonVerdictInconclusive {
		t.Fatalf("expected INCONCLUSIVE non-gating verdict for replay comparison, got %q", updated.Status.Verdict)
	}
	if len(updated.Status.Tasks) != 0 {
		t.Fatalf("expected 0 paired tasks (no stats.Decide evaluation), got %d", len(updated.Status.Tasks))
	}
	if !strings.Contains(updated.Status.Message, "non-gating") {
		t.Fatalf("expected non-gating exclusion message, got %q", updated.Status.Message)
	}
}

func TestBranchHeadReporter_SkipsReplayRuns(t *testing.T) {
	liveRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name: "base-abcdef1",
			Labels: map[string]string{
				consumer.LabelBranch: "main",
			},
		},
	}
	replayRun := liveRun.DeepCopy()
	replayRun.Name = "base-abcdef1-replay-1"
	replayRun.Labels[configkeys.LabelReplay] = configkeys.LabelReplayValueTrue

	if !isTrackedBranchRun(liveRun) {
		t.Fatalf("expected live base run to be tracked")
	}
	if isTrackedBranchRun(replayRun) {
		t.Fatalf("expected marked replay run to be excluded from branch head tracking")
	}
}

func TestClusterConfig_ReplayArmOptions(t *testing.T) {
	// Defaults are disabled (0).
	defCfg := DefaultClusterConfig()
	if defCfg.ReplayBaseTopUpsPerCommit != 0 || defCfg.ReplayPRSamplePercent != 0 {
		t.Fatalf("expected replay arm defaults to be 0, got baseTopUps=%d prSamplePercent=%d",
			defCfg.ReplayBaseTopUpsPerCommit, defCfg.ReplayPRSamplePercent)
	}

	// Valid ConfigMap values are recognized and parsed.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data: map[string]string{
			configkeys.ConfigMapKeyReplayBaseTopUpsPerCommit: "2",
			configkeys.ConfigMapKeyReplayPRSamplePercent:     "15",
		},
	}
	if unknown := UnknownConfigMapKeys(cm); len(unknown) != 0 {
		t.Fatalf("expected replay arm config keys to be known, got unknown=%v", unknown)
	}
	resolved, err := Resolve(cm)
	if err != nil {
		t.Fatalf("Resolve(valid): %v", err)
	}
	if resolved.ReplayBaseTopUpsPerCommit != 2 || resolved.ReplayPRSamplePercent != 15 {
		t.Fatalf("unexpected resolved replay arm config: baseTopUps=%d prSamplePercent=%d",
			resolved.ReplayBaseTopUpsPerCommit, resolved.ReplayPRSamplePercent)
	}

	// Out-of-range values fail validation.
	badCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data: map[string]string{
			configkeys.ConfigMapKeyReplayPRSamplePercent: "150",
		},
	}
	if _, err := Resolve(badCM); err == nil {
		t.Fatalf("expected validation error for replayPRSamplePercent=150")
	}

	badBaseCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data: map[string]string{
			configkeys.ConfigMapKeyReplayBaseTopUpsPerCommit: "-1",
		},
	}
	if _, err := Resolve(badBaseCM); err == nil {
		t.Fatalf("expected validation error for replayBaseTopUpsPerCommit=-1")
	}
}
