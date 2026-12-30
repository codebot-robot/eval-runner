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

package pooling

import (
	"math"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func makeHistoryRun(name, repoURL, branch, model string, commitTime time.Time, phase v1alpha1.RunPhase, tasks []v1alpha1.EvalStatus, pools []v1alpha1.EvalSetPoolStatus) *v1alpha1.Run {
	return &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              name,
			CreationTimestamp: metav1.NewTime(commitTime),
			Labels: map[string]string{
				consumer.LabelBranch: branch,
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: commitTime.UTC().Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: repoURL, Commit: name},
			Model: model,
		},
		Status: v1alpha1.RunStatus{
			Phase:        phase,
			Evals:        tasks,
			EvalSetPools: pools,
		},
	}
}

func timedTask(id, taskSet string, phase v1alpha1.EvalPhase, start time.Time, duration time.Duration, samples, successes int) v1alpha1.EvalStatus {
	started := metav1.NewTime(start)
	finished := metav1.NewTime(start.Add(duration))
	return v1alpha1.EvalStatus{
		ID:         id,
		EvalSet:    taskSet,
		Phase:      phase,
		StartedAt:  &started,
		FinishedAt: &finished,
		Samples:    samples,
		Successes:  successes,
	}
}

func TestEstimateHistory_TasksAndEvalSets(t *testing.T) {
	baseTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	repoURL := "https://github.com/org/suite"
	repository := forge.RepoRef{Host: "github.com", Owner: "org", Name: "suite"}
	model := "google/gemini-2.5-pro"

	run1 := makeHistoryRun("base-1", repoURL, "main", model, baseTime, v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			timedTask("task-a", "cluster-set", v1alpha1.EvalPhaseCompleted, baseTime, 30*time.Second, 1, 1),
			timedTask("task-flaky", "cluster-set", v1alpha1.EvalPhaseCompleted, baseTime, 20*time.Second, 1, 0),
		},
		[]v1alpha1.EvalSetPoolStatus{{
			Name: "cluster-set",
			Timing: &v1alpha1.EvalSetTimingSummary{
				Setup:    &v1alpha1.EvalSetStepTiming{CompletedCount: 2, FailedCount: 0, TotalDurationMilliseconds: 60000},
				Reset:    &v1alpha1.EvalSetStepTiming{CompletedCount: 2, TotalDurationMilliseconds: 8000},
				Teardown: &v1alpha1.EvalSetStepTiming{CompletedCount: 2, TotalDurationMilliseconds: 10000},
			},
		}},
	)

	// Run 2 includes a 1800s duration outlier on task-a and an infrastructure failure on task-infrastructure.
	run2Time := baseTime.Add(time.Hour)
	infrastructureFailed := timedTask("task-infrastructure", "cluster-set", v1alpha1.EvalPhaseFailed, run2Time, 5*time.Second, 0, 0)
	infrastructureFailed.Message = "sandbox pod crashed"
	taskAWithRetry := timedTask("task-a", "cluster-set", v1alpha1.EvalPhaseCompleted, run2Time, 1800*time.Second, 1, 1)
	taskAWithRetry.FailureAttempts = 1
	run2 := makeHistoryRun("base-2", repoURL, "main", model, run2Time, v1alpha1.RunPhaseFailed,
		[]v1alpha1.EvalStatus{
			taskAWithRetry,
			timedTask("task-flaky", "cluster-set", v1alpha1.EvalPhaseCompleted, run2Time, 24*time.Second, 1, 1),
			infrastructureFailed,
		},
		[]v1alpha1.EvalSetPoolStatus{{
			Name: "cluster-set",
			Timing: &v1alpha1.EvalSetTimingSummary{
				Setup:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, FailedCount: 1, TotalDurationMilliseconds: 600000},
				Reset:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 5000},
				Teardown: &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 6000},
			},
		}},
	)

	run3Time := baseTime.Add(2 * time.Hour)
	run3 := makeHistoryRun("base-3", repoURL, "main", model, run3Time, v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			timedTask("task-a", "cluster-set", v1alpha1.EvalPhaseCompleted, run3Time, 34*time.Second, 1, 1),
			timedTask("task-flaky", "cluster-set", v1alpha1.EvalPhaseCompleted, run3Time, 22*time.Second, 1, 0),
			timedTask("task-once", "", v1alpha1.EvalPhaseCompleted, run3Time, 12*time.Second, 1, 1),
		},
		[]v1alpha1.EvalSetPoolStatus{{
			Name: "cluster-set",
			Timing: &v1alpha1.EvalSetTimingSummary{
				Setup:    &v1alpha1.EvalSetStepTiming{CompletedCount: 1, FailedCount: 0, TotalDurationMilliseconds: 34000},
				Reset:    &v1alpha1.EvalSetStepTiming{CompletedCount: 2, TotalDurationMilliseconds: 9000},
				Teardown: &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 5500},
			},
		}},
	)

	// Excluded runs: replay run, PR run, in-flight run, other model, other branch, other repo.
	replayRun := makeHistoryRun("base-replay", repoURL, "main", model, baseTime.Add(3*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, run3Time, 9999*time.Second, 1, 0)}, nil)
	replayRun.Annotations[discovery.AnnotationModelCacheMode] = "replay"

	prRun := makeHistoryRun("pr-42", repoURL, "main", model, baseTime.Add(3*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, run3Time, 9999*time.Second, 1, 0)}, nil)
	prRun.Labels[consumer.LabelPR] = "42"

	runningRun := makeHistoryRun("base-running", repoURL, "main", model, baseTime.Add(3*time.Hour), v1alpha1.RunPhaseRunning,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, run3Time, 9999*time.Second, 1, 0)}, nil)

	otherModelRun := makeHistoryRun("base-other-model", repoURL, "main", "other/model", baseTime.Add(3*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, run3Time, 9999*time.Second, 1, 0)}, nil)

	otherBranchRun := makeHistoryRun("base-other-branch", repoURL, "release", model, baseTime.Add(3*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, run3Time, 9999*time.Second, 1, 0)}, nil)

	otherRepoRun := makeHistoryRun("base-other-repo", "https://github.com/org/other", "main", model, baseTime.Add(3*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, run3Time, 9999*time.Second, 1, 0)}, nil)

	estimate := EstimateHistory(
		[]*v1alpha1.Run{run1, run2, run3, replayRun, prRun, runningRun, otherModelRun, otherBranchRun, otherRepoRun},
		HistoryEstimateOptions{
			Repository: repository,
			Branch:     "main",
			Model:      model,
			KnownEvals: []string{"task-unseen"},
		},
	)

	if estimate.RunCount != 3 {
		t.Fatalf("RunCount = %d, want 3", estimate.RunCount)
	}
	if estimate.Repository != "github.com/org/suite" || estimate.Branch != "main" || estimate.Model != model {
		t.Errorf("unexpected metadata: %+v", estimate)
	}

	// task-a: median of [30, 1800, 34] = 34s (outlier ignored), 0/3 eval failures (smoothed 1/5 = 0.2),
	// 1 failed attempt out of 4 total attempts (1 + 2 + 1) = 0.25.
	taskA := estimate.Eval("task-a")
	if taskA.EvalSet != "cluster-set" {
		t.Errorf("task-a EvalSet = %q, want cluster-set", taskA.EvalSet)
	}
	if taskA.ExpectedDurationSeconds != 34 || taskA.ExpectedSampleDurationSeconds != 34 {
		t.Errorf("task-a durations = (eval=%v, sample=%v), want (34, 34)", taskA.ExpectedDurationSeconds, taskA.ExpectedSampleDurationSeconds)
	}
	multiSampleRun := makeHistoryRun("base-multi", repoURL, "main", model, baseTime.Add(4*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-multi", "", v1alpha1.EvalPhaseCompleted, run3Time, 90*time.Second, 3, 2)}, nil)
	if multiEstimate := EstimateHistory([]*v1alpha1.Run{multiSampleRun}, HistoryEstimateOptions{Repository: repository, Branch: "main", Model: model}).Eval("task-multi"); multiEstimate.ExpectedDurationSeconds != 90 || multiEstimate.ExpectedSampleDurationSeconds != 30 {
		t.Errorf("task-multi durations = (eval=%v, sample=%v), want (90, 30)", multiEstimate.ExpectedDurationSeconds, multiEstimate.ExpectedSampleDurationSeconds)
	}
	if math.Abs(taskA.FailureLikelihood-0.2) > 1e-9 || taskA.Samples != 3 || taskA.Failures != 0 {
		t.Errorf("task-a failure stats = (likelihood=%v, samples=%d, failures=%d), want (0.2, 3, 0)", taskA.FailureLikelihood, taskA.Samples, taskA.Failures)
	}
	if math.Abs(taskA.InfrastructureErrorRate-0.25) > 1e-9 {
		t.Errorf("task-a InfrastructureErrorRate = %v, want 0.25", taskA.InfrastructureErrorRate)
	}
	if taskA.ObservationCount != 3 || taskA.LastObservedAt == nil || !taskA.LastObservedAt.Equal(run3Time.Add(34*time.Second)) {
		t.Errorf("task-a observation = (count=%d, last=%v)", taskA.ObservationCount, taskA.LastObservedAt)
	}

	// task-flaky: 2 real eval failures out of 3 samples -> smoothed 3/5 = 0.6, 0 infrastructure errors.
	taskFlaky := estimate.Eval("task-flaky")
	if taskFlaky.ExpectedDurationSeconds != 22 {
		t.Errorf("task-flaky ExpectedDurationSeconds = %v, want 22", taskFlaky.ExpectedDurationSeconds)
	}
	if math.Abs(taskFlaky.FailureLikelihood-0.6) > 1e-9 || taskFlaky.Failures != 2 || taskFlaky.InfrastructureErrorRate != 0 {
		t.Errorf("task-flaky = %+v", taskFlaky)
	}

	// task-infrastructure: failed due to sandbox crash (0 scored samples) -> error rate 1.0, failure likelihood remains uncertain prior 0.5.
	taskInfrastructure := estimate.Eval("task-infrastructure")
	if taskInfrastructure.Samples != 0 || taskInfrastructure.Failures != 0 || taskInfrastructure.InfrastructureErrorRate != 1.0 {
		t.Errorf("task-infrastructure should separate infrastructure failure from eval failure: %+v", taskInfrastructure)
	}
	if taskInfrastructure.FailureLikelihood != 0.5 || taskInfrastructure.Uncertainty != 0.5 {
		t.Errorf("task-infrastructure failure likelihood/uncertainty = (%v, %v), want (0.5, 0.5)", taskInfrastructure.FailureLikelihood, taskInfrastructure.Uncertainty)
	}

	// Sparse tasks (1 run and 0 runs): never treated as 0% or 100% certain.
	taskOnce := estimate.Eval("task-once")
	if taskOnce.FailureLikelihood <= 0 || taskOnce.FailureLikelihood >= 1 || taskOnce.Uncertainty <= 0.3 {
		t.Errorf("task-once sparse estimate should remain uncertain: %+v", taskOnce)
	}
	taskUnseen := estimate.Eval("task-unseen")
	if taskUnseen.ObservationCount != 0 || taskUnseen.FailureLikelihood != 0.5 || taskUnseen.Uncertainty != 0.5 || taskUnseen.LastObservedAt != nil {
		t.Errorf("task-unseen prior = %+v, want neutral uncertain prior", taskUnseen)
	}
	if unknown := estimate.Eval("never-listed"); unknown.FailureLikelihood != 0.5 || unknown.Uncertainty != 0.5 {
		t.Errorf("HistoryEstimate.Eval(unseen) = %+v, want neutral uncertain prior", unknown)
	}

	// EvalSet estimates: setup means [30s, 300s (outlier), 34s] -> median 34s; 1 failure out of 5 attempts = 0.2.
	// Reset means [4s, 5s, 4.5s] -> median 4.5s; teardown means [5s, 6s, 5.5s] -> median 5.5s.
	if len(estimate.EvalSets) != 1 {
		t.Fatalf("len(EvalSets) = %d, want 1", len(estimate.EvalSets))
	}
	taskSet := estimate.EvalSets[0]
	if taskSet.Name != "cluster-set" {
		t.Errorf("EvalSet Name = %q, want cluster-set", taskSet.Name)
	}
	if taskSet.ExpectedSetupDurationSeconds != 34 || taskSet.ExpectedResetDurationSeconds != 4.5 || taskSet.ExpectedTeardownDurationSeconds != 5.5 {
		t.Errorf("EvalSet durations = (setup=%v, reset=%v, teardown=%v), want (34, 4.5, 5.5)",
			taskSet.ExpectedSetupDurationSeconds, taskSet.ExpectedResetDurationSeconds, taskSet.ExpectedTeardownDurationSeconds)
	}
	if taskSet.SetupAttempts != 5 || math.Abs(taskSet.SetupFailureRate-0.2) > 1e-9 || taskSet.ObservationCount != 3 {
		t.Errorf("EvalSet summary = %+v, want attempts=5 rate=0.2 observations=3", taskSet)
	}
}

func TestEstimateHistory_EdgeCases(t *testing.T) {
	baseTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	repoURL := "https://github.com/org/suite"
	repository := forge.RepoRef{Host: "github.com", Owner: "org", Name: "suite"}

	// Discovery-only Run (empty Spec.Model) is newer than model runs and must be skipped.
	discoveryRun := makeHistoryRun("base-discovery", repoURL, "main", "", baseTime.Add(5*time.Hour), v1alpha1.RunPhaseCompleted, nil, nil)
	// PR Run must be excluded even when Branch filter is empty.
	prRun := makeHistoryRun("pr-7", repoURL, "", "model-v2", baseTime.Add(4*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-pr", "", v1alpha1.EvalPhaseCompleted, baseTime, 10*time.Second, 1, 0)}, nil)
	prRun.Labels[consumer.LabelPR] = "7"

	// Older run has task-moved in "old-set" and negative/missing EvalSet timings.
	oldRun := makeHistoryRun("base-1", repoURL, "main", "model-v2", baseTime, v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			timedTask("task-moved", "old-set", v1alpha1.EvalPhaseCompleted, baseTime, 20*time.Second, 1, 1),
		},
		[]v1alpha1.EvalSetPoolStatus{
			{Name: "missing-timing"},
			{
				Name: "negative-timing",
				Timing: &v1alpha1.EvalSetTimingSummary{
					Setup: &v1alpha1.EvalSetStepTiming{CompletedCount: -1, TotalDurationMilliseconds: 1000},
					Reset: &v1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: -500},
				},
			},
		},
	)

	// Newer run moves task-moved to standalone (""), has an errored 1-sample sandbox task,
	// an 8-sample task with 1 sandbox retry, and a task with nil FinishedAt whose AnnotationCommitTime differs from CreationTimestamp.
	commitTime := baseTime.Add(2 * time.Hour)
	erroredSandboxTask := timedTask("task-errored-sample", "", v1alpha1.EvalPhaseCompleted, commitTime, 15*time.Second, 1, 0)
	erroredSandboxTask.ErrorSamples = 1
	retriedEightSampleTask := timedTask("task-retried-8", "", v1alpha1.EvalPhaseCompleted, commitTime, 40*time.Second, 8, 8)
	retriedEightSampleTask.FailureAttempts = 1
	noFinishedAtTask := v1alpha1.EvalStatus{
		ID:        "task-commit-time",
		Phase:     v1alpha1.EvalPhaseCompleted,
		Samples:   1,
		Successes: 1,
	}
	newRun := makeHistoryRun("base-2", repoURL, "main", "model-v2", commitTime, v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{
			timedTask("task-moved", "", v1alpha1.EvalPhaseCompleted, commitTime, 25*time.Second, 1, 1),
			erroredSandboxTask,
			retriedEightSampleTask,
			noFinishedAtTask,
		},
		nil,
	)
	newRun.CreationTimestamp = metav1.NewTime(commitTime.Add(30 * time.Minute))

	estimate := EstimateHistory([]*v1alpha1.Run{discoveryRun, prRun, oldRun, newRun}, HistoryEstimateOptions{
		Repository: repository,
	})

	if estimate.Model != "model-v2" || estimate.RunCount != 2 {
		t.Fatalf("got model=%q runCount=%d, want model-v2 and 2 (discovery and PR runs skipped)", estimate.Model, estimate.RunCount)
	}
	if taskMoved := estimate.Eval("task-moved"); taskMoved.EvalSet != "" {
		t.Errorf("task-moved EvalSet = %q, want empty (must not resurrect stale TaskSet)", taskMoved.EvalSet)
	}
	taskErrored := estimate.Eval("task-errored-sample")
	if taskErrored.Samples != 0 || taskErrored.Failures != 0 || taskErrored.FailureLikelihood != 0.5 || taskErrored.InfrastructureErrorRate != 1.0 {
		t.Errorf("errored 1-sample task should not count as eval failure: %+v", taskErrored)
	}
	taskRetried := estimate.Eval("task-retried-8")
	if taskRetried.Samples != 8 || taskRetried.Failures != 0 || math.Abs(taskRetried.InfrastructureErrorRate-0.5) > 1e-9 {
		t.Errorf("1 retry on 8-sample task should yield attempt-level error rate 0.5, got %+v", taskRetried)
	}
	taskCommitTime := estimate.Eval("task-commit-time")
	if taskCommitTime.LastObservedAt == nil || !taskCommitTime.LastObservedAt.Equal(commitTime) {
		t.Errorf("task with nil FinishedAt LastObservedAt = %v, want AnnotationCommitTime %v", taskCommitTime.LastObservedAt, commitTime)
	}
	if len(estimate.EvalSets) != 0 {
		t.Errorf("missing and negative EvalSet timings should be ignored, got %+v", estimate.EvalSets)
	}
}

func TestEstimateHistory_HostAwareLabelFallbackAndWindow(t *testing.T) {
	baseTime := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	githubLabeledRun := makeHistoryRun("base-gh", "", "main", "model-v1", baseTime, v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, baseTime, 10*time.Second, 1, 1)}, nil)
	githubLabeledRun.Labels[consumer.LabelTargetRepo] = "org_suite"

	selfHostedRun := makeHistoryRun("base-self", "", "main", "model-v1", baseTime.Add(time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-b", "", v1alpha1.EvalPhaseCompleted, baseTime, 20*time.Second, 1, 1)}, nil)
	selfHostedRun.Labels[consumer.LabelTargetRepo] = "git.example.com_suite"

	gitlabEstimate := EstimateHistory([]*v1alpha1.Run{githubLabeledRun}, HistoryEstimateOptions{
		Repository: forge.RepoRef{Host: "gitlab.com", Owner: "org", Name: "suite"},
		Branch:     "main",
	})
	if gitlabEstimate.RunCount != 0 {
		t.Errorf("gitlab.com/org/suite must not match github.com org_suite label, got RunCount=%d", gitlabEstimate.RunCount)
	}

	selfHostedEstimate := EstimateHistory([]*v1alpha1.Run{githubLabeledRun, selfHostedRun}, HistoryEstimateOptions{
		Repository: forge.RepoRef{Host: "git.example.com", Owner: "-", Name: "suite"},
		Branch:     "main",
	})
	if selfHostedEstimate.RunCount != 1 || selfHostedEstimate.Eval("task-b").ObservationCount != 1 {
		t.Errorf("single-segment host/repo label should match git.example.com/-/suite, got %+v", selfHostedEstimate)
	}

	// MaxRuns=1 keeps only the newest Run for the resolved model.
	v2Run1 := makeHistoryRun("base-2", "https://github.com/org/suite", "main", "model-v2", baseTime.Add(time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, baseTime.Add(time.Hour), 50*time.Second, 1, 0)}, nil)
	v2Run2 := makeHistoryRun("base-3", "https://github.com/org/suite", "main", "model-v2", baseTime.Add(2*time.Hour), v1alpha1.RunPhaseCompleted,
		[]v1alpha1.EvalStatus{timedTask("task-a", "", v1alpha1.EvalPhaseCompleted, baseTime.Add(2*time.Hour), 60*time.Second, 1, 1)}, nil)
	windowEstimate := EstimateHistory([]*v1alpha1.Run{githubLabeledRun, v2Run1, v2Run2}, HistoryEstimateOptions{
		Repository: forge.RepoRef{Host: "github.com", Owner: "org", Name: "suite"},
		Branch:     "main",
		MaxRuns:    1,
	})
	if windowEstimate.Model != "model-v2" || windowEstimate.RunCount != 1 || windowEstimate.Eval("task-a").ExpectedDurationSeconds != 60 {
		t.Errorf("expected MaxRuns=1 to keep only newest model-v2 run, got %+v", windowEstimate)
	}
}
