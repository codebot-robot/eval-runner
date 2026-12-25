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

package v1alpha1_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

var (
	_ client.Object  = (*apiv1alpha1.Run)(nil)
	_ runtime.Object = (*apiv1alpha1.RunList)(nil)
)

func pointerTo[T any](value T) *T {
	return &value
}

func sampleRunForParityTest() *apiv1alpha1.Run {
	started := metav1.NewTime(time.Date(2026, 12, 15, 10, 0, 0, 0, time.UTC))
	finished := metav1.NewTime(started.Add(2 * time.Minute))
	deadline := metav1.NewTime(started.Add(30 * time.Minute))

	return &apiv1alpha1.Run{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "evalrunner.gke-labs.dev/v1alpha1",
			Kind:       "Run",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "run-parity-1",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-run-1"),
			ResourceVersion:   "17",
			Generation:        2,
			CreationTimestamp: started,
			Labels:            map[string]string{"evalrunner.gke-labs.dev/cohort": "default"},
			Finalizers:        []string{apiv1alpha1.FinalizerDiscoverySandbox},
		},
		Spec: apiv1alpha1.RunSpec{
			Repo: apiv1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "abcdef1234567890",
			},
			Model:  "google/gemini-2.5-flash",
			Evals:  []string{"docs/readme_comprehension", "terminal-bench/regex-log"},
			Cohort: "default",
			EvalSubset: &apiv1alpha1.EvalSubsetSpec{
				MaxEvals:           pointerTo(10),
				MinPassingFraction: pointerTo(0.25),
				Seed:               pointerTo(int64(42)),
			},
			SampleRange: &apiv1alpha1.SampleRange{Start: 1, End: 8},
		},
		Status: sampleRunStatusForParityTest(started, finished, deadline),
	}
}

func sampleRunStatusForParityTest(started, finished, deadline metav1.Time) apiv1alpha1.RunStatus {
	return apiv1alpha1.RunStatus{
		Phase:   apiv1alpha1.RunPhaseRunning,
		Message: "executing evals",
		Conditions: []metav1.Condition{{
			Type:               apiv1alpha1.ConditionTypeDiscovered,
			Status:             metav1.ConditionTrue,
			ObservedGeneration: 2,
			LastTransitionTime: started,
			Reason:             "ManifestDiscovered",
			Message:            "discovered 2 evals",
		}},
		Discovery: &apiv1alpha1.RunDiscoveryStatus{
			ManifestPath:      "gs://bucket/runs/abcdef1/manifest.json",
			ManifestHash:      "sha256:1234",
			EvalCount:         4,
			EligibleEvalCount: 2,
			EvalIDs:           []string{"docs/readme_comprehension", "terminal-bench/regex-log"},
			PrebuildInputHashes: map[string]string{
				"base-image": "sha256:abcdef0123456789",
			},
		},
		DiscoveryDeadline: &deadline,
		ExecutionDeadline: &deadline,
		Prebuilds: []apiv1alpha1.PrebuildStatus{{
			Name:                     "base-image",
			Phase:                    apiv1alpha1.PrebuildPhaseCompleted,
			StartedAt:                &started,
			FinishedAt:               &finished,
			Message:                  "cached",
			ExecutionID:              "prebuild-exec-1",
			ServicePortalBoundPodUID: "pod-uid-prebuild",
		}},
		EvalSetPools: sampleEvalSetPoolsForParityTest(started),
		Evals:        sampleEvalStatusesForParityTest(started, finished),
		Artifacts:    "gs://bucket/runs/abcdef1/",
		Summary:      sampleRunSummaryForParityTest(),
		CostUSD:      pointerTo(0.125),
		GitHubCheckRun: &apiv1alpha1.RunGitHubCheckRunStatus{
			ID:             987654321,
			LastPostedHash: "hash-abc",
			PermanentError: false,
			Message:        "posted",
		},
	}
}

func sampleEvalSetPoolsForParityTest(started metav1.Time) []apiv1alpha1.EvalSetPoolStatus {
	return []apiv1alpha1.EvalSetPoolStatus{{
		Name:                     "warm-pool",
		NextSandboxSequence:      2,
		ConsecutiveSetupFailures: 1,
		LastSetupFailureMessage:  "transient timeout",
		Timing: &apiv1alpha1.EvalSetTimingSummary{
			Setup:    &apiv1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 1500, MinDurationMilliseconds: 1500, MaxDurationMilliseconds: 1500},
			Reset:    &apiv1alpha1.EvalSetStepTiming{CompletedCount: 2, FailedCount: 1, TotalDurationMilliseconds: 400, MinDurationMilliseconds: 100, MaxDurationMilliseconds: 200},
			Teardown: &apiv1alpha1.EvalSetStepTiming{CompletedCount: 1, TotalDurationMilliseconds: 300, MinDurationMilliseconds: 300, MaxDurationMilliseconds: 300},
		},
		Sandboxes: []apiv1alpha1.EvalSetSandboxStatus{{
			SandboxID:                "1",
			SandboxName:              "run-parity-1-warm-1",
			State:                    apiv1alpha1.EvalSetSandboxStateBusy,
			CreatedAt:                &started,
			CurrentEvalID:            "terminal-bench/regex-log",
			ExecutionID:              "exec-warm-1",
			StepStartedAt:            &started,
			ResetCount:               2,
			LastErrorMessage:         "none",
			ServicePortalBoundPodUID: "pod-uid-1",
			GCPProject:               "proj-1",
			GCPProjectNumber:         "415104041262",
			GKECluster:               "projects/p/locations/l/clusters/c1",
			GKEClusterEndpoint:       "https://c1.gke.local",
		}},
	}}
}

func sampleEvalStatusesForParityTest(started, finished metav1.Time) []apiv1alpha1.EvalStatus {
	return []apiv1alpha1.EvalStatus{
		{
			ID:              "docs/readme_comprehension",
			Phase:           apiv1alpha1.EvalPhaseCompleted,
			StartedAt:       &started,
			FinishedAt:      &finished,
			Samples:         8,
			Successes:       7,
			MeanScore:       pointerTo(0.875),
			SuccessRate:     pointerTo(0.875),
			SuccessRateCI:   &apiv1alpha1.ConfidenceInterval{Lower: 0.52, Upper: 0.98, Confidence: 0.95, Method: "wilson"},
			SuccessRateSD:   pointerTo(0.35),
			Message:         "completed",
			ErrorSamples:    1,
			ErrorSummary:    "rate limit",
			LogPath:         "gs://bucket/runs/abcdef1/eval.eval",
			LogHash:         "sha256:abcd",
			SampleRange:     &apiv1alpha1.SampleRange{Start: 1, End: 8},
			Tokens:          &apiv1alpha1.EvalTokens{Input: 1000, Output: 250, Total: 1250, Reasoning: 100, CacheRead: 300, CacheWrite: 50},
			Latency:         &apiv1alpha1.EvalLatency{P50: 1.25, P95: 3.75},
			CostUSD:         pointerTo(0.05),
			CostSource:      apiv1alpha1.CostSourceConfigMap,
			PossibleSamples: 32,
			SamplesDone:     8,
			SamplesPlanned:  8,
			LastProgressAt:  &finished,
			Cohort:          "default",
			EvalSet:         "warm-pool",
			TimeoutSeconds:  600,
			Resources: &apiv1alpha1.EvalResources{
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
			Restarts:                 1,
			FailureAttempts:          1,
			RestartReason:            "pod evicted",
			ExecutionID:              "exec-eval-1",
			StepStartedAt:            &started,
			SessionName:              "session-eval-1",
			ServicePortalBoundPodUID: "pod-uid-eval",
			GCPProject:               "proj-1",
			GCPProjectNumber:         "415104041262",
			ExpectedFail:             true,
			GKECluster:               "projects/proj-1/locations/us-central1/clusters/c1",
			GKEClusterEndpoint:       "https://c1.gke.local",
			Artifacts: []apiv1alpha1.EvalArtifact{{
				Name:      "litellm.log",
				Path:      "gs://bucket/runs/abcdef1/litellm.log",
				SizeBytes: 2048,
			}},
		},
		{
			ID:         "terminal-bench/regex-log",
			Phase:      apiv1alpha1.EvalPhasePending,
			Samples:    0,
			Successes:  0,
			CostSource: apiv1alpha1.CostSourceDefault,
		},
	}
}

func sampleRunSummaryForParityTest() *apiv1alpha1.RunSummary {
	return &apiv1alpha1.RunSummary{
		Evals:            "1/2",
		EvalsCompleted:   1,
		EvalsFailed:      0,
		EvalsTotal:       2,
		TotalSamples:     8,
		MeanSuccessRate:  pointerTo(0.875),
		SuccessRateRange: &apiv1alpha1.ScoreRange{Min: 0.875, Max: 0.875},
		Rates:            "docs/readme_comprehension=87.5%",
		SuiteEstimate: &apiv1alpha1.SuiteEstimateStatus{
			Score:                 0.82,
			ScoreCI:               apiv1alpha1.ConfidenceInterval{Lower: 0.70, Upper: 0.91, Confidence: 0.95, Method: "stratified"},
			BaselineScore:         pointerTo(0.80),
			Delta:                 pointerTo(0.02),
			DeltaCI:               &apiv1alpha1.DeltaConfidenceInterval{Lower: -0.04, Upper: 0.08},
			DeltaMethod:           "stratified-paired",
			EvaluatedEvals:        2,
			TotalEvals:            4,
			IsSubset:              true,
			HasFullStrataCoverage: true,
			UsedBaselineHistory:   true,
			Strata: []apiv1alpha1.SuiteStratumStatus{{
				Name:           "passing",
				TotalEvals:     4,
				EvaluatedEvals: 2,
				Weight:         1.0,
				CandidateScore: pointerTo(0.82),
				BaselineScore:  pointerTo(0.80),
				Delta:          pointerTo(0.02),
			}},
		},
	}
}

func assertProtoJSONWireParity[P proto.Message](t *testing.T, apiObject any, newProto func() P) []byte {
	t.Helper()

	apiJSON, err := json.Marshal(apiObject)
	if err != nil {
		t.Fatalf("json.Marshal(%T): %v", apiObject, err)
	}

	protoObject := newProto()
	if err := json.Unmarshal(apiJSON, protoObject); err != nil {
		t.Fatalf("json.Unmarshal into %T: %v", protoObject, err)
	}

	wireBytes, err := proto.Marshal(protoObject)
	if err != nil {
		t.Fatalf("proto.Marshal(%T): %v", protoObject, err)
	}

	reloadedProto := newProto()
	if err := proto.Unmarshal(wireBytes, reloadedProto); err != nil {
		t.Fatalf("proto.Unmarshal(%T): %v", reloadedProto, err)
	}

	protoJSON, err := json.Marshal(reloadedProto)
	if err != nil {
		t.Fatalf("json.Marshal(%T): %v", reloadedProto, err)
	}

	var wantMap, gotMap map[string]any
	if err := json.Unmarshal(apiJSON, &wantMap); err != nil {
		t.Fatalf("json.Unmarshal apiJSON map: %v", err)
	}
	if err := json.Unmarshal(protoJSON, &gotMap); err != nil {
		t.Fatalf("json.Unmarshal protoJSON map: %v", err)
	}
	if diff := cmp.Diff(wantMap, gotMap); diff != "" {
		t.Fatalf("%T JSON wire mismatch (-api +proto):\n%s", apiObject, diff)
	}
	return protoJSON
}

func TestRunProtoJSONRoundTripParity(t *testing.T) {
	original := sampleRunForParityTest()
	protoJSON := assertProtoJSONWireParity(t, original, func() *protov1alpha1.Run { return &protov1alpha1.Run{} })

	var roundTripped apiv1alpha1.Run
	if err := json.Unmarshal(protoJSON, &roundTripped); err != nil {
		t.Fatalf("json.Unmarshal protoJSON into apiv1alpha1.Run: %v", err)
	}

	quantityComparer := cmp.Comparer(func(left, right resource.Quantity) bool {
		return left.Cmp(right) == 0 && left.String() == right.String()
	})
	if diff := cmp.Diff(original, &roundTripped, quantityComparer); diff != "" {
		t.Fatalf("Run round-trip struct mismatch (-want +got):\n%s", diff)
	}
}

func TestRunListProtoJSONRoundTripParity(t *testing.T) {
	original := &apiv1alpha1.RunList{
		TypeMeta: metav1.TypeMeta{
			APIVersion: "evalrunner.gke-labs.dev/v1alpha1",
			Kind:       "RunList",
		},
		ListMeta: metav1.ListMeta{ResourceVersion: "99"},
		Items: []apiv1alpha1.Run{
			*sampleRunForParityTest(),
			{
				TypeMeta: metav1.TypeMeta{
					APIVersion: "evalrunner.gke-labs.dev/v1alpha1",
					Kind:       "Run",
				},
				ObjectMeta: metav1.ObjectMeta{Name: "run-limit-only", Namespace: "eval-runner"},
				Spec: apiv1alpha1.RunSpec{
					Repo:  apiv1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: "1234567"},
					Limit: pointerTo(4),
				},
			},
		},
	}

	assertProtoJSONWireParity(t, original, func() *protov1alpha1.RunList { return &protov1alpha1.RunList{} })
}
