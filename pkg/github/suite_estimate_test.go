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

package github

import (
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	k8sptr "k8s.io/utils/ptr"
)

func TestRenderPRCommentAndCheckRun_IncludesModeledSuiteEstimate(t *testing.T) {
	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "comp-subset", Namespace: "default"},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:  v1alpha1.ComparisonRunRef{Run: "base-full"},
			Candidate: v1alpha1.ComparisonRunRef{Run: "cand-subset"},
		},
		Status: v1alpha1.ComparisonStatus{
			Phase:        v1alpha1.ComparisonPhaseCompleted,
			Verdict:      v1alpha1.ComparisonVerdictImproved,
			PImprovement: k8sptr.To(0.92),
			SuiteEstimate: &v1alpha1.SuiteEstimateStatus{
				Score: 0.910,
				ScoreCI: v1alpha1.ConfidenceInterval{
					Lower:      0.764,
					Upper:      0.937,
					Confidence: 0.95,
					Method:     "stratified-difference",
				},
				Delta: k8sptr.To(0.024),
				DeltaCI: &v1alpha1.DeltaConfidenceInterval{
					Lower: -0.018,
					Upper: 0.061,
				},
				EvaluatedEvals:        48,
				TotalEvals:            433,
				IsSubset:              true,
				HasFullStrataCoverage: true,
			},
			Evals: []v1alpha1.ComparisonEvalStatus{
				{
					ID:            "failing/eval-01",
					BaseRate:      k8sptr.To(0.20),
					CandidateRate: k8sptr.To(0.60),
					Delta:         k8sptr.To(0.40),
					DeltaCI:       &v1alpha1.DeltaConfidenceInterval{Lower: 0.10, Upper: 0.70},
					Label:         v1alpha1.ComparisonEvalLabelImproved,
					Pairs:         10,
				},
			},
		},
	}

	comment := RenderComparisonMarkdown(comp, nil, nil, "https://evals.example.com")
	checkText := RenderCheckRunText(comp, nil, nil, "https://evals.example.com")

	for name, body := range map[string]string{"PR comment": comment, "Check run": checkText} {
		for _, want := range []string{
			"Estimated full-suite score:",
			"**91.0%**",
			"`[76.4%, 93.7%]`",
			"**+2.4 pp**",
			"**48 / 433 evals evaluated**",
			"modeled from stratified subset",
		} {
			if !strings.Contains(body, want) {
				t.Errorf("%s missing %q:\n%s", name, want, body)
			}
		}
	}
}
