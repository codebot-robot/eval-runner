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

package ui

import (
	"bytes"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"
)

func sampleSubsetEstimateStatus() *v1alpha1.SuiteEstimateStatus {
	return &v1alpha1.SuiteEstimateStatus{
		Score: 0.910,
		ScoreCI: v1alpha1.ConfidenceInterval{
			Lower:      0.764,
			Upper:      0.937,
			Confidence: 0.95,
			Method:     "stratified-difference",
		},
		BaselineScore: ptr.To(0.886),
		Delta:         ptr.To(0.024),
		DeltaCI: &v1alpha1.DeltaConfidenceInterval{
			Lower: -0.018,
			Upper: 0.061,
		},
		DeltaMethod:           "stratified-paired",
		EvaluatedEvals:        48,
		TotalEvals:            433,
		IsSubset:              true,
		HasFullStrataCoverage: true,
		UsedBaselineHistory:   true,
		Strata: []v1alpha1.SuiteStratumStatus{
			{Name: "failing", TotalEvals: 25, EvaluatedEvals: 16, Weight: 25.0 / 433.0, CandidateScore: ptr.To(0.40), Delta: ptr.To(0.15)},
			{Name: "uncertain", TotalEvals: 35, EvaluatedEvals: 22, Weight: 35.0 / 433.0, CandidateScore: ptr.To(0.75), Delta: ptr.To(0.05)},
			{Name: "passing", TotalEvals: 373, EvaluatedEvals: 10, Weight: 373.0 / 433.0, CandidateScore: ptr.To(1.00), Delta: ptr.To(0.00)},
		},
	}
}

func TestSuiteEstimateView_RunAndComparisonTemplates(t *testing.T) {
	est := sampleSubsetEstimateStatus()
	viewModel := NewSuiteEstimateView(est)
	if viewModel == nil {
		t.Fatalf("expected non-nil SuiteEstimateView")
	}
	if viewModel.CoverageText != "48 / 433 evals evaluated" {
		t.Errorf("CoverageText = %q, want %q", viewModel.CoverageText, "48 / 433 evals evaluated")
	}
	if viewModel.Score != "91.0%" || viewModel.ScoreCI != "[76.4%, 93.7%]" {
		t.Errorf("unexpected score formatting: %s %s", viewModel.Score, viewModel.ScoreCI)
	}

	// Verify Run detail template renders modeled full-suite banner clearly.
	runView := RunDetailView{
		Name:          "cand-subset",
		Namespace:     "default",
		Phase:         v1alpha1.RunPhaseCompleted,
		PhaseChip:     "good",
		EvalsSummary:  "48/48",
		SuiteEstimate: viewModel,
	}
	var runBuf bytes.Buffer
	if err := tmplRunDetail.Execute(&runBuf, runView); err != nil {
		t.Fatalf("tmplRunDetail.Execute: %v", err)
	}
	runHTML := runBuf.String()
	for _, want := range []string{
		"Estimated full-suite score",
		"modeled from subset",
		"48 / 433 evals evaluated",
		"91.0%",
		"[76.4%, 93.7%]",
		"failing: 16/25",
		"passing: 10/373",
	} {
		if !strings.Contains(runHTML, want) {
			t.Errorf("run detail HTML missing %q", want)
		}
	}

	// Verify Comparison detail template renders modeled full-suite banner clearly.
	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{Name: "comp-subset", Namespace: "default"},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:  v1alpha1.ComparisonRunRef{Run: "base-full"},
			Candidate: v1alpha1.ComparisonRunRef{Run: "cand-subset"},
		},
		Status: v1alpha1.ComparisonStatus{
			Phase:         v1alpha1.ComparisonPhaseCompleted,
			Verdict:       v1alpha1.ComparisonVerdictImproved,
			SuiteEstimate: est,
		},
	}
	compView := NewComparisonDetailView(comp, nil, nil, RepoRef{}, "")
	var compBuf bytes.Buffer
	if err := tmplComparisonDetail.Execute(&compBuf, compView); err != nil {
		t.Fatalf("tmplComparisonDetail.Execute: %v", err)
	}
	compHTML := compBuf.String()
	for _, want := range []string{
		"Estimated full-suite score",
		"modeled from subset",
		"48 / 433 evals evaluated",
		"91.0%",
		"[76.4%, 93.7%]",
		"88.6%",
		"2.4 pp",
	} {
		if !strings.Contains(compHTML, want) {
			t.Errorf("comparison detail HTML missing %q", want)
		}
	}

	// Non-subset estimate should return nil so full-suite views are unaffected.
	fullEst := est.DeepCopy()
	fullEst.IsSubset = false
	fullEst.EvaluatedEvals = fullEst.TotalEvals
	if NewSuiteEstimateView(fullEst) != nil {
		t.Errorf("expected nil SuiteEstimateView when IsSubset=false")
	}
}
