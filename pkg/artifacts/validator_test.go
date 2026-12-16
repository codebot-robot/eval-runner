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

package artifacts

import (
	"fmt"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func TestValidateSafeComponent(t *testing.T) {
	valid := []string{
		"abc1234",
		"my-comp-1",
		"result.json",
		"eval_runner",
		"v1.0.0",
	}
	for _, v := range valid {
		if err := ValidateSafeComponent("test", v); err != nil {
			t.Errorf("Expected valid for %q, got error: %v", v, err)
		}
	}

	invalid := []struct {
		val string
		msg string
	}{
		{"", "must not be empty"},
		{"   ", "must not be empty"},
		{"a/b", "invalid characters"},
		{"a\\b", "invalid characters"},
		{"..", "invalid characters"},
		{"a..b", "invalid characters"},
		{"foo\x00bar", "invalid characters"},
		{"foo\nbar", "invalid control characters"},
		{"foo\tbar", "invalid control characters"},
		{"foo\rbar", "invalid control characters"},
	}
	for _, tc := range invalid {
		err := ValidateSafeComponent("test", tc.val)
		if err == nil {
			t.Errorf("Expected error for %q, got nil", tc.val)
		} else if !strings.Contains(err.Error(), tc.msg) {
			t.Errorf("Expected error containing %q for %q, got: %v", tc.msg, tc.val, err)
		}
	}
}

func TestValidateEvalID(t *testing.T) {
	valid := []string{
		"task-1",
		"docs/readme_comprehension",
		"a/b/c/d",
		"benchmark_2026",
	}
	for _, v := range valid {
		if err := ValidateEvalID(v); err != nil {
			t.Errorf("Expected valid for %q, got error: %v", v, err)
		}
	}

	invalid := []string{
		"",
		"   ",
		"/leading",
		"trailing/",
		"docs//readme",
		"docs/./readme",
		"docs/../readme",
		"docs\\readme",
		"docs/\x00/readme",
		"docs/\n/readme",
	}
	for _, v := range invalid {
		if err := ValidateEvalID(v); err == nil {
			t.Errorf("Expected error for %q, got nil", v)
		}
	}
}

func TestValidateRelativeKey(t *testing.T) {
	for _, valid := range []string{
		"runs/abc123/manifest.json",
		"comparisons/comp-1.json",
		"model-cache/gemini/deadbeef.json",
		"prebuilds/gke-labs-kube-agents/kind-images/0123456789abcdef/done.json",
	} {
		if err := ValidateRelativeKey(valid); err != nil {
			t.Errorf("ValidateRelativeKey(%q) unexpected error: %v", valid, err)
		}
	}
	for _, invalid := range []string{"", "other/file.json", "/model-cache/a.json", "model-cache/", "model-cache/../escape.json", "model-cache/a//b.json", "prebuilds/", "prebuilds/../escape.json"} {
		if err := ValidateRelativeKey(invalid); err == nil {
			t.Errorf("ValidateRelativeKey(%q) = nil, want error", invalid)
		}
	}
}

func TestValidateRelativePrefix(t *testing.T) {
	for _, valid := range []string{"runs/", "runs", "runs/abc123/", "runs/abc123", "comparisons/", "comparisons/comp-", "model-cache/", "prebuilds/", "prebuilds/repo/"} {
		if err := ValidateRelativePrefix(valid); err != nil {
			t.Errorf("ValidateRelativePrefix(%q) unexpected error: %v", valid, err)
		}
	}
	for _, invalid := range []string{"", " ", "/", "/runs/", "runs//", "runs//abc", "runs/./abc", "runs/../etc", "../runs", "other/"} {
		if err := ValidateRelativePrefix(invalid); err == nil {
			t.Errorf("ValidateRelativePrefix(%q) = nil, want error", invalid)
		}
	}
}

func TestValidateArtifact_Valid(t *testing.T) {
	meta := RunMetadata{
		Commit: "1234567890ab",
		EvalID: "docs/readme_comprehension",
	}
	if err := ValidateArtifact(meta, "log.json"); err != nil {
		t.Fatalf("Expected valid artifact to pass validation, got: %v", err)
	}
}

func TestValidateEvalSummary(t *testing.T) {
	rate := 0.8
	score := 1.0
	sd := 0.15
	valid := EvalSummary{
		SchemaVersion:     1,
		EvalID:            "docs/readme_comprehension",
		Model:             "gemini-2.5-flash",
		Commit:            "1234567890ab",
		RunName:           "run-1",
		RunNamespace:      "eval-runner",
		ControllerVersion: "v1.0.0",
		Scorer:            "choice",
		SampleCount:       1,
		SuccessRate:       &rate,
		SuccessRateCI: &v1alpha1.ConfidenceInterval{
			Lower:      0.6,
			Upper:      0.9,
			Confidence: 0.95,
			Method:     "wilson",
		},
		SuccessRateSD: &sd,
		Samples: []EvalSampleSummary{
			{
				ID:    "s1",
				Score: &score,
			},
		},
	}

	if err := ValidateEvalSummary(valid); err != nil {
		t.Fatalf("Expected valid EvalSummary to pass, got: %v", err)
	}

	// Unsupported schema version
	invalidSchema := valid
	invalidSchema.SchemaVersion = 2
	if err := ValidateEvalSummary(invalidSchema); err == nil {
		t.Errorf("Expected error for schemaVersion=2, got nil")
	}

	// Invalid EvalID
	invalidEvalID := valid
	invalidEvalID.EvalID = "/invalid"
	if err := ValidateEvalSummary(invalidEvalID); err == nil {
		t.Errorf("Expected error for invalid EvalID, got nil")
	}

	// Invalid commit
	invalidCommit := valid
	invalidCommit.Commit = "../escape"
	if err := ValidateEvalSummary(invalidCommit); err == nil {
		t.Errorf("Expected error for invalid commit, got nil")
	}

	// Invalid runName
	invalidRunName := valid
	invalidRunName.RunName = "foo/bar"
	if err := ValidateEvalSummary(invalidRunName); err == nil {
		t.Errorf("Expected error for invalid runName, got nil")
	}

	// Invalid runNamespace
	invalidRunNamespace := valid
	invalidRunNamespace.RunNamespace = "foo\x00bar"
	if err := ValidateEvalSummary(invalidRunNamespace); err == nil {
		t.Errorf("Expected error for invalid runNamespace, got nil")
	}

	// Invalid successRate (< 0 or > 1)
	invalidRate := valid
	badRate := 1.5
	invalidRate.SuccessRate = &badRate
	if err := ValidateEvalSummary(invalidRate); err == nil {
		t.Errorf("Expected error for successRate=1.5, got nil")
	}

	// Invalid confidence interval (lower > upper)
	invalidCI := valid
	invalidCI.SuccessRateCI = &v1alpha1.ConfidenceInterval{
		Lower:      0.9,
		Upper:      0.5,
		Confidence: 0.95,
		Method:     "wilson",
	}
	if err := ValidateEvalSummary(invalidCI); err == nil {
		t.Errorf("Expected error for lower > upper in CI, got nil")
	}

	// Empty CI method
	emptyMethodCI := valid
	emptyMethodCI.SuccessRateCI = &v1alpha1.ConfidenceInterval{
		Lower:      0.5,
		Upper:      0.9,
		Confidence: 0.95,
		Method:     "",
	}
	if err := ValidateEvalSummary(emptyMethodCI); err == nil {
		t.Errorf("Expected error for empty CI method, got nil")
	}

	// Invalid successRateSD (< 0)
	invalidSD := valid
	badSD := -0.1
	invalidSD.SuccessRateSD = &badSD
	if err := ValidateEvalSummary(invalidSD); err == nil {
		t.Errorf("Expected error for negative successRateSD, got nil")
	}

	// Samples count exceeds MaxSummarySamples
	oversizedSamples := valid
	oversizedList := make([]EvalSampleSummary, MaxSummarySamples+1)
	for i := range oversizedList {
		oversizedList[i] = EvalSampleSummary{ID: fmt.Sprintf("sample-%d", i+1)}
	}
	oversizedSamples.Samples = oversizedList
	if err := ValidateEvalSummary(oversizedSamples); err == nil {
		t.Errorf("Expected error for samples exceeding MaxSummarySamples, got nil")
	}

	// Sample with empty ID
	emptySampleID := valid
	emptySampleID.Samples = []EvalSampleSummary{{ID: "   "}}
	if err := ValidateEvalSummary(emptySampleID); err == nil {
		t.Errorf("Expected error for sample with empty ID, got nil")
	}

	// Sample with invalid score
	badSampleScore := valid
	badScoreVal := 2.5
	badSampleScore.Samples = []EvalSampleSummary{{ID: "s1", Score: &badScoreVal}}
	if err := ValidateEvalSummary(badSampleScore); err == nil {
		t.Errorf("Expected error for sample with score=2.5, got nil")
	}

	// Negative SampleCount
	negativeCount := valid
	negativeCount.SampleCount = -5
	if err := ValidateEvalSummary(negativeCount); err == nil {
		t.Errorf("Expected error for negative sampleCount, got nil")
	}
}

func TestValidateArtifact_RunName(t *testing.T) {
	for _, runName := range []string{"", "head-abcdef1-gemini-4-neon"} {
		err := ValidateArtifact(RunMetadata{
			Commit:  "abcdef123456",
			RunName: runName,
			EvalID:  "docs/readme_comprehension",
		}, "results.json")
		if err != nil {
			t.Errorf("ValidateArtifact(runName=%q) unexpected error: %v", runName, err)
		}
	}
}
