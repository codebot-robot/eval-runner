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
	"encoding/json"
	"math"
	"strings"
	"testing"
)

func TestParseHarborRewardText(t *testing.T) {
	testCases := []struct {
		name      string
		input     string
		wantScore float64
		wantErr   string
	}{
		{
			name:      "binary pass",
			input:     "1\n",
			wantScore: 1.0,
		},
		{
			name:      "binary fail",
			input:     "0",
			wantScore: 0.0,
		},
		{
			name:      "continuous score with whitespace",
			input:     "  0.75 \r\n",
			wantScore: 0.75,
		},
		{
			name:      "float one",
			input:     "1.0",
			wantScore: 1.0,
		},
		{
			name:    "empty",
			input:   "  \n\t ",
			wantErr: "empty reward.txt",
		},
		{
			name:    "non-numeric",
			input:   "not-a-number",
			wantErr: "invalid numeric reward",
		},
		{
			name:    "NaN rejected",
			input:   "NaN",
			wantErr: "invalid numeric reward",
		},
		{
			name:    "Inf rejected",
			input:   "Inf",
			wantErr: "invalid numeric reward",
		},
		{
			name:    "negative out of range",
			input:   "-0.1",
			wantErr: "out of range [0, 1]",
		},
		{
			name:    "above one out of range",
			input:   "1.5",
			wantErr: "out of range [0, 1]",
		},
		{
			name:    "multiple lines rejected",
			input:   "1\n0\n",
			wantErr: "invalid numeric reward",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			reward, err := ParseHarborRewardText([]byte(testCase.input))
			if testCase.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil (reward=%+v)", testCase.wantErr, reward)
				}
				if !strings.Contains(err.Error(), testCase.wantErr) {
					t.Errorf("error = %q, want substring %q", err.Error(), testCase.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if reward.PrimaryScorer != DefaultHarborScorer {
				t.Errorf("PrimaryScorer = %q, want %q", reward.PrimaryScorer, DefaultHarborScorer)
			}
			if math.Abs(reward.Score-testCase.wantScore) > 1e-9 {
				t.Errorf("Score = %v, want %v", reward.Score, testCase.wantScore)
			}
		})
	}
}

func TestParseHarborRewardJSON(t *testing.T) {
	testCases := []struct {
		name            string
		input           string
		wantScorer      string
		wantScore       float64
		wantMetricCount int
		wantErr         string
	}{
		{
			name:            "standard reward pass",
			input:           `{"reward": 1.0}`,
			wantScorer:      "reward",
			wantScore:       1.0,
			wantMetricCount: 1,
		},
		{
			name:            "standard reward fail",
			input:           `{"reward": 0}`,
			wantScorer:      "reward",
			wantScore:       0.0,
			wantMetricCount: 1,
		},
		{
			name:            "continuous reward",
			input:           `{"reward": 0.42}`,
			wantScorer:      "reward",
			wantScore:       0.42,
			wantMetricCount: 1,
		},
		{
			name:            "multi-metric prefers reward key",
			input:           `{"accuracy": 0.5, "reward": 1}`,
			wantScorer:      "reward",
			wantScore:       1.0,
			wantMetricCount: 2,
		},
		{
			name:            "reward key with auxiliary counts and strings",
			input:           `{"reward": 0.5, "passed_tests": 3, "total_tests": 6, "summary": "half passed"}`,
			wantScorer:      "reward",
			wantScore:       0.5,
			wantMetricCount: 3,
		},
		{
			name:            "single custom metric key",
			input:           `{"accuracy": 0.8}`,
			wantScorer:      "accuracy",
			wantScore:       0.8,
			wantMetricCount: 1,
		},
		{
			name:            "score key fallback",
			input:           `{"score": 0.6, "note": "partial"}`,
			wantScorer:      "score",
			wantScore:       0.6,
			wantMetricCount: 1,
		},
		{
			name:            "multi-metric without reward averages unit-interval metrics",
			input:           `{"accuracy": 0.8, "completeness": 0.6}`,
			wantScorer:      "reward",
			wantScore:       0.7,
			wantMetricCount: 3,
		},
		{
			name:            "bare JSON number",
			input:           `0.75`,
			wantScorer:      "reward",
			wantScore:       0.75,
			wantMetricCount: 1,
		},
		{
			name:    "empty input",
			input:   "   ",
			wantErr: "empty reward.json",
		},
		{
			name:    "invalid JSON",
			input:   `{invalid`,
			wantErr: "invalid reward.json",
		},
		{
			name:    "empty object",
			input:   `{}`,
			wantErr: "empty reward.json object",
		},
		{
			name:    "array rejected",
			input:   `[1.0]`,
			wantErr: "JSON object or number",
		},
		{
			name:    "string rejected",
			input:   `"1.0"`,
			wantErr: "JSON object or number",
		},
		{
			name:    "non-numeric reward field",
			input:   `{"reward": "high"}`,
			wantErr: "must be a finite number",
		},
		{
			name:    "reward out of range",
			input:   `{"reward": 1.2}`,
			wantErr: "out of range [0, 1]",
		},
		{
			name:    "multi-metric with out-of-range counts and no reward key",
			input:   `{"passed": 3, "total": 5}`,
			wantErr: "out of range [0, 1]",
		},
		{
			name:    "object with no numeric fields",
			input:   `{"status": "ok", "note": "done"}`,
			wantErr: "no numeric reward",
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			reward, err := ParseHarborRewardJSON([]byte(testCase.input))
			if testCase.wantErr != "" {
				if err == nil {
					t.Fatalf("expected error containing %q, got nil (reward=%+v)", testCase.wantErr, reward)
				}
				if !strings.Contains(err.Error(), testCase.wantErr) {
					t.Errorf("error = %q, want substring %q", err.Error(), testCase.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if reward.PrimaryScorer != testCase.wantScorer {
				t.Errorf("PrimaryScorer = %q, want %q", reward.PrimaryScorer, testCase.wantScorer)
			}
			if math.Abs(reward.Score-testCase.wantScore) > 1e-9 {
				t.Errorf("Score = %v, want %v", reward.Score, testCase.wantScore)
			}
			if len(reward.Metrics) != testCase.wantMetricCount {
				t.Errorf("len(Metrics) = %d (%v), want %d", len(reward.Metrics), reward.Metrics, testCase.wantMetricCount)
			}
		})
	}
}

func TestHarborRewardToInspectLog_RoundTripsAllParsers(t *testing.T) {
	reward, err := ParseHarborRewardJSON([]byte(`{"accuracy": 0.5, "reward": 0.75}`))
	if err != nil {
		t.Fatalf("ParseHarborRewardJSON failed: %v", err)
	}

	inspectBytes, err := HarborRewardToInspectLog(reward, "terminal-bench/demo", "google/gemini-2.5-flash")
	if err != nil {
		t.Fatalf("HarborRewardToInspectLog failed: %v", err)
	}

	if kind := ClassifyArtifact(inspectBytes); kind != ArtifactKindInspectLog {
		t.Fatalf("ClassifyArtifact = %q, want %q", kind, ArtifactKindInspectLog)
	}

	aggregates, err := ParseInspectLog(inspectBytes)
	if err != nil {
		t.Fatalf("ParseInspectLog failed: %v", err)
	}
	if aggregates.Samples != 1 || aggregates.Successes != 0 || aggregates.MeanScore == nil || math.Abs(*aggregates.MeanScore-0.75) > 1e-9 {
		t.Errorf("aggregates = %+v, want Samples=1 Successes=0 MeanScore=0.75", aggregates)
	}
	if aggregates.IsBinary() {
		t.Errorf("expected IsBinary() == false for continuous score 0.75")
	}

	sampleScores, err := ParseInspectSampleScores(inspectBytes)
	if err != nil {
		t.Fatalf("ParseInspectSampleScores failed: %v", err)
	}
	if len(sampleScores) != 1 || sampleScores[0].ID != "terminal-bench/demo" || math.Abs(sampleScores[0].Score-0.75) > 1e-9 {
		t.Errorf("sampleScores = %+v, want [{ID:terminal-bench/demo Score:0.75}]", sampleScores)
	}

	summaries, scorer, err := ExtractEvalSampleSummaries(inspectBytes)
	if err != nil {
		t.Fatalf("ExtractEvalSampleSummaries failed: %v", err)
	}
	if scorer != "reward" {
		t.Errorf("scorer = %q, want %q", scorer, "reward")
	}
	if len(summaries) != 1 || summaries[0].Status != "fail" || summaries[0].Score == nil || math.Abs(*summaries[0].Score-0.75) > 1e-9 {
		t.Errorf("summaries = %+v, want single fail sample with score 0.75", summaries)
	}

	datasetSamples, err := ExtractInspectDatasetSamples(inspectBytes)
	if err != nil {
		t.Fatalf("ExtractInspectDatasetSamples failed: %v", err)
	}
	if datasetSamples != 1 {
		t.Errorf("datasetSamples = %d, want 1", datasetSamples)
	}

	parsedSamples, err := ParseInspectSamples(inspectBytes)
	if err != nil {
		t.Fatalf("ParseInspectSamples failed: %v", err)
	}
	if len(parsedSamples) != 1 || parsedSamples[0].ID != "terminal-bench/demo" || parsedSamples[0].ScoreStr != "0.75" {
		t.Errorf("parsedSamples = %+v, want ID=terminal-bench/demo ScoreStr=0.75", parsedSamples)
	}
}

func TestParseHarborRewardText_BoundsErrorPreview(t *testing.T) {
	hugeGarbage := strings.Repeat("x", 1024)
	_, err := ParseHarborRewardText([]byte(hugeGarbage))
	if err == nil {
		t.Fatal("expected error for invalid large reward.txt, got nil")
	}
	if len(err.Error()) > 128 {
		t.Errorf("error length = %d, want bounded preview <= 128 chars: %q", len(err.Error()), err.Error())
	}
	if !strings.Contains(err.Error(), "...") {
		t.Errorf("expected truncated ellipsis in error preview, got %q", err.Error())
	}
}

func TestHarborRewardToInspectLog_DeduplicatesTrimmedScorerKeys(t *testing.T) {
	reward := &HarborReward{
		PrimaryScorer: "reward",
		Score:         1.0,
		Metrics: map[string]float64{
			"reward":     1.0,
			"accuracy":   0.5,
			" accuracy ": 0.5,
		},
	}

	inspectBytes, err := HarborRewardToInspectLog(reward, "terminal-bench/demo", "google/gemini-2.5-flash")
	if err != nil {
		t.Fatalf("HarborRewardToInspectLog failed: %v", err)
	}

	var parsed InspectLog
	if err := json.Unmarshal(inspectBytes, &parsed); err != nil {
		t.Fatalf("failed to unmarshal InspectLog: %v", err)
	}
	if len(parsed.Eval.Scorers) != 2 || parsed.Eval.Scorers[0].Name != "reward" || parsed.Eval.Scorers[1].Name != "accuracy" {
		t.Errorf("Eval.Scorers = %+v, want [reward accuracy]", parsed.Eval.Scorers)
	}
}
