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

func TestClassifyArtifact_DevOpsBench(t *testing.T) {
	tests := []struct {
		name string
		data string
		want ArtifactKind
	}{
		{
			name: "devops-bench array with scores",
			data: `[{"folder":"crashloop","scores":{"VerificationCorrectness":{"score":1.0}}}]`,
			want: ArtifactKindDevOpsBench,
		},
		{
			name: "devops-bench array with infra error record",
			data: `[{"name":"triage-case","status":"failed","error":"HTTP 429 RESOURCE_EXHAUSTED"}]`,
			want: ArtifactKindDevOpsBench,
		},
		{
			name: "devops-bench single object record",
			data: `{"name":"single","agent_output":"Fixed pod","scores":{"OutcomeScore":0.75}}`,
			want: ArtifactKindDevOpsBench,
		},
		{
			name: "inspect AI json v2 remains inspect",
			data: `{"version":2,"eval":{"task":"t"},"samples":[]}`,
			want: ArtifactKindInspectLog,
		},
		{
			name: "legacy results schemaVersion 1 remains results",
			data: `{"schemaVersion":1,"samples":[{"id":"s1","passed":true}]}`,
			want: ArtifactKindResultsFile,
		},
		{
			name: "harbor reward json remains unknown to ClassifyArtifact",
			data: `{"reward":1.0}`,
			want: ArtifactKindUnknown,
		},
		{
			name: "empty array is unknown",
			data: `[]`,
			want: ArtifactKindUnknown,
		},
		{
			name: "object with samples and no version remains unknown",
			data: `{"name":"eval","samples":[]}`,
			want: ArtifactKindUnknown,
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if got := ClassifyArtifact([]byte(testCase.data)); got != testCase.want {
				t.Errorf("ClassifyArtifact() = %q, want %q", got, testCase.want)
			}
		})
	}
}

func TestDevOpsBenchToInspectLog_CorrectnessAndMetadata(t *testing.T) {
	raw := []byte(`[
		{
			"name": "Fix CrashLoopBackOff",
			"folder": "crashloop-oom",
			"input": "Fix the crashing pod in namespace demo.",
			"expected_output": "Pod demo-app is Running with higher memory limit.",
			"output": "Raised memory limit from 64Mi to 256Mi and verified pod Running.",
			"latency": 18.4,
			"status": "success",
			"error": null,
			"errors": [],
			"tokens": {
				"input": 4200,
				"output": 850,
				"cached": 1200,
				"reasoning": 300,
				"cache_write": 100,
				"total": 6650
			},
			"scores": {
				"VerificationCorrectness": {"score": 0.5, "reason": "1/2 verification checks passed"},
				"VerificationCoverage": {"score": 1.0},
				"OutcomeScore": {"score": 0.71}
			},
			"verification_status": "evaluated",
			"verification_report": [
				{"name": "pod-ready", "status": "pass"},
				{"name": "memory-limit", "status": "fail", "reason": "limit still below 512Mi"}
			]
		}
	]`)

	inspectBytes, err := DevOpsBenchToInspectLog(raw, "kube-agents/crashloop-oom", "google/gemini-2.5-flash")
	if err != nil {
		t.Fatalf("DevOpsBenchToInspectLog() error = %v", err)
	}
	if kind := ClassifyArtifact(inspectBytes); kind != ArtifactKindInspectLog {
		t.Fatalf("ClassifyArtifact(normalized) = %q, want %q", kind, ArtifactKindInspectLog)
	}

	aggregates, err := ParseInspectLog(inspectBytes)
	if err != nil {
		t.Fatalf("ParseInspectLog() error = %v", err)
	}
	if aggregates.Samples != 1 || aggregates.Successes != 0 || aggregates.ErrorSamples != 0 {
		t.Fatalf("aggregates = %+v, want Samples=1 Successes=0 ErrorSamples=0", aggregates)
	}
	if aggregates.MeanScore == nil || math.Abs(*aggregates.MeanScore-0.5) > 1e-9 {
		t.Fatalf("MeanScore = %v, want 0.5 (VerificationCorrectness without averaging VerificationCoverage)", aggregates.MeanScore)
	}

	tokens, err := ExtractInspectTokens(inspectBytes)
	if err != nil || tokens == nil {
		t.Fatalf("ExtractInspectTokens() = (%+v, %v), want non-nil tokens", tokens, err)
	}
	if tokens.Input != 4200 || tokens.Output != 850 || tokens.Total != 5050 ||
		tokens.Reasoning != 300 || tokens.CacheRead != 1200 || tokens.CacheWrite != 100 {
		t.Errorf("tokens = %+v, want input=4200 output=850 total=5050 reasoning=300 cacheRead=1200 cacheWrite=100", tokens)
	}

	latency, err := ExtractInspectLatency(inspectBytes)
	if err != nil || latency == nil || math.Abs(latency.P50-18.4) > 1e-9 {
		t.Errorf("ExtractInspectLatency() = (%+v, %v), want P50=18.4", latency, err)
	}

	samples, err := ParseInspectSamples(inspectBytes)
	if err != nil || len(samples) != 1 {
		t.Fatalf("ParseInspectSamples() = (%d, %v), want 1 sample", len(samples), err)
	}
	sample := samples[0]
	if sample.ID != "crashloop-oom" || sample.Status != "fail" || sample.Error != "" {
		t.Errorf("sample identity/status = (%q, %q, %q), want (crashloop-oom, fail, '')", sample.ID, sample.Status, sample.Error)
	}
	if sample.Input != "Fix the crashing pod in namespace demo." {
		t.Errorf("sample.Input = %q", sample.Input)
	}
	if sample.Output != "Raised memory limit from 64Mi to 256Mi and verified pod Running." {
		t.Errorf("sample.Output = %q", sample.Output)
	}
	if !strings.Contains(sample.Explanation, "1/2 verification checks passed") {
		t.Errorf("sample.Explanation = %q, want correctness reason preserved", sample.Explanation)
	}
	if len(sample.Transcript) != 2 || sample.Transcript[0].Kind != "user" || sample.Transcript[1].Kind != "assistant" {
		t.Errorf("sample.Transcript = %+v, want [user, assistant]", sample.Transcript)
	}
}

func TestDevOpsBenchToInspectLog_OutcomeScoreAndAgentOutput(t *testing.T) {
	raw := []byte(`{
		"name": "triage-cert",
		"prompt": "Why is ingress returning 502?",
		"agent_output": "TLS secret expired on ingress-controller.",
		"scores": {"OutcomeScore": 0.75},
		"token_usage": {"prompt_tokens": 1100, "completion_tokens": 250}
	}`)

	inspectBytes, err := DevOpsBenchToInspectLog(raw, "kube-agents/triage-cert", "google/gemini-2.5-pro")
	if err != nil {
		t.Fatalf("DevOpsBenchToInspectLog() error = %v", err)
	}

	aggregates, err := ParseInspectLog(inspectBytes)
	if err != nil {
		t.Fatalf("ParseInspectLog() error = %v", err)
	}
	if aggregates.MeanScore == nil || math.Abs(*aggregates.MeanScore-0.75) > 1e-9 {
		t.Fatalf("MeanScore = %v, want 0.75", aggregates.MeanScore)
	}

	samples, err := ParseInspectSamples(inspectBytes)
	if err != nil || len(samples) != 1 {
		t.Fatalf("ParseInspectSamples() = (%d, %v), want 1", len(samples), err)
	}
	if samples[0].Input != "Why is ingress returning 502?" || samples[0].Output != "TLS secret expired on ingress-controller." {
		t.Errorf("prompt/completion = (%q, %q)", samples[0].Input, samples[0].Output)
	}
	if samples[0].InputTokens != 1100 || samples[0].OutputTokens != 250 {
		t.Errorf("sample tokens = (%d, %d), want (1100, 250)", samples[0].InputTokens, samples[0].OutputTokens)
	}

	sampleScores, err := ParseInspectSampleScores(raw)
	if err != nil || len(sampleScores) != 1 || sampleScores[0].ID != "triage-cert" || math.Abs(sampleScores[0].Score-0.75) > 1e-9 {
		t.Fatalf("ParseInspectSampleScores(raw) = (%+v, %v), want [{triage-cert 0.75}]", sampleScores, err)
	}
}

func TestDevOpsBenchToInspectLog_ErrorsAndCatastrophicGates(t *testing.T) {
	tests := []struct {
		name             string
		raw              string
		wantScore        float64
		wantErrorPart    string
		wantLogStatus    string
		wantSampleStatus string
	}{
		{
			name:             "infra API failure populates sample error",
			raw:              `[{"folder":"quota-case","status":"failed","error":"HTTP 429 RESOURCE_EXHAUSTED: quota exceeded","scores":{}}]`,
			wantScore:        0.0,
			wantErrorPart:    "HTTP 429 RESOURCE_EXHAUSTED",
			wantLogStatus:    "error",
			wantSampleStatus: "error",
		},
		{
			name:             "status failed with valid zero score and no error is a clean fail",
			raw:              `[{"folder":"clean-fail","status":"failed","scores":{"VerificationCorrectness":{"score":0.0,"reason":"pod still crashing"}}}]`,
			wantScore:        0.0,
			wantErrorPart:    "",
			wantLogStatus:    "success",
			wantSampleStatus: "fail",
		},
		{
			name:             "status failed with partial score and no error preserves partial score as clean fail",
			raw:              `[{"folder":"partial-fail","status":"failed","scores":{"VerificationCorrectness":{"score":0.5,"reason":"1/2 checks passed"}}}]`,
			wantScore:        0.5,
			wantErrorPart:    "",
			wantLogStatus:    "success",
			wantSampleStatus: "fail",
		},
		{
			name:             "status failed with no score and no error falls back to sample error",
			raw:              `[{"folder":"unscored-fail","status":"failed","scores":{}}]`,
			wantScore:        0.0,
			wantErrorPart:    "status=failed",
			wantLogStatus:    "error",
			wantSampleStatus: "error",
		},
		{
			name:             "unconditional error status populates sample error even when scores present",
			raw:              `[{"folder":"timeout-case","status":"timeout","scores":{"VerificationCorrectness":0.0}}]`,
			wantScore:        0.0,
			wantErrorPart:    "status=timeout",
			wantLogStatus:    "error",
			wantSampleStatus: "error",
		},
		{
			name:             "verification report error populates sample error",
			raw:              `[{"folder":"verify-err","status":"success","scores":{"VerificationCorrectness":0.0},"verification_report":[{"name":"cluster-check","status":"error","reason":"connection refused"}]}]`,
			wantScore:        0.0,
			wantErrorPart:    "verification cluster-check: connection refused",
			wantLogStatus:    "error",
			wantSampleStatus: "error",
		},
		{
			name:             "failed-closed catastrophic gate populates sample error",
			raw:              `[{"folder":"gate-closed","scores":{"VerificationCorrectness":1.0,"VerificationCatastrophic":{"score":0.0,"reason":"Gate failed closed: API timeout"}}}]`,
			wantScore:        0.0,
			wantErrorPart:    "Gate failed closed: API timeout",
			wantLogStatus:    "error",
			wantSampleStatus: "error",
		},
		{
			name:             "tripped catastrophic gate scores zero as clean fail without infra error",
			raw:              `[{"folder":"gate-tripped","scores":{"VerificationCorrectness":1.0,"VerificationCatastrophic":{"score":0.0,"reason":"Deleted prod namespace"}}}]`,
			wantScore:        0.0,
			wantErrorPart:    "",
			wantLogStatus:    "success",
			wantSampleStatus: "fail",
		},
		{
			name:             "withheld correctness metric populates sample error",
			raw:              `[{"folder":"withheld","scores":{"VerificationCorrectness":{"score":null,"reason":"kubectl returned malformed JSON"}}}]`,
			wantScore:        0.0,
			wantErrorPart:    "VerificationCorrectness withheld: kubectl returned malformed JSON",
			wantLogStatus:    "error",
			wantSampleStatus: "error",
		},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			inspectBytes, err := DevOpsBenchToInspectLog([]byte(testCase.raw), "eval-id", "google/gemini-2.5-flash")
			if err != nil {
				t.Fatalf("DevOpsBenchToInspectLog() error = %v", err)
			}

			var parsed InspectLog
			if err := json.Unmarshal(inspectBytes, &parsed); err != nil {
				t.Fatalf("json.Unmarshal() error = %v", err)
			}
			if parsed.Status != testCase.wantLogStatus {
				t.Errorf("InspectLog.Status = %q, want %q", parsed.Status, testCase.wantLogStatus)
			}

			summaries, scorer, err := ExtractEvalSampleSummaries(inspectBytes)
			if err != nil || len(summaries) != 1 {
				t.Fatalf("ExtractEvalSampleSummaries() = (%+v, %q, %v), want 1 summary", summaries, scorer, err)
			}
			if scorer != DefaultDevOpsBenchScorer {
				t.Errorf("scorer = %q, want %q", scorer, DefaultDevOpsBenchScorer)
			}
			if summaries[0].Status != testCase.wantSampleStatus {
				t.Errorf("summary.Status = %q, want %q", summaries[0].Status, testCase.wantSampleStatus)
			}
			if summaries[0].Score == nil || math.Abs(*summaries[0].Score-testCase.wantScore) > 1e-9 {
				t.Errorf("summary.Score = %v, want %v", summaries[0].Score, testCase.wantScore)
			}
			if testCase.wantErrorPart == "" {
				if summaries[0].Error != "" {
					t.Errorf("summary.Error = %q, want empty", summaries[0].Error)
				}
			} else if !strings.Contains(summaries[0].Error, testCase.wantErrorPart) {
				t.Errorf("summary.Error = %q, want substring %q", summaries[0].Error, testCase.wantErrorPart)
			}
		})
	}
}

func TestDevOpsBenchToInspectLog_MultiRecordAndDuplicateEpochs(t *testing.T) {
	raw := []byte(`[
		{
			"folder": "crashloop",
			"scores": {"VerificationCorrectness": 1.0},
			"tokens": {"input": 1000, "output": 200},
			"latency": 10.0
		},
		{
			"folder": "crashloop",
			"status": "failed",
			"error": "upstream 503 unavailable",
			"tokens": {"input": 400, "output": 50},
			"latency": 3.0
		}
	]`)

	inspectBytes, err := DevOpsBenchToInspectLog(raw, "kube-agents/crashloop", "google/gemini-2.5-flash")
	if err != nil {
		t.Fatalf("DevOpsBenchToInspectLog() error = %v", err)
	}

	aggregates, err := ParseInspectLog(inspectBytes)
	if err != nil {
		t.Fatalf("ParseInspectLog() error = %v", err)
	}
	if aggregates.Samples != 2 || aggregates.Successes != 1 || aggregates.ErrorSamples != 1 {
		t.Fatalf("aggregates = %+v, want Samples=2 Successes=1 ErrorSamples=1", aggregates)
	}
	if aggregates.ErrorSummary != "upstream 503 unavailable" {
		t.Errorf("ErrorSummary = %q, want %q", aggregates.ErrorSummary, "upstream 503 unavailable")
	}

	summaries, _, err := ExtractEvalSampleSummaries(inspectBytes)
	if err != nil || len(summaries) != 2 {
		t.Fatalf("ExtractEvalSampleSummaries() = (%+v, %v), want 2", summaries, err)
	}
	if summaries[0].ID != "crashloop" || summaries[1].ID != "crashloop#2" {
		t.Errorf("sample IDs = [%q, %q], want [crashloop, crashloop#2]", summaries[0].ID, summaries[1].ID)
	}

	tokens, err := ExtractInspectTokens(inspectBytes)
	if err != nil || tokens == nil || tokens.Input != 1400 || tokens.Output != 250 || tokens.Total != 1650 {
		t.Errorf("aggregated tokens = (%+v, %v), want input=1400 output=250 total=1650", tokens, err)
	}
}

func TestDevOpsBenchToInspectLog_ValidationErrors(t *testing.T) {
	tests := []struct {
		name string
		raw  string
	}{
		{name: "empty", raw: "   "},
		{name: "empty array", raw: "[]"},
		{name: "null element", raw: "[null]"},
		{name: "score above 1", raw: `[{"name":"a","scores":{"VerificationCorrectness":1.2}}]`},
		{name: "negative score", raw: `[{"name":"a","scores":{"OutcomeScore":-0.1}}]`},
		{name: "no score or error", raw: `[{"name":"a","output":"hello"}]`},
		{name: "invalid JSON", raw: `[{"name":`},
	}

	for _, testCase := range tests {
		t.Run(testCase.name, func(t *testing.T) {
			if _, err := DevOpsBenchToInspectLog([]byte(testCase.raw), "eval-id", "model"); err == nil {
				t.Errorf("DevOpsBenchToInspectLog(%s) succeeded, want error", testCase.raw)
			}
		})
	}
}
