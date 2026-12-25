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
	"fmt"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func TestRenderEvalSamplesListMarkdown(t *testing.T) {
	t.Run("FailingAndErroredFirstWithMetadataAndArtifacts", func(t *testing.T) {
		passLatency, failLatency, errorLatency := 2.5, 4.0, 9.5
		base := "/github.com/gke-labs/eval-runner/runs/run-1/evals/harbor%2Ffix_auth/samples"
		rendered := RenderEvalSamplesListMarkdown(EvalSamplesListView{
			Repo:           RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
			RunName:        "run-1",
			RunLink:        "/github.com/gke-labs/eval-runner/runs/run-1",
			EvalID:         "harbor/fix_auth",
			EvalDetailLink: "/github.com/gke-labs/eval-runner/eval/harbor/fix_auth",
			Phase:          v1alpha1.EvalPhaseCompleted,
			Commit:         "abcdef1234567890",
			Model:          "gemini-2.5-pro",
			TotalSamples:   4,
			ErrorSamples:   1,
			ErrorSummary:   "exit | <1>",
			JSONLink:       base + ".json",
			Samples: []EvalSampleRow{
				{ID: "s-pass", Status: "pass", Score: "1.00", LatencySeconds: &passLatency, Tokens: &v1alpha1.EvalTokens{Total: 800, Input: 600, Output: 200}, Link: base + "/s-pass"},
				{ID: "s-fail-note", Status: "fail", Score: "0.00", LatencySeconds: &failLatency, Tokens: &v1alpha1.EvalTokens{Total: 1200}, Explanation: "assertion <failed>", Link: base + "/s-fail-note"},
				{ID: "s-fail-err", Status: "fail", Score: "0.00", Error: "stderr detail", Link: base + "/s-fail-err"},
				{ID: "s-err", Status: "error", Score: "—", LatencySeconds: &errorLatency, Tokens: &v1alpha1.EvalTokens{Input: 500, Output: 100}, Error: "exit | <1>", Link: base + "/s-err"},
			},
			Artifacts: []EvalArtifactRow{{Name: "trajectory.atif.jsonl", SizeBytes: 512, Link: "/artifacts/trajectory.atif.jsonl"}},
		}, base)

		for _, want := range []string{
			`# harbor/fix\_auth`,
			"- **Repository:** github.com/gke-labs/eval-runner",
			"- **Run:** [run-1](/github.com/gke-labs/eval-runner/runs/run-1)",
			`- **Eval:** [harbor/fix\_auth](/github.com/gke-labs/eval-runner/eval/harbor/fix_auth)`,
			"- **Phase:** Completed",
			"- **Commit:** `abcdef1`",
			"- **Model:** gemini-2.5-pro",
			"- **Samples:** 4 (1 pass, 2 fail, 1 error)",
			`- **Sample errors:** 1 sample error(s): exit \| &lt;1&gt;`,
			"- **Links:** [HTML](" + base + ") · [JSON](" + base + ".json)",
			"## Failing & Errored Samples",
			`| [s-err](` + base + `/s-err) | **ERROR** | — | 9.5s | 500 in / 100 out | exit \| &lt;1&gt; |`,
			"| [s-fail-note](" + base + "/s-fail-note) | **FAIL** | 0.00 | 4.0s | 1,200 | assertion &lt;failed&gt; |",
			"| [s-fail-err](" + base + "/s-fail-err) | **FAIL** | 0.00 | — | — | stderr detail |",
			"## Passing & Remaining Samples",
			"| [s-pass](" + base + "/s-pass) | PASS | 1.00 | 2.5s | 800 (600 in / 200 out) |",
			"## Artifacts",
			"- [trajectory.atif.jsonl](/artifacts/trajectory.atif.jsonl) (512 B)",
		} {
			if !strings.Contains(rendered, want) {
				t.Errorf("markdown missing %q:\n%s", want, rendered)
			}
		}

		errorIndex := strings.Index(rendered, "[s-err]")
		failIndex := strings.Index(rendered, "[s-fail-note]")
		failWithErrorIndex := strings.Index(rendered, "[s-fail-err]")
		passIndex := strings.Index(rendered, "[s-pass]")
		if !(errorIndex < failIndex && failIndex < failWithErrorIndex && failWithErrorIndex < passIndex) {
			t.Errorf("unexpected ordering: error=%d fail=%d failWithError=%d pass=%d", errorIndex, failIndex, failWithErrorIndex, passIndex)
		}
	})

	t.Run("EmptySamplesAndBoundedLargeList", func(t *testing.T) {
		empty := RenderEvalSamplesListMarkdown(EvalSamplesListView{
			RunName:          "run-empty",
			EvalID:           "bench/no-log",
			NoResultsMessage: "No evaluation results log recorded for this eval.",
			Artifacts:        []EvalArtifactRow{{Name: "stdout.log", SizeText: "4 KB", Link: "/artifacts/stdout.log"}},
		}, "/runs/ns/run-empty/evals/bench%2Fno-log/samples")
		for _, want := range []string{"No evaluation results log recorded for this eval.", "## Artifacts", "[stdout.log](/artifacts/stdout.log) (4 KB)"} {
			if !strings.Contains(empty, want) {
				t.Errorf("empty samples markdown missing %q:\n%s", want, empty)
			}
		}

		samples := make([]EvalSampleRow, 0, 80)
		for index := range 40 {
			samples = append(samples, EvalSampleRow{ID: fmt.Sprintf("fail-%02d", index+1), Status: "fail", Score: "0.00", Error: strings.Repeat("→", 200), Link: fmt.Sprintf("/samples/fail-%02d", index+1)})
		}
		for index := range 40 {
			samples = append(samples, EvalSampleRow{ID: fmt.Sprintf("pass-%02d", index+1), Status: "pass", Score: "1.00", Link: fmt.Sprintf("/samples/pass-%02d", index+1)})
		}
		rendered := RenderEvalSamplesListMarkdown(EvalSamplesListView{
			RunName:      "run-big",
			EvalID:       "bench/big",
			TotalSamples: len(samples),
			Samples:      samples,
			Artifacts:    []EvalArtifactRow{{Name: "stdout.log", SizeText: "10 KB", Link: "/artifacts/stdout.log"}},
		}, "/runs/ns/run-big/evals/bench%2Fbig/samples")
		if !utf8.ValidString(rendered) || len(rendered) > maxSummaryMarkdownBytes {
			t.Fatalf("markdown invalid UTF-8 or exceeded %d bytes: valid=%v len=%d", maxSummaryMarkdownBytes, utf8.ValidString(rendered), len(rendered))
		}
		if !strings.Contains(rendered, "- **Samples:** 80 (40 pass, 40 fail)") ||
			strings.Count(rendered, "... and 10 more samples (see HTML view)") != 2 ||
			!strings.Contains(rendered, "[stdout.log](/artifacts/stdout.log)") {
			t.Errorf("bounded markdown missing expected summary, truncation notice, or artifact link:\n%s", rendered)
		}
	})
}
