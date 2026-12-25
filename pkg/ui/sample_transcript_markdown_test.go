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

func TestRenderSampleTranscriptMarkdown(t *testing.T) {
	t.Run("TokenFormattingEdgeCases", func(t *testing.T) {
		for _, testCase := range []struct {
			name, fallback, want string
			tokens               *v1alpha1.EvalTokens
		}{
			{"totalWithBreakdown", "1,500", "1,500 (1,200 in / 300 out)", &v1alpha1.EvalTokens{Total: 1500, Input: 1200, Output: 300}},
			{"totalOnly", "1,500", "1,500", &v1alpha1.EvalTokens{Total: 1500}},
			{"zeroTotalWithInputAndOutput", "—", "1,200 in / 300 out", &v1alpha1.EvalTokens{Input: 1200, Output: 300}},
			{"zeroTotalInputOnly", "—", "1,200 in", &v1alpha1.EvalTokens{Input: 1200}},
			{"zeroTotalOutputOnly", "—", "300 out", &v1alpha1.EvalTokens{Output: 300}},
			{"nilTokensFallback", "41,200", "41,200", nil},
			{"nilTokensDashOmitted", "—", "", nil},
		} {
			if got := formatSampleTokensMarkdown(testCase.tokens, testCase.fallback); got != testCase.want {
				t.Errorf("%s: formatSampleTokensMarkdown = %q, want %q", testCase.name, got, testCase.want)
			}
		}
	})

	t.Run("FullBreakdownAndDynamicFences", func(t *testing.T) {
		latency := 4.2
		rendered := RenderSampleTranscriptMarkdown(SampleTranscriptView{
			Repo:    RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
			RunName: "run-1", RunLink: "/github.com/gke-labs/eval-runner/runs/run-1",
			EvalID: "harbor/fix_auth", EvalDetailLink: "/github.com/gke-labs/eval-runner/eval/harbor/fix_auth",
			SampleID: "case-1", StatusUpper: "FAIL", Score: "0.50", LatencySeconds: &latency,
			Tokens: &v1alpha1.EvalTokens{Input: 900, Output: 120}, Error: "exit | <1>",
			JSONLink: "/github.com/gke-labs/eval-runner/runs/run-1/evals/harbor%2Ffix_auth/samples/case-1.json",
			Scores: []SampleScorerRow{
				{Name: "unit|tests", Score: "0.00", Explanation: "failed <assert>", Primary: true},
				{Name: "lint", Score: "1.00", Explanation: "clean"},
			},
			Target: "all tests pass", Explanation: "test failed with ```code```",
			Rows: []TranscriptRowView{
				{Kind: "system", Content: "Follow repo rules"}, {Kind: "user", Content: "Fix auth"},
				{Kind: "reasoning", Content: "Check handler"}, {Kind: "tool_call", Content: `bash(command="go test")`},
				{Kind: "tool", Content: "```go\nFAIL\n```"}, {Kind: "assistant", Content: "Investigating"},
				{Kind: "error", Content: "timeout"},
			},
			Artifacts: []EvalArtifactRow{{Name: "trajectory.atif.jsonl", SizeBytes: 512, Link: "/artifacts/trajectory.atif.jsonl"}},
		}, "/github.com/gke-labs/eval-runner/runs/run-1/evals/harbor%2Ffix_auth/samples/case-1")

		for _, want := range []string{
			"# case-1", "- **Run:** [run-1](/github.com/gke-labs/eval-runner/runs/run-1)",
			"- **Eval:** [harbor/fix\\_auth](/github.com/gke-labs/eval-runner/eval/harbor/fix_auth)",
			"- **Sample:** `case-1`", "- **Status:** **FAIL**", "- **Score:** **0.50**", "- **Latency:** 4.2s", "- **Tokens:** 900 in / 120 out",
			`- **Error:** exit \| &lt;1&gt;`,
			"- **Links:** [HTML](/github.com/gke-labs/eval-runner/runs/run-1/evals/harbor%2Ffix_auth/samples/case-1) · [JSON](/github.com/gke-labs/eval-runner/runs/run-1/evals/harbor%2Ffix_auth/samples/case-1.json)",
			`unit\|tests (primary)`, `failed &lt;assert&gt;`, "## Pass Rule", "## Grader Reason", "````\ntest failed with ```code```\n````",
			"### 1. system", "### 2. user", "### 3. reasoning", "### 4. tool\\_call", "### 5. tool", "### 6. assistant", "### 7. error",
			"````\n```go\nFAIL\n```\n````", "## Artifacts", "- [trajectory.atif.jsonl](/artifacts/trajectory.atif.jsonl) (512 B)",
		} {
			if !strings.Contains(rendered, want) {
				t.Errorf("markdown missing %q:\n%s", want, rendered)
			}
		}
	})

	t.Run("BoundedAgainstRunawayLogs", func(t *testing.T) {
		rows := make([]TranscriptRowView, 0, 20)
		for i := range 20 {
			rows = append(rows, TranscriptRowView{Kind: "tool", Content: fmt.Sprintf("entry-%d %s", i+1, strings.Repeat("→", 2500))})
		}
		rendered := RenderSampleTranscriptMarkdown(SampleTranscriptView{
			RunName: "run-big", EvalID: "bench/big", SampleID: "s-big", Rows: rows,
			Artifacts: []EvalArtifactRow{{Name: "stdout.log", SizeText: "10 KB", Link: "/artifacts/stdout.log"}},
		}, "/runs/ns/run-big/evals/bench%2Fbig/samples/s-big")

		if !utf8.ValidString(rendered) || len(rendered) > maxSummaryMarkdownBytes {
			t.Fatalf("markdown invalid UTF-8 or exceeded %d bytes: valid=%v len=%d", maxSummaryMarkdownBytes, utf8.ValidString(rendered), len(rendered))
		}
		for _, want := range []string{"... [content truncated]", "### 2. tool", "more transcript entries omitted; see HTML view", "## Artifacts", "[stdout.log](/artifacts/stdout.log)"} {
			if !strings.Contains(rendered, want) {
				t.Errorf("bounded markdown missing %q", want)
			}
		}
	})
}
