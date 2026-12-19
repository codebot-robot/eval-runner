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

package affinity

import (
	"slices"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func TestDoublestarSemantics(t *testing.T) {
	tests := []struct {
		pattern  string
		file     string
		expected bool
	}{
		// ** matches across multiple directory levels
		{"docs/**", "docs/api.md", true},
		{"docs/**", "docs/sub/folder/file.txt", true},
		{"docs/**", "docs", true},
		{"docs/**", "other/docs/file.txt", false},
		{"**/test.py", "evals/test.py", true},
		{"**/test.py", "evals/nested/sub/test.py", true},
		{"**/test.py", "test.py", true},

		// Single * does not cross path separator
		{"evals/*", "evals/docs.py", true},
		{"evals/*", "evals/sub/docs.py", false},

		// {a,b} alternative syntax
		{"{docs/**,evals/**}", "docs/README.md", true},
		{"{docs/**,evals/**}", "evals/task.py", true},
		{"{docs/**,evals/**}", "pkg/controller/run.go", false},
		{"evals/{a,b}.py", "evals/a.py", true},
		{"evals/{a,b}.py", "evals/b.py", true},
		{"evals/{a,b}.py", "evals/c.py", false},
	}

	for _, tc := range tests {
		matched, err := Match(tc.pattern, tc.file)
		if err != nil {
			t.Fatalf("unexpected error matching %q with %q: %v", tc.pattern, tc.file, err)
		}
		if matched != tc.expected {
			t.Errorf("Match(%q, %q) = %v, want %v", tc.pattern, tc.file, matched, tc.expected)
		}
	}
}

func TestLeadingDotSlashPrefix(t *testing.T) {
	tests := []struct {
		pattern  string
		file     string
		expected bool
	}{
		{"./docs/**", "docs/readme.md", true},
		{"docs/**", "./docs/readme.md", true},
		{"./docs/**", "./docs/readme.md", true},
		{"./README.md", "README.md", true},
		{"README.md", "./README.md", true},
		{".//docs/**", "docs/file.txt", true},
	}

	for _, tc := range tests {
		matched, err := Match(tc.pattern, tc.file)
		if err != nil {
			t.Fatalf("Match(%q, %q) error: %v", tc.pattern, tc.file, err)
		}
		if matched != tc.expected {
			t.Errorf("Match(%q, %q) = %v, want %v", tc.pattern, tc.file, matched, tc.expected)
		}
	}
}

func TestCaseSensitivity(t *testing.T) {
	tests := []struct {
		pattern  string
		file     string
		expected bool
	}{
		{"docs/**", "DOCS/api.md", false},
		{"docs/**", "Docs/api.md", false},
		{"README.md", "readme.md", false},
		{"README.md", "Readme.md", false},
		{"evals/*.PY", "evals/task.py", false},
		{"evals/*.py", "evals/task.py", true},
	}

	for _, tc := range tests {
		matched, err := Match(tc.pattern, tc.file)
		if err != nil {
			t.Fatalf("Match(%q, %q) error: %v", tc.pattern, tc.file, err)
		}
		if matched != tc.expected {
			t.Errorf("Match(%q, %q) = %v, want %v", tc.pattern, tc.file, matched, tc.expected)
		}
	}
}

func TestWorkdirNotImpliedAndEmptyPathsAlways(t *testing.T) {
	// A task with empty or nil paths has affinity "always" regardless of workdir or changed files.
	taskWithoutPaths := v1alpha1.ManifestEval{
		ID:      "evals/docs_task",
		Workdir: "evals",
		Spec:    "eval.py@task",
		Paths:   nil,
	}

	changedFilesInEval := []string{"evals/some_file.py"}
	changedFilesOutsideEval := []string{"docs/index.md"}
	emptyChangedFiles := []string{}

	if got := DetermineAffinity(taskWithoutPaths.Paths, taskWithoutPaths.Spec, changedFilesInEval, false, false); got != v1alpha1.ComparisonEvalAffinityAlways {
		t.Errorf("expected 'always' for nil paths with changed file in workdir, got %q", got)
	}
	if got := DetermineAffinity(taskWithoutPaths.Paths, taskWithoutPaths.Spec, changedFilesOutsideEval, false, false); got != v1alpha1.ComparisonEvalAffinityAlways {
		t.Errorf("expected 'always' for nil paths with changed file outside workdir, got %q", got)
	}
	if got := DetermineAffinity(taskWithoutPaths.Paths, taskWithoutPaths.Spec, emptyChangedFiles, false, false); got != v1alpha1.ComparisonEvalAffinityAlways {
		t.Errorf("expected 'always' for nil paths with no changed files, got %q", got)
	}

	taskWithEmptySlice := v1alpha1.ManifestEval{
		ID:      "evals/docs_task_empty",
		Workdir: "evals",
		Spec:    "eval.py@task",
		Paths:   []string{},
	}
	if got := DetermineAffinity(taskWithEmptySlice.Paths, taskWithEmptySlice.Spec, changedFilesOutsideEval, false, false); got != v1alpha1.ComparisonEvalAffinityAlways {
		t.Errorf("expected 'always' for empty slice paths, got %q", got)
	}
}

func TestDetermineAffinity_MatchedAndUnmatched(t *testing.T) {
	taskWithPaths := []string{"docs/**", "README.md"}

	// Matched
	if got := DetermineAffinity(taskWithPaths, "", []string{"docs/architecture.md"}, false, false); got != v1alpha1.ComparisonEvalAffinityMatched {
		t.Errorf("expected 'matched', got %q", got)
	}
	if got := DetermineAffinity(taskWithPaths, "", []string{"README.md"}, false, false); got != v1alpha1.ComparisonEvalAffinityMatched {
		t.Errorf("expected 'matched', got %q", got)
	}

	// Unmatched
	if got := DetermineAffinity(taskWithPaths, "", []string{"pkg/controller/run.go"}, false, false); got != v1alpha1.ComparisonEvalAffinityUnmatched {
		t.Errorf("expected 'unmatched', got %q", got)
	}
	if got := DetermineAffinity(taskWithPaths, "", []string{}, false, false); got != v1alpha1.ComparisonEvalAffinityUnmatched {
		t.Errorf("expected 'unmatched' for empty changed files, got %q", got)
	}

	// Truncated (cap exceeded): all tasks with paths are treated as matched
	if got := DetermineAffinity(taskWithPaths, "", []string{"unrelated.txt"}, true, false); got != v1alpha1.ComparisonEvalAffinityMatched {
		t.Errorf("expected 'matched' when truncated == true, got %q", got)
	}
	// Task with empty paths remains "always" even when truncated
	if got := DetermineAffinity(nil, "", []string{"unrelated.txt"}, true, false); got != v1alpha1.ComparisonEvalAffinityAlways {
		t.Errorf("expected 'always' for empty paths when truncated == true, got %q", got)
	}

	// Mentioned in PR title/body always classifies as matched regardless of paths or changed files
	if got := DetermineAffinity(taskWithPaths, "", []string{"pkg/controller/run.go"}, false, true); got != v1alpha1.ComparisonEvalAffinityMatched {
		t.Errorf("expected 'matched' for mentioned eval with unmatched paths, got %q", got)
	}
	if got := DetermineAffinity(nil, "", []string{"pkg/controller/run.go"}, false, true); got != v1alpha1.ComparisonEvalAffinityMatched {
		t.Errorf("expected 'matched' for mentioned eval with empty paths, got %q", got)
	}
}

func TestSpecPatterns(t *testing.T) {
	tests := []struct {
		spec string
		want []string
	}{
		{"bench/tasks/fix-pod/task.yaml", []string{"bench/tasks/fix-pod/task.yaml", "bench/tasks/fix-pod/**"}},
		{"./bench\\tasks\\fix-pod\\task.yaml", []string{"bench/tasks/fix-pod/task.yaml", "bench/tasks/fix-pod/**"}},
		{"evals/docs_comprehension.py@readme_comprehension", []string{"evals/docs_comprehension.py", "evals/**"}},
		{"docs.py@eval", []string{"docs.py"}},
		{"", nil},
		{"   ", nil},
		{"@task_fn", nil},
		{"terminal-bench/regex-log", nil},
		{"inspect_evals/mmlu", nil},
		{"alpha-prebuilt", nil},
		{"/abs/path/task.yaml", nil},
		{"../escape/task.yaml", nil},
		{"bench/../other/task.yaml", nil},
		{"https://example.com/task.yaml", nil},
		{"alpine:3.21", nil},
		{"bench/tasks/foo/", nil},
		{"bench/tasks/.hidden", nil},
		{"bench/tasks/*.yaml", nil},
	}

	for _, tc := range tests {
		if got := SpecPatterns(tc.spec); !slices.Equal(got, tc.want) {
			t.Errorf("SpecPatterns(%q) = %v, want %v", tc.spec, got, tc.want)
		}
	}
}

func TestDetermineAffinity_SpecMatching(t *testing.T) {
	tests := []struct {
		name         string
		paths        []string
		spec         string
		changedFiles []string
		truncated    bool
		want         string
	}{
		{"spec file directly", nil, "bench/tasks/fix-pod/task.yaml", []string{"bench/tasks/fix-pod/task.yaml"}, false, v1alpha1.ComparisonEvalAffinityMatched},
		{"sibling in spec dir", nil, "bench/tasks/fix-pod/task.yaml", []string{"bench/tasks/fix-pod/verify.sh"}, false, v1alpha1.ComparisonEvalAffinityMatched},
		{"nested in spec dir", nil, "bench/tasks/fix-pod/task.yaml", []string{"bench/tasks/fix-pod/manifests/deploy.yaml"}, false, v1alpha1.ComparisonEvalAffinityMatched},
		{"shared prefix sibling dir", nil, "bench/tasks/fix-pod/task.yaml", []string{"bench/tasks/fix-pod-2/task.yaml"}, false, v1alpha1.ComparisonEvalAffinityAlways},
		{"strips @selector", nil, "evals/docs_comprehension.py@readme_comprehension", []string{"evals/datasets/questions.jsonl"}, false, v1alpha1.ComparisonEvalAffinityMatched},
		{"truncated empty paths stays always", nil, "bench/tasks/fix-pod/task.yaml", []string{"unrelated.go"}, true, v1alpha1.ComparisonEvalAffinityAlways},
		{"non-file spec ignored", nil, "terminal-bench/regex-log", []string{"terminal-bench/other/task.toml"}, false, v1alpha1.ComparisonEvalAffinityAlways},
		{"explicit paths matches via spec", []string{"docs/**"}, "bench/tasks/fix-pod/task.yaml", []string{"bench/tasks/fix-pod/verify.sh"}, false, v1alpha1.ComparisonEvalAffinityMatched},
		{"explicit paths unmatched when neither matches", []string{"docs/**"}, "bench/tasks/fix-pod/task.yaml", []string{"pkg/controller/run.go"}, false, v1alpha1.ComparisonEvalAffinityUnmatched},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := DetermineAffinity(tc.paths, tc.spec, tc.changedFiles, tc.truncated, false); got != tc.want {
				t.Errorf("DetermineAffinity(%v, %q, %v, %v, false) = %q, want %q", tc.paths, tc.spec, tc.changedFiles, tc.truncated, got, tc.want)
			}
		})
	}
}

func TestMentionedEvals(t *testing.T) {
	manifestIDs := []string{
		"kube-agents/session-stop-fanout-reaches-card",
		"kube-agents/foo-bar",
		"terminal-bench/fix-code-vulnerability",
		"terminal-bench/fix-code-vulnerability/oracle",
		"suite-a/shared-eval-name",
		"suite-b/shared-eval-name",
		"suite-a/test",
		"suite-a/basic",
		"foo",
	}

	tests := []struct {
		name  string
		title string
		body  string
		want  []string
	}{
		{
			name:  "full ID case-insensitive with backticks and punctuation",
			title: "Fix `KUBE-AGENTS/FOO-BAR` regression.",
			want:  []string{"kube-agents/foo-bar"},
		},
		{
			name: "full ID in quotes and markdown link",
			body: "Targets \"kube-agents/foo-bar\" and [eval](https://dev.dotevals.com/evals/suite-a/shared-eval-name).",
			want: []string{"kube-agents/foo-bar", "suite-a/shared-eval-name"},
		},
		{
			name:  "unique long trailing suffix in title or body",
			title: "fix fanout for session-stop-fanout-reaches-card",
			want:  []string{"kube-agents/session-stop-fanout-reaches-card"},
		},
		{
			name: "ambiguous or short suffixes ignored unless full ID named",
			body: "Investigating shared-eval-name flakes in basic test; fixes `suite-a/basic`.",
			want: []string{"suite-a/basic"},
		},
		{
			name:  "slash boundaries reject oracle prefix, wrong suite, and file paths",
			title: "Fix terminal-bench/fix-code-vulnerability/oracle",
			body:  "Touched other-suite/session-stop-fanout-reaches-card and pkg/foo/bar.go.",
			want:  []string{"terminal-bench/fix-code-vulnerability/oracle"},
		},
		{
			name:  "substring inside unrelated identifier does not match",
			title: "Refactor foobar and foo-bar_baz and myfoo",
			body:  "Also session-stop-fanout-reaches-card2 and my-kube-agents/foo-bar.",
			want:  nil,
		},
		{
			name: "exact short full ID matches on token boundary",
			body: "Targets `foo` specifically.",
			want: []string{"foo"},
		},
		{
			name: "commit message and unified diff patch lines match while substrings do not",
			body: strings.Join([]string{
				"test(eval): fix session-stop-fanout-reaches-card",
				PatchText("@@ -1,4 +1,5 @@\n-kube-agents/foo-bar\n+suite-a/basic\n--foo\n+foobar\n+my_session-stop-fanout-reaches-card_v2"),
			}, "\n"),
			want: []string{"kube-agents/session-stop-fanout-reaches-card", "kube-agents/foo-bar", "suite-a/basic"},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := MentionedEvals(manifestIDs, tc.title, tc.body)
			var gotIDs []string
			for _, id := range manifestIDs {
				if got[id] {
					gotIDs = append(gotIDs, id)
				}
			}
			if !slices.Equal(gotIDs, tc.want) {
				t.Errorf("MentionedEvals(title=%q, body=%q) = %v, want %v", tc.title, tc.body, gotIDs, tc.want)
			}
		})
	}
}

func TestValidatePattern(t *testing.T) {
	if err := ValidatePattern("docs/**"); err != nil {
		t.Errorf("expected valid pattern, got %v", err)
	}
	if err := ValidatePattern("{docs/**,evals/**}"); err != nil {
		t.Errorf("expected valid pattern, got %v", err)
	}
	if err := ValidatePattern("[a-z"); err == nil {
		t.Errorf("expected error for unclosed bracket pattern")
	}
}

func TestComputeFilesHash(t *testing.T) {
	files1 := []string{"docs/api.md", "README.md", "pkg/controller/run.go"}
	files2 := []string{"README.md", "pkg/controller/run.go", "docs/api.md"} // different order

	hash1 := ComputeFilesHash(files1)
	hash2 := ComputeFilesHash(files2)

	if !strings.HasPrefix(hash1, "sha256:") {
		t.Errorf("expected sha256 prefix, got %q", hash1)
	}
	if hash1 != hash2 {
		t.Errorf("expected order-independent hash equality, got %q vs %q", hash1, hash2)
	}
}
