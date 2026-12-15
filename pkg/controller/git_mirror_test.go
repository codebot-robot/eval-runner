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

package controller

import (
	"testing"

	"github.com/gke-labs/eval-runner/pkg/discovery"
)

func TestGitMirrorRepoKey(t *testing.T) {
	keyA, err := GitMirrorRepoKey("https://github.com/gke-labs/eval-runner")
	keyB, errB := GitMirrorRepoKey("https://GITHUB.COM/gke-labs/eval-runner.git/")
	if err != nil || errB != nil || keyA != keyB {
		t.Fatalf("equivalent URLs = (%q, %v) vs (%q, %v)", keyA, err, keyB, errB)
	}
	if keyOther, err := GitMirrorRepoKey("https://github.com/gke-labs/eval_runner"); err != nil || keyA == keyOther {
		t.Errorf("distinct URLs collided: err=%v keyA=%q keyOther=%q", err, keyA, keyOther)
	}
	for _, invalidURL := range []string{"", "   ", "--upload-pack=evil", "https://example.com/repo" + string(rune(0x0a))} {
		if _, err := GitMirrorRepoKey(invalidURL); err == nil {
			t.Errorf("expected error for invalid URL %q", invalidURL)
		}
	}
}

func TestGitMirrorValidation(t *testing.T) {
	for _, invalidCommit := range []string{"", "--all", "main..HEAD", "HEAD@{0}", "bad.lock", "a b"} {
		if err := validateGitMirrorCommit(invalidCommit); err == nil {
			t.Errorf("expected error for invalid commit %q", invalidCommit)
		}
	}
	if err := validateGitMirrorCommit("0123456789abcdef0123456789abcdef01234567"); err != nil {
		t.Errorf("unexpected error for valid commit SHA: %v", err)
	}
	for _, invalidPath := range []string{"", ".", "..", "../outside", "/etc/passwd", "-flag", ":(exclude)foo"} {
		if _, err := validateGitMirrorRelativePath(invalidPath); err == nil {
			t.Errorf("expected error for invalid path %q", invalidPath)
		}
	}
	if got, err := validateGitMirrorRelativePath("./sub/file.txt"); err != nil || got != "sub/file.txt" {
		t.Errorf("validateGitMirrorRelativePath = (%q, %v), want (%q, nil)", got, err, "sub/file.txt")
	}
	for _, invalidDirectory := range []string{"", " ", ".", "..", "/", "../repo", "-rf", "/repo\n"} {
		if _, err := validateSandboxExtractDirectory(invalidDirectory); err == nil {
			t.Errorf("expected error for invalid target directory %q", invalidDirectory)
		}
	}
	if got, err := validateSandboxExtractDirectory(discovery.SandboxRepoDirectory + "/"); err != nil || got != discovery.SandboxRepoDirectory {
		t.Errorf("validateSandboxExtractDirectory = (%q, %v), want (%q, nil)", got, err, discovery.SandboxRepoDirectory)
	}
}
