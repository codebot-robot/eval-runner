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

package discovery

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func lsTreeBytes(entries ...[2]string) []byte {
	var buffer bytes.Buffer
	for _, entry := range entries {
		buffer.WriteString(entry[0])
		buffer.WriteByte('\t')
		buffer.WriteString(entry[1])
		buffer.WriteByte(0)
	}
	return buffer.Bytes()
}

func TestComputePrebuildInputHashes(t *testing.T) {
	mainGo := [2]string{"100644 blob aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "pkg/server/main.go"}
	dockerfile := [2]string{"100644 blob bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", "images/api/Dockerfile"}
	docsV1 := [2]string{"100644 blob 1111111111111111111111111111111111111111", "docs/README.md"}
	docsV2 := [2]string{"100644 blob 2222222222222222222222222222222222222222", "docs/README.md"}
	defaultPatterns := []string{"pkg/**", "images/*/Dockerfile"}

	baseHashes, err := ComputePrebuildInputHashes(lsTreeBytes(mainGo, dockerfile, docsV1), map[string]v1alpha1.ManifestPrebuild{
		"images":   {Image: "builder:v1", Command: []string{"./build.sh"}, Paths: defaultPatterns},
		"unscoped": {Image: "builder:v1", Command: []string{"./other.sh"}},
	})
	if err != nil {
		t.Fatalf("ComputePrebuildInputHashes(base): %v", err)
	}
	if _, exists := baseHashes["unscoped"]; exists || len(baseHashes["images"]) != 64 {
		t.Fatalf("unexpected base hashes: %+v", baseHashes)
	}

	emptySum := sha256.Sum256(nil)
	cases := []struct {
		name     string
		entries  [][2]string
		patterns []string
		wantSame bool
		wantHash string
	}{
		{"docs-only change and reordered", [][2]string{docsV2, dockerfile, mainGo}, defaultPatterns, true, ""},
		{"overlapping patterns", [][2]string{mainGo, dockerfile, docsV1}, []string{"pkg/**", "pkg/server/**", "./images/*/Dockerfile"}, true, ""},
		{"matched blob changed", [][2]string{{"100644 blob cccccccccccccccccccccccccccccccccccccccc", mainGo[1]}, dockerfile}, defaultPatterns, false, ""},
		{"matched mode changed", [][2]string{{"100755 blob aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", mainGo[1]}, dockerfile}, defaultPatterns, false, ""},
		{"matched file deleted", [][2]string{mainGo}, defaultPatterns, false, ""},
		{"zero matches", [][2]string{docsV1}, []string{"nonexistent/**"}, false, hex.EncodeToString(emptySum[:])},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			hashes, err := ComputePrebuildInputHashes(lsTreeBytes(testCase.entries...), map[string]v1alpha1.ManifestPrebuild{
				"images": {Image: "builder:v1", Command: []string{"./build.sh"}, Paths: testCase.patterns},
			})
			if err != nil {
				t.Fatalf("ComputePrebuildInputHashes: %v", err)
			}
			got := hashes["images"]
			if testCase.wantHash != "" && got != testCase.wantHash {
				t.Errorf("hash = %q, want %q", got, testCase.wantHash)
			} else if testCase.wantSame && got != baseHashes["images"] {
				t.Errorf("hash = %q, want %q", got, baseHashes["images"])
			} else if !testCase.wantSame && testCase.wantHash == "" && got == baseHashes["images"] {
				t.Errorf("expected hash to differ from base %q", baseHashes["images"])
			}
		})
	}

	if _, err := ParseGitLSTreeNullDelimited([]byte("missing-tab\x00")); err == nil {
		t.Errorf("expected error for malformed ls-tree entry")
	}
	if _, err := ParseGitLSTreeNullDelimited(lsTreeBytes([2]string{"100644 blob", "missing-sha.go"})); err == nil {
		t.Errorf("expected error for malformed ls-tree header")
	}
	if _, err := ComputePrebuildInputHash(nil, []string{"[unclosed"}); err == nil {
		t.Errorf("expected error for invalid glob pattern")
	}
}
