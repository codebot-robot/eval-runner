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
	scriptV1 := [2]string{"100755 blob 3333333333333333333333333333333333333333", ".evals/build-images.sh"}
	scriptV2 := [2]string{"100755 blob 4444444444444444444444444444444444444444", ".evals/build-images.sh"}
	docsV1 := [2]string{"100644 blob 1111111111111111111111111111111111111111", "docs/README.md"}
	docsV2 := [2]string{"100644 blob 2222222222222222222222222222222222222222", "docs/README.md"}
	defaultPatterns := []string{"pkg/**", "images/*/Dockerfile"}
	baseEntries := [][2]string{mainGo, dockerfile, scriptV1, docsV1}
	basePrebuild := v1alpha1.ManifestPrebuild{
		Image:   "builder:v1",
		Command: []string{"bash", ".evals/build-images.sh"},
		Paths:   defaultPatterns,
	}

	baseHashes, err := ComputePrebuildInputHashes(lsTreeBytes(baseEntries...), map[string]v1alpha1.ManifestPrebuild{
		"images":   basePrebuild,
		"unscoped": {Image: "builder:v1", Command: []string{"bash", ".evals/build-images.sh"}},
	})
	if err != nil {
		t.Fatalf("ComputePrebuildInputHashes(base): %v", err)
	}
	if _, exists := baseHashes["unscoped"]; exists || len(baseHashes["images"]) != 64 {
		t.Fatalf("unexpected base hashes: %+v", baseHashes)
	}

	if emptyHashes, err := ComputePrebuildInputHashes(lsTreeBytes(baseEntries...), map[string]v1alpha1.ManifestPrebuild{
		"unscoped": {Image: "builder:v1", Command: []string{"bash", ".evals/build-images.sh"}},
	}); err != nil || emptyHashes != nil {
		t.Fatalf("ComputePrebuildInputHashes(unscoped) = (%+v, %v), want (nil, nil)", emptyHashes, err)
	}

	cases := []struct {
		name     string
		entries  [][2]string
		prebuild v1alpha1.ManifestPrebuild
		wantSame bool
	}{
		{"docs-only change and reordered", [][2]string{docsV2, dockerfile, scriptV1, mainGo}, basePrebuild, true},
		{"overlapping patterns", baseEntries, v1alpha1.ManifestPrebuild{Image: basePrebuild.Image, Command: basePrebuild.Command, Paths: []string{"pkg/**", "pkg/server/**", "./images/*/Dockerfile"}}, true},
		{"script also listed in paths is deduplicated", baseEntries, v1alpha1.ManifestPrebuild{Image: basePrebuild.Image, Command: basePrebuild.Command, Paths: []string{"pkg/**", "images/*/Dockerfile", ".evals/build-images.sh"}}, true},
		{"script glob also listed in paths is deduplicated", baseEntries, v1alpha1.ManifestPrebuild{Image: basePrebuild.Image, Command: basePrebuild.Command, Paths: []string{"pkg/**", "images/*/Dockerfile", ".evals/**"}}, true},
		{"image changed", baseEntries, v1alpha1.ManifestPrebuild{Image: "builder:v2", Command: basePrebuild.Command, Paths: defaultPatterns}, false},
		{"command changed", baseEntries, v1alpha1.ManifestPrebuild{Image: basePrebuild.Image, Command: []string{"bash", "-x", ".evals/build-images.sh"}, Paths: defaultPatterns}, false},
		{"command argument boundaries preserved", baseEntries, v1alpha1.ManifestPrebuild{Image: basePrebuild.Image, Command: []string{"bash .evals/build-images.sh"}, Paths: defaultPatterns}, false},
		{"command script content changed", [][2]string{mainGo, dockerfile, scriptV2, docsV1}, basePrebuild, false},
		{"matched blob changed", [][2]string{{"100644 blob cccccccccccccccccccccccccccccccccccccccc", mainGo[1]}, dockerfile, scriptV1}, basePrebuild, false},
		{"matched mode changed", [][2]string{{"100755 blob aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", mainGo[1]}, dockerfile, scriptV1}, basePrebuild, false},
		{"matched file deleted", [][2]string{mainGo, scriptV1}, basePrebuild, false},
		{"zero path matches", [][2]string{docsV1}, v1alpha1.ManifestPrebuild{Image: basePrebuild.Image, Command: basePrebuild.Command, Paths: []string{"nonexistent/**"}}, false},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			hashes, err := ComputePrebuildInputHashes(lsTreeBytes(testCase.entries...), map[string]v1alpha1.ManifestPrebuild{
				"images": testCase.prebuild,
			})
			if err != nil {
				t.Fatalf("ComputePrebuildInputHashes: %v", err)
			}
			got := hashes["images"]
			if len(got) != 64 {
				t.Fatalf("hash length = %d, want 64 (%q)", len(got), got)
			}
			if testCase.wantSame && got != baseHashes["images"] {
				t.Errorf("hash = %q, want %q", got, baseHashes["images"])
			} else if !testCase.wantSame && got == baseHashes["images"] {
				t.Errorf("expected hash to differ from base %q", baseHashes["images"])
			}
		})
	}

	t.Run("dot-slash script argument normalized and deduplicated", func(t *testing.T) {
		dotSlash := v1alpha1.ManifestPrebuild{Image: "builder:v1", Command: []string{"./.evals/build-images.sh"}, Paths: defaultPatterns}
		withExplicitPath := v1alpha1.ManifestPrebuild{Image: "builder:v1", Command: []string{"./.evals/build-images.sh"}, Paths: []string{"pkg/**", "images/*/Dockerfile", ".evals/build-images.sh"}}

		hashV1, err := ComputePrebuildInputHashes(lsTreeBytes(baseEntries...), map[string]v1alpha1.ManifestPrebuild{"images": dotSlash})
		if err != nil {
			t.Fatalf("ComputePrebuildInputHashes(v1): %v", err)
		}
		hashV2, err := ComputePrebuildInputHashes(lsTreeBytes(mainGo, dockerfile, scriptV2, docsV1), map[string]v1alpha1.ManifestPrebuild{"images": dotSlash})
		if err != nil {
			t.Fatalf("ComputePrebuildInputHashes(v2): %v", err)
		}
		hashDeduplicated, err := ComputePrebuildInputHashes(lsTreeBytes(baseEntries...), map[string]v1alpha1.ManifestPrebuild{"images": withExplicitPath})
		if err != nil {
			t.Fatalf("ComputePrebuildInputHashes(explicit): %v", err)
		}
		if hashV1["images"] == hashV2["images"] {
			t.Errorf("expected hash to change when ./.evals/build-images.sh changed")
		}
		if hashV1["images"] != hashDeduplicated["images"] {
			t.Errorf("deduplicated hash = %q, want %q", hashDeduplicated["images"], hashV1["images"])
		}
	})

	t.Run("absolute path and glob metacharacters in command", func(t *testing.T) {
		prebuild := v1alpha1.ManifestPrebuild{Image: "builder:v1", Command: []string{"/bin/bash", "-c", "if [ -f /docs/README.md ]; then true; fi", "/docs/README.md"}, Paths: defaultPatterns}
		hashV1, err := ComputePrebuildInputHashes(lsTreeBytes(mainGo, dockerfile, docsV1), map[string]v1alpha1.ManifestPrebuild{"images": prebuild})
		if err != nil {
			t.Fatalf("ComputePrebuildInputHashes(v1): %v", err)
		}
		hashV2, err := ComputePrebuildInputHashes(lsTreeBytes(mainGo, dockerfile, docsV2), map[string]v1alpha1.ManifestPrebuild{"images": prebuild})
		if err != nil {
			t.Fatalf("ComputePrebuildInputHashes(v2): %v", err)
		}
		if hashV1["images"] != hashV2["images"] {
			t.Errorf("absolute path argument matched repo file: %q != %q", hashV1["images"], hashV2["images"])
		}
	})

	if _, err := ParseGitLSTreeNullDelimited([]byte("missing-tab\x00")); err == nil {
		t.Errorf("expected error for malformed ls-tree entry")
	}
	if _, err := ParseGitLSTreeNullDelimited(lsTreeBytes([2]string{"100644 blob", "missing-sha.go"})); err == nil {
		t.Errorf("expected error for malformed ls-tree header")
	}
	if _, err := ComputePrebuildInputHash(nil, v1alpha1.ManifestPrebuild{Paths: []string{"[unclosed"}}); err == nil {
		t.Errorf("expected error for invalid glob pattern")
	}
}
