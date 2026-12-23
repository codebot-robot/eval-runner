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
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func TestParseRepositoryConfig(t *testing.T) {
	validCases := []struct {
		name           string
		input          string
		wantMinSamples int
	}{
		{name: "empty", input: ""},
		{name: "comment only", input: "# optional repo policy"},
		{name: "empty object", input: "{}"},
		{name: "empty pullRequests", input: "pullRequests: {}"},
		{name: "matchedEvals floor 3", input: `pullRequests:
  matchedEvals:
    minSamples: 3`, wantMinSamples: 3},
		{name: "min bound", input: "pullRequests: { matchedEvals: { minSamples: 1 } }", wantMinSamples: 1},
		{name: "max bound", input: "pullRequests: { matchedEvals: { minSamples: 64 } }", wantMinSamples: v1alpha1.MaxPullRequestEvalSamples},
	}

	for _, testCase := range validCases {
		t.Run("valid/"+testCase.name, func(t *testing.T) {
			config, err := ParseRepositoryConfig([]byte(testCase.input))
			if err != nil {
				t.Fatalf("ParseRepositoryConfig() unexpected error: %v", err)
			}
			if got := config.MatchedEvalMinSamples(); got != testCase.wantMinSamples {
				t.Errorf("MatchedEvalMinSamples() = %d, want %d", got, testCase.wantMinSamples)
			}
		})
	}

	invalidCases := []struct {
		name  string
		input []byte
	}{
		{name: "malformed YAML", input: []byte("pullRequests: [unclosed")},
		{name: "non-object scalar", input: []byte("hello")},
		{name: "unknown top-level field", input: []byte("unknownField: true")},
		{name: "unknown pullRequests field", input: []byte("pullRequests: { unknown: 1 }")},
		{name: "unknown matchedEvals field", input: []byte("pullRequests: { matchedEvals: { minSample: 3 } }")},
		{name: "duplicate keys", input: []byte(`pullRequests:
  matchedEvals:
    minSamples: 2
    minSamples: 3`)},
		{name: "non-integer minSamples", input: []byte(`pullRequests: { matchedEvals: { minSamples: "3" } }`)},
		{name: "float minSamples", input: []byte("pullRequests: { matchedEvals: { minSamples: 2.5 } }")},
		{name: "zero minSamples", input: []byte("pullRequests: { matchedEvals: { minSamples: 0 } }")},
		{name: "negative minSamples", input: []byte("pullRequests: { matchedEvals: { minSamples: -2 } }")},
		{name: "above max minSamples", input: []byte("pullRequests: { matchedEvals: { minSamples: 65 } }")},
		{name: "oversized config", input: bytes.Repeat([]byte(" "), int(MaxRepositoryConfigBytes)+1)},
	}

	for _, testCase := range invalidCases {
		t.Run("invalid/"+testCase.name, func(t *testing.T) {
			if _, err := ParseRepositoryConfig(testCase.input); err == nil {
				t.Errorf("ParseRepositoryConfig(%q) succeeded, want error", string(testCase.input))
			}
		})
	}

	invalidFloor := 0
	manifestWithInvalidConfig := &v1alpha1.Manifest{
		Evals:  []v1alpha1.ManifestEval{{ID: "smoke", Spec: "a.py@t"}},
		Config: &v1alpha1.RepositoryConfig{PullRequests: &v1alpha1.PullRequestPolicy{MatchedEvals: &v1alpha1.PullRequestEvalPolicy{MinSamples: &invalidFloor}}},
	}
	if err := ValidateManifest(manifestWithInvalidConfig); err == nil {
		t.Errorf("ValidateManifest with out-of-range Config succeeded, want error")
	}
}

func TestDiscoveryCommand_RepositoryConfigStaging(t *testing.T) {
	manifestBody := `evals:
  - id: smoke
    spec: a.py@t
`
	yamlConfig := `pullRequests:
  matchedEvals:
    minSamples: 3
`
	ymlConfig := `pullRequests:
  matchedEvals:
    minSamples: 5
`

	cases := []struct {
		name           string
		files          map[string]string
		brokenSymlink  string
		wantStaged     bool
		wantMinSamples int
		wantExit       int
	}{
		{name: "absent config", files: map[string]string{".evals/manifest.yaml": manifestBody}},
		{name: "config.yaml staged", files: map[string]string{".evals/manifest.yaml": manifestBody, ".evals/config.yaml": yamlConfig}, wantStaged: true, wantMinSamples: 3},
		{name: "config.yaml beats config.yml", files: map[string]string{".evals/manifest.yaml": manifestBody, ".evals/config.yaml": yamlConfig, ".evals/config.yml": ymlConfig}, wantStaged: true, wantMinSamples: 3},
		{name: "config.yml fallback", files: map[string]string{".evals/manifest.yaml": manifestBody, ".evals/config.yml": ymlConfig}, wantStaged: true, wantMinSamples: 5},
		{name: "staged before harbor 127 exit", files: map[string]string{".evals/config.yaml": yamlConfig}, wantStaged: true, wantMinSamples: 3, wantExit: 127},
		{name: "broken symlink fails without fallback", files: map[string]string{".evals/manifest.yaml": manifestBody, ".evals/config.yml": ymlConfig}, brokenSymlink: ".evals/config.yaml", wantExit: 1},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			repoDir := t.TempDir()
			for relPath, content := range testCase.files {
				writeTestFile(t, filepath.Join(repoDir, relPath), content)
			}
			if testCase.brokenSymlink != "" {
				if err := os.Symlink("does-not-exist", filepath.Join(repoDir, testCase.brokenSymlink)); err != nil {
					t.Fatalf("create symlink: %v", err)
				}
			}

			outDir := filepath.Join(t.TempDir(), "out")
			outFile := filepath.Join(outDir, DiscoveryManifestFilename)
			configOutFile := filepath.Join(outDir, DiscoveryConfigFilename)

			command := exec.Command("sh", "-c", discoveryCommand(outDir, outFile, configOutFile))
			command.Dir = repoDir
			err := command.Run()
			if testCase.wantExit != 0 {
				var exitErr *exec.ExitError
				if !errors.As(err, &exitErr) || exitErr.ExitCode() != testCase.wantExit {
					t.Fatalf("got err=%v, want exit code %d", err, testCase.wantExit)
				}
				if !testCase.wantStaged {
					return
				}
			} else if err != nil {
				t.Fatalf("discoveryCommand failed: %v", err)
			}

			data, readErr := os.ReadFile(configOutFile)
			if !testCase.wantStaged {
				if !errors.Is(readErr, os.ErrNotExist) {
					t.Fatalf("expected no staged config file, got err=%v", readErr)
				}
				return
			}
			if readErr != nil {
				t.Fatalf("read staged config: %v", readErr)
			}
			config, parseErr := ParseRepositoryConfig(data)
			if parseErr != nil {
				t.Fatalf("ParseRepositoryConfig: %v", parseErr)
			}
			if got := config.MatchedEvalMinSamples(); got != testCase.wantMinSamples {
				t.Errorf("MatchedEvalMinSamples() = %d, want %d", got, testCase.wantMinSamples)
			}
		})
	}
}
