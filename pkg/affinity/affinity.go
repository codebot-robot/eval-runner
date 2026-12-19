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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"path"
	"sort"
	"strings"

	"github.com/bmatcuk/doublestar/v4"
	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

// Normalize normalizes a file path or glob pattern:
// - converts backslashes to forward slashes
// - strips leading "./" prefixes
// - preserves case sensitivity
func Normalize(p string) string {
	p = strings.ReplaceAll(p, "\\", "/")
	for strings.HasPrefix(p, "./") || strings.HasPrefix(p, "/") {
		if strings.HasPrefix(p, "./") {
			p = strings.TrimPrefix(p, "./")
		} else if strings.HasPrefix(p, "/") {
			p = strings.TrimPrefix(p, "/")
		}
	}
	return p
}

// ValidatePattern validates that pattern is a valid glob pattern under doublestar syntax.
func ValidatePattern(pattern string) error {
	norm := Normalize(pattern)
	if !doublestar.ValidatePattern(norm) {
		return fmt.Errorf("invalid glob pattern %q", pattern)
	}
	return nil
}

// Match reports whether name matches the repository-relative pattern.
// Both pattern and name are normalized (forward slashes, stripped leading "./", case-sensitive).
func Match(pattern, name string) (bool, error) {
	normPattern := Normalize(pattern)
	normName := Normalize(name)
	return doublestar.Match(normPattern, normName)
}

// MatchAny reports whether any of the patterns matches any of the candidate file paths.
func MatchAny(patterns []string, files []string) bool {
	for _, pat := range patterns {
		normPat := Normalize(pat)
		for _, f := range files {
			normFile := Normalize(f)
			matched, err := doublestar.Match(normPat, normFile)
			if err != nil {
				continue
			}
			if matched {
				return true
			}
		}
	}
	return false
}

// SpecPatterns extracts implicit repository-relative glob patterns from an eval's spec.
// Trailing framework selectors (such as "@task_fn") are stripped.
// For a file inside a directory, it returns patterns matching the file and its enclosing
// directory (dir/**). For a file at the repository root, it returns only the file itself.
// Empty, absolute, traversal, URI, glob, or non-file specs return nil.
func SpecPatterns(spec string) []string {
	raw := strings.TrimSpace(spec)
	if raw == "" {
		return nil
	}
	for _, character := range raw {
		if character < 0x20 || character == 0x7f {
			return nil
		}
	}
	raw = strings.ReplaceAll(raw, "\\", "/")
	lastSlash := strings.LastIndex(raw, "/")
	if at := strings.Index(raw[lastSlash+1:], "@"); at >= 0 {
		raw = raw[:lastSlash+1+at]
	}
	raw = strings.TrimSpace(raw)
	if raw == "" ||
		strings.Contains(raw, ":") ||
		strings.HasPrefix(raw, "/") ||
		strings.HasSuffix(raw, "/") ||
		strings.ContainsAny(raw, "*?[{") {
		return nil
	}
	segments := strings.Split(raw, "/")
	for _, segment := range segments {
		if segment == ".." {
			return nil
		}
	}
	if segments[len(segments)-1] == "." {
		return nil
	}
	cleaned := path.Clean(raw)
	if cleaned == "." || strings.HasPrefix(cleaned, "-") {
		return nil
	}
	base := path.Base(cleaned)
	ext := path.Ext(base)
	if ext == "" || ext == "." || ext == base {
		return nil
	}
	dir := path.Dir(cleaned)
	if dir == "." {
		return []string{cleaned}
	}
	return []string{cleaned, dir + "/**"}
}

// DetermineAffinity computes the affinity label for an eval:
//   - When explicit taskPaths are empty: "matched" if the eval's spec path or enclosing
//     directory matches a changed file, otherwise "always" (workdir is not implied).
//   - When explicit taskPaths are declared: "matched" if changed files exceeded the cap
//     (truncated == true) or any declared pattern or spec pattern matches a changed file,
//     otherwise "unmatched".
func DetermineAffinity(taskPaths []string, spec string, changedFiles []string, truncated bool) string {
	specPatterns := SpecPatterns(spec)
	if len(taskPaths) == 0 {
		if len(specPatterns) > 0 && MatchAny(specPatterns, changedFiles) {
			return v1alpha1.ComparisonEvalAffinityMatched
		}
		return v1alpha1.ComparisonEvalAffinityAlways
	}
	if truncated {
		return v1alpha1.ComparisonEvalAffinityMatched
	}
	if MatchAny(taskPaths, changedFiles) || (len(specPatterns) > 0 && MatchAny(specPatterns, changedFiles)) {
		return v1alpha1.ComparisonEvalAffinityMatched
	}
	return v1alpha1.ComparisonEvalAffinityUnmatched
}

// ComputeFilesHash returns the sha256 checksum (in sha256:<hex> format) of the sorted list of changed files.
func ComputeFilesHash(files []string) string {
	sortedFiles := make([]string, len(files))
	for i, f := range files {
		sortedFiles[i] = Normalize(f)
	}
	sort.Strings(sortedFiles)
	joined := strings.Join(sortedFiles, "\n")
	h := sha256.Sum256([]byte(joined))
	return "sha256:" + hex.EncodeToString(h[:])
}
