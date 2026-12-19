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
	"unicode"
	"unicode/utf8"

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

const minMentionSuffixLength = 8

func isTokenChar(r rune) bool {
	return unicode.IsLetter(r) || unicode.IsDigit(r) || r == '_' || r == '-'
}

// containsToken reports whether lowercase needle appears in lowercase text on
// token boundaries. Right boundaries disallow token characters and "/"; left
// boundaries disallow token characters and also disallow "/" unless needle
// itself is a multi-segment ID containing "/".
func containsToken(text, needle string) bool {
	if needle == "" || len(needle) > len(text) {
		return false
	}
	allowLeadingSlash := strings.Contains(needle, "/")
	for offset := 0; offset <= len(text)-len(needle); {
		idx := strings.Index(text[offset:], needle)
		if idx < 0 {
			return false
		}
		start := offset + idx
		end := start + len(needle)

		leftOK := start == 0
		if !leftOK {
			prev, _ := utf8.DecodeLastRuneInString(text[:start])
			leftOK = !isTokenChar(prev) && (prev != '/' || allowLeadingSlash)
		}
		rightOK := end == len(text)
		if !rightOK {
			next, _ := utf8.DecodeRuneInString(text[end:])
			rightOK = !isTokenChar(next) && next != '/'
		}
		if leftOK && rightOK {
			return true
		}

		_, width := utf8.DecodeRuneInString(text[start:])
		offset = start + width
	}
	return false
}

// PatchText strips unified diff line markers ("+", "-", " ") from patch lines
// so eval IDs at column 0 of deleted lines still sit on token boundaries.
func PatchText(patch string) string {
	if patch == "" {
		return ""
	}
	lines := strings.Split(patch, "\n")
	for i, line := range lines {
		if len(line) == 0 || strings.HasPrefix(line, "@@") || strings.HasPrefix(line, "+++ ") || strings.HasPrefix(line, "--- ") {
			continue
		}
		switch line[0] {
		case '+', '-', ' ':
			lines[i] = line[1:]
		}
	}
	return strings.Join(lines, "\n")
}

func containsTokenAny(texts []string, needle string) bool {
	for _, text := range texts {
		if containsToken(text, needle) {
			return true
		}
	}
	return false
}

// MentionedEvals returns the set of manifest eval IDs explicitly mentioned in
// any of texts (such as PR title, description, commit messages, or diff patches),
// matched case-insensitively on token boundaries.
//
// Each eval's full ID is matched on token boundaries. When an eval ID has a suite
// prefix separated by "/", its trailing segment is also matched if it is at least
// minMentionSuffixLength runes long and unique across evalIDs (not colliding with
// another eval's full ID or trailing segment).
func MentionedEvals(evalIDs []string, texts ...string) map[string]bool {
	if len(evalIDs) == 0 {
		return nil
	}
	lowerTexts := make([]string, 0, len(texts))
	for _, text := range texts {
		if strings.TrimSpace(text) != "" {
			lowerTexts = append(lowerTexts, strings.ToLower(text))
		}
	}
	if len(lowerTexts) == 0 {
		return nil
	}

	fullIDs := make(map[string]struct{}, len(evalIDs))
	suffixCounts := make(map[string]int, len(evalIDs))
	for _, evalID := range evalIDs {
		lowerID := strings.ToLower(strings.TrimSpace(evalID))
		if lowerID == "" {
			continue
		}
		if _, seen := fullIDs[lowerID]; seen {
			continue
		}
		fullIDs[lowerID] = struct{}{}
		if slash := strings.LastIndex(lowerID, "/"); slash >= 0 {
			if suffix := lowerID[slash+1:]; suffix != "" {
				suffixCounts[suffix]++
			}
		}
	}

	var mentioned map[string]bool
	for _, evalID := range evalIDs {
		lowerID := strings.ToLower(strings.TrimSpace(evalID))
		if lowerID == "" {
			continue
		}
		matched := containsTokenAny(lowerTexts, lowerID)
		if !matched {
			if slash := strings.LastIndex(lowerID, "/"); slash >= 0 {
				suffix := lowerID[slash+1:]
				if _, collidesWithFull := fullIDs[suffix]; !collidesWithFull &&
					utf8.RuneCountInString(suffix) >= minMentionSuffixLength &&
					suffixCounts[suffix] == 1 {
					matched = containsTokenAny(lowerTexts, suffix)
				}
			}
		}
		if matched {
			if mentioned == nil {
				mentioned = make(map[string]bool)
			}
			mentioned[evalID] = true
		}
	}
	return mentioned
}

// DetermineAffinity computes the affinity label for an eval:
//   - When explicitly mentioned in PR metadata, commit messages, or diff patches (mentioned == true): "matched".
//   - When explicit taskPaths are empty: "matched" if the eval's spec path or enclosing
//     directory matches a changed file, otherwise "always" (workdir is not implied).
//   - When explicit taskPaths are declared: "matched" if changed files exceeded the cap
//     (truncated == true) or any declared pattern or spec pattern matches a changed file,
//     otherwise "unmatched".
func DetermineAffinity(taskPaths []string, spec string, changedFiles []string, truncated bool, mentioned bool) string {
	if mentioned {
		return v1alpha1.ComparisonEvalAffinityMatched
	}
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
