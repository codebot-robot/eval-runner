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
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
)

// GitTreeEntry represents a single entry parsed from `git ls-tree -r -z` output.
type GitTreeEntry struct {
	// Header holds "<mode> <type> <object>" from git ls-tree.
	Header string
	// Path is the normalized repository-relative file path.
	Path string
}

func compareGitTreeEntries(a, b GitTreeEntry) int {
	if c := cmp.Compare(a.Path, b.Path); c != 0 {
		return c
	}
	return cmp.Compare(a.Header, b.Header)
}

// ParseGitLSTreeNullDelimited parses the NUL-delimited output of `git ls-tree -r -z`
// into deterministically sorted GitTreeEntry records.
func ParseGitLSTreeNullDelimited(output []byte) ([]GitTreeEntry, error) {
	if len(output) == 0 {
		return nil, nil
	}

	records := bytes.Split(output, []byte{0})
	entries := make([]GitTreeEntry, 0, len(records))
	for _, record := range records {
		if len(record) == 0 {
			continue
		}
		header, rawPath, ok := strings.Cut(string(record), "\t")
		if !ok || header == "" || rawPath == "" {
			return nil, fmt.Errorf("malformed git ls-tree entry %q", string(record))
		}
		if len(strings.Fields(header)) != 3 {
			return nil, fmt.Errorf("malformed git ls-tree header %q", header)
		}
		entries = append(entries, GitTreeEntry{
			Header: header,
			Path:   affinity.Normalize(rawPath),
		})
	}

	slices.SortFunc(entries, compareGitTreeEntries)
	return entries, nil
}

// ComputePrebuildInputHash computes a deterministic lowercase hex SHA-256 hash over
// the git tree entries matching any repository-relative glob pattern in patterns.
// Returns an empty string when patterns is empty.
func ComputePrebuildInputHash(entries []GitTreeEntry, patterns []string) (string, error) {
	if len(patterns) == 0 {
		return "", nil
	}
	normalizedEntries := make([]GitTreeEntry, len(entries))
	for i, entry := range entries {
		normalizedEntries[i] = GitTreeEntry{
			Header: entry.Header,
			Path:   affinity.Normalize(entry.Path),
		}
	}
	slices.SortFunc(normalizedEntries, compareGitTreeEntries)
	return computePrebuildInputHashSorted(normalizedEntries, patterns)
}

func computePrebuildInputHashSorted(entries []GitTreeEntry, patterns []string) (string, error) {
	if len(patterns) == 0 {
		return "", nil
	}

	normalizedPatterns := make([]string, len(patterns))
	for i, pattern := range patterns {
		if err := affinity.ValidatePattern(pattern); err != nil {
			return "", err
		}
		normalizedPatterns[i] = affinity.Normalize(pattern)
	}

	hasher := sha256.New()
	for _, entry := range entries {
		matched := false
		for _, pattern := range normalizedPatterns {
			ok, err := affinity.Match(pattern, entry.Path)
			if err != nil {
				return "", fmt.Errorf("match prebuild path pattern %q against %q: %w", pattern, entry.Path, err)
			}
			if ok {
				matched = true
				break
			}
		}
		if !matched {
			continue
		}
		hasher.Write([]byte(entry.Header))
		hasher.Write([]byte("\t"))
		hasher.Write([]byte(entry.Path))
		hasher.Write([]byte{0})
	}
	return hex.EncodeToString(hasher.Sum(nil)), nil
}

// HasPrebuildPaths reports whether any declared manifest prebuild specifies non-empty paths.
func HasPrebuildPaths(prebuilds map[string]v1alpha1.ManifestPrebuild) bool {
	for _, prebuild := range prebuilds {
		if len(prebuild.Paths) > 0 {
			return true
		}
	}
	return false
}

// ComputePrebuildInputHashes computes deterministic path tree hashes for every named
// prebuild in prebuilds that declares non-empty Paths, using a single `git ls-tree -r -z` payload.
func ComputePrebuildInputHashes(lsTreeOutput []byte, prebuilds map[string]v1alpha1.ManifestPrebuild) (map[string]string, error) {
	if !HasPrebuildPaths(prebuilds) {
		return nil, nil
	}

	entries, err := ParseGitLSTreeNullDelimited(lsTreeOutput)
	if err != nil {
		return nil, err
	}

	hashes := make(map[string]string)
	for _, name := range slices.Sorted(maps.Keys(prebuilds)) {
		prebuild := prebuilds[name]
		if len(prebuild.Paths) == 0 {
			continue
		}
		hash, err := computePrebuildInputHashSorted(entries, prebuild.Paths)
		if err != nil {
			return nil, fmt.Errorf("prebuild %q input hash: %w", name, err)
		}
		hashes[name] = hash
	}
	if len(hashes) == 0 {
		return nil, nil
	}
	return hashes, nil
}
