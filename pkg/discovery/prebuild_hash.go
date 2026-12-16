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
	"hash"
	"maps"
	"path"
	"slices"
	"strconv"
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

func writeHashedString(hasher hash.Hash, value string) {
	hasher.Write([]byte(strconv.Itoa(len(value))))
	hasher.Write([]byte(":"))
	hasher.Write([]byte(value))
	hasher.Write([]byte{0})
}

func normalizeCommandArgumentPath(argument string) (string, bool) {
	if argument == "" || strings.HasPrefix(argument, "/") {
		return "", false
	}
	cleaned := path.Clean(argument)
	if cleaned == "." || cleaned == ".." || strings.HasPrefix(cleaned, "../") || strings.HasPrefix(cleaned, "/") {
		return "", false
	}
	return cleaned, true
}

// ComputePrebuildInputHash computes a deterministic lowercase hex SHA-256 hash over
// the prebuild definition (image and command) and the git tree entries matching any
// repository-relative glob pattern in prebuild.Paths or referenced as a repository-relative
// file path in prebuild.Command. Returns an empty string when prebuild.Paths is empty.
func ComputePrebuildInputHash(entries []GitTreeEntry, prebuild v1alpha1.ManifestPrebuild) (string, error) {
	if len(prebuild.Paths) == 0 {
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
	return computePrebuildInputHashSorted(normalizedEntries, prebuild)
}

func computePrebuildInputHashSorted(entries []GitTreeEntry, prebuild v1alpha1.ManifestPrebuild) (string, error) {
	if len(prebuild.Paths) == 0 {
		return "", nil
	}

	normalizedPatterns := make([]string, len(prebuild.Paths))
	for i, pattern := range prebuild.Paths {
		if err := affinity.ValidatePattern(pattern); err != nil {
			return "", err
		}
		normalizedPatterns[i] = affinity.Normalize(pattern)
	}

	commandPaths := make(map[string]struct{}, len(prebuild.Command))
	for _, argument := range prebuild.Command {
		if normalizedPath, ok := normalizeCommandArgumentPath(argument); ok {
			commandPaths[normalizedPath] = struct{}{}
		}
	}

	hasher := sha256.New()
	hasher.Write([]byte("image\x00"))
	writeHashedString(hasher, prebuild.Image)
	hasher.Write([]byte("command\x00"))
	hasher.Write([]byte(strconv.Itoa(len(prebuild.Command))))
	hasher.Write([]byte{0})
	for _, argument := range prebuild.Command {
		writeHashedString(hasher, argument)
	}
	hasher.Write([]byte("entries\x00"))

	for _, entry := range entries {
		_, matched := commandPaths[entry.Path]
		if !matched {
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

// ComputePrebuildInputHashes computes deterministic input hashes for every named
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
		inputHash, err := computePrebuildInputHashSorted(entries, prebuild)
		if err != nil {
			return nil, fmt.Errorf("prebuild %q input hash: %w", name, err)
		}
		hashes[name] = inputHash
	}
	if len(hashes) == 0 {
		return nil, nil
	}
	return hashes, nil
}
