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

package artifacts

import (
	"fmt"
	"strings"
)

// Documented Path Validation Rules:
//
// 1. Task IDs:
//    - May contain '/' as a hierarchical namespace separator (e.g. "docs/readme_comprehension").
//    - Must not be empty or whitespace-only.
//    - Must not start or end with a leading or trailing '/'.
//    - Must not contain path traversal elements (".."), backslashes ('\'), null bytes, or control characters.
//    - Each '/'-delimited path segment must be non-empty and must not be "." or "..".
//
// 2. Safe Components (commits, filenames, comparison names, run names, namespaces):
//    - Restricted to a safe charset without path separators.
//    - Must not be empty or whitespace-only.
//    - Must not contain '/' or '\' (and therefore no leading '/').
//    - Must not contain path traversal elements (".."), null bytes, or control characters.

// ValidateSafeComponent validates that a path component (e.g. commit, filename, comparison name)
// is non-empty, contains no slashes, backslashes, directory traversal sequences, or control characters.
func ValidateSafeComponent(name, val string) error {
	if strings.TrimSpace(val) == "" {
		return fmt.Errorf("%s must not be empty", name)
	}
	if strings.Contains(val, "/") || strings.Contains(val, "\\") || strings.Contains(val, "..") || strings.ContainsRune(val, 0) {
		return fmt.Errorf("%s %q contains invalid characters or traversal elements", name, val)
	}
	for _, r := range val {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%s %q contains invalid control characters", name, val)
		}
	}
	return nil
}

// ValidateEvalID validates that taskID is non-empty and adheres to task ID path rules:
// '/' is permitted as a namespace separator, but no leading/trailing slashes, empty segments,
// '.', '..', backslashes, null bytes, or control characters are allowed.
func ValidateEvalID(taskID string) error {
	return validateSlashSeparatedPath("taskID", taskID)
}

// ValidateModelCacheKey validates a relative content-addressed model cache key
// (for example "<model>/<sha256>.json"), disallowing traversal, backslashes,
// control characters, leading/trailing slashes, or empty/dot segments.
func ValidateModelCacheKey(key string) error {
	return validateSlashSeparatedPath("model cache key", key)
}

// ValidateRelativeKey validates a relative artifact storage key under runs/, comparisons/, model-cache/, or prebuilds/,
// disallowing traversal, backslashes, control characters, leading/trailing slashes, or empty/dot segments.
func ValidateRelativeKey(key string) error {
	if err := validateSlashSeparatedPath("artifact key", key); err != nil {
		return err
	}
	if !hasAllowedRelativePrefix(key) {
		return fmt.Errorf("artifact key %q must start with 'runs/', 'comparisons/', 'model-cache/', or 'prebuilds/'", key)
	}
	return nil
}

// ValidateRelativePrefix validates a relative artifact key prefix under runs/, comparisons/, model-cache/, or prebuilds/,
// allowing a single trailing slash while disallowing traversal, backslashes, control characters, leading slashes,
// or empty/dot segments.
func ValidateRelativePrefix(prefix string) error {
	trimmed := strings.TrimSuffix(prefix, "/")
	if err := validateSlashSeparatedPath("artifact prefix", trimmed); err != nil {
		return err
	}
	if !hasAllowedRelativePrefix(trimmed + "/") {
		return fmt.Errorf("artifact prefix %q must start with 'runs/', 'comparisons/', 'model-cache/', or 'prebuilds/'", prefix)
	}
	return nil
}

func hasAllowedRelativePrefix(key string) bool {
	return strings.HasPrefix(key, "runs/") ||
		strings.HasPrefix(key, "comparisons/") ||
		strings.HasPrefix(key, "model-cache/") ||
		strings.HasPrefix(key, "prebuilds/")
}

func validateSlashSeparatedPath(label, value string) error {
	if strings.TrimSpace(value) == "" {
		return fmt.Errorf("%s must not be empty", label)
	}
	if strings.Contains(value, "\\") || strings.Contains(value, "..") || strings.ContainsRune(value, 0) {
		return fmt.Errorf("%s %q contains invalid characters or traversal elements", label, value)
	}
	for _, r := range value {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("%s %q contains invalid control characters", label, value)
		}
	}
	if strings.HasPrefix(value, "/") || strings.HasSuffix(value, "/") {
		return fmt.Errorf("%s %q must not start or end with a slash", label, value)
	}
	for _, segment := range strings.Split(value, "/") {
		if segment == "" || segment == "." || segment == ".." {
			return fmt.Errorf("%s %q contains empty or invalid path segment %q", label, value, segment)
		}
	}
	return nil
}

// ValidateArtifact validates the components of an artifact path:
// commit (and runName when provided, or runNamespace/runName if commit is absent)
// and filename must be safe components, and evalID may contain '/' as a namespace separator.
func ValidateArtifact(meta RunMetadata, filename string) error {
	if meta.Commit != "" {
		if err := ValidateSafeComponent("commit", meta.Commit); err != nil {
			return err
		}
		if meta.RunName != "" {
			if err := ValidateSafeComponent("runName", meta.RunName); err != nil {
				return err
			}
		}
	} else if meta.RunNamespace != "" || meta.RunName != "" {
		if err := ValidateSafeComponent("runNamespace", meta.RunNamespace); err != nil {
			return err
		}
		if err := ValidateSafeComponent("runName", meta.RunName); err != nil {
			return err
		}
	} else {
		if err := ValidateSafeComponent("commit", meta.Commit); err != nil {
			return err
		}
	}
	if err := ValidateEvalID(meta.EvalID); err != nil {
		return err
	}
	if err := ValidateSafeComponent("filename", filename); err != nil {
		return err
	}
	return nil
}

// ValidateEvalSummary validates the structural and semantic constraints of a EvalSummary.
func ValidateEvalSummary(s EvalSummary) error {
	if s.SchemaVersion != 0 && s.SchemaVersion != 1 {
		return fmt.Errorf("unsupported schemaVersion %d: must be 0 or 1", s.SchemaVersion)
	}
	if err := ValidateEvalID(s.EvalID); err != nil {
		return err
	}
	if s.Commit != "" {
		if err := ValidateSafeComponent("commit", s.Commit); err != nil {
			return err
		}
	}
	if s.RunName != "" {
		if err := ValidateSafeComponent("runName", s.RunName); err != nil {
			return err
		}
	}
	if s.RunNamespace != "" {
		if err := ValidateSafeComponent("runNamespace", s.RunNamespace); err != nil {
			return err
		}
	}
	if s.MeanScore != nil {
		if *s.MeanScore < 0.0 || *s.MeanScore > 1.0 {
			return fmt.Errorf("meanScore %f out of range [0, 1]", *s.MeanScore)
		}
	}
	if s.SuccessRate != nil {
		if *s.SuccessRate < 0.0 || *s.SuccessRate > 1.0 {
			return fmt.Errorf("successRate %f out of range [0, 1]", *s.SuccessRate)
		}
	}
	if s.SuccessRateCI != nil {
		if s.SuccessRateCI.Confidence <= 0 || s.SuccessRateCI.Confidence > 1 {
			return fmt.Errorf("confidence %f out of range (0, 1]", s.SuccessRateCI.Confidence)
		}
		if s.SuccessRateCI.Lower < 0 || s.SuccessRateCI.Upper > 1 || s.SuccessRateCI.Lower > s.SuccessRateCI.Upper {
			return fmt.Errorf("invalid confidence interval [%f, %f]", s.SuccessRateCI.Lower, s.SuccessRateCI.Upper)
		}
		if strings.TrimSpace(s.SuccessRateCI.Method) == "" {
			return fmt.Errorf("successRateCI method must not be empty")
		}
	}
	if s.SuccessRateSD != nil {
		if *s.SuccessRateSD < 0.0 {
			return fmt.Errorf("successRateSD %f cannot be negative", *s.SuccessRateSD)
		}
	}
	if s.SampleRange != nil {
		if s.SampleRange.Start <= 0 || s.SampleRange.End < s.SampleRange.Start {
			return fmt.Errorf("invalid sample range [%d, %d]", s.SampleRange.Start, s.SampleRange.End)
		}
	}
	if s.SampleCount < 0 {
		return fmt.Errorf("sampleCount %d cannot be negative", s.SampleCount)
	}
	if len(s.Samples) > MaxSummarySamples {
		return fmt.Errorf("samples count %d exceeds maximum allowed %d", len(s.Samples), MaxSummarySamples)
	}
	for i, sample := range s.Samples {
		if strings.TrimSpace(sample.ID) == "" {
			return fmt.Errorf("sample at index %d has empty id", i)
		}
		if sample.Score != nil && (*sample.Score < 0.0 || *sample.Score > 1.0) {
			return fmt.Errorf("sample %q score %f out of range [0, 1]", sample.ID, *sample.Score)
		}
	}
	return nil
}
