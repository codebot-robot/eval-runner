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

package options

import (
	"encoding"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/configkeys"
)

// DisableableDuration parses a non-negative duration that can also be disabled with
// empty string, "0", "0s", or case-insensitive "none".
type DisableableDuration struct {
	Value time.Duration
}

var (
	_ encoding.TextUnmarshaler = (*DisableableDuration)(nil)
	_ encoding.TextMarshaler   = DisableableDuration{}
)

// UnmarshalText parses a non-negative Go duration or the "none"/"0" disabled sentinel.
func (duration *DisableableDuration) UnmarshalText(text []byte) error {
	trimmed := strings.TrimSpace(string(text))
	if trimmed == "" || trimmed == "0" || strings.EqualFold(trimmed, configkeys.ConfigSentinelDisabled) {
		duration.Value = 0
		return nil
	}
	parsed, err := time.ParseDuration(trimmed)
	if err != nil {
		return err
	}
	if parsed < 0 {
		return fmt.Errorf("duration cannot be negative, got %s", trimmed)
	}
	duration.Value = parsed
	return nil
}

// MarshalText formats the duration for flag defaults and text serialization.
func (duration DisableableDuration) MarshalText() ([]byte, error) {
	return []byte(duration.Value.String()), nil
}

// OptionalBudgetUSD represents an optional positive USD budget cap.
// Empty string, "0", and case-insensitive "none" represent an unlimited budget (nil).
type OptionalBudgetUSD struct {
	Value *float64
}

var (
	_ encoding.TextUnmarshaler = (*OptionalBudgetUSD)(nil)
	_ encoding.TextMarshaler   = OptionalBudgetUSD{}
)

// UnmarshalText parses a non-negative floating-point USD budget or the "none" sentinel.
func (budget *OptionalBudgetUSD) UnmarshalText(text []byte) error {
	trimmed := strings.TrimSpace(string(text))
	if trimmed == "" || strings.EqualFold(trimmed, configkeys.ConfigSentinelDisabled) {
		budget.Value = nil
		return nil
	}
	parsed, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 {
		return fmt.Errorf("must be a non-negative number or %q, got %q", configkeys.ConfigSentinelDisabled, trimmed)
	}
	if parsed == 0 {
		budget.Value = nil
		return nil
	}
	budget.Value = &parsed
	return nil
}

// MarshalText formats the optional budget for flag defaults and text serialization,
// using "0" when unlimited.
func (budget OptionalBudgetUSD) MarshalText() ([]byte, error) {
	if budget.Value == nil {
		return []byte("0"), nil
	}
	return []byte(strconv.FormatFloat(*budget.Value, 'f', -1, 64)), nil
}

// Clone returns an independent copy of the underlying *float64 pointer.
func (budget OptionalBudgetUSD) Clone() *float64 {
	if budget.Value == nil {
		return nil
	}
	copied := *budget.Value
	return &copied
}

// OptionalPositiveInt represents an optional positive integer override.
// Empty string leaves Value nil so callers may inherit another field's resolved value;
// zero, negative, and non-integer inputs are rejected.
type OptionalPositiveInt struct {
	Value *int
}

var (
	_ encoding.TextUnmarshaler = (*OptionalPositiveInt)(nil)
	_ encoding.TextMarshaler   = OptionalPositiveInt{}
)

// UnmarshalText parses a positive integer override or empty string (unset).
func (optionalInt *OptionalPositiveInt) UnmarshalText(text []byte) error {
	trimmed := strings.TrimSpace(string(text))
	if trimmed == "" {
		optionalInt.Value = nil
		return nil
	}
	parsed, err := strconv.Atoi(trimmed)
	if err != nil || parsed <= 0 {
		return fmt.Errorf("must be a positive integer, got %q", trimmed)
	}
	optionalInt.Value = &parsed
	return nil
}

// MarshalText formats the optional positive integer for flag defaults and text serialization.
func (optionalInt OptionalPositiveInt) MarshalText() ([]byte, error) {
	if optionalInt.Value == nil {
		return []byte(""), nil
	}
	return []byte(strconv.Itoa(*optionalInt.Value)), nil
}

// Clone returns an independent copy of the underlying *int pointer.
func (optionalInt OptionalPositiveInt) Clone() *int {
	if optionalInt.Value == nil {
		return nil
	}
	copied := *optionalInt.Value
	return &copied
}

// OptionalLimit represents an optional positive sample limit where nil means unlimited.
// Empty string, "0", and case-insensitive "none" clear the limit to nil.
type OptionalLimit struct {
	Value *int
}

var (
	_ encoding.TextUnmarshaler = (*OptionalLimit)(nil)
	_ encoding.TextMarshaler   = OptionalLimit{}
)

// UnmarshalText parses a non-negative integer sample limit or the "none" sentinel.
func (limit *OptionalLimit) UnmarshalText(text []byte) error {
	trimmed := strings.TrimSpace(string(text))
	if trimmed == "" || strings.EqualFold(trimmed, configkeys.ConfigSentinelDisabled) {
		limit.Value = nil
		return nil
	}
	parsed, err := strconv.Atoi(trimmed)
	if err != nil || parsed < 0 {
		return fmt.Errorf("must be a non-negative integer or %q, got %q", configkeys.ConfigSentinelDisabled, trimmed)
	}
	if parsed == 0 {
		limit.Value = nil
		return nil
	}
	limit.Value = &parsed
	return nil
}

// MarshalText formats the sample limit for display, using "0" when unlimited.
func (limit OptionalLimit) MarshalText() ([]byte, error) {
	if limit.Value == nil {
		return []byte("0"), nil
	}
	return []byte(strconv.Itoa(*limit.Value)), nil
}

// Clone returns an independent copy of the underlying *int pointer.
func (limit OptionalLimit) Clone() *int {
	if limit.Value == nil {
		return nil
	}
	copied := *limit.Value
	return &copied
}
