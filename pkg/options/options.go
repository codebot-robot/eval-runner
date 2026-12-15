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

// Package options delegates standard option struct binding and resolution to
// github.com/gke-labs/gke-labs-infra/options with eval-runner's default
// EVALRUNNER_ environment variable prefix, and provides eval-runner-specific
// custom option types implementing encoding.TextUnmarshaler.
//
// Precedence when using Resolve or Parse is:
//
//	explicit CLI flags > environment variables > map/ConfigMap > InitDefaults()
package options

import (
	"flag"
	"sort"
	"strings"

	"github.com/gke-labs/eval-runner/pkg/configkeys"
	infraoptions "github.com/gke-labs/gke-labs-infra/options"
)

// DefaultEnvPrefix is the default prefix prepended to derived environment variable names.
const DefaultEnvPrefix = "EVALRUNNER_"

// Defaulter is implemented by option structs that populate their own default values.
type Defaulter = infraoptions.Defaulter

// ResolveOption configures Resolve and Parse.
type ResolveOption = infraoptions.ResolveOption

// InitDefaults recursively walks struct fields on target and invokes InitDefaults()
// on every struct implementing Defaulter.
func InitDefaults(target any) error {
	return infraoptions.InitDefaults(target)
}

// BindFlags registers CLI flags on flagSet bound to the exported option fields of target.
func BindFlags(flagSet *flag.FlagSet, target any) error {
	return infraoptions.BindFlags(flagSet, target)
}

// LoadEnv applies environment variables with the given prefix (e.g. DefaultEnvPrefix)
// from the current process environment to target.
func LoadEnv(target any, prefix string) error {
	return infraoptions.LoadEnv(target, prefix)
}

// LoadEnvFrom applies environment variables with the given prefix using lookupEnv to target.
func LoadEnvFrom(target any, prefix string, lookupEnv func(string) (string, bool)) error {
	return infraoptions.LoadEnvFrom(target, prefix, lookupEnv)
}

// LoadMap applies lowerCamelCase key-value entries (such as Kubernetes ConfigMap.Data)
// to target.
func LoadMap(target any, data map[string]string) error {
	return infraoptions.LoadMap(target, data)
}

// UnknownMapKeys returns a sorted slice of keys present in data that do not match
// any option field on target.
func UnknownMapKeys(target any, data map[string]string) ([]string, error) {
	return infraoptions.UnknownMapKeys(target, data)
}

// UnknownMapKeysAcross returns a sorted slice of keys present in data that do not
// match any option field on targets or any entry in extraKeys.
// Returns nil if data is empty or all keys are recognized.
func UnknownMapKeysAcross(data map[string]string, extraKeys []string, targets ...any) ([]string, error) {
	if len(data) == 0 {
		return nil, nil
	}
	extraSet := make(map[string]struct{}, len(extraKeys))
	for _, key := range extraKeys {
		if key != "" {
			extraSet[key] = struct{}{}
		}
	}
	remaining := make(map[string]string, len(data))
	for key, value := range data {
		if _, ok := extraSet[key]; !ok {
			remaining[key] = value
		}
	}
	for _, target := range targets {
		if len(remaining) == 0 {
			return nil, nil
		}
		unknown, err := infraoptions.UnknownMapKeys(target, remaining)
		if err != nil {
			return nil, err
		}
		next := make(map[string]string, len(unknown))
		for _, key := range unknown {
			next[key] = remaining[key]
		}
		remaining = next
	}
	if len(remaining) == 0 {
		return nil, nil
	}
	unknown := make([]string, 0, len(remaining))
	for key := range remaining {
		unknown = append(unknown, key)
	}
	sort.Strings(unknown)
	return unknown, nil
}

// WithFlagSet provides the parsed FlagSet whose explicitly-set flags override
// environment variables, map values, and defaults.
func WithFlagSet(flagSet *flag.FlagSet) ResolveOption {
	return infraoptions.WithFlagSet(flagSet)
}

// WithEnvPrefix overrides the environment variable prefix used by Resolve and Parse.
// If not provided, DefaultEnvPrefix is used.
func WithEnvPrefix(prefix string) ResolveOption {
	return infraoptions.WithEnvPrefix(prefix)
}

// WithLookupEnv overrides the environment variable lookup function used by Resolve and Parse.
func WithLookupEnv(lookupEnv func(string) (string, bool)) ResolveOption {
	return infraoptions.WithLookupEnv(lookupEnv)
}

// WithoutEnv disables environment variable loading during Resolve and Parse.
func WithoutEnv() ResolveOption {
	return infraoptions.WithoutEnv()
}

// WithMap provides a lowerCamelCase key-value map (such as ConfigMap.Data) to apply
// above defaults and below environment variables and explicit CLI flags.
func WithMap(data map[string]string) ResolveOption {
	return infraoptions.WithMap(data)
}

func withDefaultEnvPrefix(resolveOptions []ResolveOption) []ResolveOption {
	combined := make([]ResolveOption, 0, len(resolveOptions)+1)
	combined = append(combined, infraoptions.WithEnvPrefix(DefaultEnvPrefix))
	combined = append(combined, resolveOptions...)
	return combined
}

// Resolve populates target using the full precedence chain:
//
//	explicit CLI flags > environment variables > map/ConfigMap > InitDefaults()
//
// Environment variables are loaded with DefaultEnvPrefix unless overridden by
// WithEnvPrefix or disabled with WithoutEnv.
func Resolve(target any, resolveOptions ...ResolveOption) error {
	return infraoptions.Resolve(target, withDefaultEnvPrefix(resolveOptions)...)
}

// Parse initializes defaults on target, registers flags on flagSet, parses arguments,
// and resolves target with full precedence (explicit CLI flags > environment variables
// > map/ConfigMap > InitDefaults()).
func Parse(flagSet *flag.FlagSet, arguments []string, target any, resolveOptions ...ResolveOption) error {
	return infraoptions.Parse(flagSet, arguments, target, withDefaultEnvPrefix(resolveOptions)...)
}

// NormalizeRequiredString trims surrounding whitespace from value and returns
// defaultValue when the result is empty.
func NormalizeRequiredString(value, defaultValue string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return defaultValue
	}
	return trimmed
}

// NormalizeDisableableString trims surrounding whitespace from value and maps
// the case-insensitive "none" sentinel to the empty string.
func NormalizeDisableableString(value string) string {
	trimmed := strings.TrimSpace(value)
	if strings.EqualFold(trimmed, configkeys.ConfigSentinelDisabled) {
		return ""
	}
	return trimmed
}

// NormalizeStringList trims surrounding whitespace from each entry in values
// and drops empty entries.
func NormalizeStringList(values []string) []string {
	var normalized []string
	for _, entry := range values {
		trimmed := strings.TrimSpace(entry)
		if trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}
