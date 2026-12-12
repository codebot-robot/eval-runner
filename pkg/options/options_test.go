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
	"flag"
	"io"
	"reflect"
	"testing"
	"time"
)

type wrapperTestOptions struct {
	Name        string
	TTL         DisableableDuration
	BudgetUSD   OptionalBudgetUSD
	MaxSamples  OptionalPositiveInt
	SampleLimit OptionalLimit
}

func (opts *wrapperTestOptions) InitDefaults() {
	opts.Name = "default-name"
	opts.TTL = DisableableDuration{Value: 10 * time.Minute}
	budget := 5.0
	opts.BudgetUSD = OptionalBudgetUSD{Value: &budget}
	limit := 20
	opts.SampleLimit = OptionalLimit{Value: &limit}
}

func mapEnvLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, ok := values[key]
		return value, ok
	}
}

func TestDefaultEnvPrefixDelegation(t *testing.T) {
	t.Run("Resolve applies EVALRUNNER_ prefix by default", func(t *testing.T) {
		var got wrapperTestOptions
		err := Resolve(&got, WithLookupEnv(mapEnvLookup(map[string]string{
			DefaultEnvPrefix + "NAME": "from-default-prefix",
		})))
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if got.Name != "from-default-prefix" {
			t.Errorf("Name = %q, want %q", got.Name, "from-default-prefix")
		}
	})

	t.Run("Resolve honors WithEnvPrefix override", func(t *testing.T) {
		var got wrapperTestOptions
		err := Resolve(
			&got,
			WithEnvPrefix("CUSTOM_"),
			WithLookupEnv(mapEnvLookup(map[string]string{
				DefaultEnvPrefix + "NAME": "ignored-default-prefix",
				"CUSTOM_NAME":             "from-custom-prefix",
			})),
		)
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if got.Name != "from-custom-prefix" {
			t.Errorf("Name = %q, want %q", got.Name, "from-custom-prefix")
		}
	})

	t.Run("Resolve honors WithoutEnv", func(t *testing.T) {
		var got wrapperTestOptions
		err := Resolve(
			&got,
			WithoutEnv(),
			WithLookupEnv(mapEnvLookup(map[string]string{
				DefaultEnvPrefix + "NAME": "ignored-env",
			})),
		)
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if got.Name != "default-name" {
			t.Errorf("Name = %q, want %q", got.Name, "default-name")
		}
	})

	t.Run("Parse applies EVALRUNNER_ prefix and flag precedence", func(t *testing.T) {
		flagSet := flag.NewFlagSet("test", flag.ContinueOnError)
		flagSet.SetOutput(io.Discard)

		var got wrapperTestOptions
		err := Parse(
			flagSet,
			[]string{"--ttl=none", "--budget-usd=12.5", "--max-samples=32", "--sample-limit=none"},
			&got,
			WithMap(map[string]string{
				"name": "from-map",
				"ttl":  "2h",
			}),
			WithLookupEnv(mapEnvLookup(map[string]string{
				DefaultEnvPrefix + "NAME": "from-env",
				DefaultEnvPrefix + "TTL":  "1h",
			})),
		)
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		if got.Name != "from-env" {
			t.Errorf("Name = %q, want %q", got.Name, "from-env")
		}
		if got.TTL.Value != 0 {
			t.Errorf("TTL = %v, want 0", got.TTL.Value)
		}
		if got.BudgetUSD.Value == nil || *got.BudgetUSD.Value != 12.5 {
			t.Errorf("BudgetUSD = %v, want 12.5", got.BudgetUSD.Value)
		}
		if got.MaxSamples.Value == nil || *got.MaxSamples.Value != 32 {
			t.Errorf("MaxSamples = %v, want 32", got.MaxSamples.Value)
		}
		if got.SampleLimit.Value != nil {
			t.Errorf("SampleLimit = %v, want nil", *got.SampleLimit.Value)
		}
	})
}

func TestDisableableDuration(t *testing.T) {
	validCases := []struct {
		input string
		want  time.Duration
		text  string
	}{
		{input: "", want: 0, text: "0s"},
		{input: "   ", want: 0, text: "0s"},
		{input: "0", want: 0, text: "0s"},
		{input: "0s", want: 0, text: "0s"},
		{input: "none", want: 0, text: "0s"},
		{input: " NONE ", want: 0, text: "0s"},
		{input: "24h", want: 24 * time.Hour, text: "24h0m0s"},
		{input: " 15m ", want: 15 * time.Minute, text: "15m0s"},
	}

	for _, tc := range validCases {
		duration := DisableableDuration{Value: time.Hour}
		if err := duration.UnmarshalText([]byte(tc.input)); err != nil {
			t.Errorf("UnmarshalText(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if duration.Value != tc.want {
			t.Errorf("UnmarshalText(%q) = %v, want %v", tc.input, duration.Value, tc.want)
		}
		marshaled, err := duration.MarshalText()
		if err != nil {
			t.Errorf("MarshalText() for %q unexpected error: %v", tc.input, err)
		} else if string(marshaled) != tc.text {
			t.Errorf("MarshalText() for %q = %q, want %q", tc.input, string(marshaled), tc.text)
		}
	}

	for _, invalid := range []string{"-1h", "-1s", "not-a-duration", "10"} {
		var duration DisableableDuration
		if err := duration.UnmarshalText([]byte(invalid)); err == nil {
			t.Errorf("UnmarshalText(%q) expected error, got %v", invalid, duration.Value)
		}
	}
}

func TestOptionalBudgetUSD(t *testing.T) {
	validCases := []struct {
		input   string
		wantNil bool
		want    float64
		text    string
	}{
		{input: "", wantNil: true, text: "0"},
		{input: "   ", wantNil: true, text: "0"},
		{input: "0", wantNil: true, text: "0"},
		{input: "0.0", wantNil: true, text: "0"},
		{input: "none", wantNil: true, text: "0"},
		{input: " NONE ", wantNil: true, text: "0"},
		{input: "0.50", want: 0.5, text: "0.5"},
		{input: " 12.25 ", want: 12.25, text: "12.25"},
	}

	for _, tc := range validCases {
		initial := 99.0
		budget := OptionalBudgetUSD{Value: &initial}
		if err := budget.UnmarshalText([]byte(tc.input)); err != nil {
			t.Errorf("UnmarshalText(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if tc.wantNil {
			if budget.Value != nil {
				t.Errorf("UnmarshalText(%q) = %v, want nil", tc.input, *budget.Value)
			}
			if cloned := budget.Clone(); cloned != nil {
				t.Errorf("Clone() for %q = %v, want nil", tc.input, *cloned)
			}
		} else {
			if budget.Value == nil || *budget.Value != tc.want {
				t.Errorf("UnmarshalText(%q) = %v, want %v", tc.input, budget.Value, tc.want)
			}
			cloned := budget.Clone()
			if cloned == nil || *cloned != tc.want {
				t.Errorf("Clone() for %q = %v, want %v", tc.input, cloned, tc.want)
			} else if cloned == budget.Value {
				t.Errorf("Clone() for %q returned aliased pointer", tc.input)
			}
		}
		marshaled, err := budget.MarshalText()
		if err != nil {
			t.Errorf("MarshalText() for %q unexpected error: %v", tc.input, err)
		} else if string(marshaled) != tc.text {
			t.Errorf("MarshalText() for %q = %q, want %q", tc.input, string(marshaled), tc.text)
		}
	}

	for _, invalid := range []string{"-1", "-0.01", "NaN", "Inf", "-Inf", "abc"} {
		var budget OptionalBudgetUSD
		if err := budget.UnmarshalText([]byte(invalid)); err == nil {
			t.Errorf("UnmarshalText(%q) expected error, got %v", invalid, budget.Value)
		}
	}
}

func TestOptionalPositiveInt(t *testing.T) {
	validCases := []struct {
		input   string
		wantNil bool
		want    int
		text    string
	}{
		{input: "", wantNil: true, text: ""},
		{input: "   ", wantNil: true, text: ""},
		{input: "1", want: 1, text: "1"},
		{input: " 64 ", want: 64, text: "64"},
	}

	for _, tc := range validCases {
		initial := 99
		optionalInt := OptionalPositiveInt{Value: &initial}
		if err := optionalInt.UnmarshalText([]byte(tc.input)); err != nil {
			t.Errorf("UnmarshalText(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if tc.wantNil {
			if optionalInt.Value != nil {
				t.Errorf("UnmarshalText(%q) = %v, want nil", tc.input, *optionalInt.Value)
			}
			if cloned := optionalInt.Clone(); cloned != nil {
				t.Errorf("Clone() for %q = %v, want nil", tc.input, *cloned)
			}
		} else {
			if optionalInt.Value == nil || *optionalInt.Value != tc.want {
				t.Errorf("UnmarshalText(%q) = %v, want %v", tc.input, optionalInt.Value, tc.want)
			}
			cloned := optionalInt.Clone()
			if cloned == nil || *cloned != tc.want {
				t.Errorf("Clone() for %q = %v, want %v", tc.input, cloned, tc.want)
			} else if cloned == optionalInt.Value {
				t.Errorf("Clone() for %q returned aliased pointer", tc.input)
			}
		}
		marshaled, err := optionalInt.MarshalText()
		if err != nil {
			t.Errorf("MarshalText() for %q unexpected error: %v", tc.input, err)
		} else if string(marshaled) != tc.text {
			t.Errorf("MarshalText() for %q = %q, want %q", tc.input, string(marshaled), tc.text)
		}
	}

	for _, invalid := range []string{"0", "-1", "none", "abc", "1.5"} {
		var optionalInt OptionalPositiveInt
		if err := optionalInt.UnmarshalText([]byte(invalid)); err == nil {
			t.Errorf("UnmarshalText(%q) expected error, got %v", invalid, optionalInt.Value)
		}
	}
}

func TestOptionalLimit(t *testing.T) {
	validCases := []struct {
		input   string
		wantNil bool
		want    int
		text    string
	}{
		{input: "", wantNil: true, text: "0"},
		{input: "   ", wantNil: true, text: "0"},
		{input: "0", wantNil: true, text: "0"},
		{input: "none", wantNil: true, text: "0"},
		{input: " NONE ", wantNil: true, text: "0"},
		{input: "1", want: 1, text: "1"},
		{input: " 25 ", want: 25, text: "25"},
	}

	for _, tc := range validCases {
		initial := 99
		limit := OptionalLimit{Value: &initial}
		if err := limit.UnmarshalText([]byte(tc.input)); err != nil {
			t.Errorf("UnmarshalText(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if tc.wantNil {
			if limit.Value != nil {
				t.Errorf("UnmarshalText(%q) = %v, want nil", tc.input, *limit.Value)
			}
			if cloned := limit.Clone(); cloned != nil {
				t.Errorf("Clone() for %q = %v, want nil", tc.input, *cloned)
			}
		} else {
			if limit.Value == nil || *limit.Value != tc.want {
				t.Errorf("UnmarshalText(%q) = %v, want %v", tc.input, limit.Value, tc.want)
			}
			cloned := limit.Clone()
			if cloned == nil || *cloned != tc.want {
				t.Errorf("Clone() for %q = %v, want %v", tc.input, cloned, tc.want)
			} else if cloned == limit.Value {
				t.Errorf("Clone() for %q returned aliased pointer", tc.input)
			}
		}
		marshaled, err := limit.MarshalText()
		if err != nil {
			t.Errorf("MarshalText() for %q unexpected error: %v", tc.input, err)
		} else if string(marshaled) != tc.text {
			t.Errorf("MarshalText() for %q = %q, want %q", tc.input, string(marshaled), tc.text)
		}
	}

	for _, invalid := range []string{"-1", "abc", "1.5"} {
		var limit OptionalLimit
		if err := limit.UnmarshalText([]byte(invalid)); err == nil {
			t.Errorf("UnmarshalText(%q) expected error, got %v", invalid, limit.Value)
		}
	}
}

type embeddedKeyOptions struct {
	ArtifactBucket              string
	GCPWorkloadIdentityProvider string
	IgnoredField                map[string]string `options:"-"`
	unexportedField             string
}

type nestedPortalKeyOptions struct {
	ControllerAddress string
	AllowedHTTPHosts  []string
	ModelBaseURL      string
}

type compositeKeyOptions struct {
	embeddedKeyOptions
	ServicePortal    nestedPortalKeyOptions
	UIBaseURL        string
	DefaultBudgetUSD OptionalBudgetUSD
	ComparisonTTL    DisableableDuration
	Enabled          bool
	Timeout          time.Duration
}

type secondComponentKeyOptions struct {
	UIBaseURL     string
	WebhookSecret string
	Workers       int
}

func TestMapKeysAndKnownMapKeys(t *testing.T) {
	sample := compositeKeyOptions{
		embeddedKeyOptions: embeddedKeyOptions{unexportedField: "ignored"},
	}
	if sample.unexportedField != "ignored" {
		t.Fatalf("unexpected unexportedField: %q", sample.unexportedField)
	}
	keys, err := MapKeys(&sample)
	if err != nil {
		t.Fatalf("MapKeys failed: %v", err)
	}
	wantSingle := []string{
		"artifactBucket",
		"comparisonTTL",
		"defaultBudgetUSD",
		"enabled",
		"gcpWorkloadIdentityProvider",
		"servicePortalAllowedHTTPHosts",
		"servicePortalControllerAddress",
		"servicePortalModelBaseURL",
		"timeout",
		"uiBaseURL",
	}
	if !reflect.DeepEqual(keys, wantSingle) {
		t.Fatalf("MapKeys(single) = %v, want %v", keys, wantSingle)
	}

	// Verify exact parity with gke-labs-infra/options UnknownMapKeys.
	probe := make(map[string]string, len(keys))
	for _, key := range keys {
		probe[key] = "value"
	}
	unknown, err := UnknownMapKeys(&compositeKeyOptions{}, probe)
	if err != nil {
		t.Fatalf("UnknownMapKeys failed: %v", err)
	}
	if len(unknown) != 0 {
		t.Fatalf("MapKeys produced keys rejected by UnknownMapKeys: %v", unknown)
	}

	// Multi-target KnownMapKeys deduplicates overlapping keys and merges extra keys.
	known, err := KnownMapKeys(
		[]string{"modelPrices", "repositories", ""},
		&compositeKeyOptions{},
		&secondComponentKeyOptions{},
	)
	if err != nil {
		t.Fatalf("KnownMapKeys failed: %v", err)
	}
	for _, expectedKey := range append(append([]string(nil), wantSingle...), "webhookSecret", "workers", "modelPrices", "repositories") {
		if _, ok := known[expectedKey]; !ok {
			t.Errorf("KnownMapKeys missing expected key %q", expectedKey)
		}
	}
	if _, ok := known[""]; ok {
		t.Errorf("KnownMapKeys should ignore empty extraKeys")
	}

	// UnknownKeys filters data against the derived known set.
	if got := UnknownKeys(known, nil); got != nil {
		t.Errorf("UnknownKeys(nil) = %v, want nil", got)
	}
	if got := UnknownKeys(known, map[string]string{
		"artifactBucket": "gs://bucket",
		"webhookSecret":  "secret",
		"modelPrices":    "{}",
	}); got != nil {
		t.Errorf("UnknownKeys(all known) = %v, want nil", got)
	}
	gotUnknown := UnknownKeys(known, map[string]string{
		"zebraTypo":      "1",
		"artifactBucket": "gs://bucket",
		"alphaTypo":      "2",
	})
	wantUnknown := []string{"alphaTypo", "zebraTypo"}
	if !reflect.DeepEqual(gotUnknown, wantUnknown) {
		t.Errorf("UnknownKeys = %v, want %v", gotUnknown, wantUnknown)
	}
}

func TestMapKeysErrors(t *testing.T) {
	if _, err := MapKeys(nil); err == nil {
		t.Error("expected error for nil target")
	}
	var nilPtr *compositeKeyOptions
	if _, err := MapKeys(nilPtr); err == nil {
		t.Error("expected error for typed nil pointer")
	}
	if _, err := MapKeys(compositeKeyOptions{}); err == nil {
		t.Error("expected error for non-pointer struct")
	}

	type badTag struct {
		Name string `options:"invalid"`
	}
	if _, err := MapKeys(&badTag{}); err == nil {
		t.Error("expected error for unsupported options tag")
	}

	type badType struct {
		Items map[string]string
	}
	if _, err := MapKeys(&badType{}); err == nil {
		t.Error("expected error for unsupported field type")
	}

	type duplicateEmbedded struct {
		Name string
	}
	type duplicateOuter struct {
		duplicateEmbedded
		Name string
	}
	if _, err := MapKeys(&duplicateOuter{}); err == nil {
		t.Error("expected error for duplicate map key within a single target")
	}
}
