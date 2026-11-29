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

package main

import (
	"flag"
	"os"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/webhook"
)

func TestLookupWebhookEnv_PodNamespaceFallback(t *testing.T) {
	t.Run("POD_NAMESPACE used when EVALRUNNER_NAMESPACE is unset", func(t *testing.T) {
		t.Setenv("POD_NAMESPACE", "pod-ns")
		t.Setenv("EVALRUNNER_NAMESPACE", "")
		if err := os.Unsetenv("EVALRUNNER_NAMESPACE"); err != nil {
			t.Fatalf("os.Unsetenv failed: %v", err)
		}

		flagSet := flag.NewFlagSet("pod-ns", flag.ContinueOnError)
		resolved, err := webhook.Parse(
			flagSet,
			nil,
			nil,
			options.WithLookupEnv(lookupWebhookEnv),
		)
		if err != nil {
			t.Fatalf("webhook.Parse failed: %v", err)
		}
		if resolved.Namespace != "pod-ns" {
			t.Errorf("Namespace = %q, want pod-ns", resolved.Namespace)
		}
	})

	t.Run("lookupWebhookEnv prefers EVALRUNNER_NAMESPACE over POD_NAMESPACE", func(t *testing.T) {
		t.Setenv("POD_NAMESPACE", "pod-ns")
		t.Setenv("EVALRUNNER_NAMESPACE", "explicit-env-ns")

		value, found := lookupWebhookEnv(options.DefaultEnvPrefix + "NAMESPACE")
		if !found || value != "explicit-env-ns" {
			t.Errorf("lookupWebhookEnv = (%q, %v), want (%q, true)", value, found, "explicit-env-ns")
		}
	})

	t.Run("explicit --namespace flag overrides POD_NAMESPACE", func(t *testing.T) {
		t.Setenv("POD_NAMESPACE", "pod-ns")

		flagSet := flag.NewFlagSet("flag-ns", flag.ContinueOnError)
		resolved, err := webhook.Parse(
			flagSet,
			[]string{"--namespace=flag-ns"},
			nil,
			options.WithLookupEnv(lookupWebhookEnv),
		)
		if err != nil {
			t.Fatalf("webhook.Parse failed: %v", err)
		}
		if resolved.Namespace != "flag-ns" {
			t.Errorf("Namespace = %q, want flag-ns", resolved.Namespace)
		}
	})
}
