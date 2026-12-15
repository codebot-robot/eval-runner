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

package webhook

import (
	"context"
	"errors"
	"flag"
	"io"
	"reflect"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/options"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, found := values[key]
		return value, found
	}
}

type failingReader struct {
	err error
}

func (reader *failingReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return reader.err
}

func (reader *failingReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return reader.err
}

func TestResolve_SentinelsAndNormalization(t *testing.T) {
	t.Run("ConfigMap none sentinels clear optional fields and restore default clone host", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"defaultModel":        "  NoNe  ",
				"defaultCohort":       "NONE",
				"defaultLimit":        "none",
				"defaultBudgetUSD":    "NONE",
				"webhookRepositories": "none",
				"allowedCloneHosts":   "none",
				"runServerURL":        "none",
			},
		}
		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved.DefaultModel != "" {
			t.Errorf("DefaultModel = %q, want empty", resolved.DefaultModel)
		}
		if resolved.DefaultCohort != "" {
			t.Errorf("DefaultCohort = %q, want empty", resolved.DefaultCohort)
		}
		if resolved.DefaultLimit != nil {
			t.Errorf("DefaultLimit = %v, want nil", resolved.DefaultLimit)
		}
		if resolved.DefaultBudgetUSD != nil {
			t.Errorf("DefaultBudgetUSD = %v, want nil", resolved.DefaultBudgetUSD)
		}
		if resolved.WebhookRepositories != nil {
			t.Errorf("WebhookRepositories = %v, want nil", resolved.WebhookRepositories)
		}
		if !reflect.DeepEqual(resolved.AllowedCloneHosts, []string{DefaultAllowedCloneHosts}) {
			t.Errorf("AllowedCloneHosts = %v, want [%s]", resolved.AllowedCloneHosts, DefaultAllowedCloneHosts)
		}
		if resolved.RunServerURL != "" {
			t.Errorf("RunServerURL = %q, want empty", resolved.RunServerURL)
		}
	})

	t.Run("runServerURL trims whitespace and trailing slash", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"runServerURL": "  http://eval-runner-sessionserver.eval-runner.svc:8080/  ",
			},
		}
		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved.RunServerURL != "http://eval-runner-sessionserver.eval-runner.svc:8080" {
			t.Errorf("RunServerURL = %q, want http://eval-runner-sessionserver.eval-runner.svc:8080", resolved.RunServerURL)
		}
	})

	t.Run("AllowedCloneHosts deduplicates hosts preserving order", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"allowedCloneHosts": "github.com, git.example.com, github.com,  ",
			},
		}
		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		wantHosts := []string{"github.com", "git.example.com"}
		if !reflect.DeepEqual(resolved.AllowedCloneHosts, wantHosts) {
			t.Errorf("AllowedCloneHosts = %v, want %v", resolved.AllowedCloneHosts, wantHosts)
		}
	})

	t.Run("blank required string flags restore built-in defaults", func(t *testing.T) {
		flagSet := flag.NewFlagSet("blank-required", flag.ContinueOnError)
		resolved, err := Parse(
			flagSet,
			[]string{
				"--namespace=   ",
				"--configmap-name=",
				"--listen-addr=",
				"--github-webhook-secret=",
				"--github-app-secret=  ",
			},
			nil,
			options.WithoutEnv(),
		)
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		defaults := DefaultConfig()
		if !reflect.DeepEqual(resolved, defaults) {
			t.Errorf("resolved mismatch: got %+v, want %+v", resolved, defaults)
		}
	})
}

func TestResolve_ValidationErrors(t *testing.T) {
	errorCases := []struct {
		name      string
		configMap map[string]string
		envValues map[string]string
		arguments []string
	}{
		{
			name:      "non-numeric defaultLimit in ConfigMap",
			configMap: map[string]string{"defaultLimit": "abc"},
		},
		{
			name:      "negative defaultLimit in ConfigMap",
			configMap: map[string]string{"defaultLimit": "-3"},
		},
		{
			name:      "negative defaultLimit in env",
			envValues: map[string]string{"EVALRUNNER_DEFAULT_LIMIT": "-1"},
		},
		{
			name:      "negative defaultLimit in flag",
			arguments: []string{"--default-limit=-2"},
		},
		{
			name:      "zero defaultBatchSize in ConfigMap",
			configMap: map[string]string{"defaultBatchSize": "0"},
		},
		{
			name:      "negative defaultBatchSize in env",
			envValues: map[string]string{"EVALRUNNER_DEFAULT_BATCH_SIZE": "-4"},
		},
		{
			name:      "zero defaultMaxSamplesPerEval in flag",
			arguments: []string{"--default-max-samples-per-eval=0"},
		},
		{
			name:      "non-numeric defaultMaxSamplesPerEval in ConfigMap",
			configMap: map[string]string{"defaultMaxSamplesPerEval": "many"},
		},
		{
			name:      "negative defaultBudgetUSD in ConfigMap",
			configMap: map[string]string{"defaultBudgetUSD": "-0.5"},
		},
		{
			name:      "NaN defaultBudgetUSD in ConfigMap",
			configMap: map[string]string{"defaultBudgetUSD": "NaN"},
		},
		{
			name:      "Inf defaultBudgetUSD in env",
			envValues: map[string]string{"EVALRUNNER_DEFAULT_BUDGET_USD": "Inf"},
		},
		{
			name:      "non-numeric defaultBudgetUSD in flag",
			arguments: []string{"--default-budget-usd=free"},
		},
		{
			name:      "zero workers in ConfigMap",
			configMap: map[string]string{"workers": "0"},
		},
		{
			name:      "negative workers in flag",
			arguments: []string{"--workers=-1"},
		},
		{
			name:      "zero queueSize in env",
			envValues: map[string]string{"EVALRUNNER_QUEUE_SIZE": "0"},
		},
		{
			name:      "negative queueSize in ConfigMap",
			configMap: map[string]string{"queueSize": "-10"},
		},
		{
			name:      "non-http runServerURL in ConfigMap",
			configMap: map[string]string{"runServerURL": "ftp://sessionserver:8080"},
		},
		{
			name:      "runServerURL missing host in flag",
			arguments: []string{"--run-server-url=http:///missing-host"},
		},
	}

	for _, testCase := range errorCases {
		t.Run(testCase.name, func(t *testing.T) {
			var configMap *corev1.ConfigMap
			if testCase.configMap != nil {
				configMap = &corev1.ConfigMap{Data: testCase.configMap}
			}
			var resolveOptions []options.ResolveOption
			if testCase.envValues != nil {
				resolveOptions = append(resolveOptions, options.WithLookupEnv(mapLookup(testCase.envValues)))
			} else {
				resolveOptions = append(resolveOptions, options.WithoutEnv())
			}

			var err error
			if len(testCase.arguments) > 0 {
				flagSet := flag.NewFlagSet("validation-error", flag.ContinueOnError)
				flagSet.SetOutput(io.Discard)
				_, err = Parse(flagSet, testCase.arguments, configMap, resolveOptions...)
			} else {
				_, err = Resolve(configMap, resolveOptions...)
			}
			if err == nil {
				t.Fatalf("expected error for %s, got nil", testCase.name)
			}
		})
	}
}

func TestLoadClusterConfig(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	t.Run("nil client returns nil", func(t *testing.T) {
		configMap, err := LoadClusterConfig(ctx, nil, DefaultNamespace, DefaultConfigMapName)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if configMap != nil {
			t.Fatalf("expected nil ConfigMap, got %v", configMap)
		}
	})

	t.Run("missing ConfigMap returns nil without error", func(t *testing.T) {
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()
		configMap, err := LoadClusterConfig(ctx, fakeClient, DefaultNamespace, DefaultConfigMapName)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if configMap != nil {
			t.Fatalf("expected nil ConfigMap, got %v", configMap)
		}
	})

	t.Run("reader error propagates", func(t *testing.T) {
		reader := &failingReader{err: errors.New("apiserver unavailable")}
		configMap, err := LoadClusterConfig(ctx, reader, DefaultNamespace, DefaultConfigMapName)
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !strings.Contains(err.Error(), "apiserver unavailable") {
			t.Errorf("expected error containing apiserver unavailable, got %v", err)
		}
		if configMap != nil {
			t.Fatalf("expected nil ConfigMap on error, got %v", configMap)
		}
	})

	t.Run("empty namespace and name fall back to defaults", func(t *testing.T) {
		existing := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: DefaultNamespace,
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				"defaultModel": "google/gemini-2.5-pro",
			},
		}
		fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existing).Build()
		configMap, err := LoadClusterConfig(ctx, fakeClient, "", "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if configMap == nil {
			t.Fatal("expected ConfigMap, got nil")
		}
		if configMap.Data["defaultModel"] != "google/gemini-2.5-pro" {
			t.Errorf("defaultModel = %q, want google/gemini-2.5-pro", configMap.Data["defaultModel"])
		}
	})
}

func TestResolve_Repositories(t *testing.T) {
	configMap := &corev1.ConfigMap{
		Data: map[string]string{
			"webhookRepositories": "*",
			configkeys.ConfigMapKeyRepositories: `
- name: gke-labs/disabled-repo
  branches: [main]
  pullRequests: false
- name: gke-labs/enabled-repo
  branches: [main]
  pullRequests: true
- name: gke-labs/default-repo
  branches: [main]
`,
		},
	}

	resolved, err := Resolve(configMap, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if len(resolved.Repositories) != 3 {
		t.Fatalf("expected 3 repositories, got %d", len(resolved.Repositories))
	}

	if resolved.PullRequestsEnabled("gke-labs/disabled-repo") {
		t.Errorf("expected PullRequestsEnabled=false for gke-labs/disabled-repo")
	}
	if resolved.PullRequestsEnabled("GKE-LABS/DISABLED-REPO") {
		t.Errorf("expected case-insensitive PullRequestsEnabled=false for GKE-LABS/DISABLED-REPO")
	}
	if resolved.PullRequestsEnabled("github.com/gke-labs/disabled-repo") {
		t.Errorf("expected PullRequestsEnabled=false for github.com/gke-labs/disabled-repo")
	}
	if !resolved.PullRequestsEnabled("gke-labs/enabled-repo") {
		t.Errorf("expected PullRequestsEnabled=true for gke-labs/enabled-repo")
	}
	if !resolved.PullRequestsEnabled("gke-labs/default-repo") {
		t.Errorf("expected PullRequestsEnabled=true for gke-labs/default-repo")
	}
	if !resolved.PullRequestsEnabled("other-org/unconfigured") {
		t.Errorf("expected PullRequestsEnabled=true for unconfigured repository")
	}

	badConfigMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyRepositories: "- name: nonsense\n",
		},
	}
	if _, err := Resolve(badConfigMap, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for invalid repositories ConfigMap value, got nil")
	}

	modelsConfigMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyRepositories: `
- name: gke-labs/multi-model-repo
  branches: [main]
  models:
    - google/gemini-3.8-flash
    - google/gemini-3.7-flash
  compareModels: true
`,
		},
	}
	resolvedModelsCfg, err := Resolve(modelsConfigMap, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve with models failed: %v", err)
	}
	if len(resolvedModelsCfg.Repositories) != 1 {
		t.Fatalf("expected 1 repository, got %d", len(resolvedModelsCfg.Repositories))
	}
	gotModels := resolvedModelsCfg.Repositories[0].Models
	if len(gotModels) != 2 || gotModels[0] != "google/gemini-3.8-flash" || gotModels[1] != "google/gemini-3.7-flash" {
		t.Errorf("got models %v, want [google/gemini-3.8-flash google/gemini-3.7-flash]", gotModels)
	}
	if !resolvedModelsCfg.Repositories[0].CompareModelsEnabled() {
		t.Errorf("expected CompareModelsEnabled()=true")
	}
}
