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
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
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

func intPointer(value int) *int {
	return &value
}

func float64Pointer(value float64) *float64 {
	return &value
}

func TestInitDefaults(t *testing.T) {
	t.Run("Options InitDefaults via pkg/options", func(t *testing.T) {
		var webhookOptions Options
		if err := options.InitDefaults(&webhookOptions); err != nil {
			t.Fatalf("options.InitDefaults(&webhookOptions) failed: %v", err)
		}

		want := Options{
			Namespace:                DefaultNamespace,
			ConfigmapName:            DefaultConfigMapName,
			ListenAddr:               DefaultListenAddr,
			GithubWebhookSecret:      DefaultGitHubWebhookSecret,
			GithubAppSecret:          DefaultGitHubAppSecret,
			DefaultModel:             "",
			DefaultCohort:            "",
			DefaultLimit:             options.OptionalLimit{},
			DefaultBatchSize:         DefaultBatchSize,
			DefaultMaxSamplesPerEval: DefaultMaxSamplesPerEval,
			DefaultBudgetUSD:         options.OptionalBudgetUSD{},
			WebhookRepositories:      nil,
			AllowedCloneHosts:        []string{DefaultAllowedCloneHosts},
			Workers:                  DefaultWorkers,
			QueueSize:                DefaultQueueSize,
		}
		if !reflect.DeepEqual(webhookOptions, want) {
			t.Errorf("Options.InitDefaults mismatch: got %+v, want %+v", webhookOptions, want)
		}
	})

	t.Run("Config InitDefaults preserves runtime dependencies", func(t *testing.T) {
		staticSecret := []byte("my-secret")
		cfg := Config{
			StaticWebhookSecret: staticSecret,
		}
		if err := options.InitDefaults(&cfg); err != nil {
			t.Fatalf("options.InitDefaults(&cfg) failed: %v", err)
		}

		want := DefaultConfig()
		want.StaticWebhookSecret = staticSecret
		if !reflect.DeepEqual(cfg, want) {
			t.Errorf("Config.InitDefaults mismatch: got %+v, want %+v", cfg, want)
		}
		if cfg.GitHubAppSecret != DefaultGitHubAppSecret {
			t.Errorf("GitHubAppSecret = %q, want %q", cfg.GitHubAppSecret, DefaultGitHubAppSecret)
		}
	})
}

func TestOptionsBindingAllFormats(t *testing.T) {
	want := Config{
		Namespace:                "eval-prod",
		ConfigMapName:            "custom-eval-config",
		ListenAddr:               ":9090",
		GitHubWebhookSecret:      "prod-webhook-secret",
		GitHubAppSecret:          "prod-github-app",
		DefaultModel:             "google/gemini-2.5-pro",
		DefaultCohort:            "nightly-2026",
		DefaultLimit:             intPointer(25),
		DefaultBatchSize:         16,
		DefaultMaxSamplesPerEval: 96,
		DefaultBudgetUSD:         float64Pointer(3.75),
		WebhookRepositories:      []string{"gke-labs/eval-runner", "org/other-repo"},
		AllowedCloneHosts:        []string{"github.com", "git.internal.example"},
		Workers:                  6,
		QueueSize:                250,
	}

	t.Run("CLI flags", func(t *testing.T) {
		flagSet := flag.NewFlagSet("webhook-flags", flag.ContinueOnError)
		var boundOptions Options
		if err := BindFlags(flagSet, &boundOptions); err != nil {
			t.Fatalf("BindFlags failed: %v", err)
		}

		expectedFlags := []struct {
			name         string
			defaultValue string
		}{
			{name: "namespace", defaultValue: DefaultNamespace},
			{name: "configmap-name", defaultValue: DefaultConfigMapName},
			{name: "listen-addr", defaultValue: DefaultListenAddr},
			{name: "github-webhook-secret", defaultValue: DefaultGitHubWebhookSecret},
			{name: "github-app-secret", defaultValue: DefaultGitHubAppSecret},
			{name: "default-model", defaultValue: ""},
			{name: "default-cohort", defaultValue: ""},
			{name: "default-limit", defaultValue: "0"},
			{name: "default-batch-size", defaultValue: "8"},
			{name: "default-max-samples-per-eval", defaultValue: "64"},
			{name: "default-budget-usd", defaultValue: "0"},
			{name: "webhook-repositories", defaultValue: ""},
			{name: "allowed-clone-hosts", defaultValue: DefaultAllowedCloneHosts},
			{name: "workers", defaultValue: "2"},
			{name: "queue-size", defaultValue: "100"},
		}
		for _, expectedFlag := range expectedFlags {
			registered := flagSet.Lookup(expectedFlag.name)
			if registered == nil {
				t.Errorf("expected flag --%s to be registered", expectedFlag.name)
				continue
			}
			if registered.DefValue != expectedFlag.defaultValue {
				t.Errorf("flag --%s default = %q, want %q", expectedFlag.name, registered.DefValue, expectedFlag.defaultValue)
			}
		}

		arguments := []string{
			"--namespace=eval-prod",
			"--configmap-name=custom-eval-config",
			"--listen-addr=:9090",
			"--github-webhook-secret=prod-webhook-secret",
			"--github-app-secret=prod-github-app",
			"--default-model=google/gemini-2.5-pro",
			"--default-cohort=nightly-2026",
			"--default-limit=25",
			"--default-batch-size=16",
			"--default-max-samples-per-eval=96",
			"--default-budget-usd=3.75",
			"--webhook-repositories=gke-labs/eval-runner, org/other-repo",
			"--allowed-clone-hosts=github.com, git.internal.example",
			"--workers=6",
			"--queue-size=250",
		}
		if err := flagSet.Parse(arguments); err != nil {
			t.Fatalf("flagSet.Parse failed: %v", err)
		}

		resolved, err := Resolve(nil, options.WithFlagSet(flagSet), options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if !reflect.DeepEqual(resolved, want) {
			t.Errorf("resolved from flags mismatch: got %+v, want %+v", resolved, want)
		}
	})

	t.Run("environment variables", func(t *testing.T) {
		envValues := map[string]string{
			"EVALRUNNER_NAMESPACE":                    "eval-prod",
			"EVALRUNNER_CONFIGMAP_NAME":               "custom-eval-config",
			"EVALRUNNER_LISTEN_ADDR":                  ":9090",
			"EVALRUNNER_GITHUB_WEBHOOK_SECRET":        "prod-webhook-secret",
			"EVALRUNNER_GITHUB_APP_SECRET":            "prod-github-app",
			"EVALRUNNER_DEFAULT_MODEL":                "google/gemini-2.5-pro",
			"EVALRUNNER_DEFAULT_COHORT":               "nightly-2026",
			"EVALRUNNER_DEFAULT_LIMIT":                "25",
			"EVALRUNNER_DEFAULT_BATCH_SIZE":           "16",
			"EVALRUNNER_DEFAULT_MAX_SAMPLES_PER_EVAL": "96",
			"EVALRUNNER_DEFAULT_BUDGET_USD":           "3.75",
			"EVALRUNNER_WEBHOOK_REPOSITORIES":         "gke-labs/eval-runner, org/other-repo",
			"EVALRUNNER_ALLOWED_CLONE_HOSTS":          "github.com, git.internal.example",
			"EVALRUNNER_WORKERS":                      "6",
			"EVALRUNNER_QUEUE_SIZE":                   "250",
		}

		resolved, err := Resolve(nil, options.WithLookupEnv(mapLookup(envValues)))
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if !reflect.DeepEqual(resolved, want) {
			t.Errorf("resolved from env mismatch: got %+v, want %+v", resolved, want)
		}
	})

	t.Run("ConfigMap keys with repositories parsed and unrelated controller keys ignored cleanly", func(t *testing.T) {
		repositoriesYAML := `- name: gke-labs/eval-runner
  branches: [main]
`
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "eval-prod",
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				"namespace":     "eval-prod",
				"configmapName": "custom-eval-config",
				"listenAddr":    ":9090",
				configkeys.ConfigMapKeyGitHubWebhookSecret:      "prod-webhook-secret",
				configkeys.ConfigMapKeyGitHubAppSecret:          "prod-github-app",
				configkeys.ConfigMapKeyDefaultModel:             "google/gemini-2.5-pro",
				configkeys.ConfigMapKeyDefaultCohort:            "nightly-2026",
				configkeys.ConfigMapKeyDefaultLimit:             "25",
				configkeys.ConfigMapKeyDefaultBatchSize:         "16",
				configkeys.ConfigMapKeyDefaultMaxSamplesPerEval: "96",
				configkeys.ConfigMapKeyDefaultBudgetUSD:         "3.75",
				configkeys.ConfigMapKeyWebhookRepositories:      "gke-labs/eval-runner, org/other-repo",
				configkeys.ConfigMapKeyAllowedCloneHosts:        "github.com, git.internal.example",
				"workers":                                       "6",
				"queueSize":                                     "250",
				configkeys.ConfigMapKeyRepositories:             repositoriesYAML,
				// Structured YAML/JSON keys belonging to other components in eval-runner-config.
				configkeys.ConfigMapKeyModelPrices:    `{"google/gemini-2.5-pro":{"inputPer1M":1.25,"outputPer1M":10.0}}`,
				configkeys.ConfigMapKeyArtifactBucket: "gs://eval-runner-artifacts",
			},
		}

		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		wantWithRepos := want
		wantWithRepos.Repositories = []consumer.RepoConfig{
			{
				Name:     "gke-labs/eval-runner",
				Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
				Branches: []string{"main"},
			},
		}
		if !reflect.DeepEqual(resolved, wantWithRepos) {
			t.Errorf("resolved from ConfigMap mismatch: got %+v, want %+v", resolved, wantWithRepos)
		}
	})
}

func TestResolve_Precedence(t *testing.T) {
	configMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyGitHubWebhookSecret:      "cm-webhook-secret",
			configkeys.ConfigMapKeyGitHubAppSecret:          "cm-app-secret",
			configkeys.ConfigMapKeyDefaultModel:             "cm-model",
			configkeys.ConfigMapKeyDefaultCohort:            "cm-cohort",
			configkeys.ConfigMapKeyDefaultLimit:             "10",
			configkeys.ConfigMapKeyDefaultBatchSize:         "12",
			configkeys.ConfigMapKeyDefaultMaxSamplesPerEval: "48",
			configkeys.ConfigMapKeyDefaultBudgetUSD:         "2.50",
			configkeys.ConfigMapKeyWebhookRepositories:      "cm-org/cm-repo",
			configkeys.ConfigMapKeyAllowedCloneHosts:        "cm.git.example",
			"workers":                                       "4",
			"queueSize":                                     "150",
		},
	}

	envValues := map[string]string{
		"EVALRUNNER_GITHUB_WEBHOOK_SECRET": "env-webhook-secret",
		"EVALRUNNER_DEFAULT_MODEL":         "env-model",
		"EVALRUNNER_DEFAULT_LIMIT":         "20",
		"EVALRUNNER_DEFAULT_BATCH_SIZE":    "16",
		"EVALRUNNER_DEFAULT_BUDGET_USD":    "5.00",
		"EVALRUNNER_WEBHOOK_REPOSITORIES":  "env-org/env-repo",
		"EVALRUNNER_WORKERS":               "6",
	}

	// Explicit flags override env and ConfigMap, including when matching built-in defaults or clearing values.
	arguments := []string{
		"--github-webhook-secret=flag-webhook-secret",
		"--default-model=" + ConfigSentinelDisabled,
		"--default-batch-size=8",
		"--default-budget-usd=0",
		"--workers=2",
	}

	flagSet := flag.NewFlagSet("precedence", flag.ContinueOnError)
	resolved, err := Parse(flagSet, arguments, configMap, options.WithLookupEnv(mapLookup(envValues)))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	want := Config{
		Namespace:                DefaultNamespace,
		ConfigMapName:            DefaultConfigMapName,
		ListenAddr:               DefaultListenAddr,
		GitHubWebhookSecret:      "flag-webhook-secret",
		GitHubAppSecret:          "cm-app-secret",
		DefaultModel:             "",
		DefaultCohort:            "cm-cohort",
		DefaultLimit:             intPointer(20),
		DefaultBatchSize:         8,
		DefaultMaxSamplesPerEval: 48,
		DefaultBudgetUSD:         nil,
		WebhookRepositories:      []string{"env-org/env-repo"},
		AllowedCloneHosts:        []string{"cm.git.example"},
		Workers:                  2,
		QueueSize:                150,
	}
	if !reflect.DeepEqual(resolved, want) {
		t.Errorf("precedence mismatch: got %+v, want %+v", resolved, want)
	}
}

func TestResolve_SentinelsAndNormalization(t *testing.T) {
	t.Run("ConfigMap none sentinels clear optional fields and restore default clone host", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				configkeys.ConfigMapKeyDefaultModel:        "  NoNe  ",
				configkeys.ConfigMapKeyDefaultCohort:       "NONE",
				configkeys.ConfigMapKeyDefaultLimit:        "none",
				configkeys.ConfigMapKeyDefaultBudgetUSD:    "NONE",
				configkeys.ConfigMapKeyWebhookRepositories: "none",
				configkeys.ConfigMapKeyAllowedCloneHosts:   "none",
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
	})

	t.Run("env none sentinels override ConfigMap values", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				configkeys.ConfigMapKeyDefaultModel:        "cm-model",
				configkeys.ConfigMapKeyDefaultCohort:       "cm-cohort",
				configkeys.ConfigMapKeyDefaultLimit:        "15",
				configkeys.ConfigMapKeyDefaultBudgetUSD:    "1.5",
				configkeys.ConfigMapKeyWebhookRepositories: "gke-labs/eval-runner",
				configkeys.ConfigMapKeyAllowedCloneHosts:   "git.internal.example",
			},
		}
		envValues := map[string]string{
			"EVALRUNNER_DEFAULT_MODEL":        "none",
			"EVALRUNNER_DEFAULT_COHORT":       "NONE",
			"EVALRUNNER_DEFAULT_LIMIT":        "0",
			"EVALRUNNER_DEFAULT_BUDGET_USD":   "none",
			"EVALRUNNER_WEBHOOK_REPOSITORIES": "none",
			"EVALRUNNER_ALLOWED_CLONE_HOSTS":  "none",
		}
		resolved, err := Resolve(configMap, options.WithLookupEnv(mapLookup(envValues)))
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved.DefaultModel != "" || resolved.DefaultCohort != "" {
			t.Errorf("expected empty model/cohort, got model=%q cohort=%q", resolved.DefaultModel, resolved.DefaultCohort)
		}
		if resolved.DefaultLimit != nil || resolved.DefaultBudgetUSD != nil {
			t.Errorf("expected nil limit/budget, got limit=%v budget=%v", resolved.DefaultLimit, resolved.DefaultBudgetUSD)
		}
		if len(resolved.WebhookRepositories) != 0 {
			t.Errorf("expected empty WebhookRepositories, got %v", resolved.WebhookRepositories)
		}
		if !reflect.DeepEqual(resolved.AllowedCloneHosts, []string{DefaultAllowedCloneHosts}) {
			t.Errorf("AllowedCloneHosts = %v, want [%s]", resolved.AllowedCloneHosts, DefaultAllowedCloneHosts)
		}
	})

	t.Run("AllowedCloneHosts deduplicates hosts preserving order", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				configkeys.ConfigMapKeyAllowedCloneHosts: "github.com, git.example.com, github.com,  ",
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
			configMap: map[string]string{configkeys.ConfigMapKeyDefaultLimit: "abc"},
		},
		{
			name:      "negative defaultLimit in ConfigMap",
			configMap: map[string]string{configkeys.ConfigMapKeyDefaultLimit: "-3"},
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
			configMap: map[string]string{configkeys.ConfigMapKeyDefaultBatchSize: "0"},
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
			configMap: map[string]string{configkeys.ConfigMapKeyDefaultMaxSamplesPerEval: "many"},
		},
		{
			name:      "negative defaultBudgetUSD in ConfigMap",
			configMap: map[string]string{configkeys.ConfigMapKeyDefaultBudgetUSD: "-0.5"},
		},
		{
			name:      "NaN defaultBudgetUSD in ConfigMap",
			configMap: map[string]string{configkeys.ConfigMapKeyDefaultBudgetUSD: "NaN"},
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

func TestResolve_AtomicLiveReloadSemantics(t *testing.T) {
	// Bind and parse an explicit CLI flag override that must survive every ConfigMap reload.
	flagSet := flag.NewFlagSet("live-reload", flag.ContinueOnError)
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	if err := flagSet.Parse([]string{"--listen-addr=:9000", "--workers=4"}); err != nil {
		t.Fatalf("flagSet.Parse failed: %v", err)
	}

	envValues := map[string]string{
		"EVALRUNNER_GITHUB_APP_SECRET": "env-github-app",
	}

	resolveOptions := []options.ResolveOption{
		options.WithFlagSet(flagSet),
		options.WithLookupEnv(mapLookup(envValues)),
	}

	// 1. Initial ConfigMap load.
	initialConfigMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyDefaultModel:             "google/gemini-2.5-flash",
			configkeys.ConfigMapKeyDefaultCohort:            "cohort-a",
			configkeys.ConfigMapKeyDefaultLimit:             "12",
			configkeys.ConfigMapKeyDefaultBatchSize:         "16",
			configkeys.ConfigMapKeyDefaultMaxSamplesPerEval: "48",
			configkeys.ConfigMapKeyDefaultBudgetUSD:         "1.25",
			configkeys.ConfigMapKeyWebhookRepositories:      "gke-labs/eval-runner",
			configkeys.ConfigMapKeyAllowedCloneHosts:        "github.com, git.corp.example",
			configkeys.ConfigMapKeyGitHubAppSecret:          "cm-github-app",
			"listenAddr":                                    ":7777",
			"workers":                                       "9",
		},
	}

	activeConfig, err := Resolve(initialConfigMap, resolveOptions...)
	if err != nil {
		t.Fatalf("initial Resolve failed: %v", err)
	}
	wantInitial := Config{
		Namespace:                DefaultNamespace,
		ConfigMapName:            DefaultConfigMapName,
		ListenAddr:               ":9000",
		GitHubWebhookSecret:      DefaultGitHubWebhookSecret,
		GitHubAppSecret:          "env-github-app",
		DefaultModel:             "google/gemini-2.5-flash",
		DefaultCohort:            "cohort-a",
		DefaultLimit:             intPointer(12),
		DefaultBatchSize:         16,
		DefaultMaxSamplesPerEval: 48,
		DefaultBudgetUSD:         float64Pointer(1.25),
		WebhookRepositories:      []string{"gke-labs/eval-runner"},
		AllowedCloneHosts:        []string{"github.com", "git.corp.example"},
		Workers:                  4,
		QueueSize:                DefaultQueueSize,
	}
	if !reflect.DeepEqual(activeConfig, wantInitial) {
		t.Fatalf("initial activeConfig mismatch: got %+v, want %+v", activeConfig, wantInitial)
	}

	// 2. Updated ConfigMap removes several keys -> removed keys revert to defaults while explicit flag & env remain.
	updatedConfigMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyDefaultModel:        "google/gemini-2.5-pro",
			configkeys.ConfigMapKeyWebhookRepositories: "gke-labs/eval-runner, org/repo-b",
		},
	}
	reloadedConfig, err := Resolve(updatedConfigMap, resolveOptions...)
	if err != nil {
		t.Fatalf("updated Resolve failed: %v", err)
	}
	activeConfig = reloadedConfig

	wantUpdated := Config{
		Namespace:                DefaultNamespace,
		ConfigMapName:            DefaultConfigMapName,
		ListenAddr:               ":9000",
		GitHubWebhookSecret:      DefaultGitHubWebhookSecret,
		GitHubAppSecret:          "env-github-app",
		DefaultModel:             "google/gemini-2.5-pro",
		DefaultCohort:            "",
		DefaultLimit:             nil,
		DefaultBatchSize:         DefaultBatchSize,
		DefaultMaxSamplesPerEval: DefaultMaxSamplesPerEval,
		DefaultBudgetUSD:         nil,
		WebhookRepositories:      []string{"gke-labs/eval-runner", "org/repo-b"},
		AllowedCloneHosts:        []string{DefaultAllowedCloneHosts},
		Workers:                  4,
		QueueSize:                DefaultQueueSize,
	}
	if !reflect.DeepEqual(activeConfig, wantUpdated) {
		t.Fatalf("reloaded activeConfig mismatch: got %+v, want %+v", activeConfig, wantUpdated)
	}

	// 3. Malformed ConfigMap update fails atomically without corrupting activeConfig.
	malformedConfigMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyDefaultModel:     "should-not-apply",
			configkeys.ConfigMapKeyDefaultBatchSize: "invalid-int",
		},
	}
	if candidate, reloadErr := Resolve(malformedConfigMap, resolveOptions...); reloadErr == nil {
		t.Fatalf("expected error on malformed ConfigMap, got config %+v", candidate)
	}
	if !reflect.DeepEqual(activeConfig, wantUpdated) {
		t.Fatalf("activeConfig mutated after malformed reload: got %+v, want %+v", activeConfig, wantUpdated)
	}

	// 4. Deleted ConfigMap (nil) reverts all ConfigMap-only keys to defaults while keeping env and explicit flags.
	deletedConfig, err := Resolve(nil, resolveOptions...)
	if err != nil {
		t.Fatalf("nil ConfigMap Resolve failed: %v", err)
	}
	activeConfig = deletedConfig

	wantDeleted := Config{
		Namespace:                DefaultNamespace,
		ConfigMapName:            DefaultConfigMapName,
		ListenAddr:               ":9000",
		GitHubWebhookSecret:      DefaultGitHubWebhookSecret,
		GitHubAppSecret:          "env-github-app",
		DefaultModel:             "",
		DefaultCohort:            "",
		DefaultLimit:             nil,
		DefaultBatchSize:         DefaultBatchSize,
		DefaultMaxSamplesPerEval: DefaultMaxSamplesPerEval,
		DefaultBudgetUSD:         nil,
		WebhookRepositories:      nil,
		AllowedCloneHosts:        []string{DefaultAllowedCloneHosts},
		Workers:                  4,
		QueueSize:                DefaultQueueSize,
	}
	if !reflect.DeepEqual(activeConfig, wantDeleted) {
		t.Fatalf("post-delete activeConfig mismatch: got %+v, want %+v", activeConfig, wantDeleted)
	}
}

func TestParse_OSEnvPrecedence(t *testing.T) {
	t.Setenv("EVALRUNNER_DEFAULT_MODEL", "env-model")
	t.Setenv("EVALRUNNER_DEFAULT_BATCH_SIZE", "24")

	configMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyDefaultModel:     "cm-model",
			configkeys.ConfigMapKeyDefaultCohort:    "cm-cohort",
			configkeys.ConfigMapKeyDefaultBatchSize: "12",
		},
	}

	flagSet := flag.NewFlagSet("os-env-precedence", flag.ContinueOnError)
	resolved, err := Parse(flagSet, []string{"--default-batch-size=32"}, configMap)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}
	if resolved.DefaultModel != "env-model" {
		t.Errorf("DefaultModel = %q, want env-model", resolved.DefaultModel)
	}
	if resolved.DefaultCohort != "cm-cohort" {
		t.Errorf("DefaultCohort = %q, want cm-cohort", resolved.DefaultCohort)
	}
	if resolved.DefaultBatchSize != 32 {
		t.Errorf("DefaultBatchSize = %d, want 32", resolved.DefaultBatchSize)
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
				configkeys.ConfigMapKeyDefaultModel: "google/gemini-2.5-pro",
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
		if configMap.Data[configkeys.ConfigMapKeyDefaultModel] != "google/gemini-2.5-pro" {
			t.Errorf("defaultModel = %q, want google/gemini-2.5-pro", configMap.Data[configkeys.ConfigMapKeyDefaultModel])
		}
	})
}

func TestResolve_Repositories(t *testing.T) {
	configMap := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyWebhookRepositories: "*",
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
