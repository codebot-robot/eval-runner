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
	"encoding"
	"flag"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/github"
	"github.com/gke-labs/eval-runner/pkg/options"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultNamespace is the default namespace where webhook and runs reside.
	DefaultNamespace = "eval-runner"

	// DefaultConfigMapName is the cluster ConfigMap name.
	DefaultConfigMapName = configkeys.DefaultConfigMapName

	// DefaultGitHubWebhookSecret is the default Secret name containing the webhook HMAC secret.
	DefaultGitHubWebhookSecret = "github-webhook"

	// DefaultGitHubAppSecret is the default Secret name containing GitHub App credentials.
	DefaultGitHubAppSecret = "github-app"

	// DefaultListenAddr is the default HTTP listen address.
	DefaultListenAddr = ":8080"

	// DefaultWorkers is the default number of worker goroutines.
	DefaultWorkers = 2

	// DefaultQueueSize is the default buffer size for the async work queue.
	DefaultQueueSize = 100

	// DefaultBatchSize is the default batch size for paired adaptive sampling.
	DefaultBatchSize = 8

	// DefaultMaxSamplesPerTask is the default maximum samples per task across batches.
	DefaultMaxSamplesPerTask = v1alpha1.DefaultMaxSamplesPerTask

	// DefaultAllowedCloneHosts is the default comma-separated allow-list of clone URL hosts.
	DefaultAllowedCloneHosts = "github.com"

	// ConfigMapKeyDefaultModel is the ConfigMap key for the default model.
	ConfigMapKeyDefaultModel = configkeys.ConfigMapKeyDefaultModel

	// ConfigMapKeyDefaultLimit is the ConfigMap key for the default sample limit.
	ConfigMapKeyDefaultLimit = configkeys.ConfigMapKeyDefaultLimit

	// ConfigMapKeyDefaultBatchSize is the ConfigMap key for the default batch size.
	ConfigMapKeyDefaultBatchSize = configkeys.ConfigMapKeyDefaultBatchSize

	// ConfigMapKeyDefaultMaxSamplesPerTask is the ConfigMap key for the default maximum samples per task.
	ConfigMapKeyDefaultMaxSamplesPerTask = configkeys.ConfigMapKeyDefaultMaxSamplesPerTask

	// ConfigMapKeyDefaultBudgetUSD is the ConfigMap key for the default budget in USD.
	ConfigMapKeyDefaultBudgetUSD = configkeys.ConfigMapKeyDefaultBudgetUSD

	// ConfigMapKeyDefaultCohort is the ConfigMap key for the default cohort.
	ConfigMapKeyDefaultCohort = configkeys.ConfigMapKeyDefaultCohort

	// ConfigMapKeyGitHubWebhookSecret is the ConfigMap key for the webhook secret name.
	ConfigMapKeyGitHubWebhookSecret = configkeys.ConfigMapKeyGitHubWebhookSecret

	// ConfigMapKeyWebhookRepositories is the ConfigMap key for repository allow-list.
	ConfigMapKeyWebhookRepositories = configkeys.ConfigMapKeyWebhookRepositories

	// ConfigMapKeyAllowedCloneHosts is the ConfigMap key for clone URL host allow-list.
	// An empty list defaults to "github.com".
	ConfigMapKeyAllowedCloneHosts = configkeys.ConfigMapKeyAllowedCloneHosts

	// ConfigSentinelDisabled is the sentinel value used in ConfigMap or CLI flags to explicitly disable
	// a credential or feature that otherwise has a non-empty built-in default.
	ConfigSentinelDisabled = configkeys.ConfigSentinelDisabled
)

// OptionalLimit represents an optional positive sample limit where nil means unlimited.
// Both "0" and the "none" sentinel (case-insensitive) clear the limit to nil.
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
	if trimmed == "" || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		limit.Value = nil
		return nil
	}
	parsed, err := strconv.Atoi(trimmed)
	if err != nil || parsed < 0 {
		return fmt.Errorf("must be a non-negative integer or %q, got %q", ConfigSentinelDisabled, string(text))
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

// OptionalBudgetUSD represents an optional positive comparison budget in USD where nil means unlimited.
// Both "0" and the "none" sentinel (case-insensitive) clear the budget to nil.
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
	if trimmed == "" || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		budget.Value = nil
		return nil
	}
	parsed, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < 0 {
		return fmt.Errorf("must be a non-negative number or %q, got %q", ConfigSentinelDisabled, string(text))
	}
	if parsed == 0 {
		budget.Value = nil
		return nil
	}
	budget.Value = &parsed
	return nil
}

// MarshalText formats the USD budget for display, using "0" when unlimited.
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

// Options holds the configurable webhook settings bound through pkg/options.
//
// Field names map deterministically through pkg/options:
//   - Namespace:                --namespace, EVALRUNNER_NAMESPACE, namespace
//   - ConfigmapName:            --configmap-name, EVALRUNNER_CONFIGMAP_NAME, configmapName
//   - ListenAddr:               --listen-addr, EVALRUNNER_LISTEN_ADDR, listenAddr
//   - GithubWebhookSecret:      --github-webhook-secret, EVALRUNNER_GITHUB_WEBHOOK_SECRET, githubWebhookSecret
//   - GithubAppSecret:          --github-app-secret, EVALRUNNER_GITHUB_APP_SECRET, githubAppSecret
//   - DefaultModel:             --default-model, EVALRUNNER_DEFAULT_MODEL, defaultModel
//   - DefaultCohort:            --default-cohort, EVALRUNNER_DEFAULT_COHORT, defaultCohort
//   - DefaultLimit:             --default-limit, EVALRUNNER_DEFAULT_LIMIT, defaultLimit
//   - DefaultBatchSize:         --default-batch-size, EVALRUNNER_DEFAULT_BATCH_SIZE, defaultBatchSize
//   - DefaultMaxSamplesPerTask: --default-max-samples-per-task, EVALRUNNER_DEFAULT_MAX_SAMPLES_PER_TASK, defaultMaxSamplesPerTask
//   - DefaultBudgetUSD:         --default-budget-usd, EVALRUNNER_DEFAULT_BUDGET_USD, defaultBudgetUSD
//   - WebhookRepositories:      --webhook-repositories, EVALRUNNER_WEBHOOK_REPOSITORIES, webhookRepositories
//   - AllowedCloneHosts:        --allowed-clone-hosts, EVALRUNNER_ALLOWED_CLONE_HOSTS, allowedCloneHosts
//   - Workers:                  --workers, EVALRUNNER_WORKERS, workers
//   - QueueSize:                --queue-size, EVALRUNNER_QUEUE_SIZE, queueSize
type Options struct {
	Namespace                string            `desc:"Kubernetes namespace to manage Runs and Comparisons in"`
	ConfigmapName            string            `desc:"Name of ConfigMap containing cluster settings"`
	ListenAddr               string            `desc:"TCP address for HTTP webhook server to listen on"`
	GithubWebhookSecret      string            `desc:"Name of Secret containing GitHub webhook secret"`
	GithubAppSecret          string            `desc:"Name of Secret containing GitHub App credentials"`
	DefaultModel             string            `desc:"Default model identifier for created Runs (e.g. mockllm/model)"`
	DefaultCohort            string            `desc:"Default cohort identifier for created Runs"`
	DefaultLimit             OptionalLimit     `desc:"Default sample limit for created Runs (0 = unlimited)"`
	DefaultBatchSize         int               `desc:"Default batch size for paired adaptive sampling"`
	DefaultMaxSamplesPerTask int               `desc:"Default maximum samples per task across batches"`
	DefaultBudgetUSD         OptionalBudgetUSD `desc:"Default comparison budget in USD across all tasks and batches (0 = unlimited)"`
	WebhookRepositories      []string          `desc:"Comma-separated allow-list of repositories (owner/repo)"`
	AllowedCloneHosts        []string          `desc:"Comma-separated allow-list of clone URL hosts (empty defaults to github.com)"`
	Workers                  int               `desc:"Number of concurrent worker goroutines"`
	QueueSize                int               `desc:"Queue buffer size for incoming webhook events"`
}

var (
	_ options.Defaulter = (*Options)(nil)
	_ options.Defaulter = (*Config)(nil)
)

// InitDefaults populates built-in default values for webhook options.
func (webhookOptions *Options) InitDefaults() {
	webhookOptions.Namespace = DefaultNamespace
	webhookOptions.ConfigmapName = DefaultConfigMapName
	webhookOptions.ListenAddr = DefaultListenAddr
	webhookOptions.GithubWebhookSecret = DefaultGitHubWebhookSecret
	webhookOptions.GithubAppSecret = DefaultGitHubAppSecret
	webhookOptions.DefaultModel = ""
	webhookOptions.DefaultCohort = ""
	webhookOptions.DefaultLimit = OptionalLimit{}
	webhookOptions.DefaultBatchSize = DefaultBatchSize
	webhookOptions.DefaultMaxSamplesPerTask = DefaultMaxSamplesPerTask
	webhookOptions.DefaultBudgetUSD = OptionalBudgetUSD{}
	webhookOptions.WebhookRepositories = nil
	webhookOptions.AllowedCloneHosts = []string{DefaultAllowedCloneHosts}
	webhookOptions.Workers = DefaultWorkers
	webhookOptions.QueueSize = DefaultQueueSize
}

// Normalize trims string fields, clears disableable fields set to the "none" sentinel,
// deduplicates AllowedCloneHosts, and restores built-in defaults for required non-empty strings
// and empty AllowedCloneHosts.
func (webhookOptions *Options) Normalize() {
	webhookOptions.Namespace = normalizeRequiredString(webhookOptions.Namespace, DefaultNamespace)
	webhookOptions.ConfigmapName = normalizeRequiredString(webhookOptions.ConfigmapName, DefaultConfigMapName)
	webhookOptions.ListenAddr = normalizeRequiredString(webhookOptions.ListenAddr, DefaultListenAddr)
	webhookOptions.GithubWebhookSecret = normalizeRequiredString(webhookOptions.GithubWebhookSecret, DefaultGitHubWebhookSecret)
	webhookOptions.GithubAppSecret = normalizeRequiredString(webhookOptions.GithubAppSecret, DefaultGitHubAppSecret)
	webhookOptions.DefaultModel = normalizeDisableableString(webhookOptions.DefaultModel)
	webhookOptions.DefaultCohort = normalizeDisableableString(webhookOptions.DefaultCohort)
	webhookOptions.WebhookRepositories = normalizeStringList(webhookOptions.WebhookRepositories)

	hosts := discovery.ParseHostList(strings.Join(webhookOptions.AllowedCloneHosts, ","))
	if len(hosts) > 0 {
		webhookOptions.AllowedCloneHosts = hosts
	} else {
		webhookOptions.AllowedCloneHosts = []string{DefaultAllowedCloneHosts}
	}
}

// Validate verifies numeric bounds on resolved webhook options.
func (webhookOptions Options) Validate() error {
	if webhookOptions.DefaultBatchSize <= 0 {
		return fmt.Errorf("defaultBatchSize must be a positive integer, got %d", webhookOptions.DefaultBatchSize)
	}
	if webhookOptions.DefaultMaxSamplesPerTask <= 0 {
		return fmt.Errorf("defaultMaxSamplesPerTask must be a positive integer, got %d", webhookOptions.DefaultMaxSamplesPerTask)
	}
	if webhookOptions.Workers <= 0 {
		return fmt.Errorf("workers must be a positive integer, got %d", webhookOptions.Workers)
	}
	if webhookOptions.QueueSize <= 0 {
		return fmt.Errorf("queueSize must be a positive integer, got %d", webhookOptions.QueueSize)
	}
	return nil
}

// ToConfig converts Options into a runtime Config with independent copies of slices and pointers.
func (webhookOptions Options) ToConfig() Config {
	var cfg Config
	cfg.applyOptions(webhookOptions)
	return cfg
}

func normalizeRequiredString(value, fallback string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return fallback
	}
	return trimmed
}

func normalizeDisableableString(value string) string {
	trimmed := strings.TrimSpace(value)
	if strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		return ""
	}
	return trimmed
}

func normalizeStringList(entries []string) []string {
	var normalized []string
	for _, entry := range entries {
		trimmed := strings.TrimSpace(entry)
		if trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}

func cloneStringSlice(entries []string) []string {
	if entries == nil {
		return nil
	}
	copied := make([]string, len(entries))
	copy(copied, entries)
	return copied
}

// Config holds settings for the eval-runner-webhook service.
type Config struct {
	Namespace                string
	ConfigMapName            string
	ListenAddr               string
	GitHubWebhookSecret      string
	DefaultModel             string
	DefaultCohort            string
	DefaultLimit             *int
	DefaultBatchSize         int
	DefaultMaxSamplesPerTask int
	DefaultBudgetUSD         *float64
	WebhookRepositories      []string
	AllowedCloneHosts        []string
	Workers                  int
	QueueSize                int

	// StaticWebhookSecret optionally provides the HMAC secret directly (useful for testing or env vars).
	StaticWebhookSecret []byte `options:"-"`

	// Client is the Kubernetes client used for reading Secrets/ConfigMaps and managing Runs/Comparisons.
	Client client.Client `options:"-"`

	// Forge optionally provides a direct Forge abstraction for tests and repository queries.
	Forge forge.Forge `options:"-"`

	// ForgeRegistry optionally provides a multi-host forge registry.
	ForgeRegistry *forge.Registry `options:"-"`

	// Consumer optionally provides an explicit Consumer.
	Consumer *consumer.Consumer `options:"-"`

	// GitHubAppSecret optionally specifies the Secret name containing GitHub App credentials.
	GitHubAppSecret string

	// GitHubClient optionally provides a direct GitHub client for tests and API calls.
	GitHubClient github.Client `options:"-"`
}

// InitDefaults populates built-in default values on Config without clearing runtime dependencies.
func (cfg *Config) InitDefaults() {
	var defaults Options
	defaults.InitDefaults()
	cfg.applyOptions(defaults)
}

func (cfg *Config) applyOptions(webhookOptions Options) {
	cfg.Namespace = webhookOptions.Namespace
	cfg.ConfigMapName = webhookOptions.ConfigmapName
	cfg.ListenAddr = webhookOptions.ListenAddr
	cfg.GitHubWebhookSecret = webhookOptions.GithubWebhookSecret
	cfg.GitHubAppSecret = webhookOptions.GithubAppSecret
	cfg.DefaultModel = webhookOptions.DefaultModel
	cfg.DefaultCohort = webhookOptions.DefaultCohort
	cfg.DefaultLimit = webhookOptions.DefaultLimit.Clone()
	cfg.DefaultBatchSize = webhookOptions.DefaultBatchSize
	cfg.DefaultMaxSamplesPerTask = webhookOptions.DefaultMaxSamplesPerTask
	cfg.DefaultBudgetUSD = webhookOptions.DefaultBudgetUSD.Clone()
	cfg.WebhookRepositories = cloneStringSlice(webhookOptions.WebhookRepositories)
	cfg.AllowedCloneHosts = cloneStringSlice(webhookOptions.AllowedCloneHosts)
	cfg.Workers = webhookOptions.Workers
	cfg.QueueSize = webhookOptions.QueueSize
}

// RawWebhookFlags captures explicit flags passed on the command line.
type RawWebhookFlags struct {
	Namespace                string
	ConfigMapName            string
	ListenAddr               string
	GitHubWebhookSecret      string
	GitHubAppSecret          string
	DefaultModel             string
	DefaultCohort            string
	DefaultLimit             *int
	DefaultBatchSize         *int
	DefaultMaxSamplesPerTask *int
	DefaultBudgetUSD         *float64
	WebhookRepositories      string
	AllowedCloneHosts        string
	Workers                  int
	QueueSize                int
	Explicit                 map[string]bool
}

// IsExplicit reports whether a flag was explicitly set on the command line.
func (f RawWebhookFlags) IsExplicit(name string) bool {
	if f.Explicit == nil {
		return false
	}
	return f.Explicit[name]
}

// DefaultConfig returns a Config initialized with built-in default values.
func DefaultConfig() Config {
	var cfg Config
	cfg.InitDefaults()
	return cfg
}

// BindFlags initializes built-in defaults on target and registers the webhook CLI
// flags on flagSet via pkg/options.
func BindFlags(flagSet *flag.FlagSet, target *Options) error {
	if err := options.InitDefaults(target); err != nil {
		return err
	}
	return options.BindFlags(flagSet, target)
}

// Parse initializes defaults, binds webhook flags on flagSet, parses arguments,
// and resolves Config with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
func Parse(flagSet *flag.FlagSet, arguments []string, configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (Config, error) {
	var target Options
	if err := BindFlags(flagSet, &target); err != nil {
		return Config{}, err
	}
	if err := flagSet.Parse(arguments); err != nil {
		return Config{}, err
	}
	combinedOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	combinedOptions = append(combinedOptions, resolveOptions...)
	combinedOptions = append(combinedOptions, options.WithFlagSet(flagSet))
	return Resolve(configMap, combinedOptions...)
}

// Resolve resolves webhook configuration using pkg/options with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
//
// Any options.ResolveOption values (such as options.WithFlagSet, options.WithLookupEnv,
// options.WithEnvPrefix, or options.WithoutEnv) are forwarded to options.Resolve.
// Resolution runs into a fresh Options/Config so keys removed from an updated ConfigMap
// revert to defaults and malformed updates leave caller state untouched.
func Resolve(configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (Config, error) {
	var data map[string]string
	if configMap != nil {
		data = configMap.Data
	}

	combinedOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	combinedOptions = append(combinedOptions, options.WithMap(data))
	combinedOptions = append(combinedOptions, resolveOptions...)

	var resolved Options
	if err := options.Resolve(&resolved, combinedOptions...); err != nil {
		return Config{}, err
	}
	resolved.Normalize()
	if err := resolved.Validate(); err != nil {
		return Config{}, err
	}
	return resolved.ToConfig(), nil
}

// LoadClusterConfig loads the specified ConfigMap from the Kubernetes API.
func LoadClusterConfig(ctx context.Context, cl client.Reader, namespace, configMapName string) (*corev1.ConfigMap, error) {
	if cl == nil {
		return nil, nil
	}
	if namespace == "" {
		namespace = DefaultNamespace
	}
	if configMapName == "" {
		configMapName = DefaultConfigMapName
	}
	var cm corev1.ConfigMap
	key := types.NamespacedName{
		Namespace: namespace,
		Name:      configMapName,
	}
	if err := cl.Get(ctx, key, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get cluster ConfigMap %s/%s: %w", namespace, configMapName, err)
	}
	return &cm, nil
}

// ResolveWebhookConfig resolves configuration using precedence:
// explicit flag > environment variable > ConfigMap value > built-in default.
//
// Prefer Resolve with options.WithFlagSet when a parsed flag.FlagSet is available.
func ResolveWebhookConfig(cm *corev1.ConfigMap, flags RawWebhookFlags, cl client.Client) (Config, error) {
	flagSet, err := buildFlagSetFromRawFlags(flags)
	if err != nil {
		return Config{}, err
	}

	cfg, err := Resolve(cm, options.WithFlagSet(flagSet))
	if err != nil {
		return Config{}, err
	}
	cfg.Client = cl
	return cfg, nil
}

func buildFlagSetFromRawFlags(flags RawWebhookFlags) (*flag.FlagSet, error) {
	flagSet := flag.NewFlagSet("webhook", flag.ContinueOnError)
	var bound Options
	if err := BindFlags(flagSet, &bound); err != nil {
		return nil, err
	}

	if flags.IsExplicit("namespace") && flags.Namespace != "" {
		if err := flagSet.Set("namespace", flags.Namespace); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("configmap-name") && flags.ConfigMapName != "" {
		if err := flagSet.Set("configmap-name", flags.ConfigMapName); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("listen-addr") && flags.ListenAddr != "" {
		if err := flagSet.Set("listen-addr", flags.ListenAddr); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("workers") && flags.Workers > 0 {
		if err := flagSet.Set("workers", strconv.Itoa(flags.Workers)); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("queue-size") && flags.QueueSize > 0 {
		if err := flagSet.Set("queue-size", strconv.Itoa(flags.QueueSize)); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("github-webhook-secret") && flags.GitHubWebhookSecret != "" {
		if err := flagSet.Set("github-webhook-secret", flags.GitHubWebhookSecret); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("github-app-secret") && flags.GitHubAppSecret != "" {
		if err := flagSet.Set("github-app-secret", flags.GitHubAppSecret); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("default-model") {
		if err := flagSet.Set("default-model", flags.DefaultModel); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("default-cohort") {
		if err := flagSet.Set("default-cohort", flags.DefaultCohort); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("default-limit") && flags.DefaultLimit != nil {
		if err := flagSet.Set("default-limit", strconv.Itoa(*flags.DefaultLimit)); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("default-batch-size") && flags.DefaultBatchSize != nil {
		if err := flagSet.Set("default-batch-size", strconv.Itoa(*flags.DefaultBatchSize)); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("default-max-samples-per-task") && flags.DefaultMaxSamplesPerTask != nil {
		if err := flagSet.Set("default-max-samples-per-task", strconv.Itoa(*flags.DefaultMaxSamplesPerTask)); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("default-budget-usd") && flags.DefaultBudgetUSD != nil {
		if err := flagSet.Set("default-budget-usd", strconv.FormatFloat(*flags.DefaultBudgetUSD, 'f', -1, 64)); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("webhook-repositories") {
		if err := flagSet.Set("webhook-repositories", flags.WebhookRepositories); err != nil {
			return nil, err
		}
	}
	if flags.IsExplicit("allowed-clone-hosts") {
		if err := flagSet.Set("allowed-clone-hosts", flags.AllowedCloneHosts); err != nil {
			return nil, err
		}
	}

	return flagSet, nil
}

// IsHostAllowed checks whether host (e.g. "github.com") is in allowList using exact,
// case-insensitive comparison. Wildcards are not supported.
// If allowList is empty, all hosts are rejected (fail-closed).
func IsHostAllowed(host string, allowList []string) bool {
	if len(allowList) == 0 {
		return false
	}
	normalized := strings.ToLower(strings.TrimSpace(host))
	if normalized == "" {
		return false
	}
	for _, allowed := range allowList {
		trimmed := strings.ToLower(strings.TrimSpace(allowed))
		if trimmed == normalized {
			return true
		}
	}
	return false
}

// ParseRepositoryList parses a comma-separated list of repository names ("owner/repo").
func ParseRepositoryList(s string) []string {
	var repos []string
	for _, part := range strings.Split(s, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			repos = append(repos, trimmed)
		}
	}
	return repos
}

// IsRepositoryAllowed checks whether repo (e.g. "gke-labs/eval-runner") is allowed.
// If allowList is empty, all repositories are rejected (fail-closed).
// An entry of "*" allows all repositories.
func IsRepositoryAllowed(repo string, allowList []string) bool {
	if len(allowList) == 0 {
		return false
	}
	normalized := strings.ToLower(strings.TrimSpace(repo))
	if normalized == "" {
		return false
	}
	for _, allowed := range allowList {
		trimmed := strings.TrimSpace(allowed)
		if trimmed == "*" || strings.ToLower(trimmed) == normalized {
			return true
		}
	}
	return false
}

// IsMultiRepo reports whether the configuration allows multiple repositories.
func (cfg Config) IsMultiRepo() bool {
	return consumer.IsMultiRepo(cfg.WebhookRepositories)
}
