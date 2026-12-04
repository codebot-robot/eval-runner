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

package controller

import (
	"context"
	"encoding"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/github"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultConfigMapName is the name of the per-cluster configuration ConfigMap.
	DefaultConfigMapName = configkeys.DefaultConfigMapName

	// DefaultGitHubTokenSecret is the built-in default name of the Secret containing the GitHub token.
	DefaultGitHubTokenSecret = "github-token"
	// DefaultInconclusivePolicy is the built-in default check-run conclusion for INCONCLUSIVE verdicts.
	DefaultInconclusivePolicy = configkeys.InconclusivePolicyNeutral
	// DefaultHeadTargetCIHalfWidth is the default target 95% CI half-width for head top-ups.
	DefaultHeadTargetCIHalfWidth = 0.05
	// DefaultBatchSize is the built-in default batch size for paired adaptive sampling.
	DefaultBatchSize = 8
	// DefaultMaxSamplesPerTask is the built-in default maximum samples per task across batches.
	DefaultMaxSamplesPerTask = 64
	// DefaultCohort is the built-in default cohort identifier for created Runs.
	DefaultCohort = "default"

	// ConfigSentinelDisabled is the canonical sentinel value ("none") used in ConfigMap values
	// and CLI flags to explicitly disable an optional feature or clear a built-in default.
	ConfigSentinelDisabled = configkeys.ConfigSentinelDisabled

	// ConfigMap keys for eval-runner-config (re-exported from pkg/configkeys).
	ConfigMapKeyArtifactBucket                    = configkeys.ConfigMapKeyArtifactBucket
	ConfigMapKeyArtifactDir                       = configkeys.ConfigMapKeyArtifactDir
	ConfigMapKeyArtifactMaxUploadBytes            = configkeys.ConfigMapKeyArtifactMaxUploadBytes
	ConfigMapKeyDiscoveryDeadline                 = configkeys.ConfigMapKeyDiscoveryDeadline
	ConfigMapKeyExecutionDeadline                 = configkeys.ConfigMapKeyExecutionDeadline
	ConfigMapKeyMaxParallelTasks                  = configkeys.ConfigMapKeyMaxParallelTasks
	ConfigMapKeyMaxParallelKindSandboxes          = configkeys.ConfigMapKeyMaxParallelKindSandboxes
	ConfigMapKeyModelSecret                       = configkeys.ConfigMapKeyModelSecret
	ConfigMapKeySandboxdImage                     = configkeys.ConfigMapKeySandboxdImage
	ConfigMapKeyTaskGracePeriod                   = configkeys.ConfigMapKeyTaskGracePeriod
	ConfigMapKeyPollProgressInterval              = configkeys.ConfigMapKeyPollProgressInterval
	ConfigMapKeyGitHubTokenSecret                 = configkeys.ConfigMapKeyGitHubTokenSecret
	ConfigMapKeyGitHubAppSecret                   = configkeys.ConfigMapKeyGitHubAppSecret
	ConfigMapKeyUIBaseURL                         = configkeys.ConfigMapKeyUIBaseURL
	ConfigMapKeyInconclusivePolicy                = configkeys.ConfigMapKeyInconclusivePolicy
	ConfigMapKeyComparisonTTL                     = configkeys.ConfigMapKeyComparisonTTL
	ConfigMapKeyGCPWorkloadIdentityProvider       = configkeys.ConfigMapKeyGCPWorkloadIdentityProvider
	ConfigMapKeyModelPrices                       = configkeys.ConfigMapKeyModelPrices
	ConfigMapKeyModelCacheMode                    = configkeys.ConfigMapKeyModelCacheMode
	ConfigMapKeyCommandUsers                      = configkeys.ConfigMapKeyCommandUsers
	ConfigMapKeyAffinityMode                      = configkeys.ConfigMapKeyAffinityMode
	ConfigMapKeySandboxEgressHosts                = configkeys.ConfigMapKeySandboxEgressHosts
	ConfigMapKeyRepositories                      = configkeys.ConfigMapKeyRepositories
	ConfigMapKeyDefaultBatchSize                  = configkeys.ConfigMapKeyDefaultBatchSize
	ConfigMapKeyDefaultMaxSamplesPerTask          = configkeys.ConfigMapKeyDefaultMaxSamplesPerTask
	ConfigMapKeyGCPProjectParentFolderID          = configkeys.ConfigMapKeyGCPProjectParentFolderID
	ConfigMapKeyGCPProjectBillingAccountID        = configkeys.ConfigMapKeyGCPProjectBillingAccountID
	ConfigMapKeyGCPProjectPool                    = configkeys.ConfigMapKeyGCPProjectPool
	ConfigMapKeyGCPProjectTaskRoles               = configkeys.ConfigMapKeyGCPProjectTaskRoles
	ConfigMapKeyServicePortalControllerAddress    = configkeys.ConfigMapKeyServicePortalControllerAddress
	ConfigMapKeyServicePortalControllerCAFile     = configkeys.ConfigMapKeyServicePortalControllerCAFile
	ConfigMapKeyServicePortalTokenFile            = configkeys.ConfigMapKeyServicePortalTokenFile
	ConfigMapKeyServicePortalAllowedHosts         = configkeys.ConfigMapKeyServicePortalAllowedHosts
	ConfigMapKeyServicePortalAllowedHTTPHosts     = configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts
	ConfigMapKeyServicePortalModelBaseURL         = configkeys.ConfigMapKeyServicePortalModelBaseURL
	ConfigMapKeyServicePortalModelCacheBackendURL = configkeys.ConfigMapKeyServicePortalModelCacheBackendURL
	ConfigMapKeyGoProxyServicePortalEnabled       = configkeys.ConfigMapKeyGoProxyServicePortalEnabled
	ConfigMapKeyRegistryServicePortalEnabled      = configkeys.ConfigMapKeyRegistryServicePortalEnabled
	ConfigMapKeyHTTPCacheServicePortalEnabled     = configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled
	ConfigMapKeyOCICacheServicePortalEnabled      = configkeys.ConfigMapKeyOCICacheServicePortalEnabled
	ConfigMapKeyServicePortalsNamespace           = configkeys.ConfigMapKeyServicePortalsNamespace
)

// DefaultGCPProjectTaskRoles is the default set of project-level IAM roles granted
// to per-project task service accounts created for gcp-project tasks.
var DefaultGCPProjectTaskRoles = []string{
	"roles/editor",
}

// KnownConfigMapKeys is the set of all recognised keys in the eval-runner-config ConfigMap
// across all eval-runner components (controller, webhook, UI).
var KnownConfigMapKeys = map[string]struct{}{
	// Controller keys
	ConfigMapKeyArtifactBucket:                    {},
	ConfigMapKeyArtifactDir:                       {},
	ConfigMapKeyArtifactMaxUploadBytes:            {},
	ConfigMapKeyDiscoveryDeadline:                 {},
	ConfigMapKeyExecutionDeadline:                 {},
	ConfigMapKeyMaxParallelTasks:                  {},
	ConfigMapKeyMaxParallelKindSandboxes:          {},
	ConfigMapKeyModelSecret:                       {},
	ConfigMapKeySandboxdImage:                     {},
	ConfigMapKeyTaskGracePeriod:                   {},
	ConfigMapKeyPollProgressInterval:              {},
	ConfigMapKeyGitHubTokenSecret:                 {},
	ConfigMapKeyGitHubAppSecret:                   {},
	ConfigMapKeyUIBaseURL:                         {},
	ConfigMapKeyInconclusivePolicy:                {},
	ConfigMapKeyComparisonTTL:                     {},
	ConfigMapKeyGCPWorkloadIdentityProvider:       {},
	ConfigMapKeyModelPrices:                       {},
	ConfigMapKeyModelCacheMode:                    {},
	ConfigMapKeyCommandUsers:                      {},
	ConfigMapKeyAffinityMode:                      {},
	ConfigMapKeySandboxEgressHosts:                {},
	ConfigMapKeyRepositories:                      {},
	ConfigMapKeyGCPProjectParentFolderID:          {},
	ConfigMapKeyGCPProjectBillingAccountID:        {},
	ConfigMapKeyGCPProjectPool:                    {},
	ConfigMapKeyGCPProjectTaskRoles:               {},
	ConfigMapKeyServicePortalControllerAddress:    {},
	ConfigMapKeyServicePortalControllerCAFile:     {},
	ConfigMapKeyServicePortalTokenFile:            {},
	ConfigMapKeyServicePortalAllowedHosts:         {},
	ConfigMapKeyServicePortalAllowedHTTPHosts:     {},
	ConfigMapKeyServicePortalModelBaseURL:         {},
	ConfigMapKeyServicePortalModelCacheBackendURL: {},
	ConfigMapKeyGoProxyServicePortalEnabled:       {},
	ConfigMapKeyRegistryServicePortalEnabled:      {},
	ConfigMapKeyHTTPCacheServicePortalEnabled:     {},
	ConfigMapKeyOCICacheServicePortalEnabled:      {},
	ConfigMapKeyServicePortalsNamespace:           {},

	// Webhook keys (shared ConfigMap)
	configkeys.ConfigMapKeyGitHubWebhookSecret:      {},
	configkeys.ConfigMapKeyWebhookRepositories:      {},
	configkeys.ConfigMapKeyAllowedCloneHosts:        {},
	configkeys.ConfigMapKeyDefaultModel:             {},
	configkeys.ConfigMapKeyDefaultCohort:            {},
	configkeys.ConfigMapKeyDefaultLimit:             {},
	configkeys.ConfigMapKeyDefaultBatchSize:         {},
	configkeys.ConfigMapKeyDefaultMaxSamplesPerTask: {},
	configkeys.ConfigMapKeyDefaultBudgetUSD:         {},
	configkeys.ConfigMapKeyLsRemoteInterval:         {},
	configkeys.ConfigMapKeyFullReconcileInterval:    {},
	configkeys.ConfigMapKeyRateLimitFloorPercent:    {},
	configkeys.ConfigMapKeyHeadTopUpInterval:        {},
	configkeys.ConfigMapKeyHeadTargetCIHalfWidth:    {},
	configkeys.ConfigMapKeyHeadMaxSamplesPerTask:    {},
}

// UnknownConfigMapKeys returns a sorted slice of keys present in cm.Data
// that are not in KnownConfigMapKeys. Returns nil if cm is nil or all keys are recognised.
func UnknownConfigMapKeys(cm *corev1.ConfigMap) []string {
	if cm == nil || len(cm.Data) == 0 {
		return nil
	}
	var unknown []string
	for key := range cm.Data {
		if _, ok := KnownConfigMapKeys[key]; !ok {
			unknown = append(unknown, key)
		}
	}
	if len(unknown) == 0 {
		return nil
	}
	sort.Strings(unknown)
	return unknown
}

// ModelPrice specifies token pricing in USD per 1M tokens.
type ModelPrice struct {
	InputPer1M  float64 `json:"inputPer1M"`
	OutputPer1M float64 `json:"outputPer1M"`
}

// ModelConfig groups model defaults and pricing settings.
type ModelConfig struct {
	Prices         map[string]ModelPrice
	PriceSources   map[string]v1alpha1.CostSource
	PricesDisabled bool
	DefaultModel   string
}

var _ options.Defaulter = (*ModelConfig)(nil)

// InitDefaults populates built-in default values for model configuration.
func (modelConfig *ModelConfig) InitDefaults() {
	modelConfig.Prices = DefaultModelPrices()
	modelConfig.PriceSources = DefaultModelPriceSources()
	modelConfig.PricesDisabled = false
	modelConfig.DefaultModel = ""
}

// DefaultModelConfig returns a ModelConfig populated with built-in model pricing defaults.
func DefaultModelConfig() ModelConfig {
	var cfg ModelConfig
	cfg.InitDefaults()
	return cfg
}

// GitHubConfig groups GitHub authentication, check-run reporting, command authorization,
// and API rate-limit settings.
type GitHubConfig struct {
	TokenSecret           string
	AppSecret             string
	InconclusivePolicy    string
	UIBaseURL             string
	CommandUsers          []string
	RateLimitFloorPercent int
}

var _ options.Defaulter = (*GitHubConfig)(nil)

// InitDefaults populates built-in default values for GitHub configuration.
func (gitHubConfig *GitHubConfig) InitDefaults() {
	gitHubConfig.TokenSecret = DefaultGitHubTokenSecret
	gitHubConfig.AppSecret = ""
	gitHubConfig.InconclusivePolicy = DefaultInconclusivePolicy
	gitHubConfig.UIBaseURL = ""
	gitHubConfig.CommandUsers = nil
	gitHubConfig.RateLimitFloorPercent = syncer.DefaultRateFloorPercent
}

// DefaultGitHubConfig returns a GitHubConfig populated with built-in defaults.
func DefaultGitHubConfig() GitHubConfig {
	var cfg GitHubConfig
	cfg.InitDefaults()
	return cfg
}

// ClusterConfig holds the resolved cluster-wide controller configuration.
// Precedence: explicit CLI flags > environment variables > ConfigMap > InitDefaults().
type ClusterConfig struct {
	sinkconfig.Config

	DiscoveryDeadline          time.Duration
	ExecutionDeadline          time.Duration
	GitHub                     GitHubConfig
	MaxParallelTasks           int
	MaxParallelKindSandboxes   int
	Model                      ModelConfig
	PollProgressInterval       time.Duration
	SandboxdImage              string
	TaskGracePeriod            time.Duration
	ComparisonTTL              time.Duration
	AffinityMode               string
	SandboxEgressHosts         []string
	Repositories               []syncer.RepoConfig
	DefaultCohort              string
	DefaultBatchSize           int
	DefaultMaxSamplesPerTask   int
	DefaultBudgetUSD           *float64
	HeadTopUpInterval          time.Duration
	HeadTargetCIHalfWidth      float64
	HeadMaxSamplesPerTask      int
	LsRemoteInterval           time.Duration
	FullReconcileInterval      time.Duration
	GCPProjectParentFolderID   string
	GCPProjectBillingAccountID string
	GCPProjectPool             []string
	GCPProjectTaskRoles        []string
	ModelCacheMode             modelcache.Mode
	ServicePortal              ServicePortalOptions
}

var _ options.Defaulter = (*ClusterConfig)(nil)

// InitDefaults populates built-in default values for ClusterConfig and all embedded/nested configs.
func (clusterConfig *ClusterConfig) InitDefaults() {
	clusterConfig.Config.InitDefaults()
	clusterConfig.DiscoveryDeadline = DefaultDiscoveryDeadline
	clusterConfig.ExecutionDeadline = DefaultExecutionDeadline
	clusterConfig.GitHub.InitDefaults()
	clusterConfig.MaxParallelTasks = DefaultMaxParallelTasks
	clusterConfig.MaxParallelKindSandboxes = 0
	clusterConfig.Model.InitDefaults()
	clusterConfig.PollProgressInterval = DefaultPollProgressInterval
	clusterConfig.SandboxdImage = discovery.SandboxdImage
	clusterConfig.TaskGracePeriod = DefaultTaskGracePeriod
	clusterConfig.ComparisonTTL = 0
	clusterConfig.AffinityMode = configkeys.AffinityModeOrder
	clusterConfig.SandboxEgressHosts = discovery.CloneSandboxEgressHosts(discovery.DefaultSandboxEgressHosts)
	clusterConfig.Repositories = nil
	clusterConfig.DefaultCohort = DefaultCohort
	clusterConfig.DefaultBatchSize = DefaultBatchSize
	clusterConfig.DefaultMaxSamplesPerTask = DefaultMaxSamplesPerTask
	clusterConfig.DefaultBudgetUSD = nil
	clusterConfig.HeadTopUpInterval = 0
	clusterConfig.HeadTargetCIHalfWidth = DefaultHeadTargetCIHalfWidth
	clusterConfig.HeadMaxSamplesPerTask = DefaultMaxSamplesPerTask
	clusterConfig.LsRemoteInterval = syncer.DefaultLsRemoteInterval
	clusterConfig.FullReconcileInterval = syncer.DefaultFullReconcileInterval
	clusterConfig.GCPProjectParentFolderID = ""
	clusterConfig.GCPProjectBillingAccountID = ""
	clusterConfig.GCPProjectPool = nil
	clusterConfig.GCPProjectTaskRoles = append([]string(nil), DefaultGCPProjectTaskRoles...)
	clusterConfig.ModelCacheMode = modelcache.ModeOff
	clusterConfig.ServicePortal.InitDefaults()
}

// ArtifactConfig returns the artifact sink configuration derived from ClusterConfig.
func (c ClusterConfig) ArtifactConfig() sinkconfig.Config {
	return c.Config
}

// DefaultClusterConfig returns a ClusterConfig populated with built-in defaults.
func DefaultClusterConfig() ClusterConfig {
	var cfg ClusterConfig
	cfg.InitDefaults()
	return cfg
}

// DisableableDuration parses a non-negative duration that can also be disabled with "0", "0s", or "none".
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
	if trimmed == "" || trimmed == "0" || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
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

// UnmarshalText parses an optional USD budget.
func (budget *OptionalBudgetUSD) UnmarshalText(text []byte) error {
	trimmed := strings.TrimSpace(string(text))
	if trimmed == "" || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		budget.Value = nil
		return nil
	}
	parsed, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return fmt.Errorf("must be a non-negative number or %q, got %q", ConfigSentinelDisabled, trimmed)
	}
	if parsed < 0 {
		return fmt.Errorf("must be non-negative, got %q", trimmed)
	}
	if parsed == 0 {
		budget.Value = nil
		return nil
	}
	budget.Value = &parsed
	return nil
}

// MarshalText formats the optional budget for flag defaults and text serialization.
func (budget OptionalBudgetUSD) MarshalText() ([]byte, error) {
	if budget.Value == nil {
		return []byte("0"), nil
	}
	return []byte(strconv.FormatFloat(*budget.Value, 'f', -1, 64)), nil
}

// OptionalPositiveInt represents an optional positive integer override.
// When unset (Value == nil), callers may inherit another field's resolved value.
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

// Options holds the configurable cluster-wide controller settings bound through pkg/options.
//
// Field names map deterministically through pkg/options to CLI flags (--foo-bar),
// environment variables (EVALRUNNER_FOO_BAR), and lowerCamelCase ConfigMap keys (fooBar).
type Options struct {
	sinkconfig.Config

	DiscoveryDeadline          time.Duration       `desc:"Overall deadline for discovery to complete"`
	ExecutionDeadline          time.Duration       `desc:"Overall deadline for sample execution to complete"`
	TaskGracePeriod            time.Duration       `desc:"Grace period before failing a Running task whose sandbox is missing"`
	PollProgressInterval       time.Duration       `desc:"Interval between task progress polling attempts (minimum 1s)"`
	MaxParallelTasks           int                 `desc:"Maximum number of task sandboxes to run concurrently"`
	MaxParallelKindSandboxes   OptionalPositiveInt `desc:"Maximum number of kind-cluster sandboxes to run concurrently (defaults to maxParallelTasks)"`
	GithubTokenSecret          string              `desc:"Name of Secret in controller namespace containing GitHub token"`
	GithubAppSecret            string              `desc:"Name of Secret in controller namespace containing GitHub App credentials"`
	UIBaseURL                  string              `desc:"Base URL for the eval-runner UI (e.g. https://eval-runner.example.com)"`
	InconclusivePolicy         string              `desc:"Check-run conclusion policy for inconclusive verdicts: neutral (default) or failure"`
	CommandUsers               []string            `desc:"Comma-separated allow-list of GitHub usernames permitted to execute comment commands without checking GitHub permissions"`
	RateLimitFloorPercent      int                 `desc:"Minimum percentage of GitHub rate limit quota remaining before REST API calls are suppressed"`
	SandboxdImage              string              `desc:"Container image used for sandboxd init container"`
	ComparisonTTL              DisableableDuration `desc:"TTL duration for retaining Completed Comparisons (default 0 = disabled)"`
	AffinityMode               string              `desc:"Changed-file task affinity mode (order or prune)"`
	SandboxEgressHosts         []string            `desc:"Comma-separated allow-list of FQDN hostnames for sandbox HTTPS egress"`
	DefaultModel               string              `desc:"Default model identifier for created Runs"`
	DefaultCohort              string              `desc:"Default cohort identifier for created Runs"`
	DefaultBatchSize           int                 `desc:"Default batch size for paired adaptive sampling"`
	DefaultMaxSamplesPerTask   int                 `desc:"Default maximum samples per task across batches"`
	DefaultBudgetUSD           OptionalBudgetUSD   `desc:"Default comparison budget in USD across all tasks and batches (0 = unlimited)"`
	HeadTopUpInterval          DisableableDuration `desc:"Interval between periodic head top-up Runs (0 = disabled)"`
	HeadTargetCIHalfWidth      float64             `desc:"Target 95% confidence interval half-width for head top-ups"`
	HeadMaxSamplesPerTask      OptionalPositiveInt `desc:"Maximum samples per task for head top-ups (defaults to defaultMaxSamplesPerTask)"`
	LsRemoteInterval           time.Duration       `desc:"Interval between forge ls-remote polls"`
	FullReconcileInterval      time.Duration       `desc:"Interval between full forge reconciliations"`
	GCPProjectParentFolderID   string              `desc:"GCP parent folder ID under which per-task ephemeral projects are created"`
	GCPProjectBillingAccountID string              `desc:"GCP billing account ID linked to per-task ephemeral projects"`
	GCPProjectPool             []string            `desc:"Comma-separated list of pre-created GCP project IDs leased exclusively to gcp-project tasks"`
	GCPProjectTaskRoles        []string            `desc:"Comma-separated project-level IAM roles granted to per-project task service accounts"`
	ModelCacheMode             string              `desc:"Content-addressed LLM response cache mode: off (default), record, or replay"`

	ServicePortalControllerAddress    string   `desc:"Address of the Service Portal Controller (host:port)"`
	ServicePortalControllerCAFile     string   `desc:"Path to CA certificate file for verifying Service Portal Controller TLS certificate"`
	ServicePortalTokenFile            string   `desc:"Path to projected service account token file for authenticating with Service Portal Controller"`
	ServicePortalAllowedHosts         []string `desc:"Comma-separated allowed HTTPS egress hostnames for the service portal"`
	ServicePortalAllowedHTTPHosts     []string `desc:"Comma-separated allowed cleartext HTTP egress hostnames for the service portal"`
	ServicePortalModelBaseURL         string   `desc:"Optional custom model API base URL routed through the service portal"`
	ServicePortalModelCacheBackendURL string   `desc:"Optional model cache HTTP reverse-proxy backend URL routed via service-portals BackendUrl"`
	GoproxyServicePortalEnabled       bool     `desc:"Enable forwarding proxy.golang.org HTTPS traffic to the in-cluster Go proxy service portal"`
	RegistryServicePortalEnabled      bool     `desc:"Enable the in-cluster OCI registry service portal for task sandboxes"`
	HTTPCacheServicePortalEnabled     bool     `desc:"Enable forwarding package and tool download HTTP/HTTPS traffic to the in-cluster HTTP cache service portal"`
	OCICacheServicePortalEnabled      bool     `desc:"Enable forwarding OCI container registry HTTPS traffic to the in-cluster OCI cache service portal"`
	ServicePortalsNamespace           string   `desc:"Namespace where ecosystem caching service portals run"`

	StrictConfig bool `desc:"Fail startup if eval-runner-config contains unrecognised keys"`
}

var _ options.Defaulter = (*Options)(nil)

// InitDefaults populates built-in defaults for all controller options, including embedded
// sinkconfig.Config and ServicePortalOptions defaults.
func (controllerOptions *Options) InitDefaults() {
	controllerOptions.Config.InitDefaults()

	var defaultGitHub GitHubConfig
	defaultGitHub.InitDefaults()

	var defaultServicePortal ServicePortalOptions
	defaultServicePortal.InitDefaults()

	controllerOptions.DiscoveryDeadline = DefaultDiscoveryDeadline
	controllerOptions.ExecutionDeadline = DefaultExecutionDeadline
	controllerOptions.TaskGracePeriod = DefaultTaskGracePeriod
	controllerOptions.PollProgressInterval = DefaultPollProgressInterval
	controllerOptions.MaxParallelTasks = DefaultMaxParallelTasks
	controllerOptions.MaxParallelKindSandboxes = OptionalPositiveInt{}
	controllerOptions.GithubTokenSecret = defaultGitHub.TokenSecret
	controllerOptions.GithubAppSecret = defaultGitHub.AppSecret
	controllerOptions.UIBaseURL = defaultGitHub.UIBaseURL
	controllerOptions.InconclusivePolicy = defaultGitHub.InconclusivePolicy
	controllerOptions.CommandUsers = nil
	controllerOptions.RateLimitFloorPercent = defaultGitHub.RateLimitFloorPercent
	controllerOptions.SandboxdImage = discovery.SandboxdImage
	controllerOptions.ComparisonTTL = DisableableDuration{Value: 0}
	controllerOptions.AffinityMode = configkeys.AffinityModeOrder
	controllerOptions.SandboxEgressHosts = discovery.CloneSandboxEgressHosts(discovery.DefaultSandboxEgressHosts)
	controllerOptions.DefaultModel = ""
	controllerOptions.DefaultCohort = DefaultCohort
	controllerOptions.DefaultBatchSize = DefaultBatchSize
	controllerOptions.DefaultMaxSamplesPerTask = DefaultMaxSamplesPerTask
	controllerOptions.DefaultBudgetUSD = OptionalBudgetUSD{}
	controllerOptions.HeadTopUpInterval = DisableableDuration{Value: 0}
	controllerOptions.HeadTargetCIHalfWidth = DefaultHeadTargetCIHalfWidth
	controllerOptions.HeadMaxSamplesPerTask = OptionalPositiveInt{}
	controllerOptions.LsRemoteInterval = syncer.DefaultLsRemoteInterval
	controllerOptions.FullReconcileInterval = syncer.DefaultFullReconcileInterval
	controllerOptions.GCPProjectParentFolderID = ""
	controllerOptions.GCPProjectBillingAccountID = ""
	controllerOptions.GCPProjectPool = nil
	controllerOptions.GCPProjectTaskRoles = append([]string(nil), DefaultGCPProjectTaskRoles...)
	controllerOptions.ModelCacheMode = string(modelcache.ModeOff)

	controllerOptions.ServicePortalControllerAddress = defaultServicePortal.ControllerAddress
	controllerOptions.ServicePortalControllerCAFile = defaultServicePortal.CAFile
	controllerOptions.ServicePortalTokenFile = defaultServicePortal.TokenFile
	controllerOptions.ServicePortalAllowedHosts = defaultServicePortal.AllowedHosts
	controllerOptions.ServicePortalAllowedHTTPHosts = defaultServicePortal.AllowedHTTPHosts
	controllerOptions.ServicePortalModelBaseURL = defaultServicePortal.ModelBaseURL
	controllerOptions.ServicePortalModelCacheBackendURL = defaultServicePortal.ModelCacheBackendURL
	controllerOptions.GoproxyServicePortalEnabled = defaultServicePortal.GoProxyServicePortalEnabled
	controllerOptions.RegistryServicePortalEnabled = defaultServicePortal.RegistryServicePortalEnabled
	controllerOptions.HTTPCacheServicePortalEnabled = defaultServicePortal.HTTPCacheServicePortalEnabled
	controllerOptions.OCICacheServicePortalEnabled = defaultServicePortal.OCICacheServicePortalEnabled
	controllerOptions.ServicePortalsNamespace = defaultServicePortal.ServicePortalsNamespace

	controllerOptions.StrictConfig = false
}

// NormalizeAndValidate trims strings, applies disabled sentinels ("none" / "disabled"),
// normalizes host and list fields, restores required string defaults when whitespace-only,
// and validates the resulting option values.
func (controllerOptions *Options) NormalizeAndValidate() error {
	if err := controllerOptions.Config.NormalizeAndValidate(); err != nil {
		return err
	}

	controllerOptions.GithubTokenSecret = normalizeDisableableString(controllerOptions.GithubTokenSecret)
	controllerOptions.GithubAppSecret = normalizeDisableableString(controllerOptions.GithubAppSecret)
	controllerOptions.UIBaseURL = strings.TrimRight(normalizeDisableableString(controllerOptions.UIBaseURL), "/")
	controllerOptions.InconclusivePolicy = strings.ToLower(strings.TrimSpace(controllerOptions.InconclusivePolicy))
	controllerOptions.CommandUsers = normalizeStringList(controllerOptions.CommandUsers)
	controllerOptions.SandboxdImage = strings.TrimSpace(controllerOptions.SandboxdImage)
	controllerOptions.AffinityMode = strings.ToLower(strings.TrimSpace(controllerOptions.AffinityMode))
	controllerOptions.SandboxEgressHosts = normalizeHostList(controllerOptions.SandboxEgressHosts)
	controllerOptions.DefaultModel = strings.TrimSpace(controllerOptions.DefaultModel)
	controllerOptions.DefaultCohort = normalizeRequiredString(controllerOptions.DefaultCohort, DefaultCohort)
	controllerOptions.GCPProjectParentFolderID = normalizeDisableableString(controllerOptions.GCPProjectParentFolderID)
	controllerOptions.GCPProjectBillingAccountID = normalizeDisableableString(controllerOptions.GCPProjectBillingAccountID)
	controllerOptions.GCPProjectPool = normalizeDeduplicatedList(controllerOptions.GCPProjectPool)
	controllerOptions.GCPProjectTaskRoles = normalizeDeduplicatedList(controllerOptions.GCPProjectTaskRoles)

	controllerOptions.ServicePortalControllerAddress = strings.TrimSpace(controllerOptions.ServicePortalControllerAddress)
	controllerOptions.ServicePortalControllerCAFile = strings.TrimSpace(controllerOptions.ServicePortalControllerCAFile)
	controllerOptions.ServicePortalTokenFile = strings.TrimSpace(controllerOptions.ServicePortalTokenFile)
	controllerOptions.ServicePortalAllowedHosts = normalizeHostList(controllerOptions.ServicePortalAllowedHosts)
	controllerOptions.ServicePortalAllowedHTTPHosts = normalizeHostList(controllerOptions.ServicePortalAllowedHTTPHosts)
	controllerOptions.ServicePortalModelBaseURL = normalizeServicePortalString(controllerOptions.ServicePortalModelBaseURL)
	controllerOptions.ServicePortalModelCacheBackendURL = normalizeServicePortalString(controllerOptions.ServicePortalModelCacheBackendURL)
	controllerOptions.ServicePortalsNamespace = normalizeRequiredString(controllerOptions.ServicePortalsNamespace, DefaultServicePortalsNamespace)

	parsedModelCacheMode, err := modelcache.ParseMode(controllerOptions.ModelCacheMode)
	if err != nil {
		return fmt.Errorf("invalid %s: %w", ConfigMapKeyModelCacheMode, err)
	}
	controllerOptions.ModelCacheMode = string(parsedModelCacheMode)

	if controllerOptions.ArtifactBucket != "" {
		if err := gcs.ValidateBucket(controllerOptions.ArtifactBucket); err != nil {
			return fmt.Errorf("invalid %s %q: %w", ConfigMapKeyArtifactBucket, controllerOptions.ArtifactBucket, err)
		}
	}
	if controllerOptions.DiscoveryDeadline <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", ConfigMapKeyDiscoveryDeadline, controllerOptions.DiscoveryDeadline)
	}
	if controllerOptions.ExecutionDeadline <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", ConfigMapKeyExecutionDeadline, controllerOptions.ExecutionDeadline)
	}
	if controllerOptions.TaskGracePeriod <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", ConfigMapKeyTaskGracePeriod, controllerOptions.TaskGracePeriod)
	}
	if controllerOptions.PollProgressInterval < time.Second {
		return fmt.Errorf("invalid %s %v: must be at least 1s", ConfigMapKeyPollProgressInterval, controllerOptions.PollProgressInterval)
	}
	if controllerOptions.MaxParallelTasks <= 0 {
		return fmt.Errorf("invalid %s %d: must be positive", ConfigMapKeyMaxParallelTasks, controllerOptions.MaxParallelTasks)
	}
	if controllerOptions.MaxParallelKindSandboxes.Value != nil && *controllerOptions.MaxParallelKindSandboxes.Value <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", ConfigMapKeyMaxParallelKindSandboxes, *controllerOptions.MaxParallelKindSandboxes.Value)
	}
	if strings.EqualFold(controllerOptions.SandboxdImage, ConfigSentinelDisabled) {
		return fmt.Errorf("invalid %s %q: %s cannot be disabled", ConfigMapKeySandboxdImage, controllerOptions.SandboxdImage, ConfigMapKeySandboxdImage)
	}
	if controllerOptions.GithubTokenSecret != "" {
		if errs := validation.IsDNS1123Subdomain(controllerOptions.GithubTokenSecret); len(errs) > 0 {
			return fmt.Errorf("invalid %s %q: %s", ConfigMapKeyGitHubTokenSecret, controllerOptions.GithubTokenSecret, strings.Join(errs, ", "))
		}
	}
	if controllerOptions.GithubAppSecret != "" {
		if errs := validation.IsDNS1123Subdomain(controllerOptions.GithubAppSecret); len(errs) > 0 {
			return fmt.Errorf("invalid %s %q: %s", ConfigMapKeyGitHubAppSecret, controllerOptions.GithubAppSecret, strings.Join(errs, ", "))
		}
	}
	if controllerOptions.UIBaseURL != "" {
		if !strings.HasPrefix(controllerOptions.UIBaseURL, "http://") && !strings.HasPrefix(controllerOptions.UIBaseURL, "https://") {
			return fmt.Errorf("invalid %s %q: must begin with http:// or https://", ConfigMapKeyUIBaseURL, controllerOptions.UIBaseURL)
		}
	}
	if controllerOptions.InconclusivePolicy != configkeys.InconclusivePolicyNeutral && controllerOptions.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
		return fmt.Errorf("invalid %s %q: must be %q or %q",
			ConfigMapKeyInconclusivePolicy, controllerOptions.InconclusivePolicy, configkeys.InconclusivePolicyNeutral, configkeys.InconclusivePolicyFailure)
	}
	if controllerOptions.AffinityMode != configkeys.AffinityModeOrder && controllerOptions.AffinityMode != configkeys.AffinityModePrune {
		return fmt.Errorf("invalid %s %q: must be %q or %q",
			ConfigMapKeyAffinityMode, controllerOptions.AffinityMode, configkeys.AffinityModeOrder, configkeys.AffinityModePrune)
	}
	if controllerOptions.ComparisonTTL.Value < 0 {
		return fmt.Errorf("invalid %s %v: duration cannot be negative", ConfigMapKeyComparisonTTL, controllerOptions.ComparisonTTL.Value)
	}
	if controllerOptions.DefaultBatchSize <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", ConfigMapKeyDefaultBatchSize, controllerOptions.DefaultBatchSize)
	}
	if controllerOptions.DefaultMaxSamplesPerTask <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", ConfigMapKeyDefaultMaxSamplesPerTask, controllerOptions.DefaultMaxSamplesPerTask)
	}
	if controllerOptions.LsRemoteInterval <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", configkeys.ConfigMapKeyLsRemoteInterval, controllerOptions.LsRemoteInterval)
	}
	if controllerOptions.FullReconcileInterval <= 0 {
		return fmt.Errorf("invalid %s %v: duration must be positive", configkeys.ConfigMapKeyFullReconcileInterval, controllerOptions.FullReconcileInterval)
	}
	if controllerOptions.RateLimitFloorPercent <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", configkeys.ConfigMapKeyRateLimitFloorPercent, controllerOptions.RateLimitFloorPercent)
	}
	if controllerOptions.HeadTopUpInterval.Value < 0 {
		return fmt.Errorf("invalid %s %v: duration cannot be negative", configkeys.ConfigMapKeyHeadTopUpInterval, controllerOptions.HeadTopUpInterval.Value)
	}
	if math.IsNaN(controllerOptions.HeadTargetCIHalfWidth) || controllerOptions.HeadTargetCIHalfWidth <= 0 || controllerOptions.HeadTargetCIHalfWidth >= 1 {
		return fmt.Errorf("invalid %s %v: must be a float between 0 and 1", configkeys.ConfigMapKeyHeadTargetCIHalfWidth, controllerOptions.HeadTargetCIHalfWidth)
	}
	if controllerOptions.HeadMaxSamplesPerTask.Value != nil && *controllerOptions.HeadMaxSamplesPerTask.Value <= 0 {
		return fmt.Errorf("invalid %s %d: must be a positive integer", configkeys.ConfigMapKeyHeadMaxSamplesPerTask, *controllerOptions.HeadMaxSamplesPerTask.Value)
	}
	if err := controllerOptions.servicePortalOptions().Validate(); err != nil {
		return err
	}
	return nil
}

func (controllerOptions Options) servicePortalOptions() ServicePortalOptions {
	return ServicePortalOptions{
		ControllerAddress:             controllerOptions.ServicePortalControllerAddress,
		CAFile:                        controllerOptions.ServicePortalControllerCAFile,
		TokenFile:                     controllerOptions.ServicePortalTokenFile,
		AllowedHosts:                  cloneStringSlice(controllerOptions.ServicePortalAllowedHosts),
		AllowedHTTPHosts:              cloneStringSlice(controllerOptions.ServicePortalAllowedHTTPHosts),
		ModelBaseURL:                  controllerOptions.ServicePortalModelBaseURL,
		ModelCacheBackendURL:          controllerOptions.ServicePortalModelCacheBackendURL,
		GoProxyServicePortalEnabled:   controllerOptions.GoproxyServicePortalEnabled,
		RegistryServicePortalEnabled:  controllerOptions.RegistryServicePortalEnabled,
		HTTPCacheServicePortalEnabled: controllerOptions.HTTPCacheServicePortalEnabled,
		OCICacheServicePortalEnabled:  controllerOptions.OCICacheServicePortalEnabled,
		ServicePortalsNamespace:       controllerOptions.ServicePortalsNamespace,
	}
}

// ToClusterConfig converts normalized and validated Options into a runtime ClusterConfig.
func (controllerOptions Options) ToClusterConfig() ClusterConfig {
	modelConfig := DefaultModelConfig()
	modelConfig.DefaultModel = controllerOptions.DefaultModel

	headMaxSamplesPerTask := controllerOptions.DefaultMaxSamplesPerTask
	if controllerOptions.HeadMaxSamplesPerTask.Value != nil {
		headMaxSamplesPerTask = *controllerOptions.HeadMaxSamplesPerTask.Value
	}

	var defaultBudgetUSD *float64
	if controllerOptions.DefaultBudgetUSD.Value != nil {
		copiedBudget := *controllerOptions.DefaultBudgetUSD.Value
		defaultBudgetUSD = &copiedBudget
	}

	maxParallelKindSandboxes := 0
	if controllerOptions.MaxParallelKindSandboxes.Value != nil {
		maxParallelKindSandboxes = *controllerOptions.MaxParallelKindSandboxes.Value
	}

	return ClusterConfig{
		Config:            controllerOptions.Config,
		DiscoveryDeadline: controllerOptions.DiscoveryDeadline,
		ExecutionDeadline: controllerOptions.ExecutionDeadline,
		GitHub: GitHubConfig{
			TokenSecret:           controllerOptions.GithubTokenSecret,
			AppSecret:             controllerOptions.GithubAppSecret,
			InconclusivePolicy:    controllerOptions.InconclusivePolicy,
			UIBaseURL:             controllerOptions.UIBaseURL,
			CommandUsers:          cloneStringSlice(controllerOptions.CommandUsers),
			RateLimitFloorPercent: controllerOptions.RateLimitFloorPercent,
		},
		MaxParallelTasks:           controllerOptions.MaxParallelTasks,
		MaxParallelKindSandboxes:   maxParallelKindSandboxes,
		Model:                      modelConfig,
		PollProgressInterval:       controllerOptions.PollProgressInterval,
		SandboxdImage:              controllerOptions.SandboxdImage,
		TaskGracePeriod:            controllerOptions.TaskGracePeriod,
		ComparisonTTL:              controllerOptions.ComparisonTTL.Value,
		AffinityMode:               controllerOptions.AffinityMode,
		SandboxEgressHosts:         cloneStringSlice(controllerOptions.SandboxEgressHosts),
		Repositories:               nil,
		DefaultCohort:              controllerOptions.DefaultCohort,
		DefaultBatchSize:           controllerOptions.DefaultBatchSize,
		DefaultMaxSamplesPerTask:   controllerOptions.DefaultMaxSamplesPerTask,
		DefaultBudgetUSD:           defaultBudgetUSD,
		HeadTopUpInterval:          controllerOptions.HeadTopUpInterval.Value,
		HeadTargetCIHalfWidth:      controllerOptions.HeadTargetCIHalfWidth,
		HeadMaxSamplesPerTask:      headMaxSamplesPerTask,
		LsRemoteInterval:           controllerOptions.LsRemoteInterval,
		FullReconcileInterval:      controllerOptions.FullReconcileInterval,
		GCPProjectParentFolderID:   controllerOptions.GCPProjectParentFolderID,
		GCPProjectBillingAccountID: controllerOptions.GCPProjectBillingAccountID,
		GCPProjectPool:             cloneStringSlice(controllerOptions.GCPProjectPool),
		GCPProjectTaskRoles:        cloneStringSlice(controllerOptions.GCPProjectTaskRoles),
		ModelCacheMode:             modelcache.Mode(controllerOptions.ModelCacheMode),
		ServicePortal:              controllerOptions.servicePortalOptions(),
	}
}

// BindFlags initializes built-in defaults on target and registers all controller CLI flags
// on flagSet using pkg/options.
func BindFlags(flagSet *flag.FlagSet, target *Options) error {
	if err := options.InitDefaults(target); err != nil {
		return err
	}
	return options.BindFlags(flagSet, target)
}

// Parse binds controller flags to flagSet, parses arguments, and resolves ClusterConfig
// with precedence: explicit CLI flags > environment variables > ConfigMap > InitDefaults().
func Parse(
	flagSet *flag.FlagSet,
	arguments []string,
	configMap *corev1.ConfigMap,
	resolveOptions ...options.ResolveOption,
) (ClusterConfig, error) {
	if flagSet == nil {
		return ClusterConfig{}, fmt.Errorf("controller options: flagSet must not be nil")
	}
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		return ClusterConfig{}, err
	}
	if err := flagSet.Parse(arguments); err != nil {
		return ClusterConfig{}, err
	}
	allOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	allOptions = append(allOptions, resolveOptions...)
	allOptions = append(allOptions, options.WithFlagSet(flagSet))
	return Resolve(configMap, allOptions...)
}

// Resolve resolves a fresh ClusterConfig from configMap, environment variables, explicit CLI flags,
// and InitDefaults() with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
//
// Resolution runs into a fresh Options struct so keys removed from a ConfigMap revert to defaults
// and malformed updates fail cleanly without mutating active state. Structured ConfigMap keys
// (such as repositories and modelPrices) are parsed alongside pkg/options-bound fields.
func Resolve(configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (ClusterConfig, error) {
	var data map[string]string
	if configMap != nil {
		data = configMap.Data
	}

	var resolvedOptions Options
	allOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	allOptions = append(allOptions, options.WithMap(data))
	allOptions = append(allOptions, resolveOptions...)
	if err := options.Resolve(&resolvedOptions, allOptions...); err != nil {
		return ClusterConfig{}, err
	}

	if resolvedOptions.StrictConfig && configMap != nil {
		if unknown := UnknownConfigMapKeys(configMap); len(unknown) > 0 {
			namespace := configMap.Namespace
			name := configMap.Name
			if name == "" {
				name = DefaultConfigMapName
			}
			return ClusterConfig{}, fmt.Errorf("unrecognised keys in ConfigMap %s/%s: %v", namespace, name, unknown)
		}
	}

	if err := resolvedOptions.NormalizeAndValidate(); err != nil {
		return ClusterConfig{}, err
	}

	cfg := resolvedOptions.ToClusterConfig()
	if err := applyStructuredConfigMapKeys(&cfg, configMap); err != nil {
		return ClusterConfig{}, err
	}

	return cfg, nil
}

func applyStructuredConfigMapKeys(cfg *ClusterConfig, configMap *corev1.ConfigMap) error {
	if configMap == nil || len(configMap.Data) == 0 {
		return nil
	}

	namespace := configMap.Namespace
	name := configMap.Name
	if name == "" {
		name = DefaultConfigMapName
	}

	// modelPrices: structured JSON map (or "none" sentinel to disable cost estimation)
	if rawValue, ok := configMap.Data[ConfigMapKeyModelPrices]; ok {
		trimmed := strings.TrimSpace(rawValue)
		if trimmed != "" {
			if strings.EqualFold(trimmed, ConfigSentinelDisabled) {
				cfg.Model.Prices = nil
				cfg.Model.PriceSources = nil
				cfg.Model.PricesDisabled = true
			} else {
				var parsed map[string]ModelPrice
				decoder := json.NewDecoder(strings.NewReader(trimmed))
				decoder.DisallowUnknownFields()
				if err := decoder.Decode(&parsed); err != nil {
					return fmt.Errorf("invalid %s in ConfigMap %s/%s: %w", ConfigMapKeyModelPrices, namespace, name, err)
				}
				for modelName, price := range parsed {
					if price.InputPer1M < 0 || price.OutputPer1M < 0 {
						return fmt.Errorf("invalid %s in ConfigMap %s/%s: price for %q cannot be negative", ConfigMapKeyModelPrices, namespace, name, modelName)
					}
					if strings.HasPrefix(modelName, "prefix:") && strings.TrimPrefix(modelName, "prefix:") == "" {
						return fmt.Errorf("invalid %s in ConfigMap %s/%s: prefix for %q cannot be empty", ConfigMapKeyModelPrices, namespace, name, modelName)
					}
				}
				for modelName, price := range parsed {
					cfg.Model.Prices[modelName] = price
					cfg.Model.PriceSources[modelName] = v1alpha1.CostSourceConfigMap
				}
			}
		}
	}

	// repositories: structured YAML/text repository configuration list
	if rawValue, ok := configMap.Data[ConfigMapKeyRepositories]; ok {
		trimmed := strings.TrimSpace(rawValue)
		if trimmed != "" {
			repositories, err := syncer.ParseRepoConfigList(rawValue)
			if err != nil {
				return fmt.Errorf("invalid %s in ConfigMap %s/%s: %w", ConfigMapKeyRepositories, namespace, name, err)
			}
			cfg.Repositories = repositories
		}
	}

	return nil
}

func normalizeRequiredString(value, defaultValue string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return defaultValue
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

func normalizeServicePortalString(value string) string {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" || strings.EqualFold(trimmed, "disabled") || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
		return ""
	}
	return trimmed
}

func normalizeStringList(values []string) []string {
	var normalized []string
	for _, entry := range values {
		trimmed := strings.TrimSpace(entry)
		if trimmed != "" {
			normalized = append(normalized, trimmed)
		}
	}
	return normalized
}

func normalizeDeduplicatedList(values []string) []string {
	var normalized []string
	seen := make(map[string]struct{}, len(values))
	for _, entry := range values {
		trimmed := strings.TrimSpace(entry)
		if trimmed == "" {
			continue
		}
		if _, duplicate := seen[trimmed]; duplicate {
			continue
		}
		seen[trimmed] = struct{}{}
		normalized = append(normalized, trimmed)
	}
	return normalized
}

func normalizeHostList(values []string) []string {
	if len(values) == 0 {
		return nil
	}
	if len(values) == 1 {
		trimmed := strings.TrimSpace(values[0])
		if strings.EqualFold(trimmed, "disabled") || strings.EqualFold(trimmed, ConfigSentinelDisabled) {
			return nil
		}
	}
	return discovery.ParseHostList(strings.Join(values, ","))
}

func cloneStringSlice(values []string) []string {
	if values == nil {
		return nil
	}
	cloned := make([]string, len(values))
	copy(cloned, values)
	return cloned
}

// ParseUserList parses a comma-separated list of GitHub usernames.
func ParseUserList(s string) []string {
	var users []string
	for _, part := range strings.Split(s, ",") {
		trimmed := strings.TrimSpace(part)
		if trimmed != "" {
			users = append(users, trimmed)
		}
	}
	return users
}

// IsUserAllowed checks whether user is in allowList (case-insensitive exact match).
// Returns false if allowList is empty or user is empty. Wildcards are not supported.
func IsUserAllowed(user string, allowList []string) bool {
	if len(allowList) == 0 {
		return false
	}
	normalized := strings.ToLower(strings.TrimSpace(user))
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

// LoadClusterConfig retrieves the ConfigMap using the uncached reader.
// Returns (nil, nil) if the ConfigMap does not exist.
func LoadClusterConfig(ctx context.Context, reader client.Reader, namespace, name string) (*corev1.ConfigMap, error) {
	if name == "" {
		name = DefaultConfigMapName
	}
	if namespace == "" {
		namespace = discovery.DefaultControllerNamespace
	}

	var cm corev1.ConfigMap
	err := reader.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      name,
	}, &cm)
	if err == nil {
		return &cm, nil
	}
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return nil, fmt.Errorf("failed to get configmap %s/%s: %w", namespace, name, err)
}

// LoadAndResolve reads the configuration ConfigMap using reader (uncached), resolves it via
// pkg/options (explicit CLI flags > env vars > ConfigMap > InitDefaults()), logs warnings for
// any unrecognised ConfigMap keys, and logs effective settings.
// Missing ConfigMap is handled gracefully by falling back to defaults.
func LoadAndResolve(
	ctx context.Context,
	reader client.Reader,
	namespace, name string,
	logger logr.Logger,
	resolveOptions ...options.ResolveOption,
) (ClusterConfig, error) {
	cm, err := LoadClusterConfig(ctx, reader, namespace, name)
	if err != nil {
		return ClusterConfig{}, err
	}
	if cm != nil {
		logger.Info("loaded per-cluster configmap", "namespace", cm.Namespace, "name", cm.Name)
		if unknown := UnknownConfigMapKeys(cm); len(unknown) > 0 {
			logger.Info("warning: unrecognised keys in ConfigMap", "unrecognisedKeys", unknown, "namespace", cm.Namespace, "name", cm.Name)
		}
		if _, ok := cm.Data[ConfigMapKeyModelSecret]; ok {
			logger.Info("modelSecret is no longer used; the model credential is never attached to pods")
		}
	} else {
		logger.Info("per-cluster configmap not found; using defaults", "namespace", namespace, "name", name)
	}

	resolved, err := Resolve(cm, resolveOptions...)
	if err != nil {
		return ClusterConfig{}, err
	}

	LogEffectiveClusterSettings(logger, resolved)

	return resolved, nil
}

// LogEffectiveClusterSettings logs the effective cluster settings in a standardized one-line format.
func LogEffectiveClusterSettings(logger logr.Logger, resolved ClusterConfig) {
	logger.Info("effective cluster settings",
		"artifactBucket", resolved.ArtifactBucket,
		"artifactDir", resolved.ArtifactDir,
		"comparisonTTL", resolved.ComparisonTTL,
		"discoveryDeadline", resolved.DiscoveryDeadline,
		"executionDeadline", resolved.ExecutionDeadline,
		"githubTokenSecret", resolved.GitHub.TokenSecret,
		"maxParallelTasks", resolved.MaxParallelTasks,
		"maxParallelKindSandboxes", resolved.MaxParallelKindSandboxes,
		"pollProgressInterval", resolved.PollProgressInterval,
		"sandboxdImage", resolved.SandboxdImage,
		"taskGracePeriod", resolved.TaskGracePeriod,
		"sandboxEgressHosts", strings.Join(resolved.SandboxEgressHosts, ","),
		"gcpProjectParentFolderID", resolved.GCPProjectParentFolderID,
		"gcpProjectBillingAccountID", resolved.GCPProjectBillingAccountID,
		"gcpProjectPool", strings.Join(resolved.GCPProjectPool, ","),
		"gcpProjectTaskRoles", strings.Join(resolved.GCPProjectTaskRoles, ","),
		"modelCacheMode", resolved.ModelCacheMode,
		"servicePortalModelBaseURL", resolved.ServicePortal.ModelBaseURL,
		"servicePortalModelCacheBackendURL", resolved.ServicePortal.ModelCacheBackendURL,
		"goproxyServicePortalEnabled", resolved.ServicePortal.GoProxyServicePortalEnabled,
		"registryServicePortalEnabled", resolved.ServicePortal.RegistryServicePortalEnabled,
		"httpCacheServicePortalEnabled", resolved.ServicePortal.HTTPCacheServicePortalEnabled,
		"ociCacheServicePortalEnabled", resolved.ServicePortal.OCICacheServicePortalEnabled,
		"servicePortalsNamespace", resolved.ServicePortal.ServicePortalsNamespace,
		"headTopUpInterval", resolved.HeadTopUpInterval,
		"headTargetCIHalfWidth", resolved.HeadTargetCIHalfWidth,
		"headMaxSamplesPerTask", resolved.HeadMaxSamplesPerTask,
	)
}

// ConfigReloaderOptions configures a ConfigReloader for runtime cluster configuration updates.
type ConfigReloaderOptions struct {
	// ResolveOptions are passed to Resolve on each ConfigMap reload (e.g. options.WithFlagSet).
	ResolveOptions           []options.ResolveOption
	Logger                   logr.Logger
	SinkFactory              sinkconfig.SinkFactory
	ReloadableSink           *artifacts.ReloadableSink
	RunReconciler            *RunReconciler
	SessionMessageReconciler *SessionMessageReconciler
	ModelCacheHTTPHandler    *modelcache.HTTPHandler
	CompReconciler           *ComparisonReconciler
	Syncer                   *syncer.Syncer
	Consumer                 *consumer.Consumer
	TopUpRunner              *HeadTopUpRunner
	InitialConfig            *ClusterConfig
	FQDNSyncFunc             func(ctx context.Context, hosts []string) error
	GitHubClient             *github.HTTPClient
}

// ConfigReloader dynamically applies eval-runner-config updates at runtime.
type ConfigReloader struct {
	mu                       sync.Mutex
	resolveOptions           []options.ResolveOption
	logger                   logr.Logger
	sinkFactory              sinkconfig.SinkFactory
	reloadableSink           *artifacts.ReloadableSink
	runReconciler            *RunReconciler
	sessionMessageReconciler *SessionMessageReconciler
	modelCacheHTTPHandler    *modelcache.HTTPHandler
	compReconciler           *ComparisonReconciler
	syncer                   *syncer.Syncer
	consumer                 *consumer.Consumer
	topUpRunner              *HeadTopUpRunner
	fqdnSyncFunc             func(ctx context.Context, hosts []string) error
	gitHubClient             *github.HTTPClient
	lastConfig               *ClusterConfig
}

// NewConfigReloader constructs a new ConfigReloader.
func NewConfigReloader(opts ConfigReloaderOptions) *ConfigReloader {
	sf := opts.SinkFactory
	if sf == nil {
		sf = sinkconfig.NewArtifactSink
	}
	var resolveOptions []options.ResolveOption
	if len(opts.ResolveOptions) > 0 {
		resolveOptions = append([]options.ResolveOption(nil), opts.ResolveOptions...)
	}
	r := &ConfigReloader{
		resolveOptions:           resolveOptions,
		logger:                   opts.Logger,
		sinkFactory:              sf,
		reloadableSink:           opts.ReloadableSink,
		runReconciler:            opts.RunReconciler,
		sessionMessageReconciler: opts.SessionMessageReconciler,
		modelCacheHTTPHandler:    opts.ModelCacheHTTPHandler,
		compReconciler:           opts.CompReconciler,
		syncer:                   opts.Syncer,
		consumer:                 opts.Consumer,
		topUpRunner:              opts.TopUpRunner,
		fqdnSyncFunc:             opts.FQDNSyncFunc,
		gitHubClient:             opts.GitHubClient,
	}
	if opts.InitialConfig != nil {
		copied := *opts.InitialConfig
		r.lastConfig = &copied
	}
	return r
}

// Reload re-resolves and applies configuration from the provided ConfigMap (or nil on deletion).
// Swaps the artifact sink (closing the old sink after in-flight uploads finish) and updates reconcilers.
func (r *ConfigReloader) Reload(ctx context.Context, cm *corev1.ConfigMap) error {
	return r.reloadInternal(ctx, cm, false)
}

// ReloadWait performs Reload and synchronously waits for any retired artifact sink to finish closing.
// This is primarily useful in unit tests.
func (r *ConfigReloader) ReloadWait(ctx context.Context, cm *corev1.ConfigMap) error {
	return r.reloadInternal(ctx, cm, true)
}

func (r *ConfigReloader) reloadInternal(ctx context.Context, cm *corev1.ConfigMap, wait bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()

	if cm != nil {
		if unknown := UnknownConfigMapKeys(cm); len(unknown) > 0 {
			r.logger.Info("warning: unrecognised keys in ConfigMap", "unrecognisedKeys", unknown, "namespace", cm.Namespace, "name", cm.Name)
		}
	}

	resolved, err := Resolve(cm, r.resolveOptions...)
	if err != nil {
		r.logger.Error(err, "failed to resolve cluster configuration; retaining active settings")
		return err
	}

	if r.lastConfig != nil && reflect.DeepEqual(*r.lastConfig, resolved) {
		return nil
	}

	sinkChanged := r.lastConfig == nil || r.lastConfig.Config != resolved.Config

	if sinkChanged && r.reloadableSink != nil {
		newSink, err := r.sinkFactory(ctx, resolved.ArtifactConfig())
		if err != nil {
			r.logger.Error(err, "unable to configure artifact sink; retaining active sink", "bucket", resolved.ArtifactBucket, "dir", resolved.ArtifactDir)
			if r.lastConfig != nil {
				resolved.Config = r.lastConfig.Config
			} else {
				resolved.Config = sinkconfig.Config{}
			}
		} else {
			if resolved.ArtifactBucket != "" && newSink != nil {
				probeCtx, probeCancel := context.WithTimeout(ctx, 10*time.Second)
				if probeErr := sinkconfig.ProbeArtifactSink(probeCtx, newSink); probeErr != nil {
					r.logger.Info(fmt.Sprintf("WARN: artifactBucket is set but artifact storage is unavailable: %v; ensure workload identity or pod credentials are configured, or set artifactBucket: %q in eval-runner-config to disable", probeErr, configkeys.ConfigSentinelDisabled))
					if closeErr := newSink.Close(); closeErr != nil {
						r.logger.Error(closeErr, "closing replaced artifact sink")
					}
					newSink = artifacts.NewUnavailableSink(resolved.ArtifactBucket, probeErr)
				}
				probeCancel()
			}
			if newSink == nil {
				r.logger.Info("neither artifactBucket nor artifactDir configured; using default in-memory sink (non-durable: controller restarts reset Runs to Pending to re-discover)")
				newSink = artifacts.NewInMemorySink()
			}
			if wait {
				if err := r.reloadableSink.SwapWait(newSink); err != nil {
					r.logger.Error(err, "error closing retired artifact sink")
				}
			} else {
				r.reloadableSink.Swap(newSink)
			}
		}
	}

	if r.runReconciler != nil {
		r.runReconciler.UpdateConfig(resolved)
	}
	if r.sessionMessageReconciler != nil {
		r.sessionMessageReconciler.UpdateModelCacheMode(resolved.ModelCacheMode)
	}
	if r.modelCacheHTTPHandler != nil {
		r.modelCacheHTTPHandler.SetMode(resolved.ModelCacheMode)
	}
	if r.compReconciler != nil {
		r.compReconciler.UpdateConfig(resolved)
	}
	if r.consumer != nil {
		var repoNames []string
		for _, repo := range resolved.Repositories {
			repoNames = append(repoNames, repo.Name)
		}
		r.consumer.UpdateConfig(consumer.Config{
			DefaultModel:             resolved.Model.DefaultModel,
			DefaultCohort:            resolved.DefaultCohort,
			DefaultBatchSize:         resolved.DefaultBatchSize,
			DefaultMaxSamplesPerTask: resolved.DefaultMaxSamplesPerTask,
			DefaultBudgetUSD:         resolved.DefaultBudgetUSD,
			TrackedRepos:             resolved.Repositories,
			IsMultiRepo:              consumer.IsMultiRepo(repoNames),
		})
	}
	if r.gitHubClient != nil && resolved.GitHub.RateLimitFloorPercent > 0 {
		r.gitHubClient.SetRateFloorPercent(resolved.GitHub.RateLimitFloorPercent)
	}
	if r.syncer != nil {
		oldRepos := make(map[string]bool)
		if r.lastConfig != nil {
			for _, repo := range r.lastConfig.Repositories {
				oldRepos[repo.Ref.String()] = true
			}
		}
		for _, repo := range resolved.Repositories {
			if !oldRepos[repo.Ref.String()] && !repo.Ref.IsZero() {
				r.logger.Info("syncing newly added repository", "repo", repo.Ref.String())
			}
		}
		r.syncer.UpdateConfig(resolved.Repositories, resolved.LsRemoteInterval, resolved.FullReconcileInterval, resolved.GitHub.RateLimitFloorPercent)
	}

	if r.topUpRunner != nil {
		r.topUpRunner.UpdateConfig(resolved)
	}

	fqdnChanged := r.lastConfig == nil || !reflect.DeepEqual(r.lastConfig.SandboxEgressHosts, resolved.SandboxEgressHosts)
	if fqdnChanged && r.fqdnSyncFunc != nil {
		if fqdnErr := r.fqdnSyncFunc(ctx, resolved.SandboxEgressHosts); fqdnErr != nil {
			r.logger.Error(fqdnErr, "error updating sandbox FQDN network policy")
		}
	}

	r.lastConfig = &resolved

	LogEffectiveClusterSettings(r.logger, resolved)
	return nil
}
