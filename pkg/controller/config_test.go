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
	"errors"
	"flag"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/store"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func resolveWithFlags(t *testing.T, configMap *corev1.ConfigMap, arguments ...string) (ClusterConfig, error) {
	t.Helper()
	flagSet := flag.NewFlagSet("controller-test", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	return Parse(flagSet, arguments, configMap, options.WithoutEnv())
}

func mustFlagSet(t *testing.T, arguments ...string) *flag.FlagSet {
	t.Helper()
	flagSet := flag.NewFlagSet("controller-test", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	if err := flagSet.Parse(arguments); err != nil {
		t.Fatalf("flagSet.Parse(%v) failed: %v", arguments, err)
	}
	return flagSet
}

func TestResolveConfig_ValidationAndNormalization(t *testing.T) {
	t.Run("invalid values rejected", func(t *testing.T) {
		cases := []struct {
			name        string
			key         string
			value       string
			errContains string
		}{
			{name: "zero discoveryDeadline", key: "discoveryDeadline", value: "0s", errContains: "discoveryDeadline"},
			{name: "negative executionDeadline", key: "executionDeadline", value: "-5m", errContains: "executionDeadline"},
			{name: "zero evalGracePeriod", key: "evalGracePeriod", value: "0s", errContains: "evalGracePeriod"},
			{name: "sub-second pollProgressInterval", key: "pollProgressInterval", value: "500ms", errContains: "pollProgressInterval"},
			{name: "zero maxParallelEvals", key: "maxParallelEvals", value: "0", errContains: "maxParallelEvals"},
			{name: "zero maxParallelKindSandboxes", key: "maxParallelKindSandboxes", value: "0", errContains: "maxParallelKindSandboxes"},
			{name: "invalid artifactBucket subpath", key: "artifactBucket", value: "gs://my-bucket/subpath", errContains: "artifactBucket"},
			{name: "disabled sandboxdImage", key: "sandboxdImage", value: "NONE", errContains: "sandboxdImage"},
			{name: "invalid githubTokenSecret", key: "githubTokenSecret", value: "INVALID_SECRET!", errContains: "githubTokenSecret"},
			{name: "invalid githubAppSecret", key: "githubAppSecret", value: "INVALID_APP!", errContains: "githubAppSecret"},
			{name: "non-http uiBaseURL", key: "uiBaseURL", value: "ftp://eval.example.com", errContains: "uiBaseURL"},
			{name: "invalid inconclusivePolicy", key: "inconclusivePolicy", value: "bogus", errContains: "inconclusivePolicy"},
			{name: "invalid affinityMode", key: "affinityMode", value: "bogus", errContains: "affinityMode"},
			{name: "zero defaultBatchSize", key: "defaultBatchSize", value: "0", errContains: "defaultBatchSize"},
			{name: "zero defaultMaxSamplesPerEval", key: "defaultMaxSamplesPerEval", value: "0", errContains: "defaultMaxSamplesPerEval"},
			{name: "zero lsRemoteInterval", key: "lsRemoteInterval", value: "0s", errContains: "lsRemoteInterval"},
			{name: "zero fullReconcileInterval", key: "fullReconcileInterval", value: "0s", errContains: "fullReconcileInterval"},
			{name: "zero rateLimitFloorPercent", key: "rateLimitFloorPercent", value: "0", errContains: "rateLimitFloorPercent"},
			{name: "zero headTargetCIHalfWidth", key: "headTargetCIHalfWidth", value: "0", errContains: "headTargetCIHalfWidth"},
			{name: "one headTargetCIHalfWidth", key: "headTargetCIHalfWidth", value: "1.0", errContains: "headTargetCIHalfWidth"},
			{name: "zero headMaxSamplesPerEval", key: "headMaxSamplesPerEval", value: "0", errContains: "headMaxSamplesPerEval"},
			{name: "negative headTopUpTimeBudget", key: "headTopUpTimeBudget", value: "-10m", errContains: "headTopUpTimeBudget"},
			{name: "negative headTopUpMaxEvals", key: "headTopUpMaxEvals", value: "-1", errContains: "headTopUpMaxEvals"},
			{name: "invalid dindStorageClass", key: "dindStorageClass", value: "INVALID_SC!", errContains: "dindStorageClass"},
			{name: "invalid dindStorageSize", key: "dindStorageSize", value: "not-a-size", errContains: "dindStorageSize"},
			{name: "zero dindStorageSize", key: "dindStorageSize", value: "0", errContains: "dindStorageSize"},
			{name: "negative dindStorageSize", key: "dindStorageSize", value: "-10Gi", errContains: "dindStorageSize"},
		}

		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
					Data:       map[string]string{tc.key: tc.value},
				}
				_, err := Resolve(cm, options.WithoutEnv())
				if err == nil {
					t.Fatalf("expected error for %s=%q, got nil", tc.key, tc.value)
				}
				if !strings.Contains(err.Error(), tc.errContains) {
					t.Errorf("expected error containing %q, got %q", tc.errContains, err.Error())
				}
			})
		}
	})

	t.Run("headMaxSamplesPerEval inherits defaultMaxSamplesPerEval when unset", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{"defaultMaxSamplesPerEval": "128"},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if cfg.HeadMaxSamplesPerEval != 128 {
			t.Errorf("HeadMaxSamplesPerEval = %d, want 128", cfg.HeadMaxSamplesPerEval)
		}
	})

	t.Run("headTopUpTimeBudget and headTopUpMaxEvals resolve and disable with none", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				"headTopUpTimeBudget": "15m",
				"headTopUpMaxEvals":   "12",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if cfg.HeadTopUpTimeBudget != 15*time.Minute {
			t.Errorf("HeadTopUpTimeBudget = %v, want 15m", cfg.HeadTopUpTimeBudget)
		}
		if cfg.HeadTopUpMaxEvals != 12 {
			t.Errorf("HeadTopUpMaxEvals = %d, want 12", cfg.HeadTopUpMaxEvals)
		}

		cmDisabled := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				"headTopUpTimeBudget": "none",
				"headTopUpMaxEvals":   "none",
			},
		}
		cfgDisabled, err := Resolve(cmDisabled, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve disabled failed: %v", err)
		}
		if cfgDisabled.HeadTopUpTimeBudget != 0 || cfgDisabled.HeadTopUpMaxEvals != 0 {
			t.Errorf("expected disabled subset budgets (0, 0), got (%v, %d)", cfgDisabled.HeadTopUpTimeBudget, cfgDisabled.HeadTopUpMaxEvals)
		}
	})

	t.Run("deduplicates host, pool, and role lists", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				"sandboxEgressHosts":  "github.com, *.googleapis.com, github.com",
				"gcpProjectPool":      "proj-a, proj-b, proj-a",
				"gcpProjectEvalRoles": "roles/viewer, roles/storage.admin, roles/viewer",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if !reflect.DeepEqual(cfg.SandboxEgressHosts, []string{"github.com", "*.googleapis.com"}) {
			t.Errorf("SandboxEgressHosts = %v, want [github.com *.googleapis.com]", cfg.SandboxEgressHosts)
		}
		if !reflect.DeepEqual(cfg.GCPProjectPool, []string{"proj-a", "proj-b"}) {
			t.Errorf("GCPProjectPool = %v, want [proj-a proj-b]", cfg.GCPProjectPool)
		}
		if !reflect.DeepEqual(cfg.GCPProjectEvalRoles, []string{"roles/viewer", "roles/storage.admin"}) {
			t.Errorf("GCPProjectEvalRoles = %v, want [roles/viewer roles/storage.admin]", cfg.GCPProjectEvalRoles)
		}
	})
}

func TestResolveConfig_ModelSecretIgnored(t *testing.T) {
	// A ConfigMap with modelSecret (even with arbitrary or previously invalid values)
	// must be tolerated and must not prevent startup, even under strict-config mode.
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"modelSecret": "some-secret-name",
		},
	}

	t.Run("ignored in standard resolution", func(t *testing.T) {
		_, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error resolving config with modelSecret: %v", err)
		}
	})

	t.Run("tolerated under strict config mode", func(t *testing.T) {
		_, err := resolveWithFlags(t, cm, "--strict-config")
		if err != nil {
			t.Fatalf("unexpected error under strict-config with legacy modelSecret: %v", err)
		}
	})
}

func TestLoadAndResolve_MissingConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}

	// Empty client - no ConfigMap exists
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).Build()

	cfg, err := LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		logr.Discard(),
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("missing ConfigMap should not produce error: %v", err)
	}

	expected := DefaultClusterConfig()
	if !reflect.DeepEqual(cfg, expected) {
		t.Errorf("expected default config %+v, got %+v", expected, cfg)
	}
}

func TestLoadAndResolve_PresentConfigMap(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket":    "gs://my-cluster-bucket",
			"discoveryDeadline": "15m",
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cm).Build()

	cfg, err := LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		logr.Discard(),
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}

	if cfg.ArtifactBucket != "gs://my-cluster-bucket" {
		t.Errorf("expected ArtifactBucket gs://my-cluster-bucket, got %q", cfg.ArtifactBucket)
	}
	if cfg.DiscoveryDeadline != 15*time.Minute {
		t.Errorf("expected DiscoveryDeadline 15m, got %v", cfg.DiscoveryDeadline)
	}
	if cfg.ExecutionDeadline != DefaultExecutionDeadline {
		t.Errorf("expected default ExecutionDeadline, got %v", cfg.ExecutionDeadline)
	}
}

type errorReader struct {
	err error
}

func (e *errorReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return e.err
}

func (e *errorReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return e.err
}

func TestLoadClusterConfig_ReaderError(t *testing.T) {
	injectedErr := errors.New("connection refused")
	errReader := &errorReader{err: injectedErr}

	_, err := LoadClusterConfig(t.Context(), errReader, "eval-runner", DefaultConfigMapName)
	if err == nil {
		t.Fatal("expected error, got nil")
	}
	if !strings.Contains(err.Error(), "connection refused") {
		t.Errorf("expected error containing connection refused, got %v", err)
	}
}

type testLogSink struct {
	entries []string
}

func (s *testLogSink) Init(info logr.RuntimeInfo) {}
func (s *testLogSink) Enabled(level int) bool     { return true }
func (s *testLogSink) Info(level int, msg string, keysAndValues ...any) {
	s.entries = append(s.entries, fmt.Sprintf("%s: %v", msg, keysAndValues))
}
func (s *testLogSink) Error(err error, msg string, keysAndValues ...any) {
	s.entries = append(s.entries, fmt.Sprintf("ERROR: %s: %v (%v)", msg, keysAndValues, err))
}
func (s *testLogSink) WithValues(keysAndValues ...any) logr.LogSink { return s }
func (s *testLogSink) WithName(name string) logr.LogSink            { return s }

func TestUnknownConfigMapKeys(t *testing.T) {
	// 1. nil ConfigMap
	if unknown := UnknownConfigMapKeys(nil); unknown != nil {
		t.Errorf("expected nil for nil ConfigMap, got %v", unknown)
	}

	// 2. nil Data
	cmEmpty := &corev1.ConfigMap{}
	if unknown := UnknownConfigMapKeys(cmEmpty); unknown != nil {
		t.Errorf("expected nil for nil Data, got %v", unknown)
	}

	// 3. all recognized keys
	cmRecognized := &corev1.ConfigMap{
		Data: map[string]string{
			"artifactBucket":                   "gs://b",
			"artifactDir":                      "/tmp",
			"artifactCacheDirectory":           "/tmp/eval-runner-artifacts",
			"artifactMaxUploadBytes":           "10485760",
			"discoveryDeadline":                "10m",
			"executionDeadline":                "30m",
			"maxParallelEvals":                 "4",
			"globalMaxParallelEvals":           "32",
			"maxParallelKindSandboxes":         "6",
			ConfigMapKeyModelSecret:            "sec",
			ConfigMapKeyModelPrices:            "{}",
			ConfigMapKeyRepositories:           "org/repo",
			"sessionServerURL":                 "http://eval-runner-sessionserver.eval-runner.svc:8080",
			"runServerURL":                     "http://eval-runner-sessionserver.eval-runner.svc:8080",
			"sandboxdImage":                    "img:tag",
			"sandboxRuntimeClassName":          "gvisor",
			"dindSandboxRuntimeClassName":      "kata-qemu",
			"evalGracePeriod":                  "30s",
			"warmEvalSetIdleTTL":               "10m",
			"githubTokenSecret":                "gh-token",
			"githubAppSecret":                  "gh-app",
			"uiBaseURL":                        "https://ui",
			"inconclusivePolicy":               "neutral",
			"githubWebhookSecret":              "gh-wh",
			"webhookRepositories":              "org/repo",
			"allowedCloneHosts":                "github.com",
			"defaultModel":                     "model",
			"defaultLimit":                     "5",
			"defaultBatchSize":                 "8",
			"defaultMaxSamplesPerEval":         "64",
			"defaultBudgetUSD":                 "0.50",
			"commandUsers":                     "user1,user2",
			"sandboxEgressHosts":               "*.googleapis.com,github.com",
			"headTopUpInterval":                "6h",
			"headTargetCIHalfWidth":            "0.05",
			"headMaxSamplesPerEval":            "64",
			"headTopUpTimeBudget":              "15m",
			"headTopUpMaxEvals":                "12",
			"goproxyServicePortalEnabled":      "true",
			"registryServicePortalEnabled":     "true",
			"registryServicePortalStorageSize": "100Gi",
			"registryServicePortalGCInterval":  "6h",
			"httpCacheServicePortalEnabled":    "true",
			"ociCacheServicePortalEnabled":     "true",
			"servicePortalsNamespace":          "eval-runner-service-portals",
			"gitMirrorEnabled":                 "true",
			"gitMirrorStorageSize":             "50Gi",
			"dindStorageClass":                 "ssd-csi",
			"dindStorageSize":                  "80Gi",
		},
	}
	if unknown := UnknownConfigMapKeys(cmRecognized); unknown != nil {
		t.Errorf("expected nil for recognized keys, got %v", unknown)
	}

	// 4. unrecognized keys are returned sorted
	cmWithUnknown := &corev1.ConfigMap{
		Data: map[string]string{
			"artifactBuckets": "gs://typo",
			"unknownKey2":     "val2",
			"anotherUnknown":  "val1",
			"artifactBucket":  "gs://good",
		},
	}
	expected := []string{"anotherUnknown", "artifactBuckets", "unknownKey2"}
	unknown := UnknownConfigMapKeys(cmWithUnknown)
	if !reflect.DeepEqual(unknown, expected) {
		t.Errorf("expected %v, got %v", expected, unknown)
	}
}

func TestResolveConfig_StrictMode(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBuckets": "gs://typo",
			"artifactBucket":  "gs://valid-bucket",
		},
	}

	// When strict-config is disabled (default), unknown keys are ignored by Resolve
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error when strict-config is false: %v", err)
	}
	if cfg.ArtifactBucket != "gs://valid-bucket" {
		t.Errorf("expected ArtifactBucket gs://valid-bucket, got %q", cfg.ArtifactBucket)
	}

	// When strict-config is enabled, Resolve fails fast with descriptive error
	_, err = resolveWithFlags(t, cm, "--strict-config")
	if err == nil {
		t.Fatal("expected error when strict-config is true, got nil")
	}
	if !strings.Contains(err.Error(), "unrecognised keys in ConfigMap") {
		t.Errorf("expected error mentioning unrecognised keys, got %q", err.Error())
	}
	if !strings.Contains(err.Error(), "artifactBuckets") {
		t.Errorf("expected error mentioning artifactBuckets, got %q", err.Error())
	}

	// When strict-config is enabled but all keys are valid, Resolve succeeds
	cmValid := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket": "gs://valid-bucket",
		},
	}
	cfgValid, err := resolveWithFlags(t, cmValid, "--strict-config")
	if err != nil {
		t.Fatalf("unexpected error when strict-config is true with valid keys: %v", err)
	}
	if cfgValid.ArtifactBucket != "gs://valid-bucket" {
		t.Errorf("expected ArtifactBucket gs://valid-bucket, got %q", cfgValid.ArtifactBucket)
	}
}

func TestLoadAndResolve_UnknownKeyWarning(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add corev1 to scheme: %v", err)
	}

	cmUnknown := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBuckets": "gs://typo",
			"extraField":      "value",
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cmUnknown).Build()

	sink := &testLogSink{}
	logger := logr.New(sink)

	cfg, err := LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		logger,
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	// Verify built-in defaults applied
	if !reflect.DeepEqual(cfg, DefaultClusterConfig()) {
		t.Errorf("expected default cluster config, got %+v", cfg)
	}

	// Verify warning logged
	warningFound := false
	for _, entry := range sink.entries {
		if strings.Contains(entry, "warning: unrecognised keys in ConfigMap") &&
			strings.Contains(entry, "artifactBuckets") &&
			strings.Contains(entry, "extraField") {
			warningFound = true
			break
		}
	}
	if !warningFound {
		t.Errorf("expected warning logged for unrecognised keys, got entries: %v", sink.entries)
	}

	// Verify fail-fast when StrictConfig is enabled
	sinkStrict := &testLogSink{}
	loggerStrict := logr.New(sinkStrict)
	_, err = LoadAndResolve(
		t.Context(),
		fakeClient,
		"eval-runner",
		DefaultConfigMapName,
		loggerStrict,
		options.WithFlagSet(mustFlagSet(t, "--strict-config")),
		options.WithoutEnv(),
	)
	if err == nil {
		t.Fatal("expected error under strict config, got nil")
	}
	if !strings.Contains(err.Error(), "unrecognised keys in ConfigMap") {
		t.Errorf("expected unrecognised keys error, got %v", err)
	}

	// Verify no warning logged when only recognized keys are present
	cmKnown := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket": "gs://valid-bucket",
		},
	}
	fakeClientKnown := fake.NewClientBuilder().WithScheme(scheme).WithObjects(cmKnown).Build()
	sinkKnown := &testLogSink{}
	loggerKnown := logr.New(sinkKnown)
	_, err = LoadAndResolve(
		t.Context(),
		fakeClientKnown,
		"eval-runner",
		DefaultConfigMapName,
		loggerKnown,
		options.WithoutEnv(),
	)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	for _, entry := range sinkKnown.entries {
		if strings.Contains(entry, "unrecognised keys") {
			t.Errorf("unexpected warning logged for recognized keys: %s", entry)
		}
	}
}

func TestResolveConfig_ModelPrices(t *testing.T) {
	t.Run("defaults present when key is absent", func(t *testing.T) {
		defaults := DefaultModelPrices()

		// When cm is nil
		cfgNil, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error with nil ConfigMap: %v", err)
		}
		if len(cfgNil.Model.Prices) != len(defaults) {
			t.Fatalf("expected %d default model prices, got %d", len(defaults), len(cfgNil.Model.Prices))
		}
		for m, wantPrice := range defaults {
			gotPrice, ok := cfgNil.Model.Prices[m]
			if !ok {
				t.Errorf("missing default model %q", m)
			} else if gotPrice != wantPrice {
				t.Errorf("model %q: got price %+v, want %+v", m, gotPrice, wantPrice)
			}
			if cfgNil.Model.PriceSources[m] != v1alpha1.CostSourceDefault {
				t.Errorf("model %q: got source %q, want %q", m, cfgNil.Model.PriceSources[m], v1alpha1.CostSourceDefault)
			}
		}

		// When ConfigMap exists but modelPrices key is absent
		cmEmpty := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data:       map[string]string{},
		}
		cfgEmpty, err := Resolve(cmEmpty, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error with empty ConfigMap: %v", err)
		}
		if len(cfgEmpty.Model.Prices) != len(defaults) {
			t.Fatalf("expected %d default model prices, got %d", len(defaults), len(cfgEmpty.Model.Prices))
		}
	})

	t.Run("merge and override with configmap", func(t *testing.T) {
		defaults := DefaultModelPrices()
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"google/gemini-3.5-flash-lite":{"inputPer1M":0.20,"outputPer1M":0.80},"mockllm/model":{"inputPer1M":1.0,"outputPer1M":2.0},"custom/model":{"inputPer1M":5.0,"outputPer1M":10.0}}`,
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// defaults - 2 overridden + 1 new
		if len(cfg.Model.Prices) != len(defaults)+1 {
			t.Fatalf("expected %d model prices after merge, got %d", len(defaults)+1, len(cfg.Model.Prices))
		}

		// Overridden gemini
		p1, ok := cfg.Model.Prices["google/gemini-3.5-flash-lite"]
		if !ok || p1.InputPer1M != 0.20 || p1.OutputPer1M != 0.80 {
			t.Errorf("unexpected price for overridden gemini: %+v", p1)
		}
		if cfg.Model.PriceSources["google/gemini-3.5-flash-lite"] != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected source configmap for overridden gemini, got %q", cfg.Model.PriceSources["google/gemini-3.5-flash-lite"])
		}

		// Overridden mockllm
		p2, ok := cfg.Model.Prices["mockllm/model"]
		if !ok || p2.InputPer1M != 1.0 || p2.OutputPer1M != 2.0 {
			t.Errorf("unexpected price for mockllm: %+v", p2)
		}
		if cfg.Model.PriceSources["mockllm/model"] != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected source configmap for overridden mockllm, got %q", cfg.Model.PriceSources["mockllm/model"])
		}

		// New custom model
		p3, ok := cfg.Model.Prices["custom/model"]
		if !ok || p3.InputPer1M != 5.0 || p3.OutputPer1M != 10.0 {
			t.Errorf("unexpected price for custom/model: %+v", p3)
		}
		if cfg.Model.PriceSources["custom/model"] != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected source configmap for custom/model, got %q", cfg.Model.PriceSources["custom/model"])
		}

		// Non-overridden default retained
		pFlash, ok := cfg.Model.Prices["google/gemini-2.5-flash"]
		if !ok || pFlash.InputPer1M != 0.30 || pFlash.OutputPer1M != 2.50 {
			t.Errorf("unexpected price for non-overridden gemini-2.5-flash: %+v", pFlash)
		}
		if cfg.Model.PriceSources["google/gemini-2.5-flash"] != v1alpha1.CostSourceDefault {
			t.Errorf("expected source default for non-overridden gemini-2.5-flash, got %q", cfg.Model.PriceSources["google/gemini-2.5-flash"])
		}
	})

	t.Run("prefix keys and lookup resolution", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"prefix:google/gemini-2.5-":{"inputPer1M":0.25,"outputPer1M":1.50},"prefix:openrouter/":{"inputPer1M":2.00,"outputPer1M":4.00},"openrouter/special":{"inputPer1M":1.00,"outputPer1M":2.00}}`,
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		// Prefix match overrides defaults for gemini-2.5 models
		p, src, ok := LookupModelPrice("google/gemini-2.5-flash", cfg.Model.Prices, cfg.Model.PriceSources)
		if !ok || p.InputPer1M != 0.25 || p.OutputPer1M != 1.50 || src != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected prefix match for gemini-2.5-flash, got price=%+v, src=%q, ok=%v", p, src, ok)
		}

		// Default exact match for gemini-3.5-flash-lite untouched by gemini-2.5- prefix
		p35, src35, ok35 := LookupModelPrice("google/gemini-3.5-flash-lite", cfg.Model.Prices, cfg.Model.PriceSources)
		if !ok35 || p35.InputPer1M != 0.30 || p35.OutputPer1M != 2.50 || src35 != v1alpha1.CostSourceDefault {
			t.Errorf("expected default price for gemini-3.5-flash-lite, got price=%+v, src=%q, ok=%v", p35, src35, ok35)
		}

		// Exact match in configmap takes precedence over prefix match in configmap
		pSpecial, srcSpecial, okSpecial := LookupModelPrice("openrouter/special", cfg.Model.Prices, cfg.Model.PriceSources)
		if !okSpecial || pSpecial.InputPer1M != 1.00 || pSpecial.OutputPer1M != 2.00 || srcSpecial != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected exact match for openrouter/special, got price=%+v, src=%q, ok=%v", pSpecial, srcSpecial, okSpecial)
		}

		// Other openrouter models match prefix
		pOther, srcOther, okOther := LookupModelPrice("openrouter/meta-llama/llama-3", cfg.Model.Prices, cfg.Model.PriceSources)
		if !okOther || pOther.InputPer1M != 2.00 || pOther.OutputPer1M != 4.00 || srcOther != v1alpha1.CostSourceConfigMap {
			t.Errorf("expected prefix match for openrouter model, got price=%+v, src=%q, ok=%v", pOther, srcOther, okOther)
		}

		// Unknown model has no price
		_, _, okUnknown := LookupModelPrice("anthropic/claude-3-opus", cfg.Model.Prices, cfg.Model.PriceSources)
		if okUnknown {
			t.Errorf("expected false for unknown model price")
		}
	})

	t.Run("empty prefix returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"prefix:":{"inputPer1M":0.15,"outputPer1M":0.60}}`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for empty prefix:, got nil")
		}
	})

	t.Run("malformed json returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `not-valid-json`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for malformed json, got nil")
		}
	})

	t.Run("negative price returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"model":{"inputPer1M":-0.5,"outputPer1M":1.0}}`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for negative price, got nil")
		}
	})

	t.Run("unknown field returns error", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: `{"model":{"inputPerM":0.15,"outputPer1M":0.60}}`,
			},
		}
		_, err := Resolve(cm, options.WithoutEnv())
		if err == nil {
			t.Fatalf("expected error for unknown field in modelPrices, got nil")
		}
	})

	t.Run("disabled sentinel clears prices", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				ConfigMapKeyModelPrices: "none",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.Model.Prices != nil {
			t.Errorf("expected nil ModelPrices with sentinel none, got %+v", cfg.Model.Prices)
		}
		if !cfg.Model.PricesDisabled {
			t.Errorf("expected ModelPricesDisabled to be true")
		}
	})
}

func TestIsUserAllowed(t *testing.T) {
	allowed := []string{"alice", "bob", "CHARLIE"}
	if !IsUserAllowed("Alice", allowed) {
		t.Errorf("expected Alice to be allowed (case-insensitive)")
	}
	if !IsUserAllowed("charlie", allowed) {
		t.Errorf("expected charlie to be allowed (case-insensitive)")
	}
	if IsUserAllowed("eve", allowed) {
		t.Errorf("expected eve not to be allowed")
	}
	if IsUserAllowed("eve", []string{"*"}) {
		t.Errorf("expected '*' not to act as a wildcard")
	}
}

func TestConfigReloader_ArtifactStorageChangeLogsRestartRequired(t *testing.T) {
	ctx := t.Context()

	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket":    "initial-bucket",
			"artifactDir":       "/initial/dir",
			"discoveryDeadline": "5m",
			"maxParallelEvals":  "6",
		},
	}

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	runReconciler := &RunReconciler{
		Config: initialCfg,
	}
	logSink := &testLogSink{}
	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.New(logSink),
		RunReconciler:  runReconciler,
		InitialConfig:  &initialCfg,
	})

	// Changing artifactBucket and artifactDir logs restart-required notices while dynamic settings still hot-reload.
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket":    "new-bucket",
			"artifactDir":       "/new/dir",
			"discoveryDeadline": "15m",
			"maxParallelEvals":  "8",
		},
	}
	if err := reloader.Reload(ctx, updatedCM); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}

	if runReconciler.discoveryDeadline() != 15*time.Minute {
		t.Errorf("discoveryDeadline = %v, want 15m", runReconciler.discoveryDeadline())
	}
	if runReconciler.maxParallelEvals() != 8 {
		t.Errorf("maxParallelEvals = %d, want 8", runReconciler.maxParallelEvals())
	}

	var loggedBucketRestart, loggedDirRestart bool
	for _, entry := range logSink.entries {
		if strings.Contains(entry, "artifactBucket changed in ConfigMap; restart eval-runner-controller") && strings.Contains(entry, "new-bucket") {
			loggedBucketRestart = true
		}
		if strings.Contains(entry, "artifactDir changed in ConfigMap; restart eval-runner-controller") && strings.Contains(entry, "/new/dir") {
			loggedDirRestart = true
		}
	}
	if !loggedBucketRestart {
		t.Errorf("expected restart-required log for artifactBucket change, got entries: %v", logSink.entries)
	}
	if !loggedDirRestart {
		t.Errorf("expected restart-required log for artifactDir change, got entries: %v", logSink.entries)
	}

	// Changing only dynamic settings does not log artifact restart notices.
	logSink.entries = nil
	dynamicOnlyCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			"artifactBucket":    "new-bucket",
			"artifactDir":       "/new/dir",
			"discoveryDeadline": "20m",
			"maxParallelEvals":  "8",
		},
	}
	if err := reloader.Reload(ctx, dynamicOnlyCM); err != nil {
		t.Fatalf("Reload dynamic-only failed: %v", err)
	}
	if runReconciler.discoveryDeadline() != 20*time.Minute {
		t.Errorf("discoveryDeadline = %v, want 20m", runReconciler.discoveryDeadline())
	}
	for _, entry := range logSink.entries {
		if strings.Contains(entry, "restart eval-runner-controller") {
			t.Errorf("unexpected restart-required log on dynamic-only change: %s", entry)
		}
	}
}

func TestConfigReloader_UpdatesModelPrices_LookupAndDisabledFlipsDynamically(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const ns = "eval-runner"
	const cmName = DefaultConfigMapName

	// Initial ConfigMap without modelPrices (defaults apply)
	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "100",
		},
		Data: map[string]string{},
	}

	clientset := k8sfake.NewSimpleClientset(initialCM)

	watchReady := make(chan struct{})
	var watchOnce sync.Once
	clientset.PrependWatchReactor("configmaps", func(action k8stesting.Action) (bool, watch.Interface, error) {
		w, err := clientset.Tracker().Watch(action.GetResource(), action.GetNamespace())
		watchOnce.Do(func() { close(watchReady) })
		return true, w, err
	})

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	runReconciler := &RunReconciler{
		Config: initialCfg,
	}
	compReconciler := &ComparisonReconciler{
		Model: initialCfg.Model,
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		RunReconciler:  runReconciler,
		CompReconciler: compReconciler,
		InitialConfig:  &initialCfg,
	})

	reloadDone := make(chan struct{}, 10)
	go func() {
		_ = sinkconfig.WatchConfigMap(ctx, clientset, ns, cmName, func(cm *corev1.ConfigMap) {
			_ = reloader.Reload(ctx, cm)
			reloadDone <- struct{}{}
		})
	}()

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial watch callback")
	}

	select {
	case <-watchReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch registration")
	}

	// Initial lookup returns default pricing
	p, src, ok := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if !ok || p.InputPer1M != 0.30 || p.OutputPer1M != 2.50 || src != v1alpha1.CostSourceDefault {
		t.Fatalf("expected initial default price for gemini-3.5-flash-lite, got price=%+v, src=%q, ok=%v", p, src, ok)
	}
	cp, csrc, cok := compReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if !cok || cp.InputPer1M != 0.30 || cp.OutputPer1M != 2.50 || csrc != v1alpha1.CostSourceDefault {
		t.Fatalf("expected compReconciler initial default price, got price=%+v, src=%q, ok=%v", cp, csrc, cok)
	}

	// 1. Update ConfigMap to override gemini-3.5-flash-lite and add prefix:custom/
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "101",
		},
		Data: map[string]string{
			ConfigMapKeyModelPrices: `{"google/gemini-3.5-flash-lite":{"inputPer1M":0.50,"outputPer1M":3.00},"prefix:custom/":{"inputPer1M":1.0,"outputPer1M":2.0}}`,
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(ns).Update(ctx, updatedCM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update ConfigMap: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for update reload callback")
	}

	pOverridden, srcOverridden, okOverridden := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if !okOverridden || pOverridden.InputPer1M != 0.50 || pOverridden.OutputPer1M != 3.00 || srcOverridden != v1alpha1.CostSourceConfigMap {
		t.Fatalf("expected overridden price from configmap, got price=%+v, src=%q, ok=%v", pOverridden, srcOverridden, okOverridden)
	}

	pPrefix, srcPrefix, okPrefix := compReconciler.lookupModelPrice("custom/model-x")
	if !okPrefix || pPrefix.InputPer1M != 1.0 || pPrefix.OutputPer1M != 2.0 || srcPrefix != v1alpha1.CostSourceConfigMap {
		t.Fatalf("expected prefix price from configmap, got price=%+v, src=%q, ok=%v", pPrefix, srcPrefix, okPrefix)
	}

	// Non-overridden default remains active
	pDef, srcDef, okDef := runReconciler.lookupModelPrice("google/gemini-2.5-pro")
	if !okDef || pDef.InputPer1M != 1.25 || pDef.OutputPer1M != 10.00 || srcDef != v1alpha1.CostSourceDefault {
		t.Fatalf("expected non-overridden default price, got price=%+v, src=%q, ok=%v", pDef, srcDef, okDef)
	}

	// 2. Update ConfigMap to sentinel "none" (disables model prices entirely)
	disabledCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "102",
		},
		Data: map[string]string{
			ConfigMapKeyModelPrices: "none",
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(ns).Update(ctx, disabledCM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update ConfigMap to none: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for disable reload callback")
	}

	_, _, okDisabled := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if okDisabled {
		t.Fatalf("expected lookup to return false when pricing disabled via none")
	}

	// 3. Invalid JSON update: reload fails and retains previous configuration
	invalidCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "103",
		},
		Data: map[string]string{
			ConfigMapKeyModelPrices: "not-valid-json",
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(ns).Update(ctx, invalidCM, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update ConfigMap with invalid json: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for invalid reload callback")
	}

	// Should still be disabled (previous state retained)
	_, _, okStillDisabled := runReconciler.lookupModelPrice("google/gemini-3.5-flash-lite")
	if okStillDisabled {
		t.Fatalf("expected lookup to still return false after invalid json reload failure")
	}
}

// TestResolveConfig_Repositories_InvalidEntryRejected verifies that invalid entries in the
// repositories ConfigMap key are rejected with a clear error, and Reload retains active settings.
func TestResolveConfig_Repositories_InvalidEntryRejected(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "eval-runner-config",
		},
		Data: map[string]string{
			ConfigMapKeyRepositories: "- name: nonsense\n",
		},
	}

	_, err := Resolve(cm, options.WithoutEnv())
	if err == nil {
		t.Fatalf("expected ResolveConfig to reject invalid repository nonsense, got nil")
	}

	expectedSubstr := `invalid repository "nonsense": invalid host, owner, or repo name`
	if !strings.Contains(err.Error(), expectedSubstr) {
		t.Errorf("expected error message to contain %q, got %q", expectedSubstr, err.Error())
	}

	// Test with Reload: ensures reload fails and retains previous configuration
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger: logr.Discard(),
	})
	reloadErr := reloader.Reload(t.Context(), cm)
	if reloadErr == nil {
		t.Fatalf("expected Reload to return error on invalid repository configuration")
	}
}

// TestConfigReloader_Repositories_ReloadTriggersImmediateSync verifies that adding a repository
// on runtime reload triggers an immediate sync of it.
func TestConfigReloader_Repositories_ReloadTriggersImmediateSync(t *testing.T) {
	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	ff := forge.NewFakeForge("fake")
	ff.SetRepository(ref, &forge.Repository{Ref: ref, DefaultBranch: "main", CloneURL: "https://github.com/gke-labs/eval-runner.git"})
	ff.SetBranches(ref, []forge.Branch{{Name: "main", SHA: "0000000000000000000000000000000000000001"}})
	ff.SetChangeRequests(ref, []forge.ChangeRequest{})
	reg := forge.NewRegistry(ff)

	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "controller-syncer-test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer st.Close()

	scheme := runtime.NewScheme()
	_ = v1alpha1.AddToScheme(scheme)
	cl := fake.NewClientBuilder().WithScheme(scheme).Build()

	cons := consumer.New(cl, consumer.Config{
		Namespace:    "eval-runner",
		DefaultModel: "mockllm/model",
		Store:        st,
	})

	syncInst := syncer.New(syncer.SyncerOptions{
		Store:    st,
		Registry: reg,
		Consumer: cons,
	})
	go func() {
		_ = syncInst.Start(ctx)
	}()

	initialCfg := DefaultClusterConfig()
	testSink := &testLogSink{}
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:        logr.New(testSink),
		Syncer:        syncInst,
		Consumer:      cons,
		InitialConfig: &initialCfg,
	})

	// Initial state: store does not have main branch for ref
	branchesBefore, _ := st.ListBranches(ref)
	if len(branchesBefore) != 0 {
		t.Fatalf("expected 0 branches before reload")
	}

	// ConfigMap update adding the repository
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "eval-runner-config",
		},
		Data: map[string]string{
			ConfigMapKeyRepositories: "- name: gke-labs/eval-runner\n  branches: [main]\n",
			"defaultModel":           "mockllm/model",
		},
	}

	if err := reloader.Reload(ctx, updatedCM); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}

	// Verify that 'syncing newly added repository' was logged
	var logFound bool
	for _, entry := range testSink.entries {
		if strings.Contains(entry, "syncing newly added repository") && strings.Contains(entry, ref.String()) {
			logFound = true
			break
		}
	}
	if !logFound {
		t.Errorf("expected 'syncing newly added repository' log line for %s, got log entries: %v", ref.String(), testSink.entries)
	}

	// Verify immediate sync of newly added repository: store now contains main branch!
	var branchesAfter []forge.Branch
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		branchesAfter, _ = st.ListBranches(ref)
		if len(branchesAfter) > 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if len(branchesAfter) != 1 || branchesAfter[0].Name != "main" {
		t.Fatalf("expected immediate sync to commit main branch to store, got %v", branchesAfter)
	}

	// Verify consumer created the baseline run
	var runs v1alpha1.RunList
	if err := cl.List(ctx, &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("expected consumer to create 1 baseline run immediately upon reload sync, got %d", len(runs.Items))
	}
}

func TestResolveConfig_ServicePortalValidation(t *testing.T) {
	t.Run("address requires both CA file and token file", func(t *testing.T) {
		invalidCases := []struct {
			name string
			data map[string]string
		}{
			{
				name: "missing CA and token",
				data: map[string]string{
					"servicePortalControllerAddress": "127.0.0.1:8443",
				},
			},
			{
				name: "missing token",
				data: map[string]string{
					"servicePortalControllerAddress": "127.0.0.1:8443",
					"servicePortalControllerCAFile":  "/etc/service-portal/tls.crt",
				},
			},
			{
				name: "missing CA",
				data: map[string]string{
					"servicePortalControllerAddress": "127.0.0.1:8443",
					"servicePortalTokenFile":         "/var/run/secrets/service-portal/token",
				},
			},
			{
				name: "invalid namespace",
				data: map[string]string{
					"servicePortalsNamespace": "INVALID_NAMESPACE!",
				},
			},
			{
				name: "invalid registry storage size",
				data: map[string]string{
					"registryServicePortalStorageSize": "not-a-size",
				},
			},
			{
				name: "zero registry storage size",
				data: map[string]string{
					"registryServicePortalStorageSize": "0",
				},
			},
			{
				name: "negative registry storage size",
				data: map[string]string{
					"registryServicePortalStorageSize": "-10Gi",
				},
			},
		}
		for _, tc := range invalidCases {
			t.Run(tc.name, func(t *testing.T) {
				cm := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
					Data:       tc.data,
				}
				if _, err := Resolve(cm, options.WithoutEnv()); err == nil {
					t.Fatalf("expected validation error for %s, got nil", tc.name)
				}
			})
		}
	})

	t.Run("valid portal options, client options, registry host, and none sentinels", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				"servicePortalControllerAddress":   "127.0.0.1:8443",
				"servicePortalControllerCAFile":    "/etc/service-portal/tls.crt",
				"servicePortalTokenFile":           "/var/run/secrets/service-portal/token",
				"servicePortalAllowedHosts":        "none",
				"servicePortalAllowedHTTPHosts":    "none",
				"servicePortalModelBaseURL":        "none",
				"registryServicePortalEnabled":     "true",
				"registryServicePortalStorageSize": "120Gi",
				"registryServicePortalGCInterval":  "2h",
				"servicePortalsNamespace":          "custom-service-portals",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		clientOpts := cfg.ServicePortal.ClientOptions()
		if clientOpts.ControllerAddr != "127.0.0.1:8443" || clientOpts.CAFile != "/etc/service-portal/tls.crt" || clientOpts.TokenFile != "/var/run/secrets/service-portal/token" {
			t.Errorf("ClientOptions = %+v, want addr/ca/token populated", clientOpts)
		}
		if cfg.ServicePortal.AllowedHosts != nil || cfg.ServicePortal.AllowedHTTPHosts != nil || cfg.ServicePortal.ModelBaseURL != "" {
			t.Errorf("expected none sentinels to clear portal lists/URL, got %+v", cfg.ServicePortal)
		}
		if cfg.ServicePortal.RegistryServicePortalStorageSize != "120Gi" {
			t.Errorf("RegistryServicePortalStorageSize = %q, want 120Gi", cfg.ServicePortal.RegistryServicePortalStorageSize)
		}
		if cfg.ServicePortal.RegistryServicePortalGCInterval != 2*time.Hour {
			t.Errorf("RegistryServicePortalGCInterval = %s, want 2h", cfg.ServicePortal.RegistryServicePortalGCInterval)
		}
		wantHost := registryportal.ServiceHost("gke-labs_eval-runner", "custom-service-portals")
		if got := cfg.ServicePortal.RegistryServicePortalHostForRepoKey("gke-labs_eval-runner"); got != wantHost {
			t.Errorf("RegistryServicePortalHostForRepoKey() = %q, want %q", got, wantHost)
		}
	})
}

func mapEnvLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, found := values[key]
		return value, found
	}
}

func TestOptions_NormalizeAndValidate(t *testing.T) {
	t.Run("normalizes embedded sinkconfig and controller sentinels", func(t *testing.T) {
		var controllerOptions Options
		if err := options.InitDefaults(&controllerOptions); err != nil {
			t.Fatalf("options.InitDefaults failed: %v", err)
		}
		controllerOptions.ArtifactBucket = "  NONE  "
		controllerOptions.ArtifactDir = " none "
		controllerOptions.UIBaseURL = "  https://ui.example.com/// "
		controllerOptions.InconclusivePolicy = "  FAILURE  "
		controllerOptions.AffinityMode = "  PRUNE  "
		controllerOptions.DefaultCohort = "   "
		controllerOptions.ServicePortalsNamespace = "   "
		controllerOptions.RegistryServicePortalStorageSize = "   "

		if err := controllerOptions.NormalizeAndValidate(); err != nil {
			t.Fatalf("NormalizeAndValidate failed: %v", err)
		}
		if controllerOptions.ArtifactBucket != "" {
			t.Errorf("ArtifactBucket = %q, want empty", controllerOptions.ArtifactBucket)
		}
		if controllerOptions.ArtifactDir != "" {
			t.Errorf("ArtifactDir = %q, want empty", controllerOptions.ArtifactDir)
		}
		if controllerOptions.UIBaseURL != "https://ui.example.com" {
			t.Errorf("UIBaseURL = %q, want https://ui.example.com", controllerOptions.UIBaseURL)
		}
		if controllerOptions.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
			t.Errorf("InconclusivePolicy = %q, want failure", controllerOptions.InconclusivePolicy)
		}
		if controllerOptions.AffinityMode != configkeys.AffinityModePrune {
			t.Errorf("AffinityMode = %q, want prune", controllerOptions.AffinityMode)
		}
		if controllerOptions.DefaultCohort != DefaultCohort {
			t.Errorf("DefaultCohort = %q, want %q", controllerOptions.DefaultCohort, DefaultCohort)
		}
		if controllerOptions.ServicePortalsNamespace != DefaultServicePortalsNamespace {
			t.Errorf("ServicePortalsNamespace = %q, want %q", controllerOptions.ServicePortalsNamespace, DefaultServicePortalsNamespace)
		}
		if controllerOptions.RegistryServicePortalStorageSize != registryportal.DefaultStorageSize {
			t.Errorf("RegistryServicePortalStorageSize = %q, want %q", controllerOptions.RegistryServicePortalStorageSize, registryportal.DefaultStorageSize)
		}
	})

	t.Run("propagates embedded sinkconfig validation errors", func(t *testing.T) {
		var controllerOptions Options
		if err := options.InitDefaults(&controllerOptions); err != nil {
			t.Fatalf("options.InitDefaults failed: %v", err)
		}
		controllerOptions.ArtifactMaxUploadBytes = 0

		err := controllerOptions.NormalizeAndValidate()
		if err == nil {
			t.Fatal("expected error for ArtifactMaxUploadBytes=0, got nil")
		}
		if !strings.Contains(err.Error(), "artifactMaxUploadBytes") {
			t.Errorf("expected error mentioning artifactMaxUploadBytes, got %q", err.Error())
		}
	})
}

func TestOptions_ToClusterConfig(t *testing.T) {
	var controllerOptions Options
	if err := options.InitDefaults(&controllerOptions); err != nil {
		t.Fatalf("options.InitDefaults failed: %v", err)
	}
	controllerOptions.DefaultMaxSamplesPerEval = 96
	controllerOptions.DefaultModel = "google/gemini-2.5-pro"
	controllerOptions.SandboxEgressHosts = []string{"github.com"}
	controllerOptions.CommandUsers = []string{"alice"}
	controllerOptions.ServicePortal.AllowedHosts = []string{"api.openai.com"}
	controllerOptions.GoproxyServicePortalEnabled = true

	// Unset optional wrappers project to zero/inherited values.
	inherited := controllerOptions.ToClusterConfig()
	if inherited.HeadMaxSamplesPerEval != 96 {
		t.Errorf("HeadMaxSamplesPerEval = %d, want inherited 96", inherited.HeadMaxSamplesPerEval)
	}
	if inherited.GlobalMaxParallelEvals != 0 || inherited.MaxParallelKindSandboxes != 0 || inherited.HeadTopUpMaxEvals != 0 {
		t.Errorf("expected zero optional limits when unset, got global=%d kind=%d topUp=%d",
			inherited.GlobalMaxParallelEvals, inherited.MaxParallelKindSandboxes, inherited.HeadTopUpMaxEvals)
	}
	if inherited.Model.DefaultModel != "google/gemini-2.5-pro" || len(inherited.Model.Prices) == 0 {
		t.Errorf("expected projected DefaultModel with default prices, got %+v", inherited.Model)
	}
	if !inherited.ServicePortal.GoproxyServicePortalEnabled {
		t.Errorf("expected GoproxyServicePortalEnabled=true in projected ServicePortal")
	}

	// Mutating projected slices does not alias Options.
	inherited.SandboxEgressHosts[0] = "mutated"
	inherited.GitHub.CommandUsers[0] = "mutated"
	inherited.ServicePortal.AllowedHosts[0] = "mutated"
	if controllerOptions.SandboxEgressHosts[0] != "github.com" ||
		controllerOptions.CommandUsers[0] != "alice" ||
		controllerOptions.ServicePortal.AllowedHosts[0] != "api.openai.com" {
		t.Errorf("ToClusterConfig aliased slices back to Options")
	}

	// Explicit optional wrappers override defaults and clone pointer fields.
	globalMax := 16
	kindMax := 3
	headMax := 32
	topUpMax := 12
	budget := 12.5
	controllerOptions.GlobalMaxParallelEvals = options.OptionalLimit{Value: &globalMax}
	controllerOptions.MaxParallelKindSandboxes = options.OptionalPositiveInt{Value: &kindMax}
	controllerOptions.HeadMaxSamplesPerEval = options.OptionalPositiveInt{Value: &headMax}
	controllerOptions.HeadTopUpMaxEvals = options.OptionalLimit{Value: &topUpMax}
	controllerOptions.DefaultBudgetUSD = options.OptionalBudgetUSD{Value: &budget}
	controllerOptions.ComparisonTTL = options.DisableableDuration{Value: 24 * time.Hour}

	explicit := controllerOptions.ToClusterConfig()
	if explicit.GlobalMaxParallelEvals != 16 || explicit.MaxParallelKindSandboxes != 3 ||
		explicit.HeadMaxSamplesPerEval != 32 || explicit.HeadTopUpMaxEvals != 12 ||
		explicit.ComparisonTTL != 24*time.Hour {
		t.Errorf("explicit projection mismatch: global=%d kind=%d head=%d topUp=%d ttl=%v",
			explicit.GlobalMaxParallelEvals, explicit.MaxParallelKindSandboxes,
			explicit.HeadMaxSamplesPerEval, explicit.HeadTopUpMaxEvals, explicit.ComparisonTTL)
	}
	if explicit.DefaultBudgetUSD == nil || *explicit.DefaultBudgetUSD != 12.5 || explicit.DefaultBudgetUSD == controllerOptions.DefaultBudgetUSD.Value {
		t.Errorf("expected cloned DefaultBudgetUSD=12.5, got %v", explicit.DefaultBudgetUSD)
	}
}

func TestConfigReloader_WithOptions_AtomicReloadRollbackAndDeletion(t *testing.T) {
	ctx := t.Context()

	flagSet := flag.NewFlagSet("reloader", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	var boundOptions Options
	if err := BindFlags(flagSet, &boundOptions); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	// Pin discovery-deadline via explicit CLI flag so reloads cannot override it.
	if err := flagSet.Parse([]string{"--discovery-deadline=7m"}); err != nil {
		t.Fatalf("flagSet.Parse failed: %v", err)
	}

	environment := map[string]string{
		"EVALRUNNER_POLL_PROGRESS_INTERVAL": "15s",
	}
	resolveOpts := []options.ResolveOption{
		options.WithFlagSet(flagSet),
		options.WithLookupEnv(mapEnvLookup(environment)),
	}

	initialConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			"discoveryDeadline":      "25m", // overridden by CLI flag
			"pollProgressInterval":   "30s", // overridden by env var
			"maxParallelEvals":       "10",
			"artifactDir":            t.TempDir(),
			ConfigMapKeyModelPrices:  `{"custom-model":{"inputPer1M":1.25,"outputPer1M":2.5}}`,
			ConfigMapKeyRepositories: "- name: github.com/org/repo\n  branches: [main]\n",
		},
	}

	initialConfig, err := Resolve(initialConfigMap, resolveOpts...)
	if err != nil {
		t.Fatalf("initial Resolve failed: %v", err)
	}

	runReconciler := &RunReconciler{Config: initialConfig}
	compReconciler := &ComparisonReconciler{
		GitHub:        initialConfig.GitHub,
		Model:         initialConfig.Model,
		ComparisonTTL: initialConfig.ComparisonTTL,
		AffinityMode:  initialConfig.AffinityMode,
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		RunReconciler:  runReconciler,
		CompReconciler: compReconciler,
		InitialConfig:  &initialConfig,
	})

	// 1. Update ConfigMap: change maxParallelEvals, remove modelPrices, disable artifactDir via "none".
	updatedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			"maxParallelEvals": "6",
			"artifactDir":      ConfigSentinelDisabled,
			"comparisonTTL":    "12h",
		},
	}
	if err := reloader.Reload(ctx, updatedConfigMap); err != nil {
		t.Fatalf("Reload (valid update) failed: %v", err)
	}

	runConfig := runReconciler.Config
	if runConfig.DiscoveryDeadline != 7*time.Minute {
		t.Errorf("DiscoveryDeadline = %v, want 7m (explicit CLI flag preserved)", runConfig.DiscoveryDeadline)
	}
	if runConfig.PollProgressInterval != 15*time.Second {
		t.Errorf("PollProgressInterval = %v, want 15s (env var preserved)", runConfig.PollProgressInterval)
	}
	if runConfig.MaxParallelEvals != 6 {
		t.Errorf("MaxParallelEvals = %d, want 6", runConfig.MaxParallelEvals)
	}
	if runConfig.ArtifactDir != "" {
		t.Errorf("ArtifactDir = %q, want empty after 'none' sentinel", runConfig.ArtifactDir)
	}
	if runConfig.ComparisonTTL != 12*time.Hour {
		t.Errorf("ComparisonTTL = %v, want 12h", runConfig.ComparisonTTL)
	}
	if compReconciler.ComparisonTTL != 12*time.Hour {
		t.Errorf("ComparisonReconciler.ComparisonTTL = %v, want 12h", compReconciler.ComparisonTTL)
	}
	if _, hasCustomModel := runConfig.Model.Prices["custom-model"]; hasCustomModel {
		t.Errorf("removed modelPrices key did not revert to defaults")
	}
	if len(runConfig.Repositories) != 0 {
		t.Errorf("removed repositories key did not revert to empty, got %v", runConfig.Repositories)
	}

	// 2. Malformed ConfigMap update: must return error and leave active state untouched.
	malformedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			"maxParallelEvals": "not-a-number",
			"comparisonTTL":    "24h",
		},
	}
	if err := reloader.Reload(ctx, malformedConfigMap); err == nil {
		t.Fatalf("expected error on malformed ConfigMap update, got nil")
	}
	afterMalformed := runReconciler.Config
	if afterMalformed.MaxParallelEvals != 6 || afterMalformed.ComparisonTTL != 12*time.Hour {
		t.Errorf("malformed update corrupted active config: MaxParallelEvals=%d ComparisonTTL=%v",
			afterMalformed.MaxParallelEvals, afterMalformed.ComparisonTTL)
	}

	// 3. ConfigMap deletion (nil): ConfigMap-only keys revert to defaults while CLI flag and env var stay active.
	if err := reloader.Reload(ctx, nil); err != nil {
		t.Fatalf("Reload (ConfigMap deletion) failed: %v", err)
	}
	afterDelete := runReconciler.Config
	if afterDelete.MaxParallelEvals != DefaultMaxParallelEvals {
		t.Errorf("after deletion MaxParallelEvals = %d, want default %d", afterDelete.MaxParallelEvals, DefaultMaxParallelEvals)
	}
	if afterDelete.ComparisonTTL != 0 {
		t.Errorf("after deletion ComparisonTTL = %v, want default 0", afterDelete.ComparisonTTL)
	}
	if afterDelete.DiscoveryDeadline != 7*time.Minute {
		t.Errorf("after deletion DiscoveryDeadline = %v, want 7m (CLI flag preserved)", afterDelete.DiscoveryDeadline)
	}
	if afterDelete.PollProgressInterval != 15*time.Second {
		t.Errorf("after deletion PollProgressInterval = %v, want 15s (env var preserved)", afterDelete.PollProgressInterval)
	}
}

func TestResolveAndReload_ModelCacheOptions(t *testing.T) {
	ctx := t.Context()

	defaults, err := Resolve(nil)
	if err != nil {
		t.Fatalf("Resolve(nil) failed: %v", err)
	}
	if defaults.ModelCacheMode != modelcache.ModeOff {
		t.Fatalf("default ModelCacheMode = %q, want %q", defaults.ModelCacheMode, modelcache.ModeOff)
	}
	if defaults.ServicePortal.ModelCacheBackendURL != "" {
		t.Fatalf("default ServicePortal.ModelCacheBackendURL = %q, want empty", defaults.ServicePortal.ModelCacheBackendURL)
	}

	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			"modelCacheMode":                    "record",
			"servicePortalModelCacheBackendURL": "http://model-cache.eval-runner.svc:8090",
		},
	}
	resolved, err := Resolve(cm)
	if err != nil {
		t.Fatalf("Resolve(record) failed: %v", err)
	}
	if resolved.ModelCacheMode != modelcache.ModeRecord {
		t.Errorf("ModelCacheMode = %q, want %q", resolved.ModelCacheMode, modelcache.ModeRecord)
	}
	if resolved.ServicePortal.ModelCacheBackendURL != "http://model-cache.eval-runner.svc:8090" {
		t.Errorf("ModelCacheBackendURL = %q, want http://model-cache.eval-runner.svc:8090", resolved.ServicePortal.ModelCacheBackendURL)
	}

	if _, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"modelCacheMode": "bogus"},
	}); err == nil {
		t.Fatalf("expected error for invalid modelCacheMode")
	}

	sessionMessageReconciler := &SessionMessageReconciler{ModelCacheMode: modelcache.ModeOff}
	httpHandler := modelcache.NewHTTPHandler(modelcache.HTTPOptions{Mode: modelcache.ModeOff})
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:                   logr.Discard(),
		SessionMessageReconciler: sessionMessageReconciler,
		ModelCacheHTTPHandler:    httpHandler,
		InitialConfig:            &defaults,
	})

	if err := reloader.Reload(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"modelCacheMode": "replay"},
	}); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if sessionMessageReconciler.modelCacheMode() != modelcache.ModeReplay {
		t.Errorf("SessionMessageReconciler mode = %q, want replay", sessionMessageReconciler.modelCacheMode())
	}
	if httpHandler.Mode() != modelcache.ModeReplay {
		t.Errorf("HTTPHandler mode = %q, want replay", httpHandler.Mode())
	}
}

func TestResolve_ImageRegistry(t *testing.T) {
	resolved, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"imageRegistry": " us-central1-docker.pkg.dev/my-proj/eval-images/ "},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if resolved.ImageRegistry != "us-central1-docker.pkg.dev/my-proj/eval-images" {
		t.Errorf("ImageRegistry = %q, want trimmed value", resolved.ImageRegistry)
	}

	disabled, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"imageRegistry": "none"},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(none) failed: %v", err)
	}
	if disabled.ImageRegistry != "" {
		t.Errorf("ImageRegistry = %q, want empty for sentinel", disabled.ImageRegistry)
	}

	for _, bad := range []string{
		"https://registry.example.com",
		"registry.example.com/bad path",
		`registry.example.com/"quoted"`,
		`registry.example.com/back\slash`,
		"registry.example.com/ctrl\x00char",
	} {
		if _, err := Resolve(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{"imageRegistry": bad},
		}, options.WithoutEnv()); err == nil {
			t.Errorf("expected error for invalid imageRegistry %q", bad)
		}
	}
}

func TestResolve_SessionServerURL(t *testing.T) {
	resolved, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"sessionServerURL": " http://eval-runner-sessionserver.eval-runner.svc/ "},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(ConfigMap) failed: %v", err)
	}
	if resolved.SessionServerURL != "http://eval-runner-sessionserver.eval-runner.svc" {
		t.Errorf("SessionServerURL = %q, want trimmed URL", resolved.SessionServerURL)
	}

	disabled, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"sessionServerURL": "none"},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(none) failed: %v", err)
	}
	if disabled.SessionServerURL != "" {
		t.Errorf("SessionServerURL = %q, want empty for none sentinel", disabled.SessionServerURL)
	}

	for _, invalidURL := range []string{
		"eval-runner-sessionserver:80",
		"http://",
		"https://",
		"ftp://eval-runner-sessionserver",
	} {
		if _, err := Resolve(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{"sessionServerURL": invalidURL},
		}, options.WithoutEnv()); err == nil {
			t.Errorf("expected error for invalid sessionServerURL %q", invalidURL)
		}
	}
}

func TestResolveWithDefaults_SessionServerURL(t *testing.T) {
	defaultURL := DefaultInClusterSessionServerURL("")
	if defaultURL != "http://eval-runner-sessionserver.eval-runner.svc" {
		t.Fatalf("DefaultInClusterSessionServerURL(\"\") = %q, want http://eval-runner-sessionserver.eval-runner.svc", defaultURL)
	}
	if customNamespaceURL := DefaultInClusterSessionServerURL("staging"); customNamespaceURL != "http://eval-runner-sessionserver.staging.svc" {
		t.Fatalf("DefaultInClusterSessionServerURL(\"staging\") = %q, want http://eval-runner-sessionserver.staging.svc", customNamespaceURL)
	}

	defaults := map[string]string{"sessionServerURL": defaultURL}
	flagSet := flag.NewFlagSet("test", flag.ContinueOnError)
	var flagOptions Options
	if err := BindFlags(flagSet, &flagOptions); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	if err := flagSet.Parse([]string{"--session-server-url=none"}); err != nil {
		t.Fatalf("flagSet.Parse failed: %v", err)
	}

	testCases := []struct {
		name           string
		configMapValue string
		resolveOptions []options.ResolveOption
		want           string
	}{
		{name: "nil ConfigMap", resolveOptions: []options.ResolveOption{options.WithoutEnv()}, want: defaultURL},
		{name: "blank ConfigMap value", configMapValue: "   ", resolveOptions: []options.ResolveOption{options.WithoutEnv()}, want: defaultURL},
		{name: "ConfigMap none", configMapValue: "none", resolveOptions: []options.ResolveOption{options.WithoutEnv()}, want: ""},
		{name: "ConfigMap custom URL", configMapValue: "https://sessions.internal:8443/", resolveOptions: []options.ResolveOption{options.WithoutEnv()}, want: "https://sessions.internal:8443"},
		{
			name: "environment none",
			resolveOptions: []options.ResolveOption{options.WithLookupEnv(func(key string) (string, bool) {
				return "none", key == "EVALRUNNER_SESSION_SERVER_URL"
			})},
			want: "",
		},
		{name: "flag none overrides ConfigMap", configMapValue: "https://sessions.internal:8443", resolveOptions: []options.ResolveOption{options.WithoutEnv(), options.WithFlagSet(flagSet)}, want: ""},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			var configMap *corev1.ConfigMap
			if testCase.configMapValue != "" {
				configMap = &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
					Data:       map[string]string{"sessionServerURL": testCase.configMapValue},
				}
			}
			resolved, err := ResolveWithDefaults(configMap, defaults, testCase.resolveOptions...)
			if err != nil {
				t.Fatalf("ResolveWithDefaults failed: %v", err)
			}
			if resolved.SessionServerURL != testCase.want {
				t.Errorf("SessionServerURL = %q, want %q", resolved.SessionServerURL, testCase.want)
			}
		})
	}
}

func TestResolve_RunServerURL(t *testing.T) {
	defaultResolved, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(nil) failed: %v", err)
	}
	if defaultResolved.RunServerURL != "" {
		t.Errorf("default RunServerURL = %q, want empty", defaultResolved.RunServerURL)
	}

	resolved, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"runServerURL": " http://eval-runner-sessionserver.eval-runner.svc/ "},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(valid runServerURL) failed: %v", err)
	}
	if resolved.RunServerURL != "http://eval-runner-sessionserver.eval-runner.svc" {
		t.Errorf("RunServerURL = %q, want http://eval-runner-sessionserver.eval-runner.svc", resolved.RunServerURL)
	}

	disabled, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{"runServerURL": "none"},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(none) failed: %v", err)
	}
	if disabled.RunServerURL != "" {
		t.Errorf("RunServerURL = %q, want empty for none sentinel", disabled.RunServerURL)
	}

	for _, invalidURL := range []string{
		"eval-runner-sessionserver:80",
		"http://",
		"https://",
		"ftp://eval-runner-sessionserver",
	} {
		if _, err := Resolve(&corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data:       map[string]string{"runServerURL": invalidURL},
		}, options.WithoutEnv()); err == nil {
			t.Errorf("expected error for invalid runServerURL %q", invalidURL)
		}
	}
}

func TestResolve_SandboxRuntimeClassNames(t *testing.T) {
	defaultResolved, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(nil) failed: %v", err)
	}
	if defaultResolved.SandboxRuntimeClassName != "" || defaultResolved.DindSandboxRuntimeClassName != "" {
		t.Errorf("defaults = (%q, %q), want both empty", defaultResolved.SandboxRuntimeClassName, defaultResolved.DindSandboxRuntimeClassName)
	}

	resolved, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			"sandboxRuntimeClassName":     " gvisor.gke.io ",
			"dindSandboxRuntimeClassName": " kata-qemu ",
		},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(valid) failed: %v", err)
	}
	if resolved.SandboxRuntimeClassName != "gvisor.gke.io" || resolved.DindSandboxRuntimeClassName != "kata-qemu" {
		t.Errorf("resolved = (%q, %q), want (gvisor.gke.io, kata-qemu)", resolved.SandboxRuntimeClassName, resolved.DindSandboxRuntimeClassName)
	}

	disabled, err := Resolve(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			"sandboxRuntimeClassName":     "none",
			"dindSandboxRuntimeClassName": "NONE",
		},
	}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(none) failed: %v", err)
	}
	if disabled.SandboxRuntimeClassName != "" || disabled.DindSandboxRuntimeClassName != "" {
		t.Errorf("disabled = (%q, %q), want both empty", disabled.SandboxRuntimeClassName, disabled.DindSandboxRuntimeClassName)
	}

	for _, key := range []string{"sandboxRuntimeClassName", "dindSandboxRuntimeClassName"} {
		for _, invalid := range []string{"Gvisor", "kata_qemu", "-leading", "bad/name"} {
			if _, err := Resolve(&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
				Data:       map[string]string{key: invalid},
			}, options.WithoutEnv()); err == nil {
				t.Errorf("expected error for invalid %s %q", key, invalid)
			}
		}
	}
}

func TestRunReconcilerSandboxRuntimeClassNames(t *testing.T) {
	reconciler := &RunReconciler{
		InstanceID:       "controller-1",
		SandboxNamespace: "eval-runner-sandbox",
		Config: ClusterConfig{
			SandboxRuntimeClassName:     "gvisor",
			DindSandboxRuntimeClassName: "kata-qemu",
		},
	}
	run := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "run-rc", Namespace: "eval-runner"}}
	assertRuntimeClass := func(label string, got *string, want string) {
		t.Helper()
		if got == nil {
			t.Errorf("%s RuntimeClassName = nil, want %q", label, want)
			return
		}
		if *got != want {
			t.Errorf("%s RuntimeClassName = %q, want %q", label, *got, want)
		}
	}

	standardEval := v1alpha1.ManifestEval{ID: "std", Image: "img:v1", Command: []string{"true"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}}
	dindEval := v1alpha1.ManifestEval{ID: "dind", Image: "img:v1", Command: []string{"true"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}, {Type: v1alpha1.ResourceTypeDocker}}}
	assertRuntimeClass("standard eval", reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: "std"}, &standardEval, "sb-std", "tok").Spec.PodTemplate.Spec.RuntimeClassName, "gvisor")
	assertRuntimeClass("dind eval", reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: "dind"}, &dindEval, "sb-dind", "tok").Spec.PodTemplate.Spec.RuntimeClassName, "kata-qemu")

	standardEvalSet := v1alpha1.ManifestEvalSet{Name: "std-set", Image: "img:v1", Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}}}
	kindEvalSet := v1alpha1.ManifestEvalSet{Name: "kind-set", Image: "img:v1", Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeKindCluster}}}
	assertRuntimeClass("standard evalSet", reconciler.buildTaskSetSandbox(run, nil, standardEvalSet, "0", "sb-es-std", "tok", nil).Spec.PodTemplate.Spec.RuntimeClassName, "gvisor")
	assertRuntimeClass("kind evalSet", reconciler.buildTaskSetSandbox(run, nil, kindEvalSet, "0", "sb-es-kind", "tok", nil).Spec.PodTemplate.Spec.RuntimeClassName, "kata-qemu")

	standardPrebuild := v1alpha1.ManifestPrebuild{Image: "img:v1", Command: []string{"true"}}
	dindPrebuild := v1alpha1.ManifestPrebuild{Image: "img:v1", Command: []string{"true"}, Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeDocker}}}
	assertRuntimeClass("standard prebuild", reconciler.buildPrebuildSandbox(run, "std-pb", standardPrebuild, "sb-pb-std", "tok", "", nil, "").Spec.PodTemplate.Spec.RuntimeClassName, "gvisor")
	assertRuntimeClass("dind prebuild", reconciler.buildPrebuildSandbox(run, "dind-pb", dindPrebuild, "sb-pb-dind", "tok", "", nil, "").Spec.PodTemplate.Spec.RuntimeClassName, "kata-qemu")
}
