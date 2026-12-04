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
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/internal/fakes"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/forge/store"
	"github.com/gke-labs/eval-runner/pkg/forge/syncer"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/options"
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

func TestResolveConfig_Precedence(t *testing.T) {
	builtInDefaults := DefaultClusterConfig()

	// 1. All defaults: nil ConfigMap, no explicit flags
	t.Run("nil ConfigMap uses defaults", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(cfg, builtInDefaults) {
			t.Errorf("expected %+v, got %+v", builtInDefaults, cfg)
		}
	})

	// 2. Empty ConfigMap uses defaults
	t.Run("empty ConfigMap uses defaults", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data:       map[string]string{},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(cfg, builtInDefaults) {
			t.Errorf("expected %+v, got %+v", builtInDefaults, cfg)
		}
	})

	// 3. ConfigMap overrides built-in defaults when flags are not set
	t.Run("ConfigMap overrides built-in defaults", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				"artifactBucket":    "gs://cluster-bucket",
				"discoveryDeadline": "25m",
				"executionDeadline": "45m",
				"maxParallelTasks":  "8",
				"modelSecret":       "cluster-secret",
				"taskGracePeriod":   "1m",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ArtifactBucket != "cluster-bucket" && cfg.ArtifactBucket != "gs://cluster-bucket" {
			// normalized or as-is: trimmed "gs://cluster-bucket" is stored
			if cfg.ArtifactBucket != "gs://cluster-bucket" {
				t.Errorf("expected ArtifactBucket gs://cluster-bucket, got %q", cfg.ArtifactBucket)
			}
		}
		if cfg.DiscoveryDeadline != 25*time.Minute {
			t.Errorf("expected DiscoveryDeadline 25m, got %v", cfg.DiscoveryDeadline)
		}
		if cfg.ExecutionDeadline != 45*time.Minute {
			t.Errorf("expected ExecutionDeadline 45m, got %v", cfg.ExecutionDeadline)
		}
		if cfg.MaxParallelTasks != 8 {
			t.Errorf("expected MaxParallelTasks 8, got %d", cfg.MaxParallelTasks)
		}
		if cfg.TaskGracePeriod != time.Minute {
			t.Errorf("expected TaskGracePeriod 1m, got %v", cfg.TaskGracePeriod)
		}
	})

	// 4. Explicit flag set to its default value overrides ConfigMap
	t.Run("explicit flag set to default value overrides ConfigMap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				"maxParallelTasks":  "8",
				"discoveryDeadline": "25m",
			},
		}
		// Explicitly pass flags with values identical to built-in defaults:
		cfg, err := resolveWithFlags(t, cm,
			fmt.Sprintf("--max-parallel-tasks=%d", DefaultMaxParallelTasks),
			fmt.Sprintf("--discovery-deadline=%s", DefaultDiscoveryDeadline),
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.MaxParallelTasks != DefaultMaxParallelTasks {
			t.Errorf("expected MaxParallelTasks %d from explicit flag, got %d", DefaultMaxParallelTasks, cfg.MaxParallelTasks)
		}
		if cfg.DiscoveryDeadline != DefaultDiscoveryDeadline {
			t.Errorf("expected DiscoveryDeadline %v from explicit flag, got %v", DefaultDiscoveryDeadline, cfg.DiscoveryDeadline)
		}
	})

	// 5. Explicit flags override ConfigMap
	t.Run("explicit flags override ConfigMap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				"artifactBucket":    "gs://cluster-bucket",
				"discoveryDeadline": "25m",
				"executionDeadline": "45m",
				"maxParallelTasks":  "8",
				"taskGracePeriod":   "1m",
			},
		}
		cfg, err := resolveWithFlags(t, cm,
			"--artifact-bucket=gs://flag-bucket",
			"--discovery-deadline=5m",
			"--execution-deadline=15m",
			"--max-parallel-tasks=2",
			"--task-grace-period=10s",
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ArtifactBucket != "gs://flag-bucket" {
			t.Errorf("expected ArtifactBucket gs://flag-bucket, got %q", cfg.ArtifactBucket)
		}
		if cfg.DiscoveryDeadline != 5*time.Minute {
			t.Errorf("expected DiscoveryDeadline 5m, got %v", cfg.DiscoveryDeadline)
		}
		if cfg.ExecutionDeadline != 15*time.Minute {
			t.Errorf("expected ExecutionDeadline 15m, got %v", cfg.ExecutionDeadline)
		}
		if cfg.MaxParallelTasks != 2 {
			t.Errorf("expected MaxParallelTasks 2, got %d", cfg.MaxParallelTasks)
		}
		if cfg.TaskGracePeriod != 10*time.Second {
			t.Errorf("expected TaskGracePeriod 10s, got %v", cfg.TaskGracePeriod)
		}
	})

	// 6. Explicitly empty flag overrides ConfigMap
	t.Run("explicitly empty flag overrides ConfigMap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				"artifactBucket": "gs://cluster-bucket",
			},
		}
		cfg, err := resolveWithFlags(t, cm, "--artifact-bucket=")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ArtifactBucket != "" {
			t.Errorf("expected empty ArtifactBucket from explicit flag, got %q", cfg.ArtifactBucket)
		}
	})

	// 7. Partial mixing: flag overrides one, ConfigMap sets another, third uses default
	t.Run("partial mixing of flags, ConfigMap, and defaults", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				"artifactBucket":   "gs://cm-bucket",
				"maxParallelTasks": "12",
			},
		}
		cfg, err := resolveWithFlags(t, cm, "--discovery-deadline=7m")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		// From flag:
		if cfg.DiscoveryDeadline != 7*time.Minute {
			t.Errorf("expected DiscoveryDeadline from flag 7m, got %v", cfg.DiscoveryDeadline)
		}
		// From ConfigMap:
		if cfg.ArtifactBucket != "gs://cm-bucket" {
			t.Errorf("expected ArtifactBucket from ConfigMap gs://cm-bucket, got %q", cfg.ArtifactBucket)
		}
		if cfg.MaxParallelTasks != 12 {
			t.Errorf("expected MaxParallelTasks from ConfigMap 12, got %d", cfg.MaxParallelTasks)
		}
		// From defaults:
		if cfg.ExecutionDeadline != DefaultExecutionDeadline {
			t.Errorf("expected ExecutionDeadline default %v, got %v", DefaultExecutionDeadline, cfg.ExecutionDeadline)
		}
		if cfg.TaskGracePeriod != DefaultTaskGracePeriod {
			t.Errorf("expected TaskGracePeriod default %v, got %v", DefaultTaskGracePeriod, cfg.TaskGracePeriod)
		}
	})
}

func TestResolveConfig_MalformedValue(t *testing.T) {
	testCases := []struct {
		name        string
		key         string
		value       string
		errContains string
	}{
		{
			name:        "invalid discoveryDeadline duration format",
			key:         "discoveryDeadline",
			value:       "not-a-duration",
			errContains: "discoveryDeadline",
		},
		{
			name:        "negative discoveryDeadline",
			key:         "discoveryDeadline",
			value:       "-5m",
			errContains: "duration must be positive",
		},
		{
			name:        "zero discoveryDeadline",
			key:         "discoveryDeadline",
			value:       "0s",
			errContains: "duration must be positive",
		},
		{
			name:        "invalid executionDeadline duration format",
			key:         "executionDeadline",
			value:       "bad-time",
			errContains: "executionDeadline",
		},
		{
			name:        "negative executionDeadline",
			key:         "executionDeadline",
			value:       "-10s",
			errContains: "duration must be positive",
		},
		{
			name:        "invalid maxParallelTasks non-numeric",
			key:         "maxParallelTasks",
			value:       "four",
			errContains: "maxParallelTasks",
		},
		{
			name:        "zero maxParallelTasks",
			key:         "maxParallelTasks",
			value:       "0",
			errContains: "must be positive",
		},
		{
			name:        "negative maxParallelTasks",
			key:         "maxParallelTasks",
			value:       "-3",
			errContains: "must be positive",
		},
		{
			name:        "invalid pollProgressInterval duration format",
			key:         "pollProgressInterval",
			value:       "not-a-duration",
			errContains: "pollProgressInterval",
		},
		{
			name:        "sub-second pollProgressInterval",
			key:         "pollProgressInterval",
			value:       "500ms",
			errContains: "must be at least 1s",
		},
		{
			name:        "zero pollProgressInterval",
			key:         "pollProgressInterval",
			value:       "0s",
			errContains: "must be at least 1s",
		},
		{
			name:        "negative pollProgressInterval",
			key:         "pollProgressInterval",
			value:       "-5s",
			errContains: "must be at least 1s",
		},
		{
			name:        "invalid artifactBucket with subpath",
			key:         "artifactBucket",
			value:       "gs://bucket/with/subpath",
			errContains: "invalid artifactBucket",
		},
		{
			name:        "invalid artifactBucket with invalid chars",
			key:         "artifactBucket",
			value:       "bucket..invalid",
			errContains: "invalid artifactBucket",
		},
		{
			name:        "invalid artifactBucket with whitespace in name",
			key:         "artifactBucket",
			value:       "bucket with space",
			errContains: "invalid artifactBucket",
		},
		{
			name:        "invalid taskGracePeriod duration format",
			key:         "taskGracePeriod",
			value:       "xyz",
			errContains: "taskGracePeriod",
		},
		{
			name:        "zero taskGracePeriod",
			key:         "taskGracePeriod",
			value:       "0s",
			errContains: "duration must be positive",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
				Data: map[string]string{
					tc.key: tc.value,
				},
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

func TestBindFlags_FlagSetResolution(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyGitHubAppSecret:   "cm-app-secret",
			ConfigMapKeyDiscoveryDeadline: "22m",
		},
	}

	cfg, err := resolveWithFlags(t, cm,
		"--artifact-bucket=gs://custom",
		"--max-parallel-tasks=10",
		"--sandboxd-image=my-sandboxd:tag",
		"--github-token-secret=my-gh-secret",
		"--ui-base-url=https://eval.example.com",
		"--strict-config",
		"--artifact-max-upload-bytes=5242880",
		"--inconclusive-policy=failure",
		"--comparison-ttl=24h",
		"--poll-progress-interval=2s",
		"--sandbox-egress-hosts=github.com,*.googleapis.com",
		"--gcp-project-parent-folder-id=123456789012",
		"--gcp-project-billing-account-id=012345-6789AB-CDEF01",
		"--gcp-project-pool=proj-a,proj-b",
		"--gcp-project-task-roles=roles/viewer,roles/storage.admin",
		"--service-portal-controller-address=127.0.0.1:8443",
		"--service-portal-controller-ca-file=/etc/portal/ca.crt",
		"--service-portal-token-file=/etc/portal/token",
	)
	if err != nil {
		t.Fatalf("resolveWithFlags failed: %v", err)
	}
	if cfg.ArtifactBucket != "gs://custom" {
		t.Errorf("ArtifactBucket = %q, want gs://custom", cfg.ArtifactBucket)
	}
	if cfg.MaxParallelTasks != 10 {
		t.Errorf("MaxParallelTasks = %d, want 10", cfg.MaxParallelTasks)
	}
	if cfg.SandboxdImage != "my-sandboxd:tag" {
		t.Errorf("SandboxdImage = %q, want my-sandboxd:tag", cfg.SandboxdImage)
	}
	if cfg.GitHub.TokenSecret != "my-gh-secret" {
		t.Errorf("GitHub.TokenSecret = %q, want my-gh-secret", cfg.GitHub.TokenSecret)
	}
	if cfg.GitHub.UIBaseURL != "https://eval.example.com" {
		t.Errorf("GitHub.UIBaseURL = %q, want https://eval.example.com", cfg.GitHub.UIBaseURL)
	}
	if cfg.ArtifactMaxUploadBytes != 5242880 {
		t.Errorf("ArtifactMaxUploadBytes = %d, want 5242880", cfg.ArtifactMaxUploadBytes)
	}
	if cfg.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
		t.Errorf("GitHub.InconclusivePolicy = %q, want failure", cfg.GitHub.InconclusivePolicy)
	}
	if cfg.ComparisonTTL != 24*time.Hour {
		t.Errorf("ComparisonTTL = %v, want 24h", cfg.ComparisonTTL)
	}
	if cfg.PollProgressInterval != 2*time.Second {
		t.Errorf("PollProgressInterval = %v, want 2s", cfg.PollProgressInterval)
	}
	if !reflect.DeepEqual(cfg.SandboxEgressHosts, []string{"github.com", "*.googleapis.com"}) {
		t.Errorf("SandboxEgressHosts = %v, want [github.com *.googleapis.com]", cfg.SandboxEgressHosts)
	}
	if cfg.GCPProjectParentFolderID != "123456789012" {
		t.Errorf("GCPProjectParentFolderID = %q, want 123456789012", cfg.GCPProjectParentFolderID)
	}
	if cfg.GCPProjectBillingAccountID != "012345-6789AB-CDEF01" {
		t.Errorf("GCPProjectBillingAccountID = %q, want 012345-6789AB-CDEF01", cfg.GCPProjectBillingAccountID)
	}
	if !reflect.DeepEqual(cfg.GCPProjectPool, []string{"proj-a", "proj-b"}) {
		t.Errorf("GCPProjectPool = %v, want [proj-a proj-b]", cfg.GCPProjectPool)
	}
	if !reflect.DeepEqual(cfg.GCPProjectTaskRoles, []string{"roles/viewer", "roles/storage.admin"}) {
		t.Errorf("GCPProjectTaskRoles = %v, want [roles/viewer roles/storage.admin]", cfg.GCPProjectTaskRoles)
	}
	if cfg.ServicePortal.ControllerAddress != "127.0.0.1:8443" {
		t.Errorf("ServicePortal.ControllerAddress = %q, want 127.0.0.1:8443", cfg.ServicePortal.ControllerAddress)
	}
	// Unset flags inherit ConfigMap values rather than overwriting with defaults.
	if cfg.GitHub.AppSecret != "cm-app-secret" {
		t.Errorf("GitHub.AppSecret = %q, want cm-app-secret", cfg.GitHub.AppSecret)
	}
	if cfg.DiscoveryDeadline != 22*time.Minute {
		t.Errorf("DiscoveryDeadline = %v, want 22m", cfg.DiscoveryDeadline)
	}
}

func TestResolveConfig_UIBaseURL(t *testing.T) {
	// 1. Built-in default
	defCfg := DefaultClusterConfig()
	if defCfg.GitHub.UIBaseURL != "" {
		t.Errorf("expected default UIBaseURL empty, got %q", defCfg.GitHub.UIBaseURL)
	}

	// 2. ConfigMap override with trailing slash normalization
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyUIBaseURL: "https://eval.example.com/",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.GitHub.UIBaseURL != "https://eval.example.com" {
		t.Errorf("expected UIBaseURL %q, got %q", "https://eval.example.com", cfg.GitHub.UIBaseURL)
	}

	// 3. Flag override takes precedence
	cfgWithFlag, err := resolveWithFlags(t, cm, "--ui-base-url=https://override.example.com")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgWithFlag.GitHub.UIBaseURL != "https://override.example.com" {
		t.Errorf("expected UIBaseURL %q, got %q", "https://override.example.com", cfgWithFlag.GitHub.UIBaseURL)
	}

	// 4. Invalid protocol returns error
	invalidCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyUIBaseURL: "ftp://eval.example.com",
		},
	}
	_, err = Resolve(invalidCM, options.WithoutEnv())
	if err == nil {
		t.Fatalf("expected error for non-http(s) UIBaseURL, got nil")
	}
}

func TestResolveConfig_InconclusivePolicy(t *testing.T) {
	// 1. Built-in default is "neutral"
	defCfg := DefaultClusterConfig()
	if defCfg.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyNeutral {
		t.Errorf("expected default InconclusivePolicy %q, got %q", configkeys.InconclusivePolicyNeutral, defCfg.GitHub.InconclusivePolicy)
	}

	// 2. ConfigMap override with "failure"
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyInconclusivePolicy: "failure",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
		t.Errorf("expected InconclusivePolicy %q, got %q", configkeys.InconclusivePolicyFailure, cfg.GitHub.InconclusivePolicy)
	}

	// 3. Case insensitivity ("FAILURE")
	cmUpper := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyInconclusivePolicy: "FAILURE",
		},
	}
	cfgUpper, err := Resolve(cmUpper, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgUpper.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
		t.Errorf("expected InconclusivePolicy %q, got %q", configkeys.InconclusivePolicyFailure, cfgUpper.GitHub.InconclusivePolicy)
	}

	// 4. Explicit flag override takes precedence over ConfigMap
	cfgWithFlag, err := resolveWithFlags(t, cm, "--inconclusive-policy=neutral")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgWithFlag.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyNeutral {
		t.Errorf("expected InconclusivePolicy %q, got %q", configkeys.InconclusivePolicyNeutral, cfgWithFlag.GitHub.InconclusivePolicy)
	}

	// 5. Empty or whitespace value in ConfigMap retains default
	cmEmpty := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyInconclusivePolicy: "   ",
		},
	}
	cfgEmpty, err := Resolve(cmEmpty, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgEmpty.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyNeutral {
		t.Errorf("expected default InconclusivePolicy %q for whitespace, got %q", configkeys.InconclusivePolicyNeutral, cfgEmpty.GitHub.InconclusivePolicy)
	}

	// 6. Unknown value in ConfigMap rejected with clear error
	cmInvalid := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyInconclusivePolicy: "unknown",
		},
	}
	_, err = Resolve(cmInvalid, options.WithoutEnv())
	if err == nil {
		t.Fatalf("expected error for unknown inconclusivePolicy in ConfigMap, got nil")
	}
	expectedSubstr := "invalid inconclusivePolicy \"unknown\": must be \"neutral\" or \"failure\""
	if !strings.Contains(err.Error(), expectedSubstr) {
		t.Errorf("expected error containing %q, got %q", expectedSubstr, err.Error())
	}

	// 7. Unknown value in explicit flag rejected with clear error
	_, err = resolveWithFlags(t, nil, "--inconclusive-policy=invalid")
	if err == nil {
		t.Fatalf("expected error for unknown inconclusivePolicy flag, got nil")
	}
	expectedFlagSubstr := "invalid inconclusivePolicy \"invalid\": must be \"neutral\" or \"failure\""
	if !strings.Contains(err.Error(), expectedFlagSubstr) {
		t.Errorf("expected error containing %q, got %q", expectedFlagSubstr, err.Error())
	}
}

func TestResolveConfig_GCPWorkloadIdentityProvider(t *testing.T) {
	// 1. Built-in default is empty
	defCfg := DefaultClusterConfig()
	if defCfg.GCPWorkloadIdentityProvider != "" {
		t.Errorf("expected default GCPWorkloadIdentityProvider empty, got %q", defCfg.GCPWorkloadIdentityProvider)
	}

	const provider = "//iam.googleapis.com/projects/123456789/locations/global/workloadIdentityPools/my-pool/providers/my-provider"

	// 2. ConfigMap override (trimmed)
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyGCPWorkloadIdentityProvider: "  " + provider + "  ",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.GCPWorkloadIdentityProvider != provider {
		t.Errorf("expected GCPWorkloadIdentityProvider %q, got %q", provider, cfg.GCPWorkloadIdentityProvider)
	}
}

func TestResolveConfig_GitHubAppSecret(t *testing.T) {
	// 1. Built-in default
	defCfg := DefaultClusterConfig()
	if defCfg.GitHub.AppSecret != "" {
		t.Errorf("expected default GitHubAppSecret empty, got %q", defCfg.GitHub.AppSecret)
	}

	// 2. ConfigMap override
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyGitHubAppSecret: "custom-app-secret",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.GitHub.AppSecret != "custom-app-secret" {
		t.Errorf("expected GitHubAppSecret %q, got %q", "custom-app-secret", cfg.GitHub.AppSecret)
	}

	// 3. Explicit flag override takes precedence
	cfgWithFlag, err := resolveWithFlags(t, cm, "--github-app-secret=flag-app-secret")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgWithFlag.GitHub.AppSecret != "flag-app-secret" {
		t.Errorf("expected GitHubAppSecret %q, got %q", "flag-app-secret", cfgWithFlag.GitHub.AppSecret)
	}
}

func TestResolveConfig_GitHubTokenSecret(t *testing.T) {
	// 1. Built-in default
	defCfg := DefaultClusterConfig()
	if defCfg.GitHub.TokenSecret != DefaultGitHubTokenSecret {
		t.Errorf("expected default GitHubTokenSecret %q, got %q", DefaultGitHubTokenSecret, defCfg.GitHub.TokenSecret)
	}

	// 2. ConfigMap override
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyGitHubTokenSecret: "custom-token-secret",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.GitHub.TokenSecret != "custom-token-secret" {
		t.Errorf("expected GitHubTokenSecret %q, got %q", "custom-token-secret", cfg.GitHub.TokenSecret)
	}

	// 3. Explicit flag override takes precedence over ConfigMap
	cfgWithFlag, err := resolveWithFlags(t, cm, "--github-token-secret=flag-token-secret")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgWithFlag.GitHub.TokenSecret != "flag-token-secret" {
		t.Errorf("expected GitHubTokenSecret %q, got %q", "flag-token-secret", cfgWithFlag.GitHub.TokenSecret)
	}

	// 4. Invalid secret name in ConfigMap returns error
	invalidCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			ConfigMapKeyGitHubTokenSecret: "INVALID_SECRET_NAME!",
		},
	}
	_, err = Resolve(invalidCM, options.WithoutEnv())
	if err == nil {
		t.Fatalf("expected error for invalid secret name, got nil")
	}
}

func TestResolveConfig_SandboxdImage(t *testing.T) {
	// Default
	defCfg := DefaultClusterConfig()
	if defCfg.SandboxdImage != discovery.SandboxdImage {
		t.Errorf("expected default SandboxdImage %q, got %q", discovery.SandboxdImage, defCfg.SandboxdImage)
	}

	// ConfigMap override
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeySandboxdImage: "gcr.io/test/sandboxd:cm-tag",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if cfg.SandboxdImage != "gcr.io/test/sandboxd:cm-tag" {
		t.Errorf("expected SandboxdImage gcr.io/test/sandboxd:cm-tag, got %q", cfg.SandboxdImage)
	}

	// Flag override takes precedence
	cfgOverride, err := resolveWithFlags(t, cm, "--sandboxd-image=gcr.io/test/sandboxd:flag-tag")
	if err != nil {
		t.Fatalf("resolveWithFlags failed: %v", err)
	}
	if cfgOverride.SandboxdImage != "gcr.io/test/sandboxd:flag-tag" {
		t.Errorf("expected SandboxdImage gcr.io/test/sandboxd:flag-tag, got %q", cfgOverride.SandboxdImage)
	}

	// ConfigMap with "none" is rejected with clear error
	cmNone := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeySandboxdImage: "none",
		},
	}
	_, err = Resolve(cmNone, options.WithoutEnv())
	if err == nil {
		t.Fatal("expected error for sandboxdImage: none, got nil")
	}
	if !strings.Contains(err.Error(), "sandboxdImage cannot be disabled") {
		t.Errorf("expected error message to mention sandboxdImage cannot be disabled, got %v", err)
	}

	// Case-insensitive "NONE" also rejected
	cmNoneUpper := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeySandboxdImage: "NONE",
		},
	}
	_, err = Resolve(cmNoneUpper, options.WithoutEnv())
	if err == nil {
		t.Fatal("expected error for sandboxdImage: NONE, got nil")
	}
	if !strings.Contains(err.Error(), "sandboxdImage cannot be disabled") {
		t.Errorf("expected error message to mention sandboxdImage cannot be disabled, got %v", err)
	}

	// Explicit flag with "none" is rejected with clear error
	_, err = resolveWithFlags(t, nil, "--sandboxd-image=none")
	if err == nil {
		t.Fatal("expected error for --sandboxd-image=none, got nil")
	}
	if !strings.Contains(err.Error(), "sandboxdImage cannot be disabled") {
		t.Errorf("expected error message to mention sandboxdImage cannot be disabled, got %v", err)
	}
}

func TestResolveConfig_ArtifactDir(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyArtifactDir: "/tmp/artifacts",
		},
	}

	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if cfg.ArtifactDir != "/tmp/artifacts" {
		t.Errorf("expected ArtifactDir /tmp/artifacts, got %q", cfg.ArtifactDir)
	}

	// Flag override takes precedence
	cfgOverride, err := resolveWithFlags(t, cm, "--artifact-dir=/custom/dir")
	if err != nil {
		t.Fatalf("resolveWithFlags failed: %v", err)
	}
	if cfgOverride.ArtifactDir != "/custom/dir" {
		t.Errorf("expected ArtifactDir /custom/dir, got %q", cfgOverride.ArtifactDir)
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
			ConfigMapKeyArtifactBucket:                      "gs://b",
			ConfigMapKeyArtifactDir:                         "/tmp",
			ConfigMapKeyArtifactMaxUploadBytes:              "10485760",
			ConfigMapKeyDiscoveryDeadline:                   "10m",
			ConfigMapKeyExecutionDeadline:                   "30m",
			ConfigMapKeyMaxParallelTasks:                    "4",
			ConfigMapKeyMaxParallelKindSandboxes:            "6",
			ConfigMapKeyModelSecret:                         "sec",
			ConfigMapKeySandboxdImage:                       "img:tag",
			ConfigMapKeyTaskGracePeriod:                     "30s",
			ConfigMapKeyGitHubTokenSecret:                   "gh-token",
			ConfigMapKeyGitHubAppSecret:                     "gh-app",
			ConfigMapKeyUIBaseURL:                           "https://ui",
			ConfigMapKeyInconclusivePolicy:                  "neutral",
			configkeys.ConfigMapKeyGitHubWebhookSecret:      "gh-wh",
			configkeys.ConfigMapKeyWebhookRepositories:      "org/repo",
			configkeys.ConfigMapKeyAllowedCloneHosts:        "github.com",
			configkeys.ConfigMapKeyDefaultModel:             "model",
			configkeys.ConfigMapKeyDefaultLimit:             "5",
			configkeys.ConfigMapKeyDefaultBatchSize:         "8",
			configkeys.ConfigMapKeyDefaultMaxSamplesPerTask: "64",
			configkeys.ConfigMapKeyDefaultBudgetUSD:         "0.50",
			configkeys.ConfigMapKeyCommandUsers:             "user1,user2",
			ConfigMapKeySandboxEgressHosts:                  "*.googleapis.com,github.com",
			configkeys.ConfigMapKeyHeadTopUpInterval:        "6h",
			configkeys.ConfigMapKeyHeadTargetCIHalfWidth:    "0.05",
			configkeys.ConfigMapKeyHeadMaxSamplesPerTask:    "64",
			ConfigMapKeyGoProxyServicePortalEnabled:         "true",
			ConfigMapKeyRegistryServicePortalEnabled:        "true",
			ConfigMapKeyHTTPCacheServicePortalEnabled:       "true",
			ConfigMapKeyOCICacheServicePortalEnabled:        "true",
			ConfigMapKeyServicePortalsNamespace:             "eval-runner-service-portals",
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

func TestResolveConfig_EmptyValueSemantics(t *testing.T) {
	defaults := DefaultClusterConfig()

	// 1. Empty string for all keys retains built-in defaults (does not disable)
	t.Run("empty strings retain built-in defaults", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "eval-runner",
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				ConfigMapKeyArtifactBucket:    "",
				ConfigMapKeyArtifactDir:       "",
				ConfigMapKeyDiscoveryDeadline: "",
				ConfigMapKeyExecutionDeadline: "",
				ConfigMapKeyMaxParallelTasks:  "",
				ConfigMapKeyModelSecret:       "",
				ConfigMapKeySandboxdImage:     "",
				ConfigMapKeyTaskGracePeriod:   "",
				ConfigMapKeyGitHubTokenSecret: "",
				ConfigMapKeyGitHubAppSecret:   "",
				ConfigMapKeyUIBaseURL:         "",
			},
		}

		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(cfg, defaults) {
			t.Errorf("expected empty strings to retain defaults %+v, got %+v", defaults, cfg)
		}
	})

	// 2. Whitespace-only strings retain built-in defaults
	t.Run("whitespace strings retain built-in defaults", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "eval-runner",
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				ConfigMapKeyModelSecret:       "   ",
				ConfigMapKeyGitHubTokenSecret: " \t ",
				ConfigMapKeyDiscoveryDeadline: " ",
			},
		}

		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GitHub.TokenSecret != defaults.GitHub.TokenSecret {
			t.Errorf("expected GitHubTokenSecret default %q, got %q", defaults.GitHub.TokenSecret, cfg.GitHub.TokenSecret)
		}
		if cfg.DiscoveryDeadline != defaults.DiscoveryDeadline {
			t.Errorf("expected DiscoveryDeadline default %v, got %v", defaults.DiscoveryDeadline, cfg.DiscoveryDeadline)
		}
	})

	// 3. Sentinel "none" (case-insensitive) explicitly disables features/credentials
	t.Run("sentinel none disables features in ConfigMap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "eval-runner",
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				ConfigMapKeyModelSecret:       "none",
				ConfigMapKeyGitHubTokenSecret: "None",
				ConfigMapKeyArtifactBucket:    "NONE",
				ConfigMapKeyArtifactDir:       "none",
				ConfigMapKeyGitHubAppSecret:   "none",
				ConfigMapKeyUIBaseURL:         "none",
			},
		}

		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GitHub.TokenSecret != "" {
			t.Errorf("expected GitHubTokenSecret disabled (empty), got %q", cfg.GitHub.TokenSecret)
		}
		if cfg.ArtifactBucket != "" {
			t.Errorf("expected ArtifactBucket disabled (empty), got %q", cfg.ArtifactBucket)
		}
		if cfg.ArtifactDir != "" {
			t.Errorf("expected ArtifactDir disabled (empty), got %q", cfg.ArtifactDir)
		}
		if cfg.GitHub.AppSecret != "" {
			t.Errorf("expected GitHubAppSecret disabled (empty), got %q", cfg.GitHub.AppSecret)
		}
		if cfg.GitHub.UIBaseURL != "" {
			t.Errorf("expected UIBaseURL disabled (empty), got %q", cfg.GitHub.UIBaseURL)
		}
	})

	// 4. Explicit flags with sentinel "none" or empty string disable features
	t.Run("explicit flag with none disables features", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: "eval-runner",
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				ConfigMapKeyModelSecret:       "custom-model-secret",
				ConfigMapKeyGitHubTokenSecret: "custom-token-secret",
			},
		}
		cfg, err := resolveWithFlags(t, cm, "--github-token-secret=None")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GitHub.TokenSecret != "" {
			t.Errorf("expected GitHubTokenSecret disabled via flag, got %q", cfg.GitHub.TokenSecret)
		}
	})
}

func TestResolveConfig_ArtifactMaxUploadBytes(t *testing.T) {
	// 1. Built-in default
	defCfg := DefaultClusterConfig()
	if defCfg.ArtifactMaxUploadBytes != gcs.DefaultMaxUploadBytes {
		t.Errorf("expected default ArtifactMaxUploadBytes %d, got %d", gcs.DefaultMaxUploadBytes, defCfg.ArtifactMaxUploadBytes)
	}

	// 2. ConfigMap override with artifactMaxUploadBytes
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyArtifactMaxUploadBytes: "5242880",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve failed: %v", err)
	}
	if cfg.ArtifactMaxUploadBytes != 5242880 {
		t.Errorf("expected ArtifactMaxUploadBytes 5242880, got %d", cfg.ArtifactMaxUploadBytes)
	}

	// 3. Flag override with artifact-max-upload-bytes
	cfgFlag, err := resolveWithFlags(t, cm, "--artifact-max-upload-bytes=1048576")
	if err != nil {
		t.Fatalf("resolveWithFlags failed: %v", err)
	}
	if cfgFlag.ArtifactMaxUploadBytes != 1048576 {
		t.Errorf("expected ArtifactMaxUploadBytes 1048576, got %d", cfgFlag.ArtifactMaxUploadBytes)
	}

	// 4. Invalid non-numeric or <= 0
	invalidCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyArtifactMaxUploadBytes: "-10",
		},
	}
	if _, err := Resolve(invalidCM, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for negative artifactMaxUploadBytes, got nil")
	}
}

func TestResolveConfig_ComparisonTTL(t *testing.T) {
	// 1. Default when unset is 0 (disabled)
	cfg, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ComparisonTTL != 0 {
		t.Errorf("expected default ComparisonTTL 0, got %v", cfg.ComparisonTTL)
	}

	// 2. Valid duration from ConfigMap
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyComparisonTTL: "24h",
		},
	}
	cfg, err = Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ComparisonTTL != 24*time.Hour {
		t.Errorf("expected ComparisonTTL 24h, got %v", cfg.ComparisonTTL)
	}

	// 3. Disabled via "0", "0s", or "none"
	for _, val := range []string{"0", "0s", "none", "NONE"} {
		cmDisabled := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      DefaultConfigMapName,
				Namespace: "eval-runner",
			},
			Data: map[string]string{
				ConfigMapKeyComparisonTTL: val,
			},
		}
		cfg, err = Resolve(cmDisabled, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error for %q: %v", val, err)
		}
		if cfg.ComparisonTTL != 0 {
			t.Errorf("expected ComparisonTTL 0 for %q, got %v", val, cfg.ComparisonTTL)
		}
	}

	// 4. Invalid duration string
	cmInvalid := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyComparisonTTL: "not-a-duration",
		},
	}
	if _, err := Resolve(cmInvalid, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for invalid duration string, got nil")
	}

	// 5. Negative duration in ConfigMap
	cmNegative := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyComparisonTTL: "-1h",
		},
	}
	if _, err := Resolve(cmNegative, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for negative duration, got nil")
	}

	// 6. Explicit flag overrides ConfigMap
	cfg, err = resolveWithFlags(t, cm, "--comparison-ttl=48h")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.ComparisonTTL != 48*time.Hour {
		t.Errorf("expected flag override 48h, got %v", cfg.ComparisonTTL)
	}

	// 7. Explicit negative flag returns error
	if _, err := resolveWithFlags(t, nil, "--comparison-ttl=-1m"); err == nil {
		t.Errorf("expected error for negative flag --comparison-ttl, got nil")
	}
}

// TestKnownConfigMapKeys_AllConstantsRegistered ensures that every constant whose identifier
// starts with "ConfigMapKey" in any package in the repository appears in KnownConfigMapKeys.
// This prevents adding a new ConfigMapKey constant without registering it in KnownConfigMapKeys.
// It resolves both string literals and identifier / selector RHS values (e.g. ConfigMapKeyX = otherConst or pkg.Const).
func TestKnownConfigMapKeys_AllConstantsRegistered(t *testing.T) {
	// Find repository root
	repoRoot := ""
	dir := "."
	for i := 0; i < 5; i++ {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			repoRoot = dir
			break
		}
		dir = filepath.Join("..", dir)
	}
	if repoRoot == "" {
		t.Fatal("could not find repository root containing go.mod")
	}

	fset := token.NewFileSet()

	type constDecl struct {
		pkgName string
		name    string
		expr    ast.Expr
		path    string
	}
	var allDecls []constDecl
	resolved := make(map[string]string) // "pkgName.Name" -> value AND "Name" -> value

	err := filepath.Walk(repoRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			if path == repoRoot {
				return nil
			}
			name := info.Name()
			if strings.HasPrefix(name, ".") || name == "vendor" {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}

		node, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return fmt.Errorf("failed to parse %s: %w", path, err)
		}

		pkgName := node.Name.Name
		for _, decl := range node.Decls {
			genDecl, ok := decl.(*ast.GenDecl)
			if !ok || genDecl.Tok != token.CONST {
				continue
			}
			var lastExpr ast.Expr
			for _, spec := range genDecl.Specs {
				valSpec, ok := spec.(*ast.ValueSpec)
				if !ok {
					continue
				}
				for i, name := range valSpec.Names {
					if i < len(valSpec.Values) {
						lastExpr = valSpec.Values[i]
					}
					expr := lastExpr
					if expr == nil {
						continue
					}
					allDecls = append(allDecls, constDecl{
						pkgName: pkgName,
						name:    name.Name,
						expr:    expr,
						path:    path,
					})
					if lit, ok := expr.(*ast.BasicLit); ok && lit.Kind == token.STRING {
						val, err := strconv.Unquote(lit.Value)
						if err == nil {
							resolved[pkgName+"."+name.Name] = val
							if _, exists := resolved[name.Name]; !exists {
								resolved[name.Name] = val
							}
						}
					}
				}
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("failed walking repository files: %v", err)
	}

	// Iteratively resolve identifier and selector RHS expressions (e.g. ConfigMapKeyX = otherConst or pkg.Const)
	for pass := 0; pass < 10; pass++ {
		progress := false
		for _, d := range allDecls {
			if _, ok := resolved[d.pkgName+"."+d.name]; ok {
				continue
			}
			var val string
			var found bool
			switch e := d.expr.(type) {
			case *ast.Ident:
				if v, ok := resolved[d.pkgName+"."+e.Name]; ok {
					val, found = v, true
				} else if v, ok := resolved[e.Name]; ok {
					val, found = v, true
				}
			case *ast.SelectorExpr:
				if xIdent, ok := e.X.(*ast.Ident); ok {
					if v, ok := resolved[xIdent.Name+"."+e.Sel.Name]; ok {
						val, found = v, true
					}
				}
			}
			if found {
				resolved[d.pkgName+"."+d.name] = val
				if _, ok := resolved[d.name]; !ok {
					resolved[d.name] = val
				}
				progress = true
			}
		}
		if !progress {
			break
		}
	}

	foundConstants := make(map[string]string) // constName -> constValue
	for _, d := range allDecls {
		if strings.HasPrefix(d.name, "ConfigMapKey") {
			val, ok := resolved[d.pkgName+"."+d.name]
			if !ok {
				t.Errorf("could not resolve string value for constant %s in %s", d.name, d.path)
				continue
			}
			if existing, exists := foundConstants[d.name]; exists && existing != val {
				t.Errorf("conflicting values for constant %s: %q in %s vs %q", d.name, val, d.path, existing)
			}
			foundConstants[d.name] = val
		}
	}

	if len(foundConstants) == 0 {
		t.Fatal("expected to find ConfigMapKey constants, found none")
	}
	if len(foundConstants) != len(KnownConfigMapKeys) {
		t.Errorf("expected %d ConfigMapKey constants matching KnownConfigMapKeys, found %d", len(KnownConfigMapKeys), len(foundConstants))
	}
	t.Logf("verified %d ConfigMapKey constants across packages", len(foundConstants))

	// Verify that every found constant value is present in KnownConfigMapKeys
	for constName, val := range foundConstants {
		if _, ok := KnownConfigMapKeys[val]; !ok {
			t.Errorf("constant %s with value %q is not registered in KnownConfigMapKeys", constName, val)
		}
	}

	// Verify that KnownConfigMapKeys does not have extra untracked keys
	knownValues := make(map[string]bool)
	for _, val := range foundConstants {
		knownValues[val] = true
	}
	for key := range KnownConfigMapKeys {
		if !knownValues[key] {
			t.Errorf("KnownConfigMapKeys contains key %q which has no corresponding ConfigMapKey* constant", key)
		}
	}
}

func TestResolveConfig_ModelPrices(t *testing.T) {
	t.Run("defaults present when key is absent", func(t *testing.T) {
		// When cm is nil
		cfgNil, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error with nil ConfigMap: %v", err)
		}
		if len(cfgNil.Model.Prices) != 4 {
			t.Fatalf("expected 4 default model prices, got %d", len(cfgNil.Model.Prices))
		}
		defaults := DefaultModelPrices()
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
		if len(cfgEmpty.Model.Prices) != 4 {
			t.Fatalf("expected 4 default model prices, got %d", len(cfgEmpty.Model.Prices))
		}
	})

	t.Run("merge and override with configmap", func(t *testing.T) {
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
		// 4 defaults - 2 overridden + 1 new = 5 total
		if len(cfg.Model.Prices) != 5 {
			t.Fatalf("expected 5 model prices after merge, got %d", len(cfg.Model.Prices))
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

func TestResolveConfig_CommandUsers(t *testing.T) {
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "eval-runner-config",
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyCommandUsers: "alice, bob, CHARLIE",
		},
	}

	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error resolving config: %v", err)
	}
	expectedUsers := []string{"alice", "bob", "CHARLIE"}
	if !reflect.DeepEqual(cfg.GitHub.CommandUsers, expectedUsers) {
		t.Errorf("expected CommandUsers %v, got %v", expectedUsers, cfg.GitHub.CommandUsers)
	}

	// Verify case-insensitive check and no wildcard
	if !IsUserAllowed("Alice", cfg.GitHub.CommandUsers) {
		t.Errorf("expected Alice to be allowed")
	}
	if !IsUserAllowed("charlie", cfg.GitHub.CommandUsers) {
		t.Errorf("expected charlie to be allowed")
	}
	if IsUserAllowed("eve", cfg.GitHub.CommandUsers) {
		t.Errorf("expected eve to not be allowed")
	}
	if IsUserAllowed("eve", []string{"*"}) {
		t.Errorf("expected '*' to NOT act as a wildcard in commandUsers")
	}

	// Explicit flag overrides ConfigMap
	cfgFlags, err := resolveWithFlags(t, cm, "--command-users=david, emily")
	if err != nil {
		t.Fatalf("unexpected error resolving config with flags: %v", err)
	}
	expectedFlagUsers := []string{"david", "emily"}
	if !reflect.DeepEqual(cfgFlags.GitHub.CommandUsers, expectedFlagUsers) {
		t.Errorf("expected flag CommandUsers %v, got %v", expectedFlagUsers, cfgFlags.GitHub.CommandUsers)
	}
}

func TestResolveConfig_PollProgressInterval(t *testing.T) {
	// 1. Default when unset is DefaultPollProgressInterval (10s)
	cfg, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.PollProgressInterval != DefaultPollProgressInterval {
		t.Errorf("expected default PollProgressInterval %v, got %v", DefaultPollProgressInterval, cfg.PollProgressInterval)
	}

	// 2. Valid duration from ConfigMap
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyPollProgressInterval: "2s",
		},
	}
	cfg, err = Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.PollProgressInterval != 2*time.Second {
		t.Errorf("expected PollProgressInterval 2s, got %v", cfg.PollProgressInterval)
	}

	// 3. Minimum 1s validation on ConfigMap
	for _, val := range []string{"500ms", "0s", "-1s"} {
		cmSubSec := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Name:      DefaultConfigMapName,
				Namespace: "eval-runner",
			},
			Data: map[string]string{
				ConfigMapKeyPollProgressInterval: val,
			},
		}
		if _, err := Resolve(cmSubSec, options.WithoutEnv()); err == nil {
			t.Errorf("expected error for sub-second pollProgressInterval %q, got nil", val)
		}
	}

	// 4. Invalid duration string
	cmInvalid := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyPollProgressInterval: "not-a-duration",
		},
	}
	if _, err := Resolve(cmInvalid, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for invalid duration string, got nil")
	}

	// 5. Flag overrides ConfigMap
	cfgFlags, err := resolveWithFlags(t, cm, "--poll-progress-interval=5s")
	if err != nil {
		t.Fatalf("unexpected error resolving config with flags: %v", err)
	}
	if cfgFlags.PollProgressInterval != 5*time.Second {
		t.Errorf("expected flag PollProgressInterval 5s, got %v", cfgFlags.PollProgressInterval)
	}

	// 6. Minimum 1s validation on flag
	if _, err := resolveWithFlags(t, cm, "--poll-progress-interval=500ms"); err == nil {
		t.Errorf("expected error for sub-second flag --poll-progress-interval, got nil")
	}

	// 7. Empty or whitespace value in ConfigMap retains default
	cmEmpty := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultConfigMapName,
			Namespace: "eval-runner",
		},
		Data: map[string]string{
			ConfigMapKeyPollProgressInterval: "   ",
		},
	}
	cfgEmpty, err := Resolve(cmEmpty, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error for empty string: %v", err)
	}
	if cfgEmpty.PollProgressInterval != DefaultPollProgressInterval {
		t.Errorf("expected default PollProgressInterval %v for empty string, got %v", DefaultPollProgressInterval, cfgEmpty.PollProgressInterval)
	}
}

func TestResolveConfig_AffinityMode(t *testing.T) {
	// 1. Built-in default is "order"
	cfgDef, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error for nil ConfigMap: %v", err)
	}
	if cfgDef.AffinityMode != configkeys.AffinityModeOrder {
		t.Errorf("expected default AffinityMode %q, got %q", configkeys.AffinityModeOrder, cfgDef.AffinityMode)
	}

	// 2. ConfigMap "order"
	cmOrder := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data:       map[string]string{ConfigMapKeyAffinityMode: "order"},
	}
	cfgOrder, err := Resolve(cmOrder, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgOrder.AffinityMode != configkeys.AffinityModeOrder {
		t.Errorf("expected AffinityMode %q, got %q", configkeys.AffinityModeOrder, cfgOrder.AffinityMode)
	}

	// 3. ConfigMap "prune" (case-insensitive)
	cmPrune := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data:       map[string]string{ConfigMapKeyAffinityMode: "  Prune  "},
	}
	cfgPrune, err := Resolve(cmPrune, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfgPrune.AffinityMode != configkeys.AffinityModePrune {
		t.Errorf("expected AffinityMode %q, got %q", configkeys.AffinityModePrune, cfgPrune.AffinityMode)
	}

	// 4. ConfigMap invalid value returns error
	cmInvalid := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data:       map[string]string{ConfigMapKeyAffinityMode: "bogus"},
	}
	if _, err := Resolve(cmInvalid, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for invalid affinityMode, got nil")
	}

	// 5. Flag override
	cfgFlag, err := resolveWithFlags(t, cmOrder, "--affinity-mode="+configkeys.AffinityModePrune)
	if err != nil {
		t.Fatalf("unexpected error with flag override: %v", err)
	}
	if cfgFlag.AffinityMode != configkeys.AffinityModePrune {
		t.Errorf("expected flag override %q, got %q", configkeys.AffinityModePrune, cfgFlag.AffinityMode)
	}

	// 6. Invalid flag returns error
	if _, err := resolveWithFlags(t, nil, "--affinity-mode=invalid-mode"); err == nil {
		t.Errorf("expected error for invalid --affinity-mode flag, got nil")
	}
}

func TestResolveConfig_SandboxEgressHosts(t *testing.T) {
	// 1. Built-in default when nil or key omitted
	cfgDef, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error for nil ConfigMap: %v", err)
	}
	if !reflect.DeepEqual(cfgDef.SandboxEgressHosts, discovery.DefaultSandboxEgressHosts) {
		t.Errorf("expected default SandboxEgressHosts %v, got %v", discovery.DefaultSandboxEgressHosts, cfgDef.SandboxEgressHosts)
	}

	// 2. ConfigMap specifies comma-separated hosts
	cmHosts := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data:       map[string]string{ConfigMapKeySandboxEgressHosts: "github.com, *.googleapis.com, api.openai.com, github.com"},
	}
	cfgHosts, err := Resolve(cmHosts, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	expectedHosts := []string{"github.com", "*.googleapis.com", "api.openai.com"}
	if !reflect.DeepEqual(cfgHosts.SandboxEgressHosts, expectedHosts) {
		t.Errorf("expected SandboxEgressHosts %v, got %v", expectedHosts, cfgHosts.SandboxEgressHosts)
	}

	// 3. ConfigMap specifies "none" (sentinel disables hosts)
	cmNone := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data:       map[string]string{ConfigMapKeySandboxEgressHosts: "  None  "},
	}
	cfgNone, err := Resolve(cmNone, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error for none sentinel: %v", err)
	}
	if cfgNone.SandboxEgressHosts != nil {
		t.Errorf("expected nil SandboxEgressHosts for none sentinel, got %v", cfgNone.SandboxEgressHosts)
	}

	// 4. Empty string in ConfigMap retains built-in defaults
	cmEmpty := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: DefaultConfigMapName, Namespace: "eval-runner"},
		Data:       map[string]string{ConfigMapKeySandboxEgressHosts: "   "},
	}
	cfgEmpty, err := Resolve(cmEmpty, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error for empty string: %v", err)
	}
	if !reflect.DeepEqual(cfgEmpty.SandboxEgressHosts, discovery.DefaultSandboxEgressHosts) {
		t.Errorf("expected default SandboxEgressHosts for empty string, got %v", cfgEmpty.SandboxEgressHosts)
	}

	// 5. Flag override
	cfgFlag, err := resolveWithFlags(t, cmHosts, "--sandbox-egress-hosts=api.anthropic.com, *.openai.com")
	if err != nil {
		t.Fatalf("unexpected error with flag override: %v", err)
	}
	expectedFlagHosts := []string{"api.anthropic.com", "*.openai.com"}
	if !reflect.DeepEqual(cfgFlag.SandboxEgressHosts, expectedFlagHosts) {
		t.Errorf("expected flag override %v, got %v", expectedFlagHosts, cfgFlag.SandboxEgressHosts)
	}

	// 6. Flag override with "none"
	cfgFlagNone, err := resolveWithFlags(t, cmHosts, "--sandbox-egress-hosts=none")
	if err != nil {
		t.Fatalf("unexpected error with flag override none: %v", err)
	}
	if cfgFlagNone.SandboxEgressHosts != nil {
		t.Errorf("expected nil SandboxEgressHosts with flag none, got %v", cfgFlagNone.SandboxEgressHosts)
	}
}

type trackingTestSink struct {
	artifacts.ArtifactSink
	bucket        string
	dir           string
	closed        atomic.Bool
	blockUpload   chan struct{}
	uploadStarted chan struct{}
}

func (s *trackingTestSink) Close() error {
	s.closed.Store(true)
	return nil
}

func (s *trackingTestSink) Bucket() string {
	return s.bucket
}

func (s *trackingTestSink) StoreArtifact(ctx context.Context, meta artifacts.RunMetadata, filename string, data []byte) (artifacts.StoredArtifact, error) {
	if s.uploadStarted != nil {
		close(s.uploadStarted)
	}
	if s.blockUpload != nil {
		<-s.blockUpload
	}
	return artifacts.StoredArtifact{Location: "stored", Hash: "sha256:mock"}, nil
}

func (s *trackingTestSink) Load(ctx context.Context, path string) ([]byte, error) {
	return []byte("data"), nil
}

func (s *trackingTestSink) ArtifactPrefix(commit string) string {
	if s.bucket != "" {
		return "gs://" + s.bucket + "/" + commit
	}
	return ""
}

func TestConfigReloader_UpdatesConfigMap_SinkFactoryCalledAndOldSinkClosed(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	const ns = "eval-runner"
	const cmName = DefaultConfigMapName

	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "100",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket:    "initial-bucket",
			configkeys.ConfigMapKeyDiscoveryDeadline: "5m",
			configkeys.ConfigMapKeyMaxParallelTasks:  "6",
		},
	}

	clientset := k8sfake.NewSimpleClientset(initialCM)

	watchReady := make(chan struct{})
	var watchOnce sync.Once
	clientset.PrependWatchReactor("configmaps", func(action k8stesting.Action) (bool, watch.Interface, error) {
		w, err := clientset.Tracker().Watch(action.GetResource(), action.GetNamespace())
		watchOnce.Do(func() { close(watchReady) })
		return true, w, err
	})

	var factoryCalls []string
	var createdSinks []*trackingTestSink

	mockFactory := func(ctx context.Context, config sinkconfig.Config) (artifacts.ArtifactSink, error) {
		factoryCalls = append(factoryCalls, config.ArtifactBucket)
		sink := &trackingTestSink{bucket: config.ArtifactBucket, dir: config.ArtifactDir}
		createdSinks = append(createdSinks, sink)
		return sink, nil
	}

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	initialSink, err := mockFactory(ctx, initialCfg.ArtifactConfig())
	if err != nil {
		t.Fatalf("failed to construct initial sink: %v", err)
	}
	reloadableSink := artifacts.NewReloadableSink(initialSink)
	defer reloadableSink.Close()

	runReconciler := &RunReconciler{
		ArtifactSink: reloadableSink,
		Config:       initialCfg,
	}
	compReconciler := &ComparisonReconciler{
		ArtifactSink: reloadableSink,
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		SinkFactory:    mockFactory,
		ReloadableSink: reloadableSink,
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

	// Wait for initial watch event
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

	if len(factoryCalls) != 1 || factoryCalls[0] != "initial-bucket" {
		t.Fatalf("expected 1 factory call for initial-bucket, got %v", factoryCalls)
	}
	if createdSinks[0].closed.Load() {
		t.Fatal("initial sink should not be closed")
	}

	// Update ConfigMap to new bucket and new discoveryDeadline
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "101",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket:    "new-bucket",
			configkeys.ConfigMapKeyDiscoveryDeadline: "15m",
			configkeys.ConfigMapKeyMaxParallelTasks:  "8",
		},
	}
	_, err = clientset.CoreV1().ConfigMaps(ns).Update(ctx, updatedCM, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("failed to update ConfigMap: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for update reload callback")
	}

	// Assert factory was called with the new bucket
	if len(factoryCalls) != 2 || factoryCalls[1] != "new-bucket" {
		t.Fatalf("expected sink factory called with new-bucket, got %v", factoryCalls)
	}

	// Assert the old sink is closed
	deadline := time.Now().Add(2 * time.Second)
	for !createdSinks[0].closed.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !createdSinks[0].closed.Load() {
		t.Fatal("expected old sink (createdSinks[0]) to be closed after ConfigMap update")
	}

	// Assert new sink is not closed
	if createdSinks[1].closed.Load() {
		t.Fatal("new sink (createdSinks[1]) should not be closed")
	}

	// Assert reloadable keys updated on reconcilers
	if runReconciler.discoveryDeadline() != 15*time.Minute {
		t.Errorf("expected discoveryDeadline 15m, got %v", runReconciler.discoveryDeadline())
	}
	if runReconciler.maxParallelTasks() != 8 {
		t.Errorf("expected maxParallelTasks 8, got %d", runReconciler.maxParallelTasks())
	}

	// Verify in-flight safety on next swap:
	// Start an in-flight upload on createdSinks[1]
	createdSinks[1].blockUpload = make(chan struct{})
	createdSinks[1].uploadStarted = make(chan struct{})

	uploadDone := make(chan struct{})
	go func() {
		_, _ = reloadableSink.StoreArtifact(ctx, artifacts.RunMetadata{}, "test.json", []byte("in-flight"))
		close(uploadDone)
	}()

	<-createdSinks[1].uploadStarted
	time.Sleep(20 * time.Millisecond)

	// Update ConfigMap again to third-bucket
	thirdCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       ns,
			Name:            cmName,
			ResourceVersion: "102",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "third-bucket",
		},
	}
	_, err = clientset.CoreV1().ConfigMaps(ns).Update(ctx, thirdCM, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("failed to update ConfigMap to third-bucket: %v", err)
	}

	select {
	case <-reloadDone:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for third reload callback")
	}

	// Assert createdSinks[1] is NOT closed yet while upload is in-flight
	if createdSinks[1].closed.Load() {
		t.Fatal("expected createdSinks[1] to NOT be closed while in-flight upload is active")
	}

	// Unblock in-flight upload
	close(createdSinks[1].blockUpload)
	<-uploadDone

	deadline = time.Now().Add(2 * time.Second)
	for !createdSinks[1].closed.Load() && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if !createdSinks[1].closed.Load() {
		t.Fatal("expected createdSinks[1] to be closed after in-flight upload completes")
	}
}

func TestConfigReloader_UpdatesWorkloadIdentityProvider_SinkReloaded(t *testing.T) {
	ctx := t.Context()

	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "my-bucket",
		},
	}

	var factoryCalls int
	var capturedProvider string
	mockFactory := func(ctx context.Context, config sinkconfig.Config) (artifacts.ArtifactSink, error) {
		factoryCalls++
		capturedProvider = config.GCPWorkloadIdentityProvider
		return &trackingTestSink{bucket: config.ArtifactBucket, dir: config.ArtifactDir}, nil
	}

	resolveOpts := []options.ResolveOption{options.WithoutEnv()}
	initialCfg, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("failed to resolve initial config: %v", err)
	}

	initialSink, err := mockFactory(ctx, initialCfg.ArtifactConfig())
	if err != nil {
		t.Fatalf("failed to construct initial sink: %v", err)
	}
	reloadableSink := artifacts.NewReloadableSink(initialSink)
	defer reloadableSink.Close()

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		SinkFactory:    mockFactory,
		ReloadableSink: reloadableSink,
		InitialConfig:  &initialCfg,
	})

	// Reload with same config: no reload
	if err := reloader.Reload(ctx, initialCM); err != nil {
		t.Fatalf("Reload failed: %v", err)
	}
	if factoryCalls != 1 {
		t.Fatalf("expected factoryCalls=1, got %d", factoryCalls)
	}

	// Reload with gcpWorkloadIdentityProvider added: sink should be reloaded
	const provider = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr"
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      DefaultConfigMapName,
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket:              "my-bucket",
			configkeys.ConfigMapKeyGCPWorkloadIdentityProvider: provider,
		},
	}

	if err := reloader.Reload(ctx, updatedCM); err != nil {
		t.Fatalf("Reload with provider failed: %v", err)
	}
	if factoryCalls != 2 {
		t.Fatalf("expected factoryCalls=2 after adding provider, got %d", factoryCalls)
	}
	if capturedProvider != provider {
		t.Fatalf("expected provider %q passed on reload, got %q", provider, capturedProvider)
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
			configkeys.ConfigMapKeyModelPrices: `{"google/gemini-3.5-flash-lite":{"inputPer1M":0.50,"outputPer1M":3.00},"prefix:custom/":{"inputPer1M":1.0,"outputPer1M":2.0}}`,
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
			configkeys.ConfigMapKeyModelPrices: "none",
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
			configkeys.ConfigMapKeyModelPrices: "not-valid-json",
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
// repositories ConfigMap key are rejected with a clear error, and ReloadWait retains active settings.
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

	// Test with ReloadWait: ensures reload fails and retains previous configuration
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger: logr.Discard(),
	})
	reloadErr := reloader.ReloadWait(t.Context(), cm)
	if reloadErr == nil {
		t.Fatalf("expected ReloadWait to return error on invalid repository configuration")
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
			ConfigMapKeyRepositories:            "- name: gke-labs/eval-runner\n  branches: [main]\n",
			configkeys.ConfigMapKeyDefaultModel: "mockllm/model",
		},
	}

	if err := reloader.ReloadWait(ctx, updatedCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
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

func TestResolveConfig_CadenceIntervalsAndRateLimitFloor(t *testing.T) {
	// 1. Defaults
	defCfg, err := Resolve(&corev1.ConfigMap{}, options.WithoutEnv())
	if err != nil {
		t.Fatalf("ResolveConfig default failed: %v", err)
	}
	if defCfg.LsRemoteInterval != syncer.DefaultLsRemoteInterval {
		t.Errorf("LsRemoteInterval default = %v, want %v", defCfg.LsRemoteInterval, syncer.DefaultLsRemoteInterval)
	}
	if defCfg.FullReconcileInterval != syncer.DefaultFullReconcileInterval {
		t.Errorf("FullReconcileInterval default = %v, want %v", defCfg.FullReconcileInterval, syncer.DefaultFullReconcileInterval)
	}
	if defCfg.GitHub.RateLimitFloorPercent != syncer.DefaultRateFloorPercent {
		t.Errorf("RateLimitFloorPercent default = %v, want %v", defCfg.GitHub.RateLimitFloorPercent, syncer.DefaultRateFloorPercent)
	}

	// 2. Custom ConfigMap values
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "eval-runner-config",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyLsRemoteInterval:      "45s",
			configkeys.ConfigMapKeyFullReconcileInterval: "2h",
			configkeys.ConfigMapKeyRateLimitFloorPercent: "20",
		},
	}
	cfg, err := Resolve(cm, options.WithoutEnv())
	if err != nil {
		t.Fatalf("ResolveConfig with custom intervals failed: %v", err)
	}
	if cfg.LsRemoteInterval != 45*time.Second {
		t.Errorf("LsRemoteInterval = %v, want 45s", cfg.LsRemoteInterval)
	}
	if cfg.FullReconcileInterval != 2*time.Hour {
		t.Errorf("FullReconcileInterval = %v, want 2h", cfg.FullReconcileInterval)
	}
	if cfg.GitHub.RateLimitFloorPercent != 20 {
		t.Errorf("RateLimitFloorPercent = %v, want 20", cfg.GitHub.RateLimitFloorPercent)
	}

	// 3. Invalid values rejected
	badCM := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyLsRemoteInterval: "not-a-duration",
		},
	}
	if _, err := Resolve(badCM, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for invalid lsRemoteInterval, got nil")
	}

	badFloorCM := &corev1.ConfigMap{
		Data: map[string]string{
			configkeys.ConfigMapKeyRateLimitFloorPercent: "not-an-int",
		},
	}
	if _, err := Resolve(badFloorCM, options.WithoutEnv()); err == nil {
		t.Errorf("expected error for invalid rateLimitFloorPercent, got nil")
	}
}

func TestConfigReloader_ProbeCredentials_UnavailableOnFailure(t *testing.T) {
	ctx := t.Context()
	const ns = "eval-runner"
	const cmName = DefaultConfigMapName

	initialSink := artifacts.NewInMemorySink()
	reloadableSink := artifacts.NewReloadableSink(initialSink)

	probeErr := errors.New("dial tcp 169.254.169.254:80: connect: connection refused")
	fakeStorage := fakes.NewFakeStorageClient()
	fakeStorage.BucketAccessError = probeErr

	mockFactory := func(ctx context.Context, config sinkconfig.Config) (artifacts.ArtifactSink, error) {
		if config.ArtifactBucket == "failing-bucket" {
			return gcs.New(ctx, config.ArtifactBucket, gcs.WithStorageClient(fakeStorage))
		}
		if config.ArtifactBucket == "working-bucket" {
			workingStorage := fakes.NewFakeStorageClient()
			return gcs.New(ctx, config.ArtifactBucket, gcs.WithStorageClient(workingStorage))
		}
		return artifacts.NewInMemorySink(), nil
	}

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ReloadableSink: reloadableSink,
		SinkFactory:    mockFactory,
		Logger:         logr.Discard(),
	})

	// 1. Reload with failing-bucket: probe fails, sink marked unavailable
	failingCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cmName, ResourceVersion: "1"},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "failing-bucket",
		},
	}
	if err := reloader.ReloadWait(ctx, failingCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}

	err, isUnavail := artifacts.IsUnavailable(reloadableSink)
	if !isUnavail {
		t.Fatalf("expected sink to be marked unavailable after failed probe")
	}
	if !errors.Is(err, probeErr) {
		t.Errorf("expected probe error %v, got %v", probeErr, err)
	}

	// 2. Subsequent reload with working-bucket: probe succeeds, sink becomes available
	workingCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: ns, Name: cmName, ResourceVersion: "2"},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "working-bucket",
		},
	}
	if err := reloader.ReloadWait(ctx, workingCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}

	_, isUnavail = artifacts.IsUnavailable(reloadableSink)
	if isUnavail {
		t.Fatalf("expected sink to be available after working probe")
	}
}

func TestResolveConfig_HeadTopUpKeys(t *testing.T) {
	// 1. Defaults when unset: interval=0 (disabled), ci=0.05, maxSamples=64
	emptyCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
		Data:       map[string]string{},
	}
	cfg, err := Resolve(emptyCM, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HeadTopUpInterval != 0 {
		t.Errorf("expected HeadTopUpInterval=0, got %v", cfg.HeadTopUpInterval)
	}
	if cfg.HeadTargetCIHalfWidth != DefaultHeadTargetCIHalfWidth {
		t.Errorf("expected HeadTargetCIHalfWidth=%v, got %v", DefaultHeadTargetCIHalfWidth, cfg.HeadTargetCIHalfWidth)
	}
	if cfg.HeadMaxSamplesPerTask != 64 {
		t.Errorf("expected HeadMaxSamplesPerTask=64, got %v", cfg.HeadMaxSamplesPerTask)
	}

	// 2. Custom valid values
	customCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
		Data: map[string]string{
			configkeys.ConfigMapKeyHeadTopUpInterval:     "4h",
			configkeys.ConfigMapKeyHeadTargetCIHalfWidth: "0.03",
			configkeys.ConfigMapKeyHeadMaxSamplesPerTask: "32",
		},
	}
	cfg, err = Resolve(customCM, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HeadTopUpInterval != 4*time.Hour {
		t.Errorf("expected HeadTopUpInterval=4h, got %v", cfg.HeadTopUpInterval)
	}
	if cfg.HeadTargetCIHalfWidth != 0.03 {
		t.Errorf("expected HeadTargetCIHalfWidth=0.03, got %v", cfg.HeadTargetCIHalfWidth)
	}
	if cfg.HeadMaxSamplesPerTask != 32 {
		t.Errorf("expected HeadMaxSamplesPerTask=32, got %v", cfg.HeadMaxSamplesPerTask)
	}

	// 3. Disabling interval via "0" or "none"
	disabledCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
		Data: map[string]string{
			configkeys.ConfigMapKeyHeadTopUpInterval: "none",
		},
	}
	cfg, err = Resolve(disabledCM, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HeadTopUpInterval != 0 {
		t.Errorf("expected HeadTopUpInterval=0 for 'none', got %v", cfg.HeadTopUpInterval)
	}

	// 4. headMaxSamplesPerTask inherits defaultMaxSamplesPerTask if not set explicitly
	inheritCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
		Data: map[string]string{
			configkeys.ConfigMapKeyDefaultMaxSamplesPerTask: "128",
		},
	}
	cfg, err = Resolve(inheritCM, options.WithoutEnv())
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if cfg.HeadMaxSamplesPerTask != 128 {
		t.Errorf("expected HeadMaxSamplesPerTask=128 (inherited), got %v", cfg.HeadMaxSamplesPerTask)
	}

	// 5. Invalid values
	invalidCases := []struct {
		name string
		data map[string]string
	}{
		{
			name: "negative interval",
			data: map[string]string{configkeys.ConfigMapKeyHeadTopUpInterval: "-1h"},
		},
		{
			name: "invalid interval duration",
			data: map[string]string{configkeys.ConfigMapKeyHeadTopUpInterval: "not-a-duration"},
		},
		{
			name: "zero ci half-width",
			data: map[string]string{configkeys.ConfigMapKeyHeadTargetCIHalfWidth: "0"},
		},
		{
			name: "negative ci half-width",
			data: map[string]string{configkeys.ConfigMapKeyHeadTargetCIHalfWidth: "-0.05"},
		},
		{
			name: "ci half-width >= 1",
			data: map[string]string{configkeys.ConfigMapKeyHeadTargetCIHalfWidth: "1.0"},
		},
		{
			name: "zero max samples per task",
			data: map[string]string{configkeys.ConfigMapKeyHeadMaxSamplesPerTask: "0"},
		},
		{
			name: "negative max samples per task",
			data: map[string]string{configkeys.ConfigMapKeyHeadMaxSamplesPerTask: "-5"},
		},
	}

	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			cm := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
				Data:       tc.data,
			}
			_, err := Resolve(cm, options.WithoutEnv())
			if err == nil {
				t.Fatalf("expected error for %s, got nil", tc.name)
			}
		})
	}
}

func TestResolveConfig_ServicePortal(t *testing.T) {
	t.Run("empty address leaves service portal off", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.ControllerAddress != "" {
			t.Errorf("ServicePortal.ControllerAddress = %q, want empty", cfg.ServicePortal.ControllerAddress)
		}
	})

	t.Run("address without CA or token file fails", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
			},
		}
		if _, err := Resolve(cm, options.WithoutEnv()); err == nil {
			t.Fatal("expected error for address without CA file, got nil")
		}
	})

	t.Run("address with CA file but without token file fails", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
				configkeys.ConfigMapKeyServicePortalControllerCAFile:  "/etc/service-portal/tls.crt",
			},
		}
		if _, err := Resolve(cm, options.WithoutEnv()); err == nil {
			t.Fatal("expected error for address without token file, got nil")
		}
	})

	t.Run("address with token file but without CA file fails", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
				configkeys.ConfigMapKeyServicePortalTokenFile:         "/var/run/secrets/service-portal/token",
			},
		}
		if _, err := Resolve(cm, options.WithoutEnv()); err == nil {
			t.Fatal("expected error for address without CA file, got nil")
		}
	})

	t.Run("address with CA and token file configures service portal options", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalControllerAddress: "127.0.0.1:8443",
				configkeys.ConfigMapKeyServicePortalControllerCAFile:  "/etc/service-portal/tls.crt",
				configkeys.ConfigMapKeyServicePortalTokenFile:         "/var/run/secrets/service-portal/token",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		options := cfg.ServicePortal.ClientOptions()
		if options.ControllerAddr != "127.0.0.1:8443" {
			t.Errorf("ControllerAddr = %q, want 127.0.0.1:8443", options.ControllerAddr)
		}
		if options.CAFile != "/etc/service-portal/tls.crt" {
			t.Errorf("CAFile = %q, want /etc/service-portal/tls.crt", options.CAFile)
		}
		if options.TokenFile != "/var/run/secrets/service-portal/token" {
			t.Errorf("TokenFile = %q, want /var/run/secrets/service-portal/token", options.TokenFile)
		}
	})

	t.Run("default allowed hosts and http hosts match defaults", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if !reflect.DeepEqual(cfg.ServicePortal.AllowedHosts, DefaultServicePortalAllowedHosts) {
			t.Errorf("ServicePortal.AllowedHosts = %v, want %v", cfg.ServicePortal.AllowedHosts, DefaultServicePortalAllowedHosts)
		}
		if !reflect.DeepEqual(cfg.ServicePortal.AllowedHTTPHosts, DefaultServicePortalAllowedHTTPHosts) {
			t.Errorf("ServicePortal.AllowedHTTPHosts = %v, want %v", cfg.ServicePortal.AllowedHTTPHosts, DefaultServicePortalAllowedHTTPHosts)
		}
	})

	t.Run("allowed hosts and http hosts parsed from configmap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalAllowedHosts:     "*.googleapis.com, github.com",
				configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts: "deb.debian.org, archive.ubuntu.com",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantHosts := []string{"*.googleapis.com", "github.com"}
		wantHTTPHosts := []string{"deb.debian.org", "archive.ubuntu.com"}
		if !reflect.DeepEqual(cfg.ServicePortal.AllowedHosts, wantHosts) {
			t.Errorf("ServicePortal.AllowedHosts = %v, want %v", cfg.ServicePortal.AllowedHosts, wantHosts)
		}
		if !reflect.DeepEqual(cfg.ServicePortal.AllowedHTTPHosts, wantHTTPHosts) {
			t.Errorf("ServicePortal.AllowedHTTPHosts = %v, want %v", cfg.ServicePortal.AllowedHTTPHosts, wantHTTPHosts)
		}
	})

	t.Run("none sentinel disables allowed hosts and http hosts", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalAllowedHosts:     "none",
				configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts: "none",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.AllowedHosts != nil {
			t.Errorf("expected nil ServicePortal.AllowedHosts, got %v", cfg.ServicePortal.AllowedHosts)
		}
		if cfg.ServicePortal.AllowedHTTPHosts != nil {
			t.Errorf("expected nil ServicePortal.AllowedHTTPHosts, got %v", cfg.ServicePortal.AllowedHTTPHosts)
		}
	})

	t.Run("model base URL parsed and validated from configmap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalModelBaseURL: "http://model-standin.eval-runner-sandbox.svc.cluster.local",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := "http://model-standin.eval-runner-sandbox.svc.cluster.local"
		if cfg.ServicePortal.ModelBaseURL != want {
			t.Errorf("ServicePortal.ModelBaseURL = %q, want %q", cfg.ServicePortal.ModelBaseURL, want)
		}
		if err := cfg.ServicePortal.Validate(); err != nil {
			t.Errorf("expected valid ServicePortal options, got %v", err)
		}
	})

	t.Run("none sentinel clears model base URL", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalModelBaseURL: "none",
			},
		}
		cfg, err := Resolve(cm, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.ModelBaseURL != "" {
			t.Errorf("expected empty ServicePortal.ModelBaseURL, got %q", cfg.ServicePortal.ModelBaseURL)
		}
	})

	t.Run("goproxy service portal defaults to disabled and default namespace", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.GoProxyServicePortalEnabled {
			t.Errorf("ServicePortal.GoProxyServicePortalEnabled = true, want false")
		}
		if cfg.ServicePortal.ServicePortalsNamespace != DefaultServicePortalsNamespace {
			t.Errorf("ServicePortal.ServicePortalsNamespace = %q, want %q", cfg.ServicePortal.ServicePortalsNamespace, DefaultServicePortalsNamespace)
		}
	})

	t.Run("goproxyServicePortalEnabled true and false parsed from configmap", func(t *testing.T) {
		testCases := []struct {
			name  string
			value string
			want  bool
		}{
			{name: "true", value: "true", want: true},
			{name: "true with whitespace", value: " true ", want: true},
			{name: "false", value: "false", want: false},
			{name: "whitespace retains default false", value: "   ", want: false},
		}
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				configMap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
					Data: map[string]string{
						configkeys.ConfigMapKeyGoProxyServicePortalEnabled: testCase.value,
					},
				}
				cfg, err := Resolve(configMap, options.WithoutEnv())
				if err != nil {
					t.Fatalf("unexpected error for %q: %v", testCase.value, err)
				}
				if cfg.ServicePortal.GoProxyServicePortalEnabled != testCase.want {
					t.Errorf("ServicePortal.GoProxyServicePortalEnabled = %v, want %v", cfg.ServicePortal.GoProxyServicePortalEnabled, testCase.want)
				}
			})
		}
	})

	t.Run("invalid goproxyServicePortalEnabled returns error", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyGoProxyServicePortalEnabled: "not-a-bool",
			},
		}
		_, err := Resolve(configMap, options.WithoutEnv())
		if err == nil {
			t.Fatal("expected error for invalid goproxyServicePortalEnabled, got nil")
		}
		if !strings.Contains(err.Error(), configkeys.ConfigMapKeyGoProxyServicePortalEnabled) {
			t.Errorf("expected error mentioning %s, got %q", configkeys.ConfigMapKeyGoProxyServicePortalEnabled, err.Error())
		}
	})

	t.Run("servicePortalsNamespace custom override and whitespace default", func(t *testing.T) {
		customConfigMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalsNamespace: "  custom-service-portals  ",
			},
		}
		cfg, err := Resolve(customConfigMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.ServicePortalsNamespace != "custom-service-portals" {
			t.Errorf("ServicePortal.ServicePortalsNamespace = %q, want %q", cfg.ServicePortal.ServicePortalsNamespace, "custom-service-portals")
		}

		whitespaceConfigMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalsNamespace: "   ",
			},
		}
		cfgDefault, err := Resolve(whitespaceConfigMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfgDefault.ServicePortal.ServicePortalsNamespace != DefaultServicePortalsNamespace {
			t.Errorf("ServicePortal.ServicePortalsNamespace = %q, want %q", cfgDefault.ServicePortal.ServicePortalsNamespace, DefaultServicePortalsNamespace)
		}
	})

	t.Run("invalid servicePortalsNamespace returns error", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyServicePortalsNamespace: "INVALID_NAMESPACE!",
			},
		}
		_, err := Resolve(configMap, options.WithoutEnv())
		if err == nil {
			t.Fatal("expected error for invalid servicePortalsNamespace, got nil")
		}
		if !strings.Contains(err.Error(), configkeys.ConfigMapKeyServicePortalsNamespace) {
			t.Errorf("expected error mentioning %s, got %q", configkeys.ConfigMapKeyServicePortalsNamespace, err.Error())
		}
	})

	t.Run("registry service portal defaults to disabled", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.RegistryServicePortalEnabled {
			t.Errorf("ServicePortal.RegistryServicePortalEnabled = true, want false")
		}
		if got := cfg.ServicePortal.RegistryServicePortalHost(); got != "" {
			t.Errorf("ServicePortal.RegistryServicePortalHost() = %q, want empty string", got)
		}
	})

	t.Run("registryServicePortalEnabled true and false parsed from configmap", func(t *testing.T) {
		testCases := []struct {
			name        string
			value       string
			wantEnabled bool
			wantHost    string
		}{
			{
				name:        "true",
				value:       "true",
				wantEnabled: true,
				wantHost:    "registry-service-portal.eval-runner-service-portals.svc",
			},
			{
				name:        "true with whitespace",
				value:       " true ",
				wantEnabled: true,
				wantHost:    "registry-service-portal.eval-runner-service-portals.svc",
			},
			{
				name:        "false",
				value:       "false",
				wantEnabled: false,
				wantHost:    "",
			},
			{
				name:        "whitespace retains default false",
				value:       "   ",
				wantEnabled: false,
				wantHost:    "",
			},
		}
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				configMap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
					Data: map[string]string{
						configkeys.ConfigMapKeyRegistryServicePortalEnabled: testCase.value,
					},
				}
				cfg, err := Resolve(configMap, options.WithoutEnv())
				if err != nil {
					t.Fatalf("unexpected error for %q: %v", testCase.value, err)
				}
				if cfg.ServicePortal.RegistryServicePortalEnabled != testCase.wantEnabled {
					t.Errorf("ServicePortal.RegistryServicePortalEnabled = %v, want %v", cfg.ServicePortal.RegistryServicePortalEnabled, testCase.wantEnabled)
				}
				if got := cfg.ServicePortal.RegistryServicePortalHost(); got != testCase.wantHost {
					t.Errorf("ServicePortal.RegistryServicePortalHost() = %q, want %q", got, testCase.wantHost)
				}
			})
		}
	})

	t.Run("registryServicePortalEnabled respects custom servicePortalsNamespace", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyRegistryServicePortalEnabled: "true",
				configkeys.ConfigMapKeyServicePortalsNamespace:      "custom-service-portals",
			},
		}
		cfg, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		wantHost := "registry-service-portal.custom-service-portals.svc"
		if got := cfg.ServicePortal.RegistryServicePortalHost(); got != wantHost {
			t.Errorf("ServicePortal.RegistryServicePortalHost() = %q, want %q", got, wantHost)
		}
	})

	t.Run("invalid registryServicePortalEnabled returns error", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyRegistryServicePortalEnabled: "not-a-bool",
			},
		}
		_, err := Resolve(configMap, options.WithoutEnv())
		if err == nil {
			t.Fatal("expected error for invalid registryServicePortalEnabled, got nil")
		}
		if !strings.Contains(err.Error(), configkeys.ConfigMapKeyRegistryServicePortalEnabled) {
			t.Errorf("expected error mentioning %s, got %q", configkeys.ConfigMapKeyRegistryServicePortalEnabled, err.Error())
		}
	})

	t.Run("httpCacheServicePortalEnabled and ociCacheServicePortalEnabled default to false", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.ServicePortal.HTTPCacheServicePortalEnabled {
			t.Errorf("ServicePortal.HTTPCacheServicePortalEnabled = true, want false")
		}
		if cfg.ServicePortal.OCICacheServicePortalEnabled {
			t.Errorf("ServicePortal.OCICacheServicePortalEnabled = true, want false")
		}
	})

	t.Run("httpCacheServicePortalEnabled true and false parsed from configmap", func(t *testing.T) {
		testCases := []struct {
			name  string
			value string
			want  bool
		}{
			{name: "true", value: "true", want: true},
			{name: "true with whitespace", value: " true ", want: true},
			{name: "false", value: "false", want: false},
			{name: "whitespace retains default false", value: "   ", want: false},
		}
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				configMap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
					Data: map[string]string{
						configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled: testCase.value,
					},
				}
				cfg, err := resolveWithFlags(t, configMap, "--strict-config")
				if err != nil {
					t.Fatalf("unexpected error for %q: %v", testCase.value, err)
				}
				if cfg.ServicePortal.HTTPCacheServicePortalEnabled != testCase.want {
					t.Errorf("ServicePortal.HTTPCacheServicePortalEnabled = %v, want %v", cfg.ServicePortal.HTTPCacheServicePortalEnabled, testCase.want)
				}
			})
		}
	})

	t.Run("invalid httpCacheServicePortalEnabled returns error", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled: "not-a-bool",
			},
		}
		_, err := Resolve(configMap, options.WithoutEnv())
		if err == nil {
			t.Fatal("expected error for invalid httpCacheServicePortalEnabled, got nil")
		}
		if !strings.Contains(err.Error(), configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled) {
			t.Errorf("expected error mentioning %s, got %q", configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled, err.Error())
		}
	})

	t.Run("ociCacheServicePortalEnabled true and false parsed from configmap", func(t *testing.T) {
		testCases := []struct {
			name  string
			value string
			want  bool
		}{
			{name: "true", value: "true", want: true},
			{name: "true with whitespace", value: " true ", want: true},
			{name: "false", value: "false", want: false},
			{name: "whitespace retains default false", value: "   ", want: false},
		}
		for _, testCase := range testCases {
			t.Run(testCase.name, func(t *testing.T) {
				configMap := &corev1.ConfigMap{
					ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
					Data: map[string]string{
						configkeys.ConfigMapKeyOCICacheServicePortalEnabled: testCase.value,
					},
				}
				cfg, err := resolveWithFlags(t, configMap, "--strict-config")
				if err != nil {
					t.Fatalf("unexpected error for %q: %v", testCase.value, err)
				}
				if cfg.ServicePortal.OCICacheServicePortalEnabled != testCase.want {
					t.Errorf("ServicePortal.OCICacheServicePortalEnabled = %v, want %v", cfg.ServicePortal.OCICacheServicePortalEnabled, testCase.want)
				}
			})
		}
	})

	t.Run("invalid ociCacheServicePortalEnabled returns error", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyOCICacheServicePortalEnabled: "not-a-bool",
			},
		}
		_, err := Resolve(configMap, options.WithoutEnv())
		if err == nil {
			t.Fatal("expected error for invalid ociCacheServicePortalEnabled, got nil")
		}
		if !strings.Contains(err.Error(), configkeys.ConfigMapKeyOCICacheServicePortalEnabled) {
			t.Errorf("expected error mentioning %s, got %q", configkeys.ConfigMapKeyOCICacheServicePortalEnabled, err.Error())
		}
	})

	t.Run("httpCache and ociCache support CLI flags, env vars, and precedence", func(t *testing.T) {
		envOnlyConfig, err := Resolve(
			nil,
			options.WithLookupEnv(mapEnvLookup(map[string]string{
				"EVALRUNNER_HTTP_CACHE_SERVICE_PORTAL_ENABLED": "true",
				"EVALRUNNER_OCI_CACHE_SERVICE_PORTAL_ENABLED":  "true",
			})),
		)
		if err != nil {
			t.Fatalf("Resolve with env vars failed: %v", err)
		}
		if !envOnlyConfig.ServicePortal.HTTPCacheServicePortalEnabled {
			t.Errorf("ServicePortal.HTTPCacheServicePortalEnabled = false, want true from env var")
		}
		if !envOnlyConfig.ServicePortal.OCICacheServicePortalEnabled {
			t.Errorf("ServicePortal.OCICacheServicePortalEnabled = false, want true from env var")
		}

		// Precedence: CLI flag > env var > ConfigMap > default.
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: "eval-runner-config"},
			Data: map[string]string{
				configkeys.ConfigMapKeyHTTPCacheServicePortalEnabled: "false",
				configkeys.ConfigMapKeyOCICacheServicePortalEnabled:  "true",
			},
		}
		flagSet := mustFlagSet(t,
			"--http-cache-service-portal-enabled=true",
			"--oci-cache-service-portal-enabled=false",
		)
		resolvedConfig, err := Resolve(
			configMap,
			options.WithFlagSet(flagSet),
			options.WithLookupEnv(mapEnvLookup(map[string]string{
				"EVALRUNNER_HTTP_CACHE_SERVICE_PORTAL_ENABLED": "false",
				"EVALRUNNER_OCI_CACHE_SERVICE_PORTAL_ENABLED":  "true",
			})),
		)
		if err != nil {
			t.Fatalf("Resolve with flags, env vars, and ConfigMap failed: %v", err)
		}
		if !resolvedConfig.ServicePortal.HTTPCacheServicePortalEnabled {
			t.Errorf("ServicePortal.HTTPCacheServicePortalEnabled = false, want true (CLI flag overrides env var and ConfigMap)")
		}
		if resolvedConfig.ServicePortal.OCICacheServicePortalEnabled {
			t.Errorf("ServicePortal.OCICacheServicePortalEnabled = true, want false (CLI flag overrides env var and ConfigMap)")
		}
	})
}

func TestDefaultModelConfig(t *testing.T) {
	cfg := DefaultModelConfig()
	if cfg.Prices == nil {
		t.Fatal("expected non-nil default Prices")
	}
	if cfg.PriceSources == nil {
		t.Fatal("expected non-nil default PriceSources")
	}
	if cfg.PricesDisabled {
		t.Errorf("expected PricesDisabled to be false by default")
	}
	if cfg.DefaultModel != "" {
		t.Errorf("expected empty DefaultModel by default, got %q", cfg.DefaultModel)
	}

	price, source, ok := cfg.LookupPrice("google/gemini-2.5-flash")
	if !ok || source != v1alpha1.CostSourceDefault {
		t.Errorf("LookupPrice for default model failed: got price=%+v, source=%v, ok=%v", price, source, ok)
	}

	disabledCfg := ModelConfig{PricesDisabled: true}
	_, _, okDisabled := disabledCfg.LookupPrice("google/gemini-2.5-flash")
	if okDisabled {
		t.Errorf("expected ok=false when PricesDisabled is true")
	}
}

func TestDefaultGitHubConfig(t *testing.T) {
	cfg := DefaultGitHubConfig()
	if cfg.TokenSecret != DefaultGitHubTokenSecret {
		t.Errorf("TokenSecret = %q, want %q", cfg.TokenSecret, DefaultGitHubTokenSecret)
	}
	if cfg.AppSecret != "" {
		t.Errorf("AppSecret = %q, want empty", cfg.AppSecret)
	}
	if cfg.InconclusivePolicy != DefaultInconclusivePolicy {
		t.Errorf("InconclusivePolicy = %q, want %q", cfg.InconclusivePolicy, DefaultInconclusivePolicy)
	}
	if cfg.UIBaseURL != "" {
		t.Errorf("UIBaseURL = %q, want empty", cfg.UIBaseURL)
	}
	if cfg.CommandUsers != nil {
		t.Errorf("CommandUsers = %v, want nil", cfg.CommandUsers)
	}
	if cfg.RateLimitFloorPercent != syncer.DefaultRateFloorPercent {
		t.Errorf("RateLimitFloorPercent = %d, want %d", cfg.RateLimitFloorPercent, syncer.DefaultRateFloorPercent)
	}
}

func TestConfigReloader_GCSRebuiltOnReloadRetainsCacheDirectory(t *testing.T) {
	emulator := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/o") {
			w.Header().Set("Content-Type", "application/json")
			if _, err := w.Write([]byte(`{"items": []}`)); err != nil {
				t.Errorf("failed to write emulator response: %v", err)
			}
			return
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	defer emulator.Close()
	t.Setenv("STORAGE_EMULATOR_HOST", strings.TrimPrefix(emulator.URL, "http://"))

	ctx := t.Context()
	resolveOpts := []options.ResolveOption{
		options.WithFlagSet(mustFlagSet(t, "--artifact-cache-directory=/tmp/custom-artifact-cache")),
		options.WithoutEnv(),
	}
	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
	}
	initialConfig, err := Resolve(initialCM, resolveOpts...)
	if err != nil {
		t.Fatalf("Resolve: %v", err)
	}

	initialSink, err := sinkconfig.NewArtifactSink(ctx, initialConfig.ArtifactConfig())
	if err != nil {
		t.Fatalf("NewArtifactSink: %v", err)
	}
	reloadableSink := artifacts.NewReloadableSink(initialSink)
	defer func() {
		if closeError := reloadableSink.Close(); closeError != nil {
			t.Errorf("error closing reloadableSink: %v", closeError)
		}
	}()

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		ReloadableSink: reloadableSink,
		InitialConfig:  &initialConfig,
	})

	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName, ResourceVersion: "2"},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "reloaded-eval-bucket",
		},
	}
	if err := reloader.ReloadWait(ctx, updatedCM); err != nil {
		t.Fatalf("ReloadWait: %v", err)
	}

	currentSink := reloadableSink.Current()
	gcsSink, ok := currentSink.(*gcs.GCSSink)
	if !ok {
		t.Fatalf("expected *gcs.GCSSink, got %T", currentSink)
	}
	if gcsSink.CacheDirectory() != "/tmp/custom-artifact-cache" {
		t.Errorf("expected CacheDirectory %q, got %q", "/tmp/custom-artifact-cache", gcsSink.CacheDirectory())
	}
}

func TestResolveConfig_GCPProjectFolderAndBilling(t *testing.T) {
	t.Run("defaults are empty", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GCPProjectParentFolderID != "" || cfg.GCPProjectBillingAccountID != "" {
			t.Errorf("expected empty folder/billing defaults, got (%q, %q)", cfg.GCPProjectParentFolderID, cfg.GCPProjectBillingAccountID)
		}
	})

	t.Run("configmap trims values and passes strict config", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectParentFolderID:   " 123456789012 ",
				ConfigMapKeyGCPProjectBillingAccountID: " 012345-6789AB-CDEF01 ",
			},
		}
		cfg, err := resolveWithFlags(t, configMap, "--strict-config")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GCPProjectParentFolderID != "123456789012" {
			t.Errorf("GCPProjectParentFolderID = %q, want %q", cfg.GCPProjectParentFolderID, "123456789012")
		}
		if cfg.GCPProjectBillingAccountID != "012345-6789AB-CDEF01" {
			t.Errorf("GCPProjectBillingAccountID = %q, want %q", cfg.GCPProjectBillingAccountID, "012345-6789AB-CDEF01")
		}
	})

	t.Run("configmap disabled sentinel clears values", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectParentFolderID:   ConfigSentinelDisabled,
				ConfigMapKeyGCPProjectBillingAccountID: ConfigSentinelDisabled,
			},
		}
		cfg, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GCPProjectParentFolderID != "" || cfg.GCPProjectBillingAccountID != "" {
			t.Errorf("expected empty folder/billing for sentinel, got (%q, %q)", cfg.GCPProjectParentFolderID, cfg.GCPProjectBillingAccountID)
		}
	})

	t.Run("explicit flags override configmap", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectParentFolderID:   "cm-folder-id",
				ConfigMapKeyGCPProjectBillingAccountID: "cm-billing-id",
			},
		}
		cfg, err := resolveWithFlags(t, configMap,
			"--gcp-project-parent-folder-id= flag-folder-id ",
			"--gcp-project-billing-account-id= flag-billing-id ",
		)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cfg.GCPProjectParentFolderID != "flag-folder-id" {
			t.Errorf("GCPProjectParentFolderID = %q, want %q", cfg.GCPProjectParentFolderID, "flag-folder-id")
		}
		if cfg.GCPProjectBillingAccountID != "flag-billing-id" {
			t.Errorf("GCPProjectBillingAccountID = %q, want %q", cfg.GCPProjectBillingAccountID, "flag-billing-id")
		}
	})

	t.Run("explicit empty or sentinel flags clear configmap values", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectParentFolderID:   "cm-folder-id",
				ConfigMapKeyGCPProjectBillingAccountID: "cm-billing-id",
			},
		}
		for _, value := range []string{"", "   ", ConfigSentinelDisabled} {
			cfg, err := resolveWithFlags(t, configMap,
				"--gcp-project-parent-folder-id="+value,
				"--gcp-project-billing-account-id="+value,
			)
			if err != nil {
				t.Fatalf("unexpected error for flag value %q: %v", value, err)
			}
			if cfg.GCPProjectParentFolderID != "" || cfg.GCPProjectBillingAccountID != "" {
				t.Errorf("expected empty folder/billing for flag value %q, got (%q, %q)", value, cfg.GCPProjectParentFolderID, cfg.GCPProjectBillingAccountID)
			}
		}
	})
}

func TestResolveConfig_GCPProjectPool(t *testing.T) {
	t.Run("default is empty", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(cfg.GCPProjectPool) != 0 {
			t.Errorf("expected empty GCPProjectPool default, got %v", cfg.GCPProjectPool)
		}
	})

	t.Run("configmap trims, deduplicates, and passes strict config", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectPool: " proj-a , proj-b,proj-a, , proj-c ",
			},
		}
		cfg, err := resolveWithFlags(t, configMap, "--strict-config")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"proj-a", "proj-b", "proj-c"}
		if !reflect.DeepEqual(cfg.GCPProjectPool, want) {
			t.Errorf("GCPProjectPool = %v, want %v", cfg.GCPProjectPool, want)
		}
	})

	t.Run("configmap disabled sentinel clears pool", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectPool: ConfigSentinelDisabled,
			},
		}
		cfg, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(cfg.GCPProjectPool) != 0 {
			t.Errorf("expected empty pool for sentinel, got %v", cfg.GCPProjectPool)
		}
	})

	t.Run("explicit flag overrides and clears configmap", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectPool: "cm-proj-1,cm-proj-2",
			},
		}
		cfg, err := resolveWithFlags(t, configMap, "--gcp-project-pool= flag-proj-1 , flag-proj-2 , flag-proj-1 ")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"flag-proj-1", "flag-proj-2"}
		if !reflect.DeepEqual(cfg.GCPProjectPool, want) {
			t.Errorf("GCPProjectPool = %v, want %v", cfg.GCPProjectPool, want)
		}

		for _, clearValue := range []string{"", "   ", ConfigSentinelDisabled} {
			clearedCfg, err := resolveWithFlags(t, configMap, "--gcp-project-pool="+clearValue)
			if err != nil {
				t.Fatalf("unexpected error for flag value %q: %v", clearValue, err)
			}
			if len(clearedCfg.GCPProjectPool) != 0 {
				t.Errorf("expected empty pool for flag value %q, got %v", clearValue, clearedCfg.GCPProjectPool)
			}
		}
	})
}

func TestResolveConfig_GCPProjectTaskRoles(t *testing.T) {
	t.Run("default is roles/editor", func(t *testing.T) {
		cfg, err := Resolve(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"roles/editor"}
		if !reflect.DeepEqual(cfg.GCPProjectTaskRoles, want) {
			t.Errorf("GCPProjectTaskRoles = %v, want %v", cfg.GCPProjectTaskRoles, want)
		}
	})

	t.Run("configmap parses comma-separated roles and passes strict config", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectTaskRoles: " roles/viewer , roles/storage.admin,roles/viewer, , roles/compute.admin ",
			},
		}
		cfg, err := resolveWithFlags(t, configMap, "--strict-config")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"roles/viewer", "roles/storage.admin", "roles/compute.admin"}
		if !reflect.DeepEqual(cfg.GCPProjectTaskRoles, want) {
			t.Errorf("GCPProjectTaskRoles = %v, want %v", cfg.GCPProjectTaskRoles, want)
		}
	})

	t.Run("configmap disabled sentinel clears roles", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectTaskRoles: ConfigSentinelDisabled,
			},
		}
		cfg, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if len(cfg.GCPProjectTaskRoles) != 0 {
			t.Errorf("expected empty roles for sentinel, got %v", cfg.GCPProjectTaskRoles)
		}
	})

	t.Run("explicit flag overrides and clears configmap", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyGCPProjectTaskRoles: "roles/viewer",
			},
		}
		cfg, err := resolveWithFlags(t, configMap, "--gcp-project-task-roles= roles/container.admin , roles/iam.serviceAccountUser , roles/container.admin ")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		want := []string{"roles/container.admin", "roles/iam.serviceAccountUser"}
		if !reflect.DeepEqual(cfg.GCPProjectTaskRoles, want) {
			t.Errorf("GCPProjectTaskRoles = %v, want %v", cfg.GCPProjectTaskRoles, want)
		}

		for _, clearValue := range []string{"", "   ", ConfigSentinelDisabled} {
			clearedCfg, err := resolveWithFlags(t, configMap, "--gcp-project-task-roles="+clearValue)
			if err != nil {
				t.Fatalf("unexpected error for flag value %q: %v", clearValue, err)
			}
			if len(clearedCfg.GCPProjectTaskRoles) != 0 {
				t.Errorf("expected empty roles for flag value %q, got %v", clearValue, clearedCfg.GCPProjectTaskRoles)
			}
		}
	})
}

func mapEnvLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, found := values[key]
		return value, found
	}
}

func TestOptions_InitDefaults(t *testing.T) {
	var controllerOptions Options
	if err := options.InitDefaults(&controllerOptions); err != nil {
		t.Fatalf("options.InitDefaults(Options) failed: %v", err)
	}

	var clusterConfig ClusterConfig
	if err := options.InitDefaults(&clusterConfig); err != nil {
		t.Fatalf("options.InitDefaults(ClusterConfig) failed: %v", err)
	}

	var servicePortalOptions ServicePortalOptions
	if err := options.InitDefaults(&servicePortalOptions); err != nil {
		t.Fatalf("options.InitDefaults(ServicePortalOptions) failed: %v", err)
	}

	defaultConfig := DefaultClusterConfig()
	if !reflect.DeepEqual(clusterConfig, defaultConfig) {
		t.Errorf("options.InitDefaults(ClusterConfig) = %+v, want %+v", clusterConfig, defaultConfig)
	}

	resolvedFromOptions := controllerOptions.ToClusterConfig()
	if !reflect.DeepEqual(resolvedFromOptions, defaultConfig) {
		t.Errorf("Options.InitDefaults().ToClusterConfig() = %+v, want %+v", resolvedFromOptions, defaultConfig)
	}

	if !reflect.DeepEqual(servicePortalOptions, defaultConfig.ServicePortal) {
		t.Errorf("options.InitDefaults(ServicePortalOptions) = %+v, want %+v", servicePortalOptions, defaultConfig.ServicePortal)
	}

	if clusterConfig.ArtifactCacheDirectory != configkeys.DefaultArtifactCacheDirectory {
		t.Errorf("ArtifactCacheDirectory = %q, want %q", clusterConfig.ArtifactCacheDirectory, configkeys.DefaultArtifactCacheDirectory)
	}
	if clusterConfig.ArtifactMaxUploadBytes != gcs.DefaultMaxUploadBytes {
		t.Errorf("ArtifactMaxUploadBytes = %d, want %d", clusterConfig.ArtifactMaxUploadBytes, gcs.DefaultMaxUploadBytes)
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

func TestOptions_DeterministicBindings(t *testing.T) {
	const (
		bucket           = "gs://eval-artifacts-bucket"
		artifactDir      = "/var/lib/eval-artifacts"
		cacheDirectory   = "/var/cache/eval-artifacts"
		wiProvider       = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/g"
		sandboxdImage    = "gcr.io/example/sandboxd:v9"
		uiBaseURL        = "https://ui.eval-runner.example.com"
		portalController = "service-portal.example.com:8443"
		portalCAFile     = "/etc/portal/ca.crt"
		portalTokenFile  = "/var/run/secrets/portal/token"
		portalModelURL   = "https://model-gateway.example.com/v1"
	)

	assertResolved := func(t *testing.T, resolved ClusterConfig) {
		t.Helper()
		if resolved.ArtifactBucket != bucket {
			t.Errorf("ArtifactBucket = %q, want %q", resolved.ArtifactBucket, bucket)
		}
		if resolved.ArtifactDir != artifactDir {
			t.Errorf("ArtifactDir = %q, want %q", resolved.ArtifactDir, artifactDir)
		}
		if resolved.ArtifactCacheDirectory != cacheDirectory {
			t.Errorf("ArtifactCacheDirectory = %q, want %q", resolved.ArtifactCacheDirectory, cacheDirectory)
		}
		if resolved.GCPWorkloadIdentityProvider != wiProvider {
			t.Errorf("GCPWorkloadIdentityProvider = %q, want %q", resolved.GCPWorkloadIdentityProvider, wiProvider)
		}
		if resolved.ArtifactMaxUploadBytes != 2048 {
			t.Errorf("ArtifactMaxUploadBytes = %d, want 2048", resolved.ArtifactMaxUploadBytes)
		}
		if resolved.DiscoveryDeadline != 12*time.Minute {
			t.Errorf("DiscoveryDeadline = %v, want 12m", resolved.DiscoveryDeadline)
		}
		if resolved.ExecutionDeadline != 45*time.Minute {
			t.Errorf("ExecutionDeadline = %v, want 45m", resolved.ExecutionDeadline)
		}
		if resolved.TaskGracePeriod != 90*time.Second {
			t.Errorf("TaskGracePeriod = %v, want 90s", resolved.TaskGracePeriod)
		}
		if resolved.PollProgressInterval != 5*time.Second {
			t.Errorf("PollProgressInterval = %v, want 5s", resolved.PollProgressInterval)
		}
		if resolved.MaxParallelTasks != 9 {
			t.Errorf("MaxParallelTasks = %d, want 9", resolved.MaxParallelTasks)
		}
		if resolved.MaxParallelKindSandboxes != 5 {
			t.Errorf("MaxParallelKindSandboxes = %d, want 5", resolved.MaxParallelKindSandboxes)
		}
		if resolved.GitHub.TokenSecret != "custom-github-token" {
			t.Errorf("GitHub.TokenSecret = %q, want custom-github-token", resolved.GitHub.TokenSecret)
		}
		if resolved.GitHub.AppSecret != "custom-github-app" {
			t.Errorf("GitHub.AppSecret = %q, want custom-github-app", resolved.GitHub.AppSecret)
		}
		if resolved.GitHub.UIBaseURL != uiBaseURL {
			t.Errorf("GitHub.UIBaseURL = %q, want %q", resolved.GitHub.UIBaseURL, uiBaseURL)
		}
		if resolved.GitHub.InconclusivePolicy != configkeys.InconclusivePolicyFailure {
			t.Errorf("GitHub.InconclusivePolicy = %q, want failure", resolved.GitHub.InconclusivePolicy)
		}
		if !reflect.DeepEqual(resolved.GitHub.CommandUsers, []string{"alice", "bob"}) {
			t.Errorf("GitHub.CommandUsers = %v, want [alice bob]", resolved.GitHub.CommandUsers)
		}
		if resolved.GitHub.RateLimitFloorPercent != 25 {
			t.Errorf("GitHub.RateLimitFloorPercent = %d, want 25", resolved.GitHub.RateLimitFloorPercent)
		}
		if resolved.SandboxdImage != sandboxdImage {
			t.Errorf("SandboxdImage = %q, want %q", resolved.SandboxdImage, sandboxdImage)
		}
		if resolved.ComparisonTTL != 48*time.Hour {
			t.Errorf("ComparisonTTL = %v, want 48h", resolved.ComparisonTTL)
		}
		if resolved.AffinityMode != configkeys.AffinityModePrune {
			t.Errorf("AffinityMode = %q, want prune", resolved.AffinityMode)
		}
		if !reflect.DeepEqual(resolved.SandboxEgressHosts, []string{"api.example.com", "pkg.example.org"}) {
			t.Errorf("SandboxEgressHosts = %v, want [api.example.com pkg.example.org]", resolved.SandboxEgressHosts)
		}
		if resolved.Model.DefaultModel != "gemini-2.5-pro" {
			t.Errorf("Model.DefaultModel = %q, want gemini-2.5-pro", resolved.Model.DefaultModel)
		}
		if resolved.DefaultCohort != "nightly" {
			t.Errorf("DefaultCohort = %q, want nightly", resolved.DefaultCohort)
		}
		if resolved.DefaultBatchSize != 16 {
			t.Errorf("DefaultBatchSize = %d, want 16", resolved.DefaultBatchSize)
		}
		if resolved.DefaultMaxSamplesPerTask != 128 {
			t.Errorf("DefaultMaxSamplesPerTask = %d, want 128", resolved.DefaultMaxSamplesPerTask)
		}
		if resolved.DefaultBudgetUSD == nil || *resolved.DefaultBudgetUSD != 12.5 {
			t.Errorf("DefaultBudgetUSD = %v, want 12.5", resolved.DefaultBudgetUSD)
		}
		if resolved.HeadTopUpInterval != 2*time.Hour {
			t.Errorf("HeadTopUpInterval = %v, want 2h", resolved.HeadTopUpInterval)
		}
		if resolved.HeadTargetCIHalfWidth != 0.08 {
			t.Errorf("HeadTargetCIHalfWidth = %v, want 0.08", resolved.HeadTargetCIHalfWidth)
		}
		if resolved.HeadMaxSamplesPerTask != 96 {
			t.Errorf("HeadMaxSamplesPerTask = %d, want 96", resolved.HeadMaxSamplesPerTask)
		}
		if resolved.LsRemoteInterval != 30*time.Second {
			t.Errorf("LsRemoteInterval = %v, want 30s", resolved.LsRemoteInterval)
		}
		if resolved.FullReconcileInterval != 90*time.Minute {
			t.Errorf("FullReconcileInterval = %v, want 90m", resolved.FullReconcileInterval)
		}
		if resolved.GCPProjectParentFolderID != "1234567890" {
			t.Errorf("GCPProjectParentFolderID = %q, want 1234567890", resolved.GCPProjectParentFolderID)
		}
		if resolved.GCPProjectBillingAccountID != "012345-6789AB-CDEF01" {
			t.Errorf("GCPProjectBillingAccountID = %q, want 012345-6789AB-CDEF01", resolved.GCPProjectBillingAccountID)
		}
		if !reflect.DeepEqual(resolved.GCPProjectPool, []string{"proj-a", "proj-b"}) {
			t.Errorf("GCPProjectPool = %v, want [proj-a proj-b]", resolved.GCPProjectPool)
		}
		if !reflect.DeepEqual(resolved.GCPProjectTaskRoles, []string{"roles/viewer", "roles/logging.logWriter"}) {
			t.Errorf("GCPProjectTaskRoles = %v, want [roles/viewer roles/logging.logWriter]", resolved.GCPProjectTaskRoles)
		}
		if resolved.ServicePortal.ControllerAddress != portalController {
			t.Errorf("ServicePortal.ControllerAddress = %q, want %q", resolved.ServicePortal.ControllerAddress, portalController)
		}
		if resolved.ServicePortal.CAFile != portalCAFile {
			t.Errorf("ServicePortal.CAFile = %q, want %q", resolved.ServicePortal.CAFile, portalCAFile)
		}
		if resolved.ServicePortal.TokenFile != portalTokenFile {
			t.Errorf("ServicePortal.TokenFile = %q, want %q", resolved.ServicePortal.TokenFile, portalTokenFile)
		}
		if !reflect.DeepEqual(resolved.ServicePortal.AllowedHosts, []string{"github.com", "*.googleapis.com"}) {
			t.Errorf("ServicePortal.AllowedHosts = %v, want [github.com *.googleapis.com]", resolved.ServicePortal.AllowedHosts)
		}
		if !reflect.DeepEqual(resolved.ServicePortal.AllowedHTTPHosts, []string{"deb.debian.org"}) {
			t.Errorf("ServicePortal.AllowedHTTPHosts = %v, want [deb.debian.org]", resolved.ServicePortal.AllowedHTTPHosts)
		}
		if resolved.ServicePortal.ModelBaseURL != portalModelURL {
			t.Errorf("ServicePortal.ModelBaseURL = %q, want %q", resolved.ServicePortal.ModelBaseURL, portalModelURL)
		}
		if !resolved.ServicePortal.GoProxyServicePortalEnabled {
			t.Errorf("ServicePortal.GoProxyServicePortalEnabled = false, want true")
		}
		if !resolved.ServicePortal.RegistryServicePortalEnabled {
			t.Errorf("ServicePortal.RegistryServicePortalEnabled = false, want true")
		}
		if resolved.ServicePortal.ServicePortalsNamespace != "custom-portals" {
			t.Errorf("ServicePortal.ServicePortalsNamespace = %q, want custom-portals", resolved.ServicePortal.ServicePortalsNamespace)
		}
	}

	t.Run("CLI flags", func(t *testing.T) {
		flagSet := flag.NewFlagSet("controller-flags", flag.ContinueOnError)
		flagSet.SetOutput(io.Discard)
		arguments := []string{
			"--artifact-bucket=" + bucket,
			"--artifact-dir=" + artifactDir,
			"--artifact-cache-directory=" + cacheDirectory,
			"--gcp-workload-identity-provider=" + wiProvider,
			"--artifact-max-upload-bytes=2048",
			"--discovery-deadline=12m",
			"--execution-deadline=45m",
			"--task-grace-period=90s",
			"--poll-progress-interval=5s",
			"--max-parallel-tasks=9",
			"--max-parallel-kind-sandboxes=5",
			"--github-token-secret=custom-github-token",
			"--github-app-secret=custom-github-app",
			"--ui-base-url=" + uiBaseURL + "/",
			"--inconclusive-policy=FAILURE",
			"--command-users=alice, bob",
			"--rate-limit-floor-percent=25",
			"--sandboxd-image=" + sandboxdImage,
			"--comparison-ttl=48h",
			"--affinity-mode=PRUNE",
			"--sandbox-egress-hosts=api.example.com, pkg.example.org",
			"--default-model=gemini-2.5-pro",
			"--default-cohort=nightly",
			"--default-batch-size=16",
			"--default-max-samples-per-task=128",
			"--default-budget-usd=12.5",
			"--head-top-up-interval=2h",
			"--head-target-ci-half-width=0.08",
			"--head-max-samples-per-task=96",
			"--ls-remote-interval=30s",
			"--full-reconcile-interval=90m",
			"--gcp-project-parent-folder-id=1234567890",
			"--gcp-project-billing-account-id=012345-6789AB-CDEF01",
			"--gcp-project-pool=proj-a,proj-b",
			"--gcp-project-task-roles=roles/viewer,roles/logging.logWriter",
			"--service-portal-controller-address=" + portalController,
			"--service-portal-controller-ca-file=" + portalCAFile,
			"--service-portal-token-file=" + portalTokenFile,
			"--service-portal-allowed-hosts=github.com,*.googleapis.com",
			"--service-portal-allowed-http-hosts=deb.debian.org",
			"--service-portal-model-base-url=" + portalModelURL,
			"--goproxy-service-portal-enabled=true",
			"--registry-service-portal-enabled=true",
			"--service-portals-namespace=custom-portals",
		}
		resolved, err := Parse(flagSet, arguments, nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		assertResolved(t, resolved)
	})

	t.Run("EVALRUNNER environment variables", func(t *testing.T) {
		environment := map[string]string{
			"EVALRUNNER_ARTIFACT_BUCKET":                   bucket,
			"EVALRUNNER_ARTIFACT_DIR":                      artifactDir,
			"EVALRUNNER_ARTIFACT_CACHE_DIRECTORY":          cacheDirectory,
			"EVALRUNNER_GCP_WORKLOAD_IDENTITY_PROVIDER":    wiProvider,
			"EVALRUNNER_ARTIFACT_MAX_UPLOAD_BYTES":         "2048",
			"EVALRUNNER_DISCOVERY_DEADLINE":                "12m",
			"EVALRUNNER_EXECUTION_DEADLINE":                "45m",
			"EVALRUNNER_TASK_GRACE_PERIOD":                 "90s",
			"EVALRUNNER_POLL_PROGRESS_INTERVAL":            "5s",
			"EVALRUNNER_MAX_PARALLEL_TASKS":                "9",
			"EVALRUNNER_MAX_PARALLEL_KIND_SANDBOXES":       "5",
			"EVALRUNNER_GITHUB_TOKEN_SECRET":               "custom-github-token",
			"EVALRUNNER_GITHUB_APP_SECRET":                 "custom-github-app",
			"EVALRUNNER_UI_BASE_URL":                       uiBaseURL + "/",
			"EVALRUNNER_INCONCLUSIVE_POLICY":               "failure",
			"EVALRUNNER_COMMAND_USERS":                     "alice,bob",
			"EVALRUNNER_RATE_LIMIT_FLOOR_PERCENT":          "25",
			"EVALRUNNER_SANDBOXD_IMAGE":                    sandboxdImage,
			"EVALRUNNER_COMPARISON_TTL":                    "48h",
			"EVALRUNNER_AFFINITY_MODE":                     "prune",
			"EVALRUNNER_SANDBOX_EGRESS_HOSTS":              "api.example.com,pkg.example.org",
			"EVALRUNNER_DEFAULT_MODEL":                     "gemini-2.5-pro",
			"EVALRUNNER_DEFAULT_COHORT":                    "nightly",
			"EVALRUNNER_DEFAULT_BATCH_SIZE":                "16",
			"EVALRUNNER_DEFAULT_MAX_SAMPLES_PER_TASK":      "128",
			"EVALRUNNER_DEFAULT_BUDGET_USD":                "12.5",
			"EVALRUNNER_HEAD_TOP_UP_INTERVAL":              "2h",
			"EVALRUNNER_HEAD_TARGET_CI_HALF_WIDTH":         "0.08",
			"EVALRUNNER_HEAD_MAX_SAMPLES_PER_TASK":         "96",
			"EVALRUNNER_LS_REMOTE_INTERVAL":                "30s",
			"EVALRUNNER_FULL_RECONCILE_INTERVAL":           "90m",
			"EVALRUNNER_GCP_PROJECT_PARENT_FOLDER_ID":      "1234567890",
			"EVALRUNNER_GCP_PROJECT_BILLING_ACCOUNT_ID":    "012345-6789AB-CDEF01",
			"EVALRUNNER_GCP_PROJECT_POOL":                  "proj-a,proj-b",
			"EVALRUNNER_GCP_PROJECT_TASK_ROLES":            "roles/viewer,roles/logging.logWriter",
			"EVALRUNNER_SERVICE_PORTAL_CONTROLLER_ADDRESS": portalController,
			"EVALRUNNER_SERVICE_PORTAL_CONTROLLER_CA_FILE": portalCAFile,
			"EVALRUNNER_SERVICE_PORTAL_TOKEN_FILE":         portalTokenFile,
			"EVALRUNNER_SERVICE_PORTAL_ALLOWED_HOSTS":      "github.com,*.googleapis.com",
			"EVALRUNNER_SERVICE_PORTAL_ALLOWED_HTTP_HOSTS": "deb.debian.org",
			"EVALRUNNER_SERVICE_PORTAL_MODEL_BASE_URL":     portalModelURL,
			"EVALRUNNER_GOPROXY_SERVICE_PORTAL_ENABLED":    "true",
			"EVALRUNNER_REGISTRY_SERVICE_PORTAL_ENABLED":   "true",
			"EVALRUNNER_SERVICE_PORTALS_NAMESPACE":         "custom-portals",
		}
		resolved, err := Resolve(nil, options.WithLookupEnv(mapEnvLookup(environment)))
		if err != nil {
			t.Fatalf("Resolve from env failed: %v", err)
		}
		assertResolved(t, resolved)
	})

	t.Run("ConfigMap keys", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
			Data: map[string]string{
				ConfigMapKeyArtifactBucket:                   bucket,
				ConfigMapKeyArtifactDir:                      artifactDir,
				"artifactCacheDirectory":                     cacheDirectory,
				ConfigMapKeyGCPWorkloadIdentityProvider:      wiProvider,
				ConfigMapKeyArtifactMaxUploadBytes:           "2048",
				ConfigMapKeyDiscoveryDeadline:                "12m",
				ConfigMapKeyExecutionDeadline:                "45m",
				ConfigMapKeyTaskGracePeriod:                  "90s",
				ConfigMapKeyPollProgressInterval:             "5s",
				ConfigMapKeyMaxParallelTasks:                 "9",
				ConfigMapKeyMaxParallelKindSandboxes:         "5",
				ConfigMapKeyGitHubTokenSecret:                "custom-github-token",
				ConfigMapKeyGitHubAppSecret:                  "custom-github-app",
				ConfigMapKeyUIBaseURL:                        uiBaseURL + "/",
				ConfigMapKeyInconclusivePolicy:               "failure",
				ConfigMapKeyCommandUsers:                     "alice, bob",
				configkeys.ConfigMapKeyRateLimitFloorPercent: "25",
				ConfigMapKeySandboxdImage:                    sandboxdImage,
				ConfigMapKeyComparisonTTL:                    "48h",
				ConfigMapKeyAffinityMode:                     "prune",
				ConfigMapKeySandboxEgressHosts:               "api.example.com, pkg.example.org",
				configkeys.ConfigMapKeyDefaultModel:          "gemini-2.5-pro",
				configkeys.ConfigMapKeyDefaultCohort:         "nightly",
				ConfigMapKeyDefaultBatchSize:                 "16",
				ConfigMapKeyDefaultMaxSamplesPerTask:         "128",
				configkeys.ConfigMapKeyDefaultBudgetUSD:      "12.5",
				configkeys.ConfigMapKeyHeadTopUpInterval:     "2h",
				configkeys.ConfigMapKeyHeadTargetCIHalfWidth: "0.08",
				configkeys.ConfigMapKeyHeadMaxSamplesPerTask: "96",
				configkeys.ConfigMapKeyLsRemoteInterval:      "30s",
				configkeys.ConfigMapKeyFullReconcileInterval: "90m",
				ConfigMapKeyGCPProjectParentFolderID:         "1234567890",
				ConfigMapKeyGCPProjectBillingAccountID:       "012345-6789AB-CDEF01",
				ConfigMapKeyGCPProjectPool:                   "proj-a, proj-b",
				ConfigMapKeyGCPProjectTaskRoles:              "roles/viewer, roles/logging.logWriter",
				ConfigMapKeyServicePortalControllerAddress:   portalController,
				ConfigMapKeyServicePortalControllerCAFile:    portalCAFile,
				ConfigMapKeyServicePortalTokenFile:           portalTokenFile,
				ConfigMapKeyServicePortalAllowedHosts:        "github.com, *.googleapis.com",
				ConfigMapKeyServicePortalAllowedHTTPHosts:    "deb.debian.org",
				ConfigMapKeyServicePortalModelBaseURL:        portalModelURL,
				ConfigMapKeyGoProxyServicePortalEnabled:      "true",
				ConfigMapKeyRegistryServicePortalEnabled:     "true",
				ConfigMapKeyServicePortalsNamespace:          "custom-portals",
			},
		}
		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve from ConfigMap failed: %v", err)
		}
		assertResolved(t, resolved)
	})
}

func TestOptions_FourLayerPrecedence(t *testing.T) {
	configMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyArtifactBucket:    "gs://configmap-bucket",
			ConfigMapKeyDiscoveryDeadline: "15m",
			ConfigMapKeyExecutionDeadline: "40m",
			ConfigMapKeyMaxParallelTasks:  "12",
		},
	}
	environment := map[string]string{
		"EVALRUNNER_ARTIFACT_BUCKET":    "gs://env-bucket",
		"EVALRUNNER_DISCOVERY_DEADLINE": "20m",
		"EVALRUNNER_MAX_PARALLEL_TASKS": "8",
	}

	flagSet := flag.NewFlagSet("precedence", flag.ContinueOnError)
	flagSet.SetOutput(io.Discard)
	resolved, err := Parse(
		flagSet,
		[]string{
			"--artifact-bucket=gs://flag-bucket",
			"--max-parallel-tasks=4", // explicitly set to built-in default; must still win over env and ConfigMap
		},
		configMap,
		options.WithLookupEnv(mapEnvLookup(environment)),
	)
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	// Layer 1: explicit CLI flags beat env, ConfigMap, and defaults.
	if resolved.ArtifactBucket != "gs://flag-bucket" {
		t.Errorf("ArtifactBucket = %q, want gs://flag-bucket", resolved.ArtifactBucket)
	}
	if resolved.MaxParallelTasks != DefaultMaxParallelTasks {
		t.Errorf("MaxParallelTasks = %d, want %d (explicit CLI default overrides env/ConfigMap)", resolved.MaxParallelTasks, DefaultMaxParallelTasks)
	}
	// Layer 2: env var beats ConfigMap and defaults.
	if resolved.DiscoveryDeadline != 20*time.Minute {
		t.Errorf("DiscoveryDeadline = %v, want 20m (env overrides ConfigMap)", resolved.DiscoveryDeadline)
	}
	// Layer 3: ConfigMap beats InitDefaults().
	if resolved.ExecutionDeadline != 40*time.Minute {
		t.Errorf("ExecutionDeadline = %v, want 40m (ConfigMap overrides default)", resolved.ExecutionDeadline)
	}
	// Layer 4: unset fields stay at InitDefaults().
	if resolved.TaskGracePeriod != DefaultTaskGracePeriod {
		t.Errorf("TaskGracePeriod = %v, want %v (built-in default)", resolved.TaskGracePeriod, DefaultTaskGracePeriod)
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
			ConfigMapKeyDiscoveryDeadline:    "25m", // overridden by CLI flag
			ConfigMapKeyPollProgressInterval: "30s", // overridden by env var
			ConfigMapKeyMaxParallelTasks:     "10",
			ConfigMapKeyArtifactDir:          t.TempDir(),
			ConfigMapKeyModelPrices:          `{"custom-model":{"inputPer1M":1.25,"outputPer1M":2.5}}`,
			ConfigMapKeyRepositories:         "- name: github.com/org/repo\n  branches: [main]\n",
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
	reloadableSink := artifacts.NewReloadableSink(artifacts.NewInMemorySink())
	defer func() { _ = reloadableSink.Close() }()

	reloader := NewConfigReloader(ConfigReloaderOptions{
		ResolveOptions: resolveOpts,
		Logger:         logr.Discard(),
		ReloadableSink: reloadableSink,
		RunReconciler:  runReconciler,
		CompReconciler: compReconciler,
		InitialConfig:  &initialConfig,
	})

	// 1. Update ConfigMap: change maxParallelTasks, remove modelPrices, disable artifactDir via "none".
	updatedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyMaxParallelTasks: "6",
			ConfigMapKeyArtifactDir:      ConfigSentinelDisabled,
			ConfigMapKeyComparisonTTL:    "12h",
		},
	}
	if err := reloader.ReloadWait(ctx, updatedConfigMap); err != nil {
		t.Fatalf("ReloadWait (valid update) failed: %v", err)
	}

	runConfig := runReconciler.Config
	if runConfig.DiscoveryDeadline != 7*time.Minute {
		t.Errorf("DiscoveryDeadline = %v, want 7m (explicit CLI flag preserved)", runConfig.DiscoveryDeadline)
	}
	if runConfig.PollProgressInterval != 15*time.Second {
		t.Errorf("PollProgressInterval = %v, want 15s (env var preserved)", runConfig.PollProgressInterval)
	}
	if runConfig.MaxParallelTasks != 6 {
		t.Errorf("MaxParallelTasks = %d, want 6", runConfig.MaxParallelTasks)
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
			ConfigMapKeyMaxParallelTasks: "not-a-number",
			ConfigMapKeyComparisonTTL:    "24h",
		},
	}
	if err := reloader.ReloadWait(ctx, malformedConfigMap); err == nil {
		t.Fatalf("expected error on malformed ConfigMap update, got nil")
	}
	afterMalformed := runReconciler.Config
	if afterMalformed.MaxParallelTasks != 6 || afterMalformed.ComparisonTTL != 12*time.Hour {
		t.Errorf("malformed update corrupted active config: MaxParallelTasks=%d ComparisonTTL=%v",
			afterMalformed.MaxParallelTasks, afterMalformed.ComparisonTTL)
	}

	// 3. ConfigMap deletion (nil): ConfigMap-only keys revert to defaults while CLI flag and env var stay active.
	if err := reloader.ReloadWait(ctx, nil); err != nil {
		t.Fatalf("ReloadWait (ConfigMap deletion) failed: %v", err)
	}
	afterDelete := runReconciler.Config
	if afterDelete.MaxParallelTasks != DefaultMaxParallelTasks {
		t.Errorf("after deletion MaxParallelTasks = %d, want default %d", afterDelete.MaxParallelTasks, DefaultMaxParallelTasks)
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
			ConfigMapKeyModelCacheMode:                    "record",
			ConfigMapKeyServicePortalModelCacheBackendURL: "http://model-cache.eval-runner.svc:8090",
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
		Data:       map[string]string{ConfigMapKeyModelCacheMode: "bogus"},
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

	if err := reloader.ReloadWait(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data:       map[string]string{ConfigMapKeyModelCacheMode: "replay"},
	}); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}
	if sessionMessageReconciler.modelCacheMode() != modelcache.ModeReplay {
		t.Errorf("SessionMessageReconciler mode = %q, want replay", sessionMessageReconciler.modelCacheMode())
	}
	if httpHandler.Mode() != modelcache.ModeReplay {
		t.Errorf("HTTPHandler mode = %q, want replay", httpHandler.Mode())
	}
}

func TestResolveConfig_MaxParallelKindSandboxes(t *testing.T) {
	defaults, err := Resolve(nil, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(nil) failed: %v", err)
	}
	if defaults.MaxParallelKindSandboxes != 0 {
		t.Fatalf("default MaxParallelKindSandboxes = %d, want 0 (unset)", defaults.MaxParallelKindSandboxes)
	}

	customCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyMaxParallelTasks:         "32",
			ConfigMapKeyMaxParallelKindSandboxes: "6",
		},
	}
	resolved, err := Resolve(customCM, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(customCM) failed: %v", err)
	}
	if resolved.MaxParallelKindSandboxes != 6 {
		t.Errorf("MaxParallelKindSandboxes = %d, want 6", resolved.MaxParallelKindSandboxes)
	}

	emptyCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
		Data: map[string]string{
			ConfigMapKeyMaxParallelKindSandboxes: "  ",
		},
	}
	resolvedEmpty, err := Resolve(emptyCM, options.WithoutEnv())
	if err != nil {
		t.Fatalf("Resolve(emptyCM) failed: %v", err)
	}
	if resolvedEmpty.MaxParallelKindSandboxes != 0 {
		t.Errorf("MaxParallelKindSandboxes for empty string = %d, want 0", resolvedEmpty.MaxParallelKindSandboxes)
	}

	for _, invalidValue := range []string{"0", "-2", "not-a-number"} {
		t.Run("invalid_"+invalidValue, func(t *testing.T) {
			invalidCM := &corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: "eval-runner", Name: DefaultConfigMapName},
				Data: map[string]string{
					ConfigMapKeyMaxParallelKindSandboxes: invalidValue,
				},
			}
			if _, err := Resolve(invalidCM, options.WithoutEnv()); err == nil {
				t.Fatalf("expected error for maxParallelKindSandboxes=%q, got nil", invalidValue)
			}
		})
	}

	runReconciler := &RunReconciler{Config: defaults}
	reloader := NewConfigReloader(ConfigReloaderOptions{
		Logger:        logr.Discard(),
		RunReconciler: runReconciler,
		InitialConfig: &defaults,
	})
	if err := reloader.ReloadWait(t.Context(), customCM); err != nil {
		t.Fatalf("ReloadWait failed: %v", err)
	}
	if runReconciler.maxParallelKindSandboxes() != 6 {
		t.Errorf("reloaded maxParallelKindSandboxes() = %d, want 6", runReconciler.maxParallelKindSandboxes())
	}
}
