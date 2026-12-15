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
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/gke-labs/eval-runner/pkg/webhook"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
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

func TestRunServerURL_WebhookCreatesAndReadsRunsInSessionServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	if defaultClient, err := newRunClient("", scheme); err != nil || defaultClient != nil {
		t.Fatalf("newRunClient(\"\") = (%v, %v), want (nil, nil)", defaultClient, err)
	}

	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path: filepath.Join(t.TempDir(), "sessions.db"),
	})
	if err != nil {
		t.Fatalf("sessionserver.OpenStore failed: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })

	sessionHTTPServer := httptest.NewServer(sessionserver.NewServer(store))
	t.Cleanup(sessionHTTPServer.Close)

	const (
		namespace     = "eval-runner"
		webhookSecret = "test-webhook-secret"
		baseSHA       = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
		headSHA1      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		headSHA2      = "cccccccccccccccccccccccccccccccccccccccc"
	)

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithStatusSubresource(&v1alpha1.Comparison{}).
		WithObjects(
			&corev1.ConfigMap{
				ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: webhook.DefaultConfigMapName},
				Data: map[string]string{
					"runServerURL":        sessionHTTPServer.URL,
					"defaultModel":        "mockllm/model",
					"webhookRepositories": "gke-labs/eval-runner",
				},
			},
			&corev1.Secret{
				ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: webhook.DefaultGitHubWebhookSecret},
				Data: map[string][]byte{
					"webhook-secret": []byte(webhookSecret),
				},
			},
		).
		Build()

	configMap, err := webhook.LoadClusterConfig(ctx, kubeClient, namespace, webhook.DefaultConfigMapName)
	if err != nil {
		t.Fatalf("LoadClusterConfig failed: %v", err)
	}
	cfg, err := webhook.Resolve(configMap, options.WithoutEnv())
	if err != nil {
		t.Fatalf("webhook.Resolve failed: %v", err)
	}
	runClient, err := newRunClient(cfg.RunServerURL, scheme)
	if err != nil {
		t.Fatalf("newRunClient failed: %v", err)
	}
	cfg.Client = kubeClient
	cfg.RunClient = runClient

	sendPullRequest := func(pullRequestNumber int, headSHA string) {
		t.Helper()
		server := webhook.NewServer(cfg)
		server.Start()
		payload, marshalErr := json.Marshal(webhook.GitHubPullRequestEvent{
			Action: webhook.ActionOpened,
			Number: pullRequestNumber,
			PullRequest: webhook.GitHubPullRequestData{
				Number: pullRequestNumber,
				State:  "open",
				Head:   webhook.GitHubCommitRef{SHA: headSHA, Ref: "feature"},
				Base:   webhook.GitHubCommitRef{SHA: baseSHA, Ref: "main"},
			},
			Repository: webhook.GitHubRepository{
				Name:          "eval-runner",
				FullName:      "gke-labs/eval-runner",
				CloneURL:      "https://github.com/gke-labs/eval-runner.git",
				DefaultBranch: "main",
			},
		})
		if marshalErr != nil {
			t.Fatalf("json.Marshal failed: %v", marshalErr)
		}
		request := httptest.NewRequest(http.MethodPost, "/webhook", bytes.NewReader(payload))
		request.Header.Set(webhook.HeaderGitHubEvent, webhook.EventPullRequest)
		request.Header.Set(webhook.HeaderHubSignature256, webhook.ComputeSignature(payload, []byte(webhookSecret)))
		recorder := httptest.NewRecorder()
		server.ServeHTTP(recorder, request)
		server.Stop()
		if recorder.Code != http.StatusOK {
			t.Fatalf("webhook POST PR #%d status = %d, body = %q", pullRequestNumber, recorder.Code, recorder.Body.String())
		}
	}

	// 1. First PR creates candidate + baseline Runs in sessionserver and Comparison in kube-apiserver.
	sendPullRequest(42, headSHA1)

	var kubeRuns v1alpha1.RunList
	if err := kubeClient.List(ctx, &kubeRuns, client.InNamespace(namespace)); err != nil {
		t.Fatalf("kubeClient.List(Run) failed: %v", err)
	}
	if len(kubeRuns.Items) != 0 {
		t.Fatalf("expected 0 Runs in kube-apiserver, got %d", len(kubeRuns.Items))
	}

	var firstComparison v1alpha1.Comparison
	if err := kubeClient.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      consumer.ComparisonName("gke-labs/eval-runner", 42, false),
	}, &firstComparison); err != nil {
		t.Fatalf("Comparison for PR #42 not found in kube-apiserver: %v", err)
	}

	var baselineRun, candidateRun v1alpha1.Run
	if err := runClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: firstComparison.Spec.Baseline.Run}, &baselineRun); err != nil {
		t.Fatalf("baseline Run %s not found in sessionserver: %v", firstComparison.Spec.Baseline.Run, err)
	}
	if err := runClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: firstComparison.Spec.Candidate.Run}, &candidateRun); err != nil {
		t.Fatalf("candidate Run %s not found in sessionserver: %v", firstComparison.Spec.Candidate.Run, err)
	}

	// 2. Mark baseline Run completed in sessionserver and verify a second PR reads and reuses it from sessionserver.
	baselineRun.Status.Phase = v1alpha1.RunPhaseCompleted
	if err := runClient.Status().Update(ctx, &baselineRun); err != nil {
		t.Fatalf("runClient.Status().Update(baselineRun) failed: %v", err)
	}

	sendPullRequest(43, headSHA2)

	var secondComparison v1alpha1.Comparison
	if err := kubeClient.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      consumer.ComparisonName("gke-labs/eval-runner", 43, false),
	}, &secondComparison); err != nil {
		t.Fatalf("Comparison for PR #43 not found in kube-apiserver: %v", err)
	}
	if secondComparison.Spec.Baseline.Run != baselineRun.Name {
		t.Errorf("PR #43 Baseline.Run = %q, want reused %q", secondComparison.Spec.Baseline.Run, baselineRun.Name)
	}

	var sessionRuns v1alpha1.RunList
	if err := runClient.List(ctx, &sessionRuns, client.InNamespace(namespace)); err != nil {
		t.Fatalf("runClient.List(Run) failed: %v", err)
	}
	if len(sessionRuns.Items) != 3 {
		t.Errorf("expected 3 Runs in sessionserver (1 reused baseline + 2 candidates), got %d", len(sessionRuns.Items))
	}
	if err := kubeClient.List(ctx, &kubeRuns, client.InNamespace(namespace)); err != nil {
		t.Fatalf("kubeClient.List(Run) failed: %v", err)
	}
	if len(kubeRuns.Items) != 0 {
		t.Errorf("expected 0 Runs in kube-apiserver after PR #43, got %d", len(kubeRuns.Items))
	}
}
