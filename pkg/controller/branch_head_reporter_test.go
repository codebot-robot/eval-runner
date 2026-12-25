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
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/github"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
)

func TestBranchHeadReporting_Lifecycle(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	parentTime := now.Add(-1 * time.Hour)

	parentRate := 10.0 / 16.0
	parentRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-parent111",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "parent1111111",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: parentTime.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "parent1111111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     16,
					Successes:   10,
					SuccessRate: &parentRate,
				},
			},
		},
	}

	headRate := 10.0 / 16.0
	seedRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-head222",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "head2222222",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "head2222222",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     16,
					Successes:   10,
					SuccessRate: &headRate,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(parentRun, seedRun).
		WithStatusSubresource(parentRun, seedRun).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	// 1. Seed Run completes -> check run created on the commit with title format
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-head222"}}
	_, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 check run created, got %d", len(checkRuns))
	}
	cr := checkRuns[0]
	if cr.Name != github.CheckRunName {
		t.Errorf("cr.Name = %q, want %q", cr.Name, github.CheckRunName)
	}
	if cr.HeadSHA != "head2222222" {
		t.Errorf("cr.HeadSHA = %q, want head2222222", cr.HeadSHA)
	}
	if cr.Status != "completed" {
		t.Errorf("cr.Status = %q, want completed", cr.Status)
	}
	if cr.Conclusion != "success" {
		t.Errorf("cr.Conclusion = %q, want success", cr.Conclusion)
	}
	// Title format: 63% ± 21 · n=16 · Δ vs parent ...
	if !strings.HasPrefix(cr.Title, "63% ± 21 · n=16 · Δ vs parent") {
		t.Errorf("cr.Title = %q, expected prefix '63%% ± 21 · n=16 · Δ vs parent'", cr.Title)
	}
	if !strings.Contains(cr.Title, "(95% CI") {
		t.Errorf("cr.Title = %q, expected to contain '(95%% CI'", cr.Title)
	}
	wantURL := "https://dotevals.com/github.com/gke-labs/eval-runner/series/main"
	if cr.DetailsURL != wantURL {
		t.Errorf("cr.DetailsURL = %q, want %q", cr.DetailsURL, wantURL)
	}

	// Verify rich output: text carries table and footer, images carries sparkline URL
	if !strings.Contains(cr.Text, "| eval | samples | successes | rate (95% CI) |") {
		t.Errorf("expected table header in cr.Text, got:\n%s", cr.Text)
	}
	if !strings.Contains(cr.Text, "[task-1](https://dotevals.com/github.com/gke-labs/eval-runner/runs/base-head222/evals/task-1/samples)") {
		t.Errorf("expected sample link in cr.Text, got:\n%s", cr.Text)
	}
	if !strings.Contains(cr.Text, "[series](https://dotevals.com/github.com/gke-labs/eval-runner/series/main)") {
		t.Errorf("expected series link in cr.Text, got:\n%s", cr.Text)
	}
	if strings.Contains(cr.Text, "/tmp/") || strings.Contains(cr.Text, "gs://") {
		t.Errorf("forbidden artifact paths in cr.Text:\n%s", cr.Text)
	}
	if strings.Contains(cr.Text, "/runs/eval-runner") || strings.Contains(cr.Text, "/comparisons/eval-runner") {
		t.Errorf("forbidden namespaced routes in cr.Text:\n%s", cr.Text)
	}
	if len(cr.Images) != 1 {
		t.Fatalf("expected 1 image in cr.Images, got %d", len(cr.Images))
	}
	wantSparkline := "https://dotevals.com/github.com/gke-labs/eval-runner/sparkline.svg?branch=main&w=600&h=80"
	if cr.Images[0].ImageURL != wantSparkline {
		t.Errorf("cr.Images[0].ImageURL = %q, want %q", cr.Images[0].ImageURL, wantSparkline)
	}
	if cr.Images[0].Caption != "main, last 20 commits" {
		t.Errorf("cr.Images[0].Caption = %q, want 'main, last 20 commits'", cr.Images[0].Caption)
	}

	// Verify seed Run's status has check-run information
	var updatedSeed v1alpha1.Run
	if err := cl.Get(t.Context(), req.NamespacedName, &updatedSeed); err != nil {
		t.Fatalf("failed to get updated seed run: %v", err)
	}
	if updatedSeed.Status.GitHubCheckRun == nil || updatedSeed.Status.GitHubCheckRun.ID == 0 {
		t.Fatalf("expected non-zero githubCheckRun.id on seed run status, got %+v", updatedSeed.Status.GitHubCheckRun)
	}
	if updatedSeed.Status.GitHubCheckRun.LastPostedHash == "" {
		t.Errorf("expected LastPostedHash to be set on seed run status")
	}
	initialCheckRunID := updatedSeed.Status.GitHubCheckRun.ID

	// 2. A top-up Run completes -> same check run updated (no second check run)
	topUpRate := 10.0 / 16.0
	topUpRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-head222-2",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "head2222222",
				consumer.LabelTopUp:      "2",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "head2222222",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     16,
					Successes:   10,
					SuccessRate: &topUpRate,
				},
			},
		},
	}
	if err := cl.Create(t.Context(), topUpRun); err != nil {
		t.Fatalf("failed to create top-up run: %v", err)
	}

	topUpReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-head222-2"}}
	_, err = reconciler.Reconcile(t.Context(), topUpReq)
	if err != nil {
		t.Fatalf("Reconcile top-up error: %v", err)
	}

	checkRunsAfterTopUp := ghServer.CheckRuns()
	if len(checkRunsAfterTopUp) != 1 {
		t.Fatalf("expected still exactly 1 check run, got %d", len(checkRunsAfterTopUp))
	}
	crTopUp := checkRunsAfterTopUp[0]
	if crTopUp.ID != initialCheckRunID {
		t.Errorf("crTopUp.ID = %d, want initial check run ID %d", crTopUp.ID, initialCheckRunID)
	}
	if !strings.Contains(crTopUp.Title, "n=32") {
		t.Errorf("crTopUp.Title = %q, expected n=32 after pooling 2 runs", crTopUp.Title)
	}
	if !strings.Contains(crTopUp.Text, "| 32 | 20 |") {
		t.Errorf("expected pooled 32 samples and 20 successes in crTopUp.Text, got:\n%s", crTopUp.Text)
	}
	if !strings.Contains(crTopUp.Text, "[series](https://dotevals.com/github.com/gke-labs/eval-runner/series/main)") {
		t.Errorf("expected series link in crTopUp.Text, got:\n%s", crTopUp.Text)
	}
	if strings.Contains(crTopUp.Text, "/tmp/") || strings.Contains(crTopUp.Text, "gs://") {
		t.Errorf("forbidden artifact paths in crTopUp.Text:\n%s", crTopUp.Text)
	}
	if strings.Contains(crTopUp.Text, "/runs/eval-runner") || strings.Contains(crTopUp.Text, "/comparisons/eval-runner") {
		t.Errorf("forbidden namespaced routes in crTopUp.Text:\n%s", crTopUp.Text)
	}
	if len(crTopUp.Images) != 1 || crTopUp.Images[0].ImageURL != wantSparkline {
		t.Errorf("expected sparkline image in crTopUp.Images, got %+v", crTopUp.Images)
	}

	// 3. Controller restart -> no duplicate check run
	freshReconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}
	_, err = freshReconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile after restart error: %v", err)
	}

	checkRunsAfterRestart := ghServer.CheckRuns()
	if len(checkRunsAfterRestart) != 1 {
		t.Fatalf("expected still exactly 1 check run after restart, got %d", len(checkRunsAfterRestart))
	}
}

func TestBranchHeadReporting_FailedSeed(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	failRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-fail333",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "fail3333333",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "fail3333333",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase:   v1alpha1.RunPhaseFailed,
			Message: "all 2 tasks failed",
			Evals: []v1alpha1.EvalStatus{
				{
					ID:      "task-1",
					Phase:   v1alpha1.EvalPhaseFailed,
					Message: "syntax error",
				},
				{
					ID:      "task-2",
					Phase:   v1alpha1.EvalPhaseFailed,
					Message: "import error",
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(failRun).
		WithStatusSubresource(failRun).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-fail333"}}
	_, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile failed seed error: %v", err)
	}

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 check run, got %d", len(checkRuns))
	}
	cr := checkRuns[0]
	if cr.Conclusion != "failure" {
		t.Errorf("cr.Conclusion = %q, want failure", cr.Conclusion)
	}
	if cr.Title != "evals failed: all 2 tasks failed" {
		t.Errorf("cr.Title = %q, want 'evals failed: all 2 tasks failed'", cr.Title)
	}
}

func generateTestRSAKey(t *testing.T) []byte {
	privKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("failed to generate test RSA key: %v", err)
	}
	return pem.EncodeToMemory(&pem.Block{
		Type:  "RSA PRIVATE KEY",
		Bytes: x509.MarshalPKCS1PrivateKey(privKey),
	})
}

func TestBranchHeadReporting_GitHubAppSecretConfigured(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	appSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "github-app",
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"app-id":          []byte("12345"),
			"installation-id": []byte("67890"),
			"private-key":     generateTestRSAKey(t),
			"app-slug":        []byte("eval-runner-app"),
		},
	}

	headRate := 1.0
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-app444",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "app4444444",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "app4444444",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					Successes:   10,
					SuccessRate: &headRate,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(appSecret, run).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		Config:              ClusterConfig{GitHub: GitHubConfig{GithubAppSecret: "github-app", UIBaseURL: "https://dotevals.com"}},
		GitHubBaseURL:       ghServer.URL(),
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-app444"}}
	_, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile error with GitHub App credentials: %v", err)
	}

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 check run created via GitHub App credentials, got %d", len(checkRuns))
	}
}

func TestBranchHeadReporting_SilentlyDisabledWithoutCredentials(t *testing.T) {
	scheme := setupScheme(t)
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	headRate := 1.0
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-nocreds",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "nocreds111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					Successes:   10,
					SuccessRate: &headRate,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        nil,
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-nocreds"}}
	_, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("expected no error when credentials missing, got %v", err)
	}
	if !reconciler.noCredsLogged {
		t.Errorf("expected noCredsLogged to be true")
	}

	// Reconcile second time, still no error
	_, err = reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("expected no error on second reconcile, got %v", err)
	}
}

func TestBranchHeadReporting_InProgressOnSeedStart(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	// Case 1: Pending -> "queued"
	pendingRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-queued555",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "queued5555555",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "queued5555555",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhasePending,
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(pendingRun).
		WithStatusSubresource(pendingRun).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-queued555"}}
	_, _ = reconciler.Reconcile(t.Context(), req)

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 in_progress check run, got %d", len(checkRuns))
	}
	cr := checkRuns[0]
	if cr.Status != "in_progress" {
		t.Errorf("cr.Status = %q, want in_progress", cr.Status)
	}
	if cr.Title != "queued" {
		t.Errorf("cr.Title = %q, want queued", cr.Title)
	}

	// Case 2: Running -> "running"
	runningRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-running555",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "running5555555",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "running5555555",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseRunning,
		},
	}
	if err := cl.Create(t.Context(), runningRun); err != nil {
		t.Fatalf("cl.Create error: %v", err)
	}
	runningRun.Status.Phase = v1alpha1.RunPhaseRunning
	if err := cl.Status().Update(t.Context(), runningRun); err != nil {
		t.Fatalf("cl.Status().Update error: %v", err)
	}
	req2 := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-running555"}}
	_, _ = reconciler.Reconcile(t.Context(), req2)

	checkRuns2 := ghServer.CheckRuns()
	if len(checkRuns2) != 2 {
		t.Fatalf("expected 2 in_progress check runs, got %d", len(checkRuns2))
	}
	if checkRuns2[1].Title != "running" {
		t.Errorf("checkRuns2[1].Title = %q, want running", checkRuns2[1].Title)
	}
}

func TestBranchHeadReporting_ImagesOmittedWhenNoUIBaseURL(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	headRate := 1.0

	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-noui111",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "noui1111111",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "noui1111111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					Successes:   10,
					SuccessRate: &headRate,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: ""}}, // Empty UI Base URL
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-noui111"}}
	_, err := reconciler.Reconcile(t.Context(), req)
	if err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 check run, got %d", len(checkRuns))
	}
	cr := checkRuns[0]
	if len(cr.Images) != 0 {
		t.Errorf("expected Images to be omitted when uiBaseURL is empty, got %+v", cr.Images)
	}
	if strings.Contains(cr.Text, "[series]") {
		t.Errorf("unexpected '[series]' link in cr.Text when uiBaseURL is empty: %s", cr.Text)
	}
	if strings.Contains(cr.Text, "/tmp/") || strings.Contains(cr.Text, "gs://") {
		t.Errorf("forbidden artifact paths in cr.Text: %s", cr.Text)
	}
	if strings.Contains(cr.Text, "/runs/eval-runner") || strings.Contains(cr.Text, "/comparisons/eval-runner") {
		t.Errorf("forbidden namespaced routes in cr.Text: %s", cr.Text)
	}
}

func TestBranchHeadReporting_Backfill(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	parentTime := now.Add(-1 * time.Hour)

	parentRate := 10.0 / 16.0
	// 1. Older commit's completed seed Run (no checkRunID)
	parentRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-parent888",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "parent8888888",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: parentTime.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "parent8888888",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     16,
					Successes:   10,
					SuccessRate: &parentRate,
				},
			},
		},
	}

	headRate := 12.0 / 16.0
	// 2. Newest head commit's completed seed Run (no checkRunID)
	seedRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-head999",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "head9999999",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "head9999999",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     16,
					Successes:   12,
					SuccessRate: &headRate,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(parentRun, seedRun).
		WithStatusSubresource(parentRun, seedRun).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	// Run startup backfill pass
	count, err := reconciler.BackfillBranchHeadCheckRuns(t.Context())
	if err != nil {
		t.Fatalf("BackfillBranchHeadCheckRuns error: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected backfill count 1, got %d", count)
	}

	// Exactly 1 check run posted to fake GitHub
	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected exactly 1 check run, got %d", len(checkRuns))
	}

	// Bounded to the newest head per branch: posted for head9999999, NOT parent8888888
	cr := checkRuns[0]
	if cr.HeadSHA != "head9999999" {
		t.Errorf("cr.HeadSHA = %q, want head9999999 (newest head commit only)", cr.HeadSHA)
	}
	if cr.Status != "completed" {
		t.Errorf("cr.Status = %q, want completed", cr.Status)
	}
	if !strings.Contains(cr.Text, "| eval | samples | successes | rate (95% CI) |") {
		t.Errorf("expected table header in cr.Text, got:\n%s", cr.Text)
	}
	if len(cr.Images) != 1 {
		t.Fatalf("expected 1 sparkline image, got %d", len(cr.Images))
	}

	// Verify seed Run's status has check-run information updated
	var updatedSeed v1alpha1.Run
	seedKey := types.NamespacedName{Namespace: "eval-runner", Name: "base-head999"}
	if err := cl.Get(t.Context(), seedKey, &updatedSeed); err != nil {
		t.Fatalf("failed to get updated seed run: %v", err)
	}
	if updatedSeed.Status.GitHubCheckRun == nil || updatedSeed.Status.GitHubCheckRun.ID == 0 {
		t.Fatalf("expected non-zero githubCheckRun.id on seed run status, got %+v", updatedSeed.Status.GitHubCheckRun)
	}

	// Older parent Run must NOT have check-run status
	var updatedParent v1alpha1.Run
	parentKey := types.NamespacedName{Namespace: "eval-runner", Name: "base-parent888"}
	if err := cl.Get(t.Context(), parentKey, &updatedParent); err != nil {
		t.Fatalf("failed to get updated parent run: %v", err)
	}
	if updatedParent.Status.GitHubCheckRun != nil && updatedParent.Status.GitHubCheckRun.ID != 0 {
		t.Errorf("unexpected githubCheckRun.id on older parent run: %+v", updatedParent.Status.GitHubCheckRun)
	}

	// Second backfill pass must be a no-op (idempotent; 0 backfilled)
	count2, err := reconciler.BackfillBranchHeadCheckRuns(t.Context())
	if err != nil {
		t.Fatalf("second BackfillBranchHeadCheckRuns error: %v", err)
	}
	if count2 != 0 {
		t.Errorf("expected count 0 on second backfill, got %d", count2)
	}
	if len(ghServer.CheckRuns()) != 1 {
		t.Errorf("expected still exactly 1 check run, got %d", len(ghServer.CheckRuns()))
	}
}

func TestBranchHeadReporting_BackfillFailedSeed(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	failRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-failhead",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "failhead111",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "failhead111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseFailed,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:      "task-1",
					Phase:   v1alpha1.EvalPhaseFailed,
					Message: "syntax error in eval script",
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(failRun).
		WithStatusSubresource(failRun).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	count, err := reconciler.BackfillBranchHeadCheckRuns(t.Context())
	if err != nil {
		t.Fatalf("BackfillBranchHeadCheckRuns error: %v", err)
	}
	if count != 1 {
		t.Fatalf("expected count 1, got %d", count)
	}

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 check run, got %d", len(checkRuns))
	}
	cr := checkRuns[0]
	if cr.HeadSHA != "failhead111" {
		t.Errorf("cr.HeadSHA = %q, want failhead111", cr.HeadSHA)
	}
	if cr.Conclusion != "failure" {
		t.Errorf("cr.Conclusion = %q, want failure", cr.Conclusion)
	}

	var updated v1alpha1.Run
	if err := cl.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner", Name: "base-failhead"}, &updated); err != nil {
		t.Fatalf("failed to get updated run: %v", err)
	}
	if updated.Status.GitHubCheckRun == nil || updated.Status.GitHubCheckRun.ID == 0 {
		t.Fatalf("expected non-zero githubCheckRun.id on failed seed run status, got %+v", updated.Status.GitHubCheckRun)
	}
}

func TestBranchHeadReporting_BackfillConcurrentWithReconcile(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	headRate := 1.0

	seedRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-racehead",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "racehead111",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "racehead111",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     10,
					Successes:   10,
					SuccessRate: &headRate,
				},
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(seedRun).
		WithStatusSubresource(seedRun).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-racehead"}}

	var wg sync.WaitGroup
	startCh := make(chan struct{})
	errCh := make(chan error, 2)

	wg.Add(2)
	go func() {
		defer wg.Done()
		<-startCh
		_, err := reconciler.Reconcile(t.Context(), req)
		if err != nil {
			errCh <- err
		}
	}()
	go func() {
		defer wg.Done()
		<-startCh
		_, err := reconciler.BackfillBranchHeadCheckRuns(t.Context())
		if err != nil {
			errCh <- err
		}
	}()

	close(startCh)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatalf("concurrent reporting error: %v", err)
	}

	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected exactly 1 check run from concurrent reconcile and backfill, got %d", len(checkRuns))
	}
	cr := checkRuns[0]
	if cr.HeadSHA != "racehead111" {
		t.Errorf("cr.HeadSHA = %q, want racehead111", cr.HeadSHA)
	}

	var updated v1alpha1.Run
	if err := cl.Get(t.Context(), req.NamespacedName, &updated); err != nil {
		t.Fatalf("failed to get updated run: %v", err)
	}
	if updated.Status.GitHubCheckRun == nil || updated.Status.GitHubCheckRun.ID == 0 {
		t.Fatalf("expected non-zero githubCheckRun.id on seed run status, got %+v", updated.Status.GitHubCheckRun)
	}
}

func TestBranchHeadReporting_StatusConflictDoesNotDuplicateCheckRun(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghClient := ghServer.Client("test-token")

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	headRate := 10.0 / 16.0
	headSHA := "headconflict111"

	seedRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-conflict111",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    headSHA,
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: headSHA,
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     16,
					Successes:   10,
					SuccessRate: &headRate,
				},
			},
		},
	}

	injectConflict := true
	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(seedRun).
		WithStatusSubresource(seedRun).
		WithInterceptorFuncs(interceptor.Funcs{
			SubResourceUpdate: func(ctx context.Context, cl client.Client, subResourceName string, obj client.Object, opts ...client.SubResourceUpdateOption) error {
				if subResourceName == "status" && injectConflict {
					if run, ok := obj.(*v1alpha1.Run); ok && run.Name == "base-conflict111" {
						return apierrors.NewConflict(v1alpha1.GroupVersion.WithResource("runs").GroupResource(), run.Name, errors.New("conflict"))
					}
				}
				return cl.SubResource(subResourceName).Update(ctx, obj, opts...)
			},
		}).
		Build()

	reconciler := &RunReconciler{
		Client:              cl,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghClient,
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-conflict111"}}
	// First reconcile: ReportBranchHead creates check run, but status update returns conflict error.
	// Terminal reporting logs the status update error and returns nil, leaving status.githubCheckRun.id as 0 in storage.
	_, _ = reconciler.Reconcile(t.Context(), req)

	// Verify status write was rejected by the conflict interceptor
	var midRun v1alpha1.Run
	if err := cl.Get(t.Context(), req.NamespacedName, &midRun); err != nil {
		t.Fatalf("failed to get run after first reconcile: %v", err)
	}
	if midRun.Status.GitHubCheckRun != nil && midRun.Status.GitHubCheckRun.ID != 0 {
		t.Fatalf("expected githubCheckRun.id to remain 0 after injected conflict, got %d", midRun.Status.GitHubCheckRun.ID)
	}

	// Disable conflict injection for next reconcile
	injectConflict = false
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("second reconcile failed: %v", err)
	}

	headCheckRuns := 0
	for _, cr := range ghServer.CheckRuns() {
		if cr.HeadSHA == headSHA {
			headCheckRuns++
		}
	}
	if headCheckRuns != 1 {
		t.Fatalf("expected exactly 1 check run for head SHA %s, got %d (all check runs: %d)", headSHA, headCheckRuns, len(ghServer.CheckRuns()))
	}
}

func TestBranchHeadReporting_Permanent403InProgressStopsRetrying(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghServer.InjectPathError(
		http.MethodPost,
		"/repos/external-user/fork-repo/check-runs",
		http.StatusForbidden,
		`{"message":"Resource not accessible by integration"}`,
	)

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "base-fork-403",
			Namespace:  "eval-runner",
			Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
			Labels: map[string]string{
				consumer.LabelTargetRepo: "external-user_fork-repo",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "fork403sha1",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/external-user/fork-repo.git",
				Commit: "fork403sha1",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhasePending,
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(run).
		WithStatusSubresource(run).
		Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghServer.Client("test-token"),
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	sink := &testLogSink{}
	ctx := logf.IntoContext(t.Context(), logr.New(sink))
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-fork-403"}}

	// First reconcile hits 403, persists skipped message, logs concise INFO (no ERROR).
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("first reconcile error: %v", err)
	}

	requestsAfterFirst := len(ghServer.RequestLog())
	if requestsAfterFirst == 0 {
		t.Fatalf("expected GitHub API calls on first reconcile")
	}

	var updated v1alpha1.Run
	if err := kubeClient.Get(ctx, req.NamespacedName, &updated); err != nil {
		t.Fatalf("failed to get updated run: %v", err)
	}
	if updated.Status.GitHubCheckRun == nil || !updated.Status.GitHubCheckRun.PermanentError || !strings.Contains(updated.Status.GitHubCheckRun.Message, "403") {
		t.Fatalf("expected status.githubCheckRun.permanentError=true with 403 message, got %+v", updated.Status.GitHubCheckRun)
	}

	infoSkipLogs := 0
	for _, entry := range sink.entries {
		if strings.HasPrefix(entry, "ERROR:") && strings.Contains(entry, "branch head") {
			t.Errorf("unexpected error log on permanent 403: %s", entry)
		}
		if strings.Contains(entry, "skipping branch-head check-run reporting") {
			infoSkipLogs++
		}
	}
	if infoSkipLogs != 1 {
		t.Fatalf("expected exactly 1 INFO skip log, got %d (entries: %v)", infoSkipLogs, sink.entries)
	}

	// Second reconcile on the same reconciler must not call GitHub again.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("second reconcile error: %v", err)
	}
	if got := len(ghServer.RequestLog()); got != requestsAfterFirst {
		t.Fatalf("expected no additional GitHub requests on second reconcile, got %d (was %d): %v", got, requestsAfterFirst, ghServer.RequestLog())
	}

	// Simulate controller restart with a brand new reconciler instance.
	restartedReconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghServer.Client("test-token"),
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}
	if _, err := restartedReconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("restarted reconcile error: %v", err)
	}
	if got := len(ghServer.RequestLog()); got != requestsAfterFirst {
		t.Fatalf("expected no additional GitHub requests after restart, got %d (was %d): %v", got, requestsAfterFirst, ghServer.RequestLog())
	}

	// Transition to Completed: terminal reporting and backfill must also stay skipped.
	updated.Status.Phase = v1alpha1.RunPhaseCompleted
	if err := kubeClient.Status().Update(ctx, &updated); err != nil {
		t.Fatalf("failed to update run to completed: %v", err)
	}
	if _, err := restartedReconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("terminal reconcile error: %v", err)
	}
	if count, err := restartedReconciler.BackfillBranchHeadCheckRuns(ctx); err != nil || count != 0 {
		t.Fatalf("BackfillBranchHeadCheckRuns() = (%d, %v), want (0, nil)", count, err)
	}
	if got := len(ghServer.RequestLog()); got != requestsAfterFirst {
		t.Fatalf("expected no additional GitHub requests on terminal/backfill, got %d (was %d): %v", got, requestsAfterFirst, ghServer.RequestLog())
	}
}

func TestBranchHeadReporting_Permanent403TerminalStopsRetrying(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	ghServer.InjectPathError(
		http.MethodGet,
		"/repos/external-user/fork-repo/commits/",
		http.StatusForbidden,
		`{"message":"Resource not accessible by integration"}`,
	)

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	rate := 1.0
	seedRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-terminal-403",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "external-user_fork-repo",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "term403sha1",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/external-user/fork-repo.git",
				Commit: "term403sha1",
			},
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{
					ID:          "task-1",
					Phase:       v1alpha1.EvalPhaseCompleted,
					Samples:     8,
					Successes:   8,
					SuccessRate: &rate,
				},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(seedRun).
		WithStatusSubresource(seedRun).
		Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghServer.Client("test-token"),
		Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
		Now:                 func() time.Time { return now },
	}

	sink := &testLogSink{}
	ctx := logf.IntoContext(t.Context(), logr.New(sink))
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-terminal-403"}}

	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("first terminal reconcile error: %v", err)
	}

	requestsAfterFirst := len(ghServer.RequestLog())
	if requestsAfterFirst != 1 {
		t.Fatalf("expected 1 GitHub request before 403 stopped reporting, got %d: %v", requestsAfterFirst, ghServer.RequestLog())
	}

	var updatedSeed v1alpha1.Run
	if err := kubeClient.Get(ctx, req.NamespacedName, &updatedSeed); err != nil {
		t.Fatalf("failed to get seed run: %v", err)
	}
	if updatedSeed.Status.GitHubCheckRun == nil || !updatedSeed.Status.GitHubCheckRun.PermanentError || !strings.Contains(updatedSeed.Status.GitHubCheckRun.Message, "403") {
		t.Fatalf("expected seed status.githubCheckRun.permanentError=true with 403 message, got %+v", updatedSeed.Status.GitHubCheckRun)
	}

	infoSkipLogs := 0
	for _, entry := range sink.entries {
		if strings.HasPrefix(entry, "ERROR:") {
			t.Errorf("unexpected error log on terminal permanent 403: %s", entry)
		}
		if strings.Contains(entry, "skipping branch-head check-run reporting") {
			infoSkipLogs++
		}
	}
	if infoSkipLogs != 1 {
		t.Fatalf("expected 1 INFO skip log, got %d (entries: %v)", infoSkipLogs, sink.entries)
	}

	// Second reconcile and backfill make no further GitHub calls.
	if _, err := reconciler.Reconcile(ctx, req); err != nil {
		t.Fatalf("second terminal reconcile error: %v", err)
	}
	if count, err := reconciler.BackfillBranchHeadCheckRuns(ctx); err != nil || count != 0 {
		t.Fatalf("BackfillBranchHeadCheckRuns() = (%d, %v), want (0, nil)", count, err)
	}

	// A top-up Run completing for the same commit also skips GitHub reporting.
	topUpRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-terminal-403-2",
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "external-user_fork-repo",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    "term403sha1",
				consumer.LabelTopUp:      "2",
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: seedRun.Spec,
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: seedRun.Status.Evals,
		},
	}
	if err := kubeClient.Create(ctx, topUpRun); err != nil {
		t.Fatalf("failed to create top-up run: %v", err)
	}
	topUpReq := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-terminal-403-2"}}
	if _, err := reconciler.Reconcile(ctx, topUpReq); err != nil {
		t.Fatalf("top-up reconcile error: %v", err)
	}

	var updatedTopUp v1alpha1.Run
	if err := kubeClient.Get(ctx, topUpReq.NamespacedName, &updatedTopUp); err != nil {
		t.Fatalf("failed to get top-up run: %v", err)
	}
	if updatedTopUp.Status.GitHubCheckRun == nil || !updatedTopUp.Status.GitHubCheckRun.PermanentError || !strings.Contains(updatedTopUp.Status.GitHubCheckRun.Message, "403") {
		t.Fatalf("expected top-up status.githubCheckRun.permanentError=true with 403 message, got %+v", updatedTopUp.Status.GitHubCheckRun)
	}

	if got := len(ghServer.RequestLog()); got != requestsAfterFirst {
		t.Fatalf("expected no additional GitHub requests on subsequent terminal/backfill/top-up reconciles, got %d (was %d): %v", got, requestsAfterFirst, ghServer.RequestLog())
	}
}

func TestBranchHeadReporting_PermanentErrorFlagControlsSkipping(t *testing.T) {
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	t.Run("message_without_permanent_error_does_not_skip", func(t *testing.T) {
		scheme := setupScheme(t)
		ghServer := github.NewFakeGitHubServer()
		defer ghServer.Close()

		rate := 1.0
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "base-message-only",
				Namespace: "eval-runner",
				Labels: map[string]string{
					consumer.LabelTargetRepo: "gke-labs_eval-runner",
					consumer.LabelBranch:     "main",
					consumer.LabelHeadSHA:    "msgonlysha1",
				},
				Annotations: map[string]string{
					consumer.AnnotationCommitTime: now.Format(time.RFC3339),
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "https://github.com/gke-labs/eval-runner.git",
					Commit: "msgonlysha1",
				},
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{
						ID:          "task-1",
						Phase:       v1alpha1.EvalPhaseCompleted,
						Samples:     8,
						Successes:   8,
						SuccessRate: &rate,
					},
				},
				GitHubCheckRun: &v1alpha1.RunGitHubCheckRunStatus{
					PermanentError: false,
					Message:        "transient diagnostic detail",
				},
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run).
			Build()

		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			SandboxClient:       &sandboxclient.FakeClient{},
			SandboxNamespace:    "eval-runner-sandbox",
			ControllerNamespace: "eval-runner",
			GitHubClient:        ghServer.Client("test-token"),
			Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
			Now:                 func() time.Time { return now },
		}

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-message-only"}}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("reconcile error: %v", err)
		}
		if len(ghServer.CheckRuns()) != 1 {
			t.Fatalf("expected check run to be posted when Message is set but PermanentError is false, got %d", len(ghServer.CheckRuns()))
		}

		var updated v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &updated); err != nil {
			t.Fatalf("failed to get updated run: %v", err)
		}
		if updated.Status.GitHubCheckRun == nil || updated.Status.GitHubCheckRun.ID == 0 || updated.Status.GitHubCheckRun.PermanentError {
			t.Fatalf("expected posted githubCheckRun with PermanentError=false, got %+v", updated.Status.GitHubCheckRun)
		}
	})

	t.Run("permanent_error_without_message_still_skips", func(t *testing.T) {
		scheme := setupScheme(t)
		ghServer := github.NewFakeGitHubServer()
		defer ghServer.Close()

		rate := 1.0
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "base-perm-no-msg",
				Namespace: "eval-runner",
				Labels: map[string]string{
					consumer.LabelTargetRepo: "gke-labs_eval-runner",
					consumer.LabelBranch:     "main",
					consumer.LabelHeadSHA:    "permnomsg1",
				},
				Annotations: map[string]string{
					consumer.AnnotationCommitTime: now.Format(time.RFC3339),
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "https://github.com/gke-labs/eval-runner.git",
					Commit: "permnomsg1",
				},
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{
						ID:          "task-1",
						Phase:       v1alpha1.EvalPhaseCompleted,
						Samples:     8,
						Successes:   8,
						SuccessRate: &rate,
					},
				},
				GitHubCheckRun: &v1alpha1.RunGitHubCheckRunStatus{
					PermanentError: true,
				},
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run).
			Build()

		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			SandboxClient:       &sandboxclient.FakeClient{},
			SandboxNamespace:    "eval-runner-sandbox",
			ControllerNamespace: "eval-runner",
			GitHubClient:        ghServer.Client("test-token"),
			Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
			Now:                 func() time.Time { return now },
		}

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-perm-no-msg"}}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("reconcile error: %v", err)
		}
		if count, err := reconciler.BackfillBranchHeadCheckRuns(t.Context()); err != nil || count != 0 {
			t.Fatalf("BackfillBranchHeadCheckRuns() = (%d, %v), want (0, nil)", count, err)
		}
		if got := len(ghServer.RequestLog()); got != 0 {
			t.Fatalf("expected 0 GitHub requests when PermanentError=true even with empty Message, got %d: %v", got, ghServer.RequestLog())
		}
	})
}

func TestBranchHeadReporting_TransientErrorsStillRetry(t *testing.T) {
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)

	t.Run("in_progress_500_retries_and_succeeds", func(t *testing.T) {
		scheme := setupScheme(t)
		ghServer := github.NewFakeGitHubServer()
		defer ghServer.Close()

		ghServer.InjectPathError(
			http.MethodPost,
			"/repos/gke-labs/eval-runner/check-runs",
			http.StatusInternalServerError,
			`{"message":"internal server error"}`,
		)

		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:       "base-transient-500",
				Namespace:  "eval-runner",
				Finalizers: []string{v1alpha1.FinalizerDiscoverySandbox},
				Labels: map[string]string{
					consumer.LabelTargetRepo: "gke-labs_eval-runner",
					consumer.LabelBranch:     "main",
					consumer.LabelHeadSHA:    "transient500sha",
				},
				Annotations: map[string]string{
					consumer.AnnotationCommitTime: now.Format(time.RFC3339),
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "https://github.com/gke-labs/eval-runner.git",
					Commit: "transient500sha",
				},
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhasePending,
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run).
			Build()

		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			SandboxClient:       &sandboxclient.FakeClient{},
			SandboxNamespace:    "eval-runner-sandbox",
			ControllerNamespace: "eval-runner",
			GitHubClient:        ghServer.Client("test-token"),
			Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
			Now:                 func() time.Time { return now },
		}

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-transient-500"}}
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("first reconcile error: %v", err)
		}

		var afterFirst v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &afterFirst); err != nil {
			t.Fatalf("failed to get run after first reconcile: %v", err)
		}
		if afterFirst.Status.GitHubCheckRun != nil && (afterFirst.Status.GitHubCheckRun.PermanentError || afterFirst.Status.GitHubCheckRun.Message != "") {
			t.Fatalf("transient 500 must not persist permanent check-run error, got %+v", afterFirst.Status.GitHubCheckRun)
		}
		if len(ghServer.CheckRuns()) != 0 {
			t.Fatalf("expected 0 check runs after 500, got %d", len(ghServer.CheckRuns()))
		}

		// Second reconcile retries and succeeds.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("second reconcile error: %v", err)
		}
		if len(ghServer.CheckRuns()) != 1 {
			t.Fatalf("expected 1 check run after retry succeeded, got %d", len(ghServer.CheckRuns()))
		}
	})

	t.Run("terminal_rate_limit_retries_and_succeeds", func(t *testing.T) {
		scheme := setupScheme(t)
		ghServer := github.NewFakeGitHubServer()
		defer ghServer.Close()

		// 403 secondary rate limit and 429 are transient RateLimitErrors, not permanent errors.
		ghServer.InjectPathError(
			http.MethodPost,
			"/repos/gke-labs/eval-runner/check-runs",
			http.StatusForbidden,
			`{"message":"You have exceeded a secondary rate limit"}`,
		)
		ghServer.InjectPathError(
			http.MethodPost,
			"/repos/gke-labs/eval-runner/check-runs",
			http.StatusTooManyRequests,
			`{"message":"rate limit exceeded"}`,
		)

		rate := 1.0
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "base-transient-ratelimit",
				Namespace: "eval-runner",
				Labels: map[string]string{
					consumer.LabelTargetRepo: "gke-labs_eval-runner",
					consumer.LabelBranch:     "main",
					consumer.LabelHeadSHA:    "ratelimitsha1",
				},
				Annotations: map[string]string{
					consumer.AnnotationCommitTime: now.Format(time.RFC3339),
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "https://github.com/gke-labs/eval-runner.git",
					Commit: "ratelimitsha1",
				},
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseCompleted,
				Evals: []v1alpha1.EvalStatus{
					{
						ID:          "task-1",
						Phase:       v1alpha1.EvalPhaseCompleted,
						Samples:     8,
						Successes:   8,
						SuccessRate: &rate,
					},
				},
			},
		}

		kubeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run).
			Build()

		reconciler := &RunReconciler{
			Client:              kubeClient,
			Scheme:              scheme,
			SandboxClient:       &sandboxclient.FakeClient{},
			SandboxNamespace:    "eval-runner-sandbox",
			ControllerNamespace: "eval-runner",
			GitHubClient:        ghServer.Client("test-token"),
			Config:              ClusterConfig{GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"}},
			Now:                 func() time.Time { return now },
		}

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: "base-transient-ratelimit"}}

		// Attempt 1: 403 secondary rate limit -> not marked permanent error.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("first reconcile error: %v", err)
		}
		// Attempt 2: 429 rate limit -> not marked permanent error.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("second reconcile error: %v", err)
		}

		var mid v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &mid); err != nil {
			t.Fatalf("failed to get run after rate limits: %v", err)
		}
		if mid.Status.GitHubCheckRun != nil && (mid.Status.GitHubCheckRun.PermanentError || mid.Status.GitHubCheckRun.Message != "") {
			t.Fatalf("rate limit errors must not persist permanent check-run error, got %+v", mid.Status.GitHubCheckRun)
		}

		// Attempt 3: succeeds.
		if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("third reconcile error: %v", err)
		}
		if len(ghServer.CheckRuns()) != 1 {
			t.Fatalf("expected 1 check run after rate limit recovery, got %d", len(ghServer.CheckRuns()))
		}

		var finalRun v1alpha1.Run
		if err := kubeClient.Get(t.Context(), req.NamespacedName, &finalRun); err != nil {
			t.Fatalf("failed to get final run: %v", err)
		}
		if finalRun.Status.GitHubCheckRun == nil || finalRun.Status.GitHubCheckRun.ID == 0 {
			t.Fatalf("expected non-zero githubCheckRun.id after recovery, got %+v", finalRun.Status.GitHubCheckRun)
		}
	})
}

func TestBranchHeadReporting_MultiModelPrimaryOnly(t *testing.T) {
	scheme := setupScheme(t)
	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()

	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	commitSHA := "abcdef1234567890abcdef1234567890abcdef12"
	primaryModel := "google/gemini-3.8-flash"
	secondaryModel := "google/gemini-3.7-flash"

	ratePrimary := 1.0
	rateSecondary := 0.0

	primaryRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      consumer.BaselineRunName("gke-labs/eval-runner", commitSHA, false),
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    commitSHA,
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: commitSHA,
			},
			Model: primaryModel,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "docs/task-1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 8, SuccessRate: &ratePrimary},
			},
		},
	}

	secondaryRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      consumer.BaselineRunNameForModel("gke-labs/eval-runner", commitSHA, secondaryModel, false),
			Namespace: "eval-runner",
			Labels: map[string]string{
				consumer.LabelTargetRepo: "gke-labs_eval-runner",
				consumer.LabelBranch:     "main",
				consumer.LabelHeadSHA:    commitSHA,
			},
			Annotations: map[string]string{
				consumer.AnnotationCommitTime: now.Format(time.RFC3339),
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: commitSHA,
			},
			Model: secondaryModel,
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
			Evals: []v1alpha1.EvalStatus{
				{ID: "docs/task-1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 0, SuccessRate: &rateSecondary},
			},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(primaryRun, secondaryRun).
		WithStatusSubresource(primaryRun, secondaryRun).
		Build()

	reconciler := &RunReconciler{
		Client:              kubeClient,
		Scheme:              scheme,
		SandboxClient:       &sandboxclient.FakeClient{},
		SandboxNamespace:    "eval-runner-sandbox",
		ControllerNamespace: "eval-runner",
		GitHubClient:        ghServer.Client("test-token"),
		Config: ClusterConfig{
			GitHub: GitHubConfig{UIBaseURL: "https://dotevals.com"},
			Repositories: []consumer.RepoConfig{
				{
					Name:     "gke-labs/eval-runner",
					Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
					Branches: []string{"main"},
					Models:   []string{primaryModel, secondaryModel},
				},
			},
		},
		Now: func() time.Time { return now },
	}

	// Reconciling the secondary model run must NOT create a check run.
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: secondaryRun.Name},
	}); err != nil {
		t.Fatalf("reconcile secondary run failed: %v", err)
	}
	if len(ghServer.CheckRuns()) != 0 {
		t.Fatalf("expected 0 check runs for secondary model, got %d", len(ghServer.CheckRuns()))
	}

	// Reconciling the primary model run posts a check run with ONLY the primary model's score (100%, n=8).
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: primaryRun.Name},
	}); err != nil {
		t.Fatalf("reconcile primary run failed: %v", err)
	}
	checkRuns := ghServer.CheckRuns()
	if len(checkRuns) != 1 {
		t.Fatalf("expected 1 check run for primary model, got %d", len(checkRuns))
	}
	if !strings.Contains(checkRuns[0].Title, "100%") || !strings.Contains(checkRuns[0].Title, "n=8") {
		t.Errorf("check run title = %q, expected primary-only 100%% and n=8 (not pooled with secondary model)", checkRuns[0].Title)
	}

	// Downgrading repository config from [primaryModel, secondaryModel] to [primaryModel]
	// must still prevent leftover secondaryModel runs from overwriting primaryModel's check run.
	reconciler.Config.Repositories = []consumer.RepoConfig{
		{
			Name:     "gke-labs/eval-runner",
			Ref:      forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"},
			Branches: []string{"main"},
			Models:   []string{primaryModel},
		},
	}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{
		NamespacedName: types.NamespacedName{Namespace: "eval-runner", Name: secondaryRun.Name},
	}); err != nil {
		t.Fatalf("reconcile leftover secondary run after downgrade failed: %v", err)
	}
	checkRuns = ghServer.CheckRuns()
	if len(checkRuns) != 1 || !strings.Contains(checkRuns[0].Title, "100%") {
		t.Errorf("leftover secondary run after single-model downgrade must not overwrite check run, got %+v", checkRuns)
	}

	// A RepoConfig on a different host with the same owner/name must not match github.com.
	otherHostRepo := consumer.RepoConfig{
		Name:   "gitlab.com/gke-labs/eval-runner",
		Ref:    forge.RepoRef{Host: "gitlab.com", Owner: "gke-labs", Name: "eval-runner"},
		Models: []string{primaryModel},
	}
	if otherHostRepo.MatchesRef(forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}) {
		t.Errorf("expected MatchesRef to reject mismatched host")
	}
}

func TestBranchHeadReporting_ShortCircuitStaleCommits(t *testing.T) {
	now := time.Date(2026, 10, 30, 12, 0, 0, 0, time.UTC)
	rate := 1.0
	makeRun := func(namespace, name, sha string, commitTime, createdAt time.Time, phase v1alpha1.RunPhase) *v1alpha1.Run {
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name: name, Namespace: namespace, CreationTimestamp: metav1.NewTime(createdAt),
				Labels: map[string]string{consumer.LabelTargetRepo: "gke-labs_eval-runner", consumer.LabelBranch: "main", consumer.LabelHeadSHA: sha},
			},
			Spec:   v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner.git", Commit: sha}, Model: "google/gemini-3.8-flash"},
			Status: v1alpha1.RunStatus{Phase: phase, Evals: []v1alpha1.EvalStatus{{ID: "eval-1", Phase: v1alpha1.EvalPhaseCompleted, Samples: 8, Successes: 8, SuccessRate: &rate}}},
		}
		if !commitTime.IsZero() {
			run.Annotations = map[string]string{consumer.AnnotationCommitTime: commitTime.Format(time.RFC3339)}
		}
		return run
	}

	olderRun := makeRun("eval-runner", "base-old", "1111111", now.Add(-time.Hour), now.Add(-time.Hour), v1alpha1.RunPhaseCompleted)
	tieLowerRun := makeRun("eval-runner", "base-tie", "aaaaaaa", now, now, v1alpha1.RunPhaseCompleted)
	headRun := makeRun("eval-runner", "base-head", "bbbbbbb", now, now, v1alpha1.RunPhaseCompleted)
	noTimeRun := makeRun("eval-runner", "base-notime", "0000000", time.Time{}, now.Add(-2*time.Hour), v1alpha1.RunPhaseCompleted)
	otherNamespaceRun := makeRun("other-ns", "base-other-ns", "1111111", now.Add(-time.Hour), now.Add(-time.Hour), v1alpha1.RunPhaseCompleted)
	inProgressNoTime := makeRun("eval-runner", "base-wip-notime", "9999999", time.Time{}, now.Add(2*time.Hour), v1alpha1.RunPhasePending)
	initialObjects := []client.Object{olderRun, tieLowerRun, headRun, noTimeRun, otherNamespaceRun, inProgressNoTime}

	ghServer := github.NewFakeGitHubServer()
	defer ghServer.Close()
	listCalls := 0
	kubeClient := fake.NewClientBuilder().WithScheme(setupScheme(t)).
		WithObjects(initialObjects...).WithStatusSubresource(initialObjects...).
		WithInterceptorFuncs(interceptor.Funcs{List: func(ctx context.Context, cl client.WithWatch, list client.ObjectList, opts ...client.ListOption) error {
			if _, ok := list.(*v1alpha1.RunList); ok {
				listCalls++
			}
			return cl.List(ctx, list, opts...)
		}}).Build()
	reconciler := &RunReconciler{Client: kubeClient, GitHubClient: ghServer.Client("test-token"), Now: func() time.Time { return now }}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	assertListCalls := func(run *v1alpha1.Run, want int) {
		t.Helper()
		must(reconciler.reportBranchHeadTerminal(t.Context(), run))
		if listCalls != want {
			t.Fatalf("after %s: listCalls=%d, want %d", run.Name, listCalls, want)
		}
	}

	// An in-progress run without commit-time (even with a newer CreationTimestamp) must not poison the watermark.
	must(reconciler.reportBranchHeadInProgress(t.Context(), inProgressNoTime))
	must(kubeClient.Delete(t.Context(), inProgressNoTime))
	assertListCalls(headRun, 1)

	// Stale timestamp and tie-breaker SHA skip RunList; fallback CreationTimestamp and other namespace still list.
	assertListCalls(olderRun, 1)
	assertListCalls(tieLowerRun, 1)
	assertListCalls(noTimeRun, 2)
	assertListCalls(otherNamespaceRun, 3)

	// HEAD top-up and newer commit list and report; in-progress newer commit short-circuits older terminal runs.
	topUpRun := makeRun("eval-runner", "base-head-2", "bbbbbbb", now, now, v1alpha1.RunPhaseCompleted)
	topUpRun.Labels[consumer.LabelTopUp] = "2"
	must(kubeClient.Create(t.Context(), topUpRun))
	assertListCalls(topUpRun, 4)
	newerRun := makeRun("eval-runner", "base-newer", "ccccccc", now.Add(time.Hour), now.Add(time.Hour), v1alpha1.RunPhaseCompleted)
	must(kubeClient.Create(t.Context(), newerRun))
	assertListCalls(newerRun, 5)
	if runs := ghServer.CheckRuns(); len(runs) != 4 || runs[1].HeadSHA != "bbbbbbb" || !strings.Contains(runs[1].Title, "n=16") || runs[3].HeadSHA != "ccccccc" {
		t.Fatalf("unexpected checkRuns=%+v", runs)
	}
	inProgressNewer := makeRun("eval-runner", "base-newest", "ddddddd", now.Add(2*time.Hour), now.Add(2*time.Hour), v1alpha1.RunPhasePending)
	must(kubeClient.Create(t.Context(), inProgressNewer))
	must(reconciler.reportBranchHeadInProgress(t.Context(), inProgressNewer))
	assertListCalls(newerRun, 5)
}
