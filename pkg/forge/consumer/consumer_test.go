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

package consumer

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge"
	rbacv1 "k8s.io/api/rbac/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type fakeStore struct {
	repos   map[string]*forge.Repository
	changes map[string]map[string]*forge.ChangeRequest
}

func (f *fakeStore) GetRepository(repo forge.RepoRef) (*forge.Repository, bool) {
	if f.repos == nil {
		return nil, false
	}
	r, ok := f.repos[strings.ToLower(repo.String())]
	return r, ok
}

func (f *fakeStore) GetChangeRequest(repo forge.RepoRef, numberOrID string) (*forge.ChangeRequest, error) {
	if f.changes == nil {
		return nil, forge.ErrNotFound
	}
	m := f.changes[strings.ToLower(repo.String())]
	if m == nil {
		return nil, forge.ErrNotFound
	}
	cr, ok := m[numberOrID]
	if !ok || cr == nil {
		return nil, forge.ErrNotFound
	}
	crCopy := *cr
	return &crCopy, nil
}

func newTestScheme(t *testing.T) *runtime.Scheme {
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to add v1alpha1 scheme: %v", err)
	}
	return scheme
}

// TestConsumer_IsMultiRepo tests the single exported IsMultiRepo rule.
func TestConsumer_IsMultiRepo(t *testing.T) {
	if IsMultiRepo(nil) {
		t.Errorf("expected IsMultiRepo(nil) to be false")
	}
	if IsMultiRepo([]string{}) {
		t.Errorf("expected IsMultiRepo([]) to be false")
	}
	if IsMultiRepo([]string{"gke-labs/eval-runner"}) {
		t.Errorf("expected single repository to be false")
	}
	if IsMultiRepo([]string{"gke-labs/eval-runner", "gke-labs/eval-runner"}) {
		t.Errorf("expected duplicate single repository to be false")
	}
	if !IsMultiRepo([]string{"gke-labs/eval-runner", "other/repo"}) {
		t.Errorf("expected distinct repositories to be true")
	}
	if !IsMultiRepo([]string{"*"}) {
		t.Errorf("expected wildcard allow-list to be true")
	}
	if !IsMultiRepo([]string{"*", "gke-labs/eval-runner"}) {
		t.Errorf("expected wildcard with repo to be true")
	}
}

func TestSanitizeLabelValue(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"gke-labs/eval-runner", "gke-labs_eval-runner"},
		{"eval-runner", "eval-runner"},
		{"--test..value--", "test..value"},
		{"org/sub/repo", "org_sub_repo"},
		{"", ""},
		{"a" + string(bytes.Repeat([]byte("x"), 100)) + "z", "a" + string(bytes.Repeat([]byte("x"), 61)) + "x"},
	}

	for _, tc := range tests {
		t.Run(tc.input, func(t *testing.T) {
			actual := SanitizeLabelValue(tc.input)
			if actual != tc.expected {
				t.Errorf("SanitizeLabelValue(%q) = %q, expected %q", tc.input, actual, tc.expected)
			}
		})
	}
}

// TestConsumer_EmptyDefaultModel_SkipsCreation verifies that when defaultModel is unset,
// the consumer logs once and creates nothing (0 Runs, 0 Comparisons).
func TestConsumer_EmptyDefaultModel_SkipsCreation(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	c := New(cl, Config{
		Namespace:    "eval-runner",
		DefaultModel: "", // unset
	})

	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	// 1. BranchAdvancedEvent
	err := c.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:   ref,
		Branch: "main",
		NewSHA: "1111111111111111111111111111111111111111",
	})
	if err != nil {
		t.Fatalf("unexpected error on BranchAdvanced: %v", err)
	}

	// 2. ChangeOpenedEvent
	err = c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 42,
			Head: forge.ChangeRequestHead{
				SHA: "2222222222222222222222222222222222222222",
			},
			Base: forge.ChangeRequestBase{
				SHA: "1111111111111111111111111111111111111111",
			},
		},
	})
	if err != nil {
		t.Fatalf("unexpected error on ChangeOpened: %v", err)
	}

	var runs v1alpha1.RunList
	if err := cl.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 0 {
		t.Errorf("expected 0 runs created when defaultModel is empty, got %d", len(runs.Items))
	}

	var comps v1alpha1.ComparisonList
	if err := cl.List(t.Context(), &comps, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comps.Items) != 0 {
		t.Errorf("expected 0 comparisons created when defaultModel is empty, got %d", len(comps.Items))
	}
}

// TestConsumer_CloneURL_FromStore verifies clone URLs come from stored Repository.CloneURL.
func TestConsumer_CloneURL_FromStore(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	ref := forge.RepoRef{Host: "custom.git.internal", Owner: "myorg", Name: "myrepo"}
	expectedURL := "git://custom.git.internal/myorg/myrepo.git"

	store := &fakeStore{
		repos: map[string]*forge.Repository{
			strings.ToLower(ref.String()): {
				Ref:           ref,
				DefaultBranch: "main",
				CloneURL:      expectedURL,
			},
		},
	}

	c := New(cl, Config{
		Namespace:    "eval-runner",
		DefaultModel: "test-model",
		Store:        store,
	})

	// Push to main branch
	err := c.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:   ref,
		Branch: "main",
		NewSHA: "1234567890abcdef1234567890abcdef12345678",
	})
	if err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	var runs v1alpha1.RunList
	if err := cl.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("expected 1 run, got %d", len(runs.Items))
	}

	run := runs.Items[0]
	if run.Spec.Repo.URL != expectedURL {
		t.Errorf("expected clone URL %q from store, got %q", expectedURL, run.Spec.Repo.URL)
	}
}

// TestConsumer_LifecycleAndReplay verifies open, update, close, and idempotent replay.
func TestConsumer_LifecycleAndReplay(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	cloneURL := "https://github.com/gke-labs/eval-runner.git"

	store := &fakeStore{
		repos: map[string]*forge.Repository{
			strings.ToLower(ref.String()): {
				Ref:      ref,
				CloneURL: cloneURL,
			},
		},
	}

	c := New(cl, Config{
		Namespace:        "eval-runner",
		DefaultModel:     "mockllm/model",
		DefaultBatchSize: 8,
		TrackedRepos: []RepoConfig{
			{Name: "gke-labs/eval-runner", Ref: ref, Branches: []string{"main"}},
		},
		Store: store,
	})

	baseSHA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	head1SHA := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	head2SHA := "cccccccccccccccccccccccccccccccccccccccc"

	// 1. BranchAdvancedEvent on main
	err := c.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:       ref,
		Branch:     "main",
		NewSHA:     baseSHA,
		CommitTime: time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("BranchAdvanced failed: %v", err)
	}

	// 2. Replay BranchAdvanced: must be idempotent
	err = c.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:       ref,
		Branch:     "main",
		NewSHA:     baseSHA,
		CommitTime: time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatalf("Replay BranchAdvanced failed: %v", err)
	}

	var runs v1alpha1.RunList
	if err := cl.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("expected exactly 1 baseline run after replay, got %d", len(runs.Items))
	}

	// 3. ChangeOpenedEvent for PR #7
	pr := forge.ChangeRequest{
		ID:     "7",
		Number: 7,
		Title:  "feat: cool PR",
		State:  "open",
		Head: forge.ChangeRequestHead{
			Ref: "feature-branch",
			SHA: head1SHA,
		},
		Base: forge.ChangeRequestBase{
			Ref: "main",
			SHA: baseSHA,
		},
	}
	err = c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo:   ref,
		Change: pr,
	})
	if err != nil {
		t.Fatalf("ChangeOpened failed: %v", err)
	}

	// Replay ChangeOpened: must be idempotent
	err = c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo:   ref,
		Change: pr,
	})
	if err != nil {
		t.Fatalf("Replay ChangeOpened failed: %v", err)
	}

	var comps v1alpha1.ComparisonList
	if err := cl.List(t.Context(), &comps, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comps.Items) != 1 {
		t.Fatalf("expected 1 comparison after PR opened + replay, got %d", len(comps.Items))
	}

	// 4. ChangeUpdatedEvent for PR #7 (new commit)
	pr.Head.SHA = head2SHA
	err = c.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo:       ref,
		OldHeadSHA: head1SHA,
		Change:     pr,
	})
	if err != nil {
		t.Fatalf("ChangeUpdated failed: %v", err)
	}

	// Replay ChangeUpdated: must be idempotent
	err = c.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo:       ref,
		OldHeadSHA: head1SHA,
		Change:     pr,
	})
	if err != nil {
		t.Fatalf("Replay ChangeUpdated failed: %v", err)
	}

	if err := cl.List(t.Context(), &comps, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comps.Items) != 1 {
		t.Fatalf("expected still 1 comparison after update, got %d", len(comps.Items))
	}
	if comps.Items[0].Spec.PullRequest.HeadSHA != head2SHA {
		t.Errorf("expected comparison head SHA %s, got %s", head2SHA, comps.Items[0].Spec.PullRequest.HeadSHA)
	}

	// 5. ChangeClosedEvent for PR #7
	pr.State = "closed"
	err = c.ConsumeEvent(t.Context(), ChangeClosedEvent{
		Repo:   ref,
		Change: pr,
	})
	if err != nil {
		t.Fatalf("ChangeClosed failed: %v", err)
	}

	// Verify comparison retained and labeled closed
	if err := cl.List(t.Context(), &comps, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comps.Items) != 1 {
		t.Fatalf("expected 1 comparison after close, got %d", len(comps.Items))
	}
	if comps.Items[0].Labels[LabelPRState] != StateClosed {
		t.Errorf("expected comparison pr-state=%s, got %q", StateClosed, comps.Items[0].Labels[LabelPRState])
	}

	// Verify candidate run for head2 is retained, orphaned candidate run for head1 is deleted
	var survivingCandRun v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-7-ccccccc"}, &survivingCandRun); err != nil {
		t.Errorf("expected candidate run pr-7-ccccccc to be retained, got err: %v", err)
	}
	var orphanRun v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-7-bbbbbbb"}, &orphanRun); !apierrors.IsNotFound(err) {
		t.Errorf("expected orphaned run pr-7-bbbbbbb to be deleted, got err: %v", err)
	}

	// Verify baseline run preserved
	var survivingRuns v1alpha1.RunList
	if err := cl.List(t.Context(), &survivingRuns, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	var foundBaseline bool
	for _, r := range survivingRuns.Items {
		if r.Spec.Repo.Commit == baseSHA {
			foundBaseline = true
		}
	}
	if !foundBaseline {
		t.Errorf("expected baseline run for %s to be preserved after PR close", baseSHA)
	}
}

// TestConsumer_BaselineReuse verifies that an existing Completed baseline Run is reused.
func TestConsumer_BaselineReuse(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	baseSHA := "1111111111111111111111111111111111111111"

	// Pre-seed completed baseline run
	completedBaseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "custom-completed-base-run",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelHeadSHA: baseSHA,
				LabelRepo:    "gke-labs_eval-runner",
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: baseSHA,
			},
			Model: "mockllm/model",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
		},
	}
	if err := cl.Create(t.Context(), completedBaseRun); err != nil {
		t.Fatalf("failed to create pre-seeded baseline run: %v", err)
	}

	c := New(cl, Config{
		Namespace:    "eval-runner",
		DefaultModel: "mockllm/model",
	})

	// Open PR against that base SHA
	err := c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 10,
			Head: forge.ChangeRequestHead{
				SHA: "2222222222222222222222222222222222222222",
			},
			Base: forge.ChangeRequestBase{
				SHA: baseSHA,
			},
		},
		CandidateCloneURL: "https://github.com/gke-labs/eval-runner.git",
		BaselineCloneURL:  "https://github.com/gke-labs/eval-runner.git",
	})
	if err != nil {
		t.Fatalf("ConsumeEvent failed: %v", err)
	}

	comp, err := FindComparisonForPR(t.Context(), cl, "eval-runner", "gke-labs/eval-runner", 10)
	if err != nil || comp == nil {
		t.Fatalf("failed to find comparison for PR #10: %v", err)
	}

	if comp.Spec.Baseline.Run != "custom-completed-base-run" {
		t.Errorf("expected comparison to reuse completed baseline run %q, got %q",
			"custom-completed-base-run", comp.Spec.Baseline.Run)
	}
}

// TestConsumer_MissingCloneURL_Fails verifies that when neither store nor hint has a clone URL,
// ConsumeEvent returns an error without synthesizing hostnames.
func TestConsumer_MissingCloneURL_Fails(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	c := New(cl, Config{
		Namespace:    "eval-runner",
		DefaultModel: "mockllm/model",
		Store:        nil,
	})

	err := c.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:   ref,
		Branch: "main",
		NewSHA: "1111111111111111111111111111111111111111",
	})
	if err == nil {
		t.Fatalf("expected error when clone URL is missing from both store and hint, got nil")
	}
	if !strings.Contains(err.Error(), "no clone URL available for repository") {
		t.Errorf("unexpected error message: %v", err)
	}
}

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working dir: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not find repo root (no go.mod found)")
		}
		dir = parent
	}
}

// TestControllerRole_ConsumerVerbs parses k8s/rbac.yaml and verifies that eval-runner-controller Role
// has create, update, patch, and delete on comparisons and runs in evalrunner.gke-labs.dev.
func TestControllerRole_ConsumerVerbs(t *testing.T) {
	root := findRepoRoot(t)
	manifestPath := filepath.Join(root, "k8s", "rbac.yaml")
	data, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("failed to read %s: %v", manifestPath, err)
	}

	decoder := yaml.NewYAMLOrJSONDecoder(bytes.NewReader(data), 4096)
	var controllerRole *rbacv1.Role
	for {
		var role rbacv1.Role
		err := decoder.Decode(&role)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatalf("failed to decode Role from %s: %v", manifestPath, err)
		}
		if role.Kind == "Role" && role.Name == "eval-runner-controller" && role.Namespace == "eval-runner" {
			controllerRole = &role
			break
		}
	}

	if controllerRole == nil {
		t.Fatalf("eval-runner-controller Role in namespace eval-runner not found in %s", manifestPath)
	}

	expectedVerbs := []string{"create", "update", "patch", "delete", "get", "list", "watch"}

	verbsForResource := func(resource string) map[string]bool {
		verbs := make(map[string]bool)
		for _, rule := range controllerRole.Rules {
			for _, group := range rule.APIGroups {
				if group == "evalrunner.gke-labs.dev" {
					for _, res := range rule.Resources {
						if res == resource {
							for _, v := range rule.Verbs {
								verbs[v] = true
							}
						}
					}
				}
			}
		}
		return verbs
	}

	for _, res := range []string{"comparisons", "runs"} {
		granted := verbsForResource(res)
		for _, v := range expectedVerbs {
			if !granted[v] {
				t.Errorf("eval-runner-controller Role is missing required verb %q on %s (granted: %v)", v, res, granted)
			}
		}
	}
}

// TestConsumer_ForkPullRequest_CloneURLs verifies that candidate Runs for fork PRs
// clone the fork repository (carrying CloneURL from the head side of the change request),
// while the baseline Run clones from the base repository.
func TestConsumer_ForkPullRequest_CloneURLs(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	baseRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	forkRef := forge.RepoRef{Host: "github.com", Owner: "codebot-robot", Name: "eval-runner"}
	baseURL := "https://github.com/gke-labs/eval-runner.git"
	forkURL := "https://github.com/codebot-robot/eval-runner.git"

	store := &fakeStore{
		repos: map[string]*forge.Repository{
			strings.ToLower(baseRef.String()): {
				Ref:           baseRef,
				DefaultBranch: "main",
				CloneURL:      baseURL,
			},
		},
	}

	c := New(cl, Config{
		Namespace:        "eval-runner",
		DefaultModel:     "mockllm/model",
		DefaultBatchSize: 8,
		TrackedRepos: []RepoConfig{
			{Name: "gke-labs/eval-runner", Ref: baseRef, Branches: []string{"main"}},
		},
		Store: store,
	})

	baseSHA := "1111111111111111111111111111111111111111"
	forkSHA1 := "2222222222222222222222222222222222222222"
	forkSHA2 := "3333333333333333333333333333333333333333"

	// 1. ChangeOpenedEvent for fork PR #363
	pr := forge.ChangeRequest{
		ID:     "363",
		Number: 363,
		Title:  "fix: fork PR bugfix",
		State:  "open",
		Head: forge.ChangeRequestHead{
			Ref:      "my-branch",
			SHA:      forkSHA1,
			RepoRef:  forkRef,
			CloneURL: forkURL,
		},
		Base: forge.ChangeRequestBase{
			Ref: "main",
			SHA: baseSHA,
		},
	}

	err := c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo:   baseRef,
		Change: pr,
	})
	if err != nil {
		t.Fatalf("ChangeOpened failed: %v", err)
	}

	// Verify Candidate Run has the fork's clone URL and commit
	candRunName := CandidateRunName("gke-labs/eval-runner", 363, forkSHA1, false)
	var candRun v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: candRunName}, &candRun); err != nil {
		t.Fatalf("failed to get candidate run %s: %v", candRunName, err)
	}
	if candRun.Spec.Repo.URL != forkURL {
		t.Errorf("candidate run spec.repo.url = %q, want fork URL %q", candRun.Spec.Repo.URL, forkURL)
	}
	if candRun.Spec.Repo.Commit != forkSHA1 {
		t.Errorf("candidate run spec.repo.commit = %q, want %q", candRun.Spec.Repo.Commit, forkSHA1)
	}
	if candRun.Labels[LabelRepo] != SanitizeLabelValue("codebot-robot/eval-runner") {
		t.Errorf("candidate run repo label = %q, want %q", candRun.Labels[LabelRepo], SanitizeLabelValue("codebot-robot/eval-runner"))
	}
	if candRun.Labels[LabelTargetRepo] != SanitizeLabelValue("gke-labs/eval-runner") {
		t.Errorf("candidate run target-repo label = %q, want %q", candRun.Labels[LabelTargetRepo], SanitizeLabelValue("gke-labs/eval-runner"))
	}

	// Verify Baseline Run has the base repo's clone URL and commit
	baseRunName := BaselineRunName("gke-labs/eval-runner", baseSHA, false)
	var baseRun v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: baseRunName}, &baseRun); err != nil {
		t.Fatalf("failed to get baseline run %s: %v", baseRunName, err)
	}
	if baseRun.Spec.Repo.URL != baseURL {
		t.Errorf("baseline run spec.repo.url = %q, want base URL %q", baseRun.Spec.Repo.URL, baseURL)
	}
	if baseRun.Spec.Repo.Commit != baseSHA {
		t.Errorf("baseline run spec.repo.commit = %q, want %q", baseRun.Spec.Repo.Commit, baseSHA)
	}
	if baseRun.Labels[LabelRepo] != SanitizeLabelValue("gke-labs/eval-runner") {
		t.Errorf("baseline run repo label = %q, want %q", baseRun.Labels[LabelRepo], SanitizeLabelValue("gke-labs/eval-runner"))
	}
	if baseRun.Labels[LabelTargetRepo] != SanitizeLabelValue("gke-labs/eval-runner") {
		t.Errorf("baseline run target-repo label = %q, want %q", baseRun.Labels[LabelTargetRepo], SanitizeLabelValue("gke-labs/eval-runner"))
	}

	// Verify Comparison references candidate and baseline runs
	comp, err := FindComparisonForPR(t.Context(), cl, "eval-runner", "gke-labs/eval-runner", 363)
	if err != nil || comp == nil {
		t.Fatalf("failed to find comparison for PR #363: %v", err)
	}
	if comp.Spec.Candidate.Run != candRunName {
		t.Errorf("comparison candidate run = %q, want %q", comp.Spec.Candidate.Run, candRunName)
	}
	if comp.Spec.Baseline.Run != baseRunName {
		t.Errorf("comparison baseline run = %q, want %q", comp.Spec.Baseline.Run, baseRunName)
	}

	// 2. ChangeUpdatedEvent (new commit pushed to fork)
	pr.Head.SHA = forkSHA2
	err = c.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo:       baseRef,
		OldHeadSHA: forkSHA1,
		Change:     pr,
	})
	if err != nil {
		t.Fatalf("ChangeUpdated failed: %v", err)
	}

	cand2RunName := CandidateRunName("gke-labs/eval-runner", 363, forkSHA2, false)
	var cand2Run v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: cand2RunName}, &cand2Run); err != nil {
		t.Fatalf("failed to get updated candidate run %s: %v", cand2RunName, err)
	}
	if cand2Run.Spec.Repo.URL != forkURL {
		t.Errorf("updated candidate run spec.repo.url = %q, want fork URL %q", cand2Run.Spec.Repo.URL, forkURL)
	}
	if cand2Run.Spec.Repo.Commit != forkSHA2 {
		t.Errorf("updated candidate run spec.repo.commit = %q, want %q", cand2Run.Spec.Repo.Commit, forkSHA2)
	}
}

func TestConsumer_LivePRNumbers(t *testing.T) {
	scheme := newTestScheme(t)
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	targetRepo := repoIdentifier(ref)
	sanitizedRepo := SanitizeLabelValue(targetRepo)

	compOpen := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-10",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:      "10",
				LabelRepo:    sanitizedRepo,
				LabelPRState: StateOpen,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     10,
			},
		},
	}
	compUnlabeled := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-20",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:   "20",
				LabelRepo: sanitizedRepo,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     20,
			},
		},
	}
	compClosed := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-30",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:      "30",
				LabelRepo:    sanitizedRepo,
				LabelPRState: StateClosed,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     30,
			},
		},
	}
	compOtherRepo := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-40",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:   "40",
				LabelRepo: "other_repo",
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: "other/repo",
				Number:     40,
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(compOpen, compUnlabeled, compClosed, compOtherRepo).
		Build()

	c := New(cl, Config{
		Namespace: "eval-runner",
	})

	live, err := c.LivePRNumbers(t.Context(), ref)
	if err != nil {
		t.Fatalf("LivePRNumbers failed: %v", err)
	}

	if !live[10] {
		t.Errorf("expected PR #10 to be live")
	}
	if !live[20] {
		t.Errorf("expected PR #20 (unlabeled) to be live")
	}
	if live[30] {
		t.Errorf("expected PR #30 (closed) not to be live")
	}
	if live[40] {
		t.Errorf("expected PR #40 (other repo) not to be live")
	}
}

func TestConsumer_ReconcileClusterState(t *testing.T) {
	scheme := newTestScheme(t)
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	targetRepo := repoIdentifier(ref)
	sanitizedRepo := SanitizeLabelValue(targetRepo)

	// PR #10: open comparison in cluster, but closed in store -> should be closed
	comp10 := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-10",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:   "10",
				LabelRepo: sanitizedRepo,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			Candidate: v1alpha1.ComparisonRunRef{Run: "pr-10-run"},
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     10,
			},
		},
	}
	run10 := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-10-run",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:   "10",
				LabelRepo: sanitizedRepo,
			},
		},
	}

	// PR #20: open comparison in cluster, open in store -> preserved
	comp20 := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-20",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:   "20",
				LabelRepo: sanitizedRepo,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     20,
			},
		},
	}

	// PR #30: already closed in cluster -> ignored
	comp30 := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-30",
			Namespace: "eval-runner",
			Labels: map[string]string{
				LabelPR:      "30",
				LabelRepo:    sanitizedRepo,
				LabelPRState: StateClosed,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     30,
			},
		},
	}

	cl := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(comp10, run10, comp20, comp30).
		Build()

	st := &fakeStore{
		repos: map[string]*forge.Repository{
			strings.ToLower(ref.String()): {Ref: ref},
		},
		changes: map[string]map[string]*forge.ChangeRequest{
			strings.ToLower(ref.String()): {
				"10": {
					Number: 10,
					State:  "closed",
					Merged: true,
				},
				"20": {
					Number: 20,
					State:  "open",
				},
				"30": {
					Number: 30,
					State:  "closed",
				},
			},
		},
	}

	c := New(cl, Config{
		Namespace: "eval-runner",
		Store:     st,
	})

	// Reconcile cluster state
	if err := c.ReconcileClusterState(t.Context(), ref); err != nil {
		t.Fatalf("ReconcileClusterState failed: %v", err)
	}

	// comp10 and run10 must be retained with pr-state=merged
	var checkComp10 v1alpha1.Comparison
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-10"}, &checkComp10); err != nil {
		t.Errorf("expected comparison pr-10 to be retained, got err: %v", err)
	} else if checkComp10.Labels[LabelPRState] != StateMerged {
		t.Errorf("expected pr-10 label %s=%s, got %q", LabelPRState, StateMerged, checkComp10.Labels[LabelPRState])
	}
	var checkRun10 v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-10-run"}, &checkRun10); err != nil {
		t.Errorf("expected run pr-10-run to be preserved, got err: %v", err)
	}

	// comp20 must still exist with pr-state=open
	var checkComp20 v1alpha1.Comparison
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-20"}, &checkComp20); err != nil {
		t.Errorf("expected comparison pr-20 to be preserved, got err: %v", err)
	}

	// comp30 must still exist with pr-state=closed
	var checkComp30 v1alpha1.Comparison
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-30"}, &checkComp30); err != nil {
		t.Errorf("expected comparison pr-30 to be preserved, got err: %v", err)
	}

	// Idempotency: second call succeeds without error and changes nothing
	if err := c.ReconcileClusterState(t.Context(), ref); err != nil {
		t.Fatalf("second ReconcileClusterState failed: %v", err)
	}
}

func TestConsumer_CloseRetain_OrphanDelete_ReopenOpen(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	ref := forge.RepoRef{
		Host:  "github.com",
		Owner: "gke-labs",
		Name:  "eval-runner",
	}

	c := New(cl, Config{
		Namespace:    "eval-runner",
		DefaultModel: "mockllm/model",
	})

	baseSHA := "1111111111111111111111111111111111111111"
	head1SHA := "2222222222222222222222222222222222222222"
	head2SHA := "3333333333333333333333333333333333333333"

	// 1. Open PR 77 at head1
	err := c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 77,
			State:  "open",
			Head:   forge.ChangeRequestHead{SHA: head1SHA, RepoRef: ref},
			Base:   forge.ChangeRequestBase{SHA: baseSHA},
		},
		CandidateCloneURL: "https://github.com/gke-labs/eval-runner.git",
		BaselineCloneURL:  "https://github.com/gke-labs/eval-runner.git",
	})
	if err != nil {
		t.Fatalf("ChangeOpened failed: %v", err)
	}

	var comp77 v1alpha1.Comparison
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-77"}, &comp77); err != nil {
		t.Fatalf("failed to get comparison: %v", err)
	}
	if comp77.Labels[LabelPRState] != StateOpen {
		t.Errorf("expected comparison to have pr-state=%s, got %q", StateOpen, comp77.Labels[LabelPRState])
	}

	// 2. Update PR 77 to head2
	err = c.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 77,
			State:  "open",
			Head:   forge.ChangeRequestHead{SHA: head2SHA, RepoRef: ref},
			Base:   forge.ChangeRequestBase{SHA: baseSHA},
		},
		CandidateCloneURL: "https://github.com/gke-labs/eval-runner.git",
		BaselineCloneURL:  "https://github.com/gke-labs/eval-runner.git",
	})
	if err != nil {
		t.Fatalf("ChangeUpdated failed: %v", err)
	}

	cand1Name := CandidateRunName("github.com/gke-labs/eval-runner", 77, head1SHA, false)
	cand2Name := CandidateRunName("github.com/gke-labs/eval-runner", 77, head2SHA, false)

	// Both runs exist before close
	var r1, r2 v1alpha1.Run
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: cand1Name}, &r1); err != nil {
		t.Fatalf("expected cand1 to exist: %v", err)
	}
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: cand2Name}, &r2); err != nil {
		t.Fatalf("expected cand2 to exist: %v", err)
	}

	// 3. Close PR 77
	err = c.ConsumeEvent(t.Context(), ChangeClosedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 77,
			State:  "closed",
			Head:   forge.ChangeRequestHead{RepoRef: ref},
		},
	})
	if err != nil {
		t.Fatalf("ChangeClosed failed: %v", err)
	}

	// Comparison retained with pr-state=closed
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-77"}, &comp77); err != nil {
		t.Fatalf("comparison should be retained on close: %v", err)
	}
	if comp77.Labels[LabelPRState] != StateClosed {
		t.Errorf("expected comparison pr-state=%s, got %q", StateClosed, comp77.Labels[LabelPRState])
	}

	// Candidate 2 (referenced) retained, Candidate 1 (orphan) deleted
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: cand2Name}, &r2); err != nil {
		t.Errorf("expected referenced candidate run %s to be retained, got: %v", cand2Name, err)
	}
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: cand1Name}, &r1); !apierrors.IsNotFound(err) {
		t.Errorf("expected orphan run %s to be deleted, got: %v", cand1Name, err)
	}

	// 4. Close with Merged: true
	err = c.ConsumeEvent(t.Context(), ChangeClosedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 77,
			State:  "closed",
			Merged: true,
			Head:   forge.ChangeRequestHead{RepoRef: ref},
		},
	})
	if err != nil {
		t.Fatalf("ChangeClosed (merged) failed: %v", err)
	}
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-77"}, &comp77); err != nil {
		t.Fatalf("failed to get comparison: %v", err)
	}
	if comp77.Labels[LabelPRState] != StateMerged {
		t.Errorf("expected comparison pr-state=%s, got %q", StateMerged, comp77.Labels[LabelPRState])
	}

	// 5. Reopen PR 77
	err = c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo: ref,
		Change: forge.ChangeRequest{
			Number: 77,
			State:  "open",
			Head:   forge.ChangeRequestHead{SHA: head2SHA, RepoRef: ref},
			Base:   forge.ChangeRequestBase{SHA: baseSHA},
		},
		CandidateCloneURL: "https://github.com/gke-labs/eval-runner.git",
		BaselineCloneURL:  "https://github.com/gke-labs/eval-runner.git",
	})
	if err != nil {
		t.Fatalf("ChangeOpened (reopen) failed: %v", err)
	}
	if err := cl.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: "pr-77"}, &comp77); err != nil {
		t.Fatalf("failed to get comparison: %v", err)
	}
	if comp77.Labels[LabelPRState] != StateOpen {
		t.Errorf("expected comparison pr-state=%s after reopen, got %q", StateOpen, comp77.Labels[LabelPRState])
	}
}

func TestConsumer_PullRequestsDisabled(t *testing.T) {
	cl := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	disabledRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "big-repo"}
	enabledRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "enabled-repo"}
	defaultRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "default-repo"}

	pullRequestsDisabled := false
	pullRequestsEnabled := true

	c := New(cl, Config{
		Namespace:        "eval-runner",
		DefaultModel:     "mockllm/model",
		DefaultBatchSize: 8,
		IsMultiRepo:      true,
		TrackedRepos: []RepoConfig{
			{Name: "gke-labs/big-repo", Ref: disabledRef, Branches: []string{"main"}, PullRequests: &pullRequestsDisabled},
			{Name: "gke-labs/enabled-repo", Ref: enabledRef, Branches: []string{"main"}, PullRequests: &pullRequestsEnabled},
			{Name: "gke-labs/default-repo", Ref: defaultRef, Branches: []string{"main"}},
		},
	})

	baseSHA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	head1SHA := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	head2SHA := "cccccccccccccccccccccccccccccccccccccccc"

	// 1. BranchAdvancedEvent for big-repo (pullRequests: false) must still create a baseline Run.
	err := c.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:     disabledRef,
		Branch:   "main",
		NewSHA:   baseSHA,
		CloneURL: "https://github.com/gke-labs/big-repo.git",
	})
	if err != nil {
		t.Fatalf("BranchAdvancedEvent failed: %v", err)
	}

	var runs v1alpha1.RunList
	if err := cl.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 1 {
		t.Fatalf("expected 1 baseline run after BranchAdvancedEvent, got %d", len(runs.Items))
	}

	// 2. ChangeOpenedEvent and ChangeUpdatedEvent for big-repo must be ignored.
	pr := forge.ChangeRequest{
		ID:     "12",
		Number: 12,
		Title:  "feat: expensive PR",
		State:  "open",
		Head:   forge.ChangeRequestHead{Ref: "feature", SHA: head1SHA, RepoRef: disabledRef},
		Base:   forge.ChangeRequestBase{Ref: "main", SHA: baseSHA},
	}
	if err := c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo:              disabledRef,
		Change:            pr,
		CandidateCloneURL: "https://github.com/gke-labs/big-repo.git",
		BaselineCloneURL:  "https://github.com/gke-labs/big-repo.git",
	}); err != nil {
		t.Fatalf("ChangeOpenedEvent for disabled repo failed: %v", err)
	}

	pr.Head.SHA = head2SHA
	if err := c.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo:              disabledRef,
		OldHeadSHA:        head1SHA,
		Change:            pr,
		CandidateCloneURL: "https://github.com/gke-labs/big-repo.git",
		BaselineCloneURL:  "https://github.com/gke-labs/big-repo.git",
	}); err != nil {
		t.Fatalf("ChangeUpdatedEvent for disabled repo failed: %v", err)
	}

	if err := cl.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 1 {
		t.Errorf("expected still only 1 baseline run for disabled repo, got %d", len(runs.Items))
	}
	var comps v1alpha1.ComparisonList
	if err := cl.List(t.Context(), &comps, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comps.Items) != 0 {
		t.Errorf("expected 0 comparisons for disabled repo, got %d", len(comps.Items))
	}

	// 3. Repositories with pullRequests: true or omitted continue creating PR Runs and Comparisons.
	for _, repoRef := range []forge.RepoRef{enabledRef, defaultRef} {
		repoURL := fmt.Sprintf("https://github.com/%s/%s.git", repoRef.Owner, repoRef.Name)
		if err := c.ConsumeEvent(t.Context(), ChangeOpenedEvent{
			Repo: repoRef,
			Change: forge.ChangeRequest{
				ID:     "21",
				Number: 21,
				Title:  "feat: allowed PR",
				State:  "open",
				Head:   forge.ChangeRequestHead{Ref: "feat", SHA: head1SHA, RepoRef: repoRef},
				Base:   forge.ChangeRequestBase{Ref: "main", SHA: baseSHA},
			},
			CandidateCloneURL: repoURL,
			BaselineCloneURL:  repoURL,
		}); err != nil {
			t.Fatalf("ChangeOpenedEvent for %s failed: %v", repoRef.String(), err)
		}
	}

	if err := cl.List(t.Context(), &comps, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comps.Items) != 2 {
		t.Errorf("expected 2 comparisons (for enabled and default repos), got %d", len(comps.Items))
	}
}

func TestConsumer_MultiModelBranchRuns(t *testing.T) {
	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	repoRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	models := []string{
		"google/gemini-3.8-flash",
		"google/gemini-3.7-flash",
		"google/gemini-4-neon",
	}

	// Verify explicit repo models work even when global DefaultModel is unset.
	eventConsumer := New(fakeClient, Config{
		Namespace:        "eval-runner",
		DefaultModel:     "",
		DefaultBatchSize: 8,
		TrackedRepos: []RepoConfig{
			{
				Name:     "gke-labs/eval-runner",
				Ref:      repoRef,
				Branches: []string{"main"},
				Models:   models,
			},
		},
	})

	commitSHA := "1234567890abcdef1234567890abcdef12345678"
	event := BranchAdvancedEvent{
		Repo:     repoRef,
		Branch:   "main",
		NewSHA:   commitSHA,
		CloneURL: "https://github.com/gke-labs/eval-runner.git",
	}
	if err := eventConsumer.ConsumeEvent(t.Context(), event); err != nil {
		t.Fatalf("BranchAdvancedEvent failed: %v", err)
	}

	var runs v1alpha1.RunList
	if err := fakeClient.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	if len(runs.Items) != 3 {
		t.Fatalf("expected 3 baseline runs (one per model), got %d", len(runs.Items))
	}

	byModel := make(map[string]v1alpha1.Run)
	for _, run := range runs.Items {
		if !strings.HasPrefix(run.Name, "base-") {
			t.Errorf("expected baseline run name to start with base-, got %q", run.Name)
		}
		if run.Labels[LabelBranch] != "main" {
			t.Errorf("run %s branch label = %q, want main", run.Name, run.Labels[LabelBranch])
		}
		byModel[run.Spec.Model] = run
	}

	wantPrimary := BaselineRunName("gke-labs/eval-runner", commitSHA, false)
	if byModel[models[0]].Name != wantPrimary {
		t.Errorf("primary model run name = %q, want %q", byModel[models[0]].Name, wantPrimary)
	}
	for _, secondary := range models[1:] {
		wantName := BaselineRunNameForModel("gke-labs/eval-runner", commitSHA, secondary, false)
		if byModel[secondary].Name != wantName {
			t.Errorf("secondary model %q run name = %q, want %q", secondary, byModel[secondary].Name, wantName)
		}
	}

	// compareModels is omitted (defaults to false), so no Comparisons should be created.
	var comparisons v1alpha1.ComparisonList
	if err := fakeClient.List(t.Context(), &comparisons, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comparisons.Items) != 0 {
		t.Errorf("expected 0 comparisons when compareModels is unset, got %d", len(comparisons.Items))
	}

	// Reordering models on the same commit must reuse existing runs without collisions or duplicates.
	eventConsumer.UpdateConfig(Config{
		Namespace:        "eval-runner",
		DefaultBatchSize: 8,
		TrackedRepos: []RepoConfig{
			{
				Name:     "gke-labs/eval-runner",
				Ref:      repoRef,
				Branches: []string{"main"},
				Models:   []string{models[1], models[0], models[2]},
			},
		},
	})
	if err := eventConsumer.ConsumeEvent(t.Context(), event); err != nil {
		t.Fatalf("reordered BranchAdvancedEvent failed: %v", err)
	}
	if err := fakeClient.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs after reorder: %v", err)
	}
	if len(runs.Items) != 3 {
		t.Fatalf("expected still 3 baseline runs after model reorder, got %d", len(runs.Items))
	}
}

func TestConsumer_MultiModelComparisonsAndPRPrimaryModel(t *testing.T) {
	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	repoRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	otherRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "legacy-repo"}

	compareModels := true
	budget := 12.5
	primaryModel := "google/gemini-3.8-flash"
	model2 := "google/gemini-3.7-flash"
	model3 := "google/gemini-4-neon"

	eventConsumer := New(fakeClient, Config{
		Namespace:                "eval-runner",
		DefaultModel:             "google/default-fallback",
		DefaultBatchSize:         8,
		DefaultMaxSamplesPerEval: 32,
		DefaultBudgetUSD:         &budget,
		IsMultiRepo:              true,
		TrackedRepos: []RepoConfig{
			{
				Name:          "gke-labs/eval-runner",
				Ref:           repoRef,
				Branches:      []string{"main"},
				Models:        []string{primaryModel, model2, model3},
				CompareModels: &compareModels,
			},
			{
				Name:     "gke-labs/legacy-repo",
				Ref:      otherRef,
				Branches: []string{"main"},
			},
		},
	})

	baseSHA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	headSHA := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	head2SHA := "cccccccccccccccccccccccccccccccccccccccc"

	// 1. Branch advance creates 3 multi-repo baseline Runs and 2 model-to-model Comparisons.
	if err := eventConsumer.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:     repoRef,
		Branch:   "main",
		NewSHA:   baseSHA,
		CloneURL: "https://github.com/gke-labs/eval-runner.git",
	}); err != nil {
		t.Fatalf("BranchAdvancedEvent failed: %v", err)
	}

	// Legacy repo without explicit models falls back to DefaultModel and creates 1 Run and 0 Comparisons.
	if err := eventConsumer.ConsumeEvent(t.Context(), BranchAdvancedEvent{
		Repo:     otherRef,
		Branch:   "main",
		NewSHA:   baseSHA,
		CloneURL: "https://github.com/gke-labs/legacy-repo.git",
	}); err != nil {
		t.Fatalf("legacy BranchAdvancedEvent failed: %v", err)
	}

	wantPrimaryRun := BaselineRunName("gke-labs/eval-runner", baseSHA, true)
	wantModel2Run := BaselineRunNameForModel("gke-labs/eval-runner", baseSHA, model2, true)
	wantModel3Run := BaselineRunNameForModel("gke-labs/eval-runner", baseSHA, model3, true)

	for _, testCase := range []struct {
		name  string
		model string
	}{
		{wantPrimaryRun, primaryModel},
		{wantModel2Run, model2},
		{wantModel3Run, model3},
		{BaselineRunName("gke-labs/legacy-repo", baseSHA, true), "google/default-fallback"},
	} {
		var run v1alpha1.Run
		if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: testCase.name}, &run); err != nil {
			t.Fatalf("expected run %s to exist: %v", testCase.name, err)
		}
		if run.Spec.Model != testCase.model {
			t.Errorf("run %s model = %q, want %q", testCase.name, run.Spec.Model, testCase.model)
		}
	}

	var comparisons v1alpha1.ComparisonList
	if err := fakeClient.List(t.Context(), &comparisons, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comparisons.Items) != 2 {
		t.Fatalf("expected 2 model-to-model comparisons, got %d", len(comparisons.Items))
	}

	for _, testCase := range []struct {
		candidateModel string
		candidateRun   string
	}{
		{model2, wantModel2Run},
		{model3, wantModel3Run},
	} {
		comparisonName := ModelComparisonName("gke-labs/eval-runner", baseSHA, primaryModel, testCase.candidateModel, true)
		var comparison v1alpha1.Comparison
		if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: comparisonName}, &comparison); err != nil {
			t.Fatalf("expected model comparison %s to exist: %v", comparisonName, err)
		}
		if comparison.Spec.Baseline.Run != wantPrimaryRun {
			t.Errorf("comparison %s baseline = %q, want %q", comparisonName, comparison.Spec.Baseline.Run, wantPrimaryRun)
		}
		if comparison.Spec.Candidate.Run != testCase.candidateRun {
			t.Errorf("comparison %s candidate = %q, want %q", comparisonName, comparison.Spec.Candidate.Run, testCase.candidateRun)
		}
		if comparison.Spec.PullRequest != nil {
			t.Errorf("model comparison %s must not have PullRequest set", comparisonName)
		}
		if comparison.Spec.Sampling == nil || comparison.Spec.Sampling.BatchSize != 8 || comparison.Spec.Sampling.MaxSamplesPerEval != 32 {
			t.Errorf("unexpected sampling spec on %s: %+v", comparisonName, comparison.Spec.Sampling)
		}
		if comparison.Spec.BudgetUSD == nil || *comparison.Spec.BudgetUSD != budget {
			t.Errorf("unexpected budget on %s: %v", comparisonName, comparison.Spec.BudgetUSD)
		}
		if comparison.Labels[LabelBranch] != "main" || comparison.Labels[LabelHeadSHA] != baseSHA {
			t.Errorf("unexpected labels on %s: %+v", comparisonName, comparison.Labels)
		}
	}

	// 2. LivePRNumbers must ignore model-to-model Comparisons.
	livePRs, err := eventConsumer.LivePRNumbers(t.Context(), repoRef)
	if err != nil {
		t.Fatalf("LivePRNumbers failed: %v", err)
	}
	if len(livePRs) != 0 {
		t.Errorf("expected 0 live PR numbers from model comparisons, got %v", livePRs)
	}

	// 3. Mark primary baseline Run Completed and open a PR: PR should use primaryModel and reuse wantPrimaryRun.
	var primaryRun v1alpha1.Run
	if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: wantPrimaryRun}, &primaryRun); err != nil {
		t.Fatalf("failed to get primary run: %v", err)
	}
	primaryRun.Status.Phase = v1alpha1.RunPhaseCompleted
	if err := fakeClient.Update(t.Context(), &primaryRun); err != nil {
		t.Fatalf("failed to mark primary run completed: %v", err)
	}

	if err := eventConsumer.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo: repoRef,
		Change: forge.ChangeRequest{
			ID:     "55",
			Number: 55,
			Title:  "feat: test PR primary model",
			State:  "open",
			Head:   forge.ChangeRequestHead{Ref: "feat", SHA: headSHA, RepoRef: repoRef},
			Base:   forge.ChangeRequestBase{Ref: "main", SHA: baseSHA},
		},
		CandidateCloneURL: "https://github.com/gke-labs/eval-runner.git",
		BaselineCloneURL:  "https://github.com/gke-labs/eval-runner.git",
	}); err != nil {
		t.Fatalf("ChangeOpenedEvent failed: %v", err)
	}

	prComparisonName := ComparisonName("gke-labs/eval-runner", 55, true)
	var prComparison v1alpha1.Comparison
	if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: prComparisonName}, &prComparison); err != nil {
		t.Fatalf("expected PR comparison %s to exist: %v", prComparisonName, err)
	}
	if prComparison.Spec.Baseline.Run != wantPrimaryRun {
		t.Errorf("PR comparison baseline = %q, want reused primary run %q", prComparison.Spec.Baseline.Run, wantPrimaryRun)
	}
	var candidateRun v1alpha1.Run
	if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: prComparison.Spec.Candidate.Run}, &candidateRun); err != nil {
		t.Fatalf("expected PR candidate run %s to exist: %v", prComparison.Spec.Candidate.Run, err)
	}
	if candidateRun.Spec.Model != primaryModel {
		t.Errorf("PR candidate run model = %q, want primary model %q", candidateRun.Spec.Model, primaryModel)
	}

	// 4. Reordering primary model while PR #55 is open and pushing a new commit at the same baseSHA
	// must NOT reuse the old primary model's baseline Run for the new primary model's candidate Run.
	eventConsumer.UpdateConfig(Config{
		Namespace:                "eval-runner",
		DefaultModel:             "google/default-fallback",
		DefaultBatchSize:         8,
		DefaultMaxSamplesPerEval: 32,
		DefaultBudgetUSD:         &budget,
		IsMultiRepo:              true,
		TrackedRepos: []RepoConfig{
			{
				Name:          "gke-labs/eval-runner",
				Ref:           repoRef,
				Branches:      []string{"main"},
				Models:        []string{model2, primaryModel, model3},
				CompareModels: &compareModels,
			},
			{
				Name:     "gke-labs/legacy-repo",
				Ref:      otherRef,
				Branches: []string{"main"},
			},
		},
	})

	if err := eventConsumer.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo:       repoRef,
		OldHeadSHA: headSHA,
		Change: forge.ChangeRequest{
			ID:     "55",
			Number: 55,
			Title:  "feat: test PR primary model",
			State:  "open",
			Head:   forge.ChangeRequestHead{Ref: "feat", SHA: head2SHA, RepoRef: repoRef},
			Base:   forge.ChangeRequestBase{Ref: "main", SHA: baseSHA},
		},
		CandidateCloneURL: "https://github.com/gke-labs/eval-runner.git",
		BaselineCloneURL:  "https://github.com/gke-labs/eval-runner.git",
	}); err != nil {
		t.Fatalf("ChangeUpdatedEvent after primary model reorder failed: %v", err)
	}

	if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: prComparisonName}, &prComparison); err != nil {
		t.Fatalf("failed to re-fetch PR comparison %s: %v", prComparisonName, err)
	}
	if prComparison.Spec.Baseline.Run != wantModel2Run {
		t.Errorf("PR comparison baseline after primary model reorder = %q, want %q (not %q)",
			prComparison.Spec.Baseline.Run, wantModel2Run, wantPrimaryRun)
	}
	var updatedBaselineRun v1alpha1.Run
	if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: prComparison.Spec.Baseline.Run}, &updatedBaselineRun); err != nil {
		t.Fatalf("failed to get updated baseline run: %v", err)
	}
	var updatedCandidateRun v1alpha1.Run
	if err := fakeClient.Get(t.Context(), client.ObjectKey{Namespace: "eval-runner", Name: prComparison.Spec.Candidate.Run}, &updatedCandidateRun); err != nil {
		t.Fatalf("failed to get updated candidate run: %v", err)
	}
	if updatedBaselineRun.Spec.Model != model2 || updatedCandidateRun.Spec.Model != model2 {
		t.Errorf("PR comparison models must match new primary %q, got baseline=%q candidate=%q",
			model2, updatedBaselineRun.Spec.Model, updatedCandidateRun.Spec.Model)
	}
}

func TestConsumer_PullRequestAuthorAndDraftFilters(t *testing.T) {
	fakeClient := fake.NewClientBuilder().WithScheme(newTestScheme(t)).Build()
	filteredRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"}
	unfilteredRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "unfiltered"}
	baseSHA := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	headSHA := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	draftTrue, draftFalse := true, false

	eventConsumer := New(fakeClient, Config{
		Namespace:        "eval-runner",
		DefaultModel:     "mockllm/model",
		DefaultBatchSize: 8,
		IsMultiRepo:      true,
		TrackedRepos: []RepoConfig{
			{
				Name:                  "gke-labs/kube-agents",
				Ref:                   filteredRef,
				Branches:              []string{"main"},
				PullRequestAuthors:    []string{"Alice"},
				SkipDraftPullRequests: true,
			},
			{
				Name:     "gke-labs/unfiltered",
				Ref:      unfilteredRef,
				Branches: []string{"main"},
			},
		},
	})

	makePR := func(ref forge.RepoRef, number int, author string, draft *bool) forge.ChangeRequest {
		return forge.ChangeRequest{
			ID: forge.ChangeRequestID(fmt.Sprintf("%d", number)), Number: number, Title: fmt.Sprintf("PR #%d", number),
			Author: author, Draft: draft, State: "open",
			Head: forge.ChangeRequestHead{Ref: "feat", SHA: headSHA, RepoRef: ref},
			Base: forge.ChangeRequestBase{Ref: "main", SHA: baseSHA},
		}
	}
	cloneURL := "https://github.com/gke-labs/kube-agents.git"

	// Skipped cases on filteredRef: non-matching author, draft PR, missing author, missing draft (gitremote fail-closed).
	skipped := []forge.ChangeRequest{
		makePR(filteredRef, 1, "bob", &draftFalse),
		makePR(filteredRef, 2, "alice", &draftTrue),
		makePR(filteredRef, 3, "", &draftFalse),
		makePR(filteredRef, 4, "alice", nil),
	}
	for _, change := range skipped {
		if err := eventConsumer.ConsumeEvent(t.Context(), ChangeOpenedEvent{
			Repo: filteredRef, Change: change, CandidateCloneURL: cloneURL, BaselineCloneURL: cloneURL,
		}); err != nil {
			t.Fatalf("ChangeOpenedEvent for skipped PR #%d failed: %v", change.Number, err)
		}
	}

	// Closing a PR that was never evaluated must remain a clean no-op.
	closedSkipped := skipped[0]
	closedSkipped.State = "closed"
	if err := eventConsumer.ConsumeEvent(t.Context(), ChangeClosedEvent{Repo: filteredRef, Change: closedSkipped}); err != nil {
		t.Fatalf("ChangeClosedEvent for skipped PR failed: %v", err)
	}

	var runs v1alpha1.RunList
	if err := fakeClient.List(t.Context(), &runs, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list runs: %v", err)
	}
	var comparisons v1alpha1.ComparisonList
	if err := fakeClient.List(t.Context(), &comparisons, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(runs.Items) != 0 || len(comparisons.Items) != 0 {
		t.Fatalf("expected 0 runs and 0 comparisons for skipped PRs, got %d runs and %d comparisons", len(runs.Items), len(comparisons.Items))
	}

	// Marking PR #2 ready for review (case-insensitive author "ALICE", Draft=false) triggers evaluation.
	readyPR := makePR(filteredRef, 2, "ALICE", &draftFalse)
	if err := eventConsumer.ConsumeEvent(t.Context(), ChangeUpdatedEvent{
		Repo: filteredRef, OldHeadSHA: headSHA, Change: readyPR, CandidateCloneURL: cloneURL, BaselineCloneURL: cloneURL,
	}); err != nil {
		t.Fatalf("ChangeUpdatedEvent for ready PR failed: %v", err)
	}

	// Unfiltered repo still evaluates PRs with empty author and nil draft (existing behavior unchanged).
	unfilteredURL := "https://github.com/gke-labs/unfiltered.git"
	if err := eventConsumer.ConsumeEvent(t.Context(), ChangeOpenedEvent{
		Repo: unfilteredRef, Change: makePR(unfilteredRef, 9, "", nil),
		CandidateCloneURL: unfilteredURL, BaselineCloneURL: unfilteredURL,
	}); err != nil {
		t.Fatalf("ChangeOpenedEvent for unfiltered repo failed: %v", err)
	}

	if err := fakeClient.List(t.Context(), &comparisons, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("failed to list comparisons: %v", err)
	}
	if len(comparisons.Items) != 2 {
		t.Fatalf("expected 2 comparisons (ready PR #2 + unfiltered PR #9), got %d", len(comparisons.Items))
	}
}
