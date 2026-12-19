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

package github

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/store"
)

func TestGitHubForge_Kind(t *testing.T) {
	f := New()
	if got := f.Kind(); got != "github.com" {
		t.Errorf("Kind() = %q, want %q", got, "github.com")
	}
}

func TestGitHubForge_Repository(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/repos/gke-labs/eval-runner" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"default_branch":"main","clone_url":"https://github.com/gke-labs/eval-runner.git"}`)
			return
		}
		if r.URL.Path == "/repos/gke-labs/not-found" {
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	f := New(WithBaseURL(server.URL))
	ctx := t.Context()

	// 1. Success case
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	repo, err := f.Repository(ctx, ref)
	if err != nil {
		t.Fatalf("Repository() failed: %v", err)
	}
	if repo.DefaultBranch != "main" {
		t.Errorf("DefaultBranch = %q, want %q", repo.DefaultBranch, "main")
	}
	if repo.CloneURL != "https://github.com/gke-labs/eval-runner.git" {
		t.Errorf("CloneURL = %q, want %q", repo.CloneURL, "https://github.com/gke-labs/eval-runner.git")
	}

	// 2. 404 case
	notFoundRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "not-found"}
	_, err = f.Repository(ctx, notFoundRef)
	if err == nil || !errors.Is(err, forge.ErrNotFound) {
		t.Errorf("Repository(not-found) err = %v, want forge.ErrNotFound", err)
	}
}

func TestGitHubForge_Branches_PaginationAnd404(t *testing.T) {
	var serverURL string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/repos/gke-labs/not-found/branches" {
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}

		if r.URL.Path == "/repos/gke-labs/eval-runner/branches" {
			w.Header().Set("Content-Type", "application/json")
			page := r.URL.Query().Get("page")
			if page == "2" {
				fmt.Fprint(w, `[{"name":"feature-2","commit":{"sha":"2222222222222222222222222222222222222222"}}]`)
				return
			}
			// Page 1
			nextLink := fmt.Sprintf(`<%s/repos/gke-labs/eval-runner/branches?page=2&per_page=100>; rel="next"`, serverURL)
			w.Header().Set("Link", nextLink)
			fmt.Fprint(w, `[{"name":"main","commit":{"sha":"1111111111111111111111111111111111111111"}}]`)
			return
		}
		http.NotFound(w, r)
	}))
	serverURL = server.URL
	defer server.Close()

	f := New(WithBaseURL(server.URL))
	ctx := t.Context()

	// 1. Pagination across 2 pages
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	branches, err := f.Branches(ctx, ref)
	if err != nil {
		t.Fatalf("Branches() failed: %v", err)
	}
	if len(branches) != 2 {
		t.Fatalf("Branches() returned %d branches, want 2", len(branches))
	}
	if branches[0].Name != "main" || branches[0].SHA != "1111111111111111111111111111111111111111" {
		t.Errorf("branches[0] = %+v", branches[0])
	}
	if branches[1].Name != "feature-2" || branches[1].SHA != "2222222222222222222222222222222222222222" {
		t.Errorf("branches[1] = %+v", branches[1])
	}

	// 2. 404 case
	notFoundRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "not-found"}
	_, err = f.Branches(ctx, notFoundRef)
	if err == nil || !errors.Is(err, forge.ErrNotFound) {
		t.Errorf("Branches(not-found) err = %v, want forge.ErrNotFound", err)
	}
}

func TestGitHubForge_ChangeRequests_PaginationAnd404(t *testing.T) {
	var serverURL string
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/repos/gke-labs/not-found/pulls" {
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}

		if r.URL.Path == "/repos/gke-labs/eval-runner/pulls" {
			w.Header().Set("Content-Type", "application/json")
			page := r.URL.Query().Get("page")
			if page == "2" {
				fmt.Fprint(w, `[
					{
						"id": 102,
						"number": 2,
						"title": "PR two",
						"user": {"login": "dev2"},
						"head": {"ref": "feat-2", "sha": "2222", "repo": {"clone_url": "https://github.com/fork/eval-runner.git"}},
						"base": {"ref": "main", "sha": "0000"},
						"state": "open",
						"draft": true,
						"updated_at": "2026-10-21T11:00:00Z"
					}
				]`)
				return
			}
			// Page 1
			nextLink := fmt.Sprintf(`<%s/repos/gke-labs/eval-runner/pulls?page=2&per_page=100>; rel="next"`, serverURL)
			w.Header().Set("Link", nextLink)
			fmt.Fprint(w, `[
				{
					"id": 101,
					"number": 1,
					"title": "PR one",
					"user": {"login": "dev1"},
					"head": {"ref": "feat-1", "sha": "1111", "repo": {"clone_url": "https://github.com/gke-labs/eval-runner.git"}},
					"base": {"ref": "main", "sha": "0000"},
					"state": "open",
					"draft": false,
					"updated_at": "2026-10-21T10:00:00Z"
				}
			]`)
			return
		}
		http.NotFound(w, r)
	}))
	serverURL = server.URL
	defer server.Close()

	f := New(WithBaseURL(server.URL))
	ctx := t.Context()

	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	crs, err := f.ChangeRequests(ctx, ref)
	if err != nil {
		t.Fatalf("ChangeRequests() failed: %v", err)
	}
	if len(crs) != 2 {
		t.Fatalf("ChangeRequests() returned %d items, want 2", len(crs))
	}
	if crs[0].Number != 1 || crs[0].ID != "1" || crs[0].Author != "dev1" || crs[0].Head.SHA != "1111" {
		t.Errorf("crs[0] = %+v", crs[0])
	}
	if crs[0].Draft == nil || *crs[0].Draft {
		t.Errorf("crs[0].Draft = %v, want non-nil false", crs[0].Draft)
	}
	if crs[0].Head.CloneURL != "https://github.com/gke-labs/eval-runner.git" {
		t.Errorf("crs[0].Head.CloneURL = %q, want https://github.com/gke-labs/eval-runner.git", crs[0].Head.CloneURL)
	}
	if crs[1].Number != 2 || crs[1].ID != "2" || crs[1].Author != "dev2" || crs[1].Head.RepoRef.Owner != "fork" {
		t.Errorf("crs[1] = %+v", crs[1])
	}
	if crs[1].Draft == nil || !*crs[1].Draft {
		t.Errorf("crs[1].Draft = %v, want non-nil true", crs[1].Draft)
	}
	if crs[1].Head.CloneURL != "https://github.com/fork/eval-runner.git" {
		t.Errorf("crs[1].Head.CloneURL = %q, want https://github.com/fork/eval-runner.git", crs[1].Head.CloneURL)
	}

	// 404 case
	notFoundRef := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "not-found"}
	_, err = f.ChangeRequests(ctx, notFoundRef)
	if err == nil || !errors.Is(err, forge.ErrNotFound) {
		t.Errorf("ChangeRequests(not-found) err = %v, want forge.ErrNotFound", err)
	}
}

func TestGitHubForge_Commit_SuccessAnd404(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/repos/gke-labs/eval-runner/commits/c0ffee" {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{
				"sha": "c0ffee",
				"parents": [{"sha": "parent1"}, {"sha": "parent2"}],
				"commit": {
					"author": {"date": "2026-10-21T09:00:00Z"},
					"message": "fix: resolve timeout\n\nDetailed commit body description."
				}
			}`)
			return
		}
		if r.URL.Path == "/repos/gke-labs/eval-runner/commits/notfound" {
			http.Error(w, `{"message":"Not Found"}`, http.StatusNotFound)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	f := New(WithBaseURL(server.URL))
	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	commit, err := f.Commit(ctx, ref, "c0ffee")
	if err != nil {
		t.Fatalf("Commit() failed: %v", err)
	}
	if commit.SHA != "c0ffee" {
		t.Errorf("SHA = %q, want %q", commit.SHA, "c0ffee")
	}
	if len(commit.Parents) != 2 || commit.Parents[0] != "parent1" || commit.Parents[1] != "parent2" {
		t.Errorf("Parents = %+v", commit.Parents)
	}
	if commit.Title != "fix: resolve timeout" {
		t.Errorf("Title = %q, want %q", commit.Title, "fix: resolve timeout")
	}

	// 404 case
	_, err = f.Commit(ctx, ref, "notfound")
	if err == nil || !errors.Is(err, forge.ErrNotFound) {
		t.Errorf("Commit(notfound) err = %v, want forge.ErrNotFound", err)
	}
}

func TestGitHubForge_Reporter_UpsertCommentAndSetStatus(t *testing.T) {
	var mu sync.Mutex
	comments := make(map[int64]string)
	statuses := make(map[string]map[string]any)
	nextCommentID := int64(100)

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		auth := r.Header.Get("Authorization")
		if auth != "Bearer valid-token" {
			http.Error(w, `{"message":"Bad credentials"}`, http.StatusUnauthorized)
			return
		}

		if r.URL.Path == "/user" && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"login":"eval-runner-bot"}`)
			return
		}

		// List or create comments: /repos/gke-labs/eval-runner/issues/42/comments
		if r.URL.Path == "/repos/gke-labs/eval-runner/issues/42/comments" {
			w.Header().Set("Content-Type", "application/json")
			if r.Method == http.MethodGet {
				var list []map[string]any
				for id, body := range comments {
					list = append(list, map[string]any{
						"id":   id,
						"body": body,
						"user": map[string]any{"login": "eval-runner-bot"},
					})
				}
				_ = json.NewEncoder(w).Encode(list)
				return
			}
			if r.Method == http.MethodPost {
				var req map[string]string
				_ = json.NewDecoder(r.Body).Decode(&req)
				id := nextCommentID
				nextCommentID++
				comments[id] = req["body"]
				w.WriteHeader(http.StatusCreated)
				_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "body": req["body"]})
				return
			}
		}

		// Update comment: /repos/gke-labs/eval-runner/issues/comments/{id}
		if strings.HasPrefix(r.URL.Path, "/repos/gke-labs/eval-runner/issues/comments/") && r.Method == http.MethodPatch {
			var id int64
			fmt.Sscanf(r.URL.Path, "/repos/gke-labs/eval-runner/issues/comments/%d", &id)
			var req map[string]string
			_ = json.NewDecoder(r.Body).Decode(&req)
			comments[id] = req["body"]
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": id, "body": req["body"]})
			return
		}

		// Create check run: /repos/gke-labs/eval-runner/check-runs
		if r.URL.Path == "/repos/gke-labs/eval-runner/check-runs" && r.Method == http.MethodPost {
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			statuses["c0ffee"] = req
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": int64(301)})
			return
		}

		http.NotFound(w, r)
	}))
	defer server.Close()

	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	// 1. Unauthenticated forge must return ErrUnauthorized
	unauthForge := New(WithBaseURL(server.URL))
	if _, err := unauthForge.UpsertComment(ctx, ref, "42", "key1", "body1"); !errors.Is(err, forge.ErrUnauthorized) {
		t.Errorf("unauthenticated UpsertComment err = %v, want forge.ErrUnauthorized", err)
	}
	if _, err := unauthForge.SetStatus(ctx, ref, "c0ffee", forge.Status{State: "success"}); !errors.Is(err, forge.ErrUnauthorized) {
		t.Errorf("unauthenticated SetStatus err = %v, want forge.ErrUnauthorized", err)
	}

	// 2. Authenticated forge: Create comment
	authForge := New(WithBaseURL(server.URL), WithToken("valid-token"))
	key := "<!-- marker -->"
	body := "Initial evaluation result"
	commentID, err := authForge.UpsertComment(ctx, ref, "42", key, body)
	if err != nil {
		t.Fatalf("UpsertComment(create) failed: %v", err)
	}
	if commentID != 100 {
		t.Errorf("UpsertComment(create) commentID = %d, want 100", commentID)
	}

	mu.Lock()
	if len(comments) != 1 || !strings.Contains(comments[100], "Initial evaluation result") {
		t.Errorf("comments after create = %+v", comments)
	}
	mu.Unlock()

	// 3. Authenticated forge: Update existing comment (upsert with same key)
	updatedBody := "Updated evaluation result"
	updatedID, err := authForge.UpsertComment(ctx, ref, "42", key, updatedBody)
	if err != nil {
		t.Fatalf("UpsertComment(update) failed: %v", err)
	}
	if updatedID != 100 {
		t.Errorf("UpsertComment(update) commentID = %d, want 100", updatedID)
	}

	mu.Lock()
	if len(comments) != 1 || !strings.Contains(comments[100], "Updated evaluation result") {
		t.Errorf("comments after update = %+v", comments)
	}
	mu.Unlock()

	// 4. Authenticated forge: SetStatus
	status := forge.Status{
		State:       "success",
		Context:     "eval-runner/ci",
		Description: "Passed all tests",
		TargetURL:   "https://eval-runner.example.com/comparisons/1",
	}
	statusID, err := authForge.SetStatus(ctx, ref, "c0ffee", status)
	if err != nil {
		t.Fatalf("SetStatus failed: %v", err)
	}
	if statusID != 301 {
		t.Errorf("SetStatus checkRunID = %d, want 301", statusID)
	}

	mu.Lock()
	if statuses["c0ffee"] == nil || statuses["c0ffee"]["conclusion"] != "success" {
		t.Errorf("statuses = %+v", statuses)
	}
	mu.Unlock()
}

func TestGitHubForge_Reporter_SetStatus_InProgressAndCompleted(t *testing.T) {
	var mu sync.Mutex
	var lastPayload map[string]any

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer valid-token" {
			http.Error(w, `{"message":"Bad credentials"}`, http.StatusUnauthorized)
			return
		}
		if r.URL.Path == "/user" && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"login":"eval-runner-bot"}`)
			return
		}
		if r.URL.Path == "/repos/gke-labs/eval-runner/check-runs" && r.Method == http.MethodPost {
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			mu.Lock()
			lastPayload = req
			mu.Unlock()
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": int64(501)})
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()

	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	f := New(WithBaseURL(server.URL), WithToken("valid-token"))

	tests := []struct {
		name           string
		input          forge.Status
		wantStatus     string
		wantConclusion any
	}{
		{
			name: "explicit in_progress without conclusion",
			input: forge.Status{
				Status:      "in_progress",
				Context:     "eval-runner / evals",
				Description: "running · 1 of 4 samples",
			},
			wantStatus:     "in_progress",
			wantConclusion: nil,
		},
		{
			name: "explicit completed with conclusion",
			input: forge.Status{
				Status:      "completed",
				Conclusion:  "success",
				Context:     "eval-runner / evals",
				Description: "IMPROVED",
			},
			wantStatus:     "completed",
			wantConclusion: "success",
		},
		{
			name: "legacy in_progress via State",
			input: forge.Status{
				State:       "in_progress",
				Context:     "eval-runner / evals",
				Description: "running",
			},
			wantStatus:     "in_progress",
			wantConclusion: nil,
		},
		{
			name: "legacy completed via State",
			input: forge.Status{
				State:       "failure",
				Context:     "eval-runner / evals",
				Description: "REGRESSED",
			},
			wantStatus:     "completed",
			wantConclusion: "failure",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			lastPayload = nil
			mu.Unlock()

			id, err := f.SetStatus(ctx, ref, "abcdef1234", tc.input)
			if err != nil {
				t.Fatalf("SetStatus failed: %v", err)
			}
			if id != 501 {
				t.Errorf("SetStatus checkRunID = %d, want 501", id)
			}

			mu.Lock()
			defer mu.Unlock()
			if lastPayload == nil {
				t.Fatal("expected check-runs payload to be recorded")
			}
			if lastPayload["status"] != tc.wantStatus {
				t.Errorf("payload status = %v, want %v", lastPayload["status"], tc.wantStatus)
			}
			if lastPayload["conclusion"] != tc.wantConclusion {
				t.Errorf("payload conclusion = %v, want %v", lastPayload["conclusion"], tc.wantConclusion)
			}
		})
	}
}

func TestGitHubForge_ETagAndPullRequest(t *testing.T) {
	tmpDir := t.TempDir()
	dbPath := filepath.Join(tmpDir, "github-forge-test.db")
	st, err := store.Open(dbPath)
	if err != nil {
		t.Fatalf("failed to open store: %v", err)
	}
	defer st.Close()

	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	var prHits, pullsHits int
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/repos/gke-labs/eval-runner/pulls/42":
			prHits++
			if r.Header.Get("If-None-Match") == `"pr-42-etag"` {
				w.Header().Set("ETag", `"pr-42-etag"`)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"pr-42-etag"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{
				"id": 4200,
				"number": 42,
				"title": "Fix something",
				"body": "Targets kube-agents/session-stop-fanout-reaches-card",
				"user": {"login": "alice"},
				"head": {"ref": "fix-branch", "sha": "1111111111111111111111111111111111111111"},
				"base": {"ref": "main", "sha": "0000000000000000000000000000000000000000"},
				"state": "open",
				"draft": true
			}`))
		case "/repos/gke-labs/eval-runner/pulls":
			pullsHits++
			if r.Header.Get("If-None-Match") == `"pulls-etag"` {
				w.Header().Set("ETag", `"pulls-etag"`)
				w.WriteHeader(http.StatusNotModified)
				return
			}
			w.Header().Set("ETag", `"pulls-etag"`)
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`[{
				"id": 4200,
				"number": 42,
				"title": "Fix something",
				"body": "Targets kube-agents/session-stop-fanout-reaches-card",
				"user": {"login": "alice"},
				"head": {"ref": "fix-branch", "sha": "1111111111111111111111111111111111111111"},
				"base": {"ref": "main", "sha": "0000000000000000000000000000000000000000"},
				"state": "open",
				"draft": true
			}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	f := New(WithBaseURL(ts.URL), WithStore(st))
	ctx := t.Context()

	// 1. Initial PullRequest(42) -> 200 OK
	cr, err := f.PullRequest(ctx, ref, 42)
	if err != nil {
		t.Fatalf("PullRequest failed: %v", err)
	}
	if cr == nil || cr.Number != 42 || cr.Title != "Fix something" || cr.Body != "Targets kube-agents/session-stop-fanout-reaches-card" || cr.Draft == nil || !*cr.Draft {
		t.Fatalf("unexpected change request: %+v", cr)
	}
	if prHits != 1 {
		t.Errorf("expected 1 pr hit, got %d", prHits)
	}

	// Verify validator staged in pending, not yet in store
	if _, err := st.GetEndpointSync(ref, "/repos/gke-labs/eval-runner/pulls/42"); !errors.Is(err, store.ErrNotFound) {
		t.Fatalf("expected validator NOT to be in store before batch commit, got %v", err)
	}

	pending := f.PopPendingEndpointSyncs(ref)
	if pending == nil || pending["/repos/gke-labs/eval-runner/pulls/42"] == nil || pending["/repos/gke-labs/eval-runner/pulls/42"].ETag != `"pr-42-etag"` {
		t.Fatalf("expected pending ETag, got %+v", pending)
	}

	// Save CR and EndpointSync atomically in batch
	if err := st.SaveSyncBatch(ctx, ref, &store.SyncBatch{
		Changes:       []forge.ChangeRequest{*cr},
		EndpointSyncs: pending,
	}); err != nil {
		t.Fatalf("SaveSyncBatch failed: %v", err)
	}

	// Now validator is in store
	ep, err := st.GetEndpointSync(ref, "/repos/gke-labs/eval-runner/pulls/42")
	if err != nil || ep == nil || ep.ETag != `"pr-42-etag"` {
		t.Fatalf("expected stored ETag after batch commit, got %+v (err: %v)", ep, err)
	}

	// 2. Second PullRequest(42) -> sends If-None-Match, server returns 304
	crCached, err := f.PullRequest(ctx, ref, 42)
	if err != nil {
		t.Fatalf("cached PullRequest failed: %v", err)
	}
	if crCached == nil || crCached.Number != 42 {
		t.Errorf("expected cached CR on 304, got %+v", crCached)
	}
	if prHits != 2 {
		t.Errorf("expected 2 pr hits, got %d", prHits)
	}

	// 3. ChangeRequests lists open PRs and stages ETag
	crs, err := f.ChangeRequests(ctx, ref)
	if err != nil {
		t.Fatalf("ChangeRequests failed: %v", err)
	}
	if len(crs) != 1 || crs[0].Number != 42 {
		t.Fatalf("unexpected change requests: %+v", crs)
	}
	if pullsHits != 1 {
		t.Errorf("expected 1 pulls hit, got %d", pullsHits)
	}

	pendingCRs := f.PopPendingEndpointSyncs(ref)
	if err := st.SaveSyncBatch(ctx, ref, &store.SyncBatch{
		Changes:       crs,
		EndpointSyncs: pendingCRs,
	}); err != nil {
		t.Fatalf("SaveSyncBatch with CRs failed: %v", err)
	}

	// 4. Second ChangeRequests sends If-None-Match and receives 304
	crsCached, err := f.ChangeRequests(ctx, ref)
	if err != nil {
		t.Fatalf("cached ChangeRequests failed: %v", err)
	}
	if len(crsCached) != 1 || crsCached[0].Number != 42 {
		t.Errorf("expected 1 cached CR on 304, got %d", len(crsCached))
	}
	if pullsHits != 2 {
		t.Errorf("expected 2 pulls hits, got %d", pullsHits)
	}

	// 5. ClearPendingEndpointSyncs clears pending
	f.stageEndpointSync(ref, "/test-clear", `"etag-clear"`, "")
	f.ClearPendingEndpointSyncs(ref)
	if p := f.PopPendingEndpointSyncs(ref); p != nil {
		t.Errorf("expected nil after ClearPendingEndpointSyncs, got %+v", p)
	}
}

func TestConvertPullResponse(t *testing.T) {
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	now := time.Now().Truncate(time.Second)

	tests := []struct {
		name       string
		input      pullResponse
		wantState  string
		wantMerged bool
	}{
		{
			name: "open pr",
			input: pullResponse{
				Number: 1,
				Title:  "Open PR",
				State:  "open",
				Merged: false,
			},
			wantState:  "open",
			wantMerged: false,
		},
		{
			name: "closed unmerged pr",
			input: pullResponse{
				Number: 2,
				Title:  "Closed PR",
				State:  "closed",
				Merged: false,
			},
			wantState:  "closed",
			wantMerged: false,
		},
		{
			name: "closed merged pr via merged flag",
			input: pullResponse{
				Number: 3,
				Title:  "Merged PR",
				State:  "closed",
				Merged: true,
			},
			wantState:  "closed",
			wantMerged: true,
		},
		{
			name: "closed merged pr via merged_at",
			input: pullResponse{
				Number:   4,
				Title:    "Merged PR with merged_at",
				State:    "closed",
				MergedAt: &now,
			},
			wantState:  "closed",
			wantMerged: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := convertPullResponse(ref, tc.input)
			if got.State != tc.wantState {
				t.Errorf("convertPullResponse().State = %q, want %q", got.State, tc.wantState)
			}
			if got.Merged != tc.wantMerged {
				t.Errorf("convertPullResponse().Merged = %v, want %v", got.Merged, tc.wantMerged)
			}
		})
	}
}

func TestGitHubForge_Reporter_SetStatus_ListBeforeCreate_UpdatesExisting(t *testing.T) {
	var mu sync.Mutex
	createdCount := 0
	updatedCount := 0
	lastStatus := ""

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		if r.URL.Path == "/user" && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"login":"eval-runner[bot]"}`)
			return
		}

		if r.URL.Path == "/repos/gke-labs/eval-runner/commits/c0ffee1234/check-runs" && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			if createdCount == 0 {
				fmt.Fprint(w, `{"total_count":0,"check_runs":[]}`)
				return
			}
			fmt.Fprintf(w, `{"total_count":1,"check_runs":[{"id":999,"name":"eval-runner / evals","head_sha":"c0ffee1234","status":%q,"app":{"id":1,"slug":"eval-runner"}}]}`, lastStatus)
			return
		}

		if r.URL.Path == "/repos/gke-labs/eval-runner/check-runs" && r.Method == http.MethodPost {
			createdCount++
			lastStatus = "in_progress"
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 999})
			return
		}

		if r.URL.Path == "/repos/gke-labs/eval-runner/check-runs/999" && r.Method == http.MethodPatch {
			updatedCount++
			var req map[string]any
			_ = json.NewDecoder(r.Body).Decode(&req)
			if s, ok := req["status"].(string); ok {
				lastStatus = s
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": 999})
			return
		}

		http.NotFound(w, r)
	}))
	defer server.Close()

	authForge := New(WithBaseURL(server.URL), WithToken("valid-token"))
	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	// 1. First call with CheckRunID: 0 -> creates check run
	id1, err := authForge.SetStatus(ctx, ref, "c0ffee1234", forge.Status{
		State:   "in_progress",
		Context: "eval-runner / evals",
	})
	if err != nil {
		t.Fatalf("first SetStatus failed: %v", err)
	}
	if id1 != 999 {
		t.Errorf("first SetStatus id = %d, want 999", id1)
	}

	// 2. Second call with CheckRunID: 0 (e.g. status write was lost)
	// should list first, find check run 999, and update it instead of creating
	id2, err := authForge.SetStatus(ctx, ref, "c0ffee1234", forge.Status{
		State:      "completed",
		Conclusion: "success",
		Context:    "eval-runner / evals",
	})
	if err != nil {
		t.Fatalf("second SetStatus failed: %v", err)
	}
	if id2 != 999 {
		t.Errorf("second SetStatus id = %d, want 999", id2)
	}

	mu.Lock()
	defer mu.Unlock()
	if createdCount != 1 {
		t.Errorf("createdCount = %d, want 1", createdCount)
	}
	if updatedCount != 1 {
		t.Errorf("updatedCount = %d, want 1", updatedCount)
	}
	if lastStatus != "completed" {
		t.Errorf("lastStatus = %q, want completed", lastStatus)
	}
}

func TestGitHubForge_Reporter_SetStatus_ExternalID(t *testing.T) {
	var mu sync.Mutex
	type checkRunData struct {
		name       string
		headSHA    string
		externalID string
		status     string
	}
	checkRuns := make(map[int64]*checkRunData)
	nextCheckRunID := int64(100)
	var lastCreatedExternalID string
	var lastUpdatedExternalID string

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()

		if r.URL.Path == "/user" && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			fmt.Fprint(w, `{"login":"eval-runner[bot]"}`)
			return
		}

		// GET /repos/{owner}/{repo}/commits/{ref}/check-runs
		if strings.HasPrefix(r.URL.Path, "/repos/gke-labs/eval-runner/commits/c0ffee1234/check-runs") && r.Method == http.MethodGet {
			w.Header().Set("Content-Type", "application/json")
			checkName := r.URL.Query().Get("check_name")
			var items []map[string]any
			for id, run := range checkRuns {
				if checkName != "" && run.name != checkName {
					continue
				}
				items = append(items, map[string]any{
					"id":          id,
					"name":        run.name,
					"head_sha":    run.headSHA,
					"external_id": run.externalID,
					"status":      run.status,
					"app": map[string]any{
						"id":   1,
						"slug": "eval-runner",
					},
				})
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"total_count": len(items),
				"check_runs":  items,
			})
			return
		}

		// POST /repos/{owner}/{repo}/check-runs
		if r.URL.Path == "/repos/gke-labs/eval-runner/check-runs" && r.Method == http.MethodPost {
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			nextCheckRunID++
			newID := nextCheckRunID
			externalID, _ := payload["external_id"].(string)
			lastCreatedExternalID = externalID
			name, _ := payload["name"].(string)
			headSHA, _ := payload["head_sha"].(string)
			statusValue, _ := payload["status"].(string)
			checkRuns[newID] = &checkRunData{
				name:       name,
				headSHA:    headSHA,
				externalID: externalID,
				status:     statusValue,
			}
			w.WriteHeader(http.StatusCreated)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": newID})
			return
		}

		// PATCH /repos/{owner}/{repo}/check-runs/{id}
		if strings.HasPrefix(r.URL.Path, "/repos/gke-labs/eval-runner/check-runs/") && r.Method == http.MethodPatch {
			parts := strings.Split(r.URL.Path, "/")
			var targetID int64
			fmt.Sscanf(parts[len(parts)-1], "%d", &targetID)
			var payload map[string]any
			if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			if run, ok := checkRuns[targetID]; ok {
				if externalID, ok := payload["external_id"].(string); ok {
					run.externalID = externalID
					lastUpdatedExternalID = externalID
				}
				if statusValue, ok := payload["status"].(string); ok {
					run.status = statusValue
				}
			}
			w.WriteHeader(http.StatusOK)
			_ = json.NewEncoder(w).Encode(map[string]any{"id": targetID})
			return
		}

		http.NotFound(w, r)
	}))
	defer server.Close()

	authForge := New(WithBaseURL(server.URL), WithToken("valid-token"))
	ctx := t.Context()
	ref := forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}

	// 1. Create sets external_id
	expectedExternalID := "comparison-uid-100/c0ffee1234"
	createdID, err := authForge.SetStatus(ctx, ref, "c0ffee1234", forge.Status{
		State:      "in_progress",
		Context:    "eval-runner / evals",
		ExternalID: expectedExternalID,
	})
	if err != nil {
		t.Fatalf("first SetStatus failed: %v", err)
	}
	if lastCreatedExternalID != expectedExternalID {
		t.Errorf("lastCreatedExternalID = %q, want %q", lastCreatedExternalID, expectedExternalID)
	}

	// 2. Add a newer slug-only candidate with empty external_id and the same name
	mu.Lock()
	newerSlugOnlyID := createdID + 50
	checkRuns[newerSlugOnlyID] = &checkRunData{
		name:       "eval-runner / evals",
		headSHA:    "c0ffee1234",
		externalID: "",
		status:     "in_progress",
	}
	mu.Unlock()

	// 3. Second SetStatus with CheckRunID: 0 should prefer the exact external_id match (createdID, older)
	// over the newer slug-only candidate (newerSlugOnlyID).
	// Under newest-wins logic, this would fail by adopting newerSlugOnlyID.
	updatedID, err := authForge.SetStatus(ctx, ref, "c0ffee1234", forge.Status{
		State:      "completed",
		Conclusion: "success",
		Context:    "eval-runner / evals",
		ExternalID: expectedExternalID,
	})
	if err != nil {
		t.Fatalf("second SetStatus failed: %v", err)
	}
	if updatedID != createdID {
		t.Errorf("updatedID = %d, want createdID %d (newer slug-only was %d)", updatedID, createdID, newerSlugOnlyID)
	}
	if lastUpdatedExternalID != expectedExternalID {
		t.Errorf("lastUpdatedExternalID = %q, want %q", lastUpdatedExternalID, expectedExternalID)
	}
	mu.Lock()
	if checkRuns[newerSlugOnlyID].status != "in_progress" {
		t.Errorf("newer slug-only check run should remain in_progress, got %q", checkRuns[newerSlugOnlyID].status)
	}
	mu.Unlock()

	// 4. Test fallback to legacy slug match when no external_id matches
	mu.Lock()
	delete(checkRuns, createdID) // remove the check run matching expectedExternalID
	mu.Unlock()

	fallbackID, err := authForge.SetStatus(ctx, ref, "c0ffee1234", forge.Status{
		State:      "completed",
		Conclusion: "success",
		Context:    "eval-runner / evals",
		ExternalID: "new-comparison-uid-999/c0ffee1234",
	})
	if err != nil {
		t.Fatalf("third SetStatus fallback failed: %v", err)
	}
	if fallbackID != newerSlugOnlyID {
		t.Errorf("fallbackID = %d, want newerSlugOnlyID %d", fallbackID, newerSlugOnlyID)
	}
}
