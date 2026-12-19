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
	"fmt"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// LabelPR tracks the pull request number on created Runs and Comparisons.
	LabelPR = "evalrunner.gke-labs.dev/pr"

	// LabelPRState tracks the pull request state ("open", "merged", "closed") on Comparisons.
	LabelPRState = "evalrunner.gke-labs.dev/pr-state"

	// StateOpen is the PR state label value for open pull requests.
	StateOpen = "open"

	// StateMerged is the PR state label value for merged pull requests.
	StateMerged = "merged"

	// StateClosed is the PR state label value for closed pull requests.
	StateClosed = "closed"

	// LabelTargetRepo tracks the target repository identifier on created Runs and Comparisons.
	LabelTargetRepo = "evalrunner.gke-labs.dev/target-repo"

	// LabelRepo tracks the repository identifier on created Runs and Comparisons.
	LabelRepo = "evalrunner.gke-labs.dev/repo"

	// LabelHeadSHA tracks the git commit SHA on created Runs and Comparisons.
	LabelHeadSHA = "evalrunner.gke-labs.dev/head-sha"

	// LabelBranch tracks the branch name on created baseline Runs.
	LabelBranch = configkeys.LabelBranch

	// LabelTopUp tracks the top-up window/epoch index (e.g. "2", "3") on top-up baseline Runs.
	LabelTopUp = "evalrunner.gke-labs.dev/topup"

	// AnnotationCommitTime tracks the commit timestamp (RFC3339) on created baseline Runs.
	AnnotationCommitTime = "evalrunner.gke-labs.dev/commit-time"

	// DefaultNamespace is the fallback namespace for Runs and Comparisons.
	DefaultNamespace = "eval-runner"

	// DefaultBatchSize is the default initial sample batch size.
	DefaultBatchSize = 8

	// DefaultMaxSamplesPerEval is the default cap for adaptive eval samples.
	DefaultMaxSamplesPerEval = 64
)

// EventKind identifies the kind of event emitted by the Syncer or webhook.
type EventKind string

const (
	// EventBranchAdvanced is emitted when a branch head changes SHA or a new branch is discovered.
	EventBranchAdvanced EventKind = "BranchAdvanced"

	// EventChangeOpened is emitted when a new change request is discovered or transitions from closed to open.
	EventChangeOpened EventKind = "ChangeOpened"

	// EventChangeUpdated is emitted when an open change request's head SHA or metadata changes.
	EventChangeUpdated EventKind = "ChangeUpdated"

	// EventChangeClosed is emitted when a change request transitions to closed or merged.
	EventChangeClosed EventKind = "ChangeClosed"
)

// Event represents a typed event processed by Consumer.
type Event interface {
	EventKind() EventKind
	Repository() forge.RepoRef
}

// BranchAdvancedEvent is emitted when a branch advances to a new commit SHA.
type BranchAdvancedEvent struct {
	Repo       forge.RepoRef
	Branch     string
	OldSHA     string
	NewSHA     string
	Commit     *forge.Commit
	CommitTime string
	CloneURL   string
}

func (e BranchAdvancedEvent) EventKind() EventKind      { return EventBranchAdvanced }
func (e BranchAdvancedEvent) Repository() forge.RepoRef { return e.Repo }

// ChangeOpenedEvent is emitted when a change request is opened.
type ChangeOpenedEvent struct {
	Repo              forge.RepoRef
	Change            forge.ChangeRequest
	CandidateCloneURL string
	BaselineCloneURL  string
}

func (e ChangeOpenedEvent) EventKind() EventKind      { return EventChangeOpened }
func (e ChangeOpenedEvent) Repository() forge.RepoRef { return e.Repo }

// ChangeUpdatedEvent is emitted when an open change request is updated.
type ChangeUpdatedEvent struct {
	Repo              forge.RepoRef
	OldHeadSHA        string
	Change            forge.ChangeRequest
	CandidateCloneURL string
	BaselineCloneURL  string
}

func (e ChangeUpdatedEvent) EventKind() EventKind      { return EventChangeUpdated }
func (e ChangeUpdatedEvent) Repository() forge.RepoRef { return e.Repo }

// ChangeClosedEvent is emitted when a change request is closed or merged.
type ChangeClosedEvent struct {
	Repo   forge.RepoRef
	Change forge.ChangeRequest
}

func (e ChangeClosedEvent) EventKind() EventKind      { return EventChangeClosed }
func (e ChangeClosedEvent) Repository() forge.RepoRef { return e.Repo }

// RepoConfig specifies a repository to track and its baseline branches.
type RepoConfig struct {
	Name                  string        `json:"name"`
	Ref                   forge.RepoRef `json:"ref,omitempty"`
	CloneURL              string        `json:"cloneURL,omitempty"`
	Branches              []string      `json:"branches,omitempty"`
	PullRequests          *bool         `json:"pullRequests,omitempty"`
	PullRequestAuthors    []string      `json:"pullRequestAuthors,omitempty"`
	SkipDraftPullRequests bool          `json:"skipDraftPullRequests,omitempty"`
	Models                []string      `json:"models,omitempty"`
	CompareModels         *bool         `json:"compareModels,omitempty"`
	// EvalSubset optionally configures stratified subset selection on periodic head top-up Runs.
	EvalSubset *v1alpha1.EvalSubsetSpec `json:"evalSubset,omitempty"`
}

// PullRequestsEnabled reports whether automatic pull request evaluation is enabled for this repository.
// It defaults to true when PullRequests is unset.
func (repo RepoConfig) PullRequestsEnabled() bool {
	return repo.PullRequests == nil || *repo.PullRequests
}

// ShouldEvaluateChangeRequest reports whether automatic pull request evaluation should run
// for cr under this repository's configuration. Filters fail closed when the forge does not
// populate the required metadata (empty Author for pullRequestAuthors, nil Draft for
// skipDraftPullRequests).
func (repo RepoConfig) ShouldEvaluateChangeRequest(cr forge.ChangeRequest) bool {
	if !repo.PullRequestsEnabled() {
		return false
	}
	if repo.SkipDraftPullRequests && (cr.Draft == nil || *cr.Draft) {
		return false
	}
	if len(repo.PullRequestAuthors) > 0 {
		author := strings.TrimSpace(cr.Author)
		if author == "" {
			return false
		}
		matched := false
		for _, allowed := range repo.PullRequestAuthors {
			if trimmed := strings.TrimSpace(allowed); trimmed != "" && strings.EqualFold(trimmed, author) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// NormalizeAuthors trims whitespace from each author entry, rejects empty entries,
// and deduplicates case-insensitively while preserving first-seen order.
func NormalizeAuthors(authors []string) ([]string, error) {
	seen := make(map[string]bool, len(authors))
	normalized := make([]string, 0, len(authors))
	for _, author := range authors {
		trimmed := strings.TrimSpace(author)
		if trimmed == "" {
			return nil, fmt.Errorf("pullRequestAuthors entries cannot be empty")
		}
		key := strings.ToLower(trimmed)
		if seen[key] {
			continue
		}
		seen[key] = true
		normalized = append(normalized, trimmed)
	}
	return normalized, nil
}

// CompareModelsEnabled reports whether automatic same-commit model-to-model Comparisons
// are enabled for this repository. It defaults to false when CompareModels is unset.
func (repo RepoConfig) CompareModelsEnabled() bool {
	return repo.CompareModels != nil && *repo.CompareModels
}

// MatchesRef reports whether this repository configuration refers to ref.
func (repo RepoConfig) MatchesRef(ref forge.RepoRef) bool {
	if !repo.Ref.IsZero() {
		return repo.Ref.Equal(ref)
	}
	if repo.Name == "" {
		return false
	}
	identifier := repoIdentifier(ref)
	return strings.EqualFold(repo.Name, identifier) || strings.EqualFold(repo.Name, ref.String())
}

// NormalizeModels trims whitespace from each model entry, rejects empty entries,
// and deduplicates while preserving first-seen order.
func NormalizeModels(models []string) ([]string, error) {
	for _, model := range models {
		if strings.TrimSpace(model) == "" {
			return nil, fmt.Errorf("model entries cannot be empty")
		}
	}
	return dedupeNonEmptyModels(models), nil
}

func dedupeNonEmptyModels(models []string) []string {
	if len(models) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(models))
	normalized := make([]string, 0, len(models))
	for _, model := range models {
		trimmed := strings.TrimSpace(model)
		if trimmed == "" || seen[trimmed] {
			continue
		}
		seen[trimmed] = true
		normalized = append(normalized, trimmed)
	}
	return normalized
}

// ResolvedModels returns the deduplicated list of tracked models for this repository.
// When Models is omitted or empty, it falls back to defaultModel.
// The first model in the returned slice is the primary baseline model.
func (repo RepoConfig) ResolvedModels(defaultModel string) []string {
	if normalized := dedupeNonEmptyModels(repo.Models); len(normalized) > 0 {
		return normalized
	}
	if trimmed := strings.TrimSpace(defaultModel); trimmed != "" {
		return []string{trimmed}
	}
	return nil
}

// PrimaryModel returns the primary baseline model for this repository, defaulting to defaultModel.
func (repo RepoConfig) PrimaryModel(defaultModel string) string {
	models := repo.ResolvedModels(defaultModel)
	if len(models) == 0 {
		return ""
	}
	return models[0]
}

// RepoGetter retrieves stored repository metadata by reference.
type RepoGetter interface {
	GetRepository(repo forge.RepoRef) (*forge.Repository, bool)
}

// ChangeRequestGetter retrieves stored change requests by reference and number or ID.
type ChangeRequestGetter interface {
	GetChangeRequest(repo forge.RepoRef, numberOrID string) (*forge.ChangeRequest, error)
}

// Config holds configuration options for Consumer.
type Config struct {
	Namespace                string
	DefaultModel             string
	DefaultCohort            string
	DefaultBatchSize         int
	DefaultMaxSamplesPerEval int
	DefaultBudgetUSD         *float64
	TrackedRepos             []RepoConfig
	IsMultiRepo              bool
	Store                    RepoGetter
	// RunClient optionally directs Run operations to a dedicated sessionserver.
	// When nil, Run operations use the primary client passed to New.
	RunClient client.Client
}

// IsMultiRepo reports whether a repository allow-list or configuration permits more than one repository.
// Exactly one exported multi-repository naming rule used by both controller and webhook binaries.
// A wildcard "*" entry permits multiple repositories. Duplicate repository entries are normalized and deduplicated.
func IsMultiRepo(repos []string) bool {
	seen := make(map[string]bool)
	for _, r := range repos {
		r = strings.TrimSpace(r)
		if r == "" {
			continue
		}
		if r == "*" {
			return true
		}
		seen[strings.ToLower(r)] = true
	}
	return len(seen) > 1
}
