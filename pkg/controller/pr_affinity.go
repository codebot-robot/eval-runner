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
	"fmt"
	"net/http"
	"strings"
	"sync"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
	"github.com/gke-labs/eval-runner/pkg/github"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

var errGitHubClientUnavailable = errors.New("github client unavailable")

// publicGitHubClientCache caches a credential-free HTTPClient for read-only
// public GitHub fallback so unauthenticated rate-limit state persists across calls.
type publicGitHubClientCache struct {
	mu      sync.Mutex
	baseURL string
	client  *github.HTTPClient
}

type pullRequestLookupConfig struct {
	getPrimaryClient      func(ctx context.Context) (github.Client, error)
	baseURL               string
	rateLimitFloorPercent int
	allowDefaultBaseURL   bool
}

type pullRequestFilesResult struct {
	files     []github.PullRequestFile
	truncated bool
}

// getPublicClient returns a cached credential-free client for read-only public
// fallback. It returns nil when primary is a non-HTTPClient stub without baseURL,
// or when neither primary nor baseURL is configured and allowDefaultBaseURL is
// false, avoiding accidental live requests to api.github.com in unit tests.
func (c *publicGitHubClientCache) getPublicClient(
	primary github.Client,
	configuredBaseURL string,
	floorPercent int,
	allowDefaultBaseURL bool,
) *github.HTTPClient {
	baseURL := strings.TrimRight(configuredBaseURL, "/")
	httpClient, isHTTPClient := primary.(*github.HTTPClient)
	if primary != nil && (!isHTTPClient || httpClient == nil) && baseURL == "" {
		return nil
	}
	if baseURL == "" && httpClient != nil {
		baseURL = httpClient.BaseURL()
	}
	if baseURL == "" {
		if !allowDefaultBaseURL {
			return nil
		}
		baseURL = "https://api.github.com"
	}

	c.mu.Lock()
	defer c.mu.Unlock()

	if c.client == nil || c.baseURL != baseURL {
		if httpClient != nil && httpClient.BaseURL() == baseURL {
			c.client = httpClient.Unauthenticated()
		} else {
			c.client = github.NewHTTPClient(github.HTTPClientConfig{BaseURL: baseURL})
		}
		c.baseURL = baseURL
	}
	c.client.SetRateFloorPercent(floorPercent)
	return c.client
}

func isPullRequestAuthOrNotFoundError(err error) bool {
	var permanentErr *github.PermanentError
	return errors.As(err, &permanentErr) && (permanentErr.StatusCode == http.StatusUnauthorized ||
		permanentErr.StatusCode == http.StatusForbidden ||
		permanentErr.StatusCode == http.StatusNotFound)
}

func formatPullRequestFallbackError(operation string, authErr, publicErr error) error {
	var authPermanentErr, publicPermanentErr *github.PermanentError
	if errors.As(authErr, &authPermanentErr) && authPermanentErr.StatusCode > 0 &&
		errors.As(publicErr, &publicPermanentErr) && publicPermanentErr.StatusCode > 0 {
		return &github.PermanentError{
			StatusCode: publicPermanentErr.StatusCode,
			Message:    fmt.Sprintf("%s unavailable (authenticated HTTP %d, public fallback HTTP %d)", operation, authPermanentErr.StatusCode, publicPermanentErr.StatusCode),
		}
	}
	return fmt.Errorf("authenticated %s lookup failed (%v); public fallback failed: %w", operation, authErr, publicErr)
}

// doGitHubReadWithPublicFallback tries the configured GitHub client first to
// preserve private-repo access and higher rate limits, then falls back to a
// read-only unauthenticated lookup when no credentials exist or an
// installation-scoped token lacks access to a tracked public repository
// (HTTP 401/403/404).
func doGitHubReadWithPublicFallback[T any](
	ctx context.Context,
	cache *publicGitHubClientCache,
	cfg pullRequestLookupConfig,
	operation, owner, repo string,
	number int,
	call func(github.Client) (T, error),
) (T, error) {
	var zero T
	gitHubClient, primaryErr := cfg.getPrimaryClient(ctx)
	if primaryErr == nil && gitHubClient != nil {
		result, callErr := call(gitHubClient)
		if callErr == nil {
			return result, nil
		}
		if httpClient, ok := gitHubClient.(*github.HTTPClient); ok && !httpClient.HasCredentials() {
			return zero, callErr
		}
		if !isPullRequestAuthOrNotFoundError(callErr) {
			return zero, callErr
		}
		primaryErr = callErr
	}

	publicClient := cache.getPublicClient(gitHubClient, cfg.baseURL, cfg.rateLimitFloorPercent, cfg.allowDefaultBaseURL)
	if publicClient == nil {
		if primaryErr != nil {
			return zero, primaryErr
		}
		return zero, errGitHubClientUnavailable
	}
	if primaryErr != nil {
		log.FromContext(ctx).Info("authenticated GitHub lookup failed; retrying unauthenticated",
			"operation", operation, "repository", owner+"/"+repo, "pr", number, "error", primaryErr)
	}
	result, publicErr := call(publicClient)
	if publicErr == nil {
		return result, nil
	}
	if primaryErr != nil {
		return zero, formatPullRequestFallbackError(operation, primaryErr, publicErr)
	}
	return zero, publicErr
}

func (c *publicGitHubClientCache) listPullRequestFiles(
	ctx context.Context,
	cfg pullRequestLookupConfig,
	owner, repo string,
	number int,
) ([]github.PullRequestFile, bool, error) {
	result, err := doGitHubReadWithPublicFallback(ctx, c, cfg, "PR files", owner, repo, number, func(client github.Client) (pullRequestFilesResult, error) {
		files, truncated, listErr := client.ListPullRequestFiles(ctx, owner, repo, number)
		return pullRequestFilesResult{files: files, truncated: truncated}, listErr
	})
	if err != nil {
		return nil, false, err
	}
	return result.files, result.truncated, nil
}

func hasPathAffinitySignals(evals []v1alpha1.ManifestEval) bool {
	for _, eval := range evals {
		if len(eval.Paths) > 0 || len(affinity.SpecPatterns(eval.Spec)) > 0 {
			return true
		}
	}
	return false
}

// fetchPullRequestAffinitySignals gathers PR changed files, diff patches, title/body,
// and commit messages for affinity evaluation. When hasPathSignals is true, listing
// changed files is required for path/spec matching, so a failure populates
// fallbackReason and aborts remaining lookups. When hasPathSignals is false, all
// lookups (patches, PR metadata, commits) are best-effort mention signals and
// failures degrade without setting fallbackReason.
func fetchPullRequestAffinitySignals(
	ctx context.Context,
	cache *publicGitHubClientCache,
	cfg pullRequestLookupConfig,
	owner, repo string,
	number int,
	hasPathSignals bool,
) cachedPRFiles {
	logger := log.FromContext(ctx)
	var signals cachedPRFiles

	if hasPathSignals || number > 0 {
		prFiles, truncated, listErr := cache.listPullRequestFiles(ctx, cfg, owner, repo, number)
		if listErr != nil {
			if hasPathSignals {
				return cachedPRFiles{fallbackReason: listErr.Error()}
			}
			if errors.Is(listErr, errGitHubClientUnavailable) {
				logger.Info("GitHub client unavailable for PR affinity lookup; continuing without PR signals",
					"repository", owner+"/"+repo, "pr", number)
				return signals
			}
			logger.Info("unable to list pull request files for diff patch affinity; continuing without patch matching",
				"repository", owner+"/"+repo, "pr", number, "error", listErr)
		} else {
			files, patches := splitPullRequestFiles(prFiles)
			signals.patches = patches
			if hasPathSignals {
				signals.files = files
				signals.truncated = truncated
			}
		}
	}

	if number > 0 {
		pullRequest, prErr := doGitHubReadWithPublicFallback(ctx, cache, cfg, "PR metadata", owner, repo, number, func(client github.Client) (*github.PullRequest, error) {
			return client.GetPullRequest(ctx, owner, repo, number)
		})
		if prErr != nil {
			logger.Info("unable to fetch pull request title/body for affinity; continuing without mention matching",
				"repository", owner+"/"+repo, "pr", number, "error", prErr)
		} else if pullRequest != nil {
			signals.title = pullRequest.Title
			signals.body = pullRequest.Body
		}
		commitMessages, commitsErr := doGitHubReadWithPublicFallback(ctx, cache, cfg, "PR commits", owner, repo, number, func(client github.Client) ([]string, error) {
			return client.ListPullRequestCommitMessages(ctx, owner, repo, number)
		})
		if commitsErr != nil {
			logger.Info("unable to list pull request commits for affinity; continuing without commit message matching",
				"repository", owner+"/"+repo, "pr", number, "error", commitsErr)
		} else {
			signals.commitMessages = commitMessages
		}
	}

	return signals
}

// evaluatePullRequestAffinity classifies each manifest eval using PR path/spec
// matches and case-insensitive eval ID mentions across the PR title, body,
// commit messages, and diff patches. It returns the per-eval affinity labels,
// total matched eval count, and count of evals matched by mention.
func evaluatePullRequestAffinity(evals []v1alpha1.ManifestEval, signals cachedPRFiles) (map[string]string, int, int) {
	evalIDs := make([]string, len(evals))
	for i, eval := range evals {
		evalIDs[i] = eval.ID
	}
	mentionTexts := make([]string, 0, 2+len(signals.commitMessages)+len(signals.patches))
	mentionTexts = append(mentionTexts, signals.title, signals.body)
	mentionTexts = append(mentionTexts, signals.commitMessages...)
	for _, patch := range signals.patches {
		mentionTexts = append(mentionTexts, affinity.PatchText(patch))
	}
	mentioned := affinity.MentionedEvals(evalIDs, mentionTexts...)

	affinityByEvalID := make(map[string]string, len(evals))
	matchedCount := 0
	for _, eval := range evals {
		evalAffinity := affinity.DetermineAffinity(eval.Paths, eval.Spec, signals.files, signals.truncated, mentioned[eval.ID])
		affinityByEvalID[eval.ID] = evalAffinity
		if evalAffinity == v1alpha1.ComparisonEvalAffinityMatched {
			matchedCount++
		}
	}
	return affinityByEvalID, matchedCount, len(mentioned)
}
