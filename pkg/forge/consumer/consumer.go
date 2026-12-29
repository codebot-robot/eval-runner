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
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"unicode"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Consumer processes typed forge events and turns them into Runs and Comparisons.
type Consumer struct {
	client             client.Client
	dedicatedRunClient client.Client
	store              RepoGetter
	cfg                Config
	mu                 sync.Mutex
	defaultModelLogged bool
}

// New constructs a Consumer with the given Kubernetes client and configuration.
func New(cl client.Client, cfg Config) *Consumer {
	if cfg.Namespace == "" {
		cfg.Namespace = DefaultNamespace
	}
	if cfg.DefaultBatchSize <= 0 {
		cfg.DefaultBatchSize = DefaultBatchSize
	}
	if cfg.DefaultMaxSamplesPerEval <= 0 {
		cfg.DefaultMaxSamplesPerEval = DefaultMaxSamplesPerEval
	}
	return &Consumer{
		client:             cl,
		dedicatedRunClient: cfg.RunClient,
		store:              cfg.Store,
		cfg:                cfg,
	}
}

func (c *Consumer) runClient() client.Client {
	c.mu.Lock()
	dedicated := c.dedicatedRunClient
	c.mu.Unlock()
	if dedicated != nil {
		return dedicated
	}
	return c.client
}

// UpdateConfig updates the consumer's configuration at runtime.
func (c *Consumer) UpdateConfig(cfg Config) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if cfg.Namespace == "" {
		cfg.Namespace = c.cfg.Namespace
	}
	if cfg.DefaultBatchSize <= 0 {
		cfg.DefaultBatchSize = c.cfg.DefaultBatchSize
	}
	if cfg.DefaultMaxSamplesPerEval <= 0 {
		cfg.DefaultMaxSamplesPerEval = c.cfg.DefaultMaxSamplesPerEval
	}
	if cfg.Store != nil {
		c.store = cfg.Store
	}
	if cfg.RunClient != nil {
		c.dedicatedRunClient = cfg.RunClient
	}
	c.cfg = cfg
}

func (c *Consumer) logNoModelOnce(ctx context.Context) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.defaultModelLogged {
		scoped.Log(ctx).Info("defaultModel is unset; skipping Run and Comparison creation")
		c.defaultModelLogged = true
	}
}

// ConsumeEvent executes the corresponding Kubernetes mutations for an Event synchronously.
func (c *Consumer) ConsumeEvent(ctx context.Context, ev Event) error {
	if ev == nil || c.client == nil {
		return nil
	}

	c.mu.Lock()
	cfg := c.cfg
	c.mu.Unlock()

	switch e := ev.(type) {
	case BranchAdvancedEvent:
		models := c.resolvedModels(cfg, e.Repo)
		if len(models) == 0 {
			c.logNoModelOnce(ctx)
			return nil
		}
		return c.processBranchAdvanced(ctx, cfg, e, models)

	case ChangeOpenedEvent:
		if !c.shouldEvaluateChangeRequest(cfg, e.Repo, e.Change) {
			return nil
		}
		model := c.primaryModel(cfg, e.Repo)
		if model == "" {
			c.logNoModelOnce(ctx)
			return nil
		}
		return c.processChangeOpenedOrUpdated(ctx, cfg, e.Repo, e.Change, e.CandidateCloneURL, e.BaselineCloneURL, model)

	case ChangeUpdatedEvent:
		if !c.shouldEvaluateChangeRequest(cfg, e.Repo, e.Change) {
			return nil
		}
		model := c.primaryModel(cfg, e.Repo)
		if model == "" {
			c.logNoModelOnce(ctx)
			return nil
		}
		return c.processChangeOpenedOrUpdated(ctx, cfg, e.Repo, e.Change, e.CandidateCloneURL, e.BaselineCloneURL, model)

	case ChangeClosedEvent:
		// ChangeClosed should run cleanup even if defaultModel is unset
		return c.processChangeClosed(ctx, cfg, e.Repo, e.Change)

	default:
		scoped.Log(ctx).Info("unsupported forge event kind", "eventKind", ev.EventKind())
		return nil
	}
}

func (c *Consumer) getCloneURL(ref forge.RepoRef, hintURL string) (string, error) {
	if hintURL != "" {
		return hintURL, nil
	}
	if c.store != nil {
		if repo, ok := c.store.GetRepository(ref); ok && repo != nil && repo.CloneURL != "" {
			return repo.CloneURL, nil
		}
	}
	return "", fmt.Errorf("no clone URL available for repository %s (missing from store and event hint)", ref.String())
}

func repoIdentifier(ref forge.RepoRef) string {
	if strings.EqualFold(ref.Host, "github.com") || ref.Host == "" {
		return fmt.Sprintf("%s/%s", ref.Owner, ref.Name)
	}
	if ref.Owner == "-" {
		return fmt.Sprintf("%s/%s", ref.Host, ref.Name)
	}
	return fmt.Sprintf("%s/%s/%s", ref.Host, ref.Owner, ref.Name)
}

func (c *Consumer) findRepoConfig(cfg Config, repo forge.RepoRef) (RepoConfig, bool) {
	for _, tracked := range cfg.TrackedRepos {
		if tracked.MatchesRef(repo) {
			return tracked, true
		}
	}
	return RepoConfig{}, false
}

func (c *Consumer) shouldEvaluateChangeRequest(cfg Config, repo forge.RepoRef, cr forge.ChangeRequest) bool {
	if tracked, ok := c.findRepoConfig(cfg, repo); ok {
		return tracked.ShouldEvaluateChangeRequest(cr)
	}
	return true
}

func (c *Consumer) resolvedModels(cfg Config, repo forge.RepoRef) []string {
	if tracked, ok := c.findRepoConfig(cfg, repo); ok {
		return tracked.ResolvedModels(cfg.DefaultModel)
	}
	if trimmed := strings.TrimSpace(cfg.DefaultModel); trimmed != "" {
		return []string{trimmed}
	}
	return nil
}

func (c *Consumer) primaryModel(cfg Config, repo forge.RepoRef) string {
	if tracked, ok := c.findRepoConfig(cfg, repo); ok {
		return tracked.PrimaryModel(cfg.DefaultModel)
	}
	return strings.TrimSpace(cfg.DefaultModel)
}

func (c *Consumer) compareModelsEnabled(cfg Config, repo forge.RepoRef) bool {
	if tracked, ok := c.findRepoConfig(cfg, repo); ok {
		return tracked.CompareModelsEnabled()
	}
	return false
}

func (c *Consumer) resolveBaselineRunName(ctx context.Context, namespace, repo, commitSHA, model string, isPrimary, isMultiRepo bool) (string, error) {
	defaultName := BaselineRunName(repo, commitSHA, isMultiRepo)
	modelName := BaselineRunNameForModel(repo, commitSHA, model, isMultiRepo)

	var existing v1alpha1.Run
	err := c.runClient().Get(ctx, types.NamespacedName{Namespace: namespace, Name: defaultName}, &existing)
	if err == nil {
		if existing.Spec.Model == model {
			return defaultName, nil
		}
		return modelName, nil
	}
	if !apierrors.IsNotFound(err) {
		return "", err
	}

	if isPrimary {
		return defaultName, nil
	}
	return modelName, nil
}

func (c *Consumer) isBaselineBranch(cfg Config, repo forge.RepoRef, branch string) bool {
	if branch == "" {
		branch = "main"
	}
	if tracked, ok := c.findRepoConfig(cfg, repo); ok {
		if len(tracked.Branches) == 0 {
			return branch == "main"
		}
		for _, configuredBranch := range tracked.Branches {
			if configuredBranch == branch {
				return true
			}
		}
		return false
	}
	return branch == "main"
}

func (c *Consumer) processBranchAdvanced(ctx context.Context, cfg Config, ev BranchAdvancedEvent, models []string) error {
	branch := ev.Branch
	if branch == "" {
		branch = "main"
	}
	if !c.isBaselineBranch(cfg, ev.Repo, branch) {
		return nil
	}

	targetRepo := repoIdentifier(ev.Repo)
	sanitizedRepo := SanitizeLabelValue(targetRepo)
	sanitizedBranch := SanitizeLabelValue(branch)

	commitTime := ev.CommitTime
	if commitTime == "" && ev.Commit != nil && !ev.Commit.Time.IsZero() {
		commitTime = ev.Commit.Time.Format("2006-01-02T15:04:05Z07:00")
	}

	cloneURL, err := c.getCloneURL(ev.Repo, ev.CloneURL)
	if err != nil {
		return fmt.Errorf("failed to resolve clone URL for branch %s on %s: %w", branch, targetRepo, err)
	}

	runNames := make([]string, len(models))
	for i, model := range models {
		baseRunName, err := c.resolveBaselineRunName(ctx, cfg.Namespace, targetRepo, ev.NewSHA, model, i == 0, cfg.IsMultiRepo)
		if err != nil {
			return fmt.Errorf("failed to resolve baseline run name for commit %s (model %s): %w", ev.NewSHA, model, err)
		}

		labels := map[string]string{
			LabelRepo:       sanitizedRepo,
			LabelTargetRepo: sanitizedRepo,
			LabelHeadSHA:    ev.NewSHA,
			LabelBranch:     sanitizedBranch,
		}

		var annotations map[string]string
		if commitTime != "" {
			annotations = map[string]string{
				AnnotationCommitTime: commitTime,
			}
		}

		baseRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:        baseRunName,
				Namespace:   cfg.Namespace,
				Labels:      labels,
				Annotations: annotations,
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    cloneURL,
					Commit: ev.NewSHA,
				},
				Model:  model,
				Cohort: cfg.DefaultCohort,
				SampleRange: &v1alpha1.SampleRange{
					Start: 1,
					End:   cfg.DefaultBatchSize,
				},
			},
		}

		if err := c.CreateOrUpdateRun(ctx, baseRun); err != nil {
			return fmt.Errorf("failed to reconcile push baseline run %s/%s: %w", cfg.Namespace, baseRunName, err)
		}
		runNames[i] = baseRunName

		scoped.Log(ctx).Info("reconciled push baseline run",
			"namespace", cfg.Namespace, "run", baseRunName, "commit", ev.NewSHA, "branch", branch, "model", model)
	}

	if len(models) > 1 && c.compareModelsEnabled(cfg, ev.Repo) {
		if err := c.reconcileModelComparisons(ctx, cfg, targetRepo, sanitizedRepo, sanitizedBranch, ev.NewSHA, models, runNames); err != nil {
			return err
		}
	}

	return nil
}

func (c *Consumer) reconcileModelComparisons(
	ctx context.Context,
	cfg Config,
	targetRepo, sanitizedRepo, sanitizedBranch, commitSHA string,
	models, runNames []string,
) error {
	primaryModel := models[0]
	primaryRunName := runNames[0]
	for i := 1; i < len(models); i++ {
		candidateModel := models[i]
		candidateRunName := runNames[i]
		comparisonName := ModelComparisonName(targetRepo, commitSHA, primaryModel, candidateModel, cfg.IsMultiRepo)
		comparison := &v1alpha1.Comparison{
			ObjectMeta: metav1.ObjectMeta{
				Name:      comparisonName,
				Namespace: cfg.Namespace,
				Labels: map[string]string{
					LabelRepo:       sanitizedRepo,
					LabelTargetRepo: sanitizedRepo,
					LabelHeadSHA:    commitSHA,
					LabelBranch:     sanitizedBranch,
				},
			},
			Spec: v1alpha1.ComparisonSpec{
				Baseline: v1alpha1.ComparisonRunRef{
					Run: primaryRunName,
				},
				Candidate: v1alpha1.ComparisonRunRef{
					Run: candidateRunName,
				},
				Sampling: &v1alpha1.ComparisonSamplingSpec{
					BatchSize:         cfg.DefaultBatchSize,
					MaxSamplesPerEval: cfg.DefaultMaxSamplesPerEval,
				},
				BudgetUSD: cfg.DefaultBudgetUSD,
			},
		}
		if err := c.CreateOrUpdateComparison(ctx, comparison); err != nil {
			return fmt.Errorf("failed to reconcile model comparison %s/%s: %w", cfg.Namespace, comparisonName, err)
		}
		scoped.Log(ctx).Info("reconciled model comparison",
			"namespace", cfg.Namespace, "comparison", comparisonName, "commit", commitSHA, "baselineModel", primaryModel, "candidateModel", candidateModel)
	}
	return nil
}

func (c *Consumer) processChangeOpenedOrUpdated(ctx context.Context, cfg Config, repo forge.RepoRef, cr forge.ChangeRequest, candCloneURLHint, baseCloneURLHint, model string) error {
	prNum := cr.Number
	headSHA := cr.Head.SHA
	baseSHA := cr.Base.SHA

	targetRepo := repoIdentifier(repo)
	candRepo := targetRepo
	if !cr.Head.RepoRef.IsZero() {
		candRepo = repoIdentifier(cr.Head.RepoRef)
	}
	baseRepo := targetRepo

	candCloneURL := cr.Head.CloneURL
	if candCloneURL == "" {
		candCloneURL = candCloneURLHint
	}
	if candCloneURL == "" {
		if !cr.Head.RepoRef.IsZero() {
			candURL, err := c.getCloneURL(cr.Head.RepoRef, "")
			if err != nil {
				return fmt.Errorf("failed to resolve candidate clone URL: %w", err)
			}
			candCloneURL = candURL
		} else {
			candURL, err := c.getCloneURL(repo, "")
			if err != nil {
				return fmt.Errorf("failed to resolve candidate clone URL: %w", err)
			}
			candCloneURL = candURL
		}
	}

	baseCloneURL := baseCloneURLHint
	if baseCloneURL == "" {
		baseURL, err := c.getCloneURL(repo, "")
		if err != nil {
			return fmt.Errorf("failed to resolve baseline clone URL: %w", err)
		}
		baseCloneURL = baseURL
	}

	sanitizedCandRepo := SanitizeLabelValue(candRepo)
	sanitizedBaseRepo := SanitizeLabelValue(baseRepo)
	sanitizedTargetRepo := SanitizeLabelValue(targetRepo)

	// Check if a Comparison already exists for this PR
	existingComps, err := FindComparisonsForPR(ctx, c.client, cfg.Namespace, targetRepo, prNum)
	if err != nil {
		return fmt.Errorf("failed looking up comparisons for PR #%d: %w", prNum, err)
	}

	var existingComp *v1alpha1.Comparison
	if len(existingComps) > 0 {
		// Prefer the newest comparison if multiple match
		var best *v1alpha1.Comparison
		for i := range existingComps {
			if best == nil || existingComps[i].CreationTimestamp.After(best.CreationTimestamp.Time) {
				best = &existingComps[i]
			}
		}
		existingComp = best

		// On reopen (or re-eval of open PR), ensure existing comparisons have pr-state=open
		for i := range existingComps {
			ec := &existingComps[i]
			if ec.Labels == nil {
				ec.Labels = make(map[string]string)
			}
			if ec.Labels[LabelPRState] != StateOpen {
				ec.Labels[LabelPRState] = StateOpen
				if err := c.client.Update(ctx, ec); err != nil {
					return fmt.Errorf("failed to update comparison %s/%s to open: %w", ec.Namespace, ec.Name, err)
				}
			}
		}
	}

	var compName string
	if existingComp != nil {
		compName = existingComp.Name
	} else {
		compName = ComparisonName(targetRepo, prNum, cfg.IsMultiRepo)
	}

	candRunName := CandidateRunName(targetRepo, prNum, headSHA, cfg.IsMultiRepo)
	if existingComp != nil && existingComp.Spec.PullRequest != nil &&
		strings.EqualFold(existingComp.Spec.PullRequest.HeadSHA, headSHA) &&
		existingComp.Spec.Candidate.Run != "" {
		candRunName = existingComp.Spec.Candidate.Run
	}

	var defaultBaseRunName string
	if existingComp != nil && existingComp.Spec.PullRequest != nil &&
		strings.EqualFold(existingComp.Spec.PullRequest.BaseSHA, baseSHA) &&
		existingComp.Spec.Baseline.Run != "" {
		var existingBaseline v1alpha1.Run
		err := c.runClient().Get(ctx, types.NamespacedName{Namespace: cfg.Namespace, Name: existingComp.Spec.Baseline.Run}, &existingBaseline)
		if err == nil && existingBaseline.Spec.Model == model {
			defaultBaseRunName = existingComp.Spec.Baseline.Run
		} else if err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to get existing baseline run %s/%s: %w", cfg.Namespace, existingComp.Spec.Baseline.Run, err)
		}
	}
	if defaultBaseRunName == "" {
		var err error
		defaultBaseRunName, err = c.resolveBaselineRunName(ctx, cfg.Namespace, baseRepo, baseSHA, model, true, cfg.IsMultiRepo)
		if err != nil {
			return fmt.Errorf("failed to resolve baseline run name for commit %s (model %s): %w", baseSHA, model, err)
		}
	}

	// 1. Candidate Run
	candRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      candRunName,
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				LabelPR:         strconv.Itoa(prNum),
				LabelRepo:       sanitizedCandRepo,
				LabelTargetRepo: sanitizedTargetRepo,
				LabelHeadSHA:    headSHA,
			},
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    candCloneURL,
				Commit: headSHA,
			},
			Model: model,
			SampleRange: &v1alpha1.SampleRange{
				Start: 1,
				End:   cfg.DefaultBatchSize,
			},
		},
	}
	if err := c.CreateOrUpdateRun(ctx, candRun); err != nil {
		return fmt.Errorf("failed to create/update candidate run %s/%s: %w", cfg.Namespace, candRunName, err)
	}

	// 2. Baseline Run with Cache Reuse
	logger := scoped.Log(ctx)
	baselineRunName, err := c.FindCompletedBaselineRun(ctx, cfg.Namespace, baseSHA, baseCloneURL, model, baseRepo, cfg.IsMultiRepo)
	if err != nil {
		logger.Error(err, "error checking baseline cache", "commit", baseSHA)
	}

	if baselineRunName != "" {
		logger.Info("reusing completed baseline run",
			"namespace", cfg.Namespace, "run", baselineRunName, "baseCommit", baseSHA, "model", model)
	} else {
		baselineRunName = defaultBaseRunName
		baseRun := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      baselineRunName,
				Namespace: cfg.Namespace,
				Labels: map[string]string{
					LabelRepo:       sanitizedBaseRepo,
					LabelTargetRepo: sanitizedBaseRepo,
					LabelHeadSHA:    baseSHA,
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    baseCloneURL,
					Commit: baseSHA,
				},
				Model: model,
				SampleRange: &v1alpha1.SampleRange{
					Start: 1,
					End:   cfg.DefaultBatchSize,
				},
			},
		}
		if err := c.CreateOrUpdateRun(ctx, baseRun); err != nil {
			return fmt.Errorf("failed to create/update baseline run %s/%s: %w", cfg.Namespace, baselineRunName, err)
		}
	}

	// 3. Comparison
	comp := &v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Name:      compName,
			Namespace: cfg.Namespace,
			Labels: map[string]string{
				LabelPR:      strconv.Itoa(prNum),
				LabelRepo:    sanitizedTargetRepo,
				LabelHeadSHA: headSHA,
				LabelPRState: StateOpen,
			},
		},
		Spec: v1alpha1.ComparisonSpec{
			Baseline: v1alpha1.ComparisonRunRef{
				Run: baselineRunName,
			},
			Candidate: v1alpha1.ComparisonRunRef{
				Run: candRunName,
			},
			Sampling: &v1alpha1.ComparisonSamplingSpec{
				BatchSize:         cfg.DefaultBatchSize,
				MaxSamplesPerEval: cfg.DefaultMaxSamplesPerEval,
			},
			BudgetUSD: cfg.DefaultBudgetUSD,
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: targetRepo,
				Number:     prNum,
				HeadSHA:    headSHA,
				BaseSHA:    baseSHA,
			},
		},
	}
	if err := c.CreateOrUpdateComparison(ctx, comp); err != nil {
		return fmt.Errorf("failed to create/update comparison %s/%s: %w", cfg.Namespace, compName, err)
	}

	logger.Info("reconciled pull request",
		"pr", prNum, "candidate", candRunName, "baseline", baselineRunName, "comparison", compName)
	return nil
}

func (c *Consumer) processChangeClosed(ctx context.Context, cfg Config, repo forge.RepoRef, cr forge.ChangeRequest) error {
	prNum := cr.Number
	prNumStr := strconv.Itoa(prNum)
	targetRepo := repoIdentifier(repo)

	compList, err := FindComparisonsForPR(ctx, c.client, cfg.Namespace, targetRepo, prNum)
	if err != nil {
		return fmt.Errorf("failed to list comparisons for PR #%d in %q: %w", prNum, targetRepo, err)
	}

	targetState := StateClosed
	if cr.Merged || strings.EqualFold(strings.TrimSpace(cr.State), StateMerged) {
		targetState = StateMerged
	}

	for i := range compList {
		comp := &compList[i]
		if comp.Labels == nil {
			comp.Labels = make(map[string]string)
		}
		if comp.Labels[LabelPRState] != targetState {
			comp.Labels[LabelPRState] = targetState
			if err := c.client.Update(ctx, comp); err != nil {
				return fmt.Errorf("failed to update comparison %s/%s state to %s for PR #%d: %w", comp.Namespace, comp.Name, targetState, prNum, err)
			}
		}
	}

	referencedRuns := make(map[string]bool)
	var allComps v1alpha1.ComparisonList
	var compListOpts []client.ListOption
	if cfg.Namespace != "" {
		compListOpts = append(compListOpts, client.InNamespace(cfg.Namespace))
	}
	if err := c.client.List(ctx, &allComps, compListOpts...); err != nil {
		return fmt.Errorf("failed to list surviving comparisons: %w", err)
	}
	for i := range allComps.Items {
		comp := &allComps.Items[i]
		if comp.Spec.Candidate.Run != "" {
			referencedRuns[comp.Spec.Candidate.Run] = true
		}
		if comp.Spec.Baseline.Run != "" {
			referencedRuns[comp.Spec.Baseline.Run] = true
		}
	}

	runListOpts := []client.ListOption{client.MatchingLabels{LabelPR: prNumStr}}
	if cfg.Namespace != "" {
		runListOpts = append(runListOpts, client.InNamespace(cfg.Namespace))
	}
	var runList v1alpha1.RunList
	if err := c.runClient().List(ctx, &runList, runListOpts...); err != nil {
		return fmt.Errorf("failed to list runs for PR #%d: %w", prNum, err)
	}

	sanitizedTargetRepo := SanitizeLabelValue(targetRepo)
	var sanitizedCandRepo string
	if !cr.Head.RepoRef.IsZero() {
		sanitizedCandRepo = SanitizeLabelValue(repoIdentifier(cr.Head.RepoRef))
	}

	var deletedRuns int
	for i := range runList.Items {
		run := &runList.Items[i]
		isMatch := (sanitizedTargetRepo != "" && (run.Labels[LabelRepo] == sanitizedTargetRepo || run.Labels[LabelTargetRepo] == sanitizedTargetRepo)) ||
			(sanitizedCandRepo != "" && run.Labels[LabelRepo] == sanitizedCandRepo)

		if !isMatch {
			continue
		}

		// Never touch baseline Runs
		if run.Labels[LabelBranch] != "" {
			continue
		}

		// Keep any Run referenced by a retained Comparison as candidate or baseline
		if referencedRuns[run.Name] {
			scoped.Log(ctx).Info("preserving seed run referenced by comparison", "namespace", run.Namespace, "run", run.Name)
			continue
		}

		var ownedBySurvivingComp bool
		for _, ref := range run.OwnerReferences {
			if ref.Kind == "Comparison" || ref.Kind == "" {
				ownedBySurvivingComp = true
				break
			}
		}
		if ownedBySurvivingComp {
			scoped.Log(ctx).Info("preserving seed run with owner reference to surviving comparison", "namespace", run.Namespace, "run", run.Name)
			continue
		}

		if err := c.runClient().Delete(ctx, run); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("failed to delete seed run %s/%s for PR #%d: %w", run.Namespace, run.Name, prNum, err)
		}
		deletedRuns++
	}

	scoped.Log(ctx).Info("closed pull request",
		"pr", prNum, "repo", targetRepo, "comparisons", len(compList), "state", targetState, "deletedRuns", deletedRuns)
	return nil
}

// FindCompletedBaselineRun checks the baseline cache for a completed Run matching commit, url, model, and repo.
func (c *Consumer) FindCompletedBaselineRun(ctx context.Context, namespace, commit, expectedURL, model string, repo string, isMultiRepo bool) (string, error) {
	runsClient := c.runClient()
	if runsClient == nil || commit == "" {
		return "", nil
	}

	defaultName := BaselineRunName(repo, commit, isMultiRepo)
	var directRun v1alpha1.Run
	err := runsClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: defaultName}, &directRun)
	if err == nil {
		if directRun.Status.Phase == v1alpha1.RunPhaseCompleted &&
			directRun.Spec.Model == model &&
			strings.EqualFold(directRun.Spec.Repo.Commit, commit) &&
			directRun.Spec.Repo.URL == expectedURL {
			return directRun.Name, nil
		}
	} else if !apierrors.IsNotFound(err) {
		return "", err
	}

	if modelName := BaselineRunNameForModel(repo, commit, model, isMultiRepo); modelName != defaultName {
		var modelRun v1alpha1.Run
		err := runsClient.Get(ctx, types.NamespacedName{Namespace: namespace, Name: modelName}, &modelRun)
		if err == nil {
			if modelRun.Status.Phase == v1alpha1.RunPhaseCompleted &&
				modelRun.Spec.Model == model &&
				strings.EqualFold(modelRun.Spec.Repo.Commit, commit) &&
				modelRun.Spec.Repo.URL == expectedURL {
				return modelRun.Name, nil
			}
		} else if !apierrors.IsNotFound(err) {
			return "", err
		}
	}

	var runList v1alpha1.RunList
	if err := runsClient.List(ctx, &runList, client.InNamespace(namespace), client.MatchingLabels{LabelHeadSHA: commit}); err != nil {
		return "", err
	}

	for _, r := range runList.Items {
		if r.Status.Phase == v1alpha1.RunPhaseCompleted &&
			r.Spec.Model == model &&
			strings.EqualFold(r.Spec.Repo.Commit, commit) &&
			r.Spec.Repo.URL == expectedURL {
			return r.Name, nil
		}
	}
	return "", nil
}

// CreateOrUpdateRun creates a Run or idempotently updates its labels and annotations.
func (c *Consumer) CreateOrUpdateRun(ctx context.Context, run *v1alpha1.Run) error {
	runsClient := c.runClient()
	var existing v1alpha1.Run
	key := types.NamespacedName{
		Namespace: run.Namespace,
		Name:      run.Name,
	}

	if err := runsClient.Get(ctx, key, &existing); err != nil {
		if apierrors.IsNotFound(err) {
			if err := runsClient.Create(ctx, run); err != nil {
				if apierrors.IsAlreadyExists(err) {
					if getErr := runsClient.Get(ctx, key, &existing); getErr != nil {
						return getErr
					}
				} else {
					return err
				}
			} else {
				return nil
			}
		} else {
			return err
		}
	}

	needsUpdate := false
	if existing.Labels == nil {
		existing.Labels = make(map[string]string)
	}
	for k, v := range run.Labels {
		if existing.Labels[k] != v {
			existing.Labels[k] = v
			needsUpdate = true
		}
	}
	if len(run.Annotations) > 0 {
		if existing.Annotations == nil {
			existing.Annotations = make(map[string]string)
		}
		for k, v := range run.Annotations {
			if existing.Annotations[k] != v {
				existing.Annotations[k] = v
				needsUpdate = true
			}
		}
	}

	if needsUpdate {
		return runsClient.Update(ctx, &existing)
	}
	return nil
}

// CreateOrUpdateComparison creates a Comparison or idempotently updates its spec and labels.
func (c *Consumer) CreateOrUpdateComparison(ctx context.Context, comp *v1alpha1.Comparison) error {
	var existing v1alpha1.Comparison
	key := types.NamespacedName{
		Namespace: comp.Namespace,
		Name:      comp.Name,
	}

	if err := c.client.Get(ctx, key, &existing); err != nil {
		if apierrors.IsNotFound(err) {
			if err := c.client.Create(ctx, comp); err != nil {
				if apierrors.IsAlreadyExists(err) {
					if getErr := c.client.Get(ctx, key, &existing); getErr != nil {
						return getErr
					}
				} else {
					return err
				}
			} else {
				return nil
			}
		} else {
			return err
		}
	}

	needsUpdate := false
	if existing.Spec.Candidate.Run != comp.Spec.Candidate.Run {
		existing.Spec.Candidate.Run = comp.Spec.Candidate.Run
		needsUpdate = true
	}
	if existing.Spec.Baseline.Run != comp.Spec.Baseline.Run {
		existing.Spec.Baseline.Run = comp.Spec.Baseline.Run
		needsUpdate = true
	}

	if comp.Spec.PullRequest != nil {
		if existing.Spec.PullRequest == nil ||
			existing.Spec.PullRequest.Repository != comp.Spec.PullRequest.Repository ||
			existing.Spec.PullRequest.Number != comp.Spec.PullRequest.Number ||
			existing.Spec.PullRequest.HeadSHA != comp.Spec.PullRequest.HeadSHA ||
			existing.Spec.PullRequest.BaseSHA != comp.Spec.PullRequest.BaseSHA {
			existing.Spec.PullRequest = comp.Spec.PullRequest.DeepCopy()
			needsUpdate = true
		}
	}

	if comp.Spec.Sampling != nil {
		if existing.Spec.Sampling == nil ||
			existing.Spec.Sampling.BatchSize != comp.Spec.Sampling.BatchSize ||
			existing.Spec.Sampling.MaxSamplesPerEval != comp.Spec.Sampling.MaxSamplesPerEval {
			existing.Spec.Sampling = comp.Spec.Sampling.DeepCopy()
			needsUpdate = true
		}
	}

	if comp.Spec.BudgetUSD != nil {
		if existing.Spec.BudgetUSD == nil || *existing.Spec.BudgetUSD != *comp.Spec.BudgetUSD {
			existing.Spec.BudgetUSD = comp.Spec.BudgetUSD
			needsUpdate = true
		}
	}

	if existing.Labels == nil {
		existing.Labels = make(map[string]string)
	}
	for k, v := range comp.Labels {
		if existing.Labels[k] != v {
			existing.Labels[k] = v
			needsUpdate = true
		}
	}

	if needsUpdate {
		return c.client.Update(ctx, &existing)
	}
	return nil
}

// ShortSHA returns the first 7 characters of a git commit SHA in lowercase.
func ShortSHA(sha string) string {
	s := strings.ToLower(strings.TrimSpace(sha))
	if len(s) <= 7 {
		return s
	}
	return s[:7]
}

// RepoHash returns a deterministic 7-character lowercase hexadecimal SHA-256 hash of a repository name.
func RepoHash(repo string) string {
	norm := strings.ToLower(strings.TrimSpace(repo))
	h := sha256.Sum256([]byte(norm))
	return hex.EncodeToString(h[:])[:7]
}

// ModelHash returns a deterministic 7-character lowercase hexadecimal SHA-256 hash of a model identifier.
func ModelHash(model string) string {
	normalized := strings.TrimSpace(model)
	h := sha256.Sum256([]byte(normalized))
	return hex.EncodeToString(h[:])[:7]
}

// ComparisonName returns the deterministic Comparison resource name for a PR.
func ComparisonName(repo string, prNum int, isMultiRepo bool) string {
	if isMultiRepo && repo != "" {
		return fmt.Sprintf("pr-%s-%d", RepoHash(repo), prNum)
	}
	return fmt.Sprintf("pr-%d", prNum)
}

// ModelComparisonName returns the deterministic Comparison resource name for comparing
// candidateModel against baselineModel at the same commit.
func ModelComparisonName(repo string, commitSHA string, baselineModel string, candidateModel string, isMultiRepo bool) string {
	sha7 := ShortSHA(commitSHA)
	baselineHash := ModelHash(baselineModel)
	candidateHash := ModelHash(candidateModel)
	if isMultiRepo && repo != "" {
		return fmt.Sprintf("model-%s-%s-%s-%s", RepoHash(repo), sha7, baselineHash, candidateHash)
	}
	return fmt.Sprintf("model-%s-%s-%s", sha7, baselineHash, candidateHash)
}

// CandidateRunName returns the deterministic candidate Run resource name for a PR and head commit.
func CandidateRunName(repo string, prNum int, headSHA string, isMultiRepo bool) string {
	sha7 := ShortSHA(headSHA)
	if isMultiRepo && repo != "" {
		return fmt.Sprintf("pr-%s-%d-%s", RepoHash(repo), prNum, sha7)
	}
	return fmt.Sprintf("pr-%d-%s", prNum, sha7)
}

// BaselineRunName returns the deterministic baseline Run resource name for a commit.
func BaselineRunName(repo string, commitSHA string, isMultiRepo bool) string {
	sha7 := ShortSHA(commitSHA)
	if isMultiRepo && repo != "" {
		return fmt.Sprintf("base-%s-%s", RepoHash(repo), sha7)
	}
	return fmt.Sprintf("base-%s", sha7)
}

// BaselineRunNameForModel returns the deterministic baseline Run resource name for a commit and model.
// When model is empty, it falls back to BaselineRunName.
func BaselineRunNameForModel(repo string, commitSHA string, model string, isMultiRepo bool) string {
	base := BaselineRunName(repo, commitSHA, isMultiRepo)
	if strings.TrimSpace(model) == "" {
		return base
	}
	return fmt.Sprintf("%s-%s", base, ModelHash(model))
}

// SanitizeLabelValue normalizes a string into a valid Kubernetes label value.
func SanitizeLabelValue(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return ""
	}

	var sb strings.Builder
	for _, r := range val {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || r == '-' || r == '_' || r == '.' {
			sb.WriteRune(r)
		} else {
			sb.WriteRune('_')
		}
	}
	res := sb.String()
	res = strings.Trim(res, "-_.")
	if len(res) > 63 {
		res = res[:63]
		res = strings.Trim(res, "-_.")
	}
	return res
}

func isRepoMatch(comp *v1alpha1.Comparison, repo string) bool {
	if repo == "" {
		return true
	}
	repoNoHost := strings.TrimPrefix(repo, "github.com/")
	repoWithHost := repo
	if !strings.HasPrefix(repo, "github.com/") {
		repoWithHost = "github.com/" + repo
	}

	sanitized := SanitizeLabelValue(repo)
	sanitizedNoHost := SanitizeLabelValue(repoNoHost)
	sanitizedWithHost := SanitizeLabelValue(repoWithHost)

	if comp.Labels != nil {
		l := comp.Labels[LabelRepo]
		if l == sanitized || l == sanitizedNoHost || l == sanitizedWithHost {
			return true
		}
	}
	if comp.Spec.PullRequest != nil {
		r := comp.Spec.PullRequest.Repository
		if strings.EqualFold(r, repo) || strings.EqualFold(r, repoNoHost) || strings.EqualFold(r, repoWithHost) {
			return true
		}
	}
	return false
}

// FindComparisonsForPR finds all Comparisons for a pull request number and repository.
func FindComparisonsForPR(ctx context.Context, cl client.Reader, namespace, repo string, prNum int) ([]v1alpha1.Comparison, error) {
	if cl == nil || prNum <= 0 {
		return nil, nil
	}

	prNumStr := strconv.Itoa(prNum)
	var compList v1alpha1.ComparisonList
	var listOpts []client.ListOption
	if namespace != "" {
		listOpts = append(listOpts, client.InNamespace(namespace))
	}
	listOpts = append(listOpts, client.MatchingLabels{LabelPR: prNumStr})

	if err := cl.List(ctx, &compList, listOpts...); err != nil {
		return nil, fmt.Errorf("failed to list comparisons for PR #%d: %w", prNum, err)
	}

	var matches []v1alpha1.Comparison
	for _, comp := range compList.Items {
		if comp.Spec.PullRequest != nil && comp.Spec.PullRequest.Number != prNum {
			continue
		}
		if !isRepoMatch(&comp, repo) {
			continue
		}
		matches = append(matches, comp)
	}
	if len(matches) > 0 {
		return matches, nil
	}

	// Fallback by name for backwards compatibility (e.g. unlabelled test fixtures or existing cluster objects)
	candidateNames := []string{
		fmt.Sprintf("pr-%d", prNum),
	}
	if repo != "" {
		hashedName := fmt.Sprintf("pr-%s-%d", RepoHash(repo), prNum)
		if hashedName != candidateNames[0] {
			candidateNames = append(candidateNames, hashedName)
		}
	}

	for _, name := range candidateNames {
		var comp v1alpha1.Comparison
		key := types.NamespacedName{Namespace: namespace, Name: name}
		if err := cl.Get(ctx, key, &comp); err != nil {
			if !apierrors.IsNotFound(err) {
				return nil, fmt.Errorf("failed to get comparison %s/%s: %w", namespace, name, err)
			}
			continue
		}
		if comp.Spec.PullRequest != nil && comp.Spec.PullRequest.Number != prNum {
			continue
		}
		if !isRepoMatch(&comp, repo) {
			continue
		}
		matches = append(matches, comp)
	}

	return matches, nil
}

// FindComparisonForPR finds a single Comparison matching repo and PR number.
func FindComparisonForPR(ctx context.Context, cl client.Reader, namespace, repo string, prNum int) (*v1alpha1.Comparison, error) {
	matches, err := FindComparisonsForPR(ctx, cl, namespace, repo, prNum)
	if err != nil {
		return nil, err
	}
	if len(matches) == 0 {
		return nil, nil
	}
	return &matches[0], nil
}

func isComparisonOpen(comp *v1alpha1.Comparison) bool {
	if comp == nil || comp.Labels == nil {
		return true
	}
	st := strings.ToLower(strings.TrimSpace(comp.Labels[LabelPRState]))
	return st != StateClosed && st != StateMerged
}

func comparisonMatchesRepo(comp *v1alpha1.Comparison, repo forge.RepoRef) bool {
	return isRepoMatch(comp, repoIdentifier(repo))
}

func comparisonPRNumber(comp *v1alpha1.Comparison) int {
	if comp.Labels != nil && comp.Labels[LabelPR] != "" {
		if n, err := strconv.Atoi(comp.Labels[LabelPR]); err == nil && n > 0 {
			return n
		}
	}
	if comp.Spec.PullRequest != nil && comp.Spec.PullRequest.Number > 0 {
		return comp.Spec.PullRequest.Number
	}
	if strings.HasPrefix(comp.Name, "pr-") {
		parts := strings.Split(comp.Name, "-")
		if len(parts) == 2 {
			if n, err := strconv.Atoi(parts[1]); err == nil && n > 0 {
				return n
			}
		} else if len(parts) == 3 {
			if n, err := strconv.Atoi(parts[2]); err == nil && n > 0 {
				return n
			}
		}
	}
	return 0
}

// LivePRNumbers returns the set of PR numbers for which there is at least one live (open)
// Comparison in the cluster matching the given repository.
func (c *Consumer) LivePRNumbers(ctx context.Context, repo forge.RepoRef) (map[int]bool, error) {
	if c.client == nil {
		return nil, nil
	}

	c.mu.Lock()
	ns := c.cfg.Namespace
	c.mu.Unlock()

	var compList v1alpha1.ComparisonList
	var listOpts []client.ListOption
	if ns != "" {
		listOpts = append(listOpts, client.InNamespace(ns))
	}
	if err := c.client.List(ctx, &compList, listOpts...); err != nil {
		return nil, fmt.Errorf("failed to list comparisons for %s: %w", repoIdentifier(repo), err)
	}

	live := make(map[int]bool)
	for i := range compList.Items {
		comp := &compList.Items[i]
		if !comparisonMatchesRepo(comp, repo) {
			continue
		}
		if !isComparisonOpen(comp) {
			continue
		}
		prNum := comparisonPRNumber(comp)
		if prNum > 0 {
			live[prNum] = true
		}
	}

	return live, nil
}

// ReconcileClusterState lists Comparisons for repo, looks up each PR's state in the store,
// and for any PR the store says is closed while the Comparison is still treated as open,
// runs the same close handling as a ChangeClosedEvent.
func (c *Consumer) ReconcileClusterState(ctx context.Context, repo forge.RepoRef) error {
	if c.client == nil {
		return nil
	}

	c.mu.Lock()
	cfg := c.cfg
	c.mu.Unlock()

	crGetter, ok := c.store.(ChangeRequestGetter)
	if !ok || crGetter == nil {
		return nil
	}

	var compList v1alpha1.ComparisonList
	var listOpts []client.ListOption
	if cfg.Namespace != "" {
		listOpts = append(listOpts, client.InNamespace(cfg.Namespace))
	}
	targetRepo := repoIdentifier(repo)
	if err := c.client.List(ctx, &compList, listOpts...); err != nil {
		return fmt.Errorf("failed to list comparisons for cluster reconciliation of %s: %w", targetRepo, err)
	}

	closedPRs := make(map[int]bool)
	for i := range compList.Items {
		comp := &compList.Items[i]
		if !comparisonMatchesRepo(comp, repo) {
			continue
		}
		if !isComparisonOpen(comp) {
			continue
		}
		prNum := comparisonPRNumber(comp)
		if prNum <= 0 || closedPRs[prNum] {
			continue
		}

		cr, err := crGetter.GetChangeRequest(repo, strconv.Itoa(prNum))
		if err != nil || cr == nil {
			continue
		}

		st := strings.ToLower(strings.TrimSpace(cr.State))
		isClosed := st == "closed" || st == "merged" || cr.Merged
		if isClosed {
			if err := c.processChangeClosed(ctx, cfg, repo, *cr); err != nil {
				return fmt.Errorf("failed to close PR #%d during cluster reconciliation of %s: %w", prNum, targetRepo, err)
			}
			closedPRs[prNum] = true
		}
	}

	return nil
}
