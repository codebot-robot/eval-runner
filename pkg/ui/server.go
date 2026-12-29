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

package ui

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"path/filepath"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/gke-labs/eval-runner/pkg/stats"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	DefaultPageLimit = 100
	MaxPageLimit     = 500
)

func isValidNamespace(ns string) bool {
	if ns == "" {
		return false
	}
	return len(validation.IsDNS1123Label(ns)) == 0
}

func isValidResourceName(name string) bool {
	if name == "" {
		return false
	}
	return len(validation.IsDNS1123Subdomain(name)) == 0
}

func isValidRepoHash(h string) bool {
	if len(h) < 1 || len(h) > 128 {
		return false
	}
	for _, ch := range h {
		if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.') {
			return false
		}
	}
	return true
}

func parsePagination(r *http.Request) (offset, limit int, err error) {
	q := r.URL.Query()
	offset = 0
	limit = DefaultPageLimit

	if oStr := q.Get("offset"); oStr != "" {
		o, err := strconv.Atoi(oStr)
		if err != nil || o < 0 {
			return 0, 0, fmt.Errorf("invalid offset %q: must be non-negative integer", oStr)
		}
		offset = o
	}

	if lStr := q.Get("limit"); lStr != "" {
		l, err := strconv.Atoi(lStr)
		if err != nil || l <= 0 {
			return 0, 0, fmt.Errorf("invalid limit %q: must be positive integer", lStr)
		}
		if l > MaxPageLimit {
			l = MaxPageLimit
		}
		limit = l
	}

	return offset, limit, nil
}

func buildPageURL(baseURL string, query url.Values, newOffset int, limit int) string {
	q := make(url.Values)
	for k, v := range query {
		q[k] = v
	}
	if newOffset > 0 {
		q.Set("offset", strconv.Itoa(newOffset))
	} else {
		q.Del("offset")
	}
	if limit != DefaultPageLimit {
		q.Set("limit", strconv.Itoa(limit))
	} else {
		q.Del("limit")
	}
	encoded := q.Encode()
	if encoded == "" {
		return baseURL
	}
	return baseURL + "?" + encoded
}

// Config configures the web UI server.
type Config struct {
	Client           client.Reader
	Cache            client.Reader
	CacheSyncChecker func() bool
	DefaultNamespace string
	RunServerURL     string
	ArtifactSink     artifacts.Store
	Version          string
}

// Server serves read-only web views of Runs and Comparisons.
type Server struct {
	cfg            Config
	mux            *http.ServeMux
	repoMux        *http.ServeMux
	cache          *logLRUCache
	compCache      *comparisonLRUCache
	artifactSink   artifacts.Store
	runStatsURL    string
	runStatsClient *http.Client
}

// readerFor returns the cache reader for the default namespace when available,
// falling back to the direct client for cross-namespace queries or when cache is not configured.
func (s *Server) readerFor(ns string) client.Reader {
	if s.cfg.Cache != nil && ns == s.cfg.DefaultNamespace {
		return s.cfg.Cache
	}
	if s.cfg.Client != nil {
		return s.cfg.Client
	}
	// Fallback to cache when Client is unset, allowing unit tests to inject a cache-only reader.
	return s.cfg.Cache
}

// NewServer initializes a new Server with route registration.
func NewServer(cfg Config) *Server {
	if cfg.DefaultNamespace == "" {
		cfg.DefaultNamespace = "eval-runner"
	}

	runStatsURL := strings.TrimRight(strings.TrimSpace(cfg.RunServerURL), "/")
	var runStatsClient *http.Client
	if runStatsURL != "" {
		runStatsClient = &http.Client{Timeout: 15 * time.Second}
	}

	s := &Server{
		cfg:            cfg,
		mux:            http.NewServeMux(),
		repoMux:        http.NewServeMux(),
		cache:          newLogLRUCache(64*1024*1024, 1*time.Hour),
		compCache:      newComparisonLRUCache(32*1024*1024, 1*time.Hour),
		artifactSink:   cfg.ArtifactSink,
		runStatsURL:    runStatsURL,
		runStatsClient: runStatsClient,
	}

	s.routes()
	return s
}

// ArtifactSink returns the configured artifact storage sink, or nil if unconfigured.
func (s *Server) ArtifactSink() artifacts.Store {
	return s.artifactSink
}

// hasArtifactStorage reports whether a persistent or local artifact sink is configured.
func (s *Server) hasArtifactStorage() bool {
	return s.artifactSink != nil
}

// ServeHTTP delegates to the internal mux.
func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mux.ServeHTTP(w, r)
}

func (s *Server) routes() {
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /livez", s.handleLivez)
	s.mux.HandleFunc("GET /{$}", s.handleRepoIndex)
	s.mux.HandleFunc("GET /runs", s.handleRunsList)
	s.mux.HandleFunc("GET /runs/{$}", s.handleRunsList)
	s.mux.HandleFunc("GET /runs/{namespace}/{name}", s.handleRunDetail)
	s.mux.HandleFunc("GET /runs/{namespace}/{name}/manifest", s.legacyRunManifestHandler(false))
	s.mux.HandleFunc("GET /runs/{namespace}/{name}/manifest.json", s.legacyRunManifestHandler(true))
	s.mux.HandleFunc("GET /runs/{namespace}/{name}/evals", s.handleRunEvals)
	s.mux.HandleFunc("GET /runs/{namespace}/{name}/evals/{rest...}", s.handleRunEvals)
	s.mux.HandleFunc("GET /comparisons", s.handleComparisonsList)
	s.mux.HandleFunc("GET /comparisons/{$}", s.handleComparisonsList)
	s.mux.HandleFunc("GET /comparisons/{namespace}/{name}", s.handleComparisonDetail)
	s.mux.HandleFunc("GET /pulls", s.handlePullsList)
	s.mux.HandleFunc("GET /pulls/{$}", s.handlePullsList)
	s.mux.HandleFunc("GET /pulls/{repohash}/{number}", s.handlePullDetail)
	s.mux.HandleFunc("GET /series", s.handleSeriesList)
	s.mux.HandleFunc("GET /series/{$}", s.handleSeriesList)
	s.mux.HandleFunc("GET /series/{repohash}/{branch...}", s.handleSeriesDetail)

	// Catch-all for repository-scoped routes dispatched to repoMux
	s.mux.HandleFunc("GET /{host}/{rest...}", s.handleRepoScoped)

	// Repository-scoped routes registered on repoMux
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}", s.handleRepoOverview)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/{$}", s.handleRepoOverview)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs", s.handleRepoRunsList)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs/{$}", s.handleRepoRunsList)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs/{name}", s.handleRepoRunDetail)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs/{name}/manifest", s.repoRunManifestHandler(false))
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs/{name}/manifest.json", s.repoRunManifestHandler(true))
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs/{name}/evals", s.handleRepoRunEvals)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/runs/{name}/evals/{rest...}", s.handleRepoRunEvals)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/comparisons", s.handleRepoComparisonsList)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/comparisons/{$}", s.handleRepoComparisonsList)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/comparisons/{name}", s.handleRepoComparisonDetail)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/pulls", s.handleRepoPullsList)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/pulls/{$}", s.handleRepoPullsList)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/pulls/{number}", s.handleRepoPullDetail)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/pulls/{number}/eval/{evalID...}", s.handleRepoPullEvalDetail)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/pull/{number}", s.handleRepoPullAlias)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/series", s.handleRepoSeries)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/series/{$}", s.handleRepoSeries)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/series/{branch...}", s.handleRepoSeries)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/eval/{evalID...}", s.handleRepoEvalDetail)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/evals/{suite...}", s.handleRepoEvalSuiteDetail)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/evalsets/compare", s.handleRepoEvalSetsCompare)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/evalsets/compare.json", s.handleRepoEvalSetsCompare)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/evalsets/compare.md", s.handleRepoEvalSetsCompare)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/models/compare", s.handleRepoModelsCompare)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/models/compare.json", s.handleRepoModelsCompare)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/models/compare.md", s.handleRepoModelsCompare)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/badge.svg", s.handleRepoBadgeSVG)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/sparkline.svg", s.handleRepoSparklineSVG)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/badge.json", s.handleRepoBadgeJSON)
	s.repoMux.HandleFunc("GET /{host}/{owner}/{repo}/estimates.json", s.handleRepoEstimatesJSON)
}

func (s *Server) handleRepoScoped(w http.ResponseWriter, r *http.Request) {
	s.repoMux.ServeHTTP(w, r)
}

func (s *Server) handleRepoEstimatesJSON(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	namespace, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	var runList v1alpha1.RunList
	if reader := s.readerFor(namespace); reader == nil {
		httpError(w, http.StatusInternalServerError, "kubernetes reader unavailable", fmt.Sprintf("no kubernetes reader for namespace %q", namespace), nil)
		return
	} else if err := reader.List(r.Context(), &runList, client.InNamespace(namespace)); apierrors.IsForbidden(err) {
		httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", namespace), err)
		return
	} else if err != nil {
		httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
		return
	}
	runs := make([]*v1alpha1.Run, len(runList.Items))
	for i := range runList.Items {
		runs[i] = &runList.Items[i]
	}
	requestedBranch := strings.TrimSpace(r.URL.Query().Get("branch"))
	branch, _ := resolveRepoBranch(runList.Items, ref, requestedBranch)
	body, err := json.Marshal(pooling.EstimateHistory(runs, pooling.HistoryEstimateOptions{
		Repository: ref,
		Branch:     branch,
		Model:      strings.TrimSpace(r.URL.Query().Get("model")),
	}))
	if err != nil {
		httpError(w, http.StatusInternalServerError, "failed to marshal estimates", "marshal estimates failed", err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-cache")
	if _, err := w.Write(body); err != nil {
		scoped.Log(r.Context()).Error(err, "failed to write estimates json")
	}
}

func (s *Server) redirectURLWithQuery(basePath string, r *http.Request, objNamespace string) string {
	q := r.URL.Query()
	if objNamespace != "" && objNamespace != s.cfg.DefaultNamespace {
		q.Set("namespace", objNamespace)
	} else {
		q.Del("namespace")
	}
	if len(q) > 0 {
		return basePath + "?" + q.Encode()
	}
	return basePath
}

func (s *Server) linkNamespace(ns string) string {
	if ns == s.cfg.DefaultNamespace {
		return ""
	}
	return ns
}

func parseMetricFilter(r *http.Request) MetricFilter {
	switch m := MetricFilter(strings.ToLower(strings.TrimSpace(r.URL.Query().Get("metric")))); m {
	case MetricFilterRate, MetricFilterLatency, MetricFilterTokens, MetricFilterCost:
		return m
	}
	return MetricFilterAll
}

func (s *Server) handleHealthz(w http.ResponseWriter, r *http.Request) {
	if s.cfg.CacheSyncChecker != nil && !s.cfg.CacheSyncChecker() {
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusServiceUnavailable)
		if _, err := w.Write([]byte("cache not synced\n")); err != nil {
			return
		}
		return
	}
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("ok\n")); err != nil {
		return
	}
}

func (s *Server) handleLivez(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write([]byte("ok\n")); err != nil {
		return
	}
}

// httpError writes a fixed public message and logs the detail, which must never reach the body.
func httpError(w http.ResponseWriter, status int, public string, detail string, err error) {
	if err != nil {
		logger := scoped.Log(context.Background())
		if detail != "" {
			logger.Error(err, detail)
		} else {
			logger.Error(err, "request error")
		}
	}
	http.Error(w, public, status)
}

func (s *Server) parseRouteRepo(r *http.Request) (RepoRef, bool) {
	host := r.PathValue("host")
	owner := r.PathValue("owner")
	name := r.PathValue("repo")
	ref := RepoRef{
		Host:  strings.ToLower(strings.TrimSpace(host)),
		Owner: strings.TrimSpace(owner),
		Name:  strings.TrimSpace(name),
	}
	if !ref.IsValid() {
		return RepoRef{}, false
	}
	return ref, true
}

func (s *Server) collectRepoIndexRunRefs(ctx context.Context, namespace string, reader client.Reader) ([]RepoRef, error) {
	if s.hasRunStats() {
		statsResponse, statsErr := s.queryRunStats(ctx, sessionserver.RunStatsFilter{Namespace: namespace})
		if statsErr == nil {
			refs := make([]RepoRef, 0, len(statsResponse.Runs))
			allParsed := true
			for _, summary := range statsResponse.Runs {
				sourceRef, hasSource := repoRefFromURL(summary.RepositoryURL)
				ref, ok := resolveRunRepoRef(summary.TargetRepo, sourceRef, hasSource)
				if !ok {
					allParsed = false
					break
				}
				refs = append(refs, ref)
			}
			if allParsed {
				return refs, nil
			}
		} else {
			scoped.Log(ctx).Error(statsErr, "failed to query run stats, falling back to Run list", "namespace", namespace)
		}
	}

	if reader == nil {
		return nil, fmt.Errorf("no kubernetes reader configured for namespace %q", namespace)
	}
	var runList v1alpha1.RunList
	if err := reader.List(ctx, &runList, client.InNamespace(namespace)); err != nil {
		return nil, err
	}
	refs := make([]RepoRef, 0, len(runList.Items))
	for i := range runList.Items {
		if ref, ok := runAttributedRepoRef(&runList.Items[i]); ok {
			refs = append(refs, ref)
		}
	}
	return refs, nil
}

func (s *Server) handleRepoIndex(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	reader := s.readerFor(ns)
	runRefs, err := s.collectRepoIndexRunRefs(ctx, ns, reader)
	if err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list runs", "", err)
		return
	}

	var compList v1alpha1.ComparisonList
	if reader != nil {
		if err := reader.List(ctx, &compList, client.InNamespace(ns)); err != nil {
			if apierrors.IsForbidden(err) {
				httpError(w, http.StatusForbidden, "forbidden", fmt.Sprintf("access to namespace %q denied", ns), err)
				return
			}
			httpError(w, http.StatusInternalServerError, "failed to list comparisons", "", err)
			return
		}
	}

	type repoCounts struct {
		ref         RepoRef
		runs        int
		comparisons int
	}
	repoMap := make(map[string]*repoCounts)
	recordRepo := func(ref RepoRef, isRun bool) {
		key := strings.ToLower(ref.String())
		counts, exists := repoMap[key]
		if !exists {
			counts = &repoCounts{ref: ref}
			repoMap[key] = counts
		}
		if isRun {
			counts.runs++
		} else {
			counts.comparisons++
		}
	}

	for _, ref := range runRefs {
		recordRepo(ref, true)
	}
	for i := range compList.Items {
		if ref, ok := comparisonRepoRef(ctx, &compList.Items[i], reader); ok {
			recordRepo(ref, false)
		}
	}

	linkNS := s.linkNamespace(ns)
	repoItems := make([]RepoListItem, 0, len(repoMap))
	for _, rc := range repoMap {
		repoItems = append(repoItems, RepoListItem{
			Host:             rc.ref.Host,
			Owner:            rc.ref.Owner,
			Name:             rc.ref.Name,
			Repository:       rc.ref.String(),
			RunsCount:        rc.runs,
			ComparisonsCount: rc.comparisons,
			Link:             repoLink(rc.ref, "", linkNS),
		})
	}

	sort.Slice(repoItems, func(i, j int) bool {
		return repoItems[i].Repository < repoItems[j].Repository
	})

	view := RepoIndexView{
		Namespace:     ns,
		LinkNamespace: linkNS,
		Repositories:  repoItems,
		TotalCount:    len(repoItems),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := RenderRepoIndex(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) namespaceFor(r *http.Request) (string, error) {
	ns := r.URL.Query().Get("namespace")
	if ns != "" {
		if !isValidNamespace(ns) {
			return "", fmt.Errorf("invalid namespace %q: must be a valid DNS-1123 label", ns)
		}
		return ns, nil
	}
	return s.cfg.DefaultNamespace, nil
}

func (s *Server) handleRunsList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	offset, limit, err := parsePagination(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid pagination params", "invalid pagination query params", err)
		return
	}

	var runList v1alpha1.RunList
	if err := s.readerFor(ns).List(ctx, &runList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list runs", fmt.Sprintf("failed to list runs in namespace %s", ns), err)
		return
	}

	// Sort runs by CreationTimestamp descending (newest first), with name tiebreaker
	sort.Slice(runList.Items, func(i, j int) bool {
		if !runList.Items[i].CreationTimestamp.Equal(&runList.Items[j].CreationTimestamp) {
			return runList.Items[i].CreationTimestamp.After(runList.Items[j].CreationTimestamp.Time)
		}
		return runList.Items[i].Name < runList.Items[j].Name
	})

	totalCount := len(runList.Items)
	start := offset
	if start > totalCount {
		start = totalCount
	}
	end := start + limit
	if end > totalCount {
		end = totalCount
	}

	pageRuns := runList.Items[start:end]
	items := make([]RunListItem, 0, len(pageRuns))
	hasAnyCost := false
	for index := range pageRuns {
		run := &pageRuns[index]
		evals := "—"
		samples := 0
		rates := ""
		if run.Status.Phase == v1alpha1.RunPhaseRunning {
			runningEvals := 0
			for _, t := range run.Status.Evals {
				if t.Phase == v1alpha1.EvalPhaseRunning {
					runningEvals++
				}
			}
			totalEvals := len(run.Status.Evals)
			if totalEvals == 0 && run.Status.Discovery != nil {
				totalEvals = run.Status.Discovery.EvalCount
			}
			evals = fmt.Sprintf("%d/%d evals running", runningEvals, totalEvals)
			if run.Status.Summary != nil {
				samples = run.Status.Summary.TotalSamples
				rates = run.Status.Summary.Rates
			}
		} else if run.Status.Summary != nil {
			if run.Status.Summary.Evals != "" {
				evals = run.Status.Summary.Evals
			}
			samples = run.Status.Summary.TotalSamples
			rates = run.Status.Summary.Rates
		} else if run.Status.Discovery != nil && run.Status.Discovery.EvalCount > 0 {
			evals = fmt.Sprintf("0/%d", run.Status.Discovery.EvalCount)
		}

		var sampleRangeStr string
		if run.Spec.SampleRange != nil {
			sampleRangeStr = fmt.Sprintf("samples %d-%d", run.Spec.SampleRange.Start, run.Spec.SampleRange.End)
		} else {
			for _, t := range run.Status.Evals {
				if t.SampleRange != nil && run.Spec.Limit == nil {
					sampleRangeStr = fmt.Sprintf("samples %d-%d", t.SampleRange.Start, t.SampleRange.End)
					break
				}
			}
		}

		costStr, costTooltip, hasCost := formatRunListCost(run)
		if hasCost {
			hasAnyCost = true
		}

		items = append(items, RunListItem{
			Name:        run.Name,
			Namespace:   run.Namespace,
			Phase:       run.Status.Phase,
			PhaseChip:   phaseChipClass(run.Status.Phase),
			Evals:       evals,
			Samples:     samples,
			SampleRange: sampleRangeStr,
			Rates:       rates,
			HasCost:     hasCost,
			CostStr:     costStr,
			CostTooltip: costTooltip,
			Commit:      ShortCommit(run.Spec.Repo.Commit),
			Age:         FormatAge(run.CreationTimestamp),
			Link:        fmt.Sprintf("/runs/%s/%s", run.Namespace, run.Name),
		})
	}

	hasMore := end < totalCount
	hasPrev := start > 0

	var nextLink, prevLink string
	if hasMore {
		nextLink = buildPageURL("/runs", r.URL.Query(), end, limit)
	}
	if hasPrev {
		prevOffset := start - limit
		if prevOffset < 0 {
			prevOffset = 0
		}
		prevLink = buildPageURL("/runs", r.URL.Query(), prevOffset, limit)
	}

	showingRange := ""
	if totalCount > 0 {
		showingRange = fmt.Sprintf("Showing %d–%d of %d", start+1, end, totalCount)
	}

	view := RunsListView{
		ActiveTab:     NavTabRuns,
		LinkNamespace: s.linkNamespace(ns),
		Namespace:     ns,
		Runs:          items,
		HasCost:       hasAnyCost,
		TotalCount:    totalCount,
		Offset:        start,
		Limit:         limit,
		HasMore:       hasMore,
		NextLink:      nextLink,
		HasPrev:       hasPrev,
		PrevLink:      prevLink,
		ShowingRange:  showingRange,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplRunsList.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func formatRunListCost(run *v1alpha1.Run) (string, string, bool) {
	costUSD, costSource, hasCost := resolveRunCost(run)
	if !hasCost {
		return "", "", false
	}
	return FormatCostUSD(costUSD), FormatCostTooltip(costSource), true
}

func runCommitSHA(run *v1alpha1.Run) string {
	return pooling.RunCommitSHA(run)
}

type seriesRun struct {
	run        *v1alpha1.Run
	commitTime time.Time
	isFallback bool
}

// collectSeries finds completed base-* Runs for the given repository and branch in runs,
// optionally filtered by cohort, ordered chronologically by commit time.
func collectSeries(runs []v1alpha1.Run, ref RepoRef, branch, cohort string) []seriesRun {
	var matched []seriesRun
	for i := range runs {
		run := &runs[i]
		if run.Status.Phase != v1alpha1.RunPhaseCompleted && run.Status.Phase != v1alpha1.RunPhaseFailed {
			continue
		}
		runBranch, ok := baselineRunBranch(run)
		if !ok {
			continue
		}
		if runBranch != branch && runBranch != sanitizeBranchLabel(branch) {
			continue
		}
		if cohort != "" && run.Spec.Cohort != cohort {
			continue
		}

		runRepo, ok := runRepoRef(run)
		if !ok || !runRepo.Equal(ref) {
			continue
		}

		cTime, fallback := pooling.RunCommitTime(run)
		matched = append(matched, seriesRun{
			run:        run,
			commitTime: cTime,
			isFallback: fallback,
		})
	}

	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].commitTime.Equal(matched[j].commitTime) {
			return matched[i].commitTime.Before(matched[j].commitTime)
		}
		return matched[i].run.Name < matched[j].run.Name
	})

	return matched
}

func (s *Server) parseRepoOverviewRoute(r *http.Request) (RepoRef, string, bool) {
	rawName := strings.TrimSpace(r.PathValue("repo"))
	name, suffix := rawName, ""
	if !strings.HasSuffix(r.URL.Path, "/") {
		if trimmed, ok := strings.CutSuffix(rawName, ".json"); ok {
			name, suffix = trimmed, ".json"
		} else if trimmed, ok := strings.CutSuffix(rawName, ".md"); ok {
			name, suffix = trimmed, ".md"
		}
	}
	ref := RepoRef{
		Host:  strings.ToLower(strings.TrimSpace(r.PathValue("host"))),
		Owner: strings.TrimSpace(r.PathValue("owner")),
		Name:  name,
	}
	if !ref.IsValid() {
		return RepoRef{}, "", false
	}
	return ref, suffix, true
}

func (s *Server) handleRepoOverview(w http.ResponseWriter, r *http.Request) {
	ref, suffix, ok := s.parseRepoOverviewRoute(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	s.renderRepoOverview(w, r, ns, ref, suffix)
}

func (s *Server) renderRepoOverview(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, suffix string) {
	ctx := r.Context()
	linkNS := s.linkNamespace(ns)
	query := r.URL.Query()
	explicitBranch := strings.TrimSpace(query.Get("branch"))
	cohortFilter := strings.TrimSpace(query.Get("cohort"))

	params := repoOverviewQueryParams{
		LinkNamespace:  linkNS,
		ExplicitBranch: explicitBranch,
		Model:          strings.TrimSpace(query.Get("model")),
		Cohort:         cohortFilter,
		EvalSet:        strings.TrimSpace(query.Get("evalSet")),
		Suite:          strings.TrimSpace(query.Get("suite")),
		Status:         parseEvalStatusBucket(query.Get("status")),
		SearchQuery:    strings.TrimSpace(query.Get("q")),
		Sort:           parseEvalSortOrder(query.Get("sort")),
	}

	var view RepoOverviewView
	useEmptyFastPath := false
	if s.hasRunStats() {
		statsResponse, statsErr := s.queryRunStats(ctx, sessionserver.RunStatsFilter{Namespace: ns})
		if statsErr != nil {
			scoped.Log(ctx).Error(statsErr, "failed to query run stats, falling back to Run list", "repo", ref.String(), "namespace", ns)
		} else if repoHasNoBaselineRuns(statsResponse.Runs, ref) {
			view = buildEmptyRepoOverviewView(ref, ns, linkNS, params)
			useEmptyFastPath = true
		}
	}

	if !useEmptyFastPath {
		obs, err := s.collectRepoObservations(ctx, ns, ref, explicitBranch, cohortFilter)
		if err != nil {
			if apierrors.IsForbidden(err) {
				httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
				return
			}
			httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
			return
		}
		view = buildRepoOverviewView(obs, ns, params)
	}

	switch suffix {
	case ".json":
		writeDetailJSON(w, r, view)
		return
	case ".md":
		markdown := RenderRepoOverviewMarkdown(view, params.url(ref.Path()))
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		if _, err := io.WriteString(w, markdown); err != nil {
			scoped.Log(ctx).Error(err, "failed to write repo overview markdown", "namespace", ns, "repo", ref.String())
		}
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := RenderRepoOverview(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) handleRepoEvalSetsCompare(w http.ResponseWriter, r *http.Request) {
	s.handleRepoSideBySideCompare(w, r, false)
}

func (s *Server) handleRepoModelsCompare(w http.ResponseWriter, r *http.Request) {
	s.handleRepoSideBySideCompare(w, r, true)
}

func (s *Server) handleRepoSideBySideCompare(w http.ResponseWriter, r *http.Request, compareModels bool) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	namespace, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	query := r.URL.Query()
	explicitBranch := strings.TrimSpace(query.Get("branch"))
	observations, err := s.collectRepoObservations(r.Context(), namespace, ref, explicitBranch)
	if err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", namespace), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
		return
	}

	var jsonView any
	var markdown string
	var renderHTML func(io.Writer) error
	if compareModels {
		view := buildModelCompareView(observations, namespace, explicitBranch, query.Get("evalSet"), query.Get("left"), query.Get("right"))
		view.Version = s.cfg.Version
		jsonView = view
		markdown = RenderModelCompareMarkdown(view)
		renderHTML = func(writer io.Writer) error { return RenderModelCompare(writer, view) }
	} else {
		if model := normalizeOverviewModelParam(query.Get("model")); model != "" {
			observations = observations.forModel(model)
		}
		view := buildEvalSetCompareView(observations, namespace, explicitBranch, query.Get("left"), query.Get("right"))
		view.Version = s.cfg.Version
		jsonView = view
		markdown = RenderEvalSetCompareMarkdown(view)
		renderHTML = func(writer io.Writer) error { return RenderEvalSetCompare(writer, view) }
	}

	switch {
	case strings.HasSuffix(r.URL.Path, ".json"):
		writeDetailJSON(w, r, jsonView)
	case strings.HasSuffix(r.URL.Path, ".md"):
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		if _, err := io.WriteString(w, markdown); err != nil {
			scoped.Log(r.Context()).Error(err, "failed to write side-by-side comparison markdown")
		}
	default:
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := renderHTML(w); err != nil {
			httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
		}
	}
}

func (s *Server) handleRepoEvalSuiteDetail(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	suiteParam := strings.Trim(r.PathValue("suite"), "/")
	if suiteParam == "" {
		httpError(w, http.StatusNotFound, "suite not found", "empty suite param", nil)
		return
	}
	s.renderRepoEvalSuiteDetail(w, r, ns, ref, suiteParam)
}

func collectSuiteAvailableModels(obs *RepoObservations, suiteName string) []string {
	if obs == nil {
		return nil
	}
	evalIDs := obs.Suites[suiteName]
	present := make(map[string]bool)
	for _, evalID := range evalIDs {
		for _, observation := range obs.ByEval[evalID] {
			if model := strings.TrimSpace(observation.Model); model != "" {
				present[model] = true
			}
		}
	}
	var models []string
	for _, model := range obs.AvailableModels {
		if present[model] {
			models = append(models, model)
		}
	}
	return models
}

func (s *Server) renderRepoEvalSuiteDetail(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, suiteName string) {
	ctx := r.Context()
	linkNS := s.linkNamespace(ns)
	requestedBranch := strings.TrimSpace(r.URL.Query().Get("branch"))
	selectedModel := normalizeOverviewModelParam(r.URL.Query().Get("model"))

	obs, err := s.collectRepoObservations(ctx, ns, ref, requestedBranch)
	if err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
		return
	}

	if len(obs.MatchedSeries) == 0 {
		httpError(w, http.StatusNotFound, "suite not found", fmt.Sprintf("no runs for repo %s branch %s in namespace %s", ref.String(), obs.Branch, ns), nil)
		return
	}

	if len(obs.Suites[suiteName]) == 0 {
		httpError(w, http.StatusNotFound, "suite not found", fmt.Sprintf("suite %s has no completed observations in repo %s", suiteName, ref.String()), nil)
		return
	}

	includeBranch := requestedBranch != "" || obs.Branch != defaultRepoBranch
	availableModels := collectSuiteAvailableModels(obs, suiteName)
	hasMultipleModels := len(availableModels) > 1
	modelColors := buildModelColorMap(availableModels)
	modelFilters := buildModelFilterPills(availableModels, modelColors, selectedModel, func(model string) string {
		return repoSuiteLink(ref, suiteName, obs.Branch, includeBranch, model, linkNS)
	})
	overviewLink, _ := buildRepoOverviewLinks(ref, obs.Branch, includeBranch, selectedModel, linkNS)

	targetObs := obs
	if selectedModel != "" {
		targetObs = obs.forModel(selectedModel)
	}

	scores := suiteScores(targetObs)
	suiteScore, ok := scores.Suites[suiteName]
	if !ok || len(suiteScore.Evals) == 0 {
		if selectedModel != "" {
			view := RepoSuiteDetailView{
				ActiveTab:         NavTabEvals,
				Repo:              ref,
				Namespace:         ns,
				LinkNamespace:     linkNS,
				Branch:            obs.Branch,
				Model:             selectedModel,
				HasMultipleModels: hasMultipleModels,
				ModelFilters:      modelFilters,
				IsFilteredEmpty:   true,
				SuiteName:         suiteName,
				OverviewLink:      overviewLink,
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			if err := RenderRepoSuiteDetail(w, view); err != nil {
				httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
			}
			return
		}
		httpError(w, http.StatusNotFound, "suite not found", fmt.Sprintf("suite %s has no completed observations in repo %s", suiteName, ref.String()), nil)
		return
	}

	var modelSummaries []RepoSuiteModelSummary
	if selectedModel == "" && hasMultipleModels {
		modelSummaries = make([]RepoSuiteModelSummary, 0, len(availableModels))
		for _, model := range availableModels {
			modelObs := obs.forModel(model)
			modelScores := suiteScores(modelObs)
			modelSuiteScore, hasSuite := modelScores.Suites[suiteName]
			if !hasSuite || len(modelSuiteScore.Evals) == 0 {
				continue
			}
			modelSummaries = append(modelSummaries, RepoSuiteModelSummary{
				Model:      model,
				Color:      colorForModel(modelColors, model),
				FilterLink: repoSuiteLink(ref, suiteName, obs.Branch, includeBranch, model, linkNS),
				ScoreStr:   modelSuiteScore.ScoreStr,
				CIStr:      modelSuiteScore.CIStr,
				HasDelta:   modelSuiteScore.HasDelta,
				DeltaStr:   modelSuiteScore.DeltaStr,
				DeltaClass: modelSuiteScore.DeltaClass,
			})
		}
	}

	chartCommits := targetObs.Commits
	if len(chartCommits) > 20 {
		chartCommits = chartCommits[len(chartCommits)-20:]
	}

	var evalSections []RepoSuiteEvalSection
	for _, eScore := range suiteScore.Evals {
		eID := eScore.ID
		eObs := targetObs.ByEval[eID]

		lines := LinesPerDimensionWithColors(eObs, DimensionModel, chartCommits, modelColors)
		hasModelBreakdown := len(lines) > 1

		var modelLegend []RepoSuiteModelLegendItem
		if hasModelBreakdown {
			for _, l := range lines {
				modelLegend = append(modelLegend, RepoSuiteModelLegendItem{
					Name:     l.Name,
					Color:    l.Color,
					ScoreStr: l.ScoreStr,
					CIStr:    l.CIStr,
				})
			}
		}

		chartSVG := BuildRepoSuiteChartSVG(lines, eObs, chartCommits, DimensionModel)

		firstCommit := ""
		lastCommit := ""
		if len(chartCommits) > 0 {
			firstCommit = ShortCommit(chartCommits[0].SHA)
			lastCommit = ShortCommit(chartCommits[len(chartCommits)-1].SHA)
		}

		newestChanged := newestChangedCommit(chartCommits, targetObs.ByCommit[eID])

		var obsRows []RepoSuiteObservationRow
		for i := len(eObs) - 1; i >= 0; i-- {
			o := eObs[i]
			tStr := ""
			tUTC := ""
			if !o.CommitTime.IsZero() {
				tStr = FormatAge(metav1.Time{Time: o.CommitTime})
				tUTC = o.CommitTime.UTC().Format(time.RFC3339)
			} else if o.Run != nil {
				tStr = FormatAge(o.Run.CreationTimestamp)
				tUTC = o.Run.CreationTimestamp.UTC().Format(time.RFC3339)
			}
			obsRows = append(obsRows, RepoSuiteObservationRow{
				CommitSHA:   o.CommitSHA,
				CommitShort: ShortCommit(o.CommitSHA),
				TimeStr:     tStr,
				TimeUTC:     tUTC,
				Model:       o.Model,
				Samples:     o.Samples,
				ScoreStr:    o.ScoreStr,
				CIStr:       o.CIStr,
				SamplesLink: o.SamplesLink,
			})
		}

		evalScoreStr := eScore.ScoreStr
		evalCIStr := eScore.CIStr
		evalHasDelta := eScore.HasDelta
		evalDeltaStr := eScore.DeltaStr
		evalDeltaClass := eScore.DeltaClass
		if hasModelBreakdown {
			// Never display a pooled cross-model headline score alongside per-model lines.
			evalScoreStr = ""
			evalCIStr = ""
			evalHasDelta = false
			evalDeltaStr = ""
			evalDeltaClass = ""
		}

		evalSections = append(evalSections, RepoSuiteEvalSection{
			ID:                       eID,
			ScoreStr:                 evalScoreStr,
			CIStr:                    evalCIStr,
			HasDelta:                 evalHasDelta,
			DeltaStr:                 evalDeltaStr,
			DeltaClass:               evalDeltaClass,
			HasModelBreakdown:        hasModelBreakdown,
			ModelLegend:              modelLegend,
			SVG:                      chartSVG,
			FirstCommitShort:         firstCommit,
			LastCommitShort:          lastCommit,
			NewestChangedCommitShort: newestChanged,
			Observations:             obsRows,
		})
	}

	suiteScoreStr := suiteScore.ScoreStr
	suiteCIStr := suiteScore.CIStr
	suiteHasDelta := suiteScore.HasDelta
	suiteDeltaStr := suiteScore.DeltaStr
	suiteDeltaClass := suiteScore.DeltaClass
	if len(modelSummaries) > 1 {
		suiteScoreStr = ""
		suiteCIStr = ""
		suiteHasDelta = false
		suiteDeltaStr = ""
		suiteDeltaClass = ""
	}

	view := RepoSuiteDetailView{
		ActiveTab:          NavTabEvals,
		Repo:               ref,
		Namespace:          ns,
		LinkNamespace:      linkNS,
		Branch:             obs.Branch,
		Model:              selectedModel,
		HasMultipleModels:  hasMultipleModels,
		ModelFilters:       modelFilters,
		ModelSummaries:     modelSummaries,
		SuiteName:          suiteName,
		SuiteScore:         suiteScoreStr,
		SuiteCI:            suiteCIStr,
		EvalsCount:         suiteScore.EvalsCount,
		HasDelta:           suiteHasDelta,
		DeltaStr:           suiteDeltaStr,
		DeltaClass:         suiteDeltaClass,
		CurrentCommitSHA:   suiteScore.CommitSHA,
		CurrentCommitShort: suiteScore.CommitShort,
		Evals:              evalSections,
		OverviewLink:       overviewLink,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := RenderRepoSuiteDetail(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func newestChangedCommit(commits []CommitEntry, obsByCommit map[string][]EvalObservation) string {
	if len(commits) == 0 {
		return ""
	}
	type commitScore struct {
		sha   string
		point float64
	}
	var scoredCommits []commitScore
	for _, c := range commits {
		obs := obsByCommit[c.SHA]
		if len(obs) == 0 {
			continue
		}
		est := pooledObservationEstimate(obs, 0.95)
		scoredCommits = append(scoredCommits, commitScore{sha: c.SHA, point: est.Point})
	}
	if len(scoredCommits) == 0 {
		return ShortCommit(commits[len(commits)-1].SHA)
	}
	if len(scoredCommits) == 1 {
		return ShortCommit(scoredCommits[0].sha)
	}
	for j := len(scoredCommits) - 1; j >= 1; j-- {
		if math.Abs(scoredCommits[j].point-scoredCommits[j-1].point) > 1e-6 {
			return ShortCommit(scoredCommits[j].sha)
		}
	}
	return ShortCommit(scoredCommits[len(scoredCommits)-1].sha)
}

func (s *Server) handleRepoRunsList(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	s.renderRepoRuns(w, r, ns, ref, NavTabRuns)
}

func (s *Server) renderRepoRuns(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, tab NavTab) {
	ctx := r.Context()
	linkNS := s.linkNamespace(ns)
	offset, limit, err := parsePagination(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid pagination params", "invalid pagination query params", err)
		return
	}

	var runList v1alpha1.RunList
	if err := s.readerFor(ns).List(ctx, &runList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list runs", fmt.Sprintf("failed to list runs in namespace %s", ns), err)
		return
	}

	var compList v1alpha1.ComparisonList
	if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
		scoped.Log(ctx).Error(err, "failed to list comparisons for repo run filtering", "namespace", ns)
	}

	var filtered []v1alpha1.Run
	for i := range runList.Items {
		run := runList.Items[i]
		if runBelongsToRepo(&run, ref, compList.Items...) {
			filtered = append(filtered, run)
		}
	}

	sort.Slice(filtered, func(i, j int) bool {
		if !filtered[i].CreationTimestamp.Equal(&filtered[j].CreationTimestamp) {
			return filtered[i].CreationTimestamp.After(filtered[j].CreationTimestamp.Time)
		}
		return filtered[i].Name < filtered[j].Name
	})

	totalCount := len(filtered)
	start := offset
	if start > totalCount {
		start = totalCount
	}
	end := start + limit
	if end > totalCount {
		end = totalCount
	}

	page := filtered[start:end]
	items := make([]RunListItem, 0, len(page))
	hasAnyCost := false
	for index := range page {
		run := &page[index]
		tasksCompleted := 0
		for _, t := range run.Status.Evals {
			if t.Phase == v1alpha1.EvalPhaseCompleted {
				tasksCompleted++
			}
		}

		samples := 0
		rates := "—"
		tasks := "—"
		if len(run.Status.Evals) > 0 {
			tasks = fmt.Sprintf("%d/%d", tasksCompleted, len(run.Status.Evals))
		}
		if run.Status.Summary != nil {
			if run.Status.Summary.Evals != "" {
				tasks = run.Status.Summary.Evals
			}
			samples = run.Status.Summary.TotalSamples
			rates = run.Status.Summary.Rates
		} else if run.Status.Discovery != nil && run.Status.Discovery.EvalCount > 0 {
			tasks = fmt.Sprintf("0/%d", run.Status.Discovery.EvalCount)
		}

		var sampleRangeStr string
		if run.Spec.SampleRange != nil {
			sampleRangeStr = fmt.Sprintf("samples %d-%d", run.Spec.SampleRange.Start, run.Spec.SampleRange.End)
		} else {
			for _, t := range run.Status.Evals {
				if t.SampleRange != nil && run.Spec.Limit == nil {
					sampleRangeStr = fmt.Sprintf("samples %d-%d", t.SampleRange.Start, t.SampleRange.End)
					break
				}
			}
		}

		costStr, costTooltip, hasCost := formatRunListCost(run)
		if hasCost {
			hasAnyCost = true
		}

		items = append(items, RunListItem{
			Name:        run.Name,
			Namespace:   run.Namespace,
			Phase:       run.Status.Phase,
			PhaseChip:   phaseChipClass(run.Status.Phase),
			Evals:       tasks,
			Samples:     samples,
			SampleRange: sampleRangeStr,
			Rates:       rates,
			HasCost:     hasCost,
			CostStr:     costStr,
			CostTooltip: costTooltip,
			Commit:      ShortCommit(run.Spec.Repo.Commit),
			Age:         FormatAge(run.CreationTimestamp),
			Link:        repoLink(ref, "/runs/"+run.Name, linkNS),
		})
	}

	hasMore := end < totalCount
	hasPrev := start > 0

	basePath := ref.Path()
	if tab == NavTabRuns {
		basePath = ref.Path() + "/runs"
	}

	var nextLink, prevLink string
	if hasMore {
		nextLink = buildPageURL(basePath, r.URL.Query(), end, limit)
	}
	if hasPrev {
		prevOffset := start - limit
		if prevOffset < 0 {
			prevOffset = 0
		}
		prevLink = buildPageURL(basePath, r.URL.Query(), prevOffset, limit)
	}

	showingRange := ""
	if totalCount > 0 {
		showingRange = fmt.Sprintf("Showing %d–%d of %d", start+1, end, totalCount)
	}

	view := RunsListView{
		ActiveTab:     tab,
		Repo:          ref,
		Namespace:     ns,
		LinkNamespace: linkNS,
		Runs:          items,
		HasCost:       hasAnyCost,
		TotalCount:    totalCount,
		Offset:        start,
		Limit:         limit,
		HasMore:       hasMore,
		NextLink:      nextLink,
		HasPrev:       hasPrev,
		PrevLink:      prevLink,
		ShowingRange:  showingRange,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplRunsList.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) handleRunDetail(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns := r.PathValue("namespace")
	rawName := r.PathValue("name")
	name, wantJSON, wantMarkdown := parseComparisonDetailName(rawName)
	if !isValidNamespace(ns) || !isValidResourceName(name) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid route params: namespace=%q name=%q", ns, rawName), nil)
		return
	}

	var run v1alpha1.Run
	if err := s.readerFor(ns).Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "run not found", "", nil)
			return
		}
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to run denied", fmt.Sprintf("access to run %s/%s denied", ns, name), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to get run", fmt.Sprintf("failed to get run %s/%s", ns, name), err)
		return
	}

	if ref, ok := targetRepoRef(&run); ok && !ref.IsZero() {
		target := s.redirectURLWithQuery(ref.Path()+"/runs/"+rawName, r, ns)
		http.Redirect(w, r, target, http.StatusPermanentRedirect)
		return
	}
	if ref, ok := runRepoRef(&run); ok && !ref.IsZero() {
		target := s.redirectURLWithQuery(ref.Path()+"/runs/"+rawName, r, ns)
		http.Redirect(w, r, target, http.StatusPermanentRedirect)
		return
	}

	s.serveRunDetail(w, r, &run, ns, RepoRef{}, wantJSON, wantMarkdown)
}

func (s *Server) handleRepoRunDetail(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	rawName := r.PathValue("name")
	name, wantJSON, wantMarkdown := parseComparisonDetailName(rawName)
	if !isValidResourceName(name) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid run name: %q", rawName), nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	ctx := r.Context()
	var run v1alpha1.Run
	if err := s.readerFor(ns).Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "run not found", "", nil)
			return
		}
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to run denied", fmt.Sprintf("access to run %s/%s denied", ns, name), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to get run", fmt.Sprintf("failed to get run %s/%s", ns, name), err)
		return
	}

	runBelongs := runBelongsToRepo(&run, ref)
	if !runBelongs {
		var compList v1alpha1.ComparisonList
		if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
			scoped.Log(ctx).Error(err, "failed to list comparisons for run repo fallback", "namespace", ns)
		}
		runBelongs = runBelongsToRepo(&run, ref, compList.Items...)
	}
	if !runBelongs {
		httpError(w, http.StatusNotFound, "run not found", fmt.Sprintf("run %s/%s does not belong to repo %s", ns, name, ref), nil)
		return
	}

	s.serveRunDetail(w, r, &run, ns, ref, wantJSON, wantMarkdown)
}

func (s *Server) serveRunDetail(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, ns string, ref RepoRef, wantJSON, wantMarkdown bool) {
	if !wantJSON && !wantMarkdown {
		s.renderRunDetail(w, r, run, ns, ref)
		return
	}
	selectedEvalSet := parseEvalSetFilter(r)
	view, _ := s.buildRunDetailView(r.Context(), run, ns, ref, selectedEvalSet)
	if wantJSON {
		writeDetailJSON(w, r, view)
		return
	}
	htmlURL := withQueryParam(runLink(ref, run.Name, view.LinkNamespace, ns), "evalSet", selectedEvalSet)
	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, RenderRunDetailMarkdown(view, htmlURL)); err != nil {
		scoped.Log(r.Context()).Error(err, "failed to write run markdown", "namespace", ns, "run", run.Name)
	}
}

func (s *Server) buildRunDetailView(ctx context.Context, run *v1alpha1.Run, ns string, ref RepoRef, selectedEvalSet string) (RunDetailView, evalSetDistribution) {
	name := run.Name
	linkNS := s.linkNamespace(ns)

	evalRows := make([]RunEvalRow, 0, len(run.Status.Evals))
	var totalCostUSD float64
	var hasCost bool
	var totalTokens *v1alpha1.EvalTokens
	var sumP50, sumP95 float64
	var countLatency int
	var errorEvals int
	var totalErrorSamples int
	for _, eval := range run.Status.Evals {
		if eval.ErrorSamples > 0 {
			errorEvals++
			totalErrorSamples += eval.ErrorSamples
		}
		leftPx, widthPx, dotPx, hasCI := CalculateRunBarGeometry(eval.SuccessRate, eval.MeanScore, eval.SuccessRateCI, 240.0)

		rateStr := "—"
		if rate := evalRate(eval); rate != nil {
			rateStr = formatPassRatePercent(*rate)
		}

		ciLabel := "—"
		method := ""
		if eval.SuccessRateCI != nil {
			ciLabel = fmt.Sprintf("[%.2f, %.2f]", eval.SuccessRateCI.Lower, eval.SuccessRateCI.Upper)
			method = eval.SuccessRateCI.Method
		}

		var evalSampleRange string
		if run.Spec.SampleRange != nil {
			evalSampleRange = fmt.Sprintf("samples %d-%d", run.Spec.SampleRange.Start, run.Spec.SampleRange.End)
		} else if eval.SampleRange != nil && run.Spec.Limit == nil {
			evalSampleRange = fmt.Sprintf("samples %d-%d", eval.SampleRange.Start, eval.SampleRange.End)
		}

		var samplesLink string
		hasStorage := s.hasArtifactStorage()
		artifactCount := countValidEvalArtifacts(eval.Artifacts)
		hasEvalArtifacts := eval.LogPath != "" || artifactCount > 0
		artifactsUnavailable := !hasStorage && hasEvalArtifacts
		if hasEvalArtifacts && hasStorage {
			if ref.Host != "" {
				samplesLink = repoLink(ref, fmt.Sprintf("/runs/%s/evals/%s/samples", name, url.PathEscape(eval.ID)), linkNS)
			} else {
				samplesLink = BuildEvalSamplesListLink(ns, name, eval.ID)
			}
		}

		samplesDone := eval.SamplesDone
		samplesPlanned := eval.SamplesPlanned
		if samplesPlanned == 0 {
			if eval.SampleRange != nil {
				samplesPlanned = eval.SampleRange.End - eval.SampleRange.Start + 1
			} else if run.Spec.SampleRange != nil {
				samplesPlanned = run.Spec.SampleRange.End - run.Spec.SampleRange.Start + 1
			} else if run.Spec.Limit != nil {
				samplesPlanned = *run.Spec.Limit
			} else if eval.PossibleSamples > 0 {
				samplesPlanned = eval.PossibleSamples
			}
		}
		if eval.PossibleSamples > 0 && eval.PossibleSamples < samplesPlanned {
			samplesPlanned = eval.PossibleSamples
		}

		var progressText string
		var progressPct float64
		if eval.Phase == v1alpha1.EvalPhaseRunning {
			if samplesPlanned > 0 {
				progressText = fmt.Sprintf("%d of %d samples", samplesDone, samplesPlanned)
				progressPct = float64(samplesDone) / float64(samplesPlanned) * 100.0
				if progressPct > 100.0 {
					progressPct = 100.0
				}
			} else {
				progressText = fmt.Sprintf("%d samples", samplesDone)
			}
		}

		var latStr string = "—"
		var evalLatency *v1alpha1.EvalLatency
		if eval.Latency != nil && (eval.Latency.P50 > 0 || eval.Latency.P95 > 0) {
			evalLatency = eval.Latency
			latStr = fmt.Sprintf("%.2fs / %.2fs", eval.Latency.P50, eval.Latency.P95)
			sumP50 += eval.Latency.P50
			sumP95 += eval.Latency.P95
			countLatency++
		}

		var tokensStr string = "—"
		var inTokensStr string = "—"
		var outTokensStr string = "—"
		var reasoningStr string = "—"
		var cacheReadStr string = "—"
		if eval.Tokens != nil {
			if totalTokens == nil {
				totalTokens = &v1alpha1.EvalTokens{}
			}
			totalTokens.Input += eval.Tokens.Input
			totalTokens.Output += eval.Tokens.Output
			totalTokens.Total += eval.Tokens.Total
			totalTokens.Reasoning += eval.Tokens.Reasoning
			totalTokens.CacheRead += eval.Tokens.CacheRead
			tokensStr = fmt.Sprintf("%d", eval.Tokens.Total)
			inTokensStr = fmt.Sprintf("%d", eval.Tokens.Input)
			outTokensStr = fmt.Sprintf("%d", eval.Tokens.Output)
			if eval.Tokens.Reasoning > 0 {
				reasoningStr = fmt.Sprintf("%d", eval.Tokens.Reasoning)
			}
			if eval.Tokens.CacheRead > 0 {
				cacheReadStr = fmt.Sprintf("%d", eval.Tokens.CacheRead)
			}
		}

		var costStr string = "—"
		var costTooltip string
		if eval.CostUSD != nil {
			hasCost = true
			totalCostUSD += *eval.CostUSD
			costStr = fmt.Sprintf("$%.4f", *eval.CostUSD)
			costTooltip = FormatCostTooltip(eval.CostSource)
		}

		evalRows = append(evalRows, RunEvalRow{
			ID:                   eval.ID,
			EvalSet:              eval.EvalSet,
			Phase:                eval.Phase,
			PhaseChip:            evalPhaseChipClass(eval.Phase),
			RateStr:              rateStr,
			SuccessRate:          eval.SuccessRate,
			MeanScore:            eval.MeanScore,
			SuccessRateCI:        eval.SuccessRateCI,
			HasCI:                hasCI,
			CILeftPx:             leftPx,
			CIWidthPx:            widthPx,
			CIDotPx:              dotPx,
			CILabel:              ciLabel,
			Samples:              eval.Samples,
			Successes:            eval.Successes,
			Method:               method,
			LogPath:              eval.LogPath,
			SamplesLink:          samplesLink,
			Message:              eval.Message,
			ErrorSamples:         eval.ErrorSamples,
			ErrorSummary:         eval.ErrorSummary,
			SampleRange:          evalSampleRange,
			SamplesDone:          samplesDone,
			SamplesPlanned:       samplesPlanned,
			ProgressPct:          progressPct,
			ProgressText:         progressText,
			Latency:              evalLatency,
			LatencyStr:           latStr,
			Tokens:               eval.Tokens,
			TokensStr:            tokensStr,
			InputTokens:          inTokensStr,
			OutputTokens:         outTokensStr,
			ReasoningStr:         reasoningStr,
			CacheReadStr:         cacheReadStr,
			CostUSD:              eval.CostUSD,
			CostStr:              costStr,
			CostSource:           eval.CostSource,
			CostTooltip:          costTooltip,
			ArtifactsUnavailable: artifactsUnavailable,
			ArtifactCount:        artifactCount,
		})
	}

	manifestLoaded := false
	if len(run.Status.Evals) == 0 && run.Status.Discovery != nil {
		evalIDs := run.Status.Discovery.EvalIDs
		var discoveredEvalSets map[string]string
		if s.hasArtifactStorage() && run.Status.Discovery.EvalCount > len(evalIDs) && run.Status.Discovery.ManifestPath != "" {
			manifestLoaded = true
			if manifest, _, ok := s.loadParsedRunManifest(ctx, run, ns); ok {
				evalIDs = make([]string, 0, len(manifest.Evals))
				for _, eval := range manifest.Evals {
					evalIDs = append(evalIDs, eval.ID)
				}
				discoveredEvalSets = manifestEvalSetNames([]*v1alpha1.Manifest{manifest})
			}
		}
		for _, id := range evalIDs {
			evalRows = append(evalRows, RunEvalRow{
				ID:        id,
				EvalSet:   discoveredEvalSets[id],
				Phase:     "Discovered",
				PhaseChip: "neutral",
				RateStr:   "—",
			})
		}
	}

	evalsSummary := ""
	evalsCompleted := 0
	evalsFailed := 0
	evalsTotal := 0
	totalSamples := 0
	meanSuccessRate := ""
	var meanSuccessRateValue *float64
	successRateRange := ""
	var successRateRangeValue *v1alpha1.ScoreRange
	compactRates := ""

	if run.Status.Summary != nil {
		evalsSummary = run.Status.Summary.Evals
		evalsCompleted = run.Status.Summary.EvalsCompleted
		evalsFailed = run.Status.Summary.EvalsFailed
		evalsTotal = run.Status.Summary.EvalsTotal
		totalSamples = run.Status.Summary.TotalSamples
		if run.Status.Summary.MeanSuccessRate != nil {
			meanSuccessRateValue = run.Status.Summary.MeanSuccessRate
			meanSuccessRate = fmt.Sprintf("%.2f", *run.Status.Summary.MeanSuccessRate)
		}
		if run.Status.Summary.SuccessRateRange != nil {
			successRateRangeValue = run.Status.Summary.SuccessRateRange
			successRateRange = fmt.Sprintf("[%.2f, %.2f]", run.Status.Summary.SuccessRateRange.Min, run.Status.Summary.SuccessRateRange.Max)
		}
		compactRates = run.Status.Summary.Rates
	} else if run.Status.Discovery != nil && run.Status.Discovery.EvalCount > 0 {
		evalsSummary = fmt.Sprintf("0/%d", run.Status.Discovery.EvalCount)
		evalsTotal = run.Status.Discovery.EvalCount
	}

	var detailSampleRange string
	if run.Spec.SampleRange != nil {
		detailSampleRange = fmt.Sprintf("samples %d-%d", run.Spec.SampleRange.Start, run.Spec.SampleRange.End)
	} else {
		for _, t := range run.Status.Evals {
			if t.SampleRange != nil && run.Spec.Limit == nil {
				detailSampleRange = fmt.Sprintf("samples %d-%d", t.SampleRange.Start, t.SampleRange.End)
				break
			}
		}
	}

	costUSD := run.Status.CostUSD
	if costUSD == nil && hasCost {
		sum := totalCostUSD
		costUSD = &sum
	}
	var totalCostFormatted string
	if hasCost {
		totalCostFormatted = fmt.Sprintf("$%.4f", totalCostUSD)
	}

	var totalTokensFormatted string
	if totalTokens != nil {
		if totalTokens.Reasoning > 0 {
			totalTokensFormatted = fmt.Sprintf("%d (+%d R)", totalTokens.Total, totalTokens.Reasoning)
		} else {
			totalTokensFormatted = fmt.Sprintf("%d", totalTokens.Total)
		}
	}

	var latencySummaryFormatted string
	if countLatency > 0 {
		avgP50 := sumP50 / float64(countLatency)
		avgP95 := sumP95 / float64(countLatency)
		latencySummaryFormatted = fmt.Sprintf("%.2fs / %.2fs", avgP50, avgP95)
	}

	var suiteEstimate *SuiteEstimateView
	if run.Status.Summary != nil {
		suiteEstimate = NewSuiteEstimateView(run.Status.Summary.SuiteEstimate)
	}

	var manifestPath, manifestLink, rawManifestLink string
	var manifestUnavailable bool
	if run.Status.Discovery != nil && run.Status.Discovery.ManifestPath != "" {
		manifestPath = run.Status.Discovery.ManifestPath
		if s.hasArtifactStorage() {
			manifestLink, rawManifestLink = runManifestLinks(ref, ns, linkNS, name)
		} else {
			manifestUnavailable = true
		}
	}

	view := RunDetailView{
		ActiveTab:         NavTabRuns,
		Repo:              ref,
		Name:              run.Name,
		Namespace:         run.Namespace,
		LinkNamespace:     linkNS,
		Phase:             run.Status.Phase,
		PhaseChip:         phaseChipClass(run.Status.Phase),
		RepoURL:           run.Spec.Repo.URL,
		Commit:            run.Spec.Repo.Commit,
		CommitShort:       ShortCommit(run.Spec.Repo.Commit),
		Model:             run.Spec.Model,
		Age:               FormatAge(run.CreationTimestamp),
		ArtifactsPrefix:   run.Status.Artifacts,
		Message:           run.Status.Message,
		TotalCost:         totalCostFormatted,
		TokensSummary:     totalTokensFormatted,
		LatencySummary:    latencySummaryFormatted,
		EvalsSummary:      evalsSummary,
		EvalsCompleted:    evalsCompleted,
		EvalsFailed:       evalsFailed,
		EvalsTotal:        evalsTotal,
		TotalSamples:      totalSamples,
		ErrorEvals:        errorEvals,
		TotalErrorSamples: totalErrorSamples,
		SampleRange:       detailSampleRange,
		MeanSuccessRate:   meanSuccessRate,
		SuccessRateRange:  successRateRange,
		CompactRates:      compactRates,
		SuiteEstimate:     suiteEstimate,
		Evals:             evalRows,

		MarkdownLink:          runLink(ref, run.Name+".md", linkNS, ns),
		JSONLink:              detailJSONLink(ref, "runs", run.Name, linkNS, ns),
		Branch:                strings.TrimSpace(run.Labels[consumer.LabelBranch]),
		Prebuilds:             run.Status.Prebuilds,
		CostUSD:               costUSD,
		Tokens:                totalTokens,
		MeanSuccessRateValue:  meanSuccessRateValue,
		SuccessRateRangeValue: successRateRangeValue,

		ManifestPath:        manifestPath,
		ManifestLink:        manifestLink,
		RawManifestLink:     rawManifestLink,
		ManifestUnavailable: manifestUnavailable,
	}
	if !manifestLoaded {
		s.backfillRunEvalSets(ctx, run, ns, view.Evals)
	}
	distribution := applyRunEvalSetFilter(&view, selectedEvalSet)
	return view, distribution
}

func (s *Server) populateRunEvalTrends(ctx context.Context, run *v1alpha1.Run, namespace string, repoRef RepoRef, view *RunDetailView) {
	if len(run.Status.Evals) == 0 || len(view.Evals) == 0 {
		return
	}
	var runList v1alpha1.RunList
	if err := s.readerFor(namespace).List(ctx, &runList, client.InNamespace(namespace)); err != nil {
		scoped.Log(ctx).Error(err, "failed to list runs for eval trends", "namespace", namespace)
		return
	}
	priorEvalResults := previousEvalResults(run, runList.Items, repoRef)
	ratesByID := make(map[string]float64, len(run.Status.Evals))
	for _, eval := range run.Status.Evals {
		if rate := evalRate(eval); rate != nil {
			ratesByID[eval.ID] = *rate
		}
	}
	for index := range view.Evals {
		rate, hasRate := ratesByID[view.Evals[index].ID]
		if previous, ok := priorEvalResults[view.Evals[index].ID]; hasRate && ok {
			view.Evals[index].TrendText, view.Evals[index].TrendClass, view.Evals[index].TrendTitle = evalTrend(rate, previous)
		}
	}
}

func (s *Server) renderRunDetail(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, ns string, ref RepoRef) {
	ctx := r.Context()
	selectedEvalSet := parseEvalSetFilter(r)
	view, distribution := s.buildRunDetailView(ctx, run, ns, ref, selectedEvalSet)
	view.ArtifactFooter = FormatArtifactFooter(s.ArtifactSink())
	view.Version = s.cfg.Version
	view.Metric = parseMetricFilter(r)
	view.EvalSetFilters = buildEvalSetFilterChips(runLink(ref, run.Name, view.LinkNamespace, ns), view.Metric, distribution, selectedEvalSet)
	s.populateRunEvalTrends(ctx, run, ns, ref, &view)

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplRunDetail.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) handleComparisonsList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	offset, limit, err := parsePagination(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid pagination params", "invalid pagination query params", err)
		return
	}
	kind := ParseComparisonKind(r.URL.Query().Get("kind"))

	var compList v1alpha1.ComparisonList
	if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list comparisons", fmt.Sprintf("failed to list comparisons in namespace %s", ns), err)
		return
	}

	var runs map[string]*v1alpha1.Run
	if len(compList.Items) > 0 {
		runs = s.runsByName(ctx, ns)
	}

	// Rows are labeled candidate groups and unlabeled Comparisons, newest first.
	rows, totalCount := comparisonListRows(compList.Items, kind, runs)

	totalRows := len(rows)
	start := offset
	if start > totalRows {
		start = totalRows
	}
	end := start + limit
	if end > totalRows {
		end = totalRows
	}

	var items []ComparisonListItem
	var groups []ComparisonGroupRow
	for _, row := range rows[start:end] {
		if row.isGroup() {
			groups = append(groups, row.groupRow(runs))
		} else {
			items = append(items, row.listItem(runs))
		}
	}

	hasMore := end < totalRows
	hasPrev := start > 0

	var nextLink, prevLink string
	if hasMore {
		nextLink = buildPageURL("/comparisons", r.URL.Query(), end, limit)
	}
	if hasPrev {
		prevOffset := start - limit
		if prevOffset < 0 {
			prevOffset = 0
		}
		prevLink = buildPageURL("/comparisons", r.URL.Query(), prevOffset, limit)
	}

	showingRange := ""
	if totalRows > 0 {
		showingRange = fmt.Sprintf("Showing %d–%d of %d", start+1, end, totalRows)
	}

	query := r.URL.Query()
	view := ComparisonsListView{
		ActiveTab:          NavTabComparisons,
		LinkNamespace:      s.linkNamespace(ns),
		Namespace:          ns,
		Comparisons:        items,
		TotalCount:         totalCount,
		Offset:             start,
		Limit:              limit,
		HasMore:            hasMore,
		NextLink:           nextLink,
		HasPrev:            hasPrev,
		PrevLink:           prevLink,
		ShowingRange:       showingRange,
		Kind:               kind,
		KindLabelKey:       kindLabelKey(kind),
		ShowKindFilter:     kind != ComparisonKindAll || hasLabeledComparison(compList.Items),
		KindAllLink:        comparisonsKindLink(query, ComparisonKindAll),
		KindBaselineLink:   comparisonsKindLink(query, ComparisonKindBaseline),
		KindPreviousLink:   comparisonsKindLink(query, ComparisonKindPrevious),
		Groups:             groups,
		ShowGroups:         len(groups) > 0 || kind != ComparisonKindAll,
		ShowBaselineColumn: kind != ComparisonKindPrevious,
		ShowPreviousColumn: kind != ComparisonKindBaseline,
		// The flat table also carries the empty state when a page has no rows at all.
		ShowFlat: kind == ComparisonKindAll && (len(items) > 0 || len(groups) == 0),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplComparisonsList.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) handleRepoComparisonsList(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	linkNS := s.linkNamespace(ns)
	offset, limit, err := parsePagination(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid pagination params", "invalid pagination query params", err)
		return
	}
	kind := ParseComparisonKind(r.URL.Query().Get("kind"))

	ctx := r.Context()
	reader := s.readerFor(ns)
	var compList v1alpha1.ComparisonList
	if err := reader.List(ctx, &compList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list comparisons", fmt.Sprintf("failed to list comparisons in namespace %s", ns), err)
		return
	}

	var filteredComps []v1alpha1.Comparison
	for i := range compList.Items {
		comp := compList.Items[i]
		if compRef, ok := comparisonRepoRef(ctx, &comp, reader); ok && compRef.Equal(ref) {
			filteredComps = append(filteredComps, comp)
		}
	}

	var runs map[string]*v1alpha1.Run
	if len(filteredComps) > 0 {
		runs = s.runsByName(ctx, ns)
	}

	rows, totalCount := comparisonListRows(filteredComps, kind, runs)

	totalRows := len(rows)
	start := offset
	if start > totalRows {
		start = totalRows
	}
	end := start + limit
	if end > totalRows {
		end = totalRows
	}

	var items []ComparisonListItem
	var groups []ComparisonGroupRow
	for _, row := range rows[start:end] {
		if row.isGroup() {
			group := row.groupRow(runs)
			group.CandidateLink = repoLink(ref, "/runs/"+row.candidate, linkNS)
			if group.VsBaseline != nil {
				group.VsBaseline.Link = repoLink(ref, "/comparisons/"+group.VsBaseline.Name, linkNS)
				if group.VsBaseline.BaselineRun != "" {
					group.VsBaseline.BaselineLink = repoLink(ref, "/runs/"+group.VsBaseline.BaselineRun, linkNS)
				}
				for oi := range group.VsBaseline.Older {
					group.VsBaseline.Older[oi].Link = repoLink(ref, "/comparisons/"+group.VsBaseline.Older[oi].Name, linkNS)
				}
			}
			if group.VsPrevious != nil {
				group.VsPrevious.Link = repoLink(ref, "/comparisons/"+group.VsPrevious.Name, linkNS)
				if group.VsPrevious.BaselineRun != "" {
					group.VsPrevious.BaselineLink = repoLink(ref, "/runs/"+group.VsPrevious.BaselineRun, linkNS)
				}
				for oi := range group.VsPrevious.Older {
					group.VsPrevious.Older[oi].Link = repoLink(ref, "/comparisons/"+group.VsPrevious.Older[oi].Name, linkNS)
				}
			}
			groups = append(groups, group)
		} else {
			item := row.listItem(runs)
			item.Link = repoLink(ref, "/comparisons/"+item.Name, linkNS)
			items = append(items, item)
		}
	}

	hasMore := end < totalRows
	hasPrev := start > 0

	basePath := ref.Path() + "/comparisons"
	var nextLink, prevLink string
	if hasMore {
		nextLink = buildPageURL(basePath, r.URL.Query(), end, limit)
	}
	if hasPrev {
		prevOffset := start - limit
		if prevOffset < 0 {
			prevOffset = 0
		}
		prevLink = buildPageURL(basePath, r.URL.Query(), prevOffset, limit)
	}

	showingRange := ""
	if totalRows > 0 {
		showingRange = fmt.Sprintf("Showing %d–%d of %d", start+1, end, totalRows)
	}

	query := r.URL.Query()
	view := ComparisonsListView{
		ActiveTab:          NavTabComparisons,
		Repo:               ref,
		Namespace:          ns,
		LinkNamespace:      linkNS,
		Comparisons:        items,
		TotalCount:         totalCount,
		Offset:             start,
		Limit:              limit,
		HasMore:            hasMore,
		NextLink:           nextLink,
		HasPrev:            hasPrev,
		PrevLink:           prevLink,
		ShowingRange:       showingRange,
		Kind:               kind,
		KindLabelKey:       kindLabelKey(kind),
		ShowKindFilter:     kind != ComparisonKindAll || hasLabeledComparison(filteredComps),
		KindAllLink:        comparisonsKindLinkForRepo(ref, linkNS, query, ComparisonKindAll),
		KindBaselineLink:   comparisonsKindLinkForRepo(ref, linkNS, query, ComparisonKindBaseline),
		KindPreviousLink:   comparisonsKindLinkForRepo(ref, linkNS, query, ComparisonKindPrevious),
		Groups:             groups,
		ShowGroups:         len(groups) > 0 || kind != ComparisonKindAll,
		ShowBaselineColumn: kind != ComparisonKindPrevious,
		ShowPreviousColumn: kind != ComparisonKindBaseline,
		ShowFlat:           kind == ComparisonKindAll && (len(items) > 0 || len(groups) == 0),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplComparisonsList.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func comparisonsKindLinkForRepo(ref RepoRef, linkNS string, query url.Values, kind ComparisonKind) string {
	q := make(url.Values)
	for k, v := range query {
		q[k] = v
	}
	q.Del("offset")
	if kind == ComparisonKindAll {
		q.Del("kind")
	} else {
		q.Set("kind", string(kind))
	}
	base := repoLink(ref, "/comparisons", linkNS)
	encoded := q.Encode()
	if encoded == "" {
		return base
	}
	sep := "?"
	if strings.Contains(base, "?") {
		sep = "&"
	}
	return base + sep + encoded
}

// runsByName lists the Runs in ns once per request so that each Comparison row can resolve
// its baseline and candidate Runs. A failed list is logged and returns nil: rows then show
// missing run deltas, and candidate groups are ordered by Comparison creation time.
func (s *Server) runsByName(ctx context.Context, ns string) map[string]*v1alpha1.Run {
	var runList v1alpha1.RunList
	if err := s.readerFor(ns).List(ctx, &runList, client.InNamespace(ns)); err != nil {
		scoped.Log(ctx).Error(err, "failed to list runs for the comparisons page", "namespace", ns)
		return nil
	}
	runs := make(map[string]*v1alpha1.Run, len(runList.Items))
	for i := range runList.Items {
		runs[runList.Items[i].Name] = &runList.Items[i]
	}
	return runs
}

func parseComparisonDetailName(rawName string) (name string, wantJSON, wantMarkdown bool) {
	if trimmed, ok := strings.CutSuffix(rawName, ".json"); ok {
		return trimmed, true, false
	}
	if trimmed, ok := strings.CutSuffix(rawName, ".md"); ok {
		return trimmed, false, true
	}
	return rawName, false, false
}

func (s *Server) handleComparisonDetail(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns := r.PathValue("namespace")
	rawName := r.PathValue("name")
	name, wantJSON, wantMarkdown := parseComparisonDetailName(rawName)
	if !isValidNamespace(ns) || !isValidResourceName(name) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid route params: namespace=%q name=%q", ns, rawName), nil)
		return
	}

	var comp v1alpha1.Comparison
	if err := s.readerFor(ns).Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &comp); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "comparison not found", "", nil)
			return
		}
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to comparison denied", fmt.Sprintf("access to comparison %s/%s denied", ns, name), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to get comparison", fmt.Sprintf("failed to get comparison %s/%s", ns, name), err)
		return
	}

	if ref, ok := comparisonRepoRef(ctx, &comp, s.readerFor(ns)); ok && !ref.IsZero() {
		target := s.redirectURLWithQuery(ref.Path()+"/comparisons/"+rawName, r, ns)
		http.Redirect(w, r, target, http.StatusPermanentRedirect)
		return
	}

	selectedEvalSet := parseEvalSetFilter(r)
	switch {
	case wantJSON:
		view, _, _, _ := s.buildComparisonDetailView(ctx, &comp, ns, RepoRef{}, selectedEvalSet)
		writeDetailJSON(w, r, view)
	case wantMarkdown:
		linkNamespace := s.linkNamespace(ns)
		legacyNamespace := cmp.Or(comp.Namespace, ns)
		htmlURL := withQueryParam(comparisonDetailURL(RepoRef{}, comp.Name, "", linkNamespace, legacyNamespace), "evalSet", selectedEvalSet)
		jsonURL := withQueryParam(comparisonDetailURL(RepoRef{}, comp.Name, ".json", linkNamespace, legacyNamespace), "evalSet", selectedEvalSet)
		s.renderComparisonDetailMarkdown(w, r, &comp, ns, RepoRef{}, htmlURL, jsonURL)
	default:
		s.renderComparisonDetail(w, r, &comp, ns, RepoRef{}, nil)
	}
}

func (s *Server) handleRepoComparisonDetail(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	rawName := r.PathValue("name")
	name, wantJSON, wantMarkdown := parseComparisonDetailName(rawName)
	if !isValidResourceName(name) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid comparison name: %q", rawName), nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	ctx := r.Context()
	var comp v1alpha1.Comparison
	if err := s.readerFor(ns).Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &comp); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "comparison not found", "", nil)
			return
		}
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to comparison denied", fmt.Sprintf("access to comparison %s/%s denied", ns, name), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to get comparison", fmt.Sprintf("failed to get comparison %s/%s", ns, name), err)
		return
	}

	compRef, ok := comparisonRepoRef(ctx, &comp, s.readerFor(ns))
	if !ok || !compRef.Equal(ref) {
		httpError(w, http.StatusNotFound, "comparison not found", fmt.Sprintf("comparison %s/%s does not belong to repo %s", ns, name, ref), nil)
		return
	}

	selectedEvalSet := parseEvalSetFilter(r)
	switch {
	case wantJSON:
		view, _, _, _ := s.buildComparisonDetailView(ctx, &comp, ns, ref, selectedEvalSet)
		writeDetailJSON(w, r, view)
	case wantMarkdown:
		linkNamespace := s.linkNamespace(ns)
		legacyNamespace := cmp.Or(comp.Namespace, ns)
		htmlURL := withQueryParam(comparisonDetailURL(ref, comp.Name, "", linkNamespace, legacyNamespace), "evalSet", selectedEvalSet)
		jsonURL := withQueryParam(comparisonDetailURL(ref, comp.Name, ".json", linkNamespace, legacyNamespace), "evalSet", selectedEvalSet)
		s.renderComparisonDetailMarkdown(w, r, &comp, ns, ref, htmlURL, jsonURL)
	default:
		s.renderComparisonDetail(w, r, &comp, ns, ref, nil)
	}
}

func (s *Server) buildComparisonDetailView(ctx context.Context, comparison *v1alpha1.Comparison, namespace string, repoRef RepoRef, selectedEvalSet string) (ComparisonDetailView, *v1alpha1.Run, *v1alpha1.Run, evalSetDistribution) {
	linkNamespace := s.linkNamespace(namespace)
	// Fetch baseline and candidate Run resources to discover commits and sample counts
	var baselineRun, candidateRun *v1alpha1.Run
	if baseRunName := comparison.EffectiveBaselineRun(); baseRunName != "" {
		var run v1alpha1.Run
		if err := s.readerFor(namespace).Get(ctx, types.NamespacedName{Namespace: namespace, Name: baseRunName}, &run); err != nil {
			if !apierrors.IsNotFound(err) {
				scoped.Log(ctx).Error(err, "failed to get baseline run", "namespace", namespace, "run", baseRunName)
			}
		} else {
			baselineRun = &run
		}
	}

	if comparison.Spec.Candidate.Run != "" {
		var run v1alpha1.Run
		if err := s.readerFor(namespace).Get(ctx, types.NamespacedName{Namespace: namespace, Name: comparison.Spec.Candidate.Run}, &run); err != nil {
			if !apierrors.IsNotFound(err) {
				scoped.Log(ctx).Error(err, "failed to get candidate run", "namespace", namespace, "run", comparison.Spec.Candidate.Run)
			}
		} else {
			candidateRun = &run
		}
	}

	view := NewComparisonDetailView(comparison, baselineRun, candidateRun, repoRef, linkNamespace)
	manifestEvalSets := s.populateComparisonManifestNewEvals(ctx, comparison, baselineRun, candidateRun, namespace, &view)
	distribution := applyComparisonEvalSetFilter(&view, comparison, baselineRun, candidateRun, manifestEvalSets, selectedEvalSet)
	return view, baselineRun, candidateRun, distribution
}

func (s *Server) renderComparisonDetail(w http.ResponseWriter, r *http.Request, comp *v1alpha1.Comparison, ns string, ref RepoRef, pullContext *PullComparisonContext) {
	ctx := r.Context()
	selectedEvalSet := parseEvalSetFilter(r)
	view, _, _, distribution := s.buildComparisonDetailView(ctx, comp, ns, ref, selectedEvalSet)
	view.Version = s.cfg.Version
	view.Metric = parseMetricFilter(r)
	filterBaseLink := comparisonDetailURL(ref, comp.Name, "", view.LinkNamespace, cmp.Or(comp.Namespace, ns))
	if pullContext != nil {
		view.ActiveTab = NavTabPulls
		view.PullContext = pullContext
		view.MarkdownLink = pullContext.MarkdownLink
		view.JSONLink = pullContext.JSONLink
		filterBaseLink = pullComparisonURL(ref, pullContext.Number, "", pullContext.SelectedQuery, view.LinkNamespace)
	}
	view.EvalSetFilters = buildEvalSetFilterChips(filterBaseLink, view.Metric, distribution, selectedEvalSet)
	s.populateComparisonHistories(ctx, comp, &view)

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplComparisonDetail.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) renderComparisonDetailMarkdown(w http.ResponseWriter, r *http.Request, comparison *v1alpha1.Comparison, namespace string, repoRef RepoRef, htmlURL, jsonURL string) {
	ctx := r.Context()
	view, baselineRun, candidateRun, _ := s.buildComparisonDetailView(ctx, comparison, namespace, repoRef, parseEvalSetFilter(r))
	markdown := RenderComparisonMarkdown(view, ComparisonMarkdownOptions{
		Comparison:   comparison,
		BaselineRun:  baselineRun,
		CandidateRun: candidateRun,
		HTMLURL:      htmlURL,
		JSONURL:      jsonURL,
	})

	w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if _, err := io.WriteString(w, markdown); err != nil {
		scoped.Log(ctx).Error(err, "failed to write comparison markdown", "namespace", namespace, "comparison", comparison.Name)
	}
}

type prGroup struct {
	repoRef     RepoRef
	repository  string
	repoHash    string
	number      int
	comparisons []v1alpha1.Comparison
}

func groupPullRequests(comps []v1alpha1.Comparison, filter *RepoRef) []prGroup {
	groupsMap := make(map[string]*prGroup)
	var groupKeys []string

	for _, comp := range comps {
		if comp.Spec.PullRequest == nil || comp.Spec.PullRequest.Repository == "" || comp.Spec.PullRequest.Number <= 0 {
			continue
		}
		repo := comp.Spec.PullRequest.Repository
		prNum := comp.Spec.PullRequest.Number

		compRef, ok := pullRequestRepoRef(repo)

		if filter != nil {
			if !ok || !compRef.Equal(*filter) {
				continue
			}
		}

		key := fmt.Sprintf("%s#%d", strings.ToLower(strings.TrimSpace(repo)), prNum)
		grp, exists := groupsMap[key]
		if !exists {
			grp = &prGroup{
				repoRef:    compRef,
				repository: repo,
				repoHash:   consumer.RepoHash(repo),
				number:     prNum,
			}
			groupsMap[key] = grp
			groupKeys = append(groupKeys, key)
		}
		grp.comparisons = append(grp.comparisons, comp)
	}

	groups := make([]prGroup, 0, len(groupKeys))
	for _, key := range groupKeys {
		grp := groupsMap[key]
		sort.Slice(grp.comparisons, func(i, j int) bool {
			if !grp.comparisons[i].CreationTimestamp.Equal(&grp.comparisons[j].CreationTimestamp) {
				return grp.comparisons[i].CreationTimestamp.After(grp.comparisons[j].CreationTimestamp.Time)
			}
			return grp.comparisons[i].Name < grp.comparisons[j].Name
		})
		groups = append(groups, *grp)
	}

	sort.Slice(groups, func(i, j int) bool {
		latestI := groups[i].comparisons[0]
		latestJ := groups[j].comparisons[0]
		if !latestI.CreationTimestamp.Equal(&latestJ.CreationTimestamp) {
			return latestI.CreationTimestamp.After(latestJ.CreationTimestamp.Time)
		}
		if groups[i].repository != groups[j].repository {
			return groups[i].repository < groups[j].repository
		}
		return groups[i].number < groups[j].number
	})

	return groups
}

const (
	PRStateAll    = "all"
	PRStateOpen   = "open"
	PRStateClosed = "closed"
)

func parsePRStateQuery(raw string) string {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case PRStateOpen:
		return PRStateOpen
	case PRStateClosed:
		return PRStateClosed
	default:
		return PRStateAll
	}
}

// pullRequestState returns the display state ("Open", "Merged", "Closed")
// and the chip class ("open", "merged", "closed") for a comparison.
// Comparisons without the pr-state label count as open.
func pullRequestState(comp *v1alpha1.Comparison) (string, string) {
	if comp == nil {
		return "Open", "open"
	}
	st := strings.ToLower(strings.TrimSpace(comp.Labels[consumer.LabelPRState]))
	switch st {
	case consumer.StateMerged:
		return "Merged", "merged"
	case consumer.StateClosed:
		return "Closed", "closed"
	default:
		return "Open", "open"
	}
}

// filterPullRequestGroups counts open and closed PRs across all groups before filtering,
// and filters groups by the requested state.
// "closed" includes both closed and merged; invalid values or "all" keep all groups.
func filterPullRequestGroups(groups []prGroup, state string) (filtered []prGroup, openCount int, closedCount int) {
	for _, grp := range groups {
		var latest *v1alpha1.Comparison
		if len(grp.comparisons) > 0 {
			latest = &grp.comparisons[0]
		}
		st, _ := pullRequestState(latest)
		isOpen := st == "Open"
		isClosed := st == "Closed" || st == "Merged"

		if isOpen {
			openCount++
		}
		if isClosed {
			closedCount++
		}

		switch state {
		case PRStateOpen:
			if isOpen {
				filtered = append(filtered, grp)
			}
		case PRStateClosed:
			if isClosed {
				filtered = append(filtered, grp)
			}
		default:
			filtered = append(filtered, grp)
		}
	}
	return filtered, openCount, closedCount
}

func pullsStateLink(basePath string, query url.Values, state string) string {
	q := make(url.Values)
	for k, v := range query {
		q[k] = v
	}
	q.Del("offset")
	q.Set("state", state)
	encoded := q.Encode()
	if encoded == "" {
		return basePath
	}
	return basePath + "?" + encoded
}

func (s *Server) handlePullsList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	repoQuery := r.URL.Query().Get("repo")
	if repoQuery == "" {
		repoQuery = r.URL.Query().Get("repohash")
	}
	numberQuery := r.URL.Query().Get("number")
	if repoQuery != "" && numberQuery != "" {
		num, err := strconv.Atoi(numberQuery)
		if err != nil || num <= 0 {
			httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid pr number in query: %q", numberQuery), nil)
			return
		}
		var refPtr *RepoRef
		if ref, ok := pullRequestRepoRef(repoQuery); ok {
			refPtr = &ref
		}
		s.renderPullHistory(w, r, ns, refPtr, repoQuery, num)
		return
	}

	offset, limit, err := parsePagination(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid pagination params", "invalid pagination query params", err)
		return
	}

	var compList v1alpha1.ComparisonList
	if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list comparisons", fmt.Sprintf("failed to list comparisons in namespace %s", ns), err)
		return
	}

	groups := groupPullRequests(compList.Items, nil)

	stateQuery := r.URL.Query().Get("state")
	state := parsePRStateQuery(stateQuery)
	filteredGroups, openCount, closedCount := filterPullRequestGroups(groups, state)

	totalCount := len(filteredGroups)
	start := offset
	if start > totalCount {
		start = totalCount
	}
	end := start + limit
	if end > totalCount {
		end = totalCount
	}

	linkNS := s.linkNamespace(ns)
	pageGroups := filteredGroups[start:end]
	items := make([]PullRequestListItem, 0, len(pageGroups))
	for _, grp := range pageGroups {
		latest := grp.comparisons[0]
		st, chip := pullRequestState(&latest)
		pImp := "—"
		if latest.Status.PImprovement != nil {
			pImp = fmt.Sprintf("%.2f", *latest.Status.PImprovement)
		}

		headSHA := ""
		baseSHA := ""
		if latest.Spec.PullRequest != nil {
			headSHA = latest.Spec.PullRequest.HeadSHA
			baseSHA = latest.Spec.PullRequest.BaseSHA
		}

		historyLink := repoLink(grp.repoRef, fmt.Sprintf("/pulls/%d", grp.number), linkNS)
		comparisonLink := repoLink(grp.repoRef, "/comparisons/"+latest.Name, linkNS)
		repoLnk := repoLink(grp.repoRef, "/pulls", linkNS)
		if grp.repoRef.Host == "" {
			historyLink = fmt.Sprintf("/pulls/%s/%d", grp.repoHash, grp.number)
			comparisonLink = fmt.Sprintf("/comparisons/%s/%s", latest.Namespace, latest.Name)
			repoLnk = "/pulls"
			if linkNS != "" {
				historyLink += "?namespace=" + url.QueryEscape(linkNS)
				comparisonLink += "?namespace=" + url.QueryEscape(linkNS)
				repoLnk += "?namespace=" + url.QueryEscape(linkNS)
			}
		}

		items = append(items, PullRequestListItem{
			Repository:     grp.repository,
			RepoHash:       grp.repoHash,
			Number:         grp.number,
			State:          st,
			StateChip:      chip,
			GitHubURL:      BuildGitHubPRURL(grp.repository, grp.number),
			HeadSHA:        headSHA,
			HeadSHAShort:   ShortCommit(headSHA),
			BaseSHA:        baseSHA,
			BaseSHAShort:   ShortCommit(baseSHA),
			Verdict:        latest.Status.Verdict,
			VerdictChip:    verdictChipClass(latest.Status.Verdict),
			PImprovement:   pImp,
			SamplesRun:     ComparisonSamplesRun(&latest),
			Batches:        len(latest.Status.Batches),
			CompletionTime: FormatCompletionTime(latest.Status.CompletionTime),
			Age:            FormatAge(latest.CreationTimestamp),
			ComparisonName: latest.Name,
			ComparisonLink: comparisonLink,
			HistoryLink:    historyLink,
			RepoLink:       repoLnk,
			Namespace:      latest.Namespace,
		})
	}

	hasMore := end < totalCount
	hasPrev := start > 0

	var nextLink, prevLink string
	basePath := "/pulls"
	if hasMore {
		nextLink = buildPageURL(basePath, r.URL.Query(), end, limit)
	}
	if hasPrev {
		prevOffset := start - limit
		if prevOffset < 0 {
			prevOffset = 0
		}
		prevLink = buildPageURL(basePath, r.URL.Query(), prevOffset, limit)
	}

	showingRange := ""
	if totalCount > 0 {
		showingRange = fmt.Sprintf("Showing %d–%d of %d", start+1, end, totalCount)
	}

	view := PullRequestsListView{
		ActiveTab:     NavTabPulls,
		Namespace:     ns,
		LinkNamespace: linkNS,
		Pulls:         items,
		TotalCount:    totalCount,
		Offset:        start,
		Limit:         limit,
		HasMore:       hasMore,
		NextLink:      nextLink,
		HasPrev:       hasPrev,
		PrevLink:      prevLink,
		ShowingRange:  showingRange,
		State:         state,
		OpenCount:     openCount,
		ClosedCount:   closedCount,
		OpenLink:      pullsStateLink(basePath, r.URL.Query(), PRStateOpen),
		ClosedLink:    pullsStateLink(basePath, r.URL.Query(), PRStateClosed),
		AllLink:       pullsStateLink(basePath, r.URL.Query(), PRStateAll),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplPullsList.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) handleRepoPullsList(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	offset, limit, err := parsePagination(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid pagination params", "invalid pagination query params", err)
		return
	}
	ctx := r.Context()
	var compList v1alpha1.ComparisonList
	if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list comparisons", fmt.Sprintf("failed to list comparisons in namespace %s", ns), err)
		return
	}

	groups := groupPullRequests(compList.Items, &ref)

	stateQuery := r.URL.Query().Get("state")
	state := parsePRStateQuery(stateQuery)
	filteredGroups, openCount, closedCount := filterPullRequestGroups(groups, state)

	totalCount := len(filteredGroups)
	start := offset
	if start > totalCount {
		start = totalCount
	}
	end := start + limit
	if end > totalCount {
		end = totalCount
	}

	linkNS := s.linkNamespace(ns)
	pageGroups := filteredGroups[start:end]
	items := make([]PullRequestListItem, 0, len(pageGroups))
	for _, grp := range pageGroups {
		latest := grp.comparisons[0]
		st, chip := pullRequestState(&latest)
		pImp := "—"
		if latest.Status.PImprovement != nil {
			pImp = fmt.Sprintf("%.2f", *latest.Status.PImprovement)
		}

		headSHA := ""
		baseSHA := ""
		if latest.Spec.PullRequest != nil {
			headSHA = latest.Spec.PullRequest.HeadSHA
			baseSHA = latest.Spec.PullRequest.BaseSHA
		}

		items = append(items, PullRequestListItem{
			Repository:     ref.Owner + "/" + ref.Name,
			RepoHash:       consumer.RepoHash(ref.Owner + "/" + ref.Name),
			Number:         grp.number,
			State:          st,
			StateChip:      chip,
			GitHubURL:      BuildGitHubPRURL(ref.Owner+"/"+ref.Name, grp.number),
			HeadSHA:        headSHA,
			HeadSHAShort:   ShortCommit(headSHA),
			BaseSHA:        baseSHA,
			BaseSHAShort:   ShortCommit(baseSHA),
			Verdict:        latest.Status.Verdict,
			VerdictChip:    verdictChipClass(latest.Status.Verdict),
			PImprovement:   pImp,
			SamplesRun:     ComparisonSamplesRun(&latest),
			Batches:        len(latest.Status.Batches),
			CompletionTime: FormatCompletionTime(latest.Status.CompletionTime),
			Age:            FormatAge(latest.CreationTimestamp),
			ComparisonName: latest.Name,
			ComparisonLink: repoLink(ref, "/comparisons/"+latest.Name, linkNS),
			HistoryLink:    repoLink(ref, fmt.Sprintf("/pulls/%d", grp.number), linkNS),
			RepoLink:       repoLink(ref, "/pulls", linkNS),
			Namespace:      latest.Namespace,
		})
	}

	hasMore := end < totalCount
	hasPrev := start > 0

	var nextLink, prevLink string
	basePath := ref.Path() + "/pulls"
	if hasMore {
		nextLink = buildPageURL(basePath, r.URL.Query(), end, limit)
	}
	if hasPrev {
		prevOffset := start - limit
		if prevOffset < 0 {
			prevOffset = 0
		}
		prevLink = buildPageURL(basePath, r.URL.Query(), prevOffset, limit)
	}

	showingRange := ""
	if totalCount > 0 {
		showingRange = fmt.Sprintf("Showing %d–%d of %d", start+1, end, totalCount)
	}

	view := PullRequestsListView{
		ActiveTab:     NavTabPulls,
		Repo:          ref,
		Namespace:     ns,
		LinkNamespace: linkNS,
		Pulls:         items,
		TotalCount:    totalCount,
		Offset:        start,
		Limit:         limit,
		HasMore:       hasMore,
		NextLink:      nextLink,
		HasPrev:       hasPrev,
		PrevLink:      prevLink,
		ShowingRange:  showingRange,
		State:         state,
		OpenCount:     openCount,
		ClosedCount:   closedCount,
		OpenLink:      pullsStateLink(basePath, r.URL.Query(), PRStateOpen),
		ClosedLink:    pullsStateLink(basePath, r.URL.Query(), PRStateClosed),
		AllLink:       pullsStateLink(basePath, r.URL.Query(), PRStateAll),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplPullsList.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func (s *Server) handlePullDetail(w http.ResponseWriter, r *http.Request) {
	repohash := r.PathValue("repohash")
	numberStr := r.PathValue("number")
	if !isValidRepoHash(repohash) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid repo hash: %q", repohash), nil)
		return
	}
	num, err := strconv.Atoi(numberStr)
	if err != nil || num <= 0 {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid pr number: %q", numberStr), nil)
		return
	}

	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	ctx := r.Context()
	var compList v1alpha1.ComparisonList
	if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to list comparisons", fmt.Sprintf("failed to list comparisons in namespace %s", ns), err)
		return
	}
	linkNS := s.linkNamespace(ns)
	for _, comp := range compList.Items {
		if comp.Spec.PullRequest == nil || comp.Spec.PullRequest.Number != num {
			continue
		}
		repo := comp.Spec.PullRequest.Repository
		hash := consumer.RepoHash(repo)
		if strings.EqualFold(hash, repohash) || strings.EqualFold(repo, repohash) {
			if ref, ok := pullRequestRepoRef(repo); ok {
				target := repoLink(ref, fmt.Sprintf("/pulls/%d", num), linkNS)
				http.Redirect(w, r, target, http.StatusFound)
				return
			}
		}
	}

	s.renderPullHistory(w, r, ns, nil, repohash, num)
}

const maxPullSwitcherItems = 6

type repoPullRoute struct {
	repoRef   RepoRef
	number    int
	suffix    string
	namespace string
}

// parseRepoPullRoute validates repo-scoped PR path parameters and optional .json/.md
// suffixes in one place so pull detail, alias, and eval handlers share identical 400/404 behavior.
func (s *Server) parseRepoPullRoute(w http.ResponseWriter, r *http.Request, allowSuffix bool) (repoPullRoute, bool) {
	repoRef, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return repoPullRoute{}, false
	}
	rawNumber := r.PathValue("number")
	numberStr, suffix := rawNumber, ""
	if allowSuffix {
		var wantJSON, wantMarkdown bool
		numberStr, wantJSON, wantMarkdown = parseComparisonDetailName(rawNumber)
		if wantJSON {
			suffix = ".json"
		} else if wantMarkdown {
			suffix = ".md"
		}
	}
	number, err := strconv.Atoi(numberStr)
	if err != nil || number <= 0 {
		httpError(w, http.StatusNotFound, "not found", fmt.Sprintf("invalid pr number: %q", rawNumber), nil)
		return repoPullRoute{}, false
	}
	namespace, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return repoPullRoute{}, false
	}
	return repoPullRoute{repoRef: repoRef, number: number, suffix: suffix, namespace: namespace}, true
}

func pullComparisonURL(repoRef RepoRef, number int, suffix, selectedComparison, linkNamespace string) string {
	path := fmt.Sprintf("/pulls/%d%s", number, suffix)
	if selectedComparison != "" {
		path += "?comparison=" + url.QueryEscape(selectedComparison)
	}
	return repoLink(repoRef, path, linkNamespace)
}

// selectPullComparison returns the requested PR comparison or the newest match when omitted.
func selectPullComparison(matched []v1alpha1.Comparison, requestedName string) *v1alpha1.Comparison {
	if len(matched) == 0 {
		return nil
	}
	if requestedName == "" {
		return &matched[0]
	}
	for i := range matched {
		if matched[i].Name == requestedName {
			return &matched[i]
		}
	}
	return nil
}

// buildPullComparisonContext builds the compact PR switcher banner capped at maxPullSwitcherItems
// while keeping the active comparison visible and showing models only when comparisons differ.
func (s *Server) buildPullComparisonContext(ctx context.Context, namespace string, repoRef RepoRef, repoDisplay string, number int, matched []v1alpha1.Comparison, selected *v1alpha1.Comparison, requestedComparison, selectedEvalSet string) *PullComparisonContext {
	linkNamespace := s.linkNamespace(namespace)
	var options []PullComparisonOption
	if len(matched) > 1 {
		visible := matched[:min(len(matched), maxPullSwitcherItems)]
		if !slices.ContainsFunc(visible, func(comparison v1alpha1.Comparison) bool { return comparison.Name == selected.Name }) {
			visible = append(slices.Clone(visible), *selected)
		}
		models := make(map[string]struct{})
		for index, comparison := range visible {
			optionQuery, model := "", ""
			if index > 0 {
				optionQuery = comparison.Name
			}
			if comparison.Spec.Candidate.Run != "" {
				var candidateRun v1alpha1.Run
				if err := s.readerFor(namespace).Get(ctx, types.NamespacedName{Namespace: namespace, Name: comparison.Spec.Candidate.Run}, &candidateRun); err == nil {
					if model = strings.TrimSpace(candidateRun.Spec.Model); model != "" {
						models[model] = struct{}{}
					}
				} else if !apierrors.IsNotFound(err) {
					scoped.Log(ctx).Error(err, "failed to get candidate run for PR switcher", "namespace", namespace, "run", comparison.Spec.Candidate.Run)
				}
			}
			options = append(options, PullComparisonOption{
				Name:    comparison.Name,
				Model:   model,
				Verdict: comparison.Status.Verdict,
				Link:    withQueryParam(pullComparisonURL(repoRef, number, "", optionQuery, linkNamespace), "evalSet", selectedEvalSet),
				Active:  comparison.Name == selected.Name,
			})
		}
		if len(models) <= 1 {
			for i := range options {
				options[i].Model = ""
			}
		}
	}
	return &PullComparisonContext{
		Repository:    repoDisplay,
		Number:        number,
		GitHubURL:     BuildGitHubPRURL(repoDisplay, number),
		BackLink:      repoLink(repoRef, "/pulls", linkNamespace),
		HistoryLink:   repoLink(repoRef, fmt.Sprintf("/pulls/%d?view=history", number), linkNamespace),
		CanonicalLink: withQueryParam(comparisonDetailURL(repoRef, selected.Name, "", linkNamespace, selected.Namespace), "evalSet", selectedEvalSet),
		MarkdownLink:  withQueryParam(pullComparisonURL(repoRef, number, ".md", requestedComparison, linkNamespace), "evalSet", selectedEvalSet),
		JSONLink:      withQueryParam(pullComparisonURL(repoRef, number, ".json", requestedComparison, linkNamespace), "evalSet", selectedEvalSet),
		SelectedQuery: requestedComparison,
		TotalCount:    len(matched),
		Comparisons:   options,
	}
}

func (s *Server) handleRepoPullDetail(w http.ResponseWriter, r *http.Request) {
	route, ok := s.parseRepoPullRoute(w, r, true)
	if !ok {
		return
	}
	ctx := r.Context()
	matched, repoDisplay, ok := s.listPullComparisonsOrError(w, ctx, route.namespace, &route.repoRef, route.repoRef.Owner+"/"+route.repoRef.Name, route.number)
	if !ok {
		return
	}
	if route.suffix == "" && r.URL.Query().Get("view") == "history" {
		s.renderPullHistoryMatches(w, route.namespace, &route.repoRef, repoDisplay, route.number, matched, true)
		return
	}
	requestedComparison := strings.TrimSpace(r.URL.Query().Get("comparison"))
	selected := selectPullComparison(matched, requestedComparison)
	if selected == nil {
		httpError(w, http.StatusNotFound, "comparison not found", "", nil)
		return
	}
	linkNamespace := s.linkNamespace(route.namespace)
	selectedEvalSet := parseEvalSetFilter(r)
	switch route.suffix {
	case ".json":
		view, _, _, _ := s.buildComparisonDetailView(ctx, selected, route.namespace, route.repoRef, selectedEvalSet)
		writeDetailJSON(w, r, view)
	case ".md":
		htmlURL := withQueryParam(pullComparisonURL(route.repoRef, route.number, "", requestedComparison, linkNamespace), "evalSet", selectedEvalSet)
		jsonURL := withQueryParam(pullComparisonURL(route.repoRef, route.number, ".json", requestedComparison, linkNamespace), "evalSet", selectedEvalSet)
		s.renderComparisonDetailMarkdown(w, r, selected, route.namespace, route.repoRef, htmlURL, jsonURL)
	default:
		pullContext := s.buildPullComparisonContext(ctx, route.namespace, route.repoRef, repoDisplay, route.number, matched, selected, requestedComparison, selectedEvalSet)
		s.renderComparisonDetail(w, r, selected, route.namespace, route.repoRef, pullContext)
	}
}

func (s *Server) handleRepoPullEvalDetail(w http.ResponseWriter, r *http.Request) {
	route, ok := s.parseRepoPullRoute(w, r, false)
	if !ok {
		return
	}
	evalID := strings.Trim(r.PathValue("evalID"), "/")
	if evalID == "" {
		httpError(w, http.StatusNotFound, "eval not found", "empty eval id", nil)
		return
	}
	ctx := r.Context()
	matched, _, ok := s.listPullComparisonsOrError(w, ctx, route.namespace, &route.repoRef, route.repoRef.Owner+"/"+route.repoRef.Name, route.number)
	if !ok {
		return
	}
	selected := selectPullComparison(matched, strings.TrimSpace(r.URL.Query().Get("comparison")))
	if selected == nil || selected.Spec.Candidate.Run == "" {
		httpError(w, http.StatusNotFound, "eval not found", "", nil)
		return
	}
	var candidateRun v1alpha1.Run
	if err := s.readerFor(route.namespace).Get(ctx, types.NamespacedName{Namespace: route.namespace, Name: selected.Spec.Candidate.Run}, &candidateRun); err != nil {
		switch {
		case apierrors.IsNotFound(err):
			httpError(w, http.StatusNotFound, "eval not found", "", nil)
		case apierrors.IsForbidden(err):
			httpError(w, http.StatusForbidden, "forbidden", fmt.Sprintf("access to run %s/%s denied", route.namespace, selected.Spec.Candidate.Run), err)
		default:
			httpError(w, http.StatusInternalServerError, "failed to get run", fmt.Sprintf("failed to get run %s/%s", route.namespace, selected.Spec.Candidate.Run), err)
		}
		return
	}
	if !slices.ContainsFunc(candidateRun.Status.Evals, func(eval v1alpha1.EvalStatus) bool { return eval.ID == evalID }) {
		httpError(w, http.StatusNotFound, "eval not found", "", nil)
		return
	}
	redirectRequest := *r
	if query := r.URL.Query(); query.Has("comparison") {
		query.Del("comparison")
		urlCopy := *r.URL
		urlCopy.RawQuery = query.Encode()
		redirectRequest.URL = &urlCopy
	}
	target := s.redirectURLWithQuery(route.repoRef.Path()+fmt.Sprintf("/runs/%s/evals/%s/samples", candidateRun.Name, url.PathEscape(evalID)), &redirectRequest, route.namespace)
	http.Redirect(w, r, target, http.StatusFound)
}

func (s *Server) handleRepoPullAlias(w http.ResponseWriter, r *http.Request) {
	route, ok := s.parseRepoPullRoute(w, r, true)
	if !ok {
		return
	}
	target := s.redirectURLWithQuery(route.repoRef.Path()+fmt.Sprintf("/pulls/%d%s", route.number, route.suffix), r, route.namespace)
	http.Redirect(w, r, target, http.StatusPermanentRedirect)
}

func (s *Server) renderPullHistory(w http.ResponseWriter, r *http.Request, ns string, filter *RepoRef, repoOrHash string, num int) {
	matched, repoDisplay, ok := s.listPullComparisonsOrError(w, r.Context(), ns, filter, repoOrHash, num)
	if !ok {
		return
	}
	s.renderPullHistoryMatches(w, ns, filter, repoDisplay, num, matched, false)
}

// listPullComparisonsOrError lists and sorts a PR's comparisons newest-first, writing the HTTP error response on failure or empty match.
func (s *Server) listPullComparisonsOrError(w http.ResponseWriter, ctx context.Context, ns string, filter *RepoRef, repoOrHash string, num int) ([]v1alpha1.Comparison, string, bool) {
	var compList v1alpha1.ComparisonList
	if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to namespace denied", fmt.Sprintf("access to namespace %q denied", ns), err)
			return nil, "", false
		}
		httpError(w, http.StatusInternalServerError, "failed to list comparisons", fmt.Sprintf("failed to list comparisons in namespace %s", ns), err)
		return nil, "", false
	}

	var matched []v1alpha1.Comparison
	repoDisplay := ""
	for _, comp := range compList.Items {
		if comp.Spec.PullRequest == nil || comp.Spec.PullRequest.Number != num {
			continue
		}
		if filter != nil {
			compRef, ok := pullRequestRepoRef(comp.Spec.PullRequest.Repository)
			if !ok || !compRef.Equal(*filter) {
				continue
			}
			matched = append(matched, comp)
			if repoDisplay == "" {
				repoDisplay = filter.Owner + "/" + filter.Name
			}
		} else {
			repo := comp.Spec.PullRequest.Repository
			hash := consumer.RepoHash(repo)
			if strings.EqualFold(hash, repoOrHash) || strings.EqualFold(repo, repoOrHash) {
				matched = append(matched, comp)
				if repoDisplay == "" {
					repoDisplay = repo
				}
			}
		}
	}
	if repoDisplay == "" {
		if filter != nil {
			repoDisplay = filter.Owner + "/" + filter.Name
		} else {
			repoDisplay = repoOrHash
		}
	}

	if len(matched) == 0 {
		targetDesc := repoOrHash
		if filter != nil {
			targetDesc = filter.String()
		}
		httpError(w, http.StatusNotFound, "pull request not found", fmt.Sprintf("no comparisons for %s #%d in %s", targetDesc, num, ns), nil)
		return nil, "", false
	}

	// Sort matched comparisons newest first (by CreationTimestamp descending, tiebreaker Name ascending)
	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].CreationTimestamp.Equal(&matched[j].CreationTimestamp) {
			return matched[i].CreationTimestamp.After(matched[j].CreationTimestamp.Time)
		}
		return matched[i].Name < matched[j].Name
	})

	return matched, repoDisplay, true
}

func (s *Server) renderPullHistoryMatches(w http.ResponseWriter, ns string, filter *RepoRef, repoDisplay string, num int, matched []v1alpha1.Comparison, showLatestLink bool) {
	linkNS := s.linkNamespace(ns)
	historyItems := make([]PullRequestHistoryItem, 0, len(matched))
	for _, comp := range matched {
		pImp := "—"
		if comp.Status.PImprovement != nil {
			pImp = fmt.Sprintf("%.2f", *comp.Status.PImprovement)
		}

		headSHA := ""
		baseSHA := ""
		if comp.Spec.PullRequest != nil {
			headSHA = comp.Spec.PullRequest.HeadSHA
			baseSHA = comp.Spec.PullRequest.BaseSHA
		}

		link := fmt.Sprintf("/comparisons/%s/%s", comp.Namespace, comp.Name)
		candLink := ""
		baseLink := ""
		baseRunName := comp.EffectiveBaselineRun()
		if comp.Spec.Candidate.Run != "" {
			candLink = fmt.Sprintf("/runs/%s/%s", comp.Namespace, comp.Spec.Candidate.Run)
		}
		if baseRunName != "" {
			baseLink = fmt.Sprintf("/runs/%s/%s", comp.Namespace, baseRunName)
		}
		if filter != nil {
			link = repoLink(*filter, "/comparisons/"+comp.Name, linkNS)
			if comp.Spec.Candidate.Run != "" {
				candLink = repoLink(*filter, "/runs/"+comp.Spec.Candidate.Run, linkNS)
			}
			if baseRunName != "" {
				baseLink = repoLink(*filter, "/runs/"+baseRunName, linkNS)
			}
		}

		historyItems = append(historyItems, PullRequestHistoryItem{
			Name:           comp.Name,
			Namespace:      comp.Namespace,
			HeadSHA:        headSHA,
			HeadSHAShort:   ShortCommit(headSHA),
			BaseSHA:        baseSHA,
			BaseSHAShort:   ShortCommit(baseSHA),
			CandidateRun:   comp.Spec.Candidate.Run,
			BaselineRun:    baseRunName,
			CandidateLink:  candLink,
			BaselineLink:   baseLink,
			Verdict:        comp.Status.Verdict,
			VerdictChip:    verdictChipClass(comp.Status.Verdict),
			PImprovement:   pImp,
			SamplesRun:     ComparisonSamplesRun(&comp),
			Batches:        len(comp.Status.Batches),
			CompletionTime: FormatCompletionTime(comp.Status.CompletionTime),
			Age:            FormatAge(comp.CreationTimestamp),
			Link:           link,
		})
	}

	backLink := "/pulls"
	latestLink := ""
	if filter != nil {
		backLink = repoLink(*filter, "/pulls", linkNS)
		if showLatestLink {
			latestLink = repoLink(*filter, fmt.Sprintf("/pulls/%d", num), linkNS)
		}
	} else if linkNS != "" {
		backLink += "?namespace=" + url.QueryEscape(linkNS)
	}

	var repoRef RepoRef
	if filter != nil {
		repoRef = *filter
	}

	view := PullRequestDetailView{
		ActiveTab:     NavTabPulls,
		Repo:          repoRef,
		Namespace:     ns,
		LinkNamespace: linkNS,
		Repository:    repoDisplay,
		RepoHash:      consumer.RepoHash(repoDisplay),
		Number:        num,
		GitHubURL:     BuildGitHubPRURL(repoDisplay, num),
		BackLink:      backLink,
		LatestLink:    latestLink,
		Comparisons:   historyItems,
		TotalCount:    len(historyItems),
		Version:       s.cfg.Version,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplPullDetail.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

func sanitizeBranchLabel(val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return ""
	}
	var sb strings.Builder
	for _, r := range val {
		switch {
		case r == '/':
			sb.WriteRune('_')
		case (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.':
			sb.WriteRune(r)
		default:
			sb.WriteRune('_')
		}
	}
	return sb.String()
}

func runRepository(run *v1alpha1.Run) string {
	if run == nil {
		return ""
	}
	if run.Spec.Repo.URL != "" {
		cleaned := CleanRepo(run.Spec.Repo.URL)
		if cleaned != "" {
			return cleaned
		}
	}
	if labelVal, ok := run.Labels["evalrunner.gke-labs.dev/repo"]; ok && labelVal != "" {
		return strings.ReplaceAll(labelVal, "_", "/")
	}
	return ""
}

func (s *Server) handleSeriesList(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	cohortFilter := strings.TrimSpace(r.URL.Query().Get("cohort"))

	var runList v1alpha1.RunList
	if err := s.readerFor(ns).List(ctx, &runList, client.InNamespace(ns)); err != nil {
		httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
		return
	}

	type groupKey struct {
		repo   string
		branch string
	}
	groupedRuns := make(map[groupKey][]*v1alpha1.Run)
	repoHashes := make(map[string]string)

	for i := range runList.Items {
		run := &runList.Items[i]
		branch, ok := baselineRunBranch(run)
		if !ok {
			continue
		}
		if cohortFilter != "" && run.Spec.Cohort != cohortFilter {
			continue
		}

		repo := runRepository(run)
		if repo == "" {
			continue
		}

		gk := groupKey{repo: repo, branch: branch}
		groupedRuns[gk] = append(groupedRuns[gk], run)
		repoHashes[repo] = consumer.RepoHash(repo)
	}

	var seriesRows []SeriesListRow
	for gk, runs := range groupedRuns {
		rHash := repoHashes[gk.repo]
		link := fmt.Sprintf("/series/%s/%s", url.PathEscape(rHash), url.PathEscape(gk.branch))
		q := url.Values{}
		if ns != s.cfg.DefaultNamespace {
			q.Set("namespace", ns)
		}
		if cohortFilter != "" {
			q.Set("cohort", cohortFilter)
		}
		if len(q) > 0 {
			link += "?" + q.Encode()
		}

		lastMove, lastMoveStr, lastMoveChip, lastMoveMethod := pooling.ComputeSeriesLastMove(runs)

		seriesRows = append(seriesRows, SeriesListRow{
			Repository:     gk.repo,
			RepoHash:       rHash,
			Branch:         gk.branch,
			RunCount:       len(runs),
			Link:           link,
			LastMove:       lastMove,
			LastMoveStr:    lastMoveStr,
			LastMoveChip:   lastMoveChip,
			LastMoveMethod: lastMoveMethod,
		})
	}

	sort.Slice(seriesRows, func(i, j int) bool {
		if seriesRows[i].Repository != seriesRows[j].Repository {
			return seriesRows[i].Repository < seriesRows[j].Repository
		}
		return seriesRows[i].Branch < seriesRows[j].Branch
	})

	view := SeriesListView{
		ActiveTab:     NavTabSeries,
		Namespace:     ns,
		LinkNamespace: s.linkNamespace(ns),
		Cohort:        cohortFilter,
		Series:        seriesRows,
		TotalCount:    len(seriesRows),
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := RenderSeriesList(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

// repoRefToHash returns the 7-character hexadecimal hash for a RepoRef.
// Note: this assumes github.com ("owner/repo") normalization, which matches
// legacy CleanRepo(url) behavior for github.com. For non-github URLs, legacy
// CleanRepo left the URL untouched; repoRefToHash is only relied on for the
// no-runs 404 path when no runs are present in the namespace to resolve from.
func repoRefToHash(ref RepoRef) string {
	if ref.Owner == "-" {
		return consumer.RepoHash(ref.Name)
	}
	return consumer.RepoHash(ref.Owner + "/" + ref.Name)
}

func resolveRepoHash(ref RepoRef, runs []v1alpha1.Run) string {
	for i := range runs {
		run := &runs[i]
		if rRef, ok := runRepoRef(run); ok && rRef.Equal(ref) {
			repo := runRepository(run)
			if repo != "" {
				return consumer.RepoHash(repo)
			}
		}
	}
	return repoRefToHash(ref)
}

func (s *Server) handleRepoSeries(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	branch := strings.TrimSuffix(strings.TrimSpace(r.PathValue("branch")), "/")
	if branch == "" {
		branch = strings.TrimSpace(r.URL.Query().Get("branch"))
	}
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}
	s.renderSeriesDetail(w, r, ns, ref, "", branch)
}

func (s *Server) handleSeriesDetail(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	repoOrHash := r.PathValue("repohash")
	if !isValidRepoHash(repoOrHash) {
		httpError(w, http.StatusBadRequest, "invalid repo hash", fmt.Sprintf("invalid repo hash: %q", repoOrHash), nil)
		return
	}

	branch := r.PathValue("branch")
	if branch == "" {
		httpError(w, http.StatusBadRequest, "invalid branch", "empty branch in path", nil)
		return
	}

	var runList v1alpha1.RunList
	if err := s.readerFor(ns).List(ctx, &runList, client.InNamespace(ns)); err != nil {
		httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
		return
	}

	var matchingRefs []RepoRef
	for i := range runList.Items {
		run := &runList.Items[i]
		repo := runRepository(run)
		h := consumer.RepoHash(repo)
		if strings.EqualFold(h, repoOrHash) || strings.EqualFold(repo, repoOrHash) {
			if rRef, ok := runRepoRef(run); ok && !rRef.IsZero() {
				found := false
				for _, existing := range matchingRefs {
					if existing.Equal(rRef) {
						found = true
						break
					}
				}
				if !found {
					matchingRefs = append(matchingRefs, rRef)
				}
			}
		}
	}
	if len(matchingRefs) == 1 {
		escapedPath := r.URL.EscapedPath()
		legacyPrefix := fmt.Sprintf("/series/%s/", url.PathEscape(repoOrHash))
		escapedBranch := strings.TrimPrefix(escapedPath, legacyPrefix)
		if escapedBranch == "" || escapedBranch == escapedPath {
			escapedBranch = branch
		}
		target := s.redirectURLWithQuery(matchingRefs[0].Path()+"/series/"+escapedBranch, r, ns)
		http.Redirect(w, r, target, http.StatusPermanentRedirect)
		return
	}

	s.renderSeriesDetailWithList(w, r, ns, RepoRef{}, repoOrHash, branch, &runList)
}

func (s *Server) renderSeriesDetail(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, repoOrHash, branch string) {
	ctx := r.Context()
	var runList v1alpha1.RunList
	if err := s.readerFor(ns).List(ctx, &runList, client.InNamespace(ns)); err != nil {
		httpError(w, http.StatusInternalServerError, "failed to list runs", "k8s list runs failed", err)
		return
	}
	s.renderSeriesDetailWithList(w, r, ns, ref, repoOrHash, branch, &runList)
}

func (s *Server) renderSeriesDetailWithList(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, repoOrHash, branch string, runList *v1alpha1.RunList) {
	linkNS := s.linkNamespace(ns)
	if !ref.IsZero() && branch == "" {
		branch, _ = resolveRepoBranch(runList.Items, ref, "")
	}
	cohortFilter := strings.TrimSpace(r.URL.Query().Get("cohort"))

	n := 50
	if nStr := r.URL.Query().Get("n"); nStr != "" {
		if parsedN, err := strconv.Atoi(nStr); err == nil && parsedN > 0 {
			n = parsedN
		}
	}
	if n > 50 {
		n = 50
	}

	evalFilter := strings.TrimSpace(r.URL.Query().Get("eval"))

	type runWithTime struct {
		run        *v1alpha1.Run
		commitTime time.Time
		isFallback bool
	}

	var matched []runWithTime
	var repoDisplay string
	matchedRepoHash := repoOrHash
	var targetRepoHash string
	if !ref.IsZero() {
		targetRepoHash = resolveRepoHash(ref, runList.Items)
		matchedRepoHash = targetRepoHash
	}

	for i := range runList.Items {
		run := &runList.Items[i]
		runBranch, ok := baselineRunBranch(run)
		if !ok {
			continue
		}
		if runBranch != branch && runBranch != sanitizeBranchLabel(branch) {
			continue
		}
		if cohortFilter != "" && run.Spec.Cohort != cohortFilter {
			continue
		}

		repo := runRepository(run)
		h := consumer.RepoHash(repo)
		if !ref.IsZero() {
			if !strings.EqualFold(h, targetRepoHash) {
				continue
			}
		} else {
			if !strings.EqualFold(h, repoOrHash) && !strings.EqualFold(repo, repoOrHash) {
				continue
			}
		}
		if repoDisplay == "" {
			repoDisplay = repo
			matchedRepoHash = h
		}

		cTime, fallback := pooling.RunCommitTime(run)
		matched = append(matched, runWithTime{
			run:        run,
			commitTime: cTime,
			isFallback: fallback,
		})
	}

	if len(matched) == 0 {
		var logMsg string
		if !ref.IsZero() {
			logMsg = fmt.Sprintf("no runs for repo %s branch %s in namespace %s", ref.String(), branch, ns)
		} else {
			logMsg = fmt.Sprintf("no runs for repo %s branch %s in namespace %s", repoOrHash, branch, ns)
		}
		httpError(w, http.StatusNotFound, "series not found", logMsg, nil)
		return
	}

	if repoDisplay == "" && !ref.IsZero() {
		if ref.Owner == "-" {
			repoDisplay = ref.Name
		} else {
			repoDisplay = fmt.Sprintf("%s/%s", ref.Owner, ref.Name)
		}
	}

	sort.Slice(matched, func(i, j int) bool {
		if !matched[i].commitTime.Equal(matched[j].commitTime) {
			return matched[i].commitTime.Before(matched[j].commitTime)
		}
		return matched[i].run.Name < matched[j].run.Name
	})

	totalRuns := len(matched)

	if len(matched) > n {
		matched = matched[len(matched)-n:]
	}

	orderedByCreationTime := false
	for _, m := range matched {
		if m.isFallback {
			orderedByCreationTime = true
			break
		}
	}
	var orderedNote string
	if orderedByCreationTime {
		orderedNote = "ordered by creation time"
	}

	taskSet := make(map[string]bool)
	for _, m := range matched {
		for _, t := range m.run.Status.Evals {
			if t.ID != "" {
				taskSet[t.ID] = true
			}
		}
		for _, tid := range m.run.Spec.Evals {
			if tid != "" {
				taskSet[tid] = true
			}
		}
	}

	var allTaskIDs []string
	for tid := range taskSet {
		allTaskIDs = append(allTaskIDs, tid)
	}
	sort.Strings(allTaskIDs)

	selectedEval := evalFilter
	if selectedEval == "" && len(allTaskIDs) > 0 {
		selectedEval = allTaskIDs[0]
	}

	var evalLinks []SeriesEvalLink
	for _, tid := range allTaskIDs {
		tParams := url.Values{}
		tParams.Set("eval", tid)
		if n != 50 {
			tParams.Set("n", strconv.Itoa(n))
		}
		if cohortFilter != "" {
			tParams.Set("cohort", cohortFilter)
		}
		var link string
		if ref.Host != "" {
			link = repoLink(ref, "/series/"+branch+"?"+tParams.Encode(), linkNS)
		} else {
			if ns != s.cfg.DefaultNamespace {
				tParams.Set("namespace", ns)
			}
			link = fmt.Sprintf("/series/%s/%s?%s", url.PathEscape(matchedRepoHash), url.PathEscape(branch), tParams.Encode())
		}
		evalLinks = append(evalLinks, SeriesEvalLink{
			ID:     tid,
			Link:   link,
			Active: tid == selectedEval,
		})
	}

	isCohortsView := r.URL.Query().Get("view") == "cohorts"

	cParams := url.Values{}
	cParams.Set("view", "cohorts")
	if n != 50 {
		cParams.Set("n", strconv.Itoa(n))
	}
	if cohortFilter != "" {
		cParams.Set("cohort", cohortFilter)
	}
	var cohortsLink string
	if ref.Host != "" {
		cohortsLink = repoLink(ref, "/series/"+branch+"?"+cParams.Encode(), linkNS)
	} else {
		if ns != s.cfg.DefaultNamespace {
			cParams.Set("namespace", ns)
		}
		cohortsLink = fmt.Sprintf("/series/%s/%s?%s", url.PathEscape(matchedRepoHash), url.PathEscape(branch), cParams.Encode())
	}

	var svg SeriesSVG
	var items []SeriesItem
	var cohortLegend []CohortLegendItem
	var cohortRows []CohortSummaryRow

	if isCohortsView {
		cohortSet := make(map[string]bool)
		tasksByCohort := make(map[string]map[string]bool)
		allTasksSet := make(map[string]bool)
		firstSeenCommit := make(map[string]int)
		firstSeenCommitSHA := make(map[string]string)

		for idx, m := range matched {
			commit := m.run.Spec.Repo.Commit
			if commit == "" {
				commit = m.run.Labels["evalrunner.gke-labs.dev/head-sha"]
			}
			for _, t := range m.run.Status.Evals {
				if t.ID == "" {
					continue
				}
				c := t.Cohort
				if c == "" {
					c = v1alpha1.DefaultCohort
				}
				cohortSet[c] = true
				if tasksByCohort[c] == nil {
					tasksByCohort[c] = make(map[string]bool)
				}
				tasksByCohort[c][t.ID] = true
				allTasksSet[t.ID] = true

				if t.Samples > 0 || t.Phase == v1alpha1.EvalPhaseCompleted {
					if _, seen := firstSeenCommit[c]; !seen {
						firstSeenCommit[c] = idx
						firstSeenCommitSHA[c] = ShortCommit(commit)
					}
				}
			}
		}

		var cohortNames []string
		if cohortSet[v1alpha1.DefaultCohort] {
			cohortNames = append(cohortNames, v1alpha1.DefaultCohort)
		}
		var otherCohorts []string
		for c := range cohortSet {
			if c != v1alpha1.DefaultCohort {
				otherCohorts = append(otherCohorts, c)
			}
		}
		sort.Strings(otherCohorts)
		cohortNames = append(cohortNames, otherCohorts...)
		if len(cohortNames) == 0 {
			cohortNames = []string{v1alpha1.DefaultCohort}
		}

		cohortColorsList := []string{"var(--indigo)", "var(--teal)", "#d97706", "#7c3aed", "#dc2626"}
		cohortColors := make(map[string]string)
		for idx, c := range cohortNames {
			cohortColors[c] = cohortColorsList[idx%len(cohortColorsList)]
		}

		var commitSHAs []string
		for _, m := range matched {
			commit := m.run.Spec.Repo.Commit
			if commit == "" {
				commit = m.run.Labels["evalrunner.gke-labs.dev/head-sha"]
			}
			commitSHAs = append(commitSHAs, commit)
		}

		latestEstimate := make(map[string]*stats.Estimate)

		var cohortLines []CohortSeriesLine
		for _, c := range cohortNames {
			line := CohortSeriesLine{
				Name:            c,
				Color:           cohortColors[c],
				Points:          make([]CohortPoint, len(matched)),
				FirstSeenCommit: firstSeenCommit[c],
				EvalsCount:      len(tasksByCohort[c]),
				IsAll:           false,
			}

			for idx, m := range matched {
				var cTasks []stats.EvalCounts
				for _, t := range m.run.Status.Evals {
					tc := t.Cohort
					if tc == "" {
						tc = v1alpha1.DefaultCohort
					}
					if tc == c {
						if counts, ok := pooling.ExtractEvalCounts(t); ok {
							cTasks = append(cTasks, counts)
						}
					}
				}
				if len(cTasks) > 0 {
					est := stats.PooledWilson(cTasks, 0.95)
					p := est.Point
					ci := est.CI
					line.Points[idx] = CohortPoint{
						HasPoint: true,
						Rate:     &p,
						CI:       &ci,
					}
					latestEstimate[c] = &est
				} else {
					line.Points[idx] = CohortPoint{HasPoint: false}
				}
			}
			cohortLines = append(cohortLines, line)
		}

		if len(cohortNames) > 1 {
			allLine := CohortSeriesLine{
				Name:       "all",
				Color:      "var(--muted)",
				Points:     make([]CohortPoint, len(matched)),
				EvalsCount: len(allTasksSet),
				IsAll:      true,
			}
			for idx, m := range matched {
				var allTasks []stats.EvalCounts
				for _, t := range m.run.Status.Evals {
					if counts, ok := pooling.ExtractEvalCounts(t); ok {
						allTasks = append(allTasks, counts)
					}
				}
				if len(allTasks) > 0 {
					est := stats.PooledWilson(allTasks, 0.95)
					p := est.Point
					ci := est.CI
					allLine.Points[idx] = CohortPoint{
						HasPoint: true,
						Rate:     &p,
						CI:       &ci,
					}
					latestEstimate["all"] = &est
				} else {
					allLine.Points[idx] = CohortPoint{HasPoint: false}
				}
			}
			cohortLines = append(cohortLines, allLine)
		}

		svg = BuildCohortSeriesSVG(commitSHAs, cohortLines)

		for _, line := range cohortLines {
			cohortLegend = append(cohortLegend, CohortLegendItem{
				Name:  line.Name,
				Color: line.Color,
				Count: line.EvalsCount,
			})

			latestMean := "—"
			ciStr := "—"
			if est, ok := latestEstimate[line.Name]; ok && est != nil {
				latestMean = fmt.Sprintf("%.2f", est.Point)
				ciStr = fmt.Sprintf("[%.2f, %.2f]", est.CI.Lower, est.CI.Upper)
			}
			firstSeen := "—"
			if !line.IsAll {
				if sha, ok := firstSeenCommitSHA[line.Name]; ok {
					firstSeen = sha
				}
			}
			cohortRows = append(cohortRows, CohortSummaryRow{
				Cohort:          line.Name,
				Color:           line.Color,
				EvalsCount:      line.EvalsCount,
				FirstSeenCommit: firstSeen,
				LatestMean:      latestMean,
				CIStr:           ciStr,
				Method:          "pooled-wilson",
				MethodTooltip:   pooling.FormatMethodTooltip("pooled-wilson"),
			})
		}
	} else {
		for _, m := range matched {
			run := m.run
			commit := run.Spec.Repo.Commit
			if commit == "" {
				commit = run.Labels["evalrunner.gke-labs.dev/head-sha"]
			}

			commitTimeStr := "—"
			if !m.commitTime.IsZero() {
				commitTimeStr = m.commitTime.UTC().Format(time.RFC3339)
			}

			var matchedTask *v1alpha1.EvalStatus
			for idx := range run.Status.Evals {
				if run.Status.Evals[idx].ID == selectedEval {
					matchedTask = &run.Status.Evals[idx]
					break
				}
			}

			item := SeriesItem{
				CommitSHA:      commit,
				CommitSHAShort: ShortCommit(commit),
				CommitTime:     m.commitTime,
				CommitTimeStr:  commitTimeStr,
				RunName:        run.Name,
				Namespace:      run.Namespace,
				Samples:        "—",
				RateStr:        "—",
				CIStr:          "—",
				DeltaPrevStr:   "—",
				TokensStr:      "—",
				CostStr:        "—",
				RunLink:        runLink(ref, run.Name, linkNS, run.Namespace),
			}

			if matchedTask != nil {
				if tc, ok := pooling.ExtractEvalCounts(*matchedTask); ok {
					item.HasPoint = true
					rate := float64(tc.Successes) / float64(tc.Samples)
					if matchedTask.SuccessRate != nil {
						rate = *matchedTask.SuccessRate
					}
					item.SuccessRate = &rate
					item.CI = matchedTask.SuccessRateCI
					item.SD = matchedTask.SuccessRateSD
					item.SamplesCount = tc.Samples
					item.Samples = strconv.Itoa(tc.Samples)
					item.RateStr = fmt.Sprintf("%.2f", rate)
					if matchedTask.SuccessRateCI != nil {
						item.CIStr = fmt.Sprintf("[%.2f, %.2f]", matchedTask.SuccessRateCI.Lower, matchedTask.SuccessRateCI.Upper)
					}
					if matchedTask.Tokens != nil {
						item.TokensStr = FormatTokens(matchedTask.Tokens.Total)
					}
					if matchedTask.CostUSD != nil {
						item.CostStr = fmt.Sprintf("$%.2f", *matchedTask.CostUSD)
						item.CostSource = matchedTask.CostSource
						item.CostTooltip = FormatCostTooltip(matchedTask.CostSource)
					}
					item.Phase = matchedTask.Phase
					if matchedTask.Phase == v1alpha1.EvalPhaseFailed {
						item.PhaseChip = "bad"
						item.PhaseLabel = fmt.Sprintf("failed after %d samples", tc.Samples)
					} else {
						item.PhaseChip = "good"
					}
					item.ObservationCount = 1
				} else {
					item.HasPoint = false
					if matchedTask.Phase != "" {
						item.Phase = matchedTask.Phase
						item.PhaseChip = evalPhaseChipClass(matchedTask.Phase)
						if matchedTask.Samples > 0 {
							item.Samples = strconv.Itoa(matchedTask.Samples)
						}
						if matchedTask.Tokens != nil {
							item.TokensStr = FormatTokens(matchedTask.Tokens.Total)
						}
						if matchedTask.CostUSD != nil {
							item.CostStr = fmt.Sprintf("$%.2f", *matchedTask.CostUSD)
							item.CostSource = matchedTask.CostSource
							item.CostTooltip = FormatCostTooltip(matchedTask.CostSource)
						}
					} else {
						item.Phase = v1alpha1.EvalPhase(run.Status.Phase)
						item.PhaseChip = phaseChipClass(run.Status.Phase)
					}
				}
			} else {
				item.HasPoint = false
				item.Phase = v1alpha1.EvalPhase(run.Status.Phase)
				item.PhaseChip = phaseChipClass(run.Status.Phase)
			}

			items = append(items, item)
		}

		var prevPointItem *SeriesItem
		for i := range items {
			it := &items[i]
			if !it.HasPoint || it.SuccessRate == nil {
				it.DeltaPrevStr = "—"
				continue
			}
			if prevPointItem != nil {
				estCur := it.Estimate()
				estPrev := prevPointItem.Estimate()
				delta := stats.DifferenceUnpaired(estCur, estPrev, 0.95)
				it.DeltaPrev = &delta
				it.DeltaPrevMethod = pooling.FormatMethodTooltip(delta.Method)
				it.DeltaPrevChip = pooling.DeltaChipClass(delta.CI)
				it.DeltaPrevStr = pooling.FormatDeltaCI(delta.Delta, delta.CI.Lower, delta.CI.Upper)
			} else {
				it.DeltaPrevStr = "—"
			}
			prevPointItem = it
		}

		svg = BuildSeriesSVG(items)
	}

	var backLink string
	if ref.Host != "" {
		bSuffix := "/series"
		if cohortFilter != "" {
			bSuffix += "?cohort=" + url.QueryEscape(cohortFilter)
		}
		backLink = repoLink(ref, bSuffix, linkNS)
	} else {
		backLink = "/series"
		bParams := url.Values{}
		if ns != s.cfg.DefaultNamespace {
			bParams.Set("namespace", ns)
		}
		if cohortFilter != "" {
			bParams.Set("cohort", cohortFilter)
		}
		if len(bParams) > 0 {
			backLink += "?" + bParams.Encode()
		}
	}

	view := SeriesDetailView{
		ActiveTab:             NavTabSeries,
		Repo:                  ref,
		Namespace:             ns,
		LinkNamespace:         linkNS,
		Repository:            repoDisplay,
		RepoHash:              matchedRepoHash,
		Branch:                branch,
		SelectedEval:          selectedEval,
		Evals:                 evalLinks,
		N:                     n,
		Cohort:                cohortFilter,
		OrderedByCreationTime: orderedByCreationTime,
		OrderedNote:           orderedNote,
		SVG:                   svg,
		Items:                 items,
		TotalRuns:             totalRuns,
		BackLink:              backLink,
		IsCohortsView:         isCohortsView,
		CohortsLink:           cohortsLink,
		CohortLegend:          cohortLegend,
		CohortRows:            cohortRows,
		Version:               s.cfg.Version,
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := RenderSeriesDetail(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

type inspectFailureReason string

const (
	inspectFailureNone        inspectFailureReason = ""
	inspectFailureUnparsable  inspectFailureReason = "unparsable"
	inspectFailureUnavailable inspectFailureReason = "unavailable"
)

type streamReadError struct {
	err error
}

func (readError *streamReadError) Error() string {
	return readError.err.Error()
}

func (readError *streamReadError) Unwrap() error {
	return readError.err
}

type byteCountingReader struct {
	reader    io.Reader
	bytesRead int64
	readError error
}

func (counter *byteCountingReader) Read(buffer []byte) (int, error) {
	bytesRead, err := counter.reader.Read(buffer)
	counter.bytesRead += int64(bytesRead)
	if err != nil && !errors.Is(err, io.EOF) {
		wrapped := &streamReadError{err: err}
		if counter.readError == nil {
			counter.readError = err
		}
		return bytesRead, wrapped
	}
	return bytesRead, err
}

var errSummaryMismatch = errors.New("summary.json does not match requested run")

func inspectLogCacheKey(logPath, logHash string) string {
	return logPath + "\x00" + logHash
}

func verifySummaryMatchesRun(summaryRunName, summaryLogHash, expectedRunName, expectedLogHash string) error {
	cleanSummaryRunName := strings.TrimSpace(summaryRunName)
	cleanExpectedRunName := strings.TrimSpace(expectedRunName)
	if cleanSummaryRunName != "" && cleanExpectedRunName != "" && cleanSummaryRunName != cleanExpectedRunName {
		return fmt.Errorf("summary runName %q does not match run %q: %w", cleanSummaryRunName, cleanExpectedRunName, errSummaryMismatch)
	}
	cleanSummaryLogHash := strings.TrimSpace(summaryLogHash)
	cleanExpectedLogHash := strings.TrimSpace(expectedLogHash)
	if cleanSummaryLogHash != "" && cleanExpectedLogHash != "" && cleanSummaryLogHash != cleanExpectedLogHash {
		return fmt.Errorf("summary logHash %q does not match eval logHash %q: %w", cleanSummaryLogHash, cleanExpectedLogHash, errSummaryMismatch)
	}
	return nil
}

func evalLogMismatchMessage(failureReason inspectFailureReason, loadError, summaryError error, subject string) string {
	if errors.Is(summaryError, errSummaryMismatch) {
		if errors.Is(loadError, artifacts.ErrHashMismatch) {
			return fmt.Sprintf("The stored evaluation log and summary.json do not match this run (they may have been overwritten by another run). %s cannot be displayed.", subject)
		}
		if failureReason == inspectFailureUnparsable {
			return fmt.Sprintf("The evaluation log could not be parsed, and the fallback summary.json belongs to another run. %s cannot be displayed.", subject)
		}
		return fmt.Sprintf("The evaluation log could not be loaded, and the fallback summary.json belongs to another run. %s cannot be displayed.", subject)
	}
	if errors.Is(loadError, artifacts.ErrHashMismatch) {
		return fmt.Sprintf("The stored evaluation log does not match the hash recorded for this run (it may have been overwritten by another run). %s cannot be displayed.", subject)
	}
	return ""
}

func (s *Server) loadInspectSamples(ctx context.Context, logPath, logHash string) ([]artifacts.ParsedInspectSample, inspectFailureReason, error) {
	cacheKey := inspectLogCacheKey(logPath, logHash)
	if s.cache != nil {
		if samples, parseErr, ok := s.cache.get(cacheKey); ok {
			if parseErr != nil {
				return nil, inspectFailureUnparsable, parseErr
			}
			return samples, inspectFailureNone, nil
		}
	}

	if s.artifactSink == nil {
		return nil, inspectFailureUnavailable, artifacts.ErrNoSinkConfigured
	}
	stream, err := s.artifactSink.OpenStream(ctx, logPath, logHash)
	if err != nil {
		return nil, inspectFailureUnavailable, err
	}
	defer func() {
		if closeError := stream.Close(); closeError != nil {
			scoped.Log(ctx).Error(closeError, "failed to close artifact stream", "path", logPath)
		}
	}()

	counter := &byteCountingReader{reader: stream}
	samples, parseErr := artifacts.ParseEvalSamplesStream(counter)
	if parseErr != nil {
		var readError *streamReadError
		if errors.As(parseErr, &readError) {
			return nil, inspectFailureUnavailable, readError.err
		}
		if counter.readError != nil {
			return nil, inspectFailureUnavailable, counter.readError
		}
		if s.cache != nil {
			s.cache.set(cacheKey, counter.bytesRead, nil, parseErr)
		}
		return nil, inspectFailureUnparsable, parseErr
	}
	if counter.readError != nil {
		return nil, inspectFailureUnavailable, counter.readError
	}

	if s.cache != nil {
		// Logs larger than the cache byte budget are not cached and are re-parsed on subsequent views.
		s.cache.set(cacheKey, counter.bytesRead, samples, nil)
	}
	return samples, inspectFailureNone, nil
}

func (s *Server) loadTaskSamplesFromSummary(ctx context.Context, logPath, runName, logHash string) ([]artifacts.ParsedInspectSample, bool, error) {
	summaryURI := artifacts.EvalSummaryURI(logPath)
	if s.cache != nil {
		if samples, metadata, parseErr, ok := s.cache.getSummary(summaryURI); ok {
			if parseErr != nil {
				return nil, false, parseErr
			}
			if err := verifySummaryMatchesRun(metadata.runName, metadata.logHash, runName, logHash); err != nil {
				return nil, false, err
			}
			return samples, metadata.truncated, nil
		}
	}

	summary, err := artifacts.ReadEvalSummary(ctx, s.artifactSink, summaryURI)
	if err != nil {
		if s.cache != nil {
			s.cache.setSummary(summaryURI, 0, nil, cachedSummaryMetadata{}, err)
		}
		return nil, false, err
	}

	parsed := make([]artifacts.ParsedInspectSample, 0, len(summary.Samples))
	for _, sample := range summary.Samples {
		scoreStr := "—"
		hasScore := false
		if sample.Score != nil {
			scoreStr = fmt.Sprintf("%.2f", *sample.Score)
			hasScore = true
		}

		status := sample.Status
		if status == "" {
			status = "unknown"
		}

		var latency *float64
		if sample.LatencySeconds != nil {
			latency = sample.LatencySeconds
		}

		var inputTokens, outputTokens int
		if sample.Tokens != nil {
			inputTokens = sample.Tokens.Input
			outputTokens = sample.Tokens.Output
		}

		parsed = append(parsed, artifacts.ParsedInspectSample{
			ID:           sample.ID,
			Epoch:        sample.Epoch,
			HasScore:     hasScore,
			Score:        sample.Score,
			ScoreStr:     scoreStr,
			Status:       status,
			Error:        sample.Error,
			Latency:      latency,
			InputTokens:  inputTokens,
			OutputTokens: outputTokens,
		})
	}

	metadata := cachedSummaryMetadata{
		truncated: summary.SamplesTruncated,
		runName:   summary.RunName,
		logHash:   summary.LogHash,
	}
	if len(parsed) > 0 && s.cache != nil {
		s.cache.setSummary(summaryURI, 0, parsed, metadata, nil)
	}

	if err := verifySummaryMatchesRun(summary.RunName, summary.LogHash, runName, logHash); err != nil {
		return nil, false, err
	}

	if len(parsed) == 0 {
		return nil, false, fmt.Errorf("summary contains no samples")
	}

	return parsed, summary.SamplesTruncated, nil
}

func hasComparisonPrefix(path string) bool {
	clean := strings.TrimSpace(path)
	if strings.HasPrefix(clean, "gs://") {
		trimmed := strings.TrimPrefix(clean, "gs://")
		parts := strings.SplitN(trimmed, "/", 2)
		return len(parts) == 2 && strings.HasPrefix(parts[1], "comparisons/")
	}
	clean = filepath.ToSlash(filepath.Clean(clean))
	return strings.HasPrefix(clean, "comparisons/") || strings.Contains(clean, "/comparisons/")
}

func (s *Server) loadComparisonArtifact(ctx context.Context, summaryPath string, isCompleted bool) (*artifacts.ComparisonArtifact, bool, error) {
	if isCompleted && s.compCache != nil {
		if art, loadErr, ok := s.compCache.get(summaryPath); ok {
			if loadErr != nil {
				return nil, true, loadErr
			}
			return art, false, nil
		}
	}

	if s.artifactSink == nil {
		return nil, false, artifacts.ErrNoSinkConfigured
	}
	data, err := s.artifactSink.Load(ctx, summaryPath)
	if err != nil {
		if strings.Contains(err.Error(), "exceeds maximum") {
			if isCompleted && s.compCache != nil {
				s.compCache.set(summaryPath, 0, nil, err)
			}
			return nil, true, err
		}
		return nil, false, err
	}

	var art artifacts.ComparisonArtifact
	if parseErr := json.Unmarshal(data, &art); parseErr != nil {
		if isCompleted && s.compCache != nil {
			s.compCache.set(summaryPath, int64(len(data)), nil, parseErr)
		}
		return nil, true, parseErr
	}

	if isCompleted && s.compCache != nil {
		s.compCache.set(summaryPath, int64(len(data)), &art, nil)
	}
	return &art, false, nil
}

func computeBatchBoundaries(batches []v1alpha1.ComparisonBatchStatus, totalPairs int) []int {
	if totalPairs < 2 {
		return nil
	}

	var rawBoundaries []int
	hasBatchWidths := false

	cumulative := 0
	for _, b := range batches {
		if b.SampleRange != nil && b.SampleRange.End >= b.SampleRange.Start {
			hasBatchWidths = true
			width := b.SampleRange.End - b.SampleRange.Start + 1
			cumulative += width
			if cumulative <= totalPairs {
				rawBoundaries = append(rawBoundaries, cumulative)
			} else {
				rawBoundaries = append(rawBoundaries, totalPairs)
				break
			}
		}
	}

	if hasBatchWidths {
		if len(rawBoundaries) > 0 && rawBoundaries[len(rawBoundaries)-1] < totalPairs {
			rawBoundaries = append(rawBoundaries, totalPairs)
		}
	} else {
		// Fall back to every 4 pairs when batches are absent
		for n := 4; n < totalPairs; n += 4 {
			rawBoundaries = append(rawBoundaries, n)
		}
		rawBoundaries = append(rawBoundaries, totalPairs)
	}

	// Filter for n >= 2 and strictly monotone
	var boundaries []int
	last := 0
	for _, n := range rawBoundaries {
		if n >= 2 && n <= totalPairs && n > last {
			boundaries = append(boundaries, n)
			last = n
		}
	}

	if len(boundaries) > 50 {
		boundaries = subsampleBoundaries(boundaries, 50)
	}

	return boundaries
}

func subsampleBoundaries(in []int, maxPoints int) []int {
	if len(in) <= maxPoints || maxPoints < 2 {
		return in
	}
	out := make([]int, maxPoints)
	out[0] = in[0]
	out[maxPoints-1] = in[len(in)-1]
	step := float64(len(in)-1) / float64(maxPoints-1)
	for i := 1; i < maxPoints-1; i++ {
		idx := int(math.Round(float64(i) * step))
		if idx <= 0 {
			idx = 1
		}
		if idx >= len(in)-1 {
			idx = len(in) - 2
		}
		out[i] = in[idx]
	}
	for i := 1; i < maxPoints; i++ {
		if out[i] <= out[i-1] {
			return in[:maxPoints]
		}
	}
	return out
}

func (s *Server) populateComparisonHistories(ctx context.Context, comp *v1alpha1.Comparison, view *ComparisonDetailView) {
	if !s.hasArtifactStorage() {
		view.HistoryNote = "artifact storage unavailable"
		return
	}
	if comp.Status.SummaryPath == "" {
		return
	}
	if !hasComparisonPrefix(comp.Status.SummaryPath) {
		view.HistoryNote = "history not available"
		return
	}

	isCompleted := comp.Status.Phase == v1alpha1.ComparisonPhaseCompleted
	art, parseOrSizeErr, err := s.loadComparisonArtifact(ctx, comp.Status.SummaryPath, isCompleted)
	if err != nil {
		if errors.Is(err, artifacts.ErrNotFound) || parseOrSizeErr {
			view.HistoryNote = "history not available"
		} else {
			view.HistoryNote = "artifact storage unavailable"
		}
		return
	}
	if art == nil {
		view.HistoryNote = "history not available"
		return
	}

	margin := stats.DefaultEquivalenceMargin
	if comp.Spec.EquivalenceMargin != nil && *comp.Spec.EquivalenceMargin > 0 {
		margin = *comp.Spec.EquivalenceMargin
	}

	sampleCap := 0
	if comp.Spec.Sampling != nil {
		sampleCap = comp.Spec.Sampling.EffectiveMaxSamplesPerEval()
	}

	taskIDs := make([]string, 0, len(comp.Status.Evals))
	for _, t := range comp.Status.Evals {
		taskIDs = append(taskIDs, t.ID)
	}
	if len(taskIDs) == 0 {
		for _, t := range art.Evals {
			taskIDs = append(taskIDs, t.ID)
		}
	}
	if view.SelectedEvalSet != "" {
		allowedIDs := make(map[string]bool, len(view.Evals))
		for _, row := range view.Evals {
			allowedIDs[row.ID] = true
		}
		taskIDs = slices.DeleteFunc(taskIDs, func(id string) bool { return !allowedIDs[id] })
	}

	var histories []ComparisonEvalHistory
	for _, tid := range taskIDs {
		var matchedArt *artifacts.ComparisonEvalArtifact
		for i := range art.Evals {
			if art.Evals[i].ID == tid {
				matchedArt = &art.Evals[i]
				break
			}
		}
		if matchedArt == nil || len(matchedArt.PairsTable) < 2 {
			continue
		}

		boundaries := computeBatchBoundaries(comp.Status.Batches, len(matchedArt.PairsTable))
		if len(boundaries) == 0 {
			continue
		}

		points := stats.ComputePairedCISeries(matchedArt.PairsTable, boundaries, 0.95, stats.DefaultSeed, margin, sampleCap)
		if len(points) == 0 {
			continue
		}

		historyPoints := make([]ComparisonHistoryPoint, len(points))
		for i, pt := range points {
			historyPoints[i] = ComparisonHistoryPoint{
				N:              pt.N,
				DeltaFormatted: fmt.Sprintf("%+.2f", pt.Estimate.MeanDelta),
				CIFormatted:    fmt.Sprintf("[%+.2f, %+.2f]", pt.Estimate.CI.Lower, pt.Estimate.CI.Upper),
				CIWidth:        pt.CIWidth,
				Decision:       string(pt.Decision.Label),
				DecisionChip:   DecisionChipClass(string(pt.Decision.Label)),
			}
		}

		svg := BuildComparisonHistorySVG(historyPoints, margin)
		histories = append(histories, ComparisonEvalHistory{
			EvalID: matchedArt.ID,
			Points: historyPoints,
			SVG:    svg,
		})
	}

	if len(histories) > 0 {
		view.Histories = histories
	}
}

// FormatArtifactFooter formats the artifact sink status for the page footer.
// Returns "artifacts: gs://<bucket>", "artifacts: dir <path>", or "artifacts: none".
func FormatArtifactFooter(sink artifacts.Store) string {
	if sink == nil {
		return "artifacts: none"
	}
	type bucketGetter interface {
		Bucket() string
	}
	if bg, ok := sink.(bucketGetter); ok {
		return fmt.Sprintf("artifacts: gs://%s", bg.Bucket())
	}
	if ld, ok := sink.(*artifacts.LocalDirStore); ok {
		return fmt.Sprintf("artifacts: dir %s", ld.BaseDir)
	}
	prefix := sink.ArtifactPrefix("dummy")
	if strings.HasPrefix(prefix, "gs://") {
		trimmed := strings.TrimPrefix(prefix, "gs://")
		parts := strings.Split(trimmed, "/")
		if len(parts) > 0 && parts[0] != "" {
			return fmt.Sprintf("artifacts: gs://%s", parts[0])
		}
	}
	return "artifacts: none"
}

type runEvalRouteKind int

const (
	runEvalRouteSamples runEvalRouteKind = iota
	runEvalRouteArtifact
)

type parsedRunEvalRoute struct {
	kind                runEvalRouteKind
	evalID              string
	sampleID            string
	format              string // "", ".json", or ".md"
	artifactName        string
	invalidArtifactName bool
}

func findLastRestSection(rest, section string) (prefix, suffix string, index int, found bool) {
	search := "/" + section
	for i := len(rest) - len(search); i >= 0; i-- {
		if rest[i:i+len(search)] == search {
			after := i + len(search)
			if after == len(rest) || rest[after] == '/' {
				return rest[:i], strings.TrimPrefix(rest[after:], "/"), i, true
			}
		}
	}
	if rest == section || strings.HasPrefix(rest, section+"/") {
		return "", strings.TrimPrefix(rest[len(section):], "/"), 0, true
	}
	return "", "", -1, false
}

// parseRunEvalRest parses the {rest...} path segment and query parameters into either
// an eval samples/transcript route or an eval artifact route.
// It splits rest at the last "/samples" or "/artifacts" segment.
// Query parameters ?eval=&sample= (optionally with samples.json or samples.md) and
// ?eval=&artifact= serve as explicit escape hatches.
func parseRunEvalRest(rest string, query url.Values, fragment, rawFragment string) (parsedRunEvalRoute, bool) {
	queryEval := query.Get("eval")
	querySample := query.Get("sample")
	hasQueryArtifact := query.Has("artifact")
	queryArtifact := query.Get("artifact")

	if hasQueryArtifact && querySample != "" {
		return parsedRunEvalRoute{}, false
	}

	samplesPrefix, samplesSuffix, samplesIndex, foundSamples := findLastRestSection(rest, "samples")
	artifactsPrefix, artifactsSuffix, artifactsIndex, foundArtifacts := findLastRestSection(rest, "artifacts")
	isArtifactLeaf := foundArtifacts && (artifactsPrefix != "" || queryEval != "") && !strings.Contains(artifactsSuffix, "/") && querySample == ""
	isSampleLeaf := foundSamples && (samplesPrefix != "" || queryEval != "") && !strings.Contains(samplesSuffix, "/") && querySample == ""
	format := ""
	if !isArtifactLeaf && !isSampleLeaf && !strings.HasSuffix(rest, "/") {
		for _, section := range []struct{ name, format string }{{"samples.json", ".json"}, {"samples.md", ".md"}} {
			if prefix, sectionSuffix, index, found := findLastRestSection(rest, section.name); found && sectionSuffix == "" {
				if !foundSamples || index > samplesIndex {
					samplesPrefix, samplesSuffix, samplesIndex, foundSamples = prefix, "", index, true
					format = section.format
				}
				break
			}
		}
	}

	isArtifactRoute := hasQueryArtifact || (foundArtifacts && (!foundSamples || artifactsIndex > samplesIndex))
	if isArtifactRoute {
		var evalID string
		if queryEval != "" {
			evalID = queryEval
		} else if foundArtifacts {
			trimmedEval := strings.TrimPrefix(artifactsPrefix, "/")
			if unescaped, err := url.PathUnescape(trimmedEval); err == nil {
				evalID = unescaped
			} else {
				evalID = trimmedEval
			}
		}
		if evalID == "" {
			return parsedRunEvalRoute{}, false
		}

		var artifactName string
		invalidArtifactName := false
		if hasQueryArtifact {
			artifactName = queryArtifact
		} else if foundArtifacts {
			if unescaped, err := url.PathUnescape(artifactsSuffix); err == nil {
				artifactName = unescaped
			} else {
				invalidArtifactName = true
			}
		}
		return parsedRunEvalRoute{
			kind:                runEvalRouteArtifact,
			evalID:              evalID,
			artifactName:        artifactName,
			invalidArtifactName: invalidArtifactName,
		}, true
	}

	var evalID, sampleID string
	if queryEval != "" {
		evalID = queryEval
	} else if foundSamples {
		trimmedEval := strings.TrimPrefix(samplesPrefix, "/")
		if unescaped, err := url.PathUnescape(trimmedEval); err == nil {
			evalID = unescaped
		} else {
			evalID = trimmedEval
		}
	}

	if querySample != "" {
		sampleID = querySample
	} else if foundSamples && samplesSuffix != "" {
		trimmedSample := strings.TrimSuffix(samplesSuffix, "/")
		if unescaped, err := url.PathUnescape(trimmedSample); err == nil {
			sampleID = unescaped
		} else {
			sampleID = trimmedSample
		}
		if fragment != "" && !strings.Contains(sampleID, "#") {
			sampleID = sampleID + "#" + fragment
		} else if rawFragment != "" && !strings.Contains(sampleID, "#") {
			sampleID = sampleID + "#" + rawFragment
		}
	}

	if evalID == "" {
		return parsedRunEvalRoute{}, false
	}
	return parsedRunEvalRoute{
		kind:     runEvalRouteSamples,
		evalID:   evalID,
		sampleID: sampleID,
		format:   format,
	}, true
}

func isValidEvalArtifactName(artifactName string) bool {
	if artifactName == "" || artifactName == "." || strings.TrimSpace(artifactName) != artifactName {
		return false
	}
	return artifacts.ValidateSafeComponent("artifact", artifactName) == nil
}

func countValidEvalArtifacts(evalArtifacts []v1alpha1.EvalArtifact) int {
	count := 0
	for _, artifact := range evalArtifacts {
		if isValidEvalArtifactName(artifact.Name) && artifact.Path != "" {
			count++
		}
	}
	return count
}

func buildEvalArtifactRows(
	evalArtifacts []v1alpha1.EvalArtifact,
	ref RepoRef,
	namespace, linkNamespace, runName, evalID string,
	includeLinks bool,
) []EvalArtifactRow {
	if len(evalArtifacts) == 0 {
		return nil
	}
	rows := make([]EvalArtifactRow, 0, len(evalArtifacts))
	for _, artifact := range evalArtifacts {
		if !isValidEvalArtifactName(artifact.Name) || artifact.Path == "" {
			continue
		}
		var link string
		if includeLinks {
			if ref.Host != "" {
				link = repoLink(ref, fmt.Sprintf("/runs/%s/evals/%s/artifacts/%s", runName, url.PathEscape(evalID), url.PathEscape(artifact.Name)), linkNamespace)
			} else {
				link = BuildEvalArtifactLink(namespace, runName, evalID, artifact.Name)
			}
		}
		rows = append(rows, EvalArtifactRow{
			Name:      artifact.Name,
			SizeBytes: artifact.SizeBytes,
			SizeText:  FormatByteSize64(artifact.SizeBytes),
			Link:      link,
		})
	}
	if len(rows) == 0 {
		return nil
	}
	return rows
}

func (s *Server) validateRunArtifactPath(runName, commit, artifactPath, kindLabel string) (int, string) {
	if s.artifactSink == nil {
		return 0, ""
	}
	expectedPrefix := s.artifactSink.ArtifactPrefix(commit)
	if expectedPrefix == "" {
		return 0, ""
	}
	if !strings.HasPrefix(artifactPath, expectedPrefix) {
		storeRoot := strings.TrimSuffix(expectedPrefix, "runs/"+commit+"/")
		if storeRoot != "" && strings.HasPrefix(artifactPath, storeRoot) {
			return http.StatusForbidden, fmt.Sprintf("forbidden: %s does not match run commit prefix", kindLabel)
		}
		return http.StatusNotFound, fmt.Sprintf("artifacts for run %s were stored elsewhere and are not available here", runName)
	}
	relativePath := strings.TrimPrefix(artifactPath, expectedPrefix)
	if strings.Contains(relativePath, "..") || strings.Contains(relativePath, "\\") {
		return http.StatusForbidden, fmt.Sprintf("forbidden: %s does not match run commit prefix", kindLabel)
	}
	return 0, ""
}

func (s *Server) handleRunEvals(w http.ResponseWriter, r *http.Request) {
	ns := r.PathValue("namespace")
	name := r.PathValue("name")
	rest := r.PathValue("rest")

	if !isValidNamespace(ns) || !isValidResourceName(name) {
		httpError(w, http.StatusBadRequest, "invalid route params", "", nil)
		return
	}

	ctx := r.Context()
	var run v1alpha1.Run
	if err := s.readerFor(ns).Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "run not found", "", nil)
			return
		}
		httpError(w, http.StatusInternalServerError, "error loading run", fmt.Sprintf("error loading run %s/%s", ns, name), err)
		return
	}

	ref, ok := targetRepoRef(&run)
	if !ok || ref.IsZero() {
		ref, ok = runRepoRef(&run)
	}
	if ok && !ref.IsZero() {
		escapedPath := r.URL.EscapedPath()
		legacyPrefix := fmt.Sprintf("/runs/%s/%s", url.PathEscape(ns), url.PathEscape(name))
		suffix := strings.TrimPrefix(escapedPath, legacyPrefix)
		if !strings.HasPrefix(suffix, "/evals") {
			suffix = "/evals"
			if rest != "" {
				suffix += "/" + rest
			}
		}
		target := s.redirectURLWithQuery(ref.Path()+"/runs/"+name+suffix, r, ns)
		http.Redirect(w, r, target, http.StatusPermanentRedirect)
		return
	}

	parsedRoute, ok := parseRunEvalRest(rest, r.URL.Query(), r.URL.Fragment, r.URL.RawFragment)
	if !ok || parsedRoute.evalID == "" {
		httpError(w, http.StatusNotFound, "not found", "", nil)
		return
	}

	s.renderRunEvals(w, r, &run, ns, RepoRef{}, parsedRoute)
}

func (s *Server) handleRepoRunEvals(w http.ResponseWriter, r *http.Request) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	name := r.PathValue("name")
	rest := r.PathValue("rest")

	if !isValidResourceName(name) {
		httpError(w, http.StatusBadRequest, "invalid route params", "", nil)
		return
	}

	parsedRoute, ok := parseRunEvalRest(rest, r.URL.Query(), r.URL.Fragment, r.URL.RawFragment)
	if !ok || parsedRoute.evalID == "" {
		httpError(w, http.StatusNotFound, "not found", "", nil)
		return
	}

	ns, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	ctx := r.Context()
	var run v1alpha1.Run
	if err := s.readerFor(ns).Get(ctx, types.NamespacedName{Namespace: ns, Name: name}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "run not found", "", nil)
			return
		}
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden", fmt.Sprintf("access to run %s/%s denied", ns, name), err)
			return
		}
		httpError(w, http.StatusInternalServerError, "failed to get run", fmt.Sprintf("failed to get run %s/%s", ns, name), err)
		return
	}

	runBelongs := runBelongsToRepo(&run, ref)
	if !runBelongs {
		var compList v1alpha1.ComparisonList
		if err := s.readerFor(ns).List(ctx, &compList, client.InNamespace(ns)); err != nil {
			scoped.Log(ctx).Error(err, "failed to list comparisons for run repo fallback", "namespace", ns)
		}
		runBelongs = runBelongsToRepo(&run, ref, compList.Items...)
	}
	if !runBelongs {
		httpError(w, http.StatusNotFound, "run not found", fmt.Sprintf("run %s/%s does not belong to repo %s", ns, name, ref), nil)
		return
	}

	s.renderRunEvals(w, r, &run, ns, ref, parsedRoute)
}

func (s *Server) serveEvalArtifact(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, namespace, evalID, artifactName string, invalidArtifactName bool) {
	if invalidArtifactName || !isValidEvalArtifactName(artifactName) {
		httpError(w, http.StatusBadRequest, "invalid artifact name", "", nil)
		return
	}

	var matchedEval *v1alpha1.EvalStatus
	for i := range run.Status.Evals {
		if run.Status.Evals[i].ID == evalID {
			matchedEval = &run.Status.Evals[i]
			break
		}
	}
	if matchedEval == nil {
		httpError(w, http.StatusNotFound, "eval artifact not found", "", nil)
		return
	}

	var matchedArtifact *v1alpha1.EvalArtifact
	for i := range matchedEval.Artifacts {
		if matchedEval.Artifacts[i].Name == artifactName && matchedEval.Artifacts[i].Path != "" {
			matchedArtifact = &matchedEval.Artifacts[i]
			break
		}
	}
	if matchedArtifact == nil {
		httpError(w, http.StatusNotFound, "eval artifact not found", "", nil)
		return
	}

	if !s.hasArtifactStorage() {
		httpError(w, http.StatusServiceUnavailable, "artifact storage is not configured", "", nil)
		return
	}

	if statusCode, message := s.validateRunArtifactPath(run.Name, run.Spec.Repo.Commit, matchedArtifact.Path, "artifact path"); statusCode != 0 {
		httpError(w, statusCode, message, "", nil)
		return
	}

	if matchedArtifact.SizeBytes > artifacts.DefaultMaxLoadBytes {
		httpError(w, http.StatusRequestEntityTooLarge, "eval artifact exceeds maximum size limit", "", nil)
		return
	}

	data, err := s.artifactSink.Load(r.Context(), matchedArtifact.Path)
	if err != nil {
		if errors.Is(err, artifacts.ErrNotFound) {
			httpError(w, http.StatusNotFound, "eval artifact not found on storage", "", nil)
			return
		}
		var tooLargeError *artifacts.ArtifactTooLargeError
		if errors.As(err, &tooLargeError) || strings.Contains(err.Error(), "exceeds maximum load size") {
			httpError(w, http.StatusRequestEntityTooLarge, "eval artifact exceeds maximum size limit", "", nil)
			return
		}
		httpError(w, http.StatusBadGateway, "artifact storage unavailable; see UI logs", fmt.Sprintf("storage error loading eval artifact %s", matchedArtifact.Path), err)
		return
	}

	if int64(len(data)) > artifacts.DefaultMaxLoadBytes {
		httpError(w, http.StatusRequestEntityTooLarge, "eval artifact exceeds maximum size limit", "", nil)
		return
	}

	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if disposition := mime.FormatMediaType("inline", map[string]string{"filename": matchedArtifact.Name}); disposition != "" {
		w.Header().Set("Content-Disposition", disposition)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if _, writeError := w.Write(data); writeError != nil {
		scoped.Log(r.Context()).Error(writeError, "error writing eval artifact", "artifact", matchedArtifact.Name, "namespace", namespace, "run", run.Name, "eval", evalID)
	}
}

func (s *Server) renderRunEvals(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, ns string, ref RepoRef, parsedRoute parsedRunEvalRoute) {
	if parsedRoute.kind == runEvalRouteArtifact {
		s.serveEvalArtifact(w, r, run, ns, parsedRoute.evalID, parsedRoute.artifactName, parsedRoute.invalidArtifactName)
		return
	}

	name := run.Name
	evalID := parsedRoute.evalID
	sampleID := parsedRoute.sampleID

	var matchedEval *v1alpha1.EvalStatus
	for i := range run.Status.Evals {
		if run.Status.Evals[i].ID == evalID {
			matchedEval = &run.Status.Evals[i]
			break
		}
	}

	hasExtraArtifacts := matchedEval != nil && countValidEvalArtifacts(matchedEval.Artifacts) > 0
	if matchedEval == nil || (matchedEval.LogPath == "" && (sampleID != "" || !hasExtraArtifacts)) {
		httpError(w, http.StatusNotFound, "log path not found for eval", "", nil)
		return
	}

	commit := run.Spec.Repo.Commit
	if matchedEval.LogPath != "" {
		if statusCode, message := s.validateRunArtifactPath(name, commit, matchedEval.LogPath, "log path"); statusCode != 0 {
			httpError(w, statusCode, message, "", nil)
			return
		}
	}

	linkNS := s.linkNamespace(ns)
	artifactRows := buildEvalArtifactRows(matchedEval.Artifacts, ref, ns, linkNS, name, evalID, s.hasArtifactStorage())
	requestedBranch := strings.TrimSpace(r.URL.Query().Get("branch"))
	overviewLink, evalDetailPageLink, runDetailLink, samplesListLink := evalSamplesBreadcrumbLinks(ref, run, evalID, requestedBranch, linkNS)
	activeTab := NavTabRuns
	if ref.Host != "" {
		activeTab = NavTabEvals
	}

	if !s.hasArtifactStorage() {
		scoped.Log(r.Context()).Info("artifact storage not configured for UI", "namespace", ns, "run", name, "eval", evalID)
		if sampleID == "" {
			if parsedRoute.format != "" {
				httpError(w, http.StatusServiceUnavailable, "artifact storage is not configured", "", nil)
				return
			}
			view := EvalSamplesListView{
				ActiveTab:      activeTab,
				Repo:           ref,
				Namespace:      ns,
				LinkNamespace:  linkNS,
				OverviewLink:   overviewLink,
				EvalDetailLink: evalDetailPageLink,
				RunLink:        runDetailLink,
				RunName:        name,
				EvalID:         evalID,
				EscapedEvalID:  url.PathEscape(evalID),
				Phase:          matchedEval.Phase,
				PhaseChip:      evalPhaseChipClass(matchedEval.Phase),
				EvalMessage:    matchedEval.Message,
				Commit:         ShortCommit(commit),
				Model:          run.Spec.Model,
				LogPath:        matchedEval.LogPath,
				Artifacts:      artifactRows,
				StorageMessage: "artifact storage is not configured for the UI; set artifactBucket or artifactDir in eval-runner-config",
				ArtifactFooter: FormatArtifactFooter(s.ArtifactSink()),
				Version:        s.cfg.Version,
			}
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			if err := tmplEvalSamplesList.Execute(w, view); err != nil {
				httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
			}
			return
		}
		if inferredSampleTranscriptFormat(parsedRoute.format, sampleID, r.URL.Path, r.URL.Query().Get("sample") != "") != "" {
			httpError(w, http.StatusServiceUnavailable, "artifact storage is not configured", "", nil)
			return
		}
		var evalLogsLink string
		if len(artifactRows) > 0 {
			if ref.Host != "" {
				evalLogsLink = repoLink(ref, fmt.Sprintf("/runs/%s/evals/%s/samples", name, url.PathEscape(evalID)), linkNS) + "#logs-artifacts"
			} else {
				evalLogsLink = BuildEvalSamplesListLink(ns, name, evalID) + "#logs-artifacts"
			}
		}
		view := SampleTranscriptView{
			ActiveTab:       activeTab,
			Repo:            ref,
			Namespace:       ns,
			LinkNamespace:   linkNS,
			OverviewLink:    overviewLink,
			EvalDetailLink:  evalDetailPageLink,
			RunLink:         runDetailLink,
			SamplesLink:     samplesListLink,
			RunName:         name,
			EvalID:          evalID,
			EscapedEvalID:   url.PathEscape(evalID),
			SampleID:        sampleID,
			EscapedSampleID: url.PathEscape(sampleID),
			LogPath:         matchedEval.LogPath,
			EvalLogsLink:    evalLogsLink,
			Artifacts:       artifactRows,
			StorageMessage:  "artifact storage is not configured for the UI; set artifactBucket or artifactDir in eval-runner-config",
			ArtifactFooter:  FormatArtifactFooter(s.ArtifactSink()),
			Version:         s.cfg.Version,
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmplSampleTranscript.Execute(w, view); err != nil {
			httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
		}
		return
	}

	if sampleID == "" {
		s.renderEvalSamplesList(w, r, ns, ref, run, matchedEval, commit, run.Spec.Model, parsedRoute.format, artifactRows)
		return
	}
	s.renderSampleTranscript(w, r, ns, ref, run, matchedEval, sampleID, parsedRoute.format, artifactRows)
}

// Eval samples list size guards.
const (
	pageSize              = 200
	maxSampleTooltipBytes = 512
)

func evalSamplesListURL(ref RepoRef, ns, linkNS, runName, evalID, suffix, requestedBranch string, page int) string {
	var rawURL string
	if ref.Host != "" {
		samplesPath := fmt.Sprintf("/runs/%s/evals/%s/samples%s", runName, url.PathEscape(evalID), suffix)
		if requestedBranch != "" {
			samplesPath += "?branch=" + url.QueryEscape(requestedBranch)
		}
		rawURL = repoLink(ref, samplesPath, linkNS)
	} else {
		rawURL = BuildEvalSamplesListLink(ns, runName, evalID) + suffix
	}
	if page > 1 {
		rawURL = withQueryParam(rawURL, "page", strconv.Itoa(page))
	}
	return rawURL
}

func (s *Server) renderEvalSamplesList(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, run *v1alpha1.Run, matchedEval *v1alpha1.EvalStatus, commit, model, format string, artifactRows []EvalArtifactRow) {
	ctx := r.Context()
	linkNS := s.linkNamespace(ns)
	name := run.Name
	evalID := matchedEval.ID
	logPath := matchedEval.LogPath
	logHash := matchedEval.LogHash
	requestedBranch := strings.TrimSpace(r.URL.Query().Get("branch"))
	wantJSON := format == ".json"
	wantMarkdown := format == ".md"
	overviewLink, evalDetailPageLink, runDetailLink, _ := evalSamplesBreadcrumbLinks(ref, run, evalID, requestedBranch, linkNS)
	activeTab := NavTabRuns
	if ref.Host != "" {
		activeTab = NavTabEvals
	}
	view := EvalSamplesListView{
		ActiveTab:      activeTab,
		Repo:           ref,
		Namespace:      ns,
		LinkNamespace:  linkNS,
		OverviewLink:   overviewLink,
		EvalDetailLink: evalDetailPageLink,
		RunLink:        runDetailLink,
		RunName:        name,
		EvalID:         evalID,
		EscapedEvalID:  url.PathEscape(evalID),
		Phase:          matchedEval.Phase,
		PhaseChip:      evalPhaseChipClass(matchedEval.Phase),
		EvalMessage:    matchedEval.Message,
		ErrorSamples:   matchedEval.ErrorSamples,
		ErrorSummary:   matchedEval.ErrorSummary,
		Commit:         ShortCommit(commit),
		Model:          model,
		LogPath:        logPath,
		Artifacts:      artifactRows,
		ArtifactFooter: FormatArtifactFooter(s.ArtifactSink()),
		Version:        s.cfg.Version,
	}
	renderView := func(page int) {
		htmlURL := evalSamplesListURL(ref, ns, linkNS, name, evalID, "", requestedBranch, page)
		view.JSONLink = evalSamplesListURL(ref, ns, linkNS, name, evalID, ".json", requestedBranch, page)
		view.MarkdownLink = evalSamplesListURL(ref, ns, linkNS, name, evalID, ".md", requestedBranch, page)
		if wantJSON {
			writeDetailJSON(w, r, view)
			return
		}
		if wantMarkdown {
			w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
			w.Header().Set("X-Content-Type-Options", "nosniff")
			w.WriteHeader(http.StatusOK)
			if _, err := io.WriteString(w, RenderEvalSamplesListMarkdown(view, htmlURL)); err != nil {
				scoped.Log(ctx).Error(err, "failed to write eval samples list markdown", "namespace", ns, "run", name, "eval", evalID)
			}
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmplEvalSamplesList.Execute(w, view); err != nil {
			httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
		}
	}

	if logPath == "" {
		view.NoResultsMessage = "No evaluation results log recorded for this eval."
		renderView(1)
		return
	}

	samples, failureReason, err := s.loadInspectSamples(ctx, logPath, logHash)
	isFallback := false
	var summaryError error
	if failureReason != inspectFailureNone {
		scoped.Log(ctx).Error(err, "failed to load eval log", "namespace", ns, "run", name, "eval", evalID, "path", logPath, "hash", logHash, "reason", failureReason)
		// Fallback to summary.json when the full log could not be parsed, or could not be loaded.
		var summarySamples []artifacts.ParsedInspectSample
		var samplesTruncated bool
		summarySamples, samplesTruncated, summaryError = s.loadTaskSamplesFromSummary(ctx, logPath, name, logHash)
		if summaryError == nil && len(summarySamples) > 0 {
			samples = summarySamples
			err = nil
			isFallback = true

			prefix := "Showing sample outcomes from summary.json"
			if samplesTruncated {
				prefix = "This eval evaluated more than 10,000 samples. Showing the first 10,000 samples from summary.json"
			}

			var reasonStr string
			switch failureReason {
			case inspectFailureUnparsable:
				reasonStr = "the evaluation log could not be parsed"
			default:
				reasonStr = "the evaluation log could not be loaded"
			}

			view.WarningMessage = fmt.Sprintf("%s; transcripts unavailable: %s", prefix, reasonStr)
			view.WarningLogPath = logPath
			view.WarningLogURL = FormatLogURL(logPath)
		} else if errors.Is(summaryError, errSummaryMismatch) {
			scoped.Log(ctx).Error(summaryError, "refusing fallback summary.json", "namespace", ns, "run", name, "eval", evalID, "path", logPath)
		}
	}
	if !isFallback {
		if loadErrorMessage := evalLogMismatchMessage(failureReason, err, summaryError, "Sample details"); loadErrorMessage != "" {
			if format != "" {
				httpError(w, http.StatusNotFound, "samples unavailable: log could not be loaded", "", nil)
				return
			}
			view.LoadErrorMessage = loadErrorMessage
			w.Header().Set("Content-Type", "text/html; charset=utf-8")
			if renderErr := tmplEvalSamplesList.Execute(w, view); renderErr != nil {
				httpError(w, http.StatusInternalServerError, "template render error", "template render error", renderErr)
			}
			return
		}
	}
	if !isFallback && failureReason == inspectFailureUnparsable {
		if format != "" {
			httpError(w, http.StatusNotFound, "samples unavailable: log could not be parsed", "", nil)
			return
		}
		view.IsTruncatedLog = true
		view.TruncatedMessage = "The evaluation log could not be parsed. Sample details cannot be displayed."
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmplEvalSamplesList.Execute(w, view); err != nil {
			httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
		}
		return
	}
	if err != nil {
		if errors.Is(err, artifacts.ErrNotFound) {
			if len(artifactRows) > 0 {
				view.NoResultsMessage = "The evaluation results log was not found in storage."
				renderView(1)
				return
			}
			httpError(w, http.StatusNotFound, "eval log not found on storage", "", nil)
			return
		}
		httpError(w, http.StatusBadGateway, "artifact storage unavailable; see UI logs", "", nil)
		return
	}

	if format == "" && r.URL.Query().Get("view") == "transcript" && !isFallback && len(samples) == 1 && samples[0].ID != "" {
		var sampleLink string
		if ref.Host != "" {
			suffix := fmt.Sprintf("/runs/%s/evals/%s/samples/%s", name, url.PathEscape(evalID), url.PathEscape(samples[0].ID))
			if requestedBranch != "" {
				suffix += "?branch=" + url.QueryEscape(requestedBranch)
			}
			sampleLink = repoLink(ref, suffix, linkNS)
		} else {
			sampleLink = BuildEvalSampleLink(ns, name, evalID, samples[0].ID)
		}
		http.Redirect(w, r, sampleLink, http.StatusFound)
		return
	}

	totalSamples := len(samples)
	view.TotalSamples = totalSamples

	pageQuery := r.URL.Query().Get("page")
	page := 1
	hasExplicitPage := false
	if pageQuery != "" {
		if p, err := strconv.Atoi(pageQuery); err == nil && p >= 1 {
			page = p
			hasExplicitPage = true
		}
	}

	totalPages := 1
	if totalSamples > 0 {
		totalPages = int(math.Ceil(float64(totalSamples) / float64(pageSize)))
	}
	if page > totalPages {
		page = totalPages
	}

	view.Page = page
	view.PageSize = pageSize
	view.TotalPages = totalPages

	startIdx := (page - 1) * pageSize
	endIdx := startIdx + pageSize
	if wantMarkdown && !hasExplicitPage {
		startIdx = 0
		endIdx = totalSamples
		view.TotalPages = 1
	}
	if endIdx > totalSamples {
		endIdx = totalSamples
	}
	if startIdx > endIdx {
		startIdx = endIdx
	}

	view.ShowingStart = startIdx + 1
	if totalSamples == 0 {
		view.ShowingStart = 0
	}
	view.ShowingEnd = endIdx

	var baseLink string
	if ref.Host != "" {
		baseLink = repoLink(ref, fmt.Sprintf("/runs/%s/evals/%s/samples", name, url.PathEscape(evalID)), linkNS)
	} else {
		baseLink = BuildEvalSamplesListLink(ns, name, evalID)
	}
	if page > 1 {
		view.HasPrev = true
		view.PrevLink = fmt.Sprintf("%s?page=%d", baseLink, page-1)
	}
	if page < totalPages {
		view.HasNext = true
		view.NextLink = fmt.Sprintf("%s?page=%d", baseLink, page+1)
	}

	var sampleRows []EvalSampleRow
	usedAnchors := make(map[string]struct{}, endIdx-startIdx)
	for index, sRecord := range samples[startIdx:endIdx] {
		statusClass := "neutral"
		if sRecord.Status == "pass" {
			statusClass = "good"
		} else if sRecord.Status == "fail" || sRecord.Status == "error" || sRecord.Error != "" {
			statusClass = "bad"
		}

		// In summary.json fallback mode the transcript cannot render, so do not link to it.
		var sampleLink string
		if !isFallback {
			if ref.Host != "" {
				sampleSuffix := fmt.Sprintf("/runs/%s/evals/%s/samples/%s", name, url.PathEscape(evalID), url.PathEscape(sRecord.ID))
				if requestedBranch != "" {
					sampleSuffix += "?branch=" + url.QueryEscape(requestedBranch)
				}
				sampleLink = repoLink(ref, sampleSuffix, linkNS)
			} else {
				sampleLink = BuildEvalSampleLink(ns, name, evalID, sRecord.ID)
			}
		}

		var latencySeconds *float64
		if sRecord.Latency != nil {
			seconds := *sRecord.Latency
			latencySeconds = &seconds
		}
		var tokens *v1alpha1.EvalTokens
		if sRecord.TotalTokens > 0 || sRecord.InputTokens > 0 || sRecord.OutputTokens > 0 {
			tokens = &v1alpha1.EvalTokens{
				Input:  sRecord.InputTokens,
				Output: sRecord.OutputTokens,
				Total:  sRecord.TotalTokens,
			}
		}

		sampleRows = append(sampleRows, EvalSampleRow{
			ID:                 sRecord.ID,
			EscapedID:          url.PathEscape(sRecord.ID),
			AnchorID:           assignSampleAnchorID(sRecord.ID, startIdx+index+1, usedAnchors),
			Score:              sRecord.ScoreStr,
			Status:             sRecord.Status,
			StatusClass:        statusClass,
			Error:              TruncateFieldBytes(sRecord.Error, maxSampleTooltipBytes),
			ErrorPreview:       TruncateRunes(sRecord.Error, sampleNotePreviewRunes),
			InputPreview:       TruncateRunes(sRecord.Input, 200),
			OutputPreview:      TruncateRunes(sRecord.Output, 200),
			Target:             TruncateFieldBytes(sRecord.Target, maxSampleTooltipBytes),
			TargetPreview:      TruncateRunes(sRecord.Target, sampleNotePreviewRunes),
			Explanation:        TruncateFieldBytes(sRecord.Explanation, maxSampleTooltipBytes),
			ExplanationPreview: TruncateRunes(sRecord.Explanation, sampleNotePreviewRunes),
			LatencyStr:         FormatLatency(sRecord.Latency),
			LatencySeconds:     latencySeconds,
			TokensStr:          FormatTokens(sRecord.TotalTokens),
			Tokens:             tokens,
			Link:               sampleLink,
		})
	}
	view.Samples = sampleRows
	renderView(page)
}

// Transcript size guards.
const (
	maxEvents                       = 500
	maxMessageBytes                 = 16 * 1024
	maxTranscriptFieldBytes         = 16 * 1024
	atifTrajectoryArtifactSuffix    = ".atif.jsonl"
	canonicalATIFTrajectoryArtifact = "trajectory.atif.jsonl"
)

// findATIFTrajectoryArtifact selects the eval-level ATIF v2.0 trajectory artifact,
// preferring the canonical trajectory.atif.jsonl name over other *.atif.jsonl files.
func findATIFTrajectoryArtifact(evalArtifacts []v1alpha1.EvalArtifact) *v1alpha1.EvalArtifact {
	var fallback *v1alpha1.EvalArtifact
	for i := range evalArtifacts {
		artifact := &evalArtifacts[i]
		if !isValidEvalArtifactName(artifact.Name) || artifact.Path == "" {
			continue
		}
		lowerName := strings.ToLower(artifact.Name)
		if lowerName == canonicalATIFTrajectoryArtifact {
			return artifact
		}
		if fallback == nil && len(lowerName) > len(atifTrajectoryArtifactSuffix) && strings.HasSuffix(lowerName, atifTrajectoryArtifactSuffix) {
			fallback = artifact
		}
	}
	return fallback
}

// loadATIFTranscriptRows loads and converts an eval's ATIF v2.0 trajectory artifact
// into transcript rows, enforcing commit-prefix path validation and DefaultMaxLoadBytes
// limits and returning nil so callers gracefully fall back on any error.
func (s *Server) loadATIFTranscriptRows(ctx context.Context, run *v1alpha1.Run, matchedEval *v1alpha1.EvalStatus) []artifacts.InspectTranscriptRow {
	if !s.hasArtifactStorage() || run == nil || matchedEval == nil {
		return nil
	}
	artifact := findATIFTrajectoryArtifact(matchedEval.Artifacts)
	if artifact == nil {
		return nil
	}
	logger := scoped.Log(ctx)
	if statusCode, message := s.validateRunArtifactPath(run.Name, run.Spec.Repo.Commit, artifact.Path, "artifact path"); statusCode != 0 {
		logger.Info("skipping ATIF trajectory artifact", "artifact", artifact.Name, "namespace", run.Namespace, "run", run.Name, "eval", matchedEval.ID, "path", artifact.Path, "reason", message)
		return nil
	}
	if artifact.SizeBytes > artifacts.DefaultMaxLoadBytes {
		logger.Info("skipping oversized ATIF trajectory artifact", "artifact", artifact.Name, "namespace", run.Namespace, "run", run.Name, "eval", matchedEval.ID, "sizeBytes", artifact.SizeBytes, "maxBytes", artifacts.DefaultMaxLoadBytes)
		return nil
	}
	data, err := s.artifactSink.Load(ctx, artifact.Path)
	if err != nil {
		logger.Error(err, "failed to load ATIF trajectory artifact", "artifact", artifact.Name, "namespace", run.Namespace, "run", run.Name, "eval", matchedEval.ID, "path", artifact.Path)
		return nil
	}
	if int64(len(data)) > artifacts.DefaultMaxLoadBytes {
		logger.Info("skipping oversized ATIF trajectory artifact", "artifact", artifact.Name, "namespace", run.Namespace, "run", run.Name, "eval", matchedEval.ID, "sizeBytes", len(data), "maxBytes", artifacts.DefaultMaxLoadBytes)
		return nil
	}
	document, err := artifacts.ParseATIFTrajectories(bytes.NewReader(data))
	if err != nil {
		logger.Error(err, "failed to parse ATIF trajectory artifact", "artifact", artifact.Name, "namespace", run.Namespace, "run", run.Name, "eval", matchedEval.ID, "path", artifact.Path)
		return nil
	}
	atifRows := artifacts.ATIFDocumentToTranscript(document)
	if len(atifRows) == 0 {
		return nil
	}
	rows := make([]artifacts.InspectTranscriptRow, len(atifRows))
	for i, row := range atifRows {
		rows[i] = artifacts.InspectTranscriptRow{
			Kind:    row.Kind,
			Content: row.Content,
		}
	}
	return rows
}

func sampleTranscriptURL(ref RepoRef, ns, linkNS, runName, evalID, sampleID, suffix, requestedBranch string) string {
	if ref.Host != "" {
		samplePath := fmt.Sprintf("/runs/%s/evals/%s/samples/%s%s", runName, url.PathEscape(evalID), url.PathEscape(sampleID), suffix)
		if requestedBranch != "" {
			samplePath += "?branch=" + url.QueryEscape(requestedBranch)
		}
		return repoLink(ref, samplePath, linkNS)
	}
	return BuildEvalSampleLink(ns, runName, evalID, sampleID) + suffix
}

// inferredSampleTranscriptFormat detects .json or .md requests for early 503/404 paths before
// sample IDs are loaded; the success path checks exact sample IDs before stripping the suffix.
func inferredSampleTranscriptFormat(explicitFormat, sampleID, rawPath string, hasQuerySample bool) string {
	if explicitFormat != "" {
		return explicitFormat
	}
	if strings.HasSuffix(rawPath, "/") || hasQuerySample {
		return ""
	}
	for _, suffix := range []string{".json", ".md"} {
		if trimmed, ok := strings.CutSuffix(sampleID, suffix); ok && trimmed != "" {
			return suffix
		}
	}
	return ""
}

func (s *Server) renderSampleTranscript(w http.ResponseWriter, r *http.Request, ns string, ref RepoRef, run *v1alpha1.Run, matchedEval *v1alpha1.EvalStatus, sampleID, explicitFormat string, artifactRows []EvalArtifactRow) {
	ctx := r.Context()
	linkNS := s.linkNamespace(ns)
	name := run.Name
	evalID := matchedEval.ID
	logPath := matchedEval.LogPath
	logHash := matchedEval.LogHash
	requestedBranch := strings.TrimSpace(r.URL.Query().Get("branch"))
	hasQuerySample := r.URL.Query().Get("sample") != ""
	requestedFormat := inferredSampleTranscriptFormat(explicitFormat, sampleID, r.URL.Path, hasQuerySample)
	overviewLink, evalDetailPageLink, runDetailLink, samplesListLink := evalSamplesBreadcrumbLinks(ref, run, evalID, requestedBranch, linkNS)
	activeTab := NavTabRuns
	if ref.Host != "" {
		activeTab = NavTabEvals
	}
	var evalLogsLink string
	if len(artifactRows) > 0 {
		if ref.Host != "" {
			logsSuffix := fmt.Sprintf("/runs/%s/evals/%s/samples", name, url.PathEscape(evalID))
			if requestedBranch != "" {
				logsSuffix += "?branch=" + url.QueryEscape(requestedBranch)
			}
			evalLogsLink = repoLink(ref, logsSuffix, linkNS) + "#logs-artifacts"
		} else {
			evalLogsLink = BuildEvalSamplesListLink(ns, name, evalID) + "#logs-artifacts"
		}
	}
	view := SampleTranscriptView{
		ActiveTab:       activeTab,
		Repo:            ref,
		Namespace:       ns,
		LinkNamespace:   linkNS,
		OverviewLink:    overviewLink,
		EvalDetailLink:  evalDetailPageLink,
		RunLink:         runDetailLink,
		SamplesLink:     samplesListLink,
		RunName:         name,
		EvalID:          evalID,
		EscapedEvalID:   url.PathEscape(evalID),
		SampleID:        sampleID,
		EscapedSampleID: url.PathEscape(sampleID),
		LogPath:         logPath,
		EvalLogsLink:    evalLogsLink,
		Artifacts:       artifactRows,
		ArtifactFooter:  FormatArtifactFooter(s.ArtifactSink()),
		Version:         s.cfg.Version,
	}

	samples, failureReason, err := s.loadInspectSamples(ctx, logPath, logHash)
	var summaryError error
	if failureReason != inspectFailureNone {
		scoped.Log(ctx).Error(err, "failed to load eval log", "namespace", ns, "run", name, "eval", evalID, "path", logPath, "hash", logHash, "reason", failureReason)
		var summarySamples []artifacts.ParsedInspectSample
		summarySamples, _, summaryError = s.loadTaskSamplesFromSummary(ctx, logPath, name, logHash)
		if summaryError == nil && len(summarySamples) > 0 {
			var publicMsg string
			switch failureReason {
			case inspectFailureUnparsable:
				publicMsg = "transcript unavailable: log could not be parsed"
			default:
				publicMsg = "transcript unavailable: log could not be loaded"
			}
			httpError(w, http.StatusNotFound, publicMsg, "", nil)
			return
		}
		if errors.Is(summaryError, errSummaryMismatch) {
			scoped.Log(ctx).Error(summaryError, "refusing fallback summary.json", "namespace", ns, "run", name, "eval", evalID, "path", logPath)
		}
	}
	if loadErrorMessage := evalLogMismatchMessage(failureReason, err, summaryError, "Transcript details"); loadErrorMessage != "" {
		if requestedFormat != "" {
			httpError(w, http.StatusNotFound, "transcript unavailable: log could not be loaded", "", nil)
			return
		}
		view.LoadErrorMessage = loadErrorMessage
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if renderErr := tmplSampleTranscript.Execute(w, view); renderErr != nil {
			httpError(w, http.StatusInternalServerError, "template render error", "template render error", renderErr)
		}
		return
	}
	if failureReason == inspectFailureUnparsable {
		if requestedFormat != "" {
			httpError(w, http.StatusNotFound, "transcript unavailable: log could not be parsed", "", nil)
			return
		}
		view.IsTruncatedLog = true
		view.TruncatedMessage = "The evaluation log could not be parsed. Transcript details cannot be displayed."
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		if err := tmplSampleTranscript.Execute(w, view); err != nil {
			httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
		}
		return
	}
	if err != nil {
		if errors.Is(err, artifacts.ErrNotFound) {
			httpError(w, http.StatusNotFound, "eval log not found on storage", "", nil)
			return
		}
		httpError(w, http.StatusBadGateway, "artifact storage unavailable; see UI logs", "", nil)
		return
	}

	findSample := func(id string) *artifacts.ParsedInspectSample {
		for i := range samples {
			if samples[i].ID == id {
				return &samples[i]
			}
		}
		return nil
	}
	matchedSample := findSample(sampleID)
	resolvedFormat := explicitFormat
	if matchedSample == nil && resolvedFormat == "" && !strings.HasSuffix(r.URL.Path, "/") && !hasQuerySample {
		for _, suffix := range []string{".json", ".md"} {
			if trimmed, ok := strings.CutSuffix(sampleID, suffix); ok && trimmed != "" {
				if candidate := findSample(trimmed); candidate != nil {
					matchedSample = candidate
					sampleID = trimmed
					resolvedFormat = suffix
				}
				break
			}
		}
	}

	if matchedSample == nil {
		httpError(w, http.StatusNotFound, "sample not found", "", nil)
		return
	}
	view.SampleID = sampleID
	view.EscapedSampleID = url.PathEscape(sampleID)

	statusClass := "neutral"
	statusUpper := "UNKNOWN"
	if matchedSample.Status == "pass" {
		statusClass = "good"
		statusUpper = "PASS"
	} else if matchedSample.Status == "error" || (matchedSample.Status != "fail" && matchedSample.Error != "") {
		statusClass = "bad"
		statusUpper = "ERROR"
	} else if matchedSample.Status == "fail" {
		statusClass = "bad"
		statusUpper = "FAIL"
	}

	view.Score = matchedSample.ScoreStr
	if len(matchedSample.Scores) > 0 {
		scores := make([]SampleScorerRow, 0, len(matchedSample.Scores))
		for _, scorer := range matchedSample.Scores {
			scoreText := scorer.ScoreStr
			if scoreText == "" {
				scoreText = "—"
			}
			scores = append(scores, SampleScorerRow{
				Name:        scorer.Name,
				Score:       scoreText,
				Explanation: TruncateFieldBytes(scorer.Explanation, maxTranscriptFieldBytes),
				Primary:     scorer.Primary,
			})
		}
		view.Scores = scores
	}
	view.Status = matchedSample.Status
	view.StatusUpper = statusUpper
	view.StatusClass = statusClass
	view.Error = TruncateFieldBytes(matchedSample.Error, maxTranscriptFieldBytes)
	view.LatencyStr = FormatLatency(matchedSample.Latency)
	if matchedSample.Latency != nil {
		latencySeconds := *matchedSample.Latency
		view.LatencySeconds = &latencySeconds
	}
	view.TokensStr = FormatTokens(matchedSample.TotalTokens)
	if matchedSample.TotalTokens > 0 || matchedSample.InputTokens > 0 || matchedSample.OutputTokens > 0 {
		view.Tokens = &v1alpha1.EvalTokens{
			Input:  matchedSample.InputTokens,
			Output: matchedSample.OutputTokens,
			Total:  matchedSample.TotalTokens,
		}
	}
	view.Target = TruncateFieldBytes(matchedSample.Target, maxTranscriptFieldBytes)
	view.Explanation = TruncateFieldBytes(matchedSample.Explanation, maxTranscriptFieldBytes)

	rows := matchedSample.Transcript
	// EvalStatus.Artifacts is eval-scoped rather than sample-scoped, so only
	// attach an eval-level ATIF trajectory when the eval has a single sample.
	if len(samples) == 1 {
		if atifRows := s.loadATIFTranscriptRows(ctx, run, matchedEval); len(atifRows) > 0 {
			rows = atifRows
		}
	}

	totalEvents := len(rows)
	view.TotalEvents = totalEvents

	if len(rows) > maxEvents {
		rows = rows[:maxEvents]
		view.IsEventsTruncated = true
		view.EventsTruncatedMessage = fmt.Sprintf("[Transcript truncated: showing first %d of %d events]", maxEvents, totalEvents)
	}

	lastAssistantIdx := -1
	for i, r := range rows {
		if r.Kind == "assistant" {
			lastAssistantIdx = i
		}
	}

	htmlURL := sampleTranscriptURL(ref, ns, linkNS, name, evalID, sampleID, "", requestedBranch)
	view.JSONLink = sampleTranscriptURL(ref, ns, linkNS, name, evalID, sampleID, ".json", requestedBranch)
	view.MarkdownLink = sampleTranscriptURL(ref, ns, linkNS, name, evalID, sampleID, ".md", requestedBranch)
	view.ExpandAll = strings.EqualFold(strings.TrimSpace(r.URL.Query().Get("expand")), "all")
	view.CollapseAllLink = htmlURL
	view.ExpandAllLink = withQueryParam(htmlURL, "expand", "all")

	var rowViews []TranscriptRowView
	for i, r := range rows {
		class := ""
		switch r.Kind {
		case "tool", "tool_call":
			class = "tool"
		case "assistant":
			if matchedSample.Status == "fail" && i == lastAssistantIdx {
				class = "bad"
			}
		}
		rowViews = append(rowViews, NewTranscriptRowView(r.Kind, class, TruncateMessageBytes(r.Content, maxMessageBytes)))
	}
	view.Rows = rowViews

	switch resolvedFormat {
	case ".json":
		writeDetailJSON(w, r, view)
		return
	case ".md":
		markdown := RenderSampleTranscriptMarkdown(view, htmlURL)
		w.Header().Set("Content-Type", "text/markdown; charset=utf-8")
		w.Header().Set("X-Content-Type-Options", "nosniff")
		w.WriteHeader(http.StatusOK)
		if _, err := io.WriteString(w, markdown); err != nil {
			scoped.Log(ctx).Error(err, "failed to write sample transcript markdown", "namespace", ns, "run", name, "eval", evalID, "sample", sampleID)
		}
		return
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplSampleTranscript.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}
