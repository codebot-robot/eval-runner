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
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
)

const maxRunStatsResponseBytes = 16 << 20 // 16 MiB

func (s *Server) hasRunStats() bool {
	return s.runStatsURL != "" && s.runStatsClient != nil
}

func (s *Server) queryRunStats(ctx context.Context, filter sessionserver.RunStatsFilter) (*sessionserver.RunStatsResponse, error) {
	query := url.Values{}
	for _, pair := range [][2]string{
		{"namespace", filter.Namespace}, {"repository", filter.RepositoryURL},
		{"model", filter.Model}, {"commit", filter.Commit}, {"phase", filter.Phase},
	} {
		if pair[1] != "" {
			query.Set(pair[0], pair[1])
		}
	}
	endpointURL := s.runStatsURL + sessionserver.RunStatsPath
	if encoded := query.Encode(); encoded != "" {
		endpointURL += "?" + encoded
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpointURL, nil)
	if err != nil {
		return nil, fmt.Errorf("creating run stats request for %q: %w", endpointURL, err)
	}
	resp, err := s.runStatsClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("querying run stats %q: %w", endpointURL, err)
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil {
			scoped.Log(ctx).Error(closeErr, "failed to close run stats response body")
		}
	}()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("querying run stats %q: unexpected HTTP status %d", endpointURL, resp.StatusCode)
	}
	var statsResponse sessionserver.RunStatsResponse
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxRunStatsResponseBytes)).Decode(&statsResponse); err != nil {
		return nil, fmt.Errorf("decoding run stats response from %q: %w", endpointURL, err)
	}
	return &statsResponse, nil
}

func repoRefFromURL(rawURL string) (RepoRef, bool) {
	if rawURL == "" {
		return RepoRef{}, false
	}
	if ref, ok := forge.ParseRepoURL(rawURL); ok {
		return ref, true
	}
	return forge.RepoRefFromOwnerName(rawURL)
}

// repoHasNoBaselineRuns reports whether summaries prove ref has no active or terminal baseline
// Runs. Each summary is attributed via TargetRepo before RepositoryURL; if neither resolves to a
// RepoRef, it returns false so callers fall back to full Run label matching.
func repoHasNoBaselineRuns(summaries []sessionserver.RunSummary, ref RepoRef) bool {
	for _, summary := range summaries {
		sourceRef, hasSource := repoRefFromURL(summary.RepositoryURL)
		summaryRef, ok := resolveRunRepoRef(summary.TargetRepo, sourceRef, hasSource)
		if !ok {
			return false
		}
		if !summaryRef.Equal(ref) || !strings.HasPrefix(summary.Name, "base-") {
			continue
		}
		phase := v1alpha1.RunPhase(summary.Phase)
		if phase == v1alpha1.RunPhaseCompleted || phase == v1alpha1.RunPhaseFailed || phase == v1alpha1.RunPhaseRunning {
			return false
		}
	}
	return true
}

func buildEmptyRepoOverviewView(ref RepoRef, namespace, linkNamespace string, params repoOverviewQueryParams) RepoOverviewView {
	branch := params.ExplicitBranch
	if branch == "" {
		branch = defaultRepoBranch
	}
	selectedModel := normalizeOverviewModelParam(params.Model)
	view := RepoOverviewView{
		ActiveTab: NavTabOverview, Repo: ref, Namespace: namespace, LinkNamespace: linkNamespace,
		Branch: branch, ExplicitBranch: params.ExplicitBranch, Model: selectedModel, ExplicitModel: selectedModel,
		Cohort: params.Cohort, IsEmpty: true,
	}
	setRepoOverviewAlternateLinks(&view, params)
	return view
}
