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

package registryportal

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/go-logr/logr"
)

const (
	maxRegistryResponseBytes = 4 << 20
	manifestAcceptHeader     = "application/vnd.oci.image.manifest.v1+json, application/vnd.oci.image.index.v1+json, application/vnd.docker.distribution.manifest.v2+json, application/vnd.docker.distribution.manifest.list.v2+json"
)

// PruneOptions configures tag-retention pruning against a per-repository OCI registry.
type PruneOptions struct {
	KeepRecent    int
	MaxAge        time.Duration
	ProtectedTags map[string]struct{} // "<tag>" or "<repo>:<tag>" entries to always retain.
	HTTPClient    *http.Client
	Now           func() time.Time
	Logger        logr.Logger
}

// PruneSummary reports counts from a tag-retention prune pass.
type PruneSummary struct {
	RepositoriesScanned, TagsScanned, ManifestsDeleted, Skipped, Errors int
}

type inspectedTag struct {
	name, digest string
	created      time.Time
	protected    bool
}

type registryPruner struct {
	baseURL string
	options PruneOptions
	now     time.Time
}

// PruneRegistry deletes stale image manifests over the Docker Registry HTTP v2 API while
// preserving BuildKit cache repositories, protected/recent tags, and shared digests.
func PruneRegistry(ctx context.Context, registryURL string, options PruneOptions) (PruneSummary, error) {
	trimmed := strings.TrimRight(strings.TrimSpace(registryURL), "/")
	parsedURL, err := url.Parse(trimmed)
	if trimmed == "" || err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" {
		return PruneSummary{}, fmt.Errorf("invalid registry URL %q", registryURL)
	}
	if options.KeepRecent < 0 || options.MaxAge < 0 || (options.KeepRecent == 0 && options.MaxAge == 0) {
		return PruneSummary{}, fmt.Errorf("invalid retention policy (KeepRecent=%d, MaxAge=%s)", options.KeepRecent, options.MaxAge)
	}
	if options.HTTPClient == nil {
		options.HTTPClient = &http.Client{Timeout: 30 * time.Second}
	}
	if options.Logger.GetSink() == nil {
		options.Logger = logr.FromContextOrDiscard(ctx)
	}
	now := time.Now()
	if options.Now != nil {
		now = options.Now()
	}
	pruner := &registryPruner{baseURL: parsedURL.String(), options: options, now: now}

	var catalog struct{ Repositories []string }
	if found, err := pruner.getJSONList(ctx, pruner.baseURL+"/v2/_catalog", &catalog); err != nil {
		return PruneSummary{}, fmt.Errorf("listing registry catalog: %w", err)
	} else if !found {
		return PruneSummary{}, fmt.Errorf("listing registry catalog: not found")
	}

	var summary PruneSummary
	var errs []error
	for _, rawRepo := range catalog.Repositories {
		repo := strings.Trim(rawRepo, "/")
		if repo == "" || repo == buildkitcache.CacheRepositoryPrefix || strings.HasPrefix(repo, buildkitcache.CacheRepositoryPrefix+"/") {
			continue
		}
		summary.RepositoriesScanned++
		if repoErr := pruner.pruneRepository(ctx, repo, &summary); repoErr != nil {
			errs = append(errs, repoErr)
		}
	}
	return summary, errors.Join(errs...)
}

func (pruner *registryPruner) pruneRepository(ctx context.Context, repo string, summary *PruneSummary) error {
	repoBase := pruner.baseURL + (&url.URL{Path: "/v2/" + repo}).EscapedPath()
	var tagList struct{ Tags []string }
	if found, err := pruner.getJSONList(ctx, repoBase+"/tags/list", &tagList); err != nil {
		summary.Errors++
		return fmt.Errorf("listing tags for %q: %w", repo, err)
	} else if !found {
		return nil
	}

	var inspected []inspectedTag
	var errs []error
	createdByDigest := map[string]time.Time{}
	for _, tag := range tagList.Tags {
		if tag == "" {
			continue
		}
		summary.TagsScanned++
		digest, created, ok, inspectErr := pruner.inspectTag(ctx, repo, repoBase, tag, createdByDigest)
		if inspectErr != nil {
			summary.Errors++
			errs = append(errs, fmt.Errorf("inspecting %s:%s: %w", repo, tag, inspectErr))
		} else if !ok {
			summary.Skipped++
		} else {
			_, bare := pruner.options.ProtectedTags[tag]
			_, qualified := pruner.options.ProtectedTags[repo+":"+tag]
			inspected = append(inspected, inspectedTag{name: tag, digest: digest, created: created, protected: bare || qualified})
		}
	}
	// Abort deletions if any tag failed inspection so a digest referenced by an uninspected tag is never removed.
	if len(errs) > 0 {
		return errors.Join(errs...)
	}
	for _, digest := range planDeletions(inspected, pruner.options, pruner.now, summary) {
		if _, _, deleted, deleteErr := pruner.do(ctx, http.MethodDelete, repoBase+"/manifests/"+url.PathEscape(digest), ""); deleteErr != nil {
			summary.Errors++
			errs = append(errs, fmt.Errorf("deleting %s@%s: %w", repo, digest, deleteErr))
		} else if deleted {
			summary.ManifestsDeleted++
		}
	}
	return errors.Join(errs...)
}

// planDeletions returns digests safe to delete. Untimestamped tags are kept so unknown manifests
// are never deleted blindly, and digests shared with any retained tag are excluded.
func planDeletions(tags []inspectedTag, options PruneOptions, now time.Time, summary *PruneSummary) []string {
	slices.SortFunc(tags, func(a, b inspectedTag) int {
		if order := b.created.Compare(a.created); order != 0 {
			return order
		}
		return strings.Compare(b.name, a.name)
	})
	retained, cutoff := map[string]struct{}{}, now.Add(-options.MaxAge)
	var candidates []string
	for i, tag := range tags {
		if tag.created.IsZero() {
			retained[tag.digest] = struct{}{}
			if !tag.protected {
				summary.Skipped++
			}
		} else if tag.protected || (options.KeepRecent > 0 && i < options.KeepRecent) || (options.MaxAge > 0 && !tag.created.Before(cutoff)) {
			retained[tag.digest] = struct{}{}
		} else {
			candidates = append(candidates, tag.digest)
		}
	}
	slices.Sort(candidates)
	return slices.DeleteFunc(slices.Compact(candidates), func(digest string) bool { _, kept := retained[digest]; return kept })
}

// getJSONList fetches a single-page registry list and rejects Link rel="next" headers so pruning
// never acts on a truncated catalog or tag list.
func (pruner *registryPruner) getJSONList(ctx context.Context, requestURL string, target any) (bool, error) {
	body, headers, found, err := pruner.do(ctx, http.MethodGet, requestURL, "")
	if err != nil || !found {
		return false, err
	}
	for _, header := range headers.Values("Link") {
		if lower := strings.ToLower(header); strings.Contains(lower, `rel="next"`) || strings.Contains(lower, "rel=next") {
			return false, fmt.Errorf("GET %s returned paginated Link rel=next header", requestURL)
		}
	}
	return true, json.Unmarshal(body, target)
}

func (pruner *registryPruner) inspectTag(ctx context.Context, repo, repoBase, tag string, cache map[string]time.Time) (string, time.Time, bool, error) {
	body, headers, found, err := pruner.do(ctx, http.MethodGet, repoBase+"/manifests/"+url.PathEscape(tag), manifestAcceptHeader)
	if err != nil || !found {
		return "", time.Time{}, false, err
	}
	digest := strings.TrimSpace(headers.Get("Docker-Content-Digest"))
	if digest == "" {
		digest = fmt.Sprintf("sha256:%x", sha256.Sum256(body))
	}
	if created, cached := cache[digest]; cached {
		return digest, created, true, nil
	}
	var manifest struct{ Config struct{ Digest string } }
	var created time.Time
	if err := json.Unmarshal(body, &manifest); err != nil {
		pruner.options.Logger.V(1).Info("retaining tag with unreadable manifest JSON", "repository", repo, "tag", tag, "error", err)
	} else if manifest.Config.Digest != "" {
		blob, _, blobFound, blobErr := pruner.do(ctx, http.MethodGet, repoBase+"/blobs/"+url.PathEscape(manifest.Config.Digest), "")
		if blobErr != nil {
			return "", time.Time{}, false, blobErr
		}
		var cfg struct{ Created string }
		if blobFound {
			if err := json.Unmarshal(blob, &cfg); err != nil {
				pruner.options.Logger.V(1).Info("retaining tag with unreadable config JSON", "repository", repo, "digest", manifest.Config.Digest, "error", err)
			} else if raw := strings.TrimSpace(cfg.Created); raw != "" {
				if parsed, err := time.Parse(time.RFC3339Nano, raw); err != nil {
					pruner.options.Logger.V(1).Info("retaining tag with unparseable created timestamp", "repository", repo, "value", raw, "error", err)
				} else {
					created = parsed
				}
			}
		}
	}
	cache[digest] = created
	return digest, created, true, nil
}

func (pruner *registryPruner) do(ctx context.Context, method, requestURL, accept string) (body []byte, headers http.Header, found bool, err error) {
	req, err := http.NewRequestWithContext(ctx, method, requestURL, nil)
	if err != nil {
		return nil, nil, false, err
	}
	if accept != "" {
		req.Header.Set("Accept", accept)
	}
	resp, err := pruner.options.HTTPClient.Do(req)
	if err != nil {
		return nil, nil, false, err
	}
	defer func() {
		if closeErr := resp.Body.Close(); closeErr != nil && err == nil {
			err = fmt.Errorf("closing response body: %w", closeErr)
		}
	}()
	if resp.StatusCode == http.StatusNotFound {
		return nil, resp.Header, false, nil
	}
	if resp.StatusCode != http.StatusOK && (method != http.MethodDelete || (resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusNoContent)) {
		return nil, resp.Header, false, fmt.Errorf("%s %s returned status %d", method, requestURL, resp.StatusCode)
	}
	if method == http.MethodDelete {
		return nil, resp.Header, true, nil
	}
	body, err = io.ReadAll(io.LimitReader(resp.Body, maxRegistryResponseBytes+1))
	if err != nil {
		return nil, resp.Header, false, err
	}
	if len(body) > maxRegistryResponseBytes {
		return nil, resp.Header, false, fmt.Errorf("%s %s response exceeded %d bytes", method, requestURL, maxRegistryResponseBytes)
	}
	return body, resp.Header, true, nil
}
