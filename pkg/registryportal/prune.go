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
	maxPaginationPages       = 256
	maxManifestIndexDepth    = 2
	ociCreatedAnnotation     = "org.opencontainers.image.created"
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

type registryManifest struct {
	Annotations map[string]string
	Config      struct{ Digest string }
	Manifests   []struct {
		Digest      string
		Annotations map[string]string
	}
}

type listPage struct{ Repositories, Tags []string }

type registryPruner struct {
	baseURL *url.URL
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
	pruner := &registryPruner{baseURL: parsedURL, options: options, now: now}

	repositories, found, err := pruner.fetchPaginatedList(ctx, pruner.baseURL.String()+"/v2/_catalog", func(page listPage) []string { return page.Repositories })
	if err != nil {
		return PruneSummary{}, fmt.Errorf("listing registry catalog: %w", err)
	} else if !found {
		return PruneSummary{}, fmt.Errorf("listing registry catalog: not found")
	}

	var summary PruneSummary
	var errs []error
	for _, rawRepo := range repositories {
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
	repoBase := pruner.baseURL.String() + (&url.URL{Path: "/v2/" + repo}).EscapedPath()
	tags, found, err := pruner.fetchPaginatedList(ctx, repoBase+"/tags/list", func(page listPage) []string { return page.Tags })
	if err != nil {
		summary.Errors++
		return fmt.Errorf("listing tags for %q: %w", repo, err)
	} else if !found {
		return nil
	}

	var inspected []inspectedTag
	var errs []error
	createdByDigest := map[string]time.Time{}
	for _, tag := range tags {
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

// fetchPaginatedList follows same-origin Link rel="next" headers across all pages and aborts
// on malformed links, cross-origin targets, cycles, or unbounded page chains so callers never
// prune against a truncated repository or tag list.
func (pruner *registryPruner) fetchPaginatedList(ctx context.Context, firstURL string, extract func(listPage) []string) ([]string, bool, error) {
	currentURL, err := url.Parse(firstURL)
	if err != nil {
		return nil, false, err
	}
	seenURLs, seenItems := map[string]struct{}{}, map[string]struct{}{}
	var items []string
	for page := 0; ; page++ {
		if page >= maxPaginationPages {
			return nil, false, fmt.Errorf("GET %s exceeded %d pagination pages", firstURL, maxPaginationPages)
		}
		canonical := currentURL.String()
		if _, visited := seenURLs[canonical]; visited {
			return nil, false, fmt.Errorf("GET %s hit pagination loop at %s", firstURL, canonical)
		}
		seenURLs[canonical] = struct{}{}

		body, headers, found, err := pruner.do(ctx, http.MethodGet, canonical, "")
		if err != nil {
			return nil, false, err
		}
		if !found {
			if page == 0 {
				return nil, false, nil
			}
			return nil, false, fmt.Errorf("GET %s returned 404 on pagination page %d", canonical, page+1)
		}
		var parsed listPage
		if err := json.Unmarshal(body, &parsed); err != nil {
			return nil, false, err
		}
		for _, item := range extract(parsed) {
			if _, exists := seenItems[item]; !exists {
				seenItems[item] = struct{}{}
				items = append(items, item)
			}
		}
		nextURL, err := nextLinkURL(pruner.baseURL, currentURL, headers)
		if err != nil {
			return nil, false, err
		}
		if nextURL == nil {
			return items, true, nil
		}
		currentURL = nextURL
	}
}

// nextLinkURL parses RFC 8288 Link headers for a same-origin rel="next" target.
// Malformed or cross-origin next links return an error so callers never prune a truncated list.
func nextLinkURL(baseURL, currentURL *url.URL, headers http.Header) (*url.URL, error) {
	var next *url.URL
	for _, header := range headers.Values("Link") {
		for _, rawEntry := range strings.Split(header, ",") {
			entry := strings.TrimSpace(rawEntry)
			if entry == "" {
				continue
			}
			target, rawParams, hasBrackets := "", entry, false
			if strings.HasPrefix(entry, "<") {
				if end := strings.IndexByte(entry, '>'); end > 0 {
					target, rawParams, hasBrackets = strings.TrimSpace(entry[1:end]), entry[end+1:], true
				}
			}
			if !hasNextLinkRel(rawParams) {
				continue
			}
			if trimmedParams := strings.TrimSpace(rawParams); !hasBrackets || target == "" || (trimmedParams != "" && !strings.HasPrefix(trimmedParams, ";")) {
				return nil, fmt.Errorf("malformed Link rel=next header %q", header)
			}
			parsedTarget, err := url.Parse(target)
			if err != nil {
				return nil, fmt.Errorf("invalid Link rel=next URL %q: %w", target, err)
			}
			resolved := currentURL.ResolveReference(parsedTarget)
			resolved.Fragment, resolved.RawFragment = "", ""
			if !strings.EqualFold(resolved.Scheme, baseURL.Scheme) || !strings.EqualFold(resolved.Host, baseURL.Host) || resolved.User.String() != baseURL.User.String() {
				return nil, fmt.Errorf("cross-origin Link rel=next target %q", resolved.String())
			}
			if next != nil {
				return nil, fmt.Errorf("multiple Link rel=next headers")
			}
			next = resolved
		}
	}
	return next, nil
}

func hasNextLinkRel(rawParams string) bool {
	for _, param := range strings.Split(rawParams, ";") {
		if key, value, ok := strings.Cut(param, "="); ok && strings.EqualFold(strings.TrimSpace(key), "rel") {
			if slices.ContainsFunc(strings.Fields(strings.Trim(strings.TrimSpace(value), `"`)), func(token string) bool { return strings.EqualFold(token, "next") }) {
				return true
			}
		}
	}
	return false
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
	created, err := pruner.resolveManifestCreated(ctx, repo, repoBase, digest, tag, body, cache, 0)
	if err != nil {
		return "", time.Time{}, false, err
	}
	cache[digest] = created
	return digest, created, true, nil
}

// resolveManifestCreated determines a manifest or OCI image index timestamp from config blob
// metadata, org.opencontainers.image.created annotations, or child manifests (taking the newest
// child timestamp so multi-arch images are never pruned prematurely).
func (pruner *registryPruner) resolveManifestCreated(ctx context.Context, repo, repoBase, digest, ref string, body []byte, cache map[string]time.Time, depth int) (time.Time, error) {
	var manifest registryManifest
	if err := json.Unmarshal(body, &manifest); err != nil {
		pruner.options.Logger.V(1).Info("retaining tag with unreadable manifest JSON", "repository", repo, "ref", ref, "error", err)
		return time.Time{}, nil
	}
	if manifest.Config.Digest != "" {
		created, err := pruner.readConfigCreated(ctx, repo, repoBase, manifest.Config.Digest)
		if err != nil {
			return time.Time{}, err
		}
		if !created.IsZero() {
			return created, nil
		}
	}
	if created := pruner.parseCreatedTimestamp(repo, ref, manifest.Annotations[ociCreatedAnnotation]); !created.IsZero() {
		return created, nil
	}
	if len(manifest.Manifests) == 0 || depth >= maxManifestIndexDepth {
		return time.Time{}, nil
	}
	var latest time.Time
	for _, child := range manifest.Manifests {
		if child.Digest == "" || child.Digest == digest {
			continue
		}
		childCreated := pruner.parseCreatedTimestamp(repo, child.Digest, child.Annotations[ociCreatedAnnotation])
		if childCreated.IsZero() {
			var cached bool
			if childCreated, cached = cache[child.Digest]; !cached {
				childBody, _, childFound, err := pruner.do(ctx, http.MethodGet, repoBase+"/manifests/"+url.PathEscape(child.Digest), manifestAcceptHeader)
				if err != nil {
					return time.Time{}, err
				}
				if !childFound {
					pruner.options.Logger.V(1).Info("skipping missing child manifest", "repository", repo, "ref", ref, "childDigest", child.Digest)
					continue
				}
				childCreated, err = pruner.resolveManifestCreated(ctx, repo, repoBase, child.Digest, child.Digest, childBody, cache, depth+1)
				if err != nil {
					return time.Time{}, err
				}
				if !childCreated.IsZero() || depth+1 < maxManifestIndexDepth {
					cache[child.Digest] = childCreated
				}
			}
		}
		if childCreated.After(latest) {
			latest = childCreated
		}
	}
	return latest, nil
}

func (pruner *registryPruner) readConfigCreated(ctx context.Context, repo, repoBase, configDigest string) (time.Time, error) {
	blob, _, blobFound, err := pruner.do(ctx, http.MethodGet, repoBase+"/blobs/"+url.PathEscape(configDigest), "")
	if err != nil || !blobFound {
		return time.Time{}, err
	}
	var cfg struct{ Created string }
	if err := json.Unmarshal(blob, &cfg); err != nil {
		pruner.options.Logger.V(1).Info("retaining tag with unreadable config JSON", "repository", repo, "digest", configDigest, "error", err)
		return time.Time{}, nil
	}
	return pruner.parseCreatedTimestamp(repo, configDigest, cfg.Created), nil
}

func (pruner *registryPruner) parseCreatedTimestamp(repo, ref, raw string) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return time.Time{}
	}
	parsed, err := time.Parse(time.RFC3339Nano, raw)
	if err != nil {
		pruner.options.Logger.V(1).Info("retaining tag with unparseable created timestamp", "repository", repo, "ref", ref, "value", raw, "error", err)
		return time.Time{}
	}
	return parsed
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
