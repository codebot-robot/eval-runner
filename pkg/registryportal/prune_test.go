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
	"bytes"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

type fakeRegistry struct {
	tags              map[string]map[string]string
	manifests         map[string]string
	created           map[string]*time.Time
	catalogPages      [][]string
	tagPages          map[string][][]string
	failTag, nextLink string
	unboundedLink     bool
	oversized         bool
	deleted           []string
	accept            string
}

func (registry *fakeRegistry) ServeHTTP(writer http.ResponseWriter, req *http.Request) {
	if registry.oversized {
		_, _ = writer.Write(bytes.Repeat([]byte("a"), maxRegistryResponseBytes+1))
		return
	}
	page, _ := strconv.Atoi(req.URL.Query().Get("page"))
	rest, _ := strings.CutPrefix(req.URL.Path, "/v2/")
	switch {
	case rest == "_catalog":
		repos := slices.Sorted(maps.Keys(registry.tags))
		if len(registry.catalogPages) > 0 {
			repos = registry.catalogPages[page]
			writePageLinks(writer, req.URL.Path, page, len(registry.catalogPages))
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"repositories": repos})
	case strings.HasSuffix(rest, "/tags/list"):
		repo := strings.TrimSuffix(rest, "/tags/list")
		if registry.unboundedLink {
			writer.Header().Set("Link", fmt.Sprintf(`<%s?page=%d>; rel="next"`, req.URL.Path, page+1))
		} else if registry.nextLink != "" {
			writer.Header().Set("Link", registry.nextLink)
		}
		tags := slices.Sorted(maps.Keys(registry.tags[repo]))
		if pages := registry.tagPages[repo]; len(pages) > 0 {
			tags = pages[page]
			writePageLinks(writer, req.URL.Path, page, len(pages))
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"tags": tags})
	case strings.Contains(rest, "/manifests/"):
		repo, ref, _ := strings.Cut(rest, "/manifests/")
		if req.Method == http.MethodDelete {
			registry.deleted = append(registry.deleted, repo+"@"+ref)
			writer.WriteHeader(map[bool]int{true: http.StatusNoContent, false: http.StatusAccepted}[repo == "org/unknown"])
			return
		}
		registry.accept = req.Header.Get("Accept")
		if registry.failTag == repo+":"+ref {
			http.Error(writer, "error", http.StatusInternalServerError)
			return
		}
		digest, ok := registry.tags[repo][ref]
		if !ok {
			if _, exists := registry.manifests[ref]; exists {
				digest, ok = ref, true
			}
		}
		if ok {
			writer.Header().Set("Docker-Content-Digest", digest)
			if body, custom := registry.manifests[digest]; custom {
				_, _ = writer.Write([]byte(body))
				return
			}
			_, _ = fmt.Fprintf(writer, `{"config":{"digest":%q}}`, digest)
			return
		}
		http.NotFound(writer, req)
	case strings.Contains(rest, "/blobs/"):
		_, digest, _ := strings.Cut(rest, "/blobs/")
		if created := registry.created[digest]; created != nil {
			_, _ = fmt.Fprintf(writer, `{"created":%q}`, created.UTC().Format(time.RFC3339))
			return
		}
		_, _ = writer.Write([]byte(`{}`))
	default:
		http.NotFound(writer, req)
	}
}

func writePageLinks(writer http.ResponseWriter, path string, page, total int) {
	if page > 0 && page+1 < total {
		writer.Header().Set("Link", fmt.Sprintf(`<%s?page=%d>; rel="prev", <%s?page=%d>; rel="next"`, path, page-1, path, page+1))
	} else if page+1 < total {
		writer.Header().Set("Link", fmt.Sprintf(`<%s?page=%d>; rel="next"`, path, page+1))
	} else if page > 0 {
		writer.Header().Set("Link", fmt.Sprintf(`<%s?page=%d>; rel="prev"`, path, page-1))
	}
}

func TestPruneRegistry(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	age := func(d time.Duration) *time.Time { ts := now.Add(-d); return &ts }
	day := 24 * time.Hour

	registry := &fakeRegistry{
		tags: map[string]map[string]string{
			"buildkit-cache/org/kind": {"cache": "sha256:c1"},
			"/buildkit-cache/slash":   {"cache": "sha256:c2"},
			"org/app":                 {"newest": "sha256:d1", "within-age": "sha256:d2", "prot": "sha256:d3", "old-a": "sha256:d4", "old-b": "sha256:d4"},
			"org/shared":              {"keep": "sha256:s1", "alias": "sha256:s1", "prot-old": "sha256:s2", "unprot-old": "sha256:s2", "stale": "sha256:s3"},
			"org/unknown":             {"no-created": "sha256:u0", "keep": "sha256:u1", "old": "sha256:u2"},
		},
		created: map[string]*time.Time{
			"sha256:c1": age(30 * day), "sha256:c2": age(30 * day),
			"sha256:d1": age(time.Hour), "sha256:d2": age(day), "sha256:d3": age(10 * day), "sha256:d4": age(10 * day),
			"sha256:s1": age(10 * day), "sha256:s2": age(14 * day), "sha256:s3": age(14 * day),
			"sha256:u1": age(5 * day), "sha256:u2": age(15 * day),
		},
	}
	server := httptest.NewServer(registry)
	summary, err := PruneRegistry(t.Context(), server.URL, PruneOptions{
		KeepRecent: 1, MaxAge: 48 * time.Hour, HTTPClient: server.Client(), Now: func() time.Time { return now },
		ProtectedTags: map[string]struct{}{"prot": {}, "org/shared:prot-old": {}},
	})
	server.Close()
	if err != nil {
		t.Fatalf("PruneRegistry error: %v", err)
	}
	if !strings.Contains(registry.accept, "application/vnd.oci.image.manifest.v1+json") {
		t.Errorf("unexpected Accept header: %q", registry.accept)
	}
	slices.Sort(registry.deleted)
	if want := []string{"org/app@sha256:d4", "org/shared@sha256:s3", "org/unknown@sha256:u2"}; !slices.Equal(registry.deleted, want) {
		t.Errorf("deleted = %v, want %v", registry.deleted, want)
	}
	if want := (PruneSummary{RepositoriesScanned: 3, TagsScanned: 13, ManifestsDeleted: 3, Skipped: 1}); summary != want {
		t.Errorf("summary = %+v, want %+v", summary, want)
	}
}

func TestPruneRegistry_SafetyGuards(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	old := now.Add(-15 * 24 * time.Hour)

	for _, invalid := range []struct {
		url     string
		options PruneOptions
	}{
		{"ftp://example.com", PruneOptions{KeepRecent: 1}},
		{"http://example.com", PruneOptions{}},
		{"http://example.com", PruneOptions{KeepRecent: -1, MaxAge: time.Hour}},
	} {
		if _, err := PruneRegistry(t.Context(), invalid.url, invalid.options); err == nil {
			t.Errorf("PruneRegistry(%q, %+v) succeeded, want error", invalid.url, invalid.options)
		}
	}
	for name, registry := range map[string]*fakeRegistry{
		"inspect-500":          {failTag: "org/app:broken"},
		"cross-origin-link":    {nextLink: `<http://evil.example/v2/org/app/tags/list?last=a>; rel="next"`},
		"scheme-relative-link": {nextLink: `<//evil.example/v2/org/app/tags/list?last=a>; rel="next"`},
		"malformed-link":       {nextLink: `/v2/org/app/tags/list?last=a; rel="next"`},
		"empty-link-target":    {nextLink: `<>; rel="next"`},
		"loop-link":            {nextLink: `</v2/org/app/tags/list>; rel="next"`},
		"unbounded-pages":      {unboundedLink: true},
		"oversized":            {oversized: true},
	} {
		registry.tags = map[string]map[string]string{"org/app": {"old": "sha256:old1", "broken": "sha256:old1"}}
		registry.created = map[string]*time.Time{"sha256:old1": &old}
		server := httptest.NewServer(registry)
		_, err := PruneRegistry(t.Context(), server.URL, PruneOptions{MaxAge: 24 * time.Hour, HTTPClient: server.Client(), Now: func() time.Time { return now }})
		server.Close()
		if err == nil || len(registry.deleted) != 0 {
			t.Errorf("%s: err=%v deleted=%v", name, err, registry.deleted)
		}
	}
}

func TestPruneRegistry_Pagination(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	old, recent := now.Add(-10*24*time.Hour), now.Add(-time.Hour)
	registry := &fakeRegistry{
		catalogPages: [][]string{{"org/first"}, {"org/second"}},
		tagPages:     map[string][][]string{"org/first": {{"old-a", "old-shared", "dup"}, {"dup", "keep-shared", "newest"}}},
		tags: map[string]map[string]string{
			"org/first":  {"old-a": "sha256:p1", "old-shared": "sha256:shared", "dup": "sha256:dup", "keep-shared": "sha256:shared", "newest": "sha256:newest"},
			"org/second": {"recent": "sha256:p2keep", "stale": "sha256:p2"},
		},
		created: map[string]*time.Time{"sha256:p1": &old, "sha256:shared": &old, "sha256:dup": &old, "sha256:newest": &recent, "sha256:p2keep": &recent, "sha256:p2": &old},
	}
	server := httptest.NewServer(registry)
	summary, err := PruneRegistry(t.Context(), server.URL, PruneOptions{
		KeepRecent: 1, MaxAge: 48 * time.Hour, HTTPClient: server.Client(), Now: func() time.Time { return now },
		ProtectedTags: map[string]struct{}{"org/first:keep-shared": {}},
	})
	server.Close()
	if err != nil {
		t.Fatalf("PruneRegistry error: %v", err)
	}
	slices.Sort(registry.deleted)
	if want := []string{"org/first@sha256:dup", "org/first@sha256:p1", "org/second@sha256:p2"}; !slices.Equal(registry.deleted, want) {
		t.Errorf("deleted = %v, want %v", registry.deleted, want)
	}
	if want := (PruneSummary{RepositoriesScanned: 2, TagsScanned: 7, ManifestsDeleted: 3}); summary != want {
		t.Errorf("summary = %+v, want %+v", summary, want)
	}
}

func TestPruneRegistry_ImageIndexes(t *testing.T) {
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	old, recent := now.Add(-10*24*time.Hour), now.Add(-time.Hour)
	registry := &fakeRegistry{
		tags: map[string]map[string]string{
			"org/multi": {"annotated-old": "sha256:idx-ann", "multiarch-old": "sha256:idx-old", "multiarch-mixed": "sha256:idx-mixed", "index-unknown": "sha256:idx-unk"},
		},
		manifests: map[string]string{
			"sha256:idx-ann":   fmt.Sprintf(`{"annotations":{"org.opencontainers.image.created":%q},"manifests":[{"digest":"sha256:missing"}]}`, old.Format(time.RFC3339)),
			"sha256:idx-old":   `{"manifests":[{"digest":"sha256:amd64-old"},{"digest":"sha256:attest"}]}`,
			"sha256:idx-mixed": `{"manifests":[{"digest":"sha256:amd64-old"},{"digest":"sha256:arm64-new"}]}`,
			"sha256:idx-unk":   `{"manifests":[{"digest":"sha256:attest"},{"digest":"sha256:missing"}]}`,
			"sha256:amd64-old": `{"config":{"digest":"sha256:amd64-old"}}`,
			"sha256:arm64-new": `{"config":{"digest":"sha256:arm64-new"}}`,
			"sha256:attest":    `{"config":{"digest":"sha256:attest"}}`,
		},
		created: map[string]*time.Time{"sha256:amd64-old": &old, "sha256:arm64-new": &recent},
	}
	server := httptest.NewServer(registry)
	summary, err := PruneRegistry(t.Context(), server.URL, PruneOptions{MaxAge: 48 * time.Hour, HTTPClient: server.Client(), Now: func() time.Time { return now }})
	server.Close()
	if err != nil {
		t.Fatalf("PruneRegistry error: %v", err)
	}
	slices.Sort(registry.deleted)
	if want := []string{"org/multi@sha256:idx-ann", "org/multi@sha256:idx-old"}; !slices.Equal(registry.deleted, want) {
		t.Errorf("deleted = %v, want %v", registry.deleted, want)
	}
	if want := (PruneSummary{RepositoriesScanned: 1, TagsScanned: 4, ManifestsDeleted: 2, Skipped: 1}); summary != want {
		t.Errorf("summary = %+v, want %+v", summary, want)
	}
}
