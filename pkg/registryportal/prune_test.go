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
	"strings"
	"testing"
	"time"
)

type fakeRegistry struct {
	tags              map[string]map[string]string
	created           map[string]*time.Time
	failTag, nextLink string
	oversized         bool
	deleted           []string
	accept            string
}

func (registry *fakeRegistry) ServeHTTP(writer http.ResponseWriter, req *http.Request) {
	if registry.oversized {
		_, _ = writer.Write(bytes.Repeat([]byte("a"), maxRegistryResponseBytes+1))
		return
	}
	rest, _ := strings.CutPrefix(req.URL.Path, "/v2/")
	switch {
	case rest == "_catalog":
		_ = json.NewEncoder(writer).Encode(map[string]any{"repositories": slices.Sorted(maps.Keys(registry.tags))})
	case strings.HasSuffix(rest, "/tags/list"):
		if registry.nextLink != "" {
			writer.Header().Set("Link", registry.nextLink)
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"tags": slices.Sorted(maps.Keys(registry.tags[strings.TrimSuffix(rest, "/tags/list")]))})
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
		if digest, ok := registry.tags[repo][ref]; ok {
			writer.Header().Set("Docker-Content-Digest", digest)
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
		"inspect-500":    {failTag: "org/app:broken"},
		"paginated-link": {nextLink: `</v2/org/app/tags/list?last=a>; rel="next"`},
		"oversized":      {oversized: true},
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
