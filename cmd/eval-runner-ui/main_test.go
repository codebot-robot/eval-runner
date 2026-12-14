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

package main

import (
	"context"
	"encoding/json"
	"flag"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts/sinkconfig"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	"github.com/gke-labs/eval-runner/pkg/ui"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func TestUIOptionsResolution(t *testing.T) {
	t.Run("defaults to empty", func(t *testing.T) {
		resolved, err := ui.ResolveOptions(nil, options.WithoutEnv())
		if err != nil {
			t.Fatalf("ResolveOptions failed: %v", err)
		}
		if resolved.RunServerURL != "" {
			t.Errorf("RunServerURL = %q, want empty", resolved.RunServerURL)
		}
	})

	t.Run("configmap trims whitespace and trailing slash", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"runServerURL": "  http://eval-runner-sessionserver.eval-runner.svc/  ",
			},
		}
		resolved, err := ui.ResolveOptions(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("ResolveOptions failed: %v", err)
		}
		want := "http://eval-runner-sessionserver.eval-runner.svc"
		if resolved.RunServerURL != want {
			t.Errorf("RunServerURL = %q, want %q", resolved.RunServerURL, want)
		}
	})

	t.Run("none sentinel disables runServerURL", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"runServerURL": "NONE",
			},
		}
		resolved, err := ui.ResolveOptions(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("ResolveOptions failed: %v", err)
		}
		if resolved.RunServerURL != "" {
			t.Errorf("RunServerURL = %q, want empty", resolved.RunServerURL)
		}
	})

	t.Run("flag overrides env and configmap", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"runServerURL": "http://from-configmap.svc",
			},
		}
		envLookup := func(key string) (string, bool) {
			if key == options.DefaultEnvPrefix+"RUN_SERVER_URL" {
				return "http://from-env.svc", true
			}
			return "", false
		}

		fromEnv, err := ui.ResolveOptions(configMap, options.WithLookupEnv(envLookup))
		if err != nil {
			t.Fatalf("ResolveOptions(env) failed: %v", err)
		}
		if fromEnv.RunServerURL != "http://from-env.svc" {
			t.Errorf("RunServerURL = %q, want http://from-env.svc", fromEnv.RunServerURL)
		}

		flagSet := flag.NewFlagSet("ui-test", flag.ContinueOnError)
		flagSet.SetOutput(io.Discard)
		var flagTarget ui.Options
		if err := ui.BindFlags(flagSet, &flagTarget); err != nil {
			t.Fatalf("BindFlags failed: %v", err)
		}
		if err := flagSet.Parse([]string{"--run-server-url=https://from-flag.svc:8443/"}); err != nil {
			t.Fatalf("flagSet.Parse failed: %v", err)
		}
		fromFlag, err := ui.ResolveOptions(
			configMap,
			options.WithLookupEnv(envLookup),
			options.WithFlagSet(flagSet),
		)
		if err != nil {
			t.Fatalf("ResolveOptions(flag) failed: %v", err)
		}
		if fromFlag.RunServerURL != "https://from-flag.svc:8443" {
			t.Errorf("RunServerURL = %q, want https://from-flag.svc:8443", fromFlag.RunServerURL)
		}

		disableFlagSet := flag.NewFlagSet("ui-disable", flag.ContinueOnError)
		disableFlagSet.SetOutput(io.Discard)
		var disableTarget ui.Options
		if err := ui.BindFlags(disableFlagSet, &disableTarget); err != nil {
			t.Fatalf("BindFlags failed: %v", err)
		}
		if err := disableFlagSet.Parse([]string{"--run-server-url=none"}); err != nil {
			t.Fatalf("disableFlagSet.Parse failed: %v", err)
		}
		disabled, err := ui.ResolveOptions(
			configMap,
			options.WithLookupEnv(envLookup),
			options.WithFlagSet(disableFlagSet),
		)
		if err != nil {
			t.Fatalf("ResolveOptions(none) failed: %v", err)
		}
		if disabled.RunServerURL != "" {
			t.Errorf("RunServerURL = %q, want empty for --run-server-url=none", disabled.RunServerURL)
		}
	})

	t.Run("rejects invalid URLs", func(t *testing.T) {
		for _, invalidURL := range []string{"not-a-url", "ftp://sessionserver.svc", "http://", "://bad"} {
			configMap := &corev1.ConfigMap{
				Data: map[string]string{"runServerURL": invalidURL},
			}
			if _, err := ui.ResolveOptions(configMap, options.WithoutEnv()); err == nil {
				t.Errorf("expected error for invalid runServerURL %q", invalidURL)
			}
		}
	})
}

type kubeAPIServerStub struct {
	mu                 sync.RWMutex
	configMaps         map[string]*corev1.ConfigMap
	runs               map[string]*v1alpha1.Run
	comparisons        map[string]*v1alpha1.Comparison
	runRequests        atomic.Int64
	comparisonRequests atomic.Int64
	configMapRequests  atomic.Int64
	server             *httptest.Server
}

func newKubeAPIServerStub(t *testing.T) *kubeAPIServerStub {
	t.Helper()
	stub := &kubeAPIServerStub{
		configMaps:  make(map[string]*corev1.ConfigMap),
		runs:        make(map[string]*v1alpha1.Run),
		comparisons: make(map[string]*v1alpha1.Comparison),
	}
	stub.server = httptest.NewServer(http.HandlerFunc(stub.serveHTTP))
	t.Cleanup(stub.server.Close)
	return stub
}

func (stub *kubeAPIServerStub) addConfigMap(configMap *corev1.ConfigMap) {
	stub.mu.Lock()
	defer stub.mu.Unlock()
	copied := configMap.DeepCopy()
	copied.TypeMeta = metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"}
	stub.configMaps[copied.Namespace+"/"+copied.Name] = copied
}

func (stub *kubeAPIServerStub) addRun(run *v1alpha1.Run) {
	stub.mu.Lock()
	defer stub.mu.Unlock()
	copied := run.DeepCopy()
	copied.TypeMeta = metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Run"}
	if copied.ResourceVersion == "" {
		copied.ResourceVersion = "1"
	}
	stub.runs[copied.Namespace+"/"+copied.Name] = copied
}

func (stub *kubeAPIServerStub) addComparison(comparison *v1alpha1.Comparison) {
	stub.mu.Lock()
	defer stub.mu.Unlock()
	copied := comparison.DeepCopy()
	copied.TypeMeta = metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Comparison"}
	if copied.ResourceVersion == "" {
		copied.ResourceVersion = "1"
	}
	stub.comparisons[copied.Namespace+"/"+copied.Name] = copied
}

func (stub *kubeAPIServerStub) serveHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path
	switch path {
	case "/api":
		writeTestJSON(w, http.StatusOK, &metav1.APIVersions{
			TypeMeta: metav1.TypeMeta{Kind: "APIVersions"},
			Versions: []string{"v1"},
		})
		return
	case "/api/v1":
		writeTestJSON(w, http.StatusOK, &metav1.APIResourceList{
			TypeMeta:     metav1.TypeMeta{APIVersion: "v1", Kind: "APIResourceList"},
			GroupVersion: "v1",
			APIResources: []metav1.APIResource{
				{Name: "configmaps", SingularName: "configmap", Namespaced: true, Kind: "ConfigMap", Verbs: metav1.Verbs{"get", "list", "watch"}},
			},
		})
		return
	case "/apis":
		groupVersion := metav1.GroupVersionForDiscovery{
			GroupVersion: v1alpha1.GroupVersion.String(),
			Version:      v1alpha1.GroupVersion.Version,
		}
		writeTestJSON(w, http.StatusOK, &metav1.APIGroupList{
			TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "APIGroupList"},
			Groups: []metav1.APIGroup{{
				Name:             v1alpha1.GroupVersion.Group,
				Versions:         []metav1.GroupVersionForDiscovery{groupVersion},
				PreferredVersion: groupVersion,
			}},
		})
		return
	case "/apis/" + v1alpha1.GroupVersion.String():
		writeTestJSON(w, http.StatusOK, &metav1.APIResourceList{
			TypeMeta:     metav1.TypeMeta{APIVersion: "v1", Kind: "APIResourceList"},
			GroupVersion: v1alpha1.GroupVersion.String(),
			APIResources: []metav1.APIResource{
				{Name: "runs", SingularName: "run", Namespaced: true, Kind: "Run", Verbs: metav1.Verbs{"get", "list", "watch"}},
				{Name: "comparisons", SingularName: "comparison", Namespaced: true, Kind: "Comparison", Verbs: metav1.Verbs{"get", "list", "watch"}},
			},
		})
		return
	}

	if strings.HasPrefix(path, "/api/v1/namespaces/") {
		segments := strings.Split(strings.TrimPrefix(path, "/api/v1/namespaces/"), "/")
		if len(segments) == 3 && segments[1] == "configmaps" {
			stub.configMapRequests.Add(1)
			stub.mu.RLock()
			configMap, found := stub.configMaps[segments[0]+"/"+segments[2]]
			stub.mu.RUnlock()
			if !found {
				status := apierrors.NewNotFound(schema.GroupResource{Resource: "configmaps"}, segments[2]).Status()
				writeTestJSON(w, http.StatusNotFound, &status)
				return
			}
			writeTestJSON(w, http.StatusOK, configMap)
			return
		}
	}

	prefix := "/apis/" + v1alpha1.GroupVersion.String() + "/namespaces/"
	if strings.HasPrefix(path, prefix) {
		segments := strings.Split(strings.TrimPrefix(path, prefix), "/")
		if len(segments) >= 2 {
			namespace := segments[0]
			resource := segments[1]
			switch resource {
			case "runs":
				stub.runRequests.Add(1)
				if req.URL.Query().Get("watch") == "true" {
					stub.mu.RLock()
					objects := make([]any, 0, len(stub.runs))
					for _, run := range stub.runs {
						if run.Namespace == namespace {
							objects = append(objects, run.DeepCopy())
						}
					}
					stub.mu.RUnlock()
					bookmark := &v1alpha1.Run{
						TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Run"},
						ObjectMeta: metav1.ObjectMeta{
							ResourceVersion: "1",
							Annotations:     map[string]string{metav1.InitialEventsAnnotationKey: "true"},
						},
					}
					stub.serveWatch(w, req, objects, bookmark)
					return
				}
				if len(segments) == 2 {
					stub.mu.RLock()
					items := make([]v1alpha1.Run, 0, len(stub.runs))
					for _, run := range stub.runs {
						if run.Namespace == namespace {
							items = append(items, *run.DeepCopy())
						}
					}
					stub.mu.RUnlock()
					writeTestJSON(w, http.StatusOK, &v1alpha1.RunList{
						TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "RunList"},
						ListMeta: metav1.ListMeta{ResourceVersion: "1"},
						Items:    items,
					})
					return
				}
				if len(segments) == 3 {
					stub.mu.RLock()
					run, found := stub.runs[namespace+"/"+segments[2]]
					stub.mu.RUnlock()
					if !found {
						status := apierrors.NewNotFound(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "runs"}, segments[2]).Status()
						writeTestJSON(w, http.StatusNotFound, &status)
						return
					}
					writeTestJSON(w, http.StatusOK, run)
					return
				}
			case "comparisons":
				stub.comparisonRequests.Add(1)
				if req.URL.Query().Get("watch") == "true" {
					stub.mu.RLock()
					objects := make([]any, 0, len(stub.comparisons))
					for _, comparison := range stub.comparisons {
						if comparison.Namespace == namespace {
							objects = append(objects, comparison.DeepCopy())
						}
					}
					stub.mu.RUnlock()
					bookmark := &v1alpha1.Comparison{
						TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "Comparison"},
						ObjectMeta: metav1.ObjectMeta{
							ResourceVersion: "1",
							Annotations:     map[string]string{metav1.InitialEventsAnnotationKey: "true"},
						},
					}
					stub.serveWatch(w, req, objects, bookmark)
					return
				}
				if len(segments) == 2 {
					stub.mu.RLock()
					items := make([]v1alpha1.Comparison, 0, len(stub.comparisons))
					for _, comparison := range stub.comparisons {
						if comparison.Namespace == namespace {
							items = append(items, *comparison.DeepCopy())
						}
					}
					stub.mu.RUnlock()
					writeTestJSON(w, http.StatusOK, &v1alpha1.ComparisonList{
						TypeMeta: metav1.TypeMeta{APIVersion: v1alpha1.GroupVersion.String(), Kind: "ComparisonList"},
						ListMeta: metav1.ListMeta{ResourceVersion: "1"},
						Items:    items,
					})
					return
				}
				if len(segments) == 3 {
					stub.mu.RLock()
					comparison, found := stub.comparisons[namespace+"/"+segments[2]]
					stub.mu.RUnlock()
					if !found {
						status := apierrors.NewNotFound(schema.GroupResource{Group: v1alpha1.GroupVersion.Group, Resource: "comparisons"}, segments[2]).Status()
						writeTestJSON(w, http.StatusNotFound, &status)
						return
					}
					writeTestJSON(w, http.StatusOK, comparison)
					return
				}
			}
		}
	}

	http.NotFound(w, req)
}

func (stub *kubeAPIServerStub) serveWatch(w http.ResponseWriter, req *http.Request, initialObjects []any, bookmark any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	encoder := json.NewEncoder(w)
	if req.URL.Query().Get("sendInitialEvents") == "true" {
		for _, object := range initialObjects {
			_ = encoder.Encode(map[string]any{
				"type":   "ADDED",
				"object": object,
			})
		}
		_ = encoder.Encode(map[string]any{
			"type":   "BOOKMARK",
			"object": bookmark,
		})
	}
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
	<-req.Context().Done()
}

func writeTestJSON(w http.ResponseWriter, statusCode int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	_ = json.NewEncoder(w).Encode(value)
}

func createSessionServerRun(t *testing.T, ctx context.Context, sessionClient client.Client, namespace, name, commit, model string, phase v1alpha1.RunPhase) {
	t.Helper()
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: namespace,
			Name:      name,
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: commit,
			},
			Model: model,
		},
	}
	if err := sessionClient.Create(ctx, run); err != nil {
		t.Fatalf("create Run %s/%s on sessionserver: %v", namespace, name, err)
	}
	run.Status = v1alpha1.RunStatus{
		Phase: phase,
		Summary: &v1alpha1.RunSummary{
			Evals:          "2/2",
			EvalsCompleted: 2,
			EvalsTotal:     2,
			TotalSamples:   4,
		},
	}
	if err := sessionClient.Status().Update(ctx, run); err != nil {
		t.Fatalf("update Run %s/%s status on sessionserver: %v", namespace, name, err)
	}
}

func TestUIWithSessionServerRunServerURL(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	// Start a real SQLite-backed in-process sessionserver.
	store, err := sessionserver.OpenStore(sessionserver.StoreOptions{
		Path: filepath.Join(t.TempDir(), "sessions.db"),
	})
	if err != nil {
		t.Fatalf("sessionserver.OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	sessionHTTPServer := httptest.NewServer(sessionserver.NewServer(store))
	t.Cleanup(sessionHTTPServer.Close)

	sessionClient, err := client.New(&rest.Config{Host: sessionHTTPServer.URL, QPS: -1}, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create sessionserver client: %v", err)
	}

	// Seed Runs in sessionserver (default namespace and a second namespace for uncached reads).
	createSessionServerRun(t, ctx, sessionClient, "eval-runner", "base-run-session", "1111111", "gemini-2.5-pro", v1alpha1.RunPhaseCompleted)
	createSessionServerRun(t, ctx, sessionClient, "eval-runner", "cand-run-session", "2222222", "gemini-2.5-pro", v1alpha1.RunPhaseCompleted)
	createSessionServerRun(t, ctx, sessionClient, "staging", "staging-run-session", "3333333", "gemini-2.5-flash", v1alpha1.RunPhaseCompleted)

	// Start kube-apiserver stub serving ConfigMap and Comparison (no Runs stored here).
	kubeStub := newKubeAPIServerStub(t)
	kubeStub.addConfigMap(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      sinkconfig.DefaultConfigMapName,
		},
		Data: map[string]string{
			"runServerURL": sessionHTTPServer.URL,
		},
	})
	kubeStub.addComparison(&v1alpha1.Comparison{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "pr-42-comparison",
		},
		Spec: v1alpha1.ComparisonSpec{
			Baseline:  v1alpha1.ComparisonRunRef{Run: "base-run-session"},
			Candidate: v1alpha1.ComparisonRunRef{Run: "cand-run-session"},
			PullRequest: &v1alpha1.PullRequestSpec{
				Repository: "gke-labs/eval-runner",
				Number:     42,
			},
		},
		Status: v1alpha1.ComparisonStatus{
			Phase:   v1alpha1.ComparisonPhaseCompleted,
			Verdict: v1alpha1.ComparisonVerdictUnchanged,
		},
	})

	kubeRestConfig := &rest.Config{Host: kubeStub.server.URL, QPS: -1}
	kubeClient, err := client.New(kubeRestConfig, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create kube client: %v", err)
	}

	configMap, err := sinkconfig.LoadConfigMap(ctx, kubeClient, "eval-runner", sinkconfig.DefaultConfigMapName)
	if err != nil {
		t.Fatalf("LoadConfigMap failed: %v", err)
	}
	resolvedUIOptions, err := ui.ResolveOptions(configMap, options.WithoutEnv())
	if err != nil {
		t.Fatalf("ResolveOptions failed: %v", err)
	}
	if resolvedUIOptions.RunServerURL != sessionHTTPServer.URL {
		t.Fatalf("RunServerURL = %q, want %q", resolvedUIOptions.RunServerURL, sessionHTTPServer.URL)
	}

	readers, err := newUIReaders(ctx, kubeRestConfig, kubeClient, "eval-runner", resolvedUIOptions.RunServerURL, scheme)
	if err != nil {
		t.Fatalf("newUIReaders failed: %v", err)
	}

	cacheCtx, cancelCache := context.WithCancel(ctx)
	cacheDone := make(chan error, 1)
	go func() {
		cacheDone <- readers.start(cacheCtx)
	}()
	t.Cleanup(func() {
		cancelCache()
		<-cacheDone
	})

	if !readers.waitForSync(ctx) {
		t.Fatalf("readers.waitForSync returned false")
	}

	uiServer := ui.NewServer(ui.Config{
		Client:           readers.client,
		Cache:            readers.cache,
		CacheSyncChecker: readers.cacheSyncChecker,
		DefaultNamespace: "eval-runner",
		RunServerURL:     resolvedUIOptions.RunServerURL,
	})

	getPage := func(path string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		recorder := httptest.NewRecorder()
		uiServer.ServeHTTP(recorder, req)
		return recorder
	}

	// Health check succeeds once both caches are synced.
	if healthResp := getPage("/healthz"); healthResp.Code != http.StatusOK {
		t.Fatalf("GET /healthz = %d, want 200 (body: %s)", healthResp.Code, healthResp.Body.String())
	}

	// Repo index lists repository discovered from sessionserver Runs and kube-apiserver Comparisons.
	if indexResp := getPage("/"); indexResp.Code != http.StatusOK {
		t.Fatalf("GET / = %d, want 200 (body: %s)", indexResp.Code, indexResp.Body.String())
	} else if !strings.Contains(indexResp.Body.String(), "gke-labs/eval-runner") {
		t.Errorf("GET / missing repo gke-labs/eval-runner: %s", indexResp.Body.String())
	}

	// Empty repository overview renders empty state from sessionserver run stats.
	if emptyOverviewResp := getPage("/github.com/gke-labs/empty-repo"); emptyOverviewResp.Code != http.StatusOK || !strings.Contains(emptyOverviewResp.Body.String(), "No observations recorded") {
		t.Errorf("GET empty repo overview = %d, unexpected body: %s", emptyOverviewResp.Code, emptyOverviewResp.Body.String())
	}

	// Runs list page lists seeded Runs from sessionserver.
	runsResp := getPage("/github.com/gke-labs/eval-runner/runs")
	if runsResp.Code != http.StatusOK {
		t.Fatalf("GET runs list = %d, want 200 (body: %s)", runsResp.Code, runsResp.Body.String())
	}
	runsBody := runsResp.Body.String()
	for _, wantName := range []string{"base-run-session", "cand-run-session"} {
		if !strings.Contains(runsBody, wantName) {
			t.Errorf("runs list missing %q: %s", wantName, runsBody)
		}
	}
	if strings.Contains(runsBody, "staging-run-session") {
		t.Errorf("default namespace runs list unexpectedly included staging-run-session")
	}

	// Run detail page serves Run from sessionserver informer cache.
	runDetailResp := getPage("/github.com/gke-labs/eval-runner/runs/cand-run-session")
	if runDetailResp.Code != http.StatusOK {
		t.Fatalf("GET run detail = %d, want 200 (body: %s)", runDetailResp.Code, runDetailResp.Body.String())
	}
	if !strings.Contains(runDetailResp.Body.String(), "cand-run-session") || !strings.Contains(runDetailResp.Body.String(), "gemini-2.5-pro") {
		t.Errorf("run detail page missing expected run fields: %s", runDetailResp.Body.String())
	}

	// Comparison detail page reads Comparison from kube-apiserver and joins baseline/candidate Runs from sessionserver.
	comparisonDetailResp := getPage("/github.com/gke-labs/eval-runner/comparisons/pr-42-comparison")
	if comparisonDetailResp.Code != http.StatusOK {
		t.Fatalf("GET comparison detail = %d, want 200 (body: %s)", comparisonDetailResp.Code, comparisonDetailResp.Body.String())
	}
	comparisonBody := comparisonDetailResp.Body.String()
	for _, wantText := range []string{"pr-42-comparison", "base-run-session", "cand-run-session"} {
		if !strings.Contains(comparisonBody, wantText) {
			t.Errorf("comparison detail missing %q: %s", wantText, comparisonBody)
		}
	}

	// Live watch update: create a new Run in sessionserver and verify the UI informer picks it up.
	createSessionServerRun(t, ctx, sessionClient, "eval-runner", "live-watch-run", "4444444", "gemini-2.5-pro", v1alpha1.RunPhaseRunning)
	deadline := time.Now().Add(5 * time.Second)
	for {
		liveResp := getPage("/github.com/gke-labs/eval-runner/runs/live-watch-run")
		if liveResp.Code == http.StatusOK && strings.Contains(liveResp.Body.String(), "live-watch-run") {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for UI Run informer to observe live-watch-run (last status: %d)", liveResp.Code)
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Cross-namespace query uses the uncached run server client.
	stagingResp := getPage("/github.com/gke-labs/eval-runner/runs/staging-run-session?namespace=staging")
	if stagingResp.Code != http.StatusOK {
		t.Fatalf("GET cross-namespace run detail = %d, want 200 (body: %s)", stagingResp.Code, stagingResp.Body.String())
	}
	if !strings.Contains(stagingResp.Body.String(), "staging-run-session") {
		t.Errorf("cross-namespace run detail missing staging-run-session: %s", stagingResp.Body.String())
	}

	// Kube-apiserver must have served ConfigMap and Comparison requests, and zero Run requests.
	if got := kubeStub.runRequests.Load(); got != 0 {
		t.Errorf("kube-apiserver received %d Run requests, want 0 when runServerURL is set", got)
	}
	if got := kubeStub.comparisonRequests.Load(); got == 0 {
		t.Errorf("kube-apiserver received 0 Comparison requests, want > 0")
	}
	if got := kubeStub.configMapRequests.Load(); got == 0 {
		t.Errorf("kube-apiserver received 0 ConfigMap requests, want > 0")
	}
}

func TestUIDefaultEmptyRunServerURLUsesKubeAPIServer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	kubeStub := newKubeAPIServerStub(t)
	kubeStub.addRun(&v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: "eval-runner",
			Name:      "kube-run",
		},
		Spec: v1alpha1.RunSpec{
			Repo: v1alpha1.RepoSpec{
				URL:    "https://github.com/gke-labs/eval-runner.git",
				Commit: "aaaaaaa",
			},
			Model: "gemini-2.5-pro",
		},
		Status: v1alpha1.RunStatus{
			Phase: v1alpha1.RunPhaseCompleted,
		},
	})

	kubeRestConfig := &rest.Config{Host: kubeStub.server.URL, QPS: -1}
	kubeClient, err := client.New(kubeRestConfig, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("create kube client: %v", err)
	}

	readers, err := newUIReaders(ctx, kubeRestConfig, kubeClient, "eval-runner", "", scheme)
	if err != nil {
		t.Fatalf("newUIReaders failed: %v", err)
	}

	cacheCtx, cancelCache := context.WithCancel(ctx)
	cacheDone := make(chan error, 1)
	go func() {
		cacheDone <- readers.start(cacheCtx)
	}()
	t.Cleanup(func() {
		cancelCache()
		<-cacheDone
	})

	if !readers.waitForSync(ctx) {
		t.Fatalf("readers.waitForSync returned false")
	}

	uiServer := ui.NewServer(ui.Config{
		Client:           readers.client,
		Cache:            readers.cache,
		CacheSyncChecker: readers.cacheSyncChecker,
		DefaultNamespace: "eval-runner",
	})

	req := httptest.NewRequest(http.MethodGet, "/github.com/gke-labs/eval-runner/runs/kube-run", nil)
	recorder := httptest.NewRecorder()
	uiServer.ServeHTTP(recorder, req)
	if recorder.Code != http.StatusOK {
		t.Fatalf("GET /github.com/gke-labs/eval-runner/runs/kube-run = %d, want 200 (body: %s)", recorder.Code, recorder.Body.String())
	}
	if !strings.Contains(recorder.Body.String(), "kube-run") {
		t.Errorf("run detail page missing kube-run: %s", recorder.Body.String())
	}
	if got := kubeStub.runRequests.Load(); got == 0 {
		t.Errorf("kube-apiserver received 0 Run requests, want > 0 when runServerURL is empty")
	}
}
