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
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"github.com/go-logr/logr/funcr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newModelCacheTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme corev1: %v", err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme v1alpha1: %v", err)
	}
	if err := sandboxv1beta1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme sandboxv1beta1: %v", err)
	}
	return scheme
}

func countModelCacheEntries(t *testing.T, baseDir string) int {
	t.Helper()
	matches, err := filepath.Glob(filepath.Join(baseDir, "model-cache", "*", "*.json"))
	if err != nil {
		t.Fatalf("glob model cache entries: %v", err)
	}
	return len(matches)
}

func TestNewModelCacheCredentialInjector(t *testing.T) {
	scheme := newModelCacheTestScheme(t)

	const (
		realGeminiKey    = "real-gemini-secret-value"
		realOpenAIKey    = "real-openai-secret-value"
		realAnthropicKey = "real-anthropic-secret-value"
	)

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY":    []byte(realGeminiKey + "\n"),
			"OPENAI_API_KEY":    []byte(realOpenAIKey),
			"ANTHROPIC_API_KEY": []byte(realAnthropicKey),
		},
	}
	geminiRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-gemini", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
	}
	openaiRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-openai", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Model: "openai/gpt-4o"},
	}
	anthropicRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-anthropic", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Model: "anthropic/claude-sonnet-4-5"},
	}
	mockRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mock", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Model: "mockllm/model"},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(secret, geminiRun, openaiRun, anthropicRun, mockRun).
		Build()

	var currentModelBaseURL string
	inject := NewModelCacheCredentialInjector(ModelCacheCredentialInjectorOptions{
		RunReader:           fakeClient,
		SecretReader:        fakeClient,
		ControllerNamespace: "eval-runner",
		ModelBaseURL:        func() string { return currentModelBaseURL },
	})

	t.Run("injects real Gemini key from per-run token header", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-gemini"))

		if err := inject(t.Context(), "", req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := req.Header.Get("x-goog-api-key"); got != realGeminiKey {
			t.Errorf("x-goog-api-key = %q, want %q", got, realGeminiKey)
		}
		if req.URL.Scheme != "https" {
			t.Errorf("scheme = %q, want https", req.URL.Scheme)
		}
	})

	t.Run("injects real OpenAI Bearer key from Authorization run token", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://api.openai.com/v1/chat/completions", nil)
		req.Header.Set("Authorization", "Bearer "+modelcache.FormatRunToken("run-openai"))

		if err := inject(t.Context(), "", req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := req.Header.Get("Authorization"); got != "Bearer "+realOpenAIKey {
			t.Errorf("Authorization = %q, want %q", got, "Bearer "+realOpenAIKey)
		}
	})

	t.Run("injects real Anthropic key from x-api-key run token and strips X-Eval-Runner-Run", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://api.anthropic.com/v1/messages", nil)
		req.Header.Set(modelcache.HeaderRunName, "run-anthropic")
		req.Header.Set("x-api-key", modelcache.FormatRunToken("run-anthropic"))

		if err := inject(t.Context(), "run-anthropic", req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if got := req.Header.Get("x-api-key"); got != realAnthropicKey {
			t.Errorf("x-api-key = %q, want %q", got, realAnthropicKey)
		}
		if got := req.Header.Get(modelcache.HeaderRunName); got != "" {
			t.Errorf("%s header not stripped: %q", modelcache.HeaderRunName, got)
		}
	})

	t.Run("honors http protocol and port when ModelBaseURL uses http://", func(t *testing.T) {
		currentModelBaseURL = "http://model-standin.eval-runner-sandbox.svc.cluster.local:18080"
		// Simulate resolveUpstreamURL defaulting scheme to https before InjectCredentials runs.
		req := httptest.NewRequest(http.MethodPost, "https://model-standin.eval-runner-sandbox.svc.cluster.local:18080/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-gemini"))

		if err := inject(t.Context(), "", req); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if req.URL.Scheme != "http" {
			t.Errorf("scheme = %q, want http", req.URL.Scheme)
		}
		if got := req.Header.Get("x-goog-api-key"); got != realGeminiKey {
			t.Errorf("x-goog-api-key = %q, want %q", got, realGeminiKey)
		}
	})

	t.Run("fails closed on host mismatch and strips internal run token", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://evil.example.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-gemini"))

		err := inject(t.Context(), "", req)
		if err == nil {
			t.Fatal("expected error for host mismatch")
		}
		if got := req.Header.Get("x-goog-api-key"); got != "" {
			t.Errorf("internal run token must be stripped even on failure, got %q", got)
		}
	})

	t.Run("fails closed on port mismatch for ModelBaseURL", func(t *testing.T) {
		currentModelBaseURL = "http://model-standin.eval-runner-sandbox.svc.cluster.local:18080"
		req := httptest.NewRequest(http.MethodPost, "https://model-standin.eval-runner-sandbox.svc.cluster.local:19999/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-gemini"))

		if err := inject(t.Context(), "", req); err == nil {
			t.Fatal("expected error for port mismatch")
		}
	})

	t.Run("fails closed on unknown Run", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-does-not-exist"))

		err := inject(t.Context(), "", req)
		if err == nil {
			t.Fatal("expected error for unknown Run")
		}
		if got := req.Header.Get("x-goog-api-key"); got != "" {
			t.Errorf("internal run token must be stripped on unknown Run, got %q", got)
		}
	})

	t.Run("fails closed on missing run token", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", "sandbox-placeholder")

		if err := inject(t.Context(), "", req); err == nil {
			t.Fatal("expected error when run token is missing")
		}
	})

	t.Run("fails closed for mock model without provider credential", func(t *testing.T) {
		currentModelBaseURL = ""
		req := httptest.NewRequest(http.MethodPost, "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-mock"))

		if err := inject(t.Context(), "", req); err == nil {
			t.Fatal("expected error for mock model")
		}
	})

	t.Run("fails closed when Secret key is missing", func(t *testing.T) {
		emptySecretClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(geminiRun).Build()
		injectMissingSecret := NewModelCacheCredentialInjector(ModelCacheCredentialInjectorOptions{
			RunReader:           emptySecretClient,
			SecretReader:        emptySecretClient,
			ControllerNamespace: "eval-runner",
		})
		req := httptest.NewRequest(http.MethodPost, "https://generativelanguage.googleapis.com/v1beta/models/gemini-2.5-flash:generateContent", nil)
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken("run-gemini"))

		if err := injectMissingSecret(t.Context(), "", req); err == nil {
			t.Fatal("expected error when model-credentials Secret is missing")
		}
	})
}

func TestNewModelCacheModeResolver(t *testing.T) {
	scheme := newModelCacheTestScheme(t)

	runs := []runtime.Object{
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "run-record",
				Namespace:   "eval-runner",
				Annotations: map[string]string{discovery.AnnotationModelCacheMode: "record"},
			},
		},
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "run-replay",
				Namespace:   "eval-runner",
				Annotations: map[string]string{discovery.AnnotationModelCacheMode: "replay"},
			},
		},
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "run-off",
				Namespace:   "eval-runner",
				Annotations: map[string]string{discovery.AnnotationModelCacheMode: "off"},
			},
		},
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:        "run-invalid",
				Namespace:   "eval-runner",
				Annotations: map[string]string{discovery.AnnotationModelCacheMode: "bogus"},
			},
		},
		&v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      "run-default",
				Namespace: "eval-runner",
			},
		},
	}

	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithRuntimeObjects(runs...).Build()

	var logMu sync.Mutex
	var logLines []string
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	clusterMode := modelcache.ModeOff
	resolve := NewModelCacheModeResolver(fakeClient, "eval-runner", func() modelcache.Mode { return clusterMode }, logger)

	if got := resolve(t.Context(), "run-record"); got != modelcache.ModeRecord {
		t.Errorf("run-record mode = %q, want record", got)
	}
	if got := resolve(t.Context(), "run-replay"); got != modelcache.ModeReplay {
		t.Errorf("run-replay mode = %q, want replay", got)
	}
	if got := resolve(t.Context(), "run-default"); got != modelcache.ModeOff {
		t.Errorf("run-default mode = %q, want off", got)
	}
	if got := resolve(t.Context(), "run-unknown"); got != modelcache.ModeOff {
		t.Errorf("run-unknown mode = %q, want off", got)
	}

	// Switch cluster mode to record: explicit "off" annotation wins, invalid/default inherit cluster mode.
	clusterMode = modelcache.ModeRecord
	if got := resolve(t.Context(), "run-off"); got != modelcache.ModeOff {
		t.Errorf("run-off mode with cluster=record = %q, want off", got)
	}
	if got := resolve(t.Context(), "run-default"); got != modelcache.ModeRecord {
		t.Errorf("run-default mode with cluster=record = %q, want record", got)
	}
	if got := resolve(t.Context(), "run-invalid"); got != modelcache.ModeRecord {
		t.Errorf("run-invalid mode with cluster=record = %q, want fallback record", got)
	}

	logMu.Lock()
	allLogs := strings.Join(logLines, "\n")
	logMu.Unlock()
	if !strings.Contains(allLogs, "invalid mode annotation; falling back to cluster mode") {
		t.Errorf("expected invalid mode fallback log, got:\n%s", allLogs)
	}
}

// TestModelCacheEndToEnd_HTTPProxyPath proves the full HTTP proxy path with cluster mode "off",
// per-Run record/replay annotation overrides, service-portal per-run token replacement, central
// InjectCredentials over an http:// ModelBaseURL, placeholder restoration, 0 upstream calls on
// replay hit, and Stats()/log observability.
func TestModelCacheEndToEnd_HTTPProxyPath(t *testing.T) {
	scheme := newModelCacheTestScheme(t)
	cacheDir := t.TempDir()
	store := modelcache.NewDirStore(cacheDir)

	const (
		realGeminiKey = "live-gemini-api-key-e2e"
		recordUUID    = "550e8400-e29b-41d4-a716-446655440000"
		replayUUID    = "99999999-8888-7777-6666-555555555555"
	)

	var upstreamCalls atomic.Int32
	var lastUpstreamKey atomic.Value
	var lastUpstreamRunHeader atomic.Value
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		lastUpstreamKey.Store(request.Header.Get("x-goog-api-key"))
		lastUpstreamRunHeader.Store(request.Header.Get(modelcache.HeaderRunName))
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		_, _ = writer.Write([]byte(`{"candidates":[{"content":{"role":"model","parts":[{"text":"resolved pod ` + recordUUID + `"}]}}]}`))
	}))
	defer upstream.Close()

	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}

	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte(realGeminiKey),
		},
	}
	runRecord := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "run-http-record",
			Namespace:   "eval-runner",
			Annotations: map[string]string{discovery.AnnotationModelCacheMode: string(modelcache.ModeRecord)},
		},
		Spec: v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
	}
	runReplay := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:        "run-http-replay",
			Namespace:   "eval-runner",
			Annotations: map[string]string{discovery.AnnotationModelCacheMode: string(modelcache.ModeReplay)},
		},
		Spec: v1alpha1.RunSpec{Model: "google/gemini-2.5-flash"},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(secret, runRecord, runReplay).
		Build()

	var logMu sync.Mutex
	var logLines []string
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	var handler *modelcache.HTTPHandler
	handler = modelcache.NewHTTPHandler(modelcache.HTTPOptions{
		// Cluster mode stays off; per-Run annotations drive record and replay.
		Mode:   modelcache.ModeOff,
		Store:  store,
		Logger: logger,
		InjectCredentials: NewModelCacheCredentialInjector(ModelCacheCredentialInjectorOptions{
			RunReader:           fakeClient,
			SecretReader:        fakeClient,
			ControllerNamespace: "eval-runner",
			ModelBaseURL:        func() string { return upstream.URL },
			Logger:              logger,
		}),
		ResolveMode: NewModelCacheModeResolver(
			fakeClient,
			"eval-runner",
			func() modelcache.Mode { return handler.Mode() },
			logger,
		),
	})
	proxy := httptest.NewServer(handler)
	defer proxy.Close()

	// Helper simulating portal-node-agent forwarding to BackendUrl:
	// preserves original upstream Host header and replaces API key with per-run token.
	sendViaPortal := func(t *testing.T, runName string, promptUUID string) (int, string) {
		t.Helper()
		payload := `{"contents":[{"role":"user","parts":[{"text":"diagnose pod ` + promptUUID + `"}]}]}`
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, proxy.URL+"/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(payload))
		if err != nil {
			t.Fatalf("build request: %v", err)
		}
		req.Host = upstreamURL.Host
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-goog-api-key", modelcache.FormatRunToken(runName))

		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do request: %v", err)
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		return resp.StatusCode, string(raw)
	}

	// Run 1 (record): hits fake upstream once with real API key injected and records normalized entry.
	recordStatus, recordBody := sendViaPortal(t, runRecord.Name, recordUUID)
	if recordStatus != http.StatusOK {
		t.Fatalf("Run 1 (record) status = %d, want 200 (body=%s)", recordStatus, recordBody)
	}
	if !strings.Contains(recordBody, "resolved pod "+recordUUID) {
		t.Errorf("Run 1 (record) body = %s, want resolved pod %s", recordBody, recordUUID)
	}
	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstream calls after Run 1 = %d, want 1", upstreamCalls.Load())
	}
	if gotKey, _ := lastUpstreamKey.Load().(string); gotKey != realGeminiKey {
		t.Errorf("upstream x-goog-api-key = %q, want %q", gotKey, realGeminiKey)
	}
	if gotRunHeader, _ := lastUpstreamRunHeader.Load().(string); gotRunHeader != "" {
		t.Errorf("upstream %s leaked: %q", modelcache.HeaderRunName, gotRunHeader)
	}
	if got := countModelCacheEntries(t, cacheDir); got != 1 {
		t.Fatalf("cached entries after Run 1 = %d, want 1", got)
	}

	// Run 2 (replay): sends fresh UUID, returns cached response with fresh UUID restored, 0 upstream calls.
	replayStatus, replayBody := sendViaPortal(t, runReplay.Name, replayUUID)
	if replayStatus != http.StatusOK {
		t.Fatalf("Run 2 (replay) status = %d, want 200 (body=%s)", replayStatus, replayBody)
	}
	if !strings.Contains(replayBody, "resolved pod "+replayUUID) {
		t.Errorf("Run 2 (replay) body = %s, want restored UUID %s", replayBody, replayUUID)
	}
	if strings.Contains(replayBody, recordUUID) {
		t.Errorf("Run 2 (replay) body leaked original UUID %s: %s", recordUUID, replayBody)
	}
	if upstreamCalls.Load() != 1 {
		t.Errorf("upstream calls after Run 2 replay hit = %d, want 1 (0 calls for Run 2)", upstreamCalls.Load())
	}
	stats := handler.Stats()
	if stats.Hits != 1 || stats.Misses != 0 || stats.Records != 1 {
		t.Errorf("handler.Stats() = %+v, want {Hits:1 Misses:0 Records:1}", stats)
	}

	logMu.Lock()
	allLogs := strings.Join(logLines, "\n")
	logMu.Unlock()
	for _, want := range []string{
		`"msg"="modelcache: record"`,
		`"msg"="modelcache: hit"`,
		`"source"="http"`,
		`"model"="gemini-2.5-flash"`,
		`"runName"="run-http-record"`,
		`"runName"="run-http-replay"`,
	} {
		if !strings.Contains(allLogs, want) {
			t.Errorf("expected log substring %q in:\n%s", want, allLogs)
		}
	}
}

// TestModelCacheEndToEnd_SessionPath proves AnnotationModelCacheMode propagation from Run to child
// Session and full Session/SessionMessage record -> replay execution with cluster mode "off",
// fresh UUID placeholder restoration, 0 upstream Generate() calls on replay, and structured logs.
func TestModelCacheEndToEnd_SessionPath(t *testing.T) {
	scheme := newModelCacheTestScheme(t)
	cacheDir := t.TempDir()
	store := modelcache.NewDirStore(cacheDir)

	const (
		recordUUID = "550e8400-e29b-41d4-a716-446655440000"
		replayUUID = "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"
	)

	var logMu sync.Mutex
	var logLines []string
	logger := funcr.New(func(prefix, args string) {
		logMu.Lock()
		logLines = append(logLines, prefix+" "+args)
		logMu.Unlock()
	}, funcr.Options{})

	var upstreamCalls atomic.Int32
	upstreamModel := funcModel(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		upstreamCalls.Add(1)
		return &agent.Response{
			Text:         "session answer for " + recordUUID,
			InputTokens:  12,
			OutputTokens: 8,
		}, nil
	})

	runSessionTurn := func(t *testing.T, runName string, cacheMode modelcache.Mode, promptUUID string) v1alpha1.Session {
		t.Helper()
		timeout := 300
		run := &v1alpha1.Run{
			ObjectMeta: metav1.ObjectMeta{
				Name:      runName,
				Namespace: "eval-runner",
				UID:       types.UID(runName + "-uid"),
				Annotations: map[string]string{
					discovery.AnnotationModelCacheMode: string(cacheMode),
				},
			},
			Spec: v1alpha1.RunSpec{
				Repo: v1alpha1.RepoSpec{
					URL:    "https://github.com/example/repo.git",
					Commit: "0123456789abcdef0123456789abcdef01234567",
				},
				Model: "google/gemini-2.5-flash",
			},
			Status: v1alpha1.RunStatus{
				Phase: v1alpha1.RunPhaseRunning,
			},
		}
		manifest := &v1alpha1.Manifest{
			Evals: []v1alpha1.ManifestEval{
				{
					ID:        "agent/task",
					Spec:      "eval.py@agent",
					Image:     "example/task:latest",
					Command:   []string{"verify.sh"},
					Resources: []v1alpha1.ManifestResource{{Type: "sandbox"}},
					Agent: &v1alpha1.ManifestEvalAgent{
						InstructionPath: "/workspace/out/inst.md",
						TimeoutSeconds:  &timeout,
					},
				},
			},
		}
		fakeSandbox := &sandboxclient.FakeClient{
			ExecFn: func(_ int, _ context.Context, _ sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
				return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
			},
			ReadFileFn: func(_ context.Context, path string) ([]byte, error) {
				if path == "/out/inst.md" || path == "out/inst.md" || path == "/workspace/out/inst.md" {
					return []byte("inspect pod " + promptUUID), nil
				}
				return nil, fmt.Errorf("file not found: %s", path)
			},
		}

		fakeClient := fake.NewClientBuilder().
			WithScheme(scheme).
			WithObjects(run).
			WithStatusSubresource(run, &v1alpha1.Session{}, &v1alpha1.SessionMessage{}).
			Build()

		runReconciler := &RunReconciler{
			Client:              fakeClient,
			APIReader:           fakeClient,
			Scheme:              scheme,
			ControllerNamespace: "eval-runner",
			SandboxNamespace:    "eval-runner-sandbox",
			SandboxClient:       fakeSandbox,
			ArtifactSink:        &artifacts.LocalDirStore{BaseDir: t.TempDir()},
			AgentModel:          upstreamModel,
		}
		runReconciler.SetCachedManifest(run.Namespace, run.Name, manifest)

		sessionReconciler := &SessionReconciler{
			Client:    fakeClient,
			APIReader: fakeClient,
			Scheme:    scheme,
		}
		messageReconciler := &SessionMessageReconciler{
			Client:           fakeClient,
			APIReader:        fakeClient,
			Scheme:           scheme,
			SandboxNamespace: "eval-runner-sandbox",
			SandboxClient:    fakeSandbox,
			AgentModel:       upstreamModel,
			ModelCacheMode:   modelcache.ModeOff, // Cluster default remains off.
			ModelCacheStore:  store,
			Logger:           logger,
		}

		req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

		// Turn 1: create task Sandbox.
		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("%s turn 1 error: %v", runName, err)
		}
		var sandboxList sandboxv1beta1.SandboxList
		if err := fakeClient.List(t.Context(), &sandboxList, client.InNamespace("eval-runner-sandbox")); err != nil {
			t.Fatalf("%s list sandboxes: %v", runName, err)
		}
		if len(sandboxList.Items) != 1 {
			t.Fatalf("%s expected 1 sandbox, got %d", runName, len(sandboxList.Items))
		}
		pod := &corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: sandboxList.Items[0].Name, Namespace: "eval-runner-sandbox"},
			Status: corev1.PodStatus{
				Phase:      corev1.PodRunning,
				PodIP:      "10.244.0.88",
				Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
			},
		}
		if err := fakeClient.Create(t.Context(), pod); err != nil {
			t.Fatalf("%s create pod: %v", runName, err)
		}

		// Turn 2: RunReconciler reads instruction and creates child Session with propagated annotation.
		if _, err := runReconciler.Reconcile(t.Context(), req); err != nil {
			t.Fatalf("%s turn 2 error: %v", runName, err)
		}
		var updatedRun v1alpha1.Run
		if err := fakeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil {
			t.Fatalf("%s reload run: %v", runName, err)
		}
		sessionName := updatedRun.Status.Evals[0].SessionName
		if sessionName == "" {
			t.Fatalf("%s expected child SessionName on task status", runName)
		}

		var createdSession v1alpha1.Session
		if err := fakeClient.Get(t.Context(), types.NamespacedName{Namespace: run.Namespace, Name: sessionName}, &createdSession); err != nil {
			t.Fatalf("%s get child Session %s: %v", runName, sessionName, err)
		}
		if got := createdSession.Annotations[discovery.AnnotationModelCacheMode]; got != string(cacheMode) {
			t.Fatalf("%s child Session annotation %s = %q, want %q", runName, discovery.AnnotationModelCacheMode, got, cacheMode)
		}

		// Drive SessionReconciler + SessionMessageReconciler until terminal.
		terminalSession := reconcileSessionUntilTerminal(t, sessionReconciler, messageReconciler, run.Namespace, sessionName, 20)
		if terminalSession.Status.Phase != v1alpha1.SessionPhaseSucceeded {
			t.Fatalf("%s Session phase = %s (%s), want Succeeded", runName, terminalSession.Status.Phase, terminalSession.Status.Message)
		}

		// Verify assistant SessionMessage response text has the expected UUID.
		var messageList v1alpha1.SessionMessageList
		if err := fakeClient.List(t.Context(), &messageList); err != nil {
			t.Fatalf("%s list SessionMessages: %v", runName, err)
		}
		foundAssistant := false
		for _, message := range messageList.Items {
			if message.Spec.SessionName == sessionName && message.Spec.Role == v1alpha1.SessionMessageRoleAssistant {
				foundAssistant = true
				wantText := "session answer for " + promptUUID
				if message.Status.Text != wantText {
					t.Errorf("%s assistant text = %q, want %q", runName, message.Status.Text, wantText)
				}
			}
		}
		if !foundAssistant {
			t.Fatalf("%s expected assistant SessionMessage for Session %s", runName, sessionName)
		}
		return terminalSession
	}

	// Run 1 (record): calls upstream Generate() once and populates cache.
	runSessionTurn(t, "run-session-record", modelcache.ModeRecord, recordUUID)
	if upstreamCalls.Load() != 1 {
		t.Fatalf("upstream Generate() calls after Run 1 = %d, want 1", upstreamCalls.Load())
	}
	if got := countModelCacheEntries(t, cacheDir); got != 1 {
		t.Fatalf("cached entries after Run 1 = %d, want 1", got)
	}

	// Run 2 (replay): serves from cache with restored UUID and 0 upstream Generate() calls.
	runSessionTurn(t, "run-session-replay", modelcache.ModeReplay, replayUUID)
	if upstreamCalls.Load() != 1 {
		t.Errorf("upstream Generate() calls after Run 2 replay = %d, want 1 (0 calls for Run 2)", upstreamCalls.Load())
	}

	logMu.Lock()
	allLogs := strings.Join(logLines, "\n")
	logMu.Unlock()
	for _, want := range []string{
		`"msg"="modelcache: record"`,
		`"msg"="modelcache: hit"`,
		`"source"="model"`,
		`"model"="google/gemini-2.5-flash"`,
		`"runName"="run-session-record"`,
		`"runName"="run-session-replay"`,
	} {
		if !strings.Contains(allLogs, want) {
			t.Errorf("expected log substring %q in:\n%s", want, allLogs)
		}
	}
}
