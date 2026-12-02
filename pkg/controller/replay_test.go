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
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/agent"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func newReplayTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(v1alpha1): %v", err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme(corev1): %v", err)
	}
	return scheme
}

func TestReplayModeForRunGuaranteesReplayNeverRecords(t *testing.T) {
	liveBase := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "base-abc1234"}}
	if got := ReplayModeForRun(liveBase); got != replay.ModeRecord {
		t.Fatalf("live base-* mode = %q, want %q", got, replay.ModeRecord)
	}

	replayBaseTopUp := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "base-abc1234-2",
			Labels: map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
	}
	if got := ReplayModeForRun(replayBaseTopUp); got != replay.ModeReplay {
		t.Fatalf("marked replay base-* mode = %q, want %q (must never record)", got, replay.ModeReplay)
	}
	if IsLiveBaselineRun(replayBaseTopUp) {
		t.Fatalf("marked replay base-* must not be treated as live baseline Run")
	}

	replayPR := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:   "pr-42-1",
			Labels: map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
	}
	if got := ReplayModeForRun(replayPR); got != replay.ModeReplay {
		t.Fatalf("marked replay pr-* mode = %q, want %q", got, replay.ModeReplay)
	}

	livePR := &v1alpha1.Run{ObjectMeta: metav1.ObjectMeta{Name: "pr-42-1"}}
	if got := ReplayModeForRun(livePR); got != replay.ModePassthrough {
		t.Fatalf("live pr-* mode = %q, want %q", got, replay.ModePassthrough)
	}
}

func TestServicePortalOptionsValidateModelReplayBackendURL(t *testing.T) {
	valid := ServicePortalOptions{
		ModelReplayBackendURL: "http://eval-runner-controller-replay.eval-runner.svc:8085",
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid ModelReplayBackendURL, got error: %v", err)
	}

	invalidURLs := []string{
		"ftp://example.com:8085",
		"http://user:pass@example.com:8085",
		"http://example.com:8085/nonroot",
		"http://example.com:8085?foo=bar",
		"http://example.com:8085#frag",
		"http://:8085",
	}
	for _, invalidURL := range invalidURLs {
		opts := ServicePortalOptions{ModelReplayBackendURL: invalidURL}
		if err := opts.Validate(); err == nil {
			t.Errorf("expected validation error for ModelReplayBackendURL %q", invalidURL)
		}
	}
}

func TestServicePortalReplayEndToEndCredentialIsolationAndPersistence(t *testing.T) {
	const realGeminiKey = "real-gemini-secret-never-sent-to-sandbox"
	ctx := t.Context()

	var upstreamCalls atomic.Int64
	var receivedAPIKeysMu sync.Mutex
	var receivedAPIKeys []string
	var receivedSpoofHeaders []string

	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamCalls.Add(1)
		receivedAPIKeysMu.Lock()
		receivedAPIKeys = append(receivedAPIKeys, request.Header.Get("x-goog-api-key"))
		receivedSpoofHeaders = append(receivedSpoofHeaders, request.Header.Get("X-Eval-Runner-Run"))
		receivedAPIKeysMu.Unlock()

		body, _ := io.ReadAll(request.Body)
		writer.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(body), "changed-tool-output") {
			_, _ = writer.Write([]byte(`{
				"candidates":[{"content":{"role":"model","parts":[{"text":"live fallback after tool divergence"}]},"finishReason":"STOP"}],
				"usageMetadata":{"promptTokenCount":75,"candidatesTokenCount":20,"totalTokenCount":95}
			}`))
			return
		}
		_, _ = writer.Write([]byte(`{
			"candidates":[{"content":{"role":"model","parts":[{"text":"using cluster eval-cluster-111111"}]},"finishReason":"STOP"}],
			"usageMetadata":{"promptTokenCount":110,"candidatesTokenCount":30,"totalTokenCount":140}
		}`))
	}))
	defer upstream.Close()

	var eventsMu sync.Mutex
	var events []replay.LogEvent

	sink := artifacts.NewInMemorySink()
	scheme := newReplayTestScheme(t)

	modelSecret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      DefaultModelCredentialsSecretName,
			Namespace: "eval-runner",
		},
		Data: map[string][]byte{
			"GEMINI_API_KEY": []byte(realGeminiKey),
		},
	}

	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "base-1111111",
			Namespace: "eval-runner",
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/suite", Commit: "1111111"},
			Model: "google/gemini-2.5-flash",
		},
	}
	replayRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-55-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/suite", Commit: "2222222"},
			Model: "google/gemini-2.5-flash",
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(modelSecret, baseRun, replayRun).
		WithStatusSubresource(baseRun, replayRun).
		Build()

	reconciler := &RunReconciler{
		Client:              fakeClient,
		APIReader:           fakeClient,
		Scheme:              scheme,
		ControllerNamespace: "eval-runner",
		ArtifactSink:        sink,
		ReplayManager: NewReplayManager(ReplayManagerOptions{
			EventLogger: func(event replay.LogEvent) {
				eventsMu.Lock()
				events = append(events, event)
				eventsMu.Unlock()
			},
		}),
	}

	portalServer := httptest.NewServer(reconciler.ModelReplayHandler())
	defer portalServer.Close()

	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{ID: "task-a", Spec: "evals/a.py"}},
		Replay: &v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{Name: "cluster_id", Pattern: `eval-cluster-[0-9]{6}`},
			},
		},
	}

	upstreamBaseURL := strings.Replace(upstream.URL, "127.0.0.1", "localhost", 1)
	portalBackendURL := strings.Replace(portalServer.URL, "127.0.0.1", "localhost", 1)
	servicePortalOptions := ServicePortalOptions{
		ModelBaseURL:          upstreamBaseURL,
		ModelReplayBackendURL: portalBackendURL,
	}

	// Step 1: Prepare service portal binding for live base-* Run.
	basePolicy, baseSecrets, baseCredential, err := reconciler.prepareServicePortalBinding(ctx, baseRun, manifest, "task-a", servicePortalOptions)
	if err != nil {
		t.Fatalf("prepareServicePortalBinding(base): %v", err)
	}
	if err := basePolicy.Validate(); err != nil {
		t.Fatalf("base egress policy invalid: %v", err)
	}
	if baseCredential == nil || baseCredential.BackendURL != portalBackendURL {
		t.Fatalf("expected BackendURL %q on model credential, got %+v", portalBackendURL, baseCredential)
	}

	// Verify credential isolation: bound pod secrets MUST NOT contain the real API key.
	for name, secretBytes := range baseSecrets {
		if strings.Contains(string(secretBytes), realGeminiKey) {
			t.Fatalf("pod secret %q leaked real upstream API key!", name)
		}
	}
	if len(baseSecrets[replaySessionCredentialName]) == 0 {
		t.Fatalf("expected opaque replay session token in pod secrets")
	}

	// Simulate the service portal gateway applying ReplaceHeaders on egress from sandbox.
	sandboxHeaders := http.Header{
		"X-Goog-Api-Key":    []string{discovery.PlaceholderModelCredential},
		"X-Eval-Runner-Run": []string{"attacker-spoofed-run"},
		"Content-Type":      []string{"application/json"},
	}
	matchedBaseRule := basePolicy.Match(portalsv1.ProtocolHTTP, baseCredential.Host, baseCredential.Port)
	if matchedBaseRule == nil {
		t.Fatalf("expected base policy to match %s:%d", baseCredential.Host, baseCredential.Port)
	}
	if matchedBaseRule.GetHttp().GetEffects().GetBackendUrl() != portalBackendURL {
		t.Fatalf("matched rule BackendUrl = %q, want %q", matchedBaseRule.GetHttp().GetEffects().GetBackendUrl(), portalBackendURL)
	}
	if err := matchedBaseRule.ApplyEffects(sandboxHeaders, func(name string) ([]byte, error) {
		val, ok := baseSecrets[name]
		if !ok {
			return nil, errors.New("secret not found")
		}
		return val, nil
	}); err != nil {
		t.Fatalf("ApplyEffects(base): %v", err)
	}

	// Send the gateway-transformed request to the controller's ModelReplayHandler.
	baseBody := `{"contents":[{"role":"user","parts":[{"text":"check eval-cluster-111111"}]}]}`
	req, err := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(baseBody))
	if err != nil {
		t.Fatalf("NewRequest(base): %v", err)
	}
	req.Header = sandboxHeaders.Clone()

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do(base): %v", err)
	}
	respBody, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK || !strings.Contains(string(respBody), "eval-cluster-111111") {
		t.Fatalf("unexpected base response: status=%d body=%s", resp.StatusCode, string(respBody))
	}

	// Step 2: Finalize base Run -> persists recorded trajectory to ArtifactSink and publishes status.Replay.
	baseReplayStatus := reconciler.finalizeRunReplay(ctx, baseRun)
	if baseReplayStatus == nil || baseReplayStatus.RecordingPath == "" {
		t.Fatalf("expected persisted RecordingPath for base Run, got %+v", baseReplayStatus)
	}
	if baseReplayStatus.Mode != string(replay.ModeRecord) || baseReplayStatus.Recorded != 1 || baseReplayStatus.LiveInputTokens != 110 {
		t.Fatalf("unexpected base RunReplayStatus: %+v", baseReplayStatus)
	}
	baseRun.Status.Replay = baseReplayStatus
	if err := fakeClient.Status().Update(ctx, baseRun); err != nil {
		t.Fatalf("update baseRun status: %v", err)
	}

	// Step 3: Prepare service portal binding for marked replay Run -> loads baseRun's recording from ArtifactSink.
	replayPolicy, replaySecrets, replayCredential, err := reconciler.prepareServicePortalBinding(ctx, replayRun, manifest, "task-a", servicePortalOptions)
	if err != nil {
		t.Fatalf("prepareServicePortalBinding(replay): %v", err)
	}
	for name, secretBytes := range replaySecrets {
		if strings.Contains(string(secretBytes), realGeminiKey) {
			t.Fatalf("replay pod secret %q leaked real upstream API key!", name)
		}
	}

	matchedReplayRule := replayPolicy.Match(portalsv1.ProtocolHTTP, replayCredential.Host, replayCredential.Port)
	if matchedReplayRule == nil {
		t.Fatalf("expected replay policy to match %s:%d", replayCredential.Host, replayCredential.Port)
	}
	replayHeaders := http.Header{
		"X-Goog-Api-Key": []string{discovery.PlaceholderModelCredential},
		"Content-Type":   []string{"application/json"},
	}
	if err := matchedReplayRule.ApplyEffects(replayHeaders, func(name string) ([]byte, error) {
		val, ok := replaySecrets[name]
		if !ok {
			return nil, errors.New("secret not found")
		}
		return val, nil
	}); err != nil {
		t.Fatalf("ApplyEffects(replay): %v", err)
	}

	// 3a. Matching request (with different cluster_id matched by Manifest.Replay custom rule) -> HIT with 0 upstream calls!
	callsBeforeHit := upstreamCalls.Load()
	hitReq, _ := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent",
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"check eval-cluster-999999"}]}]}`))
	hitReq.Header = replayHeaders.Clone()
	hitResp, err := http.DefaultClient.Do(hitReq)
	if err != nil {
		t.Fatalf("Do(replay hit): %v", err)
	}
	hitBody, _ := io.ReadAll(hitResp.Body)
	_ = hitResp.Body.Close()
	if hitResp.StatusCode != http.StatusOK {
		t.Fatalf("replay hit status = %d, want 200; body=%s", hitResp.StatusCode, string(hitBody))
	}
	if upstreamCalls.Load() != callsBeforeHit {
		t.Fatalf("expected 0 upstream calls on replay hit, got %d", upstreamCalls.Load()-callsBeforeHit)
	}
	if !strings.Contains(string(hitBody), "using cluster eval-cluster-999999") {
		t.Fatalf("expected custom rule placeholder restored in replayed response, got %s", string(hitBody))
	}

	// 3b. Divergent request -> MISS, falls through to live upstream with real key, logs closest-miss context.
	missReq, _ := http.NewRequest(http.MethodPost, portalServer.URL+"/v1beta/models/gemini-2.5-flash:generateContent",
		strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"changed-tool-output eval-cluster-999999"}]}]}`))
	missReq.Header = replayHeaders.Clone()
	missResp, err := http.DefaultClient.Do(missReq)
	if err != nil {
		t.Fatalf("Do(replay miss): %v", err)
	}
	missBody, _ := io.ReadAll(missResp.Body)
	_ = missResp.Body.Close()
	if missResp.StatusCode != http.StatusOK || !strings.Contains(string(missBody), "live fallback after tool divergence") {
		t.Fatalf("unexpected miss fallback response: status=%d body=%s", missResp.StatusCode, string(missBody))
	}
	if upstreamCalls.Load() != callsBeforeHit+1 {
		t.Fatalf("expected 1 upstream fallback call on miss, got %d", upstreamCalls.Load()-callsBeforeHit)
	}

	// Finalize replay Run -> reports metrics, NEVER persists a trajectory recording to ArtifactSink!
	replayStatus := reconciler.finalizeRunReplay(ctx, replayRun)
	if replayStatus == nil {
		t.Fatalf("expected RunReplayStatus for replay Run")
	}
	if replayStatus.RecordingPath != "" {
		t.Fatalf("replay Run must NEVER persist a recording path, got %q", replayStatus.RecordingPath)
	}
	if replayStatus.Mode != string(replay.ModeReplay) || replayStatus.Hits != 1 || replayStatus.Misses != 1 {
		t.Fatalf("unexpected replay status: %+v", replayStatus)
	}
	if replayStatus.ReplayInputTokens != 110 || replayStatus.ReplayOutputTokens != 30 {
		t.Fatalf("unexpected replay tokens: %+v", replayStatus)
	}
	if replayStatus.LiveInputTokens != 75 || replayStatus.LiveOutputTokens != 20 {
		t.Fatalf("unexpected live fallback tokens: %+v", replayStatus)
	}
	if replayStatus.FirstMissReason != string(replay.MissReasonNotFound) || replayStatus.FirstMissSummary == "" {
		t.Fatalf("expected FirstMissReason and FirstMissSummary, got %+v", replayStatus)
	}
	if _, loadErr := sink.Load(ctx, "mem://runs/2222222/trajectories/pr-55-1.json"); loadErr == nil {
		t.Fatalf("replay Run must never write trajectory file to ArtifactSink")
	}

	// Verify upstream always received the real API key and never the spoofed header.
	receivedAPIKeysMu.Lock()
	defer receivedAPIKeysMu.Unlock()
	if len(receivedAPIKeys) != 2 {
		t.Fatalf("expected 2 total upstream calls (1 record + 1 miss fallthrough), got %d", len(receivedAPIKeys))
	}
	for i, key := range receivedAPIKeys {
		if key != realGeminiKey {
			t.Fatalf("upstream call %d received API key %q, want real key", i, key)
		}
	}
	for i, spoof := range receivedSpoofHeaders {
		if spoof != "" {
			t.Fatalf("upstream call %d leaked X-Eval-Runner-Run header %q", i, spoof)
		}
	}
}

func TestControllerAgentModelRecordAndReplayWithArtifactSink(t *testing.T) {
	ctx := t.Context()
	sink := artifacts.NewInMemorySink()
	scheme := newReplayTestScheme(t)

	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-aaaa111", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/agent-suite", Commit: "aaaa111"},
			Model: "google/gemini-2.5-flash",
		},
	}
	replayRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-10-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/agent-suite", Commit: "bbbb222"},
			Model: "google/gemini-2.5-flash",
		},
	}

	fakeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(baseRun, replayRun).
		WithStatusSubresource(baseRun, replayRun).
		Build()

	sharedReplayManager := NewReplayManager(ReplayManagerOptions{})
	reconciler := &RunReconciler{
		Client:        fakeClient,
		APIReader:     fakeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: sharedReplayManager,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:        fakeClient,
		APIReader:     fakeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: sharedReplayManager,
	}

	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{ID: "agent-task", Spec: "evals/agent"}},
		Replay: &v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{Name: "pod_suffix", Pattern: `sandbox-[0-9]{4}`},
			},
		},
	}
	reconciler.SetCachedManifest(baseRun.Namespace, baseRun.Name, manifest)
	reconciler.SetCachedManifest(replayRun.Namespace, replayRun.Name, manifest)

	// Step 1: Live base-* Run records a 2-turn agent loop.
	var baseLiveCalls int
	baseInnerModel := agentModelFunc(func(_ context.Context, request agent.Request) (*agent.Response, error) {
		baseLiveCalls++
		if baseLiveCalls == 1 {
			return &agent.Response{
				ToolCalls:    []agent.ToolCall{{ID: "tc-1", Command: "echo sandbox-1234"}},
				InputTokens:  80,
				OutputTokens: 20,
			}, nil
		}
		return &agent.Response{
			Text:         "verified sandbox-1234",
			InputTokens:  100,
			OutputTokens: 25,
		}, nil
	})

	baseSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-base-loop", Namespace: baseRun.Namespace},
		Spec:       v1alpha1.SessionSpec{RunName: baseRun.Name, TaskID: "agent-task", Model: baseRun.Spec.Model},
	}
	wrappedBase, err := messageReconciler.wrapAgentModelWithReplay(ctx, baseSession, 0, baseInnerModel)
	if err != nil {
		t.Fatalf("wrapAgentModelWithReplay(base): %v", err)
	}
	baseResult, err := agent.Run(ctx, wrappedBase, agentExecutorFunc(func(_ context.Context, command string) (agent.ExecuteResult, error) {
		return agent.ExecuteResult{Stdout: "ok:" + command, ExitCode: 0}, nil
	}), agent.Options{
		Instruction: "check sandbox-1234",
	})
	if err != nil {
		t.Fatalf("agent.Run(base): %v", err)
	}
	if len(baseResult.Steps) == 0 || baseResult.Steps[len(baseResult.Steps)-1].Text != "verified sandbox-1234" {
		t.Fatalf("unexpected base final step: %+v", baseResult.Steps)
	}

	baseReplayStatus := reconciler.finalizeRunReplay(ctx, baseRun)
	if baseReplayStatus == nil || baseReplayStatus.RecordingPath == "" || baseReplayStatus.Recorded != 2 {
		t.Fatalf("unexpected base replay status: %+v", baseReplayStatus)
	}
	baseRun.Status.Replay = baseReplayStatus
	if err := fakeClient.Status().Update(ctx, baseRun); err != nil {
		t.Fatalf("update baseRun status: %v", err)
	}

	// Step 2: Marked replay Run executes the same agent task with a different pod_suffix -> 100% replay hits, 0 live calls!
	var replayLiveCalls int
	replayInnerModel := agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		replayLiveCalls++
		return &agent.Response{Text: "unexpected live call"}, nil
	})

	replaySession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-replay-loop", Namespace: replayRun.Namespace},
		Spec:       v1alpha1.SessionSpec{RunName: replayRun.Name, TaskID: "agent-task", Model: replayRun.Spec.Model},
	}
	wrappedReplay, err := messageReconciler.wrapAgentModelWithReplay(ctx, replaySession, 0, replayInnerModel)
	if err != nil {
		t.Fatalf("wrapAgentModelWithReplay(replay): %v", err)
	}
	var executedTools []string
	replayResult, err := agent.Run(ctx, wrappedReplay, agentExecutorFunc(func(_ context.Context, command string) (agent.ExecuteResult, error) {
		executedTools = append(executedTools, command)
		return agent.ExecuteResult{Stdout: "ok:" + command, ExitCode: 0}, nil
	}), agent.Options{
		Instruction: "check sandbox-9876",
	})
	if err != nil {
		t.Fatalf("agent.Run(replay): %v", err)
	}
	if replayLiveCalls != 0 {
		t.Fatalf("expected 0 live model calls during exact replay, got %d", replayLiveCalls)
	}
	// Real tools MUST still execute with the restored placeholder value!
	if len(executedTools) != 1 || executedTools[0] != "echo sandbox-9876" {
		t.Fatalf("expected real tool call with restored placeholder, got %v", executedTools)
	}
	if len(replayResult.Steps) == 0 || replayResult.Steps[len(replayResult.Steps)-1].Text != "verified sandbox-9876" {
		t.Fatalf("expected restored final step text, got %+v", replayResult.Steps)
	}

	replayStatus := reconciler.finalizeRunReplay(ctx, replayRun)
	if replayStatus == nil || replayStatus.Hits != 2 || replayStatus.Misses != 0 || replayStatus.RecordingPath != "" {
		t.Fatalf("unexpected replay status: %+v", replayStatus)
	}
	if replayStatus.ReplayInputTokens != 180 || replayStatus.ReplayOutputTokens != 45 {
		t.Fatalf("unexpected replay token counts: %+v", replayStatus)
	}
}

func TestFinalizeRunReplaySinkErrorDoesNotFailBaselineRun(t *testing.T) {
	ctx := t.Context()
	scheme := newReplayTestScheme(t)
	unavailableSink := artifacts.NewUnavailableSink("broken-bucket", errors.New("gcs down"))

	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-fail-sink", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/suite", Commit: "deadbeef"},
			Model: "google/gemini-2.5-flash",
		},
	}
	fakeClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(baseRun).Build()
	sharedReplayManager := NewReplayManager(ReplayManagerOptions{})
	reconciler := &RunReconciler{
		Client:        fakeClient,
		APIReader:     fakeClient,
		ArtifactSink:  unavailableSink,
		ReplayManager: sharedReplayManager,
	}
	messageReconciler := &SessionMessageReconciler{
		Client:        fakeClient,
		APIReader:     fakeClient,
		ArtifactSink:  unavailableSink,
		ReplayManager: sharedReplayManager,
	}

	session := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-fail-sink", Namespace: baseRun.Namespace},
		Spec:       v1alpha1.SessionSpec{RunName: baseRun.Name, TaskID: "task-1", Model: baseRun.Spec.Model},
	}
	wrapped, err := messageReconciler.wrapAgentModelWithReplay(ctx, session, 0, agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
		return &agent.Response{Text: "live answer", InputTokens: 10, OutputTokens: 5}, nil
	}))
	if err != nil {
		t.Fatalf("wrapAgentModelWithReplay: %v", err)
	}
	resp, err := wrapped.Generate(ctx, agent.Request{Messages: []agent.Message{{Role: agent.RoleUser, Text: "hello"}}})
	if err != nil || resp.Text != "live answer" {
		t.Fatalf("live Generate altered: (%+v, %v)", resp, err)
	}

	// Persisting fails softly (logs error, returns status with empty RecordingPath, never panics or fails Run).
	status := reconciler.finalizeRunReplay(ctx, baseRun)
	if status == nil || status.RecordingPath != "" || status.Recorded != 1 {
		t.Fatalf("unexpected status on sink failure: %+v", status)
	}
}

func TestNormalizerFromManifestSuiteRulesPrecedenceOverDefaultRules(t *testing.T) {
	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{ID: "task-1", Spec: "evals/task.py"}},
		Replay: &v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{
					Name:    "cluster_id",
					Pattern: `cluster-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`,
				},
				{
					Name:    "job_id",
					Pattern: `job-[0-9a-f]{32}`,
				},
			},
		},
	}

	normalizer, err := NormalizerFromManifest(manifest)
	if err != nil {
		t.Fatalf("NormalizerFromManifest: %v", err)
	}

	// NormalizerFromManifest must produce the exact same rule order and version as replay.DefaultNormalizer(extraRules...).
	expectedNormalizer, err := replay.DefaultNormalizer(
		replay.Rule{
			Name:    "cluster_id",
			Pattern: `cluster-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}`,
		},
		replay.Rule{
			Name:    "job_id",
			Pattern: `job-[0-9a-f]{32}`,
		},
	)
	if err != nil {
		t.Fatalf("replay.DefaultNormalizer: %v", err)
	}
	if normalizer.Version() != expectedNormalizer.Version() {
		t.Fatalf("NormalizerFromManifest version = %q, want %q (matching replay.DefaultNormalizer)", normalizer.Version(), expectedNormalizer.Version())
	}

	normalized, _, bindings, err := normalizer.NormalizeRequest(replay.Request{
		Messages: []replay.Message{{
			Role: "user",
			Text: "inspect cluster-11111111-2222-3333-4444-555555555555 and job-0123456789abcdef0123456789abcdef with standalone 99999999-8888-7777-6666-555555555555",
		}},
	})
	if err != nil {
		t.Fatalf("NormalizeRequest: %v", err)
	}

	wantText := "inspect {{REPLAY:cluster_id:1}} and {{REPLAY:job_id:1}} with standalone {{REPLAY:uuid:1}}"
	if got := normalized.Messages[0].Text; got != wantText {
		t.Fatalf("normalized text = %q, want %q (suite compound rules must run before DefaultRules)", got, wantText)
	}
	if got, ok := bindings.Lookup("{{REPLAY:cluster_id:1}}"); !ok || got != "cluster-11111111-2222-3333-4444-555555555555" {
		t.Fatalf("unexpected cluster_id:1 binding: got (%q, %v), all=%+v", got, ok, bindings.Values())
	}
	if got, ok := bindings.Lookup("{{REPLAY:job_id:1}}"); !ok || got != "job-0123456789abcdef0123456789abcdef" {
		t.Fatalf("unexpected job_id:1 binding: got (%q, %v), all=%+v", got, ok, bindings.Values())
	}
	if got, ok := bindings.Lookup("{{REPLAY:uuid:1}}"); !ok || got != "99999999-8888-7777-6666-555555555555" {
		t.Fatalf("unexpected uuid:1 binding: got (%q, %v), all=%+v", got, ok, bindings.Values())
	}
}

func TestSessionReconcilerRecordReplayAndMissFallthrough(t *testing.T) {
	ctx := t.Context()
	sink := artifacts.NewInMemorySink()
	scheme := newReplayTestScheme(t)

	manifest := &v1alpha1.Manifest{
		Tasks: []v1alpha1.ManifestTask{{ID: "agent-task", Spec: "evals/agent"}},
		Replay: &v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{Name: "pod_suffix", Pattern: `sandbox-[0-9]{4}`},
			},
		},
	}
	manifestBytes, err := json.Marshal(manifest)
	if err != nil {
		t.Fatalf("marshal manifest: %v", err)
	}
	baseManifestPath, err := sink.StoreManifest(ctx, artifacts.RunMetadata{Commit: "aaaa111"}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest(base): %v", err)
	}
	replayManifestPath, err := sink.StoreManifest(ctx, artifacts.RunMetadata{Commit: "bbbb222"}, manifestBytes)
	if err != nil {
		t.Fatalf("StoreManifest(replay): %v", err)
	}

	baseRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "base-aaaa111", Namespace: "eval-runner"},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/session-suite", Commit: "aaaa111"},
			Model: "google/gemini-2.5-flash",
		},
		Status: v1alpha1.RunStatus{
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: baseManifestPath},
		},
	}
	replayHitRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-20-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/session-suite", Commit: "bbbb222"},
			Model: "google/gemini-2.5-flash",
		},
		Status: v1alpha1.RunStatus{
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: replayManifestPath},
		},
	}
	replayMissRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-21-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/session-suite", Commit: "bbbb222"},
			Model: "google/gemini-2.5-flash",
		},
		Status: v1alpha1.RunStatus{
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: replayManifestPath},
		},
	}

	baseSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-base", Namespace: "eval-runner", UID: types.UID("uid-sess-base")},
		Spec: v1alpha1.SessionSpec{
			RunName:      baseRun.Name,
			TaskID:       "agent-task",
			Model:        "google/gemini-2.5-flash",
			SystemPrompt: "Inspect the sandbox.",
			Instruction:  "check sandbox-1234",
			Sandbox:      v1alpha1.SessionSandboxReference{Name: "sb-base", Namespace: "eval-runner-sandbox"},
		},
	}
	replayHitSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-replay-hit", Namespace: "eval-runner", UID: types.UID("uid-sess-hit")},
		Spec: v1alpha1.SessionSpec{
			RunName:      replayHitRun.Name,
			TaskID:       "agent-task",
			Model:        "google/gemini-2.5-flash",
			SystemPrompt: "Inspect the sandbox.",
			Instruction:  "check sandbox-9876",
			Sandbox:      v1alpha1.SessionSandboxReference{Name: "sb-hit", Namespace: "eval-runner-sandbox"},
		},
	}
	replayMissSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-replay-miss", Namespace: "eval-runner", UID: types.UID("uid-sess-miss")},
		Spec: v1alpha1.SessionSpec{
			RunName:      replayMissRun.Name,
			TaskID:       "agent-task",
			Model:        "google/gemini-2.5-flash",
			SystemPrompt: "Inspect the sandbox.",
			Instruction:  "check sandbox-4321",
			Sandbox:      v1alpha1.SessionSandboxReference{Name: "sb-miss", Namespace: "eval-runner-sandbox"},
		},
	}

	kubeClient := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(baseRun, replayHitRun, replayMissRun, baseSession, replayHitSession, replayMissSession).
		WithStatusSubresource(baseRun, replayHitRun, replayMissRun, baseSession, replayHitSession, replayMissSession, &v1alpha1.SessionMessage{}).
		Build()

	sharedReplayManager := NewReplayManager(ReplayManagerOptions{})
	runReconciler := &RunReconciler{
		Client:        kubeClient,
		APIReader:     kubeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: sharedReplayManager,
	}

	sessionReconciler := &SessionReconciler{
		Client:    kubeClient,
		APIReader: kubeClient,
		Scheme:    scheme,
	}

	// Step 1: Reconcile live base-* Session -> records both turns into shared ReplayManager.
	var baseLiveCalls atomic.Int64
	var baseLastCommand string
	baseMessageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		APIReader:     kubeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: sharedReplayManager,
		SandboxClient: &sandboxclient.FakeClient{
			StartAsyncFn: func(_ context.Context, _ string, config sandboxclient.ProcessConfig) error {
				baseLastCommand = config.Command[len(config.Command)-1]
				return nil
			},
			PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok:" + baseLastCommand}, nil
			},
		},
		AgentModel: agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			if baseLiveCalls.Add(1) == 1 {
				return &agent.Response{
					ToolCalls:    []agent.ToolCall{{ID: "tc-1", Command: "echo sandbox-1234"}},
					InputTokens:  80,
					OutputTokens: 20,
				}, nil
			}
			return &agent.Response{
				Text:         "verified sandbox-1234",
				InputTokens:  100,
				OutputTokens: 25,
			}, nil
		}),
	}

	baseTerminal := reconcileSessionUntilTerminal(t, sessionReconciler, baseMessageReconciler, baseSession.Namespace, baseSession.Name, 25)
	if baseTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || baseTerminal.Status.Turns != 2 {
		t.Fatalf("unexpected base terminal session: phase=%s turns=%d msg=%q", baseTerminal.Status.Phase, baseTerminal.Status.Turns, baseTerminal.Status.Message)
	}

	// Finalize base Run -> persists recorded trajectory to ArtifactSink and publishes status.Replay.
	baseReplayStatus := runReconciler.finalizeRunReplay(ctx, baseRun)
	if baseReplayStatus == nil || baseReplayStatus.RecordingPath == "" || baseReplayStatus.Recorded != 2 {
		t.Fatalf("unexpected base replay status: %+v", baseReplayStatus)
	}
	baseRun.Status.Replay = baseReplayStatus
	if err := kubeClient.Status().Update(ctx, baseRun); err != nil {
		t.Fatalf("update baseRun status: %v", err)
	}

	// Step 2: Reconcile marked replay Session with unchanged tool behavior -> 100% replay hits, 0 live model calls, real tool still runs!
	var replayHitLiveCalls atomic.Int64
	var replayHitExecutedCommands []string
	var replayHitLastCommand string
	replayHitMessageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		APIReader:     kubeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: sharedReplayManager,
		SandboxClient: &sandboxclient.FakeClient{
			StartAsyncFn: func(_ context.Context, _ string, config sandboxclient.ProcessConfig) error {
				replayHitLastCommand = config.Command[len(config.Command)-1]
				replayHitExecutedCommands = append(replayHitExecutedCommands, replayHitLastCommand)
				return nil
			},
			PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 0, Stdout: "ok:" + replayHitLastCommand}, nil
			},
		},
		AgentModel: agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			replayHitLiveCalls.Add(1)
			return &agent.Response{Text: "unexpected live call"}, nil
		}),
	}

	hitTerminal := reconcileSessionUntilTerminal(t, sessionReconciler, replayHitMessageReconciler, replayHitSession.Namespace, replayHitSession.Name, 25)
	if hitTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || hitTerminal.Status.Turns != 2 {
		t.Fatalf("unexpected replay hit terminal session: phase=%s turns=%d msg=%q", hitTerminal.Status.Phase, hitTerminal.Status.Turns, hitTerminal.Status.Message)
	}
	if replayHitLiveCalls.Load() != 0 {
		t.Fatalf("expected 0 live model calls during exact session replay, got %d", replayHitLiveCalls.Load())
	}
	if len(replayHitExecutedCommands) != 1 || replayHitExecutedCommands[0] != "echo sandbox-9876" {
		t.Fatalf("expected real tool call with restored pod_suffix placeholder, got %v", replayHitExecutedCommands)
	}
	hitMessages, err := listSessionMessages(ctx, kubeClient, replayHitSession.Namespace, replayHitSession.Name)
	if err != nil {
		t.Fatalf("listSessionMessages(hit): %v", err)
	}
	if last := hitMessages[len(hitMessages)-1]; last.Status.Text != "verified sandbox-9876" {
		t.Fatalf("expected restored final assistant text %q, got %q", "verified sandbox-9876", last.Status.Text)
	}

	hitReplayStatus := runReconciler.finalizeRunReplay(ctx, replayHitRun)
	if hitReplayStatus == nil || hitReplayStatus.Hits != 2 || hitReplayStatus.Misses != 0 || hitReplayStatus.RecordingPath != "" {
		t.Fatalf("unexpected replay hit RunReplayStatus: %+v", hitReplayStatus)
	}
	if hitReplayStatus.ReplayInputTokens != 180 || hitReplayStatus.ReplayOutputTokens != 45 {
		t.Fatalf("unexpected replay hit token counts: %+v", hitReplayStatus)
	}
	if _, loadErr := sink.Load(ctx, "mem://runs/bbbb222/trajectories/pr-20-1.json"); loadErr == nil {
		t.Fatalf("marked replay Run must never persist a trajectory recording")
	}

	// Step 3: Reconcile marked replay Session with divergent tool output -> Turn 1 hits, Turn 2 misses and falls through to live model, never records!
	var replayMissLiveCalls atomic.Int64
	replayMissMessageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		APIReader:     kubeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: sharedReplayManager,
		SandboxClient: &sandboxclient.FakeClient{
			StartAsyncFn: func(_ context.Context, _ string, _ sandboxclient.ProcessConfig) error {
				return nil
			},
			PollAsyncFn: func(_ context.Context, _ string) (*sandboxclient.AsyncTaskStatus, error) {
				return &sandboxclient.AsyncTaskStatus{State: sandboxclient.AsyncTaskCompleted, ExitCode: 1, Stdout: "diverged: crash"}, nil
			},
		},
		AgentModel: agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			replayMissLiveCalls.Add(1)
			return &agent.Response{
				Text:         "live fallback handled crash",
				InputTokens:  150,
				OutputTokens: 35,
			}, nil
		}),
	}

	missTerminal := reconcileSessionUntilTerminal(t, sessionReconciler, replayMissMessageReconciler, replayMissSession.Namespace, replayMissSession.Name, 25)
	if missTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || missTerminal.Status.Turns != 2 {
		t.Fatalf("unexpected replay miss terminal session: phase=%s turns=%d msg=%q", missTerminal.Status.Phase, missTerminal.Status.Turns, missTerminal.Status.Message)
	}
	if replayMissLiveCalls.Load() != 1 {
		t.Fatalf("expected exactly 1 live fallback call (turn 1 hit, turn 2 miss), got %d", replayMissLiveCalls.Load())
	}
	missMessages, err := listSessionMessages(ctx, kubeClient, replayMissSession.Namespace, replayMissSession.Name)
	if err != nil {
		t.Fatalf("listSessionMessages(miss): %v", err)
	}
	if last := missMessages[len(missMessages)-1]; last.Status.Text != "live fallback handled crash" {
		t.Fatalf("expected live fallback assistant text, got %q", last.Status.Text)
	}

	missReplayStatus := runReconciler.finalizeRunReplay(ctx, replayMissRun)
	if missReplayStatus == nil || missReplayStatus.Hits != 1 || missReplayStatus.Misses != 1 || missReplayStatus.RecordingPath != "" {
		t.Fatalf("unexpected replay miss RunReplayStatus: %+v", missReplayStatus)
	}
	if missReplayStatus.ReplayInputTokens != 80 || missReplayStatus.ReplayOutputTokens != 20 {
		t.Fatalf("unexpected replay tokens on partial hit: %+v", missReplayStatus)
	}
	if missReplayStatus.LiveInputTokens != 150 || missReplayStatus.LiveOutputTokens != 35 {
		t.Fatalf("unexpected live fallback tokens on miss: %+v", missReplayStatus)
	}
	if missReplayStatus.FirstMissReason != string(replay.MissReasonNotFound) || missReplayStatus.FirstMissSummary == "" {
		t.Fatalf("expected FirstMissReason and FirstMissSummary on miss, got %+v", missReplayStatus)
	}
	if _, loadErr := sink.Load(ctx, "mem://runs/bbbb222/trajectories/pr-21-1.json"); loadErr == nil {
		t.Fatalf("marked replay Run must never persist a trajectory recording")
	}

	// Step 4: Verify controller restart recovery (Running assistant SessionMessage resumed by a fresh SessionMessageReconciler)
	// also wraps agentModel with replay and serves Turn 2 from recorded trajectory with 0 live calls.
	restartRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "pr-22-restart",
			Namespace: "eval-runner",
			Labels:    map[string]string{configkeys.LabelReplay: configkeys.LabelReplayValueTrue},
		},
		Spec: v1alpha1.RunSpec{
			Repo:  v1alpha1.RepoSpec{URL: "https://github.com/example/session-suite", Commit: "bbbb222"},
			Model: "google/gemini-2.5-flash",
		},
		Status: v1alpha1.RunStatus{
			Discovery: &v1alpha1.RunDiscoveryStatus{ManifestPath: replayManifestPath},
		},
	}
	restartSession := &v1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-replay-restart", Namespace: "eval-runner", UID: types.UID("uid-sess-restart")},
		Spec: v1alpha1.SessionSpec{
			RunName:      restartRun.Name,
			TaskID:       "agent-task",
			Model:        "google/gemini-2.5-flash",
			SystemPrompt: "Inspect the sandbox.",
			Instruction:  "check sandbox-5555",
			Sandbox:      v1alpha1.SessionSandboxReference{Name: "sb-restart", Namespace: "eval-runner-sandbox"},
		},
		Status: v1alpha1.SessionStatus{Phase: v1alpha1.SessionPhaseRunning},
	}
	restartMsg0 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(restartSession.Name, 0),
			Namespace: restartSession.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: restartSession.Name},
		},
		Spec:   v1alpha1.SessionMessageSpec{SessionName: restartSession.Name, RunName: restartRun.Name, Sequence: 0, Role: v1alpha1.SessionMessageRoleUser, Text: "check sandbox-5555"},
		Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseCompleted},
	}
	restartMsg1 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(restartSession.Name, 1),
			Namespace: restartSession.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: restartSession.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{
			SessionName: restartSession.Name,
			RunName:     restartRun.Name,
			Sequence:    1,
			Turn:        1,
			Role:        v1alpha1.SessionMessageRoleAssistant,
		},
		Status: v1alpha1.SessionMessageStatus{
			Phase:     v1alpha1.SessionMessagePhaseCompleted,
			ToolCalls: []v1alpha1.SessionToolCall{{ID: "tc-1", Command: "echo sandbox-5555"}},
		},
	}
	restartMsg2 := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(restartSession.Name, 2),
			Namespace: restartSession.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: restartSession.Name},
		},
		Spec: v1alpha1.SessionMessageSpec{
			SessionName: restartSession.Name,
			RunName:     restartRun.Name,
			Sequence:    2,
			Turn:        1,
			Role:        v1alpha1.SessionMessageRoleTool,
		},
		Status: v1alpha1.SessionMessageStatus{
			Phase:       v1alpha1.SessionMessagePhaseCompleted,
			ToolResults: []v1alpha1.SessionToolResult{{ID: "tc-1", Command: "echo sandbox-5555", Output: "ok:echo sandbox-5555", ExitCode: 0}},
		},
	}
	restartMsg3Running := &v1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      SessionMessageName(restartSession.Name, 3),
			Namespace: restartSession.Namespace,
			Labels:    map[string]string{v1alpha1.LabelSession: restartSession.Name},
		},
		Spec:   v1alpha1.SessionMessageSpec{SessionName: restartSession.Name, RunName: restartRun.Name, Sequence: 3, Turn: 2, Role: v1alpha1.SessionMessageRoleAssistant},
		Status: v1alpha1.SessionMessageStatus{Phase: v1alpha1.SessionMessagePhaseRunning},
	}
	if err := kubeClient.Create(ctx, restartRun); err != nil {
		t.Fatalf("create restartRun: %v", err)
	}
	if err := kubeClient.Create(ctx, restartSession); err != nil {
		t.Fatalf("create restartSession: %v", err)
	}
	for _, msg := range []*v1alpha1.SessionMessage{restartMsg0, restartMsg1, restartMsg2, restartMsg3Running} {
		if err := kubeClient.Create(ctx, msg); err != nil {
			t.Fatalf("create %s: %v", msg.Name, err)
		}
	}

	var restartLiveCalls atomic.Int64
	restartMessageReconciler := &SessionMessageReconciler{
		Client:        kubeClient,
		APIReader:     kubeClient,
		Scheme:        scheme,
		ArtifactSink:  sink,
		ReplayManager: NewReplayManager(ReplayManagerOptions{}), // Fresh ReplayManager simulating controller restart.
		AgentModel: agentModelFunc(func(_ context.Context, _ agent.Request) (*agent.Response, error) {
			restartLiveCalls.Add(1)
			return &agent.Response{Text: "unexpected live call after restart"}, nil
		}),
	}

	restartTerminal := reconcileSessionUntilTerminal(t, sessionReconciler, restartMessageReconciler, restartSession.Namespace, restartSession.Name, 15)
	if restartTerminal.Status.Phase != v1alpha1.SessionPhaseSucceeded || restartTerminal.Status.Turns != 2 {
		t.Fatalf("unexpected restart terminal session: phase=%s turns=%d msg=%q", restartTerminal.Status.Phase, restartTerminal.Status.Turns, restartTerminal.Status.Message)
	}
	if restartLiveCalls.Load() != 0 {
		t.Fatalf("expected 0 live model calls on Running assistant restart recovery, got %d", restartLiveCalls.Load())
	}
	restartMessages, err := listSessionMessages(ctx, kubeClient, restartSession.Namespace, restartSession.Name)
	if err != nil {
		t.Fatalf("listSessionMessages(restart): %v", err)
	}
	if last := restartMessages[len(restartMessages)-1]; last.Status.Text != "verified sandbox-5555" {
		t.Fatalf("expected restored assistant text %q after restart recovery, got %q", "verified sandbox-5555", last.Status.Text)
	}
}

type agentModelFunc func(ctx context.Context, request agent.Request) (*agent.Response, error)

func (fn agentModelFunc) Generate(ctx context.Context, request agent.Request) (*agent.Response, error) {
	return fn(ctx, request)
}

type agentExecutorFunc func(ctx context.Context, command string) (agent.ExecuteResult, error)

func (fn agentExecutorFunc) Execute(ctx context.Context, command string) (agent.ExecuteResult, error) {
	return fn(ctx, command)
}
