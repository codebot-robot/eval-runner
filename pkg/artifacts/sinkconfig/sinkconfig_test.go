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

package sinkconfig

import (
	"context"
	"errors"
	"flag"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/options"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/watch"
	k8sfake "k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type errorReader struct {
	err error
}

func (e *errorReader) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	return e.err
}

func (e *errorReader) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return e.err
}

func TestNewArtifactSink(t *testing.T) {
	ctx := t.Context()

	t.Run("empty bucket and dir returns nil without error", func(t *testing.T) {
		sink, err := NewArtifactSink(ctx, Config{})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sink != nil {
			t.Fatalf("expected nil sink, got %T", sink)
		}
	})

	t.Run("disabled sentinel returns nil without error", func(t *testing.T) {
		sink, err := NewArtifactSink(ctx, Config{ArtifactBucket: "none", ArtifactDir: "none"})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if sink != nil {
			t.Fatalf("expected nil sink, got %T", sink)
		}
	})

	t.Run("local directory sink", func(t *testing.T) {
		dir := t.TempDir()
		sink, err := NewArtifactSink(ctx, Config{ArtifactDir: dir})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		localSink, ok := sink.(*artifacts.LocalDirSink)
		if !ok {
			t.Fatalf("expected *artifacts.LocalDirSink, got %T", sink)
		}
		if localSink.BaseDir != dir {
			t.Errorf("expected BaseDir %q, got %q", dir, localSink.BaseDir)
		}
	})

	t.Run("gcs bucket sink", func(t *testing.T) {
		// Point the storage client at an emulator so no ADC lookup happens; nothing is dialed at construction time.
		t.Setenv("STORAGE_EMULATOR_HOST", "127.0.0.1:1")
		sink, err := NewArtifactSink(ctx, Config{
			ArtifactBucket:         "my-eval-bucket",
			ArtifactCacheDirectory: "/tmp/test-cache",
			ArtifactMaxUploadBytes: 1024 * 1024,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		gcsSink, ok := sink.(*gcs.GCSSink)
		if !ok {
			t.Fatalf("expected *gcs.GCSSink, got %T", sink)
		}
		if prefix := gcsSink.ArtifactPrefix("abc"); prefix != "gs://my-eval-bucket/runs/abc/" {
			t.Errorf("expected prefix gs://my-eval-bucket/runs/abc/, got %q", prefix)
		}
		if maxUpload := gcsSink.MaxUploadBytes(); maxUpload != 1024*1024 {
			t.Errorf("expected max upload bytes 1048576, got %d", maxUpload)
		}
		if cacheDirectory := gcsSink.CacheDirectory(); cacheDirectory != "/tmp/test-cache" {
			t.Errorf("expected cache directory /tmp/test-cache, got %q", cacheDirectory)
		}
	})

	t.Run("gcs bucket sink with workload identity provider", func(t *testing.T) {
		const provider = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr"
		sink, err := NewArtifactSink(ctx, Config{
			ArtifactBucket:              "my-eval-bucket",
			GCPWorkloadIdentityProvider: provider,
		})
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		gcsSink, ok := sink.(*gcs.GCSSink)
		if !ok {
			t.Fatalf("expected *gcs.GCSSink, got %T", sink)
		}
		if gcsSink.Bucket() != "my-eval-bucket" {
			t.Errorf("expected bucket my-eval-bucket, got %q", gcsSink.Bucket())
		}
	})

	t.Run("invalid gcs bucket returns error", func(t *testing.T) {
		sink, err := NewArtifactSink(ctx, Config{ArtifactBucket: "invalid bucket name with spaces"})
		if err == nil {
			t.Fatalf("expected error for invalid bucket, got sink: %v", sink)
		}
	})
}

func TestConfig_NewArtifactSink(t *testing.T) {
	ctx := t.Context()
	t.Run("local dir sink", func(t *testing.T) {
		cfg := Config{
			ArtifactDir: t.TempDir(),
		}
		sink, err := cfg.NewArtifactSink(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if _, ok := sink.(*artifacts.LocalDirSink); !ok {
			t.Fatalf("expected *artifacts.LocalDirSink, got %T", sink)
		}
	})

	t.Run("gcs bucket sink with workload identity provider", func(t *testing.T) {
		const provider = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/p/providers/pr"
		cfg := Config{
			ArtifactBucket:              "my-eval-bucket",
			GCPWorkloadIdentityProvider: provider,
		}
		sink, err := cfg.NewArtifactSink(ctx)
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		gcsSink, ok := sink.(*gcs.GCSSink)
		if !ok {
			t.Fatalf("expected *gcs.GCSSink, got %T", sink)
		}
		if gcsSink.Bucket() != "my-eval-bucket" {
			t.Errorf("expected bucket my-eval-bucket, got %q", gcsSink.Bucket())
		}
	})
}

func TestLoadConfigMap(t *testing.T) {
	ctx := t.Context()
	scheme := runtime.NewScheme()
	_ = corev1.AddToScheme(scheme)

	t.Run("nil reader returns nil", func(t *testing.T) {
		cm, err := LoadConfigMap(ctx, nil, "eval-runner", "eval-runner-config")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cm != nil {
			t.Fatalf("expected nil configmap, got %v", cm)
		}
	})

	t.Run("not found returns nil without error", func(t *testing.T) {
		cl := fake.NewClientBuilder().WithScheme(scheme).Build()
		cm, err := LoadConfigMap(ctx, cl, "eval-runner", "eval-runner-config")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cm != nil {
			t.Fatalf("expected nil configmap, got %v", cm)
		}
	})

	t.Run("reader error propagates", func(t *testing.T) {
		errReader := &errorReader{err: errors.New("cluster unreachable")}
		cm, err := LoadConfigMap(ctx, errReader, "eval-runner", "eval-runner-config")
		if err == nil {
			t.Fatal("expected error, got nil")
		}
		if !strings.Contains(err.Error(), "cluster unreachable") {
			t.Errorf("expected error containing cluster unreachable, got %v", err)
		}
		if cm != nil {
			t.Fatalf("expected nil configmap on error, got %v", cm)
		}
	})

	t.Run("success with default namespace and name", func(t *testing.T) {
		existingCM := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{
				Namespace: DefaultNamespace,
				Name:      DefaultConfigMapName,
			},
			Data: map[string]string{
				configkeys.ConfigMapKeyArtifactBucket: "gs://my-bucket",
			},
		}
		cl := fake.NewClientBuilder().WithScheme(scheme).WithObjects(existingCM).Build()
		cm, err := LoadConfigMap(ctx, cl, "", "")
		if err != nil {
			t.Fatalf("unexpected error: %v", err)
		}
		if cm == nil {
			t.Fatal("expected configmap, got nil")
		}
		if cm.Data[configkeys.ConfigMapKeyArtifactBucket] != "gs://my-bucket" {
			t.Errorf("expected bucket gs://my-bucket, got %q", cm.Data[configkeys.ConfigMapKeyArtifactBucket])
		}
	})
}

func TestResolveConfig(t *testing.T) {
	t.Run("nil configmap returns flag config", func(t *testing.T) {
		flags := Config{
			ArtifactBucket:         "flag-bucket",
			ArtifactDir:            "/flag/dir",
			ArtifactCacheDirectory: "/tmp/flag-cache",
			ArtifactMaxUploadBytes: 1024,
		}
		resolved := ResolveConfig(nil, flags)
		if resolved != flags {
			t.Errorf("expected %+v, got %+v", flags, resolved)
		}
	})

	t.Run("flags override configmap", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			Data: map[string]string{
				configkeys.ConfigMapKeyArtifactBucket:              "cm-bucket",
				configkeys.ConfigMapKeyArtifactDir:                 "/cm/dir",
				configkeys.ConfigMapKeyGCPWorkloadIdentityProvider: "cm-provider",
			},
		}
		flags := Config{
			ArtifactBucket:         "flag-bucket",
			ArtifactCacheDirectory: "/tmp/flag-cache",
		}
		resolved := ResolveConfig(cm, flags)
		if resolved.ArtifactBucket != "flag-bucket" {
			t.Errorf("expected flag-bucket, got %q", resolved.ArtifactBucket)
		}
		if resolved.ArtifactDir != "/cm/dir" {
			t.Errorf("expected /cm/dir, got %q", resolved.ArtifactDir)
		}
		if resolved.GCPWorkloadIdentityProvider != "cm-provider" {
			t.Errorf("expected cm-provider, got %q", resolved.GCPWorkloadIdentityProvider)
		}
		if resolved.ArtifactCacheDirectory != "/tmp/flag-cache" {
			t.Errorf("expected /tmp/flag-cache, got %q", resolved.ArtifactCacheDirectory)
		}
	})

	t.Run("disabled sentinels cleared", func(t *testing.T) {
		cm := &corev1.ConfigMap{
			Data: map[string]string{
				configkeys.ConfigMapKeyArtifactBucket: "none",
				configkeys.ConfigMapKeyArtifactDir:    "NONE",
			},
		}
		resolved := ResolveConfig(cm, Config{ArtifactBucket: "none"})
		if resolved.ArtifactBucket != "" {
			t.Errorf("expected empty ArtifactBucket for 'none', got %q", resolved.ArtifactBucket)
		}
		if resolved.ArtifactDir != "" {
			t.Errorf("expected empty ArtifactDir for 'none', got %q", resolved.ArtifactDir)
		}
	})
}

func TestWatchConfigMap(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	initialCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       DefaultNamespace,
			Name:            DefaultConfigMapName,
			ResourceVersion: "1",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "gs://initial-bucket",
		},
	}

	clientset := k8sfake.NewSimpleClientset(initialCM)

	watchReady := make(chan struct{})
	var watchOnce sync.Once
	clientset.PrependWatchReactor("configmaps", func(action k8stesting.Action) (bool, watch.Interface, error) {
		w, err := clientset.Tracker().Watch(action.GetResource(), action.GetNamespace())
		watchOnce.Do(func() { close(watchReady) })
		return true, w, err
	})

	var mu sync.Mutex
	var events []*corev1.ConfigMap
	eventChan := make(chan struct{}, 10)

	onChange := func(cm *corev1.ConfigMap) {
		mu.Lock()
		events = append(events, cm)
		mu.Unlock()
		eventChan <- struct{}{}
	}

	go func() {
		_ = WatchConfigMap(ctx, clientset, DefaultNamespace, DefaultConfigMapName, onChange)
	}()

	// Wait for initial event
	select {
	case <-eventChan:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial watch event")
	}

	mu.Lock()
	if len(events) != 1 || events[0] == nil || events[0].Data[configkeys.ConfigMapKeyArtifactBucket] != "gs://initial-bucket" {
		t.Fatalf("expected initial event with gs://initial-bucket, got %+v", events)
	}
	mu.Unlock()

	select {
	case <-watchReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch registration")
	}

	// Update the ConfigMap
	updatedCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       DefaultNamespace,
			Name:            DefaultConfigMapName,
			ResourceVersion: "2",
		},
		Data: map[string]string{
			configkeys.ConfigMapKeyArtifactBucket: "gs://updated-bucket",
		},
	}
	_, err := clientset.CoreV1().ConfigMaps(DefaultNamespace).Update(ctx, updatedCM, metav1.UpdateOptions{})
	if err != nil {
		t.Fatalf("failed to update configmap: %v", err)
	}

	// Wait for update event
	select {
	case <-eventChan:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for update watch event")
	}

	mu.Lock()
	if len(events) < 2 {
		t.Fatalf("expected at least 2 events, got %d", len(events))
	}
	lastEvent := events[len(events)-1]
	if lastEvent == nil || lastEvent.Data[configkeys.ConfigMapKeyArtifactBucket] != "gs://updated-bucket" {
		t.Fatalf("expected last event with gs://updated-bucket, got %+v", lastEvent)
	}
	mu.Unlock()

	// Delete the ConfigMap
	err = clientset.CoreV1().ConfigMaps(DefaultNamespace).Delete(ctx, DefaultConfigMapName, metav1.DeleteOptions{})
	if err != nil {
		t.Fatalf("failed to delete configmap: %v", err)
	}

	// Wait for delete event
	select {
	case <-eventChan:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delete watch event")
	}

	mu.Lock()
	lastEvent = events[len(events)-1]
	if lastEvent != nil {
		t.Fatalf("expected last event to be nil on delete, got %+v", lastEvent)
	}
	mu.Unlock()
}

func TestWatchNamedObject_BookmarkAndError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	var getCallCount int
	var mu sync.Mutex
	currentCM := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "test-target",
			ResourceVersion: "100",
		},
	}

	getFn := func(ctx context.Context) (metav1.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		getCallCount++
		copied := currentCM.DeepCopy()
		return copied, nil
	}

	fakeWatchers := make(chan *watch.FakeWatcher, 5)
	lastRVChan := make(chan string, 5)

	watchFn := func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
		lastRVChan <- opts.ResourceVersion
		fw := watch.NewFake()
		fakeWatchers <- fw
		return fw, nil
	}

	var observedEvents []metav1.Object
	eventCh := make(chan struct{}, 10)

	onChange := func(obj metav1.Object) {
		mu.Lock()
		observedEvents = append(observedEvents, obj)
		mu.Unlock()
		eventCh <- struct{}{}
	}

	go func() {
		_ = WatchNamedObject(ctx, "test-target", getFn, watchFn, onChange)
	}()

	// 1. Initial event from initial Get
	select {
	case <-eventCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for initial get event")
	}

	// First watch registered with initial RV "100"
	var firstWatcher *watch.FakeWatcher
	select {
	case rv := <-lastRVChan:
		if rv != "100" {
			t.Fatalf("expected watch RV 100, got %s", rv)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first watch RV")
	}
	select {
	case firstWatcher = <-fakeWatchers:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for first fakeWatcher")
	}

	// 2. Send Bookmark event with RV "150"
	bookmarkObj := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Name:            "test-target",
			ResourceVersion: "150",
		},
	}
	firstWatcher.Action(watch.Bookmark, bookmarkObj)

	// Bookmark should update RV without calling onChange
	time.Sleep(50 * time.Millisecond)
	mu.Lock()
	if len(observedEvents) != 1 {
		t.Fatalf("bookmark should not trigger onChange, expected 1 event, got %d", len(observedEvents))
	}
	mu.Unlock()

	// 3. Send watch.Error event
	// This should cause the watcher to stop, re-Get the object, and trigger onChange
	mu.Lock()
	currentCM.ResourceVersion = "200"
	mu.Unlock()

	firstWatcher.Action(watch.Error, nil)

	// Wait for onChange from re-Get after watch.Error
	select {
	case <-eventCh:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for event after watch.Error")
	}

	mu.Lock()
	if len(observedEvents) != 2 {
		t.Fatalf("expected 2 events after watch.Error re-Get, got %d", len(observedEvents))
	}
	if observedEvents[1].GetResourceVersion() != "200" {
		t.Errorf("expected re-Get RV 200, got %s", observedEvents[1].GetResourceVersion())
	}
	mu.Unlock()

	// Second watch should be created with RV "200"
	select {
	case rv := <-lastRVChan:
		if rv != "200" {
			t.Fatalf("expected second watch RV 200, got %s", rv)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for second watch RV")
	}
}

func TestProbeArtifactSink(t *testing.T) {
	ctx := t.Context()

	t.Run("nil sink", func(t *testing.T) {
		if err := ProbeArtifactSink(ctx, nil); err != nil {
			t.Fatalf("expected nil for nil sink, got %v", err)
		}
	})

	t.Run("in-memory sink", func(t *testing.T) {
		mem := artifacts.NewInMemorySink()
		if err := ProbeArtifactSink(ctx, mem); err != nil {
			t.Fatalf("expected nil for in-memory sink, got %v", err)
		}
	})

	t.Run("local dir sink", func(t *testing.T) {
		dir := &artifacts.LocalDirSink{BaseDir: "/tmp"}
		if err := ProbeArtifactSink(ctx, dir); err != nil {
			t.Fatalf("expected nil for local dir sink, got %v", err)
		}
	})

	t.Run("unavailable sink", func(t *testing.T) {
		expectedErr := errors.New("metadata unreachable")
		unavail := artifacts.NewUnavailableSink("my-bucket", expectedErr)
		if err := ProbeArtifactSink(ctx, unavail); !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v, got %v", expectedErr, err)
		}

		reloadable := artifacts.NewReloadableSink(unavail)
		if err := ProbeArtifactSink(ctx, reloadable); !errors.Is(err, expectedErr) {
			t.Fatalf("expected %v from reloadable, got %v", expectedErr, err)
		}
	})
}

func mapLookup(values map[string]string) func(string) (string, bool) {
	return func(key string) (string, bool) {
		value, found := values[key]
		return value, found
	}
}

func TestConfig_InitDefaults(t *testing.T) {
	var config Config
	if err := options.InitDefaults(&config); err != nil {
		t.Fatalf("options.InitDefaults failed: %v", err)
	}

	want := Config{
		ArtifactCacheDirectory: configkeys.DefaultArtifactCacheDirectory,
		ArtifactMaxUploadBytes: gcs.DefaultMaxUploadBytes,
	}
	if config != want {
		t.Errorf("InitDefaults mismatch: got %+v, want %+v", config, want)
	}
}

func TestOptionsBindingAllFormats(t *testing.T) {
	const (
		bucket         = "gs://eval-artifacts-bucket"
		directory      = "/var/lib/eval-artifacts"
		cacheDirectory = "/var/cache/eval-artifacts"
		provider       = "//iam.googleapis.com/projects/123/locations/global/workloadIdentityPools/pool/providers/provider"
		maxUploadBytes = int64(20 * 1024 * 1024)
	)

	want := Config{
		ArtifactBucket:              bucket,
		ArtifactDir:                 directory,
		ArtifactCacheDirectory:      cacheDirectory,
		GCPWorkloadIdentityProvider: provider,
		ArtifactMaxUploadBytes:      maxUploadBytes,
	}

	t.Run("CLI flags", func(t *testing.T) {
		flagSet := flag.NewFlagSet("sinkconfig-flags", flag.ContinueOnError)
		var boundConfig Config
		if err := BindFlags(flagSet, &boundConfig); err != nil {
			t.Fatalf("BindFlags failed: %v", err)
		}

		expectedFlags := []string{
			"artifact-bucket",
			"artifact-dir",
			"artifact-cache-directory",
			"gcp-workload-identity-provider",
			"artifact-max-upload-bytes",
		}
		for _, flagName := range expectedFlags {
			if flagSet.Lookup(flagName) == nil {
				t.Errorf("expected flag --%s to be registered", flagName)
			}
		}
		if defaultCache := flagSet.Lookup("artifact-cache-directory").DefValue; defaultCache != configkeys.DefaultArtifactCacheDirectory {
			t.Errorf("default --artifact-cache-directory = %q, want %q", defaultCache, configkeys.DefaultArtifactCacheDirectory)
		}

		arguments := []string{
			"--artifact-bucket=" + bucket,
			"--artifact-dir=" + directory,
			"--artifact-cache-directory=" + cacheDirectory,
			"--gcp-workload-identity-provider=" + provider,
			"--artifact-max-upload-bytes=20971520",
		}
		if err := flagSet.Parse(arguments); err != nil {
			t.Fatalf("flagSet.Parse failed: %v", err)
		}

		resolved, err := Resolve(nil, options.WithFlagSet(flagSet), options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved != want {
			t.Errorf("resolved from flags = %+v, want %+v", resolved, want)
		}
	})

	t.Run("environment variables", func(t *testing.T) {
		envValues := map[string]string{
			"EVALRUNNER_ARTIFACT_BUCKET":                bucket,
			"EVALRUNNER_ARTIFACT_DIR":                   directory,
			"EVALRUNNER_ARTIFACT_CACHE_DIRECTORY":       cacheDirectory,
			"EVALRUNNER_GCP_WORKLOAD_IDENTITY_PROVIDER": provider,
			"EVALRUNNER_ARTIFACT_MAX_UPLOAD_BYTES":      "20971520",
		}
		resolved, err := Resolve(nil, options.WithLookupEnv(mapLookup(envValues)))
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved != want {
			t.Errorf("resolved from env = %+v, want %+v", resolved, want)
		}
	})

	t.Run("ConfigMap keys", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactBucket":              bucket,
				"artifactDir":                 directory,
				"artifactCacheDirectory":      cacheDirectory,
				"gcpWorkloadIdentityProvider": provider,
				"artifactMaxUploadBytes":      "20971520",
				"unrelatedControllerKey":      "ignored-value",
			},
		}
		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved != want {
			t.Errorf("resolved from ConfigMap = %+v, want %+v", resolved, want)
		}
	})
}

func TestResolve_Precedence(t *testing.T) {
	configMap := &corev1.ConfigMap{
		Data: map[string]string{
			"artifactBucket":              "configmap-bucket",
			"artifactDir":                 "/configmap/dir",
			"artifactCacheDirectory":      "/configmap/cache",
			"gcpWorkloadIdentityProvider": "configmap-provider",
			"artifactMaxUploadBytes":      "4194304",
		},
	}

	envValues := map[string]string{
		"EVALRUNNER_ARTIFACT_BUCKET":           "env-bucket",
		"EVALRUNNER_ARTIFACT_CACHE_DIRECTORY":  "/env/cache",
		"EVALRUNNER_ARTIFACT_MAX_UPLOAD_BYTES": "8388608",
	}

	// Explicit flags override env and ConfigMap, even when the explicit flag matches the built-in default.
	arguments := []string{
		"--artifact-bucket=flag-bucket",
		"--artifact-cache-directory=" + configkeys.DefaultArtifactCacheDirectory,
	}

	flagSet := flag.NewFlagSet("precedence", flag.ContinueOnError)
	resolved, err := Parse(flagSet, arguments, configMap, options.WithLookupEnv(mapLookup(envValues)))
	if err != nil {
		t.Fatalf("Parse failed: %v", err)
	}

	want := Config{
		ArtifactBucket:              "flag-bucket",
		ArtifactDir:                 "/configmap/dir",
		ArtifactCacheDirectory:      configkeys.DefaultArtifactCacheDirectory,
		GCPWorkloadIdentityProvider: "configmap-provider",
		ArtifactMaxUploadBytes:      8388608,
	}
	if resolved != want {
		t.Errorf("precedence mismatch:\n got: %+v\nwant: %+v", resolved, want)
	}
}

func TestResolve_DisabledSentinel(t *testing.T) {
	t.Run("ConfigMap none disables bucket and dir", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactBucket": "  NoNe  ",
				"artifactDir":    "none",
			},
		}
		resolved, err := Resolve(configMap, options.WithoutEnv())
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved.ArtifactBucket != "" {
			t.Errorf("ArtifactBucket = %q, want empty", resolved.ArtifactBucket)
		}
		if resolved.ArtifactDir != "" {
			t.Errorf("ArtifactDir = %q, want empty", resolved.ArtifactDir)
		}
	})

	t.Run("env none overrides ConfigMap value", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactBucket": "configmap-bucket",
				"artifactDir":    "/configmap/dir",
			},
		}
		envValues := map[string]string{
			"EVALRUNNER_ARTIFACT_BUCKET": "NONE",
			"EVALRUNNER_ARTIFACT_DIR":    "none",
		}
		resolved, err := Resolve(configMap, options.WithLookupEnv(mapLookup(envValues)))
		if err != nil {
			t.Fatalf("Resolve failed: %v", err)
		}
		if resolved.ArtifactBucket != "" || resolved.ArtifactDir != "" {
			t.Errorf("expected env sentinel to clear bucket and dir, got %+v", resolved)
		}
	})

	t.Run("flag none overrides env and ConfigMap", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactBucket": "configmap-bucket",
				"artifactDir":    "none",
			},
		}
		envValues := map[string]string{
			"EVALRUNNER_ARTIFACT_BUCKET": "env-bucket",
		}
		flagSet := flag.NewFlagSet("sentinel", flag.ContinueOnError)
		resolved, err := Parse(
			flagSet,
			[]string{"--artifact-bucket=none", "--artifact-dir=/explicit/dir"},
			configMap,
			options.WithLookupEnv(mapLookup(envValues)),
		)
		if err != nil {
			t.Fatalf("Parse failed: %v", err)
		}
		if resolved.ArtifactBucket != "" {
			t.Errorf("ArtifactBucket = %q, want empty", resolved.ArtifactBucket)
		}
		if resolved.ArtifactDir != "/explicit/dir" {
			t.Errorf("ArtifactDir = %q, want /explicit/dir", resolved.ArtifactDir)
		}
	})
}

func TestResolve_ValidationErrors(t *testing.T) {
	t.Run("non-numeric artifactMaxUploadBytes in ConfigMap", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactMaxUploadBytes": "not-a-number",
			},
		}
		if _, err := Resolve(configMap, options.WithoutEnv()); err == nil {
			t.Fatal("expected error for non-numeric artifactMaxUploadBytes, got nil")
		}
	})

	t.Run("non-positive artifactMaxUploadBytes in ConfigMap", func(t *testing.T) {
		for _, value := range []string{"0", "-10"} {
			configMap := &corev1.ConfigMap{
				Data: map[string]string{
					"artifactMaxUploadBytes": value,
				},
			}
			if _, err := Resolve(configMap, options.WithoutEnv()); err == nil {
				t.Errorf("expected error for artifactMaxUploadBytes=%q, got nil", value)
			}
		}
	})

	t.Run("invalid artifactMaxUploadBytes in env", func(t *testing.T) {
		envValues := map[string]string{
			"EVALRUNNER_ARTIFACT_MAX_UPLOAD_BYTES": "-1",
		}
		if _, err := Resolve(nil, options.WithLookupEnv(mapLookup(envValues))); err == nil {
			t.Fatal("expected error for negative env artifactMaxUploadBytes, got nil")
		}
	})

	t.Run("invalid artifactMaxUploadBytes in flag", func(t *testing.T) {
		flagSet := flag.NewFlagSet("bad-max", flag.ContinueOnError)
		if _, err := Parse(flagSet, []string{"--artifact-max-upload-bytes=0"}, nil, options.WithoutEnv()); err == nil {
			t.Fatal("expected error for zero flag artifactMaxUploadBytes, got nil")
		}
	})
}

func TestResolveConfig_EnvAndFallback(t *testing.T) {
	t.Run("precedence flag > env > ConfigMap > default", func(t *testing.T) {
		t.Setenv("EVALRUNNER_ARTIFACT_BUCKET", "env-bucket")
		t.Setenv("EVALRUNNER_ARTIFACT_MAX_UPLOAD_BYTES", "2097152")

		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactBucket":         "cm-bucket",
				"artifactDir":            "/cm/dir",
				"artifactCacheDirectory": "/cm/cache",
				"artifactMaxUploadBytes": "1048576",
			},
		}
		resolved := ResolveConfig(configMap, Config{ArtifactDir: "/flag/dir"})
		if resolved.ArtifactBucket != "env-bucket" {
			t.Errorf("ArtifactBucket = %q, want env-bucket", resolved.ArtifactBucket)
		}
		if resolved.ArtifactDir != "/flag/dir" {
			t.Errorf("ArtifactDir = %q, want /flag/dir", resolved.ArtifactDir)
		}
		if resolved.ArtifactCacheDirectory != "/cm/cache" {
			t.Errorf("ArtifactCacheDirectory = %q, want /cm/cache", resolved.ArtifactCacheDirectory)
		}
		if resolved.ArtifactMaxUploadBytes != 2097152 {
			t.Errorf("ArtifactMaxUploadBytes = %d, want 2097152", resolved.ArtifactMaxUploadBytes)
		}
	})

	t.Run("malformed artifactMaxUploadBytes falls back without dropping other fields", func(t *testing.T) {
		configMap := &corev1.ConfigMap{
			Data: map[string]string{
				"artifactBucket":         "valid-bucket",
				"artifactMaxUploadBytes": "not-a-number",
			},
		}
		resolved := ResolveConfig(configMap, Config{})
		if resolved.ArtifactBucket != "valid-bucket" {
			t.Errorf("ArtifactBucket = %q, want valid-bucket", resolved.ArtifactBucket)
		}
		if resolved.ArtifactMaxUploadBytes != gcs.DefaultMaxUploadBytes {
			t.Errorf("ArtifactMaxUploadBytes = %d, want default %d", resolved.ArtifactMaxUploadBytes, gcs.DefaultMaxUploadBytes)
		}
	})
}

func TestWatchConfigMap_LiveReloadWithOptions(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	// Bind and parse an explicit CLI flag override that must survive every ConfigMap reload.
	flagSet := flag.NewFlagSet("live-reload", flag.ContinueOnError)
	var flagConfig Config
	if err := BindFlags(flagSet, &flagConfig); err != nil {
		t.Fatalf("BindFlags failed: %v", err)
	}
	if err := flagSet.Parse([]string{"--artifact-cache-directory=/flag/cache"}); err != nil {
		t.Fatalf("flagSet.Parse failed: %v", err)
	}

	envValues := map[string]string{
		"EVALRUNNER_GCP_WORKLOAD_IDENTITY_PROVIDER": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/env",
	}

	initialConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       DefaultNamespace,
			Name:            DefaultConfigMapName,
			ResourceVersion: "1",
		},
		Data: map[string]string{
			"artifactBucket":              "gs://initial-bucket",
			"artifactDir":                 "/initial/dir",
			"artifactCacheDirectory":      "/configmap/cache",
			"gcpWorkloadIdentityProvider": "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/cm",
			"artifactMaxUploadBytes":      "4194304",
		},
	}

	clientset := k8sfake.NewSimpleClientset(initialConfigMap)
	watchReady := make(chan struct{})
	var watchOnce sync.Once
	clientset.PrependWatchReactor("configmaps", func(action k8stesting.Action) (bool, watch.Interface, error) {
		watcher, err := clientset.Tracker().Watch(action.GetResource(), action.GetNamespace())
		watchOnce.Do(func() { close(watchReady) })
		return true, watcher, err
	})

	type reloadResult struct {
		config Config
		err    error
	}

	var mu sync.Mutex
	var activeConfig Config
	results := make(chan reloadResult, 10)

	go func() {
		_ = WatchConfigMap(ctx, clientset, DefaultNamespace, DefaultConfigMapName, func(updatedConfigMap *corev1.ConfigMap) {
			resolved, err := Resolve(
				updatedConfigMap,
				options.WithFlagSet(flagSet),
				options.WithLookupEnv(mapLookup(envValues)),
			)
			mu.Lock()
			if err == nil {
				activeConfig = resolved
			}
			current := activeConfig
			mu.Unlock()
			results <- reloadResult{config: current, err: err}
		})
	}()

	waitForResult := func(step string) reloadResult {
		t.Helper()
		select {
		case result := <-results:
			return result
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for reload result during %s", step)
			return reloadResult{}
		}
	}

	// 1. Initial load: ConfigMap values applied, env provider wins over ConfigMap, explicit flag cache dir wins.
	first := waitForResult("initial load")
	if first.err != nil {
		t.Fatalf("initial reload error: %v", first.err)
	}
	wantFirst := Config{
		ArtifactBucket:              "gs://initial-bucket",
		ArtifactDir:                 "/initial/dir",
		ArtifactCacheDirectory:      "/flag/cache",
		GCPWorkloadIdentityProvider: "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/env",
		ArtifactMaxUploadBytes:      4194304,
	}
	if first.config != wantFirst {
		t.Fatalf("initial activeConfig = %+v, want %+v", first.config, wantFirst)
	}

	select {
	case <-watchReady:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for watch registration")
	}

	// 2. Update ConfigMap: change bucket, disable dir via "none", remove artifactMaxUploadBytes so it reverts to default.
	updatedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       DefaultNamespace,
			Name:            DefaultConfigMapName,
			ResourceVersion: "2",
		},
		Data: map[string]string{
			"artifactBucket": "gs://reloaded-bucket",
			"artifactDir":    "none",
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(DefaultNamespace).Update(ctx, updatedConfigMap, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update configmap: %v", err)
	}

	second := waitForResult("valid update")
	if second.err != nil {
		t.Fatalf("second reload error: %v", second.err)
	}
	wantSecond := Config{
		ArtifactBucket:              "gs://reloaded-bucket",
		ArtifactDir:                 "",
		ArtifactCacheDirectory:      "/flag/cache",
		GCPWorkloadIdentityProvider: "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/env",
		ArtifactMaxUploadBytes:      gcs.DefaultMaxUploadBytes,
	}
	if second.config != wantSecond {
		t.Fatalf("updated activeConfig = %+v, want %+v", second.config, wantSecond)
	}

	// 3. Malformed update: fails atomically and leaves activeConfig unchanged.
	malformedConfigMap := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace:       DefaultNamespace,
			Name:            DefaultConfigMapName,
			ResourceVersion: "3",
		},
		Data: map[string]string{
			"artifactBucket":         "gs://should-not-apply",
			"artifactMaxUploadBytes": "invalid",
		},
	}
	if _, err := clientset.CoreV1().ConfigMaps(DefaultNamespace).Update(ctx, malformedConfigMap, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("failed to update malformed configmap: %v", err)
	}

	third := waitForResult("malformed update")
	if third.err == nil {
		t.Fatal("expected error for malformed ConfigMap update, got nil")
	}
	if third.config != wantSecond {
		t.Fatalf("activeConfig mutated on malformed update: got %+v, want %+v", third.config, wantSecond)
	}

	// 4. Delete ConfigMap: ConfigMap-only keys revert to defaults while env and explicit flag stay preserved.
	if err := clientset.CoreV1().ConfigMaps(DefaultNamespace).Delete(ctx, DefaultConfigMapName, metav1.DeleteOptions{}); err != nil {
		t.Fatalf("failed to delete configmap: %v", err)
	}

	fourth := waitForResult("delete")
	if fourth.err != nil {
		t.Fatalf("delete reload error: %v", fourth.err)
	}
	wantFourth := Config{
		ArtifactBucket:              "",
		ArtifactDir:                 "",
		ArtifactCacheDirectory:      "/flag/cache",
		GCPWorkloadIdentityProvider: "//iam.googleapis.com/projects/1/locations/global/workloadIdentityPools/p/providers/env",
		ArtifactMaxUploadBytes:      gcs.DefaultMaxUploadBytes,
	}
	if fourth.config != wantFourth {
		t.Fatalf("post-delete activeConfig = %+v, want %+v", fourth.config, wantFourth)
	}
}
