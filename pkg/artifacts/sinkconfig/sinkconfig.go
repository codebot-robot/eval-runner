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

// Package sinkconfig provides helpers for constructing ArtifactSink instances
// and reading artifact storage configuration from the cluster ConfigMap.
//
// It is intentionally decoupled from pkg/controller so that lightweight consumers
// like eval-runner-ui can initialize storage sinks without importing controller
// dependencies (sandbox clients, GitHub integration, PKI, discovery).
package sinkconfig

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/artifacts/gcs"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/options"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultConfigMapName is the default name for the eval-runner configuration ConfigMap.
	DefaultConfigMapName = configkeys.DefaultConfigMapName

	// DefaultNamespace is the default namespace where eval-runner components and configuration reside.
	DefaultNamespace = "eval-runner"
)

// SinkFactory is a constructor function for ArtifactSink instances.
type SinkFactory func(ctx context.Context, config Config) (artifacts.ArtifactSink, error)

// Config holds the artifact storage settings.
//
// Field names map deterministically through pkg/options:
//   - ArtifactBucket:              --artifact-bucket, EVALRUNNER_ARTIFACT_BUCKET, artifactBucket
//   - ArtifactDir:                 --artifact-dir, EVALRUNNER_ARTIFACT_DIR, artifactDir
//   - ArtifactCacheDirectory:      --artifact-cache-directory, EVALRUNNER_ARTIFACT_CACHE_DIRECTORY, artifactCacheDirectory
//   - GCPWorkloadIdentityProvider: --gcp-workload-identity-provider, EVALRUNNER_GCP_WORKLOAD_IDENTITY_PROVIDER, gcpWorkloadIdentityProvider
//   - ArtifactMaxUploadBytes:      --artifact-max-upload-bytes, EVALRUNNER_ARTIFACT_MAX_UPLOAD_BYTES, artifactMaxUploadBytes
type Config struct {
	ArtifactBucket              string `desc:"Optional GCS bucket for storing or reading artifacts"`
	ArtifactDir                 string `desc:"Optional local filesystem directory for storing or reading artifacts"`
	ArtifactCacheDirectory      string `desc:"Directory for local cached artifact files"`
	GCPWorkloadIdentityProvider string `desc:"GCP Workload Identity Federation provider resource name"`
	ArtifactMaxUploadBytes      int64  `desc:"Maximum size in bytes of an uploaded artifact before it is refused"`
}

var _ options.Defaulter = (*Config)(nil)

// InitDefaults populates built-in default values for artifact storage configuration.
func (config *Config) InitDefaults() {
	config.ArtifactCacheDirectory = configkeys.DefaultArtifactCacheDirectory
	config.ArtifactMaxUploadBytes = gcs.DefaultMaxUploadBytes
}

// Normalize trims whitespace on string fields and clears ArtifactBucket and
// ArtifactDir when set to the "none" disabled sentinel (case-insensitive).
func (config *Config) Normalize() {
	config.ArtifactBucket = normalizeDisableableString(config.ArtifactBucket)
	config.ArtifactDir = normalizeDisableableString(config.ArtifactDir)
	config.ArtifactCacheDirectory = strings.TrimSpace(config.ArtifactCacheDirectory)
	config.GCPWorkloadIdentityProvider = strings.TrimSpace(config.GCPWorkloadIdentityProvider)
}

func normalizeDisableableString(value string) string {
	trimmed := strings.TrimSpace(value)
	if strings.EqualFold(trimmed, configkeys.ConfigSentinelDisabled) {
		return ""
	}
	return trimmed
}

// BindFlags initializes built-in defaults on target and registers the artifact
// storage CLI flags on flagSet via pkg/options.
func BindFlags(flagSet *flag.FlagSet, target *Config) error {
	if err := options.InitDefaults(target); err != nil {
		return err
	}
	return options.BindFlags(flagSet, target)
}

// Parse initializes defaults, binds artifact storage flags on flagSet, parses
// arguments, and resolves Config with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
func Parse(flagSet *flag.FlagSet, arguments []string, configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (Config, error) {
	var target Config
	if err := BindFlags(flagSet, &target); err != nil {
		return Config{}, err
	}
	if err := flagSet.Parse(arguments); err != nil {
		return Config{}, err
	}
	combinedOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	combinedOptions = append(combinedOptions, resolveOptions...)
	combinedOptions = append(combinedOptions, options.WithFlagSet(flagSet))
	return Resolve(configMap, combinedOptions...)
}

// Resolve resolves artifact storage configuration using pkg/options with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
//
// Any options.ResolveOption values (such as options.WithFlagSet, options.WithLookupEnv,
// options.WithEnvPrefix, or options.WithoutEnv) are forwarded to options.Resolve.
// Resolution runs into a fresh Config so keys removed from an updated ConfigMap revert
// to defaults and errors leave caller state untouched, making Resolve safe to call
// repeatedly from a live WatchConfigMap callback.
func Resolve(configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (Config, error) {
	var data map[string]string
	if configMap != nil {
		data = configMap.Data
	}

	combinedOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	combinedOptions = append(combinedOptions, options.WithMap(data))
	combinedOptions = append(combinedOptions, resolveOptions...)

	var resolved Config
	if err := options.Resolve(&resolved, combinedOptions...); err != nil {
		return Config{}, err
	}
	resolved.Normalize()
	if resolved.ArtifactMaxUploadBytes <= 0 {
		return Config{}, fmt.Errorf("artifactMaxUploadBytes must be a positive integer, got %d", resolved.ArtifactMaxUploadBytes)
	}
	return resolved, nil
}

// NewArtifactSink constructs an ArtifactSink using the settings in c.
func (c Config) NewArtifactSink(ctx context.Context) (artifacts.ArtifactSink, error) {
	return NewArtifactSink(ctx, c)
}

// ResolveConfig resolves artifact storage configuration from a ConfigMap, environment
// variables, and flag struct overrides.
// Precedence: explicit non-zero flags > environment variables > ConfigMap > built-in default.
//
// Prefer Resolve with options.WithFlagSet when a parsed flag.FlagSet is available so
// explicit CLI flags (including flags matching defaults) and validation errors are tracked.
func ResolveConfig(cm *corev1.ConfigMap, flags Config) Config {
	var data map[string]string
	if cm != nil {
		data = cm.Data
	}

	var resolved Config
	if err := options.Resolve(&resolved, options.WithMap(data)); err != nil {
		// Fall back to resolving valid fields if an unparseable numeric field
		// was supplied, preserving compatibility for error-free callers.
		sanitizedData := sanitizeConfigMapData(data)
		if fallbackErr := options.Resolve(
			&resolved,
			options.WithMap(sanitizedData),
			options.WithLookupEnv(sanitizedEnvLookup),
		); fallbackErr != nil {
			log.Printf("warning: unable to resolve artifact config: %v", fallbackErr)
			resolved.InitDefaults()
		}
	}

	applyFlagOverrides(&resolved, flags)
	resolved.Normalize()
	if resolved.ArtifactMaxUploadBytes <= 0 {
		resolved.ArtifactMaxUploadBytes = gcs.DefaultMaxUploadBytes
	}
	return resolved
}

func sanitizeConfigMapData(data map[string]string) map[string]string {
	if len(data) == 0 {
		return nil
	}
	sanitizedData := make(map[string]string, len(data))
	for key, value := range data {
		if key == "artifactMaxUploadBytes" {
			if parsed, parseErr := strconv.ParseInt(strings.TrimSpace(value), 10, 64); parseErr != nil || parsed <= 0 {
				continue
			}
		}
		sanitizedData[key] = value
	}
	return sanitizedData
}

func sanitizedEnvLookup(key string) (string, bool) {
	value, found := os.LookupEnv(key)
	if !found {
		return "", false
	}
	if key == options.DefaultEnvPrefix+"ARTIFACT_MAX_UPLOAD_BYTES" {
		if parsed, parseErr := strconv.ParseInt(strings.TrimSpace(value), 10, 64); parseErr != nil || parsed <= 0 {
			return "", false
		}
	}
	return value, true
}

func applyFlagOverrides(target *Config, flags Config) {
	if bucket := strings.TrimSpace(flags.ArtifactBucket); bucket != "" {
		target.ArtifactBucket = bucket
	}
	if directory := strings.TrimSpace(flags.ArtifactDir); directory != "" {
		target.ArtifactDir = directory
	}
	if cacheDirectory := strings.TrimSpace(flags.ArtifactCacheDirectory); cacheDirectory != "" {
		target.ArtifactCacheDirectory = cacheDirectory
	}
	if provider := strings.TrimSpace(flags.GCPWorkloadIdentityProvider); provider != "" {
		target.GCPWorkloadIdentityProvider = provider
	}
	if flags.ArtifactMaxUploadBytes > 0 {
		target.ArtifactMaxUploadBytes = flags.ArtifactMaxUploadBytes
	}
}

// LoadConfigMap retrieves the cluster ConfigMap using reader.
// Returns (nil, nil) if reader is nil or if the ConfigMap does not exist.
func LoadConfigMap(ctx context.Context, reader client.Reader, namespace, name string) (*corev1.ConfigMap, error) {
	if reader == nil {
		return nil, nil
	}
	if name == "" {
		name = DefaultConfigMapName
	}
	if namespace == "" {
		namespace = DefaultNamespace
	}

	var cm corev1.ConfigMap
	key := types.NamespacedName{
		Namespace: namespace,
		Name:      name,
	}
	if err := reader.Get(ctx, key, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("failed to get configmap %s/%s: %w", namespace, name, err)
	}
	return &cm, nil
}

// NewArtifactSink constructs an ArtifactSink based on the provided configuration.
// If bucket is non-empty, a GCSSink is returned (with optional maxUploadBytes cap, cache directory, and workload identity provider).
// If dir is non-empty, a LocalDirSink is returned.
// If neither is configured, nil is returned without error.
func NewArtifactSink(ctx context.Context, config Config) (artifacts.ArtifactSink, error) {
	config.Normalize()
	if config.ArtifactBucket != "" {
		var gcsOptions []gcs.Option
		if config.ArtifactMaxUploadBytes > 0 {
			gcsOptions = append(gcsOptions, gcs.WithMaxUploadBytes(config.ArtifactMaxUploadBytes))
		}
		if config.GCPWorkloadIdentityProvider != "" {
			gcsOptions = append(gcsOptions, gcs.WithWorkloadIdentityProvider(config.GCPWorkloadIdentityProvider))
		}
		if config.ArtifactCacheDirectory != "" {
			gcsOptions = append(gcsOptions, gcs.WithCacheDirectory(config.ArtifactCacheDirectory))
		}
		return gcs.New(ctx, config.ArtifactBucket, gcsOptions...)
	}
	if config.ArtifactDir != "" {
		return &artifacts.LocalDirSink{BaseDir: config.ArtifactDir}, nil
	}
	return nil, nil
}

// ProbeArtifactSink probes credentials and bucket access for sinks that support access checking (such as GCSSink).
// Sinks that do not implement AccessChecker return nil without error.
func ProbeArtifactSink(ctx context.Context, sink artifacts.ArtifactSink) error {
	if rs, ok := sink.(*artifacts.ReloadableSink); ok {
		sink = rs.Current()
	}
	if checker, ok := sink.(artifacts.AccessChecker); ok {
		return checker.CheckAccess(ctx)
	}
	return nil
}

// WatchConfigMap watches a single ConfigMap by name in namespace using the Kubernetes API.
// It uses only get and watch operations scoped to the specified ConfigMap name.
// When the ConfigMap is added or modified, onChange is called with the ConfigMap.
// When the ConfigMap is deleted, onChange is called with nil.
func WatchConfigMap(ctx context.Context, client kubernetes.Interface, namespace, name string, onChange func(cm *corev1.ConfigMap)) error {
	if client == nil {
		return errors.New("kubernetes client is nil")
	}
	if name == "" {
		name = DefaultConfigMapName
	}

	return WatchNamedObject(
		ctx,
		name,
		func(ctx context.Context) (metav1.Object, error) {
			return client.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
		},
		func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error) {
			return client.CoreV1().ConfigMaps(namespace).Watch(ctx, opts)
		},
		func(obj metav1.Object) {
			if obj == nil {
				onChange(nil)
				return
			}
			if cm, ok := obj.(*corev1.ConfigMap); ok {
				onChange(cm)
			}
		},
	)
}

// WatchNamedObject watches a single named Kubernetes object using provided get and watch functions.
// It handles watch.Bookmark (refreshing resourceVersion) and watch.Error (stopping, short sleep,
// re-Get, and triggering onChange) with AllowWatchBookmarks: true.
// On Added and Modified events, onChange is invoked with the updated object.
// On Deleted events or when the object is not found, onChange is invoked with nil.
func WatchNamedObject(
	ctx context.Context,
	name string,
	getFn func(ctx context.Context) (metav1.Object, error),
	watchFn func(ctx context.Context, opts metav1.ListOptions) (watch.Interface, error),
	onChange func(obj metav1.Object),
) error {
	if getFn == nil || watchFn == nil || onChange == nil {
		return errors.New("getFn, watchFn, and onChange must not be nil")
	}

	fieldSelector := "metadata.name=" + name

	// Initial Get
	var rv string
	obj, err := getFn(ctx)
	if err == nil {
		rv = obj.GetResourceVersion()
		onChange(obj)
	} else if apierrors.IsNotFound(err) {
		rv = ""
		onChange(nil)
	} else if ctx.Err() != nil {
		return ctx.Err()
	} else {
		return fmt.Errorf("failed to get initial object %s: %w", name, err)
	}

	backoff := 1 * time.Second

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		watcher, err := watchFn(ctx, metav1.ListOptions{
			FieldSelector:       fieldSelector,
			ResourceVersion:     rv,
			AllowWatchBookmarks: true,
		})
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(backoff):
			}
			if backoff < 15*time.Second {
				backoff *= 2
			}
			obj, err := getFn(ctx)
			if err == nil {
				rv = obj.GetResourceVersion()
				onChange(obj)
			} else if apierrors.IsNotFound(err) {
				rv = ""
				onChange(nil)
			}
			continue
		}

		backoff = 1 * time.Second

		stopped := false
		for !stopped {
			select {
			case <-ctx.Done():
				watcher.Stop()
				return ctx.Err()
			case event, ok := <-watcher.ResultChan():
				if !ok {
					stopped = true
					break
				}
				switch event.Type {
				case watch.Added, watch.Modified:
					if updatedObj, ok := event.Object.(metav1.Object); ok {
						if updatedObj.GetResourceVersion() != "" && updatedObj.GetResourceVersion() == rv {
							continue
						}
						rv = updatedObj.GetResourceVersion()
						onChange(updatedObj)
					}
				case watch.Deleted:
					rv = ""
					onChange(nil)
				case watch.Bookmark:
					if meta, ok := event.Object.(metav1.Object); ok {
						rv = meta.GetResourceVersion()
					}
				case watch.Error:
					stopped = true
					break
				}
			}
		}
		watcher.Stop()

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(500 * time.Millisecond):
		}

		obj, err := getFn(ctx)
		if err == nil {
			rv = obj.GetResourceVersion()
			onChange(obj)
		} else if apierrors.IsNotFound(err) {
			rv = ""
			onChange(nil)
		}
	}
}
