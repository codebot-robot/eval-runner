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
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/go-logr/logr"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// ModelCacheCredentialInjectorOptions configures NewModelCacheCredentialInjector.
type ModelCacheCredentialInjectorOptions struct {
	// RunReader reads Run resources in ControllerNamespace.
	// Falls back to SecretReader when nil.
	RunReader client.Reader

	// SecretReader reads the model-credentials Secret in ControllerNamespace.
	// Should be an uncached API reader because Secrets are not watched by controller informers.
	SecretReader client.Reader

	// ControllerNamespace is the namespace containing Runs and the model-credentials Secret.
	// Defaults to discovery.DefaultControllerNamespace when empty.
	ControllerNamespace string

	// ModelBaseURL optionally returns the active servicePortalModelBaseURL override.
	ModelBaseURL func() string

	// Logger records diagnostics when credential lookup fails.
	Logger logr.Logger
}

// NewModelCacheCredentialInjector returns an InjectCredentials callback for modelcache.HTTPHandler
// that centrally resolves the Run's model provider credential, verifies the target upstream host
// and port, reads the real API key from the controller's model-credentials Secret, injects the
// provider header, and honors the credential's protocol (http vs https).
//
// It strips internal per-run headers unconditionally and fails closed when the Run identifier is
// missing or unknown, the target host/port mismatches, or the Secret key is unavailable.
func NewModelCacheCredentialInjector(
	options ModelCacheCredentialInjectorOptions,
) func(ctx context.Context, runName string, request *http.Request) error {
	namespace := strings.TrimSpace(options.ControllerNamespace)
	if namespace == "" {
		namespace = discovery.DefaultControllerNamespace
	}
	runReader := options.RunReader
	secretReader := options.SecretReader
	if runReader == nil {
		runReader = secretReader
	}
	if secretReader == nil {
		secretReader = runReader
	}

	return func(ctx context.Context, runName string, request *http.Request) error {
		if request == nil || request.URL == nil {
			return errors.New("model cache credential injection failed: request is nil")
		}
		resolvedRunName := strings.TrimSpace(runName)
		if resolvedRunName == "" {
			resolvedRunName = modelcache.ExtractRunName(request.Header)
		}
		modelcache.StripInternalHeaders(request.Header)

		if resolvedRunName == "" {
			return errors.New("model cache credential injection failed: missing run identifier")
		}
		if runReader == nil || secretReader == nil {
			return errors.New("model cache credential injection failed: kubernetes reader is not configured")
		}

		var run v1alpha1.Run
		if err := runReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: resolvedRunName}, &run); err != nil {
			return fmt.Errorf("model cache credential injection failed: lookup run %s/%s: %w", namespace, resolvedRunName, err)
		}

		modelBaseURL := ""
		if options.ModelBaseURL != nil {
			modelBaseURL = options.ModelBaseURL()
		}
		credential, hasCredential, err := ModelCredentialForModel(run.Spec.Model, modelBaseURL)
		if err != nil {
			return fmt.Errorf("model cache credential injection failed: resolve credential for run %q model %q: %w", resolvedRunName, run.Spec.Model, err)
		}
		if !hasCredential {
			return fmt.Errorf("model cache credential injection failed: run %q model %q has no provider credential", resolvedRunName, run.Spec.Model)
		}

		if err := verifyTargetMatchesCredential(request, credential, resolvedRunName); err != nil {
			return err
		}

		secretValue, found, err := readModelCredentialFromSecret(ctx, secretReader, namespace, credential)
		if err != nil {
			return err
		}
		if !found {
			return fmt.Errorf("model cache credential injection failed: secret %s/%s key %q not found for run %q",
				namespace, DefaultModelCredentialsSecretName, credential.SecretKey, resolvedRunName)
		}

		request.Header.Set(credential.Header, credential.Prefix+string(secretValue))
		if strings.EqualFold(credential.Protocol, "http") {
			request.URL.Scheme = "http"
		} else if strings.EqualFold(credential.Protocol, "https") {
			request.URL.Scheme = "https"
		}
		return nil
	}
}

func verifyTargetMatchesCredential(request *http.Request, credential ServicePortalModelCredential, runName string) error {
	hostPort := strings.TrimSpace(request.URL.Host)
	if hostPort == "" {
		hostPort = strings.TrimSpace(request.Host)
	}
	if hostPort == "" {
		return fmt.Errorf("model cache credential injection failed: missing target host for run %q", runName)
	}

	parsed, err := url.Parse("http://" + hostPort)
	if err != nil {
		return fmt.Errorf("model cache credential injection failed: invalid target host %q for run %q: %w", hostPort, runName, err)
	}
	targetHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(parsed.Hostname())), ".")
	expectedHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(credential.Host)), ".")
	if targetHost == "" || targetHost != expectedHost {
		return fmt.Errorf("model cache credential injection failed: target host %q does not match expected host %q for run %q",
			targetHost, expectedHost, runName)
	}

	var targetPort int32
	if portText := parsed.Port(); portText != "" {
		portNumber, parseErr := strconv.ParseUint(portText, 10, 16)
		if parseErr != nil || portNumber == 0 {
			return fmt.Errorf("model cache credential injection failed: invalid target port %q for run %q", portText, runName)
		}
		targetPort = int32(portNumber)
	}

	expectedPort := effectiveCredentialPort(credential.Protocol, credential.Port)
	actualPort := effectiveCredentialPort(credential.Protocol, targetPort)
	if actualPort != expectedPort {
		return fmt.Errorf("model cache credential injection failed: target port %d does not match expected port %d for run %q",
			actualPort, expectedPort, runName)
	}
	return nil
}

func effectiveCredentialPort(protocol string, explicitPort int32) int32 {
	if explicitPort > 0 {
		return explicitPort
	}
	if strings.EqualFold(protocol, "http") {
		return 80
	}
	return 443
}

// NewModelCacheModeResolver returns a ResolveMode callback for modelcache.HTTPHandler
// that inspects AnnotationModelCacheMode on the Run in controllerNamespace and falls back
// to fallbackMode() (or modelcache.ModeOff) when runName is empty, the Run cannot be read,
// or the annotation is absent or invalid.
func NewModelCacheModeResolver(
	runReader client.Reader,
	controllerNamespace string,
	fallbackMode func() modelcache.Mode,
	logger logr.Logger,
) func(ctx context.Context, runName string) modelcache.Mode {
	namespace := strings.TrimSpace(controllerNamespace)
	if namespace == "" {
		namespace = discovery.DefaultControllerNamespace
	}
	if logger.GetSink() == nil {
		logger = logr.Discard()
	}

	resolveFallback := func() modelcache.Mode {
		if fallbackMode != nil {
			if mode := fallbackMode(); mode != "" {
				return mode
			}
		}
		return modelcache.ModeOff
	}

	return func(ctx context.Context, runName string) modelcache.Mode {
		fallback := resolveFallback()
		trimmedRunName := strings.TrimSpace(runName)
		if trimmedRunName == "" || runReader == nil {
			return fallback
		}
		var run v1alpha1.Run
		if err := runReader.Get(ctx, types.NamespacedName{Namespace: namespace, Name: trimmedRunName}, &run); err != nil {
			if !apierrors.IsNotFound(err) {
				logger.Error(err, "modelcache: failed to read Run for mode override; falling back to cluster mode",
					"runName", trimmedRunName,
					"fallbackMode", string(fallback),
				)
			}
			return fallback
		}
		return resolveAnnotationModelCacheMode(run.Annotations, fallback, logger, "runName", trimmedRunName)
	}
}

func resolveAnnotationModelCacheMode(
	annotations map[string]string,
	fallback modelcache.Mode,
	logger logr.Logger,
	keysAndValues ...any,
) modelcache.Mode {
	if fallback == "" {
		fallback = modelcache.ModeOff
	}
	if len(annotations) == 0 {
		return fallback
	}
	rawOverride := strings.TrimSpace(annotations[discovery.AnnotationModelCacheMode])
	if rawOverride == "" {
		return fallback
	}
	parsed, err := modelcache.ParseMode(rawOverride)
	if err != nil {
		fields := make([]any, 0, 8+len(keysAndValues))
		fields = append(fields,
			"annotation", discovery.AnnotationModelCacheMode,
			"value", rawOverride,
			"fallbackMode", string(fallback),
			"error", err.Error(),
		)
		fields = append(fields, keysAndValues...)
		logger.Info("modelcache: invalid mode annotation; falling back to cluster mode", fields...)
		return fallback
	}
	return parsed
}
