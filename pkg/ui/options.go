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

package ui

import (
	"flag"
	"fmt"
	"net/url"
	"strings"

	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/options"
	corev1 "k8s.io/api/core/v1"
)

// Options holds UI-specific settings bound through pkg/options.
//
// Field names map deterministically through pkg/options:
//   - RunServerURL: --run-server-url, EVALRUNNER_RUN_SERVER_URL, runServerURL
type Options struct {
	RunServerURL string `desc:"Base URL for reading and watching Run objects from sessionserver instead of kube-apiserver (empty or none = use kube-apiserver)"`
}

// NormalizeAndValidate trims whitespace, maps the "none" sentinel to empty,
// strips trailing slashes, and validates that a non-empty RunServerURL is an
// http:// or https:// URL with a host.
func (uiOptions *Options) NormalizeAndValidate() error {
	trimmed := strings.TrimSpace(uiOptions.RunServerURL)
	if strings.EqualFold(trimmed, configkeys.ConfigSentinelDisabled) {
		trimmed = ""
	}
	uiOptions.RunServerURL = strings.TrimRight(trimmed, "/")
	if uiOptions.RunServerURL != "" {
		parsedURL, err := url.Parse(uiOptions.RunServerURL)
		if err != nil || (parsedURL.Scheme != "http" && parsedURL.Scheme != "https") || parsedURL.Host == "" {
			return fmt.Errorf("invalid runServerURL %q: must be a valid http:// or https:// URL with a host", uiOptions.RunServerURL)
		}
	}
	return nil
}

// BindFlags initializes defaults on target and registers UI CLI flags on flagSet
// via pkg/options.
func BindFlags(flagSet *flag.FlagSet, target *Options) error {
	if err := options.InitDefaults(target); err != nil {
		return err
	}
	return options.BindFlags(flagSet, target)
}

// ResolveOptions resolves UI options with precedence:
//
//	explicit CLI flags > environment variables > ConfigMap > InitDefaults()
func ResolveOptions(configMap *corev1.ConfigMap, resolveOptions ...options.ResolveOption) (Options, error) {
	var data map[string]string
	if configMap != nil {
		data = configMap.Data
	}

	combinedOptions := make([]options.ResolveOption, 0, len(resolveOptions)+1)
	combinedOptions = append(combinedOptions, options.WithMap(data))
	combinedOptions = append(combinedOptions, resolveOptions...)

	var resolved Options
	if err := options.Resolve(&resolved, combinedOptions...); err != nil {
		return Options{}, err
	}
	if err := resolved.NormalizeAndValidate(); err != nil {
		return Options{}, err
	}
	return resolved, nil
}
