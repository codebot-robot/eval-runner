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

package discovery

import (
	"fmt"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"sigs.k8s.io/yaml"
)

// RepositoryConfigPaths lists optional repository config files checked in precedence order.
var RepositoryConfigPaths = []string{
	".evals/config.yaml",
	".evals/config.yml",
}

const (
	// MaxRepositoryConfigBytes is the maximum allowed size of a repository config file (64 KiB).
	MaxRepositoryConfigBytes int64 = 64 * 1024

	// DiscoveryConfigFilename is the filename of the optional staged repository config.
	DiscoveryConfigFilename = "config.yaml"

	// DiscoveryConfigWritePath is the absolute path inside the sandbox where discovery stages optional repository config.
	DiscoveryConfigWritePath = SandboxOutDirectory + "/" + DiscoveryConfigFilename

	// DiscoveryConfigReadPath is the relative path from sandboxd's root-dir (/var/lib/eval-runner) used by REST ReadFile.
	DiscoveryConfigReadPath = "/out/" + DiscoveryConfigFilename
)

// ParseRepositoryConfig strictly parses and validates optional repository-level YAML config bytes.
// Malformed YAML, duplicate keys, unknown fields, and out-of-range values return an error.
func ParseRepositoryConfig(data []byte) (*v1alpha1.RepositoryConfig, error) {
	if int64(len(data)) > MaxRepositoryConfigBytes {
		return nil, fmt.Errorf("repository config size %d exceeds %d byte limit", len(data), MaxRepositoryConfigBytes)
	}
	var config v1alpha1.RepositoryConfig
	if err := yaml.UnmarshalStrict(data, &config); err != nil {
		return nil, fmt.Errorf("failed to parse repository config: %w", err)
	}
	if err := ValidateRepositoryConfig(&config); err != nil {
		return nil, err
	}
	return &config, nil
}

// ValidateRepositoryConfig checks value bounds on a parsed RepositoryConfig.
func ValidateRepositoryConfig(config *v1alpha1.RepositoryConfig) error {
	if config == nil {
		return nil
	}
	if config.PullRequests != nil && config.PullRequests.MatchedEvals != nil && config.PullRequests.MatchedEvals.MinSamples != nil {
		minSamples := *config.PullRequests.MatchedEvals.MinSamples
		if minSamples < v1alpha1.MinPullRequestEvalSamples || minSamples > v1alpha1.MaxPullRequestEvalSamples {
			return fmt.Errorf("invalid repository config: pullRequests.matchedEvals.minSamples must be between %d and %d, got %d",
				v1alpha1.MinPullRequestEvalSamples, v1alpha1.MaxPullRequestEvalSamples, minSamples)
		}
	}
	return nil
}
