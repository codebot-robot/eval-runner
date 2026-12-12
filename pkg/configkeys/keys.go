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

// Package configkeys defines shared configuration constants, sentinels, and
// non-option ConfigMap keys used across eval-runner components.
//
// Scalar ConfigMap keys are derived automatically from the pkg/options-backed
// option structs rather than listed here.
//
// It is a leaf package with no imports beyond the standard library so that
// components can share configuration constants without coupling their dependency graphs.
package configkeys

const (
	// DefaultConfigMapName is the fixed name of the per-cluster configuration ConfigMap.
	DefaultConfigMapName = "eval-runner-config"

	// ConfigSentinelDisabled is the sentinel value used in ConfigMap or CLI flags to explicitly disable
	// a credential or feature that otherwise has a non-empty built-in default.
	ConfigSentinelDisabled = "none"

	// DefaultArtifactCacheDirectory is the default local filesystem directory for cached artifact files.
	DefaultArtifactCacheDirectory = "/tmp/eval-runner-artifacts"

	// DefaultWorkloadIdentityTokenFile is the contract path for the projected Kubernetes ServiceAccount token.
	DefaultWorkloadIdentityTokenFile = "/var/run/secrets/eval-runner/gcp/token"

	// ConfigMapKeyRepositories is the structured ConfigMap key for tracked repositories
	// (parsed directly by both controller and webhook rather than as a scalar pkg/options field).
	ConfigMapKeyRepositories = "repositories"
)

const (
	// InconclusivePolicyNeutral maps an INCONCLUSIVE verdict to a "neutral" check-run conclusion (default).
	InconclusivePolicyNeutral = "neutral"
	// InconclusivePolicyFailure maps an INCONCLUSIVE verdict to a "failure" check-run conclusion.
	InconclusivePolicyFailure = "failure"
)

const (
	// AffinityModeOrder sorts each batch's spec.evals matched/always first then unmatched (default).
	AffinityModeOrder = "order"
	// AffinityModePrune drops unmatched evals from evaluation.
	AffinityModePrune = "prune"
)

const (
	// LabelBranch tracks the branch name on created baseline Runs and Comparisons.
	LabelBranch = "evalrunner.gke-labs.dev/branch"
)
