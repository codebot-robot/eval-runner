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

package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
)

// ManifestResource describes a resource needed by an eval.
type ManifestResource struct {
	// Type is the resource type (e.g., docker, kind-cluster, kubernetes-namespace, sandbox, gcp-project, gke-cluster).
	Type string `json:"type"`

	// Limits specifies the maximum resource limits for the eval sandbox container or docker/kind-cluster DinD sidecar.
	// Only valid when Type is "sandbox", "docker", or "kind-cluster". Supported keys are "cpu" and "memory".
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

const (
	// ResourceTypeSandbox indicates the eval runs in its own sandbox from image, harness inside, no cluster credentials.
	ResourceTypeSandbox = "sandbox"

	// ResourceTypeDocker indicates the eval requires a Docker-in-Docker sidecar providing a Docker daemon.
	ResourceTypeDocker = "docker"

	// ResourceTypeGCPProject indicates the eval requires a leased GCP project from the controller pool.
	ResourceTypeGCPProject = "gcp-project"

	// ResourceTypeGKECluster indicates the eval requires a leased GKE cluster from the controller pool.
	ResourceTypeGKECluster = "gke-cluster"

	// ResourceTypeKindCluster indicates the eval requires a Docker-in-Docker sidecar on a kind node for ephemeral kind clusters.
	ResourceTypeKindCluster = "kind-cluster"
)

// ManifestImageBuild describes how to build a container image from the repository.
type ManifestImageBuild struct {
	// Context is the build context directory path within the repository (e.g. "hack/env" or ".").
	Context string `json:"context"`

	// Dockerfile is the optional path to the Dockerfile (resolved relative to Context first,
	// then relative to the repository root). Defaults to "Dockerfile" inside Context when empty.
	// +optional
	Dockerfile string `json:"dockerfile,omitempty"`

	// Target is the optional multi-stage build target passed via --target.
	// +optional
	Target string `json:"target,omitempty"`

	// Platform is the optional target platform passed via --platform (e.g. "linux/amd64").
	// +optional
	Platform string `json:"platform,omitempty"`

	// BuildArgs specifies optional key-value build arguments passed via --build-arg.
	// +optional
	BuildArgs map[string]string `json:"buildArgs,omitempty"`

	// TimeoutSeconds is the optional maximum duration in seconds the image build may run.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`
}

// ManifestImage describes a named container image built from the repository.
type ManifestImage struct {
	// Name is the image name / tag (e.g. "support-agent-env:v12").
	Name string `json:"name"`

	ManifestImageBuild `json:",inline"`
}

// ManifestRepoCheckoutMode controls whether and when the eval repository is checked out
// into /var/lib/eval-runner/repo inside an eval or evalSet sandbox.
// +kubebuilder:validation:Enum=always;none;verify-only
type ManifestRepoCheckoutMode string

const (
	// RepoCheckoutAlways clones the eval repository into /var/lib/eval-runner/repo before the eval container starts (default).
	RepoCheckoutAlways ManifestRepoCheckoutMode = "always"

	// RepoCheckoutNone skips cloning the eval repository into the sandbox entirely.
	RepoCheckoutNone ManifestRepoCheckoutMode = "none"

	// RepoCheckoutVerifyOnly skips checkout-repo on the eval sandbox completely during the agent phase
	// and pushes verification files (captured from discovery) into /var/lib/eval-runner/repo before verification.
	RepoCheckoutVerifyOnly ManifestRepoCheckoutMode = "verify-only"
)

// ManifestEval describes a single eval discovered from .evals/list.
type ManifestEval struct {
	// ID is the unique stable identifier for the eval (e.g. triage/runbook_lookup).
	// +kubebuilder:validation:Required
	ID string `json:"id"`

	// Workdir is the directory to run the eval from.
	// Relative paths are resolved inside /var/lib/eval-runner/repo; sandbox evals may also specify an
	// absolute path inside the container (e.g. "/app" or "/workspace").
	// +optional
	Workdir string `json:"workdir,omitempty"`

	// RepoCheckout controls whether and when the eval repository is checked out into /var/lib/eval-runner/repo.
	// Defaults to "always". "none" skips cloning the repository; "verify-only" (agent evals only)
	// omits checkout-repo on the eval sandbox and pushes verification files from discovery into
	// /var/lib/eval-runner/repo only when verification begins.
	// +optional
	RepoCheckout ManifestRepoCheckoutMode `json:"repoCheckout,omitempty"`

	// VerifyPaths specifies repository-relative file or directory paths captured from discovery and
	// pushed into /var/lib/eval-runner/repo before verification.
	// Valid only on agent evals with repoCheckout "verify-only".
	// +optional
	VerifyPaths []string `json:"verifyPaths,omitempty"`

	// Spec is the framework-specific eval reference (e.g. file.py@task_fn).
	// +kubebuilder:validation:Required
	Spec string `json:"spec"`

	// Image is the container image the eval runs in (prebuilt image reference or declared image build name).
	// If empty and ImageBuild is unset, uses the shared sample-runner image.
	// Mutually exclusive with ImageBuild.
	// +optional
	Image string `json:"image,omitempty"`

	// ImageBuild specifies an inline container image build spec for this eval's sandbox container.
	// Mutually exclusive with Image.
	// +optional
	ImageBuild *ManifestImageBuild `json:"imageBuild,omitempty"`

	// Command is the argv run inside the sandbox. If empty, uses the default invocation.
	// +optional
	Command []string `json:"command,omitempty"`

	// Resources specifies the declarative resource requirements for the eval.
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`

	// Images specifies which named images declared in the manifest this eval requires.
	// +optional
	Images []string `json:"images,omitempty"`

	// ImageBuilds declares named container image builds scoped to this eval.
	// Built only when this eval is scheduled in a Run.
	// +optional
	ImageBuilds []ManifestImage `json:"imageBuilds,omitempty"`

	// Paths specifies repository-relative path globs this eval is sensitive to.
	// When evaluating pull requests, changed files are matched against these globs.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Cohort is an optional cohort identifier grouping evals (e.g. default, customer-reported).
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9]([-_a-zA-Z0-9.]*[a-zA-Z0-9])?$`
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// TimeoutSeconds is the maximum duration in seconds the eval command may run in the sandbox.
	// When unset, the controller's default execution step timeout is used.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty"`

	// Agent configures an optional agent evaluation on a sandbox eval.
	// Semantics: prepareCommand runs first; the file at instructionPath (repo-relative or
	// absolute inside the sandbox) is the instruction given to an agent that runs outside the
	// sandbox and drives it with shell commands for at most agent.timeoutSeconds; then command
	// runs as today and produces /out/results.json.
	// +optional
	Agent *ManifestEvalAgent `json:"agent,omitempty"`

	// Prebuild is the optional name of a prebuild declared in Manifest.Prebuilds
	// that prepares shared artifacts before this eval runs.
	// +optional
	Prebuild string `json:"prebuild,omitempty"`

	// EvalSet is the optional name of the ManifestEvalSet this eval belongs to.
	// Populated automatically during normalization for evals nested under an evalSet.
	// +optional
	EvalSet string `json:"evalSet,omitempty"`

	// ExpectedFail marks an eval that is intentionally landed while failing
	// (for example, a new eval awaiting a fix PR in an eval-driven workflow).
	// +optional
	ExpectedFail bool `json:"expectedFail,omitempty"`
}

// ManifestEvalSet groups evals that share a common sandbox environment and optional
// one-time setupCommand / per-eval resetCommand.
type ManifestEvalSet struct {
	// Name is the unique identifier for this eval set (DNS-1123 label).
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Image is the default container image (prebuilt reference or declared image build name) for evals in this set.
	// Mutually exclusive with ImageBuild.
	// +optional
	Image string `json:"image,omitempty"`

	// ImageBuild specifies the default inline container image build spec for evals in this set.
	// Mutually exclusive with Image.
	// +optional
	ImageBuild *ManifestImageBuild `json:"imageBuild,omitempty"`

	// Workdir is the default working directory for evals in this set.
	// Relative paths are resolved inside /var/lib/eval-runner/repo; sandbox evalSets may also specify an
	// absolute path inside the container (e.g. "/app" or "/workspace").
	// +optional
	Workdir string `json:"workdir,omitempty"`

	// RepoCheckout is the default repository checkout mode for evals in this set ("always", "none", or "verify-only").
	// +optional
	RepoCheckout ManifestRepoCheckoutMode `json:"repoCheckout,omitempty"`

	// VerifyPaths specifies default repository-relative file or directory paths staged and restored
	// for verification on agent evals using repoCheckout "verify-only".
	// +optional
	VerifyPaths []string `json:"verifyPaths,omitempty"`

	// Resources specifies the default declarative resource requirements for the eval set's sandbox.
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`

	// Images specifies default manifest image names required by evals in this set.
	// +optional
	Images []string `json:"images,omitempty"`

	// ImageBuilds declares named container image builds scoped to this eval set.
	// Built only when at least one eval in this set is scheduled in a Run.
	// +optional
	ImageBuilds []ManifestImage `json:"imageBuilds,omitempty"`

	// Paths specifies default repository-relative path globs for evals in this set.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Cohort is the default cohort identifier for evals in this set.
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// Prebuild is the default prebuild name (key in Manifest.Prebuilds) for evals in this set.
	// +optional
	Prebuild string `json:"prebuild,omitempty"`

	// SetupCommand is the optional command argv run once per sandbox before executing evals in this set.
	// +optional
	SetupCommand []string `json:"setupCommand,omitempty"`

	// SetupTimeoutSeconds is the optional maximum duration in seconds SetupCommand may run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	SetupTimeoutSeconds *int `json:"setupTimeoutSeconds,omitempty"`

	// ResetCommand is the optional command argv run between evals in a reused sandbox to clean or verify state.
	// +optional
	ResetCommand []string `json:"resetCommand,omitempty"`

	// ResetTimeoutSeconds is the optional maximum duration in seconds ResetCommand may run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	ResetTimeoutSeconds *int `json:"resetTimeoutSeconds,omitempty"`

	// MaxSandboxes is the optional maximum number of concurrent warm sandboxes
	// for this eval set (capped by the cluster's maxParallelEvals and, for
	// kind-cluster eval sets, maxParallelKindSandboxes).
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxSandboxes *int `json:"maxSandboxes,omitempty"`

	// Mocks declares optional companion plain-HTTP mock services run alongside
	// warm sandboxes for this eval set and routed through the Service Portal.
	// +optional
	Mocks []ManifestMockService `json:"mocks,omitempty"`

	// Evals lists the evals belonging to this eval set.
	// Cleared after normalization flattens them into Manifest.Evals.
	// +optional
	Evals []ManifestEval `json:"evals,omitempty"`
}

// ManifestMockProtocol is the intercepted client protocol for a mock service route.
// +kubebuilder:validation:Enum=http;https
type ManifestMockProtocol string

const (
	MockProtocolHTTP  ManifestMockProtocol = "http"
	MockProtocolHTTPS ManifestMockProtocol = "https"
)

// ManifestMockRoute maps intercepted sandbox egress traffic to a plain-HTTP mock targetPort.
type ManifestMockRoute struct {
	// Protocol is "http" (default port 80) or "https" (default port 443, TLS terminated by Service Portal).
	Protocol ManifestMockProtocol `json:"protocol"`
	// Hostnames lists one or more lowercase DNS hostnames or single-label wildcards (e.g. "*.example.test").
	Hostnames []string `json:"hostnames"`
	// Port is the optional intercepted destination port (1-65535); defaults to 80 (http) or 443 (https).
	// +optional
	Port *int32 `json:"port,omitempty"`
	// TargetPort is the plain-HTTP container port on the mock service (1-65535).
	TargetPort int32 `json:"targetPort"`
}

// ManifestMockHTTPEndpoint describes a plain-HTTP path and port on a companion mock service.
type ManifestMockHTTPEndpoint struct {
	// Path is the absolute HTTP path (e.g. "/healthz" or "/_admin/reset").
	Path string `json:"path"`
	// Port is the plain-HTTP container port on the mock service (1-65535).
	Port int32 `json:"port"`
}

// ManifestMockService describes a companion plain-HTTP mock service declared on a ManifestEvalSet.
type ManifestMockService struct {
	// Name is the unique DNS-1123 label for this mock service within the eval set.
	Name string `json:"name"`
	// Image is the container image reference (mutually exclusive with ImageBuild).
	// +optional
	Image string `json:"image,omitempty"`
	// ImageBuild is an inline container image build spec (mutually exclusive with Image).
	// +optional
	ImageBuild *ManifestImageBuild `json:"imageBuild,omitempty"`
	// Args specifies optional container arguments.
	// +optional
	Args []string `json:"args,omitempty"`
	// Env specifies optional container environment variables.
	// +optional
	Env map[string]string `json:"env,omitempty"`
	// Limits specifies optional CPU and memory limits ("cpu", "memory").
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
	// Routes lists one or more Service Portal routes targeting this mock service.
	Routes []ManifestMockRoute `json:"routes"`
	// Readiness configures an optional HTTP readiness check endpoint.
	// +optional
	Readiness *ManifestMockHTTPEndpoint `json:"readiness,omitempty"`
	// Reset configures an optional HTTP reset hook invoked between evals on warm sandboxes.
	// +optional
	Reset *ManifestMockHTTPEndpoint `json:"reset,omitempty"`
}

// ManifestPrebuild describes an optional named prebuild script declared in .evals/list
// that can be run once per (repo, commit, prebuildName) and cached across evals.
type ManifestPrebuild struct {
	// Image is the container image to run the prebuild command in.
	// +kubebuilder:validation:Required
	Image string `json:"image"`

	// Command is the command/script argv to run inside the prebuild container.
	// +kubebuilder:validation:Required
	Command []string `json:"command"`

	// TimeoutSeconds is the optional maximum duration in seconds the prebuild command may run.
	// +kubebuilder:validation:Minimum=0
	// +optional
	TimeoutSeconds int32 `json:"timeoutSeconds,omitempty"`

	// Paths specifies optional repository-relative path globs that affect this prebuild.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Resources specifies optional declarative resource requirements for the prebuild
	// (e.g. sandbox, kind-cluster).
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`
}

// ManifestEvalAgent configures an agent evaluation on a sandbox eval.
type ManifestEvalAgent struct {
	// PrepareCommand is the optional argv run inside the sandbox before the agent starts.
	// When present, argv must be non-empty.
	// +optional
	PrepareCommand []string `json:"prepareCommand,omitempty"`

	// InstructionPath is the required path to the instruction file for the agent.
	// May be a repository-relative path (resolved from the repo checkout or staged discovery
	// files; not allowed when repoCheckout is "none") or an absolute path inside the sandbox
	// (e.g. "/out/instruction.md" or "/var/lib/eval-runner/out/instruction.md").
	// +kubebuilder:validation:Required
	InstructionPath string `json:"instructionPath"`

	// TimeoutSeconds is the maximum duration in seconds the agent may drive the sandbox.
	// The default is unspecified until execution lands.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty"`

	// MaxSteps is the optional maximum number of assistant model turns the agent may take.
	// When unset, agent.DefaultMaxSteps is used.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=1000
	// +optional
	MaxSteps *int `json:"maxSteps,omitempty"`
}

const (
	// DefaultCohort is the fallback cohort assigned to evals that do not declare one.
	DefaultCohort = "default"

	// MinEvalTimeoutSeconds is the minimum allowed timeout in seconds for an eval command.
	MinEvalTimeoutSeconds = 1

	// MaxEvalTimeoutSeconds is the maximum allowed timeout in seconds for an eval command (2 hours).
	MaxEvalTimeoutSeconds = 7200

	// MinAgentMaxSteps is the minimum allowed model turn limit for an agent eval.
	MinAgentMaxSteps = 1

	// MaxAgentMaxSteps is the maximum allowed model turn limit for an agent eval.
	MaxAgentMaxSteps = 1000

	// MinPullRequestEvalSamples is the minimum allowed per-eval sample floor in repository config.
	MinPullRequestEvalSamples = 1

	// MaxPullRequestEvalSamples is the maximum allowed per-eval sample floor in repository config.
	MaxPullRequestEvalSamples = DefaultMaxSamplesPerEval

	// DefaultEvalCPULimit is the fallback CPU limit applied to a sandbox eval container when unset.
	DefaultEvalCPULimit = "500m"

	// DefaultEvalMemoryLimit is the fallback memory limit applied to a sandbox eval container when unset.
	DefaultEvalMemoryLimit = "512Mi"

	// MaxEvalCPULimit is the maximum allowed CPU limit for a sandbox eval (16 cores).
	MaxEvalCPULimit = "16"

	// MaxEvalMemoryLimit is the maximum allowed memory limit for a sandbox eval (64Gi).
	MaxEvalMemoryLimit = "64Gi"
)

// RepositoryConfig declares optional repository-level evaluation policy loaded from
// .evals/config.yaml (or .evals/config.yml).
type RepositoryConfig struct {
	// PullRequests configures optional evaluation policy for pull requests.
	// +optional
	PullRequests *PullRequestPolicy `json:"pullRequests,omitempty"`
}

// PullRequestPolicy configures repository-level evaluation policy for pull requests.
type PullRequestPolicy struct {
	// MatchedEvals configures optional policy for evals matched to a pull request
	// (via changed-file paths, spec files, or PR mentions).
	// +optional
	MatchedEvals *PullRequestEvalPolicy `json:"matchedEvals,omitempty"`
}

// PullRequestEvalPolicy configures sampling policy for a subset of evals on pull requests.
type PullRequestEvalPolicy struct {
	// MinSamples is an optional minimum number of samples required for each matching eval
	// on pull requests, applied as a floor underneath statistical confidence stopping.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=64
	// +optional
	MinSamples *int `json:"minSamples,omitempty"`
}

// MatchedEvalMinSamples returns the configured minimum sample floor for PR-matched evals,
// or 0 when unset.
func (c *RepositoryConfig) MatchedEvalMinSamples() int {
	if c == nil || c.PullRequests == nil || c.PullRequests.MatchedEvals == nil || c.PullRequests.MatchedEvals.MinSamples == nil {
		return 0
	}
	return *c.PullRequests.MatchedEvals.MinSamples
}

// Manifest is the parsed output of .evals/list.
type Manifest struct {
	// Images lists the images declared by the repository.
	// +optional
	Images []ManifestImage `json:"images,omitempty"`

	// Prebuilds lists optional named prebuild scripts declared by the repository.
	// +optional
	Prebuilds map[string]ManifestPrebuild `json:"prebuilds,omitempty"`

	// Evals lists all discovered evals.
	Evals []ManifestEval `json:"evals"`

	// EvalSets lists optional groups of evals sharing a sandbox environment
	// and optional setup/reset commands.
	// +optional
	EvalSets []ManifestEvalSet `json:"evalSets,omitempty"`

	// Config holds optional repository-level evaluation policy discovered from .evals/config.yaml.
	// +optional
	Config *RepositoryConfig `json:"config,omitempty"`
}
