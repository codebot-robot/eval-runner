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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// RunPhase represents the lifecycle phase of a Run.
// +kubebuilder:validation:Enum=Pending;Discovering;Discovered;Running;Completed;Failed
type RunPhase string

const (
	// RunPhasePending means the Run has been created and is awaiting discovery.
	RunPhasePending RunPhase = "Pending"

	// RunPhaseDiscovering means discovery is actively running in an isolated sandbox.
	RunPhaseDiscovering RunPhase = "Discovering"

	// RunPhaseDiscovered means discovery completed successfully and the manifest is populated.
	RunPhaseDiscovered RunPhase = "Discovered"

	// RunPhaseRunning means sample tasks are actively executing in sandboxes.
	RunPhaseRunning RunPhase = "Running"

	// RunPhaseCompleted means all sample tasks have finished executing.
	RunPhaseCompleted RunPhase = "Completed"

	// RunPhaseFailed means discovery or execution encountered an error.
	RunPhaseFailed RunPhase = "Failed"
)

// TaskPhase defines the lifecycle phase of an individual eval task.
// +kubebuilder:validation:Enum=Pending;Running;Completed;Failed;Skipped
type TaskPhase string

const (
	// TaskPhasePending means the task is waiting to run in a sandbox.
	TaskPhasePending TaskPhase = "Pending"

	// TaskPhaseRunning means the task is currently executing in a sandbox.
	TaskPhaseRunning TaskPhase = "Running"

	// TaskPhaseCompleted means the task completed execution and scores were recorded.
	TaskPhaseCompleted TaskPhase = "Completed"

	// TaskPhaseFailed means the task encountered an error or failed to run.
	TaskPhaseFailed TaskPhase = "Failed"

	// TaskPhaseSkipped means the task was skipped and not executed.
	TaskPhaseSkipped TaskPhase = "Skipped"
)

// PrebuildPhase defines the lifecycle phase of a manifest prebuild.
// +kubebuilder:validation:Enum=Pending;Running;Completed;Failed
type PrebuildPhase string

const (
	// PrebuildPhasePending means the prebuild is waiting to start.
	PrebuildPhasePending PrebuildPhase = "Pending"

	// PrebuildPhaseRunning means the prebuild is currently executing in a sandbox.
	PrebuildPhaseRunning PrebuildPhase = "Running"

	// PrebuildPhaseCompleted means the prebuild completed (or hit cache) and dependent tasks may start.
	PrebuildPhaseCompleted PrebuildPhase = "Completed"

	// PrebuildPhaseFailed means the prebuild encountered an error and dependent tasks will be failed.
	PrebuildPhaseFailed PrebuildPhase = "Failed"
)

// PrebuildStatus records the execution status of a named manifest prebuild for a Run.
type PrebuildStatus struct {
	// Name is the prebuild name from Manifest.Prebuilds.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Phase is the current execution phase of this prebuild.
	// +optional
	Phase PrebuildPhase `json:"phase,omitempty"`

	// StartedAt is the time when the prebuild transitioned to Running.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// FinishedAt is the time when the prebuild reached a terminal phase (Completed or Failed).
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`

	// Message is human-readable detail on prebuild status or failure.
	// +optional
	Message string `json:"message,omitempty"`

	// ExecutionID identifies the in-flight async process running inside the prebuild sandbox.
	// Cleared when the prebuild reaches a terminal phase.
	// +optional
	ExecutionID string `json:"executionID,omitempty"`

	// ServicePortalBoundPodUID records the UID of the prebuild pod that has already
	// had its service portal egress policy bound.
	// +optional
	ServicePortalBoundPodUID string `json:"servicePortalBoundPodUID,omitempty"`
}

// TaskSetSandboxState defines the lifecycle state of a warm sandbox in a taskSet pool.
// +kubebuilder:validation:Enum=Booting;SettingUp;Idle;Busy;Resetting;Unhealthy;Deleting
type TaskSetSandboxState string

const (
	// TaskSetSandboxStateBooting means the warm sandbox has been created and is waiting for its pod to become ready.
	TaskSetSandboxStateBooting TaskSetSandboxState = "Booting"

	// TaskSetSandboxStateSettingUp means the taskSet setupCommand is running inside the warm sandbox.
	TaskSetSandboxStateSettingUp TaskSetSandboxState = "SettingUp"

	// TaskSetSandboxStateIdle means the warm sandbox is ready to accept the next pending task in the taskSet.
	TaskSetSandboxStateIdle TaskSetSandboxState = "Idle"

	// TaskSetSandboxStateBusy means the warm sandbox is actively executing a task.
	TaskSetSandboxStateBusy TaskSetSandboxState = "Busy"

	// TaskSetSandboxStateResetting means the taskSet resetCommand is running between tasks in the warm sandbox.
	TaskSetSandboxStateResetting TaskSetSandboxState = "Resetting"

	// TaskSetSandboxStateUnhealthy means the warm sandbox encountered a fatal error and is awaiting teardown.
	TaskSetSandboxStateUnhealthy TaskSetSandboxState = "Unhealthy"

	// TaskSetSandboxStateDeleting means the warm sandbox is being torn down.
	TaskSetSandboxStateDeleting TaskSetSandboxState = "Deleting"
)

// TaskSetSandboxStatus records the persisted state of a single warm sandbox in a taskSet pool.
type TaskSetSandboxStatus struct {
	// SandboxID is the per-pool identifier for this warm sandbox (e.g. "1", "2").
	// +kubebuilder:validation:Required
	SandboxID string `json:"sandboxID"`

	// SandboxName is the Kubernetes Sandbox resource name for this warm sandbox.
	// +kubebuilder:validation:Required
	SandboxName string `json:"sandboxName"`

	// State is the current lifecycle state of this warm sandbox.
	// +kubebuilder:validation:Required
	State TaskSetSandboxState `json:"state"`

	// CreatedAt is the timestamp when this warm sandbox was created.
	// +optional
	CreatedAt *metav1.Time `json:"createdAt,omitempty"`

	// CurrentTaskID is the ID of the task currently executing in this sandbox when State is Busy.
	// +optional
	CurrentTaskID string `json:"currentTaskID,omitempty"`

	// ExecutionID is the identifier of the in-flight async command (setup, task, or reset) running in this sandbox.
	// +optional
	ExecutionID string `json:"executionID,omitempty"`

	// StepStartedAt is the timestamp when the current setup, task, or reset step began.
	// +optional
	StepStartedAt *metav1.Time `json:"stepStartedAt,omitempty"`

	// ResetCount is the number of reset commands initiated on this warm sandbox.
	// +optional
	ResetCount int32 `json:"resetCount,omitempty"`

	// LastErrorMessage is the most recent error encountered by this warm sandbox.
	// +optional
	LastErrorMessage string `json:"lastErrorMessage,omitempty"`

	// ServicePortalBoundPodUID records the UID of the warm sandbox pod that has already
	// had its service portal egress policy bound.
	// +optional
	ServicePortalBoundPodUID string `json:"servicePortalBoundPodUID,omitempty"`

	// GCPProject records the leased or ephemeral GCP project ID currently assigned to this warm sandbox.
	// +optional
	GCPProject string `json:"gcpProject,omitempty"`

	// GKECluster records the leased GKE cluster resource name
	// (projects/<project>/locations/<location>/clusters/<cluster>) currently assigned to this warm sandbox.
	// +optional
	GKECluster string `json:"gkeCluster,omitempty"`

	// GKEClusterEndpoint records the resolved HTTPS DNS endpoint URL for the leased GKE cluster
	// assigned to this warm sandbox.
	// +optional
	GKEClusterEndpoint string `json:"gkeClusterEndpoint,omitempty"`
}

// TaskSetStepTiming summarizes cumulative durations and outcome counts for a
// warm sandbox lifecycle step (boot+setup, reset, or teardown) over a Run.
type TaskSetStepTiming struct {
	// CompletedCount is the number of succeeded executions of this lifecycle step.
	// +optional
	CompletedCount int32 `json:"completedCount,omitempty"`

	// FailedCount is the number of failed executions of this lifecycle step.
	// +optional
	FailedCount int32 `json:"failedCount,omitempty"`

	// TotalDurationMilliseconds is the cumulative wall-clock duration in milliseconds across all recorded executions of this step.
	// +optional
	TotalDurationMilliseconds int64 `json:"totalDurationMilliseconds,omitempty"`

	// MinDurationMilliseconds is the minimum observed wall-clock duration in milliseconds across recorded executions of this step.
	// +optional
	MinDurationMilliseconds int64 `json:"minDurationMilliseconds,omitempty"`

	// MaxDurationMilliseconds is the maximum observed wall-clock duration in milliseconds across recorded executions of this step.
	// +optional
	MaxDurationMilliseconds int64 `json:"maxDurationMilliseconds,omitempty"`
}

// TaskSetTimingSummary persists compact warm sandbox lifecycle timing telemetry
// for a TaskSet pool over the lifetime of a Run.
type TaskSetTimingSummary struct {
	// Setup summarizes warm sandbox boot + setupCommand durations and counts (including failures).
	// +optional
	Setup *TaskSetStepTiming `json:"setup,omitempty"`

	// Reset summarizes per-task resetCommand durations and counts (including failures).
	// +optional
	Reset *TaskSetStepTiming `json:"reset,omitempty"`

	// Teardown summarizes warm sandbox teardown durations and counts.
	// +optional
	Teardown *TaskSetStepTiming `json:"teardown,omitempty"`
}

// TaskSetPoolStatus records the persisted warm sandbox pool state for a single manifest taskSet.
type TaskSetPoolStatus struct {
	// Name is the taskSet name from Manifest.TaskSets.
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// NextSandboxSequence is the monotonically increasing sequence number used to assign SandboxID values.
	// +optional
	NextSandboxSequence int32 `json:"nextSandboxSequence,omitempty"`

	// ConsecutiveSetupFailures is the number of consecutive warm sandbox boot/setup failures for this taskSet.
	// +optional
	ConsecutiveSetupFailures int32 `json:"consecutiveSetupFailures,omitempty"`

	// LastSetupFailureMessage is the error message from the most recent setup failure.
	// +optional
	LastSetupFailureMessage string `json:"lastSetupFailureMessage,omitempty"`

	// Timing summarizes warm sandbox boot+setup, reset, and teardown durations and counts over the lifetime of this Run.
	// Retained after all warm sandboxes are torn down.
	// +optional
	Timing *TaskSetTimingSummary `json:"timing,omitempty"`

	// Sandboxes lists the currently tracked warm sandboxes in this pool.
	// +optional
	Sandboxes []TaskSetSandboxStatus `json:"sandboxes,omitempty"`
}

// CostSource represents the provenance of model prices used to compute costUSD.
// +kubebuilder:validation:Enum=configmap;default
type CostSource string

const (
	// CostSourceConfigMap indicates evaluation cost was computed from ConfigMap model prices.
	CostSourceConfigMap CostSource = "configmap"

	// CostSourceDefault indicates evaluation cost was computed from built-in default model prices.
	CostSourceDefault CostSource = "default"
)

// ConfidenceInterval represents a statistical confidence interval for a metric.
type ConfidenceInterval struct {
	// Lower is the lower confidence bound.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Lower float64 `json:"lower"`

	// Upper is the upper confidence bound.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Upper float64 `json:"upper"`

	// Confidence is the confidence level (e.g. 0.95 for 95% confidence).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	Confidence float64 `json:"confidence"`

	// Method is the estimation method used (e.g. "wilson", "t").
	Method string `json:"method"`
}

// TaskStatus records the execution status and scores for a single eval task.
type TaskStatus struct {
	// ID is the unique identifier of the task (e.g. docs/readme_comprehension).
	// +kubebuilder:validation:Required
	ID string `json:"id"`

	// Phase is the current execution phase of this task.
	// +optional
	Phase TaskPhase `json:"phase,omitempty"`

	// StartedAt is the time when the task transitioned to Running.
	// +optional
	StartedAt *metav1.Time `json:"startedAt,omitempty"`

	// FinishedAt is the time when the task reached a terminal phase (Completed, Failed).
	// +optional
	FinishedAt *metav1.Time `json:"finishedAt,omitempty"`

	// Samples is the number of samples scored.
	// +optional
	Samples int `json:"samples"`

	// Successes is the number of samples with score == 1 (for binary scorers).
	// +optional
	Successes int `json:"successes"`

	// MeanScore is the mean of per-sample scores in [0, 1].
	// +optional
	MeanScore *float64 `json:"meanScore,omitempty"`

	// SuccessRate is the point estimate of the success rate in [0, 1].
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	// +optional
	SuccessRate *float64 `json:"successRate,omitempty"`

	// SuccessRateCI is the confidence interval for the success rate.
	// +optional
	SuccessRateCI *ConfidenceInterval `json:"successRateCI,omitempty"`

	// SuccessRateSD is the sample standard deviation of scores (for non-binary scorers).
	// +optional
	SuccessRateSD *float64 `json:"successRateSD,omitempty"`

	// Message contains failure detail or bounded error information.
	// +optional
	Message string `json:"message,omitempty"`

	// ErrorSamples is the number of samples in this task that encountered an LLM or infrastructure error.
	// +optional
	ErrorSamples int `json:"errorSamples,omitempty"`

	// ErrorSummary is a bounded, single-line representative error message from errored samples in this task.
	// +optional
	ErrorSummary string `json:"errorSummary,omitempty"`

	// LogPath is the path or URI where the Inspect log was stored by the artifact sink.
	// +optional
	LogPath string `json:"logPath,omitempty"`

	// LogHash is the sha256 checksum (in sha256:<hex> format) of the stored task artifact's content as produced.
	// +optional
	LogHash string `json:"logHash,omitempty"`

	// SampleRange is the sample window evaluated for this task.
	// +optional
	SampleRange *SampleRange `json:"sampleRange,omitempty"`

	// Tokens is the token usage breakdown consumed for this task, when present in Inspect logs.
	// +optional
	Tokens *TaskTokens `json:"tokens,omitempty"`

	// Latency records sample latency percentiles (p50 and p95 in seconds) aggregated across evaluated samples.
	// +optional
	Latency *TaskLatency `json:"latency,omitempty"`

	// CostUSD is the estimated task evaluation cost in USD from model prices.
	// +optional
	CostUSD *float64 `json:"costUSD,omitempty"`

	// CostSource is the provenance of model prices used to compute costUSD (configmap or default).
	// +optional
	CostSource CostSource `json:"costSource,omitempty"`

	// PossibleSamples is the total dataset size (possible samples) when known from the Inspect log.
	// +optional
	PossibleSamples int `json:"possibleSamples,omitempty"`

	// SamplesDone is the number of samples completed so far while the task is running.
	// +optional
	SamplesDone int `json:"samplesDone,omitempty"`

	// SamplesPlanned is the expected total number of samples to be evaluated for this task.
	// +optional
	SamplesPlanned int `json:"samplesPlanned,omitempty"`

	// LastProgressAt is the timestamp when samplesDone was last updated.
	// +optional
	LastProgressAt *metav1.Time `json:"lastProgressAt,omitempty"`

	// Cohort is the cohort identifier of the task (defaults to "default").
	// +kubebuilder:validation:MaxLength=64
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// TaskSet is the optional name of the ManifestTaskSet this task belongs to.
	// Omitted for standalone tasks.
	// +optional
	TaskSet string `json:"taskSet,omitempty"`

	// TimeoutSeconds records the effective execution timeout applied to the task command in seconds.
	// +optional
	TimeoutSeconds int `json:"timeoutSeconds,omitempty"`

	// Resources records the compute resource limits applied to the task sandbox container.
	// Only set for sandbox tasks.
	// +optional
	Resources *TaskResources `json:"resources,omitempty"`

	// Restarts records the number of times the task was restarted after being interrupted.
	// +optional
	Restarts int `json:"restarts,omitempty"`

	// FailureAttempts records the number of attempts that failed due to infrastructure issues.
	// Controller restarts do not count toward this limit.
	// +optional
	FailureAttempts int `json:"failureAttempts,omitempty"`

	// RestartReason records the reason why the last task restart occurred.
	// +optional
	RestartReason string `json:"restartReason,omitempty"`

	// ExecutionID is the identifier of an in-flight asynchronous command running in the task sandbox.
	// +optional
	ExecutionID string `json:"executionID,omitempty"`

	// SessionName is the name of the Session resource running the controller-hosted agent loop for this task.
	// +optional
	SessionName string `json:"sessionName,omitempty"`

	// ServicePortalBoundPodUID records the UID of the task pod that has already
	// had its service portal egress policy bound.
	// +optional
	ServicePortalBoundPodUID string `json:"servicePortalBoundPodUID,omitempty"`

	// GCPProject records the leased GCP project ID currently assigned to this task while running.
	// +optional
	GCPProject string `json:"gcpProject,omitempty"`

	// GKECluster records the leased GKE cluster resource name
	// (projects/<project>/locations/<location>/clusters/<cluster>) currently assigned to this task while running.
	// +optional
	GKECluster string `json:"gkeCluster,omitempty"`

	// GKEClusterEndpoint records the resolved HTTPS DNS endpoint URL for the leased GKE cluster
	// assigned to this task while running.
	// +optional
	GKEClusterEndpoint string `json:"gkeClusterEndpoint,omitempty"`

	// Artifacts records extra diagnostic logs and artifacts captured from /workspace/out/logs/ for this task.
	// +optional
	Artifacts []TaskArtifact `json:"artifacts,omitempty"`
}

// TaskArtifact records an extra diagnostic log or artifact captured for a task.
type TaskArtifact struct {
	// Name is the safe relative filename captured from /workspace/out/logs/ (for example, litellm.log).
	Name string `json:"name"`

	// Path is the artifact store URI or path returned when storing this file.
	Path string `json:"path"`

	// SizeBytes is the size of the stored file in bytes.
	// +optional
	SizeBytes int64 `json:"sizeBytes,omitempty"`
}

// TaskResources describes compute resource requirements and limits for a task container.
type TaskResources struct {
	// Limits describes the maximum amount of compute resources allowed.
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

// TaskLatency records latency percentiles (in seconds) aggregated across evaluated samples.
type TaskLatency struct {
	// P50 is the 50th percentile sample latency in seconds.
	// +optional
	P50 float64 `json:"p50,omitempty"`

	// P95 is the 95th percentile sample latency in seconds.
	// +optional
	P95 float64 `json:"p95,omitempty"`
}

// TaskTokens records token usage breakdown for an evaluation task.
type TaskTokens struct {
	// Input is the number of input/prompt tokens consumed.
	// +optional
	Input int `json:"input,omitempty"`

	// Output is the number of output/completion tokens consumed.
	// +optional
	Output int `json:"output,omitempty"`

	// Total is the total number of tokens consumed (input + output).
	// +optional
	Total int `json:"total,omitempty"`

	// Reasoning is the number of reasoning/thinking tokens consumed.
	// +optional
	Reasoning int `json:"reasoning,omitempty"`

	// CacheRead is the number of cached input tokens read.
	// +optional
	CacheRead int `json:"cacheRead,omitempty"`

	// CacheWrite is the number of tokens written to the cache.
	// +optional
	CacheWrite int `json:"cacheWrite,omitempty"`
}

// SampleRange specifies a 1-based, inclusive window of samples to evaluate.
// +kubebuilder:validation:XValidation:rule="self.end >= self.start",message="end must be greater than or equal to start"
type SampleRange struct {
	// Start is the 1-based inclusive start index in the dataset.
	// +kubebuilder:validation:Minimum=1
	Start int `json:"start"`

	// End is the 1-based inclusive end index in the dataset.
	// +kubebuilder:validation:Minimum=1
	End int `json:"end"`
}

// ConditionTypeDiscovered is the condition type reporting whether discovery succeeded.
const ConditionTypeDiscovered = "Discovered"

// FinalizerDiscoverySandbox is the finalizer placed on Runs to ensure discovery and task sandboxes are deleted.
const FinalizerDiscoverySandbox = "evalrunner.gke-labs.dev/discovery-sandbox"

// RepoSpec specifies the git repository and commit to evaluate.
type RepoSpec struct {
	// URL is the git clone URL for the repository under test.
	// +kubebuilder:validation:Required
	URL string `json:"url"`

	// Commit is the exact git commit SHA to checkout.
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Pattern=`^[0-9a-fA-F]{7,64}$`
	Commit string `json:"commit"`
}

// RunSpec defines the desired state of Run.
// +kubebuilder:validation:XValidation:rule="!(has(self.limit) && has(self.sampleRange))",message="limit and sampleRange are mutually exclusive"
type RunSpec struct {
	// Repo specifies the repository and commit to run.
	// +kubebuilder:validation:Required
	Repo RepoSpec `json:"repo"`

	// Model is the Inspect model identifier (e.g. mockllm/model, google/gemini-3.5-flash-lite).
	// If empty, the Run stops after discovery.
	// +optional
	Model string `json:"model,omitempty"`

	// Tasks is an optional allow-list of task IDs to run.
	// If empty, all tasks with empty resources are eligible.
	// +optional
	Tasks []string `json:"tasks,omitempty"`

	// Limit is an optional per-task cap on samples (passed to Inspect as --limit).
	// Mutually exclusive with SampleRange.
	// +kubebuilder:validation:Minimum=1
	// +optional
	Limit *int `json:"limit,omitempty"`

	// SampleRange is an optional 1-based inclusive window of samples to evaluate (e.g. {start: 1, end: 5}).
	// Passed to Inspect as --limit START-END. Mutually exclusive with Limit.
	// +optional
	SampleRange *SampleRange `json:"sampleRange,omitempty"`

	// Cohort is an optional cohort identifier grouping runs across suite expansions or configurations.
	// +optional
	Cohort string `json:"cohort,omitempty"`
}

// ManifestResource describes a resource needed by an eval task.
type ManifestResource struct {
	// Type is the resource type (e.g., docker, kind-cluster, kubernetes-namespace, sandbox, gcp-project, gke-cluster).
	Type string `json:"type"`

	// Limits specifies the maximum resource limits for the task sandbox container or kind-cluster DinD sidecar.
	// Only valid when Type is "sandbox" or "kind-cluster". Supported keys are "cpu" and "memory".
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

const (
	// ResourceTypeSandbox indicates the task runs in its own sandbox from image, harness inside, no cluster credentials.
	ResourceTypeSandbox = "sandbox"

	// ResourceTypeGCPProject indicates the task requires a leased GCP project from the controller pool.
	ResourceTypeGCPProject = "gcp-project"

	// ResourceTypeGKECluster indicates the task requires a leased GKE cluster from the controller pool.
	ResourceTypeGKECluster = "gke-cluster"

	// ResourceTypeKindCluster indicates the task requires a Docker-in-Docker sidecar on a kind node for ephemeral kind clusters.
	ResourceTypeKindCluster = "kind-cluster"
)

// ManifestImage describes a container image needed by eval tasks.
type ManifestImage struct {
	// Name is the image name / tag.
	Name string `json:"name"`

	// Context is the build context directory path within the repository.
	Context string `json:"context"`
}

// ManifestTask describes a single eval task discovered from .evals/list.
type ManifestTask struct {
	// ID is the unique stable identifier for the task (e.g. triage/runbook_lookup).
	// +kubebuilder:validation:Required
	ID string `json:"id"`

	// Workdir is the directory to run the task from.
	// +optional
	Workdir string `json:"workdir,omitempty"`

	// Spec is the framework-specific task reference (e.g. file.py@task_fn).
	// +kubebuilder:validation:Required
	Spec string `json:"spec"`

	// Image is the container image the task runs in. If empty, uses the shared sample-runner image.
	// +optional
	Image string `json:"image,omitempty"`

	// Command is the argv run inside the sandbox. If empty, uses the default invocation.
	// +optional
	Command []string `json:"command,omitempty"`

	// Resources specifies the declarative resource requirements for the task.
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`

	// Images specifies which images built from the manifest this task requires.
	// +optional
	Images []string `json:"images,omitempty"`

	// Paths specifies repository-relative path globs this task is sensitive to.
	// When evaluating pull requests, changed files are matched against these globs.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Cohort is an optional cohort identifier grouping tasks (e.g. default, customer-reported).
	// +kubebuilder:validation:MaxLength=64
	// +kubebuilder:validation:Pattern=`^[a-zA-Z0-9]([-_a-zA-Z0-9.]*[a-zA-Z0-9])?$`
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// TimeoutSeconds is the maximum duration in seconds the task command may run in the sandbox.
	// When unset, the controller's default execution step timeout is used.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty"`

	// Agent configures an optional agent evaluation on a sandbox task.
	// Semantics: prepareCommand runs first; the file at instructionPath inside the sandbox
	// is the instruction given to an agent that runs outside the sandbox and drives it with
	// shell commands for at most agent.timeoutSeconds; then command runs as today and produces
	// /out/results.json.
	// +optional
	Agent *ManifestTaskAgent `json:"agent,omitempty"`

	// Prebuild is the optional name of a prebuild declared in Manifest.Prebuilds
	// that prepares shared artifacts before this task runs.
	// +optional
	Prebuild string `json:"prebuild,omitempty"`

	// TaskSet is the optional name of the ManifestTaskSet this task belongs to.
	// Populated automatically during normalization for tasks nested under a taskSet.
	// +optional
	TaskSet string `json:"taskSet,omitempty"`
}

// ManifestTaskSet groups tasks that share a common sandbox environment and optional
// one-time setupCommand / per-task resetCommand.
type ManifestTaskSet struct {
	// Name is the unique identifier for this task set (DNS-1123 label).
	// +kubebuilder:validation:Required
	Name string `json:"name"`

	// Image is the default container image for tasks in this set.
	// +optional
	Image string `json:"image,omitempty"`

	// Workdir is the default working directory for tasks in this set.
	// +optional
	Workdir string `json:"workdir,omitempty"`

	// Resources specifies the default declarative resource requirements for the task set's sandbox.
	// +optional
	Resources []ManifestResource `json:"resources,omitempty"`

	// Images specifies default manifest images required by tasks in this set.
	// +optional
	Images []string `json:"images,omitempty"`

	// Paths specifies default repository-relative path globs for tasks in this set.
	// +optional
	Paths []string `json:"paths,omitempty"`

	// Cohort is the default cohort identifier for tasks in this set.
	// +optional
	Cohort string `json:"cohort,omitempty"`

	// Prebuild is the default prebuild name (key in Manifest.Prebuilds) for tasks in this set.
	// +optional
	Prebuild string `json:"prebuild,omitempty"`

	// SetupCommand is the optional command argv run once per sandbox before executing tasks in this set.
	// +optional
	SetupCommand []string `json:"setupCommand,omitempty"`

	// SetupTimeoutSeconds is the optional maximum duration in seconds SetupCommand may run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	SetupTimeoutSeconds *int `json:"setupTimeoutSeconds,omitempty"`

	// ResetCommand is the optional command argv run between tasks in a reused sandbox to clean or verify state.
	// +optional
	ResetCommand []string `json:"resetCommand,omitempty"`

	// ResetTimeoutSeconds is the optional maximum duration in seconds ResetCommand may run.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	ResetTimeoutSeconds *int `json:"resetTimeoutSeconds,omitempty"`

	// MaxSandboxes is the optional maximum number of concurrent warm sandboxes
	// for this task set (capped by the cluster's maxParallelTasks and, for
	// kind-cluster task sets, maxParallelKindSandboxes).
	// +kubebuilder:validation:Minimum=1
	// +optional
	MaxSandboxes *int `json:"maxSandboxes,omitempty"`

	// Tasks lists the eval tasks belonging to this task set.
	// Cleared after normalization flattens them into Manifest.Tasks.
	// +optional
	Tasks []ManifestTask `json:"tasks,omitempty"`
}

// ManifestPrebuild describes an optional named prebuild script declared in .evals/list
// that can be run once per (repo, commit, prebuildName) and cached across tasks.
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

// ManifestTaskAgent configures an agent evaluation on a sandbox task.
type ManifestTaskAgent struct {
	// PrepareCommand is the optional argv run inside the sandbox before the agent starts.
	// When present, argv must be non-empty.
	// +optional
	PrepareCommand []string `json:"prepareCommand,omitempty"`

	// InstructionPath is the required absolute path inside the sandbox to the instruction file for the agent.
	// +kubebuilder:validation:Required
	InstructionPath string `json:"instructionPath"`

	// TimeoutSeconds is the maximum duration in seconds the agent may drive the sandbox.
	// The default is unspecified until execution lands.
	// +kubebuilder:validation:Minimum=1
	// +kubebuilder:validation:Maximum=7200
	// +optional
	TimeoutSeconds *int `json:"timeoutSeconds,omitempty"`
}

const (
	// DefaultCohort is the fallback cohort assigned to tasks that do not declare one.
	DefaultCohort = "default"

	// MinTaskTimeoutSeconds is the minimum allowed timeout in seconds for a task command.
	MinTaskTimeoutSeconds = 1

	// MaxTaskTimeoutSeconds is the maximum allowed timeout in seconds for a task command (2 hours).
	MaxTaskTimeoutSeconds = 7200

	// DefaultTaskCPULimit is the fallback CPU limit applied to a sandbox task container when unset.
	DefaultTaskCPULimit = "500m"

	// DefaultTaskMemoryLimit is the fallback memory limit applied to a sandbox task container when unset.
	DefaultTaskMemoryLimit = "512Mi"

	// MaxTaskCPULimit is the maximum allowed CPU limit for a sandbox task (16 cores).
	MaxTaskCPULimit = "16"

	// MaxTaskMemoryLimit is the maximum allowed memory limit for a sandbox task (64Gi).
	MaxTaskMemoryLimit = "64Gi"
)

// Manifest is the parsed output of .evals/list.
type Manifest struct {
	// Images lists the images declared by the repository.
	// +optional
	Images []ManifestImage `json:"images,omitempty"`

	// Prebuilds lists optional named prebuild scripts declared by the repository.
	// +optional
	Prebuilds map[string]ManifestPrebuild `json:"prebuilds,omitempty"`

	// Tasks lists all discovered eval tasks.
	Tasks []ManifestTask `json:"tasks"`

	// TaskSets lists optional groups of eval tasks sharing a sandbox environment
	// and optional setup/reset commands.
	// +optional
	TaskSets []ManifestTaskSet `json:"taskSets,omitempty"`
}

// RunDiscoveryStatus records pointers, counts, and checksum from eval discovery.
type RunDiscoveryStatus struct {
	// ManifestPath is the URI or path where the discovered manifest is stored in the artifact store.
	// +optional
	ManifestPath string `json:"manifestPath,omitempty"`

	// ManifestHash is the sha256 checksum (in sha256:<hex> format) of the stored manifest.
	// +optional
	ManifestHash string `json:"manifestHash,omitempty"`

	// TaskCount is the total number of tasks in the discovered manifest.
	// +optional
	TaskCount int `json:"taskCount,omitempty"`

	// EligibleTaskCount is the number of tasks in the manifest eligible for evaluation.
	// +optional
	EligibleTaskCount int `json:"eligibleTaskCount,omitempty"`

	// TaskIDs is a list of discovered task IDs, capped at 50 to bound status size.
	// +optional
	TaskIDs []string `json:"taskIDs,omitempty"`
}

// ScoreRange represents the minimum and maximum values of a score or rate.
type ScoreRange struct {
	// Min is the minimum value in the range.
	Min float64 `json:"min"`

	// Max is the maximum value in the range.
	Max float64 `json:"max"`
}

// RunSummary provides aggregate statistics across tasks in a Run.
type RunSummary struct {
	// Tasks is a compact string representing completed vs total tasks (e.g. "2/2").
	// +optional
	Tasks string `json:"tasks,omitempty"`

	// TasksCompleted is the number of tasks that completed successfully.
	TasksCompleted int `json:"tasksCompleted"`

	// TasksFailed is the number of tasks that failed.
	TasksFailed int `json:"tasksFailed"`

	// TasksTotal is the total number of tasks.
	TasksTotal int `json:"tasksTotal"`

	// TotalSamples is the total number of samples evaluated across all tasks.
	TotalSamples int `json:"totalSamples"`

	// MeanSuccessRate is the simple mean of task success rates across completed tasks.
	// +optional
	MeanSuccessRate *float64 `json:"meanSuccessRate,omitempty"`

	// SuccessRateRange is the min and max of task success rates across completed tasks.
	// +optional
	SuccessRateRange *ScoreRange `json:"successRateRange,omitempty"`

	// Rates is a compact string of per-task rates and confidence intervals for wide printer column display.
	// +optional
	Rates string `json:"rates,omitempty"`
}

// RunStatus defines the observed state of Run.
type RunStatus struct {
	// Phase is the current lifecycle phase of the Run.
	// +optional
	Phase RunPhase `json:"phase,omitempty"`

	// Message is human-readable detail on failure or current status.
	// +optional
	Message string `json:"message,omitempty"`

	// Conditions represent the latest observations of the Run's state.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// Discovery records pointers, hash, and counts for the discovered manifest.
	// +optional
	Discovery *RunDiscoveryStatus `json:"discovery,omitempty"`

	// DiscoveryDeadline is the deadline by which discovery must complete.
	// +optional
	DiscoveryDeadline *metav1.Time `json:"discoveryDeadline,omitempty"`

	// ExecutionDeadline is the deadline by which sample execution must complete.
	// +optional
	ExecutionDeadline *metav1.Time `json:"executionDeadline,omitempty"`

	// Prebuilds records the execution status of named manifest prebuilds required by this Run.
	// +optional
	Prebuilds []PrebuildStatus `json:"prebuilds,omitempty"`

	// TaskSetPools records the warm sandbox pool state for manifest taskSets in this Run.
	// +optional
	TaskSetPools []TaskSetPoolStatus `json:"taskSetPools,omitempty"`

	// Tasks records the status and results for each executed eval task.
	// +optional
	Tasks []TaskStatus `json:"tasks,omitempty"`

	// Artifacts is the base URI or prefix where artifacts for this Run are stored (e.g. gs://bucket/runs/<commit>/).
	// +optional
	Artifacts string `json:"artifacts,omitempty"`

	// Summary provides aggregate statistics across tasks in the Run.
	// +optional
	Summary *RunSummary `json:"summary,omitempty"`

	// CostUSD is the estimated total evaluation cost in USD for this Run.
	// +optional
	CostUSD *float64 `json:"costUSD,omitempty"`

	// GitHubCheckRun records the status of the GitHub check run posted for this Run.
	// +optional
	GitHubCheckRun *RunGitHubCheckRunStatus `json:"githubCheckRun,omitempty"`
}

// RunGitHubCheckRunStatus records the status of the GitHub check run posted for a branch-head Run.
type RunGitHubCheckRunStatus struct {
	// ID is the ID of the posted GitHub check run.
	// +optional
	ID int64 `json:"id,omitempty"`

	// LastPostedHash is the hash of the check run state when last posted.
	// +optional
	LastPostedHash string `json:"lastPostedHash,omitempty"`

	// PermanentError indicates that check-run reporting encountered a non-retryable GitHub error
	// (such as 403 or 404) and will not be retried for this Run.
	// +optional
	PermanentError bool `json:"permanentError,omitempty"`

	// Message is human-readable detail on check-run status or failure.
	// +optional
	Message string `json:"message,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced,shortName=run
// +kubebuilder:printcolumn:name="Phase",type="string",JSONPath=".status.phase"
// +kubebuilder:printcolumn:name="Tasks",type="string",JSONPath=".status.summary.tasks"
// +kubebuilder:printcolumn:name="Samples",type="integer",JSONPath=".status.summary.totalSamples"
// +kubebuilder:printcolumn:name="Rates",type="string",priority=1,JSONPath=".status.summary.rates"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"

// Run is the Schema for the runs API.
type Run struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RunSpec   `json:"spec,omitempty"`
	Status RunStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// RunList contains a list of Run.
type RunList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []Run `json:"items"`
}

func init() {
	SchemeBuilder.Register(&Run{}, &RunList{})
}
