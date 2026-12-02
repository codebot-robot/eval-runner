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
	"encoding/json"
	"fmt"
	"maps"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/affinity"
	"github.com/gke-labs/eval-runner/pkg/replay"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
)

var (
	validCohortRegex = regexp.MustCompile(`^[a-zA-Z0-9]([-_a-zA-Z0-9.]*[a-zA-Z0-9])?$`)

	maxTaskResourceLimits = map[corev1.ResourceName]struct {
		capQuantity resource.Quantity
		capString   string
	}{
		corev1.ResourceCPU:    {capQuantity: resource.MustParse(v1alpha1.MaxTaskCPULimit), capString: v1alpha1.MaxTaskCPULimit},
		corev1.ResourceMemory: {capQuantity: resource.MustParse(v1alpha1.MaxTaskMemoryLimit), capString: v1alpha1.MaxTaskMemoryLimit},
	}
)

const (
	// MaxManifestBytes is the maximum allowed size of a manifest JSON file (1 MiB).
	MaxManifestBytes int64 = 1 * 1024 * 1024

	// DiscoveryManifestWorkspaceDir is the directory in the sandbox pod where discovery writes the manifest.
	DiscoveryManifestWorkspaceDir = "/workspace/out"

	// DiscoveryManifestFilename is the filename of the discovered manifest JSON.
	DiscoveryManifestFilename = "manifest.json"

	// DiscoveryManifestWritePath is the absolute path inside the sandbox where discovery writes manifest.json.
	// The discovery step executes: mkdir -p /workspace/out && ./.evals/list > /workspace/out/manifest.json
	DiscoveryManifestWritePath = "/workspace/out/manifest.json"

	// DiscoveryManifestReadPath is the relative path from sandboxd's root-dir (/workspace) used by REST ReadFile.
	// Since sandboxd runs with --root-dir=/workspace, requesting /out/manifest.json resolves to /workspace/out/manifest.json.
	DiscoveryManifestReadPath = "/out/manifest.json"

	// DiscoveryCommand is the shell command used to discover tasks and write the manifest file.
	DiscoveryCommand = "mkdir -p /workspace/out && ./.evals/list > /workspace/out/manifest.json"
)

// ParseManifest unmarshals raw JSON bytes into a Manifest and normalizes any taskSets.
func ParseManifest(data []byte) (*v1alpha1.Manifest, error) {
	var manifest v1alpha1.Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("failed to parse manifest JSON: %w", err)
	}
	NormalizeManifest(&manifest)
	return &manifest, nil
}

// NormalizeManifest applies taskSet defaults to nested tasks and flattens them into
// manifest.Tasks, clearing each taskSet's nested Tasks slice so repeated calls and
// JSON round-trips are idempotent. Nested tasks that explicitly specify a conflicting
// TaskSet name are left un-flattened so ValidateManifest can report the mismatch.
func NormalizeManifest(manifest *v1alpha1.Manifest) {
	if manifest == nil || len(manifest.TaskSets) == 0 {
		return
	}

	for i := range manifest.TaskSets {
		taskSet := &manifest.TaskSets[i]
		if len(taskSet.Tasks) == 0 {
			continue
		}

		var remainingTasks []v1alpha1.ManifestTask
		for _, nestedTask := range taskSet.Tasks {
			if nestedTask.TaskSet != "" && nestedTask.TaskSet != taskSet.Name {
				remainingTasks = append(remainingTasks, nestedTask)
				continue
			}
			applyTaskSetDefaults(&nestedTask, *taskSet)
			manifest.Tasks = append(manifest.Tasks, nestedTask)
		}
		taskSet.Tasks = remainingTasks
	}
}

func applyTaskSetDefaults(task *v1alpha1.ManifestTask, taskSet v1alpha1.ManifestTaskSet) {
	if task.Image == "" {
		task.Image = taskSet.Image
	}
	if task.Workdir == "" {
		task.Workdir = taskSet.Workdir
	}
	if task.Cohort == "" {
		task.Cohort = taskSet.Cohort
	}
	if task.Prebuild == "" {
		task.Prebuild = taskSet.Prebuild
	}
	if len(task.Resources) == 0 && len(taskSet.Resources) > 0 {
		copiedResources := make([]v1alpha1.ManifestResource, len(taskSet.Resources))
		for i := range taskSet.Resources {
			taskSet.Resources[i].DeepCopyInto(&copiedResources[i])
		}
		task.Resources = copiedResources
	}
	if len(task.Images) == 0 && len(taskSet.Images) > 0 {
		task.Images = slices.Clone(taskSet.Images)
	}
	if len(task.Paths) == 0 && len(taskSet.Paths) > 0 {
		task.Paths = slices.Clone(taskSet.Paths)
	}
	task.TaskSet = taskSet.Name
}

// ValidateManifest validates the discovered manifest:
// - Manifest must not be nil
// - Prebuilds (if present) must have valid DNS-1123 label names, non-blank image, non-empty command, timeoutSeconds >= 0, valid paths, and valid resources
// - TaskSets (if present) must have unique valid DNS-1123 label names, at least one task, valid prebuild/resources/workdir/paths/cohort, valid setup/reset commands and timeouts, and no conflicting nested taskSet names
// - tasks (across top-level tasks and taskSets) must not be empty and must not exceed MaxTasks
// - Each task must have a non-empty, unique ID
// - Each task must have a non-empty Spec that does not start with '-'
// - Each task's TaskSet (if set) must reference an existing taskSet in Manifest.TaskSets
// - Each task's Workdir (if set) must be relative and not contain '..'
// - Each task specifying command requires a non-blank image
// - Each task specifying sandbox resource requires a non-blank image
// - Each task specifying gcp-project resource must not set limits (limits are only valid on sandbox or kind-cluster)
// - Each task's Prebuild (if set) must reference an existing key in Manifest.Prebuilds
func ValidateManifest(m *v1alpha1.Manifest) error {
	if m == nil {
		return fmt.Errorf("manifest cannot be nil")
	}

	if err := validateManifestPrebuilds(m.Prebuilds); err != nil {
		return err
	}

	if err := ValidateManifestReplay(m.Replay); err != nil {
		return err
	}

	seenTaskSets, err := validateManifestTaskSets(m.TaskSets, m.Prebuilds)
	if err != nil {
		return err
	}

	NormalizeManifest(m)

	if len(m.Tasks) == 0 {
		if len(m.TaskSets) > 0 {
			return fmt.Errorf("taskSet %q contains no tasks", m.TaskSets[0].Name)
		}
		return fmt.Errorf("manifest contains no tasks")
	}

	if len(m.Tasks) > MaxTasks {
		return fmt.Errorf("manifest contains %d tasks, exceeding maximum allowed (%d)", len(m.Tasks), MaxTasks)
	}

	seenIDs := make(map[string]struct{}, len(m.Tasks))
	taskCountBySet := make(map[string]int, len(m.TaskSets))
	for i, task := range m.Tasks {
		id := strings.TrimSpace(task.ID)
		if id == "" {
			return fmt.Errorf("task at index %d has empty id", i)
		}
		if _, exists := seenIDs[id]; exists {
			return fmt.Errorf("duplicate task id %q at index %d", id, i)
		}
		seenIDs[id] = struct{}{}

		spec := strings.TrimSpace(task.Spec)
		if spec == "" {
			return fmt.Errorf("task %q has empty spec", id)
		}
		if strings.HasPrefix(spec, "-") {
			return fmt.Errorf("task %q has invalid spec %q: must not start with '-'", id, task.Spec)
		}

		if task.TaskSet != "" {
			if _, exists := seenTaskSets[task.TaskSet]; !exists {
				return fmt.Errorf("task %q references undefined taskSet %q", id, task.TaskSet)
			}
			taskCountBySet[task.TaskSet]++
		}

		if len(task.Command) > 0 && strings.TrimSpace(task.Image) == "" {
			return fmt.Errorf("task %q specifies command without image: command requires a non-blank image", id)
		}

		for _, manifestResource := range task.Resources {
			if manifestResource.Type == v1alpha1.ResourceTypeSandbox && strings.TrimSpace(task.Image) == "" {
				return fmt.Errorf("task %q specifies sandbox resource without image: sandbox resource requires a non-blank image", id)
			}
			if manifestResource.Type == v1alpha1.ResourceTypeGCPProject && len(manifestResource.Limits) > 0 {
				return fmt.Errorf("task %q has invalid limits %v on %s resource: limits are only valid on sandbox or kind-cluster resources", id, manifestResource.Limits, manifestResource.Type)
			}
		}

		if err := validateWorkdir(fmt.Sprintf("task %q", id), task.Workdir); err != nil {
			return err
		}

		if err := validatePathPatterns(fmt.Sprintf("task %q", id), task.Paths); err != nil {
			return err
		}

		if task.Prebuild != "" {
			if _, exists := m.Prebuilds[task.Prebuild]; !exists {
				return fmt.Errorf("task %q references undefined prebuild %q", id, task.Prebuild)
			}
		}

		if task.Cohort == "" {
			m.Tasks[i].Cohort = v1alpha1.DefaultCohort
		} else if err := validateCohort(fmt.Sprintf("task %q", id), task.Cohort); err != nil {
			return err
		}
	}

	for _, taskSet := range m.TaskSets {
		if taskCountBySet[taskSet.Name] == 0 {
			return fmt.Errorf("taskSet %q contains no tasks", taskSet.Name)
		}
	}

	return nil
}

func validateManifestTaskSets(taskSets []v1alpha1.ManifestTaskSet, prebuilds map[string]v1alpha1.ManifestPrebuild) (map[string]struct{}, error) {
	seenTaskSets := make(map[string]struct{}, len(taskSets))
	for i, taskSet := range taskSets {
		if validationErrors := validation.IsDNS1123Label(taskSet.Name); len(validationErrors) > 0 {
			return nil, fmt.Errorf("taskSet at index %d has invalid name %q: %s", i, taskSet.Name, strings.Join(validationErrors, "; "))
		}
		if _, exists := seenTaskSets[taskSet.Name]; exists {
			return nil, fmt.Errorf("duplicate taskSet name %q at index %d", taskSet.Name, i)
		}
		seenTaskSets[taskSet.Name] = struct{}{}

		subject := fmt.Sprintf("taskSet %q", taskSet.Name)
		if err := validateWorkdir(subject, taskSet.Workdir); err != nil {
			return nil, err
		}
		if err := validatePathPatterns(subject, taskSet.Paths); err != nil {
			return nil, err
		}
		if taskSet.Cohort != "" {
			if err := validateCohort(subject, taskSet.Cohort); err != nil {
				return nil, err
			}
		}
		if taskSet.Prebuild != "" {
			if _, exists := prebuilds[taskSet.Prebuild]; !exists {
				return nil, fmt.Errorf("taskSet %q references undefined prebuild %q", taskSet.Name, taskSet.Prebuild)
			}
		}
		if err := ValidateTaskSetResources(taskSet); err != nil {
			return nil, err
		}
		if len(taskSet.SetupCommand) > 0 {
			if strings.TrimSpace(taskSet.SetupCommand[0]) == "" {
				return nil, fmt.Errorf("taskSet %q has invalid setupCommand: executable must be non-blank", taskSet.Name)
			}
			if strings.TrimSpace(taskSet.Image) == "" {
				return nil, fmt.Errorf("taskSet %q specifies setupCommand without image: setupCommand requires a non-blank image", taskSet.Name)
			}
		}
		if taskSet.SetupTimeoutSeconds != nil {
			if *taskSet.SetupTimeoutSeconds < v1alpha1.MinTaskTimeoutSeconds || *taskSet.SetupTimeoutSeconds > v1alpha1.MaxTaskTimeoutSeconds {
				return nil, fmt.Errorf("taskSet %q has invalid setupTimeoutSeconds %d: must be between %d and %d", taskSet.Name, *taskSet.SetupTimeoutSeconds, v1alpha1.MinTaskTimeoutSeconds, v1alpha1.MaxTaskTimeoutSeconds)
			}
		}
		if len(taskSet.ResetCommand) > 0 {
			if strings.TrimSpace(taskSet.ResetCommand[0]) == "" {
				return nil, fmt.Errorf("taskSet %q has invalid resetCommand: executable must be non-blank", taskSet.Name)
			}
			if strings.TrimSpace(taskSet.Image) == "" {
				return nil, fmt.Errorf("taskSet %q specifies resetCommand without image: resetCommand requires a non-blank image", taskSet.Name)
			}
		}
		if taskSet.ResetTimeoutSeconds != nil {
			if *taskSet.ResetTimeoutSeconds < v1alpha1.MinTaskTimeoutSeconds || *taskSet.ResetTimeoutSeconds > v1alpha1.MaxTaskTimeoutSeconds {
				return nil, fmt.Errorf("taskSet %q has invalid resetTimeoutSeconds %d: must be between %d and %d", taskSet.Name, *taskSet.ResetTimeoutSeconds, v1alpha1.MinTaskTimeoutSeconds, v1alpha1.MaxTaskTimeoutSeconds)
			}
		}
		for _, nestedTask := range taskSet.Tasks {
			if nestedTask.TaskSet != "" && nestedTask.TaskSet != taskSet.Name {
				return nil, fmt.Errorf("task %q in taskSet %q has mismatched taskSet %q", nestedTask.ID, taskSet.Name, nestedTask.TaskSet)
			}
		}
	}
	return seenTaskSets, nil
}

func validateWorkdir(subject string, workdir string) error {
	if workdir == "" {
		return nil
	}
	cleanWorkdir := filepath.Clean(workdir)
	if filepath.IsAbs(workdir) || strings.HasPrefix(cleanWorkdir, "..") || cleanWorkdir == ".." || strings.Contains(workdir, "..") {
		return fmt.Errorf("%s has invalid workdir %q: must be relative and not contain '..'", subject, workdir)
	}
	return nil
}

func validateCohort(subject string, cohort string) error {
	if len(cohort) > MaxCohortLength {
		return fmt.Errorf("%s cohort %q exceeds maximum length (%d)", subject, cohort, MaxCohortLength)
	}
	if !validCohortRegex.MatchString(cohort) {
		return fmt.Errorf("%s has invalid cohort %q: must be label-safe (alphanumeric, '-', '_', or '.', starting and ending with alphanumeric)", subject, cohort)
	}
	return nil
}

func validateManifestPrebuilds(prebuilds map[string]v1alpha1.ManifestPrebuild) error {
	for _, prebuildName := range slices.Sorted(maps.Keys(prebuilds)) {
		prebuild := prebuilds[prebuildName]
		if validationErrors := validation.IsDNS1123Label(prebuildName); len(validationErrors) > 0 {
			return fmt.Errorf("prebuild %q has invalid name: %s", prebuildName, strings.Join(validationErrors, "; "))
		}
		if strings.TrimSpace(prebuild.Image) == "" {
			return fmt.Errorf("prebuild %q has empty image: image is required", prebuildName)
		}
		if len(prebuild.Command) == 0 || strings.TrimSpace(prebuild.Command[0]) == "" {
			return fmt.Errorf("prebuild %q has empty command: command is required", prebuildName)
		}
		if prebuild.TimeoutSeconds < 0 {
			return fmt.Errorf("prebuild %q has invalid timeoutSeconds %d: must be >= 0", prebuildName, prebuild.TimeoutSeconds)
		}
		if err := validatePathPatterns(fmt.Sprintf("prebuild %q", prebuildName), prebuild.Paths); err != nil {
			return err
		}
		if err := ValidatePrebuildResources(prebuildName, prebuild); err != nil {
			return err
		}
	}
	return nil
}

func validatePathPatterns(subject string, paths []string) error {
	if len(paths) > MaxTaskPaths {
		return fmt.Errorf("%s has %d paths, exceeding maximum allowed (%d)", subject, len(paths), MaxTaskPaths)
	}
	for _, pattern := range paths {
		if len(pattern) == 0 {
			return fmt.Errorf("%s has empty path pattern", subject)
		}
		if len(pattern) > MaxPathLength {
			return fmt.Errorf("%s path pattern exceeds maximum length (%d)", subject, MaxPathLength)
		}
		if err := affinity.ValidatePattern(pattern); err != nil {
			return fmt.Errorf("%s has invalid path pattern %q: %w", subject, pattern, err)
		}
	}
	return nil
}

// ValidateTaskResources validates declarative resource requirements for a task:
// - resource type must be non-empty.
// - cpu and memory limits are only valid on resources of type sandbox or kind-cluster.
// - cpu and memory limits must be positive (> 0).
// - cpu limit must not exceed MaxTaskCPULimit (16).
// - memory limit must not exceed MaxTaskMemoryLimit (64Gi).
func ValidateTaskResources(task v1alpha1.ManifestTask) error {
	return validateManifestResources(fmt.Sprintf("task %q", task.ID), task.Resources)
}

// ValidatePrebuildResources validates declarative resource requirements for a prebuild
// using the same resource validation rules as ValidateTaskResources.
func ValidatePrebuildResources(prebuildName string, prebuild v1alpha1.ManifestPrebuild) error {
	return validateManifestResources(fmt.Sprintf("prebuild %q", prebuildName), prebuild.Resources)
}

// ValidateTaskSetResources validates declarative resource requirements for a task set
// using the same resource validation rules as ValidateTaskResources.
func ValidateTaskSetResources(taskSet v1alpha1.ManifestTaskSet) error {
	return validateManifestResources(fmt.Sprintf("taskSet %q", taskSet.Name), taskSet.Resources)
}

func validateManifestResources(subject string, resources []v1alpha1.ManifestResource) error {
	for _, manifestResource := range resources {
		if strings.TrimSpace(manifestResource.Type) == "" {
			return fmt.Errorf("%s has resource with empty type", subject)
		}
		if manifestResource.Type != v1alpha1.ResourceTypeSandbox && manifestResource.Type != v1alpha1.ResourceTypeKindCluster {
			if len(manifestResource.Limits) > 0 {
				return fmt.Errorf("%s has invalid limits %v: limits are only valid on sandbox or kind-cluster resources", subject, manifestResource.Limits)
			}
			continue
		}

		for _, resourceName := range slices.Sorted(maps.Keys(manifestResource.Limits)) {
			quantity := manifestResource.Limits[resourceName]
			limitCap, supported := maxTaskResourceLimits[resourceName]
			if !supported {
				return fmt.Errorf("%s has invalid resource limit %q with value %q: unsupported resource key", subject, string(resourceName), quantity.String())
			}

			if quantity.Sign() <= 0 {
				return fmt.Errorf("%s has invalid %s %q: must be positive", subject, string(resourceName), quantity.String())
			}
			if quantity.Cmp(limitCap.capQuantity) > 0 {
				return fmt.Errorf("%s has invalid %s %q: exceeds maximum allowed %s", subject, string(resourceName), quantity.String(), limitCap.capString)
			}
		}
	}
	return nil
}

// TaskResourceLimits returns a task's effective limits as a corev1.ResourceList.
// For sandbox tasks, if limits are specified in resources, those values are used,
// with the defaults (500m / 512Mi) filled in for keys the manifest omits.
func TaskResourceLimits(task v1alpha1.ManifestTask) corev1.ResourceList {
	return sandboxResourceLimits(task.Resources)
}

// PrebuildResourceLimits returns a prebuild's effective sandbox container limits as a corev1.ResourceList.
func PrebuildResourceLimits(prebuild v1alpha1.ManifestPrebuild) corev1.ResourceList {
	return sandboxResourceLimits(prebuild.Resources)
}

// TaskSetResourceLimits returns a taskSet's effective sandbox container limits as a corev1.ResourceList.
func TaskSetResourceLimits(taskSet v1alpha1.ManifestTaskSet) corev1.ResourceList {
	return sandboxResourceLimits(taskSet.Resources)
}

func sandboxResourceLimits(resources []v1alpha1.ManifestResource) corev1.ResourceList {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(v1alpha1.DefaultTaskCPULimit),
		corev1.ResourceMemory: resource.MustParse(v1alpha1.DefaultTaskMemoryLimit),
	}

	for _, manifestResource := range resources {
		if manifestResource.Type == v1alpha1.ResourceTypeSandbox {
			if manifestResource.Limits != nil {
				if quantity, ok := manifestResource.Limits[corev1.ResourceCPU]; ok && !quantity.IsZero() {
					limits[corev1.ResourceCPU] = quantity
				}
				if quantity, ok := manifestResource.Limits[corev1.ResourceMemory]; ok && !quantity.IsZero() {
					limits[corev1.ResourceMemory] = quantity
				}
			}
			break
		}
	}

	return limits
}

// KindClusterResourceLimits returns the effective Docker-in-Docker sidecar limits
// for a task declaring a kind-cluster resource as a corev1.ResourceList.
// If limits are specified on the kind-cluster resource, those values are used,
// with the defaults (DefaultDockerInDockerCPULimit / DefaultDockerInDockerMemoryLimit)
// filled in for keys the manifest omits.
func KindClusterResourceLimits(task v1alpha1.ManifestTask) corev1.ResourceList {
	return kindClusterResourceLimits(task.Resources)
}

// PrebuildKindClusterResourceLimits returns the effective Docker-in-Docker sidecar limits
// for a prebuild declaring a kind-cluster resource as a corev1.ResourceList.
func PrebuildKindClusterResourceLimits(prebuild v1alpha1.ManifestPrebuild) corev1.ResourceList {
	return kindClusterResourceLimits(prebuild.Resources)
}

// TaskSetKindClusterResourceLimits returns the effective Docker-in-Docker sidecar limits
// for a taskSet declaring a kind-cluster resource as a corev1.ResourceList.
func TaskSetKindClusterResourceLimits(taskSet v1alpha1.ManifestTaskSet) corev1.ResourceList {
	return kindClusterResourceLimits(taskSet.Resources)
}

func kindClusterResourceLimits(resources []v1alpha1.ManifestResource) corev1.ResourceList {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(DefaultDockerInDockerCPULimit),
		corev1.ResourceMemory: resource.MustParse(DefaultDockerInDockerMemoryLimit),
	}

	for _, manifestResource := range resources {
		if manifestResource.Type == v1alpha1.ResourceTypeKindCluster {
			if manifestResource.Limits != nil {
				if quantity, ok := manifestResource.Limits[corev1.ResourceCPU]; ok && !quantity.IsZero() {
					limits[corev1.ResourceCPU] = quantity
				}
				if quantity, ok := manifestResource.Limits[corev1.ResourceMemory]; ok && !quantity.IsZero() {
					limits[corev1.ResourceMemory] = quantity
				}
			}
			break
		}
	}

	return limits
}

// ValidateTaskAgent validates the optional agent configuration for a task:
// - agent is valid only on a task that has a sandbox resource.
// - command is required when agent is set.
// - prepareCommand is optional; when present, argv must be non-empty.
// - instructionPath is required and must be an absolute path.
// - agent.timeoutSeconds is optional; when present, must be between MinTaskTimeoutSeconds and MaxTaskTimeoutSeconds.
func ValidateTaskAgent(task v1alpha1.ManifestTask) error {
	if task.Agent == nil {
		return nil
	}

	taskID := task.ID

	hasSandboxResource := false
	for _, manifestResource := range task.Resources {
		if manifestResource.Type == v1alpha1.ResourceTypeSandbox {
			hasSandboxResource = true
			break
		}
	}
	if !hasSandboxResource {
		return fmt.Errorf("task %q has invalid agent: agent is only valid on tasks with a sandbox resource", taskID)
	}

	if len(task.Command) == 0 {
		return fmt.Errorf("task %q has invalid command: command is required when agent is set", taskID)
	}

	if task.Agent.PrepareCommand != nil {
		if len(task.Agent.PrepareCommand) == 0 {
			return fmt.Errorf("task %q has invalid agent.prepareCommand: must be non-empty argv", taskID)
		}
	}

	if strings.TrimSpace(task.Agent.InstructionPath) == "" {
		return fmt.Errorf("task %q has invalid agent.instructionPath: instructionPath is required", taskID)
	}
	if !path.IsAbs(task.Agent.InstructionPath) {
		return fmt.Errorf("task %q has invalid agent.instructionPath %q: must be an absolute path", taskID, task.Agent.InstructionPath)
	}

	if task.Agent.TimeoutSeconds != nil {
		if *task.Agent.TimeoutSeconds < v1alpha1.MinTaskTimeoutSeconds || *task.Agent.TimeoutSeconds > v1alpha1.MaxTaskTimeoutSeconds {
			return fmt.Errorf("task %q has invalid agent.timeoutSeconds %d: must be between %d and %d", taskID, *task.Agent.TimeoutSeconds, v1alpha1.MinTaskTimeoutSeconds, v1alpha1.MaxTaskTimeoutSeconds)
		}
	}

	return nil
}

// ValidateManifestReplay validates optional suite-configured trajectory replay normalizer rules.
func ValidateManifestReplay(replayConfig *v1alpha1.ManifestReplay) error {
	if replayConfig == nil {
		return nil
	}
	customRules := make([]replay.Rule, 0, len(replayConfig.Rules))
	for _, rule := range replayConfig.Rules {
		customRules = append(customRules, replay.Rule{
			Name:                          rule.Name,
			Pattern:                       rule.Pattern,
			CaptureGroup:                  rule.CaptureGroup,
			RequireAlphanumericBoundaries: rule.RequireAlphanumericBoundaries,
		})
	}
	var err error
	if replayConfig.DisableDefaultRules {
		_, err = replay.NewNormalizer(replay.WithRules(customRules...))
	} else {
		_, err = replay.DefaultNormalizer(customRules...)
	}
	if err != nil {
		return fmt.Errorf("manifest replay configuration invalid: %w", err)
	}
	return nil
}
