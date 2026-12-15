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
	"math"
	"path"
	"sort"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
)

const (
	// HarborDiscoveryExitListExists is returned when .evals/list or a static .evals/manifest.* file exists on disk.
	HarborDiscoveryExitListExists int32 = 2
	// HarborDiscoveryExitNoTasks is returned when no */task.toml or tasks/*/task.toml files exist.
	HarborDiscoveryExitNoTasks int32 = 3

	defaultHarborCPULimit    = "1"
	defaultHarborMemoryLimit = "2G"
)

// HarborDiscoveryCommand probes the repository for Harbor tasks (*/task.toml and tasks/*/task.toml)
// when .evals/list and static manifest files are absent, emitting NUL-delimited metadata and task.toml pairs on stdout.
var HarborDiscoveryCommand = fmt.Sprintf(`for f in .evals/list %s; do
  if [ -e "$f" ] || [ -L "$f" ]; then exit %d; fi
done
found=0
for toml in */task.toml tasks/*/task.toml; do
  [ -f "$toml" ] && [ ! -L "$toml" ] || continue
  task="${toml%%/task.toml}"
  [ ! -L "$task" ] || continue
  case "$task" in tasks/*) [ ! -L tasks ] || continue ;; esac
  found=1
  has_dockerfile=0; [ -f "$task/environment/Dockerfile" ] && has_dockerfile=1
  has_compose=0
  if [ -f "$task/environment/docker-compose.yaml" ] || [ -f "$task/environment/docker-compose.yml" ] || [ -f "$task/environment/compose.yaml" ] || [ -f "$task/environment/compose.yml" ]; then has_compose=1; fi
  has_tests=0; [ -d "$task/tests" ] && has_tests=1
  printf '%%s\t%%d\t%%d\t%%d\0' "$task" "$has_dockerfile" "$has_compose" "$has_tests"
  cat "./$toml"
  printf '\0'
done
[ "$found" -eq 1 ] || exit %d`,
	strings.Join(StaticManifestPaths, " "), HarborDiscoveryExitListExists, HarborDiscoveryExitNoTasks,
)

var harborVerifyCommandScript = harborVerifyScript(SandboxRepoDirectory, "/tests", "/logs/verifier", "/out", "/proc/1/cwd")

// HarborTaskInput holds repository metadata and task.toml contents for a discovered Harbor task.
type HarborTaskInput struct {
	Directory     string
	TaskTOML      []byte
	HasDockerfile bool
	HasCompose    bool
	HasTests      bool
}

type harborTaskConfig struct {
	dockerImage, memory                                                                     string
	cpus, memoryMegabytes, buildTimeoutSeconds, verifierTimeoutSeconds, agentTimeoutSeconds *float64
}

func shellSingleQuote(value string) string {
	return "'" + strings.ReplaceAll(value, "'", "'\\''") + "'"
}

func harborVerifyScript(repoDirectory, testsDirectory, verifierLogsDirectory, outDirectory, procCwdPath string) string {
	return fmt.Sprintf(`set -eu
src=%s"/$1/tests"; tests_dir=%s; verifier_dir=%s; out_dir=%s
rm -rf "$tests_dir" 2>/dev/null || { chmod -R u+w "$tests_dir" 2>/dev/null || true; rm -rf "$tests_dir"; }
mkdir -p "$tests_dir" "$verifier_dir" "$out_dir/logs"
if [ -d "$src" ]; then cp -a "$src/." "$tests_dir/"; fi
rm -rf "$verifier_dir/reward.json" "$verifier_dir/reward.txt" "$out_dir/reward.json" "$out_dir/reward.txt" "$out_dir/results.json" "$out_dir/logs/verifier.log"
workdir="$(cd %s 2>/dev/null && pwd -P || true)"
if [ -n "$workdir" ] && [ -d "$workdir" ]; then cd "$workdir"; fi
if [ -f "$tests_dir/test.sh" ]; then
  bash "$tests_dir/test.sh" > "$out_dir/logs/verifier.log" 2>&1 || true
else
  printf 'test script not found at %%s/test.sh\n' "$tests_dir" > "$out_dir/logs/verifier.log"
fi
if [ ! -f "$verifier_dir/reward.json" ] && [ ! -f "$verifier_dir/reward.txt" ]; then
  echo "verifier did not write $verifier_dir/reward.json or $verifier_dir/reward.txt" >&2
  tail -n 20 "$out_dir/logs/verifier.log" >&2 2>/dev/null || true
  exit 1
fi`,
		shellSingleQuote(repoDirectory), shellSingleQuote(testsDirectory),
		shellSingleQuote(verifierLogsDirectory), shellSingleQuote(outDirectory), shellSingleQuote(procCwdPath),
	)
}

// HarborVerifyCommand returns the verification command argv for a natively discovered Harbor task directory.
func HarborVerifyCommand(taskDirectory string) []string {
	return []string{"sh", "-c", harborVerifyCommandScript, "_", taskDirectory}
}

// ParseHarborDiscoveryOutput parses the NUL-delimited metadata and task.toml pairs emitted by HarborDiscoveryCommand.
func ParseHarborDiscoveryOutput(output string) ([]HarborTaskInput, error) {
	if output == "" {
		return nil, nil
	}
	parts := strings.Split(output, "\x00")
	if parts[len(parts)-1] != "" || (len(parts)-1)%2 != 0 {
		return nil, fmt.Errorf("malformed harbor discovery output")
	}
	parts = parts[:len(parts)-1]
	tasks := make([]HarborTaskInput, 0, len(parts)/2)
	seen := make(map[string]struct{}, len(parts)/2)
	for index := 0; index < len(parts); index += 2 {
		fields := strings.Split(parts[index], "\t")
		if len(fields) != 4 {
			return nil, fmt.Errorf("invalid harbor discovery header %q", parts[index])
		}
		if err := validateHarborTaskDirectory(fields[0]); err != nil {
			return nil, err
		}
		if _, duplicate := seen[fields[0]]; duplicate {
			return nil, fmt.Errorf("duplicate harbor task directory %q in discovery output", fields[0])
		}
		seen[fields[0]] = struct{}{}
		tasks = append(tasks, HarborTaskInput{
			Directory: fields[0], TaskTOML: []byte(parts[index+1]),
			HasDockerfile: fields[1] == "1", HasCompose: fields[2] == "1", HasTests: fields[3] == "1",
		})
	}
	return tasks, nil
}

// SynthesizeHarborManifest builds and validates a Manifest covering every discovered Harbor task.
func SynthesizeHarborManifest(tasks []HarborTaskInput) (*v1alpha1.Manifest, error) {
	if len(tasks) == 0 {
		return nil, fmt.Errorf("no harbor tasks discovered")
	}
	sortedTasks := append([]HarborTaskInput(nil), tasks...)
	sort.Slice(sortedTasks, func(i, j int) bool {
		leftID, rightID := path.Base(sortedTasks[i].Directory), path.Base(sortedTasks[j].Directory)
		if leftID != rightID {
			return leftID < rightID
		}
		return sortedTasks[i].Directory < sortedTasks[j].Directory
	})
	directoryByID := make(map[string]string, len(sortedTasks))
	evals := make([]v1alpha1.ManifestEval, 0, len(sortedTasks))
	for _, task := range sortedTasks {
		if err := validateHarborTaskDirectory(task.Directory); err != nil {
			return nil, err
		}
		evalID := path.Base(task.Directory)
		if existing, duplicate := directoryByID[evalID]; duplicate {
			return nil, fmt.Errorf("duplicate harbor eval ID %q from directories %q and %q", evalID, existing, task.Directory)
		}
		directoryByID[evalID] = task.Directory
		config, err := parseHarborTaskTOML(task.TaskTOML)
		if err != nil {
			return nil, fmt.Errorf("harbor task %q invalid task.toml: %w", task.Directory, err)
		}
		eval, err := buildHarborManifestEval(task, evalID, config)
		if err != nil {
			return nil, err
		}
		evals = append(evals, eval)
	}
	manifest := &v1alpha1.Manifest{Evals: evals}
	if err := validateSynthesizedHarborManifest(manifest); err != nil {
		return nil, fmt.Errorf("synthesized harbor manifest invalid: %w", err)
	}
	return manifest, nil
}

func validateSynthesizedHarborManifest(manifest *v1alpha1.Manifest) error {
	if err := ValidateManifest(manifest); err != nil {
		return err
	}
	for _, eval := range manifest.Evals {
		if err := ValidateEvalResources(eval); err != nil {
			return err
		}
		if err := ValidateEvalAgent(eval); err != nil {
			return err
		}
	}
	return nil
}

func buildHarborManifestEval(task HarborTaskInput, evalID string, config harborTaskConfig) (v1alpha1.ManifestEval, error) {
	cpuLimit, err := resolveHarborCPULimit(config.cpus)
	if err != nil {
		return v1alpha1.ManifestEval{}, fmt.Errorf("harbor task %q invalid environment.cpus: %w", task.Directory, err)
	}
	memoryLimit, err := resolveHarborMemoryLimit(config.memoryMegabytes, config.memory)
	if err != nil {
		return v1alpha1.ManifestEval{}, fmt.Errorf("harbor task %q invalid environment memory: %w", task.Directory, err)
	}
	resources := []v1alpha1.ManifestResource{{
		Type:   v1alpha1.ResourceTypeSandbox,
		Limits: corev1.ResourceList{corev1.ResourceCPU: cpuLimit, corev1.ResourceMemory: memoryLimit},
	}}
	if task.HasCompose {
		resources = append(resources, v1alpha1.ManifestResource{Type: v1alpha1.ResourceTypeDocker})
	}
	eval := v1alpha1.ManifestEval{
		ID: evalID, Spec: evalID, RepoCheckout: v1alpha1.RepoCheckoutVerifyOnly,
		Paths: []string{task.Directory + "/**"}, Command: HarborVerifyCommand(task.Directory),
		Resources: resources, Agent: &v1alpha1.ManifestEvalAgent{InstructionPath: task.Directory + "/instruction.md"},
	}
	if task.HasTests {
		eval.VerifyPaths = []string{task.Directory + "/tests"}
	}
	switch {
	case config.dockerImage != "":
		eval.Image = config.dockerImage
	case task.HasDockerfile:
		eval.ImageBuild = &v1alpha1.ManifestImageBuild{Context: task.Directory + "/environment", Dockerfile: "Dockerfile"}
		if config.buildTimeoutSeconds != nil && *config.buildTimeoutSeconds > 0 {
			eval.ImageBuild.TimeoutSeconds = int32(clampHarborTimeoutSeconds(*config.buildTimeoutSeconds))
		}
	default:
		return v1alpha1.ManifestEval{}, fmt.Errorf("harbor task %q has no environment.docker_image in task.toml and no %s/environment/Dockerfile", task.Directory, task.Directory)
	}
	if config.verifierTimeoutSeconds != nil && *config.verifierTimeoutSeconds > 0 {
		timeoutSeconds := clampHarborTimeoutSeconds(*config.verifierTimeoutSeconds)
		eval.TimeoutSeconds = &timeoutSeconds
	}
	if config.agentTimeoutSeconds != nil && *config.agentTimeoutSeconds > 0 {
		agentTimeoutSeconds := clampHarborTimeoutSeconds(*config.agentTimeoutSeconds)
		eval.Agent.TimeoutSeconds = &agentTimeoutSeconds
	}
	return eval, nil
}

func validateHarborTaskDirectory(taskDirectory string) error {
	if err := validateRelativeRepoPath("harbor task directory", taskDirectory, false); err != nil {
		return err
	}
	baseName := taskDirectory
	if strings.Contains(taskDirectory, "/") {
		var underTasks bool
		if baseName, underTasks = strings.CutPrefix(taskDirectory, "tasks/"); !underTasks || strings.Contains(baseName, "/") {
			return fmt.Errorf("harbor task directory %q must be <task> or tasks/<task>", taskDirectory)
		}
		if err := validateRelativeRepoPath("harbor task name", baseName, false); err != nil {
			return err
		}
	}
	if strings.HasPrefix(baseName, ".") {
		return fmt.Errorf("harbor task directory %q must not be hidden", taskDirectory)
	}
	return nil
}

func clampHarborTimeoutSeconds(rawSeconds float64) int {
	if rawSeconds >= float64(v1alpha1.MaxEvalTimeoutSeconds) {
		return v1alpha1.MaxEvalTimeoutSeconds
	}
	return max(int(math.Round(rawSeconds)), v1alpha1.MinEvalTimeoutSeconds)
}

func clampHarborQuantity(quantity, maximum resource.Quantity) resource.Quantity {
	if quantity.Cmp(maximum) > 0 {
		return maximum
	}
	return quantity
}

func resolveHarborCPULimit(cpus *float64) (resource.Quantity, error) {
	if cpus == nil {
		return resource.MustParse(defaultHarborCPULimit), nil
	}
	if math.IsNaN(*cpus) || math.IsInf(*cpus, 0) || *cpus <= 0 {
		return resource.Quantity{}, fmt.Errorf("must be a positive number")
	}
	maxCPU := resource.MustParse(v1alpha1.MaxEvalCPULimit)
	if *cpus >= maxCPU.AsApproximateFloat64() {
		return maxCPU, nil
	}
	millicores := max(int64(math.Round(*cpus*1000)), 1)
	if millicores%1000 == 0 {
		return clampHarborQuantity(*resource.NewQuantity(millicores/1000, resource.DecimalSI), maxCPU), nil
	}
	return clampHarborQuantity(*resource.NewMilliQuantity(millicores, resource.DecimalSI), maxCPU), nil
}

var harborMemoryUnits = map[string]string{
	"b": "", "k": "k", "kb": "k", "ki": "Ki", "kib": "Ki", "m": "M", "mb": "M", "mi": "Mi", "mib": "Mi",
	"g": "G", "gb": "G", "gi": "Gi", "gib": "Gi", "t": "T", "tb": "T", "ti": "Ti", "tib": "Ti",
}

func resolveHarborMemoryLimit(memoryMegabytes *float64, rawMemory string) (resource.Quantity, error) {
	maxMemory := resource.MustParse(v1alpha1.MaxEvalMemoryLimit)
	if memoryMegabytes != nil {
		if math.IsNaN(*memoryMegabytes) || math.IsInf(*memoryMegabytes, 0) || *memoryMegabytes <= 0 {
			return resource.Quantity{}, fmt.Errorf("memory_mb must be a positive number")
		}
		if *memoryMegabytes*1024*1024 >= maxMemory.AsApproximateFloat64() {
			return maxMemory, nil
		}
		return clampHarborQuantity(resource.MustParse(fmt.Sprintf("%dMi", max(int64(math.Round(*memoryMegabytes)), 1))), maxMemory), nil
	}
	if rawMemory == "" {
		return resource.MustParse(defaultHarborMemoryLimit), nil
	}
	normalized := strings.TrimSpace(rawMemory)
	if splitIndex := strings.LastIndexFunc(normalized, func(r rune) bool { return !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z')) }) + 1; splitIndex > 0 && splitIndex < len(normalized) {
		if canonicalUnit, ok := harborMemoryUnits[strings.ToLower(normalized[splitIndex:])]; ok {
			normalized = normalized[:splitIndex] + canonicalUnit
		}
	}
	quantity, err := resource.ParseQuantity(normalized)
	if err != nil {
		return resource.Quantity{}, fmt.Errorf("parse %q: %w", rawMemory, err)
	}
	if quantity.Sign() <= 0 {
		return resource.Quantity{}, fmt.Errorf("%q must be positive", rawMemory)
	}
	return clampHarborQuantity(quantity, maxMemory), nil
}

func parseHarborTaskTOML(data []byte) (harborTaskConfig, error) {
	var config harborTaskConfig
	section, multilineDelimiter := "", ""
	for lineNumber, rawLine := range strings.Split(string(data), "\n") {
		line := strings.TrimSuffix(rawLine, "\r")
		if multilineDelimiter != "" {
			if closesMultilineString(line, multilineDelimiter) {
				multilineDelimiter = ""
			}
			continue
		}
		trimmed := strings.TrimSpace(line)
		if trimmed == "" || strings.HasPrefix(trimmed, "#") {
			continue
		}
		if strings.HasPrefix(trimmed, "[") {
			headerEnd := strings.IndexByte(trimmed, ']')
			if headerEnd < 0 {
				return harborTaskConfig{}, fmt.Errorf("line %d: unclosed table header", lineNumber+1)
			}
			section = strings.TrimSpace(trimmed[1:headerEnd])
			continue
		}
		rawKey, rawValue, hasEquals := strings.Cut(trimmed, "=")
		if !hasEquals {
			continue
		}
		key, value := strings.TrimSpace(rawKey), strings.TrimSpace(rawValue)
		if strings.HasPrefix(value, `"""`) || strings.HasPrefix(value, `'''`) {
			if !closesMultilineString(value[3:], value[:3]) {
				multilineDelimiter = value[:3]
			}
			continue
		}
		if err := applyHarborTOMLField(&config, section, key, value); err != nil {
			return harborTaskConfig{}, fmt.Errorf("line %d: %s.%s: %w", lineNumber+1, section, key, err)
		}
	}
	return config, nil
}

func applyHarborTOMLField(config *harborTaskConfig, section, key, value string) error {
	fullKey := section + "." + key
	if target := map[string]*string{"environment.docker_image": &config.dockerImage, "environment.memory": &config.memory}[fullKey]; target != nil {
		parsed, err := parseTOMLString(value)
		if err != nil {
			return err
		}
		*target = strings.TrimSpace(parsed)
		return nil
	}
	floatTarget := map[string]**float64{
		"environment.cpus": &config.cpus, "environment.memory_mb": &config.memoryMegabytes,
		"environment.build_timeout_sec": &config.buildTimeoutSeconds,
		"verifier.timeout_sec":          &config.verifierTimeoutSeconds,
		"agent.timeout_sec":             &config.agentTimeoutSeconds,
	}[fullKey]
	if floatTarget == nil {
		return nil
	}
	beforeComment, _, _ := strings.Cut(value, "#")
	cleaned := strings.ReplaceAll(strings.TrimSpace(beforeComment), "_", "")
	parsed, err := strconv.ParseFloat(cleaned, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return fmt.Errorf("invalid number %q", cleaned)
	}
	*floatTarget = &parsed
	return nil
}

func closesMultilineString(text, delimiter string) bool {
	if delimiter == `'''` {
		return strings.Contains(text, delimiter)
	}
	for index := 0; index < len(text); index++ {
		if text[index] == '\\' {
			index++
		} else if strings.HasPrefix(text[index:], delimiter) {
			return true
		}
	}
	return false
}

func parseTOMLString(raw string) (string, error) {
	if len(raw) < 2 || (raw[0] != '\'' && raw[0] != '"') {
		return "", fmt.Errorf("expected quoted string, got %q", raw)
	}
	if raw[0] == '\'' {
		content, rest, ok := strings.Cut(raw[1:], "'")
		if !ok {
			return "", fmt.Errorf("unterminated string")
		}
		if trailing := strings.TrimSpace(rest); trailing != "" && !strings.HasPrefix(trailing, "#") {
			return "", fmt.Errorf("unexpected trailing content %q", trailing)
		}
		return content, nil
	}
	for index := 1; index < len(raw); index++ {
		if raw[index] == '\\' {
			index++
			continue
		}
		if raw[index] == '"' {
			if trailing := strings.TrimSpace(raw[index+1:]); trailing != "" && !strings.HasPrefix(trailing, "#") {
				return "", fmt.Errorf("unexpected trailing content %q", trailing)
			}
			unquoted, err := strconv.Unquote(raw[:index+1])
			if err != nil {
				return "", fmt.Errorf("unquote string: %w", err)
			}
			return unquoted, nil
		}
	}
	return "", fmt.Errorf("unterminated string")
}
