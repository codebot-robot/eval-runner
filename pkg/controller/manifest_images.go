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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"slices"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/discovery"
)

const (
	syntheticImagePrebuildPrefix    = "image:"
	defaultImageBuildTimeoutSeconds = int32(600)
)

// syntheticImagePrebuildName returns a deterministic, path-safe prebuild name for a declared
// Manifest.Images entry. User prebuilds are DNS-1123 labels (cannot contain ':'), so the
// "image:" prefix guarantees non-collision while satisfying artifacts.ValidateSafeComponent.
func syntheticImagePrebuildName(imageName string) string {
	trimmed := strings.TrimSpace(imageName)
	if trimmed == "" {
		return ""
	}
	candidate := syntheticImagePrebuildPrefix + trimmed
	if artifacts.ValidateSafeComponent("prebuildName", candidate) == nil {
		return candidate
	}
	sanitized := strings.Map(func(char rune) rune {
		if (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') || char == ':' || char == '-' || char == '_' {
			return char
		}
		return '-'
	}, trimmed)
	sanitized = strings.Trim(sanitized, "-")
	if sanitized == "" {
		sanitized = "image"
	}
	sum := sha256.Sum256([]byte(trimmed))
	return fmt.Sprintf("%s%s-%s", syntheticImagePrebuildPrefix, sanitized, hex.EncodeToString(sum[:4]))
}

func declaredImagesByName(manifest *v1alpha1.Manifest) map[string]v1alpha1.ManifestImage {
	if manifest == nil || len(manifest.Images) == 0 {
		return nil
	}
	declared := make(map[string]v1alpha1.ManifestImage, len(manifest.Images))
	for _, image := range manifest.Images {
		if image.Name != "" {
			declared[image.Name] = image
		}
	}
	return declared
}

func manifestImageByPrebuildName(manifest *v1alpha1.Manifest) map[string]v1alpha1.ManifestImage {
	if manifest == nil || len(manifest.Images) == 0 {
		return nil
	}
	imagesByPrebuild := make(map[string]v1alpha1.ManifestImage, len(manifest.Images))
	for _, image := range manifest.Images {
		if prebuildName := syntheticImagePrebuildName(image.Name); prebuildName != "" {
			imagesByPrebuild[prebuildName] = image
		}
	}
	return imagesByPrebuild
}

func evalRequiredImages(
	eval v1alpha1.ManifestEval,
	evalSet *v1alpha1.ManifestEvalSet,
	prebuilds []*v1alpha1.ManifestPrebuild,
	declared map[string]v1alpha1.ManifestImage,
) []string {
	needed := make(map[string]struct{})
	addIfDeclared := func(imageName string) {
		trimmed := strings.TrimSpace(imageName)
		if trimmed == "" {
			return
		}
		if _, ok := declared[trimmed]; ok {
			needed[trimmed] = struct{}{}
		}
	}
	addExplicit := func(imageNames []string) {
		for _, imageName := range imageNames {
			if trimmed := strings.TrimSpace(imageName); trimmed != "" {
				needed[trimmed] = struct{}{}
			}
		}
	}

	addIfDeclared(eval.Image)
	addExplicit(eval.Images)
	if evalSet != nil {
		addIfDeclared(evalSet.Image)
		addExplicit(evalSet.Images)
	}
	for _, prebuild := range prebuilds {
		if prebuild != nil {
			addIfDeclared(prebuild.Image)
		}
	}

	if len(needed) == 0 {
		return nil
	}
	result := make([]string, 0, len(needed))
	for imageName := range needed {
		result = append(result, imageName)
	}
	slices.Sort(result)
	return result
}

func evalRequiredImagesByID(manifest *v1alpha1.Manifest) map[string][]string {
	if manifest == nil {
		return nil
	}
	declared := declaredImagesByName(manifest)
	evalSetsByName := make(map[string]*v1alpha1.ManifestEvalSet, len(manifest.EvalSets))
	for index := range manifest.EvalSets {
		evalSetsByName[manifest.EvalSets[index].Name] = &manifest.EvalSets[index]
	}

	result := make(map[string][]string, len(manifest.Evals))
	for _, eval := range manifest.Evals {
		var evalSet *v1alpha1.ManifestEvalSet
		if eval.EvalSet != "" {
			evalSet = evalSetsByName[eval.EvalSet]
		}
		var prebuilds []*v1alpha1.ManifestPrebuild
		if eval.Prebuild != "" {
			if prebuild, ok := manifest.Prebuilds[eval.Prebuild]; ok {
				prebuilds = append(prebuilds, &prebuild)
			}
		}
		if evalSet != nil && evalSet.Prebuild != "" && evalSet.Prebuild != eval.Prebuild {
			if prebuild, ok := manifest.Prebuilds[evalSet.Prebuild]; ok {
				prebuilds = append(prebuilds, &prebuild)
			}
		}
		if required := evalRequiredImages(eval, evalSet, prebuilds, declared); len(required) > 0 {
			result[eval.ID] = required
		}
	}
	return result
}

// evalPrebuildsByID returns the deduplicated, sorted list of prebuild names (both explicit
// user prebuilds and synthetic "image:<name>" prebuilds) that each eval depends on.
func evalPrebuildsByID(manifest *v1alpha1.Manifest) map[string][]string {
	if manifest == nil {
		return nil
	}
	evalSetsByName := make(map[string]*v1alpha1.ManifestEvalSet, len(manifest.EvalSets))
	for index := range manifest.EvalSets {
		evalSetsByName[manifest.EvalSets[index].Name] = &manifest.EvalSets[index]
	}
	requiredImagesByEval := evalRequiredImagesByID(manifest)

	prebuildsByEval := make(map[string][]string, len(manifest.Evals))
	for _, eval := range manifest.Evals {
		needed := make(map[string]struct{})
		if eval.Prebuild != "" {
			needed[eval.Prebuild] = struct{}{}
		}
		if eval.EvalSet != "" {
			if evalSet := evalSetsByName[eval.EvalSet]; evalSet != nil && evalSet.Prebuild != "" {
				needed[evalSet.Prebuild] = struct{}{}
			}
		}
		for _, imageName := range requiredImagesByEval[eval.ID] {
			if syntheticName := syntheticImagePrebuildName(imageName); syntheticName != "" {
				needed[syntheticName] = struct{}{}
			}
		}
		if len(needed) == 0 {
			continue
		}
		names := make([]string, 0, len(needed))
		for name := range needed {
			names = append(names, name)
		}
		slices.Sort(names)
		prebuildsByEval[eval.ID] = names
	}
	return prebuildsByEval
}

func arePrebuildsReady(required []string, phases map[string]v1alpha1.PrebuildPhase) bool {
	for _, prebuildName := range required {
		if phases[prebuildName] != v1alpha1.PrebuildPhaseCompleted {
			return false
		}
	}
	return true
}

func activeEvalSetRequiredImages(
	evals []v1alpha1.EvalStatus,
	plan *evalSetPlan,
	evalSet v1alpha1.ManifestEvalSet,
	manifest *v1alpha1.Manifest,
) []string {
	declared := declaredImagesByName(manifest)
	needed := make(map[string]struct{})
	if imageName := strings.TrimSpace(evalSet.Image); imageName != "" {
		if _, ok := declared[imageName]; ok {
			needed[imageName] = struct{}{}
		}
	}
	for _, imageName := range evalSet.Images {
		if trimmed := strings.TrimSpace(imageName); trimmed != "" {
			needed[trimmed] = struct{}{}
		}
	}
	if plan != nil {
		for _, evalStatus := range evals {
			if evalStatus.Phase != v1alpha1.EvalPhasePending && evalStatus.Phase != v1alpha1.EvalPhaseRunning {
				continue
			}
			if plan.pooledTaskSetByTaskID[evalStatus.ID] != evalSet.Name {
				continue
			}
			for _, imageName := range plan.requiredImagesByEvalID[evalStatus.ID] {
				needed[imageName] = struct{}{}
			}
		}
	}
	if len(needed) == 0 {
		return nil
	}
	result := make([]string, 0, len(needed))
	for imageName := range needed {
		result = append(result, imageName)
	}
	slices.Sort(result)
	return result
}

func activeEvalSetImagePrebuilds(
	evals []v1alpha1.EvalStatus,
	plan *evalSetPlan,
	evalSet v1alpha1.ManifestEvalSet,
	manifest *v1alpha1.Manifest,
) []string {
	requiredImages := activeEvalSetRequiredImages(evals, plan, evalSet, manifest)
	if len(requiredImages) == 0 {
		return nil
	}
	prebuildNames := make([]string, 0, len(requiredImages))
	for _, imageName := range requiredImages {
		if syntheticName := syntheticImagePrebuildName(imageName); syntheticName != "" {
			prebuildNames = append(prebuildNames, syntheticName)
		}
	}
	return prebuildNames
}

func evalSetDeclaredImages(plan *evalSetPlan, evalSet v1alpha1.ManifestEvalSet, manifest *v1alpha1.Manifest) []string {
	declared := declaredImagesByName(manifest)
	needed := make(map[string]struct{})
	if imageName := strings.TrimSpace(evalSet.Image); imageName != "" {
		if _, ok := declared[imageName]; ok {
			needed[imageName] = struct{}{}
		}
	}
	for _, imageName := range evalSet.Images {
		if trimmed := strings.TrimSpace(imageName); trimmed != "" {
			needed[trimmed] = struct{}{}
		}
	}
	if plan != nil {
		for evalID, evalSetName := range plan.pooledTaskSetByTaskID {
			if evalSetName != evalSet.Name {
				continue
			}
			for _, imageName := range plan.requiredImagesByEvalID[evalID] {
				needed[imageName] = struct{}{}
			}
		}
	}
	if len(needed) == 0 {
		return nil
	}
	result := make([]string, 0, len(needed))
	for imageName := range needed {
		result = append(result, imageName)
	}
	slices.Sort(result)
	return result
}

func prebuildRequiredImagePrebuild(prebuild v1alpha1.ManifestPrebuild, manifest *v1alpha1.Manifest) string {
	declared := declaredImagesByName(manifest)
	imageName := strings.TrimSpace(prebuild.Image)
	if imageName == "" {
		return ""
	}
	if _, ok := declared[imageName]; ok {
		return syntheticImagePrebuildName(imageName)
	}
	return ""
}

func splitDeclaredImageName(declaredName string) (repositoryPath string, tag string) {
	trimmed := strings.TrimSpace(declaredName)
	lastSlash := strings.LastIndex(trimmed, "/")
	lastColon := strings.LastIndex(trimmed, ":")
	if lastColon > lastSlash {
		return trimmed[:lastColon], trimmed[lastColon+1:]
	}
	return trimmed, ""
}

func sanitizeOCIRepositoryPath(rawPath string) string {
	segments := strings.Split(rawPath, "/")
	sanitizedSegments := make([]string, 0, len(segments))
	for _, segment := range segments {
		cleaned := strings.Map(func(char rune) rune {
			if (char >= 'a' && char <= 'z') || (char >= '0' && char <= '9') || char == '.' || char == '_' || char == '-' {
				return char
			}
			if char >= 'A' && char <= 'Z' {
				return char + ('a' - 'A')
			}
			return '-'
		}, segment)
		cleaned = strings.Trim(cleaned, "._-")
		if cleaned != "" {
			sanitizedSegments = append(sanitizedSegments, cleaned)
		}
	}
	if len(sanitizedSegments) == 0 {
		return "image"
	}
	return strings.Join(sanitizedSegments, "/")
}

func sanitizeOCITag(rawTag string) string {
	cleaned := strings.Map(func(char rune) rune {
		if (char >= 'a' && char <= 'z') || (char >= 'A' && char <= 'Z') || (char >= '0' && char <= '9') || char == '_' || char == '.' || char == '-' {
			return char
		}
		return '-'
	}, strings.TrimSpace(rawTag))
	cleaned = strings.TrimLeft(cleaned, ".-")
	if len(cleaned) > 128 {
		cleaned = cleaned[:128]
	}
	if cleaned == "" {
		return "latest"
	}
	return cleaned
}

func resolvedManifestImageReference(registry string, run *v1alpha1.Run, declaredImageName string) string {
	trimmedRegistry := strings.TrimRight(strings.TrimSpace(registry), "/")
	if trimmedRegistry == "" {
		return ""
	}
	rawRepository, _ := splitDeclaredImageName(declaredImageName)
	sanitizedRepository := sanitizeOCIRepositoryPath(rawRepository)
	repositoryKey := strings.Trim(strings.TrimSpace(buildkitcache.RepoKey(run)), "/")
	rawTag := ""
	if run != nil {
		rawTag = strings.TrimSpace(run.Spec.Repo.Commit)
		if rawTag == "" {
			rawTag = run.Name
		}
	}
	tag := sanitizeOCITag(rawTag)
	if repositoryKey != "" {
		return fmt.Sprintf("%s/eval-images/%s/%s:%s", trimmedRegistry, repositoryKey, sanitizedRepository, tag)
	}
	return fmt.Sprintf("%s/eval-images/%s:%s", trimmedRegistry, sanitizedRepository, tag)
}

func imageRegistryHostname(registry string) string {
	trimmed := strings.TrimSpace(registry)
	if trimmed == "" {
		return ""
	}
	hostPort := trimmed
	if slashIndex := strings.Index(hostPort, "/"); slashIndex >= 0 {
		hostPort = hostPort[:slashIndex]
	}
	hostPort = strings.TrimSpace(hostPort)
	if hostPort == "" {
		return ""
	}
	if strings.HasPrefix(hostPort, "[") {
		if endBracket := strings.Index(hostPort, "]"); endBracket > 1 {
			return strings.ToLower(hostPort[1:endBracket])
		}
		return ""
	}
	if colonIndex := strings.LastIndex(hostPort, ":"); colonIndex > 0 {
		return strings.ToLower(hostPort[:colonIndex])
	}
	return strings.ToLower(hostPort)
}

func (r *RunReconciler) resolveImageRegistry(run *v1alpha1.Run) (registry string, isInClusterRepoRegistry bool) {
	r.cfgMu.RLock()
	configuredRegistry := strings.TrimRight(strings.TrimSpace(r.Config.ImageRegistry), "/")
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()

	if configuredRegistry != "" {
		return configuredRegistry, false
	}
	if host := servicePortalOptions.RegistryServicePortalHostForRun(run); host != "" {
		return host, true
	}
	return "", false
}

func (r *RunReconciler) resolvedManifestImages(run *v1alpha1.Run, manifest *v1alpha1.Manifest) map[string]string {
	if manifest == nil || len(manifest.Images) == 0 {
		return nil
	}
	registry, _ := r.resolveImageRegistry(run)
	if registry == "" {
		return nil
	}
	resolved := make(map[string]string, len(manifest.Images))
	for _, image := range manifest.Images {
		if image.Name != "" {
			resolved[image.Name] = resolvedManifestImageReference(registry, run, image.Name)
		}
	}
	return resolved
}

func resolveDeclaredImage(imageName string, resolved map[string]string) string {
	if len(resolved) == 0 {
		return imageName
	}
	if built, ok := resolved[strings.TrimSpace(imageName)]; ok && built != "" {
		return built
	}
	return imageName
}

func resolvedImagesSubset(imageNames []string, resolved map[string]string) map[string]string {
	if len(imageNames) == 0 || len(resolved) == 0 {
		return nil
	}
	subset := make(map[string]string, len(imageNames))
	for _, imageName := range imageNames {
		if built, ok := resolved[imageName]; ok && built != "" {
			subset[imageName] = built
		}
	}
	if len(subset) == 0 {
		return nil
	}
	return subset
}

func (r *RunReconciler) resolvePrebuildSpec(
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	prebuildName string,
) (v1alpha1.ManifestPrebuild, bool, error) {
	if manifest == nil {
		return v1alpha1.ManifestPrebuild{}, false, fmt.Errorf("prebuild %q not found in manifest", prebuildName)
	}
	if manifestPrebuild, exists := manifest.Prebuilds[prebuildName]; exists {
		if err := validatePrebuildExecutionSpec(prebuildName, manifestPrebuild); err != nil {
			return v1alpha1.ManifestPrebuild{}, false, err
		}
		manifestPrebuild.Image = resolveDeclaredImage(manifestPrebuild.Image, r.resolvedManifestImages(run, manifest))
		return manifestPrebuild, false, nil
	}
	if manifestImage, exists := manifestImageByPrebuildName(manifest)[prebuildName]; exists {
		if err := discovery.ValidateManifestImage(manifestImage); err != nil {
			return v1alpha1.ManifestPrebuild{}, true, err
		}
		registry, _ := r.resolveImageRegistry(run)
		if registry == "" {
			return v1alpha1.ManifestPrebuild{}, true, fmt.Errorf("no image registry configured: enable registryServicePortalEnabled or set imageRegistry to build manifest images")
		}
		targetImage := resolvedManifestImageReference(registry, run, manifestImage.Name)
		timeoutSeconds := manifestImage.TimeoutSeconds
		if timeoutSeconds == 0 {
			timeoutSeconds = defaultImageBuildTimeoutSeconds
		}
		return v1alpha1.ManifestPrebuild{
			Image:          discovery.DockerInDockerImage,
			Command:        discovery.BuildImageBuildCommand(manifestImage, targetImage),
			TimeoutSeconds: timeoutSeconds,
			Resources: []v1alpha1.ManifestResource{
				{Type: v1alpha1.ResourceTypeSandbox},
				{Type: v1alpha1.ResourceTypeDocker},
			},
		}, true, nil
	}
	return v1alpha1.ManifestPrebuild{}, false, fmt.Errorf("prebuild %q not found in manifest", prebuildName)
}
