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
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const (
	syntheticImagePrebuildPrefix       = "image:"
	syntheticScopedImagePrebuildPrefix = "image:spec-"
	scopedImageRepositoryPrefix        = "spec-"
	defaultImageBuildTimeoutSeconds    = int32(600)
	defaultRegistryProbeTimeout        = 10 * time.Second
)

type plannedManifestImageBuild struct {
	prebuildName string
	imageKey     string
	spec         v1alpha1.ManifestImageBuild
}

type scopedImageSelection struct {
	primaryPrebuild   string
	namedPrebuilds    map[string]string
	requiredPrebuilds []string
}

// manifestImageCatalog resolves top-level Manifest.Images alongside per-eval and per-evalSet
// imageBuild / imageBuilds declarations into deterministic synthetic Prebuild entries.
// Every identifier depends solely on the manifest specification so subset selection and
// pre-start eval failures never rename or invalidate builds.
type manifestImageCatalog struct {
	topLevelByName       map[string]string
	buildsByPrebuildName map[string]plannedManifestImageBuild
	evals                map[string]scopedImageSelection
	evalSets             map[string]scopedImageSelection
}

func newManifestImageCatalog() *manifestImageCatalog {
	return &manifestImageCatalog{
		topLevelByName:       make(map[string]string),
		buildsByPrebuildName: make(map[string]plannedManifestImageBuild),
		evals:                make(map[string]scopedImageSelection),
		evalSets:             make(map[string]scopedImageSelection),
	}
}

// syntheticImagePrebuildName returns a deterministic, path-safe prebuild name for a declared
// top-level Manifest.Images entry. User prebuilds are DNS-1123 labels (cannot contain ':'), so
// the "image:" prefix guarantees non-collision while satisfying artifacts.ValidateSafeComponent.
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

// syntheticScopedImagePrebuildName returns a stable, spec-addressed synthetic prebuild name
// for per-eval or per-evalSet image builds. Identical build specs across evals, evalSets, or
// different Run subsets always map to the same prebuild name and registry image tag.
func syntheticScopedImagePrebuildName(spec v1alpha1.ManifestImageBuild) string {
	return syntheticScopedImagePrebuildPrefix + discovery.ImageBuildSpecFingerprint(spec)
}

func (catalog *manifestImageCatalog) registerScopedBuild(spec v1alpha1.ManifestImageBuild) string {
	fingerprint := discovery.ImageBuildSpecFingerprint(spec)
	prebuildName := syntheticScopedImagePrebuildName(spec)
	if existing, exists := catalog.buildsByPrebuildName[prebuildName]; exists {
		if spec.TimeoutSeconds > existing.spec.TimeoutSeconds {
			existing.spec.TimeoutSeconds = spec.TimeoutSeconds
			catalog.buildsByPrebuildName[prebuildName] = existing
		}
		return prebuildName
	}
	catalog.buildsByPrebuildName[prebuildName] = plannedManifestImageBuild{
		prebuildName: prebuildName,
		imageKey:     scopedImageRepositoryPrefix + fingerprint,
		spec:         *spec.DeepCopy(),
	}
	return prebuildName
}

func indexScopedImages(images []v1alpha1.ManifestImage) map[string]v1alpha1.ManifestImage {
	if len(images) == 0 {
		return nil
	}
	indexed := make(map[string]v1alpha1.ManifestImage, len(images))
	for _, image := range images {
		if image.Name != "" {
			indexed[image.Name] = image
		}
	}
	return indexed
}

func buildManifestImageCatalog(manifest *v1alpha1.Manifest) *manifestImageCatalog {
	catalog := newManifestImageCatalog()
	if manifest == nil {
		return catalog
	}

	catalog.registerTopLevelImages(manifest.Images)

	evalSetsByName := make(map[string]*v1alpha1.ManifestEvalSet, len(manifest.EvalSets))
	evalSetScopedImages := make(map[string]map[string]v1alpha1.ManifestImage, len(manifest.EvalSets))
	for index := range manifest.EvalSets {
		evalSet := &manifest.EvalSets[index]
		evalSetsByName[evalSet.Name] = evalSet
		evalSetScopedImages[evalSet.Name] = indexScopedImages(evalSet.ImageBuilds)
		catalog.collectEvalSetImages(*evalSet, evalSetScopedImages[evalSet.Name])
	}

	for _, eval := range manifest.Evals {
		var evalSet *v1alpha1.ManifestEvalSet
		var setScoped map[string]v1alpha1.ManifestImage
		if eval.EvalSet != "" {
			evalSet = evalSetsByName[eval.EvalSet]
			setScoped = evalSetScopedImages[eval.EvalSet]
		}
		catalog.collectEvalImages(manifest, eval, evalSet, setScoped)
	}

	return catalog
}

func (catalog *manifestImageCatalog) registerTopLevelImages(images []v1alpha1.ManifestImage) {
	for _, image := range images {
		prebuildName := syntheticImagePrebuildName(image.Name)
		if prebuildName == "" {
			continue
		}
		catalog.topLevelByName[image.Name] = prebuildName
		catalog.buildsByPrebuildName[prebuildName] = plannedManifestImageBuild{
			prebuildName: prebuildName,
			imageKey:     image.Name,
			spec:         *image.ManifestImageBuild.DeepCopy(),
		}
	}
}

func (catalog *manifestImageCatalog) resolveNamedImage(
	imageName string,
	evalScoped map[string]v1alpha1.ManifestImage,
	evalSetScoped map[string]v1alpha1.ManifestImage,
) string {
	trimmed := strings.TrimSpace(imageName)
	if trimmed == "" {
		return ""
	}
	if scoped, exists := evalScoped[trimmed]; exists {
		return catalog.registerScopedBuild(scoped.ManifestImageBuild)
	}
	if scoped, exists := evalSetScoped[trimmed]; exists {
		return catalog.registerScopedBuild(scoped.ManifestImageBuild)
	}
	if topLevelPrebuild, exists := catalog.topLevelByName[trimmed]; exists {
		return topLevelPrebuild
	}
	return ""
}

func (catalog *manifestImageCatalog) collectEvalSetImages(
	evalSet v1alpha1.ManifestEvalSet,
	evalSetScoped map[string]v1alpha1.ManifestImage,
) {
	named := make(map[string]string)
	for _, scopedImage := range evalSet.ImageBuilds {
		if scopedImage.Name != "" {
			named[scopedImage.Name] = catalog.registerScopedBuild(scopedImage.ManifestImageBuild)
		}
	}
	for _, imageName := range evalSet.Images {
		if prebuildName := catalog.resolveNamedImage(imageName, nil, evalSetScoped); prebuildName != "" {
			named[strings.TrimSpace(imageName)] = prebuildName
		}
	}

	var primaryPrebuild string
	if evalSet.ImageBuild != nil {
		primaryPrebuild = catalog.registerScopedBuild(*evalSet.ImageBuild)
	} else if trimmedImage := strings.TrimSpace(evalSet.Image); trimmedImage != "" {
		// Keep evalSet.Image in primaryPrebuild/requiredPrebuilds only (not namedPrebuilds) so evals
		// that override evalSet.Image do not inherit an unused build or EVAL_IMAGES entry.
		primaryPrebuild = catalog.resolveNamedImage(trimmedImage, nil, evalSetScoped)
	}

	required := collectRequiredPrebuilds(primaryPrebuild, named)
	if primaryPrebuild != "" || len(named) > 0 || len(required) > 0 {
		catalog.evalSets[evalSet.Name] = scopedImageSelection{
			primaryPrebuild:   primaryPrebuild,
			namedPrebuilds:    nonEmptyMap(named),
			requiredPrebuilds: required,
		}
	}
}

func (catalog *manifestImageCatalog) collectEvalImages(
	manifest *v1alpha1.Manifest,
	eval v1alpha1.ManifestEval,
	evalSet *v1alpha1.ManifestEvalSet,
	evalSetScoped map[string]v1alpha1.ManifestImage,
) {
	evalScoped := indexScopedImages(eval.ImageBuilds)
	named := make(map[string]string)

	// Build the final named map in lexical override order first (evalSet -> eval.imageBuilds -> eval.images -> eval.image)
	// so shadowed evalSet.imageBuilds entries are excluded from requiredPrebuilds.
	if evalSet != nil {
		maps.Copy(named, catalog.evalSets[evalSet.Name].namedPrebuilds)
	}
	for _, scopedImage := range eval.ImageBuilds {
		if scopedImage.Name != "" {
			named[scopedImage.Name] = catalog.registerScopedBuild(scopedImage.ManifestImageBuild)
		}
	}
	for _, imageName := range eval.Images {
		if prebuildName := catalog.resolveNamedImage(imageName, evalScoped, evalSetScoped); prebuildName != "" {
			named[strings.TrimSpace(imageName)] = prebuildName
		}
	}

	var primaryPrebuild string
	if eval.ImageBuild != nil {
		primaryPrebuild = catalog.registerScopedBuild(*eval.ImageBuild)
	} else if trimmedImage := strings.TrimSpace(eval.Image); trimmedImage != "" {
		if prebuildName := catalog.resolveNamedImage(trimmedImage, evalScoped, evalSetScoped); prebuildName != "" {
			primaryPrebuild = prebuildName
			named[trimmedImage] = prebuildName
		}
	}

	extraRequired := make([]string, 0, 2)
	for _, prebuildName := range []string{eval.Prebuild, evalSetPrebuildName(evalSet)} {
		if prebuildName == "" {
			continue
		}
		if prebuild, exists := manifest.Prebuilds[prebuildName]; exists {
			if imagePrebuild := catalog.topLevelByName[strings.TrimSpace(prebuild.Image)]; imagePrebuild != "" {
				extraRequired = append(extraRequired, imagePrebuild)
			}
		}
	}

	required := collectRequiredPrebuilds(primaryPrebuild, named, extraRequired...)
	if primaryPrebuild != "" || len(named) > 0 || len(required) > 0 {
		catalog.evals[eval.ID] = scopedImageSelection{
			primaryPrebuild:   primaryPrebuild,
			namedPrebuilds:    nonEmptyMap(named),
			requiredPrebuilds: required,
		}
	}
}

func evalSetPrebuildName(evalSet *v1alpha1.ManifestEvalSet) string {
	if evalSet == nil {
		return ""
	}
	return evalSet.Prebuild
}

func nonEmptyMap(entries map[string]string) map[string]string {
	if len(entries) == 0 {
		return nil
	}
	return entries
}

func collectRequiredPrebuilds(primaryPrebuild string, named map[string]string, extra ...string) []string {
	required := make(map[string]struct{}, len(named)+len(extra)+1)
	if primaryPrebuild != "" {
		required[primaryPrebuild] = struct{}{}
	}
	for _, prebuildName := range named {
		if prebuildName != "" {
			required[prebuildName] = struct{}{}
		}
	}
	for _, prebuildName := range extra {
		if prebuildName != "" {
			required[prebuildName] = struct{}{}
		}
	}
	if len(required) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(required))
}

// evalPrebuildsByID returns the deduplicated, sorted list of prebuild names (both explicit
// user prebuilds and synthetic image prebuilds) that each eval depends on.
func evalPrebuildsByID(manifest *v1alpha1.Manifest) map[string][]string {
	if manifest == nil {
		return nil
	}
	catalog := buildManifestImageCatalog(manifest)
	return evalPrebuildsByIDFromCatalog(manifest, catalog)
}

func evalPrebuildsByIDFromCatalog(manifest *v1alpha1.Manifest, catalog *manifestImageCatalog) map[string][]string {
	if manifest == nil {
		return nil
	}
	evalSetsByName := make(map[string]*v1alpha1.ManifestEvalSet, len(manifest.EvalSets))
	for index := range manifest.EvalSets {
		evalSetsByName[manifest.EvalSets[index].Name] = &manifest.EvalSets[index]
	}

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
		for _, imagePrebuild := range catalog.evals[eval.ID].requiredPrebuilds {
			needed[imagePrebuild] = struct{}{}
		}
		if len(needed) == 0 {
			continue
		}
		prebuildsByEval[eval.ID] = slices.Sorted(maps.Keys(needed))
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

func activeEvalSetImagePrebuilds(
	evals []v1alpha1.EvalStatus,
	plan *evalSetPlan,
	evalSet v1alpha1.ManifestEvalSet,
) []string {
	if plan == nil || plan.imageCatalog == nil {
		return nil
	}
	needed := make(map[string]struct{})
	for _, prebuildName := range plan.imageCatalog.evalSets[evalSet.Name].requiredPrebuilds {
		needed[prebuildName] = struct{}{}
	}
	for _, evalStatus := range evals {
		if evalStatus.Phase != v1alpha1.EvalPhasePending && evalStatus.Phase != v1alpha1.EvalPhaseRunning {
			continue
		}
		if plan.pooledTaskSetByTaskID[evalStatus.ID] != evalSet.Name {
			continue
		}
		for _, prebuildName := range plan.imageCatalog.evals[evalStatus.ID].requiredPrebuilds {
			needed[prebuildName] = struct{}{}
		}
	}
	if len(needed) == 0 {
		return nil
	}
	return slices.Sorted(maps.Keys(needed))
}

func evalSetHasDeclaredImages(plan *evalSetPlan, evalSet v1alpha1.ManifestEvalSet) bool {
	if plan == nil || plan.imageCatalog == nil {
		return false
	}
	if len(plan.imageCatalog.evalSets[evalSet.Name].requiredPrebuilds) > 0 {
		return true
	}
	for evalID, evalSetName := range plan.pooledTaskSetByTaskID {
		if evalSetName == evalSet.Name && len(plan.imageCatalog.evals[evalID].requiredPrebuilds) > 0 {
			return true
		}
	}
	return false
}

func prebuildRequiredImagePrebuild(prebuild v1alpha1.ManifestPrebuild, manifest *v1alpha1.Manifest) string {
	if manifest == nil {
		return ""
	}
	imageName := strings.TrimSpace(prebuild.Image)
	if imageName == "" {
		return ""
	}
	for _, image := range manifest.Images {
		if image.Name == imageName {
			return syntheticImagePrebuildName(imageName)
		}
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

func resolvedManifestImageRepositoryPath(run *v1alpha1.Run, imageKey string) string {
	rawRepository, _ := splitDeclaredImageName(imageKey)
	sanitizedRepository := sanitizeOCIRepositoryPath(rawRepository)
	repositoryKey := strings.Trim(strings.TrimSpace(buildkitcache.RepoKey(run)), "/")
	if repositoryKey != "" {
		return fmt.Sprintf("eval-images/%s/%s", repositoryKey, sanitizedRepository)
	}
	return fmt.Sprintf("eval-images/%s", sanitizedRepository)
}

func resolvedManifestImageTag(run *v1alpha1.Run, prebuildName string) string {
	if run != nil && prebuildName != "" {
		for _, prebuildStatus := range run.Status.Prebuilds {
			if prebuildStatus.Name == prebuildName {
				if imageTag := strings.TrimSpace(prebuildStatus.ImageTag); imageTag != "" {
					return sanitizeOCITag(imageTag)
				}
				break
			}
		}
	}
	rawTag := ""
	if run != nil {
		rawTag = strings.TrimSpace(run.Spec.Repo.Commit)
		if rawTag == "" {
			rawTag = run.Name
		}
	}
	return sanitizeOCITag(rawTag)
}

func resolvedManifestImageReferenceWithTag(registry string, run *v1alpha1.Run, imageKey string, tag string) string {
	trimmedRegistry := strings.TrimRight(strings.TrimSpace(registry), "/")
	if trimmedRegistry == "" {
		return ""
	}
	return fmt.Sprintf("%s/%s:%s", trimmedRegistry, resolvedManifestImageRepositoryPath(run, imageKey), sanitizeOCITag(tag))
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

func (r *RunReconciler) resolvePullImageRegistry(run *v1alpha1.Run) string {
	r.cfgMu.RLock()
	configuredRegistry := strings.TrimRight(strings.TrimSpace(r.Config.ImageRegistry), "/")
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()

	if configuredRegistry != "" {
		return configuredRegistry
	}
	return servicePortalOptions.RegistryPullProxyPrefixForRun(run)
}

func (r *RunReconciler) resolvedBuildReference(run *v1alpha1.Run, catalog *manifestImageCatalog, prebuildName string) string {
	if catalog == nil || prebuildName == "" {
		return ""
	}
	build, exists := catalog.buildsByPrebuildName[prebuildName]
	if !exists {
		return ""
	}
	registry, _ := r.resolveImageRegistry(run)
	if registry == "" {
		return ""
	}
	return resolvedManifestImageReferenceWithTag(registry, run, build.imageKey, resolvedManifestImageTag(run, prebuildName))
}

func (r *RunReconciler) resolvedPullReference(run *v1alpha1.Run, catalog *manifestImageCatalog, prebuildName string) string {
	if catalog == nil || prebuildName == "" {
		return ""
	}
	build, exists := catalog.buildsByPrebuildName[prebuildName]
	if !exists {
		return ""
	}
	pullRegistry := r.resolvePullImageRegistry(run)
	if pullRegistry == "" {
		return ""
	}
	return resolvedManifestImageReferenceWithTag(pullRegistry, run, build.imageKey, resolvedManifestImageTag(run, prebuildName))
}

func (r *RunReconciler) populateImageBuildContentTags(
	ctx context.Context,
	run *v1alpha1.Run,
	prebuilds []v1alpha1.PrebuildStatus,
	manifest *v1alpha1.Manifest,
	sandboxClient sandboxclient.Client,
) {
	if run == nil || manifest == nil || sandboxClient == nil || len(prebuilds) == 0 {
		return
	}
	if _, isInClusterRepoRegistry := r.resolveImageRegistry(run); !isInClusterRepoRegistry {
		return
	}

	catalog := buildManifestImageCatalog(manifest)
	var inputs []discovery.ImageBuildContentInput
	prebuildIndices := make(map[string]int, len(prebuilds))
	for index := range prebuilds {
		prebuild := prebuilds[index]
		if prebuild.Phase != v1alpha1.PrebuildPhasePending {
			continue
		}
		plannedBuild, exists := catalog.buildsByPrebuildName[prebuild.Name]
		if !exists {
			continue
		}
		prebuildIndices[prebuild.Name] = index
		inputs = append(inputs, discovery.ImageBuildContentInput{
			Key:        prebuild.Name,
			Context:    plannedBuild.spec.Context,
			Dockerfile: plannedBuild.spec.Dockerfile,
		})
	}
	if len(inputs) == 0 {
		return
	}

	logger := log.FromContext(ctx).WithValues("run", run.Name)
	stepContext, stepCancel := r.stepContext(ctx, run.Status.DiscoveryDeadline, r.discoveryStepTimeout())
	executeResult, executeErr := sandboxClient.Execute(stepContext, sandboxclient.ProcessConfig{
		Command: discovery.BuildImageBuildGitHashCommand(inputs),
		Cwd:     "repo",
	})
	stepCancel()
	if executeErr != nil || executeResult == nil || executeResult.ExitCode != 0 {
		logger.Info("Failed to compute image build content hashes during discovery; falling back to commit tags",
			"error", executeErr,
		)
		return
	}

	hashesByPrebuild := discovery.ParseImageBuildGitHashes(executeResult.Stdout, inputs)
	for prebuildName, gitHashes := range hashesByPrebuild {
		plannedBuild := catalog.buildsByPrebuildName[prebuildName]
		if contentTag := discovery.ImageBuildContentTag(plannedBuild.spec, gitHashes); contentTag != "" {
			prebuilds[prebuildIndices[prebuildName]].ImageTag = contentTag
		}
	}
}

func (r *RunReconciler) hasContentAddressedRegistryImage(
	ctx context.Context,
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	prebuildStatus v1alpha1.PrebuildStatus,
) (bool, error) {
	imageTag := strings.TrimSpace(prebuildStatus.ImageTag)
	if imageTag == "" || run == nil || manifest == nil {
		return false, nil
	}
	catalog := buildManifestImageCatalog(manifest)
	plannedBuild, exists := catalog.buildsByPrebuildName[prebuildStatus.Name]
	if !exists {
		return false, nil
	}

	r.cfgMu.RLock()
	servicePortalOptions := r.Config.ServicePortal
	r.cfgMu.RUnlock()

	backendURL := registryportal.BackendURL(buildkitcache.RepoKey(run), servicePortalOptions.EffectiveServicePortalsNamespace())
	if backendURL == "" {
		return false, nil
	}
	repositoryPath := resolvedManifestImageRepositoryPath(run, plannedBuild.imageKey)
	probeContext, probeCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, defaultRegistryProbeTimeout)
	defer probeCancel()
	return registryportal.ManifestExists(probeContext, r.RegistryHTTPClient, backendURL, repositoryPath, sanitizeOCITag(imageTag))
}

func (r *RunReconciler) resolveEvalSandboxImages(
	run *v1alpha1.Run,
	catalog *manifestImageCatalog,
	manifestEval *v1alpha1.ManifestEval,
) (containerImage string, resolvedNamed map[string]string) {
	if manifestEval == nil {
		return "", nil
	}
	containerImage = manifestEval.Image
	if catalog == nil {
		return containerImage, nil
	}
	selection := catalog.evals[manifestEval.ID]
	if selection.primaryPrebuild != "" {
		if resolved := r.resolvedPullReference(run, catalog, selection.primaryPrebuild); resolved != "" {
			containerImage = resolved
		}
	}
	if len(selection.namedPrebuilds) > 0 {
		resolvedNamed = make(map[string]string, len(selection.namedPrebuilds))
		for imageName, prebuildName := range selection.namedPrebuilds {
			if resolved := r.resolvedBuildReference(run, catalog, prebuildName); resolved != "" {
				resolvedNamed[imageName] = resolved
			}
		}
		if len(resolvedNamed) == 0 {
			resolvedNamed = nil
		}
	}
	return containerImage, resolvedNamed
}

func (r *RunReconciler) resolveEvalSetSandboxImages(
	run *v1alpha1.Run,
	evals []v1alpha1.EvalStatus,
	plan *evalSetPlan,
	evalSet v1alpha1.ManifestEvalSet,
) (containerImage string, resolvedNamed map[string]string) {
	containerImage = evalSet.Image
	if plan == nil || plan.imageCatalog == nil {
		return containerImage, nil
	}
	catalog := plan.imageCatalog
	evalSetSelection := catalog.evalSets[evalSet.Name]
	if evalSetSelection.primaryPrebuild != "" {
		if resolved := r.resolvedPullReference(run, catalog, evalSetSelection.primaryPrebuild); resolved != "" {
			containerImage = resolved
		}
	}

	namedPrebuilds := make(map[string]string)
	maps.Copy(namedPrebuilds, evalSetSelection.namedPrebuilds)
	if trimmedImage := strings.TrimSpace(evalSet.Image); trimmedImage != "" && evalSetSelection.primaryPrebuild != "" {
		namedPrebuilds[trimmedImage] = evalSetSelection.primaryPrebuild
	}
	for _, evalStatus := range evals {
		if evalStatus.Phase != v1alpha1.EvalPhasePending && evalStatus.Phase != v1alpha1.EvalPhaseRunning {
			continue
		}
		if plan.pooledTaskSetByTaskID[evalStatus.ID] != evalSet.Name {
			continue
		}
		maps.Copy(namedPrebuilds, catalog.evals[evalStatus.ID].namedPrebuilds)
	}
	if len(namedPrebuilds) > 0 {
		resolvedNamed = make(map[string]string, len(namedPrebuilds))
		for imageName, prebuildName := range namedPrebuilds {
			if resolved := r.resolvedBuildReference(run, catalog, prebuildName); resolved != "" {
				resolvedNamed[imageName] = resolved
			}
		}
		if len(resolvedNamed) == 0 {
			resolvedNamed = nil
		}
	}
	return containerImage, resolvedNamed
}

func (r *RunReconciler) resolvePrebuildSpec(
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	prebuildName string,
) (v1alpha1.ManifestPrebuild, bool, error) {
	if manifest == nil {
		return v1alpha1.ManifestPrebuild{}, false, fmt.Errorf("prebuild %q not found in manifest", prebuildName)
	}
	catalog := buildManifestImageCatalog(manifest)
	if manifestPrebuild, exists := manifest.Prebuilds[prebuildName]; exists {
		if err := validatePrebuildExecutionSpec(prebuildName, manifestPrebuild); err != nil {
			return v1alpha1.ManifestPrebuild{}, false, err
		}
		if topPrebuild := catalog.topLevelByName[strings.TrimSpace(manifestPrebuild.Image)]; topPrebuild != "" {
			if resolved := r.resolvedPullReference(run, catalog, topPrebuild); resolved != "" {
				manifestPrebuild.Image = resolved
			}
		}
		return manifestPrebuild, false, nil
	}
	if plannedBuild, exists := catalog.buildsByPrebuildName[prebuildName]; exists {
		if err := discovery.ValidateManifestImageBuild(fmt.Sprintf("image %q", plannedBuild.imageKey), plannedBuild.spec); err != nil {
			return v1alpha1.ManifestPrebuild{}, true, err
		}
		registry, _ := r.resolveImageRegistry(run)
		if registry == "" {
			return v1alpha1.ManifestPrebuild{}, true, fmt.Errorf("no image registry configured: enable registryServicePortalEnabled or set imageRegistry to build manifest images")
		}
		targetImage := resolvedManifestImageReferenceWithTag(registry, run, plannedBuild.imageKey, resolvedManifestImageTag(run, prebuildName))
		timeoutSeconds := plannedBuild.spec.TimeoutSeconds
		if timeoutSeconds == 0 {
			timeoutSeconds = defaultImageBuildTimeoutSeconds
		}
		return v1alpha1.ManifestPrebuild{
			Image:          discovery.DockerInDockerImage,
			Command:        discovery.BuildImageBuildCommand(plannedBuild.spec, targetImage),
			TimeoutSeconds: timeoutSeconds,
			Resources: []v1alpha1.ManifestResource{
				{Type: v1alpha1.ResourceTypeSandbox},
				{Type: v1alpha1.ResourceTypeDocker},
			},
		}, true, nil
	}
	return v1alpha1.ManifestPrebuild{}, false, fmt.Errorf("prebuild %q not found in manifest", prebuildName)
}
