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
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

func runManifestLinks(ref RepoRef, namespace, linkNamespace, runName string) (string, string) {
	if ref.Host != "" {
		return repoLink(ref, fmt.Sprintf("/runs/%s/manifest", runName), linkNamespace),
			repoLink(ref, fmt.Sprintf("/runs/%s/manifest.json", runName), linkNamespace)
	}
	return BuildRunManifestLink(namespace, runName), BuildRunManifestRawLink(namespace, runName)
}

func formatManifestJSON(data []byte) string {
	var formatted bytes.Buffer
	if err := json.Indent(&formatted, data, "", "  "); err != nil {
		return string(data)
	}
	return formatted.String()
}

func (s *Server) legacyRunManifestHandler(raw bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.serveLegacyRunManifest(w, r, raw)
	}
}

func (s *Server) repoRunManifestHandler(raw bool) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		s.serveRepoRunManifest(w, r, raw)
	}
}

func (s *Server) getRunOrWriteError(w http.ResponseWriter, r *http.Request, namespace, runName string) (*v1alpha1.Run, bool) {
	var run v1alpha1.Run
	if err := s.readerFor(namespace).Get(r.Context(), types.NamespacedName{Namespace: namespace, Name: runName}, &run); err != nil {
		if apierrors.IsNotFound(err) {
			httpError(w, http.StatusNotFound, "run not found", "", nil)
			return nil, false
		}
		if apierrors.IsForbidden(err) {
			httpError(w, http.StatusForbidden, "forbidden: access to run denied", fmt.Sprintf("access to run %s/%s denied", namespace, runName), err)
			return nil, false
		}
		httpError(w, http.StatusInternalServerError, "failed to get run", fmt.Sprintf("failed to get run %s/%s", namespace, runName), err)
		return nil, false
	}
	return &run, true
}

func (s *Server) serveLegacyRunManifest(w http.ResponseWriter, r *http.Request, raw bool) {
	namespace := r.PathValue("namespace")
	runName := r.PathValue("name")
	if !isValidNamespace(namespace) || !isValidResourceName(runName) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid route params: namespace=%q name=%q", namespace, runName), nil)
		return
	}
	run, ok := s.getRunOrWriteError(w, r, namespace, runName)
	if !ok {
		return
	}

	ref, hasRef := targetRepoRef(run)
	if !hasRef || ref.IsZero() {
		ref, hasRef = runRepoRef(run)
	}
	if hasRef && !ref.IsZero() {
		suffix := "/manifest"
		if raw {
			suffix = "/manifest.json"
		}
		http.Redirect(w, r, s.redirectURLWithQuery(ref.Path()+"/runs/"+runName+suffix, r, namespace), http.StatusPermanentRedirect)
		return
	}

	s.renderRunManifest(w, r, run, namespace, RepoRef{}, raw)
}

func (s *Server) serveRepoRunManifest(w http.ResponseWriter, r *http.Request, raw bool) {
	ref, ok := s.parseRouteRepo(r)
	if !ok {
		httpError(w, http.StatusNotFound, "not found", "invalid repo route params", nil)
		return
	}
	runName := r.PathValue("name")
	if !isValidResourceName(runName) {
		httpError(w, http.StatusBadRequest, "invalid route params", fmt.Sprintf("invalid run name: %q", runName), nil)
		return
	}
	namespace, err := s.namespaceFor(r)
	if err != nil {
		httpError(w, http.StatusBadRequest, "invalid namespace", "invalid namespace query param", err)
		return
	}

	run, ok := s.getRunOrWriteError(w, r, namespace, runName)
	if !ok {
		return
	}

	runBelongs := runBelongsToRepo(run, ref)
	if !runBelongs {
		var comparisonList v1alpha1.ComparisonList
		if err := s.readerFor(namespace).List(r.Context(), &comparisonList, client.InNamespace(namespace)); err != nil {
			scoped.Log(r.Context()).Error(err, "failed to list comparisons for run repo fallback", "namespace", namespace)
		}
		runBelongs = runBelongsToRepo(run, ref, comparisonList.Items...)
	}
	if !runBelongs {
		httpError(w, http.StatusNotFound, "run not found", fmt.Sprintf("run %s/%s does not belong to repo %s", namespace, runName, ref), nil)
		return
	}

	s.renderRunManifest(w, r, run, namespace, ref, raw)
}

type manifestLoadResult struct {
	data             []byte
	httpStatus       int
	rawMessage       string
	htmlMessage      string
	isStorageError   bool
	isPathValidation bool
}

func (s *Server) loadRunManifest(ctx context.Context, run *v1alpha1.Run, namespace, manifestPath string) manifestLoadResult {
	if !s.hasArtifactStorage() {
		return manifestLoadResult{
			httpStatus:     http.StatusServiceUnavailable,
			rawMessage:     "artifact storage is not configured",
			htmlMessage:    "artifact storage is not configured for the UI; set artifactBucket or artifactDir in eval-runner-config",
			isStorageError: true,
		}
	}
	if statusCode, message := s.validateRunArtifactPath(run.Name, run.Spec.Repo.Commit, manifestPath, "manifest path"); statusCode != 0 {
		return manifestLoadResult{
			httpStatus:       statusCode,
			rawMessage:       message,
			isPathValidation: true,
		}
	}

	data, err := s.artifactSink.Load(ctx, manifestPath)
	if err != nil {
		return mapManifestLoadError(ctx, err, namespace, run.Name, manifestPath)
	}
	if int64(len(data)) > artifacts.DefaultMaxLoadBytes {
		return manifestLoadResult{
			httpStatus:  http.StatusRequestEntityTooLarge,
			rawMessage:  "manifest exceeds maximum size limit",
			htmlMessage: "The discovered manifest exceeds the maximum display size limit.",
		}
	}
	return manifestLoadResult{data: data}
}

func mapManifestLoadError(ctx context.Context, err error, namespace, runName, manifestPath string) manifestLoadResult {
	var tooLargeError *artifacts.ArtifactTooLargeError
	switch {
	case artifacts.IsNotFound(err):
		return manifestLoadResult{
			httpStatus:  http.StatusNotFound,
			rawMessage:  "manifest not found in artifact storage",
			htmlMessage: "The discovered manifest was not found in artifact storage.",
		}
	case errors.As(err, &tooLargeError) || strings.Contains(err.Error(), "exceeds maximum load size"):
		return manifestLoadResult{
			httpStatus:  http.StatusRequestEntityTooLarge,
			rawMessage:  "manifest exceeds maximum size limit",
			htmlMessage: "The discovered manifest exceeds the maximum display size limit.",
		}
	default:
		scoped.Log(ctx).Error(err, "storage error loading manifest", "path", manifestPath, "namespace", namespace, "run", runName)
		return manifestLoadResult{
			httpStatus:  http.StatusBadGateway,
			rawMessage:  "artifact storage unavailable; see UI logs",
			htmlMessage: "Artifact storage is currently unavailable; see UI logs.",
		}
	}
}

func writeRawManifest(w http.ResponseWriter, r *http.Request, namespace, runName string, data []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	if disposition := mime.FormatMediaType("inline", map[string]string{"filename": "manifest.json"}); disposition != "" {
		w.Header().Set("Content-Disposition", disposition)
	}
	w.Header().Set("Content-Length", strconv.Itoa(len(data)))
	w.WriteHeader(http.StatusOK)
	if _, writeErr := w.Write(data); writeErr != nil {
		scoped.Log(r.Context()).Error(writeErr, "error writing manifest", "namespace", namespace, "run", runName)
	}
}

func (s *Server) renderRunManifest(w http.ResponseWriter, r *http.Request, run *v1alpha1.Run, namespace string, ref RepoRef, raw bool) {
	if run.Status.Discovery == nil || run.Status.Discovery.ManifestPath == "" {
		httpError(w, http.StatusNotFound, "manifest not found for run", "", nil)
		return
	}

	manifestPath := run.Status.Discovery.ManifestPath
	result := s.loadRunManifest(r.Context(), run, namespace, manifestPath)
	if result.isPathValidation {
		httpError(w, result.httpStatus, result.rawMessage, "", nil)
		return
	}
	if raw {
		if result.httpStatus != 0 {
			httpError(w, result.httpStatus, result.rawMessage, "", nil)
			return
		}
		writeRawManifest(w, r, namespace, run.Name, result.data)
		return
	}

	linkNamespace := s.linkNamespace(namespace)
	_, rawManifestLink := runManifestLinks(ref, namespace, linkNamespace, run.Name)
	view := RunManifestView{
		ActiveTab:       NavTabRuns,
		Repo:            ref,
		Namespace:       namespace,
		LinkNamespace:   linkNamespace,
		RunName:         run.Name,
		RunLink:         runLink(ref, run.Name, linkNamespace, namespace),
		Commit:          ShortCommit(run.Spec.Repo.Commit),
		Model:           run.Spec.Model,
		ManifestPath:    manifestPath,
		RawManifestLink: rawManifestLink,
		ArtifactFooter:  FormatArtifactFooter(s.ArtifactSink()),
		Version:         s.cfg.Version,
	}
	switch {
	case result.httpStatus != 0 && result.isStorageError:
		view.StorageMessage = result.htmlMessage
	case result.httpStatus != 0:
		view.LoadErrorMessage = result.htmlMessage
	default:
		view.ManifestJSON = formatManifestJSON(result.data)
	}

	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := tmplRunManifest.Execute(w, view); err != nil {
		httpError(w, http.StatusInternalServerError, "template render error", "template render error", err)
	}
}

// loadParsedRunManifest fetches and parses a Run's discovered manifest for best-effort
// comparison enrichment so callers can degrade gracefully without aborting page rendering.
func (s *Server) loadParsedRunManifest(ctx context.Context, run *v1alpha1.Run, namespace string) (*v1alpha1.Manifest, []byte, bool) {
	if run == nil || run.Status.Discovery == nil || run.Status.Discovery.ManifestPath == "" {
		return nil, nil, false
	}
	manifestPath := run.Status.Discovery.ManifestPath
	result := s.loadRunManifest(ctx, run, namespace, manifestPath)
	if result.httpStatus != 0 {
		if result.httpStatus != http.StatusBadGateway {
			scoped.Log(ctx).Info("skipping manifest", "path", manifestPath, "namespace", namespace, "run", run.Name, "status", result.httpStatus, "reason", result.rawMessage)
		}
		return nil, nil, false
	}
	manifest, err := discovery.ParseManifest(result.data)
	if err != nil {
		scoped.Log(ctx).Error(err, "failed to parse manifest", "path", manifestPath, "namespace", namespace, "run", run.Name)
		return nil, nil, false
	}
	return manifest, result.data, true
}

func (s *Server) backfillRunEvalSets(ctx context.Context, run *v1alpha1.Run, namespace string, rows []RunEvalRow) {
	if !s.hasArtifactStorage() || !slices.ContainsFunc(rows, func(row RunEvalRow) bool { return row.EvalSet == "" }) {
		return
	}
	if manifest, _, ok := s.loadParsedRunManifest(ctx, run, namespace); ok {
		evalSets := manifestEvalSetNames([]*v1alpha1.Manifest{manifest})
		for index := range rows {
			if rows[index].EvalSet == "" {
				rows[index].EvalSet = evalSets[rows[index].ID]
			}
		}
	}
}

// populateComparisonManifestNewEvals loads baseline and candidate manifests to surface unrun
// candidate-only evals beyond the Discovery.EvalIDs cap and backfill missing evalSet metadata.
func (s *Server) populateComparisonManifestNewEvals(ctx context.Context, comparison *v1alpha1.Comparison, baselineRun, candidateRun *v1alpha1.Run, namespace string, view *ComparisonDetailView) map[string]string {
	if !s.hasArtifactStorage() || comparison == nil || view == nil {
		return nil
	}
	var baselineManifest, candidateManifest *v1alpha1.Manifest
	bothHaveManifest := baselineRun != nil && candidateRun != nil &&
		baselineRun.Status.Discovery != nil && candidateRun.Status.Discovery != nil &&
		baselineRun.Status.Discovery.ManifestPath != "" && candidateRun.Status.Discovery.ManifestPath != ""
	sameManifest := bothHaveManifest && (baselineRun.Status.Discovery.ManifestPath == candidateRun.Status.Discovery.ManifestPath ||
		(baselineRun.Status.Discovery.ManifestHash != "" && baselineRun.Status.Discovery.ManifestHash == candidateRun.Status.Discovery.ManifestHash))
	if bothHaveManifest && (view.NewEvalsCount > 0 || !sameManifest) {
		if loadedBaseline, baselineData, ok := s.loadParsedRunManifest(ctx, baselineRun, namespace); ok {
			baselineManifest = loadedBaseline
			if loadedCandidate, candidateData, ok := s.loadParsedRunManifest(ctx, candidateRun, namespace); ok {
				candidateManifest = loadedCandidate
				if view.NewEvalsCount > 0 || !bytes.Equal(baselineData, candidateData) {
					applyComparisonManifestNewEvals(comparison, baselineManifest, candidateManifest, view)
				}
			}
		}
	}
	backfill := func() (map[string]string, bool) {
		evalSets := manifestEvalSetNames([]*v1alpha1.Manifest{baselineManifest, candidateManifest})
		missing := false
		for index := range view.Evals {
			if view.Evals[index].EvalSet == "" {
				view.Evals[index].EvalSet = evalSets[view.Evals[index].ID]
			}
			missing = missing || view.Evals[index].EvalSet == ""
		}
		return evalSets, missing
	}
	evalSets, missing := backfill()
	if missing && candidateManifest == nil {
		if candidateManifest, _, _ = s.loadParsedRunManifest(ctx, candidateRun, namespace); candidateManifest != nil {
			evalSets, missing = backfill()
		}
	}
	if missing && baselineManifest == nil && !sameManifest {
		if baselineManifest, _, _ = s.loadParsedRunManifest(ctx, baselineRun, namespace); baselineManifest != nil {
			evalSets, _ = backfill()
		}
	}
	return evalSets
}
