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
	"bytes"
	"context"
	"errors"
	"os"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"sigs.k8s.io/controller-runtime/pkg/log"
)

const sandboxATIFArtifactName = "trajectory.atif.jsonl"

// sandboxATIFCandidatePaths lists Harbor's standard external-agent trajectory location
// before the generic /out fallback so Harbor-native trajectories take precedence.
var sandboxATIFCandidatePaths = []string{
	"/logs/agent/trajectory.atif.jsonl",
	"/out/trajectory.atif.jsonl",
}

// ingestSandboxATIFTrajectory best-effort ingests an ATIF v2.0 trajectory emitted by an
// external sandbox agent so Harbor reward-only runs still capture trajectories and token
// metrics. Any missing, malformed, oversized, or storage error is logged and ignored so
// optional trajectory ingestion never fails an eval.
func (r *RunReconciler) ingestSandboxATIFTrajectory(ctx context.Context, run *v1alpha1.Run, evalID string, sandboxClient sandboxclient.Client) (*v1alpha1.EvalArtifact, *artifacts.EvalTokens) {
	if sandboxClient == nil || ctx.Err() != nil || r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
		return nil, nil
	}

	logger := log.FromContext(ctx).WithValues("eval", evalID, "run", run.Name)
	stepTimeout := r.taskArtifactStepTimeout()
	maxFileBytes := r.maxTaskArtifactBytes()

	for _, candidatePath := range sandboxATIFCandidatePaths {
		if ctx.Err() != nil || r.isExecutionDeadlineExceeded(run.Status.ExecutionDeadline) {
			return nil, nil
		}

		readContext, readCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, stepTimeout)
		data, readError := readFileWithLimitAndTimeout(readContext, sandboxClient, candidatePath, maxFileBytes)
		readCancel()
		if readError != nil {
			if errors.Is(readError, os.ErrNotExist) {
				continue
			}
			var limitError *discovery.LimitError
			if errors.As(readError, &limitError) {
				logger.Info("Skipping oversized sandbox ATIF trajectory", "path", candidatePath, "limitBytes", maxFileBytes)
				return nil, nil
			}
			logger.Info("Skipping unreadable sandbox ATIF trajectory", "path", candidatePath, "error", readError)
			return nil, nil
		}

		document, parseError := artifacts.ParseATIFTrajectories(bytes.NewReader(data))
		if parseError != nil {
			logger.Info("Skipping malformed sandbox ATIF trajectory", "path", candidatePath, "error", parseError)
			return nil, nil
		}

		metadata := artifacts.RunMetadata{RunName: run.Name, RunNamespace: run.Namespace, EvalID: evalID, Commit: run.Spec.Repo.Commit}
		sinkContext, sinkCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.artifactSinkTimeout())
		storedPath, storeError := artifacts.StoreEvalFileWithTimeout(sinkContext, r.artifactSink(), metadata, sandboxATIFArtifactName, data)
		sinkCancel()
		if storeError != nil {
			logger.Error(storeError, "Failed to store sandbox ATIF trajectory", "path", candidatePath, "storedFilename", sandboxATIFArtifactName)
			return nil, document.Tokens
		}
		if storedPath == "" {
			return nil, document.Tokens
		}

		return &v1alpha1.EvalArtifact{Name: sandboxATIFArtifactName, Path: storedPath, SizeBytes: int64(len(data))}, document.Tokens
	}

	logger.V(1).Info("No sandbox ATIF trajectory found", "paths", sandboxATIFCandidatePaths)
	return nil, nil
}

// mergeEvalArtifacts combines artifacts while keeping the first entry per Name so
// canonical ingested artifacts (such as trajectory.atif.jsonl) are not duplicated when
// the same filename is also captured from /out/logs/.
func mergeEvalArtifacts(primary, secondary []v1alpha1.EvalArtifact) []v1alpha1.EvalArtifact {
	if len(primary) == 0 {
		if len(secondary) == 0 {
			return nil
		}
		return secondary
	}
	if len(secondary) == 0 {
		return primary
	}

	seen := make(map[string]struct{}, len(primary)+len(secondary))
	merged := make([]v1alpha1.EvalArtifact, 0, len(primary)+len(secondary))
	for _, group := range [][]v1alpha1.EvalArtifact{primary, secondary} {
		for _, artifact := range group {
			if _, exists := seen[artifact.Name]; exists {
				continue
			}
			seen[artifact.Name] = struct{}{}
			merged = append(merged, artifact)
		}
	}
	return merged
}
