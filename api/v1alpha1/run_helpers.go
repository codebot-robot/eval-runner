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

// ConditionTypeDiscovered is the condition type reporting whether discovery succeeded.
const ConditionTypeDiscovered = "Discovered"

// ConditionTypeSuperseded is the condition type reporting that a Run was drained
// because a newer commit superseded it, its pull request was closed or merged,
// or no active open Comparison still references an orphaned PR baseline Run.
const ConditionTypeSuperseded = "Superseded"

// ConditionReasonSupersededByNewerCommit is the reason for ConditionTypeSuperseded when a
// Run was superseded by a newer commit on the same tracked branch or pull request.
const ConditionReasonSupersededByNewerCommit = "SupersededByNewerCommit"

// ConditionReasonOrphanedBaseline is the reason for ConditionTypeSuperseded when a
// consumer-created unbranched PR baseline Run is no longer referenced by any active open Comparison.
const ConditionReasonOrphanedBaseline = "OrphanedBaseline"

// FinalizerDiscoverySandbox is the finalizer placed on Runs to ensure discovery and eval sandboxes are deleted.
const FinalizerDiscoverySandbox = "evalrunner.gke-labs.dev/discovery-sandbox"

// EvalResources describes compute resource requirements and limits for an eval container.
type EvalResources struct {
	// Limits describes the maximum amount of compute resources allowed.
	// +optional
	Limits corev1.ResourceList `json:"limits,omitempty"`
}

// EvalTokens records token usage breakdown for an eval.
type EvalTokens struct {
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
