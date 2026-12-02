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
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
)

func TestValidateManifestReplayRules(t *testing.T) {
	baseManifest := func(replayConfig *v1alpha1.ManifestReplay) *v1alpha1.Manifest {
		return &v1alpha1.Manifest{
			Tasks: []v1alpha1.ManifestTask{
				{ID: "task-1", Spec: "evals/task.py"},
			},
			Replay: replayConfig,
		}
	}

	t.Run("validCustomRulesWithDefaults", func(t *testing.T) {
		manifest := baseManifest(&v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{
					Name:                          "cluster_id",
					Pattern:                       `eval-cluster-[0-9]{6}`,
					RequireAlphanumericBoundaries: true,
				},
				{
					Name:         "project_id",
					Pattern:      `project=([a-z0-9-]+)`,
					CaptureGroup: 1,
				},
			},
		})
		if err := ValidateManifest(manifest); err != nil {
			t.Fatalf("ValidateManifest: %v", err)
		}
	})

	t.Run("validDisableDefaultRules", func(t *testing.T) {
		manifest := baseManifest(&v1alpha1.ManifestReplay{
			DisableDefaultRules: true,
		})
		if err := ValidateManifest(manifest); err != nil {
			t.Fatalf("ValidateManifest: %v", err)
		}
	})

	t.Run("invalidRegexPattern", func(t *testing.T) {
		manifest := baseManifest(&v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{Name: "bad_rule", Pattern: `[unclosed`},
			},
		})
		if err := ValidateManifest(manifest); err == nil {
			t.Fatalf("expected error for invalid regex pattern")
		}
	})

	t.Run("duplicateDefaultRuleName", func(t *testing.T) {
		manifest := baseManifest(&v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{Name: "uuid", Pattern: `custom-uuid-[0-9]+`},
			},
		})
		if err := ValidateManifest(manifest); err == nil {
			t.Fatalf("expected error for duplicate rule name colliding with default uuid rule")
		}
	})

	t.Run("invalidCaptureGroup", func(t *testing.T) {
		manifest := baseManifest(&v1alpha1.ManifestReplay{
			Rules: []v1alpha1.ManifestReplayRule{
				{Name: "group_rule", Pattern: `cluster-[0-9]+`, CaptureGroup: 2},
			},
		})
		if err := ValidateManifest(manifest); err == nil {
			t.Fatalf("expected error for out-of-range capture group")
		}
	})
}
