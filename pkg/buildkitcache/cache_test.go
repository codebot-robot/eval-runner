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

package buildkitcache

import (
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestResolveScope(t *testing.T) {
	const registryHost = "registry-service-portal.eval-runner-service-portals.svc"
	const wantKubeAgentsRepo = registryHost + "/buildkit-cache/gke-labs_kube-agents/kind-images"

	testCases := []struct {
		name         string
		registryHost string
		run          *v1alpha1.Run
		prebuildName string
		wantEnabled  bool
		wantRepo     string
		wantMode     Mode
	}{
		{
			name:         "baseline branch run is read-write",
			registryHost: registryHost,
			run: &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						consumer.LabelTargetRepo: "gke-labs_kube-agents",
						consumer.LabelBranch:     "main",
					},
				},
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
			},
			prebuildName: "kind-images",
			wantEnabled:  true,
			wantRepo:     wantKubeAgentsRepo,
			wantMode:     ModeReadWrite,
		},
		{
			name:         "fork PR run is read-only and targets upstream repo key",
			registryHost: registryHost,
			run: &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						consumer.LabelPR:         "42",
						consumer.LabelTargetRepo: "gke-labs_kube-agents",
						consumer.LabelRepo:       "fork-user_kube-agents",
					},
				},
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/fork-user/kube-agents.git"}},
			},
			prebuildName: "kind-images",
			wantEnabled:  true,
			wantRepo:     wantKubeAgentsRepo,
			wantMode:     ModeReadOnly,
		},
		{
			name:         "manual SSH run normalizes identically to target-repo label",
			registryHost: registryHost,
			run: &v1alpha1.Run{
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "git@github.com:GKE-Labs/Kube-Agents.git"}},
			},
			prebuildName: "kind-images",
			wantEnabled:  true,
			wantRepo:     wantKubeAgentsRepo,
			wantMode:     ModeReadWrite,
		},
		{
			name:         "non-GitHub host includes host prefix for isolation",
			registryHost: registryHost,
			run: &v1alpha1.Run{
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://gitlab.example.com/gke-labs/kube-agents.git"}},
			},
			prebuildName: "kind-images",
			wantEnabled:  true,
			wantRepo:     registryHost + "/buildkit-cache/gitlab.example.com_gke-labs_kube-agents/kind-images",
			wantMode:     ModeReadWrite,
		},
		{
			name:         "empty registry host disables scope",
			registryHost: "",
			run: &v1alpha1.Run{
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
			},
			prebuildName: "kind-images",
			wantEnabled:  false,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			scope := ResolveScope(testCase.registryHost, testCase.run, testCase.prebuildName)
			if scope.IsEnabled() != testCase.wantEnabled {
				t.Fatalf("IsEnabled() = %v, want %v (scope=%+v)", scope.IsEnabled(), testCase.wantEnabled, scope)
			}
			if !testCase.wantEnabled {
				return
			}
			if scope.Repository != testCase.wantRepo {
				t.Errorf("Repository = %q, want %q", scope.Repository, testCase.wantRepo)
			}
			if scope.Mode != testCase.wantMode {
				t.Errorf("Mode = %q, want %q", scope.Mode, testCase.wantMode)
			}
		})
	}
}

func TestRepoKey_SanitizesWithoutCollisions(t *testing.T) {
	keyA := RepoKey(&v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo..a.git"}}})
	keyB := RepoKey(&v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/org/repo__a.git"}}})
	longKey := RepoKey(&v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/very-long-organization-name-example/very-long-repository-name-exceeding-limit.git"}}})

	if !validOCIComponentPattern.MatchString(keyA) || !validOCIComponentPattern.MatchString(keyB) || !validOCIComponentPattern.MatchString(longKey) {
		t.Fatalf("expected valid OCI components, got keyA=%q keyB=%q longKey=%q", keyA, keyB, longKey)
	}
	if keyA == keyB {
		t.Errorf("expected distinct sanitized keys for repo..a vs repo__a, both got %q", keyA)
	}
	if len(longKey) > maxRepoKeyLength {
		t.Errorf("expected longKey length <= %d, got %d (%q)", maxRepoKeyLength, len(longKey), longKey)
	}
}
