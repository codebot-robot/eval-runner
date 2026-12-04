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

package registryportal

import (
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/forge"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

func TestServiceName_ValidDNS1035AndCollisionFree(t *testing.T) {
	testCases := []struct {
		name    string
		repoKey string
	}{
		{name: "standard github repo", repoKey: "gke-labs_eval-runner"},
		{name: "non-github host with dots", repoKey: "gitlab.example.com_team_app"},
		{name: "very long repo key", repoKey: strings.Repeat("long-segment-", 8) + "repo"},
		{name: "uppercase mixed", repoKey: "GKE-Labs_Kube-Agents"},
		{name: "symbols only", repoKey: "___"},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			name := ServiceName(testCase.repoKey)
			if name == "" {
				t.Fatalf("ServiceName(%q) returned empty string", testCase.repoKey)
			}
			if errs := validation.IsDNS1035Label(name); len(errs) > 0 {
				t.Errorf("ServiceName(%q) = %q is not a valid DNS-1035 label: %v", testCase.repoKey, name, errs)
			}
		})
	}

	if ServiceName("") != "" {
		t.Errorf("ServiceName(%q) = %q, want empty", "", ServiceName(""))
	}

	// Distinct repos that sanitize to the same hyphenated slug must still have distinct ServiceNames.
	nameA := ServiceName("foo-bar_baz")
	nameB := ServiceName("foo_bar-baz")
	if nameA == nameB {
		t.Errorf("expected distinct service names for foo-bar_baz and foo_bar-baz, both got %q", nameA)
	}

	// Case-insensitive stability.
	if ServiceName("GKE-Labs_Eval-Runner") != ServiceName("gke-labs_eval-runner") {
		t.Errorf("expected case-insensitive ServiceName stability")
	}
}

func TestRepoKeyMatchesBetweenRepoRefAndRun(t *testing.T) {
	testCases := []struct {
		name string
		ref  forge.RepoRef
		run  *v1alpha1.Run
	}{
		{
			name: "github repo via URL",
			ref:  forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"},
			run: &v1alpha1.Run{
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
			},
		},
		{
			name: "github fork PR via target-repo label",
			ref:  forge.RepoRef{Host: "github.com", Owner: "gke-labs", Name: "kube-agents"},
			run: &v1alpha1.Run{
				ObjectMeta: metav1.ObjectMeta{
					Labels: map[string]string{
						consumer.LabelPR:         "42",
						consumer.LabelRepo:       consumer.SanitizeLabelValue("fork-user/kube-agents"),
						consumer.LabelTargetRepo: consumer.SanitizeLabelValue("gke-labs/kube-agents"),
					},
				},
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/fork-user/kube-agents.git"}},
			},
		},
		{
			name: "gitlab repo",
			ref:  forge.RepoRef{Host: "gitlab.example.com", Owner: "team", Name: "service"},
			run: &v1alpha1.Run{
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://gitlab.example.com/team/service.git"}},
			},
		},
		{
			name: "single-segment self-hosted git server",
			ref:  forge.RepoRef{Host: "git-server.eval-runner-sandbox.svc", Owner: "-", Name: "demo"},
			run: &v1alpha1.Run{
				Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "http://git-server.eval-runner-sandbox.svc/demo.git"}},
			},
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			fromRef := RepoKeyForRepoRef(testCase.ref)
			fromRun := buildkitcache.RepoKey(testCase.run)
			if fromRef == "" || fromRef != fromRun {
				t.Errorf("RepoKeyForRepoRef(%+v) = %q, buildkitcache.RepoKey(run) = %q", testCase.ref, fromRef, fromRun)
			}
			if ServiceName(fromRef) != ServiceName(fromRun) {
				t.Errorf("ServiceName mismatch: %q vs %q", ServiceName(fromRef), ServiceName(fromRun))
			}
		})
	}
}

func TestAccessModeForRunAndBackendURL(t *testing.T) {
	baselineRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				consumer.LabelBranch:     "main",
				consumer.LabelTargetRepo: "gke-labs_kube-agents",
			},
		},
	}
	prRun := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Labels: map[string]string{
				consumer.LabelPR:         "77",
				consumer.LabelTargetRepo: "gke-labs_kube-agents",
			},
		},
	}
	manualRun := &v1alpha1.Run{
		Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/kube-agents.git"}},
	}

	if got := AccessModeForRun(baselineRun, false); got != AccessModeReadWrite {
		t.Errorf("baseline task mode = %q, want %q", got, AccessModeReadWrite)
	}
	if got := AccessModeForRun(baselineRun, true); got != AccessModeReadWrite {
		t.Errorf("baseline prebuild mode = %q, want %q", got, AccessModeReadWrite)
	}
	if got := AccessModeForRun(manualRun, false); got != AccessModeReadWrite {
		t.Errorf("manual task mode = %q, want %q", got, AccessModeReadWrite)
	}
	if got := AccessModeForRun(prRun, false); got != AccessModeReadOnly {
		t.Errorf("PR task mode = %q, want %q", got, AccessModeReadOnly)
	}
	if got := AccessModeForRun(prRun, true); got != AccessModePullRequestPrebuild {
		t.Errorf("PR prebuild mode = %q, want %q", got, AccessModePullRequestPrebuild)
	}

	repoKey := "gke-labs_kube-agents"
	serviceHost := ServiceHost(repoKey, "custom-portals")
	if got := BackendURL(repoKey, "custom-portals", AccessModeReadWrite); got != "http://"+serviceHost+":5000" {
		t.Errorf("read-write BackendURL = %q, want http://%s:5000", got, serviceHost)
	}
	if got := BackendURL(repoKey, "custom-portals", AccessModeReadOnly); got != "http://"+serviceHost+":5001" {
		t.Errorf("read-only BackendURL = %q, want http://%s:5001", got, serviceHost)
	}
	if got := BackendURL(repoKey, "custom-portals", AccessModePullRequestPrebuild); got != "http://"+serviceHost+":5002" {
		t.Errorf("pr-prebuild BackendURL = %q, want http://%s:5002", got, serviceHost)
	}
	// Unknown AccessMode fails closed to PortReadOnly.
	if got := AccessMode("unknown").Port(); got != PortReadOnly {
		t.Errorf("unknown AccessMode.Port() = %d, want %d", got, PortReadOnly)
	}
}
