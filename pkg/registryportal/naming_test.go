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

	"k8s.io/apimachinery/pkg/util/validation"
)

func TestServiceNameAndBackendURL(t *testing.T) {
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
	if ServiceName("foo-bar_baz") == ServiceName("foo_bar-baz") {
		t.Errorf("expected distinct service names for foo-bar_baz and foo_bar-baz")
	}

	// Case-insensitive stability.
	if ServiceName("GKE-Labs_Eval-Runner") != ServiceName("gke-labs_eval-runner") {
		t.Errorf("expected case-insensitive ServiceName stability")
	}

	serviceHost := ServiceHost("gke-labs_kube-agents", "custom-portals")
	if got := BackendURL("gke-labs_kube-agents", "custom-portals"); got != "http://"+serviceHost+":5000" {
		t.Errorf("BackendURL = %q, want http://%s:5000", got, serviceHost)
	}

	serviceName := ServiceName("gke-labs_kube-agents")
	if !IsValidServiceName(serviceName) {
		t.Errorf("IsValidServiceName(%q) = false, want true", serviceName)
	}
	if got := PullRegistryPrefix("gke-labs_kube-agents", "", 0); got != "127.0.0.1:25000/eval-runner-service-portals/"+serviceName {
		t.Errorf("PullRegistryPrefix default = %q, want 127.0.0.1:25000/eval-runner-service-portals/%s", got, serviceName)
	}
	if got := PullRegistryPrefix("gke-labs_kube-agents", "custom-portals", 18500); got != "127.0.0.1:18500/custom-portals/"+serviceName {
		t.Errorf("PullRegistryPrefix custom = %q, want 127.0.0.1:18500/custom-portals/%s", got, serviceName)
	}
	if got := PullRegistryPrefix("", "custom-portals", 25000); got != "" {
		t.Errorf("PullRegistryPrefix empty = %q, want empty", got)
	}
}
