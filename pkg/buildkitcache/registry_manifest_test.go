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
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/yaml"
)

func TestRegistryServicePortalManifest_GarbageCollectionSidecar(t *testing.T) {
	manifestPath := filepath.Join("..", "..", "k8s", "registry-service-portal.yaml")
	rawBytes, err := os.ReadFile(manifestPath)
	if err != nil {
		t.Fatalf("read %s: %v", manifestPath, err)
	}

	documents := strings.Split(string(rawBytes), "\n---\n")
	var deployment *appsv1.Deployment
	for _, document := range documents {
		var meta struct {
			Kind string `json:"kind"`
		}
		if err := yaml.Unmarshal([]byte(document), &meta); err != nil {
			t.Fatalf("unmarshal manifest document header: %v", err)
		}
		if meta.Kind == "Deployment" {
			var parsed appsv1.Deployment
			if err := yaml.Unmarshal([]byte(document), &parsed); err != nil {
				t.Fatalf("unmarshal registry-service-portal Deployment: %v", err)
			}
			deployment = &parsed
		}
	}

	if deployment == nil {
		t.Fatalf("expected Deployment in %s", manifestPath)
	}

	var gcContainer *corev1.Container
	for i := range deployment.Spec.Template.Spec.Containers {
		container := &deployment.Spec.Template.Spec.Containers[i]
		// Verify every container upholds restricted PSA and explicit requests/limits.
		if container.SecurityContext == nil {
			t.Errorf("container %q missing SecurityContext", container.Name)
			continue
		}
		if container.SecurityContext.AllowPrivilegeEscalation == nil || *container.SecurityContext.AllowPrivilegeEscalation {
			t.Errorf("container %q must set allowPrivilegeEscalation=false", container.Name)
		}
		if container.SecurityContext.ReadOnlyRootFilesystem == nil || !*container.SecurityContext.ReadOnlyRootFilesystem {
			t.Errorf("container %q must set readOnlyRootFilesystem=true", container.Name)
		}
		if container.SecurityContext.RunAsNonRoot == nil || !*container.SecurityContext.RunAsNonRoot {
			t.Errorf("container %q must set runAsNonRoot=true", container.Name)
		}
		if container.Resources.Requests.Cpu().IsZero() || container.Resources.Requests.Memory().IsZero() {
			t.Errorf("container %q must set explicit CPU and memory requests", container.Name)
		}
		if container.Resources.Limits.Cpu().IsZero() || container.Resources.Limits.Memory().IsZero() {
			t.Errorf("container %q must set explicit CPU and memory limits", container.Name)
		}
		if container.Name == "registry-gc" {
			gcContainer = container
		}
	}

	if gcContainer == nil {
		t.Fatalf("expected registry-gc sidecar container in %s", manifestPath)
	}
	if gcContainer.Image != "registry:2" {
		t.Errorf("registry-gc image = %q, want registry:2", gcContainer.Image)
	}
	if len(gcContainer.Command) < 3 || gcContainer.Command[0] != "/bin/sh" || gcContainer.Command[1] != "-c" {
		t.Fatalf("unexpected registry-gc command: %v", gcContainer.Command)
	}

	script := gcContainer.Command[2]
	scriptFile := filepath.Join(t.TempDir(), "registry-gc.sh")
	if err := os.WriteFile(scriptFile, []byte(script), 0o644); err != nil {
		t.Fatalf("write registry-gc script: %v", err)
	}
	if output, err := exec.Command("sh", "-n", scriptFile).CombinedOutput(); err != nil {
		t.Fatalf("registry-gc script failed POSIX sh -n syntax check: %v: %s", err, output)
	}
	if !strings.Contains(script, "buildkit-cache") {
		t.Errorf("expected registry-gc script to scope tag TTL pruning to buildkit-cache")
	}
	if !strings.Contains(script, "registry garbage-collect --delete-untagged") {
		t.Errorf("expected registry-gc script to run registry garbage-collect --delete-untagged")
	}
	if !strings.Contains(script, "_uploads") {
		t.Errorf("expected registry-gc script to check for active _uploads before running garbage-collect")
	}

	var mountsRegistryData bool
	for _, mount := range gcContainer.VolumeMounts {
		if mount.Name == "registry-data" && mount.MountPath == "/var/lib/registry" {
			mountsRegistryData = true
		}
	}
	if !mountsRegistryData {
		t.Errorf("expected registry-gc container to mount registry-data at /var/lib/registry")
	}
}
