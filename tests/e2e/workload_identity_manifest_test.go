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

package e2e

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	sigsyaml "sigs.k8s.io/yaml"
)

const (
	expectedWorkloadIdentityAudience   = "eval-runner.gke-labs.dev/gcp-workload-identity"
	expectedWorkloadIdentityPath       = "token"
	expectedWorkloadIdentityExpiration = int64(3600)
	expectedWorkloadIdentityTokenMount = "/var/run/secrets/eval-runner/gcp"
)

func findRepoRoot(t *testing.T) string {
	t.Helper()
	dir, err := os.Getwd()
	if err != nil {
		t.Fatalf("failed to get working dir: %v", err)
	}
	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			t.Fatalf("could not find repo root (no go.mod found)")
		}
		dir = parent
	}
}

func loadDeploymentsFromManifest(t *testing.T, path string) []*appsv1.Deployment {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}

	yamlReader := yaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	var deployments []*appsv1.Deployment
	for {
		doc, err := yamlReader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("failed to read yaml doc from %s: %v", path, err)
		}

		var typeMeta metav1.TypeMeta
		if err := sigsyaml.Unmarshal(doc, &typeMeta); err != nil {
			continue
		}
		if typeMeta.Kind != "Deployment" {
			continue
		}

		var deploy appsv1.Deployment
		if err := sigsyaml.Unmarshal(doc, &deploy); err != nil {
			t.Fatalf("failed to unmarshal Deployment from %s: %v", path, err)
		}
		deployments = append(deployments, &deploy)
	}
	return deployments
}

// TestDeploymentManifests_GCPWorkloadIdentity asserts that controller and UI
// deployments declare the projected token volume and volume mount on the controller
// and UI containers, and that no credentials ConfigMap volume, mount, or
// GOOGLE_APPLICATION_CREDENTIALS env var exists.
func TestDeploymentManifests_GCPWorkloadIdentity(t *testing.T) {
	root := findRepoRoot(t)

	tests := []struct {
		manifestPath       string
		deploymentName     string
		targetContainer    string
		expectWorkloadAuth bool
	}{
		{
			manifestPath:       filepath.Join(root, "k8s", "runner-deployment.yaml"),
			deploymentName:     "eval-runner-controller",
			targetContainer:    "controller",
			expectWorkloadAuth: true,
		},
		{
			manifestPath:       filepath.Join(root, "k8s", "ui-deployment.yaml"),
			deploymentName:     "eval-runner-ui",
			targetContainer:    "ui",
			expectWorkloadAuth: true,
		},
		{
			manifestPath:       filepath.Join(root, "k8s", "webhook-deployment.yaml"),
			deploymentName:     "eval-runner-webhook",
			targetContainer:    "webhook",
			expectWorkloadAuth: false,
		},
		{
			manifestPath:       filepath.Join(root, "k8s", "sessionserver-deployment.yaml"),
			deploymentName:     "eval-runner-sessionserver",
			targetContainer:    "sessionserver",
			expectWorkloadAuth: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.deploymentName, func(t *testing.T) {
			deployments := loadDeploymentsFromManifest(t, tc.manifestPath)
			if len(deployments) != 1 {
				t.Fatalf("expected 1 Deployment in %s, got %d", tc.manifestPath, len(deployments))
			}
			deploy := deployments[0]
			if deploy.Name != tc.deploymentName {
				t.Fatalf("expected Deployment name %q, got %q", tc.deploymentName, deploy.Name)
			}

			podSpec := deploy.Spec.Template.Spec

			// 1. Locate projected token volume and ensure no credentials configmap volume exists
			var tokenVolumeName string

			for _, vol := range podSpec.Volumes {
				if vol.Name != "gcp-token" {
					if vol.Name == "gcp-credentials" {
						t.Errorf("unexpected credentials volume %q found in %s", vol.Name, tc.manifestPath)
					}
					continue
				}
				if vol.Projected != nil {
					for _, src := range vol.Projected.Sources {
						if src.ServiceAccountToken != nil {
							tokenVolumeName = vol.Name
							if src.ServiceAccountToken.Audience != expectedWorkloadIdentityAudience {
								t.Errorf("volume %q projected serviceAccountToken audience = %q, want %q",
									vol.Name, src.ServiceAccountToken.Audience, expectedWorkloadIdentityAudience)
							}
							if src.ServiceAccountToken.Path != expectedWorkloadIdentityPath {
								t.Errorf("volume %q projected serviceAccountToken path = %q, want %q",
									vol.Name, src.ServiceAccountToken.Path, expectedWorkloadIdentityPath)
							}
							if src.ServiceAccountToken.ExpirationSeconds == nil || *src.ServiceAccountToken.ExpirationSeconds != expectedWorkloadIdentityExpiration {
								t.Errorf("volume %q projected serviceAccountToken expirationSeconds = %v, want %d",
									vol.Name, src.ServiceAccountToken.ExpirationSeconds, expectedWorkloadIdentityExpiration)
							}
						}
					}
				}
			}

			if tc.expectWorkloadAuth {
				if tokenVolumeName == "" {
					t.Fatalf("expected projected ServiceAccount token volume with audience %q in %s",
						expectedWorkloadIdentityAudience, tc.manifestPath)
				}
			} else {
				if tokenVolumeName != "" {
					t.Errorf("unexpected projected ServiceAccount token volume %q in %s", tokenVolumeName, tc.manifestPath)
				}
			}

			// Helper to check containers
			assertContainer := func(c corev1.Container, isTarget bool) {
				hasTokenMount := false

				for _, vm := range c.VolumeMounts {
					if vm.MountPath == expectedWorkloadIdentityTokenMount {
						hasTokenMount = true
						if !vm.ReadOnly {
							t.Errorf("container %q mount %q readOnly = false, want true", c.Name, expectedWorkloadIdentityTokenMount)
						}
						if tokenVolumeName != "" && vm.Name != tokenVolumeName {
							t.Errorf("container %q mount %q volume name = %q, want %q",
								c.Name, expectedWorkloadIdentityTokenMount, vm.Name, tokenVolumeName)
						}
					}
					if vm.Name == "gcp-credentials" || vm.MountPath == "/etc/eval-runner/gcp" {
						t.Errorf("container %q has unexpected credentials mount at %q", c.Name, vm.MountPath)
					}
				}

				for _, env := range c.Env {
					if env.Name == "GOOGLE_APPLICATION_CREDENTIALS" {
						t.Errorf("container %q has unexpected env var GOOGLE_APPLICATION_CREDENTIALS", c.Name)
					}
				}

				if isTarget && tc.expectWorkloadAuth {
					if !hasTokenMount {
						t.Errorf("container %q missing mount at %q", c.Name, expectedWorkloadIdentityTokenMount)
					}
				} else {
					if hasTokenMount {
						t.Errorf("non-target container %q has unexpected token mount at %q", c.Name, expectedWorkloadIdentityTokenMount)
					}
				}
			}

			targetFound := false
			for _, c := range podSpec.Containers {
				isTarget := c.Name == tc.targetContainer
				if isTarget {
					targetFound = true
				}
				assertContainer(c, isTarget)
			}
			if !targetFound {
				t.Fatalf("target container %q not found in %s", tc.targetContainer, tc.manifestPath)
			}

			for _, c := range podSpec.InitContainers {
				assertContainer(c, false)
			}
		})
	}
}

// TestDeploymentManifests_SampleRunnerImageAnnotation verifies that runner-deployment.yaml
// declares the sample-runner image dependency via a pod template annotation so ap deploy
// builds and pushes it alongside the controller image.
func TestDeploymentManifests_SampleRunnerImageAnnotation(t *testing.T) {
	root := findRepoRoot(t)
	manifestPath := filepath.Join(root, "k8s", "runner-deployment.yaml")
	deployments := loadDeploymentsFromManifest(t, manifestPath)
	if len(deployments) != 1 {
		t.Fatalf("expected 1 Deployment in %s, got %d", manifestPath, len(deployments))
	}
	deploy := deployments[0]
	annotations := deploy.Spec.Template.Annotations
	if annotations == nil {
		t.Fatalf("expected template annotations in %s, got nil", manifestPath)
	}
	const wantKey = "evalrunner.gke-labs.dev/sample-runner-image"
	const wantVal = "${IMAGE_PREFIX}/sample-runner:${IMAGE_TAG}"
	if got := annotations[wantKey]; got != wantVal {
		t.Errorf("template annotation %q = %q, want %q", wantKey, got, wantVal)
	}
}

func loadServicesFromManifest(t *testing.T, path string) []*corev1.Service {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read %s: %v", path, err)
	}

	yamlReader := yaml.NewYAMLReader(bufio.NewReader(bytes.NewReader(data)))
	var services []*corev1.Service
	for {
		doc, err := yamlReader.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatalf("failed to read yaml doc from %s: %v", path, err)
		}

		var typeMeta metav1.TypeMeta
		if err := sigsyaml.Unmarshal(doc, &typeMeta); err != nil {
			continue
		}
		if typeMeta.Kind != "Service" {
			continue
		}

		var service corev1.Service
		if err := sigsyaml.Unmarshal(doc, &service); err != nil {
			t.Fatalf("failed to unmarshal Service from %s: %v", path, err)
		}
		services = append(services, &service)
	}
	return services
}

// TestDeploymentManifests_ModelCacheService verifies that runner-deployment.yaml exposes
// the in-cluster model cache HTTP endpoint on port 8090 and declares the eval-runner-model-cache Service.
func TestDeploymentManifests_ModelCacheService(t *testing.T) {
	root := findRepoRoot(t)
	manifestPath := filepath.Join(root, "k8s", "runner-deployment.yaml")

	deployments := loadDeploymentsFromManifest(t, manifestPath)
	if len(deployments) != 1 {
		t.Fatalf("expected 1 Deployment in %s, got %d", manifestPath, len(deployments))
	}
	controller := deployments[0].Spec.Template.Spec.Containers[0]

	hasBindFlag := false
	for _, arg := range controller.Args {
		if arg == "--model-cache-bind-address=:8090" {
			hasBindFlag = true
			break
		}
	}
	if !hasBindFlag {
		t.Errorf("controller args missing --model-cache-bind-address=:8090: %v", controller.Args)
	}

	hasPort := false
	for _, port := range controller.Ports {
		if port.Name == "model-cache" && port.ContainerPort == 8090 {
			hasPort = true
			break
		}
	}
	if !hasPort {
		t.Errorf("controller container missing port model-cache:8090: %+v", controller.Ports)
	}

	services := loadServicesFromManifest(t, manifestPath)
	if len(services) != 1 {
		t.Fatalf("expected 1 Service in %s, got %d", manifestPath, len(services))
	}
	service := services[0]
	if service.Name != "eval-runner-model-cache" || service.Namespace != "eval-runner" {
		t.Errorf("Service metadata = %s/%s, want eval-runner/eval-runner-model-cache", service.Namespace, service.Name)
	}
	if service.Spec.Selector["app"] != "eval-runner-controller" {
		t.Errorf("Service selector = %v, want app=eval-runner-controller", service.Spec.Selector)
	}
	if len(service.Spec.Ports) != 1 || service.Spec.Ports[0].Port != 8090 || service.Spec.Ports[0].TargetPort.IntVal != 8090 {
		t.Errorf("Service ports = %+v, want single port 8090 -> 8090", service.Spec.Ports)
	}
}
