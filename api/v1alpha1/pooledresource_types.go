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
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

const (
	// LabelPooledResourceManagedBy identifies PooledResource objects synchronized from
	// cluster configuration rather than manually created.
	LabelPooledResourceManagedBy = "evalrunner.gke-labs.dev/managed-by"

	// PooledResourceManagedByConfigMap is the managed-by label value for PooledResource
	// objects reconciled from eval-runner-config.
	PooledResourceManagedByConfigMap = "eval-runner-config"

	// LabelPooledResourceType records the resource type ("gcp-project" or "gke-cluster")
	// on PooledResource objects.
	LabelPooledResourceType = "evalrunner.gke-labs.dev/resource-type"
)

// PooledResourceState represents the lease state of a PooledResource.
// +kubebuilder:validation:Enum=Available;Leased
type PooledResourceState string

const (
	// PooledResourceStateAvailable means the pooled resource is idle and can be leased.
	PooledResourceStateAvailable PooledResourceState = "Available"

	// PooledResourceStateLeased means the pooled resource is currently leased to a Run eval or warm evalSet sandbox.
	PooledResourceStateLeased PooledResourceState = "Leased"
)

// PooledResourceSpec defines the identity and optional connection metadata of a pooled external resource.
type PooledResourceSpec struct {
	// Type is the resource type: "gcp-project" or "gke-cluster".
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:Enum=gcp-project;gke-cluster
	Type string `json:"type"`

	// ResourceName is the canonical identifier (GCP project ID for gcp-project;
	// "projects/<project>/locations/<location>/clusters/<cluster>" for gke-cluster).
	// +kubebuilder:validation:Required
	// +kubebuilder:validation:MinLength=1
	ResourceName string `json:"resourceName"`

	// Endpoint is optional resource endpoint metadata (e.g. GKE API server URL for gke-cluster).
	// +optional
	Endpoint string `json:"endpoint,omitempty"`

	// GCPProjectNumber is optional immutable numeric GCP project ID metadata for gcp-project resources.
	// +optional
	GCPProjectNumber string `json:"gcpProjectNumber,omitempty"`
}

// PooledResourceStatus records the current lease state and owner of a PooledResource.
type PooledResourceStatus struct {
	// State is the current lease state ("Available" or "Leased").
	// An empty state is treated identically to Available.
	// +optional
	State PooledResourceState `json:"state,omitempty"`

	// RunName is the name of the Run currently holding the lease.
	// +optional
	RunName string `json:"runName,omitempty"`

	// EvalID is the standalone eval ID currently holding the lease, if leased by a standalone eval.
	// +optional
	EvalID string `json:"evalID,omitempty"`

	// EvalSetName is the evalSet name currently holding the lease, if leased by a warm evalSet sandbox.
	// +optional
	EvalSetName string `json:"evalSetName,omitempty"`

	// SandboxName is the Sandbox resource name currently holding the lease.
	// +optional
	SandboxName string `json:"sandboxName,omitempty"`

	// LeasedAt is the timestamp when the current lease was acquired.
	// +optional
	LeasedAt *metav1.Time `json:"leasedAt,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:scope=Namespaced
// +kubebuilder:printcolumn:name="Type",type=string,JSONPath=`.spec.type`
// +kubebuilder:printcolumn:name="ResourceName",type=string,JSONPath=`.spec.resourceName`
// +kubebuilder:printcolumn:name="State",type=string,JSONPath=`.status.state`
// +kubebuilder:printcolumn:name="Run",type=string,JSONPath=`.status.runName`
// +kubebuilder:printcolumn:name="Age",type=date,JSONPath=`.metadata.creationTimestamp`

// PooledResource is the Schema for the pooledresources API.
type PooledResource struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   PooledResourceSpec   `json:"spec,omitempty"`
	Status PooledResourceStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// PooledResourceList contains a list of PooledResource.
type PooledResourceList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []PooledResource `json:"items"`
}

func init() {
	SchemeBuilder.Register(&PooledResource{}, &PooledResourceList{})
}
