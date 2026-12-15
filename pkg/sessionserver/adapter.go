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

package sessionserver

import (
	"context"
	"database/sql"
	"fmt"
	"slices"
	"time"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime/schema"
)

type objectInfo struct {
	namespace       string
	name            string
	generateName    string
	uid             string
	resourceVersion string
	generation      int64
	hasDeletion     bool
	labels          map[string]string
	finalizers      []string
}

type ownerReferenceEntry struct {
	kind string
	name string
	uid  string
}

type resourceDescriptor struct {
	kind         string
	listKind     string
	resource     string
	singularName string
	shortNames   []string
}

func (d resourceDescriptor) Kind() string {
	return d.kind
}

func (d resourceDescriptor) ListKind() string {
	return d.listKind
}

func (d resourceDescriptor) GroupResource() schema.GroupResource {
	return schema.GroupResource{Group: GroupName, Resource: d.resource}
}

func (d resourceDescriptor) DiscoveryResources() []metav1.APIResource {
	return []metav1.APIResource{
		{
			Name:         d.resource,
			SingularName: d.singularName,
			Namespaced:   true,
			Kind:         d.kind,
			Verbs:        metav1.Verbs{"create", "delete", "deletecollection", "get", "list", "patch", "update", "watch"},
			ShortNames:   slices.Clone(d.shortNames),
		},
		{
			Name:         d.resource + "/status",
			SingularName: "",
			Namespaced:   true,
			Kind:         d.kind,
			Verbs:        metav1.Verbs{"get", "patch", "update"},
		},
	}
}

type objectAdapter interface {
	Kind() string
	ListKind() string
	GroupResource() schema.GroupResource
	DiscoveryResources() []metav1.APIResource

	NewObject() Object
	NewBookmark(resourceVersion string, initialEventsEnd bool) Object
	ValidateObject(object Object) error
	Clone(object Object) Object
	Info(object Object) (objectInfo, bool)

	InitializeNew(object Object, namespace, name, generateName, uid string, now time.Time)
	SetNamespaceName(object Object, namespace, name string)
	SetResourceVersion(object Object, resourceVersion string)
	MarkForDeletion(object Object, now time.Time)
	CopyStatus(destination, source Object)
	PreserveImmutableFields(existing, updated Object, statusOnly bool)

	OwnerReferences(object Object) []ownerReferenceEntry
	RemoveOwnerReference(object Object, ownerKind, ownerUID string)

	Marshal(object Object) ([]byte, error)
	Unmarshal(data []byte) (Object, error)
}

type summaryAdapter interface {
	UpsertSummary(ctx context.Context, tx *sql.Tx, object Object, updatedAt time.Time) error
	DeleteSummary(ctx context.Context, tx *sql.Tx, namespace, name string) error
}

var (
	registeredAdapters = []objectAdapter{
		sessionAdapter,
		sessionMessageAdapter,
		runAdapter,
	}
	adaptersByKind     = buildAdaptersByKind(registeredAdapters)
	adaptersByResource = buildAdaptersByResource(registeredAdapters)
)

func buildAdaptersByKind(adapters []objectAdapter) map[string]objectAdapter {
	byKind := make(map[string]objectAdapter, len(adapters))
	for _, adapter := range adapters {
		byKind[adapter.Kind()] = adapter
	}
	return byKind
}

func buildAdaptersByResource(adapters []objectAdapter) map[string]objectAdapter {
	byResource := make(map[string]objectAdapter, len(adapters))
	for _, adapter := range adapters {
		byResource[adapter.GroupResource().Resource] = adapter
	}
	return byResource
}

func lookupObjectAdapter(kind string) (objectAdapter, error) {
	adapter, ok := adaptersByKind[kind]
	if !ok {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("unsupported kind %q", kind))
	}
	return adapter, nil
}

func lookupObjectAdapterByResource(resource string) (objectAdapter, bool) {
	adapter, ok := adaptersByResource[resource]
	return adapter, ok
}

func discoveryAPIResources() []metav1.APIResource {
	resources := make([]metav1.APIResource, 0, len(registeredAdapters)*2)
	for _, adapter := range registeredAdapters {
		resources = append(resources, adapter.DiscoveryResources()...)
	}
	return resources
}
