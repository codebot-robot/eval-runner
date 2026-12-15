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
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

type protobufObject interface {
	comparable
	proto.Message
	GetMetadata() *protov1alpha1.ObjectMeta
}

type protobufObjectAdapter[T protobufObject, Spec proto.Message, Status proto.Message] struct {
	resourceDescriptor
	newObject      func() T
	ensureMetadata func(T) *protov1alpha1.ObjectMeta
	getSpec        func(T) Spec
	setSpec        func(T, Spec)
	getStatus      func(T) Status
	setStatus      func(T, Status)
}

var sessionAdapter = &protobufObjectAdapter[*protov1alpha1.Session, *protov1alpha1.SessionSpec, *protov1alpha1.SessionStatus]{
	resourceDescriptor: resourceDescriptor{
		kind:         KindSession,
		listKind:     KindSessionList,
		resource:     ResourceSessions,
		singularName: "session",
		shortNames:   []string{"sess"},
	},
	newObject: func() *protov1alpha1.Session { return &protov1alpha1.Session{} },
	ensureMetadata: func(session *protov1alpha1.Session) *protov1alpha1.ObjectMeta {
		if session.Metadata == nil {
			session.Metadata = &protov1alpha1.ObjectMeta{}
		}
		return session.Metadata
	},
	getSpec:   func(session *protov1alpha1.Session) *protov1alpha1.SessionSpec { return session.GetSpec() },
	setSpec:   func(session *protov1alpha1.Session, spec *protov1alpha1.SessionSpec) { session.Spec = spec },
	getStatus: func(session *protov1alpha1.Session) *protov1alpha1.SessionStatus { return session.GetStatus() },
	setStatus: func(session *protov1alpha1.Session, status *protov1alpha1.SessionStatus) { session.Status = status },
}

var sessionMessageAdapter = &protobufObjectAdapter[*protov1alpha1.SessionMessage, *protov1alpha1.SessionMessageSpec, *protov1alpha1.SessionMessageStatus]{
	resourceDescriptor: resourceDescriptor{
		kind:         KindSessionMessage,
		listKind:     KindSessionMessageList,
		resource:     ResourceSessionMessages,
		singularName: "sessionmessage",
		shortNames:   []string{"smsg"},
	},
	newObject: func() *protov1alpha1.SessionMessage { return &protov1alpha1.SessionMessage{} },
	ensureMetadata: func(message *protov1alpha1.SessionMessage) *protov1alpha1.ObjectMeta {
		if message.Metadata == nil {
			message.Metadata = &protov1alpha1.ObjectMeta{}
		}
		return message.Metadata
	},
	getSpec: func(message *protov1alpha1.SessionMessage) *protov1alpha1.SessionMessageSpec {
		return message.GetSpec()
	},
	setSpec: func(message *protov1alpha1.SessionMessage, spec *protov1alpha1.SessionMessageSpec) {
		message.Spec = spec
	},
	getStatus: func(message *protov1alpha1.SessionMessage) *protov1alpha1.SessionMessageStatus {
		return message.GetStatus()
	},
	setStatus: func(message *protov1alpha1.SessionMessage, status *protov1alpha1.SessionMessageStatus) {
		message.Status = status
	},
}

type runObjectAdapter struct {
	*protobufObjectAdapter[*protov1alpha1.Run, *protov1alpha1.RunSpec, *protov1alpha1.RunStatus]
}

var runAdapter = &runObjectAdapter{
	protobufObjectAdapter: &protobufObjectAdapter[*protov1alpha1.Run, *protov1alpha1.RunSpec, *protov1alpha1.RunStatus]{
		resourceDescriptor: resourceDescriptor{
			kind:         KindRun,
			listKind:     KindRunList,
			resource:     ResourceRuns,
			singularName: "run",
			shortNames:   []string{"run"},
		},
		newObject: func() *protov1alpha1.Run { return &protov1alpha1.Run{} },
		ensureMetadata: func(run *protov1alpha1.Run) *protov1alpha1.ObjectMeta {
			if run.Metadata == nil {
				run.Metadata = &protov1alpha1.ObjectMeta{}
			}
			return run.Metadata
		},
		getSpec:   func(run *protov1alpha1.Run) *protov1alpha1.RunSpec { return run.GetSpec() },
		setSpec:   func(run *protov1alpha1.Run, spec *protov1alpha1.RunSpec) { run.Spec = spec },
		getStatus: func(run *protov1alpha1.Run) *protov1alpha1.RunStatus { return run.GetStatus() },
		setStatus: func(run *protov1alpha1.Run, status *protov1alpha1.RunStatus) { run.Status = status },
	},
}

// Unmarshal decodes Run payloads stored as protobuf binary, transparently falling
// back to Kubernetes JSON so existing JSON-encoded Run rows in SQLite remain readable.
func (a *runObjectAdapter) Unmarshal(data []byte) (Object, error) {
	if len(data) > 0 && data[0] == '{' {
		return a.unmarshalLegacyJSON(data)
	}
	object, err := a.protobufObjectAdapter.Unmarshal(data)
	if err == nil {
		return object, nil
	}
	if trimmed := bytes.TrimSpace(data); len(trimmed) > 0 && trimmed[0] == '{' {
		legacyObject, jsonErr := a.unmarshalLegacyJSON(trimmed)
		if jsonErr == nil {
			return legacyObject, nil
		}
		return nil, errors.Join(err, jsonErr)
	}
	return nil, err
}

func (a *runObjectAdapter) unmarshalLegacyJSON(data []byte) (Object, error) {
	run := &protov1alpha1.Run{}
	if err := json.Unmarshal(data, run); err != nil {
		return nil, fmt.Errorf("unmarshaling legacy %s JSON: %w", a.kind, err)
	}
	return run, nil
}

func (a *protobufObjectAdapter[T, Spec, Status]) asTyped(object Object) (T, bool) {
	var zero T
	typed, ok := object.(T)
	if !ok || typed == zero {
		return zero, false
	}
	return typed, true
}

func (a *protobufObjectAdapter[T, Spec, Status]) NewObject() Object {
	return a.newObject()
}

func (a *protobufObjectAdapter[T, Spec, Status]) NewBookmark(resourceVersion string, initialEventsEnd bool) Object {
	object := a.newObject()
	metadata := a.ensureMetadata(object)
	metadata.ResourceVersion = resourceVersion
	if initialEventsEnd {
		metadata.Annotations = map[string]string{
			metav1.InitialEventsAnnotationKey: "true",
		}
	}
	return object
}

func (a *protobufObjectAdapter[T, Spec, Status]) ValidateObject(object Object) error {
	if _, ok := a.asTyped(object); !ok {
		return apierrors.NewBadRequest(fmt.Sprintf("unexpected object type %T for kind %q", object, a.kind))
	}
	return nil
}

func (a *protobufObjectAdapter[T, Spec, Status]) Clone(object Object) Object {
	typed, ok := a.asTyped(object)
	if !ok {
		return nil
	}
	return proto.CloneOf(typed)
}

func (a *protobufObjectAdapter[T, Spec, Status]) Info(object Object) (objectInfo, bool) {
	typed, ok := a.asTyped(object)
	if !ok {
		return objectInfo{}, false
	}
	metadata := typed.GetMetadata()
	return objectInfo{
		namespace:       metadata.GetNamespace(),
		name:            metadata.GetName(),
		generateName:    metadata.GetGenerateName(),
		uid:             metadata.GetUid(),
		resourceVersion: metadata.GetResourceVersion(),
		generation:      metadata.GetGeneration(),
		hasDeletion:     metadata.GetDeletionTimestamp() != nil,
		labels:          metadata.GetLabels(),
		finalizers:      metadata.GetFinalizers(),
	}, true
}

func (a *protobufObjectAdapter[T, Spec, Status]) InitializeNew(object Object, namespace, name, generateName string, uid string, now time.Time) {
	typed, ok := a.asTyped(object)
	if !ok {
		return
	}
	var zeroStatus Status
	a.setStatus(typed, zeroStatus)
	metadata := a.ensureMetadata(typed)
	metadata.Namespace = namespace
	metadata.Name = name
	if generateName != "" && metadata.GenerateName == "" {
		metadata.GenerateName = generateName
	}
	metadata.Uid = uid
	metadata.Generation = 1
	metadata.CreationTimestamp = timestamppb.New(now)
	metadata.DeletionTimestamp = nil
}

func (a *protobufObjectAdapter[T, Spec, Status]) SetNamespaceName(object Object, namespace, name string) {
	typed, ok := a.asTyped(object)
	if !ok {
		return
	}
	metadata := a.ensureMetadata(typed)
	metadata.Namespace = namespace
	metadata.Name = name
}

func (a *protobufObjectAdapter[T, Spec, Status]) SetResourceVersion(object Object, resourceVersion string) {
	typed, ok := a.asTyped(object)
	if !ok {
		return
	}
	a.ensureMetadata(typed).ResourceVersion = resourceVersion
}

func (a *protobufObjectAdapter[T, Spec, Status]) MarkForDeletion(object Object, now time.Time) {
	typed, ok := a.asTyped(object)
	if !ok {
		return
	}
	metadata := a.ensureMetadata(typed)
	metadata.DeletionTimestamp = timestamppb.New(now)
	metadata.Generation++
}

func (a *protobufObjectAdapter[T, Spec, Status]) CopyStatus(destination, source Object) {
	destinationTyped, destinationOK := a.asTyped(destination)
	sourceTyped, sourceOK := a.asTyped(source)
	if !destinationOK || !sourceOK {
		return
	}
	a.setStatus(destinationTyped, proto.CloneOf(a.getStatus(sourceTyped)))
}

func (a *protobufObjectAdapter[T, Spec, Status]) PreserveImmutableFields(existing, updated Object, statusOnly bool) {
	existingTyped, existingOK := a.asTyped(existing)
	updatedTyped, updatedOK := a.asTyped(updated)
	if !existingOK || !updatedOK {
		return
	}
	existingMetadata := existingTyped.GetMetadata()
	updatedMetadata := a.ensureMetadata(updatedTyped)
	updatedMetadata.Name = existingMetadata.GetName()
	updatedMetadata.GenerateName = existingMetadata.GetGenerateName()
	updatedMetadata.Namespace = existingMetadata.GetNamespace()
	updatedMetadata.Uid = existingMetadata.GetUid()
	updatedMetadata.CreationTimestamp = cloneTimestamp(existingMetadata.GetCreationTimestamp())
	updatedMetadata.DeletionTimestamp = cloneTimestamp(existingMetadata.GetDeletionTimestamp())
	if statusOnly {
		updatedMetadata.Labels = maps.Clone(existingMetadata.GetLabels())
		updatedMetadata.Annotations = maps.Clone(existingMetadata.GetAnnotations())
		updatedMetadata.OwnerReferences = cloneOwnerReferences(existingMetadata.GetOwnerReferences())
		updatedMetadata.Finalizers = slices.Clone(existingMetadata.GetFinalizers())
		updatedMetadata.Generation = existingMetadata.GetGeneration()
		a.setSpec(updatedTyped, proto.CloneOf(a.getSpec(existingTyped)))
		return
	}
	a.setStatus(updatedTyped, proto.CloneOf(a.getStatus(existingTyped)))
	generation := existingMetadata.GetGeneration()
	if !proto.Equal(a.getSpec(existingTyped), a.getSpec(updatedTyped)) {
		generation++
	}
	updatedMetadata.Generation = generation
}

func (a *protobufObjectAdapter[T, Spec, Status]) OwnerReferences(object Object) []ownerReferenceEntry {
	typed, ok := a.asTyped(object)
	if !ok {
		return nil
	}
	references := typed.GetMetadata().GetOwnerReferences()
	entries := make([]ownerReferenceEntry, 0, len(references))
	for _, reference := range references {
		entries = append(entries, ownerReferenceEntry{
			kind: reference.GetKind(),
			name: reference.GetName(),
			uid:  reference.GetUid(),
		})
	}
	return entries
}

func (a *protobufObjectAdapter[T, Spec, Status]) RemoveOwnerReference(object Object, ownerKind, ownerUID string) {
	typed, ok := a.asTyped(object)
	if !ok {
		return
	}
	metadata := a.ensureMetadata(typed)
	filtered := make([]*protov1alpha1.OwnerReference, 0, len(metadata.OwnerReferences))
	for _, reference := range metadata.OwnerReferences {
		if reference.GetKind() == ownerKind && reference.GetUid() == ownerUID {
			continue
		}
		filtered = append(filtered, reference)
	}
	metadata.OwnerReferences = filtered
}

func (a *protobufObjectAdapter[T, Spec, Status]) Marshal(object Object) ([]byte, error) {
	typed, ok := a.asTyped(object)
	if !ok {
		return nil, fmt.Errorf("unexpected object type %T for kind %q", object, a.kind)
	}
	data, err := proto.Marshal(typed)
	if err != nil {
		return nil, fmt.Errorf("marshaling protobuf %T: %w", object, err)
	}
	return data, nil
}

func (a *protobufObjectAdapter[T, Spec, Status]) Unmarshal(data []byte) (Object, error) {
	object := a.newObject()
	if err := proto.Unmarshal(data, object); err != nil {
		return nil, fmt.Errorf("unmarshaling %s protobuf: %w", a.kind, err)
	}
	return object, nil
}

func cloneTimestamp(value *timestamppb.Timestamp) *timestamppb.Timestamp {
	if value == nil {
		return nil
	}
	return proto.CloneOf(value)
}

func cloneOwnerReferences(references []*protov1alpha1.OwnerReference) []*protov1alpha1.OwnerReference {
	if len(references) == 0 {
		return nil
	}
	cloned := make([]*protov1alpha1.OwnerReference, len(references))
	for i, reference := range references {
		cloned[i] = proto.CloneOf(reference)
	}
	return cloned
}
