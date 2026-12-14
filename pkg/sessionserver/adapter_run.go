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
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"

	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
)

type runObjectAdapter struct {
	resourceDescriptor
}

var runAdapter = &runObjectAdapter{
	resourceDescriptor: resourceDescriptor{
		kind:         KindRun,
		listKind:     KindRunList,
		resource:     ResourceRuns,
		singularName: "run",
		shortNames:   []string{"run"},
	},
}

func asRun(object Object) (*apiv1alpha1.Run, bool) {
	run, ok := object.(*apiv1alpha1.Run)
	if !ok || run == nil {
		return nil, false
	}
	return run, true
}

func (a *runObjectAdapter) NewObject() Object {
	return &apiv1alpha1.Run{}
}

func (a *runObjectAdapter) NewBookmark(resourceVersion string, initialEventsEnd bool) Object {
	run := &apiv1alpha1.Run{
		TypeMeta: metav1.TypeMeta{
			APIVersion: APIVersion,
			Kind:       KindRun,
		},
		ObjectMeta: metav1.ObjectMeta{
			ResourceVersion: resourceVersion,
		},
	}
	if initialEventsEnd {
		run.Annotations = map[string]string{
			metav1.InitialEventsAnnotationKey: "true",
		}
	}
	return run
}

func (a *runObjectAdapter) ValidateObject(object Object) error {
	if _, ok := asRun(object); !ok {
		return apierrors.NewBadRequest(fmt.Sprintf("unexpected object type %T for kind %q", object, a.kind))
	}
	return nil
}

func (a *runObjectAdapter) Clone(object Object) Object {
	run, ok := asRun(object)
	if !ok {
		return nil
	}
	return run.DeepCopy()
}

func (a *runObjectAdapter) Info(object Object) (objectInfo, bool) {
	run, ok := asRun(object)
	if !ok {
		return objectInfo{}, false
	}
	return objectInfo{
		namespace:       run.Namespace,
		name:            run.Name,
		generateName:    run.GenerateName,
		uid:             string(run.UID),
		resourceVersion: run.ResourceVersion,
		generation:      run.Generation,
		hasDeletion:     run.DeletionTimestamp != nil && !run.DeletionTimestamp.IsZero(),
		labels:          run.Labels,
		finalizers:      run.Finalizers,
	}, true
}

func (a *runObjectAdapter) InitializeNew(object Object, namespace, name, generateName, uid string, now time.Time) {
	run, ok := asRun(object)
	if !ok {
		return
	}
	run.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
	run.Namespace = namespace
	run.Name = name
	if generateName != "" && run.GenerateName == "" {
		run.GenerateName = generateName
	}
	run.Status = apiv1alpha1.RunStatus{}
	run.UID = types.UID(uid)
	run.Generation = 1
	run.CreationTimestamp = metav1.NewTime(now)
	run.DeletionTimestamp = nil
}

func (a *runObjectAdapter) SetNamespaceName(object Object, namespace, name string) {
	run, ok := asRun(object)
	if !ok {
		return
	}
	run.Namespace = namespace
	run.Name = name
}

func (a *runObjectAdapter) SetResourceVersion(object Object, resourceVersion string) {
	run, ok := asRun(object)
	if !ok {
		return
	}
	run.ResourceVersion = resourceVersion
}

func (a *runObjectAdapter) MarkForDeletion(object Object, now time.Time) {
	run, ok := asRun(object)
	if !ok {
		return
	}
	deletionTime := metav1.NewTime(now)
	run.DeletionTimestamp = &deletionTime
	run.Generation++
}

func (a *runObjectAdapter) CopyStatus(destination, source Object) {
	destinationRun, destinationOK := asRun(destination)
	sourceRun, sourceOK := asRun(source)
	if !destinationOK || !sourceOK {
		return
	}
	destinationRun.Status = *sourceRun.Status.DeepCopy()
}

func (a *runObjectAdapter) PreserveImmutableFields(existing, updated Object, statusOnly bool) {
	existingRun, existingOK := asRun(existing)
	updatedRun, updatedOK := asRun(updated)
	if !existingOK || !updatedOK {
		return
	}
	updatedRun.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
	updatedRun.Name = existingRun.Name
	updatedRun.GenerateName = existingRun.GenerateName
	updatedRun.Namespace = existingRun.Namespace
	updatedRun.UID = existingRun.UID
	updatedRun.CreationTimestamp = existingRun.CreationTimestamp
	updatedRun.DeletionTimestamp = existingRun.DeletionTimestamp.DeepCopy()
	if statusOnly {
		updatedRun.Labels = maps.Clone(existingRun.Labels)
		updatedRun.Annotations = maps.Clone(existingRun.Annotations)
		updatedRun.OwnerReferences = cloneKubernetesOwnerReferences(existingRun.OwnerReferences)
		updatedRun.Finalizers = slices.Clone(existingRun.Finalizers)
		updatedRun.Generation = existingRun.Generation
		updatedRun.Spec = *existingRun.Spec.DeepCopy()
		return
	}
	updatedRun.Status = *existingRun.Status.DeepCopy()
	generation := existingRun.Generation
	if !equality.Semantic.DeepEqual(existingRun.Spec, updatedRun.Spec) {
		generation++
	}
	updatedRun.Generation = generation
}

func (a *runObjectAdapter) OwnerReferences(object Object) []ownerReferenceEntry {
	run, ok := asRun(object)
	if !ok {
		return nil
	}
	entries := make([]ownerReferenceEntry, 0, len(run.OwnerReferences))
	for _, reference := range run.OwnerReferences {
		entries = append(entries, ownerReferenceEntry{
			kind: reference.Kind,
			name: reference.Name,
			uid:  string(reference.UID),
		})
	}
	return entries
}

func (a *runObjectAdapter) RemoveOwnerReference(object Object, ownerKind, ownerUID string) {
	run, ok := asRun(object)
	if !ok {
		return
	}
	filtered := make([]metav1.OwnerReference, 0, len(run.OwnerReferences))
	for _, reference := range run.OwnerReferences {
		if reference.Kind == ownerKind && string(reference.UID) == ownerUID {
			continue
		}
		filtered = append(filtered, reference)
	}
	run.OwnerReferences = filtered
}

func (a *runObjectAdapter) Marshal(object Object) ([]byte, error) {
	run, ok := asRun(object)
	if !ok {
		return nil, fmt.Errorf("unexpected object type %T for kind %q", object, a.kind)
	}
	run.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
	data, err := json.Marshal(run)
	if err != nil {
		return nil, fmt.Errorf("marshaling %s JSON: %w", KindRun, err)
	}
	return data, nil
}

func (a *runObjectAdapter) Unmarshal(data []byte) (Object, error) {
	run := &apiv1alpha1.Run{}
	if err := json.Unmarshal(data, run); err != nil {
		return nil, fmt.Errorf("unmarshaling %s JSON: %w", KindRun, err)
	}
	run.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
	return run, nil
}

func cloneKubernetesOwnerReferences(references []metav1.OwnerReference) []metav1.OwnerReference {
	if len(references) == 0 {
		return nil
	}
	cloned := make([]metav1.OwnerReference, len(references))
	for i := range references {
		references[i].DeepCopyInto(&cloned[i])
	}
	return cloned
}
