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
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
)

const importRunsPageSize int64 = 500

// ImportRunsResult summarizes how many Run objects were imported versus skipped.
type ImportRunsResult struct {
	Imported int
	Skipped  int
}

// ImportRun inserts an existing Run into SQLite while preserving its spec,
// status, labels, annotations, creation timestamp, UID, generation, finalizers,
// and ownerReferences. If a Run with the same namespace and name already exists,
// ImportRun leaves the existing record untouched and returns an AlreadyExists error.
func (s *Store) ImportRun(ctx context.Context, input *apiv1alpha1.Run) (*apiv1alpha1.Run, error) {
	if input == nil {
		return nil, apierrors.NewBadRequest("run is required")
	}
	if input.Namespace == "" {
		return nil, apierrors.NewBadRequest("namespace is required")
	}
	if input.Name == "" {
		return nil, apierrors.NewBadRequest("metadata.name is required")
	}

	run := input.DeepCopy()
	run.TypeMeta = metav1.TypeMeta{APIVersion: APIVersion, Kind: KindRun}
	run.ResourceVersion = ""
	run.ManagedFields = nil
	if run.UID == "" {
		run.UID = types.UID(uuid.NewString())
	}
	if run.Generation <= 0 {
		run.Generation = 1
	}
	if run.CreationTimestamp.IsZero() {
		run.CreationTimestamp = metav1.NewTime(s.now().Truncate(time.Second))
	}

	created, err := s.insertNewObject(ctx, runAdapter, run)
	if err != nil {
		return nil, err
	}
	return created.(*apiv1alpha1.Run), nil
}

// ImportRuns lists Run objects in namespace from source and inserts any that do
// not yet exist in store. Existing SQLite records are never overwritten.
func ImportRuns(ctx context.Context, source client.Reader, store *Store, namespace string) (ImportRunsResult, error) {
	var result ImportRunsResult
	if source == nil {
		return result, fmt.Errorf("source reader is required")
	}
	if store == nil {
		return result, fmt.Errorf("destination store is required")
	}
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return result, fmt.Errorf("namespace is required")
	}

	var continueToken string
	for {
		var runList apiv1alpha1.RunList
		listOptions := []client.ListOption{
			client.InNamespace(namespace),
			client.Limit(importRunsPageSize),
		}
		if continueToken != "" {
			listOptions = append(listOptions, client.Continue(continueToken))
		}
		if err := source.List(ctx, &runList, listOptions...); err != nil {
			return result, fmt.Errorf("listing Runs in namespace %q: %w", namespace, err)
		}

		for i := range runList.Items {
			run := runList.Items[i]
			if run.Namespace == "" {
				run.Namespace = namespace
			}
			if _, err := store.ImportRun(ctx, &run); err != nil {
				if apierrors.IsAlreadyExists(err) {
					result.Skipped++
					continue
				}
				return result, fmt.Errorf("importing Run %s/%s: %w", run.Namespace, run.Name, err)
			}
			result.Imported++
		}

		if runList.Continue == "" {
			break
		}
		continueToken = runList.Continue
	}

	return result, nil
}
