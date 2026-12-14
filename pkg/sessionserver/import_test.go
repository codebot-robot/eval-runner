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

package sessionserver_test

import (
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
)

func TestImportRunsPreservesFieldsAndIsIdempotent(t *testing.T) {
	ctx := t.Context()
	sourceStore, _, sourceClient, _, _ := startTestServer(t, sessionserver.StoreOptions{})
	destinationStore, _, destinationClient, _, _ := startTestServer(t, sessionserver.StoreOptions{})

	historicalCreatedAt := metav1.NewTime(time.Date(2026, 1, 15, 8, 30, 0, 0, time.UTC))
	existingCreatedAt := metav1.NewTime(time.Date(2026, 2, 1, 12, 0, 0, 0, time.UTC))
	historicalRun := &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "run-historical",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-historical-1"),
			Generation:        4,
			CreationTimestamp: historicalCreatedAt,
			Labels:            map[string]string{"cohort": "baseline", "repo": "example"},
			Annotations:       map[string]string{"evalrunner.gke-labs.dev/note": "from-kube"},
			Finalizers:        []string{"evalrunner.gke-labs.dev/test"},
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: sessionserver.APIVersion,
				Kind:       "Comparison",
				Name:       "pr-42",
				UID:        types.UID("comp-uid-42"),
			}},
			ManagedFields: []metav1.ManagedFieldsEntry{{Manager: "kubectl"}},
		},
		Spec: apiv1alpha1.RunSpec{
			Repo:   apiv1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "0123456789abcdef"},
			Model:  "google/gemini-2.5-flash",
			Cohort: "baseline",
		},
		Status: apiv1alpha1.RunStatus{
			Phase:   apiv1alpha1.RunPhaseCompleted,
			Message: "all evals completed",
			Summary: &apiv1alpha1.RunSummary{EvalsTotal: 2, EvalsCompleted: 2, TotalSamples: 16},
		},
	}
	staleSourceRun := &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:              "run-existing",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-existing-1"),
			CreationTimestamp: existingCreatedAt,
		},
		Spec:   apiv1alpha1.RunSpec{Repo: apiv1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "fedcba9876543210"}},
		Status: apiv1alpha1.RunStatus{Phase: apiv1alpha1.RunPhaseRunning, Message: "stale kube state"},
	}
	otherNamespaceRun := &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-other", Namespace: "other-namespace"},
		Spec:       apiv1alpha1.RunSpec{Repo: apiv1alpha1.RepoSpec{URL: "https://github.com/example/repo.git", Commit: "aaaaaaaaaaaaaaaa"}},
	}

	for _, run := range []*apiv1alpha1.Run{historicalRun, staleSourceRun, otherNamespaceRun} {
		if _, err := sourceStore.ImportRun(ctx, run); err != nil {
			t.Fatalf("seeding source Run %s/%s failed: %v", run.Namespace, run.Name, err)
		}
	}

	newerDestinationRun := staleSourceRun.DeepCopy()
	newerDestinationRun.Status = apiv1alpha1.RunStatus{Phase: apiv1alpha1.RunPhaseCompleted, Message: "newer sqlite state"}
	if _, err := destinationStore.ImportRun(ctx, newerDestinationRun); err != nil {
		t.Fatalf("seeding destination Run failed: %v", err)
	}

	firstResult, err := sessionserver.ImportRuns(ctx, sourceClient, destinationStore, "eval-runner")
	if err != nil {
		t.Fatalf("first ImportRuns failed: %v", err)
	}
	if firstResult != (sessionserver.ImportRunsResult{Imported: 1, Skipped: 1}) {
		t.Fatalf("first ImportRuns result = %+v, want {Imported:1 Skipped:1}", firstResult)
	}

	var imported apiv1alpha1.Run
	if err := destinationClient.Get(ctx, client.ObjectKey{Namespace: "eval-runner", Name: "run-historical"}, &imported); err != nil {
		t.Fatalf("Get imported Run failed: %v", err)
	}
	if diff := cmp.Diff(historicalRun.Spec, imported.Spec); diff != "" {
		t.Errorf("imported Spec mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(historicalRun.Status, imported.Status); diff != "" {
		t.Errorf("imported Status mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(historicalRun.Labels, imported.Labels); diff != "" {
		t.Errorf("imported Labels mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(historicalRun.Annotations, imported.Annotations); diff != "" {
		t.Errorf("imported Annotations mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(historicalRun.Finalizers, imported.Finalizers); diff != "" {
		t.Errorf("imported Finalizers mismatch (-want +got):\n%s", diff)
	}
	if diff := cmp.Diff(historicalRun.OwnerReferences, imported.OwnerReferences); diff != "" {
		t.Errorf("imported OwnerReferences mismatch (-want +got):\n%s", diff)
	}
	if !imported.CreationTimestamp.Equal(&historicalCreatedAt) {
		t.Errorf("imported CreationTimestamp = %v, want %v", imported.CreationTimestamp, historicalCreatedAt)
	}
	if imported.UID != historicalRun.UID || imported.Generation != historicalRun.Generation {
		t.Errorf("imported UID/Generation = %q/%d, want %q/%d", imported.UID, imported.Generation, historicalRun.UID, historicalRun.Generation)
	}
	if len(imported.ManagedFields) != 0 || imported.ResourceVersion == "" {
		t.Errorf("expected cleared ManagedFields and assigned ResourceVersion, got managedFields=%d resourceVersion=%q", len(imported.ManagedFields), imported.ResourceVersion)
	}

	selector, err := labels.Parse("cohort=baseline,repo=example")
	if err != nil {
		t.Fatalf("labels.Parse failed: %v", err)
	}
	var filtered apiv1alpha1.RunList
	if err := destinationClient.List(ctx, &filtered, client.InNamespace("eval-runner"), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		t.Fatalf("label-selector List failed: %v", err)
	}
	if len(filtered.Items) != 1 || filtered.Items[0].Name != "run-historical" {
		t.Fatalf("label-selector List returned %d items, want [run-historical]", len(filtered.Items))
	}

	var existing apiv1alpha1.Run
	if err := destinationClient.Get(ctx, client.ObjectKey{Namespace: "eval-runner", Name: "run-existing"}, &existing); err != nil {
		t.Fatalf("Get existing Run failed: %v", err)
	}
	if existing.Status.Phase != apiv1alpha1.RunPhaseCompleted || existing.Status.Message != "newer sqlite state" {
		t.Errorf("existing Run overwritten: got status %+v, want newer sqlite state", existing.Status)
	}

	var other apiv1alpha1.Run
	if err := destinationClient.Get(ctx, client.ObjectKey{Namespace: "other-namespace", Name: "run-other"}, &other); !apierrors.IsNotFound(err) {
		t.Errorf("other-namespace Run should not be imported, err=%v", err)
	}

	secondResult, err := sessionserver.ImportRuns(ctx, sourceClient, destinationStore, "eval-runner")
	if err != nil {
		t.Fatalf("second ImportRuns failed: %v", err)
	}
	if secondResult != (sessionserver.ImportRunsResult{Imported: 0, Skipped: 2}) {
		t.Fatalf("second ImportRuns result = %+v, want {Imported:0 Skipped:2}", secondResult)
	}
}
