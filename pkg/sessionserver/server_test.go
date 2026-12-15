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
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"reflect"
	"strconv"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
	"google.golang.org/protobuf/proto"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/sessionserver"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

func newTestScheme(t *testing.T) *runtime.Scheme {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := apiv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("AddToScheme failed: %v", err)
	}
	return scheme
}

func startTestServer(t *testing.T, options sessionserver.StoreOptions) (*sessionserver.Store, *httptest.Server, client.WithWatch, *rest.Config, *runtime.Scheme) {
	t.Helper()
	if options.Path == "" {
		options.Path = filepath.Join(t.TempDir(), "sessions.db")
	}
	store, err := sessionserver.OpenStore(options)
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	httpServer := httptest.NewServer(sessionserver.NewServer(store))
	t.Cleanup(httpServer.Close)

	scheme := newTestScheme(t)
	restConfig := &rest.Config{
		Host: httpServer.URL,
		QPS:  -1,
	}
	kubeClient, err := client.NewWithWatch(restConfig, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("client.NewWithWatch failed: %v", err)
	}
	return store, httpServer, kubeClient, restConfig, scheme
}

func roundTripThroughProtoJSON[K any, P proto.Message](t *testing.T, input *K, newProto func() P) *K {
	t.Helper()
	inputJSON, err := json.Marshal(input)
	if err != nil {
		t.Fatalf("json.Marshal(%T) failed: %v", input, err)
	}
	protoObject := newProto()
	if err := json.Unmarshal(inputJSON, protoObject); err != nil {
		t.Fatalf("json.Unmarshal into %T failed: %v", protoObject, err)
	}
	wireBytes, err := proto.Marshal(protoObject)
	if err != nil {
		t.Fatalf("proto.Marshal(%T) failed: %v", protoObject, err)
	}
	reloadedProto := newProto()
	if err := proto.Unmarshal(wireBytes, reloadedProto); err != nil {
		t.Fatalf("proto.Unmarshal(%T) failed: %v", reloadedProto, err)
	}
	outputJSON, err := json.Marshal(reloadedProto)
	if err != nil {
		t.Fatalf("json.Marshal(%T) failed: %v", reloadedProto, err)
	}
	var output K
	if err := json.Unmarshal(outputJSON, &output); err != nil {
		t.Fatalf("json.Unmarshal into %T failed: %v", &output, err)
	}
	return &output
}

func TestProtoJSONWireRoundTrip(t *testing.T) {
	now := metav1.NewTime(time.Date(2026, 12, 12, 10, 20, 30, 0, time.UTC))
	later := metav1.NewTime(now.Add(5 * time.Minute))
	micro := metav1.NewMicroTime(time.Date(2026, 12, 12, 10, 21, 30, 123456000, time.UTC))
	controllerTrue := true
	controllerFalse := false
	blockOwnerDeletionTrue := true

	session := &apiv1alpha1.Session{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sessionserver.APIVersion,
			Kind:       sessionserver.KindSession,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "session-1",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-session-1"),
			ResourceVersion:   "42",
			Generation:        3,
			CreationTimestamp: now,
			Labels:            map[string]string{apiv1alpha1.LabelSessionRun: "run-1"},
			Annotations:       map[string]string{"example.com/key": "val"},
			OwnerReferences: []metav1.OwnerReference{
				{
					APIVersion:         sessionserver.APIVersion,
					Kind:               "Run",
					Name:               "run-1",
					UID:                types.UID("uid-run-1"),
					Controller:         &controllerTrue,
					BlockOwnerDeletion: &blockOwnerDeletionTrue,
				},
				{
					APIVersion:         sessionserver.APIVersion,
					Kind:               "Run",
					Name:               "run-secondary",
					UID:                types.UID("uid-run-2"),
					Controller:         &controllerFalse,
					BlockOwnerDeletion: nil,
				},
			},
			Finalizers: []string{"evalrunner.gke-labs.dev/test"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:               "run-1",
			EvalID:                "eval/alpha",
			EvalAttempt:           2,
			Model:                 "gemini-2.5-pro",
			SystemPrompt:          "be concise",
			Instruction:           "fix the test",
			Sandbox:               apiv1alpha1.SessionSandboxReference{Name: "sb-1", Namespace: "eval-runner-sandbox", AuthSecretName: "auth-1"},
			WorkingDir:            "/workspace",
			Env:                   map[string]string{"FOO": "bar"},
			MaxSteps:              25,
			MaxOutputBytes:        65536,
			CommandTimeoutSeconds: 120,
			Deadline:              &later,
		},
		Status: apiv1alpha1.SessionStatus{
			Phase:   apiv1alpha1.SessionPhaseSucceeded,
			Outcome: apiv1alpha1.SessionOutcomeCompleted,
			Message: "done",
			Conditions: []metav1.Condition{{
				Type:               "Ready",
				Status:             metav1.ConditionTrue,
				ObservedGeneration: 3,
				LastTransitionTime: now,
				Reason:             "Completed",
				Message:            "finished cleanly",
			}},
			Turns:                     4,
			MessageCount:              9,
			Tokens:                    &apiv1alpha1.EvalTokens{Input: 100, Output: 50, Total: 150, Reasoning: 20, CacheRead: 10, CacheWrite: 5},
			ModelDurationMilliseconds: 1234,
			ToolDurationMilliseconds:  5678,
			DurationMilliseconds:      6912,
			StartedAt:                 &now,
			FinishedAt:                &later,
			ObservedAt:                &later,
		},
	}

	gotSession := roundTripThroughProtoJSON(t, session, func() *protov1alpha1.Session { return &protov1alpha1.Session{} })
	if diff := cmp.Diff(session, gotSession); diff != "" {
		t.Fatalf("Session proto+JSON round-trip mismatch (-want +got):\n%s", diff)
	}

	message := &apiv1alpha1.SessionMessage{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sessionserver.APIVersion,
			Kind:       sessionserver.KindSessionMessage,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:              "session-1-0001",
			Namespace:         "eval-runner",
			UID:               types.UID("uid-msg-1"),
			ResourceVersion:   "43",
			Generation:        1,
			CreationTimestamp: now,
			Labels: map[string]string{
				apiv1alpha1.LabelSession:    "session-1",
				apiv1alpha1.LabelSessionRun: "run-1",
			},
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "session-1",
			RunName:     "run-1",
			Sequence:    1,
			Turn:        1,
			Role:        apiv1alpha1.SessionMessageRoleTool,
			Text:        "run command",
		},
		Status: apiv1alpha1.SessionMessageStatus{
			Phase:   apiv1alpha1.SessionMessagePhaseRunning,
			Message: "executing",
			Text:    "output text",
			ToolCalls: []apiv1alpha1.SessionToolCall{{
				ID:      "call-1",
				Command: "echo hi",
				Opaque:  "opaque-token",
			}},
			ToolResults: []apiv1alpha1.SessionToolResult{{
				ID:                   "call-1",
				Command:              "echo hi",
				Output:               "hi\n",
				ExitCode:             0,
				DurationMilliseconds: 42,
			}},
			ModelDurationMilliseconds: 321,
			Tokens:                    &apiv1alpha1.EvalTokens{Input: 10, Output: 5, Total: 15},
			ActiveToolExecution: &apiv1alpha1.SessionToolExecution{
				CallIndex:   0,
				ExecutionID: "session-1-0001-t00",
				StartedAt:   &micro,
			},
			StartedAt:  &now,
			FinishedAt: &later,
		},
	}

	gotMessage := roundTripThroughProtoJSON(t, message, func() *protov1alpha1.SessionMessage { return &protov1alpha1.SessionMessage{} })
	if diff := cmp.Diff(message, gotMessage); diff != "" {
		t.Fatalf("SessionMessage proto+JSON round-trip mismatch (-want +got):\n%s", diff)
	}

	// Verify proto3 zero values (such as Sequence: 0 on the initial user message) round-trip cleanly.
	zeroSequenceMessage := &apiv1alpha1.SessionMessage{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sessionserver.APIVersion,
			Kind:       sessionserver.KindSessionMessage,
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:      "session-1-0000",
			Namespace: "eval-runner",
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "session-1",
			Sequence:    0,
			Turn:        0,
			Role:        apiv1alpha1.SessionMessageRoleUser,
			Text:        "initial prompt",
		},
	}
	gotZeroSequence := roundTripThroughProtoJSON(t, zeroSequenceMessage, func() *protov1alpha1.SessionMessage { return &protov1alpha1.SessionMessage{} })
	if diff := cmp.Diff(zeroSequenceMessage, gotZeroSequence); diff != "" {
		t.Fatalf("zero-sequence SessionMessage round-trip mismatch (-want +got):\n%s", diff)
	}
}

func TestControllerRuntimeClientCRUDAndStatus(t *testing.T) {
	ctx := t.Context()
	_, httpServer, kubeClient, _, scheme := startTestServer(t, sessionserver.StoreOptions{})

	// Verify health endpoints.
	for _, endpoint := range []string{"/healthz", "/readyz"} {
		resp, err := http.Get(httpServer.URL + endpoint)
		if err != nil {
			t.Fatalf("GET %s failed: %v", endpoint, err)
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status = %d, want 200", endpoint, resp.StatusCode)
		}
	}

	// Missing object returns NotFound.
	var missing apiv1alpha1.Session
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "missing"}, &missing); !apierrors.IsNotFound(err) {
		t.Fatalf("Get missing session err = %v, want NotFound", err)
	}

	// Create Session (status supplied on Create must be ignored, matching CRD status subresource semantics).
	session := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-1"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:     "run-1",
			EvalID:      "eval-1",
			Model:       "mockllm/test",
			Instruction: "solve task",
		},
		Status: apiv1alpha1.SessionStatus{
			Phase: apiv1alpha1.SessionPhaseSucceeded,
		},
	}
	if err := kubeClient.Create(ctx, session); err != nil {
		t.Fatalf("Create session failed: %v", err)
	}
	if session.UID == "" {
		t.Fatalf("expected non-empty UID after Create")
	}
	if session.ResourceVersion == "" {
		t.Fatalf("expected non-empty ResourceVersion after Create")
	}
	if session.Generation != 1 {
		t.Fatalf("Generation = %d, want 1", session.Generation)
	}
	if session.CreationTimestamp.IsZero() {
		t.Fatalf("expected non-zero CreationTimestamp after Create")
	}
	if session.Status.Phase != "" {
		t.Fatalf("Status.Phase after Create = %q, want empty", session.Status.Phase)
	}

	// Duplicate Create returns AlreadyExists.
	duplicate := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "sess-1", Namespace: "eval-runner"},
		Spec:       session.Spec,
	}
	if err := kubeClient.Create(ctx, duplicate); !apierrors.IsAlreadyExists(err) {
		t.Fatalf("duplicate Create err = %v, want AlreadyExists", err)
	}

	// Update /status subresource.
	staleCopy := session.DeepCopy()
	startedAt := metav1.NewTime(time.Now().UTC().Truncate(time.Second))
	session.Status.Phase = apiv1alpha1.SessionPhaseRunning
	session.Status.Turns = 1
	session.Status.StartedAt = &startedAt
	session.Status.Tokens = &apiv1alpha1.EvalTokens{Input: 12, Output: 8, Total: 20}
	if err := kubeClient.Status().Update(ctx, session); err != nil {
		t.Fatalf("Status().Update failed: %v", err)
	}
	if session.Generation != 1 {
		t.Fatalf("Generation changed after Status().Update: got %d, want 1", session.Generation)
	}
	if session.ResourceVersion == staleCopy.ResourceVersion {
		t.Fatalf("expected ResourceVersion to advance after Status().Update")
	}

	// Stale ResourceVersion must fail with 409 Conflict, and RetryOnConflict must recover.
	staleCopy.Status.Turns = 2
	if err := kubeClient.Status().Update(ctx, staleCopy); !apierrors.IsConflict(err) {
		t.Fatalf("stale Status().Update err = %v, want Conflict", err)
	}

	conflictAttempts := 0
	if err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		conflictAttempts++
		var target *apiv1alpha1.Session
		if conflictAttempts == 1 {
			target = staleCopy.DeepCopy()
		} else {
			var latest apiv1alpha1.Session
			if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-1"}, &latest); err != nil {
				return err
			}
			target = &latest
		}
		target.Status.Turns = 2
		return kubeClient.Status().Update(ctx, target)
	}); err != nil {
		t.Fatalf("RetryOnConflict failed: %v", err)
	}
	if conflictAttempts != 2 {
		t.Fatalf("conflictAttempts = %d, want 2", conflictAttempts)
	}

	// Main resource Update preserves status and bumps Generation on Spec change.
	var fetched apiv1alpha1.Session
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-1"}, &fetched); err != nil {
		t.Fatalf("Get session failed: %v", err)
	}
	fetched.Annotations = map[string]string{"note": "annotation-only"}
	fetched.Status.Phase = apiv1alpha1.SessionPhaseFailed // must be ignored by main resource Update
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("Update metadata failed: %v", err)
	}
	if fetched.Generation != 1 {
		t.Fatalf("metadata-only Update bumped Generation to %d, want 1", fetched.Generation)
	}
	if fetched.Status.Phase != apiv1alpha1.SessionPhaseRunning || fetched.Status.Turns != 2 {
		t.Fatalf("main Update clobbered status: %+v", fetched.Status)
	}

	fetched.Spec.MaxSteps = 10
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("Update spec failed: %v", err)
	}
	if fetched.Generation != 2 {
		t.Fatalf("spec Update Generation = %d, want 2", fetched.Generation)
	}

	// MergePatch on main resource and Status().Patch.
	patchBase := fetched.DeepCopy()
	fetched.Annotations["patched"] = "yes"
	if err := kubeClient.Patch(ctx, &fetched, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("MergePatch failed: %v", err)
	}
	if fetched.Annotations["patched"] != "yes" {
		t.Fatalf("expected annotation patched=yes, got %v", fetched.Annotations)
	}

	statusPatchBase := fetched.DeepCopy()
	fetched.Status.Phase = apiv1alpha1.SessionPhaseSucceeded
	fetched.Status.Outcome = apiv1alpha1.SessionOutcomeCompleted
	if err := kubeClient.Status().Patch(ctx, &fetched, client.MergeFrom(statusPatchBase)); err != nil {
		t.Fatalf("Status().Patch failed: %v", err)
	}
	if fetched.Status.Phase != apiv1alpha1.SessionPhaseSucceeded || fetched.Status.Outcome != apiv1alpha1.SessionOutcomeCompleted {
		t.Fatalf("unexpected status after Status().Patch: %+v", fetched.Status)
	}

	// JSONPatch on main resource.
	jsonPatch := client.RawPatch(types.JSONPatchType, []byte(`[{"op":"add","path":"/metadata/annotations/jsonPatched","value":"ok"}]`))
	if err := kubeClient.Patch(ctx, &fetched, jsonPatch); err != nil {
		t.Fatalf("JSONPatch failed: %v", err)
	}
	if fetched.Annotations["jsonPatched"] != "ok" {
		t.Fatalf("expected annotation jsonPatched=ok, got %v", fetched.Annotations)
	}

	// Create and update SessionMessage with MicroTime in ActiveToolExecution.
	message := &apiv1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-1-0001",
			Namespace: "eval-runner",
			Labels: map[string]string{
				apiv1alpha1.LabelSession:    "sess-1",
				apiv1alpha1.LabelSessionRun: "run-1",
			},
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "sess-1",
			RunName:     "run-1",
			Sequence:    1,
			Turn:        1,
			Role:        apiv1alpha1.SessionMessageRoleTool,
		},
	}
	if err := controllerutil.SetControllerReference(&fetched, message, scheme); err != nil {
		t.Fatalf("SetControllerReference failed: %v", err)
	}
	if err := kubeClient.Create(ctx, message); err != nil {
		t.Fatalf("Create SessionMessage failed: %v", err)
	}

	microTime := metav1.NewMicroTime(time.Date(2026, 12, 12, 11, 22, 33, 654321000, time.UTC))
	message.Status.Phase = apiv1alpha1.SessionMessagePhaseRunning
	message.Status.ActiveToolExecution = &apiv1alpha1.SessionToolExecution{
		CallIndex:   0,
		ExecutionID: "sess-1-0001-t00",
		StartedAt:   &microTime,
	}
	if err := kubeClient.Status().Update(ctx, message); err != nil {
		t.Fatalf("SessionMessage Status().Update failed: %v", err)
	}

	var fetchedMessage apiv1alpha1.SessionMessage
	if err := kubeClient.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-1-0001"}, &fetchedMessage); err != nil {
		t.Fatalf("Get SessionMessage failed: %v", err)
	}
	if fetchedMessage.Status.ActiveToolExecution == nil || fetchedMessage.Status.ActiveToolExecution.StartedAt == nil {
		t.Fatalf("expected ActiveToolExecution.StartedAt to be preserved")
	}
	if !fetchedMessage.Status.ActiveToolExecution.StartedAt.Equal(&microTime) {
		t.Fatalf("ActiveToolExecution.StartedAt = %v, want %v", fetchedMessage.Status.ActiveToolExecution.StartedAt, microTime)
	}
}

func TestControllerRuntimeListAndFiltering(t *testing.T) {
	ctx := t.Context()
	_, _, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{})

	sessions := []struct {
		namespace string
		name      string
		runName   string
		tier      string
	}{
		{"ns-a", "sess-1", "run-1", "fast"},
		{"ns-a", "sess-2", "run-1", "slow"},
		{"ns-a", "sess-3", "run-2", "fast"},
		{"ns-b", "sess-4", "run-1", "fast"},
	}
	for _, item := range sessions {
		if err := kubeClient.Create(ctx, &apiv1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{
				Name:      item.name,
				Namespace: item.namespace,
				Labels: map[string]string{
					apiv1alpha1.LabelSessionRun: item.runName,
					"tier":                      item.tier,
				},
			},
			Spec: apiv1alpha1.SessionSpec{RunName: item.runName},
		}); err != nil {
			t.Fatalf("Create %s/%s failed: %v", item.namespace, item.name, err)
		}
	}

	// Cluster-wide list.
	var allList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &allList); err != nil {
		t.Fatalf("cluster-wide List failed: %v", err)
	}
	if len(allList.Items) != 4 {
		t.Fatalf("cluster-wide List len = %d, want 4", len(allList.Items))
	}
	if allList.ResourceVersion == "" {
		t.Fatalf("expected List ResourceVersion to be set")
	}

	// Namespace + MatchingLabels list.
	var filteredList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &filteredList,
		client.InNamespace("ns-a"),
		client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-1"},
	); err != nil {
		t.Fatalf("namespaced label List failed: %v", err)
	}
	if len(filteredList.Items) != 2 {
		t.Fatalf("filtered List len = %d, want 2", len(filteredList.Items))
	}

	// Multi-label selector (equality + set-based).
	selector, err := labels.Parse(apiv1alpha1.LabelSessionRun + "=run-1,tier in (fast)")
	if err != nil {
		t.Fatalf("labels.Parse failed: %v", err)
	}
	var setList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &setList, client.InNamespace("ns-a"), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		t.Fatalf("set-based label List failed: %v", err)
	}
	if len(setList.Items) != 1 || setList.Items[0].Name != "sess-1" {
		t.Fatalf("set-based List got %+v, want [sess-1]", setList.Items)
	}

	// Field selector on metadata.name.
	var fieldList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &fieldList,
		client.InNamespace("ns-a"),
		client.MatchingFieldsSelector{Selector: fields.OneTermEqualSelector("metadata.name", "sess-3")},
	); err != nil {
		t.Fatalf("fieldSelector List failed: %v", err)
	}
	if len(fieldList.Items) != 1 || fieldList.Items[0].Name != "sess-3" {
		t.Fatalf("fieldSelector List got %+v, want [sess-3]", fieldList.Items)
	}

	// Pagination with limit & continue (namespaced).
	var collected []string
	continueToken := ""
	pages := 0
	for {
		var page apiv1alpha1.SessionList
		if err := kubeClient.List(ctx, &page, client.InNamespace("ns-a"), client.Limit(2), client.Continue(continueToken)); err != nil {
			t.Fatalf("paginated List page %d failed: %v", pages, err)
		}
		pages++
		for _, item := range page.Items {
			collected = append(collected, item.Name)
		}
		if page.Continue == "" {
			break
		}
		continueToken = page.Continue
	}
	if pages != 2 || !reflect.DeepEqual(collected, []string{"sess-1", "sess-2", "sess-3"}) {
		t.Fatalf("paginated List pages=%d items=%v, want pages=2 items=[sess-1 sess-2 sess-3]", pages, collected)
	}

	// Cluster-wide label-filtered pagination across namespaces and exact-limit boundary
	// (3 matching items across ns-a/ns-b with limit=3 must not emit a spurious continue token).
	var clusterCollected []string
	continueToken = ""
	for {
		var page apiv1alpha1.SessionList
		if err := kubeClient.List(ctx, &page,
			client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-1"},
			client.Limit(2),
			client.Continue(continueToken),
		); err != nil {
			t.Fatalf("cluster-wide paginated List failed: %v", err)
		}
		for _, item := range page.Items {
			clusterCollected = append(clusterCollected, item.Namespace+"/"+item.Name)
		}
		if page.Continue == "" {
			break
		}
		continueToken = page.Continue
	}
	if !reflect.DeepEqual(clusterCollected, []string{"ns-a/sess-1", "ns-a/sess-2", "ns-b/sess-4"}) {
		t.Fatalf("cluster-wide paginated List = %v, want [ns-a/sess-1 ns-a/sess-2 ns-b/sess-4]", clusterCollected)
	}

	var exactPage apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &exactPage,
		client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-1"},
		client.Limit(3),
	); err != nil {
		t.Fatalf("exact-limit List failed: %v", err)
	}
	if len(exactPage.Items) != 3 || exactPage.Continue != "" {
		t.Fatalf("exact-limit List len=%d continue=%q, want len=3 continue=\"\"", len(exactPage.Items), exactPage.Continue)
	}

	// DeleteAllOf with namespace + MatchingLabels.
	if err := kubeClient.DeleteAllOf(ctx, &apiv1alpha1.Session{}, client.InNamespace("ns-a"), client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-1"}); err != nil {
		t.Fatalf("DeleteAllOf failed: %v", err)
	}
	var remaining apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &remaining, client.InNamespace("ns-a")); err != nil {
		t.Fatalf("List after DeleteAllOf failed: %v", err)
	}
	if len(remaining.Items) != 1 || remaining.Items[0].Name != "sess-3" {
		t.Fatalf("remaining items after DeleteAllOf = %+v, want [sess-3]", remaining.Items)
	}
}

func TestOwnerReferencesCascadeDeleteAndFinalizers(t *testing.T) {
	ctx := t.Context()
	_, _, kubeClient, _, scheme := startTestServer(t, sessionserver.StoreOptions{})

	createSessionWithMessages := func(name string, finalizers []string) (*apiv1alpha1.Session, []*apiv1alpha1.SessionMessage) {
		session := &apiv1alpha1.Session{
			ObjectMeta: metav1.ObjectMeta{
				Name:       name,
				Namespace:  "eval-runner",
				Finalizers: finalizers,
			},
			Spec: apiv1alpha1.SessionSpec{RunName: "run-1"},
		}
		if err := kubeClient.Create(ctx, session); err != nil {
			t.Fatalf("Create session %s failed: %v", name, err)
		}
		var messages []*apiv1alpha1.SessionMessage
		for sequence := int32(1); sequence <= 2; sequence++ {
			message := &apiv1alpha1.SessionMessage{
				ObjectMeta: metav1.ObjectMeta{
					Name:      name + "-msg-" + strconv.FormatInt(int64(sequence), 10),
					Namespace: "eval-runner",
					Labels:    map[string]string{apiv1alpha1.LabelSession: name},
				},
				Spec: apiv1alpha1.SessionMessageSpec{
					SessionName: name,
					Sequence:    sequence,
					Role:        apiv1alpha1.SessionMessageRoleUser,
				},
			}
			if err := controllerutil.SetControllerReference(session, message, scheme); err != nil {
				t.Fatalf("SetControllerReference failed: %v", err)
			}
			if err := kubeClient.Create(ctx, message); err != nil {
				t.Fatalf("Create message %s failed: %v", message.Name, err)
			}
			messages = append(messages, message)
		}
		return session, messages
	}

	// Default (Background) deletion cascades to owned SessionMessages.
	cascadeSession, cascadeMessages := createSessionWithMessages("sess-cascade", nil)
	if err := kubeClient.Delete(ctx, cascadeSession); err != nil {
		t.Fatalf("Delete cascadeSession failed: %v", err)
	}
	for _, message := range cascadeMessages {
		var check apiv1alpha1.SessionMessage
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(message), &check); !apierrors.IsNotFound(err) {
			t.Fatalf("expected owned message %s to be cascade deleted, err=%v", message.Name, err)
		}
	}

	// Orphan propagation keeps owned SessionMessages alive and clears the deleted ownerReference.
	orphanSession, orphanMessages := createSessionWithMessages("sess-orphan", nil)
	if err := kubeClient.Delete(ctx, orphanSession, client.PropagationPolicy(metav1.DeletePropagationOrphan)); err != nil {
		t.Fatalf("Delete orphanSession failed: %v", err)
	}
	for _, message := range orphanMessages {
		var check apiv1alpha1.SessionMessage
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(message), &check); err != nil {
			t.Fatalf("expected orphaned message %s to remain, err=%v", message.Name, err)
		}
		if len(check.OwnerReferences) != 0 {
			t.Fatalf("expected orphaned message %s ownerReferences cleared, got %+v", message.Name, check.OwnerReferences)
		}
	}

	// Finalizer defers deletion until finalizers are removed, then cascades.
	finalizerSession, finalizerMessages := createSessionWithMessages("sess-finalizer", []string{"evalrunner.gke-labs.dev/hold"})
	if err := kubeClient.Delete(ctx, finalizerSession); err != nil {
		t.Fatalf("Delete finalizerSession failed: %v", err)
	}
	var pendingDelete apiv1alpha1.Session
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(finalizerSession), &pendingDelete); err != nil {
		t.Fatalf("expected finalizerSession to remain until finalizer removed, err=%v", err)
	}
	if pendingDelete.DeletionTimestamp.IsZero() {
		t.Fatalf("expected DeletionTimestamp to be set on finalizerSession")
	}

	beforeFinalizerRemovalResourceVersion := mustParseInt64(t, pendingDelete.ResourceVersion)
	pendingDelete.Finalizers = nil
	if err := kubeClient.Update(ctx, &pendingDelete); err != nil {
		t.Fatalf("removing finalizer failed: %v", err)
	}
	afterFinalizerRemovalResourceVersion := mustParseInt64(t, pendingDelete.ResourceVersion)
	if afterFinalizerRemovalResourceVersion <= beforeFinalizerRemovalResourceVersion {
		t.Fatalf("finalizer-removal Update returned stale ResourceVersion %d <= %d", afterFinalizerRemovalResourceVersion, beforeFinalizerRemovalResourceVersion)
	}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(finalizerSession), &pendingDelete); !apierrors.IsNotFound(err) {
		t.Fatalf("expected finalizerSession to be deleted after finalizer removal, err=%v", err)
	}
	for _, message := range finalizerMessages {
		var check apiv1alpha1.SessionMessage
		if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(message), &check); !apierrors.IsNotFound(err) {
			t.Fatalf("expected owned message %s to be cascade deleted after finalizer removal, err=%v", message.Name, err)
		}
	}
}

func TestControllerRuntimeWatch(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	_, _, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{
		MaxWatchEvents: 3,
	})

	// Initial empty list must return a non-zero ResourceVersion ("1") so watching from it
	// exercises SQL replay rather than colliding with Kubernetes's "0" watch sentinel.
	var initialList apiv1alpha1.SessionList
	if err := kubeClient.List(ctx, &initialList, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("initial List failed: %v", err)
	}
	if initialList.ResourceVersion != "1" {
		t.Fatalf("empty initial List ResourceVersion = %q, want \"1\"", initialList.ResourceVersion)
	}

	// Perform Create + Status().Update + Delete BEFORE starting the watch to verify full SQL replay.
	replayedSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-watch-replay",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-watch"},
		},
		Spec: apiv1alpha1.SessionSpec{RunName: "run-watch"},
	}
	if err := kubeClient.Create(ctx, replayedSession); err != nil {
		t.Fatalf("Create replayedSession failed: %v", err)
	}
	replayedSession.Status.Phase = apiv1alpha1.SessionPhaseRunning
	if err := kubeClient.Status().Update(ctx, replayedSession); err != nil {
		t.Fatalf("Status().Update replayedSession failed: %v", err)
	}
	if err := kubeClient.Delete(ctx, replayedSession); err != nil {
		t.Fatalf("Delete replayedSession failed: %v", err)
	}

	// Start watch from initialList.ResourceVersion ("1") with labelSelector.
	watcher, err := kubeClient.Watch(ctx, &apiv1alpha1.SessionList{},
		client.InNamespace("eval-runner"),
		client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-watch"},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: initialList.ResourceVersion}},
	)
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	defer watcher.Stop()

	nextEvent := func() watch.Event {
		t.Helper()
		select {
		case event, ok := <-watcher.ResultChan():
			if !ok {
				t.Fatalf("watch channel closed unexpectedly")
			}
			return event
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for watch event")
			return watch.Event{}
		}
	}

	// 1. Replayed ADDED, MODIFIED, and DELETED events from SQLite watch_events.
	event := nextEvent()
	if event.Type != watch.Added || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-replay" {
		t.Fatalf("replayed event 1 = (%q, %v), want (ADDED, sess-watch-replay)", event.Type, event.Object)
	}
	event = nextEvent()
	if event.Type != watch.Modified || event.Object.(*apiv1alpha1.Session).Status.Phase != apiv1alpha1.SessionPhaseRunning {
		t.Fatalf("replayed event 2 = (%q, %v), want (MODIFIED, Running)", event.Type, event.Object)
	}
	event = nextEvent()
	if event.Type != watch.Deleted || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-replay" {
		t.Fatalf("replayed event 3 = (%q, %v), want (DELETED, sess-watch-replay)", event.Type, event.Object)
	}

	// 2. Live ADDED, MODIFIED, and DELETED events.
	liveSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-watch-live",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-watch"},
		},
		Spec: apiv1alpha1.SessionSpec{RunName: "run-watch"},
	}
	if err := kubeClient.Create(ctx, liveSession); err != nil {
		t.Fatalf("Create liveSession failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Added || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-live" {
		t.Fatalf("live ADDED event = (%q, %v), want (ADDED, sess-watch-live)", event.Type, event.Object)
	}

	liveSession.Status.Phase = apiv1alpha1.SessionPhaseRunning
	if err := kubeClient.Status().Update(ctx, liveSession); err != nil {
		t.Fatalf("Status().Update liveSession failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Modified || event.Object.(*apiv1alpha1.Session).Status.Phase != apiv1alpha1.SessionPhaseRunning {
		t.Fatalf("live MODIFIED event = (%q, %v), want (MODIFIED, Running)", event.Type, event.Object)
	}

	// 3. Label selector transition: entering emits ADDED, exiting emits synthetic DELETED
	//    with the newly allocated ResourceVersion (never rewinding to the stale RV).
	otherSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-watch-other",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-other"},
		},
		Spec: apiv1alpha1.SessionSpec{RunName: "run-other"},
	}
	if err := kubeClient.Create(ctx, otherSession); err != nil {
		t.Fatalf("Create otherSession failed: %v", err)
	}

	patchBase := otherSession.DeepCopy()
	otherSession.Labels[apiv1alpha1.LabelSessionRun] = "run-watch"
	if err := kubeClient.Patch(ctx, otherSession, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("Patch adding matching label failed: %v", err)
	}
	event = nextEvent()
	addedSession := event.Object.(*apiv1alpha1.Session)
	if event.Type != watch.Added || addedSession.Name != "sess-watch-other" {
		t.Fatalf("label-enter event = (%q, %v), want (ADDED, sess-watch-other)", event.Type, event.Object)
	}
	addedResourceVersion := mustParseInt64(t, addedSession.ResourceVersion)

	patchBase = otherSession.DeepCopy()
	otherSession.Labels[apiv1alpha1.LabelSessionRun] = "run-other"
	if err := kubeClient.Patch(ctx, otherSession, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("Patch removing matching label failed: %v", err)
	}
	event = nextEvent()
	deletedSession := event.Object.(*apiv1alpha1.Session)
	if event.Type != watch.Deleted || deletedSession.Name != "sess-watch-other" {
		t.Fatalf("label-exit event = (%q, %v), want (DELETED, sess-watch-other)", event.Type, event.Object)
	}
	deletedResourceVersion := mustParseInt64(t, deletedSession.ResourceVersion)
	if deletedResourceVersion <= addedResourceVersion {
		t.Fatalf("label-exit synthetic DELETED emitted stale ResourceVersion %d <= %d", deletedResourceVersion, addedResourceVersion)
	}

	if err := kubeClient.Delete(ctx, liveSession); err != nil {
		t.Fatalf("Delete liveSession failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Deleted || event.Object.(*apiv1alpha1.Session).Name != "sess-watch-live" {
		t.Fatalf("delete event = (%q, %v), want (DELETED, sess-watch-live)", event.Type, event.Object)
	}

	// 4. Automatic compaction (after >3 writes with MaxWatchEvents=3) expires RV "1" with 410 Gone.
	expiredWatcher, err := kubeClient.Watch(ctx, &apiv1alpha1.SessionList{},
		client.InNamespace("eval-runner"),
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "1"}},
	)
	if err == nil {
		expiredWatcher.Stop()
		t.Fatalf("expected ResourceExpired error watching compacted ResourceVersion 1, got nil")
	}
	if !apierrors.IsResourceExpired(err) {
		t.Fatalf("expected apierrors.IsResourceExpired for compacted ResourceVersion, got %v", err)
	}

	// 5. Watching a future ResourceVersion newer than currentResourceVersion returns 410 Gone.
	futureWatcher, err := kubeClient.Watch(ctx, &apiv1alpha1.SessionList{},
		client.InNamespace("eval-runner"),
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "999999"}},
	)
	if err == nil {
		futureWatcher.Stop()
		t.Fatalf("expected ResourceExpired error watching future ResourceVersion, got nil")
	}
	if !apierrors.IsResourceExpired(err) {
		t.Fatalf("expected apierrors.IsResourceExpired for future ResourceVersion, got %v", err)
	}
}

func TestControllerRuntimeInformerCache(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	_, _, directClient, restConfig, scheme := startTestServer(t, sessionserver.StoreOptions{})

	// Seed an object before the informer starts to verify initial list/WatchList sync.
	seedSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-seed",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-cache"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:     "run-cache",
			Instruction: "initial",
		},
	}
	if err := directClient.Create(ctx, seedSession); err != nil {
		t.Fatalf("Create seedSession failed: %v", err)
	}

	informerCache, err := cache.New(restConfig, cache.Options{
		Scheme: scheme,
		DefaultNamespaces: map[string]cache.Config{
			"eval-runner": {},
		},
	})
	if err != nil {
		t.Fatalf("cache.New failed: %v", err)
	}

	if _, err := informerCache.GetInformer(ctx, &apiv1alpha1.Session{}, cache.BlockUntilSynced(false)); err != nil {
		t.Fatalf("GetInformer Session failed: %v", err)
	}
	if _, err := informerCache.GetInformer(ctx, &apiv1alpha1.SessionMessage{}, cache.BlockUntilSynced(false)); err != nil {
		t.Fatalf("GetInformer SessionMessage failed: %v", err)
	}

	cacheDone := make(chan error, 1)
	go func() {
		cacheDone <- informerCache.Start(ctx)
	}()

	if !informerCache.WaitForCacheSync(ctx) {
		t.Fatalf("WaitForCacheSync returned false")
	}

	// Verify seeded object is immediately visible through the informer cache.
	var cachedSeed apiv1alpha1.Session
	if err := informerCache.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-seed"}, &cachedSeed); err != nil {
		t.Fatalf("informerCache.Get seedSession failed: %v", err)
	}
	if cachedSeed.Spec.Instruction != "initial" {
		t.Fatalf("cached seed instruction = %q, want initial", cachedSeed.Spec.Instruction)
	}

	// Mutate via directClient and verify the informer observes live ADDED, MODIFIED, and DELETED events.
	liveMessage := &apiv1alpha1.SessionMessage{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-seed-0001",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSession: "sess-seed"},
		},
		Spec: apiv1alpha1.SessionMessageSpec{
			SessionName: "sess-seed",
			Sequence:    1,
			Role:        apiv1alpha1.SessionMessageRoleAssistant,
		},
	}
	if err := directClient.Create(ctx, liveMessage); err != nil {
		t.Fatalf("Create liveMessage failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "informer sees created SessionMessage", func() bool {
		var cached apiv1alpha1.SessionMessage
		return informerCache.Get(ctx, client.ObjectKeyFromObject(liveMessage), &cached) == nil
	})

	liveMessage.Status.Phase = apiv1alpha1.SessionMessagePhaseCompleted
	liveMessage.Status.Text = "finished"
	if err := directClient.Status().Update(ctx, liveMessage); err != nil {
		t.Fatalf("Status().Update liveMessage failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "informer sees updated SessionMessage status", func() bool {
		var cached apiv1alpha1.SessionMessage
		if err := informerCache.Get(ctx, client.ObjectKeyFromObject(liveMessage), &cached); err != nil {
			return false
		}
		return cached.Status.Phase == apiv1alpha1.SessionMessagePhaseCompleted && cached.Status.Text == "finished"
	})

	if err := directClient.Delete(ctx, liveMessage); err != nil {
		t.Fatalf("Delete liveMessage failed: %v", err)
	}

	waitForCondition(t, 5*time.Second, "informer sees deleted SessionMessage", func() bool {
		var cached apiv1alpha1.SessionMessage
		err := informerCache.Get(ctx, client.ObjectKeyFromObject(liveMessage), &cached)
		return apierrors.IsNotFound(err)
	})

	cancel()
	select {
	case err := <-cacheDone:
		if err != nil {
			t.Fatalf("informerCache.Start returned error on shutdown: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for informerCache shutdown")
	}
}

func TestSQLitePersistenceAcrossRestart(t *testing.T) {
	ctx := t.Context()
	databasePath := filepath.Join(t.TempDir(), "persistent", "sessions.db")

	// Start first server instance and write data.
	store1, err := sessionserver.OpenStore(sessionserver.StoreOptions{Path: databasePath})
	if err != nil {
		t.Fatalf("OpenStore 1 failed: %v", err)
	}
	server1 := httptest.NewServer(sessionserver.NewServer(store1))
	scheme := newTestScheme(t)
	client1, err := client.New(&rest.Config{Host: server1.URL}, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("client1 creation failed: %v", err)
	}

	session := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "sess-persist",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-persist"},
		},
		Spec: apiv1alpha1.SessionSpec{
			RunName:     "run-persist",
			Instruction: "survive restart",
		},
	}
	if err := client1.Create(ctx, session); err != nil {
		t.Fatalf("Create failed: %v", err)
	}
	session.Status.Phase = apiv1alpha1.SessionPhaseRunning
	session.Status.Turns = 3
	if err := client1.Status().Update(ctx, session); err != nil {
		t.Fatalf("Status().Update failed: %v", err)
	}
	uidBeforeRestart := session.UID
	resourceVersionBeforeRestart := mustParseInt64(t, session.ResourceVersion)

	server1.Close()
	if err := store1.Close(); err != nil {
		t.Fatalf("store1.Close failed: %v", err)
	}

	// Reopen SQLite file in a brand-new server instance.
	_, _, client2, _, _ := startTestServer(t, sessionserver.StoreOptions{Path: databasePath})

	var restored apiv1alpha1.Session
	if err := client2.Get(ctx, types.NamespacedName{Namespace: "eval-runner", Name: "sess-persist"}, &restored); err != nil {
		t.Fatalf("Get after restart failed: %v", err)
	}
	if restored.UID != uidBeforeRestart {
		t.Fatalf("UID after restart = %q, want %q", restored.UID, uidBeforeRestart)
	}
	if restored.Spec.Instruction != "survive restart" || restored.Status.Phase != apiv1alpha1.SessionPhaseRunning || restored.Status.Turns != 3 {
		t.Fatalf("restored session mismatch: %+v", restored)
	}

	// Label index and ResourceVersion sequence continue cleanly after restart.
	var list apiv1alpha1.SessionList
	if err := client2.List(ctx, &list, client.InNamespace("eval-runner"), client.MatchingLabels{apiv1alpha1.LabelSessionRun: "run-persist"}); err != nil {
		t.Fatalf("List after restart failed: %v", err)
	}
	if len(list.Items) != 1 || list.Items[0].Name != "sess-persist" {
		t.Fatalf("List after restart got %+v, want [sess-persist]", list.Items)
	}

	restored.Status.Turns = 4
	if err := client2.Status().Update(ctx, &restored); err != nil {
		t.Fatalf("Status().Update after restart failed: %v", err)
	}
	resourceVersionAfterRestart := mustParseInt64(t, restored.ResourceVersion)
	if resourceVersionAfterRestart <= resourceVersionBeforeRestart {
		t.Fatalf("expected ResourceVersion to increase monotonically across restart: got %d <= %d", resourceVersionAfterRestart, resourceVersionBeforeRestart)
	}
}

func TestControllerRuntimeRunLifecycle(t *testing.T) {
	ctx := t.Context()
	_, httpServer, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{})

	// Verify API discovery exposes runs and runs/status.
	response, err := http.Get(httpServer.URL + "/apis/" + sessionserver.APIVersion)
	if err != nil {
		t.Fatalf("GET discovery failed: %v", err)
	}
	defer func() { _ = response.Body.Close() }()
	var resourceList metav1.APIResourceList
	if err := json.NewDecoder(response.Body).Decode(&resourceList); err != nil {
		t.Fatalf("decoding discovery failed: %v", err)
	}
	seenResources := map[string]bool{}
	for _, resource := range resourceList.APIResources {
		seenResources[resource.Name] = true
	}
	if !seenResources["runs"] || !seenResources["runs/status"] {
		t.Fatalf("discovery missing runs or runs/status: %+v", seenResources)
	}

	// Create with generateName; supplied status must be ignored on Create.
	run := &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			GenerateName: "run-",
			Namespace:    "eval-runner",
			Labels:       map[string]string{"cohort": "baseline", "tier": "fast"},
		},
		Spec: apiv1alpha1.RunSpec{
			Repo:  apiv1alpha1.RepoSpec{URL: "https://example.com/repo.git", Commit: "abc123"},
			Model: "gemini-2.5-pro",
			Evals: []string{"eval-a"},
		},
		Status: apiv1alpha1.RunStatus{Phase: apiv1alpha1.RunPhaseCompleted},
	}
	if err := kubeClient.Create(ctx, run); err != nil {
		t.Fatalf("Create Run failed: %v", err)
	}
	if run.Name == "" || run.GenerateName != "run-" || run.UID == "" || run.ResourceVersion == "" || run.Generation != 1 || run.CreationTimestamp.IsZero() {
		t.Fatalf("unexpected Run metadata after Create: %+v", run.ObjectMeta)
	}
	if run.Status.Phase != "" {
		t.Fatalf("Run Status.Phase after Create = %q, want empty", run.Status.Phase)
	}

	// Status().Update with rich RunStatus fields (quantities, conditions, timestamps, float pointer).
	staleCopy := run.DeepCopy()
	deadline := metav1.NewTime(time.Date(2026, 12, 14, 15, 0, 0, 0, time.UTC))
	cost := 1.25
	run.Status = apiv1alpha1.RunStatus{
		Phase:             apiv1alpha1.RunPhaseRunning,
		Message:           "executing",
		ExecutionDeadline: &deadline,
		CostUSD:           &cost,
		Conditions: []metav1.Condition{{
			Type:               "Ready",
			Status:             metav1.ConditionFalse,
			ObservedGeneration: 1,
			LastTransitionTime: deadline,
			Reason:             "Running",
			Message:            "in progress",
		}},
		Evals: []apiv1alpha1.EvalStatus{{
			ID: "eval-a",
			Resources: &apiv1alpha1.EvalResources{
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("4Gi"),
				},
			},
		}},
		Summary: &apiv1alpha1.RunSummary{Evals: "0/1", EvalsTotal: 1, TotalSamples: 1},
	}
	if err := kubeClient.Status().Update(ctx, run); err != nil {
		t.Fatalf("Run Status().Update failed: %v", err)
	}
	if run.Generation != 1 || run.ResourceVersion == staleCopy.ResourceVersion {
		t.Fatalf("unexpected Generation/ResourceVersion after Status().Update: generation=%d resourceVersion=%s", run.Generation, run.ResourceVersion)
	}

	// Optimistic concurrency on Status().Update and optimistic-lock Status().Patch.
	staleCopy.Status.Phase = apiv1alpha1.RunPhaseFailed
	if err := kubeClient.Status().Update(ctx, staleCopy); !apierrors.IsConflict(err) {
		t.Fatalf("stale Status().Update err = %v, want Conflict", err)
	}
	stalePatchTarget := staleCopy.DeepCopy()
	stalePatchTarget.Status.Message = "stale"
	if err := kubeClient.Status().Patch(ctx, stalePatchTarget, client.MergeFromWithOptions(staleCopy, client.MergeFromWithOptimisticLock{})); !apierrors.IsConflict(err) {
		t.Fatalf("stale optimistic-lock Status().Patch err = %v, want Conflict", err)
	}

	// Main Update preserves status and GenerateName, keeps Generation on metadata-only edit, bumps Generation on Spec edit.
	var fetched apiv1alpha1.Run
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &fetched); err != nil {
		t.Fatalf("Get Run failed: %v", err)
	}
	if diff := cmp.Diff(run.Status, fetched.Status); diff != "" {
		t.Fatalf("Run Status round-trip mismatch (-want +got):\n%s", diff)
	}
	fetched.GenerateName = ""
	fetched.Annotations = map[string]string{"note": "v1"}
	fetched.Status.Phase = apiv1alpha1.RunPhaseFailed // must be ignored
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("metadata Update failed: %v", err)
	}
	if fetched.Generation != 1 || fetched.GenerateName != "run-" || fetched.Status.Phase != apiv1alpha1.RunPhaseRunning {
		t.Fatalf("metadata Update unexpected generation=%d generateName=%q phase=%q", fetched.Generation, fetched.GenerateName, fetched.Status.Phase)
	}
	fetched.Spec.Model = "gemini-2.5-flash"
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("spec Update failed: %v", err)
	}
	if fetched.Generation != 2 {
		t.Fatalf("spec Update Generation = %d, want 2", fetched.Generation)
	}

	// Status().Patch and label-selector List.
	statusBase := fetched.DeepCopy()
	fetched.Status.Phase = apiv1alpha1.RunPhaseCompleted
	if err := kubeClient.Status().Patch(ctx, &fetched, client.MergeFrom(statusBase)); err != nil {
		t.Fatalf("Status().Patch failed: %v", err)
	}
	if fetched.Status.Phase != apiv1alpha1.RunPhaseCompleted {
		t.Fatalf("Status.Phase after Status().Patch = %q, want Completed", fetched.Status.Phase)
	}

	selector, err := labels.Parse("cohort=baseline,tier in (fast)")
	if err != nil {
		t.Fatalf("labels.Parse failed: %v", err)
	}
	var filtered apiv1alpha1.RunList
	if err := kubeClient.List(ctx, &filtered, client.InNamespace("eval-runner"), client.MatchingLabelsSelector{Selector: selector}); err != nil {
		t.Fatalf("filtered Run List failed: %v", err)
	}
	if len(filtered.Items) != 1 || filtered.Items[0].Name != fetched.Name {
		t.Fatalf("filtered Run List = %+v, want [%s]", filtered.Items, fetched.Name)
	}
}

func TestControllerRuntimeRunFinalizerCascadeDelete(t *testing.T) {
	ctx := t.Context()
	_, _, kubeClient, _, scheme := startTestServer(t, sessionserver.StoreOptions{})

	run := &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:       "run-finalizer",
			Namespace:  "eval-runner",
			Finalizers: []string{"evalrunner.gke-labs.dev/test-hold"},
		},
		Spec: apiv1alpha1.RunSpec{Repo: apiv1alpha1.RepoSpec{URL: "https://example.com/repo.git", Commit: "abc123"}},
	}
	if err := kubeClient.Create(ctx, run); err != nil {
		t.Fatalf("Create Run failed: %v", err)
	}

	ownedSession := &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-owned-by-run", Namespace: "eval-runner"},
		Spec:       apiv1alpha1.SessionSpec{RunName: run.Name},
	}
	if err := controllerutil.SetControllerReference(run, ownedSession, scheme); err != nil {
		t.Fatalf("SetControllerReference failed: %v", err)
	}
	if err := kubeClient.Create(ctx, ownedSession); err != nil {
		t.Fatalf("Create ownedSession failed: %v", err)
	}

	if err := kubeClient.Delete(ctx, run); err != nil {
		t.Fatalf("Delete Run with finalizer failed: %v", err)
	}
	var terminating apiv1alpha1.Run
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &terminating); err != nil {
		t.Fatalf("expected terminating Run to remain: %v", err)
	}
	if terminating.DeletionTimestamp.IsZero() {
		t.Fatalf("expected DeletionTimestamp to be set")
	}

	terminating.Finalizers = nil
	if err := kubeClient.Update(ctx, &terminating); err != nil {
		t.Fatalf("removing Run finalizer failed: %v", err)
	}
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(run), &terminating); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Run deleted after finalizer removal, err=%v", err)
	}
	var checkSession apiv1alpha1.Session
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(ownedSession), &checkSession); !apierrors.IsNotFound(err) {
		t.Fatalf("expected Run-owned Session cascade deleted, err=%v", err)
	}
}

func TestControllerRuntimeRunWatchInformerAndRestart(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	databasePath := filepath.Join(t.TempDir(), "runs.db")
	store1, err := sessionserver.OpenStore(sessionserver.StoreOptions{Path: databasePath})
	if err != nil {
		t.Fatalf("OpenStore 1 failed: %v", err)
	}
	server1 := httptest.NewServer(sessionserver.NewServer(store1))
	scheme := newTestScheme(t)
	restConfig1 := &rest.Config{Host: server1.URL, QPS: -1}
	kubeClient, err := client.NewWithWatch(restConfig1, client.Options{Scheme: scheme})
	if err != nil {
		t.Fatalf("client.NewWithWatch failed: %v", err)
	}

	var initialList apiv1alpha1.RunList
	if err := kubeClient.List(ctx, &initialList, client.InNamespace("eval-runner")); err != nil {
		t.Fatalf("initial Run List failed: %v", err)
	}

	// Create a Session and a Run before starting the Run watch to verify kind isolation and replay.
	if err := kubeClient.Create(ctx, &apiv1alpha1.Session{
		ObjectMeta: metav1.ObjectMeta{Name: "session-noise", Namespace: "eval-runner", Labels: map[string]string{"cohort": "watch"}},
	}); err != nil {
		t.Fatalf("Create noise Session failed: %v", err)
	}
	seedRun := &apiv1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "run-seed",
			Namespace: "eval-runner",
			Labels:    map[string]string{"cohort": "watch"},
		},
		Spec: apiv1alpha1.RunSpec{Repo: apiv1alpha1.RepoSpec{URL: "https://example.com/r", Commit: "c1"}, Model: "m1"},
	}
	if err := kubeClient.Create(ctx, seedRun); err != nil {
		t.Fatalf("Create seedRun failed: %v", err)
	}

	watcher, err := kubeClient.Watch(ctx, &apiv1alpha1.RunList{},
		client.InNamespace("eval-runner"),
		client.MatchingLabels{"cohort": "watch"},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: initialList.ResourceVersion}},
	)
	if err != nil {
		t.Fatalf("Watch Run failed: %v", err)
	}
	defer watcher.Stop()

	nextEvent := func() watch.Event {
		t.Helper()
		select {
		case event, ok := <-watcher.ResultChan():
			if !ok {
				t.Fatalf("Run watch channel closed unexpectedly")
			}
			return event
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for Run watch event")
			return watch.Event{}
		}
	}

	event := nextEvent()
	if event.Type != watch.Added || event.Object.(*apiv1alpha1.Run).Name != "run-seed" {
		t.Fatalf("replayed Run event = (%q, %v), want (ADDED, run-seed)", event.Type, event.Object)
	}

	seedRun.Status.Phase = apiv1alpha1.RunPhaseRunning
	if err := kubeClient.Status().Update(ctx, seedRun); err != nil {
		t.Fatalf("Status().Update seedRun failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Modified || event.Object.(*apiv1alpha1.Run).Status.Phase != apiv1alpha1.RunPhaseRunning {
		t.Fatalf("live MODIFIED Run event = (%q, %v), want (MODIFIED, Running)", event.Type, event.Object)
	}

	previousResourceVersion := mustParseInt64(t, seedRun.ResourceVersion)
	patchBase := seedRun.DeepCopy()
	seedRun.Labels["cohort"] = "other"
	if err := kubeClient.Patch(ctx, seedRun, client.MergeFrom(patchBase)); err != nil {
		t.Fatalf("Patch seedRun label failed: %v", err)
	}
	event = nextEvent()
	if event.Type != watch.Deleted || mustParseInt64(t, event.Object.(*apiv1alpha1.Run).ResourceVersion) <= previousResourceVersion {
		t.Fatalf("label-exit Run event = (%q, %v), want DELETED with ResourceVersion > %d", event.Type, event.Object, previousResourceVersion)
	}

	// controller-runtime informer cache syncs seeded Run and observes live updates.
	cacheCtx, cancelCache := context.WithCancel(ctx)
	informerCache, err := cache.New(restConfig1, cache.Options{
		Scheme:            scheme,
		DefaultNamespaces: map[string]cache.Config{"eval-runner": {}},
	})
	if err != nil {
		t.Fatalf("cache.New failed: %v", err)
	}
	if _, err := informerCache.GetInformer(cacheCtx, &apiv1alpha1.Run{}, cache.BlockUntilSynced(false)); err != nil {
		t.Fatalf("GetInformer Run failed: %v", err)
	}
	cacheDone := make(chan error, 1)
	go func() { cacheDone <- informerCache.Start(cacheCtx) }()
	if !informerCache.WaitForCacheSync(cacheCtx) {
		t.Fatalf("WaitForCacheSync for Run returned false")
	}

	var cachedRun apiv1alpha1.Run
	if err := informerCache.Get(cacheCtx, client.ObjectKeyFromObject(seedRun), &cachedRun); err != nil {
		t.Fatalf("informerCache.Get Run failed: %v", err)
	}
	if cachedRun.Spec.Model != "m1" || cachedRun.Status.Phase != apiv1alpha1.RunPhaseRunning {
		t.Fatalf("unexpected cached Run: %+v", cachedRun)
	}

	seedRun.Status.Phase = apiv1alpha1.RunPhaseCompleted
	if err := kubeClient.Status().Update(ctx, seedRun); err != nil {
		t.Fatalf("Status().Update Completed failed: %v", err)
	}
	waitForCondition(t, 5*time.Second, "informer sees Run Completed", func() bool {
		var current apiv1alpha1.Run
		return informerCache.Get(cacheCtx, client.ObjectKeyFromObject(seedRun), &current) == nil && current.Status.Phase == apiv1alpha1.RunPhaseCompleted
	})

	uidBeforeRestart := seedRun.UID
	resourceVersionBeforeRestart := mustParseInt64(t, seedRun.ResourceVersion)

	cancelCache()
	if err := <-cacheDone; err != nil {
		t.Fatalf("informerCache shutdown error: %v", err)
	}
	watcher.Stop()
	server1.Close()
	if err := store1.Close(); err != nil {
		t.Fatalf("store1.Close failed: %v", err)
	}

	// Reopen SQLite file and verify Run persists and ResourceVersion continues monotonically.
	_, _, client2, _, _ := startTestServer(t, sessionserver.StoreOptions{Path: databasePath})
	var restored apiv1alpha1.Run
	if err := client2.Get(ctx, client.ObjectKeyFromObject(seedRun), &restored); err != nil {
		t.Fatalf("Get Run after restart failed: %v", err)
	}
	if restored.UID != uidBeforeRestart || restored.Status.Phase != apiv1alpha1.RunPhaseCompleted || restored.Spec.Model != "m1" {
		t.Fatalf("restored Run mismatch: %+v", restored)
	}
	restored.Status.Message = "after-restart"
	if err := client2.Status().Update(ctx, &restored); err != nil {
		t.Fatalf("Status().Update after restart failed: %v", err)
	}
	if resourceVersionAfter := mustParseInt64(t, restored.ResourceVersion); resourceVersionAfter <= resourceVersionBeforeRestart {
		t.Fatalf("ResourceVersion after restart = %d, want > %d", resourceVersionAfter, resourceVersionBeforeRestart)
	}
}

func seedLegacyJSONRunDB(t *testing.T, databasePath string, run *apiv1alpha1.Run) {
	t.Helper()
	initialStore, err := sessionserver.OpenStore(sessionserver.StoreOptions{Path: databasePath})
	if err != nil {
		t.Fatalf("initial OpenStore failed: %v", err)
	}
	if err := initialStore.Close(); err != nil {
		t.Fatalf("initialStore.Close failed: %v", err)
	}

	legacyJSON, err := json.Marshal(run)
	if err != nil {
		t.Fatalf("json.Marshal legacy run failed: %v", err)
	}

	database, err := sql.Open("sqlite", databasePath)
	if err != nil {
		t.Fatalf("sql.Open failed: %v", err)
	}
	if _, err := database.Exec(`UPDATE meta SET value = 5 WHERE key = 'resource_version'`); err != nil {
		t.Fatalf("updating resource_version meta failed: %v", err)
	}
	if _, err := database.Exec(
		`INSERT INTO objects (kind, namespace, name, uid, resource_version, generation, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		sessionserver.KindRun, run.Namespace, run.Name, string(run.UID), 5, run.Generation, legacyJSON,
	); err != nil {
		t.Fatalf("inserting legacy JSON Run row failed: %v", err)
	}
	for key, value := range run.Labels {
		if _, err := database.Exec(
			`INSERT INTO object_labels (kind, namespace, name, label_key, label_value) VALUES (?, ?, ?, ?, ?)`,
			sessionserver.KindRun, run.Namespace, run.Name, key, value,
		); err != nil {
			t.Fatalf("inserting legacy Run label failed: %v", err)
		}
	}
	if _, err := database.Exec(
		`INSERT INTO watch_events (rv, event_type, kind, namespace, name, data, prev_data) VALUES (?, ?, ?, ?, ?, ?, NULL)`,
		5, string(watch.Added), sessionserver.KindRun, run.Namespace, run.Name, legacyJSON,
	); err != nil {
		t.Fatalf("inserting legacy JSON watch event failed: %v", err)
	}
	if err := database.Close(); err != nil {
		t.Fatalf("database.Close failed: %v", err)
	}
}

func assertStoredRunIsProtobuf(t *testing.T, databasePath, namespace, name, wantGenerateName string) {
	t.Helper()
	database, err := sql.Open("sqlite", databasePath)
	if err != nil {
		t.Fatalf("sql.Open for verification failed: %v", err)
	}
	var storedData []byte
	queryErr := database.QueryRow(
		`SELECT data FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		sessionserver.KindRun, namespace, name,
	).Scan(&storedData)
	closeErr := database.Close()
	if queryErr != nil {
		t.Fatalf("reading rewritten Run blob failed: %v", queryErr)
	}
	if closeErr != nil {
		t.Fatalf("database.Close failed: %v", closeErr)
	}
	if len(storedData) == 0 || storedData[0] == '{' {
		t.Fatalf("expected rewritten Run blob to be protobuf binary, got %q", string(storedData))
	}
	var storedProto protov1alpha1.Run
	if err := proto.Unmarshal(storedData, &storedProto); err != nil {
		t.Fatalf("proto.Unmarshal rewritten Run blob failed: %v", err)
	}
	if storedProto.GetMetadata().GetName() != name || storedProto.GetMetadata().GetGenerateName() != wantGenerateName {
		t.Fatalf("unexpected rewritten protobuf Run metadata: %+v", storedProto.GetMetadata())
	}
}

func TestLegacyJSONRunUpgradeAndProtobufStorage(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

	databasePath := filepath.Join(t.TempDir(), "legacy-upgrade.db")
	costUSD, meanSuccess := 1.75, 0.85
	legacyRun := &apiv1alpha1.Run{
		TypeMeta: metav1.TypeMeta{APIVersion: sessionserver.APIVersion, Kind: sessionserver.KindRun},
		ObjectMeta: metav1.ObjectMeta{
			Name: "run-legacy-1", GenerateName: "run-legacy-", Namespace: "eval-runner",
			UID: "uid-legacy-run-1", ResourceVersion: "5", Generation: 2,
			CreationTimestamp: metav1.NewTime(time.Date(2026, 12, 10, 8, 30, 0, 0, time.UTC)),
			Labels:            map[string]string{"cohort": "legacy"},
		},
		Spec: apiv1alpha1.RunSpec{
			Repo:  apiv1alpha1.RepoSpec{URL: "https://example.com/legacy.git", Commit: "1234567"},
			Model: "gemini-2.5-pro",
		},
		Status: apiv1alpha1.RunStatus{
			Phase: apiv1alpha1.RunPhaseRunning, CostUSD: &costUSD,
			Summary: &apiv1alpha1.RunSummary{EvalsTotal: 2, EvalsCompleted: 1, MeanSuccessRate: &meanSuccess},
		},
	}
	seedLegacyJSONRunDB(t, databasePath, legacyRun)

	// OpenStore backfills run_summaries from the legacy JSON row.
	store, _, kubeClient, _, _ := startTestServer(t, sessionserver.StoreOptions{Path: databasePath})
	stats, err := store.QueryRunStats(ctx, sessionserver.RunStatsFilter{Commit: "1234567"})
	if err != nil {
		t.Fatalf("QueryRunStats failed: %v", err)
	}
	if stats.Totals.RunCount != 1 || stats.Runs[0].Name != "run-legacy-1" || stats.Runs[0].Phase != "Running" || stats.Runs[0].EvalsCompleted != 1 {
		t.Fatalf("unexpected backfilled stats: %+v", stats)
	}

	// Get decodes the legacy JSON row and Update rewrites objects.data as protobuf binary.
	var fetched apiv1alpha1.Run
	if err := kubeClient.Get(ctx, client.ObjectKeyFromObject(legacyRun), &fetched); err != nil {
		t.Fatalf("Get legacy Run failed: %v", err)
	}
	fetched.Labels["cohort"] = "migrated"
	if err := kubeClient.Update(ctx, &fetched); err != nil {
		t.Fatalf("Update legacy Run failed: %v", err)
	}
	if fetched.GenerateName != "run-legacy-" || fetched.Spec.Model != "gemini-2.5-pro" || fetched.Status.Phase != apiv1alpha1.RunPhaseRunning {
		t.Fatalf("unexpected Run after Update: %+v", fetched)
	}
	assertStoredRunIsProtobuf(t, databasePath, legacyRun.Namespace, legacyRun.Name, "run-legacy-")

	// Watch replay decodes both the legacy JSON ADDED event and the mixed JSON/protobuf label-exit DELETED event.
	watcher, err := kubeClient.Watch(ctx, &apiv1alpha1.RunList{},
		client.InNamespace("eval-runner"),
		client.MatchingLabels{"cohort": "legacy"},
		&client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "4"}},
	)
	if err != nil {
		t.Fatalf("Watch replay failed: %v", err)
	}
	defer watcher.Stop()

	for _, wantType := range []watch.EventType{watch.Added, watch.Deleted} {
		select {
		case event, ok := <-watcher.ResultChan():
			if !ok || event.Type != wantType || event.Object.(*apiv1alpha1.Run).Name != "run-legacy-1" {
				t.Fatalf("replayed event = (ok=%v, %q, %v), want (%q, run-legacy-1)", ok, event.Type, event.Object, wantType)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for %q replayed watch event", wantType)
		}
	}
}

func mustParseInt64(t *testing.T, raw string) int64 {
	t.Helper()
	value, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		t.Fatalf("invalid int64 %q: %v", raw, err)
	}
	return value
}

func waitForCondition(t *testing.T, timeout time.Duration, description string, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for condition: %s", description)
}
