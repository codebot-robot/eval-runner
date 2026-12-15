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
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

func TestListQueryPlansAvoidTempBTree(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	labelSelector, err := labels.Parse("evalrunner.gke-labs.dev/session=sess-1")
	if err != nil {
		t.Fatalf("labels.Parse failed: %v", err)
	}
	cursor := &listCursor{AfterNamespace: "eval-runner", AfterName: "msg-0010"}

	cases := []struct {
		name    string
		options ListOptions
		cursor  *listCursor
	}{
		{
			name:    "cluster_wide",
			options: ListOptions{},
		},
		{
			name:    "cluster_wide_paginated",
			options: ListOptions{},
			cursor:  cursor,
		},
		{
			name:    "namespaced",
			options: ListOptions{Namespace: "eval-runner"},
		},
		{
			name:    "namespaced_paginated",
			options: ListOptions{Namespace: "eval-runner"},
			cursor:  cursor,
		},
		{
			name:    "namespaced_label_selector",
			options: ListOptions{Namespace: "eval-runner", LabelSelector: labelSelector},
		},
		{
			name:    "namespaced_label_selector_paginated",
			options: ListOptions{Namespace: "eval-runner", LabelSelector: labelSelector},
			cursor:  cursor,
		},
		{
			name:    "cluster_wide_label_selector",
			options: ListOptions{LabelSelector: labelSelector},
		},
		{
			name:    "cluster_wide_label_selector_paginated",
			options: ListOptions{LabelSelector: labelSelector},
			cursor:  cursor,
		},
	}

	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			query, args, empty := buildListQuery(KindSessionMessage, testCase.options, testCase.cursor)
			if empty {
				t.Fatalf("unexpected empty query for %s", testCase.name)
			}
			rows, err := store.readDB.QueryContext(t.Context(), "EXPLAIN QUERY PLAN "+query, args...)
			if err != nil {
				t.Fatalf("EXPLAIN QUERY PLAN failed: %v", err)
			}
			defer closeRows(rows)

			var planLines []string
			for rows.Next() {
				var id, parent, notUsed int
				var detail string
				if err := rows.Scan(&id, &parent, &notUsed, &detail); err != nil {
					t.Fatalf("scanning query plan row failed: %v", err)
				}
				planLines = append(planLines, detail)
				if strings.Contains(strings.ToUpper(detail), "TEMP B-TREE") {
					t.Fatalf("query %q uses TEMP B-TREE (would buffer rows in SQLite): %s", query, detail)
				}
			}
			if err := rows.Err(); err != nil {
				t.Fatalf("iterating query plan rows failed: %v", err)
			}
			if len(planLines) == 0 {
				t.Fatalf("expected non-empty query plan")
			}
		})
	}
}

type blockingListResponseWriter struct {
	header         http.Header
	statusCode     int
	mutex          sync.Mutex
	body           bytes.Buffer
	firstWriteSeen chan struct{}
	unblockWrites  chan struct{}
	firstWriteOnce sync.Once
	failAfterFirst bool
}

func newBlockingListResponseWriter(failAfterFirst bool) *blockingListResponseWriter {
	return &blockingListResponseWriter{
		header:         make(http.Header),
		firstWriteSeen: make(chan struct{}),
		unblockWrites:  make(chan struct{}),
		failAfterFirst: failAfterFirst,
	}
}

func (w *blockingListResponseWriter) Header() http.Header {
	return w.header
}

func (w *blockingListResponseWriter) WriteHeader(statusCode int) {
	w.statusCode = statusCode
}

func (w *blockingListResponseWriter) Write(data []byte) (int, error) {
	w.mutex.Lock()
	n, err := w.body.Write(data)
	w.mutex.Unlock()
	if err != nil {
		return n, err
	}

	isFirst := false
	w.firstWriteOnce.Do(func() {
		isFirst = true
		close(w.firstWriteSeen)
		<-w.unblockWrites
	})
	if isFirst && w.failAfterFirst {
		return n, errors.New("simulated client disconnect")
	}
	return n, nil
}

func (w *blockingListResponseWriter) bodySnapshot() string {
	w.mutex.Lock()
	defer w.mutex.Unlock()
	return w.body.String()
}

func TestStreamListIncrementalDeliveryAndConcurrentWrites(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	// Seed enough SessionMessage objects (~120 KiB+) to exceed listStreamBufferSize (32 KiB)
	// multiple times so ServeHTTP flushes its first chunk while most SQLite rows remain unread.
	const seededCount = 120
	payload := strings.Repeat("x", 1024)
	for i := range seededCount {
		message := &protov1alpha1.SessionMessage{
			Metadata: &protov1alpha1.ObjectMeta{
				Name:      fmt.Sprintf("msg-%04d", i),
				Namespace: "eval-runner",
				Labels:    map[string]string{"evalrunner.gke-labs.dev/session": "sess-stream"},
			},
			Spec: &protov1alpha1.SessionMessageSpec{
				SessionName: "sess-stream",
				Sequence:    int32(i),
				Text:        payload,
			},
		}
		if _, err := store.Create(t.Context(), KindSessionMessage, "eval-runner", "", message); err != nil {
			t.Fatalf("Create message %d failed: %v", i, err)
		}
	}

	server := NewServer(store)
	responseWriter := newBlockingListResponseWriter(false)
	request := httptest.NewRequest(http.MethodGet,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessionmessages?labelSelector=evalrunner.gke-labs.dev/session%3Dsess-stream",
		nil,
	)

	listDone := make(chan struct{})
	go func() {
		defer close(listDone)
		server.ServeHTTP(responseWriter, request)
	}()

	// Wait until the server flushes its first buffered chunk while still mid-scan.
	select {
	case <-responseWriter.firstWriteSeen:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for first streamed LIST chunk")
	}

	partial := responseWriter.bodySnapshot()
	if !strings.HasPrefix(partial, `{"apiVersion":"evalrunner.gke-labs.dev/v1alpha1","kind":"SessionMessageList","items":[`) {
		t.Fatalf("unexpected streaming JSON prefix: %q", partial[:min(len(partial), 120)])
	}
	if strings.Contains(partial, "msg-0119") {
		t.Fatalf("expected first streamed chunk to arrive before tail item msg-0119 was written")
	}

	// While the streaming LIST handler is paused mid-cursor holding an open read transaction,
	// concurrent writes and reads must complete without blocking, and the new row must not
	// leak into the in-flight MVCC read snapshot.
	concurrentMessage := &protov1alpha1.SessionMessage{
		Metadata: &protov1alpha1.ObjectMeta{
			Name:      "msg-9999-concurrent",
			Namespace: "eval-runner",
			Labels:    map[string]string{"evalrunner.gke-labs.dev/session": "sess-stream"},
		},
		Spec: &protov1alpha1.SessionMessageSpec{
			SessionName: "sess-stream",
			Sequence:    9999,
			Text:        "created during paused list stream",
		},
	}
	if _, err := store.Create(t.Context(), KindSessionMessage, "eval-runner", "", concurrentMessage); err != nil {
		t.Fatalf("concurrent Create during streaming LIST failed: %v", err)
	}
	if _, err := store.Get(t.Context(), KindSessionMessage, "eval-runner", "msg-9999-concurrent"); err != nil {
		t.Fatalf("concurrent Get during streaming LIST failed: %v", err)
	}

	close(responseWriter.unblockWrites)
	select {
	case <-listDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for streaming LIST handler to finish")
	}

	if responseWriter.statusCode != http.StatusOK {
		t.Fatalf("LIST status = %d, want 200", responseWriter.statusCode)
	}
	var decoded protov1alpha1.SessionMessageList
	if err := json.Unmarshal([]byte(responseWriter.bodySnapshot()), &decoded); err != nil {
		t.Fatalf("unmarshaling streamed SessionMessageList failed: %v", err)
	}
	if len(decoded.Items) != seededCount {
		t.Fatalf("streamed list items = %d, want %d (concurrent write should not appear in snapshot)", len(decoded.Items), seededCount)
	}
	if decoded.Metadata == nil || decoded.Metadata.ResourceVersion == "" {
		t.Fatalf("expected non-empty list metadata.resourceVersion, got %+v", decoded.Metadata)
	}
	if decoded.Items[0].Metadata.Name != "msg-0000" || decoded.Items[seededCount-1].Metadata.Name != fmt.Sprintf("msg-%04d", seededCount-1) {
		t.Fatalf("unexpected item ordering: first=%q last=%q", decoded.Items[0].Metadata.Name, decoded.Items[seededCount-1].Metadata.Name)
	}

	// Verify mid-stream client write failure exits promptly and releases the SQLite read connection.
	disconnectWriter := newBlockingListResponseWriter(true)
	disconnectDone := make(chan struct{})
	go func() {
		defer close(disconnectDone)
		server.ServeHTTP(disconnectWriter, request)
	}()
	select {
	case <-disconnectWriter.firstWriteSeen:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for first chunk on disconnect test")
	}
	close(disconnectWriter.unblockWrites)
	select {
	case <-disconnectDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for disconnected LIST handler to exit")
	}
	if inUse := store.readDB.Stats().InUse; inUse != 0 {
		t.Fatalf("readDB InUse connections after disconnected LIST = %d, want 0", inUse)
	}
}

func TestStreamListErrorsPreStreamAndMidStream(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	server := NewServer(store)

	// 1. Corrupt first row (before any item is written) returns HTTP 500 metav1.Status.
	if _, err := store.db.ExecContext(t.Context(),
		`INSERT INTO objects (kind, namespace, name, uid, resource_version, generation, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		KindSession, "eval-runner", "sess-a", "uid-a", 2, 1, []byte{0xff, 0xff, 0xff},
	); err != nil {
		t.Fatalf("inserting corrupt first row failed: %v", err)
	}

	recorder := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodGet, "/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions", nil)
	server.ServeHTTP(recorder, request)
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("corrupt first row status = %d, want 500", recorder.Code)
	}
	var errorStatus metav1.Status
	if err := json.Unmarshal(recorder.Body.Bytes(), &errorStatus); err != nil {
		t.Fatalf("unmarshaling 500 status failed: %v", err)
	}
	if errorStatus.Status != metav1.StatusFailure {
		t.Fatalf("500 status.Status = %q, want Failure", errorStatus.Status)
	}

	// 2. Valid first row followed by corrupt second row fails mid-stream with unclosed
	//    JSON so clients cannot accept a truncated list as complete.
	if _, err := store.db.ExecContext(t.Context(), `DELETE FROM objects`); err != nil {
		t.Fatalf("clearing objects failed: %v", err)
	}
	if _, err := store.Create(t.Context(), KindSession, "eval-runner", "", &protov1alpha1.Session{
		Metadata: &protov1alpha1.ObjectMeta{Name: "sess-a", Namespace: "eval-runner"},
	}); err != nil {
		t.Fatalf("Create sess-a failed: %v", err)
	}
	if _, err := store.db.ExecContext(t.Context(),
		`INSERT INTO objects (kind, namespace, name, uid, resource_version, generation, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		KindSession, "eval-runner", "sess-b", "uid-b", 3, 1, []byte{0xff, 0xff, 0xff},
	); err != nil {
		t.Fatalf("inserting corrupt second row failed: %v", err)
	}

	recorder = httptest.NewRecorder()
	request = httptest.NewRequest(http.MethodGet, "/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions", nil)
	server.ServeHTTP(recorder, request)
	if len(bytes.TrimSpace(recorder.Body.Bytes())) == 0 {
		t.Fatalf("expected non-empty truncated JSON body on mid-stream error")
	}
	var parsed protov1alpha1.SessionList
	if err := json.Unmarshal(recorder.Body.Bytes(), &parsed); err == nil {
		t.Fatalf("expected JSON unmarshal error on mid-stream failure, but decoded valid list with %d items", len(parsed.Items))
	}
}

func TestStreamListInMemoryDatabase(t *testing.T) {
	for _, databasePath := range []string{":memory:", "file::memory:"} {
		t.Run(databasePath, func(t *testing.T) {
			store, err := OpenStore(StoreOptions{Path: databasePath})
			if err != nil {
				t.Fatalf("OpenStore(%q) failed: %v", databasePath, err)
			}
			t.Cleanup(func() {
				_ = store.Close()
			})

			if _, err := store.Create(t.Context(), KindSession, "eval-runner", "", &protov1alpha1.Session{
				Metadata: &protov1alpha1.ObjectMeta{Name: "sess-mem", Namespace: "eval-runner"},
			}); err != nil {
				t.Fatalf("Create failed: %v", err)
			}

			recorder := httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions", nil)
			NewServer(store).ServeHTTP(recorder, request)
			if recorder.Code != http.StatusOK {
				t.Fatalf("in-memory list status = %d, want 200", recorder.Code)
			}
			var list protov1alpha1.SessionList
			if err := json.Unmarshal(recorder.Body.Bytes(), &list); err != nil {
				t.Fatalf("unmarshaling in-memory list failed: %v", err)
			}
			if len(list.Items) != 1 || list.Items[0].Metadata.Name != "sess-mem" {
				t.Fatalf("in-memory list items = %+v, want [sess-mem]", list.Items)
			}
		})
	}
}

func TestStreamDeleteCollectionIncrementalDelivery(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})

	// Seed enough SessionMessage objects (~120 KiB+) to exceed listStreamBufferSize (32 KiB)
	// multiple times so DeleteCollection flushes its first chunk before encoding later items.
	const seededCount = 120
	payload := strings.Repeat("d", 1024)
	seedMessages := func(sessionLabel string) {
		t.Helper()
		for i := range seededCount {
			message := &protov1alpha1.SessionMessage{
				Metadata: &protov1alpha1.ObjectMeta{
					Name:      fmt.Sprintf("%s-msg-%04d", sessionLabel, i),
					Namespace: "eval-runner",
					Labels:    map[string]string{"evalrunner.gke-labs.dev/session": sessionLabel},
				},
				Spec: &protov1alpha1.SessionMessageSpec{
					SessionName: sessionLabel,
					Sequence:    int32(i),
					Text:        payload,
				},
			}
			if _, err := store.Create(t.Context(), KindSessionMessage, "eval-runner", "", message); err != nil {
				t.Fatalf("Create message %d failed: %v", i, err)
			}
		}
	}
	seedMessages("sess-delete")
	if _, err := store.Create(t.Context(), KindSessionMessage, "eval-runner", "", &protov1alpha1.SessionMessage{
		Metadata: &protov1alpha1.ObjectMeta{
			Name:      "msg-keep",
			Namespace: "eval-runner",
			Labels:    map[string]string{"evalrunner.gke-labs.dev/session": "sess-keep"},
		},
		Spec: &protov1alpha1.SessionMessageSpec{SessionName: "sess-keep", Text: "keep"},
	}); err != nil {
		t.Fatalf("Create keep message failed: %v", err)
	}

	server := NewServer(store)
	responseWriter := newBlockingListResponseWriter(false)
	request := httptest.NewRequest(http.MethodDelete,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessionmessages?labelSelector=evalrunner.gke-labs.dev/session%3Dsess-delete",
		nil,
	)

	deleteDone := make(chan struct{})
	go func() {
		defer close(deleteDone)
		server.ServeHTTP(responseWriter, request)
	}()

	select {
	case <-responseWriter.firstWriteSeen:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for first streamed DeleteCollection chunk")
	}

	partial := responseWriter.bodySnapshot()
	if !strings.HasPrefix(partial, `{"apiVersion":"evalrunner.gke-labs.dev/v1alpha1","kind":"SessionMessageList","items":[`) {
		t.Fatalf("unexpected streaming JSON prefix: %q", partial[:min(len(partial), 120)])
	}
	if strings.Contains(partial, "sess-delete-msg-0119") {
		t.Fatalf("expected first streamed chunk to arrive before tail item sess-delete-msg-0119 was written")
	}

	close(responseWriter.unblockWrites)
	select {
	case <-deleteDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for streaming DeleteCollection handler to finish")
	}

	if responseWriter.statusCode != http.StatusOK {
		t.Fatalf("DeleteCollection status = %d, want 200", responseWriter.statusCode)
	}
	if contentType := responseWriter.Header().Get("Content-Type"); contentType != "application/json" {
		t.Fatalf("DeleteCollection Content-Type = %q, want application/json", contentType)
	}
	var decoded apiv1alpha1.SessionMessageList
	if err := json.Unmarshal([]byte(responseWriter.bodySnapshot()), &decoded); err != nil {
		t.Fatalf("unmarshaling streamed SessionMessageList failed: %v", err)
	}
	if decoded.APIVersion != APIVersion || decoded.Kind != KindSessionMessageList {
		t.Fatalf("DeleteCollection TypeMeta = %s/%s, want %s/%s", decoded.APIVersion, decoded.Kind, APIVersion, KindSessionMessageList)
	}
	if decoded.ResourceVersion == "" {
		t.Fatalf("expected non-empty DeleteCollection metadata.resourceVersion")
	}
	if len(decoded.Items) != seededCount {
		t.Fatalf("DeleteCollection items = %d, want %d", len(decoded.Items), seededCount)
	}
	if decoded.Items[0].Name != "sess-delete-msg-0000" || decoded.Items[seededCount-1].Name != fmt.Sprintf("sess-delete-msg-%04d", seededCount-1) {
		t.Fatalf("unexpected item ordering: first=%q last=%q", decoded.Items[0].Name, decoded.Items[seededCount-1].Name)
	}

	remaining, err := store.List(t.Context(), KindSessionMessage, ListOptions{Namespace: "eval-runner"})
	if err != nil {
		t.Fatalf("List remaining messages failed: %v", err)
	}
	if len(remaining.Items) != 1 || remaining.Items[0].(*protov1alpha1.SessionMessage).Metadata.Name != "msg-keep" {
		t.Fatalf("remaining messages = %+v, want [msg-keep]", remaining.Items)
	}

	// Verify mid-stream client write failure stops streaming promptly without writing the full collection.
	seedMessages("sess-disconnect")
	disconnectWriter := newBlockingListResponseWriter(true)
	disconnectRequest := httptest.NewRequest(http.MethodDelete,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessionmessages?labelSelector=evalrunner.gke-labs.dev/session%3Dsess-disconnect",
		nil,
	)
	disconnectDone := make(chan struct{})
	go func() {
		defer close(disconnectDone)
		server.ServeHTTP(disconnectWriter, disconnectRequest)
	}()
	select {
	case <-disconnectWriter.firstWriteSeen:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for first chunk on DeleteCollection disconnect test")
	}
	close(disconnectWriter.unblockWrites)
	select {
	case <-disconnectDone:
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for disconnected DeleteCollection handler to exit")
	}
	if strings.Contains(disconnectWriter.bodySnapshot(), "sess-disconnect-msg-0119") {
		t.Fatalf("expected disconnected DeleteCollection handler to stop before writing tail item")
	}
}

func TestStreamDeleteCollectionListFormatAndErrors(t *testing.T) {
	store, err := OpenStore(StoreOptions{Path: filepath.Join(t.TempDir(), "sessions.db")})
	if err != nil {
		t.Fatalf("OpenStore failed: %v", err)
	}
	t.Cleanup(func() {
		_ = store.Close()
	})
	server := NewServer(store)

	// Session DeleteCollection returns SessionList with TypeMeta, ListMeta, and deleted items.
	if _, err := store.Create(t.Context(), KindSession, "eval-runner", "", &protov1alpha1.Session{
		Metadata: &protov1alpha1.ObjectMeta{
			Name:      "sess-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{apiv1alpha1.LabelSessionRun: "run-1"},
		},
		Spec: &protov1alpha1.SessionSpec{RunName: "run-1"},
	}); err != nil {
		t.Fatalf("Create session failed: %v", err)
	}
	recorder := httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodDelete,
		fmt.Sprintf("/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions?labelSelector=%s%%3Drun-1", apiv1alpha1.LabelSessionRun),
		nil,
	))
	if recorder.Code != http.StatusOK {
		t.Fatalf("Session DeleteCollection status = %d, want 200", recorder.Code)
	}
	var sessionList apiv1alpha1.SessionList
	if err := json.Unmarshal(recorder.Body.Bytes(), &sessionList); err != nil {
		t.Fatalf("unmarshaling SessionList failed: %v", err)
	}
	if sessionList.APIVersion != APIVersion || sessionList.Kind != KindSessionList || sessionList.ResourceVersion == "" {
		t.Fatalf("unexpected SessionList envelope: %+v", sessionList)
	}
	if len(sessionList.Items) != 1 || sessionList.Items[0].Name != "sess-1" {
		t.Fatalf("SessionList items = %+v, want [sess-1]", sessionList.Items)
	}

	// Run DeleteCollection returns RunList with TypeMeta, ListMeta, and deleted items.
	if _, err := store.Create(t.Context(), KindRun, "eval-runner", "", &protov1alpha1.Run{
		Metadata: &protov1alpha1.ObjectMeta{
			Name:      "run-1",
			Namespace: "eval-runner",
			Labels:    map[string]string{"cohort": "baseline"},
		},
		Spec: &protov1alpha1.RunSpec{
			Repo:  &protov1alpha1.RepoSpec{Url: "https://example.com/repo.git", Commit: "abc123"},
			Model: "gemini-2.5-pro",
		},
	}); err != nil {
		t.Fatalf("Create run failed: %v", err)
	}
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodDelete,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/runs?labelSelector=cohort%3Dbaseline",
		nil,
	))
	if recorder.Code != http.StatusOK {
		t.Fatalf("Run DeleteCollection status = %d, want 200", recorder.Code)
	}
	var runList apiv1alpha1.RunList
	if err := json.Unmarshal(recorder.Body.Bytes(), &runList); err != nil {
		t.Fatalf("unmarshaling RunList failed: %v", err)
	}
	if runList.APIVersion != APIVersion || runList.Kind != KindRunList || runList.ResourceVersion == "" {
		t.Fatalf("unexpected RunList envelope: %+v", runList)
	}
	if len(runList.Items) != 1 || runList.Items[0].Name != "run-1" || runList.Items[0].Spec.Model != "gemini-2.5-pro" {
		t.Fatalf("RunList items = %+v, want [run-1]", runList.Items)
	}

	// Empty DeleteCollection preserves an empty JSON array ("items":[]) and ListMeta.
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodDelete,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/runs",
		nil,
	))
	if recorder.Code != http.StatusOK {
		t.Fatalf("empty DeleteCollection status = %d, want 200", recorder.Code)
	}
	if !strings.Contains(recorder.Body.String(), `"items":[]`) {
		t.Fatalf("expected empty DeleteCollection JSON to contain \"items\":[], got %s", recorder.Body.String())
	}
	var emptyRunList apiv1alpha1.RunList
	if err := json.Unmarshal(recorder.Body.Bytes(), &emptyRunList); err != nil {
		t.Fatalf("unmarshaling empty RunList failed: %v", err)
	}
	if emptyRunList.APIVersion != APIVersion || emptyRunList.Kind != KindRunList || emptyRunList.ResourceVersion == "" || len(emptyRunList.Items) != 0 {
		t.Fatalf("unexpected empty RunList: %+v", emptyRunList)
	}

	// Invalid selector returns 400 Status error before any list header is written.
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodDelete,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions?labelSelector=invalid%20selector==",
		nil,
	))
	if recorder.Code != http.StatusBadRequest {
		t.Fatalf("invalid labelSelector status = %d, want 400", recorder.Code)
	}
	var badRequestStatus metav1.Status
	if err := json.Unmarshal(recorder.Body.Bytes(), &badRequestStatus); err != nil {
		t.Fatalf("unmarshaling 400 status failed: %v", err)
	}
	if badRequestStatus.Status != metav1.StatusFailure {
		t.Fatalf("400 status.Status = %q, want Failure", badRequestStatus.Status)
	}

	// Store error (corrupt stored row) returns 500 Status error.
	if _, err := store.db.ExecContext(t.Context(),
		`INSERT INTO objects (kind, namespace, name, uid, resource_version, generation, data) VALUES (?, ?, ?, ?, ?, ?, ?)`,
		KindSession, "eval-runner", "sess-corrupt", "uid-corrupt", 99, 1, []byte{0xff, 0xff, 0xff},
	); err != nil {
		t.Fatalf("inserting corrupt row failed: %v", err)
	}
	recorder = httptest.NewRecorder()
	server.ServeHTTP(recorder, httptest.NewRequest(http.MethodDelete,
		"/apis/evalrunner.gke-labs.dev/v1alpha1/namespaces/eval-runner/sessions",
		nil,
	))
	if recorder.Code != http.StatusInternalServerError {
		t.Fatalf("corrupt row DeleteCollection status = %d, want 500", recorder.Code)
	}
	var internalErrorStatus metav1.Status
	if err := json.Unmarshal(recorder.Body.Bytes(), &internalErrorStatus); err != nil {
		t.Fatalf("unmarshaling 500 status failed: %v", err)
	}
	if internalErrorStatus.Status != metav1.StatusFailure {
		t.Fatalf("500 status.Status = %q, want Failure", internalErrorStatus.Status)
	}
}
