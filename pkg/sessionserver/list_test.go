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
