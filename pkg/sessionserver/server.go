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
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/pkg/scoped"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/fields"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/watch"
)

const (
	// RunStatsPath is the HTTP path exposing materialized Run summary statistics.
	RunStatsPath = "/stats/runs"

	apiGroupPathPrefix   = "/apis/" + GroupName + "/" + VersionName
	maxRequestBytes      = 16 << 20 // 16 MiB
	listStreamBufferSize = 32 << 10 // 32 KiB
)

var defaultGroupResource = schema.GroupResource{Group: GroupName, Resource: ResourceSessions}

// Server exposes the minimal Kubernetes-style REST, discovery, and watch HTTP API
// backed by a SQLite Store for Run, Session, and SessionMessage objects.
type Server struct {
	store *Store
}

// NewServer constructs an HTTP handler serving Run, Session, and SessionMessage endpoints from store.
func NewServer(store *Store) *Server {
	return &Server{store: store}
}

// ServeHTTP routes discovery, health, and resource REST/watch requests.
func (s *Server) ServeHTTP(w http.ResponseWriter, req *http.Request) {
	path := req.URL.Path

	switch path {
	case "/healthz", "/readyz":
		if req.Method != http.MethodGet && req.Method != http.MethodHead {
			writeStatusError(w, apierrors.NewMethodNotSupported(defaultGroupResource, req.Method))
			return
		}
		w.Header().Set("Content-Type", "text/plain; charset=utf-8")
		w.WriteHeader(http.StatusOK)
		if req.Method == http.MethodGet {
			if _, err := w.Write([]byte("ok\n")); err != nil {
				scoped.Log(req.Context()).Error(err, "error writing health response", "path", path)
			}
		}
		return

	case "/api", "/api/":
		s.handleCoreDiscovery(w, req)
		return

	case "/apis", "/apis/":
		s.handleAPIGroupsDiscovery(w, req)
		return

	case "/apis/" + GroupName, "/apis/" + GroupName + "/":
		s.handleGroupDiscovery(w, req)
		return

	case apiGroupPathPrefix, apiGroupPathPrefix + "/":
		s.handleGroupVersionDiscovery(w, req)
		return

	case RunStatsPath:
		s.handleRunStats(w, req)
		return
	}

	if !strings.HasPrefix(path, apiGroupPathPrefix+"/") {
		writeStatusError(w, apierrors.NewNotFound(defaultGroupResource, path))
		return
	}

	remainder := strings.Trim(strings.TrimPrefix(path, apiGroupPathPrefix+"/"), "/")
	segments := strings.Split(remainder, "/")
	s.routeResource(w, req, segments)
}

func (s *Server) handleRunStats(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(runAdapter.GroupResource(), req.Method))
		return
	}
	query := req.URL.Query()
	response, err := s.store.QueryRunStats(req.Context(), RunStatsFilter{
		Namespace:     query.Get("namespace"),
		RepositoryURL: query.Get("repository"),
		Model:         query.Get("model"),
		Commit:        query.Get("commit"),
		Phase:         query.Get("phase"),
	})
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func (s *Server) handleCoreDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(defaultGroupResource, req.Method))
		return
	}
	writeJSON(w, http.StatusOK, &metav1.APIVersions{
		TypeMeta: metav1.TypeMeta{
			Kind: "APIVersions",
		},
		Versions: []string{},
	})
}

func (s *Server) handleAPIGroupsDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(defaultGroupResource, req.Method))
		return
	}
	writeJSON(w, http.StatusOK, &metav1.APIGroupList{
		TypeMeta: metav1.TypeMeta{
			Kind:       "APIGroupList",
			APIVersion: "v1",
		},
		Groups: []metav1.APIGroup{apiGroupDescriptor()},
	})
}

func (s *Server) handleGroupDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(defaultGroupResource, req.Method))
		return
	}
	group := apiGroupDescriptor()
	group.TypeMeta = metav1.TypeMeta{
		Kind:       "APIGroup",
		APIVersion: "v1",
	}
	writeJSON(w, http.StatusOK, &group)
}

func (s *Server) handleGroupVersionDiscovery(w http.ResponseWriter, req *http.Request) {
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(defaultGroupResource, req.Method))
		return
	}
	writeJSON(w, http.StatusOK, &metav1.APIResourceList{
		TypeMeta: metav1.TypeMeta{
			Kind:       "APIResourceList",
			APIVersion: "v1",
		},
		GroupVersion: APIVersion,
		APIResources: discoveryAPIResources(),
	})
}

func apiGroupDescriptor() metav1.APIGroup {
	version := metav1.GroupVersionForDiscovery{
		GroupVersion: APIVersion,
		Version:      VersionName,
	}
	return metav1.APIGroup{
		Name:             GroupName,
		Versions:         []metav1.GroupVersionForDiscovery{version},
		PreferredVersion: version,
	}
}

func (s *Server) routeResource(w http.ResponseWriter, req *http.Request, segments []string) {
	switch len(segments) {
	case 1:
		s.routeClusterResource(w, req, segments[0])
	case 3:
		s.routeNamespacedCollection(w, req, segments)
	case 4:
		s.routeSingleObject(w, req, segments)
	case 5:
		s.routeStatusSubresource(w, req, segments)
	default:
		writeStatusError(w, apierrors.NewNotFound(defaultGroupResource, req.URL.Path))
	}
}

func (s *Server) routeClusterResource(w http.ResponseWriter, req *http.Request, resource string) {
	adapter, ok := lookupObjectAdapterByResource(resource)
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(schema.GroupResource{Group: GroupName, Resource: resource}, resource))
		return
	}
	if req.Method != http.MethodGet {
		writeStatusError(w, apierrors.NewMethodNotSupported(adapter.GroupResource(), req.Method))
		return
	}
	s.handleListOrWatch(w, req, adapter, "")
}

func (s *Server) routeNamespacedCollection(w http.ResponseWriter, req *http.Request, segments []string) {
	if segments[0] != "namespaces" || segments[1] == "" {
		writeStatusError(w, apierrors.NewNotFound(defaultGroupResource, req.URL.Path))
		return
	}
	namespace := segments[1]
	adapter, ok := lookupObjectAdapterByResource(segments[2])
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(schema.GroupResource{Group: GroupName, Resource: segments[2]}, segments[2]))
		return
	}
	switch req.Method {
	case http.MethodGet:
		s.handleListOrWatch(w, req, adapter, namespace)
	case http.MethodPost:
		s.handleCreate(w, req, adapter, namespace)
	case http.MethodDelete:
		s.handleDeleteCollection(w, req, adapter, namespace)
	default:
		writeStatusError(w, apierrors.NewMethodNotSupported(adapter.GroupResource(), req.Method))
	}
}

func (s *Server) routeSingleObject(w http.ResponseWriter, req *http.Request, segments []string) {
	if segments[0] != "namespaces" || segments[1] == "" || segments[3] == "" {
		writeStatusError(w, apierrors.NewNotFound(defaultGroupResource, req.URL.Path))
		return
	}
	namespace := segments[1]
	adapter, ok := lookupObjectAdapterByResource(segments[2])
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(schema.GroupResource{Group: GroupName, Resource: segments[2]}, segments[2]))
		return
	}
	name := segments[3]
	switch req.Method {
	case http.MethodGet:
		s.handleGet(w, req, adapter, namespace, name)
	case http.MethodPut:
		s.handleUpdate(w, req, adapter, namespace, name, false)
	case http.MethodPatch:
		s.handlePatch(w, req, adapter, namespace, name, false)
	case http.MethodDelete:
		s.handleDelete(w, req, adapter, namespace, name)
	default:
		writeStatusError(w, apierrors.NewMethodNotSupported(adapter.GroupResource(), req.Method))
	}
}

func (s *Server) routeStatusSubresource(w http.ResponseWriter, req *http.Request, segments []string) {
	if segments[0] != "namespaces" || segments[1] == "" || segments[3] == "" || segments[4] != "status" {
		writeStatusError(w, apierrors.NewNotFound(defaultGroupResource, req.URL.Path))
		return
	}
	namespace := segments[1]
	adapter, ok := lookupObjectAdapterByResource(segments[2])
	if !ok {
		writeStatusError(w, apierrors.NewNotFound(schema.GroupResource{Group: GroupName, Resource: segments[2]}, segments[2]))
		return
	}
	name := segments[3]
	switch req.Method {
	case http.MethodGet:
		s.handleGet(w, req, adapter, namespace, name)
	case http.MethodPut:
		s.handleUpdate(w, req, adapter, namespace, name, true)
	case http.MethodPatch:
		s.handlePatch(w, req, adapter, namespace, name, true)
	default:
		writeStatusError(w, apierrors.NewMethodNotSupported(adapter.GroupResource(), req.Method))
	}
}

func (s *Server) handleCreate(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace string) {
	body, err := readBody(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	object := adapter.NewObject()
	if err := json.Unmarshal(body, object); err != nil {
		writeStatusError(w, apierrors.NewBadRequest(fmt.Sprintf("invalid %s JSON: %v", adapter.Kind(), err)))
		return
	}
	var createMeta struct {
		Metadata struct {
			GenerateName string `json:"generateName"`
		} `json:"metadata"`
	}
	if err := json.Unmarshal(body, &createMeta); err != nil {
		writeStatusError(w, apierrors.NewBadRequest(fmt.Sprintf("invalid %s metadata JSON: %v", adapter.Kind(), err)))
		return
	}

	created, err := s.store.Create(req.Context(), adapter.Kind(), namespace, createMeta.Metadata.GenerateName, object)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, created)
}

func (s *Server) handleGet(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace, name string) {
	object, err := s.store.Get(req.Context(), adapter.Kind(), namespace, name)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, object)
}

func (s *Server) handleListOrWatch(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace string) {
	query := req.URL.Query()
	if isTruthyQuery(query.Get("watch")) {
		s.handleWatch(w, req, adapter, namespace, query)
		return
	}
	s.handleList(w, req, adapter, namespace, query)
}

func (s *Server) handleList(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace string, query url.Values) {
	listOptions, err := parseListOptions(namespace, query)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	stream, err := s.store.OpenList(req.Context(), adapter.Kind(), listOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	defer stream.Close()

	writeStreamedListResponse(req.Context(), w, adapter, "list", stream)
}

type listItemStream interface {
	Next() (Object, bool, error)
	ResourceVersion() string
	Continue() string
}

type listResultStream struct {
	result *ListResult
	index  int
}

func (s *listResultStream) Next() (Object, bool, error) {
	if s.result == nil || s.index >= len(s.result.Items) {
		return nil, false, nil
	}
	object := s.result.Items[s.index]
	s.index++
	return object, true, nil
}

func (s *listResultStream) ResourceVersion() string {
	if s.result == nil {
		return ""
	}
	return s.result.ResourceVersion
}

func (s *listResultStream) Continue() string {
	if s.result == nil {
		return ""
	}
	return s.result.Continue
}

func writeStreamedListResponse(ctx context.Context, w http.ResponseWriter, adapter objectAdapter, operation string, stream listItemStream) {
	headerWritten, err := streamListResponse(w, adapter, stream)
	if err != nil {
		if !headerWritten {
			writeStatusError(w, err)
			return
		}
		scoped.Log(ctx).Error(err, "error streaming response", "kind", adapter.Kind(), "operation", operation)
	}
}

func streamListResponse(w http.ResponseWriter, adapter objectAdapter, stream listItemStream) (bool, error) {
	buffered := bufio.NewWriterSize(w, listStreamBufferSize)
	headerWritten := false
	writeHeader := func() error {
		if headerWritten {
			return nil
		}
		headerWritten = true
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, err := fmt.Fprintf(buffered, "{\"apiVersion\":%q,\"kind\":%q,\"items\":[", APIVersion, adapter.ListKind())
		return err
	}
	abortMidStream := func(streamErr error) (bool, error) {
		if !headerWritten {
			return false, streamErr
		}
		// Flush the unclosed JSON prefix so clients always see truncated JSON
		// rather than a misleadingly empty 200 OK body.
		return true, errors.Join(streamErr, buffered.Flush())
	}

	itemCount := 0
	for {
		object, ok, err := stream.Next()
		if err != nil {
			return abortMidStream(err)
		}
		if !ok {
			break
		}

		encoded, err := json.Marshal(object)
		if err != nil {
			return abortMidStream(apierrors.NewInternalError(fmt.Errorf("marshaling %s list item: %w", adapter.Kind(), err)))
		}

		if err := writeHeader(); err != nil {
			return headerWritten, err
		}
		if itemCount > 0 {
			if err := buffered.WriteByte(','); err != nil {
				return headerWritten, err
			}
		}
		if _, err := buffered.Write(encoded); err != nil {
			return headerWritten, err
		}
		itemCount++
	}

	listMetadata := metav1.ListMeta{
		ResourceVersion: stream.ResourceVersion(),
		Continue:        stream.Continue(),
	}
	metadataJSON, err := json.Marshal(&listMetadata)
	if err != nil {
		return abortMidStream(apierrors.NewInternalError(fmt.Errorf("marshaling %s list metadata: %w", adapter.Kind(), err)))
	}

	if err := writeHeader(); err != nil {
		return headerWritten, err
	}
	if _, err := buffered.WriteString(`],"metadata":`); err != nil {
		return headerWritten, err
	}
	if _, err := buffered.Write(metadataJSON); err != nil {
		return headerWritten, err
	}
	if err := buffered.WriteByte('}'); err != nil {
		return headerWritten, err
	}
	return headerWritten, buffered.Flush()
}

func (s *Server) handleWatch(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace string, query url.Values) {
	watchOptions, timeout, err := parseWatchRequest(adapter.Kind(), namespace, query)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	watchCtx := req.Context()
	if timeout > 0 {
		var cancel context.CancelFunc
		watchCtx, cancel = context.WithTimeout(watchCtx, timeout)
		defer cancel()
	}

	stream, err := s.store.StartWatch(watchCtx, watchOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	defer stream.Close()

	streamWatchEvents(watchCtx, w, stream)
}

func parseWatchRequest(kind, namespace string, query url.Values) (WatchOptions, time.Duration, error) {
	labelSelector, fieldSelector, err := parseSelectors(query)
	if err != nil {
		return WatchOptions{}, 0, err
	}

	var timeout time.Duration
	if rawTimeout := query.Get("timeoutSeconds"); rawTimeout != "" {
		seconds, parseErr := strconv.ParseInt(rawTimeout, 10, 64)
		if parseErr != nil || seconds < 0 {
			return WatchOptions{}, 0, apierrors.NewBadRequest(fmt.Sprintf("invalid timeoutSeconds %q", rawTimeout))
		}
		timeout = time.Duration(seconds) * time.Second
	}

	return WatchOptions{
		Kind:                kind,
		Namespace:           namespace,
		ResourceVersion:     query.Get("resourceVersion"),
		LabelSelector:       labelSelector,
		FieldSelector:       fieldSelector,
		SendInitialEvents:   isTruthyQuery(query.Get("sendInitialEvents")),
		AllowWatchBookmarks: isTruthyQuery(query.Get("allowWatchBookmarks")),
	}, timeout, nil
}

func streamWatchEvents(ctx context.Context, w http.ResponseWriter, stream *WatchStream) {
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-cache, private")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}

	encoder := json.NewEncoder(w)
	for _, initialEvent := range stream.InitialEvents() {
		if err := encodeWatchEvent(encoder, flusher, initialEvent.Type, initialEvent.Object); err != nil {
			return
		}
	}

	for {
		event, ok, nextErr := stream.Next(ctx)
		if nextErr != nil {
			status := statusFromError(nextErr)
			if err := encodeWatchEvent(encoder, flusher, watch.Error, &status); err != nil {
				scoped.Log(ctx).Error(err, "error writing watch error event")
			}
			return
		}
		if !ok {
			return
		}
		if err := encodeWatchEvent(encoder, flusher, event.Type, event.Object); err != nil {
			return
		}
	}
}

func encodeWatchEvent(encoder *json.Encoder, flusher http.Flusher, eventType watch.EventType, object any) error {
	rawObject, err := json.Marshal(object)
	if err != nil {
		return err
	}
	wireEvent := metav1.WatchEvent{
		Type:   string(eventType),
		Object: runtime.RawExtension{Raw: rawObject},
	}
	if err := encoder.Encode(&wireEvent); err != nil {
		return err
	}
	if flusher != nil {
		flusher.Flush()
	}
	return nil
}

func (s *Server) handleUpdate(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace, name string, statusOnly bool) {
	body, err := readBody(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	object := adapter.NewObject()
	if err := json.Unmarshal(body, object); err != nil {
		writeStatusError(w, apierrors.NewBadRequest(fmt.Sprintf("invalid %s JSON: %v", adapter.Kind(), err)))
		return
	}

	var updated Object
	if statusOnly {
		updated, err = s.store.UpdateStatus(req.Context(), adapter.Kind(), namespace, name, object)
	} else {
		updated, err = s.store.Update(req.Context(), adapter.Kind(), namespace, name, object)
	}
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handlePatch(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace, name string, statusOnly bool) {
	body, err := readBody(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	patchType := parsePatchType(req.Header.Get("Content-Type"))
	var updated Object
	if statusOnly {
		updated, err = s.store.PatchStatus(req.Context(), adapter.Kind(), namespace, name, patchType, body)
	} else {
		updated, err = s.store.Patch(req.Context(), adapter.Kind(), namespace, name, patchType, body)
	}
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, updated)
}

func (s *Server) handleDelete(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace, name string) {
	deleteOptions, err := parseDeleteOptions(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	deleted, err := s.store.Delete(req.Context(), adapter.Kind(), namespace, name, deleteOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, deleted)
}

func (s *Server) handleDeleteCollection(w http.ResponseWriter, req *http.Request, adapter objectAdapter, namespace string) {
	listOptions, err := parseListOptions(namespace, req.URL.Query())
	if err != nil {
		writeStatusError(w, err)
		return
	}
	deleteOptions, err := parseDeleteOptions(req)
	if err != nil {
		writeStatusError(w, err)
		return
	}

	result, err := s.store.DeleteCollection(req.Context(), adapter.Kind(), namespace, listOptions, deleteOptions)
	if err != nil {
		writeStatusError(w, err)
		return
	}
	writeStreamedListResponse(req.Context(), w, adapter, "delete collection", &listResultStream{result: result})
}

func parseListOptions(namespace string, query url.Values) (ListOptions, error) {
	labelSelector, fieldSelector, err := parseSelectors(query)
	if err != nil {
		return ListOptions{}, err
	}
	var limit int64
	if rawLimit := query.Get("limit"); rawLimit != "" {
		parsedLimit, parseErr := strconv.ParseInt(rawLimit, 10, 64)
		if parseErr != nil || parsedLimit < 0 {
			return ListOptions{}, apierrors.NewBadRequest(fmt.Sprintf("invalid limit %q", rawLimit))
		}
		limit = parsedLimit
	}
	return ListOptions{
		Namespace:     namespace,
		LabelSelector: labelSelector,
		FieldSelector: fieldSelector,
		Limit:         limit,
		Continue:      query.Get("continue"),
	}, nil
}

func parseSelectors(query url.Values) (labels.Selector, fields.Selector, error) {
	var labelSelector labels.Selector
	if rawLabels := query.Get("labelSelector"); rawLabels != "" {
		parsed, err := labels.Parse(rawLabels)
		if err != nil {
			return nil, nil, apierrors.NewBadRequest(fmt.Sprintf("invalid labelSelector %q: %v", rawLabels, err))
		}
		labelSelector = parsed
	}
	var fieldSelector fields.Selector
	if rawFields := query.Get("fieldSelector"); rawFields != "" {
		parsed, err := fields.ParseSelector(rawFields)
		if err != nil {
			return nil, nil, apierrors.NewBadRequest(fmt.Sprintf("invalid fieldSelector %q: %v", rawFields, err))
		}
		fieldSelector = parsed
	}
	return labelSelector, fieldSelector, nil
}

func parseDeleteOptions(req *http.Request) (DeleteOptions, error) {
	var options DeleteOptions
	if rawPolicy := req.URL.Query().Get("propagationPolicy"); rawPolicy != "" {
		policy := metav1.DeletionPropagation(rawPolicy)
		options.PropagationPolicy = &policy
	}
	if req.Body != nil && req.ContentLength != 0 {
		body, err := readBody(req)
		if err != nil {
			return DeleteOptions{}, err
		}
		if len(strings.TrimSpace(string(body))) > 0 {
			var k8sDeleteOptions metav1.DeleteOptions
			if err := json.Unmarshal(body, &k8sDeleteOptions); err != nil {
				return DeleteOptions{}, apierrors.NewBadRequest(fmt.Sprintf("invalid DeleteOptions JSON: %v", err))
			}
			if k8sDeleteOptions.PropagationPolicy != nil {
				options.PropagationPolicy = k8sDeleteOptions.PropagationPolicy
			}
			if k8sDeleteOptions.Preconditions != nil {
				options.Preconditions = k8sDeleteOptions.Preconditions
			}
		}
	}
	return options, nil
}

func parsePatchType(contentType string) types.PatchType {
	if contentType == "" {
		return types.MergePatchType
	}
	mediaType, _, err := mime.ParseMediaType(contentType)
	if err != nil {
		return types.PatchType(strings.TrimSpace(contentType))
	}
	return types.PatchType(mediaType)
}

func isTruthyQuery(value string) bool {
	switch strings.ToLower(strings.TrimSpace(value)) {
	case "true", "1", "yes":
		return true
	default:
		return false
	}
}

func readBody(req *http.Request) ([]byte, error) {
	if req.Body == nil {
		return nil, nil
	}
	data, err := io.ReadAll(io.LimitReader(req.Body, maxRequestBytes+1))
	if err != nil {
		return nil, apierrors.NewBadRequest(fmt.Sprintf("reading request body: %v", err))
	}
	if len(data) > maxRequestBytes {
		return nil, apierrors.NewRequestEntityTooLargeError(fmt.Sprintf("request body exceeds %d bytes", maxRequestBytes))
	}
	return data, nil
}

func writeJSON(w http.ResponseWriter, statusCode int, value any) {
	encoded, err := json.Marshal(value)
	if err != nil {
		writeStatusError(w, apierrors.NewInternalError(fmt.Errorf("marshaling response JSON: %w", err)))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if _, err := w.Write(encoded); err != nil {
		scoped.Log(context.Background()).Error(err, "error writing JSON response")
	}
}

func writeStatusError(w http.ResponseWriter, err error) {
	status := statusFromError(err)
	httpCode := int(status.Code)
	if httpCode == 0 {
		httpCode = http.StatusInternalServerError
	}
	writeJSON(w, httpCode, &status)
}

func statusFromError(err error) metav1.Status {
	var statusError *apierrors.StatusError
	if errors.As(err, &statusError) {
		status := statusError.Status()
		status.APIVersion = "v1"
		status.Kind = "Status"
		return status
	}
	internal := apierrors.NewInternalError(err).Status()
	internal.APIVersion = "v1"
	internal.Kind = "Status"
	return internal
}
