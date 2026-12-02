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

package replay

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultPortalMaxBodyBytes  int64 = 16 * 1024 * 1024
	defaultPortalClientTimeout       = 5 * time.Minute
	portalTokenRandomBytes           = 32
)

// PortalSession binds an opaque service-portal-injected token to a trusted Run identity,
// execution mode, replay/recording stores, and upstream model provider credentials.
// Credentials remain exclusively in controller memory and are never sent to sandboxes.
type PortalSession struct {
	Token          string
	RunID          string
	RunNamespace   string
	TaskID         string
	SampleID       string
	Commit         string
	Model          string
	Mode           Mode
	UpstreamURL    string
	UpstreamHeader string
	UpstreamPrefix string
	UpstreamAPIKey string
	RecordStore    *Store
	ReplayStore    *Store
	AllowedRuns    []string
	RestrictRuns   bool
}

type registeredPortalSession struct {
	session      PortalSession
	upstreamURL  *url.URL
	requestIndex atomic.Int64
}

// ModelPortalOptions configures a ModelPortal HTTP handler.
type ModelPortalOptions struct {
	HTTPClient        *http.Client
	Metrics           *MetricsTracker
	Logger            EventLogger
	Now               func() time.Time
	MaxBodyBytes      int64
	DiagnoseAllMisses *bool
}

// ModelPortal is the HTTP model backend reached through the service portal for
// sandbox and Inspect tasks. It authenticates requests strictly using per-pod
// opaque tokens injected by the service portal's ReplaceHeaders policy (never
// trusting sandbox-supplied identity headers), serves exact normalized-key hits
// in replay mode, falls through to the live upstream provider with controller-held
// credentials on misses, and records live baseline trajectories without altering
// live responses.
type ModelPortal struct {
	httpClient        *http.Client
	metrics           *MetricsTracker
	logger            EventLogger
	now               func() time.Time
	maxBodyBytes      int64
	diagnoseAllMisses bool

	mu          sync.RWMutex
	sessions    map[string]*registeredPortalSession
	runToTokens map[string]map[string]struct{}
}

// NewModelPortal constructs a ModelPortal with the provided options.
func NewModelPortal(options ModelPortalOptions) *ModelPortal {
	httpClient := options.HTTPClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: defaultPortalClientTimeout}
	}
	metrics := options.Metrics
	if metrics == nil {
		metrics = NewMetricsTracker()
	}
	nowFunc := options.Now
	if nowFunc == nil {
		nowFunc = time.Now
	}
	maxBodyBytes := options.MaxBodyBytes
	if maxBodyBytes <= 0 {
		maxBodyBytes = defaultPortalMaxBodyBytes
	}
	diagnoseAllMisses := false
	if options.DiagnoseAllMisses != nil {
		diagnoseAllMisses = *options.DiagnoseAllMisses
	}

	return &ModelPortal{
		httpClient:        httpClient,
		metrics:           metrics,
		logger:            options.Logger,
		now:               nowFunc,
		maxBodyBytes:      maxBodyBytes,
		diagnoseAllMisses: diagnoseAllMisses,
		sessions:          make(map[string]*registeredPortalSession),
		runToTokens:       make(map[string]map[string]struct{}),
	}
}

// Metrics returns the per-Run MetricsTracker used by the portal.
func (portal *ModelPortal) Metrics() *MetricsTracker {
	return portal.metrics
}

// RegisterSession registers a trusted Run session and returns the opaque bearer
// token to bind into the pod's service portal ReplaceHeaders secret.
func (portal *ModelPortal) RegisterSession(session PortalSession) (string, error) {
	if strings.TrimSpace(session.RunID) == "" {
		return "", errors.New("portal session run ID is required")
	}
	parsedUpstream, err := parsePortalUpstreamURL(session.UpstreamURL)
	if err != nil {
		return "", err
	}

	effectiveMode := session.Mode
	if effectiveMode == "" {
		effectiveMode = ModePassthrough
	}
	switch effectiveMode {
	case ModePassthrough, ModeRecord, ModeReplay:
	default:
		return "", fmt.Errorf("unsupported replay mode %q", effectiveMode)
	}
	if effectiveMode == ModeRecord && session.RecordStore == nil {
		return "", errors.New("record mode portal session requires a non-nil RecordStore")
	}

	// Enforce no-record-on-replay structurally: replay sessions never hold a RecordStore.
	if effectiveMode == ModeReplay {
		session.RecordStore = nil
	}
	session.Mode = effectiveMode
	if len(session.AllowedRuns) > 0 {
		session.AllowedRuns = append([]string(nil), session.AllowedRuns...)
	}

	token := strings.TrimSpace(session.Token)
	if token == "" {
		generated, genErr := generatePortalToken()
		if genErr != nil {
			return "", fmt.Errorf("generate portal session token: %w", genErr)
		}
		token = generated
	}
	session.Token = token

	registered := &registeredPortalSession{
		session:     session,
		upstreamURL: parsedUpstream,
	}

	portal.mu.Lock()
	defer portal.mu.Unlock()
	if _, duplicate := portal.sessions[token]; duplicate {
		return "", errors.New("portal session token already registered")
	}
	portal.sessions[token] = registered
	if portal.runToTokens[session.RunID] == nil {
		portal.runToTokens[session.RunID] = make(map[string]struct{})
	}
	portal.runToTokens[session.RunID][token] = struct{}{}
	return token, nil
}

// UnregisterSession removes a single session token.
func (portal *ModelPortal) UnregisterSession(token string) {
	portal.mu.Lock()
	defer portal.mu.Unlock()
	registered, exists := portal.sessions[token]
	if !exists {
		return
	}
	delete(portal.sessions, token)
	if tokens := portal.runToTokens[registered.session.RunID]; tokens != nil {
		delete(tokens, token)
		if len(tokens) == 0 {
			delete(portal.runToTokens, registered.session.RunID)
		}
	}
}

// UnregisterRunSessions removes all session tokens registered for a Run.
func (portal *ModelPortal) UnregisterRunSessions(runID string) {
	portal.mu.Lock()
	defer portal.mu.Unlock()
	tokens := portal.runToTokens[runID]
	for token := range tokens {
		delete(portal.sessions, token)
	}
	delete(portal.runToTokens, runID)
}

// ServeHTTP handles incoming model requests forwarded by the service portal.
func (portal *ModelPortal) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method == http.MethodGet && request.URL.Path == "/healthz" {
		writer.Header().Set("Content-Type", "application/json")
		writer.WriteHeader(http.StatusOK)
		portal.writeBody(writer, []byte(`{"status":"ok"}`))
		return
	}

	registered, authenticated := portal.authenticateRequest(request)
	if !authenticated {
		portal.writePortalJSONError(writer, http.StatusUnauthorized, "unauthorized: missing or invalid service portal session token")
		return
	}
	session := registered.session

	bodyBytes, err := readBoundedBody(request.Body, portal.maxBodyBytes)
	if err != nil {
		portal.writePortalJSONError(writer, http.StatusRequestEntityTooLarge, fmt.Sprintf("failed to read request body: %v", err))
		return
	}

	if session.Mode == ModePassthrough || request.Method != http.MethodPost || len(bytes.TrimSpace(bodyBytes)) == 0 || IsStreamingRequest(request.URL.Path, request.URL.RawQuery, bodyBytes) {
		portal.handlePassthrough(writer, request, registered, bodyBytes)
		return
	}

	replayRequest, buildErr := BuildHTTPRequest(request.Method, request.URL.Path, request.URL.RawQuery, session.Model, bodyBytes)
	if buildErr != nil {
		// Malformed JSON or non-object payload: forward untouched so the upstream provider returns its normal error.
		portal.handlePassthrough(writer, request, registered, bodyBytes)
		return
	}

	switch session.Mode {
	case ModeRecord:
		portal.handleRecord(writer, request, registered, bodyBytes, replayRequest)
	case ModeReplay:
		portal.handleReplay(writer, request, registered, bodyBytes, replayRequest)
	default:
		portal.handlePassthrough(writer, request, registered, bodyBytes)
	}
}

func (portal *ModelPortal) handlePassthrough(
	writer http.ResponseWriter,
	request *http.Request,
	registered *registeredPortalSession,
	bodyBytes []byte,
) {
	statusCode, headers, responseBody, err := portal.forwardUpstream(request.Context(), request, registered, bodyBytes)
	if err != nil {
		portal.writePortalJSONError(writer, http.StatusBadGateway, fmt.Sprintf("upstream model request failed: %v", err))
		return
	}
	portal.writeUpstreamResponse(writer, statusCode, headers, responseBody)
	portal.emitLog(LogEvent{
		RunID:    registered.session.RunID,
		TaskID:   registered.session.TaskID,
		SampleID: registered.session.SampleID,
		Mode:     registered.session.Mode,
		Path:     ExecutionPathServicePortal,
		Event:    "passthrough",
		Usage:    ExtractTokenUsageFromRawBody(responseBody),
	})
}

func (portal *ModelPortal) handleRecord(
	writer http.ResponseWriter,
	request *http.Request,
	registered *registeredPortalSession,
	bodyBytes []byte,
	replayRequest Request,
) {
	session := registered.session
	statusCode, headers, responseBody, err := portal.forwardUpstream(request.Context(), request, registered, bodyBytes)
	if err != nil {
		portal.metrics.RecordLiveRejection(session.RunID, TokenUsage{})
		portal.emitLog(LogEvent{
			RunID:        session.RunID,
			TaskID:       session.TaskID,
			SampleID:     session.SampleID,
			Mode:         ModeRecord,
			Path:         ExecutionPathServicePortal,
			Event:        "record_rejected",
			RejectReason: err.Error(),
		})
		portal.writePortalJSONError(writer, http.StatusBadGateway, fmt.Sprintf("upstream model request failed: %v", err))
		return
	}

	// Always write the exact live upstream response untouched so recording never changes live Run results.
	portal.writeUpstreamResponse(writer, statusCode, headers, responseBody)

	usage := ExtractTokenUsageFromRawBody(responseBody)
	replayResponse := Response{
		StatusCode: statusCode,
		Usage:      usage,
		RawBody:    json.RawMessage(bytes.TrimSpace(responseBody)),
		Headers:    safeRecordedResponseHeaders(headers),
	}
	recordResult, recordErr := session.RecordStore.Record(replayRequest, replayResponse, RecordMetadata{
		RunID:      session.RunID,
		TaskID:     session.TaskID,
		SampleID:   session.SampleID,
		RecordedAt: portal.now(),
	})
	if recordErr != nil {
		portal.metrics.RecordLiveRejection(session.RunID, usage)
		portal.emitLog(LogEvent{
			RunID:        session.RunID,
			TaskID:       session.TaskID,
			SampleID:     session.SampleID,
			Mode:         ModeRecord,
			Path:         ExecutionPathServicePortal,
			Event:        "record_rejected",
			Usage:        usage,
			RejectReason: recordErr.Error(),
		})
		return
	}

	portal.metrics.RecordLiveCapture(session.RunID, usage)
	portal.emitLog(LogEvent{
		RunID:    session.RunID,
		TaskID:   session.TaskID,
		SampleID: session.SampleID,
		Mode:     ModeRecord,
		Path:     ExecutionPathServicePortal,
		Event:    "recorded",
		Key:      recordResult.Key,
		Usage:    usage,
	})
}

func (portal *ModelPortal) handleReplay(
	writer http.ResponseWriter,
	request *http.Request,
	registered *registeredPortalSession,
	bodyBytes []byte,
	replayRequest Request,
) {
	session := registered.session
	requestIndex := int(registered.requestIndex.Add(1) - 1)

	var lookupOptions []LookupOption
	if session.RestrictRuns {
		lookupOptions = append(lookupOptions, WithAllowedRuns(session.AllowedRuns...))
	}

	var lookupResult LookupResult
	var lookupErr error
	if session.ReplayStore != nil {
		lookupResult, lookupErr = session.ReplayStore.Lookup(replayRequest, LookupContext{
			RunID:        session.RunID,
			SampleID:     session.SampleID,
			RequestIndex: requestIndex,
		}, lookupOptions...)
	} else {
		lookupResult = LookupResult{
			Hit: false,
			Miss: &MissDiagnostic{
				Reason: MissReasonNotFound,
			},
		}
	}

	if lookupErr == nil && lookupResult.Hit && lookupResult.Response != nil && len(bytes.TrimSpace(lookupResult.Response.RawBody)) > 0 {
		restored := lookupResult.Response
		usage := restored.Usage
		if usage.TotalTokens == 0 && usage.InputTokens == 0 && usage.OutputTokens == 0 {
			usage = ExtractTokenUsageFromRawBody(restored.RawBody)
		}
		portal.metrics.RecordHit(session.RunID, usage)
		portal.emitLog(LogEvent{
			RunID:              session.RunID,
			TaskID:             session.TaskID,
			SampleID:           session.SampleID,
			Mode:               ModeReplay,
			Path:               ExecutionPathServicePortal,
			Event:              "hit",
			Key:                lookupResult.Key,
			SelectedAnswerHash: lookupResult.SelectedAnswerHash,
			CandidateCount:     lookupResult.CandidateCount,
			Usage:              usage,
		})

		contentType := "application/json"
		if restored.Headers != nil {
			if storedContentType := strings.TrimSpace(restored.Headers["Content-Type"]); storedContentType != "" {
				contentType = storedContentType
			}
		}
		writer.Header().Set("Content-Type", contentType)
		statusCode := restored.StatusCode
		if statusCode == 0 {
			statusCode = http.StatusOK
		}
		writer.WriteHeader(statusCode)
		portal.writeBody(writer, restored.RawBody)
		return
	}

	miss := lookupResult.Miss
	if miss == nil {
		miss = &MissDiagnostic{
			Reason:     MissReasonNotFound,
			RequestKey: lookupResult.Key,
		}
	}
	if lookupErr == nil && miss.Reason == MissReasonNotFound && miss.ClosestMatch == nil && session.ReplayStore != nil {
		if portal.diagnoseAllMisses || !portal.metrics.HasFirstMiss(session.RunID) {
			closest, diagnoseErr := session.ReplayStore.DiagnoseMiss(replayRequest, lookupOptions...)
			if diagnoseErr != nil {
				portal.emitLog(LogEvent{
					RunID:        session.RunID,
					TaskID:       session.TaskID,
					SampleID:     session.SampleID,
					Mode:         ModeReplay,
					Path:         ExecutionPathServicePortal,
					Event:        "diagnose_error",
					Key:          lookupResult.Key,
					RejectReason: diagnoseErr.Error(),
				})
			} else {
				miss.ClosestMatch = closest
			}
		}
	}

	// Miss fallthrough: forward to the live model with controller-held credentials, and NEVER record.
	statusCode, headers, responseBody, err := portal.forwardUpstream(request.Context(), request, registered, bodyBytes)
	if err != nil {
		portal.metrics.RecordMiss(session.RunID, TokenUsage{}, miss)
		portal.emitLog(LogEvent{
			RunID:    session.RunID,
			TaskID:   session.TaskID,
			SampleID: session.SampleID,
			Mode:     ModeReplay,
			Path:     ExecutionPathServicePortal,
			Event:    "miss",
			Key:      lookupResult.Key,
			Miss:     miss,
		})
		portal.writePortalJSONError(writer, http.StatusBadGateway, fmt.Sprintf("upstream model request failed: %v", err))
		return
	}

	liveUsage := ExtractTokenUsageFromRawBody(responseBody)
	portal.metrics.RecordMiss(session.RunID, liveUsage, miss)
	portal.emitLog(LogEvent{
		RunID:    session.RunID,
		TaskID:   session.TaskID,
		SampleID: session.SampleID,
		Mode:     ModeReplay,
		Path:     ExecutionPathServicePortal,
		Event:    "miss",
		Key:      lookupResult.Key,
		Usage:    liveUsage,
		Miss:     miss,
	})
	portal.writeUpstreamResponse(writer, statusCode, headers, responseBody)
}

func (portal *ModelPortal) authenticateRequest(request *http.Request) (*registeredPortalSession, bool) {
	candidates := extractCredentialHeaderTokens(request.Header)
	if len(candidates) == 0 {
		return nil, false
	}

	portal.mu.RLock()
	defer portal.mu.RUnlock()
	for _, candidate := range candidates {
		registered, exists := portal.sessions[candidate.token]
		if !exists {
			continue
		}
		if registered.session.UpstreamHeader != "" && !strings.EqualFold(registered.session.UpstreamHeader, candidate.header) {
			continue
		}
		return registered, true
	}
	return nil, false
}

type headerTokenCandidate struct {
	header string
	token  string
}

func extractCredentialHeaderTokens(headers http.Header) []headerTokenCandidate {
	var candidates []headerTokenCandidate
	if value := strings.TrimSpace(headers.Get("x-goog-api-key")); value != "" {
		candidates = append(candidates, headerTokenCandidate{header: "x-goog-api-key", token: value})
	}
	if value := strings.TrimSpace(headers.Get("Authorization")); value != "" {
		trimmed := value
		if len(trimmed) >= len("Bearer ") && strings.EqualFold(trimmed[:len("Bearer ")], "Bearer ") {
			trimmed = strings.TrimSpace(trimmed[len("Bearer "):])
		}
		if trimmed != "" {
			candidates = append(candidates, headerTokenCandidate{header: "Authorization", token: trimmed})
		}
	}
	if value := strings.TrimSpace(headers.Get("x-api-key")); value != "" {
		candidates = append(candidates, headerTokenCandidate{header: "x-api-key", token: value})
	}
	return candidates
}

func (portal *ModelPortal) forwardUpstream(
	ctx context.Context,
	incoming *http.Request,
	registered *registeredPortalSession,
	bodyBytes []byte,
) (int, http.Header, []byte, error) {
	session := registered.session
	targetURL := buildUpstreamTargetURL(registered.upstreamURL, incoming.URL)

	upstreamRequest, err := http.NewRequestWithContext(ctx, incoming.Method, targetURL.String(), bytes.NewReader(bodyBytes))
	if err != nil {
		return 0, nil, nil, fmt.Errorf("create upstream request: %w", err)
	}

	copySafeUpstreamHeaders(incoming.Header, upstreamRequest.Header)
	if session.UpstreamHeader != "" && session.UpstreamAPIKey != "" {
		upstreamRequest.Header.Set(session.UpstreamHeader, session.UpstreamPrefix+session.UpstreamAPIKey)
	}

	response, err := portal.httpClient.Do(upstreamRequest)
	if err != nil {
		return 0, nil, nil, err
	}

	responseBody, readErr := readBoundedBody(response.Body, portal.maxBodyBytes)
	closeErr := response.Body.Close()
	if readErr != nil {
		return 0, nil, nil, fmt.Errorf("read upstream response: %w", errors.Join(readErr, closeErr))
	}
	if closeErr != nil {
		return 0, nil, nil, fmt.Errorf("close upstream response body: %w", closeErr)
	}
	return response.StatusCode, response.Header.Clone(), responseBody, nil
}

func (portal *ModelPortal) writeBody(writer http.ResponseWriter, body []byte) {
	if _, err := writer.Write(body); err != nil {
		portal.emitLog(LogEvent{
			Path:         ExecutionPathServicePortal,
			Event:        "write_error",
			RejectReason: err.Error(),
		})
	}
}

func (portal *ModelPortal) emitLog(event LogEvent) {
	if portal.logger != nil {
		portal.logger(event)
	}
}

func buildUpstreamTargetURL(base *url.URL, incoming *url.URL) *url.URL {
	target := *base
	basePath := strings.TrimRight(base.Path, "/")
	if basePath == "" {
		target.Path = incoming.Path
		target.RawPath = incoming.RawPath
	} else {
		target.Path = basePath + incoming.Path
		target.RawPath = ""
	}
	if incoming.RawQuery != "" {
		values, err := url.ParseQuery(incoming.RawQuery)
		if err == nil {
			for param := range values {
				if strings.EqualFold(param, "key") {
					delete(values, param)
				}
			}
			target.RawQuery = values.Encode()
		} else {
			target.RawQuery = incoming.RawQuery
		}
	}
	return &target
}

func copySafeUpstreamHeaders(source http.Header, destination http.Header) {
	for headerName, values := range source {
		canonical := http.CanonicalHeaderKey(headerName)
		switch canonical {
		case "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
			"Te", "Trailers", "Transfer-Encoding", "Upgrade", "Host", "Content-Length",
			"Accept-Encoding", "Authorization", "X-Goog-Api-Key", "X-Api-Key":
			continue
		}
		if strings.HasPrefix(strings.ToLower(headerName), "x-eval-runner-") {
			continue
		}
		for _, value := range values {
			destination.Add(headerName, value)
		}
	}
}

func safeRecordedResponseHeaders(headers http.Header) map[string]string {
	contentType := strings.TrimSpace(headers.Get("Content-Type"))
	if contentType == "" {
		contentType = "application/json"
	}
	return map[string]string{
		"Content-Type": contentType,
	}
}

func (portal *ModelPortal) writeUpstreamResponse(writer http.ResponseWriter, statusCode int, headers http.Header, body []byte) {
	for headerName, values := range headers {
		canonical := http.CanonicalHeaderKey(headerName)
		switch canonical {
		case "Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization",
			"Te", "Trailers", "Transfer-Encoding", "Upgrade", "Content-Length", "Content-Encoding":
			continue
		}
		for _, value := range values {
			writer.Header().Add(headerName, value)
		}
	}
	writer.WriteHeader(statusCode)
	portal.writeBody(writer, body)
}

func (portal *ModelPortal) writePortalJSONError(writer http.ResponseWriter, statusCode int, message string) {
	writer.Header().Set("Content-Type", "application/json")
	writer.WriteHeader(statusCode)
	payload, err := json.Marshal(map[string]any{
		"error": map[string]any{
			"code":    statusCode,
			"message": message,
		},
	})
	if err != nil {
		portal.writeBody(writer, []byte(`{"error":{"message":"internal error"}}`))
		return
	}
	portal.writeBody(writer, payload)
}

func readBoundedBody(body io.Reader, maxBytes int64) ([]byte, error) {
	if body == nil {
		return nil, nil
	}
	limited := io.LimitReader(body, maxBytes+1)
	data, err := io.ReadAll(limited)
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("body exceeds maximum allowed size of %d bytes", maxBytes)
	}
	return data, nil
}

func parsePortalUpstreamURL(rawURL string) (*url.URL, error) {
	trimmed := strings.TrimSpace(rawURL)
	if trimmed == "" {
		return nil, errors.New("portal session upstream URL is required")
	}
	parsed, err := url.Parse(trimmed)
	if err != nil {
		return nil, fmt.Errorf("invalid portal session upstream URL %q: %w", rawURL, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return nil, fmt.Errorf("invalid portal session upstream URL %q: scheme must be http or https", rawURL)
	}
	if parsed.Hostname() == "" {
		return nil, fmt.Errorf("invalid portal session upstream URL %q: hostname is required", rawURL)
	}
	if parsed.User != nil {
		return nil, fmt.Errorf("invalid portal session upstream URL %q: userinfo is not allowed", rawURL)
	}
	return parsed, nil
}

func generatePortalToken() (string, error) {
	buffer := make([]byte, portalTokenRandomBytes)
	if _, err := rand.Read(buffer); err != nil {
		return "", err
	}
	return hex.EncodeToString(buffer), nil
}
