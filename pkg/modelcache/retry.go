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

package modelcache

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"math"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
)

const (
	defaultMaxRetries        = 5
	defaultInitialBackoff    = 1 * time.Second
	defaultMaxBackoff        = 30 * time.Second
	defaultMaxRetryDuration  = 90 * time.Second
	defaultPacingInterval    = 200 * time.Millisecond
	defaultMaxPacingInterval = 2 * time.Second

	maxErrorInspectBytes = 64 * 1024
	maxErrorDrainBytes   = 64 * 1024
)

// RetryOptions configures centralized HTTP 429/503 retry, backoff, and
// per-host cross-sandbox pacing in HTTPHandler.
type RetryOptions struct {
	// MaxRetries is the maximum number of retry attempts after the initial
	// upstream request. Zero uses the default; negative disables retries.
	MaxRetries int

	// InitialBackoff is the base delay for exponential backoff when upstream
	// does not provide a Retry-After header or error payload retry delay.
	InitialBackoff time.Duration

	// MaxBackoff caps both exponential backoff and server-provided retry delays.
	MaxBackoff time.Duration

	// MaxRetryDuration bounds the total wall-clock time spent waiting across
	// pacing and retry attempts for a single incoming request.
	MaxRetryDuration time.Duration

	// PacingInterval is the initial spacing between concurrent requests to a
	// host after it returns HTTP 429, preventing stampedes when cooldown ends.
	// Zero uses the default; negative disables pacing spacing.
	PacingInterval time.Duration
}

type retryConfig struct {
	maxRetries        int
	initialBackoff    time.Duration
	maxBackoff        time.Duration
	maxRetryDuration  time.Duration
	pacingInterval    time.Duration
	maxPacingInterval time.Duration
}

func normalizeRetryOptions(options RetryOptions) retryConfig {
	maxRetries := options.MaxRetries
	if maxRetries < 0 {
		maxRetries = 0
	} else if maxRetries == 0 {
		maxRetries = defaultMaxRetries
	}

	initialBackoff := options.InitialBackoff
	if initialBackoff <= 0 {
		initialBackoff = defaultInitialBackoff
	}

	maxBackoff := options.MaxBackoff
	if maxBackoff <= 0 {
		maxBackoff = max(defaultMaxBackoff, initialBackoff)
	} else if maxBackoff < initialBackoff {
		maxBackoff = initialBackoff
	}

	maxRetryDuration := options.MaxRetryDuration
	if maxRetryDuration <= 0 {
		maxRetryDuration = max(defaultMaxRetryDuration, maxBackoff)
	}

	var pacingInterval time.Duration
	var maxPacingInterval time.Duration
	if options.PacingInterval < 0 {
		pacingInterval = 0
		maxPacingInterval = 0
	} else if options.PacingInterval == 0 {
		pacingInterval = min(defaultPacingInterval, max(initialBackoff/4, time.Millisecond))
		maxPacingInterval = max(pacingInterval, min(maxBackoff/4, defaultMaxPacingInterval))
	} else {
		pacingInterval = options.PacingInterval
		maxPacingInterval = max(pacingInterval, min(maxBackoff/4, defaultMaxPacingInterval))
	}

	return retryConfig{
		maxRetries:        maxRetries,
		initialBackoff:    initialBackoff,
		maxBackoff:        maxBackoff,
		maxRetryDuration:  maxRetryDuration,
		pacingInterval:    pacingInterval,
		maxPacingInterval: maxPacingInterval,
	}
}

type hostRateLimitState struct {
	cooldownUntil   time.Time
	nextAllowedAt   time.Time
	pacingInterval  time.Duration
	consecutive429s int
}

// hostPacer coordinates per-host rate-limit cooldown windows and anti-stampede
// release spacing across concurrent requests from different sandboxes.
type hostPacer struct {
	mu                 sync.Mutex
	hosts              map[string]*hostRateLimitState
	basePacingInterval time.Duration
	maxPacingInterval  time.Duration
	maxBackoff         time.Duration
	minPacingThreshold time.Duration
}

func newHostPacer(config retryConfig) *hostPacer {
	minThreshold := config.pacingInterval / 8
	if config.pacingInterval > 0 && minThreshold < time.Millisecond {
		minThreshold = min(time.Millisecond, config.pacingInterval)
	}
	return &hostPacer{
		hosts:              make(map[string]*hostRateLimitState),
		basePacingInterval: config.pacingInterval,
		maxPacingInterval:  config.maxPacingInterval,
		maxBackoff:         config.maxBackoff,
		minPacingThreshold: minThreshold,
	}
}

// acquire returns how long a request to host should wait before sending upstream
// and reserves the next release slot so concurrent waiters do not stampede.
func (pacer *hostPacer) acquire(host string, now time.Time) time.Duration {
	if host == "" {
		return 0
	}
	pacer.mu.Lock()
	defer pacer.mu.Unlock()

	state, ok := pacer.hosts[host]
	if !ok {
		return 0
	}

	releaseAt := now
	if state.cooldownUntil.After(releaseAt) {
		releaseAt = state.cooldownUntil
	}
	if state.nextAllowedAt.After(releaseAt) {
		releaseAt = state.nextAllowedAt
	}

	maxRelease := now.Add(pacer.maxBackoff)
	if releaseAt.After(maxRelease) {
		releaseAt = maxRelease
	}

	if state.pacingInterval > 0 {
		nextSlot := releaseAt.Add(state.pacingInterval)
		if nextSlot.After(maxRelease) {
			nextSlot = maxRelease
		}
		state.nextAllowedAt = nextSlot
	}

	return releaseAt.Sub(now)
}

// recordRateLimit records a rate-limit response from host, extending the shared
// cooldown window and activating or escalating inter-request pacing spacing.
// It returns the remaining active cooldown duration for host as of now.
func (pacer *hostPacer) recordRateLimit(host string, now time.Time, cooldownDuration time.Duration, explicitDelay bool) time.Duration {
	if host == "" {
		return 0
	}
	pacer.mu.Lock()
	defer pacer.mu.Unlock()

	state := pacer.hosts[host]
	if state == nil {
		state = &hostRateLimitState{}
		pacer.hosts[host] = state
	}

	// Only escalate consecutive rate-limit tracking once the prior cooldown has
	// elapsed so simultaneous in-flight 429s from one burst do not over-escalate.
	if !now.Before(state.cooldownUntil) {
		state.consecutive429s++
		if pacer.basePacingInterval > 0 {
			if state.pacingInterval <= 0 {
				state.pacingInterval = pacer.basePacingInterval
			} else {
				state.pacingInterval = min(state.pacingInterval*2, pacer.maxPacingInterval)
			}
		}
	}

	effectiveCooldown := min(max(cooldownDuration, 0), pacer.maxBackoff)
	if !explicitDelay && state.pacingInterval > effectiveCooldown {
		effectiveCooldown = state.pacingInterval
	}

	candidateUntil := now.Add(effectiveCooldown)
	if candidateUntil.After(state.cooldownUntil) {
		state.cooldownUntil = candidateUntil
	}
	if state.cooldownUntil.After(state.nextAllowedAt) {
		state.nextAllowedAt = state.cooldownUntil
	}

	return max(state.cooldownUntil.Sub(now), 0)
}

// recordSuccess decays pacing spacing for host after a successful upstream call
// so full concurrency smoothly resumes once quota recovers.
func (pacer *hostPacer) recordSuccess(host string, now time.Time) {
	if host == "" {
		return
	}
	pacer.mu.Lock()
	defer pacer.mu.Unlock()

	state, ok := pacer.hosts[host]
	if !ok {
		return
	}

	state.consecutive429s = 0
	if state.pacingInterval > 0 {
		state.pacingInterval /= 2
		if state.pacingInterval < pacer.minPacingThreshold {
			state.pacingInterval = 0
		}
	}
	if state.pacingInterval == 0 && !state.cooldownUntil.After(now) && !state.nextAllowedAt.After(now) {
		delete(pacer.hosts, host)
	}
}

func isRetryableMethod(method string) bool {
	return method == http.MethodPost || method == http.MethodGet || method == http.MethodHead
}

func isRetryableStatus(statusCode int) bool {
	return statusCode == http.StatusTooManyRequests || statusCode == http.StatusServiceUnavailable
}

func normalizeHostKey(host string) string {
	return strings.ToLower(strings.TrimSpace(host))
}

type combinedReadCloser struct {
	io.Reader
	io.Closer
}

// extractRetryDelay checks the Retry-After response header and, if absent, peeks
// a bounded prefix of the response body for a Gemini google.rpc.RetryInfo delay
// while restoring response.Body intact for callers if retries are not performed.
func extractRetryDelay(response *http.Response, now time.Time, maxDelay time.Duration) (time.Duration, string, bool) {
	if response == nil {
		return 0, "", false
	}
	if delay, ok := parseRetryAfter(response.Header.Get("Retry-After"), now, maxDelay); ok {
		return delay, "retry-after-header", true
	}
	if response.Body == nil {
		return 0, "", false
	}

	originalBody := response.Body
	peeked, readErr := io.ReadAll(io.LimitReader(originalBody, maxErrorInspectBytes))
	response.Body = combinedReadCloser{
		Reader: io.MultiReader(bytes.NewReader(peeked), originalBody),
		Closer: originalBody,
	}
	if readErr != nil || len(peeked) == 0 {
		return 0, "", false
	}
	if delay, ok := parseGeminiRetryDelay(peeked, maxDelay); ok {
		return delay, "gemini-retry-info", true
	}
	return 0, "", false
}

func parseRetryAfter(header string, now time.Time, maxDelay time.Duration) (time.Duration, bool) {
	trimmed := strings.TrimSpace(header)
	if trimmed == "" {
		return 0, false
	}
	if seconds, err := strconv.ParseFloat(trimmed, 64); err == nil && !math.IsNaN(seconds) && !math.IsInf(seconds, 0) && seconds >= 0 {
		if seconds >= maxDelay.Seconds() {
			return maxDelay, true
		}
		return min(time.Duration(seconds*float64(time.Second)), maxDelay), true
	}
	parsedTime, err := http.ParseTime(trimmed)
	if err != nil {
		return 0, false
	}
	wait := parsedTime.Sub(now)
	if wait < 0 {
		wait = 0
	}
	return min(wait, maxDelay), true
}

type geminiErrorEnvelope struct {
	Error *geminiErrorPayload `json:"error"`
}

type geminiErrorPayload struct {
	Message string              `json:"message"`
	Details []geminiErrorDetail `json:"details"`
}

type geminiErrorDetail struct {
	Type       string `json:"@type"`
	RetryDelay string `json:"retryDelay"`
}

func parseGeminiRetryDelay(body []byte, maxDelay time.Duration) (time.Duration, bool) {
	trimmed := bytes.TrimSpace(body)
	if len(trimmed) == 0 {
		return 0, false
	}

	var envelopes []geminiErrorEnvelope
	switch trimmed[0] {
	case '{':
		var single geminiErrorEnvelope
		if err := json.Unmarshal(trimmed, &single); err != nil {
			return 0, false
		}
		envelopes = []geminiErrorEnvelope{single}
	case '[':
		if err := json.Unmarshal(trimmed, &envelopes); err != nil {
			return 0, false
		}
	default:
		return 0, false
	}

	for _, envelope := range envelopes {
		if envelope.Error == nil {
			continue
		}
		for _, detail := range envelope.Error.Details {
			if strings.TrimSpace(detail.RetryDelay) == "" {
				continue
			}
			if detail.Type != "" && !strings.Contains(detail.Type, "RetryInfo") {
				continue
			}
			if duration, err := time.ParseDuration(strings.TrimSpace(detail.RetryDelay)); err == nil && duration > 0 {
				return min(duration, maxDelay), true
			}
		}
		if duration, ok := parseGeminiMessageRetryDelay(envelope.Error.Message, maxDelay); ok {
			return duration, true
		}
	}
	return 0, false
}

func parseGeminiMessageRetryDelay(message string, maxDelay time.Duration) (time.Duration, bool) {
	lower := strings.ToLower(message)
	const marker = "retry in "
	index := strings.Index(lower, marker)
	if index < 0 {
		return 0, false
	}
	remainder := strings.TrimSpace(message[index+len(marker):])
	if remainder == "" {
		return 0, false
	}
	fields := strings.Fields(remainder)
	if len(fields) == 0 {
		return 0, false
	}
	token := strings.TrimRight(fields[0], ".,;)]}")
	duration, err := time.ParseDuration(token)
	if err != nil || duration <= 0 {
		return 0, false
	}
	return min(duration, maxDelay), true
}

func exponentialBackoffCap(initial time.Duration, maximum time.Duration, attempt int) time.Duration {
	if initial <= 0 || maximum <= 0 {
		return 0
	}
	capped := min(initial, maximum)
	for range attempt {
		if capped >= maximum/2 {
			return maximum
		}
		capped *= 2
	}
	return min(capped, maximum)
}

func fullJitter(capDuration time.Duration) time.Duration {
	if capDuration <= 0 {
		return 0
	}
	if capDuration == math.MaxInt64 {
		return time.Duration(rand.Int64N(int64(capDuration)))
	}
	return time.Duration(rand.Int64N(int64(capDuration) + 1))
}

func sleepWithContext(ctx context.Context, duration time.Duration) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if duration <= 0 {
		return nil
	}
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return ctx.Err()
	}
}

func drainAndClose(body io.ReadCloser, logger logr.Logger) {
	if body == nil {
		return
	}
	if _, copyErr := io.Copy(io.Discard, io.LimitReader(body, maxErrorDrainBytes)); copyErr != nil {
		logger.V(1).Info("modelcache: drain retryable upstream response body failed", "error", copyErr.Error())
	}
	if closeErr := body.Close(); closeErr != nil {
		logger.Error(closeErr, "modelcache: close retryable upstream response body failed")
	}
}

func logPacingEvent(logger logr.Logger, host string, attempt int, waitDuration time.Duration, runName string) {
	fields := make([]any, 0, 8)
	fields = append(fields,
		"host", host,
		"attempt", attempt,
		"wait", waitDuration.String(),
	)
	if runName != "" {
		fields = append(fields, "runName", runName)
	}
	logger.Info("modelcache: pacing upstream request", fields...)
}

func logRetryEvent(
	logger logr.Logger,
	host string,
	statusCode int,
	attempt int,
	maxRetries int,
	backoffDuration time.Duration,
	source string,
	runName string,
) {
	fields := make([]any, 0, 14)
	fields = append(fields,
		"host", host,
		"statusCode", statusCode,
		"attempt", attempt,
		"maxRetries", maxRetries,
		"backoff", backoffDuration.String(),
		"source", source,
	)
	if runName != "" {
		fields = append(fields, "runName", runName)
	}
	logger.Info("modelcache: retrying upstream request", fields...)
}

func logRetryExhaustedEvent(
	logger logr.Logger,
	host string,
	statusCode int,
	attempts int,
	reason string,
	runName string,
) {
	fields := make([]any, 0, 10)
	fields = append(fields,
		"host", host,
		"statusCode", statusCode,
		"attempts", attempts,
		"reason", reason,
	)
	if runName != "" {
		fields = append(fields, "runName", runName)
	}
	logger.Info("modelcache: upstream retries exhausted", fields...)
}
