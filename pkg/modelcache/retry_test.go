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
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/go-logr/logr/funcr"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(request *http.Request) (*http.Response, error) {
	return fn(request)
}

func newJSONResponse(statusCode int, body string, headers map[string]string) *http.Response {
	header := http.Header{"Content-Type": {"application/json"}}
	for key, value := range headers {
		header.Set(key, value)
	}
	return &http.Response{
		StatusCode: statusCode,
		Status:     http.StatusText(statusCode),
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(body)),
	}
}

func TestHTTPHandler_RetryAfterAndGeminiRetryInfo(t *testing.T) {
	testCases := []struct {
		name           string
		buildFirstResp func(now time.Time) *http.Response
		wantWait       time.Duration
		wantSourceLog  string
	}{
		{
			name: "Retry-After delay seconds",
			buildFirstResp: func(time.Time) *http.Response {
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"quota exceeded"}}`, map[string]string{
					"Retry-After": "5",
				})
			},
			wantWait:      5 * time.Second,
			wantSourceLog: `"source"="retry-after-header"`,
		},
		{
			name: "Retry-After HTTP date",
			buildFirstResp: func(now time.Time) *http.Response {
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"quota exceeded"}}`, map[string]string{
					"Retry-After": now.Add(3 * time.Second).UTC().Format(http.TimeFormat),
				})
			},
			wantWait:      3 * time.Second,
			wantSourceLog: `"source"="retry-after-header"`,
		},
		{
			name: "Gemini RetryInfo object payload",
			buildFirstResp: func(time.Time) *http.Response {
				return newJSONResponse(http.StatusTooManyRequests, `{
					"error": {
						"code": 429,
						"status": "RESOURCE_EXHAUSTED",
						"message": "You exceeded your current quota.",
						"details": [
							{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "4s"}
						]
					}
				}`, nil)
			},
			wantWait:      4 * time.Second,
			wantSourceLog: `"source"="gemini-retry-info"`,
		},
		{
			name: "Gemini RetryInfo streaming array payload",
			buildFirstResp: func(time.Time) *http.Response {
				return newJSONResponse(http.StatusTooManyRequests, `[{
					"error": {
						"code": 429,
						"status": "RESOURCE_EXHAUSTED",
						"details": [
							{"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "2.5s"}
						]
					}
				}]`, nil)
			},
			wantWait:      2500 * time.Millisecond,
			wantSourceLog: `"source"="gemini-retry-info"`,
		},
		{
			name: "Gemini error message retry in fallback",
			buildFirstResp: func(time.Time) *http.Response {
				return newJSONResponse(http.StatusTooManyRequests, `{
					"error": {
						"code": 429,
						"message": "You exceeded your current quota. Please retry in 1.5s."
					}
				}`, nil)
			},
			wantWait:      1500 * time.Millisecond,
			wantSourceLog: `"source"="gemini-retry-info"`,
		},
		{
			name: "Retry-After capped at MaxBackoff",
			buildFirstResp: func(time.Time) *http.Response {
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"quota exceeded"}}`, map[string]string{
					"Retry-After": "120",
				})
			},
			wantWait:      10 * time.Second,
			wantSourceLog: `"source"="retry-after-header"`,
		},
	}

	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var logMu sync.Mutex
				var logLines []string
				logger := funcr.New(func(prefix, args string) {
					logMu.Lock()
					logLines = append(logLines, prefix+" "+args)
					logMu.Unlock()
				}, funcr.Options{})

				var attemptTimes []time.Time
				var receivedBodies []string
				transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
					attemptTimes = append(attemptTimes, time.Now())
					rawBody, err := io.ReadAll(request.Body)
					if err != nil {
						return nil, err
					}
					receivedBodies = append(receivedBodies, string(rawBody))
					if len(attemptTimes) == 1 {
						return testCase.buildFirstResp(time.Now()), nil
					}
					return newJSONResponse(http.StatusOK, `{"candidates":[{"content":{"parts":[{"text":"recovered"}]}}]}`, nil), nil
				})

				upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
				handler := NewHTTPHandler(HTTPOptions{
					Mode:        ModeOff,
					UpstreamURL: upstreamURL,
					Transport:   transport,
					Logger:      logger,
					Retry: RetryOptions{
						MaxRetries:     3,
						InitialBackoff: 1 * time.Second,
						MaxBackoff:     10 * time.Second,
					},
				})

				requestBody := `{"contents":[{"role":"user","parts":[{"text":"hello"}]}]}`
				request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(requestBody))
				request.Header.Set("Content-Type", "application/json")
				request.Header.Set(HeaderRunName, "run-retry-test")
				recorder := httptest.NewRecorder()

				handler.ServeHTTP(recorder, request)

				if recorder.Code != http.StatusOK {
					t.Fatalf("status = %d, want 200 (body=%s)", recorder.Code, recorder.Body.String())
				}
				if !strings.Contains(recorder.Body.String(), "recovered") {
					t.Fatalf("body = %q, want recovered", recorder.Body.String())
				}
				if len(attemptTimes) != 2 {
					t.Fatalf("attempts = %d, want 2", len(attemptTimes))
				}
				if gotWait := attemptTimes[1].Sub(attemptTimes[0]); gotWait != testCase.wantWait {
					t.Errorf("retry wait = %v, want %v", gotWait, testCase.wantWait)
				}
				if receivedBodies[0] != requestBody || receivedBodies[1] != requestBody {
					t.Errorf("replayed request bodies = %q, want both %q", receivedBodies, requestBody)
				}
				if stats := handler.Stats(); stats.Retries != 1 || stats.RetriesExhausted != 0 {
					t.Errorf("stats = %+v, want Retries=1 RetriesExhausted=0", stats)
				}

				logMu.Lock()
				allLogs := strings.Join(logLines, "\n")
				logMu.Unlock()
				for _, want := range []string{
					`"msg"="modelcache: retrying upstream request"`,
					`"host"="generativelanguage.googleapis.com"`,
					`"statusCode"=429`,
					`"attempt"=1`,
					`"backoff"="` + testCase.wantWait.String() + `"`,
					`"runName"="run-retry-test"`,
					testCase.wantSourceLog,
				} {
					if !strings.Contains(allLogs, want) {
						t.Errorf("expected log substring %q in:\n%s", want, allLogs)
					}
				}
			})
		})
	}
}

func TestHTTPHandler_BackoffJitterExhaustionAndBudget(t *testing.T) {
	t.Run("503 backoff with full jitter recovers and caches in record mode", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := NewMemoryStore()
			var attemptTimes []time.Time
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				attemptTimes = append(attemptTimes, time.Now())
				if len(attemptTimes) <= 3 {
					return newJSONResponse(http.StatusServiceUnavailable, `{"error":{"message":"unavailable"}}`, nil), nil
				}
				return newJSONResponse(http.StatusOK, `{"candidates":[{"finishReason":"STOP","content":{"parts":[{"text":"ok"}]}}]}`, nil), nil
			})

			upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeRecord,
				Store:       store,
				UpstreamURL: upstreamURL,
				Transport:   transport,
				Retry: RetryOptions{
					MaxRetries:     4,
					InitialBackoff: 1 * time.Second,
					MaxBackoff:     5 * time.Second,
					PacingInterval: -1,
				},
			})

			request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"ping"}]}]}`))
			request.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusOK {
				t.Fatalf("status = %d, want 200", recorder.Code)
			}
			if len(attemptTimes) != 4 {
				t.Fatalf("attempts = %d, want 4", len(attemptTimes))
			}
			expectedCaps := []time.Duration{1 * time.Second, 2 * time.Second, 4 * time.Second}
			for i, capDuration := range expectedCaps {
				wait := attemptTimes[i+1].Sub(attemptTimes[i])
				if wait < 0 || wait > capDuration {
					t.Errorf("retry %d wait = %v, want within [0, %v]", i+1, wait, capDuration)
				}
			}
			if store.Len() != 1 {
				t.Errorf("store.Len() = %d, want 1 after recovered 200 OK", store.Len())
			}
			if stats := handler.Stats(); stats.Retries != 3 || stats.Records != 1 || stats.RetriesExhausted != 0 {
				t.Errorf("stats = %+v, want Retries=3 Records=1 RetriesExhausted=0", stats)
			}
		})
	})

	t.Run("429 max retries exhaustion returns verbatim error body and never caches", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			store := NewMemoryStore()
			var logMu sync.Mutex
			var logLines []string
			logger := funcr.New(func(prefix, args string) {
				logMu.Lock()
				logLines = append(logLines, prefix+" "+args)
				logMu.Unlock()
			}, funcr.Options{})

			finalBody := `{"error":{"code":429,"message":"You exceeded your current quota","details":[{"@type":"type.googleapis.com/google.rpc.RetryInfo","retryDelay":"1s"}]}}`
			var attempts int
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				attempts++
				return newJSONResponse(http.StatusTooManyRequests, finalBody, map[string]string{
					"X-Quota-Reason": "rpm",
				}), nil
			})

			upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeRecord,
				Store:       store,
				UpstreamURL: upstreamURL,
				Transport:   transport,
				Logger:      logger,
				Retry: RetryOptions{
					MaxRetries:     2,
					InitialBackoff: 1 * time.Second,
					MaxBackoff:     5 * time.Second,
				},
			})

			request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(`{"contents":[{"role":"user","parts":[{"text":"exhaust"}]}]}`))
			request.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusTooManyRequests {
				t.Fatalf("status = %d, want 429", recorder.Code)
			}
			if recorder.Body.String() != finalBody {
				t.Errorf("body = %q, want verbatim %q", recorder.Body.String(), finalBody)
			}
			if got := recorder.Header().Get("X-Quota-Reason"); got != "rpm" {
				t.Errorf("X-Quota-Reason = %q, want rpm", got)
			}
			if attempts != 3 {
				t.Fatalf("attempts = %d, want 3 (1 initial + 2 retries)", attempts)
			}
			if store.Len() != 0 {
				t.Errorf("store.Len() = %d, want 0 (429 must not be cached)", store.Len())
			}
			if stats := handler.Stats(); stats.Retries != 2 || stats.RetriesExhausted != 1 {
				t.Errorf("stats = %+v, want Retries=2 RetriesExhausted=1", stats)
			}

			logMu.Lock()
			allLogs := strings.Join(logLines, "\n")
			logMu.Unlock()
			if !strings.Contains(allLogs, `"msg"="modelcache: upstream retries exhausted"`) || !strings.Contains(allLogs, `"reason"="max-retries"`) {
				t.Errorf("expected max-retries exhaustion log in:\n%s", allLogs)
			}
		})
	})

	t.Run("retry duration budget stops before max retries", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var attempts int
			errBody := `{"error":{"message":"still rate limited"}}`
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				attempts++
				return newJSONResponse(http.StatusTooManyRequests, errBody, map[string]string{
					"Retry-After": "4",
				}), nil
			})

			upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeOff,
				UpstreamURL: upstreamURL,
				Transport:   transport,
				Retry: RetryOptions{
					MaxRetries:       5,
					InitialBackoff:   1 * time.Second,
					MaxBackoff:       10 * time.Second,
					MaxRetryDuration: 6 * time.Second,
				},
			})

			request := httptest.NewRequest(http.MethodPost, "/v1beta/models/gemini-2.5-flash:generateContent", strings.NewReader(`{}`))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != http.StatusTooManyRequests {
				t.Fatalf("status = %d, want 429", recorder.Code)
			}
			if recorder.Body.String() != errBody {
				t.Errorf("body = %q, want %q", recorder.Body.String(), errBody)
			}
			// Attempt 1 (t=0s) waits 4s (<= 6s budget) -> Attempt 2 (t=4s) needs 4s (> 2s remaining) -> stops.
			if attempts != 2 {
				t.Fatalf("attempts = %d, want 2 (stopped by 6s retry budget)", attempts)
			}
			if stats := handler.Stats(); stats.Retries != 1 || stats.RetriesExhausted != 1 {
				t.Errorf("stats = %+v, want Retries=1 RetriesExhausted=1", stats)
			}
		})
	})
}

func TestHTTPHandler_CrossSandboxPacingPreventsStampede(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var logMu sync.Mutex
		var logLines []string
		logger := funcr.New(func(prefix, args string) {
			logMu.Lock()
			logLines = append(logLines, prefix+" "+args)
			logMu.Unlock()
		}, funcr.Options{})

		startTime := time.Now()
		var mu sync.Mutex
		geminiTimes := make([]time.Duration, 0, 5)
		var openaiTime time.Duration
		var geminiFirstSeen bool

		transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
			elapsed := time.Since(startTime)
			if request.URL.Host == "api.openai.com" {
				mu.Lock()
				openaiTime = elapsed
				mu.Unlock()
				return newJSONResponse(http.StatusOK, `{"choices":[{"message":{"content":"openai-ok"}}]}`, nil), nil
			}
			mu.Lock()
			geminiTimes = append(geminiTimes, elapsed)
			isFirst := !geminiFirstSeen
			geminiFirstSeen = true
			mu.Unlock()
			if isFirst {
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"quota exceeded"}}`, map[string]string{
					"Retry-After": "4",
				}), nil
			}
			return newJSONResponse(http.StatusOK, `{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}`, nil), nil
		})

		handler := NewHTTPHandler(HTTPOptions{
			Mode:      ModeOff,
			Transport: transport,
			Logger:    logger,
			Retry: RetryOptions{
				MaxRetries:     3,
				InitialBackoff: 1 * time.Second,
				MaxBackoff:     10 * time.Second,
				PacingInterval: 200 * time.Millisecond,
			},
		})

		sendToHost := func(host string, runName string) int {
			req := httptest.NewRequest(http.MethodPost, "/v1/generate", strings.NewReader(`{"prompt":"hi"}`))
			req.Host = host
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set(HeaderRunName, runName)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, req)
			return recorder.Code
		}

		var waitGroup sync.WaitGroup
		codes := make([]int, 5)

		// Sandbox 1 triggers 429 with Retry-After: 4s at t=0.
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			codes[0] = sendToHost("generativelanguage.googleapis.com", "run-1")
		}()

		// Let Sandbox 1 hit upstream and record the shared host cooldown.
		time.Sleep(100 * time.Millisecond)

		// Sandboxes 2, 3, and 4 arrive during cooldown, plus an unrelated OpenAI request.
		for i, runName := range []string{"run-2", "run-3", "run-4"} {
			index := i + 1
			waitGroup.Add(1)
			go func() {
				defer waitGroup.Done()
				codes[index] = sendToHost("generativelanguage.googleapis.com", runName)
			}()
		}
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			codes[4] = sendToHost("api.openai.com", "run-openai")
		}()

		waitGroup.Wait()

		for i, code := range codes {
			if code != http.StatusOK {
				t.Fatalf("request %d status = %d, want 200", i, code)
			}
		}
		// Unrelated host must not be blocked by Gemini's 4s cooldown.
		if openaiTime != 100*time.Millisecond {
			t.Errorf("api.openai.com request fired at %v, want 100ms (unblocked by Gemini cooldown)", openaiTime)
		}

		mu.Lock()
		recorded := slices.Clone(geminiTimes)
		mu.Unlock()
		slices.Sort(recorded)
		if len(recorded) != 5 {
			t.Fatalf("gemini upstream calls = %d (%v), want 5 (1 initial 429 + 4 recovered)", len(recorded), recorded)
		}
		// Calls 1..4 must wait until at least t=4s and be staggered by >= 200ms (no stampede).
		for i := 1; i < len(recorded); i++ {
			if recorded[i] < 4*time.Second {
				t.Errorf("gemini call %d fired during cooldown at %v, want >= 4s", i, recorded[i])
			}
			if i > 1 {
				gap := recorded[i] - recorded[i-1]
				if gap < 200*time.Millisecond {
					t.Errorf("gap between gemini calls %d and %d = %v, want >= 200ms anti-stampede spacing (all=%v)", i-1, i, gap, recorded)
				}
			}
		}

		stats := handler.Stats()
		if stats.Retries != 1 {
			t.Errorf("stats.Retries = %d, want 1", stats.Retries)
		}
		if stats.PacingWaits < 3 {
			t.Errorf("stats.PacingWaits = %d, want >= 3", stats.PacingWaits)
		}

		logMu.Lock()
		allLogs := strings.Join(logLines, "\n")
		logMu.Unlock()
		if !strings.Contains(allLogs, `"msg"="modelcache: pacing upstream request"`) {
			t.Errorf("expected pacing log in:\n%s", allLogs)
		}

		// After multiple consecutive 200 OK responses, pacing decays back to 0 so
		// subsequent requests execute immediately with zero pacing delay.
		for range 6 {
			if code := sendToHost("generativelanguage.googleapis.com", "run-recover"); code != http.StatusOK {
				t.Fatalf("recovery call status = %d, want 200", code)
			}
		}
		beforeHealthy := time.Now()
		waitsBefore := handler.Stats().PacingWaits
		if code := sendToHost("generativelanguage.googleapis.com", "run-healthy"); code != http.StatusOK {
			t.Fatalf("healthy call status = %d, want 200", code)
		}
		if elapsed := time.Since(beforeHealthy); elapsed != 0 {
			t.Errorf("post-recovery request waited %v, want 0", elapsed)
		}
		if waitsAfter := handler.Stats().PacingWaits; waitsAfter != waitsBefore {
			t.Errorf("post-recovery PacingWaits increased from %d to %d", waitsBefore, waitsAfter)
		}
	})
}

func TestHTTPHandler_PacingPreservesStaggerWhenRetryAfterExceedsMaxBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		startTime := time.Now()
		var mu sync.Mutex
		attemptTimes := make([]time.Duration, 0, 5)
		var firstSeen bool

		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			elapsed := time.Since(startTime)
			mu.Lock()
			attemptTimes = append(attemptTimes, elapsed)
			isFirst := !firstSeen
			firstSeen = true
			mu.Unlock()
			if isFirst {
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"quota exceeded"}}`, map[string]string{
					"Retry-After": "60",
				}), nil
			}
			return newJSONResponse(http.StatusOK, `{"candidates":[{"content":{"parts":[{"text":"ok"}]}}]}`, nil), nil
		})

		upstreamURL, _ := url.Parse("https://generativelanguage.googleapis.com")
		handler := NewHTTPHandler(HTTPOptions{
			Mode:        ModeOff,
			UpstreamURL: upstreamURL,
			Transport:   transport,
			Retry: RetryOptions{
				MaxRetries:       3,
				InitialBackoff:   1 * time.Second,
				MaxBackoff:       10 * time.Second,
				MaxRetryDuration: 60 * time.Second,
				PacingInterval:   200 * time.Millisecond,
			},
		})

		sendRequest := func(runName string) int {
			request := httptest.NewRequest(http.MethodPost, "/v1/generate", strings.NewReader(`{"prompt":"hi"}`))
			request.Header.Set("Content-Type", "application/json")
			request.Header.Set(HeaderRunName, runName)
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)
			return recorder.Code
		}

		var waitGroup sync.WaitGroup
		codes := make([]int, 4)

		// Sandbox 1 triggers 429 with Retry-After: 60s (> MaxBackoff=10s) at t=0.
		waitGroup.Add(1)
		go func() {
			defer waitGroup.Done()
			codes[0] = sendRequest("run-1")
		}()

		// Wait briefly so Sandbox 1 hits upstream and records the 10s capped cooldown,
		// then send 3 concurrent sandboxes right at the start of the cooldown window.
		time.Sleep(10 * time.Millisecond)
		for i, runName := range []string{"run-2", "run-3", "run-4"} {
			index := i + 1
			waitGroup.Add(1)
			go func() {
				defer waitGroup.Done()
				codes[index] = sendRequest(runName)
			}()
		}

		waitGroup.Wait()

		for i, code := range codes {
			if code != http.StatusOK {
				t.Fatalf("request %d status = %d, want 200", i, code)
			}
		}

		mu.Lock()
		recorded := slices.Clone(attemptTimes)
		mu.Unlock()
		slices.Sort(recorded)
		if len(recorded) != 5 {
			t.Fatalf("upstream calls = %d (%v), want 5 (1 initial 429 + 4 recovered)", len(recorded), recorded)
		}
		for i := 1; i < len(recorded); i++ {
			if recorded[i] < 10*time.Second {
				t.Errorf("call %d fired during capped cooldown at %v, want >= 10s", i, recorded[i])
			}
			if i > 1 {
				gap := recorded[i] - recorded[i-1]
				if gap < 200*time.Millisecond {
					t.Errorf("gap between calls %d and %d = %v, want >= 200ms after capped cooldown (all=%v)", i-1, i, gap, recorded)
				}
			}
		}
	})
}

func TestHTTPHandler_RetryAcrossModesStreamingAndOversizedBody(t *testing.T) {
	t.Run("ModeOff, ModeRecord, ModeReplay miss, and streaming POST all retry bounded 429", func(t *testing.T) {
		modes := []struct {
			name        string
			mode        Mode
			path        string
			body        string
			contentType string
			respBody    string
			wantCached  int
		}{
			{
				name:        "ModeOff",
				mode:        ModeOff,
				path:        "/v1/chat/completions",
				body:        `{"model":"gpt-4o","messages":[{"role":"user","content":"off"}]}`,
				contentType: "application/json",
				respBody:    `{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}]}`,
				wantCached:  0,
			},
			{
				name:        "ModeRecord caches retried 200",
				mode:        ModeRecord,
				path:        "/v1/chat/completions",
				body:        `{"model":"gpt-4o","messages":[{"role":"user","content":"record"}]}`,
				contentType: "application/json",
				respBody:    `{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}]}`,
				wantCached:  1,
			},
			{
				name:        "ModeReplay miss retries without caching",
				mode:        ModeReplay,
				path:        "/v1/chat/completions",
				body:        `{"model":"gpt-4o","messages":[{"role":"user","content":"miss"}]}`,
				contentType: "application/json",
				respBody:    `{"choices":[{"finish_reason":"stop","message":{"content":"ok"}}]}`,
				wantCached:  0,
			},
			{
				name:        "Streaming POST retries before headers start streaming",
				mode:        ModeRecord,
				path:        "/v1beta/models/gemini-2.5-flash:streamGenerateContent?alt=sse",
				body:        `{"contents":[{"role":"user","parts":[{"text":"stream"}]}]}`,
				contentType: "text/event-stream",
				respBody:    "data: {\"chunk\":1}\n\n",
				wantCached:  0,
			},
		}

		for _, testCase := range modes {
			t.Run(testCase.name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					store := NewMemoryStore()
					var calls int
					transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
						calls++
						received, _ := io.ReadAll(request.Body)
						if string(received) != testCase.body {
							t.Errorf("attempt %d body = %q, want %q", calls, string(received), testCase.body)
						}
						if calls == 1 {
							return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"rate limit"}}`, map[string]string{
								"Retry-After": "1",
							}), nil
						}
						return &http.Response{
							StatusCode: http.StatusOK,
							Status:     http.StatusText(http.StatusOK),
							Header:     http.Header{"Content-Type": {testCase.contentType}},
							Body:       io.NopCloser(strings.NewReader(testCase.respBody)),
						}, nil
					})

					upstreamURL, _ := url.Parse("https://api.example.com")
					handler := NewHTTPHandler(HTTPOptions{
						Mode:        testCase.mode,
						Store:       store,
						UpstreamURL: upstreamURL,
						Transport:   transport,
						Retry: RetryOptions{
							MaxRetries:     2,
							InitialBackoff: 500 * time.Millisecond,
						},
					})

					request := httptest.NewRequest(http.MethodPost, testCase.path, strings.NewReader(testCase.body))
					request.Header.Set("Content-Type", "application/json")
					recorder := httptest.NewRecorder()
					handler.ServeHTTP(recorder, request)

					if recorder.Code != http.StatusOK || recorder.Body.String() != testCase.respBody {
						t.Fatalf("got (%d, %q), want (200, %q)", recorder.Code, recorder.Body.String(), testCase.respBody)
					}
					if calls != 2 {
						t.Fatalf("upstream calls = %d, want 2", calls)
					}
					if store.Len() != testCase.wantCached {
						t.Errorf("store.Len() = %d, want %d", store.Len(), testCase.wantCached)
					}
				})
			})
		}
	})

	t.Run("oversized request body exceeding MaxBodyBytes does not retry but still records host cooldown", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls int
			transport := roundTripFunc(func(request *http.Request) (*http.Response, error) {
				calls++
				_, _ = io.ReadAll(request.Body)
				if calls == 1 {
					return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"too big"}}`, map[string]string{
						"Retry-After": "3",
					}), nil
				}
				return newJSONResponse(http.StatusOK, `{"ok":true}`, nil), nil
			})

			upstreamURL, _ := url.Parse("https://api.example.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:         ModeOff,
				UpstreamURL:  upstreamURL,
				Transport:    transport,
				MaxBodyBytes: 16,
				Retry: RetryOptions{
					MaxRetries:     3,
					InitialBackoff: 1 * time.Second,
				},
			})

			oversizedBody := strings.Repeat("a", 64)
			firstRequest := httptest.NewRequest(http.MethodPost, "/v1/generate", strings.NewReader(oversizedBody))
			firstRecorder := httptest.NewRecorder()
			handler.ServeHTTP(firstRecorder, firstRequest)

			if firstRecorder.Code != http.StatusTooManyRequests {
				t.Fatalf("first status = %d, want 429", firstRecorder.Code)
			}
			if calls != 1 {
				t.Fatalf("oversized request calls = %d, want 1 (cannot replay truncated body)", calls)
			}

			// A subsequent small request to the same host should wait for the 3s cooldown recorded above.
			beforeSecond := time.Now()
			secondRequest := httptest.NewRequest(http.MethodPost, "/v1/generate", strings.NewReader(`{}`))
			secondRecorder := httptest.NewRecorder()
			handler.ServeHTTP(secondRecorder, secondRequest)
			if secondRecorder.Code != http.StatusOK {
				t.Fatalf("second status = %d, want 200", secondRecorder.Code)
			}
			if waited := time.Since(beforeSecond); waited != 3*time.Second {
				t.Errorf("second request pacing wait = %v, want 3s", waited)
			}
		})
	})

	t.Run("never retries after 200 streaming headers have been written", func(t *testing.T) {
		var calls atomic.Int32
		transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
			calls.Add(1)
			reader, writer := io.Pipe()
			go func() {
				_, _ = writer.Write([]byte("data: first-chunk\n\n"))
				_ = writer.CloseWithError(errors.New("upstream stream reset"))
			}()
			return &http.Response{
				StatusCode: http.StatusOK,
				Status:     http.StatusText(http.StatusOK),
				Header:     http.Header{"Content-Type": {"text/event-stream"}},
				Body:       reader,
			}, nil
		})

		upstreamURL, _ := url.Parse("https://api.example.com")
		handler := NewHTTPHandler(HTTPOptions{
			Mode:        ModeRecord,
			Store:       NewMemoryStore(),
			UpstreamURL: upstreamURL,
			Transport:   transport,
		})

		request := httptest.NewRequest(http.MethodPost, "/v1/stream", strings.NewReader(`{"stream":true}`))
		recorder := httptest.NewRecorder()
		handler.ServeHTTP(recorder, request)

		if recorder.Code != http.StatusOK {
			t.Fatalf("status = %d, want 200", recorder.Code)
		}
		if !strings.Contains(recorder.Body.String(), "first-chunk") {
			t.Errorf("body = %q, want first-chunk", recorder.Body.String())
		}
		if calls.Load() != 1 {
			t.Errorf("calls = %d, want 1 (must not retry after headers/body started streaming)", calls.Load())
		}
	})
}

func TestHTTPHandler_ContextCancellationStopsRetryAndPacing(t *testing.T) {
	t.Run("cancel during retry backoff", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				calls.Add(1)
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"slow down"}}`, map[string]string{
					"Retry-After": "10",
				}), nil
			})

			upstreamURL, _ := url.Parse("https://api.example.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeOff,
				UpstreamURL: upstreamURL,
				Transport:   transport,
			})

			ctx, cancel := context.WithCancel(t.Context())
			go func() {
				time.Sleep(100 * time.Millisecond)
				cancel()
			}()

			start := time.Now()
			request := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/generate", strings.NewReader(`{}`))
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if elapsed := time.Since(start); elapsed != 100*time.Millisecond {
				t.Errorf("elapsed = %v, want 100ms (exited on cancel)", elapsed)
			}
			if calls.Load() != 1 {
				t.Errorf("upstream calls = %d, want 1", calls.Load())
			}
		})
	})

	t.Run("cancel during shared pacing wait", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			var calls atomic.Int32
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				calls.Add(1)
				return newJSONResponse(http.StatusTooManyRequests, `{"error":{"message":"slow down"}}`, map[string]string{
					"Retry-After": "10",
				}), nil
			})

			upstreamURL, _ := url.Parse("https://api.example.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeOff,
				UpstreamURL: upstreamURL,
				Transport:   transport,
				Retry: RetryOptions{
					MaxRetries: -1, // disable retries on first request so only cooldown is recorded
				},
			})

			// Trigger a 10s shared host cooldown.
			seedRequest := httptest.NewRequest(http.MethodPost, "/v1/generate", strings.NewReader(`{}`))
			handler.ServeHTTP(httptest.NewRecorder(), seedRequest)
			if calls.Load() != 1 {
				t.Fatalf("seed calls = %d, want 1", calls.Load())
			}

			// Second request gets canceled after 150ms while waiting at the pacing gate.
			ctx, cancel := context.WithTimeout(t.Context(), 150*time.Millisecond)
			defer cancel()
			start := time.Now()
			waiterRequest := httptest.NewRequestWithContext(ctx, http.MethodPost, "/v1/generate", strings.NewReader(`{}`))
			waiterRecorder := httptest.NewRecorder()
			handler.ServeHTTP(waiterRecorder, waiterRequest)

			if elapsed := time.Since(start); elapsed != 150*time.Millisecond {
				t.Errorf("elapsed = %v, want 150ms", elapsed)
			}
			if waiterRecorder.Code != http.StatusGatewayTimeout {
				t.Errorf("status = %d, want 504 on deadline exceeded", waiterRecorder.Code)
			}
			if calls.Load() != 1 {
				t.Errorf("upstream calls = %d, want 1 (canceled waiter must not hit upstream)", calls.Load())
			}
		})
	})
}

func TestHTTPHandler_NonRetryable4xxPassthrough(t *testing.T) {
	for _, statusCode := range []int{
		http.StatusBadRequest,
		http.StatusUnauthorized,
		http.StatusForbidden,
		http.StatusNotFound,
	} {
		t.Run(http.StatusText(statusCode), func(t *testing.T) {
			var calls atomic.Int32
			wantBody := `{"error":{"message":"client error"}}`
			transport := roundTripFunc(func(*http.Request) (*http.Response, error) {
				calls.Add(1)
				return newJSONResponse(statusCode, wantBody, map[string]string{
					"Retry-After": "5",
				}), nil
			})

			upstreamURL, _ := url.Parse("https://api.example.com")
			handler := NewHTTPHandler(HTTPOptions{
				Mode:        ModeRecord,
				Store:       NewMemoryStore(),
				UpstreamURL: upstreamURL,
				Transport:   transport,
			})

			request := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(`{"model":"gpt-4o"}`))
			request.Header.Set("Content-Type", "application/json")
			recorder := httptest.NewRecorder()
			handler.ServeHTTP(recorder, request)

			if recorder.Code != statusCode {
				t.Fatalf("status = %d, want %d", recorder.Code, statusCode)
			}
			if recorder.Body.String() != wantBody {
				t.Errorf("body = %q, want %q", recorder.Body.String(), wantBody)
			}
			if calls.Load() != 1 {
				t.Errorf("calls = %d, want 1 (4xx must not be retried)", calls.Load())
			}
			if stats := handler.Stats(); stats.Retries != 0 || stats.PacingWaits != 0 || stats.RetriesExhausted != 0 {
				t.Errorf("stats = %+v, want zero retry/pacing counters", stats)
			}
		})
	}
}
