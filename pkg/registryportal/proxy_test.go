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

package registryportal

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes/fake"
)

func TestValidateLoopbackListenAddress(t *testing.T) {
	validAddresses := []string{
		"127.0.0.1:25000",
		"127.0.0.1:5000",
		"127.1.2.3:8080",
		"[::1]:25000",
	}
	for _, address := range validAddresses {
		if err := ValidateLoopbackListenAddress(address); err != nil {
			t.Errorf("ValidateLoopbackListenAddress(%q) returned unexpected error: %v", address, err)
		}
	}

	invalidAddresses := []string{
		"",
		":25000",
		"0.0.0.0:25000",
		"[::]:25000",
		"10.0.0.5:25000",
		"localhost:25000",
		"127.0.0.1",
		"127.0.0.1:0",
		"127.0.0.1:70000",
	}
	for _, address := range invalidAddresses {
		if err := ValidateLoopbackListenAddress(address); err == nil {
			t.Errorf("ValidateLoopbackListenAddress(%q) = nil, want error", address)
		}
	}
}

func TestIsManagedRegistryServiceAndKubernetesResolver(t *testing.T) {
	const namespace = DefaultNamespace
	const repoKey = "gke-labs_eval-runner"
	validService := RenderService(repoKey, namespace)
	validService.Spec.ClusterIP = "10.96.10.20"

	if !IsManagedRegistryService(validService, namespace) {
		t.Fatalf("expected RenderService with ClusterIP to be recognized as managed")
	}

	// Mutated/unmanaged variants that must all be rejected to prevent SSRF.
	unmanagedVariants := []struct {
		name   string
		mutate func(service *corev1.Service)
	}{
		{
			name:   "wrong namespace",
			mutate: func(service *corev1.Service) { service.Namespace = "kube-system" },
		},
		{
			name:   "missing component label",
			mutate: func(service *corev1.Service) { delete(service.Labels, ComponentLabelKey) },
		},
		{
			name:   "wrong managed-by label",
			mutate: func(service *corev1.Service) { service.Labels[ManagedByLabelKey] = "attacker" },
		},
		{
			name:   "mismatched app label",
			mutate: func(service *corev1.Service) { service.Labels["app"] = "other-service" },
		},
		{
			name:   "repo-key annotation does not match service name",
			mutate: func(service *corev1.Service) { service.Annotations[RepoKeyAnnotation] = "other_repo" },
		},
		{
			name: "ExternalName service",
			mutate: func(service *corev1.Service) {
				service.Spec.Type = corev1.ServiceTypeExternalName
				service.Spec.ExternalName = "metadata.google.internal"
			},
		},
		{
			name:   "headless service",
			mutate: func(service *corev1.Service) { service.Spec.ClusterIP = corev1.ClusterIPNone },
		},
		{
			name:   "loopback clusterIP",
			mutate: func(service *corev1.Service) { service.Spec.ClusterIP = "127.0.0.1" },
		},
		{
			name: "wrong port",
			mutate: func(service *corev1.Service) {
				service.Spec.Ports = []corev1.ServicePort{
					{Name: "http", Port: 8080, TargetPort: intstr.FromInt32(8080), Protocol: corev1.ProtocolTCP},
				}
			},
		},
	}

	for _, variant := range unmanagedVariants {
		t.Run(variant.name, func(t *testing.T) {
			candidate := validService.DeepCopy()
			variant.mutate(candidate)
			if IsManagedRegistryService(candidate, namespace) {
				t.Errorf("IsManagedRegistryService accepted invalid variant %q", variant.name)
			}
		})
	}

	// Verify KubernetesServiceResolver against a fake clientset with informer cache + fallback Get.
	unmanagedClusterService := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      "eval-runner-model-cache",
			Namespace: "eval-runner",
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "10.96.10.21",
			Ports:     []corev1.ServicePort{{Port: 8090, Protocol: corev1.ProtocolTCP}},
		},
	}
	spoofedNameService := &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ServiceName("spoofed_repo"),
			Namespace: namespace,
		},
		Spec: corev1.ServiceSpec{
			ClusterIP: "10.96.10.22",
			Ports:     []corev1.ServicePort{{Port: Port, Protocol: corev1.ProtocolTCP}},
		},
	}

	fakeClientset := fake.NewSimpleClientset(validService, unmanagedClusterService, spoofedNameService)
	resolver := NewKubernetesServiceResolver(fakeClientset, namespace)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := resolver.Start(ctx); err != nil {
		t.Fatalf("resolver.Start: %v", err)
	}

	resolvedURL, err := resolver.ResolveRegistryBackend(ctx, namespace, validService.Name)
	if err != nil {
		t.Fatalf("ResolveRegistryBackend(valid): %v", err)
	}
	wantURL := BackendURL(repoKey, namespace)
	if resolvedURL.String() != wantURL {
		t.Errorf("ResolveRegistryBackend(valid) = %q, want %q", resolvedURL.String(), wantURL)
	}

	// Cross-namespace SSRF attempt must be forbidden.
	if _, err := resolver.ResolveRegistryBackend(ctx, "eval-runner", validService.Name); !errors.Is(err, ErrForbiddenTarget) {
		t.Errorf("cross-namespace lookup error = %v, want ErrForbiddenTarget", err)
	}

	// Service with valid naming pattern but missing controller-managed labels must be forbidden.
	if _, err := resolver.ResolveRegistryBackend(ctx, namespace, spoofedNameService.Name); !errors.Is(err, ErrForbiddenTarget) {
		t.Errorf("spoofed unmanaged service error = %v, want ErrForbiddenTarget", err)
	}

	// Valid service name that does not exist returns ErrTargetNotFound.
	if _, err := resolver.ResolveRegistryBackend(ctx, namespace, ServiceName("nonexistent_repo")); !errors.Is(err, ErrTargetNotFound) {
		t.Errorf("nonexistent service error = %v, want ErrTargetNotFound", err)
	}

	// Newly created service before informer watch catches up still succeeds via fallback Get.
	lateRepoKey := "example_late-repo"
	lateService := RenderService(lateRepoKey, namespace)
	lateService.Spec.ClusterIP = "10.96.10.99"
	if _, err := fakeClientset.CoreV1().Services(namespace).Create(ctx, lateService, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create lateService: %v", err)
	}
	lateURL, err := resolver.ResolveRegistryBackend(ctx, namespace, lateService.Name)
	if err != nil {
		t.Fatalf("ResolveRegistryBackend(lateService): %v", err)
	}
	if lateURL.String() != BackendURL(lateRepoKey, namespace) {
		t.Errorf("lateURL = %q, want %q", lateURL.String(), BackendURL(lateRepoKey, namespace))
	}
}

type staticTargetResolver struct {
	targets map[string]*url.URL
	calls   atomic.Int32
}

func (resolver *staticTargetResolver) ResolveRegistryBackend(_ context.Context, namespace string, serviceName string) (*url.URL, error) {
	resolver.calls.Add(1)
	if namespace != DefaultNamespace || !IsValidServiceName(serviceName) {
		return nil, ErrForbiddenTarget
	}
	target, exists := resolver.targets[namespace+"/"+serviceName]
	if !exists {
		return nil, ErrTargetNotFound
	}
	return target, nil
}

func TestPullProxyHandler_ReadOnlyAndRoutingSecurity(t *testing.T) {
	const namespace = DefaultNamespace
	const repoKey = "example_repo"
	serviceName := ServiceName(repoKey)
	const validDigest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef"

	var upstreamHits atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		upstreamHits.Add(1)
		if request.Method != http.MethodGet && request.Method != http.MethodHead {
			t.Errorf("upstream received non-read-only method %s", request.Method)
		}
		if request.Header.Get("Authorization") != "" || request.Header.Get("Cookie") != "" {
			t.Errorf("upstream received sensitive header Authorization=%q Cookie=%q", request.Header.Get("Authorization"), request.Header.Get("Cookie"))
		}

		switch request.URL.Path {
		case "/v2/eval-images/example_repo/app/manifests/commit-abc1234":
			writer.Header().Set("Content-Type", "application/vnd.oci.image.manifest.v1+json")
			writer.Header().Set("Docker-Content-Digest", validDigest)
			writer.Header().Set("X-Observed-Accept", request.Header.Get("Accept"))
			writer.WriteHeader(http.StatusOK)
			if request.Method == http.MethodGet {
				_, _ = writer.Write([]byte(`{"schemaVersion":2}`))
			}
		case "/v2/eval-images/example_repo/app/blobs/" + validDigest:
			writer.Header().Set("Content-Type", "application/octet-stream")
			writer.Header().Set("X-Observed-Range", request.Header.Get("Range"))
			writer.WriteHeader(http.StatusOK)
			if request.Method == http.MethodGet {
				_, _ = writer.Write([]byte("layer-bytes"))
			}
		case "/v2/eval-images/example_repo/app/tags/list":
			writer.Header().Set("Link", `</v2/eval-images/example_repo/app/tags/list?last=v1&n=1>; rel="next"`)
			writer.Header().Set("X-Observed-Query", request.URL.RawQuery)
			writer.WriteHeader(http.StatusOK)
			if request.Method == http.MethodGet {
				_, _ = writer.Write([]byte(`{"name":"eval-images/example_repo/app","tags":["v1"]}`))
			}
		case "/v2/eval-images/example_repo/redirect-relative/blobs/" + validDigest:
			writer.Header().Set("Location", "/v2/eval-images/example_repo/redirect-relative/blobs/"+validDigest)
			writer.WriteHeader(http.StatusTemporaryRedirect)
		case "/v2/eval-images/example_repo/redirect-external/blobs/" + validDigest:
			writer.Header().Set("Location", "http://169.254.169.254/latest/meta-data/")
			writer.WriteHeader(http.StatusTemporaryRedirect)
		default:
			http.NotFound(writer, request)
		}
	}))
	defer upstream.Close()

	upstreamURL, err := url.Parse(upstream.URL)
	if err != nil {
		t.Fatalf("parse upstream URL: %v", err)
	}

	resolver := &staticTargetResolver{
		targets: map[string]*url.URL{
			namespace + "/" + serviceName: upstreamURL,
		},
	}

	ready := true
	handler := NewPullProxyHandler(PullProxyOptions{
		Resolver:       resolver,
		ReadinessCheck: func() bool { return ready },
		Logger:         logr.Discard(),
	})
	proxyServer := httptest.NewServer(handler)
	defer proxyServer.Close()

	client := &http.Client{
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}

	// 1. Strictly read-only: reject all mutating/non-GET/HEAD methods with 405 before touching upstream.
	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodPatch, http.MethodDelete, http.MethodOptions} {
		request, err := http.NewRequestWithContext(t.Context(), method, proxyServer.URL+"/v2/"+namespace+"/"+serviceName+"/eval-images/example_repo/app/blobs/uploads/", strings.NewReader("payload"))
		if err != nil {
			t.Fatalf("new request %s: %v", method, err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("do %s: %v", method, err)
		}
		_ = response.Body.Close()
		if response.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, response.StatusCode)
		}
		if gotAllow := response.Header.Get("Allow"); gotAllow != "GET, HEAD" {
			t.Errorf("%s Allow header = %q, want %q", method, gotAllow, "GET, HEAD")
		}
	}
	if upstreamHits.Load() != 0 || resolver.calls.Load() != 0 {
		t.Fatalf("rejected methods reached resolver (%d) or upstream (%d)", resolver.calls.Load(), upstreamHits.Load())
	}

	// 2. Local /v2/, /healthz, /readyz endpoints.
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		request, err := http.NewRequestWithContext(t.Context(), method, proxyServer.URL+"/v2/", nil)
		if err != nil {
			t.Fatalf("new /v2/ request: %v", err)
		}
		response, err := client.Do(request)
		if err != nil {
			t.Fatalf("do %s /v2/: %v", method, err)
		}
		body, _ := io.ReadAll(response.Body)
		_ = response.Body.Close()
		if response.StatusCode != http.StatusOK {
			t.Errorf("%s /v2/ status = %d, want 200", method, response.StatusCode)
		}
		if got := response.Header.Get("Docker-Distribution-Api-Version"); got != "registry/2.0" {
			t.Errorf("%s /v2/ API version = %q, want registry/2.0", method, got)
		}
		if method == http.MethodGet && string(body) != "{}" {
			t.Errorf("GET /v2/ body = %q, want {}", string(body))
		}
	}

	ready = false
	response, err := client.Get(proxyServer.URL + "/readyz")
	if err != nil {
		t.Fatalf("GET /readyz: %v", err)
	}
	_ = response.Body.Close()
	if response.StatusCode != http.StatusServiceUnavailable {
		t.Errorf("GET /readyz when unready = %d, want 503", response.StatusCode)
	}
	ready = true

	// 3. Valid manifest GET & HEAD with Accept preserved and sensitive headers stripped.
	manifestRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, proxyServer.URL+"/v2/"+namespace+"/"+serviceName+"/eval-images/example_repo/app/manifests/commit-abc1234", nil)
	if err != nil {
		t.Fatalf("new manifest request: %v", err)
	}
	manifestRequest.Header.Set("Accept", "application/vnd.oci.image.manifest.v1+json")
	manifestRequest.Header.Set("Authorization", "Bearer secret-should-be-stripped")
	manifestRequest.Header.Set("Cookie", "session=secret")
	manifestResponse, err := client.Do(manifestRequest)
	if err != nil {
		t.Fatalf("do manifest GET: %v", err)
	}
	manifestBody, _ := io.ReadAll(manifestResponse.Body)
	_ = manifestResponse.Body.Close()
	if manifestResponse.StatusCode != http.StatusOK {
		t.Fatalf("manifest GET status = %d, want 200", manifestResponse.StatusCode)
	}
	if string(manifestBody) != `{"schemaVersion":2}` {
		t.Errorf("manifest body = %q, want %q", string(manifestBody), `{"schemaVersion":2}`)
	}
	if manifestResponse.Header.Get("X-Observed-Accept") != "application/vnd.oci.image.manifest.v1+json" {
		t.Errorf("Accept header was not forwarded: %q", manifestResponse.Header.Get("X-Observed-Accept"))
	}

	// 4. Valid blob GET with Range preserved.
	blobRequest, err := http.NewRequestWithContext(t.Context(), http.MethodGet, proxyServer.URL+"/v2/"+namespace+"/"+serviceName+"/eval-images/example_repo/app/blobs/"+validDigest, nil)
	if err != nil {
		t.Fatalf("new blob request: %v", err)
	}
	blobRequest.Header.Set("Range", "bytes=0-10")
	blobResponse, err := client.Do(blobRequest)
	if err != nil {
		t.Fatalf("do blob GET: %v", err)
	}
	blobBody, _ := io.ReadAll(blobResponse.Body)
	_ = blobResponse.Body.Close()
	if blobResponse.StatusCode != http.StatusOK || string(blobBody) != "layer-bytes" {
		t.Fatalf("blob GET = (%d, %q), want (200, layer-bytes)", blobResponse.StatusCode, string(blobBody))
	}
	if blobResponse.Header.Get("X-Observed-Range") != "bytes=0-10" {
		t.Errorf("Range header was not forwarded: %q", blobResponse.Header.Get("X-Observed-Range"))
	}

	// 5. Valid tags/list rewrites Link header and filters query parameters.
	tagsResponse, err := client.Get(proxyServer.URL + "/v2/" + namespace + "/" + serviceName + "/eval-images/example_repo/app/tags/list?n=1&last=v0&unexpected=drop")
	if err != nil {
		t.Fatalf("GET tags/list: %v", err)
	}
	_ = tagsResponse.Body.Close()
	if tagsResponse.StatusCode != http.StatusOK {
		t.Fatalf("tags/list status = %d, want 200", tagsResponse.StatusCode)
	}
	wantLink := `</v2/` + namespace + `/` + serviceName + `/eval-images/example_repo/app/tags/list?last=v1&n=1>; rel="next"`
	if gotLink := tagsResponse.Header.Get("Link"); gotLink != wantLink {
		t.Errorf("Link header = %q, want %q", gotLink, wantLink)
	}
	if gotQuery := tagsResponse.Header.Get("X-Observed-Query"); gotQuery != "last=v0&n=1" {
		t.Errorf("upstream query = %q, want %q", gotQuery, "last=v0&n=1")
	}

	// 6. Upstream Location rewrite vs external redirect stripping.
	relRedirectResp, err := client.Get(proxyServer.URL + "/v2/" + namespace + "/" + serviceName + "/eval-images/example_repo/redirect-relative/blobs/" + validDigest)
	if err != nil {
		t.Fatalf("GET relative redirect: %v", err)
	}
	_ = relRedirectResp.Body.Close()
	wantLocation := "/v2/" + namespace + "/" + serviceName + "/eval-images/example_repo/redirect-relative/blobs/" + validDigest
	if got := relRedirectResp.Header.Get("Location"); got != wantLocation {
		t.Errorf("relative Location = %q, want %q", got, wantLocation)
	}

	extRedirectResp, err := client.Get(proxyServer.URL + "/v2/" + namespace + "/" + serviceName + "/eval-images/example_repo/redirect-external/blobs/" + validDigest)
	if err != nil {
		t.Fatalf("GET external redirect: %v", err)
	}
	_ = extRedirectResp.Body.Close()
	if got := extRedirectResp.Header.Get("Location"); got != "" {
		t.Errorf("external Location was not stripped: %q", got)
	}

	// 7. Reject path traversal, upload endpoints, catalog, and unauthorized targets.
	hitsBeforeBlocked := upstreamHits.Load()
	blockedCases := []struct {
		name       string
		rawPath    string
		wantStatus int
	}{
		{name: "catalog blocked", rawPath: "/v2/_catalog", wantStatus: http.StatusNotFound},
		{name: "blob uploads GET blocked", rawPath: "/v2/" + namespace + "/" + serviceName + "/app/blobs/uploads", wantStatus: http.StatusNotFound},
		{name: "blob upload uuid GET blocked", rawPath: "/v2/" + namespace + "/" + serviceName + "/app/blobs/uploads/1234", wantStatus: http.StatusNotFound},
		{name: "non-registry service rejected", rawPath: "/v2/" + namespace + "/kubernetes/app/manifests/latest", wantStatus: http.StatusNotFound},
		{name: "cross-namespace SSRF forbidden", rawPath: "/v2/kube-system/" + serviceName + "/app/manifests/latest", wantStatus: http.StatusForbidden},
		{name: "nonexistent registry returns 404", rawPath: "/v2/" + namespace + "/" + ServiceName("missing_repo") + "/app/manifests/latest", wantStatus: http.StatusNotFound},
		{name: "dot-dot traversal", rawPath: "/v2/" + namespace + "/" + serviceName + "/../other/manifests/latest", wantStatus: http.StatusNotFound},
		{name: "encoded slash traversal", rawPath: "/v2/" + namespace + "/" + serviceName + "/app%2f..%2fsecret/manifests/latest", wantStatus: http.StatusNotFound},
		{name: "encoded dot traversal", rawPath: "/v2/" + namespace + "/" + serviceName + "/%2e%2e/manifests/latest", wantStatus: http.StatusNotFound},
	}

	for _, testCase := range blockedCases {
		t.Run(testCase.name, func(t *testing.T) {
			request, err := http.NewRequestWithContext(t.Context(), http.MethodGet, proxyServer.URL+testCase.rawPath, nil)
			if err != nil {
				t.Fatalf("new request: %v", err)
			}
			response, err := client.Do(request)
			if err != nil {
				t.Fatalf("do request: %v", err)
			}
			_ = response.Body.Close()
			if response.StatusCode != testCase.wantStatus {
				t.Errorf("GET %s status = %d, want %d", testCase.rawPath, response.StatusCode, testCase.wantStatus)
			}
		})
	}
	if upstreamHits.Load() != hitsBeforeBlocked {
		t.Errorf("blocked requests hit upstream %d times, want 0", upstreamHits.Load()-hitsBeforeBlocked)
	}
}
