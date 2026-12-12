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
	"fmt"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/client-go/informers"
	"k8s.io/client-go/kubernetes"
	corev1listers "k8s.io/client-go/listers/core/v1"
	"k8s.io/client-go/tools/cache"
)

const (
	// serviceLookupFallbackTimeout bounds direct API server fallback Get requests on cache miss.
	serviceLookupFallbackTimeout = 5 * time.Second

	// serviceInformerResyncPeriod is the resync interval for the registry Service informer.
	serviceInformerResyncPeriod = 5 * time.Minute
)

var (
	// ErrForbiddenTarget indicates that the requested namespace or service is not a
	// controller-managed per-repository registry Service.
	ErrForbiddenTarget = errors.New("target is not a managed registry service")

	// ErrTargetNotFound indicates that the requested registry Service does not exist.
	ErrTargetNotFound = errors.New("managed registry service not found")

	ociRepositorySegmentPattern = regexp.MustCompile(`^[a-z0-9]+(?:(?:\.|_|__|-+)[a-z0-9]+)*$`)
	ociTagPattern               = regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9._-]{0,127}$`)
	ociDigestPattern            = regexp.MustCompile(`^[a-z0-9]+(?:[.+_-][a-z0-9]+)*:[a-zA-Z0-9=_-]+$`)
)

// ValidateLoopbackListenAddress enforces that listenAddress binds strictly to a loopback IP
// address (for example, 127.0.0.1:25000) with a valid non-zero TCP port.
func ValidateLoopbackListenAddress(listenAddress string) error {
	trimmed := strings.TrimSpace(listenAddress)
	host, portText, err := net.SplitHostPort(trimmed)
	if err != nil {
		return fmt.Errorf("invalid listen address %q: %w", listenAddress, err)
	}
	port, err := strconv.Atoi(portText)
	if err != nil || port < 1 || port > 65535 {
		return fmt.Errorf("invalid listen port in %q: must be between 1 and 65535", listenAddress)
	}
	ip := net.ParseIP(host)
	if ip == nil || !ip.IsLoopback() {
		return fmt.Errorf("listen address %q must bind strictly to a loopback IP (for example, %s)", listenAddress, DefaultPullProxyListenAddress)
	}
	return nil
}

// IsManagedRegistryService verifies that service is a controller-managed per-repository OCI
// registry ClusterIP Service in expectedNamespace exposing TCP port 5000.
func IsManagedRegistryService(service *corev1.Service, expectedNamespace string) bool {
	if service == nil {
		return false
	}
	effectiveNamespace := EffectiveNamespace(expectedNamespace)
	if service.Namespace != effectiveNamespace {
		return false
	}
	if !IsValidServiceName(service.Name) {
		return false
	}
	if service.Labels[ComponentLabelKey] != ComponentLabelValue {
		return false
	}
	if service.Labels[ManagedByLabelKey] != ManagedByLabelValue {
		return false
	}
	if service.Labels["app"] != service.Name {
		return false
	}
	repoKey := strings.TrimSpace(service.Annotations[RepoKeyAnnotation])
	if repoKey == "" || ServiceName(repoKey) != service.Name {
		return false
	}
	if service.Spec.Type != "" && service.Spec.Type != corev1.ServiceTypeClusterIP {
		return false
	}
	clusterIP := strings.TrimSpace(service.Spec.ClusterIP)
	if clusterIP == "" || clusterIP == corev1.ClusterIPNone {
		return false
	}
	parsedIP := net.ParseIP(clusterIP)
	if parsedIP == nil || parsedIP.IsLoopback() || parsedIP.IsUnspecified() {
		return false
	}
	for _, servicePort := range service.Spec.Ports {
		protocol := servicePort.Protocol
		if protocol == "" {
			protocol = corev1.ProtocolTCP
		}
		if servicePort.Port == Port && protocol == corev1.ProtocolTCP {
			return true
		}
	}
	return false
}

// TargetResolver validates a requested (namespace, serviceName) pair against controller-managed
// per-repository registry Services and returns the upstream HTTP base URL.
type TargetResolver interface {
	ResolveRegistryBackend(ctx context.Context, namespace string, serviceName string) (*url.URL, error)
}

// KubernetesServiceResolver resolves and validates controller-managed per-repository registry
// Services in a single configured namespace using a label-filtered Service informer with a
// bounded API fallback on cache miss.
type KubernetesServiceResolver struct {
	namespace       string
	client          kubernetes.Interface
	informerFactory informers.SharedInformerFactory
	serviceInformer cache.SharedIndexInformer
	serviceLister   corev1listers.ServiceLister
}

// NewKubernetesServiceResolver constructs a single-namespace Service resolver scoped strictly
// to controller-managed registry-service-portal Services.
func NewKubernetesServiceResolver(client kubernetes.Interface, namespace string) *KubernetesServiceResolver {
	effectiveNamespace := EffectiveNamespace(namespace)
	selector := labels.SelectorFromSet(labels.Set{
		ComponentLabelKey: ComponentLabelValue,
		ManagedByLabelKey: ManagedByLabelValue,
	}).String()

	factory := informers.NewSharedInformerFactoryWithOptions(
		client,
		serviceInformerResyncPeriod,
		informers.WithNamespace(effectiveNamespace),
		informers.WithTweakListOptions(func(options *metav1.ListOptions) {
			options.LabelSelector = selector
		}),
	)
	serviceInformer := factory.Core().V1().Services()

	return &KubernetesServiceResolver{
		namespace:       effectiveNamespace,
		client:          client,
		informerFactory: factory,
		serviceInformer: serviceInformer.Informer(),
		serviceLister:   serviceInformer.Lister(),
	}
}

// Start launches the underlying Service informer and blocks until the initial cache sync completes
// or ctx is canceled.
func (resolver *KubernetesServiceResolver) Start(ctx context.Context) error {
	resolver.informerFactory.Start(ctx.Done())
	if !cache.WaitForCacheSync(ctx.Done(), resolver.serviceInformer.HasSynced) {
		if ctx.Err() != nil {
			return fmt.Errorf("registry service informer cache sync canceled: %w", ctx.Err())
		}
		return errors.New("registry service informer cache failed to sync")
	}
	return nil
}

// HasSynced reports whether the Service informer cache has completed its initial sync.
func (resolver *KubernetesServiceResolver) HasSynced() bool {
	return resolver.serviceInformer.HasSynced()
}

// ResolveRegistryBackend validates that (namespace, serviceName) refers to an existing,
// controller-managed per-repository registry Service in the configured namespace and returns
// its cluster-internal HTTP backend URL.
func (resolver *KubernetesServiceResolver) ResolveRegistryBackend(ctx context.Context, namespace string, serviceName string) (*url.URL, error) {
	if namespace != resolver.namespace || !IsValidServiceName(serviceName) {
		return nil, ErrForbiddenTarget
	}

	service, err := resolver.serviceLister.Services(resolver.namespace).Get(serviceName)
	if err != nil {
		if !apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("read cached registry service %s/%s: %w", namespace, serviceName, err)
		}
		lookupContext, cancel := context.WithTimeout(ctx, serviceLookupFallbackTimeout)
		defer cancel()
		service, err = resolver.client.CoreV1().Services(resolver.namespace).Get(lookupContext, serviceName, metav1.GetOptions{})
		if err != nil {
			if apierrors.IsNotFound(err) {
				return nil, ErrTargetNotFound
			}
			return nil, fmt.Errorf("lookup registry service %s/%s: %w", namespace, serviceName, err)
		}
	}

	if !IsManagedRegistryService(service, resolver.namespace) {
		return nil, ErrForbiddenTarget
	}

	return &url.URL{
		Scheme: "http",
		Host:   fmt.Sprintf("%s.%s.svc:%d", service.Name, service.Namespace, Port),
	}, nil
}

type parsedPullRequest struct {
	namespace     string
	serviceName   string
	upstreamPath  string
	upstreamQuery string
}

// PullProxyOptions configures NewPullProxyHandler.
type PullProxyOptions struct {
	Resolver       TargetResolver
	ReadinessCheck func() bool
	Transport      http.RoundTripper
	Logger         logr.Logger
}

// PullProxyHandler implements a strict read-only OCI Distribution v2 pull proxy that strips
// the /<namespace>/<service>/ prefix after validating the target against controller-managed
// per-repository registries.
type PullProxyHandler struct {
	resolver       TargetResolver
	readinessCheck func() bool
	transport      http.RoundTripper
	logger         logr.Logger
}

// NewPullProxyHandler creates a read-only OCI pull proxy HTTP handler.
func NewPullProxyHandler(options PullProxyOptions) *PullProxyHandler {
	transport := options.Transport
	if transport == nil {
		transport = &http.Transport{
			DialContext: (&net.Dialer{
				Timeout:   10 * time.Second,
				KeepAlive: 30 * time.Second,
			}).DialContext,
			MaxIdleConns:          128,
			MaxIdleConnsPerHost:   32,
			IdleConnTimeout:       90 * time.Second,
			ResponseHeaderTimeout: 30 * time.Second,
			DisableCompression:    true,
		}
	}
	return &PullProxyHandler{
		resolver:       options.Resolver,
		readinessCheck: options.ReadinessCheck,
		transport:      transport,
		logger:         options.Logger,
	}
}

// ServeHTTP enforces read-only HTTP methods (GET and HEAD only), handles health and /v2/ ping
// endpoints locally, validates the requested registry target, and streams OCI pull responses
// from the validated upstream per-repository registry.
func (handler *PullProxyHandler) ServeHTTP(writer http.ResponseWriter, request *http.Request) {
	if request.Method != http.MethodGet && request.Method != http.MethodHead {
		writer.Header().Set("Allow", "GET, HEAD")
		http.Error(writer, "method not allowed: registry pull proxy is strictly read-only", http.StatusMethodNotAllowed)
		return
	}

	switch request.URL.Path {
	case "/healthz":
		handler.writePlainResponse(writer, request.Method, http.StatusOK, "ok\n")
		return
	case "/readyz":
		if handler.readinessCheck != nil && !handler.readinessCheck() {
			handler.writePlainResponse(writer, request.Method, http.StatusServiceUnavailable, "not ready\n")
			return
		}
		handler.writePlainResponse(writer, request.Method, http.StatusOK, "ok\n")
		return
	case "/v2/":
		writer.Header().Set("Docker-Distribution-Api-Version", "registry/2.0")
		writer.Header().Set("Content-Type", "application/json; charset=utf-8")
		writer.Header().Set("Content-Length", "2")
		writer.WriteHeader(http.StatusOK)
		if request.Method == http.MethodGet {
			if _, err := writer.Write([]byte("{}")); err != nil {
				handler.logger.V(1).Info("failed to write /v2/ ping response", "error", err)
			}
		}
		return
	}

	parsed, err := parsePullProxyRequest(request)
	if err != nil {
		http.Error(writer, err.Error(), http.StatusNotFound)
		return
	}

	if handler.resolver == nil {
		http.Error(writer, "registry target resolver unavailable", http.StatusServiceUnavailable)
		return
	}

	upstreamURL, err := handler.resolver.ResolveRegistryBackend(request.Context(), parsed.namespace, parsed.serviceName)
	if err != nil {
		switch {
		case errors.Is(err, ErrForbiddenTarget):
			handler.logger.Info("rejected pull request for unauthorized target",
				"namespace", parsed.namespace,
				"service", parsed.serviceName,
				"path", request.URL.Path,
			)
			http.Error(writer, "forbidden registry target", http.StatusForbidden)
		case errors.Is(err, ErrTargetNotFound):
			http.Error(writer, "registry service not found", http.StatusNotFound)
		default:
			handler.logger.Error(err, "failed to resolve registry target",
				"namespace", parsed.namespace,
				"service", parsed.serviceName,
			)
			http.Error(writer, "failed to resolve registry target", http.StatusBadGateway)
		}
		return
	}

	prefix := fmt.Sprintf("/v2/%s/%s/", parsed.namespace, parsed.serviceName)
	reverseProxy := &httputil.ReverseProxy{
		Transport: handler.transport,
		Rewrite: func(proxyRequest *httputil.ProxyRequest) {
			proxyRequest.Out.URL.Scheme = upstreamURL.Scheme
			proxyRequest.Out.URL.Host = upstreamURL.Host
			proxyRequest.Out.Host = upstreamURL.Host
			proxyRequest.Out.URL.Path = parsed.upstreamPath
			proxyRequest.Out.URL.RawPath = ""
			proxyRequest.Out.URL.RawQuery = parsed.upstreamQuery
			proxyRequest.Out.Body = http.NoBody
			proxyRequest.Out.ContentLength = 0
			proxyRequest.Out.Header.Del("Authorization")
			proxyRequest.Out.Header.Del("Cookie")
		},
		ModifyResponse: func(response *http.Response) error {
			if location := response.Header.Get("Location"); location != "" {
				if strings.HasPrefix(location, "/v2/") {
					response.Header.Set("Location", prefix+strings.TrimPrefix(location, "/v2/"))
				} else {
					response.Header.Del("Location")
				}
			}
			if link := response.Header.Get("Link"); link != "" {
				if strings.HasPrefix(link, "</v2/") {
					response.Header.Set("Link", "<"+prefix+strings.TrimPrefix(link, "</v2/"))
				} else {
					response.Header.Del("Link")
				}
			}
			return nil
		},
		ErrorHandler: func(responseWriter http.ResponseWriter, failedRequest *http.Request, proxyErr error) {
			if errors.Is(proxyErr, context.Canceled) {
				return
			}
			handler.logger.Error(proxyErr, "upstream registry pull failed",
				"namespace", parsed.namespace,
				"service", parsed.serviceName,
				"upstreamPath", parsed.upstreamPath,
			)
			http.Error(responseWriter, "upstream registry unavailable", http.StatusBadGateway)
		},
	}

	reverseProxy.ServeHTTP(writer, request)
}

func parsePullProxyRequest(request *http.Request) (parsedPullRequest, error) {
	if request == nil || request.URL == nil {
		return parsedPullRequest{}, errors.New("missing request URL")
	}
	if hasUnsafeRawPath(request.URL.RawPath) || strings.ContainsAny(request.URL.Path, `\`+"\x00") {
		return parsedPullRequest{}, errors.New("invalid request path")
	}

	path := request.URL.Path
	if !strings.HasPrefix(path, "/v2/") {
		return parsedPullRequest{}, errors.New("unsupported registry path")
	}

	trimmed := strings.TrimPrefix(path, "/v2/")
	segments := strings.Split(trimmed, "/")
	if len(segments) < 5 {
		return parsedPullRequest{}, errors.New("invalid OCI pull path")
	}
	for _, segment := range segments {
		if segment == "" || segment == "." || segment == ".." {
			return parsedPullRequest{}, errors.New("invalid path segment")
		}
	}

	namespace := segments[0]
	if errs := validation.IsDNS1123Label(namespace); len(errs) > 0 {
		return parsedPullRequest{}, errors.New("invalid registry namespace")
	}

	serviceName := segments[1]
	if !IsValidServiceName(serviceName) {
		return parsedPullRequest{}, errors.New("invalid registry service name")
	}

	endpoint := segments[len(segments)-2]
	tail := segments[len(segments)-1]
	repositorySegments := segments[2 : len(segments)-2]
	if len(repositorySegments) == 0 {
		return parsedPullRequest{}, errors.New("missing OCI repository name")
	}
	for _, segment := range repositorySegments {
		if !ociRepositorySegmentPattern.MatchString(segment) {
			return parsedPullRequest{}, errors.New("invalid OCI repository segment")
		}
	}
	repositoryPath := strings.Join(repositorySegments, "/")

	switch endpoint {
	case "manifests":
		if !ociTagPattern.MatchString(tail) && !ociDigestPattern.MatchString(tail) {
			return parsedPullRequest{}, errors.New("invalid OCI manifest reference")
		}
		return parsedPullRequest{
			namespace:    namespace,
			serviceName:  serviceName,
			upstreamPath: fmt.Sprintf("/v2/%s/manifests/%s", repositoryPath, tail),
		}, nil

	case "blobs":
		if !ociDigestPattern.MatchString(tail) {
			return parsedPullRequest{}, errors.New("invalid OCI blob digest")
		}
		return parsedPullRequest{
			namespace:    namespace,
			serviceName:  serviceName,
			upstreamPath: fmt.Sprintf("/v2/%s/blobs/%s", repositoryPath, tail),
		}, nil

	case "tags":
		if tail != "list" {
			return parsedPullRequest{}, errors.New("invalid OCI tags endpoint")
		}
		return parsedPullRequest{
			namespace:     namespace,
			serviceName:   serviceName,
			upstreamPath:  fmt.Sprintf("/v2/%s/tags/list", repositoryPath),
			upstreamQuery: filterQueryParams(request.URL.Query(), "n", "last"),
		}, nil

	case "referrers":
		if !ociDigestPattern.MatchString(tail) {
			return parsedPullRequest{}, errors.New("invalid OCI referrers digest")
		}
		return parsedPullRequest{
			namespace:     namespace,
			serviceName:   serviceName,
			upstreamPath:  fmt.Sprintf("/v2/%s/referrers/%s", repositoryPath, tail),
			upstreamQuery: filterQueryParams(request.URL.Query(), "artifactType"),
		}, nil

	default:
		return parsedPullRequest{}, errors.New("unsupported OCI registry endpoint")
	}
}

func hasUnsafeRawPath(rawPath string) bool {
	if rawPath == "" {
		return false
	}
	lower := strings.ToLower(rawPath)
	return strings.Contains(lower, "%2f") ||
		strings.Contains(lower, "%2e") ||
		strings.Contains(lower, "%5c") ||
		strings.Contains(lower, "%00") ||
		strings.ContainsAny(rawPath, `\`+"\x00")
}

func filterQueryParams(values url.Values, allowedKeys ...string) string {
	if len(values) == 0 {
		return ""
	}
	filtered := url.Values{}
	for _, key := range allowedKeys {
		if value := values.Get(key); value != "" {
			filtered.Set(key, value)
		}
	}
	return filtered.Encode()
}

func (handler *PullProxyHandler) writePlainResponse(writer http.ResponseWriter, method string, statusCode int, body string) {
	writer.Header().Set("Content-Type", "text/plain; charset=utf-8")
	writer.Header().Set("Content-Length", strconv.Itoa(len(body)))
	writer.WriteHeader(statusCode)
	if method == http.MethodGet {
		if _, err := writer.Write([]byte(body)); err != nil {
			handler.logger.V(1).Info("failed to write health response", "error", err)
		}
	}
}
