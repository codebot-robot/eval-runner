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

package controller

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/modelcache"
	"github.com/gke-labs/eval-runner/pkg/modelclient/gemini"
	"github.com/gke-labs/eval-runner/pkg/options"
	"github.com/gke-labs/eval-runner/pkg/registryportal"
	serviceportalclient "github.com/gke-labs/service-portals/pkg/client"
	portalsv1 "github.com/gke-labs/service-portals/pkg/portals/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const (
	// DefaultModelCredentialsSecretName is the Secret in the controller's namespace
	// holding model API keys for agent tasks and service portal credential injection.
	DefaultModelCredentialsSecretName = "model-credentials"

	// DefaultServicePortalsNamespace is the default Kubernetes namespace where
	// ecosystem caching service portals run.
	DefaultServicePortalsNamespace = "eval-runner-service-portals"

	// Periodic idle per-repository OCI registry GC cadence and tag-retention defaults.
	DefaultRegistryServicePortalGCInterval      = 6 * time.Hour
	DefaultRegistryServicePortalPruneKeepRecent = 10
	DefaultRegistryServicePortalPruneMaxAge     = 7 * 24 * time.Hour

	// DefaultServicePortalBindTimeout is the bounded per-reconcile timeout for a single
	// ServicePortalClient.Bind or Get RPC so one slow pod does not stall a reconcile worker.
	DefaultServicePortalBindTimeout = 10 * time.Second

	// defaultGCPAccessTokenLifetime is the assumed lifetime of a short-lived GCP OAuth2
	// access token when the minter does not return an explicit expiration timestamp.
	defaultGCPAccessTokenLifetime = time.Hour

	// defaultServicePortalTokenRefreshLeadTime is how far before a short-lived GCP or GKE
	// OAuth2 secret's ExpiresAt timestamp the controller proactively re-mints and re-binds it
	// (15 minutes before expiry => 45 minutes into a standard 60-minute GCP token).
	defaultServicePortalTokenRefreshLeadTime = 15 * time.Minute

	servicePortalCredentialURIScheme = "secret://"

	gcpAccessTokenHost           = "*.googleapis.com"
	gcpAccessTokenHeader         = "Authorization"
	gcpAccessTokenPrefix         = "Bearer "
	gcpAccessTokenCredentialName = "gcp-access-token"

	gcpMetadataBackendURL                = "http://gcemetadata-service-portal.service-portal-system.svc.cluster.local:8080"
	gcpMetadataProjectIDHeader           = "X-Service-Portal-Project-ID"
	gcpMetadataNumericProjectIDHeader    = "X-Service-Portal-Numeric-Project-ID"
	gcpMetadataServiceAccountEmailHeader = "X-Service-Portal-Service-Account-Email"
	gcpMetadataServerIP                  = "169.254.169.254"
	gcpMetadataServerHostname            = "metadata.google.internal"

	gkeAccessTokenHeader         = "Authorization"
	gkeAccessTokenPrefix         = "Bearer "
	gkeAccessTokenCredentialName = "gke-access-token"
)

var gcpMetadataHosts = []string{
	gcpMetadataServerIP,
	gcpMetadataServerHostname,
}

var gcpAccessTokenHosts = []string{
	gcpAccessTokenHost,
	"*.gke.goog",
	"*.us-central1.gke.goog",
	"*.us-east1.gke.goog",
	"*.us-east4.gke.goog",
	"*.us-west1.gke.goog",
	"*.europe-west1.gke.goog",
	"*.europe-west4.gke.goog",
	"*.asia-east1.gke.goog",
	"*.pkg.dev",
}

// ServicePortalClient binds egress policies and companion secrets to sandbox pods
// and reads persisted binding and secret metadata.
type ServicePortalClient interface {
	Bind(ctx context.Context, request *portalsv1.BindRequest) error
	Get(ctx context.Context, podUID string) (*portalsv1.GetResponse, error)
}

// DefaultServicePortalAllowedHosts defines the default allowed HTTPS hostnames
// for eval sandboxes behind the service portal.
var DefaultServicePortalAllowedHosts = []string{
	// Model APIs
	"*.googleapis.com",

	// Git hosts
	"github.com",
	"*.github.com",
	"*.githubusercontent.com",

	// Python / PyPI package repositories
	"pypi.org",
	"*.pypi.org",
	"files.pythonhosted.org",
	"*.pythonhosted.org",

	// Rust / crates.io package registry
	"crates.io",
	"*.crates.io",

	// Tokenizer assets (tiktoken / OpenAI public encodings)
	"openaipublic.blob.core.windows.net",

	// Hugging Face Hub datasets, tokenizers, and model weights.
	// Multi-label wildcard entries are listed explicitly because service-portals
	// wildcard rules match a single DNS label.
	"huggingface.co",
	"*.huggingface.co",
	"hf.co",
	"*.hf.co",
	"*.xethub.hf.co",
	"*.xethub-eu.hf.co",
	"*.gcp.cdn.hf.co",
	"*.aws.cdn.hf.co",

	// Tool installers (Astral / uv)
	"astral.sh",
	"*.astral.sh",

	// OS package mirrors (Debian)
	"deb.debian.org",
	"security.debian.org",
	"*.debian.org",

	// OS package mirrors (Ubuntu)
	"archive.ubuntu.com",
	"security.ubuntu.com",
	"ports.ubuntu.com",
	"*.ubuntu.com",
}

// DefaultServicePortalAllowedHTTPHosts defines the default allowed cleartext HTTP
// hostnames for eval sandboxes behind the service portal.
var DefaultServicePortalAllowedHTTPHosts = []string{
	// OS package mirrors (Debian)
	"deb.debian.org",
	"security.debian.org",
	"*.debian.org",

	// OS package mirrors (Ubuntu)
	"archive.ubuntu.com",
	"security.ubuntu.com",
	"ports.ubuntu.com",
	"*.ubuntu.com",
}

// ServicePortalControllerOptions configures the Service Portal Controller connection,
// allowed egress host lists, and model endpoint routing.
// When nested under a field named ServicePortal, pkg/options binds its fields with the
// servicePortal / --service-portal- / EVALRUNNER_SERVICE_PORTAL_ prefix.
type ServicePortalControllerOptions struct {
	// ControllerAddress is the host:port address of the Service Portal Controller.
	ControllerAddress string `desc:"Address of the Service Portal Controller (host:port)"`

	// ControllerCAFile is the file path to the CA certificate verifying the controller's TLS certificate.
	ControllerCAFile string `desc:"Path to CA certificate file for verifying Service Portal Controller TLS certificate"`

	// TokenFile is the file path to the projected service account token.
	TokenFile string `desc:"Path to projected service account token file for authenticating with Service Portal Controller"`

	// AllowedHosts is the list of allowed FQDN egress hostnames for the service portal.
	AllowedHosts []string `desc:"Comma-separated allowed HTTPS egress hostnames for the service portal"`

	// AllowedHTTPHosts is the list of allowed cleartext HTTP egress hostnames for the service portal.
	AllowedHTTPHosts []string `desc:"Comma-separated allowed cleartext HTTP egress hostnames for the service portal"`

	// ModelBaseURL optionally overrides the model API base URL for sample-runner tasks
	// and targets the service portal credential replacement rule at that endpoint.
	ModelBaseURL string `desc:"Optional custom model API base URL routed through the service portal"`

	// ModelCacheBackendURL optionally sets Effects.BackendUrl on the model credential rule
	// so matching LLM API traffic is forwarded (with injected credentials) through a modelcache HTTPHandler.
	ModelCacheBackendURL string `desc:"Optional model cache HTTP reverse-proxy backend URL routed via service-portals BackendUrl"`
}

var _ options.Defaulter = (*ServicePortalControllerOptions)(nil)

// InitDefaults populates non-zero built-in default values for service portal controller options.
func (servicePortalOptions *ServicePortalControllerOptions) InitDefaults() {
	servicePortalOptions.AllowedHosts = append([]string(nil), DefaultServicePortalAllowedHosts...)
	servicePortalOptions.AllowedHTTPHosts = append([]string(nil), DefaultServicePortalAllowedHTTPHosts...)
}

// Normalize trims strings, applies disabled sentinels, and normalizes host lists.
func (servicePortalOptions *ServicePortalControllerOptions) Normalize() {
	servicePortalOptions.ControllerAddress = strings.TrimSpace(servicePortalOptions.ControllerAddress)
	servicePortalOptions.ControllerCAFile = strings.TrimSpace(servicePortalOptions.ControllerCAFile)
	servicePortalOptions.TokenFile = strings.TrimSpace(servicePortalOptions.TokenFile)
	servicePortalOptions.AllowedHosts = normalizeHostList(servicePortalOptions.AllowedHosts)
	servicePortalOptions.AllowedHTTPHosts = normalizeHostList(servicePortalOptions.AllowedHTTPHosts)
	servicePortalOptions.ModelBaseURL = normalizeServicePortalString(servicePortalOptions.ModelBaseURL)
	servicePortalOptions.ModelCacheBackendURL = normalizeServicePortalString(servicePortalOptions.ModelCacheBackendURL)
}

// Validate reports an error if the service portal controller configuration is invalid.
func (servicePortalOptions ServicePortalControllerOptions) Validate() error {
	if servicePortalOptions.ControllerAddress != "" {
		if servicePortalOptions.ControllerCAFile == "" {
			return errors.New("service portal CA file is required when controller address is set")
		}
		if servicePortalOptions.TokenFile == "" {
			return errors.New("service portal token file is required when controller address is set")
		}
	}
	if strings.TrimSpace(servicePortalOptions.ModelBaseURL) != "" {
		if _, _, _, err := parseServicePortalModelBaseURL(servicePortalOptions.ModelBaseURL); err != nil {
			return err
		}
	}
	if strings.TrimSpace(servicePortalOptions.ModelCacheBackendURL) != "" {
		if _, _, _, err := parseServicePortalModelBaseURL(servicePortalOptions.ModelCacheBackendURL); err != nil {
			return fmt.Errorf("invalid servicePortalModelCacheBackendURL: %w", err)
		}
	}
	return nil
}

// Clone returns an independent copy of ServicePortalControllerOptions.
func (servicePortalOptions ServicePortalControllerOptions) Clone() ServicePortalControllerOptions {
	servicePortalOptions.AllowedHosts = slices.Clone(servicePortalOptions.AllowedHosts)
	servicePortalOptions.AllowedHTTPHosts = slices.Clone(servicePortalOptions.AllowedHTTPHosts)
	return servicePortalOptions
}

// CachingServicePortalOptions configures in-cluster ecosystem caching service portals.
// Embedded without a prefix so pkg/options binds its fields directly.
type CachingServicePortalOptions struct {
	// GoproxyServicePortalEnabled forwards proxy.golang.org HTTPS traffic to the in-cluster Go proxy service portal.
	GoproxyServicePortalEnabled bool `desc:"Enable forwarding proxy.golang.org HTTPS traffic to the in-cluster Go proxy service portal"`

	// RegistryServicePortalEnabled enables the in-cluster OCI registry service portal for task sandboxes.
	RegistryServicePortalEnabled bool `desc:"Enable the in-cluster OCI registry service portal for task sandboxes"`

	// RegistryServicePortalStorageSize is the PersistentVolumeClaim storage size for each per-repository OCI registry (e.g. 50Gi).
	// Defaults to registryportal.DefaultStorageSize when empty.
	RegistryServicePortalStorageSize string `desc:"PersistentVolumeClaim storage size for each per-repository OCI registry (e.g. 50Gi)"`

	// RegistryServicePortalGCInterval is the interval between periodic idle per-repository OCI registry
	// pruning and GC rollouts. Values <= 0 disable periodic GC. Defaults to DefaultRegistryServicePortalGCInterval.
	RegistryServicePortalGCInterval time.Duration `desc:"Interval between periodic idle per-repository OCI registry pruning and GC rollouts (<= 0 disables)"`

	// HTTPCacheServicePortalEnabled forwards package and tool download HTTP/HTTPS traffic to the in-cluster HTTP cache service portal.
	HTTPCacheServicePortalEnabled bool `desc:"Enable forwarding package and tool download HTTP/HTTPS traffic to the in-cluster HTTP cache service portal"`

	// OCICacheServicePortalEnabled forwards OCI container registry HTTPS traffic to the in-cluster OCI cache service portal.
	OCICacheServicePortalEnabled bool `desc:"Enable forwarding OCI container registry HTTPS traffic to the in-cluster OCI cache service portal"`

	// ServicePortalsNamespace is the Kubernetes namespace where ecosystem caching service portals run.
	// Defaults to DefaultServicePortalsNamespace when empty.
	ServicePortalsNamespace string `desc:"Namespace where ecosystem caching service portals run"`
}

var _ options.Defaulter = (*CachingServicePortalOptions)(nil)

// InitDefaults populates non-zero built-in default values for caching service portal options.
func (cachingOptions *CachingServicePortalOptions) InitDefaults() {
	cachingOptions.ServicePortalsNamespace = DefaultServicePortalsNamespace
	cachingOptions.RegistryServicePortalStorageSize = registryportal.DefaultStorageSize
	cachingOptions.RegistryServicePortalGCInterval = DefaultRegistryServicePortalGCInterval
}

// Normalize restores required defaults when whitespace-only.
func (cachingOptions *CachingServicePortalOptions) Normalize() {
	cachingOptions.ServicePortalsNamespace = options.NormalizeRequiredString(cachingOptions.ServicePortalsNamespace, DefaultServicePortalsNamespace)
	cachingOptions.RegistryServicePortalStorageSize = options.NormalizeRequiredString(cachingOptions.RegistryServicePortalStorageSize, registryportal.DefaultStorageSize)
}

// Validate reports an error if the caching service portal configuration is invalid.
func (cachingOptions CachingServicePortalOptions) Validate() error {
	if trimmedNamespace := strings.TrimSpace(cachingOptions.ServicePortalsNamespace); trimmedNamespace != "" {
		if errs := validation.IsDNS1123Label(trimmedNamespace); len(errs) > 0 {
			return fmt.Errorf("invalid servicePortalsNamespace %q: %s", cachingOptions.ServicePortalsNamespace, strings.Join(errs, ", "))
		}
	}
	if trimmedStorageSize := strings.TrimSpace(cachingOptions.RegistryServicePortalStorageSize); trimmedStorageSize != "" {
		if _, err := registryportal.ParseStorageSize(trimmedStorageSize); err != nil {
			return fmt.Errorf("invalid registryServicePortalStorageSize %q: %w", cachingOptions.RegistryServicePortalStorageSize, err)
		}
	}
	return nil
}

// ServicePortalOptions configures settings for the Service Portal Controller, allowed egress
// hosts, and in-cluster ecosystem caching service portals.
type ServicePortalOptions struct {
	ServicePortalControllerOptions
	CachingServicePortalOptions
}

var _ options.Defaulter = (*ServicePortalOptions)(nil)

// InitDefaults populates built-in default values for service portal options.
func (servicePortalOptions *ServicePortalOptions) InitDefaults() {
	servicePortalOptions.ServicePortalControllerOptions.InitDefaults()
	servicePortalOptions.CachingServicePortalOptions.InitDefaults()
}

// EffectiveServicePortalsNamespace returns the normalized Kubernetes namespace where
// ecosystem service portals run, defaulting to DefaultServicePortalsNamespace when empty.
func (options ServicePortalOptions) EffectiveServicePortalsNamespace() string {
	trimmedNamespace := strings.TrimSpace(options.ServicePortalsNamespace)
	if trimmedNamespace == "" {
		return DefaultServicePortalsNamespace
	}
	return trimmedNamespace
}

// EffectiveRegistryServicePortalStorageSize returns the normalized PVC storage size for
// per-repository OCI registries, defaulting to registryportal.DefaultStorageSize when empty.
func (options ServicePortalOptions) EffectiveRegistryServicePortalStorageSize() string {
	trimmedStorageSize := strings.TrimSpace(options.RegistryServicePortalStorageSize)
	if trimmedStorageSize == "" {
		return registryportal.DefaultStorageSize
	}
	return trimmedStorageSize
}

// RegistryServicePortalHostForRepoKey returns the cluster-internal DNS hostname of the
// per-repository in-cluster OCI registry service portal (<service>.<namespace>.svc)
// when RegistryServicePortalEnabled is true and repoKey is non-empty, or "" otherwise.
func (options ServicePortalOptions) RegistryServicePortalHostForRepoKey(repoKey string) string {
	if !options.RegistryServicePortalEnabled {
		return ""
	}
	return registryportal.ServiceHost(repoKey, options.EffectiveServicePortalsNamespace())
}

// RegistryServicePortalHostForRun returns the cluster-internal DNS hostname of the
// isolated per-repository OCI registry service portal for run when RegistryServicePortalEnabled
// is true, or "" when disabled or when run has no resolvable repository identity.
func (options ServicePortalOptions) RegistryServicePortalHostForRun(run *v1alpha1.Run) string {
	if !options.RegistryServicePortalEnabled || run == nil {
		return ""
	}
	return registryportal.ServiceHost(buildkitcache.RepoKey(run), options.EffectiveServicePortalsNamespace())
}

// RegistryPullProxyPrefixForRun returns the node-local loopback pull-proxy prefix
// (127.0.0.1:<port>/<namespace>/<service>) for run's per-repository OCI registry when
// RegistryServicePortalEnabled is true, or "" when disabled or when run has no resolvable
// repository identity.
func (options ServicePortalOptions) RegistryPullProxyPrefixForRun(run *v1alpha1.Run) string {
	if !options.RegistryServicePortalEnabled || run == nil {
		return ""
	}
	return registryportal.PullRegistryPrefix(buildkitcache.RepoKey(run), options.EffectiveServicePortalsNamespace(), registryportal.DefaultPullProxyPort)
}

type cachingServicePortal struct {
	enabled        func(options ServicePortalOptions) bool
	httpHostnames  func(options ServicePortalOptions) []string
	httpsHostnames func(options ServicePortalOptions) []string
	serviceName    string
	servicePort    int32
}

var builtInCachingServicePortals = []cachingServicePortal{
	{
		enabled: func(options ServicePortalOptions) bool {
			return options.GoproxyServicePortalEnabled
		},
		httpsHostnames: func(_ ServicePortalOptions) []string {
			return []string{"proxy.golang.org"}
		},
		serviceName: "goproxy-service-portal",
		servicePort: 8080,
	},
	{
		enabled: func(options ServicePortalOptions) bool {
			return options.HTTPCacheServicePortalEnabled
		},
		httpHostnames: func(_ ServicePortalOptions) []string {
			return []string{
				"deb.debian.org",
				"security.debian.org",
				"archive.ubuntu.com",
				"security.ubuntu.com",
			}
		},
		httpsHostnames: func(_ ServicePortalOptions) []string {
			return []string{
				"deb.debian.org",
				"security.debian.org",
				"archive.ubuntu.com",
				"security.ubuntu.com",
				"dl.k8s.io",
				"get.helm.sh",
				"astral.sh",
				"pypi.org",
				"files.pythonhosted.org",
			}
		},
		serviceName: "httpcache-service-portal",
		servicePort: 8080,
	},
	{
		enabled: func(options ServicePortalOptions) bool {
			return options.OCICacheServicePortalEnabled
		},
		httpsHostnames: func(_ ServicePortalOptions) []string {
			return []string{
				"ghcr.io",
				"registry-1.docker.io",
				"registry.k8s.io",
				"gcr.io",
				"quay.io",
				"*.pkg.dev",
			}
		},
		serviceName: "ocicache-service-portal",
		servicePort: 8080,
	},
}

func (servicePortal cachingServicePortal) backendURL(namespace string) string {
	trimmedNamespace := strings.TrimSpace(namespace)
	if trimmedNamespace == "" {
		trimmedNamespace = DefaultServicePortalsNamespace
	}
	return fmt.Sprintf("http://%s.%s.svc:%d", servicePortal.serviceName, trimmedNamespace, servicePortal.servicePort)
}

// ServicePortalModelCredential describes how a model provider's API credential is
// injected on egress by the service portal.
type ServicePortalModelCredential struct {
	Host           string
	Protocol       string
	Port           int32
	Header         string
	Prefix         string
	SecretKey      string
	CredentialName string
}

var modelCredentialProviders = []struct {
	matches    func(model string) bool
	credential ServicePortalModelCredential
}{
	{
		matches: isGoogleModel,
		credential: ServicePortalModelCredential{
			Host:           "generativelanguage.googleapis.com",
			Protocol:       "https",
			Header:         "x-goog-api-key",
			SecretKey:      "GEMINI_API_KEY",
			CredentialName: "gemini-api-key",
		},
	},
	{
		matches: func(model string) bool {
			return strings.HasPrefix(strings.ToLower(strings.TrimSpace(model)), "openai/")
		},
		credential: ServicePortalModelCredential{
			Host:           "api.openai.com",
			Protocol:       "https",
			Header:         "Authorization",
			Prefix:         "Bearer ",
			SecretKey:      "OPENAI_API_KEY",
			CredentialName: "openai-api-key",
		},
	},
	{
		matches: func(model string) bool {
			return strings.HasPrefix(strings.ToLower(strings.TrimSpace(model)), "anthropic/")
		},
		credential: ServicePortalModelCredential{
			Host:           "api.anthropic.com",
			Protocol:       "https",
			Header:         "x-api-key",
			SecretKey:      "ANTHROPIC_API_KEY",
			CredentialName: "anthropic-api-key",
		},
	},
}

func isGoogleModel(model string) bool {
	trimmed := strings.ToLower(strings.TrimSpace(model))
	return strings.HasPrefix(trimmed, "google/") || gemini.IsGeminiModel(model)
}

func parseServicePortalModelBaseURL(rawURL string) (protocol string, host string, port int32, err error) {
	parsed, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: %w", rawURL, err)
	}
	scheme := strings.ToLower(parsed.Scheme)
	if scheme != "http" && scheme != "https" {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: scheme must be http or https", rawURL)
	}
	if parsed.User != nil {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: userinfo is not allowed", rawURL)
	}
	hostname := strings.TrimSuffix(strings.ToLower(parsed.Hostname()), ".")
	if hostname == "" {
		return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: hostname is required", rawURL)
	}
	var parsedPort int32
	if portText := parsed.Port(); portText != "" {
		portNumber, parseErr := strconv.ParseUint(portText, 10, 16)
		if parseErr != nil || portNumber == 0 {
			return "", "", 0, fmt.Errorf("invalid service portal model base URL %q: invalid port %q", rawURL, portText)
		}
		parsedPort = int32(portNumber)
	}
	return scheme, hostname, parsedPort, nil
}

// ModelCredentialForModel returns the service portal credential mapping for a real model.
// Mock and unrecognized models return ok=false.
func ModelCredentialForModel(model string, modelBaseURL string) (ServicePortalModelCredential, bool, error) {
	if strings.TrimSpace(model) == "" || isMockModel(model) {
		return ServicePortalModelCredential{}, false, nil
	}
	for _, provider := range modelCredentialProviders {
		if provider.matches(model) {
			credential := provider.credential
			if strings.TrimSpace(modelBaseURL) != "" {
				protocol, host, port, err := parseServicePortalModelBaseURL(modelBaseURL)
				if err != nil {
					return ServicePortalModelCredential{}, false, err
				}
				credential.Protocol = protocol
				credential.Host = host
				credential.Port = port
			}
			return credential, true, nil
		}
	}
	return ServicePortalModelCredential{}, false, nil
}

// ClientOptions returns the serviceportalclient.Options corresponding to the service portal configuration.
func (options ServicePortalOptions) ClientOptions() serviceportalclient.Options {
	return serviceportalclient.Options{
		ControllerAddr: options.ControllerAddress,
		CAFile:         options.ControllerCAFile,
		TokenFile:      options.TokenFile,
	}
}

// Validate reports an error if the service portal configuration is invalid.
func (options ServicePortalOptions) Validate() error {
	if err := options.ServicePortalControllerOptions.Validate(); err != nil {
		return err
	}
	return options.CachingServicePortalOptions.Validate()
}

type servicePortalMockRoute struct {
	mockName   string
	protocol   v1alpha1.ManifestMockProtocol
	hostnames  []string
	port       int32
	backendURL string
}

type leasedSandboxResources struct {
	gcpProject         string
	gcpProjectNumber   string
	gkeCluster         string
	gkeClusterEndpoint string
	mockRoutes         []servicePortalMockRoute
}

func normalizeServicePortalHost(host string) string {
	return strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
}

func mockRouteEffectivePort(isHTTP bool, port int32) int32 {
	if port > 0 {
		return port
	}
	if isHTTP {
		return 80
	}
	return 443
}

// buildEvalSetMockPortalRoutes resolves declared evalSet mock routes to plain-HTTP BackendUrls
// and a deterministic mock-IP key, returning ready=false until every mock pod has a PodIP.
func buildEvalSetMockPortalRoutes(
	mocks []v1alpha1.ManifestMockService,
	mockPodIPs map[string]string,
) ([]servicePortalMockRoute, string, bool) {
	if len(mocks) == 0 {
		return nil, "", true
	}
	var routes []servicePortalMockRoute
	keyParts := make([]string, 0, len(mocks))
	for _, mock := range mocks {
		podIP := strings.TrimSpace(mockPodIPs[mock.Name])
		if podIP == "" {
			return nil, "", false
		}
		keyParts = append(keyParts, mock.Name+"="+podIP)
		for _, route := range mock.Routes {
			hostnames := make([]string, 0, len(route.Hostnames))
			for _, hostname := range route.Hostnames {
				if normalized := normalizeServicePortalHost(hostname); normalized != "" && !slices.Contains(hostnames, normalized) {
					hostnames = append(hostnames, normalized)
				}
			}
			if len(hostnames) == 0 || route.TargetPort <= 0 {
				continue
			}
			var port int32
			if route.Port != nil {
				port = *route.Port
			}
			routes = append(routes, servicePortalMockRoute{
				mockName:   mock.Name,
				protocol:   route.Protocol,
				hostnames:  hostnames,
				port:       port,
				backendURL: "http://" + net.JoinHostPort(podIP, strconv.Itoa(int(route.TargetPort))),
			})
		}
	}
	slices.Sort(keyParts)
	return routes, strings.Join(keyParts, ","), true
}

func peerEvalSetMockRoutes(mockRoutes []servicePortalMockRoute, selfMockName string) []servicePortalMockRoute {
	var peerRoutes []servicePortalMockRoute
	for _, route := range mockRoutes {
		if route.mockName != selfMockName {
			peerRoutes = append(peerRoutes, route)
		}
	}
	return peerRoutes
}

// buildEvalSetMockEgressPolicy constructs a fail-closed EgressPolicy for a companion mock pod
// permitting zero external/model/GCP/registry hosts and only peer companion mock routes.
func buildEvalSetMockEgressPolicy(peerRoutes []servicePortalMockRoute) *portalsv1.EgressPolicy {
	mockRules, _ := buildMockEgressRules(peerRoutes)
	return &portalsv1.EgressPolicy{Rules: mockRules}
}

func resourcesRequire(resources []v1alpha1.ManifestResource, resourceType string) bool {
	for _, resource := range resources {
		if resource.Type == resourceType {
			return true
		}
	}
	return false
}

// buildServicePortalEgressPolicy constructs an EgressPolicy proto for the given service portal options,
// optional Run (for isolated per-repository OCI registry routing), optional model credential rule,
// and optional leased GCP/GKE sandbox resources and evalSet mock routes.
func buildServicePortalEgressPolicy(
	options ServicePortalOptions,
	run *v1alpha1.Run,
	modelCredential *ServicePortalModelCredential,
	leased *leasedSandboxResources,
) *portalsv1.EgressPolicy {
	var gcpProject, gcpProjectNumber, gkeClusterEndpoint string
	var mockRoutes []servicePortalMockRoute
	if leased != nil {
		gcpProject = strings.TrimSpace(leased.gcpProject)
		gcpProjectNumber = strings.TrimSpace(leased.gcpProjectNumber)
		gkeClusterEndpoint = strings.TrimSpace(leased.gkeClusterEndpoint)
		mockRoutes = leased.mockRoutes
	}
	hasGCPAccessToken := gcpProject != ""
	httpHosts := append([]string(nil), options.AllowedHTTPHosts...)
	httpsHosts := append([]string(nil), options.AllowedHosts...)

	var cachingServicePortalRules []*portalsv1.EgressRule
	for _, cachingServicePortal := range builtInCachingServicePortals {
		if !cachingServicePortal.enabled(options) {
			continue
		}
		backendURL := cachingServicePortal.backendURL(options.ServicePortalsNamespace)
		if cachingServicePortal.httpHostnames != nil {
			httpRuleHostnames := cachingServicePortal.httpHostnames(options)
			if len(httpRuleHostnames) > 0 {
				for _, hostname := range httpRuleHostnames {
					normalizedHostname := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
					httpHosts = filterOutHostname(httpHosts, normalizedHostname)
				}
				cachingServicePortalRules = append(cachingServicePortalRules, &portalsv1.EgressRule{
					Http: &portalsv1.HttpRule{
						Hostnames: append([]string(nil), httpRuleHostnames...),
						Effects: &portalsv1.HttpRuleEffects{
							BackendUrl: backendURL,
						},
					},
				})
			}
		}
		if cachingServicePortal.httpsHostnames != nil {
			httpsRuleHostnames := cachingServicePortal.httpsHostnames(options)
			if hasGCPAccessToken {
				for _, gcpHost := range gcpAccessTokenHosts {
					httpsRuleHostnames = filterOutHostname(httpsRuleHostnames, gcpHost)
				}
			}
			if len(httpsRuleHostnames) > 0 {
				for _, hostname := range httpsRuleHostnames {
					normalizedHostname := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(hostname)), ".")
					httpsHosts = filterOutHostname(httpsHosts, normalizedHostname)
				}
				cachingServicePortalRules = append(cachingServicePortalRules, &portalsv1.EgressRule{
					Https: &portalsv1.HttpsRule{
						Hostnames: append([]string(nil), httpsRuleHostnames...),
						Effects: &portalsv1.HttpRuleEffects{
							BackendUrl: backendURL,
						},
					},
				})
			}
		}
	}

	if registryHost := options.RegistryServicePortalHostForRun(run); registryHost != "" {
		registryBackendURL := registryportal.BackendURL(buildkitcache.RepoKey(run), options.EffectiveServicePortalsNamespace())
		normalizedRegistryHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(registryHost)), ".")
		httpsHosts = filterOutHostname(httpsHosts, normalizedRegistryHost)
		cachingServicePortalRules = append(cachingServicePortalRules, &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: []string{registryHost},
				Effects: &portalsv1.HttpRuleEffects{
					BackendUrl: registryBackendURL,
				},
			},
		})
	}

	var gcpCredentialRule *portalsv1.EgressRule
	var gcpMetadataRule *portalsv1.EgressRule
	if hasGCPAccessToken {
		gcpHosts := append([]string(nil), gcpAccessTokenHosts...)
		seenGCPHosts := make(map[string]struct{}, len(gcpHosts))
		for _, gcpHost := range gcpHosts {
			seenGCPHosts[gcpHost] = struct{}{}
		}
		var remainingHTTPSHosts []string
		for _, host := range httpsHosts {
			normalizedHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
			if _, exists := seenGCPHosts[normalizedHost]; exists {
				continue
			}
			if isGKELocationWildcardHost(normalizedHost) {
				seenGCPHosts[normalizedHost] = struct{}{}
				gcpHosts = append(gcpHosts, normalizedHost)
				continue
			}
			remainingHTTPSHosts = append(remainingHTTPSHosts, host)
		}
		httpsHosts = remainingHTTPSHosts
		gcpCredentialRule = &portalsv1.EgressRule{
			Https: &portalsv1.HttpsRule{
				Hostnames: gcpHosts,
				Effects: &portalsv1.HttpRuleEffects{
					ReplaceHeaders: []*portalsv1.CredentialHeader{
						{
							Header:        gcpAccessTokenHeader,
							Prefix:        gcpAccessTokenPrefix,
							CredentialUri: servicePortalCredentialURIScheme + gcpAccessTokenCredentialName,
						},
					},
				},
			},
		}

		for _, metadataHost := range gcpMetadataHosts {
			httpHosts = filterOutHostname(httpHosts, metadataHost)
		}
		gcpMetadataRule = &portalsv1.EgressRule{
			Http: &portalsv1.HttpRule{
				Hostnames: append([]string(nil), gcpMetadataHosts...),
				Effects: &portalsv1.HttpRuleEffects{
					BackendUrl: gcpMetadataBackendURL,
					SetHeaders: []*portalsv1.StaticHeader{
						{
							Header: gcpMetadataProjectIDHeader,
							Value:  gcpProject,
						},
						{
							Header: gcpMetadataNumericProjectIDHeader,
							Value:  gcpProjectNumber,
						},
						{
							Header: gcpMetadataServiceAccountEmailHeader,
							Value:  gcpTaskServiceAccountEmail(gcpProject),
						},
					},
				},
			},
		}
	}

	var gkeCredentialRule *portalsv1.EgressRule
	if gkeClusterEndpoint != "" {
		if _, gkeHost, gkePort, parseErr := parseGKEClusterEndpoint(gkeClusterEndpoint); parseErr == nil && gkeHost != "" {
			if gkePort == 0 || gkePort == 443 {
				httpsHosts = filterOutHostname(httpsHosts, gkeHost)
			}
			var ports *portalsv1.Ports
			if gkePort > 0 && gkePort != 443 {
				ports = &portalsv1.Ports{Numbers: []int32{gkePort}}
			}
			gkeCredentialRule = &portalsv1.EgressRule{
				Https: &portalsv1.HttpsRule{
					Hostnames: []string{gkeHost},
					Ports:     ports,
					Effects: &portalsv1.HttpRuleEffects{
						ReplaceHeaders: []*portalsv1.CredentialHeader{
							{
								Header:        gkeAccessTokenHeader,
								Prefix:        gkeAccessTokenPrefix,
								CredentialUri: servicePortalCredentialURIScheme + gkeAccessTokenCredentialName,
							},
						},
					},
				},
			}
		}
	}

	var credentialRule *portalsv1.EgressRule
	if modelCredential != nil {
		credentialHost := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(modelCredential.Host)), ".")
		isHTTP := strings.EqualFold(modelCredential.Protocol, "http")
		effectivePort := modelCredential.Port
		if effectivePort == 0 {
			if isHTTP {
				effectivePort = 80
			} else {
				effectivePort = 443
			}
		}
		// Remove exact duplicates on the same port from the plain allow lists so EgressPolicy.Validate() sees no ties.
		if effectivePort == 80 {
			httpHosts = filterOutHostname(httpHosts, credentialHost)
		}
		if effectivePort == 443 {
			httpsHosts = filterOutHostname(httpsHosts, credentialHost)
		}

		effects := &portalsv1.HttpRuleEffects{
			BackendUrl: strings.TrimSpace(options.ModelCacheBackendURL),
			ReplaceHeaders: []*portalsv1.CredentialHeader{
				{
					Header:        modelCredential.Header,
					Prefix:        modelCredential.Prefix,
					CredentialUri: servicePortalCredentialURIScheme + modelCredential.CredentialName,
				},
			},
		}
		var ports *portalsv1.Ports
		if modelCredential.Port > 0 {
			ports = &portalsv1.Ports{Numbers: []int32{modelCredential.Port}}
		}
		if isHTTP {
			credentialRule = &portalsv1.EgressRule{
				Http: &portalsv1.HttpRule{
					Hostnames: []string{credentialHost},
					Ports:     ports,
					Effects:   effects,
				},
			}
		} else {
			credentialRule = &portalsv1.EgressRule{
				Https: &portalsv1.HttpsRule{
					Hostnames: []string{credentialHost},
					Ports:     ports,
					Effects:   effects,
				},
			}
		}
	}

	mockRules, mockPatternsByPort := buildMockEgressRules(mockRoutes)
	if len(httpHosts) == 0 && len(httpsHosts) == 0 && len(cachingServicePortalRules) == 0 && gcpCredentialRule == nil && gcpMetadataRule == nil && gkeCredentialRule == nil && credentialRule == nil && len(mockRules) == 0 {
		return &portalsv1.EgressPolicy{}
	}
	var rules []*portalsv1.EgressRule
	appendRule := func(rule *portalsv1.EgressRule) {
		if filtered := filterRuleByMocks(rule, mockPatternsByPort); filtered != nil {
			rules = append(rules, filtered)
		}
	}
	if len(httpHosts) > 0 {
		appendRule(&portalsv1.EgressRule{Http: &portalsv1.HttpRule{Hostnames: httpHosts}})
	}
	if len(httpsHosts) > 0 {
		appendRule(&portalsv1.EgressRule{Https: &portalsv1.HttpsRule{Hostnames: httpsHosts}})
	}
	for _, cachingRule := range cachingServicePortalRules {
		appendRule(cachingRule)
	}
	appendRule(gcpCredentialRule)
	appendRule(gcpMetadataRule)
	appendRule(gkeCredentialRule)
	appendRule(credentialRule)
	rules = append(rules, mockRules...)
	return &portalsv1.EgressPolicy{
		Rules: rules,
	}
}

func buildMockEgressRules(mockRoutes []servicePortalMockRoute) ([]*portalsv1.EgressRule, map[int32][]string) {
	if len(mockRoutes) == 0 {
		return nil, nil
	}
	var mockRules []*portalsv1.EgressRule
	patternsByPort := make(map[int32][]string)
	for _, route := range mockRoutes {
		if len(route.hostnames) == 0 || strings.TrimSpace(route.backendURL) == "" {
			continue
		}
		isHTTP := route.protocol == v1alpha1.MockProtocolHTTP
		defaultPort := mockRouteEffectivePort(isHTTP, 0)
		effectivePort := mockRouteEffectivePort(isHTTP, route.port)
		patternsByPort[effectivePort] = append(patternsByPort[effectivePort], route.hostnames...)
		var ports *portalsv1.Ports
		if effectivePort != defaultPort {
			ports = &portalsv1.Ports{Numbers: []int32{effectivePort}}
		}
		effects := &portalsv1.HttpRuleEffects{BackendUrl: strings.TrimSpace(route.backendURL)}
		if isHTTP {
			mockRules = append(mockRules, &portalsv1.EgressRule{Http: &portalsv1.HttpRule{Hostnames: append([]string(nil), route.hostnames...), Ports: ports, Effects: effects}})
		} else {
			mockRules = append(mockRules, &portalsv1.EgressRule{Https: &portalsv1.HttpsRule{Hostnames: append([]string(nil), route.hostnames...), Ports: ports, Effects: effects}})
		}
	}
	return mockRules, patternsByPort
}

// filterRuleByMocks strips hostnames overridden by mock rules on matching ports from an existing
// allow, caching, credential, or metadata rule so EgressPolicy.Validate sees no ties and mocks cannot leak.
func filterRuleByMocks(rule *portalsv1.EgressRule, mockPatternsByPort map[int32][]string) *portalsv1.EgressRule {
	if rule == nil || len(mockPatternsByPort) == 0 {
		return rule
	}
	var hosts *[]string
	var ports []int32
	defaultPort := int32(443)
	if httpRule := rule.GetHttp(); httpRule != nil {
		hosts, ports, defaultPort = &httpRule.Hostnames, httpRule.GetPorts().GetNumbers(), 80
	} else if httpsRule := rule.GetHttps(); httpsRule != nil {
		hosts, ports = &httpsRule.Hostnames, httpsRule.GetPorts().GetNumbers()
	} else {
		return rule
	}
	if len(ports) == 0 {
		ports = []int32{defaultPort}
	}
	for _, port := range ports {
		*hosts = filterOutMockOverriddenHosts(*hosts, mockPatternsByPort[port])
	}
	if len(*hosts) == 0 {
		return nil
	}
	return rule
}

func mockPatternCoversHost(mockPattern, host string) bool {
	if mockPattern == host {
		return true
	}
	suffix, ok := strings.CutPrefix(mockPattern, "*.")
	if !ok {
		return false
	}
	prefix, matched := strings.CutSuffix(host, "."+suffix)
	return matched && prefix != "" && !strings.Contains(prefix, ".")
}

// filterOutMockOverriddenHosts removes hosts equal to or covered by a mock wildcard pattern
// so EgressPolicy.Validate sees no ties and allow/credential rules cannot bypass mocks.
func filterOutMockOverriddenHosts(hosts, mockPatterns []string) []string {
	if len(hosts) == 0 || len(mockPatterns) == 0 {
		return hosts
	}
	var filtered []string
	for _, host := range hosts {
		normalized := normalizeServicePortalHost(host)
		if !slices.ContainsFunc(mockPatterns, func(pattern string) bool { return mockPatternCoversHost(pattern, normalized) }) {
			filtered = append(filtered, host)
		}
	}
	return filtered
}

func isGKELocationWildcardHost(normalizedHost string) bool {
	location, ok := strings.CutPrefix(normalizedHost, "*.")
	if !ok {
		return false
	}
	location, ok = strings.CutSuffix(location, ".gke.goog")
	return ok && location != "" && !strings.ContainsAny(location, ".*")
}

func filterOutHostname(hosts []string, target string) []string {
	if len(hosts) == 0 {
		return nil
	}
	var filtered []string
	for _, host := range hosts {
		normalized := strings.TrimSuffix(strings.ToLower(strings.TrimSpace(host)), ".")
		if normalized == target {
			continue
		}
		filtered = append(filtered, host)
	}
	return filtered
}

func isValidHTTPHeaderValue(value string) bool {
	for i := 0; i < len(value); i++ {
		character := value[i]
		if character != '\t' && (character < ' ' || character == 0x7f) {
			return false
		}
	}
	return true
}

func redactSecrets(message string, secrets map[string][]byte) string {
	for _, secretBytes := range secrets {
		if len(secretBytes) == 0 {
			continue
		}
		message = strings.ReplaceAll(message, string(secretBytes), "[REDACTED]")
	}
	return message
}

func redactPortalSecrets(message string, secrets map[string]*portalsv1.Secret) string {
	for _, secret := range secrets {
		secretBytes := secret.GetValue()
		if len(secretBytes) == 0 {
			continue
		}
		message = strings.ReplaceAll(message, string(secretBytes), "[REDACTED]")
	}
	return message
}

func (r *RunReconciler) readControllerModelCredential(
	ctx context.Context,
	credential ServicePortalModelCredential,
) ([]byte, bool, error) {
	return readModelCredentialFromSecret(ctx, r.uncachedReader(), r.controllerNamespace(), credential)
}

func readModelCredentialFromSecret(
	ctx context.Context,
	reader client.Reader,
	namespace string,
	credential ServicePortalModelCredential,
) ([]byte, bool, error) {
	var secret corev1.Secret
	err := reader.Get(ctx, types.NamespacedName{
		Namespace: namespace,
		Name:      DefaultModelCredentialsSecretName,
	}, &secret)
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("failed to read model credential secret %s/%s for host %q header %q: %w",
			namespace, DefaultModelCredentialsSecretName, credential.Host, credential.Header, err)
	}
	rawValue, ok := secret.Data[credential.SecretKey]
	if !ok {
		return nil, false, nil
	}
	trimmed := strings.TrimSpace(string(rawValue))
	if trimmed == "" {
		return nil, false, nil
	}
	if !isValidHTTPHeaderValue(trimmed) {
		return nil, false, fmt.Errorf("invalid model credential in secret %s/%s key %q for host %q header %q: value contains invalid HTTP header characters",
			namespace, DefaultModelCredentialsSecretName, credential.SecretKey, credential.Host, credential.Header)
	}
	return []byte(trimmed), true, nil
}

func (r *RunReconciler) mintGCPAccessToken(ctx context.Context, projectID string) (*portalsv1.Secret, error) {
	trimmedProjectID := strings.TrimSpace(projectID)
	if trimmedProjectID == "" {
		return nil, fmt.Errorf("failed to mint gcp access token for host %q header %q: task has no assigned gcp project", gcpAccessTokenHost, gcpAccessTokenHeader)
	}
	minter, err := r.gcpAccessTokenMinter(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to create gcp access token minter for project %q host %q header %q: %s", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader, redactGCPTokens(err.Error()))
	}
	token, err := minter.MintAccessToken(ctx, trimmedProjectID)
	if err != nil {
		return nil, fmt.Errorf("failed to mint gcp access token for project %q host %q header %q: %s", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader, redactGCPTokens(err.Error()))
	}
	trimmed := strings.TrimSpace(token.AccessToken)
	if trimmed == "" {
		return nil, fmt.Errorf("failed to mint gcp access token for project %q host %q header %q: token is empty", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader)
	}
	if !isValidHTTPHeaderValue(trimmed) {
		return nil, fmt.Errorf("invalid gcp access token for project %q host %q header %q: value contains invalid HTTP header characters", trimmedProjectID, gcpAccessTokenHost, gcpAccessTokenHeader)
	}
	expiresAt := token.ExpiresAt
	if expiresAt.IsZero() {
		expiresAt = r.now().Add(defaultGCPAccessTokenLifetime)
	}
	return &portalsv1.Secret{
		Value: []byte(trimmed),
		Metadata: &portalsv1.SecretMetadata{
			ExpiresAt: timestamppb.New(expiresAt.UTC()),
		},
	}, nil
}

func (r *RunReconciler) resolveGCPProjectNumber(ctx context.Context, projectID, knownProjectNumber string) (string, error) {
	trimmedProjectID := strings.TrimSpace(projectID)
	if trimmedProjectID == "" {
		return "", fmt.Errorf("failed to resolve gcp project number: task has no assigned gcp project")
	}
	if projectNumber := strings.TrimSpace(knownProjectNumber); projectNumber != "" {
		if !isValidGCPProjectNumber(projectNumber) {
			return "", fmt.Errorf("invalid gcp project number %q for project %q: expected non-empty ASCII digits", projectNumber, trimmedProjectID)
		}
		return projectNumber, nil
	}

	resolver, err := r.gcpProjectResolver(ctx)
	if err != nil {
		return "", fmt.Errorf("failed to create gcp project resolver for project %q: %s", trimmedProjectID, redactGCPTokens(err.Error()))
	}
	rawProjectNumber, err := resolver.ResolveProjectNumber(ctx, trimmedProjectID)
	if err != nil {
		return "", fmt.Errorf("failed to resolve gcp project number for project %q: %s", trimmedProjectID, redactGCPTokens(err.Error()))
	}
	projectNumber := strings.TrimSpace(rawProjectNumber)
	if !isValidGCPProjectNumber(projectNumber) {
		return "", fmt.Errorf("invalid gcp project number %q for project %q: expected non-empty ASCII digits", projectNumber, trimmedProjectID)
	}
	return projectNumber, nil
}

func clonePortalSecret(secret *portalsv1.Secret) *portalsv1.Secret {
	if secret == nil {
		return nil
	}
	cloned := &portalsv1.Secret{
		Value: append([]byte(nil), secret.GetValue()...),
	}
	if metadata := secret.GetMetadata(); metadata != nil {
		clonedMetadata := &portalsv1.SecretMetadata{}
		if expiresAt := metadata.GetExpiresAt(); expiresAt != nil {
			clonedMetadata.ExpiresAt = timestamppb.New(expiresAt.AsTime())
		}
		if len(metadata.GetAnnotations()) > 0 {
			clonedMetadata.Annotations = make(map[string]string, len(metadata.GetAnnotations()))
			for key, value := range metadata.GetAnnotations() {
				clonedMetadata.Annotations[key] = value
			}
		}
		cloned.Metadata = clonedMetadata
	}
	return cloned
}

func (r *RunReconciler) prepareServicePortalBinding(
	ctx context.Context,
	run *v1alpha1.Run,
	subject string,
	options ServicePortalOptions,
	requiredResources []v1alpha1.ManifestResource,
	leased *leasedSandboxResources,
) (*portalsv1.EgressPolicy, map[string]*portalsv1.Secret, *ServicePortalModelCredential, error) {
	activeModelCredential, secrets, err := r.resolveServicePortalModelCredential(ctx, run, options)
	if err != nil {
		return nil, nil, activeModelCredential, err
	}

	var leasedResources leasedSandboxResources
	if leased != nil {
		leasedResources = *leased
	}

	var bound leasedSandboxResources
	var mintedGCPToken *portalsv1.Secret
	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGCPProject) {
		gcpProject := strings.TrimSpace(leasedResources.gcpProject)
		if gcpProject == "" {
			return nil, nil, activeModelCredential, fmt.Errorf("failed to mint gcp access token for %s: no assigned gcp project", subject)
		}
		accessTokenSecret, err := r.mintGCPAccessToken(ctx, gcpProject)
		if err != nil {
			return nil, nil, activeModelCredential, err
		}
		gcpProjectNumber, err := r.resolveGCPProjectNumber(ctx, gcpProject, leasedResources.gcpProjectNumber)
		if err != nil {
			return nil, nil, activeModelCredential, err
		}
		if secrets == nil {
			secrets = make(map[string]*portalsv1.Secret, 2)
		}
		secrets[gcpAccessTokenCredentialName] = accessTokenSecret
		bound.gcpProject = gcpProject
		bound.gcpProjectNumber = gcpProjectNumber
		mintedGCPToken = accessTokenSecret
	}

	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGKECluster) {
		gkeCluster := strings.TrimSpace(leasedResources.gkeCluster)
		gkeClusterEndpoint := strings.TrimSpace(leasedResources.gkeClusterEndpoint)
		if gkeCluster == "" || gkeClusterEndpoint == "" {
			return nil, nil, activeModelCredential, fmt.Errorf("failed to mint gke access token for %s: no assigned gke cluster", subject)
		}
		entry, parseErr := ParseGKEClusterPoolEntry(gkeCluster)
		if parseErr != nil {
			return nil, nil, activeModelCredential, fmt.Errorf("failed to parse assigned gke cluster for %s: %w", subject, parseErr)
		}
		var gkeToken *portalsv1.Secret
		if bound.gcpProject != "" && bound.gcpProject == entry.Project {
			gkeToken = clonePortalSecret(mintedGCPToken)
		} else {
			gkeToken, err = r.mintGCPAccessToken(ctx, entry.Project)
			if err != nil {
				return nil, nil, activeModelCredential, err
			}
		}
		if secrets == nil {
			secrets = make(map[string]*portalsv1.Secret, 1)
		}
		secrets[gkeAccessTokenCredentialName] = gkeToken
		bound.gkeCluster = gkeCluster
		bound.gkeClusterEndpoint = gkeClusterEndpoint
	}

	bound.mockRoutes = leasedResources.mockRoutes
	r.cfgMu.RLock()
	configuredImageRegistry := r.Config.ImageRegistry
	r.cfgMu.RUnlock()
	policy := buildServicePortalEgressPolicy(withConfiguredImageRegistryHost(options, configuredImageRegistry), run, activeModelCredential, &bound)
	return policy, secrets, activeModelCredential, nil
}

func (r *RunReconciler) servicePortalPolicyForPrebuild(run *v1alpha1.Run) *portalsv1.EgressPolicy {
	r.cfgMu.RLock()
	servicePortal := r.Config.ServicePortal
	configuredImageRegistry := r.Config.ImageRegistry
	r.cfgMu.RUnlock()
	return buildServicePortalEgressPolicy(withConfiguredImageRegistryHost(servicePortal, configuredImageRegistry), run, nil, nil)
}

func withConfiguredImageRegistryHost(options ServicePortalOptions, imageRegistry string) ServicePortalOptions {
	host := imageRegistryHostname(imageRegistry)
	if host == "" {
		return options
	}
	cloned := options
	cloned.AllowedHosts = append(slices.Clone(options.AllowedHosts), host)
	return cloned
}

func (r *RunReconciler) resolveServicePortalModelCredential(
	ctx context.Context,
	run *v1alpha1.Run,
	options ServicePortalOptions,
) (*ServicePortalModelCredential, map[string]*portalsv1.Secret, error) {
	credential, hasCredential, err := ModelCredentialForModel(run.Spec.Model, options.ModelBaseURL)
	if err != nil {
		return nil, nil, err
	}
	if !hasCredential {
		return nil, nil, nil
	}
	if strings.TrimSpace(options.ModelCacheBackendURL) != "" {
		runName := strings.TrimSpace(run.Name)
		if runName == "" {
			return &credential, nil, fmt.Errorf("cannot build service portal model cache token for host %q header %q: run name is empty", credential.Host, credential.Header)
		}
		runToken := modelcache.FormatRunToken(runName)
		if !isValidHTTPHeaderValue(runToken) {
			return &credential, nil, fmt.Errorf("invalid service portal model cache token for host %q header %q: value contains invalid HTTP header characters", credential.Host, credential.Header)
		}
		return &credential, map[string]*portalsv1.Secret{
			credential.CredentialName: {Value: []byte(runToken)},
		}, nil
	}
	secretValue, found, err := r.readControllerModelCredential(ctx, credential)
	if err != nil {
		return &credential, nil, err
	}
	if !found {
		return nil, nil, nil
	}
	return &credential, map[string]*portalsv1.Secret{
		credential.CredentialName: {Value: secretValue},
	}, nil
}

func (r *RunReconciler) servicePortalPolicy() *portalsv1.EgressPolicy {
	r.cfgMu.RLock()
	servicePortal := r.Config.ServicePortal
	r.cfgMu.RUnlock()
	return buildServicePortalEgressPolicy(servicePortal, nil, nil, nil)
}

// ServicePortalModelBaseURL returns the active servicePortalModelBaseURL override.
func (r *RunReconciler) ServicePortalModelBaseURL() string {
	return r.servicePortalModelBaseURL()
}

func (r *RunReconciler) servicePortalModelBaseURL() string {
	r.cfgMu.RLock()
	modelBaseURL := r.Config.ServicePortal.ModelBaseURL
	r.cfgMu.RUnlock()
	return modelBaseURL
}

func (r *RunReconciler) bindServicePortalPolicy(
	ctx context.Context,
	podUID string,
	policy *portalsv1.EgressPolicy,
	secrets map[string]*portalsv1.Secret,
	modelCredential *ServicePortalModelCredential,
) error {
	if policy == nil {
		policy = r.servicePortalPolicy()
	}
	request := &portalsv1.BindRequest{
		PodUid:  podUID,
		Policy:  policy,
		Secrets: secrets,
		Wait:    true,
	}
	if err := r.ServicePortalClient.Bind(ctx, request); err != nil {
		message := redactPortalSecrets(err.Error(), secrets)
		if modelCredential != nil {
			return fmt.Errorf("service portal bind failed for host %q header %q: %s", modelCredential.Host, modelCredential.Header, message)
		}
		return fmt.Errorf("service portal bind failed: %s", message)
	}
	return nil
}

func (r *RunReconciler) servicePortalBindTimeout() time.Duration {
	if r.ServicePortalBindTimeout > 0 {
		return r.ServicePortalBindTimeout
	}
	return DefaultServicePortalBindTimeout
}

func (r *RunReconciler) servicePortalTokenRefreshLeadTime() time.Duration {
	if r.ServicePortalTokenRefreshLeadTime > 0 {
		return r.ServicePortalTokenRefreshLeadTime
	}
	return defaultServicePortalTokenRefreshLeadTime
}

func requiredServicePortalOAuthSecretNames(requiredResources []v1alpha1.ManifestResource) []string {
	var names []string
	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGCPProject) {
		names = append(names, gcpAccessTokenCredentialName)
	}
	if resourcesRequire(requiredResources, v1alpha1.ResourceTypeGKECluster) {
		names = append(names, gkeAccessTokenCredentialName)
	}
	return names
}

func taskRequiredServicePortalOAuthSecretNames(manifestTask *v1alpha1.ManifestEval) []string {
	if manifestTask == nil {
		return nil
	}
	return requiredServicePortalOAuthSecretNames(manifestTask.Resources)
}

func earliestSecretMetadataExpiresAt(
	metadata map[string]*portalsv1.SecretMetadata,
	secretNames []string,
) (time.Time, bool) {
	if len(secretNames) == 0 {
		return time.Time{}, false
	}
	var earliest time.Time
	for _, name := range secretNames {
		secretMetadata, ok := metadata[name]
		if !ok || secretMetadata == nil || secretMetadata.GetExpiresAt() == nil {
			return time.Time{}, false
		}
		expiresAt := secretMetadata.GetExpiresAt().AsTime()
		if expiresAt.IsZero() {
			return time.Time{}, false
		}
		if earliest.IsZero() || expiresAt.Before(earliest) {
			earliest = expiresAt
		}
	}
	return earliest, !earliest.IsZero()
}

func earliestBoundSecretExpiresAt(
	secrets map[string]*portalsv1.Secret,
	secretNames []string,
) (time.Time, bool) {
	if len(secretNames) == 0 {
		return time.Time{}, false
	}
	var earliest time.Time
	for _, name := range secretNames {
		secret, ok := secrets[name]
		if !ok || secret == nil || secret.GetMetadata() == nil || secret.GetMetadata().GetExpiresAt() == nil {
			return time.Time{}, false
		}
		expiresAt := secret.GetMetadata().GetExpiresAt().AsTime()
		if expiresAt.IsZero() {
			return time.Time{}, false
		}
		if earliest.IsZero() || expiresAt.Before(earliest) {
			earliest = expiresAt
		}
	}
	return earliest, !earliest.IsZero()
}

// needsServicePortalTokenRefresh reports whether a pod's short-lived OAuth2 secret is missing
// expiration metadata or is within leadTime of expiring.
func needsServicePortalTokenRefresh(
	expiresAt time.Time,
	now time.Time,
	leadTime time.Duration,
) bool {
	if expiresAt.IsZero() {
		return true
	}
	return !now.Before(expiresAt.Add(-leadTime))
}

func servicePortalTokenRefreshDelay(
	expiresAt time.Time,
	now time.Time,
	leadTime time.Duration,
) (time.Duration, bool) {
	if expiresAt.IsZero() {
		return 0, false
	}
	remaining := expiresAt.Add(-leadTime).Sub(now)
	if remaining <= 0 {
		remaining = time.Second
	}
	return remaining, true
}

// servicePortalPolicyMatchesMockRoutes verifies that every desired mock route
// (protocol, effective port, hostname) is present in policy with its current BackendUrl
// so companion mock PodIP changes trigger a clean re-bind.
func servicePortalPolicyMatchesMockRoutes(policy *portalsv1.EgressPolicy, mockRoutes []servicePortalMockRoute) bool {
	if policy == nil {
		return false
	}
	for _, route := range mockRoutes {
		isHTTP := route.protocol == v1alpha1.MockProtocolHTTP
		defaultPort, effectivePort := mockRouteEffectivePort(isHTTP, 0), mockRouteEffectivePort(isHTTP, route.port)
		for _, hostname := range route.hostnames {
			if !slices.ContainsFunc(policy.GetRules(), func(rule *portalsv1.EgressRule) bool {
				httpRule, httpsRule := rule.GetHttp(), rule.GetHttps()
				if (isHTTP && httpRule == nil) || (!isHTTP && httpsRule == nil) {
					return false
				}
				hostnames, ports, backendURL := httpsRule.GetHostnames(), httpsRule.GetPorts().GetNumbers(), httpsRule.GetEffects().GetBackendUrl()
				if isHTTP {
					hostnames, ports, backendURL = httpRule.GetHostnames(), httpRule.GetPorts().GetNumbers(), httpRule.GetEffects().GetBackendUrl()
				}
				portMatch := (len(ports) == 0 && effectivePort == defaultPort) || slices.Contains(ports, effectivePort)
				return portMatch && backendURL == route.backendURL && slices.Contains(hostnames, hostname)
			}) {
				return false
			}
		}
	}
	return true
}

func (r *RunReconciler) inspectServicePortalMockBinding(
	ctx context.Context,
	run *v1alpha1.Run,
	podUID string,
	expectedPolicy *portalsv1.EgressPolicy,
) (bool, error) {
	getContext, getCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	defer getCancel()
	response, err := r.ServicePortalClient.Get(getContext, podUID)
	if err != nil {
		return false, fmt.Errorf("service portal get failed: %w", err)
	}
	if response == nil || !response.GetBound() || response.GetPolicy() == nil {
		return true, nil
	}
	return !proto.Equal(response.GetPolicy(), expectedPolicy), nil
}

func (r *RunReconciler) inspectServicePortalBinding(
	ctx context.Context,
	run *v1alpha1.Run,
	podUID string,
	requiredSecretNames []string,
	mockRoutes []servicePortalMockRoute,
) (time.Time, bool, error) {
	if len(requiredSecretNames) == 0 && len(mockRoutes) == 0 {
		return time.Time{}, false, nil
	}
	getContext, getCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	defer getCancel()
	response, err := r.ServicePortalClient.Get(getContext, podUID)
	if err != nil {
		return time.Time{}, false, fmt.Errorf("service portal get failed: %w", err)
	}
	if response == nil || !response.GetBound() {
		return time.Time{}, true, nil
	}
	if len(mockRoutes) > 0 && !servicePortalPolicyMatchesMockRoutes(response.GetPolicy(), mockRoutes) {
		return time.Time{}, true, nil
	}
	if len(requiredSecretNames) == 0 {
		return time.Time{}, false, nil
	}
	earliestExpiresAt, ok := earliestSecretMetadataExpiresAt(response.GetSecretMetadata(), requiredSecretNames)
	if !ok {
		return time.Time{}, true, nil
	}
	if needsServicePortalTokenRefresh(earliestExpiresAt, r.now(), r.servicePortalTokenRefreshLeadTime()) {
		return earliestExpiresAt, true, nil
	}
	return earliestExpiresAt, false, nil
}

func (r *RunReconciler) isServicePortalPolicyPresent(
	ctx context.Context,
	run *v1alpha1.Run,
	podUID string,
) (bool, error) {
	getContext, getCancel := r.stepContext(ctx, run.Status.ExecutionDeadline, r.servicePortalBindTimeout())
	defer getCancel()
	response, err := r.ServicePortalClient.Get(getContext, podUID)
	if err != nil {
		return false, fmt.Errorf("service portal get failed: %w", err)
	}
	return response != nil && response.GetBound(), nil
}

// isServicePortalPodBound reports whether the given pod UID matches the CRD-persisted bound pod UID.
func isServicePortalPodBound(boundPodUID string, pod *corev1.Pod) bool {
	return pod != nil && pod.UID != "" && boundPodUID == string(pod.UID)
}

// isPodReadyForServicePortalBind reports whether the pod has a UID and has been scheduled
// to a node. service-portal-controller resolves pods by Spec.NodeName and portal-node-agent
// supports pre-binding by pod UID before RunPodSandbox / PodIP assignment, allowing policies
// to be synced before init containers (such as checkout-repo) execute.
func isPodReadyForServicePortalBind(pod *corev1.Pod) bool {
	return pod != nil && pod.UID != "" && pod.Spec.NodeName != ""
}
