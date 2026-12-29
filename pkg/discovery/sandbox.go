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

package discovery

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash"
	"maps"
	"regexp"
	"slices"
	"strconv"
	"strings"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/buildkitcache"
	"github.com/gke-labs/eval-runner/pkg/kindbootstrap"
	"github.com/gke-labs/eval-runner/pkg/pki"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/utils/ptr"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

const (
	// DefaultSandboxNamespace is the namespace where sandboxes run.
	DefaultSandboxNamespace = "eval-runner-sandbox"

	// DefaultControllerNamespace is the namespace where eval-runner controller runs.
	DefaultControllerNamespace = "eval-runner"

	// SandboxdImage is the pinned image containing the sandboxd binary.
	SandboxdImage = "gcr.io/justinsb-knotai-dev/sandboxd:0d9e0d2@sha256:01efbe0c568ec76e73e0c1c9337a77f61f8b45e2b06efb39ec256c568d782609"

	// SandboxdRESTPort is the port on which sandboxd serves its REST FilesystemService API.
	// It avoids common application ports like 8080 so eval workloads (such as web servers
	// under test) can bind them freely, while staying below the Linux ephemeral port range
	// (32768-60999).
	SandboxdRESTPort = 28080

	// SandboxdGRPCPort is the port on which sandboxd serves its gRPC ProcessService API.
	SandboxdGRPCPort = 9090

	// SandboxdHealthPort is the plaintext port on which sandboxd serves GET /v1/health.
	SandboxdHealthPort = 8081

	// GitCheckoutImage is the pinned image used to checkout repositories in sandbox evals.
	GitCheckoutImage = "alpine/git:v2.47.2"

	// DiscoveryImage is the pinned fallback image used for discovery sandboxes when no override image is configured.
	DiscoveryImage = "alpine/git:v2.47.2"

	// DiscoveryContainerName is the container name in the discovery sandbox.
	DiscoveryContainerName = "agent"

	// EvalContainerName is the container name for the evaluated eval in the eval sandbox.
	EvalContainerName = DiscoveryContainerName

	// SandboxdInitContainerName is the init container name that injects sandboxd.
	SandboxdInitContainerName = "install-sandboxd"

	// RepoCheckoutInitContainerName is the init container name that checks out the repository.
	RepoCheckoutInitContainerName = "checkout-repo"

	// DefaultRepositoryCloneRetrySeconds is the default retry window in seconds for repository clone attempts in eval, evalSet, and prebuild sandboxes.
	DefaultRepositoryCloneRetrySeconds = 60

	// DefaultRepositoryCloneMinAttempts is the minimum number of attempts for transient repository clone failures before giving up.
	DefaultRepositoryCloneMinAttempts = 3

	// LabelRunName tracks the name of the Run that owns the sandbox.
	LabelRunName = "evalrunner.gke-labs.dev/run-name"

	// LabelRunNamespace tracks the namespace of the Run.
	LabelRunNamespace = "evalrunner.gke-labs.dev/run-namespace"

	// LabelRunUID tracks the UID of the Run for garbage collection.
	LabelRunUID = "evalrunner.gke-labs.dev/run-uid"

	// LabelRole indicates the role of the sandbox.
	LabelRole = "evalrunner.gke-labs.dev/role"

	// LabelSandbox indicates whether the pod is a sandbox managed by eval-runner.
	LabelSandbox = "evalrunner.gke-labs.dev/sandbox"

	// RoleDiscovery is the role value for discovery sandboxes.
	RoleDiscovery = "discovery"

	// RoleSample is the role value for sample execution sandboxes.
	RoleSample = "sample"

	// RolePrebuild is the role value for manifest prebuild sandboxes.
	RolePrebuild = "prebuild"

	// RoleEvalSet is the role value for reusable warm evalSet sandboxes.
	RoleEvalSet = "evalset"

	// RoleEvalSetMock is the role value for isolated companion mock sandboxes owned by warm evalSet sandboxes.
	RoleEvalSetMock = "evalset-mock"

	// EvalSetMockContainerName is the container name used in companion mock sandboxes.
	EvalSetMockContainerName = "mock"

	// RoleGitMirror is the role value for the controller-managed PVC-backed git-mirror sandbox.
	RoleGitMirror               = "git-mirror"
	DefaultGitMirrorSandboxName = "git-mirror"
	DefaultGitMirrorMountPath   = "/mirrors"
	DefaultGitMirrorStorageSize = "20Gi"

	// DefaultSampleRunnerImage is the default image used for sample sandboxes.
	DefaultSampleRunnerImage = "sample-runner:latest"

	// AnnotationEvalID tracks the original eval ID on the sandbox.
	AnnotationEvalID = "evalrunner.gke-labs.dev/eval-id"

	// AnnotationPrebuildName tracks the manifest prebuild name on a prebuild sandbox.
	AnnotationPrebuildName = "evalrunner.gke-labs.dev/prebuild-name"

	// AnnotationEvalSetName tracks the manifest evalSet name on a warm evalSet sandbox.
	AnnotationEvalSetName = "evalrunner.gke-labs.dev/eval-set-name"

	// AnnotationEvalSetMockName tracks the manifest mock service name on a companion mock sandbox.
	AnnotationEvalSetMockName = "evalrunner.gke-labs.dev/eval-set-mock-name"

	// AnnotationEvalSetSandboxID tracks the pool sandbox identifier on a warm evalSet sandbox.
	AnnotationEvalSetSandboxID = "evalrunner.gke-labs.dev/eval-set-sandbox-id"

	// AnnotationEvalSetFingerprint tracks the deterministic compatibility fingerprint of a warm evalSet sandbox.
	AnnotationEvalSetFingerprint = "evalrunner.gke-labs.dev/eval-set-fingerprint"

	// LabelEvalSetParked marks an unclaimed warm evalSet sandbox parked for cross-Run reuse.
	LabelEvalSetParked = "evalrunner.gke-labs.dev/eval-set-parked"

	// AnnotationEvalSetIdleSince tracks the RFC3339Nano timestamp when a warm evalSet sandbox was parked.
	AnnotationEvalSetIdleSince = "evalrunner.gke-labs.dev/eval-set-idle-since"

	// AnnotationControllerInstance tracks the controller instance that created the sandbox.
	AnnotationControllerInstance = "evalrunner.gke-labs.dev/controller-instance"

	// AnnotationEvalAttempt tracks the attempt number (restarts count) of the eval when the sandbox was created.
	AnnotationEvalAttempt = "evalrunner.gke-labs.dev/eval-attempt"

	// AnnotationModelCacheMode optionally overrides the cluster-wide model cache mode
	// ("off", "record", or "replay") for an individual Run and its child Sessions.
	AnnotationModelCacheMode = "evalrunner.gke-labs.dev/model-cache-mode"

	// LabelServicePortalIntercept is the pod label opting the sandbox into NRI service portal interception.
	LabelServicePortalIntercept = "service-portal.gke.io/intercept"

	// ServicePortalCACertificatePath is the container path where service-portal-nri-plugin
	// mounts the node's interception CA certificate inside intercepted containers.
	ServicePortalCACertificatePath = "/etc/service-portal/ca/tls.crt"

	// PlaceholderModelCredential is a recognisable, non-functional placeholder string injected
	// as a plain literal value into sample-runner pods so evaluation SDKs construct and send model
	// requests normally without hanging. Authentic credentials belong exclusively to the controller
	// and service portals, and are never mounted into task pods. When a service portal is deployed,
	// it swaps the placeholder for authentic credentials on egress. Without a service portal, the
	// upstream provider promptly rejects the placeholder with an authentication error.
	PlaceholderModelCredential = "placeholder-model-credential"

	// KindNodeSelectorLabel is the node label and taint key selecting dedicated nodes for DinD (docker and kind-cluster) sandboxes.
	KindNodeSelectorLabel = "eval-runner.gke-labs.dev/kind"

	// DockerInDockerContainerName is the sidecar container name providing Docker for docker and kind-cluster evals.
	DockerInDockerContainerName = "dind"

	// DockerInDockerImage is the pinned Docker-in-Docker sidecar image for docker and kind-cluster evals.
	DockerInDockerImage = "docker:27-dind"

	// DockerInDockerPort is the plaintext Docker daemon TCP port exposed by the dind sidecar on loopback.
	DockerInDockerPort int32 = 2375

	// DockerInDockerHost is the DOCKER_HOST value injected into docker and kind-cluster eval containers.
	DockerInDockerHost = "tcp://127.0.0.1:2375"

	// DindRuncInitContainerName is the init container name that installs the dind-runc CA wrapper binary.
	DindRuncInitContainerName = "install-dind-runc"

	// DindRuncVolumeName is the emptyDir volume name sharing the installed dind-runc wrapper with the dind sidecar.
	DindRuncVolumeName = "dind-runc"

	// DindRuncMountPath is the directory where the dind-runc wrapper binary is installed and mounted as runc.
	DindRuncMountPath = "/dind-runc-bin"

	// DindRuncPathEnvironmentValue prepends DindRuncMountPath to PATH on the dind sidecar so dockerd and BuildKit resolve runc to /dind-runc-bin/runc.
	DindRuncPathEnvironmentValue = DindRuncMountPath + ":/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

	// EvalImageRegistryEnvironmentVariable is the environment variable injected into task
	// sandboxes pointing at the in-cluster OCI registry service portal hostname when enabled.
	EvalImageRegistryEnvironmentVariable = "EVAL_IMAGE_REGISTRY"

	// EvalImagesEnvironmentVariable is the environment variable injected into eval and evalSet
	// sandboxes carrying a JSON map of declared Manifest.Images names to their built registry references.
	EvalImagesEnvironmentVariable = "EVAL_IMAGES"

	// EvalPrebuildInputHashEnvironmentVariable is the environment variable injected into prebuild
	// and dependent eval/evalSet sandboxes carrying the deterministic SHA-256 tree hash of files
	// matching ManifestPrebuild.Paths.
	EvalPrebuildInputHashEnvironmentVariable = "EVAL_PREBUILD_INPUT_HASH"

	// EvalModelEnvironmentVariable is the environment variable injected into eval and evalSet
	// sandboxes carrying Run.spec.model when set.
	EvalModelEnvironmentVariable = "EVAL_MODEL"

	// EvalOutDirectoryEnvironmentVariable is the environment variable injected into eval and evalSet
	// sandboxes pointing at the canonical mounted output directory (/out).
	EvalOutDirectoryEnvironmentVariable = "EVAL_OUT_DIR"

	// DefaultDockerInDockerCPURequest is the default CPU request for the dind sidecar container.
	DefaultDockerInDockerCPURequest = "2"

	// DefaultDockerInDockerMemoryRequest is the default memory request for the dind sidecar container.
	DefaultDockerInDockerMemoryRequest = "4Gi"

	// DefaultDockerInDockerEphemeralStorageRequest is the default ephemeral-storage request for the dind sidecar container.
	DefaultDockerInDockerEphemeralStorageRequest = "20Gi"

	// DefaultDockerInDockerCPULimit is the default CPU limit for the dind sidecar container.
	DefaultDockerInDockerCPULimit = "4"

	// DefaultDockerInDockerMemoryLimit is the default memory limit for the dind sidecar container.
	DefaultDockerInDockerMemoryLimit = "8Gi"

	// DefaultDockerInDockerStorageSize is the default size for generic ephemeral block volumes
	// backing /var/lib/docker when DindStorageClass is configured.
	DefaultDockerInDockerStorageSize = "50Gi"

	// DockerInDockerDataVolumeName is the generic ephemeral block volume name backing /var/lib/docker.
	DockerInDockerDataVolumeName = "docker-data"

	// DockerInDockerDataDevicePath is the raw block device path exposed inside the dind sidecar.
	DockerInDockerDataDevicePath = "/dev/docker-data"

	// GKEKubeconfigVolumeName is the emptyDir volume name holding the rendered GKE kubeconfig.
	GKEKubeconfigVolumeName = "gke-kubeconfig"

	// GKEKubeconfigDirectory is the mount directory for the read-only GKE kubeconfig inside task containers.
	GKEKubeconfigDirectory = "/var/run/eval-runner/kubeconfig"

	// GKEKubeconfigPath is the KUBECONFIG path mounted read-only inside gke-cluster task containers.
	GKEKubeconfigPath = "/var/run/eval-runner/kubeconfig/config"

	// GKEAccessTokenPlaceholder is the non-secret Bearer token written into the sandbox kubeconfig;
	// the service portal replaces it on egress with a short-lived impersonated OAuth2 access token.
	GKEAccessTokenPlaceholder = "service-portal-placeholder"

	// SandboxWorkspaceRoot is the internal scratch directory mounted into eval, prebuild,
	// evalSet, and discovery sandboxes and passed to sandboxd as --root-dir.
	// Kept under a namespaced path rather than /workspace so container images that bake
	// starter files into /workspace (e.g. WORKDIR /workspace) are never shadowed.
	SandboxWorkspaceRoot = "/var/lib/eval-runner"

	// SandboxRepoDirectory is the absolute path where the evaluated repository is checked out inside a sandbox.
	SandboxRepoDirectory = SandboxWorkspaceRoot + "/repo"

	// SandboxOutDirectory is the absolute path of the eval output directory inside SandboxWorkspaceRoot
	// (also mounted at /out via SubPath "out" in eval sandboxes).
	SandboxOutDirectory = SandboxWorkspaceRoot + "/out"

	// SandboxOutMountPath is the canonical mounted output directory inside eval and evalSet sandboxes.
	SandboxOutMountPath = "/out"

	// SandboxVerifierLogsDirectory is the absolute path of the Harbor verifier log directory inside
	// SandboxWorkspaceRoot (also mounted at /logs/verifier via SubPath "logs/verifier").
	SandboxVerifierLogsDirectory = SandboxWorkspaceRoot + "/logs/verifier"
)

var (
	// permanentGitCloneErrorPattern matches POSIX ERE patterns for permanent git clone/fetch errors.
	permanentGitCloneErrorPattern = strings.Join([]string{
		`authentication failed|could not read username|permission denied`,
		`repository .* not found|repository not found|does not appear to be a git repository`,
		`returned error: 40[134]|ssl certificate problem`,
	}, "|")

	// transientGitCloneErrorPattern matches POSIX ERE patterns for transient DNS, network, or 5xx/429 git errors.
	transientGitCloneErrorPattern = strings.Join([]string{
		`could not resolve (host|proxy)|temporary failure in name resolution|unable to look up|name does not resolve|try again`,
		`failed to connect|timed out|connection refused|connection reset|network is unreachable|no route to host`,
		`empty reply from server|(recv|send) failure|unexpected disconnect|the remote end hung up unexpectedly|early eof|rpc failed|transfer closed`,
		`gnutls_handshake|ssl_error_syscall|openssl ssl_read|tls connection was non-properly terminated`,
		`(returned error:|http) (5[0-9][0-9]|429)|internal server error|bad gateway|service unavailable|gateway timeout|too many requests`,
	}, "|")

	permanentGitCloneErrorRegexp = regexp.MustCompile("(?i)" + permanentGitCloneErrorPattern)
	transientGitCloneErrorRegexp = regexp.MustCompile("(?i)" + transientGitCloneErrorPattern)
)

// IsPermanentGitCloneError reports whether git clone or fetch output indicates a
// permanent failure (such as authentication failure or missing repository) that
// should neither fall back to a full clone nor be retried.
func IsPermanentGitCloneError(output string) bool {
	return permanentGitCloneErrorRegexp.MatchString(output)
}

// IsTransientGitCloneError reports whether git clone or fetch output indicates a
// transient DNS, network, or remote 5xx/429 failure that is safe to retry.
func IsTransientGitCloneError(output string) bool {
	if IsPermanentGitCloneError(output) {
		return false
	}
	return transientGitCloneErrorRegexp.MatchString(output)
}

// PlaceholderModelCredentialEnvironmentVariables is the table of model credential environment
// variable names injected into sample-runner pods with PlaceholderModelCredential.
// It includes the variable(s) read by the Gemini SDK used by Inspect evals, and is easily
// extensible for other providers.
var PlaceholderModelCredentialEnvironmentVariables = []string{
	"GEMINI_API_KEY",
	"OPENAI_API_KEY",
	"ANTHROPIC_API_KEY",
}

// SampleRunnerPlaceholderEnvironmentVariables returns the placeholder model credential environment
// variables injected into sample-runner pods.
func SampleRunnerPlaceholderEnvironmentVariables() []corev1.EnvVar {
	environmentVariables := make([]corev1.EnvVar, len(PlaceholderModelCredentialEnvironmentVariables))
	for i, name := range PlaceholderModelCredentialEnvironmentVariables {
		environmentVariables[i] = corev1.EnvVar{
			Name:  name,
			Value: PlaceholderModelCredential,
		}
	}
	return environmentVariables
}

// ServicePortalCAEnvironmentVariables returns client-library CA bundle environment variables
// pointing at ServicePortalCACertificatePath. service-portal-nri-plugin injects SSL_CERT_FILE
// automatically, while tools such as git (GnuTLS libcurl), curl, Python requests (tiktoken),
// and Node.js read their own CA bundle variables.
func ServicePortalCAEnvironmentVariables() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "GIT_SSL_CAINFO", Value: ServicePortalCACertificatePath},
		{Name: "CURL_CA_BUNDLE", Value: ServicePortalCACertificatePath},
		{Name: "REQUESTS_CA_BUNDLE", Value: ServicePortalCACertificatePath},
		{Name: "NODE_EXTRA_CA_CERTS", Value: ServicePortalCACertificatePath},
	}
}

// DockerInDockerEnvironmentVariables returns the DOCKER_* environment variables injected into
// eval containers wired to the loopback plaintext Docker-in-Docker sidecar. Clearing
// DOCKER_TLS_VERIFY and DOCKER_CERT_PATH ensures docker and docker compose talk plaintext to
// 127.0.0.1:2375 even if the base image sets TLS defaults.
func DockerInDockerEnvironmentVariables() []corev1.EnvVar {
	return []corev1.EnvVar{
		{Name: "DOCKER_HOST", Value: DockerInDockerHost},
		{Name: "DOCKER_TLS_VERIFY", Value: ""},
		{Name: "DOCKER_CERT_PATH", Value: ""},
	}
}

// AuthTokenDigest calculates the hex SHA-256 digest of the given bearer token.
func AuthTokenDigest(token string) string {
	h := sha256.Sum256([]byte(token))
	return hex.EncodeToString(h[:])
}

// AuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's discovery auth Secret (DNS-1123 label, max 63 characters).
func AuthSecretNameForRun(runName string) string {
	return truncatedRunResourceName("discovery-auth-", runName)
}

// SandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's discovery sandbox (DNS-1123 label, max 63 characters).
func SandboxNameForRun(runName string) string {
	return truncatedRunResourceName("discovery-", runName)
}

func truncatedRunResourceName(prefix, runName string) string {
	fullName := prefix + runName
	if len(fullName) <= 63 {
		return fullName
	}

	sum := sha256.Sum256([]byte(runName))
	hashSuffix := "-" + hex.EncodeToString(sum[:4]) // 9 chars: -12345678
	maxPrefixLength := 63 - len(hashSuffix)
	return fullName[:maxPrefixLength] + hashSuffix
}

// EvalAuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's eval auth Secret (DNS-1123 label, max 63 characters).
func EvalAuthSecretNameForRun(runName, evalID string) string {
	return namedResourceForRun("eval-auth-", runName, evalID, runName+"/"+evalID)
}

// EvalSandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's eval execution sandbox (DNS-1123 label, max 63 characters).
func EvalSandboxNameForRun(runName, evalID string) string {
	return namedResourceForRun("eval-", runName, evalID, evalID)
}

// EvalSessionNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's controller-hosted agent Session (DNS-1123 label, max 63 characters).
func EvalSessionNameForRun(runName, evalID string, attempt int) string {
	attemptText := strconv.Itoa(attempt)
	hashInput := runName + "/" + evalID + "/" + attemptText
	namePart := evalID + "-a" + attemptText
	return namedResourceForRun("session-", runName, namePart, hashInput)
}

// PrebuildAuthSecretNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's prebuild auth Secret (DNS-1123 label, max 63 characters).
func PrebuildAuthSecretNameForRun(runName, prebuildName string) string {
	return namedResourceForRun("prebuild-auth-", runName, prebuildName, runName+"/"+prebuildName)
}

// PrebuildSandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's prebuild execution sandbox (DNS-1123 label, max 63 characters).
func PrebuildSandboxNameForRun(runName, prebuildName string) string {
	return namedResourceForRun("prebuild-", runName, prebuildName, prebuildName)
}

// EvalSetAuthSecretNameForRun deterministically generates the legacy run-keyed Kubernetes
// resource name for a warm evalSet sandbox auth Secret (retained for backward-compatible
// lookup and cleanup across controller upgrades).
func EvalSetAuthSecretNameForRun(runName, evalSetName, sandboxID string) string {
	identifier := evalSetName + "-" + sandboxID
	return namedResourceForRun("evalset-auth-", runName, identifier, runName+"/"+evalSetName+"/"+sandboxID)
}

// EvalSetAuthSecretNameForSandbox deterministically generates a valid Kubernetes resource name
// for a warm evalSet sandbox auth Secret keyed by sandbox name (DNS-1123 label, max 63 characters).
func EvalSetAuthSecretNameForSandbox(sandboxName string) string {
	const prefix = "sb-auth-"
	const maxLength = 63
	fullName := prefix + sandboxName
	if len(fullName) <= maxLength {
		return fullName
	}
	sum := sha256.Sum256([]byte(sandboxName))
	hashSuffix := "-" + hex.EncodeToString(sum[:4])
	maxBaseLength := maxLength - len(prefix) - len(hashSuffix)
	return prefix + strings.TrimRight(sandboxName[:maxBaseLength], "-") + hashSuffix
}

// EvalSetSandboxNameForRun deterministically generates a valid Kubernetes resource name
// for a Run's warm evalSet sandbox (DNS-1123 label, max 63 characters).
func EvalSetSandboxNameForRun(runName, evalSetName, sandboxID string) string {
	identifier := evalSetName + "-" + sandboxID
	return namedResourceForRun("evalset-", runName, identifier, evalSetName+"/"+sandboxID)
}

// EvalSetMockSandboxName deterministically generates a valid Kubernetes resource name
// for a companion mock Sandbox CR owned by a warm evalSet Sandbox CR (DNS-1123 label, max 63 characters).
func EvalSetMockSandboxName(evalSetSandboxName, mockName string) string {
	const maxLength = 63
	fullName := evalSetSandboxName + "-mock-" + mockName
	if len(fullName) <= maxLength {
		return fullName
	}
	sum := sha256.Sum256([]byte(evalSetSandboxName + "/" + mockName))
	hashSuffix := "-" + hex.EncodeToString(sum[:4])
	maxPrefixLength := maxLength - len(hashSuffix)
	return strings.TrimRight(fullName[:maxPrefixLength], "-") + hashSuffix
}

// EvalSetCompatibilitySpec captures the repository, commit, evalSet identity, and resolved
// runtime contract that determine whether a warm evalSet sandbox can be safely reused.
type EvalSetCompatibilitySpec struct {
	RepoURL                string
	RepoCommit             string
	EvalSetName            string
	Image                  string
	SetupCommand           []string
	ResetCommand           []string
	Resources              []v1alpha1.ManifestResource
	RepoCheckout           v1alpha1.ManifestRepoCheckoutMode
	PrebuildInputHash      string
	ImageRegistry          string
	ResolvedImages         map[string]string
	Mocks                  []v1alpha1.ManifestMockService
	ResolvedMockImages     map[string]string
	ServicePortalIntercept bool
}

// EvalSetCompatibilityFingerprint computes a deterministic lowercase hex SHA-256 fingerprint
// over the exact repository URL, commit SHA, evalSet name, and resolved runtime contract.
func EvalSetCompatibilityFingerprint(spec EvalSetCompatibilitySpec) string {
	hasher := sha256.New()
	writeHashedString(hasher, "evalset-compatibility/v1")
	writeHashedString(hasher, spec.RepoURL)
	writeHashedString(hasher, spec.RepoCommit)
	writeHashedString(hasher, spec.EvalSetName)
	writeHashedString(hasher, strings.TrimSpace(spec.Image))

	writeHashedStringSlice(hasher, spec.SetupCommand)
	writeHashedStringSlice(hasher, spec.ResetCommand)

	resourceTypes := make([]string, 0, len(spec.Resources))
	for _, manifestResource := range spec.Resources {
		resourceTypes = append(resourceTypes, manifestResource.Type)
	}
	slices.Sort(resourceTypes)
	resourceTypes = slices.Compact(resourceTypes)
	writeHashedStringSlice(hasher, resourceTypes)

	writeHashedResourceList(hasher, sandboxResourceLimits(spec.Resources))

	var dockerLimits corev1.ResourceList
	if slices.Contains(resourceTypes, v1alpha1.ResourceTypeDocker) ||
		slices.Contains(resourceTypes, v1alpha1.ResourceTypeKindCluster) {
		dockerLimits = dockerSidecarResourceLimits(spec.Resources)
	}
	writeHashedResourceList(hasher, dockerLimits)

	repoCheckout := spec.RepoCheckout
	if repoCheckout == "" {
		repoCheckout = v1alpha1.RepoCheckoutAlways
	}
	writeHashedString(hasher, string(repoCheckout))
	writeHashedString(hasher, strings.TrimSpace(spec.PrebuildInputHash))
	writeHashedString(hasher, strings.TrimSpace(spec.ImageRegistry))

	writeHashedStringMap(hasher, spec.ResolvedImages)
	writeHashedString(hasher, strconv.FormatBool(spec.ServicePortalIntercept))

	if len(spec.Mocks) > 0 {
		writeHashedEvalSetMocks(hasher, spec.Mocks, spec.ResolvedMockImages)
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func writeHashedStringSlice(hasher hash.Hash, values []string) {
	writeHashedString(hasher, strconv.Itoa(len(values)))
	for _, value := range values {
		writeHashedString(hasher, value)
	}
}

func writeHashedStringMap(hasher hash.Hash, values map[string]string) {
	keys := slices.Sorted(maps.Keys(values))
	writeHashedString(hasher, strconv.Itoa(len(keys)))
	for _, key := range keys {
		writeHashedString(hasher, key)
		writeHashedString(hasher, values[key])
	}
}

func writeHashedResourceList(hasher hash.Hash, limits corev1.ResourceList) {
	keys := slices.Sorted(maps.Keys(limits))
	writeHashedString(hasher, strconv.Itoa(len(keys)))
	for _, key := range keys {
		quantity := limits[key]
		mantissa, exponent := quantity.AsCanonicalBytes(nil)
		writeHashedString(hasher, string(key))
		writeHashedString(hasher, string(mantissa)+"e"+strconv.FormatInt(int64(exponent), 10))
	}
}

func mockRouteEffectivePort(route v1alpha1.ManifestMockRoute) int32 {
	if route.Port != nil {
		return *route.Port
	}
	switch route.Protocol {
	case v1alpha1.MockProtocolHTTP:
		return 80
	case v1alpha1.MockProtocolHTTPS:
		return 443
	default:
		return 0
	}
}

func writeHashedEvalSetMocks(hasher hash.Hash, mocks []v1alpha1.ManifestMockService, resolvedMockImages map[string]string) {
	writeHashedString(hasher, "evalset-mocks/v2")
	sortedMocks := slices.Clone(mocks)
	slices.SortFunc(sortedMocks, func(first, second v1alpha1.ManifestMockService) int {
		return cmp.Compare(first.Name, second.Name)
	})
	writeHashedString(hasher, strconv.Itoa(len(sortedMocks)))
	for _, mock := range sortedMocks {
		writeHashedString(hasher, mock.Name)
		mockImage := cmp.Or(strings.TrimSpace(resolvedMockImages[mock.Name]), strings.TrimSpace(mock.Image))
		if mockImage == "" && mock.ImageBuild != nil {
			mockImage = "imageBuild:" + ImageBuildSpecFingerprint(*mock.ImageBuild)
		}
		writeHashedString(hasher, mockImage)
		writeHashedStringSlice(hasher, mock.Args)
		writeHashedStringMap(hasher, mock.Env)
		writeHashedResourceList(hasher, mock.Limits)

		type canonicalMockRoute struct {
			protocol      string
			effectivePort int32
			targetPort    int32
			hostnames     []string
		}
		routes := make([]canonicalMockRoute, 0, len(mock.Routes))
		for _, route := range mock.Routes {
			hostnames := slices.Clone(route.Hostnames)
			slices.Sort(hostnames)
			routes = append(routes, canonicalMockRoute{
				protocol: string(route.Protocol), effectivePort: mockRouteEffectivePort(route),
				targetPort: route.TargetPort, hostnames: slices.Compact(hostnames),
			})
		}
		slices.SortFunc(routes, func(first, second canonicalMockRoute) int {
			return cmp.Or(
				cmp.Compare(first.protocol, second.protocol),
				cmp.Compare(first.effectivePort, second.effectivePort),
				cmp.Compare(first.targetPort, second.targetPort),
				slices.Compare(first.hostnames, second.hostnames),
			)
		})
		writeHashedString(hasher, strconv.Itoa(len(routes)))
		for _, route := range routes {
			writeHashedString(hasher, route.protocol)
			writeHashedString(hasher, strconv.FormatInt(int64(route.effectivePort), 10))
			writeHashedString(hasher, strconv.FormatInt(int64(route.targetPort), 10))
			writeHashedStringSlice(hasher, route.hostnames)
		}
		for _, endpoint := range []*v1alpha1.ManifestMockHTTPEndpoint{mock.Readiness, mock.Reset} {
			if endpoint == nil {
				writeHashedString(hasher, "none")
				continue
			}
			writeHashedString(hasher, "http")
			writeHashedString(hasher, endpoint.Path)
			writeHashedString(hasher, strconv.FormatInt(int64(endpoint.Port), 10))
		}
	}
}

func namedResourceForRun(prefix, runName, identifier, hashInput string) string {
	sanitized := strings.Map(func(r rune) rune {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			return r
		}
		if r >= 'A' && r <= 'Z' {
			return r + ('a' - 'A')
		}
		return '-'
	}, identifier)
	sanitized = strings.Trim(sanitized, "-")

	sum := sha256.Sum256([]byte(hashInput))
	hashSuffix := "-" + hex.EncodeToString(sum[:4])

	fullName := prefix + runName + "-" + sanitized + hashSuffix
	if len(fullName) <= 63 {
		return fullName
	}

	maxBaseLen := 63 - len(hashSuffix)
	base := prefix + runName + "-" + sanitized
	if len(base) > maxBaseLen {
		base = base[:maxBaseLen]
		base = strings.TrimRight(base, "-")
	}
	return base + hashSuffix
}

// GKEClusterConfig describes a leased GKE cluster wired into an eval or evalSet sandbox.
type GKEClusterConfig struct {
	Project  string
	Location string
	Name     string
	Endpoint string
}

// RenderGKEKubeconfig renders a deterministic, zero-secret kubeconfig YAML file pointing
// kubectl and Kubernetes client libraries at endpoint with a placeholder Bearer token
// swapped by the service portal on egress.
func RenderGKEKubeconfig(clusterName, endpoint, caCertificatePath string) string {
	var builder strings.Builder
	builder.WriteString("apiVersion: v1\n")
	builder.WriteString("kind: Config\n")
	fmt.Fprintf(&builder, "current-context: %q\n", clusterName)
	builder.WriteString("clusters:\n")
	fmt.Fprintf(&builder, "- name: %q\n", clusterName)
	builder.WriteString("  cluster:\n")
	fmt.Fprintf(&builder, "    server: %q\n", endpoint)
	if caCertificatePath != "" {
		fmt.Fprintf(&builder, "    certificate-authority: %q\n", caCertificatePath)
	}
	builder.WriteString("contexts:\n")
	fmt.Fprintf(&builder, "- name: %q\n", clusterName)
	builder.WriteString("  context:\n")
	fmt.Fprintf(&builder, "    cluster: %q\n", clusterName)
	builder.WriteString("    user: service-portal\n")
	builder.WriteString("users:\n")
	builder.WriteString("- name: service-portal\n")
	builder.WriteString("  user:\n")
	fmt.Fprintf(&builder, "    token: %q\n", GKEAccessTokenPlaceholder)
	return builder.String()
}

// EvalSandboxConfig configures eval and prebuild sandbox creation.
type EvalSandboxConfig struct {
	Namespace              string
	ControllerInstance     string
	ControllerImage        string
	EvalAttempt            int
	SampleRunnerImage      string
	Image                  string
	AuthTokenDigest        string
	ServerCertSecret       string
	CAConfigMap            string
	SandboxdImage          string
	RuntimeClassName       string
	DindRuntimeClassName   string
	CloneRepo              bool
	StepTimeoutSeconds     int
	SandboxEval            bool
	Docker                 bool
	DockerLimits           corev1.ResourceList
	DindStorageClass       string
	DindStorageSize        string
	KindCluster            bool
	GKECluster             *GKEClusterConfig
	Limits                 corev1.ResourceList
	ServicePortalIntercept bool
	ImageRegistry          string
	ResolvedImages         map[string]string
	PrebuildInputHash      string
	EvalSetFingerprint     string
	BuildKitCache          *buildkitcache.Scope
}

// BuildEvalSandbox constructs the Sandbox CR for executing an eval for a Run.
func BuildEvalSandbox(run *v1alpha1.Run, evalID string, cfg EvalSandboxConfig) *sandboxv1beta1.Sandbox {
	annotations := map[string]string{
		AnnotationEvalID:      evalID,
		AnnotationEvalAttempt: strconv.Itoa(cfg.EvalAttempt),
	}
	return buildWorkloadSandbox(run, EvalSandboxNameForRun(run.Name, evalID), RoleSample, annotations, cfg)
}

// BuildPrebuildSandbox constructs the Sandbox CR for executing a manifest prebuild for a Run.
func BuildPrebuildSandbox(run *v1alpha1.Run, prebuildName string, cfg EvalSandboxConfig) *sandboxv1beta1.Sandbox {
	annotations := map[string]string{
		AnnotationPrebuildName: prebuildName,
	}
	cfg.SandboxEval = true
	return buildWorkloadSandbox(run, PrebuildSandboxNameForRun(run.Name, prebuildName), RolePrebuild, annotations, cfg)
}

// IsParkedEvalSetSandbox reports whether sandbox is an unclaimed warm evalSet sandbox parked for reuse.
func IsParkedEvalSetSandbox(sandbox *sandboxv1beta1.Sandbox) bool {
	return sandbox != nil &&
		sandbox.Labels[LabelRole] == RoleEvalSet &&
		sandbox.Labels[LabelEvalSetParked] == "true" &&
		sandbox.Labels[LabelRunName] == ""
}

// BuildEvalSetSandbox constructs the Sandbox CR for a reusable warm evalSet sandbox for a Run.
func BuildEvalSetSandbox(run *v1alpha1.Run, evalSetName, sandboxID string, cfg EvalSandboxConfig) *sandboxv1beta1.Sandbox {
	annotations := map[string]string{
		AnnotationEvalSetName:      evalSetName,
		AnnotationEvalSetSandboxID: sandboxID,
	}
	if fingerprint := strings.TrimSpace(cfg.EvalSetFingerprint); fingerprint != "" {
		annotations[AnnotationEvalSetFingerprint] = fingerprint
	}
	cfg.SandboxEval = true
	return buildWorkloadSandbox(run, EvalSetSandboxNameForRun(run.Name, evalSetName, sandboxID), RoleEvalSet, annotations, cfg)
}

// EvalSetMockResourceLimits returns bounded CPU and memory limits for a companion mock container.
func EvalSetMockResourceLimits(mock v1alpha1.ManifestMockService) corev1.ResourceList {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(v1alpha1.DefaultEvalCPULimit),
		corev1.ResourceMemory: resource.MustParse(v1alpha1.DefaultEvalMemoryLimit),
	}
	if cpu, ok := mock.Limits[corev1.ResourceCPU]; ok && !cpu.IsZero() {
		limits[corev1.ResourceCPU] = cpu.DeepCopy()
	}
	if memory, ok := mock.Limits[corev1.ResourceMemory]; ok && !memory.IsZero() {
		limits[corev1.ResourceMemory] = memory.DeepCopy()
	}
	return limits
}

// BuildEvalSetMockSandbox constructs an isolated companion mock Sandbox CR owned by ownerSandbox.
// Companion mock pods run without cluster credentials, sandboxd, DinD/Kata scheduling requirements,
// or Run labels so they survive warm-sandbox handoff and are garbage-collected with ownerSandbox.
// When servicePortalIntercept is true, the mock opts into Service Portal NRI interception and
// receives default Service Portal CA bundle environment variables without overriding mock.Env.
func BuildEvalSetMockSandbox(
	ownerSandbox *sandboxv1beta1.Sandbox,
	evalSetName string,
	mock v1alpha1.ManifestMockService,
	resolvedImage string,
	controllerInstance string,
	servicePortalIntercept bool,
) (*sandboxv1beta1.Sandbox, error) {
	if ownerSandbox == nil || strings.TrimSpace(ownerSandbox.Name) == "" || ownerSandbox.UID == "" {
		return nil, fmt.Errorf("owner evalSet sandbox must have a non-empty name and UID")
	}
	if strings.TrimSpace(mock.Name) == "" {
		return nil, fmt.Errorf("companion mock name must be non-empty")
	}
	image := strings.TrimSpace(resolvedImage)
	if image == "" {
		image = strings.TrimSpace(mock.Image)
	}
	if image == "" {
		return nil, fmt.Errorf("companion mock %q must have a resolved container image", mock.Name)
	}

	namespace := ownerSandbox.Namespace
	if namespace == "" {
		namespace = DefaultSandboxNamespace
	}
	ownerReferences := []metav1.OwnerReference{{
		APIVersion: sandboxv1beta1.GroupVersion.String(), Kind: "Sandbox",
		Name: ownerSandbox.Name, UID: ownerSandbox.UID,
		Controller: ptr.To(true), BlockOwnerDeletion: ptr.To(true),
	}}
	labels := map[string]string{LabelRole: RoleEvalSetMock}
	if servicePortalIntercept {
		labels[LabelServicePortalIntercept] = "true"
	}
	annotations := map[string]string{
		AnnotationEvalSetName:     evalSetName,
		AnnotationEvalSetMockName: mock.Name,
	}
	if controllerInstance != "" {
		annotations[AnnotationControllerInstance] = controllerInstance
	}

	limits := EvalSetMockResourceLimits(mock)
	cpuRequest := resource.MustParse("50m")
	if cpuLimit := limits[corev1.ResourceCPU]; cpuRequest.Cmp(cpuLimit) > 0 {
		cpuRequest = cpuLimit.DeepCopy()
	}
	memoryRequest := resource.MustParse("64Mi")
	if memoryLimit := limits[corev1.ResourceMemory]; memoryRequest.Cmp(memoryLimit) > 0 {
		memoryRequest = memoryLimit.DeepCopy()
	}

	envValues := make(map[string]string, len(mock.Env))
	if servicePortalIntercept {
		for _, envVar := range ServicePortalCAEnvironmentVariables() {
			envValues[envVar.Name] = envVar.Value
		}
	}
	maps.Copy(envValues, mock.Env)
	var environmentVariables []corev1.EnvVar
	for _, key := range slices.Sorted(maps.Keys(envValues)) {
		environmentVariables = append(environmentVariables, corev1.EnvVar{Name: key, Value: envValues[key]})
	}

	portSet := make(map[int32]struct{}, len(mock.Routes)+2)
	for _, route := range mock.Routes {
		if route.TargetPort > 0 {
			portSet[route.TargetPort] = struct{}{}
		}
	}
	if mock.Readiness != nil && mock.Readiness.Port > 0 {
		portSet[mock.Readiness.Port] = struct{}{}
	}
	if mock.Reset != nil && mock.Reset.Port > 0 {
		portSet[mock.Reset.Port] = struct{}{}
	}
	var containerPorts []corev1.ContainerPort
	for _, port := range slices.Sorted(maps.Keys(portSet)) {
		containerPorts = append(containerPorts, corev1.ContainerPort{ContainerPort: port, Protocol: corev1.ProtocolTCP})
	}

	var readinessProbe *corev1.Probe
	var probePath string
	var probePort int32
	if mock.Readiness != nil {
		probePath, probePort = mock.Readiness.Path, mock.Readiness.Port
	} else if len(mock.Routes) > 0 {
		probePath, probePort = "/", mock.Routes[0].TargetPort
	}
	if probePort > 0 {
		readinessProbe = &corev1.Probe{
			ProbeHandler:        corev1.ProbeHandler{HTTPGet: &corev1.HTTPGetAction{Path: probePath, Port: intstr.FromInt32(probePort)}},
			InitialDelaySeconds: 1, PeriodSeconds: 1, TimeoutSeconds: 2, SuccessThreshold: 1, FailureThreshold: 3,
		}
	}

	return &sandboxv1beta1.Sandbox{
		TypeMeta: metav1.TypeMeta{APIVersion: sandboxv1beta1.GroupVersion.String(), Kind: "Sandbox"},
		ObjectMeta: metav1.ObjectMeta{
			Name: EvalSetMockSandboxName(ownerSandbox.Name, mock.Name), Namespace: namespace,
			Labels: labels, Annotations: annotations, OwnerReferences: ownerReferences,
		},
		Spec: sandboxv1beta1.SandboxSpec{
			SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				PodTemplate: sandboxv1beta1.PodTemplate{
					ObjectMeta: sandboxv1beta1.PodMetadata{Labels: maps.Clone(labels), Annotations: maps.Clone(annotations)},
					Spec: corev1.PodSpec{
						AutomountServiceAccountToken: ptr.To(false),
						EnableServiceLinks:           ptr.To(false),
						RestartPolicy:                corev1.RestartPolicyNever,
						SecurityContext:              &corev1.PodSecurityContext{SeccompProfile: &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault}},
						Containers: []corev1.Container{{
							Name: EvalSetMockContainerName, Image: image, Args: slices.Clone(mock.Args),
							Env: environmentVariables, Ports: containerPorts, ReadinessProbe: readinessProbe,
							SecurityContext: &corev1.SecurityContext{
								AllowPrivilegeEscalation: ptr.To(false),
								SeccompProfile:           &corev1.SeccompProfile{Type: corev1.SeccompProfileTypeRuntimeDefault},
							},
							Resources: corev1.ResourceRequirements{
								Requests: corev1.ResourceList{corev1.ResourceCPU: cpuRequest, corev1.ResourceMemory: memoryRequest},
								Limits:   limits,
							},
						}},
					},
				},
			},
		},
	}, nil
}

func buildWorkloadSandbox(
	run *v1alpha1.Run,
	sandboxName string,
	role string,
	baseAnnotations map[string]string,
	cfg EvalSandboxConfig,
) *sandboxv1beta1.Sandbox {
	if cfg.AuthTokenDigest == "" {
		panic("authTokenDigest is required")
	}
	sandboxNamespace := cfg.Namespace
	if sandboxNamespace == "" {
		sandboxNamespace = DefaultSandboxNamespace
	}
	image := cfg.Image
	if image == "" {
		image = cfg.SampleRunnerImage
	}
	if image == "" {
		image = DefaultSampleRunnerImage
	}
	limits := cfg.Limits
	if limits == nil {
		limits = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse(v1alpha1.DefaultEvalCPULimit),
			corev1.ResourceMemory: resource.MustParse(v1alpha1.DefaultEvalMemoryLimit),
		}
	}

	labels := map[string]string{
		LabelRunName:      run.Name,
		LabelRunNamespace: run.Namespace,
		LabelRole:         role,
		LabelSandbox:      "true",
	}
	if run.UID != "" {
		labels[LabelRunUID] = string(run.UID)
	}
	if cfg.ServicePortalIntercept {
		labels[LabelServicePortalIntercept] = "true"
	}

	annotations := make(map[string]string, len(baseAnnotations)+1)
	for key, value := range baseAnnotations {
		annotations[key] = value
	}
	if cfg.ControllerInstance != "" {
		annotations[AnnotationControllerInstance] = cfg.ControllerInstance
	}

	var evalEnvironmentVariables []corev1.EnvVar
	if !cfg.SandboxEval {
		evalEnvironmentVariables = SampleRunnerPlaceholderEnvironmentVariables()
	}
	if cfg.ServicePortalIntercept {
		evalEnvironmentVariables = append(evalEnvironmentVariables, ServicePortalCAEnvironmentVariables()...)
	}
	hasDocker := cfg.Docker || cfg.KindCluster
	buildKitCacheEnabled := hasDocker && cfg.BuildKitCache != nil && cfg.BuildKitCache.IsEnabled()
	if hasDocker {
		evalEnvironmentVariables = append(evalEnvironmentVariables, DockerInDockerEnvironmentVariables()...)
		if buildKitCacheEnabled {
			evalEnvironmentVariables = append(evalEnvironmentVariables, cfg.BuildKitCache.EnvironmentVariables()...)
		}
	}
	if cfg.KindCluster && cfg.ServicePortalIntercept {
		evalEnvironmentVariables = append(evalEnvironmentVariables, kindbootstrap.EnvironmentVariables()...)
	}
	hasGKECluster := cfg.GKECluster != nil && strings.TrimSpace(cfg.GKECluster.Endpoint) != ""
	if hasGKECluster {
		evalEnvironmentVariables = append(evalEnvironmentVariables,
			corev1.EnvVar{Name: "KUBECONFIG", Value: GKEKubeconfigPath},
			corev1.EnvVar{Name: "GKE_CLUSTER_NAME", Value: strings.TrimSpace(cfg.GKECluster.Name)},
			corev1.EnvVar{Name: "GKE_CLUSTER_LOCATION", Value: strings.TrimSpace(cfg.GKECluster.Location)},
			corev1.EnvVar{Name: "GKE_CLUSTER_PROJECT", Value: strings.TrimSpace(cfg.GKECluster.Project)},
			corev1.EnvVar{Name: "GKE_CLUSTER_ENDPOINT", Value: strings.TrimSpace(cfg.GKECluster.Endpoint)},
		)
	}
	imageRegistry := strings.TrimSpace(cfg.ImageRegistry)
	if imageRegistry != "" {
		evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
			Name:  EvalImageRegistryEnvironmentVariable,
			Value: imageRegistry,
		})
	}
	if len(cfg.ResolvedImages) > 0 {
		encodedImages, err := json.Marshal(cfg.ResolvedImages)
		if err != nil {
			panic(fmt.Sprintf("marshal resolved images: %v", err))
		}
		evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
			Name:  EvalImagesEnvironmentVariable,
			Value: string(encodedImages),
		})
	}
	if prebuildInputHash := strings.TrimSpace(cfg.PrebuildInputHash); prebuildInputHash != "" {
		evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
			Name:  EvalPrebuildInputHashEnvironmentVariable,
			Value: prebuildInputHash,
		})
	}
	if role != RolePrebuild {
		evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
			Name:  EvalOutDirectoryEnvironmentVariable,
			Value: SandboxOutMountPath,
		})
		if run != nil {
			if model := strings.TrimSpace(run.Spec.Model); model != "" {
				evalEnvironmentVariables = append(evalEnvironmentVariables, corev1.EnvVar{
					Name:  EvalModelEnvironmentVariable,
					Value: model,
				})
			}
		}
	}

	runtimeClassName := cfg.RuntimeClassName
	if hasDocker {
		runtimeClassName = cfg.DindRuntimeClassName
	}

	sandbox := buildSandboxdSandbox(sandboxdSandboxSpec{
		SandboxOptions: SandboxOptions{
			ServerCertSecret: cfg.ServerCertSecret,
			CAConfigMap:      cfg.CAConfigMap,
			SandboxdImage:    cfg.SandboxdImage,
			RuntimeClassName: runtimeClassName,
		},
		name:                 sandboxName,
		namespace:            sandboxNamespace,
		labels:               labels,
		annotations:          annotations,
		image:                image,
		environmentVariables: evalEnvironmentVariables,
		rootDirectory:        SandboxWorkspaceRoot,
		dataVolumeName:       "workspace",
		dataSubPathMounts: []corev1.VolumeMount{
			{
				Name:      "workspace",
				MountPath: SandboxOutMountPath,
				SubPath:   "out",
			},
			{
				Name:      "workspace",
				MountPath: "/logs/verifier",
				SubPath:   "logs/verifier",
			},
		},
		authTokenDigest:    cfg.AuthTokenDigest,
		restartPolicy:      corev1.RestartPolicyNever,
		allowRootContainer: cfg.SandboxEval,
		limits:             limits,
		dataVolume: &corev1.Volume{
			Name: "workspace",
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{},
			},
		},
	})
	podSpec := &sandbox.Spec.PodTemplate.Spec

	if cfg.CloneRepo && run.Spec.Repo.URL != "" {
		var checkoutEnv []corev1.EnvVar
		checkoutEnv = append(checkoutEnv, corev1.EnvVar{
			Name:  "REPO_URL",
			Value: run.Spec.Repo.URL,
		})
		if run.Spec.Repo.Commit != "" {
			checkoutEnv = append(checkoutEnv, corev1.EnvVar{
				Name:  "REPO_COMMIT",
				Value: run.Spec.Repo.Commit,
			})
		}
		if cfg.StepTimeoutSeconds > 0 {
			checkoutEnv = append(checkoutEnv, corev1.EnvVar{
				Name:  "TIMEOUT_SECONDS",
				Value: strconv.Itoa(cfg.StepTimeoutSeconds),
			})
		}
		if cfg.ServicePortalIntercept {
			checkoutEnv = append(checkoutEnv, corev1.EnvVar{
				Name:  "GIT_SSL_CAINFO",
				Value: ServicePortalCACertificatePath,
			})
		}

		checkoutScript := `status=0
workspace_root="${WORKSPACE_ROOT:-` + SandboxWorkspaceRoot + `}"
repo_dir="$workspace_root/repo"
termination_log="${TERMINATION_LOG:-/dev/termination-log}"
clone_retry_seconds="${CLONE_RETRY_SECONDS:-` + strconv.Itoa(DefaultRepositoryCloneRetrySeconds) + `}"
min_clone_attempts="${CLONE_MIN_ATTEMPTS:-` + strconv.Itoa(DefaultRepositoryCloneMinAttempts) + `}"

if [ -n "$TIMEOUT_SECONDS" ] && [ "$TIMEOUT_SECONDS" -gt 0 ] 2>/dev/null; then
    timeout_prefix="timeout $TIMEOUT_SECONDS"
    if [ "$TIMEOUT_SECONDS" -lt "$clone_retry_seconds" ]; then
        clone_retry_seconds="$TIMEOUT_SECONDS"
    fi
else
    timeout_prefix=""
fi

start_time=$(date +%s)
deadline=$((start_time + clone_retry_seconds))

seconds_remaining() {
    current_time=$(date +%s)
    echo $((deadline - current_time))
}

is_permanent_clone_error() {
    printf '%s\n' "$1" | grep -qiE '` + permanentGitCloneErrorPattern + `'
}

is_transient_clone_error() {
    if is_permanent_clone_error "$1"; then
        return 1
    fi
    printf '%s\n' "$1" | grep -qiE '` + transientGitCloneErrorPattern + `'
}

shallow_fetched=0
attempt=0
backoff=1
while :; do
    attempt=$((attempt + 1))
    rm -rf "$repo_dir"
    skip_full_clone=0
    if [ -n "$REPO_COMMIT" ]; then
        output=$($timeout_prefix git init "$repo_dir" 2>&1)
        status=$?
        if [ "$status" -eq 0 ]; then
            output=$($timeout_prefix git -C "$repo_dir" fetch --depth 1 -- "$REPO_URL" "$REPO_COMMIT" 2>&1)
            status=$?
            if [ "$status" -eq 0 ]; then
                shallow_fetched=1
                break
            fi
            if [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
                break
            fi
            if is_permanent_clone_error "$output"; then
                break
            fi
            if is_transient_clone_error "$output"; then
                skip_full_clone=1
            fi
        elif [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
            break
        fi
        rm -rf "$repo_dir"
    fi

    if [ "$skip_full_clone" -eq 0 ]; then
        output=$($timeout_prefix git clone -- "$REPO_URL" "$repo_dir" 2>&1)
        status=$?
        if [ "$status" -eq 0 ] || [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
            break
        fi
        if ! is_transient_clone_error "$output"; then
            break
        fi
    fi

    remaining=$(seconds_remaining)
    if [ "$remaining" -le 0 ] && [ "$attempt" -ge "$min_clone_attempts" ]; then
        break
    fi

    rm -rf "$repo_dir"
    sleep_seconds="$backoff"
    if [ "$remaining" -gt 0 ] && [ "$sleep_seconds" -gt "$remaining" ]; then
        sleep_seconds="$remaining"
    fi
    sleep "$sleep_seconds"
    if [ "$backoff" -lt 8 ]; then
        backoff=$((backoff * 2))
    fi
done

if [ "$status" -ne 0 ]; then
    rm -rf "$repo_dir"
    if [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
        echo "step git clone failed: sandbox did not report completion" > "$termination_log" 2>/dev/null || true
    else
        tail_output=$(echo "$output" | tail -n 20)
        echo "step git clone failed with exit code $status: $tail_output" > "$termination_log" 2>/dev/null || true
    fi
    echo "$output" >&2
    exit "$status"
fi

if [ "$shallow_fetched" -eq 1 ] || [ -n "$REPO_COMMIT" ]; then
    if [ "$shallow_fetched" -eq 1 ]; then
        output=$($timeout_prefix git -C "$repo_dir" checkout --detach FETCH_HEAD 2>&1)
        status=$?
    else
        output=$($timeout_prefix git -C "$repo_dir" checkout "$REPO_COMMIT" 2>&1)
        status=$?
    fi
    if [ "$status" -ne 0 ]; then
        if [ "$status" -eq 124 ] || [ "$status" -eq 143 ]; then
            echo "step git checkout failed: sandbox did not report completion" > "$termination_log" 2>/dev/null || true
        else
            tail_output=$(echo "$output" | tail -n 20)
            echo "step git checkout failed with exit code $status: $tail_output" > "$termination_log" 2>/dev/null || true
        fi
        echo "$output" >&2
        exit "$status"
    fi
fi
`

		podSpec.InitContainers = append(podSpec.InitContainers, corev1.Container{
			Name:            RepoCheckoutInitContainerName,
			Image:           GitCheckoutImage,
			Command:         []string{"/bin/sh", "-c", checkoutScript},
			Env:             checkoutEnv,
			SecurityContext: restrictedContainerSecurityContext(),
			Resources: corev1.ResourceRequirements{
				Requests: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("100m"),
					corev1.ResourceMemory: resource.MustParse("128Mi"),
				},
				Limits: corev1.ResourceList{
					corev1.ResourceCPU:    resource.MustParse("2"),
					corev1.ResourceMemory: resource.MustParse("512Mi"),
				},
			},
			VolumeMounts: []corev1.VolumeMount{
				{
					Name:      "workspace",
					MountPath: SandboxWorkspaceRoot,
				},
			},
		})
	}

	if hasGKECluster {
		clusterName := strings.TrimSpace(cfg.GKECluster.Name)
		if clusterName == "" {
			clusterName = "gke-cluster"
		}
		caCertificatePath := ""
		if cfg.ServicePortalIntercept {
			caCertificatePath = ServicePortalCACertificatePath
		}
		kubeconfigData := RenderGKEKubeconfig(clusterName, strings.TrimSpace(cfg.GKECluster.Endpoint), caCertificatePath)
		podSpec.InitContainers[0].Command[2] += " && printf '%s' \"$KUBECONFIG_DATA\" > " + GKEKubeconfigPath + " && chmod 0444 " + GKEKubeconfigPath
		podSpec.InitContainers[0].Env = append(podSpec.InitContainers[0].Env, corev1.EnvVar{
			Name:  "KUBECONFIG_DATA",
			Value: kubeconfigData,
		})
		podSpec.InitContainers[0].VolumeMounts = append(podSpec.InitContainers[0].VolumeMounts, corev1.VolumeMount{
			Name:      GKEKubeconfigVolumeName,
			MountPath: GKEKubeconfigDirectory,
		})
		podSpec.Containers[0].VolumeMounts = append(
			podSpec.Containers[0].VolumeMounts,
			corev1.VolumeMount{
				Name:      GKEKubeconfigVolumeName,
				MountPath: GKEKubeconfigDirectory,
				ReadOnly:  true,
			},
		)
		podSpec.Volumes = append(
			podSpec.Volumes,
			corev1.Volume{
				Name: GKEKubeconfigVolumeName,
				VolumeSource: corev1.VolumeSource{
					EmptyDir: &corev1.EmptyDirVolumeSource{},
				},
			},
		)
	}

	if hasDocker {
		podSpec.NodeSelector = map[string]string{
			KindNodeSelectorLabel: "true",
		}
		podSpec.Tolerations = append(podSpec.Tolerations, corev1.Toleration{
			Key:      KindNodeSelectorLabel,
			Operator: corev1.TolerationOpEqual,
			Value:    "true",
			Effect:   corev1.TaintEffectNoSchedule,
		})
		dindSidecar := buildDockerInDockerSidecarContainer(cfg.DockerLimits)
		if dindStorageClass := strings.TrimSpace(cfg.DindStorageClass); dindStorageClass != "" {
			dindStorageSize := strings.TrimSpace(cfg.DindStorageSize)
			if dindStorageSize == "" {
				dindStorageSize = DefaultDockerInDockerStorageSize
			}
			storageQuantity, err := resource.ParseQuantity(dindStorageSize)
			if err != nil || storageQuantity.Sign() <= 0 {
				panic(fmt.Sprintf("invalid dindStorageSize %q: must be a positive Kubernetes quantity", dindStorageSize))
			}
			podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
				Name: DockerInDockerDataVolumeName,
				VolumeSource: corev1.VolumeSource{
					Ephemeral: &corev1.EphemeralVolumeSource{
						VolumeClaimTemplate: &corev1.PersistentVolumeClaimTemplate{
							Spec: corev1.PersistentVolumeClaimSpec{
								AccessModes:      []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
								StorageClassName: ptr.To(dindStorageClass),
								VolumeMode:       ptr.To(corev1.PersistentVolumeBlock),
								Resources: corev1.VolumeResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceStorage: storageQuantity,
									},
								},
							},
						},
					},
				},
			})
			dindSidecar.VolumeDevices = append(dindSidecar.VolumeDevices, corev1.VolumeDevice{
				Name:       DockerInDockerDataVolumeName,
				DevicePath: DockerInDockerDataDevicePath,
			})
			dindSidecar.Command = []string{
				"/bin/sh",
				"-c",
				"set -eu\n" +
					"test -e /dev/kmsg || mknod -m 644 /dev/kmsg c 1 11\n" +
					"mkfs.ext4 -F " + DockerInDockerDataDevicePath + "\n" +
					"mkdir -p /var/lib/docker\n" +
					"mount -t ext4 " + DockerInDockerDataDevicePath + " /var/lib/docker\n" +
					"exec dockerd-entrypoint.sh",
			}
		}
		if controllerImage := strings.TrimSpace(cfg.ControllerImage); cfg.ServicePortalIntercept && controllerImage != "" {
			podSpec.Volumes = append(podSpec.Volumes, corev1.Volume{
				Name:         DindRuncVolumeName,
				VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}},
			})
			podSpec.InitContainers = append(podSpec.InitContainers, corev1.Container{
				Name:            DindRuncInitContainerName,
				Image:           controllerImage,
				Command:         []string{"/dind-runc", "--install", DindRuncMountPath + "/runc"},
				SecurityContext: restrictedContainerSecurityContext(),
				Resources: corev1.ResourceRequirements{
					Requests: corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("50m"), corev1.ResourceMemory: resource.MustParse("64Mi")},
					Limits:   corev1.ResourceList{corev1.ResourceCPU: resource.MustParse("500m"), corev1.ResourceMemory: resource.MustParse("128Mi")},
				},
				VolumeMounts: []corev1.VolumeMount{{Name: DindRuncVolumeName, MountPath: DindRuncMountPath}},
			})
			dindSidecar.VolumeMounts = append(dindSidecar.VolumeMounts, corev1.VolumeMount{
				Name: DindRuncVolumeName, MountPath: DindRuncMountPath, ReadOnly: true,
			})
			dindSidecar.Env = append(dindSidecar.Env, corev1.EnvVar{Name: "PATH", Value: DindRuncPathEnvironmentValue})
		}
		var kindBootstrapItems []corev1.KeyToPath
		if cfg.KindCluster && cfg.ServicePortalIntercept {
			podSpec.Containers[0].VolumeMounts = append(
				podSpec.Containers[0].VolumeMounts,
				corev1.VolumeMount{
					Name:      kindbootstrap.VolumeName,
					MountPath: kindbootstrap.MountPath,
					ReadOnly:  true,
				},
			)
			kindBootstrapItems = append(kindBootstrapItems,
				corev1.KeyToPath{
					Key:  kindbootstrap.KindConfigKey,
					Path: kindbootstrap.KindConfigKey,
					Mode: ptr.To(int32(0444)),
				},
				corev1.KeyToPath{
					Key:  kindbootstrap.ServicePortalCAPolicyKey,
					Path: kindbootstrap.ServicePortalCAPolicyKey,
					Mode: ptr.To(int32(0444)),
				},
				corev1.KeyToPath{
					Key:  kindbootstrap.TrustServicePortalScriptKey,
					Path: kindbootstrap.TrustServicePortalScriptKey,
					Mode: ptr.To(int32(0555)),
				},
			)
		}
		if buildKitCacheEnabled {
			dindSidecar.VolumeMounts = append(
				dindSidecar.VolumeMounts,
				corev1.VolumeMount{
					Name:      kindbootstrap.VolumeName,
					MountPath: kindbootstrap.DockerDaemonConfigMountPath,
					SubPath:   kindbootstrap.DockerDaemonConfigKey,
					ReadOnly:  true,
				},
			)
			kindBootstrapItems = append(kindBootstrapItems,
				corev1.KeyToPath{
					Key:  kindbootstrap.DockerDaemonConfigKey,
					Path: kindbootstrap.DockerDaemonConfigKey,
					Mode: ptr.To(int32(0444)),
				},
			)
		}
		if len(kindBootstrapItems) > 0 {
			podSpec.Volumes = append(
				podSpec.Volumes,
				corev1.Volume{
					Name: kindbootstrap.VolumeName,
					VolumeSource: corev1.VolumeSource{
						ConfigMap: &corev1.ConfigMapVolumeSource{
							LocalObjectReference: corev1.LocalObjectReference{
								Name: kindbootstrap.ConfigMapName,
							},
							DefaultMode: ptr.To(int32(0444)),
							Items:       kindBootstrapItems,
						},
					},
				},
			)
		}
		podSpec.Containers = append(podSpec.Containers, dindSidecar)
	}

	return sandbox
}

// buildDockerInDockerSidecarContainer returns the privileged Docker-in-Docker sidecar
// container attached to sandboxes declaring the docker or kind-cluster resource.
func buildDockerInDockerSidecarContainer(customLimits corev1.ResourceList) corev1.Container {
	limits := corev1.ResourceList{
		corev1.ResourceCPU:    resource.MustParse(DefaultDockerInDockerCPULimit),
		corev1.ResourceMemory: resource.MustParse(DefaultDockerInDockerMemoryLimit),
	}
	if quantity, ok := customLimits[corev1.ResourceCPU]; ok && !quantity.IsZero() {
		limits[corev1.ResourceCPU] = quantity.DeepCopy()
	}
	if quantity, ok := customLimits[corev1.ResourceMemory]; ok && !quantity.IsZero() {
		limits[corev1.ResourceMemory] = quantity.DeepCopy()
	}

	cpuRequest := resource.MustParse(DefaultDockerInDockerCPURequest)
	if cpuLimit := limits[corev1.ResourceCPU]; cpuRequest.Cmp(cpuLimit) > 0 {
		cpuRequest = cpuLimit.DeepCopy()
	}
	memoryRequest := resource.MustParse(DefaultDockerInDockerMemoryRequest)
	if memoryLimit := limits[corev1.ResourceMemory]; memoryRequest.Cmp(memoryLimit) > 0 {
		memoryRequest = memoryLimit.DeepCopy()
	}

	return corev1.Container{
		Name:  DockerInDockerContainerName,
		Image: DockerInDockerImage,
		Env: []corev1.EnvVar{
			{
				Name:  "DOCKER_TLS_CERTDIR",
				Value: "",
			},
		},
		Ports: []corev1.ContainerPort{
			{
				Name:          "docker",
				ContainerPort: DockerInDockerPort,
				Protocol:      corev1.ProtocolTCP,
			},
		},
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{
					Port: intstr.FromInt32(DockerInDockerPort),
				},
			},
			InitialDelaySeconds: 1,
			PeriodSeconds:       1,
			TimeoutSeconds:      2,
			SuccessThreshold:    1,
			FailureThreshold:    3,
		},
		SecurityContext: &corev1.SecurityContext{
			Privileged: ptr.To(true),
		},
		Resources: corev1.ResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceCPU:              cpuRequest,
				corev1.ResourceMemory:           memoryRequest,
				corev1.ResourceEphemeralStorage: resource.MustParse(DefaultDockerInDockerEphemeralStorageRequest),
			},
			Limits: limits,
		},
		VolumeMounts: []corev1.VolumeMount{
			{
				Name:      "workspace",
				MountPath: SandboxWorkspaceRoot,
			},
		},
	}
}

// SandboxOptions configures optional settings for BuildSandbox.
type SandboxOptions struct {
	ServerCertSecret string
	CAConfigMap      string
	SandboxdImage    string
	RuntimeClassName string
	// Image overrides DiscoveryImage for BuildSandbox; ignored by BuildGitMirrorSandbox, which intentionally stays on DiscoveryImage.
	Image string
}

// BuildSandbox constructs the Sandbox CR for discovering tasks for a Run.
// The pod spec implements deployment topology B (injecting sandboxd binary into rootfs)
// and concept §3.2 "empty resources = zero privilege":
// - automountServiceAccountToken: false
// - non-root user (UID 1000)
// - no extra capabilities (drop ALL)
// - RuntimeDefault seccomp profile
// - pinned images
// - resource requests and limits
// - sandboxd gRPC (9090) and REST (28080) ports exposed
// - readiness probe targeting sandboxd /v1/health on plaintext port 8081
// - mutual TLS (mTLS) with controller CA and per-sandbox server cert Secret
func BuildSandbox(run *v1alpha1.Run, sandboxNamespace string, authTokenDigest string, opts ...SandboxOptions) *sandboxv1beta1.Sandbox {
	if authTokenDigest == "" {
		panic("authTokenDigest is required")
	}
	if sandboxNamespace == "" {
		sandboxNamespace = DefaultSandboxNamespace
	}

	var options SandboxOptions
	if len(opts) > 0 {
		options = opts[0]
	}
	labels := map[string]string{
		LabelRunName:      run.Name,
		LabelRunNamespace: run.Namespace,
		LabelRole:         "discovery",
		LabelSandbox:      "true",
	}
	if run.UID != "" {
		labels[LabelRunUID] = string(run.UID)
	}
	return buildSandboxdSandbox(sandboxdSandboxSpec{
		SandboxOptions:  options,
		name:            SandboxNameForRun(run.Name),
		namespace:       sandboxNamespace,
		labels:          labels,
		image:           strings.TrimSpace(options.Image),
		rootDirectory:   SandboxWorkspaceRoot,
		dataVolumeName:  "workspace",
		authTokenDigest: authTokenDigest,
		restartPolicy:   corev1.RestartPolicyNever,
		dataVolume:      &corev1.Volume{Name: "workspace", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}},
	})
}

// BuildGitMirrorSandbox constructs the PVC-backed Sandbox CR for the controller-managed
// git-mirror workload mounted at DefaultGitMirrorMountPath.
func BuildGitMirrorSandbox(sandboxNamespace, authTokenDigest, storageSize string, options SandboxOptions) (*sandboxv1beta1.Sandbox, error) {
	if authTokenDigest == "" {
		return nil, fmt.Errorf("authTokenDigest is required")
	}
	if sandboxNamespace == "" {
		sandboxNamespace = DefaultSandboxNamespace
	}
	if strings.TrimSpace(storageSize) == "" {
		storageSize = DefaultGitMirrorStorageSize
	}
	storageQuantity, err := resource.ParseQuantity(strings.TrimSpace(storageSize))
	if err != nil {
		return nil, fmt.Errorf("invalid git-mirror storage size %q: %w", storageSize, err)
	}
	if storageQuantity.Sign() <= 0 {
		return nil, fmt.Errorf("invalid git-mirror storage size %q: must be a positive Kubernetes quantity", storageSize)
	}
	return buildSandboxdSandbox(sandboxdSandboxSpec{
		SandboxOptions:  options,
		name:            DefaultGitMirrorSandboxName,
		namespace:       sandboxNamespace,
		labels:          map[string]string{LabelRole: RoleGitMirror, LabelSandbox: "true"},
		rootDirectory:   DefaultGitMirrorMountPath,
		dataVolumeName:  "mirrors",
		authTokenDigest: authTokenDigest,
		restartPolicy:   corev1.RestartPolicyAlways,
		volumeClaims: []sandboxv1beta1.PersistentVolumeClaimTemplate{{
			EmbeddedObjectMetadata: sandboxv1beta1.EmbeddedObjectMetadata{Name: "mirrors"},
			Spec: corev1.PersistentVolumeClaimSpec{
				AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
				Resources:   corev1.VolumeResourceRequirements{Requests: corev1.ResourceList{corev1.ResourceStorage: storageQuantity}},
			},
		}},
	}), nil
}

func restrictedPodSecurityContext() *corev1.PodSecurityContext {
	return &corev1.PodSecurityContext{
		RunAsNonRoot: ptr.To(true),
		RunAsUser:    ptr.To(int64(1000)),
		RunAsGroup:   ptr.To(int64(1000)),
		FSGroup:      ptr.To(int64(1000)),
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
}

func restrictedContainerSecurityContext() *corev1.SecurityContext {
	return &corev1.SecurityContext{
		AllowPrivilegeEscalation: ptr.To(false),
		RunAsNonRoot:             ptr.To(true),
		RunAsUser:                ptr.To(int64(1000)),
		RunAsGroup:               ptr.To(int64(1000)),
		Capabilities: &corev1.Capabilities{
			Drop: []corev1.Capability{"ALL"},
		},
		SeccompProfile: &corev1.SeccompProfile{
			Type: corev1.SeccompProfileTypeRuntimeDefault,
		},
	}
}

type sandboxdSandboxSpec struct {
	SandboxOptions
	name                 string
	namespace            string
	labels               map[string]string
	annotations          map[string]string
	image                string
	environmentVariables []corev1.EnvVar
	rootDirectory        string
	dataVolumeName       string
	dataSubPathMounts    []corev1.VolumeMount
	authTokenDigest      string
	restartPolicy        corev1.RestartPolicy
	allowRootContainer   bool
	limits               corev1.ResourceList
	dataVolume           *corev1.Volume
	volumeClaims         []sandboxv1beta1.PersistentVolumeClaimTemplate
}

func buildSandboxdSandbox(spec sandboxdSandboxSpec) *sandboxv1beta1.Sandbox {
	serverCertSecret := spec.ServerCertSecret
	if serverCertSecret == "" {
		serverCertSecret = pki.ServerSecretName(spec.name)
	}
	caConfigMap := spec.CAConfigMap
	if caConfigMap == "" {
		caConfigMap = pki.DefaultCAConfigMapName
	}
	sandboxdImage := spec.SandboxdImage
	if sandboxdImage == "" {
		sandboxdImage = SandboxdImage
	}
	containerImage := spec.image
	if containerImage == "" {
		containerImage = DiscoveryImage
	}
	var limits corev1.ResourceList
	if spec.limits != nil {
		limits = spec.limits.DeepCopy()
	} else {
		limits = corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("2"),
			corev1.ResourceMemory: resource.MustParse("512Mi"),
		}
	}

	podSecurityContext := restrictedPodSecurityContext()
	containerSecurityContext := restrictedContainerSecurityContext()
	if spec.allowRootContainer {
		podSecurityContext = &corev1.PodSecurityContext{
			FSGroup: ptr.To(int64(1000)),
			SeccompProfile: &corev1.SeccompProfile{
				Type: corev1.SeccompProfileTypeRuntimeDefault,
			},
		}
		containerSecurityContext = &corev1.SecurityContext{
			SeccompProfile: &corev1.SeccompProfile{
				Type: corev1.SeccompProfileTypeRuntimeDefault,
			},
		}
	}

	command := []string{
		"/sandboxd-bin/sandboxd",
		"--root-dir=" + spec.rootDirectory,
		fmt.Sprintf("--rest-port=%d", SandboxdRESTPort),
		fmt.Sprintf("--grpc-port=%d", SandboxdGRPCPort),
		fmt.Sprintf("--health-port=%d", SandboxdHealthPort),
		"--auth-token-sha256=" + spec.authTokenDigest,
		"--tls-cert-file=/sandbox-tls/tls.crt",
		"--tls-key-file=/sandbox-tls/tls.key",
		"--tls-client-ca-file=/sandbox-ca/ca.crt",
		"--require-client-cert",
	}

	volumeMounts := []corev1.VolumeMount{
		{
			Name:      "sandboxd-bin",
			MountPath: "/sandboxd-bin",
			ReadOnly:  true,
		},
		{
			Name:      spec.dataVolumeName,
			MountPath: spec.rootDirectory,
		},
	}
	volumeMounts = append(volumeMounts, spec.dataSubPathMounts...)
	volumeMounts = append(volumeMounts,
		corev1.VolumeMount{
			Name:      "sandbox-tls",
			MountPath: "/sandbox-tls",
			ReadOnly:  true,
		},
		corev1.VolumeMount{
			Name:      "sandbox-ca",
			MountPath: "/sandbox-ca",
			ReadOnly:  true,
		},
	)

	volumes := []corev1.Volume{{Name: "sandboxd-bin", VolumeSource: corev1.VolumeSource{EmptyDir: &corev1.EmptyDirVolumeSource{}}}}
	if spec.dataVolume != nil {
		volumes = append(volumes, *spec.dataVolume)
	}
	volumes = append(volumes,
		corev1.Volume{
			Name: "sandbox-tls",
			VolumeSource: corev1.VolumeSource{
				Secret: &corev1.SecretVolumeSource{SecretName: serverCertSecret, DefaultMode: ptr.To(int32(0400))},
			},
		},
		corev1.Volume{
			Name: "sandbox-ca",
			VolumeSource: corev1.VolumeSource{
				ConfigMap: &corev1.ConfigMapVolumeSource{
					LocalObjectReference: corev1.LocalObjectReference{Name: caConfigMap},
					DefaultMode:          ptr.To(int32(0444)),
				},
			},
		},
	)

	var runtimeClassName *string
	if trimmed := strings.TrimSpace(spec.RuntimeClassName); trimmed != "" {
		runtimeClassName = ptr.To(trimmed)
	}

	return &sandboxv1beta1.Sandbox{
		TypeMeta: metav1.TypeMeta{
			APIVersion: sandboxv1beta1.GroupVersion.String(),
			Kind:       "Sandbox",
		},
		ObjectMeta: metav1.ObjectMeta{
			Name:        spec.name,
			Namespace:   spec.namespace,
			Labels:      spec.labels,
			Annotations: spec.annotations,
		},
		Spec: sandboxv1beta1.SandboxSpec{
			SandboxBlueprint: sandboxv1beta1.SandboxBlueprint{
				PodTemplate: sandboxv1beta1.PodTemplate{
					ObjectMeta: sandboxv1beta1.PodMetadata{
						Labels:      spec.labels,
						Annotations: spec.annotations,
					},
					Spec: corev1.PodSpec{
						RuntimeClassName:             runtimeClassName,
						AutomountServiceAccountToken: ptr.To(false),
						SecurityContext:              podSecurityContext,
						RestartPolicy:                spec.restartPolicy,
						InitContainers: []corev1.Container{
							{
								Name:  SandboxdInitContainerName,
								Image: sandboxdImage,
								Command: []string{
									"/bin/sh",
									"-c",
									"cp /usr/local/bin/sandboxd /sandboxd-bin/sandboxd",
								},
								SecurityContext: restrictedContainerSecurityContext(),
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("100m"),
										corev1.ResourceMemory: resource.MustParse("128Mi"),
									},
									Limits: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("500m"),
										corev1.ResourceMemory: resource.MustParse("512Mi"),
									},
								},
								VolumeMounts: []corev1.VolumeMount{
									{
										Name:      "sandboxd-bin",
										MountPath: "/sandboxd-bin",
									},
								},
							},
						},
						Containers: []corev1.Container{
							{
								Name:    DiscoveryContainerName,
								Image:   containerImage,
								Env:     spec.environmentVariables,
								Command: command,
								Ports: []corev1.ContainerPort{
									{
										Name:          "rest",
										ContainerPort: SandboxdRESTPort,
										Protocol:      corev1.ProtocolTCP,
									},
									{
										Name:          "grpc",
										ContainerPort: SandboxdGRPCPort,
										Protocol:      corev1.ProtocolTCP,
									},
									{
										Name:          "health",
										ContainerPort: SandboxdHealthPort,
										Protocol:      corev1.ProtocolTCP,
									},
								},
								ReadinessProbe: &corev1.Probe{
									ProbeHandler: corev1.ProbeHandler{
										HTTPGet: &corev1.HTTPGetAction{
											Path: "/v1/health",
											Port: intstr.FromInt(SandboxdHealthPort),
										},
									},
									InitialDelaySeconds: 1,
									PeriodSeconds:       1,
									TimeoutSeconds:      2,
									SuccessThreshold:    1,
									FailureThreshold:    3,
								},
								SecurityContext: containerSecurityContext,
								Resources: corev1.ResourceRequirements{
									Requests: corev1.ResourceList{
										corev1.ResourceCPU:    resource.MustParse("100m"),
										corev1.ResourceMemory: resource.MustParse("128Mi"),
									},
									Limits: limits,
								},
								VolumeMounts: volumeMounts,
							},
						},
						Volumes: volumes,
					},
				},
				VolumeClaimTemplates: spec.volumeClaims,
			},
		},
	}
}

// SandboxRESTPort returns the TCP port on which sandboxd serves its REST API in pod,
// reading the "rest" container port and falling back to SandboxdRESTPort if absent.
func SandboxRESTPort(pod *corev1.Pod) int {
	if pod != nil {
		for _, container := range pod.Spec.Containers {
			for _, port := range container.Ports {
				if port.Name == "rest" && port.ContainerPort > 0 {
					return int(port.ContainerPort)
				}
			}
		}
	}
	return SandboxdRESTPort
}

// SandboxWorkspaceRootForPod returns the sandboxd --root-dir path configured on pod,
// falling back to SandboxWorkspaceRoot when absent.
func SandboxWorkspaceRootForPod(pod *corev1.Pod) string {
	if pod != nil {
		for _, container := range pod.Spec.Containers {
			for _, args := range [][]string{container.Command, container.Args} {
				for index, arg := range args {
					if rootDirectory, ok := strings.CutPrefix(arg, "--root-dir="); ok && rootDirectory != "" {
						return rootDirectory
					}
					if arg == "--root-dir" && index+1 < len(args) && args[index+1] != "" {
						return args[index+1]
					}
				}
			}
		}
	}
	return SandboxWorkspaceRoot
}
