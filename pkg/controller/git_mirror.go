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
	"strings"
	"sync"

	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/pki"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const gitMirrorAuthSecretName = "git-mirror-auth"

// ErrGitMirrorNotReady indicates that the git-mirror Sandbox pod is not yet Running and Ready.
var ErrGitMirrorNotReady = errors.New("git-mirror sandbox is not ready")

// GitMirrorOptions configures a GitMirror managing the PVC-backed git-mirror Sandbox.
type GitMirrorOptions struct {
	Client              client.Client
	APIReader           client.Reader
	PKIManager          *pki.Manager
	ClientFactory       sandboxclient.Factory
	ClientCache         *SandboxClientCache
	ControllerNamespace string
	SandboxNamespace    string
	StorageSize         string
	SandboxOptions      discovery.SandboxOptions
}

// GitMirror manages a dedicated PVC-backed Sandbox holding bare git mirrors accessed over sandboxd.
type GitMirror struct {
	options           GitMirrorOptions
	stateMu           sync.Mutex
	authToken         string
	activePodKey      types.NamespacedName
	repositoryLocksMu sync.Mutex
	repositoryLocks   map[string]*sync.RWMutex
}

// NewGitMirror returns a GitMirror configured with options and defaults for unset fields.
func NewGitMirror(options GitMirrorOptions) *GitMirror {
	if options.ClientFactory == nil {
		options.ClientFactory = sandboxclient.DefaultFactory()
	}
	if options.ClientCache == nil {
		options.ClientCache = NewSandboxClientCache(SandboxClientCacheOptions{})
	}
	if options.ControllerNamespace == "" {
		options.ControllerNamespace = discovery.DefaultControllerNamespace
	}
	if options.SandboxNamespace == "" {
		options.SandboxNamespace = discovery.DefaultSandboxNamespace
	}
	if strings.TrimSpace(options.StorageSize) == "" {
		options.StorageSize = discovery.DefaultGitMirrorStorageSize
	}
	return &GitMirror{options: options}
}

// EnsureSandbox ensures the git-mirror Sandbox and auth/TLS secrets exist and returns a client once Ready.
func (mirror *GitMirror) EnsureSandbox(ctx context.Context) (sandboxclient.Client, error) {
	cached, err := mirror.ensureCachedClient(ctx)
	if err != nil {
		return nil, err
	}
	return cached.Client(), nil
}

// Close closes the active cached sandboxd client held by GitMirror.
func (mirror *GitMirror) Close() {
	mirror.stateMu.Lock()
	activeKey := mirror.activePodKey
	mirror.activePodKey = types.NamespacedName{}
	mirror.stateMu.Unlock()
	if activeKey.Name != "" {
		mirror.options.ClientCache.Close(activeKey)
	}
}

func (mirror *GitMirror) ensureCachedClient(ctx context.Context) (*CachedSandboxClient, error) {
	if mirror.options.Client == nil {
		return nil, errors.New("kubernetes client is required for git-mirror")
	}
	authToken, err := mirror.ensureAuthToken(ctx)
	if err != nil {
		return nil, err
	}
	pod, err := mirror.ensureReadyPod(ctx, authToken)
	if err != nil {
		return nil, err
	}
	cacheKey := types.NamespacedName{
		Namespace: mirror.options.SandboxNamespace,
		Name:      fmt.Sprintf("%s/%s/%s", discovery.DefaultGitMirrorSandboxName, pod.UID, pod.Status.PodIP),
	}
	cached, err := mirror.options.ClientCache.Get(ctx, cacheKey, func(context.Context) (sandboxclient.Client, error) {
		dialOptions := []sandboxclient.Option{
			sandboxclient.WithAuthToken(authToken),
			sandboxclient.WithRESTPort(discovery.SandboxRESTPort(pod)),
			sandboxclient.WithWorkspaceRoot(discovery.SandboxWorkspaceRootForPod(pod)),
		}
		if mirror.options.PKIManager != nil {
			if tlsConfig := mirror.options.PKIManager.ClientTLSConfig(discovery.DefaultGitMirrorSandboxName, mirror.options.SandboxNamespace); tlsConfig != nil {
				dialOptions = append(dialOptions, sandboxclient.WithTLSConfig(tlsConfig))
			}
		}
		return mirror.options.ClientFactory.NewClient(pod.Status.PodIP, dialOptions...)
	})
	if err != nil {
		return nil, fmt.Errorf("dial git-mirror sandbox %s/%s (%s): %w", pod.Namespace, pod.Name, pod.Status.PodIP, err)
	}
	mirror.stateMu.Lock()
	previousKey := mirror.activePodKey
	mirror.activePodKey = cacheKey
	mirror.stateMu.Unlock()
	if previousKey.Name != "" && previousKey != cacheKey {
		mirror.options.ClientCache.Close(previousKey)
	}
	return cached, nil
}

func (mirror *GitMirror) ensureAuthToken(ctx context.Context) (string, error) {
	mirror.stateMu.Lock()
	cachedToken := mirror.authToken
	mirror.stateMu.Unlock()
	if cachedToken != "" {
		return cachedToken, nil
	}
	secretKey := types.NamespacedName{Namespace: mirror.options.ControllerNamespace, Name: gitMirrorAuthSecretName}
	token, err := ensureAuthTokenSecret(ctx, mirror.options.Client, mirror.options.APIReader, secretKey, nil)
	if err != nil {
		return "", err
	}
	mirror.stateMu.Lock()
	mirror.authToken = token
	mirror.stateMu.Unlock()
	return token, nil
}

func (mirror *GitMirror) ensureReadyPod(ctx context.Context, authToken string) (*corev1.Pod, error) {
	if mirror.options.PKIManager != nil {
		if _, err := mirror.options.PKIManager.EnsureServerCertSecret(ctx, discovery.DefaultGitMirrorSandboxName, pki.DefaultCATTL); err != nil {
			return nil, fmt.Errorf("ensure git-mirror server certificate: %w", err)
		}
	}
	sandboxKey := types.NamespacedName{Namespace: mirror.options.SandboxNamespace, Name: discovery.DefaultGitMirrorSandboxName}
	var sandbox sandboxv1beta1.Sandbox
	if err := mirror.options.Client.Get(ctx, sandboxKey, &sandbox); apierrors.IsNotFound(err) {
		desired, buildErr := discovery.BuildGitMirrorSandbox(mirror.options.SandboxNamespace, discovery.AuthTokenDigest(authToken), mirror.options.StorageSize, mirror.options.SandboxOptions)
		if buildErr != nil {
			return nil, fmt.Errorf("build git-mirror sandbox %s: %w", sandboxKey, buildErr)
		}
		if createErr := mirror.options.Client.Create(ctx, desired); createErr != nil && !apierrors.IsAlreadyExists(createErr) {
			return nil, fmt.Errorf("create git-mirror sandbox %s: %w", sandboxKey, createErr)
		}
		return nil, ErrGitMirrorNotReady
	} else if err != nil {
		return nil, fmt.Errorf("get git-mirror sandbox %s: %w", sandboxKey, err)
	}
	if sandbox.DeletionTimestamp != nil {
		return nil, fmt.Errorf("git-mirror sandbox %s is terminating: %w", sandboxKey, ErrGitMirrorNotReady)
	}
	var pod corev1.Pod
	if err := mirror.options.Client.Get(ctx, sandboxKey, &pod); err != nil {
		if apierrors.IsNotFound(err) {
			return nil, ErrGitMirrorNotReady
		}
		return nil, fmt.Errorf("get git-mirror pod %s: %w", sandboxKey, err)
	}
	if !isUsableSandboxPod(&pod, sandbox.UID) || !isPodReady(&pod) || pod.Status.PodIP == "" {
		return nil, ErrGitMirrorNotReady
	}
	return &pod, nil
}
