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
	"io"
	"os"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/utils/ptr"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	sandboxv1beta1 "sigs.k8s.io/agent-sandbox/api/v1beta1"
)

func TestGitMirrorRepoKey(t *testing.T) {
	keyA, err := GitMirrorRepoKey("https://github.com/gke-labs/eval-runner")
	keyB, errB := GitMirrorRepoKey("https://GITHUB.COM/gke-labs/eval-runner.git/")
	if err != nil || errB != nil || keyA != keyB {
		t.Fatalf("equivalent URLs = (%q, %v) vs (%q, %v)", keyA, err, keyB, errB)
	}
	if keyOther, err := GitMirrorRepoKey("https://github.com/gke-labs/eval_runner"); err != nil || keyA == keyOther {
		t.Errorf("distinct URLs collided: err=%v keyA=%q keyOther=%q", err, keyA, keyOther)
	}
	for _, invalidURL := range []string{"", "   ", "--upload-pack=evil", "https://example.com/repo" + string(rune(0x0a))} {
		if _, err := GitMirrorRepoKey(invalidURL); err == nil {
			t.Errorf("expected error for invalid URL %q", invalidURL)
		}
	}
}

func TestGitMirrorValidation(t *testing.T) {
	for _, invalidCommit := range []string{"", "--all", "main..HEAD", "HEAD@{0}", "bad.lock", "a b"} {
		if err := validateGitMirrorCommit(invalidCommit); err == nil {
			t.Errorf("expected error for invalid commit %q", invalidCommit)
		}
	}
	if err := validateGitMirrorCommit("0123456789abcdef0123456789abcdef01234567"); err != nil {
		t.Errorf("unexpected error for valid commit SHA: %v", err)
	}
	for _, invalidPath := range []string{"", ".", "..", "../outside", "/etc/passwd", "-flag", ":(exclude)foo"} {
		if _, err := validateGitMirrorRelativePath(invalidPath); err == nil {
			t.Errorf("expected error for invalid path %q", invalidPath)
		}
	}
	if got, err := validateGitMirrorRelativePath("./sub/file.txt"); err != nil || got != "sub/file.txt" {
		t.Errorf("validateGitMirrorRelativePath = (%q, %v), want (%q, nil)", got, err, "sub/file.txt")
	}
	for _, invalidDirectory := range []string{"", " ", ".", "..", "/", "../repo", "-rf", "/repo\n"} {
		if _, err := validateSandboxExtractDirectory(invalidDirectory); err == nil {
			t.Errorf("expected error for invalid target directory %q", invalidDirectory)
		}
	}
	if got, err := validateSandboxExtractDirectory(discovery.SandboxRepoDirectory + "/"); err != nil || got != discovery.SandboxRepoDirectory {
		t.Errorf("validateSandboxExtractDirectory = (%q, %v), want (%q, nil)", got, err, discovery.SandboxRepoDirectory)
	}
}

func newReadyTestSandboxPod(name, namespace string, sandboxUID types.UID, podIP string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Name: name, Namespace: namespace,
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "agents.x-k8s.io/v1beta1", Kind: "Sandbox", Name: name, UID: sandboxUID, Controller: ptr.To(true),
			}},
		},
		Status: corev1.PodStatus{
			Phase: corev1.PodRunning, PodIP: podIP,
			Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}},
		},
	}
}

func TestGitMirrorDiscoveryCheckout(t *testing.T) {
	scheme := setupScheme(t)
	const commitSHA = "0123456789abcdef0123456789abcdef01234567"
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "mirror-run", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://github.com/gke-labs/eval-runner", Commit: commitSHA}},
		Status:     v1alpha1.RunStatus{Phase: v1alpha1.RunPhaseDiscovering},
	}
	discoverySandboxName := discovery.SandboxNameForRun(run.Name)
	discoverySandbox := &sandboxv1beta1.Sandbox{
		ObjectMeta: metav1.ObjectMeta{
			Name: discoverySandboxName, Namespace: "eval-runner-sandbox", UID: "disc-uid-1",
			Labels: map[string]string{
				discovery.LabelRunName: run.Name, discovery.LabelRunNamespace: run.Namespace, discovery.LabelRole: discovery.RoleDiscovery,
			},
		},
	}
	kubeClient := fake.NewClientBuilder().WithScheme(scheme).
		WithObjects(run, discoverySandbox, newReadyTestSandboxPod(discoverySandboxName, "eval-runner-sandbox", discoverySandbox.UID, "10.0.0.10")).
		WithStatusSubresource(run).Build()

	mirrorClient := &sandboxclient.FakeClient{
		ReadFileToFn: func(_ context.Context, _ string, destination io.Writer, _ int64) (int64, error) {
			written, err := destination.Write([]byte("repo-tarball"))
			return int64(written), err
		},
	}
	discoveryClient := &sandboxclient.FakeClient{ManifestBytes: []byte(`{"evals":[{"id":"sample-1","spec":"eval.py"}]}`)}
	gitMirror := NewGitMirror(GitMirrorOptions{
		Client: kubeClient, APIReader: kubeClient, ClientFactory: mirrorClient,
		ControllerNamespace: "eval-runner", SandboxNamespace: "eval-runner-sandbox",
	})
	defer gitMirror.Close()

	reconciler := &RunReconciler{
		Client: kubeClient, APIReader: kubeClient, Scheme: scheme, SandboxClient: discoveryClient, GitMirror: gitMirror,
		ControllerNamespace: "eval-runner", SandboxNamespace: "eval-runner-sandbox",
		ArtifactSink: &artifacts.LocalDirSink{BaseDir: t.TempDir()},
	}
	req := ctrl.Request{NamespacedName: types.NamespacedName{Namespace: run.Namespace, Name: run.Name}}

	// 1. Reconcile creates the git-mirror Sandbox and requeues while its pod is not yet Ready.
	res, err := reconciler.Reconcile(t.Context(), req)
	if err != nil || res.RequeueAfter == 0 {
		t.Fatalf("first Reconcile = (%+v, %v), want RequeueAfter > 0 and nil error", res, err)
	}
	var mirrorSandbox sandboxv1beta1.Sandbox
	if err := kubeClient.Get(t.Context(), types.NamespacedName{Namespace: "eval-runner-sandbox", Name: discovery.DefaultGitMirrorSandboxName}, &mirrorSandbox); err != nil {
		t.Fatalf("expected git-mirror Sandbox to be created: %v", err)
	}
	mirrorSandbox.UID = "mirror-uid-ready"
	if err := kubeClient.Update(t.Context(), &mirrorSandbox); err != nil {
		t.Fatalf("update git-mirror Sandbox UID: %v", err)
	}
	if err := kubeClient.Create(t.Context(), newReadyTestSandboxPod(discovery.DefaultGitMirrorSandboxName, "eval-runner-sandbox", mirrorSandbox.UID, "10.0.0.50")); err != nil {
		t.Fatalf("create ready git-mirror Pod: %v", err)
	}

	// 2. Once Ready, Reconcile streams the mirror archive into the discovery sandbox and finishes discovery without git clone.
	if _, err := reconciler.Reconcile(t.Context(), req); err != nil {
		t.Fatalf("second Reconcile error: %v", err)
	}
	var updatedRun v1alpha1.Run
	if err := kubeClient.Get(t.Context(), req.NamespacedName, &updatedRun); err != nil || updatedRun.Status.Phase != v1alpha1.RunPhaseDiscovered {
		t.Fatalf("Run = (phase=%q message=%q err=%v), want Discovered", updatedRun.Status.Phase, updatedRun.Status.Message, err)
	}
	if len(discoveryClient.WriteFileCalls) != 1 || string(discoveryClient.WriteFileCalls[0].Data) != "repo-tarball" || discoveryClient.WriteFileCalls[0].Mode != 0o600 {
		t.Errorf("discovery WriteFileCalls = %+v, want single 0600 tarball upload", discoveryClient.WriteFileCalls)
	}
	sawExtract := false
	for _, call := range discoveryClient.Calls {
		if len(call.Command) > 0 && call.Command[0] == "git" {
			t.Errorf("unexpected git command in discovery sandbox: %v", call.Command)
		}
		if strings.Contains(strings.Join(call.Command, " "), "tar -xf") && call.Command[len(call.Command)-1] == discovery.SandboxRepoDirectory {
			sawExtract = true
		}
	}
	if !sawExtract {
		t.Errorf("expected tar extraction into %s, got calls %+v", discovery.SandboxRepoDirectory, discoveryClient.Calls)
	}

	// 3. Target sandbox Unavailable error is returned instead of a derived context.Canceled error.
	unavailableErr := status.Error(codes.Unavailable, "target sandbox unreachable")
	failingTarget := &sandboxclient.FakeClient{
		WriteFileFromFn: func(context.Context, string, io.Reader, os.FileMode) error { return unavailableErr },
	}
	if err := gitMirror.ExtractArchiveToSandbox(t.Context(), failingTarget, run.Spec.Repo.URL, commitSHA, nil, discovery.SandboxRepoDirectory); !errors.Is(err, unavailableErr) {
		t.Errorf("ExtractArchiveToSandbox error = %v, want %v", err, unavailableErr)
	}
}
