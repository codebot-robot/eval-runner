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
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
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

func TestGitMirrorSkipsCheckoutInitContainer(t *testing.T) {
	run := &v1alpha1.Run{
		ObjectMeta: metav1.ObjectMeta{Name: "run-mirror", Namespace: "eval-runner"},
		Spec:       v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo.git", Commit: "0123456789abcdef0123456789abcdef01234567"}},
	}
	eval := v1alpha1.ManifestEval{
		ID:        "eval-1",
		Image:     "example/image:v1",
		Command:   []string{"echo", "ok"},
		Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
	}
	evalSet := v1alpha1.ManifestEvalSet{
		Name:      "set-1",
		Image:     "example/image:v1",
		Resources: []v1alpha1.ManifestResource{{Type: v1alpha1.ResourceTypeSandbox}},
	}
	prebuild := v1alpha1.ManifestPrebuild{
		Image:   "example/image:v1",
		Command: []string{"make", "build"},
	}

	for _, testCase := range []struct {
		name             string
		gitMirror        *GitMirror
		wantInitCheckout bool
	}{
		{name: "disabled", gitMirror: nil, wantInitCheckout: true},
		{name: "enabled", gitMirror: NewGitMirror(GitMirrorOptions{}), wantInitCheckout: false},
	} {
		t.Run(testCase.name, func(t *testing.T) {
			reconciler := &RunReconciler{
				InstanceID:       "controller-1",
				SandboxNamespace: "eval-runner-sandbox",
				GitMirror:        testCase.gitMirror,
			}
			evalSandbox := reconciler.buildPendingTaskSandbox(run, nil, v1alpha1.EvalStatus{ID: eval.ID}, &eval, "eval-sandbox", "token")
			if got := sandboxHasInitContainer(evalSandbox, discovery.RepoCheckoutInitContainerName); got != testCase.wantInitCheckout {
				t.Errorf("eval sandbox has %s = %v, want %v", discovery.RepoCheckoutInitContainerName, got, testCase.wantInitCheckout)
			}
			evalSetSandbox := reconciler.buildTaskSetSandbox(run, nil, evalSet, "0", "evalset-sandbox", "token", nil)
			if got := sandboxHasInitContainer(evalSetSandbox, discovery.RepoCheckoutInitContainerName); got != testCase.wantInitCheckout {
				t.Errorf("evalSet sandbox has %s = %v, want %v", discovery.RepoCheckoutInitContainerName, got, testCase.wantInitCheckout)
			}
			prebuildSandbox := reconciler.buildPrebuildSandbox(run, "build-1", prebuild, "prebuild-sandbox", "token", "", nil, "")
			if got := sandboxHasInitContainer(prebuildSandbox, discovery.RepoCheckoutInitContainerName); got != testCase.wantInitCheckout {
				t.Errorf("prebuild sandbox has %s = %v, want %v", discovery.RepoCheckoutInitContainerName, got, testCase.wantInitCheckout)
			}
		})
	}
}

func TestShouldPopulateRepoFromGitMirror(t *testing.T) {
	runWithRepo := &v1alpha1.Run{Spec: v1alpha1.RunSpec{Repo: v1alpha1.RepoSpec{URL: "https://example.com/repo.git", Commit: "0123456789abcdef0123456789abcdef01234567"}}}
	runWithoutRepo := &v1alpha1.Run{}
	mirrorEnabled := &RunReconciler{GitMirror: NewGitMirror(GitMirrorOptions{})}
	mirrorDisabled := &RunReconciler{}
	podWithoutCheckout := &corev1.Pod{Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: discovery.SandboxdInitContainerName}}}}
	podWithCheckout := &corev1.Pod{Spec: corev1.PodSpec{InitContainers: []corev1.Container{{Name: discovery.SandboxdInitContainerName}, {Name: discovery.RepoCheckoutInitContainerName}}}}

	testCases := []struct {
		name       string
		reconciler *RunReconciler
		run        *v1alpha1.Run
		mode       v1alpha1.ManifestRepoCheckoutMode
		pod        *corev1.Pod
		want       bool
	}{
		{name: "disabled", reconciler: mirrorDisabled, run: runWithRepo, mode: v1alpha1.RepoCheckoutAlways, pod: podWithoutCheckout, want: false},
		{name: "enabled default mode", reconciler: mirrorEnabled, run: runWithRepo, mode: "", pod: podWithoutCheckout, want: true},
		{name: "enabled verify-only preserves staging", reconciler: mirrorEnabled, run: runWithRepo, mode: v1alpha1.RepoCheckoutVerifyOnly, pod: podWithoutCheckout, want: false},
		{name: "enabled none", reconciler: mirrorEnabled, run: runWithRepo, mode: v1alpha1.RepoCheckoutNone, pod: podWithoutCheckout, want: false},
		{name: "enabled without repo URL", reconciler: mirrorEnabled, run: runWithoutRepo, mode: v1alpha1.RepoCheckoutAlways, pod: podWithoutCheckout, want: false},
		{name: "skips pre-existing checkout-repo pod", reconciler: mirrorEnabled, run: runWithRepo, mode: v1alpha1.RepoCheckoutAlways, pod: podWithCheckout, want: false},
	}
	for _, testCase := range testCases {
		t.Run(testCase.name, func(t *testing.T) {
			if got := testCase.reconciler.shouldPopulateRepoFromGitMirror(testCase.run, testCase.mode, testCase.pod); got != testCase.want {
				t.Errorf("shouldPopulateRepoFromGitMirror() = %v, want %v", got, testCase.want)
			}
		})
	}
}
