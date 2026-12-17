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
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/sandboxclient"
)

func buildHarborDiscoveryStdout(entries ...string) string {
	return strings.Join(entries, "\x00") + "\x00"
}

func TestReconcileDiscovery_HarborFallbackSynthesizesManifest(t *testing.T) {
	harborStdout := buildHarborDiscoveryStdout(
		"regex-log\t0\t0\t1",
		"[environment]\ndocker_image = \"alexgshaw/regex-log:20251031\"\ncpus = 2\nmemory = \"4G\"\n[verifier]\ntimeout_sec = 300\n[agent]\ntimeout_sec = 900\n",
		"tasks/compose-build\t1\t1\t1",
		"[environment]\ncpus = 1\nmemory_mb = 2048\n",
	)

	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) >= 3 && strings.Contains(cfg.Command[2], "./.evals/list") {
				return &sandboxclient.ExecuteResult{ExitCode: 127, Stderr: "sh: 1: ./.evals/list: not found"}, nil
			}
			if len(cfg.Command) >= 3 && strings.Contains(cfg.Command[2], "*/task.toml") {
				return &sandboxclient.ExecuteResult{ExitCode: 0, Stdout: harborStdout}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}

	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	fixture := newDiscoveringRunFixture(t, fakeClient)
	fixture.reconciler.ArtifactSink = sink
	if _, err := fixture.reconciler.Reconcile(t.Context(), fixture.req); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := fixture.client.Get(t.Context(), fixture.req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get Run: %v", err)
	}
	if updatedRun.Status.Phase != v1alpha1.RunPhaseDiscovered {
		t.Fatalf("phase = %s, want %s (message: %s)", updatedRun.Status.Phase, v1alpha1.RunPhaseDiscovered, updatedRun.Status.Message)
	}
	if updatedRun.Status.Discovery == nil || updatedRun.Status.Discovery.EvalCount != 2 {
		t.Fatalf("unexpected discovery status: %+v", updatedRun.Status.Discovery)
	}
	wantIDs := []string{"compose-build", "regex-log"}
	if !reflect.DeepEqual(updatedRun.Status.Discovery.EvalIDs, wantIDs) {
		t.Errorf("EvalIDs = %v, want %v", updatedRun.Status.Discovery.EvalIDs, wantIDs)
	}

	storedManifestBytes, err := sink.Load(t.Context(), updatedRun.Status.Discovery.ManifestPath)
	if err != nil {
		t.Fatalf("Load manifest: %v", err)
	}
	manifest, err := discovery.ParseManifest(storedManifestBytes)
	if err != nil {
		t.Fatalf("ParseManifest: %v", err)
	}
	if err := discovery.ValidateManifest(manifest); err != nil {
		t.Fatalf("ValidateManifest: %v", err)
	}
	if len(manifest.Evals) != 2 {
		t.Fatalf("stored manifest has %d evals, want 2", len(manifest.Evals))
	}
	composeEval := manifest.Evals[0]
	if composeEval.ID != "compose-build" || composeEval.Spec != "compose-build" || composeEval.ImageBuild == nil || composeEval.ImageBuild.Context != "tasks/compose-build/environment" {
		t.Errorf("unexpected compose-build eval: %+v", composeEval)
	}
	if composeEval.Agent == nil || composeEval.Agent.InstructionPath != "tasks/compose-build/instruction.md" {
		t.Errorf("unexpected compose-build agent: %+v", composeEval.Agent)
	}
	regexEval := manifest.Evals[1]
	if regexEval.ID != "regex-log" || regexEval.Spec != "regex-log" || regexEval.Image != "alexgshaw/regex-log:20251031" {
		t.Errorf("unexpected regex-log eval: %+v", regexEval)
	}
	if regexEval.Agent == nil || regexEval.Agent.InstructionPath != "regex-log/instruction.md" {
		t.Errorf("unexpected regex-log agent: %+v", regexEval.Agent)
	}
	for _, eval := range manifest.Evals {
		if eval.RepoCheckout != v1alpha1.RepoCheckoutVerifyOnly {
			t.Errorf("%s repoCheckout = %q, want verify-only", eval.ID, eval.RepoCheckout)
		}
	}
}

func TestReconcileDiscovery_HarborFallbackSkippedWhenEvalsListExists(t *testing.T) {
	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) >= 3 && strings.Contains(cfg.Command[2], "./.evals/list") {
				return &sandboxclient.ExecuteResult{ExitCode: 127, Stderr: "python3: not found"}, nil
			}
			if len(cfg.Command) >= 3 && strings.Contains(cfg.Command[2], "*/task.toml") {
				return &sandboxclient.ExecuteResult{ExitCode: discovery.HarborDiscoveryExitListExists}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}

	fixture := newDiscoveringRunFixture(t, fakeClient)
	if _, err := fixture.reconciler.Reconcile(t.Context(), fixture.req); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := fixture.client.Get(t.Context(), fixture.req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get Run: %v", err)
	}
	if updatedRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("phase = %s, want Failed", updatedRun.Status.Phase)
	}
	if !strings.Contains(updatedRun.Status.Message, evalsListNotFoundOrNotExecutableMessage) {
		t.Errorf("message = %q, want %q", updatedRun.Status.Message, evalsListNotFoundOrNotExecutableMessage)
	}
	if !strings.Contains(updatedRun.Status.Message, "python3: not found") {
		t.Errorf("message = %q, want original ./.evals/list stderr", updatedRun.Status.Message)
	}
}

func TestReconcileDiscovery_HarborFallbackFailsOnInvalidTask(t *testing.T) {
	fakeClient := &sandboxclient.FakeClient{
		ExecFn: func(call int, ctx context.Context, cfg sandboxclient.ProcessConfig) (*sandboxclient.ExecuteResult, error) {
			if len(cfg.Command) >= 3 && strings.Contains(cfg.Command[2], "./.evals/list") {
				return &sandboxclient.ExecuteResult{ExitCode: 127, Stderr: "sh: 1: ./.evals/list: not found"}, nil
			}
			if len(cfg.Command) >= 3 && strings.Contains(cfg.Command[2], "*/task.toml") {
				return &sandboxclient.ExecuteResult{
					ExitCode: 0,
					Stdout:   buildHarborDiscoveryStdout("broken-task\t0\t0\t1", "[environment]\ncpus = 1\n"),
				}, nil
			}
			return &sandboxclient.ExecuteResult{ExitCode: 0}, nil
		},
	}

	fixture := newDiscoveringRunFixture(t, fakeClient)
	if _, err := fixture.reconciler.Reconcile(t.Context(), fixture.req); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := fixture.client.Get(t.Context(), fixture.req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get Run: %v", err)
	}
	if updatedRun.Status.Phase != v1alpha1.RunPhaseFailed {
		t.Fatalf("phase = %s, want Failed", updatedRun.Status.Phase)
	}
	if !strings.Contains(updatedRun.Status.Message, "step harbor discovery failed") || !strings.Contains(updatedRun.Status.Message, "no environment.docker_image") {
		t.Errorf("unexpected failure message: %q", updatedRun.Status.Message)
	}
}

func TestReconcileDiscovery_YAMLManifestStoredAsNormalizedJSON(t *testing.T) {
	yamlManifest := `
evalSets:
  - name: yaml-suite
    image: python:3.12-slim
    resources:
      - type: sandbox
    evals:
      - id: yaml/eval-one
        spec: suite.py@one
        command: ["pytest"]
`
	sink := &artifacts.LocalDirStore{BaseDir: t.TempDir()}
	fixture := newDiscoveringRunFixture(t, &sandboxclient.FakeClient{
		ListStdout: yamlManifest,
	})
	fixture.reconciler.ArtifactSink = sink

	if _, err := fixture.reconciler.Reconcile(t.Context(), fixture.req); err != nil {
		t.Fatalf("Reconcile error: %v", err)
	}

	var updatedRun v1alpha1.Run
	if err := fixture.client.Get(t.Context(), fixture.req.NamespacedName, &updatedRun); err != nil {
		t.Fatalf("get Run: %v", err)
	}
	if updatedRun.Status.Phase != v1alpha1.RunPhaseDiscovered {
		t.Fatalf("phase = %s, want Discovered (message: %s)", updatedRun.Status.Phase, updatedRun.Status.Message)
	}

	storedBytes, err := sink.Load(t.Context(), updatedRun.Status.Discovery.ManifestPath)
	if err != nil {
		t.Fatalf("Load manifest: %v", err)
	}
	var storedManifest v1alpha1.Manifest
	if err := json.Unmarshal(storedBytes, &storedManifest); err != nil {
		t.Fatalf("stored manifest.json is not valid JSON: %v\ncontent:\n%s", err, string(storedBytes))
	}
	if len(storedManifest.Evals) != 1 || storedManifest.Evals[0].ID != "yaml/eval-one" || storedManifest.Evals[0].EvalSet != "yaml-suite" {
		t.Fatalf("unexpected normalized stored manifest: %+v", storedManifest)
	}
	if len(storedManifest.EvalSets) != 1 || len(storedManifest.EvalSets[0].Evals) != 0 {
		t.Errorf("expected normalized evalSet with empty nested evals, got: %+v", storedManifest.EvalSets)
	}
}
