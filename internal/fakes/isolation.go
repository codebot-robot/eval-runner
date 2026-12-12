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

package fakes

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/gke-labs/eval-runner/pkg/artifacts"
)

type evalArtifactFixture struct {
	label            string
	metadata         artifacts.RunMetadata
	results          []byte
	agent            []byte
	verifier         []byte
	storedResults    artifacts.StoredArtifact
	agentLocation    string
	verifierLocation string
}

// AssertPerEvalArtifactIsolationByRunName verifies that an artifact sink keeps
// commit-shared artifacts under runs/<commit>/, isolates per-eval artifacts by
// RunName for multiple Runs on the same commit and eval ID, and preserves
// backward-compatible reads of legacy runs/<commit>/<evalID>/... paths.
func AssertPerEvalArtifactIsolationByRunName(
	t *testing.T,
	sink artifacts.ArtifactSink,
	evalFileStorer artifacts.EvalFileStorer,
	prebuildStorer artifacts.PrebuildMarkerStorer,
) {
	t.Helper()
	ctx := t.Context()
	commit := "deadbeef1234"
	evalID := "docs/readme_comprehension"

	assertCommitSharedArtifacts(t, ctx, sink, prebuildStorer, commit)

	legacy := storeEvalArtifactFixture(t, ctx, sink, evalFileStorer, evalArtifactFixture{
		label:    "legacy",
		metadata: makeRunMetadata(commit, "", evalID, "google/legacy-model", 2, 0, 0.25),
		results:  []byte(`{"run":"legacy","score":0.25}`),
		verifier: []byte("legacy verifier output\n"),
	})
	runA := storeEvalArtifactFixture(t, ctx, sink, evalFileStorer, evalArtifactFixture{
		label:    "runA",
		metadata: makeRunMetadata(commit, "run-gemini-4-neon", evalID, "google/gemini-4-neon", 4, 4, 1.0),
		results:  []byte(`{"run":"run-gemini-4-neon","score":1.0}`),
		agent:    []byte(`{"model":"gemini-4-neon","steps":3}`),
		verifier: []byte("verifier pass for gemini-4-neon\n"),
	})
	runB := storeEvalArtifactFixture(t, ctx, sink, evalFileStorer, evalArtifactFixture{
		label:    "runB",
		metadata: makeRunMetadata(commit, "run-gemini-3-7-flash", evalID, "google/gemini-3.7-flash", 6, 3, 0.5),
		results:  []byte(`{"run":"run-gemini-3-7-flash","score":0.5}`),
		agent:    []byte(`{"model":"gemini-3.7-flash","steps":7}`),
		verifier: []byte("verifier mixed for gemini-3.7-flash\n"),
	})

	assertDistinctLocations(t, sink.ArtifactPrefix(commit), legacy, runA, runB)
	assertEvalArtifactFixtureReadable(t, ctx, sink, legacy)
	assertEvalArtifactFixtureReadable(t, ctx, sink, runA)
	assertEvalArtifactFixtureReadable(t, ctx, sink, runB)
}

func makeRunMetadata(commit, runName, evalID, model string, sampleCount, successes int, rate float64) artifacts.RunMetadata {
	return artifacts.RunMetadata{
		Commit:       commit,
		RunName:      runName,
		RunNamespace: "eval-runner",
		EvalID:       evalID,
		Model:        model,
		SampleCount:  sampleCount,
		Successes:    successes,
		MeanScore:    &rate,
		SuccessRate:  &rate,
	}
}

func assertCommitSharedArtifacts(
	t *testing.T,
	ctx context.Context,
	sink artifacts.ArtifactSink,
	prebuildStorer artifacts.PrebuildMarkerStorer,
	commit string,
) {
	t.Helper()
	prefix := sink.ArtifactPrefix(commit)

	manifestURI, err := sink.StoreManifest(ctx, artifacts.RunMetadata{
		Commit:  commit,
		RunName: "run-gemini-4-neon",
	}, []byte(`{"evals":[{"id":"docs/readme_comprehension"}]}`))
	if err != nil {
		t.Fatalf("StoreManifest failed: %v", err)
	}
	if want := prefix + "manifest.json"; manifestURI != want {
		t.Errorf("manifest URI = %q, want %q", manifestURI, want)
	}

	prebuildURI, err := prebuildStorer.StorePrebuildMarker(
		ctx,
		commit,
		"base-env",
		[]byte(`{"commit":"deadbeef1234","prebuildName":"base-env"}`),
	)
	if err != nil {
		t.Fatalf("StorePrebuildMarker failed: %v", err)
	}
	if want := prefix + "prebuilds/base-env/done.json"; prebuildURI != want {
		t.Errorf("prebuild URI = %q, want %q", prebuildURI, want)
	}
}

func storeEvalArtifactFixture(
	t *testing.T,
	ctx context.Context,
	sink artifacts.ArtifactSink,
	evalFileStorer artifacts.EvalFileStorer,
	fixture evalArtifactFixture,
) evalArtifactFixture {
	t.Helper()
	var err error
	fixture.storedResults, err = sink.StoreArtifact(ctx, fixture.metadata, "results.json", fixture.results)
	if err != nil {
		t.Fatalf("StoreArtifact %s failed: %v", fixture.label, err)
	}
	if len(fixture.agent) > 0 {
		fixture.agentLocation, err = evalFileStorer.StoreEvalFile(ctx, fixture.metadata, "agent.json", fixture.agent)
		if err != nil {
			t.Fatalf("StoreEvalFile agent.json %s failed: %v", fixture.label, err)
		}
	}
	if len(fixture.verifier) > 0 {
		fixture.verifierLocation, err = evalFileStorer.StoreEvalFile(ctx, fixture.metadata, "logs-verifier.log", fixture.verifier)
		if err != nil {
			t.Fatalf("StoreEvalFile logs-verifier.log %s failed: %v", fixture.label, err)
		}
	}
	return fixture
}

func assertDistinctLocations(t *testing.T, prefix string, legacy, runA, runB evalArtifactFixture) {
	t.Helper()
	for _, fixture := range []evalArtifactFixture{legacy, runA, runB} {
		location := fixture.storedResults.Location
		if !strings.HasPrefix(location, prefix) {
			t.Errorf("%s location %q does not have commit prefix %q", fixture.label, location, prefix)
		}
		if fixture.metadata.RunName != "" && !strings.Contains(location, "/"+fixture.metadata.RunName+"/") {
			t.Errorf("%s location %q missing RunName segment %q", fixture.label, location, fixture.metadata.RunName)
		}
	}
	if strings.Contains(legacy.storedResults.Location, "/run-gemini-") {
		t.Errorf("legacy location %q unexpectedly contains RunName", legacy.storedResults.Location)
	}
	if runA.storedResults.Location == runB.storedResults.Location ||
		runA.storedResults.Location == legacy.storedResults.Location ||
		runB.storedResults.Location == legacy.storedResults.Location {
		t.Fatalf(
			"locations collided: legacy=%q runA=%q runB=%q",
			legacy.storedResults.Location,
			runA.storedResults.Location,
			runB.storedResults.Location,
		)
	}
}

func assertEvalArtifactFixtureReadable(
	t *testing.T,
	ctx context.Context,
	sink artifacts.ArtifactSink,
	fixture evalArtifactFixture,
) {
	t.Helper()
	assertStoredContent(t, ctx, sink, fixture.label+" results.json", fixture.storedResults.Location, fixture.results, fixture.storedResults.Hash)
	if fixture.agentLocation != "" {
		assertStoredContent(t, ctx, sink, fixture.label+" agent.json", fixture.agentLocation, fixture.agent, "")
	}
	if fixture.verifierLocation != "" {
		assertStoredContent(t, ctx, sink, fixture.label+" logs-verifier.log", fixture.verifierLocation, fixture.verifier, "")
	}

	summary, err := artifacts.ReadEvalSummary(ctx, sink, fixture.storedResults.Location)
	if err != nil {
		t.Fatalf("ReadEvalSummary %s failed: %v", fixture.label, err)
	}
	if summary.RunName != fixture.metadata.RunName ||
		summary.Model != fixture.metadata.Model ||
		summary.SampleCount != fixture.metadata.SampleCount ||
		summary.Successes != fixture.metadata.Successes ||
		summary.LogHash != fixture.storedResults.Hash {
		t.Errorf("%s summary mismatch: %+v", fixture.label, summary)
	}
}

func assertStoredContent(
	t *testing.T,
	ctx context.Context,
	sink artifacts.ArtifactSink,
	label string,
	location string,
	want []byte,
	wantHash string,
) {
	t.Helper()
	loaded, err := sink.Load(ctx, location)
	if err != nil {
		t.Fatalf("Load %s (%s) failed: %v", label, location, err)
	}
	if string(loaded) != string(want) {
		t.Errorf("Load %s = %q, want %q", label, loaded, want)
	}
	if wantHash != "" && artifacts.ArtifactHash(loaded) != wantHash {
		t.Errorf("%s hash mismatch: got %s, want %s", label, artifacts.ArtifactHash(loaded), wantHash)
	}

	stream, err := sink.OpenStream(ctx, location, wantHash)
	if err != nil {
		t.Fatalf("OpenStream %s (%s) failed: %v", label, location, err)
	}
	streamed, readErr := io.ReadAll(stream)
	closeErr := stream.Close()
	if readErr != nil {
		t.Fatalf("ReadAll %s failed: %v", label, readErr)
	}
	if closeErr != nil {
		t.Fatalf("Close %s failed: %v", label, closeErr)
	}
	if string(streamed) != string(want) {
		t.Errorf("OpenStream %s = %q, want %q", label, streamed, want)
	}
}
