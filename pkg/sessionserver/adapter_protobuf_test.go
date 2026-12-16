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

package sessionserver

import (
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

func TestRunAdapterUnmarshalFormats(t *testing.T) {
	// Construct a Run whose serialized protobuf Metadata has length 123 (0x7b == '{'),
	// so the protobuf payload begins with bytes 0x0a 0x7b (newline followed by '{').
	// TrimSpace must not misclassify this protobuf payload as JSON.
	run := &protov1alpha1.Run{
		Metadata: &protov1alpha1.ObjectMeta{
			Name:        "run-wire-edge",
			Namespace:   "eval-runner",
			Annotations: map[string]string{},
		},
		Spec: &protov1alpha1.RunSpec{
			Repo:  &protov1alpha1.RepoSpec{Url: "https://example.com/repo.git", Commit: "abc123"},
			Model: "gemini-2.5-pro",
		},
	}
	var wireBytes []byte
	for paddingLength := 64; paddingLength <= 104; paddingLength++ {
		run.Metadata.Annotations["pad"] = strings.Repeat("a", paddingLength)
		marshaled, err := runAdapter.Marshal(run)
		if err != nil {
			t.Fatalf("runAdapter.Marshal failed: %v", err)
		}
		if len(marshaled) >= 2 && marshaled[0] == 0x0a && marshaled[1] == '{' {
			wireBytes = marshaled
			break
		}
	}
	if len(wireBytes) == 0 {
		t.Fatalf("failed to construct 0x0a 0x7b prefix protobuf payload")
	}

	decoded, err := runAdapter.Unmarshal(wireBytes)
	if err != nil {
		t.Fatalf("runAdapter.Unmarshal(0x0a 0x7b protobuf) failed: %v", err)
	}
	decodedRun, ok := decoded.(*protov1alpha1.Run)
	if !ok || !proto.Equal(run, decodedRun) {
		t.Fatalf("decoded 0x0a 0x7b protobuf Run mismatch: got %v, want %v", decoded, run)
	}

	// Whitespace-prefixed legacy JSON still falls back cleanly.
	prettyJSON := []byte(`
  {"apiVersion":"evalrunner.gke-labs.dev/v1alpha1","kind":"Run","metadata":{"name":"legacy-pretty","namespace":"eval-runner","generateName":"legacy-"},"spec":{"repo":{"url":"https://example.com/r.git","commit":"def456"},"model":"gemini-2.5-flash"}}
`)
	decodedPretty, err := runAdapter.Unmarshal(prettyJSON)
	if err != nil {
		t.Fatalf("runAdapter.Unmarshal(pretty JSON) failed: %v", err)
	}
	prettyRun := decodedPretty.(*protov1alpha1.Run)
	if prettyRun.GetMetadata().GetName() != "legacy-pretty" || prettyRun.GetMetadata().GetGenerateName() != "legacy-" || prettyRun.GetSpec().GetModel() != "gemini-2.5-flash" {
		t.Fatalf("unexpected decoded pretty JSON Run: %+v", prettyRun)
	}

	// Corrupted JSON and corrupted protobuf both return errors.
	if _, err := runAdapter.Unmarshal([]byte(`{"metadata":`)); err == nil {
		t.Fatalf("expected error for truncated JSON")
	}
	if _, err := runAdapter.Unmarshal([]byte{0xff, 0xff, 0xff}); err == nil {
		t.Fatalf("expected error for invalid protobuf bytes")
	}
}
