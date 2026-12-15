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

package forge

import (
	"testing"
)

func TestRegistry_Routing(t *testing.T) {
	ghForge := NewFakeForge("github.com")
	remoteForge := NewFakeForge("gitremote")

	reg := NewDefaultRegistry(ghForge, remoteForge)

	ghRef := RepoRef{Host: "github.com", Owner: "gke-labs", Name: "eval-runner"}
	if got := reg.ForRepo(ghRef); got != ghForge {
		t.Errorf("ForRepo(github.com) = %v, want %v", got, ghForge)
	}

	glRef := RepoRef{Host: "gitlab.com", Owner: "team", Name: "project"}
	if got := reg.ForRepo(glRef); got != remoteForge {
		t.Errorf("ForRepo(gitlab.com) = %v, want %v", got, remoteForge)
	}

	bareRef := RepoRef{Host: "git-server.local", Owner: "-", Name: "docs-eval"}
	if got := reg.ForRepo(bareRef); got != remoteForge {
		t.Errorf("ForRepo(git-server.local) = %v, want %v", got, remoteForge)
	}

	// Register custom host
	customForge := NewFakeForge("gitlab.com")
	reg.Register("gitlab.com", customForge)
	if got := reg.ForRepo(glRef); got != customForge {
		t.Errorf("ForRepo(gitlab.com after Register) = %v, want %v", got, customForge)
	}
}
