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

package ui

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"

	"github.com/gke-labs/eval-runner/pkg/scoped"
)

func detailJSONLink(repoRef RepoRef, kind, name, linkNamespace, legacyNamespace string) string {
	if name == "" {
		return ""
	}
	if repoRef.Host != "" {
		return repoLink(repoRef, "/"+kind+"/"+name+".json", linkNamespace)
	}
	if namespace := cmp.Or(legacyNamespace, linkNamespace); namespace != "" {
		return fmt.Sprintf("/%s/%s/%s.json", kind, namespace, name)
	}
	return ""
}

func writeDetailJSON(w http.ResponseWriter, r *http.Request, payload any) {
	body, err := json.Marshal(payload)
	if err != nil {
		httpError(w, http.StatusInternalServerError, "failed to marshal json", "marshal detail json failed", err)
		return
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusOK)
	if _, err := w.Write(body); err != nil {
		scoped.Log(r.Context()).Error(err, "failed to write detail json")
	}
}
