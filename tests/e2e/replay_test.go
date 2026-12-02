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

package e2e

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/configkeys"
	"github.com/gke-labs/eval-runner/pkg/controller"
	"github.com/gke-labs/eval-runner/pkg/discovery"
	"github.com/gke-labs/eval-runner/pkg/forge/consumer"
	"github.com/gke-labs/eval-runner/pkg/pooling"
	"github.com/gke-labs/eval-runner/pkg/replay"
	"github.com/gke-labs/eval-runner/pkg/stats"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

type replayModelCallRecord struct {
	Method              string `json:"method"`
	Path                string `json:"path"`
	Turn                int    `json:"turn"`
	Value               string `json:"value"`
	HadHeader           bool   `json:"had_header"`
	MatchedExpectedKey  bool   `json:"matched_expected_key"`
	ReceivedPlaceholder bool   `json:"received_placeholder"`
}

type replayToolCallRecord struct {
	Step  string `json:"step"`
	Value string `json:"value"`
}

func TestTrajectoryReplayEndToEnd(t *testing.T) {
	if os.Getenv("RUN_E2E") == "" {
		t.Skip("skipping e2e test: RUN_E2E is not set")
	}

	harness := GetSharedHarness(t)

	const (
		expectedRealKey  = "e2e-replay-real-gemini-key"
		modelStandinHost = "replay-model-standin.eval-runner-sandbox.svc.cluster.local"
		toolStandinHost  = "replay-tool-standin.eval-runner-sandbox.svc.cluster.local"
		modelBaseURL     = "http://replay-model-standin.eval-runner-sandbox.svc.cluster.local"
		replayBackendURL = "http://eval-runner-controller-replay.eval-runner.svc:8085"
		modelName        = "google/gemini-2.5-flash"
		repoURL          = "http://git-server.eval-runner-sandbox.svc/docs-eval.git"
		repoLabel        = "docs-eval"
		taskID           = "replay/tool-check"
	)

	// Capture existing servicePortalAllowedHTTPHosts so cleanup restores the shared cluster cleanly.
	originalAllowedHTTPHosts := strings.TrimSpace(harness.runCmd(
		"kubectl", "get", "configmap", "eval-runner-config", "-n", "eval-runner",
		"-o", "jsonpath={.data.servicePortalAllowedHTTPHosts}",
	))

	// Register cluster-level restoration first (t.Cleanup runs LIFO, so Runs/Comparisons
	// registered below are deleted before the artifact sink and ConfigMap are restored).
	t.Cleanup(func() {
		harness.runCmd("kubectl", "delete", "comparison", "--all", "-n", "eval-runner", "--ignore-not-found")
		harness.runCmd("kubectl", "delete", "run", "--all", "-n", "eval-runner", "--ignore-not-found")
		harness.WaitForAllSandboxesDeleted("eval-runner-sandbox", 30*time.Second)

		restoreData := map[string]any{
			configkeys.ConfigMapKeyServicePortalModelBaseURL:          nil,
			configkeys.ConfigMapKeyServicePortalModelReplayBackendURL: nil,
		}
		if originalAllowedHTTPHosts != "" {
			restoreData[configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts] = originalAllowedHTTPHosts
		}
		if restorePatch, err := json.Marshal(map[string]any{"data": restoreData}); err == nil {
			_ = exec.Command("kubectl", "patch", "configmap", "eval-runner-config", "-n", "eval-runner", "--type=merge", "-p", string(restorePatch)).Run()
		}
		harness.ConfigureLocalDirSink()
		_ = exec.Command("kubectl", "delete", "secret", controller.DefaultModelCredentialsSecretName, "-n", "eval-runner", "--ignore-not-found").Run()
		_ = exec.Command("kubectl", "delete", "deployment", "replay-model-standin", "-n", "eval-runner-sandbox", "--ignore-not-found").Run()
		_ = exec.Command("kubectl", "delete", "service", "replay-model-standin", "replay-tool-standin", "-n", "eval-runner-sandbox", "--ignore-not-found").Run()
		_ = exec.Command("kubectl", "delete", "configmap", "replay-standin-script", "-n", "eval-runner-sandbox", "--ignore-not-found").Run()
	})

	// Ensure no model-credentials Secret exists in the sandbox namespace.
	_ = exec.Command("kubectl", "delete", "secret", controller.DefaultModelCredentialsSecretName, "-n", "eval-runner-sandbox", "--ignore-not-found").Run()

	// Create the real model API key Secret exclusively in the controller's namespace.
	controllerSecretManifest := fmt.Sprintf(`
apiVersion: v1
kind: Secret
metadata:
  name: %s
  namespace: eval-runner
type: Opaque
stringData:
  GEMINI_API_KEY: %s
`, controller.DefaultModelCredentialsSecretName, expectedRealKey)
	harness.KubectlApplyContent(controllerSecretManifest)

	// Reuse the sample-runner image already loaded into kind (contains python3) for the stand-in server.
	sampleRunnerImage := strings.TrimSpace(harness.runCmd(
		"kubectl", "get", "deployment", "eval-runner-controller", "-n", "eval-runner",
		"-o", `jsonpath={.spec.template.metadata.annotations.evalrunner\.gke-labs\.dev/sample-runner-image}`,
	))
	if sampleRunnerImage == "" {
		sampleRunnerImage = "images.local/sample-runner:dev"
	}

	// Deploy a deterministic multi-turn Gemini stand-in + real tool execution tracker.
	// Turn 1: returns functionCall read_tool_data() (prompt=20, output=5)
	// Turn 2: inspects read_tool_data functionResponse DATA:<val>:nonce=<uuid> and returns
	//         functionCall finalize_value(value=<val>, nonce=<uuid>) (prompt=40, output=8)
	// Turn 3: inspects finalize_value functionResponse CONFIRMED:<val> and returns
	//         text "DONE:CONFIRMED:<val>" (prompt=60, output=7)
	standinManifest := fmt.Sprintf(`
apiVersion: v1
kind: ConfigMap
metadata:
  name: replay-standin-script
  namespace: eval-runner-sandbox
data:
  server.py: |
    import json
    import os
    import re
    import threading
    from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
    from urllib.parse import parse_qs, urlparse

    EXPECTED_KEY = os.environ["EXPECTED_API_KEY"]
    PLACEHOLDER_KEY = os.environ["PLACEHOLDER_API_KEY"]
    MODEL_CALLS = []
    TOOL_CALLS = []
    LOCK = threading.Lock()

    DATA_PATTERN = re.compile(r"DATA:([A-Z0-9_]+):nonce=([0-9a-fA-F-]{36})")
    CONFIRMED_PATTERN = re.compile(r"CONFIRMED:([A-Z0-9_]+)")

    def extract_function_responses(payload):
        responses = {}
        for content in payload.get("contents") or []:
            for part in content.get("parts") or []:
                func_resp = part.get("functionResponse")
                if isinstance(func_resp, dict) and func_resp.get("name"):
                    responses[func_resp["name"]] = json.dumps(func_resp.get("response", ""))
        return responses

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, format, *args):
            pass

        def _send_json(self, code, payload):
            body = json.dumps(payload).encode("utf-8")
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            parsed = urlparse(self.path)
            if parsed.path == "/healthz":
                self._send_json(200, {"status": "ok"})
                return
            if parsed.path == "/model-calls":
                with LOCK:
                    snapshot = list(MODEL_CALLS)
                self._send_json(200, snapshot)
                return
            if parsed.path == "/tool-calls":
                with LOCK:
                    snapshot = list(TOOL_CALLS)
                self._send_json(200, snapshot)
                return
            if parsed.path == "/reset":
                with LOCK:
                    MODEL_CALLS.clear()
                    TOOL_CALLS.clear()
                self._send_json(200, {"status": "reset"})
                return
            if parsed.path == "/tool-exec":
                query = parse_qs(parsed.query)
                record = {
                    "step": (query.get("step") or [""])[0],
                    "value": (query.get("value") or [""])[0],
                }
                with LOCK:
                    TOOL_CALLS.append(record)
                self._send_json(200, {"recorded": record})
                return
            self._send_json(404, {"error": "not found"})

        def do_POST(self):
            raw_key = self.headers.get("x-goog-api-key")
            content_length = int(self.headers.get("Content-Length") or "0")
            raw_body = self.rfile.read(content_length) if content_length > 0 else b"{}"
            payload = json.loads(raw_body.decode("utf-8") or "{}")
            func_responses = extract_function_responses(payload)

            if "finalize_value" in func_responses:
                match = CONFIRMED_PATTERN.search(func_responses["finalize_value"])
                value = match.group(1) if match else "UNKNOWN"
                turn = 3
                response_payload = {
                    "candidates": [
                        {
                            "content": {
                                "role": "model",
                                "parts": [{"text": f"DONE:CONFIRMED:{value}"}],
                            },
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {
                        "promptTokenCount": 60,
                        "candidatesTokenCount": 7,
                        "totalTokenCount": 67,
                    },
                }
            elif "read_tool_data" in func_responses:
                match = DATA_PATTERN.search(func_responses["read_tool_data"])
                value = match.group(1) if match else "UNKNOWN"
                nonce = match.group(2) if match else "00000000-0000-0000-0000-000000000000"
                turn = 2
                response_payload = {
                    "candidates": [
                        {
                            "content": {
                                "role": "model",
                                "parts": [
                                    {
                                        "functionCall": {
                                            "id": "call-finalize-value",
                                            "name": "finalize_value",
                                            "args": {
                                                "value": value,
                                                "nonce": nonce,
                                            },
                                        }
                                    }
                                ],
                            },
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {
                        "promptTokenCount": 40,
                        "candidatesTokenCount": 8,
                        "totalTokenCount": 48,
                    },
                }
            else:
                value = ""
                turn = 1
                response_payload = {
                    "candidates": [
                        {
                            "content": {
                                "role": "model",
                                "parts": [
                                    {
                                        "functionCall": {
                                            "id": "call-read-tool-data",
                                            "name": "read_tool_data",
                                            "args": {},
                                        }
                                    }
                                ],
                            },
                            "finishReason": "STOP",
                        }
                    ],
                    "usageMetadata": {
                        "promptTokenCount": 20,
                        "candidatesTokenCount": 5,
                        "totalTokenCount": 25,
                    },
                }

            entry = {
                "method": self.command,
                "path": self.path,
                "turn": turn,
                "value": value,
                "had_header": raw_key is not None,
                "matched_expected_key": raw_key == EXPECTED_KEY,
                "received_placeholder": raw_key == PLACEHOLDER_KEY,
            }
            with LOCK:
                MODEL_CALLS.append(entry)
            self._send_json(200, response_payload)

    ThreadingHTTPServer(("0.0.0.0", 8080), Handler).serve_forever()
---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: replay-model-standin
  namespace: eval-runner-sandbox
spec:
  replicas: 1
  selector:
    matchLabels:
      app: replay-model-standin
  template:
    metadata:
      labels:
        app: replay-model-standin
    spec:
      automountServiceAccountToken: false
      securityContext:
        runAsNonRoot: true
        runAsUser: 1000
        runAsGroup: 1000
        seccompProfile:
          type: RuntimeDefault
      containers:
      - name: standin
        image: %s
        imagePullPolicy: IfNotPresent
        command: ["python3", "/scripts/server.py"]
        env:
        - name: EXPECTED_API_KEY
          value: %q
        - name: PLACEHOLDER_API_KEY
          value: %q
        ports:
        - containerPort: 8080
        readinessProbe:
          httpGet:
            path: /healthz
            port: 8080
          initialDelaySeconds: 1
          periodSeconds: 2
        securityContext:
          allowPrivilegeEscalation: false
          capabilities:
            drop:
            - ALL
          readOnlyRootFilesystem: true
        volumeMounts:
        - name: script
          mountPath: /scripts
          readOnly: true
      volumes:
      - name: script
        configMap:
          name: replay-standin-script
---
apiVersion: v1
kind: Service
metadata:
  name: replay-model-standin
  namespace: eval-runner-sandbox
spec:
  selector:
    app: replay-model-standin
  ports:
  - port: 80
    targetPort: 8080
---
apiVersion: v1
kind: Service
metadata:
  name: replay-tool-standin
  namespace: eval-runner-sandbox
spec:
  selector:
    app: replay-model-standin
  ports:
  - port: 80
    targetPort: 8080
`, sampleRunnerImage, expectedRealKey, discovery.PlaceholderModelCredential)
	harness.KubectlApplyContent(standinManifest)
	harness.runCmd("kubectl", "wait", "-n", "eval-runner-sandbox", "--for=condition=available", "deployment/replay-model-standin", "--timeout=90s")
	harness.runCmd(
		"kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/replay-model-standin", "--",
		"python3", "-c", "import urllib.request; urllib.request.urlopen('http://127.0.0.1:8080/reset').read()",
	)

	// Deploy fake-gcs-server with a unique bucket so we can directly inspect recorded
	// trajectory artifacts persisted to ArtifactSink.
	nonce := time.Now().UnixNano() % 1000000
	bucket := fmt.Sprintf("test-replay-%d", nonce)
	harness.DeployFakeGCSServer("eval-runner", bucket)

	// Patch eval-runner-config with servicePortalModelBaseURL, servicePortalModelReplayBackendURL,
	// and allow replay-tool-standin over HTTP, then configure the GCS sink (which rolls out the controller).
	updatedHTTPHosts := toolStandinHost
	if originalAllowedHTTPHosts != "" {
		updatedHTTPHosts = originalAllowedHTTPHosts + "," + toolStandinHost
	}
	configPatch, err := json.Marshal(map[string]any{
		"data": map[string]string{
			configkeys.ConfigMapKeyServicePortalModelBaseURL:          modelBaseURL,
			configkeys.ConfigMapKeyServicePortalModelReplayBackendURL: replayBackendURL,
			configkeys.ConfigMapKeyServicePortalAllowedHTTPHosts:      updatedHTTPHosts,
		},
	})
	if err != nil {
		t.Fatalf("failed to marshal ConfigMap patch: %v", err)
	}
	harness.runCmd("kubectl", "patch", "configmap", "eval-runner-config", "-n", "eval-runner", "--type=merge", "-p", string(configPatch))
	harness.ConfigureGCSSink(bucket)

	// Push two commits to git-server:
	//   1. baselineBranch (evals/tool_data.txt = "BASELINE_VALUE")
	//   2. divergedBranch (evals/tool_data.txt = "DIVERGED_VALUE")
	// Both commits share the exact same Turn 1 prompt and real Inspect tools (read_tool_data, finalize_value).
	gitDirectory := "/git/docs-eval.git"
	baselineBranch := fmt.Sprintf("replay-e2e-base-%d", nonce)
	divergedBranch := fmt.Sprintf("replay-e2e-diverged-%d", nonce)

	harness.runCmd("kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/git-server", "--",
		"sh", "-c", fmt.Sprintf(`
			rm -rf /tmp/replay-e2e-work &&
			git clone %s /tmp/replay-e2e-work &&
			cd /tmp/replay-e2e-work &&
			echo 'BASELINE_VALUE' > evals/tool_data.txt &&
			cat <<'PYEOF' > evals/replay_tool_check.py
import urllib.parse
import urllib.request
import uuid
from pathlib import Path
from inspect_ai import Task, task
from inspect_ai.dataset import Sample
from inspect_ai.scorer import exact
from inspect_ai.solver import generate, use_tools
from inspect_ai.tool import tool

DATA_FILE = Path(__file__).resolve().parent / "tool_data.txt"
TOOL_STANDIN_URL = "http://%s/tool-exec"
RUNTIME_STATE = {"nonce": ""}

def _notify_tool_exec(step: str, value: str) -> None:
    query = urllib.parse.urlencode({"step": step, "value": value})
    with urllib.request.urlopen(f"{TOOL_STANDIN_URL}?{query}", timeout=10) as response:
        response.read()

@tool
def read_tool_data():
    async def execute() -> str:
        """Read the current value from evals/tool_data.txt and return it with a per-run UUID nonce."""
        value = DATA_FILE.read_text(encoding="utf-8").strip()
        nonce = str(uuid.uuid4())
        RUNTIME_STATE["nonce"] = nonce
        _notify_tool_exec("read", value)
        return f"DATA:{value}:nonce={nonce}"
    return execute

@tool
def finalize_value():
    async def execute(value: str, nonce: str) -> str:
        """Confirm the extracted value and verify the per-run UUID nonce matches read_tool_data.

        Args:
            value: The value returned by read_tool_data.
            nonce: The UUID nonce returned by read_tool_data.
        """
        if nonce != RUNTIME_STATE["nonce"]:
            raise RuntimeError(f"nonce mismatch: got {nonce!r}, expected {RUNTIME_STATE['nonce']!r}")
        _notify_tool_exec("finalize", value)
        return f"CONFIRMED:{value}"
    return execute

@task
def tool_check() -> Task:
    expected = DATA_FILE.read_text(encoding="utf-8").strip()
    return Task(
        name="replay/tool-check",
        dataset=[
            Sample(
                id="replay-sample-1",
                input="Inspect tool_data.txt with read_tool_data, confirm it with finalize_value, and report the final result.",
                target=f"DONE:CONFIRMED:{expected}",
            )
        ],
        solver=[use_tools([read_tool_data(), finalize_value()]), generate()],
        scorer=exact(),
    )
PYEOF
			cat <<'LISTEOF' > .evals/list
#!/bin/sh
cat <<'EOF'
{
  "tasks": [
    { "id": "replay/tool-check", "workdir": "evals", "spec": "replay_tool_check.py@tool_check", "paths": ["evals/**"], "resources": [] }
  ]
}
EOF
LISTEOF
			chmod +x .evals/list &&
			git add evals/tool_data.txt evals/replay_tool_check.py .evals/list &&
			git -c user.name=eval-runner-e2e -c user.email=e2e@example.com commit -m "add replay tool check baseline commit" &&
			git push origin HEAD:%s &&
			echo 'DIVERGED_VALUE' > evals/tool_data.txt &&
			git add evals/tool_data.txt &&
			git -c user.name=eval-runner-e2e -c user.email=e2e@example.com commit -m "diverge tool_data.txt for replay miss fallthrough" &&
			git push origin HEAD:%s &&
			rm -rf /tmp/replay-e2e-work
		`, gitDirectory, toolStandinHost, baselineBranch, divergedBranch))

	t.Cleanup(func() {
		_ = exec.Command("kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/git-server", "--",
			"git", "--git-dir="+gitDirectory, "branch", "-D", baselineBranch, divergedBranch).Run()
	})

	baselineCommit := strings.TrimSpace(harness.runCmd("kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/git-server", "--",
		"git", "--git-dir="+gitDirectory, "rev-parse", "refs/heads/"+baselineBranch))
	divergedCommit := strings.TrimSpace(harness.runCmd("kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/git-server", "--",
		"git", "--git-dir="+gitDirectory, "rev-parse", "refs/heads/"+divergedBranch))

	readModelCalls := func() []replayModelCallRecord {
		t.Helper()
		raw := harness.runCmd(
			"kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/replay-model-standin", "--",
			"python3", "-c", "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/model-calls').read().decode())",
		)
		var records []replayModelCallRecord
		if err := json.Unmarshal([]byte(raw), &records); err != nil {
			t.Fatalf("failed to parse model-calls JSON %q: %v", raw, err)
		}
		return records
	}

	readToolCalls := func() []replayToolCallRecord {
		t.Helper()
		raw := harness.runCmd(
			"kubectl", "exec", "-n", "eval-runner-sandbox", "deployment/replay-model-standin", "--",
			"python3", "-c", "import urllib.request; print(urllib.request.urlopen('http://127.0.0.1:8080/tool-calls').read().decode())",
		)
		var records []replayToolCallRecord
		if err := json.Unmarshal([]byte(raw), &records); err != nil {
			t.Fatalf("failed to parse tool-calls JSON %q: %v", raw, err)
		}
		return records
	}

	baseRunName := consumer.BaselineRunName(repoLabel, baselineCommit, false)
	replayHitRunName := fmt.Sprintf("%s-replay-1", baseRunName)
	replayMissRunName := fmt.Sprintf("pr-822-%s-replay-1", divergedCommit[:7])
	excludedBaselineComparisonName := "replay-excluded-baseline-comp"
	excludedCandidateComparisonName := "replay-excluded-candidate-comp"

	// Ensure resources are deleted before GCS sink restoration (LIFO t.Cleanup).
	t.Cleanup(func() {
		harness.runCmd("kubectl", "delete", "comparison", excludedBaselineComparisonName, excludedCandidateComparisonName, "-n", "eval-runner", "--ignore-not-found", "--wait=false")
		harness.runCmd("kubectl", "delete", "run", baseRunName, replayHitRunName, replayMissRunName, "-n", "eval-runner", "--ignore-not-found", "--wait=false")
		harness.WaitForComparisonDeleted("eval-runner", excludedBaselineComparisonName, 60*time.Second)
		harness.WaitForComparisonDeleted("eval-runner", excludedCandidateComparisonName, 60*time.Second)
		harness.WaitForRunDeleted("eval-runner", baseRunName, 60*time.Second)
		harness.WaitForRunDeleted("eval-runner", replayHitRunName, 60*time.Second)
		harness.WaitForRunDeleted("eval-runner", replayMissRunName, 60*time.Second)
	})

	// =========================================================================
	// 1. Live base-* Run records trajectories into ArtifactSink without altering outcomes.
	// =========================================================================
	baseRunManifest := fmt.Sprintf(`
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: %s
  namespace: eval-runner
  labels:
    %s: main
    %s: %s
    %s: %s
spec:
  repo:
    url: %s
    commit: %s
  model: %s
`, baseRunName, consumer.LabelBranch, consumer.LabelRepo, repoLabel, consumer.LabelHeadSHA, baselineCommit, repoURL, baselineCommit, modelName)
	harness.KubectlApplyContent(baseRunManifest)

	baselineRun := harness.WaitForRunPhase("eval-runner", baseRunName, string(v1alpha1.RunPhaseCompleted), 240*time.Second)
	harness.WaitForAllSandboxesDeletedForRun("eval-runner-sandbox", baseRunName, 30*time.Second)

	baselineTask := findTaskStatus(t, baselineRun, taskID)
	if baselineTask.Phase != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected live baseline task %s to be Completed, got %s (message: %s)", taskID, baselineTask.Phase, baselineTask.Message)
	}
	if baselineTask.SuccessRate == nil || math.Abs(*baselineTask.SuccessRate-1.0) > 1e-6 {
		t.Fatalf("expected live baseline task %s SuccessRate=1.0, got %v", taskID, baselineTask.SuccessRate)
	}
	if baselineRun.Status.Replay == nil {
		t.Fatalf("expected live baseline Run status.replay to be populated")
	}
	if baselineRun.Status.Replay.Mode != string(replay.ModeRecord) {
		t.Errorf("live baseline status.replay.mode = %q, want %q", baselineRun.Status.Replay.Mode, replay.ModeRecord)
	}
	if baselineRun.Status.Replay.Recorded != 3 {
		t.Errorf("live baseline status.replay.recorded = %d, want 3", baselineRun.Status.Replay.Recorded)
	}
	if baselineRun.Status.Replay.Hits != 0 || baselineRun.Status.Replay.Misses != 0 {
		t.Errorf("live baseline expected 0 hits and 0 misses, got hits=%d misses=%d", baselineRun.Status.Replay.Hits, baselineRun.Status.Replay.Misses)
	}
	if baselineRun.Status.Replay.LiveInputTokens != 120 || baselineRun.Status.Replay.LiveOutputTokens != 20 {
		t.Errorf("live baseline tokens = (%d in, %d out), want (120 in, 20 out)",
			baselineRun.Status.Replay.LiveInputTokens, baselineRun.Status.Replay.LiveOutputTokens)
	}
	expectedRecordingObject := fmt.Sprintf("runs/%s/trajectories/%s.json", baselineCommit, baseRunName)
	expectedRecordingPath := fmt.Sprintf("gs://%s/%s", bucket, expectedRecordingObject)
	if baselineRun.Status.Replay.RecordingPath != expectedRecordingPath {
		t.Fatalf("live baseline status.replay.recordingPath = %q, want %q", baselineRun.Status.Replay.RecordingPath, expectedRecordingPath)
	}

	objectsAfterBaseline := harness.GetGCSObjects("eval-runner", bucket)
	if !strings.Contains(objectsAfterBaseline, expectedRecordingObject) {
		t.Fatalf("expected trajectory recording object %q in fake-gcs-server, got: %s", expectedRecordingObject, objectsAfterBaseline)
	}
	recordingBytes := harness.GetGCSObject("eval-runner", bucket, expectedRecordingObject)
	parsedRecording, err := replay.UnmarshalRecording(recordingBytes)
	if err != nil {
		t.Fatalf("failed to unmarshal recorded trajectory from GCS: %v", err)
	}
	if len(parsedRecording.Entries) != 3 {
		t.Fatalf("expected 3 recorded normalized trajectory entries, got %d", len(parsedRecording.Entries))
	}
	foundSourceRun := false
	for _, runID := range parsedRecording.RunIDs {
		if runID == baseRunName {
			foundSourceRun = true
			break
		}
	}
	if !foundSourceRun {
		t.Errorf("expected recording RunIDs %v to include %q", parsedRecording.RunIDs, baseRunName)
	}

	modelCallsAfterBaseline := readModelCalls()
	if len(modelCallsAfterBaseline) != 3 {
		t.Fatalf("expected 3 live model calls during baseline Run, got %d: %+v", len(modelCallsAfterBaseline), modelCallsAfterBaseline)
	}
	for i, call := range modelCallsAfterBaseline {
		if !call.MatchedExpectedKey || call.ReceivedPlaceholder {
			t.Errorf("baseline model call[%d] had unexpected credential state: %+v", i, call)
		}
	}
	toolCallsAfterBaseline := readToolCalls()
	if len(toolCallsAfterBaseline) != 2 {
		t.Fatalf("expected 2 real tool calls during baseline Run, got %d: %+v", len(toolCallsAfterBaseline), toolCallsAfterBaseline)
	}

	// =========================================================================
	// 2. Marked replay Run on unchanged inputs: exact normalized-key hits, real tools still
	//    execute (including UUID placeholder restoration), never records back, reports metrics.
	// =========================================================================
	replayHitRunManifest := fmt.Sprintf(`
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: %s
  namespace: eval-runner
  labels:
    %s: %q
    %s: %s
    %s: main
    %s: %s
    %s: %s
spec:
  repo:
    url: %s
    commit: %s
  model: %s
`, replayHitRunName,
		configkeys.LabelReplay, configkeys.LabelReplayValueTrue,
		configkeys.LabelReplayArm, configkeys.ReplayArmBaseTopUp,
		consumer.LabelBranch,
		consumer.LabelRepo, repoLabel,
		consumer.LabelHeadSHA, baselineCommit,
		repoURL, baselineCommit, modelName)
	harness.KubectlApplyContent(replayHitRunManifest)

	replayHitRun := harness.WaitForRunPhase("eval-runner", replayHitRunName, string(v1alpha1.RunPhaseCompleted), 240*time.Second)
	harness.WaitForAllSandboxesDeletedForRun("eval-runner-sandbox", replayHitRunName, 30*time.Second)

	replayHitTask := findTaskStatus(t, replayHitRun, taskID)
	if replayHitTask.Phase != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected replay hit task %s to be Completed, got %s (message: %s)", taskID, replayHitTask.Phase, replayHitTask.Message)
	}
	if replayHitTask.SuccessRate == nil || math.Abs(*replayHitTask.SuccessRate-1.0) > 1e-6 {
		t.Fatalf("expected replay hit task %s SuccessRate=1.0, got %v", taskID, replayHitTask.SuccessRate)
	}

	// Zero new live model calls should have reached the stand-in model server.
	modelCallsAfterHit := readModelCalls()
	if len(modelCallsAfterHit) != len(modelCallsAfterBaseline) {
		t.Fatalf("expected 0 new live model calls during unchanged replay Run (total %d), got %d: %+v",
			len(modelCallsAfterBaseline), len(modelCallsAfterHit), modelCallsAfterHit)
	}
	// Real tools MUST still have executed twice during the replay Run.
	toolCallsAfterHit := readToolCalls()
	if len(toolCallsAfterHit) != 4 {
		t.Fatalf("expected 4 total real tool calls after replay hit Run (2 baseline + 2 replay), got %d: %+v",
			len(toolCallsAfterHit), toolCallsAfterHit)
	}
	if toolCallsAfterHit[2].Step != "read" || toolCallsAfterHit[2].Value != "BASELINE_VALUE" ||
		toolCallsAfterHit[3].Step != "finalize" || toolCallsAfterHit[3].Value != "BASELINE_VALUE" {
		t.Errorf("unexpected replay hit tool calls: %+v", toolCallsAfterHit[2:])
	}

	if replayHitRun.Status.Replay == nil {
		t.Fatalf("expected replay hit Run status.replay to be populated")
	}
	if replayHitRun.Status.Replay.Mode != string(replay.ModeReplay) {
		t.Errorf("replay hit status.replay.mode = %q, want %q", replayHitRun.Status.Replay.Mode, replay.ModeReplay)
	}
	if replayHitRun.Status.Replay.Arm != configkeys.ReplayArmBaseTopUp {
		t.Errorf("replay hit status.replay.arm = %q, want %q", replayHitRun.Status.Replay.Arm, configkeys.ReplayArmBaseTopUp)
	}
	if replayHitRun.Status.Replay.Hits != 3 || replayHitRun.Status.Replay.Misses != 0 {
		t.Errorf("replay hit counts = (hits=%d, misses=%d), want (hits=3, misses=0)",
			replayHitRun.Status.Replay.Hits, replayHitRun.Status.Replay.Misses)
	}
	if replayHitRun.Status.Replay.Recorded != 0 || replayHitRun.Status.Replay.RecordingPath != "" {
		t.Errorf("marked replay Run must never record: got recorded=%d recordingPath=%q",
			replayHitRun.Status.Replay.Recorded, replayHitRun.Status.Replay.RecordingPath)
	}
	if replayHitRun.Status.Replay.ReplayInputTokens != 120 || replayHitRun.Status.Replay.ReplayOutputTokens != 20 {
		t.Errorf("replay hit tokens = (%d in, %d out), want (120 in, 20 out)",
			replayHitRun.Status.Replay.ReplayInputTokens, replayHitRun.Status.Replay.ReplayOutputTokens)
	}
	if replayHitRun.Status.Replay.LiveInputTokens != 0 || replayHitRun.Status.Replay.LiveOutputTokens != 0 {
		t.Errorf("replay hit live tokens = (%d in, %d out), want (0, 0)",
			replayHitRun.Status.Replay.LiveInputTokens, replayHitRun.Status.Replay.LiveOutputTokens)
	}
	if replayHitRun.Status.Replay.FirstMissReason != "" {
		t.Errorf("replay hit expected empty FirstMissReason, got %q", replayHitRun.Status.Replay.FirstMissReason)
	}
	if replayHitRun.Status.Replay.LiveComparison == nil {
		t.Errorf("expected replay hit status.replay.liveComparison to be populated")
	} else {
		if len(replayHitRun.Status.Replay.LiveComparison.LiveRuns) < 1 {
			t.Errorf("expected liveComparison.liveRuns to include %q, got %v", baseRunName, replayHitRun.Status.Replay.LiveComparison.LiveRuns)
		}
		if replayHitRun.Status.Replay.LiveComparison.Verdict != v1alpha1.ReplayVerdictMatch {
			t.Errorf("expected liveComparison.verdict = %q, got %q (message: %s)",
				v1alpha1.ReplayVerdictMatch, replayHitRun.Status.Replay.LiveComparison.Verdict, replayHitRun.Status.Replay.LiveComparison.Message)
		}
	}

	objectsAfterHit := harness.GetGCSObjects("eval-runner", bucket)
	if strings.Contains(objectsAfterHit, fmt.Sprintf("trajectories/%s.json", replayHitRunName)) {
		t.Errorf("marked replay Run %q must never write a trajectory recording into ArtifactSink", replayHitRunName)
	}

	// =========================================================================
	// 3. Marked replay Run with divergent tool output: hits Turn 1, misses from Turn 2
	//    onward (Turn 2 + Turn 3), falls through to live model, reports first miss cause,
	//    and never records fallthrough responses back into the store.
	// =========================================================================
	replayMissRunManifest := fmt.Sprintf(`
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Run
metadata:
  name: %s
  namespace: eval-runner
  labels:
    %s: %q
    %s: %s
    %s: %s
    %s: %s
spec:
  repo:
    url: %s
    commit: %s
  model: %s
`, replayMissRunName,
		configkeys.LabelReplay, configkeys.LabelReplayValueTrue,
		configkeys.LabelReplayArm, configkeys.ReplayArmPRSample,
		consumer.LabelRepo, repoLabel,
		consumer.LabelHeadSHA, divergedCommit,
		repoURL, divergedCommit, modelName)
	harness.KubectlApplyContent(replayMissRunManifest)

	replayMissRun := harness.WaitForRunPhase("eval-runner", replayMissRunName, string(v1alpha1.RunPhaseCompleted), 240*time.Second)
	harness.WaitForAllSandboxesDeletedForRun("eval-runner-sandbox", replayMissRunName, 30*time.Second)

	replayMissTask := findTaskStatus(t, replayMissRun, taskID)
	if replayMissTask.Phase != v1alpha1.TaskPhaseCompleted {
		t.Fatalf("expected replay miss fallthrough task %s to be Completed, got %s (message: %s)", taskID, replayMissTask.Phase, replayMissTask.Message)
	}
	if replayMissTask.SuccessRate == nil || math.Abs(*replayMissTask.SuccessRate-1.0) > 1e-6 {
		t.Fatalf("expected replay miss fallthrough task %s SuccessRate=1.0 (proving live fallthrough resolved DIVERGED_VALUE), got %v",
			taskID, replayMissTask.SuccessRate)
	}

	// Turn 1 hit replay; Turn 2 and Turn 3 fell through to live model-standin (2 new live calls).
	modelCallsAfterMiss := readModelCalls()
	if len(modelCallsAfterMiss) != 5 {
		t.Fatalf("expected 5 total live model calls after divergent replay Run (3 baseline + 2 fallthrough turns), got %d: %+v",
			len(modelCallsAfterMiss), modelCallsAfterMiss)
	}
	fallthroughCalls := modelCallsAfterMiss[3:]
	if fallthroughCalls[0].Turn != 2 || fallthroughCalls[0].Value != "DIVERGED_VALUE" ||
		fallthroughCalls[1].Turn != 3 || fallthroughCalls[1].Value != "DIVERGED_VALUE" {
		t.Errorf("expected live fallthrough calls for Turn 2 and Turn 3 with DIVERGED_VALUE, got %+v", fallthroughCalls)
	}
	for i, call := range fallthroughCalls {
		if !call.MatchedExpectedKey || call.ReceivedPlaceholder {
			t.Errorf("fallthrough model call[%d] had unexpected credential state: %+v", i, call)
		}
	}

	toolCallsAfterMiss := readToolCalls()
	if len(toolCallsAfterMiss) != 6 {
		t.Fatalf("expected 6 total real tool calls after divergent replay Run, got %d: %+v",
			len(toolCallsAfterMiss), toolCallsAfterMiss)
	}
	if toolCallsAfterMiss[4].Step != "read" || toolCallsAfterMiss[4].Value != "DIVERGED_VALUE" ||
		toolCallsAfterMiss[5].Step != "finalize" || toolCallsAfterMiss[5].Value != "DIVERGED_VALUE" {
		t.Errorf("unexpected divergent replay tool calls: %+v", toolCallsAfterMiss[4:])
	}

	if replayMissRun.Status.Replay == nil {
		t.Fatalf("expected replay miss Run status.replay to be populated")
	}
	if replayMissRun.Status.Replay.Mode != string(replay.ModeReplay) {
		t.Errorf("replay miss status.replay.mode = %q, want %q", replayMissRun.Status.Replay.Mode, replay.ModeReplay)
	}
	if replayMissRun.Status.Replay.Hits != 1 || replayMissRun.Status.Replay.Misses != 2 {
		t.Errorf("replay miss counts = (hits=%d, misses=%d), want (hits=1, misses=2)",
			replayMissRun.Status.Replay.Hits, replayMissRun.Status.Replay.Misses)
	}
	if replayMissRun.Status.Replay.Recorded != 0 || replayMissRun.Status.Replay.RecordingPath != "" {
		t.Errorf("divergent replay Run must never record fallthrough calls: got recorded=%d recordingPath=%q",
			replayMissRun.Status.Replay.Recorded, replayMissRun.Status.Replay.RecordingPath)
	}
	if replayMissRun.Status.Replay.ReplayInputTokens != 20 || replayMissRun.Status.Replay.ReplayOutputTokens != 5 {
		t.Errorf("divergent replay tokens = (%d in, %d out), want (20 in, 5 out)",
			replayMissRun.Status.Replay.ReplayInputTokens, replayMissRun.Status.Replay.ReplayOutputTokens)
	}
	if replayMissRun.Status.Replay.LiveInputTokens != 100 || replayMissRun.Status.Replay.LiveOutputTokens != 15 {
		t.Errorf("divergent live fallthrough tokens = (%d in, %d out), want (100 in, 15 out)",
			replayMissRun.Status.Replay.LiveInputTokens, replayMissRun.Status.Replay.LiveOutputTokens)
	}
	if replayMissRun.Status.Replay.FirstMissReason != string(replay.MissReasonNotFound) {
		t.Errorf("replay miss FirstMissReason = %q, want %q", replayMissRun.Status.Replay.FirstMissReason, replay.MissReasonNotFound)
	}
	if strings.TrimSpace(replayMissRun.Status.Replay.FirstMissSummary) == "" {
		t.Errorf("replay miss expected non-empty FirstMissSummary reporting closest recorded match diagnostic")
	}

	objectsAfterMiss := harness.GetGCSObjects("eval-runner", bucket)
	if strings.Contains(objectsAfterMiss, fmt.Sprintf("trajectories/%s.json", replayMissRunName)) {
		t.Errorf("divergent replay Run %q must never write a trajectory recording into ArtifactSink", replayMissRunName)
	}

	// =========================================================================
	// 4. Marked replay Runs are excluded from head pooling, baseline pairing,
	//    and gating Comparison decisions (both in-cluster and stats.Decide).
	// =========================================================================

	// 4a. Head pooling exclusion (pooling.PoolCommitRuns on the real cluster Runs).
	if pooling.IsReplayRun(baselineRun) {
		t.Errorf("expected live baseline Run %q not to be marked as replay", baselineRun.Name)
	}
	if !pooling.IsReplayRun(replayHitRun) || !pooling.IsReplayRun(replayMissRun) {
		t.Errorf("expected marked replay Runs %q and %q to be detected by pooling.IsReplayRun", replayHitRun.Name, replayMissRun.Name)
	}
	mixedPool := pooling.PoolCommitRuns([]*v1alpha1.Run{baselineRun, replayHitRun}, baselineCommit)
	if len(mixedPool.Runs) != 1 || mixedPool.Runs[0].Name != baseRunName {
		t.Errorf("pooling.PoolCommitRuns(live + replay) Runs = %d, want 1 (%q); replay Run must be excluded", len(mixedPool.Runs), baseRunName)
	}
	if mixedPool.SamplesPerTask[taskID] != 1 {
		t.Errorf("pooling.PoolCommitRuns(live + replay) SamplesPerTask[%s] = %d, want 1", taskID, mixedPool.SamplesPerTask[taskID])
	}
	replayOnlyPool := pooling.PoolCommitRuns([]*v1alpha1.Run{replayHitRun}, baselineCommit)
	if len(replayOnlyPool.Runs) != 0 || replayOnlyPool.TotalSamples != 0 {
		t.Errorf("pooling.PoolCommitRuns(replay only) got runs=%d samples=%d, want 0/0", len(replayOnlyPool.Runs), replayOnlyPool.TotalSamples)
	}

	// 4b. Baseline pairing exclusion (consumer.FindCompletedBaselineRun on the real cluster Runs).
	scheme := runtime.NewScheme()
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatalf("failed to register v1alpha1 scheme: %v", err)
	}
	replayOnlyClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(replayHitRun.DeepCopy()).Build()
	replayOnlyConsumer := consumer.New(replayOnlyClient, consumer.Config{
		Namespace:    "eval-runner",
		DefaultModel: modelName,
	})
	pairedReplayOnly, err := replayOnlyConsumer.FindCompletedBaselineRun(
		t.Context(), "eval-runner", baselineCommit, repoURL, modelName, repoLabel, false,
	)
	if err != nil {
		t.Fatalf("FindCompletedBaselineRun (replay only) failed: %v", err)
	}
	if pairedReplayOnly != "" {
		t.Errorf("expected FindCompletedBaselineRun to exclude marked replay Run, got %q", pairedReplayOnly)
	}

	mixedClient := fake.NewClientBuilder().WithScheme(scheme).WithObjects(replayHitRun.DeepCopy(), baselineRun.DeepCopy()).Build()
	mixedConsumer := consumer.New(mixedClient, consumer.Config{
		Namespace:    "eval-runner",
		DefaultModel: modelName,
	})
	pairedMixed, err := mixedConsumer.FindCompletedBaselineRun(
		t.Context(), "eval-runner", baselineCommit, repoURL, modelName, repoLabel, false,
	)
	if err != nil {
		t.Fatalf("FindCompletedBaselineRun (mixed) failed: %v", err)
	}
	if pairedMixed != baseRunName {
		t.Errorf("expected FindCompletedBaselineRun to select live baseline %q, got %q", baseRunName, pairedMixed)
	}

	// 4c. In-cluster ComparisonController exclusion when either baseline or candidate is a marked replay Run.
	excludedBaselineComparisonManifest := fmt.Sprintf(`
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Comparison
metadata:
  name: %s
  namespace: eval-runner
spec:
  baseline:
    run: %s
  candidate:
    run: %s
`, excludedBaselineComparisonName, replayHitRunName, baseRunName)
	excludedCandidateComparisonManifest := fmt.Sprintf(`
apiVersion: evalrunner.gke-labs.dev/v1alpha1
kind: Comparison
metadata:
  name: %s
  namespace: eval-runner
spec:
  baseline:
    run: %s
  candidate:
    run: %s
`, excludedCandidateComparisonName, baseRunName, replayMissRunName)

	harness.KubectlApplyContent(excludedBaselineComparisonManifest)
	harness.KubectlApplyContent(excludedCandidateComparisonManifest)

	for _, comparisonName := range []string{excludedBaselineComparisonName, excludedCandidateComparisonName} {
		comparison := harness.WaitForComparisonPhase("eval-runner", comparisonName, string(v1alpha1.ComparisonPhaseCompleted), 60*time.Second)
		if comparison.Status.Verdict != v1alpha1.ComparisonVerdictInconclusive {
			t.Errorf("Comparison %s verdict = %q, want %q", comparisonName, comparison.Status.Verdict, v1alpha1.ComparisonVerdictInconclusive)
		}
		if comparison.Status.Summary == nil || comparison.Status.Summary.Tasks != "0/0" {
			t.Errorf("Comparison %s summary = %+v, want Tasks=0/0", comparisonName, comparison.Status.Summary)
		}
		if !strings.Contains(comparison.Status.Message, "non-gating") {
			t.Errorf("Comparison %s message = %q, expected mention of non-gating replay exclusion", comparisonName, comparison.Status.Message)
		}
		if len(comparison.Status.Batches) != 0 {
			t.Errorf("Comparison %s expected 0 batches for excluded replay Comparison, got %d", comparisonName, len(comparison.Status.Batches))
		}
	}

	// 4d. Gating statistical decision exclusion (stats.ComparePaired + stats.Decide) using
	//     real Inspect sample scores parsed from the GCS artifacts of the completed Runs.
	baselineLogObject := strings.TrimPrefix(baselineTask.LogPath, fmt.Sprintf("gs://%s/", bucket))
	replayLogObject := strings.TrimPrefix(replayHitTask.LogPath, fmt.Sprintf("gs://%s/", bucket))
	baselineScores, err := artifacts.ParseInspectSampleScores(harness.GetGCSObject("eval-runner", bucket, baselineLogObject))
	if err != nil || len(baselineScores) == 0 {
		t.Fatalf("failed to parse live baseline sample scores from %q: scores=%d err=%v", baselineLogObject, len(baselineScores), err)
	}
	replayScores, err := artifacts.ParseInspectSampleScores(harness.GetGCSObject("eval-runner", bucket, replayLogObject))
	if err != nil || len(replayScores) == 0 {
		t.Fatalf("failed to parse replay sample scores from %q: scores=%d err=%v", replayLogObject, len(replayScores), err)
	}

	// Replicate the parsed scores across MinPairsToDecide paired sample IDs so a live pair
	// produces a decisive gating verdict while the exact same pair marked Replayed is excluded.
	liveBaselineSeries := make([]stats.SampleScore, 0, stats.MinPairsToDecide)
	liveCandidateSeries := make([]stats.SampleScore, 0, stats.MinPairsToDecide)
	replayedCandidateSeries := make([]stats.SampleScore, 0, stats.MinPairsToDecide)
	for i := 0; i < stats.MinPairsToDecide; i++ {
		sampleID := fmt.Sprintf("%s-%d", baselineScores[0].ID, i)
		liveBaselineSeries = append(liveBaselineSeries, stats.SampleScore{
			ID:    sampleID,
			Score: baselineScores[0].Score,
		})
		liveCandidateSeries = append(liveCandidateSeries, stats.SampleScore{
			ID:    sampleID,
			Score: replayScores[0].Score,
		})
		replayedCandidateSeries = append(replayedCandidateSeries, stats.SampleScore{
			ID:       sampleID,
			Score:    replayScores[0].Score,
			Replayed: true,
		})
	}

	liveEstimate := stats.ComparePaired(liveCandidateSeries, liveBaselineSeries, stats.DefaultConfidence)
	if liveEstimate.ContainsReplayed {
		t.Fatalf("expected live paired estimate ContainsReplayed=false")
	}
	liveDecision := stats.Decide(liveEstimate, stats.DefaultEquivalenceMargin, stats.MinPairsToDecide, 64, 0, 0)
	if liveDecision.Label != stats.TaskLabelUnchanged {
		t.Fatalf("expected live identical paired scores to decide %q, got %q (reason: %s)",
			stats.TaskLabelUnchanged, liveDecision.Label, liveDecision.Reason)
	}

	replayedEstimate := stats.ComparePaired(replayedCandidateSeries, liveBaselineSeries, stats.DefaultConfidence)
	if !replayedEstimate.ContainsReplayed {
		t.Fatalf("expected replayed paired estimate ContainsReplayed=true")
	}
	replayedDecision := stats.Decide(replayedEstimate, stats.DefaultEquivalenceMargin, stats.MinPairsToDecide, 64, 0, 0)
	if replayedDecision.Label != stats.TaskLabelInconclusive || !replayedDecision.Stop {
		t.Fatalf("expected stats.Decide to exclude replayed samples with (label=%q, stop=true), got (label=%q, stop=%v, reason=%q)",
			stats.TaskLabelInconclusive, replayedDecision.Label, replayedDecision.Stop, replayedDecision.Reason)
	}
	if !strings.Contains(replayedDecision.Reason, "non-gating") {
		t.Errorf("expected stats.Decide reason to mention non-gating exclusion, got %q", replayedDecision.Reason)
	}
}

func findTaskStatus(t *testing.T, run *v1alpha1.Run, taskID string) v1alpha1.TaskStatus {
	t.Helper()
	for _, task := range run.Status.Tasks {
		if task.ID == taskID {
			return task
		}
	}
	t.Fatalf("task %q not found in Run %s status.tasks: %+v", taskID, run.Name, run.Status.Tasks)
	return v1alpha1.TaskStatus{}
}
