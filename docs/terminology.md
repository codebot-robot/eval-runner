<!--
Copyright 2026 Google LLC

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
-->

# Terminology

This glossary defines the canonical domain nouns used across `eval-runner` in code, Kubernetes APIs, UI copy, documentation, and error messages. Use these terms consistently rather than introducing synonyms.

For implementation details, see [docs/architecture.md](architecture.md), [docs/api.md](api.md), and [docs/statistics.md](statistics.md).

---

## Core Execution

### Manifest
The JSON document printed to stdout by a repository's executable `.evals/list` entrypoint during discovery (`api/v1alpha1.Manifest`). A manifest declares the repository's `tasks`, optional `taskSets`, optional `prebuilds`, and container `images`.

### Run
An immutable Kubernetes custom resource (`Run` in `evalrunner.gke-labs.dev/v1alpha1`) representing one evaluation execution for a specific repository commit, model, optional task allow-list, and optional sample window (`spec.sampleRange` or `spec.limit`). A `Run` executes discovery, runs any required `Prebuild`s, executes eligible `Task`s in isolated `Sandbox`es, and records per-task status, scores, confidence intervals, resource usage, and artifact paths in `status`.

### Task
A single repeatable evaluation unit declared in a `Manifest` (`ManifestTask`) and identified by a stable `id` (such as `docs/readme_comprehension` or `triage/runbook_lookup`). A `Task` specifies its framework reference (`spec`), working directory, optional container image and command, optional declarative `resources` (`sandbox`, `kind-cluster`, `gcp-project`), optional `paths` for PR affinity, optional `cohort`, and optional `prebuild` or `taskSet` membership. Each executed task reports its phase (`Pending`, `Running`, `Completed`, `Failed`, `Skipped`), score, and confidence interval in `Run.status.tasks[]`.

Use `Task` rather than "job" or an ambiguous "eval" when referring to an individual manifest entry or execution status. ("Eval" is acceptable as the general discipline or suite umbrella, such as "CI for evals".)

### TaskSet
A named group of `Task`s declared under `Manifest.taskSets` (`ManifestTaskSet`) that share default settings (image, workdir, resources, paths, cohort, prebuild) and an optional one-time `setupCommand` and per-task `resetCommand`. The controller executes `TaskSet` tasks on a pool of reusable **warm sandboxes** tracked in `Run.status.taskSetPools[]`, amortizing expensive environment setup across tasks and running `resetCommand` between tasks to restore clean state.

### Prebuild
An optional named build or preparation step declared under `Manifest.prebuilds` (`ManifestPrebuild`) that runs in its own sandbox before dependent `Task`s or `TaskSet`s start. A `Prebuild` executes once per cache key (a content hash of the normalized repository URL, files matching `prebuild.paths`, and the normalized prebuild definition, or the commit SHA when `paths` is empty), exposes that key via `EVAL_PREBUILD_KEY`, and writes a cache marker to the `ArtifactSink` so subsequent `Run`s with the same cache key can skip re-running it and unblock dependent tasks immediately.

### Sample
One execution of one dataset input item within a `Task`, producing a score (binary `0`/`1` or continuous in `[0, 1]`) and a `Trajectory`. A `Run` can bound which samples are evaluated via `spec.limit` or a 1-based inclusive `spec.sampleRange`.

### Trajectory
The complete execution record of a `Sample` — prompts, model responses, tool calls and outputs, errors, token counts, latency, and scores — persisted in the `ArtifactSink` (preferably in Inspect AI JSON `version: 2` format for both Inspect and sandbox tasks, with `schemaVersion: 1` `/out/results.json` retained as a minimal fallback and agent-enriched format) and displayed in the web UI.

Use `Trajectory` rather than "playbook", "trace", or an informal "session" when referring to a persisted sample execution record. ("Transcript" may refer specifically to the rendered turn-by-turn message list inside a trajectory, whereas `Session` refers specifically to the Kubernetes custom resource for a controller-hosted agent loop.)

### Session
A Kubernetes custom resource (`Session` in `evalrunner.gke-labs.dev/v1alpha1`) representing a single controller-hosted agent loop executing against a target `Sandbox`. For manifest `Task`s declaring an `agent` configuration, `RunReconciler` creates an owned `Session` (referenced by `Run.status.tasks[].sessionName`), `SessionReconciler` drives the `Session` state machine by creating ordered `SessionMessage` resources and tracking lifecycle phase, terminal outcome, turn count, token usage, and latency in `Session.status`, and `SessionMessageReconciler` executes individual model and tool messages.

### SessionMessage
An immutable Kubernetes custom resource (`SessionMessage` in `evalrunner.gke-labs.dev/v1alpha1`) owned by a `Session` that records one ordered conversation entry (`user` prompt, `assistant` model response and tool calls, or `tool` command outputs) together with its sequence index, turn number, processing status, latency, and token counts.

---

## Infrastructure and Isolation

### Sandbox
An isolated Kubernetes pod managed through the `Sandbox` custom resource (`agents.x-k8s.io/v1beta1`, from `kubernetes-sigs/agent-sandbox`) in the `eval-runner-sandbox` namespace. Discovery (`.evals/list`), `Prebuild`s, standalone `Task`s, and warm `TaskSet` pools all run inside sandboxes controlled over mTLS via `sandboxd`.

### Service Portal
The egress mediation and policy enforcement layer (`gke-labs/service-portals`, configured in `pkg/controller/service_portal.go`) bound per sandbox pod UID. A `Service Portal` enforces allowed HTTP and HTTPS destination hostnames, injects model API keys and project-scoped GCP access tokens on egress via `ReplaceHeaders` so secrets never enter the sandbox, and optionally routes package and image traffic through built-in caching service portals (`goproxy-service-portal`, `registry-service-portal`, `httpcache-service-portal`, `ocicache-service-portal`).

Use `Service Portal` rather than "proxy", "egress proxy", or "gateway".

### Artifact Sink
The controller-owned storage backend (`pkg/artifacts.ArtifactSink` — GCS, local directory, or in-memory) where discovered manifests, `Trajectory` logs, captured task artifacts (`/workspace/out/logs/`), `Prebuild` cache markers, `Comparison` summaries, and recorded replay trajectories are stored. Sandboxes never receive credentials for the `ArtifactSink`.

---

## Statistical Comparison

### Baseline
The reference `Run` (typically on the merge target branch, such as `main`, named `base-<sha7>`) that a `Candidate` is measured against. Completed baseline `Run`s matching `(repo, commit, model, tasks, sampleRange)` are reused across comparisons, and periodic **head top-ups** (`pkg/controller/head_topup.go`) schedule additional baseline `Run`s on tracked branch heads whose results are pooled (`pkg/pooling`) to narrow confidence intervals.

### Candidate
The `Run` under evaluation — typically a pull request head commit (`pr-<number>-...`) or a proposed prompt, skill, tool, or model change — measured against a `Baseline`.

### Comparison
A Kubernetes custom resource (`Comparison` in `evalrunner.gke-labs.dev/v1alpha1`) that pairs a `Baseline` `Run` and a `Candidate` `Run` on identical sample IDs per `Task`, computes paired deltas, confidence intervals, and P(improvement), and optionally schedules adaptive paired **batches** (`status.batches[]`) until statistical stopping rules (`pkg/stats`) decide each task or sample/budget caps are reached. A `Comparison` produces an aggregate **Verdict** (`IMPROVED`, `REGRESSED`, `UNCHANGED`, `INCONCLUSIVE`, or transient `RUNNING`) and reports it to pull request comments and check runs.

### Cohort
An optional named grouping of `Task`s (`ManifestTask.cohort`, defaulting to `"default"`) tracked together as a series over commits in the UI.

---

## Trajectory Replay

### Replay
Reusing recorded model answers from live `Baseline` `Run`s when a later `Run` sends an identical normalized model request (keyed by the system prompt, tools, model settings, normalizer version, and full message and tool-result history so far), while still executing every tool call for real. Pluggable normalization maps run-specific identifiers (such as UUIDs and timestamps) to placeholders and restores the current run's values on a hit; any unbound placeholder or divergent tool result misses and falls through to the live model. Multiple valid recorded answers per key are retained and selected via a seeded weighted draw to preserve live-like variance.

Use `Replay` rather than "LLM cache" or "shadow mode" (shadow mode matches without serving, whereas replay serves recorded answers on exact normalized-key hits while running real tools).

### Replay arm
A non-gating, explicitly marked evaluation lane that runs `Replay` on extra `base-*` top-up `Run`s and a sampled subset of `pr-*` `Run`s to measure token and wall-clock savings alongside outcome fidelity against live `Run`s. Marked replay `Run`s never record answers into the replay store and are excluded from head pooling, baseline pairing, and gating `Comparison` verdicts (`stats.Decide`).

---

## Quick Reference: Preferred Terms vs. Terms to Avoid

| Avoid | Use instead |
|---|---|
| playbook, trace, session *(for a persisted sample record)* | **Trajectory** (reserve **Session** for the `Session` CRD) |
| agent loop state, turn log *(for controller-hosted agent CRs)* | **Session** / **SessionMessage** |
| proxy, egress proxy, gateway | **Service Portal** |
| job, pipeline, build | **Run** (for the execution CR) or **Task** (for a single eval in a manifest) |
| eval *(when naming a specific unit)* | **Task** or **Run** |
| task group, worker pool | **TaskSet** (and **warm sandbox pool** for its runtime sandboxes) |
| init job, build stage | **Prebuild** |
| case, trial, example | **Sample** |
| control, reference build | **Baseline** |
| treatment, experiment | **Candidate** |
| A/B test, diff, report | **Comparison** |
| LLM cache, shadow mode, replay lane | **Replay** / **Replay arm** |
