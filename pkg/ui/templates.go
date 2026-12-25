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
	"html/template"
	"io"
	"net/url"
)

const baseCSS = `
:root {
  --indigo: #4F46E5;
  --indigo-soft: #EEF2FF;
  --teal: #14B8A6;
  --teal-soft: #CCFBF1;
  --ink: #111827;
  --ink-2: #374151;
  --muted: #6B7280;
  --line: #E5E7EB;
  --surface: #FFFFFF;
  --canvas: #F8FAFC;
  --good: #15803D;
  --good-soft: #DCFCE7;
  --bad: #B91C1C;
  --bad-soft: #FEE2E2;
  --warn: #B45309;
  --warn-soft: #FEF3C7;
  --neutral: #6B7280;
  --neutral-soft: #F3F4F6;
  --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, Helvetica, Arial, sans-serif;
  --mono: "SF Mono", Menlo, Monaco, Consolas, "Liberation Mono", "Courier New", monospace;
}

* { box-sizing: border-box; }
body {
  margin: 0;
  padding: 0;
  font-family: var(--sans);
  color: var(--ink);
  background: var(--canvas);
  -webkit-font-smoothing: antialiased;
  min-height: 100vh;
}
a { color: var(--indigo); text-decoration: none; }
a:hover { text-decoration: underline; }

.header-bar {
  background: var(--surface);
  border-bottom: 1px solid var(--line);
  padding: 14px 28px;
  display: flex;
  align-items: center;
  justify-content: space-between;
}
.header-brand {
  display: flex;
  align-items: center;
  gap: 24px;
}
.header-logo {
  font-weight: 700;
  font-size: 20px;
  color: var(--indigo);
  text-decoration: none;
  display: flex;
  align-items: center;
  gap: 8px;
}
.header-logo:hover { text-decoration: none; }
.wordmark-dot {
  font-size: 0.8em;
  opacity: 0.7;
}
.nav-links {
  display: flex;
  align-items: center;
  gap: 6px;
}
.nav-link {
  font-size: 14px;
  font-weight: 500;
  color: var(--muted);
  padding: 6px 12px;
  border-radius: 6px;
  text-decoration: none;
  transition: all 0.15s ease;
}
.nav-link:hover {
  color: var(--ink);
  background: var(--neutral-soft);
  text-decoration: none;
}
.nav-link.active {
  color: var(--indigo);
  background: var(--indigo-soft);
  font-weight: 600;
}
.nav-divider {
  width: 1px;
  height: 18px;
  background: var(--line);
  margin: 0 6px;
}
.nav-group-secondary {
  display: inline-flex;
  align-items: center;
  gap: 4px;
}
.nav-group-secondary .nav-link {
  font-size: 13px;
  font-weight: 500;
  color: var(--muted);
  padding: 5px 10px;
}
.nav-group-secondary .nav-link.active {
  color: var(--indigo);
  font-weight: 600;
}

.container {
  max-width: 1320px;
  margin: 28px auto;
  padding: 0 24px;
}

.card {
  background: var(--surface);
  border: 1px solid var(--line);
  border-radius: 12px;
  box-shadow: 0 2px 6px rgba(17,24,39,.04);
  overflow: hidden;
  margin-bottom: 24px;
}
.card-header {
  padding: 18px 24px;
  border-bottom: 1px solid var(--line);
  background: var(--surface);
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 12px;
}
.card-title {
  font-size: 20px;
  font-weight: 600;
  margin: 0;
  display: flex;
  align-items: center;
  gap: 12px;
}
.card-body {
  padding: 24px;
}
.card-footer {
  padding: 16px 24px;
  background: var(--canvas);
  border-top: 1px solid var(--line);
  color: var(--muted);
  font-size: 14px;
  display: flex;
  flex-wrap: wrap;
  gap: 28px;
  align-items: center;
}

.mono { font-family: var(--mono); }
.num { font-family: var(--mono); font-variant-numeric: tabular-nums; }

.chip {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 10px;
  border-radius: 999px;
  font-size: 13px;
  font-weight: 600;
  line-height: 1.2;
}
.chip.good { background: var(--good-soft); color: var(--good); }
.chip.bad { background: var(--bad-soft); color: var(--bad); }
.chip.warn { background: var(--warn-soft); color: var(--warn); }
.chip.neutral { background: var(--neutral-soft); color: var(--neutral); }
.chip.pending { background: var(--warn-soft); color: var(--warn); }
.dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  background: currentColor;
  display: inline-block;
}

/* Confidence-interval bar against zero line (Comparison) */
.cibar { position: relative; height: 26px; width: 340px; }
.cibar .axis { position: absolute; left: 0; right: 0; top: 12px; height: 2px; background: var(--line); }
.cibar .zero { position: absolute; top: 2px; width: 2px; height: 22px; background: var(--muted); }
.cibar .range { position: absolute; top: 11px; height: 4px; border-radius: 2px; }
.cibar .pt { position: absolute; top: 6px; width: 14px; height: 14px; border-radius: 50%; border: 2px solid white; box-sizing: border-box; }
.good-c { background: var(--good); }
.bad-c { background: var(--bad); }
.warn-c { background: var(--warn); }
.neutral-c { background: var(--neutral); }
.indigo-c { background: var(--indigo); }
.teal-c { background: var(--teal); }

/* Confidence-interval bar against 0-1 axis (Run) */
.cibar-01 { position: relative; height: 26px; width: 240px; }
.cibar-01 .axis { position: absolute; left: 0; right: 0; top: 12px; height: 2px; background: var(--line); }
.cibar-01 .tick-0 { position: absolute; left: 0; top: 5px; width: 1px; height: 15px; background: var(--muted); }
.cibar-01 .tick-50 { position: absolute; left: 120px; top: 8px; width: 1px; height: 10px; background: var(--line); }
.cibar-01 .tick-100 { position: absolute; right: 0; top: 5px; width: 1px; height: 15px; background: var(--muted); }
.cibar-01 .range { position: absolute; top: 11px; height: 4px; border-radius: 2px; background: var(--indigo); }
.cibar-01 .pt { position: absolute; top: 6px; width: 14px; height: 14px; border-radius: 50%; border: 2px solid white; box-sizing: border-box; background: var(--indigo); }

/* Live Eval Progress */
.progress-container { display: flex; align-items: center; gap: 8px; }
.progress-bar { position: relative; height: 8px; width: 140px; background: var(--line); border-radius: 999px; overflow: hidden; }
.progress-fill { height: 100%; background: var(--teal); border-radius: 999px; }
.progress-text { font-size: 12px; color: var(--muted); font-family: var(--mono); white-space: nowrap; }

table.ci { width: 100%; border-collapse: collapse; font-size: 15px; }
table.ci th { text-align: left; color: var(--muted); font-weight: 500; font-size: 13px; padding: 10px 14px; border-bottom: 1px solid var(--line); }
.th-sub { display: block; font-size: 11px; font-weight: 400; text-transform: none; letter-spacing: 0; color: var(--muted); margin-top: 2px; }
table.ci td { padding: 12px 14px; border-bottom: 1px solid var(--line); vertical-align: middle; }
table.ci tbody tr:hover { background: #FAFBFD; }
table.ci tbody tr:last-child td { border-bottom: none; }

.verdict { font-size: 20px; margin: 4px 0 20px; display: flex; align-items: center; gap: 14px; flex-wrap: wrap; }
.verdict-headline { font-size: 17px; color: var(--ink-2); }

.meta-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(200px, 1fr)); gap: 14px; margin-bottom: 22px; }
.meta-tile { border: 1px solid var(--line); border-radius: 8px; padding: 12px 16px; background: var(--canvas); }
.meta-tile .label { font-size: 11px; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 4px; }
.meta-tile .value { font-size: 14px; font-weight: 600; color: var(--ink); word-break: break-all; }

.empty-state { text-align: center; padding: 48px 16px; color: var(--muted); font-size: 15px; }
.log-path { font-size: 12px; background: var(--neutral-soft); padding: 2px 6px; border-radius: 4px; display: inline-block; max-width: 320px; overflow: hidden; text-overflow: ellipsis; white-space: nowrap; }
a.log-path { color: var(--indigo); text-decoration: none; }
a.log-path:hover { text-decoration: underline; background: var(--indigo-soft); }
.msg-alert { margin-top: 14px; padding: 10px 14px; background: var(--bad-soft); color: var(--bad); border-radius: 6px; font-size: 14px; }

/* Metric Filter Bar */
.metric-filter-bar { display: flex; align-items: center; gap: 8px; margin: 18px 0 16px; flex-wrap: wrap; }
.filter-label { font-size: 13px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; margin-right: 4px; }
.filter-chip { font-size: 13px; font-weight: 500; color: var(--ink-2); background: var(--neutral-soft); padding: 5px 12px; border-radius: 6px; text-decoration: none; border: 1px solid transparent; transition: all 0.15s ease; }
.filter-chip:hover { text-decoration: none; background: var(--line); color: var(--ink); }
.filter-chip.active { background: var(--indigo-soft); color: var(--indigo); font-weight: 600; border-color: rgba(79,70,229,0.2); }

/* Comparisons: timestamps, reason lines, candidate groups, and run deltas */
.section-title { font-size: 15px; font-weight: 600; color: var(--ink-2); margin: 0; padding: 16px 24px 4px; }
.ts { font-family: var(--mono); font-size: 12px; color: var(--muted); white-space: nowrap; }
.reason-line { margin-top: 4px; max-width: 380px; font-size: 12px; line-height: 1.4; color: var(--ink-2); white-space: normal; }
table.ci td.cell-top, table.ci td.cmp-cell { vertical-align: top; }
table.ci td.cmp-cell { min-width: 280px; }
table.ci td.delta-cell .delta-strip { flex-direction: column; gap: 1px; margin: 0; }
.cmp-line { margin-bottom: 4px; }
.cmp-meta { font-size: 12px; color: var(--muted); }
.delta-strip { display: flex; flex-wrap: wrap; gap: 2px 12px; font-size: 12px; margin: 2px 0; }
.delta-item { white-space: nowrap; }
.delta-k { color: var(--muted); }
.delta-v { font-family: var(--mono); font-variant-numeric: tabular-nums; }
.delta-good { color: var(--good); }
.delta-bad { color: var(--bad); }
.delta-zero { color: var(--neutral); }
.delta-missing { color: var(--muted); }
.delta-strip-detail { margin: -8px 0 16px; }
.delta-strip-detail .delta-strip { font-size: 14px; gap: 4px 20px; }
.reason-panel { margin-top: 14px; padding: 10px 14px; background: var(--neutral-soft); border: 1px solid var(--line); border-left: 3px solid var(--neutral); border-radius: 6px; font-size: 14px; color: var(--ink-2); }
.reason-panel .reason-label { font-size: 11px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 4px; }
.reason-panel .reason-text { white-space: pre-line; line-height: 1.5; }
`

// copyMarkdownCSS styles the Copy Markdown clipboard button shared across detail pages.
const copyMarkdownCSS = `
.copy-md-btn { font-family: var(--sans); font-size: 12px; font-weight: 500; padding: 5px 11px; border: 1px solid var(--line); border-radius: 6px; background: var(--surface); color: var(--ink-2); cursor: pointer; transition: all 0.15s ease; }
.copy-md-btn:hover { border-color: var(--muted); color: var(--ink); background: var(--neutral-soft); }
.copy-md-btn.copied { border-color: var(--good); background: var(--good-soft); color: var(--good); }
.copy-md-btn.copy-error { border-color: var(--bad); background: var(--bad-soft); color: var(--bad); }
`

const copyMarkdownButtonPartial = `{{- define "copy_markdown_button" }}<button type="button" class="copy-md-btn" data-markdown-url="{{ . }}" aria-live="polite">Copy Markdown</button>{{- end -}}`

const copyMarkdownScriptPartial = `{{ define "copy_markdown_script" }}
  <script>
  (() => {
    const buttons = document.querySelectorAll(".copy-md-btn[data-markdown-url]");
    if (!buttons.length) return;
    const fallbackCopy = (text) => {
      const area = Object.assign(document.createElement("textarea"), { value: text, readOnly: true });
      area.style.cssText = "position:fixed;opacity:0";
      document.body.appendChild(area);
      area.select();
      let copied = false;
      try { copied = document.execCommand("copy"); } catch (_) {}
      area.remove();
      return copied;
    };
    buttons.forEach((button) => {
      const label = button.textContent;
      let timer;
      const showStatus = (text, className) => {
        clearTimeout(timer);
        button.textContent = text;
        button.className = className ? "copy-md-btn " + className : "copy-md-btn";
        timer = setTimeout(() => { button.textContent = label; button.className = "copy-md-btn"; }, 2000);
      };
      button.addEventListener("click", async () => {
        button.disabled = true;
        try {
          const resp = await fetch(button.dataset.markdownUrl, { headers: { Accept: "text/markdown" } });
          if (!resp.ok) throw new Error(resp.statusText);
          const text = await resp.text();
          let copied = false;
          if (navigator.clipboard && navigator.clipboard.writeText) {
            try { await navigator.clipboard.writeText(text); copied = true; } catch (_) {}
          }
          if (!copied) copied = fallbackCopy(text);
          showStatus(copied ? "Copied!" : "Copy failed", copied ? "copied" : "copy-error");
        } catch (_) {
          showStatus("Copy failed", "copy-error");
        } finally {
          button.disabled = false;
        }
      });
    });
  })();
  </script>{{ end }}`

const wordmarkPartial = `{{- define "wordmark" }}<span class="wordmark"><span class="wordmark-dot">.</span>evals</span>{{- end -}}`

const repoHeaderPartial = wordmarkPartial + `{{- define "repo_header" }}
  <header class="header-bar">
    <div class="header-brand">
      {{- if .Repo.Host }}
      <div style="display:flex;align-items:center;gap:8px;font-size:16px">
        <a href="{{ repoIndexLink .LinkNamespace }}" class="header-logo">{{ template "wordmark" }}</a>
        <span style="color:var(--muted)">/</span>
        <span class="mono" style="color:var(--muted)">{{ .Repo.Host }}</span>
        <span style="color:var(--muted)">/</span>
        <span class="mono" style="color:var(--muted)">{{ .Repo.Owner }}</span>
        <span style="color:var(--muted)">/</span>
        <a href="{{ repoLink .Repo "" .LinkNamespace }}" class="mono" style="font-weight:600;color:var(--ink)">{{ .Repo.Name }}</a>
      </div>
      <nav class="nav-links">
        <a href="{{ repoLink .Repo "" .LinkNamespace }}" class="nav-link {{ if eq .ActiveTab "overview" }}active{{ end }}">Overview</a>
        <a href="{{ repoLink .Repo "#evals" .LinkNamespace }}" class="nav-link {{ if eq .ActiveTab "evals" }}active{{ end }}">Evals</a>
        <span class="nav-divider" aria-hidden="true"></span>
        <span class="nav-group-secondary">
          <a href="{{ repoLink .Repo "/runs" .LinkNamespace }}" class="nav-link {{ if eq .ActiveTab "runs" }}active{{ end }}">Runs</a>
          <a href="{{ repoLink .Repo "/pulls" .LinkNamespace }}" class="nav-link {{ if eq .ActiveTab "pulls" }}active{{ end }}">Pull requests</a>
          <a href="{{ repoLink .Repo "/comparisons" .LinkNamespace }}" class="nav-link {{ if eq .ActiveTab "comparisons" }}active{{ end }}">Comparisons</a>
          <a href="{{ repoLink .Repo "/series" .LinkNamespace }}" class="nav-link {{ if eq .ActiveTab "series" }}active{{ end }}">Series</a>
        </span>
      </nav>
      {{- else }}
      <a href="/runs" class="header-logo">{{ template "wordmark" }}</a>
      <nav class="nav-links">
        <a href="/pulls" class="nav-link {{ if eq .ActiveTab "pulls" }}active{{ end }}">Pull Requests</a>
        <a href="/runs" class="nav-link {{ if eq .ActiveTab "runs" }}active{{ end }}">Runs</a>
        <a href="/comparisons" class="nav-link {{ if eq .ActiveTab "comparisons" }}active{{ end }}">Comparisons</a>
      </nav>
      {{- end }}
    </div>
    {{- if .LinkNamespace }}
    <span class="chip neutral mono" style="font-size:12px">namespace: {{ .LinkNamespace }}</span>
    {{- end }}
  </header>{{- end -}}`

const repoIndexTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Repositories · eval-runner</title>
  <style>` + baseCSS + `</style>
</head>
<body>
  <header class="header-bar">
    <div class="header-brand">
      <a href="{{ repoIndexLink .LinkNamespace }}" class="header-logo">{{ template "wordmark" }}</a>
    </div>
    {{- if .LinkNamespace }}
    <span class="badge chip neutral mono" style="font-size:12px">namespace: {{ .LinkNamespace }}</span>
    {{- end }}
  </header>

  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">Repositories</h1>
        <span style="font-size:13px;color:var(--muted)">{{ .TotalCount }} total</span>
      </div>
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Repository</th>
              <th>Runs</th>
              <th>Comparisons</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {{ range .Repositories }}
            <tr>
              <td><a href="{{ .Link }}" class="mono" style="font-weight:600">{{ .Repository }}</a></td>
              <td class="num">{{ .RunsCount }}</td>
              <td class="num">{{ .ComparisonsCount }}</td>
              <td><a href="{{ .Link }}" class="mono" style="font-size:13px">view repository →</a></td>
            </tr>
            {{ else }}
            <tr>
              <td colspan="4" class="empty-state">No repositories found.</td>
            </tr>
            {{ end }}
          </tbody>
        </table>
      </div>
    </div>
  </main>
</body>
</html>
`

const repoOverviewTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ if .Repo.Name }}{{ .Repo.Name }} · {{ end }}Overview · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  <style>` + baseCSS + copyMarkdownCSS + `
.hero-card {
  background: var(--surface);
  border: 1px solid var(--line);
  border-radius: 12px;
  padding: 20px 24px;
  margin-bottom: 20px;
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.03);
}
.hero-meta-row {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px 16px;
  margin-bottom: 14px;
}
.hero-eyebrow {
  font-size: 11px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.06em;
  color: var(--muted);
}
.hero-meta-items {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px 14px;
  font-size: 13px;
  color: var(--muted);
}
.hero-meta-sep {
  color: var(--line);
}
.branch-switcher {
  display: inline-flex;
  align-items: center;
  gap: 4px;
  background: var(--neutral-soft);
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 2px;
}
.branch-option {
  font-family: var(--mono);
  font-size: 12px;
  padding: 3px 8px;
  border-radius: 6px;
  color: var(--muted);
  text-decoration: none;
}
.branch-option:hover {
  color: var(--ink);
  text-decoration: none;
}
.branch-option.active {
  background: var(--surface);
  color: var(--ink);
  font-weight: 600;
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.06);
}
.hero-main {
  display: flex;
  align-items: flex-end;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 16px 24px;
  margin-bottom: 18px;
}
.hero-score-block {
  display: flex;
  align-items: baseline;
  flex-wrap: wrap;
  gap: 8px 14px;
}
.hero-score {
  font-size: 36px;
  font-weight: 700;
  line-height: 1.05;
  letter-spacing: -0.02em;
  font-variant-numeric: tabular-nums;
}
.score-good { color: var(--good); }
.score-warn { color: var(--warn); }
.score-bad { color: var(--bad); }
.score-neutral { color: var(--ink); }
.hero-ci {
  font-size: 15px;
  color: var(--muted);
  font-family: var(--mono);
  font-variant-numeric: tabular-nums;
}
.hero-samples {
  font-size: 12px;
  color: var(--muted);
  font-variant-numeric: tabular-nums;
}
.hero-sparkline {
  display: flex;
  flex-direction: column;
  align-items: flex-end;
  gap: 4px;
}
.hero-sparkline-caption {
  font-size: 11px;
  color: var(--muted);
}
.dist-bar {
  display: flex;
  width: 100%;
  height: 8px;
  border-radius: 999px;
  overflow: hidden;
  background: var(--neutral-soft);
  margin-bottom: 12px;
}
.dist-seg {
  height: 100%;
}
.dist-seg-bad { background: #dc2626; }
.dist-seg-warn { background: #d97706; }
.dist-seg-good { background: #16a34a; }
.dist-seg-errored { background: #6b21a8; }
.status-pills {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 8px;
}
.status-pill {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 5px 11px;
  border-radius: 999px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--ink-2);
  font-size: 13px;
  text-decoration: none;
  transition: all 0.15s ease;
}
.status-pill:hover {
  border-color: var(--muted);
  background: var(--neutral-soft);
  text-decoration: none;
}
.status-pill.active {
  border-color: var(--indigo);
  background: var(--indigo-soft);
  color: var(--indigo);
  font-weight: 600;
}
.status-dot {
  width: 8px;
  height: 8px;
  border-radius: 50%;
  flex-shrink: 0;
}
.status-dot-bad { background: #dc2626; }
.status-dot-warn { background: #d97706; }
.status-dot-good { background: #16a34a; }
.status-dot-errored { background: #6b21a8; }
.status-pill-hint {
  font-size: 11px;
  color: var(--muted);
}
.status-pill-count {
  font-weight: 600;
  font-variant-numeric: tabular-nums;
}
.controls-stack {
  padding: 16px 24px;
  border-bottom: 1px solid var(--line);
  display: flex;
  flex-direction: column;
  gap: 12px;
}
.filter-row {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 8px;
}
.filter-row-label {
  font-size: 11px;
  font-weight: 600;
  text-transform: uppercase;
  letter-spacing: 0.05em;
  color: var(--muted);
  margin-right: 4px;
}
.filter-chip {
  display: inline-flex;
  align-items: center;
  gap: 5px;
  padding: 4px 10px;
  border-radius: 999px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--ink-2);
  font-size: 12px;
  text-decoration: none;
  font-variant-numeric: tabular-nums;
}
.filter-chip:hover {
  border-color: var(--muted);
  background: var(--neutral-soft);
  text-decoration: none;
}
.filter-chip.active {
  border-color: var(--indigo);
  background: var(--indigo-soft);
  color: var(--indigo);
  font-weight: 600;
}
.filter-chip-meta {
  color: var(--muted);
  font-size: 11px;
}
.filter-chip.active .filter-chip-meta {
  color: var(--indigo);
  opacity: 0.85;
}
.controls-toolbar {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 10px 16px;
}
.toolbar-right {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 10px 14px;
}
.search-form {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.search-input {
  font-family: var(--mono);
  font-size: 12px;
  padding: 5px 10px;
  border: 1px solid var(--line);
  border-radius: 6px;
  background: var(--surface);
  color: var(--ink);
  min-width: 210px;
}
.search-input:focus {
  outline: none;
  border-color: var(--indigo);
  box-shadow: 0 0 0 2px var(--indigo-soft);
}
.sort-group {
  display: inline-flex;
  align-items: center;
  gap: 2px;
  background: var(--neutral-soft);
  border: 1px solid var(--line);
  border-radius: 8px;
  padding: 2px;
}
.sort-option {
  font-size: 12px;
  padding: 4px 9px;
  border-radius: 6px;
  color: var(--muted);
  text-decoration: none;
}
.sort-option:hover {
  color: var(--ink);
  text-decoration: none;
}
.sort-option.active {
  background: var(--surface);
  color: var(--ink);
  font-weight: 600;
  box-shadow: 0 1px 2px rgba(0, 0, 0, 0.06);
}
.results-summary {
  display: flex;
  align-items: center;
  justify-content: space-between;
  flex-wrap: wrap;
  gap: 8px;
  font-size: 12px;
  color: var(--muted);
}
.eval-id-cell {
  display: flex;
  align-items: center;
  flex-wrap: wrap;
  gap: 6px 8px;
}
.eval-id-link {
  color: var(--ink);
  font-weight: 500;
}
.eval-id-link:hover {
  color: var(--indigo);
}
.evalset-badge {
  display: inline-flex;
  align-items: center;
  padding: 1px 7px;
  border-radius: 999px;
  background: var(--neutral-soft);
  border: 1px solid var(--line);
  color: var(--muted);
  font-size: 11px;
  font-family: var(--mono);
  text-decoration: none;
}
.evalset-badge:hover {
  border-color: var(--indigo);
  color: var(--indigo);
  text-decoration: none;
}
.eval-error-detail {
  font-size: 12px;
  color: var(--bad);
  max-width: 320px;
  overflow: hidden;
  text-overflow: ellipsis;
  white-space: nowrap;
}
.score-cell {
  display: flex;
  align-items: center;
  gap: 10px;
  min-width: 240px;
}
.score-bar-track {
  width: 72px;
  height: 6px;
  border-radius: 999px;
  background: var(--neutral-soft);
  overflow: hidden;
  flex-shrink: 0;
}
.score-bar-fill {
  height: 100%;
  border-radius: 999px;
}
.score-bar-good { background: #16a34a; }
.score-bar-warn { background: #d97706; }
.score-bar-bad { background: #dc2626; }
.score-bar-neutral { background: var(--neutral); }
.score-value {
  font-family: var(--mono);
  font-weight: 600;
  font-variant-numeric: tabular-nums;
  min-width: 48px;
  text-align: right;
}
.score-ci {
  font-family: var(--mono);
  font-size: 12px;
  color: var(--muted);
  font-variant-numeric: tabular-nums;
  white-space: nowrap;
}
.score-n {
  font-family: var(--mono);
  font-size: 11px;
  color: var(--muted);
  font-variant-numeric: tabular-nums;
}
.sparkline-svg {
  display: block;
}
.model-bar {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 16px;
}
.model-option {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 4px 10px;
  border-radius: 999px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--ink-2);
  font-size: 12px;
  font-weight: 500;
  text-decoration: none;
}
.model-option:hover {
  border-color: var(--muted);
  color: var(--ink);
  text-decoration: none;
}
.model-option.active {
  background: var(--indigo);
  border-color: var(--indigo);
  color: #fff;
}
.model-option.active .model-option-score {
  color: rgba(255, 255, 255, 0.9);
}
.model-option-score {
  font-family: var(--mono);
  font-size: 11px;
  color: var(--muted);
}
.model-comparison-grid {
  display: grid;
  grid-template-columns: repeat(auto-fit, minmax(220px, 1fr));
  gap: 14px;
  margin-top: 4px;
}
.model-summary-card {
  display: flex;
  flex-direction: column;
  gap: 8px;
  padding: 14px 16px;
  border: 1px solid var(--line);
  border-radius: 10px;
  background: var(--canvas);
  text-decoration: none;
  color: inherit;
}
.model-summary-card:hover {
  border-color: var(--indigo);
  text-decoration: none;
}
.model-summary-header {
  display: flex;
  align-items: center;
  justify-content: space-between;
  gap: 8px;
}
.model-summary-name {
  display: inline-flex;
  align-items: center;
  gap: 7px;
  font-family: var(--mono);
  font-size: 13px;
  font-weight: 600;
  color: var(--ink);
  word-break: break-word;
}
.model-summary-score-row {
  display: flex;
  align-items: baseline;
  gap: 8px;
  flex-wrap: wrap;
}
.model-summary-score {
  font-family: var(--mono);
  font-size: 26px;
  font-weight: 700;
  line-height: 1.1;
  font-variant-numeric: tabular-nums;
}
.model-summary-meta {
  font-size: 12px;
  color: var(--muted);
  display: flex;
  align-items: center;
  gap: 6px;
  flex-wrap: wrap;
}
.model-summary-stats, .hero-efficiency-row {
  display: flex; align-items: center; gap: 6px 10px; flex-wrap: wrap;
  font-size: 12px; color: var(--ink-2);
}
.model-summary-stats { padding-top: 6px; border-top: 1px solid var(--line); }
.hero-efficiency-row { margin-bottom: 14px; color: var(--muted); }
.score-cost-section { margin-top: 16px; padding-top: 14px; border-top: 1px solid var(--line); }
.score-cost-header { display: flex; align-items: baseline; justify-content: space-between; gap: 10px; flex-wrap: wrap; margin-bottom: 10px; }
.cost-bar-cell { display: inline-flex; align-items: center; justify-content: flex-end; gap: 8px; }
.score-bar-cost { background: var(--indigo); }
.efficiency-badge { font-size: 10px; padding: 1px 6px; }
.eval-cost-inline { font-family: var(--mono); font-size: 11px; color: var(--ink-2); font-variant-numeric: tabular-nums; white-space: nowrap; }
.model-col-header {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  color: var(--ink);
  text-decoration: none;
}
.model-col-header:hover {
  color: var(--indigo);
  text-decoration: none;
}
.model-cell-link {
  text-decoration: none;
  color: inherit;
}
.model-cell-link:hover .score-value {
  text-decoration: underline;
}
</style>
</head>
<body>
  {{- define "repo_overview_model_bar" }}
  {{- if .ModelOptions }}
  <div class="model-bar" aria-label="Model filter">
    <span class="filter-row-label">Model</span>
    {{- range .ModelOptions }}
    <a href="{{ .Link }}" class="model-option {{ if .Active }}active{{ end }}">
      {{- if and (not .IsCompare) .Color }}<svg width="8" height="8" aria-hidden="true"><rect width="8" height="8" rx="2" fill="{{ .Color }}"/></svg>{{- end }}
      <span class="{{ if not .IsCompare }}mono{{ end }}">{{ .Label }}</span>
      {{- if .HasScore }}<span class="model-option-score">{{ .ScorePercent }}</span>{{- end }}
    </a>
    {{- end }}
    {{- if .ModelCompareLink }}
    <a href="{{ .ModelCompareLink }}" class="filter-chip" style="border-style:dashed">Compare models →</a>
    {{- end }}
  </div>
  {{- end }}
  {{- end }}
  {{ template "repo_header" . }}

  <main class="container">
    {{- if .IsEmpty }}
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">Overview</h1>
        <div style="display:flex;align-items:center;gap:12px;flex-wrap:wrap">
          {{- if .Branches }}
          <div class="branch-switcher" aria-label="Branch">
            {{- range .Branches }}
            <a href="{{ .Link }}" class="branch-option {{ if .Active }}active{{ end }}">{{ .Name }}</a>
            {{- end }}
          </div>
          {{- else }}
          <span style="font-size:13px;color:var(--muted)">branch: <span class="mono">{{ .Branch }}</span></span>
          {{- end }}
          {{- if gt .InProgressRunsCount 0 }}
          <a href="{{ .InProgressRunsLink }}" class="chip pending"><span class="dot"></span>{{ .InProgressRunsCount }} {{ if eq .InProgressRunsCount 1 }}run{{ else }}runs{{ end }} in progress</a>
          {{- end }}
          {{- if .MarkdownLink }}
          {{ template "copy_markdown_button" .MarkdownLink }}
          <a href="{{ .MarkdownLink }}" style="font-size:13px;color:var(--muted)">Markdown</a>
          {{- end }}
        </div>
      </div>
      <div class="card-body">
        {{- template "repo_overview_model_bar" . }}
        <div class="empty-state">
          {{- if .Model }}
          <p>No observations recorded for model <code class="mono">{{ .Model }}</code> on <code class="mono">{{ .Branch }}</code>.</p>
          {{- else }}
          <p>No observations recorded on <code class="mono">{{ .Branch }}</code>. Produce an observation by applying a baseline Run: <code class="mono">kubectl apply -f &lt;run.yaml&gt;</code></p>
          {{- end }}
        </div>
      </div>
    </div>
    {{- else }}
    <!-- 1. Estimated Overall Score Hero Card -->
    <section class="hero-card">
      <div class="hero-meta-row">
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          {{- if .IsModelComparison }}
          <span class="hero-eyebrow">Model Comparison</span>
          {{- else }}
          <span class="hero-eyebrow">Estimated Overall Score</span>
          {{- end }}
          {{- if .Model }}
          <span class="chip neutral mono" style="font-size:11px">model: {{ .Model }}</span>
          {{- end }}
          {{- if .Cohort }}
          <span class="chip neutral mono" style="font-size:11px">cohort: {{ .Cohort }}</span>
          {{- end }}
        </div>
        <div class="hero-meta-items">
          {{- if .Branches }}
          <div class="branch-switcher" aria-label="Branch">
            {{- range .Branches }}
            <a href="{{ .Link }}" class="branch-option {{ if .Active }}active{{ end }}">{{ .Name }}</a>
            {{- end }}
          </div>
          {{- else }}
          <span>branch: <span class="mono" style="color:var(--ink)">{{ .Branch }}</span></span>
          {{- end }}
          <span class="hero-meta-sep">·</span>
          <span><strong style="color:var(--ink)">{{ .TrackedEvalsCount }}</strong> {{ if eq .TrackedEvalsCount 1 }}eval{{ else }}evals{{ end }}</span>
          {{- if .OverallCommitShort }}
          <span class="hero-meta-sep">·</span>
          <span>commit <span class="mono" style="color:var(--ink)">{{ .OverallCommitShort }}</span>{{- if .OverallTimeStr }} · <span title="{{ .OverallTimeUTC }}">{{ .OverallTimeStr }}</span>{{- end }}</span>
          {{- end }}
          {{- if .HasOverallCost }}
          <span class="hero-meta-sep">·</span>
          <span{{ if .OverallCostTooltip }} title="{{ .OverallCostTooltip }}"{{ end }}><strong class="mono" style="color:var(--ink)">{{ .OverallCostStr }}</strong> spent ({{ .OverallCostRunsCount }} {{ if eq .OverallCostRunsCount 1 }}run{{ else }}runs{{ end }})</span>
          {{- end }}
          {{- if gt .InProgressRunsCount 0 }}
          <span class="hero-meta-sep">·</span>
          <a href="{{ .InProgressRunsLink }}" class="chip pending"><span class="dot"></span>{{ .InProgressRunsCount }} {{ if eq .InProgressRunsCount 1 }}run{{ else }}runs{{ end }} in progress</a>
          {{- end }}
          {{- if .MarkdownLink }}
          <span class="hero-meta-sep">·</span>
          {{ template "copy_markdown_button" .MarkdownLink }}
          <a href="{{ .MarkdownLink }}" style="color:var(--muted)">Markdown</a>
          {{- end }}
        </div>
      </div>
      {{- template "repo_overview_model_bar" . }}

      {{- if .IsModelComparison }}
      <div class="model-comparison-grid">
        {{- range .ModelSummaries }}
        {{- $cardColor := .Color }}
        <a href="{{ .FilterLink }}" class="model-summary-card">
          <div class="model-summary-header">
            <span class="model-summary-name">
              <svg width="10" height="10" aria-hidden="true"><rect width="10" height="10" rx="2" fill="{{ $cardColor }}"/></svg>
              <span>{{ .Model }}</span>
            </span>
            {{- if .Sparkline.HasPoints }}
            <svg viewBox="{{ .Sparkline.ViewBox }}" width="88" height="22" class="sparkline-svg" aria-label="{{ .Model }} score trend">
              {{- range .Sparkline.Polygons }}
              <polygon points="{{ . }}" fill="{{ $cardColor }}" fill-opacity="0.15" stroke="none"/>
              {{- end }}
              {{- range .Sparkline.Polylines }}
              <polyline points="{{ .Points }}" fill="none" stroke="{{ $cardColor }}" stroke-width="1.5"/>
              {{- end }}
              {{- range .Sparkline.Circles }}
              {{ if .Title }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ $cardColor }}"><title>{{ .Title }}</title></circle>{{ else }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ $cardColor }}"/>{{ end }}
              {{- end }}
            </svg>
            {{- end }}
          </div>
          <div class="model-summary-score-row">
            <span class="model-summary-score score-{{ .ScoreClass }}">{{ .ScorePercent }}</span>
            {{- if .HasScore }}
            <span class="score-ci">{{ .CIPercent }}</span>
            {{- end }}
          </div>
          <div class="model-summary-meta">
            <span><strong>{{ .TrackedEvalsCount }}</strong> {{ if eq .TrackedEvalsCount 1 }}eval{{ else }}evals{{ end }}</span>
            {{- if gt .Samples 0 }}
            <span>· n={{ .Samples }}</span>
            {{- end }}
            {{- if .CommitShort }}
            <span>· <span class="mono">{{ .CommitShort }}</span>{{- if .TimeStr }} <span title="{{ .TimeUTC }}">{{ .TimeStr }}</span>{{- end }}</span>
            {{- end }}
          </div>
          {{- if or .HasCost .HasMedianLatency }}
          <div class="model-summary-stats">
            {{- if .HasCost }}
            <span{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}><strong class="mono">{{ .CostStr }}</strong> ({{ .CostRunsCount }} {{ if eq .CostRunsCount 1 }}run{{ else }}runs{{ end }})</span>
            {{- end }}
            {{- if .HasCostPerPass }}
            <span{{ if .CostPerPassTooltip }} title="{{ .CostPerPassTooltip }}"{{ end }}>· <strong class="mono">{{ .CostPerPassStr }}</strong>/pass</span>
            {{- end }}
            {{- if .HasMedianLatency }}
            <span{{ if .MedianLatencyTooltip }} title="{{ .MedianLatencyTooltip }}"{{ end }}>{{ if .HasCost }}· {{ end }}<span class="mono">{{ .MedianLatencyStr }}</span> median</span>
            {{- end }}
          </div>
          {{- end }}
        </a>
        {{- end }}
      </div>
      {{- if .HasModelCost }}
      <div class="score-cost-section">
        <div class="score-cost-header">
          <span class="hero-eyebrow">Score vs Cost</span>
          <span style="font-size:12px;color:var(--muted)">Per-model score, spend, and efficiency on <span class="mono">{{ .Branch }}</span></span>
        </div>
        <div style="overflow-x:auto">
          <table class="ci">
            <thead>
              <tr>
                <th>Model</th>
                <th>Estimated Score (95% CI)</th>
                <th style="text-align:right">Spend</th>
                <th style="text-align:right">Avg / run</th>
                <th style="text-align:right">Avg / eval</th>
                <th style="text-align:right">Cost / pass</th>
                {{- if .HasModelLatency }}<th style="text-align:right">Median latency</th>{{- end }}
              </tr>
            </thead>
            <tbody>
              {{- range .ModelSummaries }}
              <tr>
                <td>
                  <a href="{{ .FilterLink }}" class="model-col-header mono">
                    <svg width="8" height="8" aria-hidden="true"><rect width="8" height="8" rx="2" fill="{{ .Color }}"/></svg>
                    <span>{{ .Model }}</span>
                  </a>
                </td>
                <td>
                  {{- if .HasScore }}
                  <div class="score-cell">
                    <div class="score-bar-track" aria-hidden="true"><div class="score-bar-fill score-bar-{{ .ScoreClass }}" style="width:{{ printf "%.1f" .ScoreWidthPercent }}%"></div></div>
                    <span class="score-value score-{{ .ScoreClass }}">{{ .ScorePercent }}</span>
                    <span class="score-ci">{{ .CIPercent }}</span>
                    {{- if .IsTopScore }}<span class="chip good efficiency-badge">Top score</span>{{- end }}
                  </div>
                  {{- else }}<span style="color:var(--muted)">—</span>{{- end }}
                </td>
                <td class="num mono" style="white-space:nowrap"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ if .HasCost }}{{ .CostStr }}{{ else }}—{{ end }}</td>
                <td class="num mono" style="white-space:nowrap">{{ if .HasCost }}{{ .AverageRunCostStr }}{{ else }}—{{ end }}</td>
                <td class="num mono" style="white-space:nowrap">
                  {{- if .HasAverageEvalCost }}
                  <div class="cost-bar-cell">
                    <div class="score-bar-track" style="width:56px" aria-hidden="true"><div class="score-bar-fill score-bar-cost" style="width:{{ printf "%.1f" .CostBarPercent }}%"></div></div>
                    <span>{{ .AverageEvalCostStr }}</span>
                  </div>
                  {{- else }}—{{- end }}
                </td>
                <td class="num mono" style="white-space:nowrap"{{ if .CostPerPassTooltip }} title="{{ .CostPerPassTooltip }}"{{ end }}>
                  {{- if .HasCostPerPass }}<span>{{ .CostPerPassStr }}</span>{{- if .IsBestValue }} <span class="chip good efficiency-badge">Best value</span>{{- end }}{{- else }}—{{- end }}
                </td>
                {{- if $.HasModelLatency }}
                <td class="num mono" style="color:var(--muted);white-space:nowrap"{{ if .MedianLatencyTooltip }} title="{{ .MedianLatencyTooltip }}"{{ end }}>{{ if .HasMedianLatency }}{{ .MedianLatencyStr }}{{ else }}—{{ end }}</td>
                {{- end }}
              </tr>
              {{- end }}
            </tbody>
          </table>
        </div>
      </div>
      {{- end }}
      {{- else }}
      <div class="hero-main">
        <div class="hero-score-block">
          <span class="hero-score score-{{ .OverallScoreClass }}">{{ .OverallScorePercent }}</span>
          {{- if .HasOverallScore }}
          <span class="hero-ci">{{ .OverallCIPercent }}</span>
          <span class="hero-samples">95% CI · n={{ .OverallSamples }}{{- if gt .ExpectedFailCount 0 }} · {{ .ExpectedFailCount }} expected fail excluded{{- end }}</span>
          {{- else if gt .ExpectedFailCount 0 }}
          <span class="hero-samples">{{ .ExpectedFailCount }} expected fail excluded</span>
          {{- end }}
        </div>
        {{- if .OverallSparkline.HasPoints }}
        <div class="hero-sparkline">
          <svg viewBox="{{ .OverallSparkline.ViewBox }}" width="160" height="36" class="sparkline-svg" aria-label="Overall score trend">
            {{- range .OverallSparkline.Polygons }}
            <polygon points="{{ . }}" fill="var(--indigo)" fill-opacity="0.15" stroke="none"/>
            {{- end }}
            {{- range .OverallSparkline.Polylines }}
            <polyline points="{{ .Points }}" fill="none" stroke="{{ .Stroke }}" stroke-width="1.75"/>
            {{- end }}
            {{- range .OverallSparkline.Circles }}
            {{ if .Title }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="var(--indigo)"><title>{{ .Title }}</title></circle>{{ else }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="var(--indigo)"/>{{ end }}
            {{- end }}
            {{- range .OverallSparkline.Ticks }}
            <line x1="{{ .X1 }}" y1="{{ .Y1 }}" x2="{{ .X2 }}" y2="{{ .Y2 }}" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="1.5" stroke-linecap="round" class="obs-tick"/>
            {{- end }}
          </svg>
          {{- if gt .CommitsCount 1 }}
          <span class="hero-sparkline-caption">Trend across {{ .CommitsCount }} commits</span>
          {{- end }}
        </div>
        {{- end }}
      </div>
      {{- if or .HasOverallCost .HasMedianLatency }}
      <div class="hero-efficiency-row">
        {{- if .HasOverallCost }}
        <span>Avg / run: <strong class="mono" style="color:var(--ink)">{{ .AverageRunCostStr }}</strong></span>
        {{- end }}
        {{- if .HasAverageEvalCost }}
        <span>· Avg / eval: <strong class="mono" style="color:var(--ink)">{{ .AverageEvalCostStr }}</strong></span>
        {{- end }}
        {{- if .HasCostPerPass }}
        <span{{ if .CostPerPassTooltip }} title="{{ .CostPerPassTooltip }}"{{ end }}>· Cost / pass: <strong class="mono" style="color:var(--ink)">{{ .CostPerPassStr }}</strong></span>
        {{- end }}
        {{- if .HasMedianLatency }}
        <span{{ if .MedianLatencyTooltip }} title="{{ .MedianLatencyTooltip }}"{{ end }}>{{ if .HasOverallCost }}· {{ end }}Median latency: <strong class="mono" style="color:var(--ink)">{{ .MedianLatencyStr }}</strong></span>
        {{- end }}
      </div>
      {{- end }}

      <div class="dist-bar" role="img" aria-label="Score distribution: {{ .FailingCount }} failing, {{ .PartialCount }} partial, {{ .PassingCount }} passing{{ if gt .ErroredCount 0 }}, {{ .ErroredCount }} errored{{ end }}">
        {{- if gt .FailingCount 0 }}
        <div class="dist-seg dist-seg-bad" style="width:{{ printf "%.2f" .FailingBarPercent }}%" title="Failing: {{ .FailingCount }}"></div>
        {{- end }}
        {{- if gt .PartialCount 0 }}
        <div class="dist-seg dist-seg-warn" style="width:{{ printf "%.2f" .PartialBarPercent }}%" title="Partial: {{ .PartialCount }}"></div>
        {{- end }}
        {{- if gt .PassingCount 0 }}
        <div class="dist-seg dist-seg-good" style="width:{{ printf "%.2f" .PassingBarPercent }}%" title="Passing: {{ .PassingCount }}"></div>
        {{- end }}
        {{- if gt .ErroredCount 0 }}
        <div class="dist-seg dist-seg-errored" style="width:{{ printf "%.2f" .ErroredBarPercent }}%" title="Errored: {{ .ErroredCount }}"></div>
        {{- end }}
      </div>

      <div class="status-pills">
        {{- range .StatusPills }}
        <a href="{{ .Link }}" class="status-pill {{ if .Active }}active{{ end }}">
          <span class="status-dot status-dot-{{ .Class }}" aria-hidden="true"></span>
          <span>{{ .Label }}</span>
          {{- if .Threshold }}
          <span class="status-pill-hint">{{ .Threshold }}</span>
          {{- end }}
          <span class="status-pill-count">{{ .Count }}</span>
        </a>
        {{- end }}
      </div>
      {{- end }}
    </section>

    <!-- 2 & 3. Evals Controls and Table -->
    <section class="card" id="evals">
      <div class="controls-stack">
        {{- if .EvalSetFilters }}
        <div class="filter-row" aria-label="EvalSet filters">
          <span class="filter-row-label">EvalSet</span>
          {{- range .EvalSetFilters }}
          <a href="{{ .Link }}" class="filter-chip {{ if .Active }}active{{ end }}">
            <span class="{{ if .Name }}mono{{ end }}">{{ .Label }}</span>
            <span class="filter-chip-meta">({{ .Count }}{{ if .HasScore }} · {{ .ScorePercent }}{{ end }})</span>
          </a>
          {{- end }}
          {{- if .EvalSetCompareLink }}
          <a href="{{ .EvalSetCompareLink }}" class="filter-chip" style="border-style:dashed">Compare evalSets →</a>
          {{- end }}
        </div>
        {{- end }}

        {{- if .SuiteFilters }}
        <div class="filter-row" aria-label="Suite filters">
          <span class="filter-row-label">Suite</span>
          {{- range .SuiteFilters }}
          <a href="{{ .Link }}" class="filter-chip {{ if .Active }}active{{ end }}">
            <span class="{{ if .Name }}mono{{ end }}">{{ .Label }}</span>
            <span class="filter-chip-meta">({{ .Count }}{{ if .HasScore }} · {{ .ScorePercent }}{{ end }})</span>
          </a>
          {{- end }}
        </div>
        {{- end }}

        <div class="controls-toolbar">
          {{- if .StatusFilters }}
          <div class="filter-row" aria-label="Status filters">
            {{- range .StatusFilters }}
            <a href="{{ .Link }}" class="filter-chip {{ if .Active }}active{{ end }}">
              <span>{{ .Label }}</span>
              <span class="filter-chip-meta">({{ .Count }})</span>
            </a>
            {{- end }}
          </div>
          {{- else }}
          <div></div>
          {{- end }}

          <div class="toolbar-right">
            <form method="GET" action="{{ .SearchAction }}" class="search-form">
              {{- if .LinkNamespace }}<input type="hidden" name="namespace" value="{{ .LinkNamespace }}">{{- end }}
              {{- if .ExplicitBranch }}<input type="hidden" name="branch" value="{{ .ExplicitBranch }}">{{- end }}
              {{- if .ExplicitModel }}<input type="hidden" name="model" value="{{ .ExplicitModel }}">{{- end }}
              {{- if .Cohort }}<input type="hidden" name="cohort" value="{{ .Cohort }}">{{- end }}
              {{- if .ActiveEvalSet }}<input type="hidden" name="evalSet" value="{{ .ActiveEvalSet }}">{{- end }}
              {{- if .ActiveSuite }}<input type="hidden" name="suite" value="{{ .ActiveSuite }}">{{- end }}
              {{- if and (not .IsModelComparison) (ne .ActiveStatus "all") }}<input type="hidden" name="status" value="{{ .ActiveStatus }}">{{- end }}
              {{- if ne .ActiveSort "score_asc" }}<input type="hidden" name="sort" value="{{ .ActiveSort }}">{{- end }}
              <input type="search" name="q" value="{{ .SearchQuery }}" placeholder="Filter evals…" class="search-input" aria-label="Filter evals by ID">
              {{- if .SearchQuery }}
              <a href="{{ .ClearSearchLink }}" style="font-size:12px;color:var(--muted)">Clear</a>
              {{- end }}
            </form>

            <div class="sort-group" aria-label="Sort order">
              {{- range .SortOptions }}
              <a href="{{ .Link }}" class="sort-option {{ if .Active }}active{{ end }}">{{ .Label }}</a>
              {{- end }}
            </div>
          </div>
        </div>

        <div class="results-summary">
          <span>
            {{- if .HasActiveFilters }}
            Showing <strong style="color:var(--ink)">{{ .ShowingCount }}</strong> of {{ .TrackedEvalsCount }} {{ if eq .TrackedEvalsCount 1 }}eval{{ else }}evals{{ end }}
            {{- else }}
            <strong style="color:var(--ink)">{{ .TrackedEvalsCount }}</strong> {{ if eq .TrackedEvalsCount 1 }}eval{{ else }}evals{{ end }}
            {{- end }}
          </span>
          {{- if .HasActiveFilters }}
          <a href="{{ .ResetFiltersLink }}" style="font-size:12px">Reset filters</a>
          {{- end }}
        </div>
      </div>

      {{- if eq .ShowingCount 0 }}
      <div class="card-body">
        <div class="empty-state">
          <p>No evals match the current filters. <a href="{{ .ResetFiltersLink }}">Reset filters</a></p>
        </div>
      </div>
      {{- else if .IsModelComparison }}
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Eval</th>
              {{- range .ComparisonModels }}
              <th>
                <a href="{{ .FilterLink }}" class="model-col-header mono">
                  <svg width="8" height="8" aria-hidden="true"><rect width="8" height="8" rx="2" fill="{{ .Color }}"/></svg>
                  <span>{{ .Name }}</span>
                </a>
              </th>
              {{- end }}
              {{- if .HasModelPairDelta }}
              <th title="{{ .PairDeltaTooltip }}">Δ (95% CI)<span class="th-sub mono">{{ .PairDeltaLabel }}</span></th>
              {{- end }}
            </tr>
          </thead>
          <tbody>
            {{- range .Evals }}
            <tr class="eval-row">
              <td>
                <div class="eval-id-cell">
                  {{- if .EvalLink }}
                  <a href="{{ .EvalLink }}" class="mono eval-id-link">{{ .ID }}</a>
                  {{- else if .SuiteLink }}
                  <a href="{{ .SuiteLink }}" class="mono eval-id-link">{{ .ID }}</a>
                  {{- else }}
                  <span class="mono eval-id-link">{{ .ID }}</span>
                  {{- end }}
                  {{- if .EvalSet }}
                  <a href="{{ .EvalSetFilterLink }}" class="evalset-badge">{{ .EvalSet }}</a>
                  {{- end }}
                  {{- if .ExpectedFail }}
                  <span class="chip warn" style="font-size:11px;padding:1px 7px" title="Declared expectedFail: true in .evals/list; excluded from headline pass rate">expected fail</span>
                  {{- end }}
                </div>
              </td>
              {{- range .ModelCells }}
              <td>
                {{- if .HasScore }}
                <a href="{{ .EvalLink }}" class="model-cell-link">
                  <div class="score-cell">
                    <div class="score-bar-track" aria-hidden="true">
                      <div class="score-bar-fill score-bar-{{ .ScoreClass }}" style="width:{{ printf "%.1f" .ScoreWidthPercent }}%"></div>
                    </div>
                    <span class="score-value score-{{ .ScoreClass }}">{{ .ScorePercent }}</span>
                    <span class="score-ci">{{ .CIPercent }}</span>
                    <span class="score-n">n={{ .Samples }}</span>
                    {{- if .HasCost }}
                    <span class="eval-cost-inline"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>· {{ .CostStr }}</span>
                    {{- end }}
                  </div>
                </a>
                {{- else if .IsErrored }}
                <span class="chip bad"{{ if .ErrorMessage }} title="{{ .ErrorMessage }}"{{ end }}>Errored</span>
                {{- if .HasCost }}
                <span class="eval-cost-inline" style="margin-left:6px"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ .CostStr }}</span>
                {{- end }}
                {{- else }}
                <span style="color:var(--muted)">—</span>
                {{- end }}
              </td>
              {{- end }}
              {{- if $.HasModelPairDelta }}
              <td>
                {{- if .HasDelta }}
                <span class="chip {{ .DeltaClass }}">{{ .DeltaStr }}</span>
                {{- else }}
                <span style="color:var(--muted)">—</span>
                {{- end }}
              </td>
              {{- end }}
            </tr>
            {{- end }}
          </tbody>
        </table>
      </div>
      {{- else }}
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Eval</th>
              <th>Estimated Score</th>
              <th>Δ vs prev</th>
              <th>Trend</th>
              <th style="text-align:right">Duration</th>
              {{- if .HasEvalCost }}
              <th style="text-align:right">Cost</th>
              {{- end }}
            </tr>
          </thead>
          <tbody>
            {{- range .Evals }}
            <tr class="eval-row">
              <td>
                <div class="eval-id-cell">
                  {{- if .EvalLink }}
                  <a href="{{ .EvalLink }}" class="mono eval-id-link">{{ .ID }}</a>
                  {{- else if .SuiteLink }}
                  <a href="{{ .SuiteLink }}" class="mono eval-id-link">{{ .ID }}</a>
                  {{- else }}
                  <span class="mono eval-id-link">{{ .ID }}</span>
                  {{- end }}
                  {{- if .EvalSet }}
                  <a href="{{ .EvalSetFilterLink }}" class="evalset-badge">{{ .EvalSet }}</a>
                  {{- end }}
                  {{- if .ExpectedFail }}
                  <span class="chip warn" style="font-size:11px;padding:1px 7px" title="Declared expectedFail: true in .evals/list; excluded from headline pass rate">expected fail</span>
                  {{- end }}
                  {{- if .IsErrored }}
                  <span class="chip bad">Errored</span>
                  {{- if .ErrorMessage }}
                  <span class="eval-error-detail" title="{{ .ErrorMessage }}">{{ .ErrorMessage }}</span>
                  {{- end }}
                  {{- end }}
                </div>
              </td>
              <td>
                {{- if .HasScore }}
                <div class="score-cell">
                  <div class="score-bar-track" aria-hidden="true">
                    <div class="score-bar-fill score-bar-{{ .ScoreClass }}" style="width:{{ printf "%.1f" .ScoreWidthPercent }}%"></div>
                  </div>
                  <span class="score-value score-{{ .ScoreClass }}">{{ .ScorePercent }}</span>
                  <span class="score-ci">{{ .CIPercent }}</span>
                  <span class="score-n">n={{ .Samples }}</span>
                </div>
                {{- else }}
                <span style="color:var(--muted)">—</span>
                {{- end }}
              </td>
              <td>
                {{- if .HasDelta }}
                <span class="chip {{ .DeltaClass }}">{{ .DeltaStr }}</span>
                {{- else }}
                <span style="color:var(--muted)">—</span>
                {{- end }}
              </td>
              <td>
                {{- if .Sparkline.HasPoints }}
                <svg viewBox="{{ .Sparkline.ViewBox }}" width="120" height="28" class="sparkline-svg">
                  {{- range .Sparkline.Polygons }}
                  <polygon points="{{ . }}" fill="var(--indigo)" fill-opacity="0.15" stroke="none"/>
                  {{- end }}
                  {{- range .Sparkline.Polylines }}
                  <polyline points="{{ .Points }}" fill="none" stroke="{{ .Stroke }}" stroke-width="1.5"/>
                  {{- end }}
                  {{- range .Sparkline.Circles }}
                  {{ if .Title }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="var(--indigo)"><title>{{ .Title }}</title></circle>{{ else }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="var(--indigo)"/>{{ end }}
                  {{- end }}
                  {{- range .Sparkline.Ticks }}
                  <line x1="{{ .X1 }}" y1="{{ .Y1 }}" x2="{{ .X2 }}" y2="{{ .Y2 }}" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="1.5" stroke-linecap="round" class="obs-tick"/>
                  {{- end }}
                </svg>
                {{- else }}
                <span style="color:var(--muted)">—</span>
                {{- end }}
              </td>
              <td class="num mono" style="color:var(--muted);white-space:nowrap">{{ .DurationStr }}</td>
              {{- if $.HasEvalCost }}
              <td class="num mono" style="color:var(--muted);white-space:nowrap"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ .CostStr }}</td>
              {{- end }}
            </tr>
            {{- end }}
          </tbody>
        </table>
      </div>
      {{- end }}

      <div style="padding:14px 24px;border-top:1px solid var(--line);font-size:12px;color:var(--muted);line-height:1.5">
        {{- if .IsModelComparison }}
        Estimated scores reflect each model's latest completed baseline observations on <code class="mono">{{ .Branch }}</code> without pooling across models, using <code class="mono">MeanScore</code> when recorded and falling back to pass rate (<code class="mono">Successes / Samples</code>), with 95% Wilson confidence intervals.{{- if .HasEvalCost }} Per-eval cost shows the median recorded cost across baseline executions.{{- end }}
        {{- else }}
        Estimated scores reflect each eval's latest completed baseline observations{{ if .Model }} for <code class="mono">{{ .Model }}</code>{{ end }} on <code class="mono">{{ .Branch }}</code>, using <code class="mono">MeanScore</code> when recorded and falling back to pass rate (<code class="mono">Successes / Samples</code>), with 95% Wilson confidence intervals. Overall score pools samples across tracked evals.{{- if .HasEvalCost }} Per-eval cost shows the median recorded cost across baseline executions.{{- end }}
        {{- end }}
      </div>
    </section>
    {{- end }}
  </main>
  {{- if .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>
`

const runsListTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Runs · eval-runner</title>
  <style>` + baseCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">Runs</h1>
        <span style="font-size:13px;color:var(--muted)">{{ .TotalCount }} total</span>
      </div>
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Run</th>
              <th>Phase</th>
              <th>Evals</th>
              <th>Samples</th>
              <th>Rates</th>
              {{- if .HasCost }}
              <th style="text-align:right">Cost</th>
              {{- end }}
              <th>Commit</th>
              <th>Age</th>
            </tr>
          </thead>
          <tbody>
            {{- $hasCost := .HasCost }}
            {{ range .Runs }}
            <tr>
              <td><a href="{{ .Link }}" class="mono" style="font-weight:600">{{ .Name }}</a></td>
              <td><span class="chip {{ .PhaseChip }}"><span class="dot"></span>{{ .Phase }}</span></td>
              <td class="num">{{ .Evals }}</td>
              <td class="num">{{ if .SampleRange }}{{ .SampleRange }}{{ else }}{{ .Samples }}{{ end }}</td>
              <td class="mono" style="font-size:13px">{{ if .Rates }}{{ .Rates }}{{ else }}—{{ end }}</td>
              {{- if $hasCost }}
              <td class="num mono" style="font-size:13px;white-space:nowrap{{ if not .HasCost }};color:var(--muted){{ end }}"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ if .HasCost }}{{ .CostStr }}{{ else }}—{{ end }}</td>
              {{- end }}
              <td><span class="mono" style="font-size:13px">{{ if .Commit }}{{ .Commit }}{{ else }}—{{ end }}</span></td>
              <td style="color:var(--muted);font-size:13px">{{ .Age }}</td>
            </tr>
            {{ else }}
            <tr>
              <td colspan="{{ if .HasCost }}8{{ else }}7{{ end }}" class="empty-state">No Runs found.</td>
            </tr>
            {{ end }}
          </tbody>
        </table>
      </div>
      {{ if or .HasPrev .HasMore }}
      <div class="pagination" style="padding:14px 24px;border-top:1px solid var(--line);display:flex;justify-content:space-between;align-items:center;font-size:13px">
        <div>
          {{ if .HasPrev }}<a href="{{ .PrevLink }}">← Previous</a>{{ end }}
        </div>
        <div style="color:var(--muted)">{{ .ShowingRange }}</div>
        <div>
          {{ if .HasMore }}<a href="{{ .NextLink }}">More →</a>{{ end }}
        </div>
      </div>
      {{ end }}
    </div>
  </main>
</body>
</html>
`

const runDetailCSS = `
.trend { font-size: 12px; font-weight: 600; margin-left: 6px; white-space: nowrap; }
.trend.good { color: var(--good); }
.trend.bad { color: var(--bad); }
`

const runDetailTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .Name }} · Run · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  {{- if eq .Phase "Running" }}
  <meta http-equiv="refresh" content="15">
  {{- end }}
  <style>` + baseCSS + runDetailCSS + copyMarkdownCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">
          <span class="mono">{{ .Name }}</span>
          <span class="chip {{ .PhaseChip }}"><span class="dot"></span>{{ .Phase }}</span>{{- if gt .TotalErrorSamples 0 }}
          <span class="chip bad"><span class="dot"></span>{{ .TotalErrorSamples }} {{ if eq .TotalErrorSamples 1 }}sample error{{ else }}sample errors{{ end }}</span>{{- end }}
        </h1>
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;font-size:13px;color:var(--muted)">{{- if .MarkdownLink }}{{ template "copy_markdown_button" .MarkdownLink }}<span><a href="{{ .MarkdownLink }}">Markdown</a> · <a href="{{ if .Repo.Host }}{{ repoLink .Repo "/runs" .LinkNamespace }}{{ else }}/runs{{ end }}">← Back to Runs</a></span>{{ else }}<a href="{{ if .Repo.Host }}{{ repoLink .Repo "/runs" .LinkNamespace }}{{ else }}/runs{{ end }}">← Back to Runs</a>{{ end }}</div>
      </div>
      <div class="card-body">
        <div class="meta-grid">
          <div class="meta-tile">
            <div class="label">Repository</div>
            <div class="value">{{ if .RepoURL }}{{ .RepoURL }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Commit</div>
            <div class="value mono">{{ if .CommitShort }}{{ .CommitShort }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Model</div>
            <div class="value mono">{{ if .Model }}{{ .Model }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Age</div>
            <div class="value">{{ .Age }}</div>
          </div>
        </div>

        <div class="meta-grid">
          <div class="meta-tile">
            <div class="label">Evals</div>
            <div class="value">{{ if .EvalsSummary }}{{ .EvalsSummary }}{{ else }}0/0{{ end }} ({{ .EvalsCompleted }} ok, {{ .EvalsFailed }} fail)</div>
          </div>
          <div class="meta-tile">
            <div class="label">Total Samples</div>
            <div class="value num">{{ .TotalSamples }}{{ if .SampleRange }} <span style="font-size:13px;font-weight:normal;color:var(--muted)">({{ .SampleRange }})</span>{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Mean Success Rate</div>
            <div class="value">{{ if .MeanSuccessRate }}{{ .MeanSuccessRate }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Artifacts</div>
            <div class="value mono" style="font-size:12px">{{ if .ArtifactsPrefix }}{{ if .ArtifactsURL }}<a class="log-path mono" href="{{ .ArtifactsURL }}" target="_blank" rel="noopener noreferrer" title="{{ .ArtifactsPrefix }}">{{ .ArtifactsPrefix }}</a>{{ else }}<span class="log-path" title="{{ .ArtifactsPrefix }}">{{ .ArtifactsPrefix }}</span>{{ end }}{{ else }}—{{ end }}</div>
          </div>{{- if .ManifestPath }}
          <div class="meta-tile">
            <div class="label">Manifest</div>
            <div class="value mono" style="font-size:12px">{{- if .ManifestLink }}<a class="log-path mono" href="{{ .ManifestLink }}" title="{{ .ManifestPath }}">manifest.json</a>{{- if .RawManifestLink }} <a href="{{ .RawManifestLink }}" style="font-size:12px;margin-left:6px">raw</a>{{- end }}{{- else }}<span class="log-path" title="{{ .ManifestPath }}">manifest.json</span>{{- if .ManifestUnavailable }} <span style="font-size:11px;font-weight:normal;color:var(--muted)">(artifact storage unavailable)</span>{{- end }}{{- end }}</div>
          </div>{{- end }}
        </div>

        {{- with .SuiteEstimate }}{{ template "suite_estimate_banner" . }}{{- end }}

        {{ if or .TotalCost .TokensSummary .LatencySummary }}
        <div class="meta-grid">
          <div class="meta-tile">
            <div class="label">Total Cost</div>
            <div class="value num">{{ if .TotalCost }}{{ .TotalCost }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Tokens Consumed</div>
            <div class="value num">{{ if .TokensSummary }}{{ .TokensSummary }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Latency (mean of per-eval p50 / p95)</div>
            <div class="value num">{{ if .LatencySummary }}{{ .LatencySummary }}{{ else }}—{{ end }}</div>
          </div>
        </div>
        {{ end }}

        {{ if .Message }}
        <div class="msg-alert"><b>Message:</b> {{ .Message }}</div>
        {{ end }}{{- if gt .TotalErrorSamples 0 }}
        <div class="msg-alert"><b>Sample errors:</b> {{ .TotalErrorSamples }} {{ if eq .TotalErrorSamples 1 }}sample{{ else }}samples{{ end }} errored across {{ .ErrorEvals }} {{ if eq .ErrorEvals 1 }}eval{{ else }}evals{{ end }}.</div>{{- end }}

        <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;margin:24px 0 12px;gap:12px">
          <h2 style="font-size:17px;font-weight:600;margin:0">Evals</h2>
          <div class="metric-filter-bar" style="margin:0">
            <span class="filter-label">View:</span>
            <a href="{{ metricLink .LinkNamespace "all" .SelectedEvalSet }}" class="filter-chip {{ if or (eq .Metric "all") (eq .Metric "") }}active{{ end }}">All Metrics</a>
            <a href="{{ metricLink .LinkNamespace "rate" .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "rate" }}active{{ end }}">Accuracy / Rate</a>
            <a href="{{ metricLink .LinkNamespace "latency" .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "latency" }}active{{ end }}">Latency (p50/p95)</a>
            <a href="{{ metricLink .LinkNamespace "tokens" .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "tokens" }}active{{ end }}">Tokens</a>
            <a href="{{ metricLink .LinkNamespace "cost" .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "cost" }}active{{ end }}">Cost ($ USD)</a>
          </div>
        </div>
        {{- if .EvalSetFilters }}{{ template "evalset_filter_bar" .EvalSetFilters }}{{- end }}
        <div style="overflow-x:auto">
          <table class="ci">
            <thead>
              <tr>
                <th>eval</th>
                <th>phase</th>
                {{ if or (eq .Metric "all") (eq .Metric "") (eq .Metric "rate") }}
                <th>rate</th>
                <th colspan="2">95% CI (0-1 axis)</th>
                {{ end }}
                {{ if or (eq .Metric "all") (eq .Metric "") (eq .Metric "latency") }}
                <th>latency (p50/p95)</th>
                {{ end }}
                {{ if or (eq .Metric "all") (eq .Metric "") (eq .Metric "tokens") }}
                <th>tokens</th>
                {{ if eq .Metric "tokens" }}
                <th>input</th>
                <th>output</th>
                <th>reasoning</th>
                <th>cached</th>
                {{ end }}
                {{ end }}
                {{ if or (eq .Metric "all") (eq .Metric "") (eq .Metric "cost") }}
                <th>cost</th>
                {{ end }}
                <th>n</th>
                {{ if or (eq .Metric "all") (eq .Metric "") (eq .Metric "rate") }}
                <th>method</th>
                {{ end }}
                <th>log path</th>
              </tr>
            </thead>
            <tbody>
              {{ range .Evals }}
              <tr>
                <td class="mono" style="font-weight:600">
                  {{- if .SamplesLink }}
                  <a href="{{ .SamplesLink }}">{{ .ID }}</a>
                  {{- else }}
                  {{- .ID }}
                  {{- if .ArtifactsUnavailable }} <span style="font-size:11px;font-weight:normal;color:var(--muted)">(artifacts unavailable)</span>{{ end }}
                  {{- end }}
                </td>
                <td><span class="chip {{ .PhaseChip }}"><span class="dot"></span>{{ .Phase }}</span>{{- if gt .ErrorSamples 0 }} <span class="chip bad" title="{{ .ErrorSummary }}"><span class="dot"></span>{{ .ErrorSamples }} {{ if eq .ErrorSamples 1 }}err{{ else }}errs{{ end }}</span>{{- end }}</td>
                {{ if or (eq $.Metric "all") (eq $.Metric "") (eq $.Metric "rate") }}
                <td class="num" style="white-space:nowrap">{{ .RateStr }}{{ if .TrendText }} <span class="trend {{ .TrendClass }}"{{ if .TrendTitle }} title="{{ .TrendTitle }}"{{ end }}>{{ .TrendText }}</span>{{ end }}</td>
                <td class="num" style="font-size:13px">{{ if .HasCI }}{{ .CILabel }}{{ else }}—{{ end }}</td>
                <td>
                  {{ if .HasCI }}
                  <div class="cibar-01" title="Rate: {{ .RateStr }} {{ .CILabel }}">
                    <div class="axis"></div>
                    <div class="tick-0"></div>
                    <div class="tick-50"></div>
                    <div class="tick-100"></div>
                    <div class="range" style="left:{{ printf "%.1f" .CILeftPx }}px; width:{{ printf "%.1f" .CIWidthPx }}px"></div>
                    <div class="pt" style="left:{{ printf "%.1f" .CIDotPx }}px"></div>
                  </div>
                  {{ else if eq .Phase "Running" }}
                  <div class="progress-container">
                    <div class="progress-bar" title="{{ .ProgressText }}">
                      <div class="progress-fill" style="width:{{ printf "%.1f" .ProgressPct }}%"></div>
                    </div>
                    <span class="progress-text">{{ .ProgressText }}</span>
                  </div>
                  {{ else }}
                  <span style="color:var(--muted)">—</span>
                  {{ end }}
                </td>
                {{ end }}
                {{ if or (eq $.Metric "all") (eq $.Metric "") (eq $.Metric "latency") }}
                <td class="num mono">{{ .LatencyStr }}</td>
                {{ end }}
                {{ if or (eq $.Metric "all") (eq $.Metric "") (eq $.Metric "tokens") }}
                <td class="num mono">{{ .TokensStr }}</td>
                {{ if eq $.Metric "tokens" }}
                <td class="num mono">{{ .InputTokens }}</td>
                <td class="num mono">{{ .OutputTokens }}</td>
                <td class="num mono">{{ .ReasoningStr }}</td>
                <td class="num mono">{{ .CacheReadStr }}</td>
                {{ end }}
                {{ end }}
                {{ if or (eq $.Metric "all") (eq $.Metric "") (eq $.Metric "cost") }}
                <td class="num mono"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ .CostStr }}</td>
                {{ end }}
                <td class="num">{{ if gt .Samples 0 }}{{ .Successes }}/{{ .Samples }}{{ if .SampleRange }} <span style="font-size:11px;color:var(--muted)">({{ .SampleRange }})</span>{{ end }}{{ else }}—{{ end }}</td>
                {{ if or (eq $.Metric "all") (eq $.Metric "") (eq $.Metric "rate") }}
                <td class="mono" style="font-size:13px">{{ if .Method }}{{ .Method }}{{ else }}—{{ end }}</td>
                {{ end }}
                <td>
                  {{ if .LogPath }}
                  {{ if .SamplesLink }}
                  <a href="{{ .SamplesLink }}" class="log-path mono" title="{{ .LogPath }}">{{ logLabel .LogPath }}</a>
                  {{ else }}
                  <span class="log-path mono" title="{{ .LogPath }}">{{ logLabel .LogPath }}</span>
                  {{ end }}
                  {{ if .LogURL }}<a href="{{ .LogURL }}" target="_blank" rel="noopener noreferrer" title="open in Cloud Storage" style="margin-left:4px">&#8599;</a>{{ end }}
                  {{ else if gt .ArtifactCount 0 }}
                  {{ if .SamplesLink }}
                  <a href="{{ .SamplesLink }}#logs-artifacts" class="log-path mono">{{ .ArtifactCount }} {{ if eq .ArtifactCount 1 }}log{{ else }}logs{{ end }}</a>
                  {{ else }}
                  <span class="log-path mono">{{ .ArtifactCount }} {{ if eq .ArtifactCount 1 }}log{{ else }}logs{{ end }}</span>
                  {{ end }}
                  {{ else }}
                  <span style="color:var(--muted)">—</span>
                  {{ end }}
                </td>
              </tr>
              {{ if or .Message .ErrorSummary }}
              <tr>
                <td colspan="12" style="padding-top:0;padding-bottom:12px;color:var(--muted);font-size:12px">
                  {{- if .Message }}
                  <div><b>Detail:</b> {{ .Message }}</div>
                  {{- end }}
                  {{- if .ErrorSummary }}
                  <div style="color:var(--bad)"><b>Error:</b> <span class="mono">{{ .ErrorSummary }}</span></div>
                  {{- end }}
                </td>
              </tr>
              {{ end }}
              {{ else }}
              <tr>
                <td colspan="8" class="empty-state">No eval executions recorded for this run.</td>
              </tr>
              {{ end }}
            </tbody>
          </table>
        </div>
      </div>
      <div class="card-footer">
        <span>{{ .ArtifactFooter }}</span>
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
  {{- if .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>
`

const comparisonsListTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Comparisons · eval-runner</title>
  <style>` + baseCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">Comparisons</h1>
        <div style="display:flex;align-items:center;gap:16px;flex-wrap:wrap">
          {{- if .ShowKindFilter }}
          <div class="metric-filter-bar" style="margin:0">
            <span class="filter-label">Show:</span>
            <a href="{{ .KindAllLink }}" class="filter-chip {{ if eq .Kind "" }}active{{ end }}">All</a>
            <a href="{{ .KindBaselineLink }}" class="filter-chip {{ if eq .Kind "baseline" }}active{{ end }}">vs baseline</a>
            <a href="{{ .KindPreviousLink }}" class="filter-chip {{ if eq .Kind "previous" }}active{{ end }}">vs previous</a>
          </div>
          {{- end }}
          <span style="font-size:13px;color:var(--muted)">{{ .TotalCount }} total</span>
        </div>
      </div>
      {{- if .ShowGroups }}
      {{- if .ShowFlat }}
      <h2 class="section-title">By candidate run</h2>
      {{- end }}
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Candidate Run</th>
              <th>Candidate Created</th>
              {{- if .ShowBaselineColumn }}
              <th>vs baseline</th>
              {{- end }}
              {{- if .ShowPreviousColumn }}
              <th>vs previous</th>
              {{- end }}
            </tr>
          </thead>
          <tbody>
            {{- range .Groups }}
            <tr>
              <td class="cell-top">
                <a href="{{ .CandidateLink }}" class="mono" style="font-weight:600">{{ .CandidateRun }}</a>
                {{- if .CandidateModel }}
                <div class="cmp-meta mono" style="margin-top:2px">{{ .CandidateModel }}</div>
                {{- end }}
              </td>
              <td class="cell-top ts">{{ .Created }}</td>
              {{- if $.ShowBaselineColumn }}
              <td class="cmp-cell">{{ template "comparison_cell" .VsBaseline }}</td>
              {{- end }}
              {{- if $.ShowPreviousColumn }}
              <td class="cmp-cell">{{ template "comparison_cell" .VsPrevious }}</td>
              {{- end }}
            </tr>
            {{- else }}
            <tr>
              <td colspan="4" class="empty-state">No Comparisons with label {{ $.KindLabelKey }}=true.</td>
            </tr>
            {{- end }}
          </tbody>
        </table>
      </div>
      {{- end }}
      {{- if .ShowFlat }}
      {{- if .ShowGroups }}
      <h2 class="section-title">Other comparisons</h2>
      {{- end }}
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Comparison</th>
              <th>Verdict</th>
              <th>P(imp)</th>
              <th>Run deltas</th>
              <th>Evals</th>
              <th>Baseline Run</th>
              <th>Candidate Run</th>
              <th>Completed</th>
              <th>Age</th>
            </tr>
          </thead>
          <tbody>
            {{ range .Comparisons }}
            <tr>
              <td>
                <a href="{{ .Link }}" class="mono" style="font-weight:600">{{ .Name }}</a>
                {{- if .ModelsDiffer }}
                <div class="cmp-meta mono" style="margin-top:2px;color:var(--ink-2)">{{ .BaselineModel }} → {{ .CandidateModel }}</div>
                {{- end }}
              </td>
              <td><span class="chip {{ .VerdictChip }}"><span class="dot"></span>{{ .Verdict }}</span>{{ if .Reason }}<div class="reason-line" title="{{ .ReasonFull }}">{{ .Reason }}</div>{{ end }}</td>
              <td class="num">{{ .PImprovement }}</td>
              <td class="delta-cell">{{ template "delta_strip" .Deltas }}</td>
              <td class="num">{{ .Evals }}</td>
              <td>
                <a href="{{ runLink $.Repo .BaselineRun $.LinkNamespace .Namespace }}" class="mono" style="font-size:13px">{{ .BaselineRun }}</a>
                {{- if .BaselineModel }}
                <div class="cmp-meta mono">{{ .BaselineModel }}</div>
                {{- end }}
              </td>
              <td>
                <a href="{{ runLink $.Repo .CandidateRun $.LinkNamespace .Namespace }}" class="mono" style="font-size:13px">{{ .CandidateRun }}</a>
                {{- if .CandidateModel }}
                <div class="cmp-meta mono">{{ .CandidateModel }}</div>
                {{- end }}
              </td>
              <td class="ts">{{ .Completed }}</td>
              <td style="color:var(--muted);font-size:13px">{{ .Age }}</td>
            </tr>
            {{ else }}
            <tr>
              <td colspan="9" class="empty-state">No Comparisons found.</td>
            </tr>
            {{ end }}
          </tbody>
        </table>
      </div>
      {{- end }}
      {{ if or .HasPrev .HasMore }}
      <div class="pagination" style="padding:14px 24px;border-top:1px solid var(--line);display:flex;justify-content:space-between;align-items:center;font-size:13px">
        <div>
          {{ if .HasPrev }}<a href="{{ .PrevLink }}">← Previous</a>{{ end }}
        </div>
        <div style="color:var(--muted)">{{ .ShowingRange }}</div>
        <div>
          {{ if .HasMore }}<a href="{{ .NextLink }}">More →</a>{{ end }}
        </div>
      </div>
      {{ end }}
    </div>
  </main>
</body>
</html>
`

// reasonCSS styles the structured Reason panel on the Comparison detail page.
const reasonCSS = `
.reason-panel .reason-headline { font-size: 15px; font-weight: 600; color: var(--ink); line-height: 1.4; }
.reason-panel .reason-block { margin-top: 10px; }
.reason-panel .reason-block-heading { font-size: 12px; font-weight: 600; color: var(--ink-2); margin: 8px 0 2px; }
.reason-panel .reason-para { margin: 0; line-height: 1.5; }
.reason-panel .reason-list { margin: 2px 0 0; padding-left: 20px; line-height: 1.5; }
.reason-panel a { overflow-wrap: anywhere; }
`

// evidenceSummaryCSS styles the PR Evidence Summary card above the Comparison verdict.
const evidenceSummaryCSS = `
.chip.indigo { background: var(--indigo-soft); color: var(--indigo); }
.evidence-card { border: 1px solid var(--line); border-radius: 10px; background: var(--canvas); padding: 16px 18px; margin-bottom: 18px; }
.evidence-header { display: flex; align-items: center; justify-content: space-between; flex-wrap: wrap; gap: 10px; margin-bottom: 14px; }
.evidence-title { font-size: 15px; font-weight: 600; color: var(--ink); }
.evidence-section { margin-bottom: 14px; }
.evidence-label { font-size: 11px; font-weight: 600; color: var(--muted); text-transform: uppercase; letter-spacing: 0.05em; margin-bottom: 6px; }
.evidence-table { background: var(--surface); border: 1px solid var(--line); border-radius: 8px; font-size: 14px; }
.evidence-table th, .evidence-table td { padding: 8px 12px; }
.evidence-muted { font-size: 13px; color: var(--muted); }
.evidence-note { margin-top: 8px; font-size: 12px; color: var(--muted); display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.evidence-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap: 12px; }
.evidence-tile { background: var(--surface); border: 1px solid var(--line); border-radius: 8px; padding: 10px 14px; }
.evidence-tile .delta-strip { font-size: 13px; gap: 4px 16px; margin: 2px 0 0; }
`

// evidenceSummaryTemplate renders the PR Evidence Summary card above the comparison verdict.
const evidenceSummaryTemplate = `{{ define "evidence_summary" }}
{{- with .EvidenceSummary }}
        <section class="evidence-card" aria-label="PR Evidence Summary">
          <div class="evidence-header">
            <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
              <strong class="evidence-title">PR Evidence Summary</strong>
              <span class="chip {{ .HeadlineChip }}"><span class="dot"></span>{{ .Headline }}</span>
            </div>
            {{- if $.MarkdownLink }}
            {{ template "copy_markdown_button" $.MarkdownLink }}
            {{- end }}
          </div>

          <div class="evidence-section">
            <div class="evidence-label">Targeted, New, &amp; Changed Evals</div>
            {{- if .TargetedEvals }}
            <div style="overflow-x:auto">
              <table class="ci evidence-table">
                <thead>
                  <tr>
                    <th>Eval</th>
                    <th>Signal</th>
                    <th>Rate / Δ</th>
                    <th>Samples</th>
                    <th>Latency</th>
                    <th>Cost</th>
                  </tr>
                </thead>
                <tbody>
                  {{- range .TargetedEvals }}
                  <tr>
                    <td class="mono" style="font-weight:600">{{ .ID }}</td>
                    <td>
                      {{- range .Reasons }}
                      <span class="chip {{ evidenceReasonChipClass . }}"><span class="dot"></span>{{ . }}</span>
                      {{- end }}
                    </td>
                    <td class="num">
                      {{- if .CandidateOnly }}
                        {{- if .CandSamplesLink }}<a href="{{ .CandSamplesLink }}">{{ .CandRate }}</a>{{ else }}{{ .CandRate }}{{ end }} <span style="font-size:12px;color:var(--muted)">(new)</span>
                      {{- else if .RedToGreen }}
                        {{- $base := .BaseRatePercent }}{{ if not $base }}{{ $base = .BaseRate }}{{ end }}
                        {{- $cand := .CandidateRatePercent }}{{ if not $cand }}{{ $cand = .CandRate }}{{ end }}
                        {{- if .BaseSamplesLink }}<a href="{{ .BaseSamplesLink }}">{{ $base }}</a>{{ else }}{{ $base }}{{ end }} → {{ if .CandSamplesLink }}<a href="{{ .CandSamplesLink }}">{{ $cand }}</a>{{ else }}{{ $cand }}{{ end }}{{ if and .Delta (ne .Delta "—") }} <span style="color:var(--muted)">({{ .Delta }})</span>{{ end }}
                      {{- else }}
                        {{- if .BaseSamplesLink }}<a href="{{ .BaseSamplesLink }}">{{ .BaseRate }}</a>{{ else }}{{ .BaseRate }}{{ end }} → {{ if .CandSamplesLink }}<a href="{{ .CandSamplesLink }}">{{ .CandRate }}</a>{{ else }}{{ .CandRate }}{{ end }}{{ if and .Delta (ne .Delta "—") }} <span style="color:var(--muted)">({{ .Delta }})</span>{{ end }}
                      {{- end }}
                    </td>
                    <td class="num">{{ if gt .SamplesRun 0 }}{{ .SamplesRun }}{{ else if gt .Pairs 0 }}{{ .Pairs }}{{ else }}—{{ end }}</td>
                    <td class="num" style="font-size:13px">{{ if .Latency }}{{ .Latency }}{{ else }}—{{ end }}</td>
                    <td class="num" style="font-size:13px"{{ if .CandCostTooltip }} title="{{ .CandCostTooltip }}"{{ else if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ if .CandCostStr }}{{ .CandCostStr }}{{ else if .CostStr }}{{ .CostStr }}{{ else }}—{{ end }}</td>
                  </tr>
                  {{- end }}
                </tbody>
              </table>
            </div>
            {{- else }}
            <div class="evidence-muted">No new, PR-matched, improved, or regressed evals spotlighted.</div>
            {{- end }}
            {{- if gt .UnrunNewEvalsCount 0 }}
            <div class="evidence-note"><span class="chip warn" style="font-size:11px;padding:1px 7px">{{ .UnrunNewEvalsCount }} new eval{{ if ne .UnrunNewEvalsCount 1 }}s{{ end }} not run</span> See "New evals not run" below for details.</div>
            {{- end }}
          </div>

          <div class="evidence-grid">
            <div class="evidence-tile">
              <div class="evidence-label">Regression Sweep</div>
              <div><span class="chip {{ .RegressionSweep.ChipClass }}"><span class="dot"></span>{{ .RegressionSweep.Summary }}</span></div>
            </div>
            <div class="evidence-tile">
              <div class="evidence-label">Efficiency &amp; Quality Delta</div>
              <div class="delta-strip">
                <span class="delta-item"><span class="delta-k">Quality</span> {{ template "delta_value" .Deltas.Quality }}</span>
                <span class="delta-item"><span class="delta-k">Latency</span> {{ template "delta_value" .Deltas.Latency }}</span>
                <span class="delta-item"><span class="delta-k">Tokens</span> {{ template "delta_value" .Deltas.Tokens }}</span>
                <span class="delta-item"><span class="delta-k">Cost</span> {{ template "delta_value" .Deltas.Cost }}</span>
              </div>
            </div>
          </div>
        </section>
{{- end }}
{{ end }}`

// reasonSegmentsTemplate renders a []ReasonSegment. Link segments become anchors that open in
// a new tab; html/template escapes both the text and the URL.
const reasonSegmentsTemplate = `{{ define "reason_segments" }}{{ range . }}{{ if .URL }}<a href="{{ .URL }}" target="_blank" rel="noopener noreferrer">{{ .Text }}</a>{{ else }}{{ .Text }}{{ end }}{{ end }}{{ end }}`

// deltaStripTemplate renders the Quality, Tokens and Cost changes of a RunDeltas value.
// Colors encode direction only; the verdict chip carries statistical significance.
const deltaStripTemplate = `{{ define "delta_strip" }}<div class="delta-strip">
<span class="delta-item"><span class="delta-k">Quality</span> {{ template "delta_value" .Quality }}</span>
<span class="delta-item"><span class="delta-k">Tokens</span> {{ template "delta_value" .Tokens }}</span>
<span class="delta-item"><span class="delta-k">Cost</span> {{ template "delta_value" .Cost }}</span>
</div>{{ end }}
{{- define "delta_value" }}{{ if .Text }}<span class="delta-v {{ .Class }}"{{ if .Title }} title="{{ .Title }}"{{ end }}>{{ .Text }}</span>{{ else }}<span class="delta-v delta-missing">—</span>{{ end }}{{ end }}`

// comparisonCellTemplate renders one ComparisonCell of the grouped /comparisons view, or an
// em dash when the candidate Run has no Comparison of that kind.
const comparisonCellTemplate = `{{ define "comparison_cell" }}
{{- if . }}
<div class="cmp-line"><span class="chip {{ .VerdictChip }}"><span class="dot"></span>{{ .Verdict }}</span> <span class="num cmp-meta">P(imp) {{ .PImprovement }}</span></div>
<div class="cmp-line"><a href="{{ .Link }}" class="mono" style="font-size:13px">{{ .Name }}</a>{{ if .BaselineRun }} <span class="cmp-meta">against <a href="{{ .BaselineLink }}" class="mono">{{ .BaselineRun }}</a></span>{{ end }}</div>
{{- if .ModelsDiffer }}
<div class="cmp-line cmp-meta mono" style="color:var(--ink-2)">{{ .BaselineModel }} → {{ .CandidateModel }}</div>
{{- else if .BaselineModel }}
<div class="cmp-line cmp-meta mono">model: {{ .BaselineModel }}</div>
{{- end }}
<div class="cmp-line cmp-meta">Completed <span class="ts">{{ .Completed }}</span></div>
{{ template "delta_strip" .Deltas }}
{{- if .Reason }}
<div class="reason-line" title="{{ .ReasonFull }}">{{ .Reason }}</div>
{{- end }}
{{- if .Older }}
<div class="cmp-line cmp-meta" style="margin-top:4px">Older: {{ range $i, $o := .Older }}{{ if $i }}, {{ end }}<a href="{{ $o.Link }}" class="mono">{{ $o.Name }}</a>{{ end }}</div>
{{- end }}
{{- else }}
<span style="color:var(--muted)">—</span>
{{- end }}
{{ end }}`

const ComparisonTableTemplate = `{{ define "comparison_table" }}
{{- $baseLabel := .BaselineLabel }}{{ if not $baseLabel }}{{ $baseLabel = "baseline" }}{{ end }}
{{- $candLabel := .CandidateLabel }}{{ if not $candLabel }}{{ $candLabel = "candidate" }}{{ end }}
<div style="overflow-x:auto;margin-top:16px">
  <table class="ci">
    <thead>
      {{ if eq .Metric "rate" }}
      <tr>
        <th>eval</th>{{ if .HasAffinity }}
        <th>affinity</th>{{ end }}
        <th>{{ $baseLabel }}{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .BaselineModel }}</span>{{ end }}</th>
        <th>{{ $candLabel }}{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .CandidateModel }}</span>{{ end }}</th>
        <th colspan="2">Δ (95% CI)</th>
        <th>label</th>
        <th>samples</th>
      </tr>
      {{ else if eq .Metric "latency" }}
      <tr>
        <th>eval</th>{{ if .HasAffinity }}
        <th>affinity</th>{{ end }}
        <th>{{ $baseLabel }} latency (p50/p95){{ if .ModelsDiffer }}<span class="th-sub mono">{{ .BaselineModel }}</span>{{ end }}</th>
        <th>{{ $candLabel }} latency (p50/p95){{ if .ModelsDiffer }}<span class="th-sub mono">{{ .CandidateModel }}</span>{{ end }}</th>
        <th>Δ latency (p50)</th>
        <th>label</th>
        <th>samples</th>
      </tr>
      {{ else if eq .Metric "tokens" }}
      <tr>
        <th>eval</th>{{ if .HasAffinity }}
        <th>affinity</th>{{ end }}
        <th>{{ $baseLabel }} tokens{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .BaselineModel }}</span>{{ end }}</th>
        <th>{{ $candLabel }} tokens{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .CandidateModel }}</span>{{ end }}</th>
        <th>Δ tokens</th>
        <th>reasoning (+R)</th>
        <th>samples</th>
      </tr>
      {{ else if eq .Metric "cost" }}
      <tr>
        <th>eval</th>{{ if .HasAffinity }}
        <th>affinity</th>{{ end }}
        <th>{{ $baseLabel }} cost ($ USD){{ if .ModelsDiffer }}<span class="th-sub mono">{{ .BaselineModel }}</span>{{ end }}</th>
        <th>{{ $candLabel }} cost{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .CandidateModel }}</span>{{ end }}</th>
        <th>Δ cost ($ USD)</th>
        <th>{{ $candLabel }} tokens</th>
        <th>samples</th>
      </tr>
      {{ else }}
      <tr>
        <th>eval</th>{{ if .HasAffinity }}
        <th>affinity</th>{{ end }}
        <th>{{ $baseLabel }}{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .BaselineModel }}</span>{{ end }}</th>
        <th>{{ $candLabel }}{{ if .ModelsDiffer }}<span class="th-sub mono">{{ .CandidateModel }}</span>{{ end }}</th>
        <th colspan="2">Δ (95% CI)</th>
        <th>label</th>
        <th>samples</th>
        {{ if or (eq .Metric "tokens") (and (or (eq .Metric "all") (eq .Metric "")) .HasTokens) }}
        <th>tokens</th>
        {{ end }}
        {{ if or (eq .Metric "latency") (and (or (eq .Metric "all") (eq .Metric "")) .HasLatency) }}
        <th>latency (p50/p95)</th>
        {{ end }}
        {{ if or (eq .Metric "cost") (and (or (eq .Metric "all") (eq .Metric "")) .HasCost) }}
        <th>cost</th>
        {{ end }}
      </tr>
      {{ end }}
    </thead>
    <tbody>
      {{ range .Evals }}
      <tr>
        <td class="mono" style="font-weight:600">{{ .ID }}{{ if and .CandidateOnly (not .ZeroOverlap) }} <span class="chip" style="background:var(--indigo-soft);color:var(--indigo);font-family:var(--sans);font-size:11px;padding:1px 7px;margin-left:6px" title="Present in candidate run only (not in baseline)">new</span>{{ else if .RedToGreen }} <span class="chip good" style="font-family:var(--sans);font-size:11px;padding:1px 7px;margin-left:6px" title="Flipped from expectedFail on baseline to passing on candidate">Red → Green</span>{{ end }}</td>{{ if $.HasAffinity }}
        <td class="mono">{{ if .Affinity }}{{ .Affinity }}{{ else }}—{{ end }}</td>{{ end }}
        {{ if eq $.Metric "rate" }}
        <td class="num">{{ if .BaseSamplesLink }}<a href="{{ .BaseSamplesLink }}">{{ .BaseRate }}</a>{{ else }}{{ .BaseRate }}{{ end }}</td>
        <td class="num">{{ if .CandSamplesLink }}<a href="{{ .CandSamplesLink }}">{{ .CandRate }}</a>{{ else }}{{ .CandRate }}{{ end }}</td>
        <td class="num">{{ .Delta }}{{ if .HasCI }} <span style="font-size:13px;color:var(--muted)">{{ .CILabel }}</span>{{ end }}</td>
        <td>
          {{ if .HasCI }}
          <div class="cibar" title="Δ: {{ .Delta }} {{ .CILabel }}">
            <div class="axis"></div>
            <div class="zero" style="left:170px"></div>
            <div class="range {{ .StatusClass }}-c" style="left:{{ printf "%.1f" .CILeftPx }}px; width:{{ printf "%.1f" .CIWidthPx }}px"></div>
            <div class="pt {{ .StatusClass }}-c" style="left:{{ printf "%.1f" .CIDotPx }}px"></div>
          </div>
          {{ else if .CandidateOnly }}
          <span style="color:var(--muted);font-size:12px">{{ if .ZeroOverlap }}no baseline{{ else }}not in baseline{{ end }}</span>
          {{ else }}
          <span style="color:var(--muted)">—</span>
          {{ end }}
        </td>
        <td><span class="chip {{ .StatusClass }}"><span class="dot"></span>{{ .Label }}</span></td>
        <td class="num">{{ if gt .SamplesRun 0 }}{{ .SamplesRun }}{{ else if gt .Pairs 0 }}{{ .Pairs }}{{ else }}—{{ end }}</td>
        {{ else if eq $.Metric "latency" }}
        <td class="num mono">{{ if .BaseLatencyStr }}{{ .BaseLatencyStr }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if .CandLatencyStr }}{{ .CandLatencyStr }}{{ else if .LatencyStr }}{{ .LatencyStr }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if .DeltaLatencyStr }}{{ .DeltaLatencyStr }}{{ else }}—{{ end }}</td>
        <td><span class="chip {{ .StatusClass }}"><span class="dot"></span>{{ .Label }}</span></td>
        <td class="num">{{ if gt .SamplesRun 0 }}{{ .SamplesRun }}{{ else if gt .Pairs 0 }}{{ .Pairs }}{{ else }}—{{ end }}</td>
        {{ else if eq $.Metric "tokens" }}
        <td class="num mono">{{ if .BaseTokensStr }}{{ .BaseTokensStr }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if .CandTokensStr }}{{ .CandTokensStr }}{{ else if .Tokens }}{{ .Tokens.Total }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if .DeltaTokensStr }}{{ .DeltaTokensStr }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if and .Tokens (gt .Tokens.Reasoning 0) }}+R {{ .Tokens.Reasoning }}{{ else }}—{{ end }}</td>
        <td class="num">{{ if gt .SamplesRun 0 }}{{ .SamplesRun }}{{ else if gt .Pairs 0 }}{{ .Pairs }}{{ else }}—{{ end }}</td>
        {{ else if eq $.Metric "cost" }}
        <td class="num mono"{{ if .BaseCostTooltip }} title="{{ .BaseCostTooltip }}"{{ end }}>{{ if .BaseCostStr }}{{ .BaseCostStr }}{{ else }}—{{ end }}</td>
        <td class="num mono"{{ if or .CandCostTooltip .CostTooltip }} title="{{ if .CandCostTooltip }}{{ .CandCostTooltip }}{{ else }}{{ .CostTooltip }}{{ end }}"{{ end }}>{{ if .CandCostStr }}{{ .CandCostStr }}{{ else if .CostStr }}{{ .CostStr }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if .DeltaCostStr }}{{ .DeltaCostStr }}{{ else }}—{{ end }}</td>
        <td class="num mono">{{ if .CandTokensStr }}{{ .CandTokensStr }}{{ else if .Tokens }}{{ .Tokens.Total }}{{ else }}—{{ end }}</td>
        <td class="num">{{ if gt .SamplesRun 0 }}{{ .SamplesRun }}{{ else if gt .Pairs 0 }}{{ .Pairs }}{{ else }}—{{ end }}</td>
        {{ else }}
        <td class="num">{{ if .BaseSamplesLink }}<a href="{{ .BaseSamplesLink }}">{{ .BaseRate }}</a>{{ else }}{{ .BaseRate }}{{ end }}</td>
        <td class="num">{{ if .CandSamplesLink }}<a href="{{ .CandSamplesLink }}">{{ .CandRate }}</a>{{ else }}{{ .CandRate }}{{ end }}</td>
        <td class="num">{{ .Delta }}{{ if .HasCI }} <span style="font-size:13px;color:var(--muted)">{{ .CILabel }}</span>{{ end }}</td>
        <td>
          {{ if .HasCI }}
          <div class="cibar" title="Δ: {{ .Delta }} {{ .CILabel }}">
            <div class="axis"></div>
            <div class="zero" style="left:170px"></div>
            <div class="range {{ .StatusClass }}-c" style="left:{{ printf "%.1f" .CILeftPx }}px; width:{{ printf "%.1f" .CIWidthPx }}px"></div>
            <div class="pt {{ .StatusClass }}-c" style="left:{{ printf "%.1f" .CIDotPx }}px"></div>
          </div>
          {{ else if .CandidateOnly }}
          <span style="color:var(--muted);font-size:12px">{{ if .ZeroOverlap }}no baseline{{ else }}not in baseline{{ end }}</span>
          {{ else }}
          <span style="color:var(--muted)">—</span>
          {{ end }}
        </td>
        <td><span class="chip {{ .StatusClass }}"><span class="dot"></span>{{ .Label }}</span></td>
        <td class="num">
          {{ if gt .SamplesRun 0 }}{{ .SamplesRun }}{{ else if gt .Pairs 0 }}{{ .Pairs }}{{ else }}—{{ end }}
          {{ if or (gt .DroppedCand 0) (gt .DroppedBase 0) }}
          <span style="font-size:11px;color:var(--muted);display:block">dropped: {{ .DroppedCand }} cand, {{ .DroppedBase }} base</span>
          {{ end }}
        </td>
        {{ if or (eq $.Metric "tokens") (and (or (eq $.Metric "all") (eq $.Metric "")) $.HasTokens) }}
        <td class="num">{{ if .Tokens }}{{ .Tokens.Total }}{{ if gt .Tokens.Reasoning 0 }} (+R {{ .Tokens.Reasoning }}){{ end }}{{ else if .CandTokensStr }}{{ .CandTokensStr }}{{ else }}—{{ end }}</td>
        {{ end }}
        {{ if or (eq $.Metric "latency") (and (or (eq $.Metric "all") (eq $.Metric "")) $.HasLatency) }}
        <td class="num" style="font-size:13px">{{ if .CandLatencyStr }}{{ .CandLatencyStr }}{{ else if .LatencyStr }}{{ .LatencyStr }}{{ else }}—{{ end }}</td>
        {{ end }}
        {{ if or (eq $.Metric "cost") (and (or (eq $.Metric "all") (eq $.Metric "")) $.HasCost) }}
        <td class="num" style="font-size:13px"{{ if or .CandCostTooltip .CostTooltip }} title="{{ if .CandCostTooltip }}{{ .CandCostTooltip }}{{ else }}{{ .CostTooltip }}{{ end }}"{{ end }}>{{ if .CandCostStr }}{{ .CandCostStr }}{{ else if .CostStr }}{{ .CostStr }}{{ else }}—{{ end }}</td>
        {{ end }}
        {{ end }}
      </tr>
      {{ else }}
      <tr>
        <td colspan="12" class="empty-state">No eval comparisons recorded.</td>
      </tr>
      {{ end }}
    </tbody>
  </table>
</div>
{{ end }}`

const comparisonDetailTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ if .PullContext }}{{ .PullContext.Repository }} #{{ .PullContext.Number }} · {{ end }}{{ .Name }} · Comparison · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  <style>` + baseCSS + reasonCSS + evidenceSummaryCSS + copyMarkdownCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <div style="display:flex;align-items:center;gap:12px">
          <h1 class="card-title mono">{{ .Name }}</h1>
        </div>
        <div style="font-size:13px;color:var(--muted)">{{ if .PullContext }}<a href="{{ .PullContext.BackLink }}">← Back to Pull Requests</a>{{ else }}<a href="{{ if .Repo.Host }}{{ repoLink .Repo "/comparisons" .LinkNamespace }}{{ else }}/comparisons{{ end }}">← Back to Comparisons</a>{{ end }}</div>
      </div>
      {{- with .PullContext }}
      <div style="padding:10px 24px;border-bottom:1px solid var(--line);background:var(--canvas);display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:10px;font-size:13px">
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap">
          <span><b>PR <a href="{{ .GitHubURL }}" target="_blank" rel="noopener">#{{ .Number }}</a></b></span>
          {{- if gt .TotalCount 1 }}
          <span style="color:var(--muted)">·</span>
          <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">
            {{- range .Comparisons }}
            <a href="{{ .Link }}" class="filter-chip{{ if .Active }} active{{ end }}"><span class="mono">{{ .Name }}</span>{{ if .Model }} <span style="font-size:11px;opacity:0.85">{{ .Model }}</span>{{ end }}{{ if .Verdict }} <span style="font-size:11px;opacity:0.8">{{ .Verdict }}</span>{{ end }}</a>
            {{- end }}
          </div>
          {{- end }}
        </div>
        <div style="display:flex;align-items:center;gap:12px;color:var(--muted)">
          {{- if .CanonicalLink }}
          <a href="{{ .CanonicalLink }}" class="mono" style="font-size:12px">Permalink</a>
          {{- end }}
          <a href="{{ .HistoryLink }}">All history ({{ .TotalCount }})</a>
        </div>
      </div>
      {{- end }}
      <div class="card-body">
        {{- if .EvalSetFilters }}{{ template "evalset_filter_bar" .EvalSetFilters }}{{- end }}
        {{- if .EvidenceSummary }}{{ template "evidence_summary" . }}{{- end }}
        <div class="verdict">
          <span class="chip {{ .VerdictChip }}" style="font-size:16px;padding:4px 14px"><span class="dot"></span>{{ .Verdict }}</span>
          <span class="verdict-headline">{{ .Headline }}</span>{{ if .FallbackBaselineLabel }}
          <span class="chip warn" style="font-size:13px;padding:2px 8px" title="Exact base commit baseline had no overlapping completed evals; evaluated against nearest completed branch baseline">{{ .FallbackBaselineLabel }}</span>{{ end }}{{ if .HasAffinity }}
          <span class="chip neutral" style="font-size:13px;padding:2px 8px">{{ .AffinityMatched }} matched</span>{{ end }}{{ if .UnrunNewEvals }}
          <span class="chip warn" style="font-size:13px;padding:2px 8px" title="Only a subset of newly added evals in the candidate manifest were executed">{{ .NewEvalsCount }} of {{ .DiscoveredNewEvalsCount }} new evals run</span>{{ end }}
        </div>
        {{- if .ModelsDiffer }}
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-top:10px;font-size:13px;color:var(--muted)">
          <span><b style="color:var(--ink)">Baseline model:</b> <code class="mono" style="color:var(--ink)">{{ .BaselineModel }}</code></span>
          <span>→</span>
          <span><b style="color:var(--ink)">Candidate model:</b> <code class="mono" style="color:var(--ink)">{{ .CandidateModel }}</code></span>
        </div>
        {{- else if or .BaselineModel .CandidateModel }}
        <div style="display:flex;align-items:center;gap:10px;flex-wrap:wrap;margin-top:10px;font-size:13px;color:var(--muted)">
          {{- if and .BaselineModel (eq .BaselineModel .CandidateModel) }}
          <span><b style="color:var(--ink)">Model:</b> <code class="mono" style="color:var(--ink)">{{ .CandidateModel }}</code></span>
          {{- else }}
          {{- if .BaselineModel }}<span><b style="color:var(--ink)">Baseline model:</b> <code class="mono" style="color:var(--ink)">{{ .BaselineModel }}</code></span>{{- end }}
          {{- if .CandidateModel }}<span><b style="color:var(--ink)">Candidate model:</b> <code class="mono" style="color:var(--ink)">{{ .CandidateModel }}</code></span>{{- end }}
          {{- end }}
        </div>
        {{- end }}

        <div class="delta-strip-detail">{{ template "delta_strip" .Deltas }}</div>

        {{ if .Message }}{{ $reason := .ReasonBody }}
        <div class="reason-panel"><div class="reason-label">Reason</div>{{ if $reason.Headline }}
          <div class="reason-headline">{{ template "reason_segments" $reason.Headline }}</div>
          {{- range $reason.Blocks }}
          <div class="reason-block">
            {{- range .Parts }}
            {{- if .Heading }}
            <div class="reason-block-heading">{{ template "reason_segments" .Heading }}</div>
            {{- else if .Items }}
            <ul class="reason-list">
              {{- range .Items }}
              <li>{{ template "reason_segments" . }}</li>
              {{- end }}
            </ul>
            {{- else }}
            <p class="reason-para">{{ range $i, $line := .Lines }}{{ if $i }}<br>{{ end }}{{ template "reason_segments" $line }}{{ end }}</p>
            {{- end }}
            {{- end }}
          </div>
          {{- end }}
        {{ else }}<div class="reason-text">{{ template "reason_segments" $reason.Plain }}</div>{{ end }}</div>
        {{ end }}

        {{- with .CandidateSummary }}
        <div style="margin-top:12px;padding:12px 14px;border:1px solid var(--line);border-left:3px solid var(--indigo);border-radius:6px;background:var(--canvas);display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px">
          <div><b style="color:var(--ink)">Candidate results (no overlapping baseline evals):</b> <span class="mono" style="color:var(--ink)">{{ .Summary }}</span></div>
          {{- if $.CandRunLink }}<a href="{{ $.CandRunLink }}" style="font-size:13px">View candidate run →</a>{{- end }}
        </div>
        {{- end }}

        {{- with .SuiteEstimate }}{{ template "suite_estimate_banner" . }}{{- end }}

        {{- if .RegressedEvals }}
        <h2 style="font-size:17px;font-weight:600;margin:20px 0 8px">Regressed evals <span style="font-size:13px;font-weight:500;color:var(--muted)">{{ len .RegressedEvals }} of {{ .EvaluatedEvals }}</span></h2>
        <div style="overflow-x:auto">
          <table class="ci">
            <thead>
              <tr>
                <th>eval</th>
                <th>{{ if .BaselineLabel }}{{ .BaselineLabel }}{{ else }}baseline{{ end }} → {{ if .CandidateLabel }}{{ .CandidateLabel }}{{ else }}candidate{{ end }}</th>
                <th>Δ</th>
                <th>95% CI</th>
              </tr>
            </thead>
            <tbody>
              {{- range .RegressedEvals }}
              <tr>
                <td class="mono" style="font-weight:600">{{ .ID }}</td>
                <td class="num">{{ .BaseRate }} → {{ .CandRate }}</td>
                <td class="num">{{ .Delta }}</td>
                <td class="num" style="font-size:13px;color:var(--muted)">{{ .CILabel }}</td>
              </tr>
              {{- end }}
            </tbody>
          </table>
        </div>
        {{- end }}

        {{ if or .TotalCostStr .TotalTokensStr .BudgetStr }}
        <div class="meta-grid" style="margin-top:16px">
          <div class="meta-tile">
            <div class="label">Total Spent</div>
            <div class="value num">{{ if .TotalCostStr }}{{ .TotalCostStr }}{{ else }}—{{ end }}</div>
          </div>{{ if .BudgetStr }}
          <div class="meta-tile">
            <div class="label">Budget</div>
            <div class="value num"{{ if .BudgetNote }} title="{{ .BudgetNote }}"{{ end }}>{{ .BudgetStr }}</div>
          </div>{{ end }}
          <div class="meta-tile">
            <div class="label">Candidate Tokens</div>
            <div class="value num">{{ if .TotalTokensStr }}{{ .TotalTokensStr }}{{ else }}—{{ end }}</div>
          </div>
          <div class="meta-tile">
            <div class="label">Samples Paired</div>
            <div class="value num">{{ .TotalPairs }}</div>
          </div>
        </div>
        {{ end }}

        <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;margin:16px 0 8px;gap:12px">
          <h2 style="font-size:17px;font-weight:600;margin:0">Eval Comparisons{{ if .UnrunNewEvals }} <span class="chip warn" style="font-size:12px;padding:2px 8px;margin-left:6px;vertical-align:middle" title="Only a subset of evals added in the candidate manifest were executed (excluded from paired verdict and delta)">{{ .NewEvalsCount }} of {{ .DiscoveredNewEvalsCount }} new evals run</span>{{ else if gt .NewEvalsCount 0 }} <span class="chip" style="background:var(--indigo-soft);color:var(--indigo);font-size:12px;padding:2px 8px;margin-left:6px;vertical-align:middle" title="Evals present only in the candidate run (excluded from paired verdict and delta)">{{ .NewEvalsCount }} new</span>{{ end }}</h2>
          <div class="metric-filter-bar" style="margin:0">
            {{- $selectedComparison := "" }}{{- if .PullContext }}{{- $selectedComparison = .PullContext.SelectedQuery }}{{- end }}
            <span class="filter-label">View:</span>
            <a href="{{ comparisonMetricLink .LinkNamespace "all" $selectedComparison .SelectedEvalSet }}" class="filter-chip {{ if or (eq .Metric "all") (eq .Metric "") }}active{{ end }}">All Metrics</a>
            <a href="{{ comparisonMetricLink .LinkNamespace "rate" $selectedComparison .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "rate" }}active{{ end }}">Accuracy / Rate</a>
            <a href="{{ comparisonMetricLink .LinkNamespace "latency" $selectedComparison .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "latency" }}active{{ end }}">Latency (p50/p95)</a>
            <a href="{{ comparisonMetricLink .LinkNamespace "tokens" $selectedComparison .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "tokens" }}active{{ end }}">Tokens</a>
            <a href="{{ comparisonMetricLink .LinkNamespace "cost" $selectedComparison .SelectedEvalSet }}" class="filter-chip {{ if eq .Metric "cost" }}active{{ end }}">Cost ($ USD)</a>
          </div>
        </div>

        {{ template "comparison_table" . }}
        {{- if .UnrunNewEvals }}
        <details style="margin-top:16px;border:1px solid var(--line);border-left:3px solid var(--warn);border-radius:6px;background:var(--canvas);padding:10px 14px">
          <summary style="cursor:pointer;font-size:14px;font-weight:600;color:var(--ink)">New evals not run <span class="chip warn" style="font-size:12px;padding:1px 8px;margin-left:6px">{{ len .UnrunNewEvals }} not run</span><span style="font-size:12px;font-weight:400;color:var(--muted);margin-left:8px">{{ .NewEvalsCount }} of {{ .DiscoveredNewEvalsCount }} new evals run</span></summary>
          <ul class="mono" style="margin:10px 0 2px;padding-left:20px;font-size:13px;color:var(--ink-2);line-height:1.6">
            {{- range .UnrunNewEvals }}
            <li>{{ . }}</li>
            {{- end }}
          </ul>
        </details>
        {{- end }}
        {{- if .Actions }}
        <ul style="margin:16px 0 0;padding-left:20px;font-size:14px;color:var(--ink-2)">
          {{ range .Actions }}
          <li>run {{ .SuggestedNext }} more samples{{ if and .ShowEvalID .EvalID }} ({{ .EvalID }}){{ end }}</li>
          {{ end }}
        </ul>
        {{- end }}
        {{- if or .Histories .HistoryNote }}
        <h2 style="font-size:17px;font-weight:600;margin:24px 0 12px">Confidence Interval History</h2>
        {{- if .HistoryNote }}
        <div style="font-size:13px;color:var(--muted);padding:8px 0">{{ .HistoryNote }}</div>
        {{- end }}
        {{- range .Histories }}
        <div style="margin-top:16px">
          <div class="mono" style="font-weight:600;font-size:14px;margin-bottom:8px">{{ .EvalID }}</div>
          <div style="overflow-x:auto">
            <svg viewBox="{{ .SVG.ViewBox }}" width="100%" height="220" style="max-width:640px;display:block">
              <!-- Grid / Axes -->
              <line x1="{{ .SVG.X0 }}" y1="{{ .SVG.Y1 }}" x2="{{ .SVG.X1 }}" y2="{{ .SVG.Y1 }}" stroke="var(--line)" stroke-width="1"/>
              <line x1="{{ .SVG.X0 }}" y1="{{ .SVG.Y0 }}" x2="{{ .SVG.X0 }}" y2="{{ .SVG.Y1 }}" stroke="var(--line)" stroke-width="1"/>

              <!-- Equivalence margin reference line -->
              <line x1="{{ .SVG.X0 }}" y1="{{ .SVG.MarginY }}" x2="{{ .SVG.X1 }}" y2="{{ .SVG.MarginY }}" stroke="var(--muted)" stroke-dasharray="4 4" stroke-width="1"/>
              <text x="{{ .SVG.X1 }}" y="{{ .SVG.MarginY }}" dx="-4" dy="-4" text-anchor="end" font-size="11" fill="var(--muted)" font-family="var(--sans)">{{ .SVG.MarginLabel }}</text>

              <!-- Polyline series -->
              <polyline points="{{ .SVG.PointsAttr }}" fill="none" stroke="var(--indigo)" stroke-width="2"/>

              <!-- Points -->
              {{ range .SVG.Circles }}
              <circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="var(--indigo)" stroke="#fff" stroke-width="2"/>
              {{ end }}

              <!-- Final point label -->
              <text x="{{ .SVG.FinalLabel.X }}" y="{{ .SVG.FinalLabel.Y }}" font-size="11" font-weight="600" fill="var(--indigo)" font-family="var(--mono)">{{ .SVG.FinalLabel.Text }}</text>

              <!-- X Ticks & Labels -->
              {{ range .SVG.XAxisTicks }}
              <line x1="{{ .X }}" y1="{{ .Y1 }}" x2="{{ .X }}" y2="{{ .Y2 }}" stroke="var(--line)" stroke-width="1"/>
              <text x="{{ .X }}" y="{{ .TextY }}" text-anchor="middle" font-size="11" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
              {{ end }}

              <!-- Y Ticks & Labels -->
              {{ range .SVG.YAxisTicks }}
              <text x="{{ .X }}" y="{{ .Y }}" text-anchor="end" font-size="11" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
              {{ end }}
            </svg>
          </div>

          <div style="overflow-x:auto;margin-top:12px;margin-bottom:20px">
            <table class="ci history-table">
              <thead>
                <tr>
                  <th>n</th>
                  <th>Δ</th>
                  <th>95% CI</th>
                  <th>decision</th>
                </tr>
              </thead>
              <tbody>
                {{ range .Points }}
                <tr>
                  <td class="num">{{ .N }}</td>
                  <td class="num">{{ .DeltaFormatted }}</td>
                  <td class="num">{{ .CIFormatted }}</td>
                  <td><span class="chip {{ .DecisionChip }}"><span class="dot"></span>{{ .Decision }}</span></td>
                </tr>
                {{ end }}
              </tbody>
            </table>
          </div>
        </div>
        {{- end }}
        {{- end }}
        {{- if .Batches }}
        <h2 style="font-size:17px;font-weight:600;margin:24px 0 12px">Batches</h2>
        <div style="overflow-x:auto">
          <table class="ci">
            <thead>
              <tr>
                <th>batch</th>
                <th>phase</th>
                <th>samples</th>
                <th>candidate run</th>
                <th>baseline run</th>
              </tr>
            </thead>
            <tbody>
              {{ range .Batches }}
              <tr>
                <td class="mono" style="font-weight:600">batch {{ .Index }}</td>
                <td><span class="chip {{ .PhaseChip }}"><span class="dot"></span>{{ .Phase }}</span></td>
                <td class="num">{{ if .SampleRange }}{{ .SampleRange }}{{ else }}—{{ end }}</td>
                <td><a href="{{ runLink $.Repo .CandidateRun $.LinkNamespace $.Namespace }}" class="mono" style="font-size:13px">{{ .CandidateRun }}</a></td>
                <td><a href="{{ runLink $.Repo .BaselineRun $.LinkNamespace $.Namespace }}" class="mono" style="font-size:13px">{{ .BaselineRun }}</a></td>
              </tr>
              {{ end }}
            </tbody>
          </table>
        </div>
        {{- end }}
      </div>

      <div class="card-footer">
        <span><b>{{ if .FallbackBaseline }}Nearest baseline:{{ else }}Baseline:{{ end }}</b> commit <span class="mono">{{ if .BaseCommitShort }}{{ .BaseCommitShort }}{{ else }}—{{ end }}</span> (<a href="{{ runLink .Repo .BaseRun .LinkNamespace .Namespace }}">{{ .BaseRun }}</a>){{ if .BaselineModel }} · model <span class="mono">{{ .BaselineModel }}</span>{{ end }}</span>
        <span><b>Candidate:</b> commit <span class="mono">{{ if .CandCommitShort }}{{ .CandCommitShort }}{{ else }}—{{ end }}</span> (<a href="{{ runLink .Repo .CandRun .LinkNamespace .Namespace }}">{{ .CandRun }}</a>){{ if .CandidateModel }} · model <span class="mono">{{ .CandidateModel }}</span>{{ end }}</span>
        <span><b>Samples:</b> {{ if .SamplesSummary }}{{ .SamplesSummary }}{{ else }}{{ .TotalSamples }} run · {{ .TotalPairs }} paired{{ if or (gt .TotalDroppedCand 0) (gt .TotalDroppedBase 0) }} · dropped: {{ .TotalDroppedCand }} cand, {{ .TotalDroppedBase }} base{{ end }}{{ end }}</span>
        {{- if .Batches }}
        <span><b>Batches:</b> {{ len .Batches }}</span>
        {{- end }}
        {{ if .SummaryPath }}
        <span style="font-size:12px" class="mono" title="{{ .SummaryPath }}">{{ .SummaryPath }}</span>
        {{ end }}
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
  {{- if and .EvidenceSummary .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>
`

const trajectoryCSS = `
.breadcrumb { font-size: 13px; color: var(--muted); margin-bottom: 14px; }
.breadcrumb a { color: var(--indigo); text-decoration: none; }
.breadcrumb a:hover { text-decoration: underline; }
.sample-link { display: inline-flex; align-items: center; gap: 8px; color: var(--ink); text-decoration: none; font-weight: 500; }
.sample-link:hover { text-decoration: underline; color: var(--indigo); }
.sample-row:target { background: var(--indigo-soft); }
.sample-id-cell { display: inline-flex; align-items: center; gap: 6px; }
.sample-anchor { color: var(--muted); text-decoration: none; opacity: 0.45; font-size: 12px; padding: 0 2px; }
.sample-row:hover .sample-anchor, .sample-row:target .sample-anchor, .sample-anchor:focus { opacity: 1; color: var(--indigo); text-decoration: none; }
.st { width: 8px; height: 8px; border-radius: 50%; display: inline-block; flex-shrink: 0; }
.st.p { background: var(--good); }
.st.f { background: var(--bad); }
.preview-cell { max-width: 320px; }
.preview-text { font-family: var(--mono); font-size: 12px; color: var(--ink-2); white-space: pre-wrap; word-break: break-word; line-height: 1.4; margin: 0; max-height: 4.2em; overflow: hidden; }
.btn-page { font-size: 13px; padding: 4px 10px; border: 1px solid var(--line); border-radius: 4px; color: var(--ink); text-decoration: none; background: var(--surface); }
.btn-page:hover { background: var(--canvas); }
.ev { display: flex; gap: 18px; padding: 12px 16px; border-radius: 10px; margin-bottom: 8px; font-size: 14px; align-items: flex-start; background: var(--canvas); border: 1px solid var(--line); }
.ev .k { width: 100px; flex: none; font-family: var(--mono); font-size: 12px; color: var(--muted); padding-top: 2px; text-transform: uppercase; letter-spacing: 0.05em; }
.ev .b { flex: 1; font-family: var(--mono); font-size: 13px; white-space: pre-wrap; word-break: break-word; line-height: 1.5; margin: 0; color: var(--ink); }
.ev.tool { background: var(--indigo-soft); border-color: #C7D2FE; }
.ev.tool .k { color: var(--indigo); }
.ev.bad { background: var(--bad-soft); border-color: #FECACA; }
.ev.bad .k { color: var(--bad); }
.note-cell { max-width: 240px; }
.ev.note { background: var(--surface); }
.ev.note .k { width: 120px; color: var(--ink-2); }
.transcript-toolbar { display: flex; align-items: center; justify-content: flex-end; gap: 10px; margin-top: 16px; }
.transcript-toolbar-meta { font-size: 12px; color: var(--muted); font-family: var(--mono); }
details.ev { display: block; padding: 0; overflow: hidden; }
.ev-summary { display: flex; align-items: baseline; gap: 12px; padding: 12px 16px; cursor: pointer; list-style: none; }
.ev-summary:hover { background: rgba(17,24,39,.03); }
.ev-summary::-webkit-details-marker { display: none; }
.ev-summary::before { content: "▸"; font-family: var(--mono); font-size: 12px; color: var(--muted); flex: none; width: 12px; }
details.ev[open] > .ev-summary::before { content: "▾"; }
.ev-summary .k { padding-top: 0; }
.ev-preview { flex: 1; min-width: 0; font-family: var(--mono); font-size: 13px; color: var(--ink-2); white-space: nowrap; overflow: hidden; text-overflow: ellipsis; }
.ev-meta { flex: none; font-family: var(--mono); font-size: 12px; color: var(--muted); white-space: nowrap; }
.ev-body { padding: 12px 16px; border-top: 1px solid var(--line); }
details.ev.tool > .ev-body { border-top-color: #C7D2FE; }
details.ev.bad > .ev-body { border-top-color: #FECACA; }
.artifacts-section { margin: 16px 24px 0; padding: 14px 16px; background: var(--canvas); border: 1px solid var(--line); border-radius: 8px; }
.artifacts-section-compact { padding: 10px 14px; }
.artifacts-header { display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 10px; }
.artifacts-title { font-size: 13px; font-weight: 600; color: var(--ink-2); text-transform: uppercase; letter-spacing: 0.05em; margin: 0; }
.artifacts-count { font-family: var(--mono); font-size: 12px; color: var(--muted); }
.artifacts-eval-link { font-size: 12px; color: var(--indigo); }
.artifacts-list { list-style: none; margin: 0; padding: 0; display: flex; flex-direction: column; gap: 6px; }
.artifact-item { display: flex; flex-direction: column; gap: 6px; padding: 8px 12px; background: var(--surface); border: 1px solid var(--line); border-radius: 6px; }
.artifact-row { display: flex; align-items: center; justify-content: space-between; gap: 12px; flex-wrap: wrap; }
.artifact-info { display: flex; align-items: baseline; gap: 10px; min-width: 0; }
.artifact-link { font-size: 13px; font-weight: 500; color: var(--indigo); word-break: break-all; }
.artifact-name { font-size: 13px; font-weight: 500; color: var(--ink); word-break: break-all; }
.artifact-size { font-size: 12px; color: var(--muted); white-space: nowrap; }
.artifact-actions { display: flex; align-items: center; gap: 6px; flex: none; }
.artifact-preview { border-top: 1px solid var(--line); padding-top: 6px; }
.artifact-preview-summary { font-size: 12px; font-weight: 500; color: var(--indigo); cursor: pointer; list-style: none; display: inline-flex; align-items: center; gap: 6px; user-select: none; }
.artifact-preview-summary::-webkit-details-marker { display: none; }
.artifact-preview-summary::before { content: "▸"; font-family: var(--mono); color: var(--muted); }
.artifact-preview[open] > .artifact-preview-summary::before { content: "▾"; }
.artifact-preview-content { margin: 8px 0 0; padding: 10px 12px; max-height: 420px; overflow: auto; background: var(--canvas); border: 1px solid var(--line); border-radius: 6px; font-family: var(--mono); font-size: 12px; line-height: 1.5; color: var(--ink); white-space: pre-wrap; word-break: break-word; }
.artifacts-chips { display: flex; flex-wrap: wrap; gap: 8px; }
.artifact-chip { display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; font-size: 12px; background: var(--surface); border: 1px solid var(--line); border-radius: 6px; color: var(--indigo); text-decoration: none; }
.artifact-chip:hover { background: var(--indigo-soft); border-color: #C7D2FE; text-decoration: none; }
.artifact-chip-size { color: var(--muted); font-size: 11px; }
.run-meta-badge { display: inline-flex; align-items: center; padding: 2px 8px; border-radius: 999px; background: var(--canvas); border: 1px solid var(--line); color: var(--muted); font-size: 12px; text-decoration: none; }
.run-meta-badge:hover { color: var(--ink); border-color: var(--muted); text-decoration: none; }
`

const evalSamplesListTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .EvalID }} · Samples · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  <style>` + baseCSS + trajectoryCSS + copyMarkdownCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="breadcrumb">
        {{- if .Repo.Host }}
        <a href="{{ if .OverviewLink }}{{ .OverviewLink }}{{ else }}{{ repoLink .Repo "" .LinkNamespace }}{{ end }}">Overview</a> / <a href="{{ if .EvalDetailLink }}{{ .EvalDetailLink }}{{ else }}{{ repoLink .Repo (printf "/eval/%s" (escapeEvalPath .EvalID)) .LinkNamespace }}{{ end }}" class="mono">{{ .EvalID }}</a> / <span>Samples</span>
        {{- else }}
        <a href="/runs">Runs</a> / <a href="/runs/{{ .Namespace }}/{{ .RunName }}">{{ .RunName }}</a> / <span class="mono">{{ .EvalID }}</span>
        {{- end }}
      </div>

      <div class="card-header" style="align-items:flex-start;flex-direction:column;gap:8px">
        <h1 class="card-title mono" style="font-size:22px">{{ .EvalID }}{{- if eq .Phase "Failed" }} <span class="chip {{ .PhaseChip }}"><span class="dot"></span>{{ .Phase }}</span>{{- end }}{{- if gt .ErrorSamples 0 }} <span class="chip bad"><span class="dot"></span>{{ .ErrorSamples }} {{ if eq .ErrorSamples 1 }}err{{ else }}errs{{ end }}</span>{{- end }}</h1>
        <div class="meta mono" style="font-size:12px;color:var(--muted);display:flex;align-items:center;flex-wrap:wrap;gap:6px">
          {{- if .Repo.Host }}<a href="{{ if .RunLink }}{{ .RunLink }}{{ else }}{{ repoLink .Repo (printf "/runs/%s" .RunName) .LinkNamespace }}{{ end }}" class="run-meta-badge mono">Run {{ .RunName }}</a><span>·</span>{{- end }}<span>commit <span class="mono">{{ .Commit }}</span></span><span>·</span><span>{{ .Model }}</span>{{- if .LogPath }}<span>·</span><span class="log-path mono" title="{{ .LogPath }}">{{ logLabel .LogPath }}</span>{{- end }}{{- if .MarkdownLink }}<span>·</span>{{ template "copy_markdown_button" .MarkdownLink }}<a href="{{ .MarkdownLink }}" style="color:var(--muted)">Markdown</a>{{- end }}{{- if .JSONLink }}<span>·</span><a href="{{ .JSONLink }}" style="color:var(--muted)">JSON</a>{{- end }}
        </div>
      </div>
      {{- if .EvalMessage }}
      <div class="msg-alert" style="margin:16px 24px 0">
        {{- if .Phase }}<strong>{{ .Phase }}:</strong> {{ end }}{{ .EvalMessage }}
      </div>
      {{- end }}
      {{- if and .ErrorSummary (ne .ErrorSummary .EvalMessage) }}
      <div class="msg-alert" style="margin:16px 24px 0">
        <strong>Sample error:</strong> <span class="mono">{{ .ErrorSummary }}</span>
      </div>
      {{- end }}
      {{- if .Artifacts }}
      <section class="artifacts-section" id="logs-artifacts">
        <div class="artifacts-header">
          <h2 class="artifacts-title">Logs &amp; Artifacts</h2>
          <span class="artifacts-count">{{ len .Artifacts }} {{ if eq (len .Artifacts) 1 }}file{{ else }}files{{ end }}</span>
        </div>
        <ul class="artifacts-list">
          {{- range .Artifacts }}
          <li class="artifact-item">
            <div class="artifact-row">
              <div class="artifact-info">
                {{- if .Link }}
                <a href="{{ .Link }}" class="artifact-link mono" target="_blank" rel="noopener noreferrer">{{ .Name }}</a>
                {{- else }}
                <span class="artifact-name mono">{{ .Name }}</span>
                {{- end }}
                <span class="artifact-size mono">{{ .SizeText }}</span>
              </div>
              {{- if .Link }}
              <div class="artifact-actions">
                <a href="{{ .Link }}" class="btn-page" target="_blank" rel="noopener noreferrer">View</a>
                <a href="{{ .Link }}" download="{{ .Name }}" class="btn-page">Download</a>
              </div>
              {{- end }}
            </div>
            {{- if .CanPreview }}
            <details class="artifact-preview" data-artifact-url="{{ .Link }}">
              <summary class="artifact-preview-summary">Preview inline</summary>
              <pre class="artifact-preview-content">Inline preview requires JavaScript. Use View or Download above.</pre>
            </details>
            {{- end }}
          </li>
          {{- end }}
        </ul>
      </section>
      {{- end }}

      {{ if .StorageMessage }}
      <div class="msg-alert" style="margin-bottom:16px">
        {{ .StorageMessage }}
      </div>
      {{ else if .LoadErrorMessage }}
      <div class="msg-alert" style="margin-bottom:16px">
        {{ .LoadErrorMessage }}
      </div>
      {{ else if .IsTruncatedLog }}
      <div class="msg-alert" style="margin-bottom:16px">
        <strong>Log Truncated:</strong> {{ .TruncatedMessage }}
      </div>
      {{ else if .NoResultsMessage }}
      <div class="empty-state">
        {{ .NoResultsMessage }}
      </div>
      {{ else }}{{ with .WarningMessage }}
      <div class="msg-alert" style="margin-bottom:16px">
        {{ . }}{{ if $.WarningLogPath }}; download it from {{ if $.WarningLogURL }}<a href="{{ $.WarningLogURL }}" target="_blank" rel="noopener noreferrer">{{ $.WarningLogPath }}</a>{{ else }}{{ $.WarningLogPath }}{{ end }}{{ end }}
      </div>{{ end }}
      <table class="table" style="margin-top:16px">
        <thead>
          <tr>
            <th style="width:140px">sample</th>
            <th style="width:90px">score</th>
            <th>input preview</th>
            <th>output preview</th>
            <th>pass rule</th>
            <th>grader reason</th>
            <th style="width:90px">latency</th>
            <th style="width:90px">tokens</th>
          </tr>
        </thead>
        <tbody>
          {{ range .Samples }}
          <tr id="{{ .RowAnchorID }}" class="sample-row">
            <td class="mono">
              <div class="sample-id-cell">
                {{ if .Link }}<a href="{{ .Link }}" class="sample-link">
                  <span class="st {{ if eq .Status "pass" }}p{{ else if or (eq .Status "fail") (eq .Status "error") .Error }}f{{ end }}"></span>
                  {{ .ID }}
                </a>{{ else }}<span class="sample-link"><span class="st {{ if eq .Status "pass" }}p{{ else if or (eq .Status "fail") (eq .Status "error") .Error }}f{{ end }}"></span>
                {{ .ID }}</span>{{ end }}
                <a href="#{{ .RowAnchorID }}" class="sample-anchor" title="Link to sample {{ .ID }}" aria-label="Link to sample {{ .ID }}">#</a>
              </div>
            </td>
            <td>
              <span class="chip chip-{{ .StatusClass }}">{{ if and .Error (eq .Score "—") }}ERR{{ else }}{{ .Score }}{{ end }}</span>{{- if and .Error (ne .Score "—") }} <span class="chip bad" style="font-size:11px;padding:1px 6px">ERR</span>{{- end }}
            </td>
            <td class="preview-cell"><pre class="preview-text">{{ .InputPreview }}</pre></td>
            <td class="preview-cell">{{- if .Error }}<div class="mono" style="font-size:12px;color:var(--bad);margin-bottom:4px" title="{{ .Error }}"><b>Error:</b> {{ .ErrorPreview }}</div>{{- end }}<pre class="preview-text">{{ .OutputPreview }}</pre></td>
            <td class="note-cell">{{ if .Target }}<pre class="preview-text" title="{{ .Target }}">{{ .TargetPreview }}</pre>{{ else }}<span style="color:var(--muted)">—</span>{{ end }}</td>
            <td class="note-cell">{{ if .Explanation }}<pre class="preview-text" title="{{ .Explanation }}">{{ .ExplanationPreview }}</pre>{{ else }}<span style="color:var(--muted)">—</span>{{ end }}</td>
            <td class="mono num">{{ .LatencyStr }}</td>
            <td class="mono num">{{ .TokensStr }}</td>
          </tr>
          {{ else }}
          <tr>
            <td colspan="8" class="empty-state">No samples recorded for this eval.</td>
          </tr>
          {{ end }}
        </tbody>
      </table>

      {{ if or .HasPrev .HasNext }}
      <div class="pagination-bar" style="display:flex;justify-content:space-between;align-items:center;margin-top:16px;padding:8px 0;border-top:1px solid var(--line)">
        <div style="font-size:13px;color:var(--muted)">
          Showing {{ .ShowingStart }}–{{ .ShowingEnd }} of {{ .TotalSamples }} samples
        </div>
        <div style="display:flex;gap:8px">
          {{ if .HasPrev }}
          <a href="{{ .PrevLink }}" class="btn-page">← Previous</a>
          {{ end }}
          {{ if .HasNext }}
          <a href="{{ .NextLink }}" class="btn-page">Next →</a>
          {{ end }}
        </div>
      </div>
      {{ end }}
      {{ end }}

      <div class="card-footer">
        <span>{{ .ArtifactFooter }}</span>
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
  {{- if .HasPreviewableArtifacts }}
  <script>
  (() => {
    const maxPreviewChars = 128 * 1024;
    document.querySelectorAll("details.artifact-preview[data-artifact-url]").forEach((details) => {
      const pre = details.querySelector(".artifact-preview-content");
      if (!pre) return;
      let state = "idle";
      details.addEventListener("toggle", async () => {
        if (!details.open || state === "loading" || state === "loaded") return;
        state = "loading";
        pre.textContent = "Loading…";
        try {
          const response = await fetch(details.dataset.artifactUrl, { headers: { Accept: "text/plain" } });
          if (!response.ok) throw new Error("HTTP " + response.status);
          let text = await response.text();
          if (text.length > maxPreviewChars) {
            text = text.slice(0, maxPreviewChars) + "\n\n… preview truncated; use View or Download for full file.";
          }
          pre.textContent = text === "" ? "(empty file)" : text;
          state = "loaded";
        } catch (error) {
          pre.textContent = "Failed to load preview (" + (error && error.message ? error.message : "error") + "). Use View or Download.";
          state = "idle";
        }
      });
    });
  })();
  </script>
  {{- end }}
  {{- if .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>
`

const sampleScorersCSS = `
.scorers-section { margin: 16px 24px 0; padding: 12px 16px; background: var(--canvas); border: 1px solid var(--line); border-radius: 8px; }
.scorers-table { width: 100%; border-collapse: collapse; font-size: 13px; background: var(--surface); border: 1px solid var(--line); border-radius: 6px; overflow: hidden; }
.scorers-table th { text-align: left; color: var(--muted); font-weight: 500; font-size: 12px; padding: 6px 10px; border-bottom: 1px solid var(--line); background: var(--canvas); }
.scorers-table td { padding: 7px 10px; border-bottom: 1px solid var(--line); vertical-align: top; }
.scorers-table tbody tr:last-child td { border-bottom: none; }
.scorer-name, .scorer-score { white-space: nowrap; }
.scorer-primary-badge { display: inline-block; margin-left: 6px; padding: 1px 6px; border-radius: 999px; font-family: var(--sans); font-size: 11px; font-weight: 600; background: var(--indigo-soft); color: var(--indigo); }
.scorer-explanation { font-family: var(--mono); font-size: 12px; color: var(--ink-2); white-space: pre-wrap; word-break: break-word; }
`

const sampleTranscriptTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .SampleID }} · {{ .EvalID }} · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  <style>` + baseCSS + trajectoryCSS + sampleScorersCSS + copyMarkdownCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="breadcrumb">
        {{- if .Repo.Host }}
        <a href="{{ if .OverviewLink }}{{ .OverviewLink }}{{ else }}{{ repoLink .Repo "" .LinkNamespace }}{{ end }}">Overview</a> / <a href="{{ if .EvalDetailLink }}{{ .EvalDetailLink }}{{ else }}{{ repoLink .Repo (printf "/eval/%s" (escapeEvalPath .EvalID)) .LinkNamespace }}{{ end }}" class="mono">{{ .EvalID }}</a> / <span class="mono">Sample {{ .SampleID }}</span>
        {{- else }}
        <a href="/runs">Runs</a> / <a href="/runs/{{ .Namespace }}/{{ .RunName }}">{{ .RunName }}</a> / <a href="/runs/{{ .Namespace }}/{{ .RunName }}/evals/{{ .EscapedEvalID }}/samples">{{ .EvalID }}</a> / <span class="mono">{{ .SampleID }}</span>
        {{- end }}
      </div>

      <div class="card-header" style="align-items:flex-start;flex-direction:column;gap:8px">
        <h2 style="font-size:20px;font-weight:600;margin:0">
          <span class="mono">{{ .SampleID }}</span> · <span class="chip chip-{{ .StatusClass }}">{{ .StatusUpper }}</span> · {{ .LatencyStr }} · {{ .TokensStr }} tokens
        </h2>
        <div class="meta mono" style="font-size:12px;color:var(--muted);display:flex;align-items:center;flex-wrap:wrap;gap:6px">
          {{- if .Repo.Host }}<a href="{{ if .RunLink }}{{ .RunLink }}{{ else }}{{ repoLink .Repo (printf "/runs/%s" .RunName) .LinkNamespace }}{{ end }}" class="run-meta-badge mono">Run {{ .RunName }}</a><span>·</span><a href="{{ if .SamplesLink }}{{ .SamplesLink }}{{ else }}{{ repoLink .Repo (printf "/runs/%s/evals/%s/samples" .RunName .EscapedEvalID) .LinkNamespace }}{{ end }}" style="color:var(--muted)">All samples</a>{{- if or .LogPath .MarkdownLink .JSONLink }}<span>·</span>{{- end }}{{- end }}
          {{- if .LogPath }}<span class="log-path mono" title="{{ .LogPath }}">{{ logLabel .LogPath }}</span>{{- if or .MarkdownLink .JSONLink }}<span>·</span>{{- end }}{{- end }}
          {{- if .MarkdownLink }}{{ template "copy_markdown_button" .MarkdownLink }}<a href="{{ .MarkdownLink }}" style="color:var(--muted)">Markdown</a>{{- if .JSONLink }}<span>·</span>{{- end }}{{- end }}
          {{- if .JSONLink }}<a href="{{ .JSONLink }}" style="color:var(--muted)">JSON</a>{{- end }}
        </div>
      </div>
      {{- if .Error }}
      <div class="msg-alert" style="margin:16px 24px 0">
        <strong>Error:</strong> <span class="mono" style="white-space:pre-wrap;word-break:break-word">{{ .Error }}</span>
      </div>
      {{- end }}
      {{- if .Artifacts }}
      <section class="artifacts-section artifacts-section-compact" id="logs-artifacts">
        <div class="artifacts-header">
          <h3 class="artifacts-title">Logs &amp; Artifacts</h3>
          {{- if .EvalLogsLink }}
          <a href="{{ .EvalLogsLink }}" class="artifacts-eval-link">Eval logs</a>
          {{- end }}
        </div>
        <div class="artifacts-chips">
          {{- range .Artifacts }}
          {{- if .Link }}
          <a href="{{ .Link }}" class="artifact-chip mono" target="_blank" rel="noopener noreferrer">{{ .Name }} <span class="artifact-chip-size">{{ .SizeText }}</span></a>
          {{- else }}
          <span class="artifact-chip mono">{{ .Name }} <span class="artifact-chip-size">{{ .SizeText }}</span></span>
          {{- end }}
          {{- end }}
        </div>
      </section>
      {{- end }}

      {{ if .StorageMessage }}
      <div class="msg-alert" style="margin-bottom:16px">
        {{ .StorageMessage }}
      </div>
      {{ else if .LoadErrorMessage }}
      <div class="msg-alert" style="margin-bottom:16px">
        {{ .LoadErrorMessage }}
      </div>
      {{ else if .IsTruncatedLog }}
      <div class="msg-alert" style="margin-bottom:16px">
        <strong>Log Truncated:</strong> {{ .TruncatedMessage }}
      </div>
      {{ else }}

      {{- if gt (len .Scores) 1 }}
      <section class="scorers-section" id="scorers">
        <div class="artifacts-header">
          <h3 class="artifacts-title">Scorers</h3>
        </div>
        <table class="scorers-table">
          <thead>
            <tr>
              <th>Scorer</th>
              <th>Score</th>
              <th>Explanation</th>
            </tr>
          </thead>
          <tbody>
            {{- range .Scores }}
            <tr>
              <td class="mono scorer-name">{{ .Name }}{{- if .Primary }}<span class="scorer-primary-badge">primary</span>{{- end }}</td>
              <td class="num scorer-score">{{ .Score }}</td>
              <td class="scorer-explanation">{{ if .Explanation }}{{ .Explanation }}{{ else }}—{{ end }}</td>
            </tr>
            {{- end }}
          </tbody>
        </table>
      </section>
      {{- end }}

      {{- if .HasCollapsibleRows }}
      <div class="transcript-toolbar">
        <span class="transcript-toolbar-meta">{{ .CollapsibleCount }} large {{ if eq .CollapsibleCount 1 }}section{{ else }}sections{{ end }}</span>
        {{- if .ExpandAll }}
        <a class="btn-page" href="{{ if .CollapseAllLink }}{{ .CollapseAllLink }}{{ else }}?{{ end }}">Collapse all</a>
        {{- else }}
        <a class="btn-page" href="{{ if .ExpandAllLink }}{{ .ExpandAllLink }}{{ else }}?expand=all{{ end }}">Expand all</a>
        {{- end }}
      </div>
      {{- end }}

      {{- $notes := .NoteRows }}
      {{- if $notes }}
      <div class="eval-notes" style="margin-top:20px">
        {{- range $notes }}
        {{- if .Collapsible }}
        <details class="ev {{ .Class }}"{{ if $.ExpandAll }} open{{ end }}>
          <summary class="ev-summary">
            <span class="k">{{ .Kind }}</span>
            <span class="ev-preview">{{ .Preview }}</span>
            <span class="ev-meta">{{ .SizeSummary }}</span>
          </summary>
          <div class="ev-body">
            <pre class="b">{{ .Content }}</pre>
          </div>
        </details>
        {{- else }}
        <div class="ev {{ .Class }}">
          <span class="k">{{ .Kind }}</span>
          <pre class="b">{{ .Content }}</pre>
        </div>
        {{- end }}
        {{- end }}
      </div>
      {{- end }}

      <div class="transcript" style="margin-top:20px">
        {{ range .Rows }}
        {{- if .Collapsible }}
        <details class="ev{{ if .Class }} {{ .Class }}{{ end }}"{{ if $.ExpandAll }} open{{ end }}>
          <summary class="ev-summary">
            <span class="k">{{ .Kind }}</span>
            <span class="ev-preview">{{ .Preview }}</span>
            <span class="ev-meta">{{ .SizeSummary }}</span>
          </summary>
          <div class="ev-body">
            <pre class="b">{{ .Content }}</pre>
          </div>
        </details>
        {{- else }}
        <div class="ev {{ .Class }}">
          <span class="k">{{ .Kind }}</span>
          <pre class="b">{{ .Content }}</pre>
        </div>
        {{- end }}
        {{ else }}
        <div class="empty-state">No transcript events recorded for this sample.</div>
        {{ end }}

        {{ if .IsEventsTruncated }}
        <div class="truncation-marker mono" style="margin-top:12px;padding:10px 14px;background:var(--neutral-soft);color:var(--muted);border-radius:6px;font-size:13px;text-align:center">
          {{ .EventsTruncatedMessage }}
        </div>
        {{ end }}
      </div>
      {{ end }}

      <div class="card-footer">
        <span>{{ .ArtifactFooter }}</span>
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
  {{- if .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>
`

var funcMap = template.FuncMap{
	"repoLink":                repoLink,
	"repoIndexLink":           repoIndexLink,
	"runLink":                 runLink,
	"escapeEvalPath":          escapeEvalPath,
	"evidenceReasonChipClass": evidenceReasonChipClass,
	"logLabel":                FormatLogLabel,
	"metricLink": func(linkNamespace, metric, selectedEvalSet string) string {
		values := url.Values{}
		values.Set("metric", metric)
		if linkNamespace != "" {
			values.Set("namespace", linkNamespace)
		}
		if selectedEvalSet != "" {
			values.Set("evalSet", selectedEvalSet)
		}
		return "?" + values.Encode()
	},
	"comparisonMetricLink": func(linkNamespace, metric, selectedComparison, selectedEvalSet string) string {
		values := url.Values{}
		values.Set("metric", metric)
		if linkNamespace != "" {
			values.Set("namespace", linkNamespace)
		}
		if selectedComparison != "" {
			values.Set("comparison", selectedComparison)
		}
		if selectedEvalSet != "" {
			values.Set("evalSet", selectedEvalSet)
		}
		return "?" + values.Encode()
	},
}

const evalSetFilterBarPartial = `{{ define "evalset_filter_bar" }}
        <div class="metric-filter-bar" style="margin:0 0 14px" aria-label="EvalSet filters">
          <span class="filter-label">EvalSet:</span>
          {{- range . }}
          <a href="{{ .Link }}" class="filter-chip{{ if .Active }} active{{ end }}"><span{{ if .Name }} class="mono"{{ end }}>{{ .Label }}</span> <span style="font-size:11px;opacity:0.8">({{ .Count }})</span></a>
          {{- end }}
        </div>
{{ end }}`

const suiteEstimateBannerPartial = `{{ define "suite_estimate_banner" }}
        <div class="suite-estimate-banner" style="margin:14px 0;padding:12px 16px;border:1px solid var(--border);border-radius:8px;background:var(--surface-alt, #f8fafc)">
          <div style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:8px;margin-bottom:8px">
            <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
              <strong style="font-size:14px">Estimated full-suite score</strong>
              <span class="chip neutral"><span class="dot"></span>modeled from subset</span>
              {{- if not .HasFullStrataCoverage }}
              <span class="chip warn"><span class="dot"></span>partial strata coverage</span>
              {{- end }}
            </div>
            <div class="mono" style="font-size:13px;color:var(--muted)">{{ .CoverageText }} ({{ .CoveragePercent }})</div>
          </div>
          <div class="meta-grid" style="margin:0">
            <div class="meta-tile">
              <div class="label">Estimated Full Suite (95% CI)</div>
              <div class="value num"{{ if .ScoreMethodTooltip }} title="{{ .ScoreMethodTooltip }}"{{ end }}>{{ .Score }} <span style="font-size:13px;font-weight:normal;color:var(--muted)">{{ .ScoreCI }}</span></div>
            </div>
            {{- if .BaselineScore }}
            <div class="meta-tile">
              <div class="label">Baseline Full Suite</div>
              <div class="value num">{{ .BaselineScore }}</div>
            </div>
            {{- end }}
            {{- if .Delta }}
            <div class="meta-tile">
              <div class="label">Estimated Full-Suite Δ (95% CI)</div>
              <div class="value num"{{ if .DeltaMethodTooltip }} title="{{ .DeltaMethodTooltip }}"{{ end }}>{{ .Delta }}{{ if .DeltaCI }} <span style="font-size:13px;font-weight:normal;color:var(--muted)">{{ .DeltaCI }}</span>{{ end }}</div>
            </div>
            {{- end }}
          </div>
          {{- if .Strata }}
          <div style="margin-top:8px;font-size:12px;color:var(--muted);display:flex;flex-wrap:wrap;gap:12px">
            {{- range .Strata }}
            <span class="mono">{{ .Name }}: {{ .EvaluatedEvals }}/{{ .TotalEvals }} ({{ .WeightPercent }}){{ if .CandidateScore }} · {{ .CandidateScore }}{{ end }}{{ if .Delta }} ({{ .Delta }}){{ end }}</span>
            {{- end }}
          </div>
          {{- end }}
        </div>
{{ end }}`

func parseTemplate(name, text string) *template.Template {
	t := template.New(name).Funcs(funcMap)
	template.Must(t.Parse(repoHeaderPartial))
	template.Must(t.Parse(suiteEstimateBannerPartial))
	template.Must(t.Parse(evalSetFilterBarPartial))
	template.Must(t.Parse(copyMarkdownButtonPartial))
	template.Must(t.Parse(copyMarkdownScriptPartial))
	return template.Must(t.Parse(text))
}

func parseComparisonsListTemplate(name, text string) *template.Template {
	t := template.New(name).Funcs(funcMap)
	template.Must(t.Parse(repoHeaderPartial))
	template.Must(t.Parse(comparisonCellTemplate))
	template.Must(t.Parse(deltaStripTemplate))
	return template.Must(t.Parse(text))
}

func parseComparisonDetailTemplate(name, text string) *template.Template {
	t := template.New(name).Funcs(funcMap)
	template.Must(t.Parse(repoHeaderPartial))
	template.Must(t.Parse(suiteEstimateBannerPartial))
	template.Must(t.Parse(evalSetFilterBarPartial))
	template.Must(t.Parse(copyMarkdownButtonPartial))
	template.Must(t.Parse(copyMarkdownScriptPartial))
	template.Must(t.Parse(ComparisonTableTemplate))
	template.Must(t.Parse(deltaStripTemplate))
	template.Must(t.Parse(reasonSegmentsTemplate))
	template.Must(t.Parse(evidenceSummaryTemplate))
	return template.Must(t.Parse(text))
}

const runManifestCSS = `
.breadcrumb { font-size: 13px; color: var(--muted); padding: 14px 24px; border-bottom: 1px solid var(--line); background: var(--canvas); display: flex; align-items: center; gap: 6px; }
.breadcrumb a { color: var(--indigo); text-decoration: none; }
.breadcrumb a:hover { text-decoration: underline; }
.btn-page { font-size: 13px; padding: 4px 10px; border: 1px solid var(--line); border-radius: 4px; color: var(--ink); text-decoration: none; background: var(--surface); }
.btn-page:hover { background: var(--canvas); text-decoration: none; }
.manifest-actions { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
.manifest-json { margin: 0; padding: 16px; background: var(--canvas); border: 1px solid var(--line); border-radius: 8px; font-family: var(--mono); font-size: 13px; line-height: 1.5; color: var(--ink); overflow-x: auto; white-space: pre; }
`

const runManifestTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .RunName }} · Manifest · eval-runner</title>
  <style>` + baseCSS + runManifestCSS + `</style>
</head>
<body>{{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="breadcrumb">
        <a href="{{ if .Repo.Host }}{{ repoLink .Repo "/runs" .LinkNamespace }}{{ else }}/runs{{ end }}">Runs</a> / <a href="{{ .RunLink }}" class="mono">{{ .RunName }}</a> / <span class="mono">manifest.json</span>
      </div>
      <div class="card-header">
        <div>
          <h1 class="card-title mono" style="font-size:20px">manifest.json</h1>
          <div class="mono" style="font-size:12px;color:var(--muted);margin-top:6px;display:flex;align-items:center;flex-wrap:wrap;gap:6px">
            <span>Run {{ .RunName }}</span>{{- if .Commit }}<span>·</span><span>commit {{ .Commit }}</span>{{- end }}{{- if .Model }}<span>·</span><span>{{ .Model }}</span>{{- end }}{{- if .ManifestPath }}<span>·</span><span class="log-path" title="{{ .ManifestPath }}">{{ .ManifestPath }}</span>{{- end }}
          </div>
        </div>
        <div class="manifest-actions">
          {{- if and .ManifestJSON .RawManifestLink }}
          <a href="{{ .RawManifestLink }}" class="btn-page">Raw JSON</a>
          <a href="{{ .RawManifestLink }}" download="manifest.json" class="btn-page">Download</a>
          {{- end }}
          <a href="{{ .RunLink }}" style="font-size:13px;color:var(--muted)">← Back to Run</a>
        </div>
      </div>
      <div class="card-body">
        {{- if .StorageMessage }}
        <div class="msg-alert" style="margin-top:0">{{ .StorageMessage }}</div>
        {{- else if .LoadErrorMessage }}
        <div class="msg-alert" style="margin-top:0">{{ .LoadErrorMessage }}</div>
        {{- else }}
        <pre class="manifest-json">{{ .ManifestJSON }}</pre>
        {{- end }}
      </div>
      <div class="card-footer">
        <span>{{ .ArtifactFooter }}</span>
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
</body>
</html>
`

var (
	tmplRunsList         = parseTemplate("runs_list", runsListTemplate)
	tmplRunDetail        = parseTemplate("run_detail", runDetailTemplate)
	tmplRunManifest      = parseTemplate("run_manifest", runManifestTemplate)
	tmplComparisonsList  = parseComparisonsListTemplate("comparisons_list", comparisonsListTemplate)
	tmplComparisonTable  = template.Must(template.New("comparison_table").Funcs(funcMap).Parse(ComparisonTableTemplate))
	tmplComparisonDetail = parseComparisonDetailTemplate("comparison_detail", comparisonDetailTemplate)
	tmplEvalSamplesList  = parseTemplate("eval_samples_list", evalSamplesListTemplate)
	tmplSampleTranscript = parseTemplate("sample_transcript", sampleTranscriptTemplate)
	tmplPullsList        = parseTemplate("pulls_list", pullsListTemplate)
	tmplPullDetail       = parseTemplate("pull_detail", pullDetailTemplate)
	tmplSeriesList       = parseTemplate("series_list", seriesListTemplate)
	tmplSeriesDetail     = parseTemplate("series_detail", seriesDetailTemplate)
	tmplRepoIndex        = parseTemplate("repo_index", repoIndexTemplate)
	tmplRepoOverview     = parseTemplate("repo_overview", repoOverviewTemplate)
	tmplEvalSetCompare   = parseTemplate("evalset_compare", evalSetCompareTemplate)
	tmplRepoSuiteDetail  = parseTemplate("repo_suite_detail", repoSuiteDetailTemplate)
	tmplRepoEvalDetail   = parseTemplate("repo_eval_detail", repoEvalDetailTemplate)

	// TmplComparisonTable is the parsed template for the comparison table sub-template.
	TmplComparisonTable = tmplComparisonTable
)

const pullsListTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Pull Requests · eval-runner</title>
  <style>` + baseCSS + `
.state-filter { color: var(--muted); text-decoration: none; }
.state-filter:hover { color: var(--ink); text-decoration: underline; }
.state-filter.active { color: var(--ink); font-weight: 600; text-decoration: none; }
.chip.open { background: var(--good-soft); color: var(--good); }
.chip.merged { background: #F3E8FF; color: #7E22CE; }
.chip.closed { background: var(--bad-soft); color: var(--bad); }
</style>
</head>
<body>
  {{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">Pull Requests</h1>
        <div style="font-size:13px;display:flex;align-items:center;gap:6px">
          <a href="{{ .OpenLink }}" class="state-filter{{ if eq .State "open" }} active{{ end }}">Open {{ .OpenCount }}</a>
          <span style="color:var(--muted)">·</span>
          <a href="{{ .ClosedLink }}" class="state-filter{{ if eq .State "closed" }} active{{ end }}">Closed {{ .ClosedCount }}</a>
          <span style="color:var(--muted)">·</span>
          <a href="{{ .AllLink }}" class="state-filter{{ if or (eq .State "all") (eq .State "") }} active{{ end }}">All</a>
        </div>
      </div>
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              {{- if not .Repo.Host }}
              <th>Repository</th>
              {{- end }}
              <th>PR</th>
              <th>Base → Head</th>
              <th>Verdict</th>
              <th>Samples</th>
              <th>Batches</th>
              <th>Completed</th>
              <th>Age</th>
              <th>Comparison</th>
            </tr>
          </thead>
          <tbody>
            {{ range .Pulls }}
            <tr>
              {{- if not $.Repo.Host }}
              <td><a href="{{ .RepoLink }}" style="font-weight:600">{{ .Repository }}</a></td>
              {{- end }}
              <td><a href="{{ .HistoryLink }}" style="font-weight:600">#{{ .Number }}</a> <span class="chip {{ .StateChip }}"><span class="dot"></span>{{ .State }}</span> <a href="{{ .GitHubURL }}" target="_blank" rel="noopener" style="font-size:12px;color:var(--muted);margin-left:4px">GitHub ↗</a></td>
              <td><span class="mono" style="font-size:13px">{{ if .BaseSHAShort }}{{ .BaseSHAShort }} → {{ end }}{{ .HeadSHAShort }}</span></td>
              <td><span class="chip {{ .VerdictChip }}"><span class="dot"></span>{{ .Verdict }}</span>{{ if ne .PImprovement "—" }} <span class="mono" style="font-size:12px;color:var(--muted)">(P={{ .PImprovement }})</span>{{ end }}</td>
              <td class="num">{{ .SamplesRun }}</td>
              <td class="num">{{ .Batches }}</td>
              <td style="color:var(--muted);font-size:13px">{{ .CompletionTime }}</td>
              <td style="color:var(--muted);font-size:13px">{{ .Age }}</td>
              <td><a href="{{ .ComparisonLink }}" class="mono" style="font-size:13px">{{ .ComparisonName }}</a></td>
            </tr>
            {{ else }}
            <tr>
              <td colspan="{{ if .Repo.Host }}8{{ else }}9{{ end }}" class="empty-state">No pull requests found.</td>
            </tr>
            {{ end }}
          </tbody>
        </table>
      </div>
      {{ if or .HasPrev .HasMore }}
      <div class="pagination" style="padding:14px 24px;border-top:1px solid var(--line);display:flex;justify-content:space-between;align-items:center;font-size:13px">
        <div>
          {{ if .HasPrev }}<a href="{{ .PrevLink }}">← Previous</a>{{ end }}
        </div>
        <div style="color:var(--muted)">{{ .ShowingRange }}</div>
        <div>
          {{ if .HasMore }}<a href="{{ .NextLink }}">More →</a>{{ end }}
        </div>
      </div>
      {{ end }}
    </div>
  </main>
</body>
</html>
`

const pullDetailTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .Repository }} #{{ .Number }} · Pull Request · eval-runner</title>
  <style>` + baseCSS + `</style>
</head>
<body>
  {{ template "repo_header" . }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <div style="display:flex;align-items:center;gap:12px">
          <h1 class="card-title">{{ if not .Repo.Host }}{{ .Repository }} {{ end }}<a href="{{ .GitHubURL }}" target="_blank" rel="noopener">#{{ .Number }}</a></h1>
        </div>
        <div style="font-size:13px;color:var(--muted)">{{ if .LatestLink }}<a href="{{ .LatestLink }}">Latest comparison</a> · {{ end }}<a href="{{ .BackLink }}">← Back to Pull Requests</a></div>
      </div>
      <div class="card-body">
        <div style="overflow-x:auto">
          <table class="ci">
            <thead>
              <tr>
                <th>Comparison</th>
                <th>Head</th>
                <th>Base</th>
                <th>Candidate Run</th>
                <th>Baseline Run</th>
                <th>Verdict</th>
                <th>P(imp)</th>
                <th>Samples</th>
                <th>Batches</th>
                <th>Completed</th>
                <th>Age</th>
              </tr>
            </thead>
            <tbody>
              {{ range .Comparisons }}
              <tr>
                <td><a href="{{ .Link }}" class="mono" style="font-weight:600">{{ .Name }}</a></td>
                <td><span class="mono" style="font-size:13px">{{ .HeadSHAShort }}</span></td>
                <td><span class="mono" style="font-size:13px">{{ .BaseSHAShort }}</span></td>
                <td>{{ if .CandidateRun }}<a href="{{ .CandidateLink }}" class="mono" style="font-size:13px">{{ .CandidateRun }}</a>{{ else }}<span style="color:var(--muted)">—</span>{{ end }}</td>
                <td>{{ if .BaselineRun }}<a href="{{ .BaselineLink }}" class="mono" style="font-size:13px">{{ .BaselineRun }}</a>{{ else }}<span style="color:var(--muted)">—</span>{{ end }}</td>
                <td><span class="chip {{ .VerdictChip }}"><span class="dot"></span>{{ .Verdict }}</span></td>
                <td class="num">{{ .PImprovement }}</td>
                <td class="num">{{ .SamplesRun }}</td>
                <td class="num">{{ .Batches }}</td>
                <td style="color:var(--muted);font-size:13px">{{ .CompletionTime }}</td>
                <td style="color:var(--muted);font-size:13px">{{ .Age }}</td>
              </tr>
              {{ else }}
              <tr>
                <td colspan="11" class="empty-state">No comparisons recorded for this pull request.</td>
              </tr>
              {{ end }}
            </tbody>
          </table>
        </div>
      </div>
      <div class="card-footer">
        {{- if not .Repo.Host }}
        <span><b>Repository:</b> {{ .Repository }}</span>
        {{- end }}
        <span><b>PR:</b> <a href="{{ .GitHubURL }}" target="_blank" rel="noopener">#{{ .Number }}</a></span>
        <span><b>Comparisons:</b> {{ .TotalCount }}</span>
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
</body>
</html>
`

// RenderPullsList renders the pull requests list template to the given writer.
func RenderPullsList(w io.Writer, view PullRequestsListView) error {
	return tmplPullsList.Execute(w, view)
}

// RenderPullDetail renders the pull request detail template to the given writer.
func RenderPullDetail(w io.Writer, view PullRequestDetailView) error {
	return tmplPullDetail.Execute(w, view)
}

// RenderEvalSamplesList renders the eval samples list template to the given writer.
func RenderEvalSamplesList(w io.Writer, view EvalSamplesListView) error {
	return tmplEvalSamplesList.Execute(w, view)
}

// RenderSampleTranscript renders the sample transcript template to the given writer.
func RenderSampleTranscript(w io.Writer, view SampleTranscriptView) error {
	return tmplSampleTranscript.Execute(w, view)
}

// RenderComparisonTable renders the comparison table sub-template to the given writer.
func RenderComparisonTable(w io.Writer, view ComparisonTableView) error {
	if view.Metric == "" {
		view.Metric = MetricFilterAll
	}
	if view.BaselineLabel == "" {
		view.BaselineLabel = "baseline"
	}
	if view.CandidateLabel == "" {
		view.CandidateLabel = "candidate"
	}
	if !view.HasTokens {
		for _, t := range view.Evals {
			if t.Tokens != nil {
				view.HasTokens = true
				break
			}
		}
	}
	if !view.HasLatency {
		for _, t := range view.Evals {
			if t.LatencyStr != "" || t.CandLatencyStr != "" || t.BaseLatencyStr != "" {
				view.HasLatency = true
				break
			}
		}
	}
	if !view.HasCost {
		for _, t := range view.Evals {
			if t.CostStr != "" || t.CandCostStr != "" || t.BaseCostStr != "" {
				view.HasCost = true
				break
			}
		}
	}
	return tmplComparisonTable.ExecuteTemplate(w, "comparison_table", view)
}

const seriesListTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Series · eval-runner</title>
  <style>` + baseCSS + `</style>
</head>
<body>
  <header class="header-bar">
    <div class="header-brand">
      <a href="/runs" class="header-logo">{{ template "wordmark" }}</a>
      <nav class="nav-links">
        <a href="/pulls" class="nav-link {{ if eq .ActiveTab "pulls" }}active{{ end }}">Pull Requests</a>
        <a href="/runs" class="nav-link {{ if eq .ActiveTab "runs" }}active{{ end }}">Runs</a>
        <a href="/comparisons" class="nav-link {{ if eq .ActiveTab "comparisons" }}active{{ end }}">Comparisons</a>
        <a href="/series" class="nav-link {{ if eq .ActiveTab "series" }}active{{ end }}">Series</a>
      </nav>
    </div>
    {{- if .LinkNamespace }}
    <span class="badge chip neutral mono" style="font-size:12px">namespace: {{ .LinkNamespace }}</span>
    {{- end }}
  </header>

  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">Main-Branch Series</h1>
        <span style="font-size:13px;color:var(--muted)">{{ .TotalCount }} total</span>
      </div>
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Repository</th>
              <th>Branch</th>
              <th>Runs</th>
              <th>Last Move</th>
              <th>Action</th>
            </tr>
          </thead>
          <tbody>
            {{ range .Series }}
            <tr>
              <td><a href="{{ .Link }}" style="font-weight:600">{{ .Repository }}</a></td>
              <td><span class="mono" style="font-size:13px">{{ .Branch }}</span></td>
              <td class="num">{{ .RunCount }}</td>
              <td class="num" style="font-size:13px">{{ if .LastMove }}<span class="chip {{ .LastMoveChip }}" title="{{ .LastMoveMethod }}">{{ .LastMoveStr }}</span>{{ else }}—{{ end }}</td>
              <td><a href="{{ .Link }}" class="mono" style="font-size:13px">view series →</a></td>
            </tr>
            {{ else }}
            <tr>
              <td colspan="5" class="empty-state">No series found.</td>
            </tr>
            {{ end }}
          </tbody>
        </table>
      </div>
    </div>
  </main>
</body>
</html>
`

const seriesDetailTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .Repository }} ({{ .Branch }}) · Series · eval-runner</title>
  <style>` + baseCSS + `</style>
</head>
<body>
{{- if .Repo.Host }}
{{ template "repo_header" . }}
{{- else }}
  <header class="header-bar">
    <div class="header-brand">
      <a href="/runs" class="header-logo">{{ template "wordmark" }}</a>
      <nav class="nav-links">
        <a href="/pulls" class="nav-link {{ if eq .ActiveTab "pulls" }}active{{ end }}">Pull Requests</a>
        <a href="/runs" class="nav-link {{ if eq .ActiveTab "runs" }}active{{ end }}">Runs</a>
        <a href="/comparisons" class="nav-link {{ if eq .ActiveTab "comparisons" }}active{{ end }}">Comparisons</a>
        <a href="/series" class="nav-link {{ if eq .ActiveTab "series" }}active{{ end }}">Series</a>
      </nav>
    </div>
    {{- if .LinkNamespace }}
    <span class="badge chip neutral mono" style="font-size:12px">namespace: {{ .LinkNamespace }}</span>
    {{- end }}
  </header>
{{- end }}

  <main class="container">
    <div class="card">
      <div class="card-header">
        <div>
          <h1 class="card-title">
            {{- if not .Repo.Host }}
            <span>{{ .Repository }}</span>
            {{- end }}
            <span class="mono" style="font-size:16px;color:var(--muted);font-weight:normal">({{ .Branch }})</span>
          </h1>
          <div style="font-size:13px;color:var(--muted);margin-top:4px"><a href="{{ .BackLink }}">← Back to Series</a></div>
        </div>
        <span style="font-size:13px;color:var(--muted)">showing last {{ len .Items }} of {{ .TotalRuns }} commits</span>
      </div>
      <div class="card-body">
        {{- if .OrderedNote }}
        <div style="font-size:13px;color:var(--muted);margin-bottom:12px">{{ .OrderedNote }}</div>
        {{- end }}
        {{- if or .CohortsLink .Evals }}
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:16px">
          {{- if .CohortsLink }}
          <a href="{{ .CohortsLink }}" class="chip {{ if .IsCohortsView }}good{{ else }}neutral{{ end }} mono" style="font-size:12px">Cohorts</a>
          {{- end }}
          {{- if .Evals }}
          <span style="font-size:13px;font-weight:600;color:var(--muted)">Eval:</span>
          {{ range .Evals }}
          <a href="{{ .Link }}" class="chip {{ if and (not $.IsCohortsView) .Active }}good{{ else }}neutral{{ end }} mono" style="font-size:12px">{{ .ID }}</a>
          {{ end }}
          {{- end }}
        </div>
        {{- end }}
        {{- if .IsCohortsView }}
        <div class="mono" style="font-weight:600;font-size:15px;margin-bottom:4px">Cohorts</div>
        <div style="font-size:13px;color:var(--muted);margin-bottom:12px">Mean score per cohort over commits · 95% CI shaded · pooled Wilson</div>
        {{- if .CohortLegend }}
        <div style="display:flex;align-items:center;gap:16px;flex-wrap:wrap;margin-bottom:16px;font-size:13px">
          {{ range .CohortLegend }}
          <span style="display:inline-flex;align-items:center;gap:6px">
            <svg width="12" height="12" aria-hidden="true"><rect width="12" height="12" rx="2" fill="{{ .Color }}"/></svg>
            <span style="font-weight:600">{{ .Name }}</span>
            <span style="color:var(--muted)">({{ .Count }} {{ if eq .Count 1 }}eval{{ else }}evals{{ end }})</span>
          </span>
          {{ end }}
        </div>
        {{- end }}
        {{- else }}
        {{- if .SelectedEval }}
        <div class="mono" style="font-weight:600;font-size:15px;margin-bottom:12px">{{ .SelectedEval }}</div>
        {{- end }}
        {{- end }}

        <div style="overflow-x:auto">
          <svg viewBox="{{ .SVG.ViewBox }}" width="100%" height="220" style="max-width:640px;display:block">
            <!-- Y-Axis Grid Lines & Labels -->
            {{ range .SVG.YAxisTicks }}
            <line x1="{{ $.SVG.X0 }}" y1="{{ .Y1 }}" x2="{{ $.SVG.X1 }}" y2="{{ .Y1 }}" stroke="var(--line)" stroke-width="1" stroke-dasharray="3,3"/>
            <text x="{{ .X }}" y="{{ .Y }}" text-anchor="end" font-size="11" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
            {{ end }}

            <!-- Axes -->
            <line x1="{{ .SVG.X0 }}" y1="{{ .SVG.Y1 }}" x2="{{ .SVG.X1 }}" y2="{{ .SVG.Y1 }}" stroke="var(--line)" stroke-width="1"/>
            <line x1="{{ .SVG.X0 }}" y1="{{ .SVG.Y0 }}" x2="{{ .SVG.X0 }}" y2="{{ .SVG.Y1 }}" stroke="var(--line)" stroke-width="1"/>

            <!-- Shaded CI Polygons -->
            {{ range $i, $poly := .SVG.Polygons }}
            <polygon points="{{ $poly }}" fill="{{ if $.SVG.PolygonFills }}{{ index $.SVG.PolygonFills $i }}{{ else }}var(--indigo){{ end }}" fill-opacity="0.15" stroke="none"/>
            {{ end }}
            {{- if .SVG.Annotations }}

            <!-- Annotations -->
            {{ range .SVG.Annotations }}
            <line x1="{{ .X }}" y1="{{ .Y1 }}" x2="{{ .X }}" y2="{{ .Y2 }}" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--teal){{ end }}" stroke-dasharray="4,4" stroke-width="1.5"/>
            <text x="{{ .TextX }}" y="{{ .TextY }}" fill="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--teal){{ end }}" font-size="10" font-family="var(--sans)" font-weight="600"{{ if .TextAnchor }} text-anchor="{{ .TextAnchor }}"{{ end }}>{{ .Text }}</text>
            {{ end }}
            {{- end }}

            <!-- Polylines -->
            {{ range .SVG.Polylines }}
            <polyline points="{{ .Points }}" fill="none" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="2"/>
            {{ end }}

            <!-- Data Points -->
            {{ range .SVG.Circles }}
            {{ if .Title }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ if .Fill }}{{ .Fill }}{{ else }}var(--indigo){{ end }}" stroke="#fff" stroke-width="2"><title>{{ .Title }}</title></circle>{{ else }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ if .Fill }}{{ .Fill }}{{ else }}var(--indigo){{ end }}" stroke="#fff" stroke-width="2"/>{{ end }}
            {{ end }}

            <!-- X-Axis Ticks & Labels -->
            {{ range .SVG.XAxisTicks }}
            <line x1="{{ .X }}" y1="{{ .Y1 }}" x2="{{ .X }}" y2="{{ .Y2 }}" stroke="var(--line)" stroke-width="1"/>
            <text x="{{ .X }}" y="{{ .TextY }}" text-anchor="middle" font-size="11" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
            {{ end }}
          </svg>
        </div>
        {{- if .IsCohortsView }}
        <div style="overflow-x:auto;margin-top:20px">
          <table class="ci">
            <thead>
              <tr>
                <th>Cohort</th>
                <th>Evals</th>
                <th>First Seen Commit</th>
                <th>Latest Mean</th>
                <th>95% CI</th>
              </tr>
            </thead>
            <tbody>
              {{ range .CohortRows }}
              <tr>
                <td>
                  <span style="display:inline-flex;align-items:center;gap:6px">
                    <svg width="10" height="10" aria-hidden="true"><rect width="10" height="10" rx="2" fill="{{ .Color }}"/></svg>
                    <span class="mono" style="font-weight:600">{{ .Cohort }}</span>
                  </span>
                </td>
                <td class="num">{{ .EvalsCount }}</td>
                <td><span class="mono" style="font-size:13px">{{ .FirstSeenCommit }}</span></td>
                <td class="num" style="font-size:13px"{{ if .MethodTooltip }} title="{{ .MethodTooltip }}"{{ end }}>{{ .LatestMean }}</td>
                <td class="num" style="font-size:13px">{{ .CIStr }}</td>
              </tr>
              {{ else }}
              <tr>
                <td colspan="5" class="empty-state">No cohort data available.</td>
              </tr>
              {{ end }}
            </tbody>
          </table>
        </div>
        {{- else }}

        <div style="overflow-x:auto;margin-top:20px">
          <table class="ci">
            <thead>
              <tr>
                <th>Commit</th>
                <th>Time</th>
                <th>Phase</th>
                <th>Samples</th>
                <th>Rate</th>
                <th>95% CI</th>
                <th>Δ vs prev (95% CI)</th>
                <th>Tokens</th>
                <th>Cost</th>
                <th>Run</th>
              </tr>
            </thead>
            <tbody>
              {{ range .Items }}
              <tr>
                <td><span class="mono" style="font-size:13px">{{ .CommitSHAShort }}</span></td>
                <td><span style="color:var(--muted);font-size:13px">{{ .CommitTimeStr }}</span></td>
                <td><span class="chip {{ .PhaseChip }}"><span class="dot"></span>{{ if .PhaseLabel }}{{ .PhaseLabel }}{{ else }}{{ .Phase }}{{ end }}</span></td>
                <td class="num">{{ .Samples }}</td>
                <td class="num">{{ .RateStr }}</td>
                <td class="num" style="font-size:13px">{{ .CIStr }}</td>
                <td class="num" style="font-size:13px">{{ if .DeltaPrev }}<span class="chip {{ .DeltaPrevChip }}" title="{{ .DeltaPrevMethod }}">{{ .DeltaPrevStr }}</span>{{ else }}—{{ end }}</td>
                <td class="num">{{ .TokensStr }}</td>
                <td class="num"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ .CostStr }}</td>
                <td><a href="{{ .RunLink }}" class="mono" style="font-size:13px">{{ .RunName }}</a></td>
              </tr>
              {{ else }}
              <tr>
                <td colspan="10" class="empty-state">No runs recorded for this series.</td>
              </tr>
              {{ end }}
            </tbody>
          </table>
        </div>
        {{- end }}
      </div>
      <div class="card-footer">
        {{- if not .Repo.Host }}
        <span><b>Repository:</b> {{ .Repository }}</span>
        {{- end }}
        <span><b>Branch:</b> {{ .Branch }}</span>
        <span><b>Total Runs:</b> {{ .TotalRuns }}</span>
        {{- if .Version }}
        <span>eval-runner {{ .Version }}</span>
        {{- end }}
      </div>
    </div>
  </main>
</body>
</html>
`

// RenderSeriesList renders the series list template to the given writer.
func RenderSeriesList(w io.Writer, view SeriesListView) error {
	return tmplSeriesList.Execute(w, view)
}

// RenderSeriesDetail renders the series detail template to the given writer.
func RenderSeriesDetail(w io.Writer, view SeriesDetailView) error {
	return tmplSeriesDetail.Execute(w, view)
}

// RenderRepoIndex renders the repository index template to the given writer.
func RenderRepoIndex(w io.Writer, view RepoIndexView) error {
	return tmplRepoIndex.Execute(w, view)
}

// RenderRepoOverview renders the repository overview template to the given writer.
func RenderRepoOverview(w io.Writer, view RepoOverviewView) error {
	return tmplRepoOverview.Execute(w, view)
}

// RenderEvalSetCompare renders the side-by-side evalSet comparison template to the given writer.
func RenderEvalSetCompare(w io.Writer, view EvalSetCompareView) error {
	return tmplEvalSetCompare.Execute(w, view.compareData())
}

// RenderModelCompare renders the side-by-side model comparison template to the given writer.
func RenderModelCompare(w io.Writer, view ModelCompareView) error {
	return tmplEvalSetCompare.Execute(w, view.compareData())
}

const evalSetCompareTemplate = `<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .Repo.Name }} · {{ .PageTitle }} · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  <style>` + baseCSS + copyMarkdownCSS + `</style>
</head>
<body>
  {{ template "repo_header" . }}
  <main class="container">
    <div class="card">
      <div class="card-header">
        <h1 class="card-title">{{ .Heading }} <span class="chip neutral mono">{{ .Branch }}</span>{{ if .ScopeValue }} <span class="chip neutral mono">{{ .ScopeValue }}</span>{{ end }}</h1>
        <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap">
          {{- if and .Left .Right }}
          <a href="{{ .SwapLink }}" class="filter-chip">Swap</a>
          {{- end }}
          {{- if .MarkdownLink }}
          {{ template "copy_markdown_button" .MarkdownLink }}
          <a href="{{ .MarkdownLink }}" class="filter-chip">Markdown</a>
          {{- end }}
          {{- if .JSONLink }}
          <a href="{{ .JSONLink }}" class="filter-chip">JSON</a>
          {{- end }}
          <a href="{{ .OverviewLink }}" class="filter-chip">← Overview</a>
        </div>
      </div>
      <div class="card-body">
        {{- if ge (len .Available) 2 }}
        <form method="GET" action="{{ repoLink .Repo .FormPath "" }}" style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;margin-bottom:16px">
          {{- if .LinkNamespace }}<input type="hidden" name="namespace" value="{{ .LinkNamespace }}">{{- end }}
          {{- if .ExplicitBranch }}<input type="hidden" name="branch" value="{{ .ExplicitBranch }}">{{- end }}
          {{- if .ScopeValue }}<input type="hidden" name="{{ .ScopeParam }}" value="{{ .ScopeValue }}">{{- end }}
          <label class="filter-label" for="compare-left">Left</label>
          <select id="compare-left" name="left" class="mono" style="padding:5px 8px;border:1px solid var(--line);border-radius:6px">{{- range .Available }}<option value="{{ . }}"{{ if eq . $.Left }} selected{{ end }}>{{ . }}</option>{{- end }}</select>
          <span class="cmp-meta">vs</span>
          <label class="filter-label" for="compare-right">Right</label>
          <select id="compare-right" name="right" class="mono" style="padding:5px 8px;border:1px solid var(--line);border-radius:6px">{{- range .Available }}<option value="{{ . }}"{{ if eq . $.Right }} selected{{ end }}>{{ . }}</option>{{- end }}</select>
          <button type="submit" class="filter-chip active" style="cursor:pointer">Compare</button>
        </form>
        {{- end }}
        <div class="meta-grid">
          <div class="meta-tile"><div class="label">Shared Evals</div><div class="value num">{{ .Summary.SharedCount }}</div><div class="cmp-meta">{{ .Summary.LeftOnlyCount }} left-only · {{ .Summary.RightOnlyCount }} right-only</div></div>
          <div class="meta-tile"><div class="label">Mean Pass Rate</div><div class="value num">{{ .Summary.LeftMeanRateStr }} → {{ .Summary.RightMeanRateStr }} <span class="{{ .Summary.MeanRateDelta.Class }}" title="{{ .Summary.MeanRateDelta.Title }}">{{ .Summary.MeanRateDelta.Text }}</span></div><div class="cmp-meta">{{ .Summary.ScoredSharedCount }} shared scored evals</div></div>
          <div class="meta-tile"><div class="label">Parity / Deltas</div><div class="value num">{{ .Summary.ParityCount }} parity · {{ .Summary.RightHigherCount }} right higher · {{ .Summary.LeftHigherCount }} left higher</div></div>
          <div class="meta-tile"><div class="label">Latency &amp; Cost Δ</div><div class="value num"><span class="{{ .Summary.LatencyDelta.Class }}" title="{{ .Summary.LatencyDelta.Title }}">Lat {{ .Summary.LatencyDelta.Text }}</span> · <span class="{{ .Summary.CostDelta.Class }}" title="{{ .Summary.CostDelta.Title }}">Cost {{ .Summary.CostDelta.Text }}</span></div></div>
        </div>
        {{- if .Shared }}
        <div style="overflow-x:auto">
          <table class="ci">
            <thead><tr><th>Eval</th><th class="mono">{{ .Left }}</th><th class="mono">{{ .Right }}</th><th>Delta</th><th>Latency</th><th>Cost</th></tr></thead>
            <tbody>
              {{- range .Shared }}
              <tr>
                <td><div class="mono" style="font-weight:600">{{ .Name }}</div>{{- if ne .Left.ID .Right.ID }}<div class="cmp-meta mono"><a href="{{ .Left.EvalLink }}">{{ .Left.ID }}</a> ↔ <a href="{{ .Right.EvalLink }}">{{ .Right.ID }}</a></div>{{- end }}</td>
                <td class="num"><a href="{{ .Left.EvalLink }}" class="chip {{ .Left.ScoreClass }}">{{ .Left.ScoreStr }}</a>{{- if .Left.Samples }} <span class="cmp-meta">(n={{ .Left.Samples }})</span>{{- end }}</td>
                <td class="num"><a href="{{ .Right.EvalLink }}" class="chip {{ .Right.ScoreClass }}">{{ .Right.ScoreStr }}</a>{{- if .Right.Samples }} <span class="cmp-meta">(n={{ .Right.Samples }})</span>{{- end }}</td>
                <td class="num {{ .RateDelta.Class }}" title="{{ .RateDelta.Title }}">{{ .RateDelta.Text }}</td>
                <td class="num">{{ .Left.DurationStr }} → {{ .Right.DurationStr }}{{- if and .LatencyDelta.Text (ne .LatencyDelta.Text "—") }} <span class="{{ .LatencyDelta.Class }}" title="{{ .LatencyDelta.Title }}">({{ .LatencyDelta.Text }})</span>{{- end }}</td>
                <td class="num">{{ .Left.CostStr }} → {{ .Right.CostStr }}{{- if and .CostDelta.Text (ne .CostDelta.Text "—") }} <span class="{{ .CostDelta.Class }}" title="{{ .CostDelta.Title }}">({{ .CostDelta.Text }})</span>{{- end }}</td>
              </tr>
              {{- end }}
            </tbody>
          </table>
        </div>
        {{- else }}
        <div class="empty-state">{{ if and .Left .Right }}No shared evals found between <span class="mono">{{ .Left }}</span> and <span class="mono">{{ .Right }}</span> on branch <span class="mono">{{ .Branch }}</span>.{{ else }}At least two tracked {{ .EntityPlural }} are required to compare side by side on branch <span class="mono">{{ .Branch }}</span>.{{ end }}</div>
        {{- end }}
        {{- if or .LeftOnly .RightOnly }}
        <div style="display:grid;grid-template-columns:repeat(auto-fit,minmax(280px,1fr));gap:16px;margin-top:20px">
          {{- if .LeftOnly }}<div><div class="filter-label">Only in <span class="mono">{{ .Left }}</span> ({{ len .LeftOnly }})</div>{{- range .LeftOnly }}<div style="display:flex;justify-content:space-between;gap:12px;margin-top:6px;font-size:13px"><a href="{{ .EvalLink }}" class="mono">{{ .ID }}</a><span class="num">{{ .ScoreStr }}</span></div>{{- end }}</div>{{- end }}
          {{- if .RightOnly }}<div><div class="filter-label">Only in <span class="mono">{{ .Right }}</span> ({{ len .RightOnly }})</div>{{- range .RightOnly }}<div style="display:flex;justify-content:space-between;gap:12px;margin-top:6px;font-size:13px"><a href="{{ .EvalLink }}" class="mono">{{ .ID }}</a><span class="num">{{ .ScoreStr }}</span></div>{{- end }}</div>{{- end }}
        </div>
        {{- end }}
      </div>
      {{- if .Version }}<div class="card-footer"><span>eval-runner {{ .Version }}</span></div>{{- end }}
    </div>
  </main>
  {{- if .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>`

// RenderRepoSuiteDetail renders the eval suite detail template to the given writer.
func RenderRepoSuiteDetail(w io.Writer, view RepoSuiteDetailView) error {
	return tmplRepoSuiteDetail.Execute(w, view)
}

const repoSuiteDetailTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ if .Repo.Name }}{{ .Repo.Name }} · {{ end }}{{ .SuiteName }} · Eval Suite · eval-runner</title>
  <style>` + baseCSS + `
.overview-headline {
  display: flex;
  align-items: baseline;
  flex-wrap: wrap;
  gap: 12px 24px;
  margin-bottom: 24px;
  padding: 16px 20px;
  background: var(--surface);
  border: 1px solid var(--line);
  border-radius: 8px;
}
.overview-headline .headline-score {
  font-size: 28px;
  font-weight: 700;
  color: var(--ink);
  font-variant-numeric: tabular-nums;
}
.overview-headline .headline-ci {
  font-size: 16px;
  color: var(--muted);
  font-variant-numeric: tabular-nums;
  margin-left: 6px;
}
.overview-headline .headline-meta {
  font-size: 14px;
  color: var(--muted);
  margin-left: auto;
}
.eval-card {
  margin-bottom: 24px;
}
.model-legend {
  display: flex;
  align-items: center;
  gap: 16px;
  flex-wrap: wrap;
  margin-bottom: 12px;
  font-size: 13px;
}
.model-legend-item {
  display: inline-flex;
  align-items: center;
  gap: 6px;
}
.chart-commit-labels {
  display: flex;
  align-items: center;
  gap: 16px;
  flex-wrap: wrap;
  font-size: 12px;
  color: var(--muted);
  margin-top: 8px;
  margin-bottom: 16px;
}
.eval-trend-svg {
  display: block;
  max-width: 640px;
}
.suite-model-filters {
  display: flex;
  align-items: center;
  gap: 8px;
  flex-wrap: wrap;
  margin-bottom: 16px;
}
.suite-model-filter {
  display: inline-flex;
  align-items: center;
  gap: 6px;
  padding: 3px 10px;
  border-radius: 999px;
  border: 1px solid var(--line);
  background: var(--surface);
  color: var(--ink-2);
  font-size: 12px;
  font-weight: 500;
  text-decoration: none;
}
.suite-model-filter:hover {
  border-color: var(--muted);
  color: var(--ink);
  text-decoration: none;
}
.suite-model-filter.active {
  background: var(--indigo);
  border-color: var(--indigo);
  color: #fff;
}
.suite-model-headlines {
  display: flex;
  align-items: baseline;
  gap: 20px;
  flex-wrap: wrap;
}
.suite-model-headline {
  display: inline-flex;
  align-items: baseline;
  gap: 6px;
  color: inherit;
  text-decoration: none;
}
.suite-model-headline:hover {
  color: var(--indigo);
  text-decoration: none;
}
.suite-model-headline .headline-score {
  font-size: 24px;
}
</style>
</head>
<body>
  {{ template "repo_header" . }}

  <main class="container">
    <div style="margin-bottom:12px;font-size:13px;color:var(--muted)">
      <a href="{{ .OverviewLink }}">← Back to Overview</a>
    </div>

    {{- if .ModelFilters }}
    <div class="suite-model-filters" aria-label="Model filter">
      <span style="font-size:12px;color:var(--muted);font-weight:500">Model:</span>
      {{- range .ModelFilters }}
      <a href="{{ .Link }}" class="suite-model-filter {{ if .Active }}active{{ end }}">
        {{- if and (not .IsAll) .Color }}<svg width="8" height="8" aria-hidden="true"><rect width="8" height="8" rx="2" fill="{{ .Color }}"/></svg>{{- end }}
        <span class="{{ if not .IsAll }}mono{{ end }}">{{ .Label }}</span>
      </a>
      {{- end }}
    </div>
    {{- end }}

    {{- if .IsFilteredEmpty }}
    <div class="card">
      <div class="card-body">
        <div class="empty-state">
          <p>No observations recorded for suite <code class="mono">{{ .SuiteName }}</code> with model <code class="mono">{{ .Model }}</code> on <code class="mono">{{ .Branch }}</code>.</p>
        </div>
      </div>
    </div>
    {{- else }}
    <!-- 1. Headline Header -->
    <div class="overview-headline">
      {{- if .ModelSummaries }}
      <div class="suite-model-headlines">
        {{- range .ModelSummaries }}
        <a href="{{ .FilterLink }}" class="suite-model-headline">
          <svg width="10" height="10" aria-hidden="true"><rect width="10" height="10" rx="2" fill="{{ .Color }}"/></svg>
          <span class="mono" style="font-size:13px;font-weight:600">{{ .Model }}</span>
          <span class="headline-score">{{ .ScoreStr }}</span>
          <span class="headline-ci" style="font-size:13px;margin-left:2px">{{ .CIStr }}</span>
          {{- if .HasDelta }}
          <span class="chip {{ .DeltaClass }}" style="font-size:11px">{{ .DeltaStr }}</span>
          {{- end }}
        </a>
        {{- end }}
      </div>
      {{- else }}
      <div>
        <span class="headline-score">{{ .SuiteScore }}</span>
        <span class="headline-ci">{{ .SuiteCI }}</span>
        {{- if .HasDelta }}
        <span class="chip {{ .DeltaClass }}" style="margin-left:12px">{{ .DeltaStr }}</span>
        {{- end }}
      </div>
      {{- end }}
      <div class="headline-meta">
        <span class="mono" style="font-weight:600;font-size:16px;color:var(--ink)">{{ .SuiteName }}</span>
        {{- if .Model }}
        <span style="color:var(--muted)">·</span>
        <span>model <span class="mono">{{ .Model }}</span></span>
        {{- end }}
        <span style="color:var(--muted)">·</span>
        <span>{{ .EvalsCount }} {{ if eq .EvalsCount 1 }}eval{{ else }}evals{{ end }}</span>
        {{- if and .Branch (ne .Branch "main") }}
        <span style="color:var(--muted)">·</span>
        <span>branch <span class="mono">{{ .Branch }}</span></span>
        {{- end }}
        {{- if .CurrentCommitShort }}
        <span style="color:var(--muted)">·</span>
        <span>at commit <span class="mono">{{ .CurrentCommitShort }}</span></span>
        {{- end }}
      </div>
    </div>

    <!-- 2 & 3. One section per eval -->
    {{- range .Evals }}
    <div class="card eval-card">
      <div class="card-header" style="display:flex;align-items:center;justify-content:space-between;flex-wrap:wrap;gap:12px">
        <div style="display:flex;align-items:baseline;gap:12px;flex-wrap:wrap">
          <h2 class="card-title mono" style="margin:0">{{ .ID }}</h2>
          {{- if .ScoreStr }}
          <div>
            <span class="mono" style="font-size:16px;font-weight:600">{{ .ScoreStr }}</span>
            <span style="font-size:12px;color:var(--muted);margin-left:4px">{{ .CIStr }}</span>
          </div>
          {{- end }}
          {{- if .HasDelta }}
          <span class="chip {{ .DeltaClass }}">{{ .DeltaStr }}</span>
          {{- end }}
        </div>
      </div>
      <div class="card-body">
        {{- if .HasModelBreakdown }}
        <div class="model-legend">
          <span style="font-weight:600;color:var(--muted)">Models:</span>
          {{- range .ModelLegend }}
          <span class="model-legend-item">
            <svg width="12" height="12" aria-hidden="true"><rect width="12" height="12" rx="2" fill="{{ .Color }}"/></svg>
            <span class="mono" style="font-weight:600">{{ .Name }}:</span>
            <span class="mono">{{ .ScoreStr }}</span>
            <span style="font-size:11px;color:var(--muted)">{{ .CIStr }}</span>
          </span>
          {{- end }}
        </div>
        {{- end }}

        {{- $svg := .SVG }}
        <!-- Trend Chart SVG -->
        <div style="overflow-x:auto">
          <svg viewBox="{{ $svg.ViewBox }}" width="100%" height="220" class="eval-trend-svg">
            <!-- Y-Axis Grid Lines & Labels -->
            {{ range $svg.YAxisTicks }}
            <line x1="{{ $svg.X0 }}" y1="{{ .Y1 }}" x2="{{ $svg.X1 }}" y2="{{ .Y1 }}" stroke="var(--line)" stroke-width="1" stroke-dasharray="3,3"/>
            <text x="{{ .X }}" y="{{ .Y }}" text-anchor="end" font-size="11" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
            {{ end }}

            <!-- Axes -->
            <line x1="{{ $svg.X0 }}" y1="{{ $svg.Y1 }}" x2="{{ $svg.X1 }}" y2="{{ $svg.Y1 }}" stroke="var(--line)" stroke-width="1"/>
            <line x1="{{ $svg.X0 }}" y1="{{ $svg.Y0 }}" x2="{{ $svg.X0 }}" y2="{{ $svg.Y1 }}" stroke="var(--line)" stroke-width="1"/>

            <!-- Shaded CI Polygons -->
            {{ range $i, $poly := $svg.Polygons }}
            <polygon points="{{ $poly }}" fill="{{ if $svg.PolygonFills }}{{ index $svg.PolygonFills $i }}{{ else }}var(--indigo){{ end }}" fill-opacity="0.15" stroke="none"/>
            {{ end }}

            <!-- Polylines -->
            {{ range $svg.Polylines }}
            <polyline points="{{ .Points }}" fill="none" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="2"/>
            {{ end }}

            <!-- Data Points -->
            {{ range $svg.Circles }}
            {{ if .Title }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ if .Fill }}{{ .Fill }}{{ else }}var(--indigo){{ end }}" stroke="#fff" stroke-width="2"><title>{{ .Title }}</title></circle>{{ else }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ if .Fill }}{{ .Fill }}{{ else }}var(--indigo){{ end }}" stroke="#fff" stroke-width="2"/>{{ end }}
            {{ end }}

            <!-- Observation Ticks -->
            {{ range $svg.Ticks }}
            <line x1="{{ .X1 }}" y1="{{ .Y1 }}" x2="{{ .X2 }}" y2="{{ .Y2 }}" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="1.5" stroke-linecap="round" class="obs-tick"/>
            {{ end }}

            <!-- X-Axis Ticks -->
            {{ range $svg.XAxisTicks }}
            <line x1="{{ .X }}" y1="{{ .Y1 }}" x2="{{ .X }}" y2="{{ .Y2 }}" stroke="var(--line)" stroke-width="1"/>
            <text x="{{ .X }}" y="{{ .TextY }}" text-anchor="middle" font-size="10" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
            {{ end }}
          </svg>
        </div>

        <!-- Commit Labels in text under chart -->
        <div class="chart-commit-labels">
          <span>first: <span class="mono">{{ .FirstCommitShort }}</span></span>
          <span>last: <span class="mono">{{ .LastCommitShort }}</span></span>
          <span>newest-changed: <span class="mono">{{ .NewestChangedCommitShort }}</span></span>
        </div>

        <!-- Observations Table -->
        <div style="overflow-x:auto;margin-top:16px">
          <table class="ci">
            <thead>
              <tr>
                <th>Commit</th>
                <th>Time</th>
                <th>Model</th>
                <th>Samples</th>
                <th>Score (95% CI)</th>
                <th>Action</th>
              </tr>
            </thead>
            <tbody>
              {{ range .Observations }}
              <tr>
                <td class="mono">{{ .CommitShort }}</td>
                <td class="ts" title="{{ .TimeUTC }}">{{ .TimeStr }}</td>
                <td class="mono">{{ if .Model }}{{ .Model }}{{ else }}—{{ end }}</td>
                <td class="num">{{ .Samples }}</td>
                <td>
                  <span class="mono">{{ .ScoreStr }}</span>
                  <span style="font-size:12px;color:var(--muted);margin-left:4px">{{ .CIStr }}</span>
                </td>
                <td>
                  {{- if .SamplesLink }}
                  <a href="{{ .SamplesLink }}" class="mono" style="font-size:13px">view samples →</a>
                  {{- else }}
                  <span style="color:var(--muted)">—</span>
                  {{- end }}
                </td>
              </tr>
              {{ end }}
            </tbody>
          </table>
        </div>
      </div>
    </div>
    {{- end }}

    <!-- 4. Footer Note -->
    <div class="card" style="margin-top:24px">
      <div style="padding:14px 24px;font-size:12px;color:var(--muted);line-height:1.5">
        Score at {{ if .Branch }}{{ .Branch }}{{ else }}main{{ end }} is the pooled Wilson success rate over the newest completed baseline observations{{ if .Model }} for <code class="mono">{{ .Model }}</code>{{ end }} at the current commit. An observation is one completed eval result on one Run.
      </div>
    </div>
    {{- end }}
  </main>
</body>
</html>
`

const repoEvalDetailTemplate = `
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{ .EvalID }} · {{ .Repo.Owner }}/{{ .Repo.Name }} · eval-runner</title>
  {{- if .MarkdownLink }}
  <link rel="alternate" type="text/markdown" href="{{ .MarkdownLink }}">
  {{- end }}
  {{- if .JSONLink }}
  <link rel="alternate" type="application/json" href="{{ .JSONLink }}">
  {{- end }}
  <style>` + baseCSS + copyMarkdownCSS + `
    .eval-top-bar { display: flex; align-items: center; justify-content: space-between; gap: 12px; margin-bottom: 14px; flex-wrap: wrap; }
    .eval-breadcrumb { font-size: 13px; color: var(--muted); }
    .eval-breadcrumb a { color: var(--indigo); text-decoration: none; }
    .eval-breadcrumb a:hover { text-decoration: underline; }
    .eval-summary-body { padding: 20px 24px; display: flex; flex-direction: column; gap: 16px; }
    .eval-score-row { display: flex; align-items: baseline; gap: 14px; flex-wrap: wrap; }
    .eval-score-value { font-size: 36px; font-weight: 700; letter-spacing: -0.02em; line-height: 1.1; }
    .eval-score-value.good { color: var(--good); }
    .eval-score-value.warn { color: var(--warn); }
    .eval-score-value.bad { color: var(--bad); }
    .eval-score-value.neutral { color: var(--muted); }
    .eval-score-ci { font-size: 14px; color: var(--muted); }
    .eval-score-bar-track { height: 8px; max-width: 360px; border-radius: 999px; background: var(--line); overflow: hidden; }
    .eval-score-bar-fill { height: 100%; border-radius: 999px; }
    .eval-score-bar-fill.good { background: var(--good); }
    .eval-score-bar-fill.warn { background: var(--warn); }
    .eval-score-bar-fill.bad { background: var(--bad); }
    .eval-meta-chips { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .eval-meta-chip { display: inline-flex; align-items: center; gap: 6px; padding: 4px 10px; border-radius: 999px; background: var(--canvas); border: 1px solid var(--line); font-size: 12px; color: var(--ink-2); }
    .eval-meta-chip strong { font-weight: 600; color: var(--ink); }
    .eval-meta-label { color: var(--muted); }
    .exec-status-cell { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; }
    .exec-score-text { font-size: 13px; color: var(--ink); }
    .exec-error-text { font-size: 12px; color: var(--bad); max-width: 340px; white-space: nowrap; overflow: hidden; text-overflow: ellipsis; display: inline-block; vertical-align: bottom; }
    .exec-sub-meta { font-size: 12px; color: var(--muted); margin-top: 2px; }
    .exec-action-link { font-size: 13px; font-weight: 500; color: var(--indigo); white-space: nowrap; }
    .exec-run-link { font-size: 12px; color: var(--muted); white-space: nowrap; }
    .exec-run-link:hover { color: var(--ink); }
    .eval-model-filters { display: flex; align-items: center; gap: 8px; flex-wrap: wrap; margin-top: 6px; }
    .eval-model-filter { display: inline-flex; align-items: center; gap: 6px; padding: 3px 10px; border-radius: 999px; border: 1px solid var(--line); background: var(--surface); color: var(--ink-2); font-size: 12px; font-weight: 500; text-decoration: none; }
    .eval-model-filter:hover { border-color: var(--muted); color: var(--ink); text-decoration: none; }
    .eval-model-filter.active { background: var(--indigo); border-color: var(--indigo); color: #fff; }
    .eval-model-scores-grid { display: grid; grid-template-columns: repeat(auto-fit, minmax(220px, 1fr)); gap: 12px; }
    .eval-model-score-card { display: flex; flex-direction: column; gap: 8px; padding: 14px 16px; border-radius: 10px; border: 1px solid var(--line); background: var(--canvas); text-decoration: none; color: inherit; }
    .eval-model-score-card:hover { border-color: var(--indigo); text-decoration: none; }
    .eval-model-score-name { display: inline-flex; align-items: center; gap: 7px; font-size: 13px; font-weight: 600; color: var(--ink); word-break: break-word; }
    .eval-model-score-num { font-size: 24px; font-weight: 700; line-height: 1.1; }
    .eval-model-score-num.good { color: var(--good); }
    .eval-model-score-num.warn { color: var(--warn); }
    .eval-model-score-num.bad { color: var(--bad); }
    .eval-model-score-num.neutral { color: var(--muted); }
    .eval-model-score-meta { font-size: 12px; color: var(--muted); }
  </style>
</head>
<body>{{ template "repo_header" . }}
  <main class="container">
    <div class="eval-top-bar">
      <div class="eval-breadcrumb">
        <a href="{{ .OverviewLink }}">{{ .Repo.Name }}</a> / <a href="{{ .EvalsLink }}">Evals</a> / <span class="mono">{{ .EvalID }}</span>
      </div>
      <div style="display:flex;align-items:center;gap:12px">
        {{- if .MarkdownLink }}
        {{ template "copy_markdown_button" .MarkdownLink }}
        <a href="{{ .MarkdownLink }}" style="font-size:13px;color:var(--muted)">Markdown</a>
        {{- end }}
        {{- if .JSONLink }}
        <a href="{{ .JSONLink }}" style="font-size:13px;color:var(--muted)">JSON</a>
        {{- end }}
        <a href="{{ .OverviewLink }}" style="font-size:13px;color:var(--indigo)">← Back to Overview</a>
      </div>
    </div>

    <!-- Eval Summary Card -->
    <div class="card">
      <div class="card-header" style="align-items:flex-start;flex-direction:column;gap:6px">
        <h1 class="card-title mono" style="font-size:20px;word-break:break-word">{{ .EvalID }}</h1>
        <div class="eval-meta-chips">
          {{- if .EvalSet }}
          <span class="eval-meta-chip"><span class="eval-meta-label">EvalSet</span> <span class="mono">{{ .EvalSet }}</span></span>
          {{- end }}
          <span class="eval-meta-chip"><span class="eval-meta-label">Branch</span> <span class="mono">{{ .Branch }}</span></span>
          {{- if .Model }}
          <span class="eval-meta-chip"><span class="eval-meta-label">Model</span> <span class="mono">{{ .Model }}</span></span>
          {{- end }}
          {{- if gt .TotalExecutions 0 }}
          <span class="eval-meta-chip"><strong>{{ .TotalExecutions }}</strong> {{ if eq .TotalExecutions 1 }}execution{{ else }}executions{{ end }} · <strong>{{ .TotalSamples }}</strong> {{ if eq .TotalSamples 1 }}sample{{ else }}samples{{ end }}</span>
          {{- end }}
          {{- if .PullRequestExecutions }}
          <a href="#recent-pr-runs" class="eval-meta-chip" style="text-decoration:none"><strong>{{ len .PullRequestExecutions }}</strong> recent PR {{ if eq (len .PullRequestExecutions) 1 }}run{{ else }}runs{{ end }}</a>
          {{- end }}
          {{- if .MedianDurationStr }}
          <span class="eval-meta-chip"><span class="eval-meta-label">Median duration</span> <span class="mono">{{ .MedianDurationStr }}</span></span>
          {{- end }}
          {{- if .HasCost }}
          <span class="eval-meta-chip"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}><span class="eval-meta-label">Median cost</span> <span class="mono">{{ .MedianCostStr }}</span>{{- if gt .CostExecutionsCount 1 }} <span class="eval-meta-label">·</span> <span class="mono">{{ .TotalCostStr }}</span> <span class="eval-meta-label">total</span>{{- end }}</span>
          {{- end }}
          {{- if .HasInfrastructureErrorRate }}
          <span class="chip bad"><span class="dot"></span>Infra error rate {{ .InfrastructureErrorRateStr }}</span>
          {{- end }}
          {{- if .LatestCommitShort }}
          <span class="eval-meta-chip"><span class="eval-meta-label">Latest commit</span> <a href="{{ .LatestRunLink }}" class="mono">{{ .LatestCommitShort }}</a>{{- if .LatestTimeStr }} · <span class="ts"{{ if .LatestTimeUTC }} title="{{ .LatestTimeUTC }}"{{ end }}>{{ .LatestTimeStr }}</span>{{- end }}</span>
          {{- end }}
        </div>
        {{- if .ModelFilters }}
        <div class="eval-model-filters" aria-label="Model filter">
          <span class="eval-meta-label" style="font-size:12px">Model:</span>
          {{- range .ModelFilters }}
          <a href="{{ .Link }}" class="eval-model-filter {{ if .Active }}active{{ end }}">
            {{- if and (not .IsAll) .Color }}<svg width="8" height="8" aria-hidden="true"><rect width="8" height="8" rx="2" fill="{{ .Color }}"/></svg>{{- end }}
            <span class="{{ if not .IsAll }}mono{{ end }}">{{ .Label }}</span>
          </a>
          {{- end }}
        </div>
        {{- end }}
      </div>
      <div class="eval-summary-body">
        {{- if .IsFilteredEmpty }}
        <div class="empty-state" style="padding:12px 0">
          <p>No executions recorded for model <code class="mono">{{ .Model }}</code> on <code class="mono">{{ .Branch }}</code>.</p>
        </div>
        {{- else if .ModelScores }}
        <div class="eval-model-scores-grid">
          {{- range .ModelScores }}
          <a href="{{ .FilterLink }}" class="eval-model-score-card">
            <span class="eval-model-score-name mono">
              <svg width="10" height="10" aria-hidden="true"><rect width="10" height="10" rx="2" fill="{{ .Color }}"/></svg>
              <span>{{ .Model }}</span>
            </span>
            <div class="eval-score-row" style="gap:8px">
              <span class="eval-model-score-num mono {{ .ScoreClass }}">{{ if .ScoreStr }}{{ .ScoreStr }}{{ else }}—{{ end }}</span>
              {{- if .HasScore }}
              <span class="eval-score-ci mono" style="font-size:12px">95% CI {{ .CIStr }}</span>
              {{- else }}
              <span class="eval-score-ci" style="font-size:12px">No scored samples</span>
              {{- end }}
            </div>
            {{- if .HasScore }}
            <div class="eval-score-bar-track" style="max-width:none" aria-hidden="true">
              <div class="eval-score-bar-fill {{ .ScoreClass }}" style="width:{{ printf "%.1f" .ScorePercent }}%"></div>
            </div>
            {{- end }}
            <div class="eval-model-score-meta">
              {{ .Executions }} {{ if eq .Executions 1 }}execution{{ else }}executions{{ end }}{{- if gt .Samples 0 }} · latest n={{ .Samples }}{{- end }}{{- if .HasCost }} · <span class="mono"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ .MedianCostStr }}</span>{{- end }}{{- if .CommitShort }} · <span class="mono">{{ .CommitShort }}</span>{{- end }}
            </div>
          </a>
          {{- end }}
        </div>
        {{- else }}
        <div class="eval-score-row">
          <span class="eval-score-value mono {{ .ScoreClass }}">{{ if .ScoreStr }}{{ .ScoreStr }}{{ else }}—{{ end }}</span>
          {{- if .HasScore }}
          <span class="eval-score-ci mono">95% CI {{ .CIStr }}</span>
          {{- else if eq .TotalExecutions 0 }}
          <span class="eval-score-ci">No baseline executions on {{ .Branch }} yet</span>
          {{- else }}
          <span class="eval-score-ci">No scored samples on {{ .Branch }}</span>
          {{- end }}
        </div>
        {{- if .HasScore }}
        <div class="eval-score-bar-track" aria-hidden="true">
          <div class="eval-score-bar-fill {{ .ScoreClass }}" style="width:{{ printf "%.1f" .ScorePercent }}%"></div>
        </div>
        {{- end }}
        {{- end }}
      </div>
    </div>

    {{- if .HasTrendChart }}
    <!-- Score-over-Time Trend Chart -->
    <div class="card" style="margin-top:20px">
      <div class="card-header">
        <div>
          <h2 class="card-title">Score Over Time</h2>
          {{- if and .FirstCommitShort .LastCommitShort }}
          <div style="font-size:12px;color:var(--muted);margin-top:2px">
            Commits <span class="mono">{{ .FirstCommitShort }}</span> → <span class="mono">{{ .LastCommitShort }}</span>
          </div>
          {{- end }}
        </div>
        {{- if .HasModelBreakdown }}
        <div style="display:flex;gap:14px;flex-wrap:wrap;font-size:12px">
          {{- range .ModelLegend }}
          <span style="display:inline-flex;align-items:center;gap:6px">
            <svg width="10" height="10" aria-hidden="true"><rect width="10" height="10" rx="2" fill="{{ .Color }}"/></svg>
            <span class="mono">{{ .Name }}</span>
            <span class="mono" style="color:var(--muted)">{{ .ScoreStr }} {{ .CIStr }}</span>
          </span>
          {{- end }}
        </div>
        {{- end }}
      </div>
      <div style="padding:16px 24px">
        {{- $svg := .SVG }}
        <svg viewBox="{{ $svg.ViewBox }}" width="100%" height="220" style="display:block">
          {{- range $svg.YAxisTicks }}
          <line x1="{{ $svg.X0 }}" y1="{{ .Y1 }}" x2="{{ $svg.X1 }}" y2="{{ .Y1 }}" stroke="var(--line)" stroke-width="1" stroke-dasharray="3,3"/>
          <text x="{{ .X }}" y="{{ .Y }}" text-anchor="end" font-size="11" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
          {{- end }}
          <line x1="{{ $svg.X0 }}" y1="{{ $svg.Y1 }}" x2="{{ $svg.X1 }}" y2="{{ $svg.Y1 }}" stroke="var(--line)" stroke-width="1"/>
          <line x1="{{ $svg.X0 }}" y1="{{ $svg.Y0 }}" x2="{{ $svg.X0 }}" y2="{{ $svg.Y1 }}" stroke="var(--line)" stroke-width="1"/>
          {{- range $i, $poly := $svg.Polygons }}
          <polygon points="{{ $poly }}" fill="{{ if $svg.PolygonFills }}{{ index $svg.PolygonFills $i }}{{ else }}var(--indigo){{ end }}" fill-opacity="0.15" stroke="none"/>
          {{- end }}
          {{- range $svg.Polylines }}
          <polyline points="{{ .Points }}" fill="none" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="2"/>
          {{- end }}
          {{- range $svg.Circles }}
          {{ if .Title }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ if .Fill }}{{ .Fill }}{{ else }}var(--indigo){{ end }}" stroke="#fff" stroke-width="2"><title>{{ .Title }}</title></circle>{{ else }}<circle cx="{{ .CX }}" cy="{{ .CY }}" r="{{ .R }}" fill="{{ if .Fill }}{{ .Fill }}{{ else }}var(--indigo){{ end }}" stroke="#fff" stroke-width="2"/>{{ end }}
          {{- end }}
          {{- range $svg.Ticks }}
          <line x1="{{ .X1 }}" y1="{{ .Y1 }}" x2="{{ .X2 }}" y2="{{ .Y2 }}" stroke="{{ if .Stroke }}{{ .Stroke }}{{ else }}var(--indigo){{ end }}" stroke-width="1.5" stroke-linecap="round" class="obs-tick"/>
          {{- end }}
          {{- range $svg.XAxisTicks }}
          <line x1="{{ .X }}" y1="{{ .Y1 }}" x2="{{ .X }}" y2="{{ .Y2 }}" stroke="var(--line)" stroke-width="1"/>
          <text x="{{ .X }}" y="{{ .TextY }}" text-anchor="middle" font-size="10" fill="var(--muted)" font-family="var(--mono)">{{ .Text }}</text>
          {{- end }}
        </svg>
      </div>
    </div>
    {{- end }}

    {{- if .Executions }}
    <!-- Recent Executions Table -->
    <div class="card" style="margin-top:20px">
      <div class="card-header">
        <h2 class="card-title">Recent Executions</h2>
        <span style="font-size:12px;color:var(--muted)">Newest first across baseline Runs{{ if .Model }} for <span class="mono">{{ .Model }}</span>{{ end }} on <span class="mono">{{ .Branch }}</span></span>
      </div>
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>Status &amp; Score</th>
              <th>Commit &amp; Time</th>
              <th>Duration &amp; Tokens</th>
              {{- if .HasCost }}
              <th style="text-align:right">Cost</th>
              {{- end }}
              <th>Model</th>
              <th>Transcript</th>
              <th>Run</th>
            </tr>
          </thead>
          <tbody>
            {{- $hasCost := .HasCost }}
            {{- range .Executions }}
            <tr>
              {{- template "eval_execution_core_cells" . }}
              {{- if $hasCost }}
              <td class="num mono" style="white-space:nowrap{{ if not .HasCost }};color:var(--muted){{ end }}"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ if .HasCost }}{{ .CostStr }}{{ else }}—{{ end }}</td>
              {{- end }}
              {{- template "eval_execution_tail_cells" . }}
            </tr>
            {{- end }}
          </tbody>
        </table>
      </div>
    </div>
    {{- end }}

    {{- if .PullRequestExecutions }}
    <!-- Recent PR Runs Table -->
    <div id="recent-pr-runs" class="card" style="margin-top:20px">
      <div class="card-header">
        <h2 class="card-title">Recent PR Runs</h2>
        <span style="font-size:12px;color:var(--muted)">Newest first across pull request Runs{{ if .Model }} for <span class="mono">{{ .Model }}</span>{{ end }} (excluded from <span class="mono">{{ .Branch }}</span> summary &amp; chart)</span>
      </div>
      <div style="overflow-x:auto">
        <table class="ci">
          <thead>
            <tr>
              <th>PR</th>
              <th>Status &amp; Score</th>
              <th>Commit &amp; Time</th>
              <th>Duration &amp; Tokens</th>
              {{- if .HasPullRequestCost }}
              <th style="text-align:right">Cost</th>
              {{- end }}
              <th>Model</th>
              <th>Transcript</th>
              <th>Run</th>
            </tr>
          </thead>
          <tbody>
            {{- $hasPRCost := .HasPullRequestCost }}
            {{- range .PullRequestExecutions }}
            <tr>
              <td class="mono" style="white-space:nowrap"><a href="{{ .PullRequestLink }}" style="font-weight:600">#{{ .PullRequestNumber }}</a></td>
              {{- template "eval_execution_core_cells" . }}
              {{- if $hasPRCost }}
              <td class="num mono" style="white-space:nowrap{{ if not .HasCost }};color:var(--muted){{ end }}"{{ if .CostTooltip }} title="{{ .CostTooltip }}"{{ end }}>{{ if .HasCost }}{{ .CostStr }}{{ else }}—{{ end }}</td>
              {{- end }}
              {{- template "eval_execution_tail_cells" . }}
            </tr>
            {{- end }}
          </tbody>
        </table>
      </div>
    </div>
    {{- end }}
  </main>
  {{- if .MarkdownLink }}{{ template "copy_markdown_script" . }}
  {{- end }}
</body>
</html>
{{- define "eval_execution_core_cells" }}
              <td>
                <div class="exec-status-cell">
                  <span class="chip {{ .StatusClass }}"><span class="dot"></span>{{ .StatusLabel }}</span>
                  {{- if .ScoreSummary }}
                  <span class="exec-score-text mono">{{ .ScoreSummary }}</span>
                  {{- end }}
                  {{- if .ErrorSummary }}
                  <span class="exec-error-text mono" title="{{ .ErrorFull }}">{{ .ErrorSummary }}</span>
                  {{- else if gt .ErrorSamples 0 }}
                  <span class="exec-sub-meta mono">{{ .ErrorSamples }} {{ if eq .ErrorSamples 1 }}err{{ else }}errs{{ end }}</span>
                  {{- end }}
                </div>
              </td>
              <td>
                <div class="mono">{{ if .CommitShort }}{{ .CommitShort }}{{ else }}—{{ end }}</div>
                <div class="exec-sub-meta ts"{{ if .TimeUTC }} title="{{ .TimeUTC }}"{{ end }}>{{ .TimeStr }}</div>
              </td>
              <td>
                <div class="mono">{{ if .DurationStr }}{{ .DurationStr }}{{ else }}—{{ end }}</div>
                {{- if .TokensStr }}
                <div class="exec-sub-meta mono">{{ .TokensStr }} tok</div>
                {{- end }}
              </td>
{{- end }}
{{- define "eval_execution_tail_cells" }}
              <td class="mono">{{ if .Model }}{{ .Model }}{{ else }}—{{ end }}</td>
              <td>
                {{- if .ActionLink }}
                <a href="{{ .ActionLink }}" class="exec-action-link">{{ .ActionLabel }}</a>
                {{- else }}
                <span style="color:var(--muted)">—</span>
                {{- end }}
              </td>
              <td>
                <a href="{{ .RunLink }}" class="exec-run-link mono">{{ .RunName }}</a>
              </td>
{{- end }}
`
