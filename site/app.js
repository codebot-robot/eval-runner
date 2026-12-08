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

import {
  ADAPTIVE_BATCH_STEPS,
  DEFAULT_EQUIVALENCE_MARGIN,
  PR_SCENARIOS,
  formatPercent,
  formatSigned,
  samplesForHalfWidth,
  waldInterval,
  wilsonInterval,
} from "./stats.js";

const SVG_NS = "http://www.w3.org/2000/svg";

function svgEl(tag, attrs = {}, text = "") {
  const el = document.createElementNS(SVG_NS, tag);
  for (const [key, value] of Object.entries(attrs)) {
    el.setAttribute(key, String(value));
  }
  if (text !== "") {
    el.textContent = text;
  }
  return el;
}

function clearNode(node) {
  while (node.firstChild) {
    node.removeChild(node.firstChild);
  }
}

/* --------------------------------------------------------------------------
 * Chapter 2: Stochastic Agent Eval Simulator ("Roll the Agent")
 * -------------------------------------------------------------------------- */
function initStochasticSim() {
  const trueRate = 0.70;
  // Pre-seed with 1 passing sample so initial load immediately proves why n=1 is uninformative.
  let outcomes = [1];
  let revealTruth = false;

  const tilesEl = document.getElementById("sim-tiles");
  const svgElRoot = document.getElementById("sim-ci-svg");
  const countEl = document.getElementById("sim-count");
  const rateEl = document.getElementById("sim-rate");
  const ciEl = document.getElementById("sim-ci");
  const widthEl = document.getElementById("sim-width");
  const btnRun1 = document.getElementById("sim-run-1");
  const btnRun5 = document.getElementById("sim-run-5");
  const btnRun20 = document.getElementById("sim-run-20");
  const btnReveal = document.getElementById("sim-reveal");
  const btnReset = document.getElementById("sim-reset");

  if (!tilesEl || !svgElRoot) return;

  function render() {
    clearNode(tilesEl);
    if (outcomes.length === 0) {
      const empty = document.createElement("span");
      empty.className = "sample-empty";
      empty.textContent = "Click “Run 1 Sample” to execute this eval once.";
      tilesEl.appendChild(empty);
    } else {
      const visible = outcomes.slice(-60);
      if (outcomes.length > 60) {
        const overflow = document.createElement("span");
        overflow.className = "sample-empty mono";
        overflow.textContent = `+${outcomes.length - 60} earlier ·`;
        tilesEl.appendChild(overflow);
      }
      for (const outcome of visible) {
        const tile = document.createElement("span");
        tile.className = `sample-tile ${outcome === 1 ? "pass" : "fail"}`;
        tile.textContent = outcome === 1 ? "1" : "0";
        tile.title = outcome === 1 ? "Sample passed (score = 1)" : "Sample failed (score = 0)";
        tilesEl.appendChild(tile);
      }
    }

    const totalSamples = outcomes.length;
    const successes = outcomes.reduce((acc, value) => acc + value, 0);
    const est = wilsonInterval(successes, totalSamples);

    countEl.textContent = `${successes} / ${totalSamples}`;
    rateEl.textContent = totalSamples > 0 ? formatPercent(est.point, 1) : "—";
    ciEl.textContent = `[${formatPercent(est.lower, 1)}, ${formatPercent(est.upper, 1)}]`;
    widthEl.textContent = `${(est.width * 100).toFixed(1)} pts`;

    // Render crisp 0-100% Wilson CI bar SVG
    clearNode(svgElRoot);
    const x0 = 42;
    const x1 = 718;
    const axisY = 54;
    const px = (value) => x0 + value * (x1 - x0);

    // Axis ticks 0% .. 100%
    svgElRoot.appendChild(svgEl("line", { x1: x0, y1: axisY, x2: x1, y2: axisY, stroke: "#CBD5E1", "stroke-width": 2 }));
    for (const tick of [0, 0.25, 0.5, 0.75, 1]) {
      const tx = px(tick);
      svgElRoot.appendChild(svgEl("line", { x1: tx, y1: axisY - 7, x2: tx, y2: axisY + 7, stroke: "#94A3B8", "stroke-width": 1.5 }));
      svgElRoot.appendChild(
        svgEl(
          "text",
          {
            x: tx,
            y: axisY + 26,
            "text-anchor": "middle",
            fill: "#6B7280",
            "font-size": 12,
            "font-family": "var(--mono)",
          },
          `${Math.round(tick * 100)}%`
        )
      );
    }

    // Optional hidden true rate line
    if (revealTruth) {
      const tx = px(trueRate);
      svgElRoot.appendChild(
        svgEl("line", {
          x1: tx,
          y1: 18,
          x2: tx,
          y2: axisY + 12,
          stroke: "#14B8A6",
          "stroke-width": 2,
          "stroke-dasharray": "4 4",
        })
      );
      svgElRoot.appendChild(
        svgEl(
          "text",
          {
            x: tx,
            y: 13,
            "text-anchor": "middle",
            fill: "#0F766E",
            "font-size": 12,
            "font-weight": 600,
            "font-family": "var(--sans)",
          },
          "True reliability = 70%"
        )
      );
    }

    // Wilson 95% CI bar
    const loX = px(est.lower);
    const hiX = px(est.upper);
    const barColor = est.width > 0.35 ? "#B45309" : "#4F46E5";
    svgElRoot.appendChild(
      svgEl("rect", {
        x: loX,
        y: axisY - 9,
        width: Math.max(4, hiX - loX),
        height: 18,
        rx: 9,
        fill: barColor,
        "fill-opacity": 0.18,
      })
    );
    svgElRoot.appendChild(
      svgEl("line", {
        x1: loX,
        y1: axisY,
        x2: hiX,
        y2: axisY,
        stroke: barColor,
        "stroke-width": 4,
        "stroke-linecap": "round",
      })
    );

    if (totalSamples > 0) {
      const ptX = px(est.point);
      svgElRoot.appendChild(
        svgEl("circle", {
          cx: ptX,
          cy: axisY,
          r: 7,
          fill: barColor,
          stroke: "#FFFFFF",
          "stroke-width": 2.5,
        })
      );
      const labelAnchor = ptX > x1 - 95 ? "end" : ptX < x0 + 95 ? "start" : "middle";
      const labelX = labelAnchor === "end" ? ptX - 6 : labelAnchor === "start" ? ptX + 6 : ptX;
      svgElRoot.appendChild(
        svgEl(
          "text",
          {
            x: labelX,
            y: axisY - 17,
            "text-anchor": labelAnchor,
            fill: barColor,
            "font-size": 12.5,
            "font-weight": 700,
            "font-family": "var(--mono)",
          },
          `n=${totalSamples} · ${formatPercent(est.point, 0)} (95% CI ${formatPercent(est.lower, 0)}–${formatPercent(est.upper, 0)})`
        )
      );
    }
  }

  function runSamples(count) {
    for (let i = 0; i < count; i += 1) {
      outcomes.push(Math.random() < trueRate ? 1 : 0);
    }
    render();
  }

  btnRun1.addEventListener("click", () => runSamples(1));
  btnRun5.addEventListener("click", () => runSamples(5));
  btnRun20.addEventListener("click", () => runSamples(20));
  btnReset.addEventListener("click", () => {
    outcomes = [];
    render();
  });
  btnReveal.addEventListener("click", () => {
    revealTruth = !revealTruth;
    btnReveal.setAttribute("aria-pressed", String(revealTruth));
    btnReveal.textContent = revealTruth ? "Hide true rate" : "Reveal true rate";
    render();
  });

  render();
}

/* --------------------------------------------------------------------------
 * Chapter 3A: Interactive Wilson Score CI vs. Sample Size N Explorer
 * -------------------------------------------------------------------------- */
function initWilsonExplorer() {
  const svg = document.getElementById("wilson-svg");
  const sliderN = document.getElementById("wilson-n");
  const sliderP = document.getElementById("wilson-p");
  const outN = document.getElementById("wilson-n-out");
  const outP = document.getElementById("wilson-p-out");
  const readoutPoint = document.getElementById("wilson-point");
  const readoutCi = document.getElementById("wilson-ci");
  const readoutWidth = document.getElementById("wilson-width");
  const readoutWald = document.getElementById("wilson-wald");
  const calloutNote = document.getElementById("wilson-note");
  const presets = document.querySelectorAll("[data-wilson-preset]");

  if (!svg || !sliderN || !sliderP) return;

  const maxN = 200;

  function render() {
    const n = Number(sliderN.value);
    const rate = Number(sliderP.value) / 100;
    const successes = Math.round(n * rate);
    const actualRate = successes / n;

    outN.textContent = `n = ${n}`;
    outP.textContent = `${Math.round(actualRate * 100)}% (${successes}/${n})`;

    const wilson = wilsonInterval(successes, n);
    const wald = waldInterval(successes, n);

    readoutPoint.textContent = formatPercent(wilson.point, 1);
    readoutCi.textContent = `[${formatPercent(wilson.lower, 1)}, ${formatPercent(wilson.upper, 1)}]`;
    readoutWidth.textContent = `±${((wilson.width / 2) * 100).toFixed(1)} pts`;
    readoutWald.textContent = `[${formatPercent(wald.lower, 1)}, ${formatPercent(wald.upper, 1)}]`;

    if (successes === n || successes === 0) {
      calloutNote.innerHTML =
        `<strong>Boundary sanity check:</strong> At ${successes}/${n} (${formatPercent(actualRate, 0)}), ` +
        `the textbook Wald formula collapses to a zero-width interval <code>[${formatPercent(wald.lower, 0)}, ${formatPercent(wald.upper, 0)}]</code> ` +
        `as if uncertainty vanished. <code>eval-runner</code> uses the <strong>Wilson score interval</strong>, honestly reporting ` +
        `<code>[${formatPercent(wilson.lower, 1)}, ${formatPercent(wilson.upper, 1)}]</code>.`;
    } else if (wald.lower < 0 || wald.upper > 1) {
      calloutNote.innerHTML =
        `<strong>Out-of-bounds warning:</strong> Notice Wald leaks outside [0%, 100%] ` +
        `(<code>[${formatPercent(wald.lower, 1)}, ${formatPercent(wald.upper, 1)}]</code>). ` +
        `The Wilson score interval stays strictly within valid probability bounds ` +
        `<code>[${formatPercent(wilson.lower, 1)}, ${formatPercent(wilson.upper, 1)}]</code>.`;
    } else {
      calloutNote.innerHTML =
        `<strong>The 1/&radic;N law:</strong> Uncertainty drops rapidly from <code>n=1</code> to <code>n=40</code>, then flattens out. ` +
        `Halving the confidence interval width requires <strong>4&times;</strong> as many samples.`;
    }

    clearNode(svg);
    const x0 = 64;
    const x1 = 780;
    const y0 = 26;
    const y1 = 278;

    const px = (sampleCount) => x0 + ((sampleCount - 1) / (maxN - 1)) * (x1 - x0);
    const py = (value) => y1 - value * (y1 - y0);

    // Horizontal grid lines (0% .. 100%)
    for (const g of [0, 0.2, 0.4, 0.6, 0.8, 1.0]) {
      const gy = py(g);
      svg.appendChild(
        svgEl("line", {
          x1: x0,
          y1: gy,
          x2: x1,
          y2: gy,
          stroke: g === 0 ? "#CBD5E1" : "#F1F5F9",
          "stroke-width": g === 0 ? 1.5 : 1,
        })
      );
      svg.appendChild(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: gy + 4,
            "text-anchor": "end",
            fill: "#6B7280",
            "font-size": 12,
            "font-family": "var(--mono)",
          },
          `${Math.round(g * 100)}%`
        )
      );
    }

    // X-axis ticks
    for (const tick of [1, 25, 50, 100, 150, 200]) {
      const tx = px(tick);
      svg.appendChild(svgEl("line", { x1: tx, y1: y1, x2: tx, y2: y1 + 6, stroke: "#94A3B8", "stroke-width": 1.2 }));
      svg.appendChild(
        svgEl(
          "text",
          {
            x: tx,
            y: y1 + 22,
            "text-anchor": "middle",
            fill: "#6B7280",
            "font-size": 12,
            "font-family": "var(--mono)",
          },
          String(tick)
        )
      );
    }
    svg.appendChild(
      svgEl(
        "text",
        {
          x: (x0 + x1) / 2,
          y: y1 + 44,
          "text-anchor": "middle",
          fill: "#6B7280",
          "font-size": 12.5,
          "font-family": "var(--sans)",
        },
        "Samples evaluated (N)"
      )
    );
    svg.appendChild(
      svgEl(
        "text",
        {
          x: x0,
          y: 14,
          fill: "#6B7280",
          "font-size": 12,
          "font-family": "var(--sans)",
        },
        "95% Wilson score confidence interval around observed pass rate"
      )
    );

    // Build smooth CI ribbon polygon for k = 1..maxN
    const upperPts = [];
    const lowerPts = [];
    for (let k = 1; k <= maxN; k += 1) {
      const estK = wilsonInterval(k * rate, k);
      upperPts.push(`${px(k).toFixed(1)},${py(estK.upper).toFixed(1)}`);
      lowerPts.unshift(`${px(k).toFixed(1)},${py(estK.lower).toFixed(1)}`);
    }

    svg.appendChild(
      svgEl("polygon", {
        points: `${upperPts.join(" ")} ${lowerPts.join(" ")}`,
        fill: "#4F46E5",
        "fill-opacity": 0.14,
      })
    );
    svg.appendChild(
      svgEl("polyline", {
        points: upperPts.join(" "),
        fill: "none",
        stroke: "#4F46E5",
        "stroke-width": 1.8,
        "stroke-opacity": 0.65,
      })
    );
    svg.appendChild(
      svgEl("polyline", {
        points: lowerPts.slice().reverse().join(" "),
        fill: "none",
        stroke: "#4F46E5",
        "stroke-width": 1.8,
        "stroke-opacity": 0.65,
      })
    );

    // Observed rate dashed horizontal line
    svg.appendChild(
      svgEl("line", {
        x1: x0,
        y1: py(rate),
        x2: x1,
        y2: py(rate),
        stroke: "#4F46E5",
        "stroke-width": 1.25,
        "stroke-dasharray": "5 5",
        "stroke-opacity": 0.6,
      })
    );

    // Current N highlighted vertical CI bar
    const curX = px(n);
    const curLoY = py(wilson.lower);
    const curHiY = py(wilson.upper);
    const curPtY = py(wilson.point);

    svg.appendChild(
      svgEl("line", {
        x1: curX,
        y1: y0,
        x2: curX,
        y2: y1,
        stroke: "#CBD5E1",
        "stroke-width": 1,
        "stroke-dasharray": "3 3",
      })
    );
    svg.appendChild(
      svgEl("line", {
        x1: curX,
        y1: curLoY,
        x2: curX,
        y2: curHiY,
        stroke: "#4F46E5",
        "stroke-width": 5,
        "stroke-linecap": "round",
      })
    );
    svg.appendChild(
      svgEl("circle", {
        cx: curX,
        cy: curPtY,
        r: 7,
        fill: "#4F46E5",
        stroke: "#FFFFFF",
        "stroke-width": 2.5,
      })
    );

    // Direct label next to current point
    const placeLeft = curX > x1 - 190;
    const labelX = placeLeft ? curX - 14 : curX + 14;
    const anchor = placeLeft ? "end" : "start";
    const labelY = Math.max(y0 + 16, Math.min(y1 - 12, curPtY + 4));

    svg.appendChild(
      svgEl(
        "text",
        {
          x: labelX,
          y: labelY,
          "text-anchor": anchor,
          fill: "#111827",
          "font-size": 12.5,
          "font-weight": 700,
          "font-family": "var(--mono)",
        },
        `n=${n}: [${formatPercent(wilson.lower, 1)}, ${formatPercent(wilson.upper, 1)}]`
      )
    );
  }

  sliderN.addEventListener("input", render);
  sliderP.addEventListener("input", render);
  presets.forEach((btn) => {
    btn.addEventListener("click", () => {
      const presetN = btn.getAttribute("data-wilson-n");
      const presetP = btn.getAttribute("data-wilson-p");
      if (presetN) sliderN.value = presetN;
      if (presetP) sliderP.value = presetP;
      render();
    });
  });

  render();
}

/* --------------------------------------------------------------------------
 * Chapter 3B: Comparing a PR Against a Baseline (Paired Delta Visualizer)
 * -------------------------------------------------------------------------- */
function initPrComparison() {
  const buttons = document.querySelectorAll("[data-pr-scenario]");
  const svg = document.getElementById("pr-delta-svg");
  const evalEl = document.getElementById("pr-eval-name");
  const chipEl = document.getElementById("pr-verdict-chip");
  const baseEl = document.getElementById("pr-base-rate");
  const candEl = document.getElementById("pr-cand-rate");
  const deltaEl = document.getElementById("pr-delta-val");
  const wltEl = document.getElementById("pr-wlt");
  const pImpEl = document.getElementById("pr-pimp");
  const ruleEl = document.getElementById("pr-stopping-rule");
  const actionEl = document.getElementById("pr-action-hint");

  if (!svg || buttons.length === 0) return;

  const colorMap = {
    good: "#15803D",
    bad: "#B91C1C",
    neutral: "#6B7280",
    warn: "#B45309",
  };

  function renderScenario(scenarioId) {
    const sc = PR_SCENARIOS[scenarioId] || PR_SCENARIOS.improved;

    buttons.forEach((btn) => {
      const active = btn.getAttribute("data-pr-scenario") === sc.id;
      btn.classList.toggle("active", active);
      btn.setAttribute("aria-selected", String(active));
    });

    evalEl.textContent = sc.evalId;
    chipEl.className = `chip ${sc.chipClass}`;
    chipEl.innerHTML = `<span class="dot"></span>${sc.verdict}`;
    baseEl.textContent = formatPercent(sc.baseRate, 0);
    candEl.textContent = formatPercent(sc.candidateRate, 0);
    deltaEl.textContent = `${formatSigned(sc.delta)} [${formatSigned(sc.lower)}, ${formatSigned(sc.upper)}]`;
    wltEl.textContent = `${sc.wins}W / ${sc.losses}L / ${sc.ties}T (n=${sc.pairs})`;
    pImpEl.textContent = sc.pImprovement.toFixed(2);
    ruleEl.textContent = sc.stoppingRule;
    actionEl.textContent = sc.action;

    clearNode(svg);
    const x0 = 56;
    const x1 = 744;
    const minVal = -0.5;
    const maxVal = 0.5;
    const px = (val) => x0 + ((val - minVal) / (maxVal - minVal)) * (x1 - x0);
    const centerY = 92;

    // Shaded equivalence margin [-0.05, +0.05]
    const eqLeft = px(-DEFAULT_EQUIVALENCE_MARGIN);
    const eqRight = px(DEFAULT_EQUIVALENCE_MARGIN);
    svg.appendChild(
      svgEl("rect", {
        x: eqLeft,
        y: 28,
        width: eqRight - eqLeft,
        height: 112,
        fill: "#F1F5F9",
        stroke: "#E2E8F0",
        "stroke-width": 1,
      })
    );
    svg.appendChild(
      svgEl(
        "text",
        {
          x: px(0),
          y: 20,
          "text-anchor": "middle",
          fill: "#6B7280",
          "font-size": 11.5,
          "font-family": "var(--mono)",
        },
        "equivalence margin ±0.05"
      )
    );

    // Region hints
    svg.appendChild(
      svgEl(
        "text",
        {
          x: x0 + 6,
          y: 44,
          fill: "#B91C1C",
          "font-size": 11.5,
          "font-weight": 600,
          "fill-opacity": 0.75,
        },
        "← REGRESSED (CI < 0)"
      )
    );
    svg.appendChild(
      svgEl(
        "text",
        {
          x: x1 - 6,
          y: 44,
          "text-anchor": "end",
          fill: "#15803D",
          "font-size": 11.5,
          "font-weight": 600,
          "fill-opacity": 0.75,
        },
        "IMPROVED (CI > 0) →"
      )
    );

    // Zero line
    svg.appendChild(
      svgEl("line", {
        x1: px(0),
        y1: 28,
        x2: px(0),
        y2: 140,
        stroke: "#64748B",
        "stroke-width": 2,
        "stroke-dasharray": "4 3",
      })
    );

    // Main axis
    svg.appendChild(
      svgEl("line", {
        x1: x0,
        y1: 140,
        x2: x1,
        y2: 140,
        stroke: "#CBD5E1",
        "stroke-width": 1.5,
      })
    );
    for (const tick of [-0.5, -0.25, -0.05, 0, 0.05, 0.25, 0.5]) {
      const tx = px(tick);
      const isMinor = Math.abs(tick) === 0.05;
      svg.appendChild(
        svgEl("line", {
          x1: tx,
          y1: 140,
          x2: tx,
          y2: isMinor ? 144 : 147,
          stroke: "#94A3B8",
          "stroke-width": 1.2,
        })
      );
      if (!isMinor) {
        svg.appendChild(
          svgEl(
            "text",
            {
              x: tx,
              y: 162,
              "text-anchor": "middle",
              fill: "#6B7280",
              "font-size": 12,
              "font-family": "var(--mono)",
            },
            tick === 0 ? "0" : formatSigned(tick)
          )
        );
      }
    }

    // Paired Delta CI whisker
    const color = colorMap[sc.chipClass] || "#4F46E5";
    const loX = px(sc.lower);
    const hiX = px(sc.upper);
    const ptX = px(sc.delta);

    svg.appendChild(
      svgEl("rect", {
        x: loX,
        y: centerY - 12,
        width: Math.max(6, hiX - loX),
        height: 24,
        rx: 12,
        fill: color,
        "fill-opacity": 0.16,
      })
    );
    svg.appendChild(
      svgEl("line", {
        x1: loX,
        y1: centerY,
        x2: hiX,
        y2: centerY,
        stroke: color,
        "stroke-width": 4.5,
        "stroke-linecap": "round",
      })
    );
    // End caps
    svg.appendChild(svgEl("line", { x1: loX, y1: centerY - 8, x2: loX, y2: centerY + 8, stroke: color, "stroke-width": 2.5, "stroke-linecap": "round" }));
    svg.appendChild(svgEl("line", { x1: hiX, y1: centerY - 8, x2: hiX, y2: centerY + 8, stroke: color, "stroke-width": 2.5, "stroke-linecap": "round" }));
    // Point estimate dot
    svg.appendChild(
      svgEl("circle", {
        cx: ptX,
        cy: centerY,
        r: 8,
        fill: color,
        stroke: "#FFFFFF",
        "stroke-width": 2.5,
      })
    );
    // Direct label above point
    svg.appendChild(
      svgEl(
        "text",
        {
          x: ptX,
          y: centerY - 20,
          "text-anchor": "middle",
          fill: color,
          "font-size": 13,
          "font-weight": 700,
          "font-family": "var(--mono)",
        },
        `Δ = ${formatSigned(sc.delta)}  [${formatSigned(sc.lower)}, ${formatSigned(sc.upper)}]`
      )
    );
  }

  buttons.forEach((btn) => {
    btn.addEventListener("click", () => {
      renderScenario(btn.getAttribute("data-pr-scenario"));
    });
  });

  renderScenario("improved");
}

/* --------------------------------------------------------------------------
 * Chapter 4: Quadratic Cost Wall Explorer (1/W^2 scaling)
 * -------------------------------------------------------------------------- */
function initCostWall() {
  const sliderMargin = document.getElementById("cost-margin");
  const sliderEvals = document.getElementById("cost-evals");
  const sliderPrice = document.getElementById("cost-price");
  const outMargin = document.getElementById("cost-margin-out");
  const outEvals = document.getElementById("cost-evals-out");
  const outPrice = document.getElementById("cost-price-out");
  const outSamplesPerEval = document.getElementById("cost-samples-per-eval");
  const outTotalSamples = document.getElementById("cost-total-samples");
  const outTotalDollars = document.getElementById("cost-total-dollars");
  const svg = document.getElementById("cost-wall-svg");

  if (!sliderMargin || !sliderEvals || !sliderPrice || !svg) return;

  function render() {
    const marginPct = Number(sliderMargin.value);
    const evalCount = Number(sliderEvals.value);
    const pricePerSample = Number(sliderPrice.value) / 100;

    const perEvalSamples = samplesForHalfWidth(marginPct / 100, 0.5);
    // Candidate samples across the suite (assuming baseline is already cached/reused).
    const totalSamples = perEvalSamples * evalCount;
    const totalCost = totalSamples * pricePerSample;

    outMargin.textContent = `±${marginPct}%`;
    outEvals.textContent = `${evalCount} eval${evalCount === 1 ? "" : "s"}`;
    outPrice.textContent = `$${pricePerSample.toFixed(2)} / sample`;

    outSamplesPerEval.textContent = perEvalSamples.toLocaleString();
    outTotalSamples.textContent = totalSamples.toLocaleString();
    outTotalDollars.textContent = `$${totalCost.toLocaleString(undefined, { minimumFractionDigits: 2, maximumFractionDigits: 2 })}`;

    // Draw bar chart of reference margins plus the active slider margin so every value 2..15 highlights cleanly.
    clearNode(svg);
    const margins = Array.from(new Set([15, 10, 7, 5, 3, 2, marginPct])).sort((a, b) => b - a);
    const maxSamples = samplesForHalfWidth(0.02, 0.5);
    const x0 = 68;
    const x1 = 740;
    const y0 = 24;
    const y1 = 198;
    const barGap = 14;
    const barWidth = (x1 - x0 - barGap * (margins.length + 1)) / margins.length;

    svg.appendChild(svgEl("line", { x1: x0, y1: y1, x2: x1, y2: y1, stroke: "#CBD5E1", "stroke-width": 1.5 }));
    for (const tick of [0, 600, 1200, 1800, 2400]) {
      const ty = y1 - (tick / maxSamples) * (y1 - y0);
      svg.appendChild(svgEl("line", { x1: x0, y1: ty, x2: x1, y2: ty, stroke: "#F1F5F9", "stroke-width": 1 }));
      svg.appendChild(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: ty + 4,
            "text-anchor": "end",
            fill: "#6B7280",
            "font-size": 11.5,
            "font-family": "var(--mono)",
          },
          tick.toLocaleString()
        )
      );
    }

    margins.forEach((m, index) => {
      const n = samplesForHalfWidth(m / 100, 0.5);
      const barH = Math.max(4, (n / maxSamples) * (y1 - y0));
      const bx = x0 + barGap + index * (barWidth + barGap);
      const by = y1 - barH;
      const isSelected = m === marginPct;
      const fill = isSelected ? "#4F46E5" : m <= 3 ? "#FCA5A5" : "#C7D2FE";

      svg.appendChild(
        svgEl("rect", {
          x: bx,
          y: by,
          width: barWidth,
          height: barH,
          rx: 6,
          fill,
        })
      );
      svg.appendChild(
        svgEl(
          "text",
          {
            x: bx + barWidth / 2,
            y: by - 7,
            "text-anchor": "middle",
            fill: isSelected ? "#3730A3" : "#374151",
            "font-size": 12,
            "font-weight": isSelected ? 700 : 600,
            "font-family": "var(--mono)",
          },
          `n=${n.toLocaleString()}`
        )
      );
      svg.appendChild(
        svgEl(
          "text",
          {
            x: bx + barWidth / 2,
            y: y1 + 19,
            "text-anchor": "middle",
            fill: isSelected ? "#4F46E5" : "#6B7280",
            "font-size": 12,
            "font-weight": isSelected ? 700 : 500,
            "font-family": "var(--mono)",
          },
          `±${m}%`
        )
      );
    });

    svg.appendChild(
      svgEl(
        "text",
        {
          x: (x0 + x1) / 2,
          y: y1 + 42,
          "text-anchor": "middle",
          fill: "#6B7280",
          "font-size": 12,
          "font-family": "var(--sans)",
        },
        "Target 95% confidence interval half-width (samples per eval, worst-case p = 0.5)"
      )
    );
  }

  sliderMargin.addEventListener("input", render);
  sliderEvals.addEventListener("input", render);
  sliderPrice.addEventListener("input", render);
  render();
}

/* --------------------------------------------------------------------------
 * Chapter 5: Adaptive Paired Sampling Replay (triage/runbook_lookup)
 * -------------------------------------------------------------------------- */
function initAdaptiveReplay() {
  const svg = document.getElementById("adaptive-svg");
  const sliderStep = document.getElementById("adaptive-step");
  const btnPlay = document.getElementById("adaptive-play");
  const btnStep = document.getElementById("adaptive-next");
  const btnReset = document.getElementById("adaptive-reset");
  const outSamples = document.getElementById("adaptive-samples");
  const outDelta = document.getElementById("adaptive-delta");
  const outStatus = document.getElementById("adaptive-status");
  const outSaved = document.getElementById("adaptive-saved");

  if (!svg || !sliderStep) return;

  // Derive the first stopping batch dynamically (first step where CI lower > 0, i.e. n=48).
  const firstStopIndex = ADAPTIVE_BATCH_STEPS.findIndex((step) => step.lower > 0);
  const stopIndex = firstStopIndex >= 0 ? firstStopIndex : ADAPTIVE_BATCH_STEPS.length - 1;
  sliderStep.max = String(ADAPTIVE_BATCH_STEPS.length - 1);
  let currentStep = stopIndex;
  let timer = null;

  function stopPlayback() {
    if (timer !== null) {
      clearInterval(timer);
      timer = null;
      btnPlay.textContent = "Play Batches";
    }
  }

  function render() {
    sliderStep.value = String(currentStep);
    const point = ADAPTIVE_BATCH_STEPS[currentStep];
    const mid = (point.lower + point.upper) / 2;
    const isDecided = point.lower > 0;
    const bruteForceCost = 1400;
    const savedPct = ((1 - point.costUSD / bruteForceCost) * 100).toFixed(1);

    outSamples.textContent = `n = ${point.samples} pairs`;
    outDelta.textContent = `${formatSigned(mid)} [${formatSigned(point.lower)}, ${formatSigned(point.upper)}]`;
    outStatus.className = `chip ${isDecided ? "good" : "warn"}`;
    outStatus.innerHTML = isDecided
      ? '<span class="dot"></span>IMPROVED · stop!'
      : '<span class="dot"></span>continue next batch';
    outSaved.textContent = `$${point.costUSD.toFixed(2)} (${savedPct}% saved vs. $1,400)`;

    clearNode(svg);
    const x0 = 66;
    const x1 = 760;
    const y0 = 32;
    const y1 = 290;
    const minY = -0.5;
    const maxY = 0.85;
    const px = (n) => x0 + (n / 104) * (x1 - x0);
    const py = (val) => y1 - ((val - minY) / (maxY - minY)) * (y1 - y0);

    // Shaded equivalence margin ±0.05
    svg.appendChild(
      svgEl("rect", {
        x: x0,
        y: py(DEFAULT_EQUIVALENCE_MARGIN),
        width: x1 - x0,
        height: py(-DEFAULT_EQUIVALENCE_MARGIN) - py(DEFAULT_EQUIVALENCE_MARGIN),
        fill: "#F1F5F9",
      })
    );
    svg.appendChild(
      svgEl(
        "text",
        {
          x: x1 - 6,
          y: py(DEFAULT_EQUIVALENCE_MARGIN) - 6,
          "text-anchor": "end",
          fill: "#6B7280",
          "font-size": 11,
          "font-family": "var(--mono)",
        },
        "equivalence margin ±0.05"
      )
    );

    // Horizontal grid
    for (const g of [-0.5, -0.25, 0, 0.25, 0.5, 0.75]) {
      const gy = py(g);
      svg.appendChild(
        svgEl("line", {
          x1: x0,
          y1: gy,
          x2: x1,
          y2: gy,
          stroke: g === 0 ? "#64748B" : "#F1F5F9",
          "stroke-width": g === 0 ? 1.8 : 1,
          "stroke-dasharray": g === 0 ? "4 3" : "none",
        })
      );
      svg.appendChild(
        svgEl(
          "text",
          {
            x: x0 - 10,
            y: gy + 4,
            "text-anchor": "end",
            fill: "#6B7280",
            "font-size": 11.5,
            "font-family": "var(--mono)",
          },
          g === 0 ? "0" : formatSigned(g)
        )
      );
    }

    // X-axis
    svg.appendChild(svgEl("line", { x1: x0, y1: y1, x2: x1, y2: y1, stroke: "#CBD5E1", "stroke-width": 1.5 }));
    for (const tick of [0, 16, 32, 48, 64, 80, 96]) {
      const tx = px(tick);
      svg.appendChild(svgEl("line", { x1: tx, y1: y1, x2: tx, y2: y1 + 5, stroke: "#94A3B8", "stroke-width": 1.2 }));
      svg.appendChild(
        svgEl(
          "text",
          {
            x: tx,
            y: y1 + 20,
            "text-anchor": "middle",
            fill: "#6B7280",
            "font-size": 11.5,
            "font-family": "var(--mono)",
          },
          String(tick)
        )
      );
    }
    svg.appendChild(
      svgEl(
        "text",
        {
          x: (x0 + x1) / 2,
          y: y1 + 42,
          "text-anchor": "middle",
          fill: "#6B7280",
          "font-size": 12,
          "font-family": "var(--sans)",
        },
        "Paired samples run (n)"
      )
    );
    svg.appendChild(
      svgEl(
        "text",
        {
          x: x0,
          y: 18,
          fill: "#6B7280",
          "font-size": 12,
          "font-family": "var(--sans)",
        },
        "Paired Δ score (95% bootstrap CI) · triage/runbook_lookup"
      )
    );

    // Draw future ghost points faintly to show what adaptive stopping avoids running
    for (let i = currentStep + 1; i < ADAPTIVE_BATCH_STEPS.length; i += 1) {
      const p = ADAPTIVE_BATCH_STEPS[i];
      const cx = px(p.samples);
      svg.appendChild(
        svgEl("line", {
          x1: cx,
          y1: py(p.lower),
          x2: cx,
          y2: py(p.upper),
          stroke: "#E2E8F0",
          "stroke-width": 3,
          "stroke-linecap": "round",
          "stroke-dasharray": "3 3",
        })
      );
    }

    // Draw evaluated points up to currentStep
    for (let i = 0; i <= currentStep; i += 1) {
      const p = ADAPTIVE_BATCH_STEPS[i];
      const cx = px(p.samples);
      const loY = py(p.lower);
      const hiY = py(p.upper);
      const midY = py((p.lower + p.upper) / 2);
      const col = p.lower > 0 ? "#15803D" : "#B45309";
      const isCurrent = i === currentStep;

      svg.appendChild(
        svgEl("line", {
          x1: cx,
          y1: loY,
          x2: cx,
          y2: hiY,
          stroke: col,
          "stroke-width": isCurrent ? 5 : 3.5,
          "stroke-linecap": "round",
          "stroke-opacity": isCurrent ? 1 : 0.72,
        })
      );
      svg.appendChild(
        svgEl("circle", {
          cx,
          cy: midY,
          r: isCurrent ? 6.5 : 4.5,
          fill: col,
          stroke: "#FFFFFF",
          "stroke-width": 2,
        })
      );

      if (isCurrent) {
        const placeLeft = cx > x1 - 210;
        const labelX = placeLeft ? cx - 14 : cx + 14;
        const anchor = placeLeft ? "end" : "start";
        const suffix = p.lower > 0 ? " → CI > 0: IMPROVED" : " → spans 0: continue";
        svg.appendChild(
          svgEl(
            "text",
            {
              x: labelX,
              y: midY - 12,
              "text-anchor": anchor,
              fill: col,
              "font-size": 12.5,
              "font-weight": 700,
              "font-family": "var(--mono)",
            },
            `n=${p.samples}${suffix}`
          )
        );
      }
    }
  }

  sliderStep.addEventListener("input", () => {
    stopPlayback();
    currentStep = Number(sliderStep.value);
    render();
  });

  btnStep.addEventListener("click", () => {
    stopPlayback();
    currentStep = (currentStep + 1) % ADAPTIVE_BATCH_STEPS.length;
    render();
  });

  btnReset.addEventListener("click", () => {
    stopPlayback();
    currentStep = 0;
    render();
  });

  btnPlay.addEventListener("click", () => {
    if (timer !== null) {
      stopPlayback();
      return;
    }
    if (currentStep >= stopIndex) {
      currentStep = 0;
      render();
    }
    btnPlay.textContent = "Pause";
    timer = setInterval(() => {
      if (currentStep < ADAPTIVE_BATCH_STEPS.length - 1) {
        currentStep += 1;
        render();
        // Pause automatically at the first batch where the CI clears zero (lower > 0).
        if (ADAPTIVE_BATCH_STEPS[currentStep].lower > 0) {
          stopPlayback();
        }
      } else {
        stopPlayback();
      }
    }, 650);
  });

  render();
}

/* --------------------------------------------------------------------------
 * Sticky Chapter Highlighting & Keyboard Demo Stepping (J / K)
 * -------------------------------------------------------------------------- */
function initNavigation() {
  const navLinks = Array.from(document.querySelectorAll(".chapter-nav a[href^='#']"));
  const sections = navLinks
    .map((link) => document.querySelector(link.getAttribute("href")))
    .filter(Boolean);

  if (sections.length === 0) return;

  const setActive = (id) => {
    navLinks.forEach((link) => {
      link.classList.toggle("active", link.getAttribute("href") === `#${id}`);
    });
  };

  if ("IntersectionObserver" in window) {
    const observer = new IntersectionObserver(
      (entries) => {
        const visible = entries
          .filter((entry) => entry.isIntersecting)
          .sort((a, b) => b.intersectionRatio - a.intersectionRatio);
        if (visible.length > 0) {
          setActive(visible[0].target.id);
        }
      },
      { rootMargin: "-25% 0px -55% 0px", threshold: [0.1, 0.4, 0.7] }
    );
    sections.forEach((section) => observer.observe(section));
  }

  // Keyboard chapter stepping for live demos: j = next chapter, k = previous chapter
  const storyTargets = [document.getElementById("top"), ...sections].filter(Boolean);
  document.addEventListener("keydown", (event) => {
    if (event.metaKey || event.ctrlKey || event.altKey) return;
    const tag = event.target?.tagName?.toLowerCase();
    if (tag === "input" || tag === "textarea" || tag === "select" || event.target?.isContentEditable) {
      return;
    }
    if (event.key !== "j" && event.key !== "k") return;

    const scrollY = window.scrollY + 120;
    let currentIndex = 0;
    for (let i = 0; i < storyTargets.length; i += 1) {
      if (storyTargets[i].offsetTop <= scrollY) {
        currentIndex = i;
      }
    }
    const nextIndex =
      event.key === "j"
        ? Math.min(storyTargets.length - 1, currentIndex + 1)
        : Math.max(0, currentIndex - 1);
    storyTargets[nextIndex].scrollIntoView({ behavior: "smooth" });
  });
}

document.addEventListener("DOMContentLoaded", () => {
  initStochasticSim();
  initWilsonExplorer();
  initPrComparison();
  initCostWall();
  initAdaptiveReplay();
  initNavigation();
});
