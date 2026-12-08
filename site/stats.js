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

/**
 * Statistical calculations mirroring pkg/stats for the interactive
 * visualizations on the eval-runner GitHub Pages site.
 */

export const Z_95 = 1.959963984540054;
export const DEFAULT_EQUIVALENCE_MARGIN = 0.05;
export const MIN_PAIRS_TO_DECIDE = 8;

/**
 * Computes the Wilson score confidence interval for a binomial proportion.
 * Matches pkg/stats.Proportion(successes, n, 0.95).
 *
 * @param {number} successes
 * @param {number} totalSamples
 * @param {number} [z=Z_95]
 * @returns {{ point: number, lower: number, upper: number, width: number, totalSamples: number }}
 */
export function wilsonInterval(successes, totalSamples, z = Z_95) {
  if (totalSamples <= 0) {
    return { point: 0, lower: 0, upper: 1, width: 1, totalSamples: 0 };
  }
  const clampedSuccesses = Math.max(0, Math.min(totalSamples, successes));
  const rate = clampedSuccesses / totalSamples;
  const z2 = z * z;
  const denominator = 1 + z2 / totalSamples;
  const center = (rate + z2 / (2 * totalSamples)) / denominator;
  const margin =
    (z / denominator) *
    Math.sqrt((rate * (1 - rate)) / totalSamples + z2 / (4 * totalSamples * totalSamples));
  const lower = Math.max(0, center - margin);
  const upper = Math.min(1, center + margin);
  return {
    point: rate,
    lower,
    upper,
    width: upper - lower,
    totalSamples,
  };
}

/**
 * Computes the textbook Wald interval (for comparison to illustrate why
 * Wilson is preferred at small n and boundary proportions 0 or 1).
 *
 * @param {number} successes
 * @param {number} totalSamples
 * @param {number} [z=Z_95]
 * @returns {{ point: number, lower: number, upper: number, width: number }}
 */
export function waldInterval(successes, totalSamples, z = Z_95) {
  if (totalSamples <= 0) {
    return { point: 0, lower: 0, upper: 1, width: 1 };
  }
  const clampedSuccesses = Math.max(0, Math.min(totalSamples, successes));
  const rate = clampedSuccesses / totalSamples;
  const margin = z * Math.sqrt((rate * (1 - rate)) / totalSamples);
  return {
    point: rate,
    lower: rate - margin,
    upper: rate + margin,
    width: 2 * margin,
  };
}

/**
 * Computes the approximate sample count needed for a 95% confidence interval
 * half-width W around a worst-case proportion p = 0.5: n = ceil(z^2 * p(1-p) / W^2).
 *
 * @param {number} targetHalfWidth
 * @param {number} [rate=0.5]
 * @returns {number}
 */
export function samplesForHalfWidth(targetHalfWidth, rate = 0.5) {
  if (targetHalfWidth <= 0) {
    return Infinity;
  }
  const variance = rate * (1 - rate);
  return Math.max(1, Math.ceil((Z_95 * Z_95 * variance) / (targetHalfWidth * targetHalfWidth)));
}

/**
 * Worked example batch progression from docs/statistics.md §5.2 and docs/concept/ui/budget.html
 * for triage/runbook_lookup (paired Candidate vs Baseline). All batches with n < 48 span zero
 * (lower <= 0) and continue; n = 48 is the first batch where lower > 0 (improved, stop).
 */
export const ADAPTIVE_BATCH_STEPS = [
  { samples: 4, lower: -0.42, upper: 0.78, label: "continue", costUSD: 0.17 },
  { samples: 8, lower: -0.21, upper: 0.60, label: "continue", costUSD: 0.34 },
  { samples: 12, lower: -0.12, upper: 0.52, label: "continue", costUSD: 0.51 },
  { samples: 16, lower: -0.06, upper: 0.48, label: "continue", costUSD: 0.68 },
  { samples: 24, lower: -0.02, upper: 0.44, label: "continue", costUSD: 1.02 },
  { samples: 32, lower: -0.01, upper: 0.41, label: "continue", costUSD: 1.37 },
  { samples: 40, lower: 0.00, upper: 0.38, label: "continue", costUSD: 1.71 },
  { samples: 48, lower: 0.11, upper: 0.35, label: "improved", costUSD: 2.05 },
  { samples: 64, lower: 0.13, upper: 0.33, label: "improved", costUSD: 2.73 },
  { samples: 80, lower: 0.14, upper: 0.32, label: "improved", costUSD: 3.42 },
  { samples: 96, lower: 0.15, upper: 0.31, label: "improved", costUSD: 4.10 },
];

/**
 * Canonical PR-vs-Baseline scenarios grounded in docs/statistics.md §4-§5.
 */
export const PR_SCENARIOS = {
  improved: {
    id: "improved",
    evalId: "triage/runbook_lookup",
    title: "Clear Improvement",
    verdict: "IMPROVED",
    chipClass: "good",
    baseRate: 0.61,
    candidateRate: 0.84,
    delta: 0.23,
    lower: 0.11,
    upper: 0.35,
    pairs: 48,
    wins: 15,
    losses: 4,
    ties: 29,
    pImprovement: 0.99,
    stoppingRule: "95% CI [+0.11, +0.35] lies strictly above zero (n ≥ 8). Stop early and mark IMPROVED.",
    action: "Check run passes · no further samples needed",
  },
  regressed: {
    id: "regressed",
    evalId: "triage/auth_policy_check",
    title: "Regression Caught",
    verdict: "REGRESSED",
    chipClass: "bad",
    baseRate: 0.86,
    candidateRate: 0.64,
    delta: -0.22,
    lower: -0.35,
    upper: -0.09,
    pairs: 40,
    wins: 2,
    losses: 11,
    ties: 27,
    pImprovement: 0.01,
    stoppingRule: "95% CI [-0.35, -0.09] lies strictly below zero (n ≥ 8). Stop early and fail PR check.",
    action: "Check run fails · inspect failed trajectories before merge",
  },
  unchanged: {
    id: "unchanged",
    evalId: "triage/escalation_policy",
    title: "Statistically Unchanged",
    verdict: "UNCHANGED",
    chipClass: "neutral",
    baseRate: 0.88,
    candidateRate: 0.89,
    delta: 0.01,
    lower: -0.03,
    upper: 0.05,
    pairs: 48,
    wins: 2,
    losses: 1,
    ties: 45,
    pImprovement: 0.56,
    stoppingRule: "95% CI [-0.03, +0.05] fits entirely inside the ±0.05 equivalence margin. Stop and mark UNCHANGED.",
    action: "Check run passes · equivalent within ±0.05 tolerance",
  },
  inconclusive: {
    id: "inconclusive",
    evalId: "triage/summary_quality",
    title: "Inconclusive (More Signal Needed)",
    verdict: "INCONCLUSIVE",
    chipClass: "warn",
    baseRate: 0.72,
    candidateRate: 0.75,
    delta: 0.03,
    lower: -0.08,
    upper: 0.14,
    pairs: 16,
    wins: 2,
    losses: 1,
    ties: 13,
    pImprovement: 0.60,
    stoppingRule: "95% CI [-0.08, +0.14] still spans zero and exceeds ±0.05 when sample cap or budget is reached.",
    action: "Neutral check · comment /eval more 32 (~$1.40) to narrow CI",
  },
};

/**
 * Formats a number in [0, 1] as a percentage string, e.g. 0.723 -> "72.3%" or "72%".
 *
 * @param {number} value
 * @param {number} [decimals=1]
 * @returns {string}
 */
export function formatPercent(value, decimals = 1) {
  return `${(value * 100).toFixed(decimals)}%`;
}

/**
 * Formats a signed delta, e.g. 0.23 -> "+0.23", -0.05 -> "-0.05".
 *
 * @param {number} value
 * @param {number} [decimals=2]
 * @returns {string}
 */
export function formatSigned(value, decimals = 2) {
  const rounded = Number(value.toFixed(decimals));
  if (Object.is(rounded, -0) || rounded === 0) {
    return `+${(0).toFixed(decimals)}`;
  }
  return `${rounded > 0 ? "+" : ""}${rounded.toFixed(decimals)}`;
}
