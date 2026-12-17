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

# Statistics in eval-runner: Adaptive, Paired Sampling

**Principle: Bound the confidence interval, not the budget.**

An agent is a distribution, not a function: evaluating an agent on the same prompt yields different trajectories and scores across runs. Naive CI setups (e.g. 1,000 runs × every eval × every PR) are economically ruinous ($1,400+ and hours of execution per PR). `eval-runner` treats evaluation as an adaptive statistical estimation problem: it runs paired samples until the confidence interval on the delta either clears zero or fits entirely within an equivalence margin, reaching the exact same verdict for a fraction of the cost ($4.10 and 14 minutes).

The statistical core is implemented as a pure Go package in `pkg/stats` with no cluster or third-party dependencies.

In the `eval-runner` controller, each completed eval on a `Run` reports its point estimate in `status.evals[].successRate` and its 95% confidence interval in `status.evals[].successRateCI: {lower, upper, confidence: 0.95, method: "wilson"|"t"}` (see [API Reference: Run](api.md)). Aggregate run counts, total samples, and the range of eval success rates are recorded in `status.summary`.

---

## 1. Single-Eval Success Rate & Confidence Intervals

### 1.1 Proportion: Wilson Score Interval

For binary success/failure outcomes (0 or 1), `Proportion(successes, n int, confidence float64) Estimate` computes the point estimate $p = x/n$ and the **Wilson score confidence interval**.

#### Why Wilson Over Wald
The textbook Wald interval is:
$$p \pm z \sqrt{\frac{p(1-p)}{n}}$$

While ubiquitous in introductory textbooks, the Wald interval is disastrous for LLM evals:
1. **Severe under-coverage at small $n$**: For sample sizes common in early eval phases ($n=10 \dots 40$), actual coverage is often far below 95% (frequently dropping below 80%).
2. **Degeneracy at boundaries**: When $x=0$ or $x=n$, the sample variance $\sqrt{p(1-p)/n}$ evaluates to 0, producing an absurd zero-width interval $[0, 0]$ or $[1, 1]$.
3. **Out-of-bounds intervals**: Wald intervals routinely produce lower bounds $< 0$ or upper bounds $> 1$.

The Wilson score interval inverts the score test under the binomial distribution:
$$\text{Center} = \frac{p + \frac{z^2}{2n}}{1 + \frac{z^2}{n}}, \quad \text{Margin} = \frac{z}{1 + \frac{z^2}{n}} \sqrt{\frac{p(1-p)}{n} + \frac{z^2}{4n^2}}$$
$$\text{CI} = \left[\max\left(0, \text{Center} - \text{Margin}\right), \; \min\left(1, \text{Center} + \text{Margin}\right)\right]$$

For example, at 95% confidence ($z \approx 1.96$):
- $7 / 10$ successes $\implies [0.397, \; 0.892]$ (point: $0.70$)
- $0 / 10$ successes $\implies [0.000, \; 0.278]$ (bounded, non-zero uncertainty)
- $10 / 10$ successes $\implies [0.722, \; 1.000]$ (bounded)

Empirical simulation confirms that Wilson maintains ~95% coverage across small and moderate $n$.

### 1.2 Mean: Student's t-Interval for Partial Credit

Inspect scorers frequently emit continuous partial credit scores in $[0, 1]$ (e.g. model-graded fact scores). For non-binary scores, `Mean(scores []float64, confidence float64) Estimate` computes the sample mean and Student's t-distribution confidence interval:
$$\bar{x} \pm t^*_{n-1} \cdot \frac{s}{\sqrt{n}}$$

The controller selects the interval method dynamically based on parsed scores: if every parsed sample score is strictly 0.0 or 1.0 (or if results fallback is used with no individual sample scores), `wilson` is selected; if any sample receives a fractional score, `t` is selected. Note that a partial-credit scorer that happened to emit only 0.0 and 1.0 on a given run will therefore be labelled `wilson`.

#### Caveats for Tiny $n$
- **$n = 1$**: Sample variance is undefined ($df = 0$). The function returns point estimate $x_0$ with an uninformative interval $[0.0, 1.0]$.
- **Small $n$ ($n = 2, 3$)**: The critical value $t^*$ is very large ($t^* = 12.71$ for $df=1$, $t^* = 4.30$ for $df=2$), reflecting genuine uncertainty when estimating variance from very few observations.
- **Support bounds**: Because eval scores are bounded in $[0, 1]$, intervals are clamped to $[0.0, 1.0]$.

### 1.3 Unpaired Difference Between Two Commits

On the series page (`/series/{repohash}/{branch}`), consecutive commits evaluated on `main` answer the question: *"Did main move, and by how much?"*

Unlike pull-request comparisons where samples are paired on identical sample IDs (§2.1), consecutive main-branch commits are independent evaluations (different windows or batches). Paired difference methods cannot be applied. Instead, `eval-runner` bounds the difference $\Delta = \theta_{\text{curr}} - \theta_{\text{prev}}$ using `stats.DifferenceUnpaired(a, b Estimate, confidence float64) DeltaEstimate`.

#### Method Selection
- **Newcombe's Hybrid-Wilson Interval (`Method: "newcombe"`)**: When both evaluations use binary scoring (`Method: "wilson"`), the difference interval is computed via Robert G. Newcombe's hybrid score method (Method 10, *Statistics in Medicine* 1998):
  Given individual Wilson score limits $(l_1, u_1)$ for $p_1$ and $(l_2, u_2)$ for $p_2$:
  $$d = p_1 - p_2$$
  $$L = d - \sqrt{(p_1 - l_1)^2 + (u_2 - p_2)^2}$$
  $$U = d + \sqrt{(u_1 - p_1)^2 + (p_2 - l_2)^2}$$
  The resulting interval $[L, U]$ is clamped to $[-1.0, 1.0]$. For example, comparing $56/70$ ($0.80$) against $48/80$ ($0.60$) yields $\Delta = +0.20$ with a 95% CI of $[+0.052, +0.334]$.
- **Welch's t-Interval (`Method: "welch"`)**: When either evaluation uses continuous partial-credit scoring (`Method: "t"`), the difference interval is computed via Welch's two-sample t-interval using sample means, sample standard deviations ($s_1, s_2$, recorded in `stats.Estimate.SD` and `status.evals[].successRateSD`), and sample sizes ($n_1, n_2$):
  $$se = \sqrt{\frac{s_1^2}{n_1} + \frac{s_2^2}{n_2}}$$
  Degrees of freedom are computed using the Welch–Satterthwaite equation:
  $$df = \frac{\left(\frac{s_1^2}{n_1} + \frac{s_2^2}{n_2}\right)^2}{\frac{(s_1^2 / n_1)^2}{n_1 - 1} + \frac{(s_2^2 / n_2)^2}{n_2 - 1}}$$
  $$\text{Margin} = t^*_{df} \cdot se, \quad \text{CI} = \left[\max\left(-1, d - \text{Margin}\right), \; \min\left(1, d + \text{Margin}\right)\right]$$
  If either sample has $n \le 1$ (sample variance undefined), the function returns the full support interval $[-1.0, 1.0]$.
  When an estimate lacks a recorded sample standard deviation (e.g. mixed Wilson/t comparisons or legacy eval statuses evaluated before `successRateSD` was recorded), the standard deviation is conservatively estimated from Bernoulli variance with Bessel's correction: $s = \sqrt{\frac{p(1-p)n}{n-1}}$. For legacy statuses with mean 0.0 or 1.0, this yields $s = 0$ matching the existing zero-width interval behavior when $\text{se} = 0$.

#### Significance and Visualisation
- **Significance Chips**:
  - `good` (green): Lower bound $> 0$ (the 95% CI excludes zero on the positive side, indicating a statistically significant improvement).
  - `bad` (red): Upper bound $< 0$ (the 95% CI excludes zero on the negative side, indicating a statistically significant regression).
  - `neutral` (gray): The 95% CI spans zero (the move is consistent with sampling noise).
- **SVG Colouring**: In the series graph, polyline segments between consecutive commits are colored green (`var(--good)`) or red (`var(--bad)`) when the 95% CI excludes zero, and purple (`var(--indigo)`) when neutral. Missing evaluation points (gaps) break the polyline and skip the delta.
- **Index Row**: The `/series` index table displays the "Last Move" between the last two completed evaluation points of the alphabetically-first eval in the repository series, with a tooltip indicating the selected eval and estimation method.

### 1.4 Cohort Multi-Eval Pooling: Pooled Wilson Score Interval

On the series cohorts view (`/series/{repohash}/{branch}?view=cohorts`), eval-runner tracks mean score per cohort over main-branch commits to separate suite expansion from regressions. Because each cohort (and the combined suite `all`) comprises multiple evals, scores must be aggregated across evals for each commit.

#### Statistical Choice: Pooled Wilson over Summed Counts

`stats.PooledWilson(evals []EvalCounts, confidence float64) Estimate` sums successes and sample counts across all evals in the cohort:
$$S = \sum_{k=1}^K s_k, \quad N = \sum_{k=1}^K n_k, \quad p = \frac{S}{N}$$
and computes the Wilson score interval over $(S, N)$.

- **Rationale**: Within an evaluation suite or cohort, evals share a common Bernoulli outcome model per sample trial. Summing successes and samples across cohort evals treats each sample evaluation as an exchangeable Bernoulli trial within that cohort. This naturally weights evals proportionally to their evaluated sample count and avoids distortion from high-variance small-sample evals.
- **Boundary Preservation**: The Wilson score interval inverts the binomial score test on the pooled proportion. It naturally respects the $[0, 1]$ parameter boundary and maintains nominal 95% coverage even when cohort success rates approach 0.0 or 1.0.
- **Method Identifier**: `Method: "pooled-wilson"` with tooltip *"Pooled Wilson score interval over summed successes and samples across cohort evals"*.

---

## 2. Paired Baseline Comparison (PR vs Base)

### 2.1 Why Paired Sampling

Inputs vary widely in inherent difficulty: some questions are easy for all agent configurations, while others are difficult. If candidate samples and baseline samples are drawn independently, input variance contaminates the estimated effect size.

`eval-runner` runs **paired samples on identical sample IDs**. For each sample $i$:
$$d_i = \text{score}_{\text{candidate}, i} - \text{score}_{\text{baseline}, i}$$

By taking the difference on the same input, input difficulty cancels out:
$$\text{Var}(\bar{d}) = \frac{\text{Var}(X_{\text{cand}}) + \text{Var}(X_{\text{base}}) - 2\text{Cov}(X_{\text{cand}}, X_{\text{base}})}{n}$$
When candidate and baseline performances are positively correlated on the same benchmark inputs ($\text{Cov} > 0$), paired sampling drastically reduces sample variance, requiring far fewer samples to establish statistical significance.

### 2.2 Handling Unpaired Samples

Samples with missing pairs (e.g. candidate evaluated on an ID not in baseline, or vice-versa) are explicitly counted and reported in `DroppedCandidate` and `DroppedBaseline`. They are never silently ignored or imputed.

### 2.3 Stable Sample IDs vs Positional Fallback

Pairing keys strictly on sample IDs (such as Inspect's `sample.id`). Evals must provide explicit, stable sample IDs (e.g. `FieldSpec(id="id", ...)`) rather than relying on framework positional indices (`1, 2, ...`). Positional IDs are a fallback, not a design: if a pull request inserts, deletes, or reorders a benchmark question, every sample after that point silently shifts ID and pairs against an entirely different question on the baseline side. This produces an artificially confident but invalid paired estimate instead of dropping mismatched samples.

With explicit sample IDs, altered, added, or deleted questions are correctly identified as unmatched and accounted for in `DroppedCandidate` / `DroppedBaseline`. Meanwhile, benchmark datasets should keep row order stable (see §2.6) because sampling windows and batching remain positional; explicit IDs ensure statistical pairing survives dataset modifications across commits.

### 2.4 Confidence Interval on Paired Delta

`pkg/stats` provides both:
1. **Bootstrap Percentile CI (Default)**: Re-samples paired differences $B=2,000$ times with a fixed seed (`DefaultSeed = 42`) and takes empirical quantiles $(\alpha/2, 1 - \alpha/2)$.
   - *Rationale*: Paired differences in binary evals are discrete trinary values $\{-1, 0, +1\}$ (PR lost, tied, or won) or skewed partial credit differences. Percentile bootstrap makes no normality assumption and respects skewness and bounded differences.
   - *Degenerate intervals at small $n$*: If all paired differences in a sample are identical (for example, 1 win, or 2 ties), all bootstrap resamples produce the exact same mean, yielding a zero-width interval $[d, d]$. The stopping rule in `Decide` guards against premature termination by requiring a minimum sample count (`MinPairsToDecide = 8`) before CI-based stopping rules can fire.
2. **Normal Approximation CI**: Classical $\bar{d} \pm z \cdot (s_d / \sqrt{n})$ reported alongside for direct analytical comparison.

### 2.5 Posterior P(improvement) and Tie Splitting

`PImprovement` is the posterior probability that the candidate configuration is superior to the baseline:
$$P(\text{improvement}) = P(\Delta > 0) + 0.5 \cdot P(\Delta = 0)$$

Ties are split evenly ($0.5 \cdot P(\Delta = 0)$). When paired differences are identical or all-tied (such as two runs evaluating the exact same commit), probability mass concentrated at zero splits evenly, yielding $P = 0.50$ matching intuition and the `unchanged` label rather than $0.00$.

`eval-runner` implements **Rubin's Bayesian Bootstrap** (1981):
- Rather than integer resampling, Dirichlet weights $(w_1, \dots, w_n) \sim \text{Dirichlet}(1, \dots, 1)$ are drawn across observations by sampling standard exponentials $e_i = -\ln(U_i)$.
- To prevent zero posterior probability when no wins or no losses have been observed among ties (e.g. $0\text{W}/1\text{L}/19\text{T}$ where non-parametric bootstrap mass sits entirely on non-positive outcomes), the posterior is regularised with a uniform prior consisting of two symmetric pseudo-observations at $+1.0$ and $-1.0$. For binary differences, this corresponds analytically to $P(\text{Beta}(W+1, L+1) > 0.5)$ (e.g. $0/1/19 \to 0.25$, $1/0/19 \to 0.75$, $3/2/15 \to 0.656$).
- For each draw $b$, the weighted mean $\mu^*_b = \sum_{i=1}^{n+2} w_i d_i$ is computed.
- Posterior probability is estimated by splitting ties:
  $$P(\text{improvement}) = \frac{1}{B} \sum_{b=1}^B \left( \mathbb{I}(\mu^*_b > 0) + 0.5 \cdot \mathbb{I}(\mu^*_b = 0) \right)$$
- An analytical normal-approximation fallback is also provided:
  When $\text{se} = 0$, degenerate mass at 0 yields $P = 0.50$ (or $1.0$ for $\bar{d} > 0$, $0.0$ for $\bar{d} < 0$). When $\text{se} > 0$, $P(\Delta = 0) = 0$ and $P(\text{improvement}) = \Phi(\bar{d} / \text{se})$.

*Rationale*: Unlike Beta-Binomial models that collapse differences into win/loss/tie buckets, the Bayesian Bootstrap operates directly on continuous differences, seamlessly handling Inspect partial credit while preserving exact Bayesian posterior interpretation. Tie splitting ensures neutral expectations ($P \approx 0.50$) on parity benchmarks, while the uniform prior prevents degenerate zero posterior probabilities on small sample counts with ties.

### 2.6 Dataset Stability and Sample Windows

To support adaptive sampling and batch extension via sample windows (`spec.sampleRange {start, end}`), eval datasets **must maintain a stable, deterministic sample ordering**:
- Evals must **not** randomly shuffle their dataset, or must shuffle with a fixed, deterministic seed.
- When datasets maintain stable order, evaluating window `sampleRange: {start: 1, end: 10}` and subsequent window `sampleRange: {start: 11, end: 20}` guarantees non-overlapping sample IDs across batches. Furthermore, evaluating identical windows on candidate and baseline ensures identical sample IDs are paired.
- If an eval randomly shuffled its dataset without a fixed seed, sample positions in windows would map to arbitrary, unpredictable sample IDs across candidate and baseline runs, destroying pairing efficiency and causing samples to be dropped (`DroppedCandidate` / `DroppedBaseline`).

---

## 3. Stopping Rule and Eval Labels

`Decide(est PairedEstimate, margin float64, samplesRun, sampleCap int, spent, budget float64) Decision` implements the stopping rule from §4.2:

```
                          [ Paired 95% CI on Δ ]
                                    │
           ┌────────────────────────┼────────────────────────┐
           ▼                        ▼                        ▼
     Excludes Zero?        Inside ±margin (0.05)?    Budget or Cap Hit?
    (requires n ≥ 8)          (requires n ≥ 8)               │
     ┌─────┴─────┐                  │                        │
     ▼           ▼                  ▼                        ▼
  [> 0]       [< 0]            [unchanged]             [inconclusive]
improved    regressed             (stop)                   (stop)
 (stop)      (stop)
                                    │
                             (None of above)
                                    ▼
                                [continue]
                     (suggest next batch size & N_more)
```

1. **CI-based stopping rules (requires $n \ge \text{MinPairsToDecide} = 8$)**:
   - **CI excludes zero**:
     - $\text{CI}_{\text{lower}} > 0 \implies \mathbf{improved}$ (stop)
     - $\text{CI}_{\text{upper}} < 0 \implies \mathbf{regressed}$ (stop)
   - **CI entirely within equivalence margin** $[-\text{margin}, +\text{margin}]$ (default $\pm 0.05$):
     - $-\text{margin} \le \text{CI}_{\text{lower}} \le \text{CI}_{\text{upper}} \le +\text{margin} \implies \mathbf{unchanged}$ (stop)
2. **Sample cap or budget reached**:
   - $\text{samplesRun} \ge \text{sampleCap}$ or $\text{spent} \ge \text{budget} \implies \mathbf{inconclusive}$ (stop). When the budget is reached, undecided evals terminate as `inconclusive` with reason `budget ($B) reached (spent $S)`.
3. **Otherwise (or if $n < 8$)**:
   - $\mathbf{continue}$ sampling. Returns suggested `NextBatchSize` (e.g. 8, 16, 24, 32) and `EstimatedSamples` to reach resolution.

### 3.1 Comparison-Wide Dollar Budget (`spec.budgetUSD`)

In addition to sample caps (`sampling.maxSamplesPerEval`), a Comparison can declare a comparison-wide dollar cap `spec.budgetUSD` (defaulted by the webhook via ConfigMap key `defaultBudgetUSD`; `0` = unset / unlimited). The budget stopping rule operationalizes "bound the CI, not the budget":

1. **Enforcement and Price Prerequisite**:
   - Total evaluation cost (`spentSoFar`) is accumulated across candidate and baseline batches using known model token prices (`InputPer1M`, `OutputPer1M`).
   - If any model in the evaluation lacks a known price, budget enforcement is disabled and recorded in `status.budget`: `{enforced: false, note: "cost unknown for <model>; budget not enforced"}`.
2. **Pre-Batch Window Projection & Shrink-to-Fit**:
   - Before launching the next regular batch, the controller computes the average cost per sample across past observations and estimates:
     $$\text{projected} = \text{spent} + \text{batchSize} \times \text{avgCostPerSample} \times 2$$
   - If $\text{projected} > \text{budget}$, the controller calculates the maximum number of sample pairs that fit within the remaining budget:
     $$\text{fit} = \left\lfloor \frac{\text{budget} - \text{spent}}{\text{avgCostPerSample} \times 2} \right\rfloor$$
   - If $\text{fit} \ge 1$, the batch window shrinks to fit ($\text{batchSize} = \text{fit}$); if $\text{fit} < 1$, sampling stops early as `inconclusive` with reason `budget ($B) reached (spent $S)`.
3. **Exemption for Reviewer Extra Samples**:
   - Explicit reviewer requests via review comments (`/eval more <n>`, incrementing `spec.extraSamples`) stay exempt from `spec.budgetUSD`, matching how `extraSamples` bypasses `maxSamplesPerEval` (ADR-026 §6).
4. **Surfaces**:
   - **PR Comment Footer**: Displays `· budget $S / $B`.
   - **Action Hint**: Alerts reviewers when budget is reached: `- budget reached; comment /eval more <n> to exceed it`.
   - **Check Run**: Displays `budget $S / $B` on the summary line.
   - **Web UI**: Renders a dedicated `Budget` meta-tile in the Comparison detail header.

### Sample Size Estimation Formula
The CI half-width narrows as $W \propto 1/\sqrt{n}$. To reach target resolution $W_{\text{target}} = \max(|\bar{d}|, \text{margin})$:
$$N_{\text{total}} \approx n_{\text{current}} \cdot \left(\frac{W_{\text{current}}}{W_{\text{target}}}\right)^2, \quad N_{\text{more}} = N_{\text{total}} - n_{\text{current}}$$

This powers the UI action: `▶ run 32 more samples (~$1.40)`.

---

## 4. Run-Level Verdict & Decisions for [Open] Items

### 4.1 Verdict Semantics Table (§4.4)

| Verdict | Condition | Meaning |
|---|---|---|
| `RUNNING` | Any eval is running/queued/continue | Sampling in progress. Transient headline while evals run. |
| `REGRESSED` | At least one eval regressed (and none running) | Run failed: PR degraded agent behavior. |
| `INCONCLUSIVE` | No regressions, but at least one eval is inconclusive | Uncertainty remains; more samples recommended. |
| `IMPROVED` | At least one eval improved, all others unchanged | Net behavioral improvement. |
| `UNCHANGED` | All evals unchanged | Equivalent performance. |

### 4.2 Architectural Choices for [Open] Concept Items

1. **Default CI for Paired Differences**:
   - *Choice*: Non-parametric **Bootstrap Percentile CI** as default (`est.CI`), with **Normal Approximation** retained as `est.NormalCI`.
   - *Reason*: Avoids assuming normality for discrete differences $\{-1, 0, 1\}$.
2. **P(improvement) Model**:
   - *Choice*: **Bayesian Bootstrap** (Dirichlet resampling).
   - *Reason*: Works uniformly across binary scores and continuous partial-credit scores without discretization.
3. **RUNNING vs REGRESSED Precedence**:
   - *Choice*: `RUNNING` ranks first in precedence. While any eval is running, queued, or continuing, the run-level headline is `RUNNING`, with individual eval status (including an early `regressed`) visible in the per-eval table.
   - *Reason*: Avoids flipping the run headline back and forth while batches are actively in flight.
4. **Precedence for Mixed `improved` + `inconclusive`**:
   - *Choice*: Overall verdict is $\mathbf{INCONCLUSIVE}$.
   - *Reason*: Conservative safety gate. If an eval is inconclusive because it ran out of sample budget, it could conceal an undetected regression. A PR cannot be certified as an unconditional improvement while another eval remains unresolved.
5. **No Hard-Coded Probabilities in Verdict(labels)**:
   - *Choice*: `Verdict(labels)` evaluates categorical labels only and sets `PImprovement = 0.0`. Callers requiring posterior probabilities must use `AggregateVerdict`, preventing placeholder probabilities from being displayed on PRs.
6. **Run-Level Headline P(improvement) Aggregation & Label Floors**:
   - *Choice*:
     $$P(\text{run improvement}) = \min\left(\max_{k} P(\text{imp}_k), \; \min_{k} P(\text{not\_reg}_k)\right)$$
   - *Per-eval $P(\text{not\_reg})$ definition and label floors*:
     - For evals labelled `improved`: floor of $0.999$.
     - For evals labelled `unchanged`: floor of $0.975$ (reflecting statistical equivalence within the margin).
     - For all other evals (`regressed`, `inconclusive`, `running`): $P(\text{not\_reg}) = P(\text{imp})$.
   - *Headline value rules*:
     - If the aggregate verdict is `REGRESSED`, $P(\text{run improvement}) = \min_k P(\text{not\_reg}_k)$.
     - If `UNCHANGED`, headline $P(\text{run improvement}) = 0.50$.
     - If `INCONCLUSIVE` with only `unchanged` and `inconclusive` evals (no `improved` and no `regressed` evals), headline $P(\text{run improvement})$ is the arithmetic mean across evals capped by the minimum non-regression probability:
       $$P(\text{run improvement}) = \min\left( \frac{1}{K} \sum_{k=1}^K P(\text{imp}_k), \; \min_{k} P(\text{not\_reg}_k) \right)$$
       This reports a headline $P$ near $0.50$ for neutral comparisons without the bias of taking the maximum over evals, while capping by $\min_k P(\text{not\_reg}_k)$ ensures an isolated risky eval cannot be diluted by many unchanged ones (for example, $\{0.50, 0.50, 0.50, 0.05\} \to 0.05$ instead of $0.39$). At small $n$, the categorical label and verdict are authoritative and $P$ is a summary.
     - Otherwise (`IMPROVED`, or mixed `IMPROVED` + `INCONCLUSIVE`):
       $$P(\text{run improvement}) = \min\left(\max_{k} P(\text{imp}_k), \; \min_{k} P(\text{not\_reg}_k)\right)$$

---

## 5. Worked Example: `acme/support-agent` PR #418

This worked example traces the numbers from `docs/concept/functionality.md` and the UI mockups in `docs/concept/ui/budget.html` and `docs/concept/ui/pr_comment.html`.

### 5.1 Per-Eval Results

| Eval | Base | PR | Paired $\Delta$ (95% CI) | Decision Label | $n$ | Wins/Losses/Ties | $P(\text{improvement})$ |
|---|---|---|---|---|---|---|---|
| `triage/runbook_lookup` | 0.61 | 0.84 | $+0.23 \; [+0.11, +0.35]$ | `improved` | 48 | 15/4/29 | 0.99 |
| `triage/escalation_policy` | 0.88 | 0.90 | $+0.02 \; [-0.05, +0.09]$ | `unchanged` | 32 | 2/1/29 | 0.55 |
| `triage/summary_quality` | 0.72 | 0.75 | $+0.03 \; [-0.08, +0.14]$ | `inconclusive` | 16 | 2/1/13 | 0.60 |

### 5.2 Adaptive Narrowing for `triage/runbook_lookup` (`budget.html`)

As paired samples accumulate, the confidence interval narrows systematically:

- $n=4$: $[-0.42, +0.78]$ (width 1.20) $\implies$ `continue`
- $n=8$: $[-0.21, +0.60]$ (width 0.81) $\implies$ `continue`
- $n=16$: $[-0.06, +0.48]$ (width 0.54) $\implies$ `continue`
- $n=24$: $[0.00, +0.43]$ (width 0.43) $\implies$ `continue`
- $n=48$: $[+0.11, +0.35]$ (width 0.24) $\implies$ CI clear of zero: `improved`, stop!
- (If extended to $n=96$: $[+0.15, +0.31]$, width 0.16)

### 5.3 Run-Level Headline

- All evals evaluated conclusively (or with summary quality resolved as unchanged):
  - $\max_k P(\text{imp}_k) = 0.99$ (`triage/runbook_lookup`)
  - $P(\text{not\_reg})$ for `triage/escalation_policy` (unchanged) has floor $0.975$ (yielding $0.9750$, displayed rounded as $0.98$ in UI)
  - Headline $P(\text{improvement}) = \min(0.99, 0.975) = \mathbf{0.975}$ ($\approx 0.98$)
- Posted PR Comment headline:
  `IMPROVED · 3f9c2e1 vs main · P(improvement) = 0.98`

---

## 6. CLI Tool: `cmd/evalstats`

A minimal CLI tool `cmd/evalstats` allows testing statistical computations against JSONL data streams before controller wiring lands.

### Usage

```bash
# Read JSONL from file
go run ./cmd/evalstats path/to/scores.jsonl

# Read from stdin
cat scores.jsonl | go run ./cmd/evalstats

# Treat static file as a complete run (-final marks unresolved evals as inconclusive rather than continue)
go run ./cmd/evalstats -final path/to/scores.jsonl

# JSON output mode with custom margin
cat scores.jsonl | go run ./cmd/evalstats -margin 0.05 -json

# Read and inspect a Run directly from the Kubernetes cluster
go run ./cmd/evalstats -from-run docs-comprehension-run

# Specify namespace (defaults to eval-runner)
go run ./cmd/evalstats -from-run docs-comprehension-run -namespace eval-runner

# Output cluster Run statistics as JSON
go run ./cmd/evalstats -from-run docs-comprehension-run -json

# Read and inspect a Comparison from the Kubernetes cluster (PR-comment mockup format)
go run ./cmd/evalstats -from-comparison pr-418-eval

# Output cluster Comparison statistics as JSON
go run ./cmd/evalstats -from-comparison pr-418-eval -json
```

### Input Format (JSONL)

Each line is a JSON object with `{eval, sample_id, base_score, pr_score}`:

```json
{"eval": "triage/runbook_lookup", "sample_id": "incident-101", "base_score": 0.0, "pr_score": 1.0}
{"eval": "triage/runbook_lookup", "sample_id": "incident-102", "base_score": 1.0, "pr_score": 1.0}
{"eval": "triage/escalation_policy", "sample_id": "policy-001", "base_score": 1.0, "pr_score": 1.0}
```

### Output Example (JSONL Mode)

```
EVAL                       BASE   THIS PR   Δ (95% CI)             LABEL        N    DROPPED
triage/escalation_policy   0.88   0.90      +0.02 [-0.05, +0.09]   unchanged    32   0/0
triage/runbook_lookup      0.61   0.84      +0.23 [+0.11, +0.35]   improved     48   0/0

VERDICT: IMPROVED · P(improvement) = 0.98
Summary: IMPROVED: 1 task(s) improved, 1 unchanged
```

### Output Example (`-from-run` Mode)

```
EVAL                             RATE (95% CI)        N    METHOD
docs/readme_comprehension        1.00 [0.84, 1.00]    20   wilson
docs/readme_comprehension_blind  0.15 [0.05, 0.36]    20   wilson

Evals: 2 completed, 0 failed (2 total) · Total samples: 40
Mean success rate: 0.58 (range 0.15-1.00)
```

### Output Example (`-from-comparison` Mode)

This output directly mirrors the PR comment mockup table layout:

```text
eval                       base   this PR   Δ (95% CI)             label        runs   wins/losses/ties
triage/runbook_lookup      0.61   0.84      +0.23 [+0.11, +0.35]   improved     48     15/4/29
triage/escalation_policy   0.88   0.90      +0.02 [-0.05, +0.09]   unchanged    32     2/1/29
triage/summary_quality     0.72   0.75      +0.03 [-0.08, +0.14]   inconclusive 16     2/1/13

Verdict: IMPROVED · P(improvement) = 0.98
Summary: IMPROVED: 1 task(s) improved, 1 task(s) unchanged, 1 task(s) inconclusive; net improvement probable
```

For two deterministic runs at the same commit (e.g. mockllm or identical Gemini runs):

```text
eval                             base   this PR   Δ (95% CI)             label       runs   wins/losses/ties
docs/readme_comprehension        1.00   1.00      +0.00 [+0.00, +0.00]   unchanged   20     0/0/20
docs/readme_comprehension_blind  0.15   0.15      +0.00 [+0.00, +0.00]   unchanged   20     0/0/20

Verdict: UNCHANGED · P(improvement) = 0.50
Summary: UNCHANGED: all 2 task(s) statistically equivalent within margin ±0.05
```

### Real Example: Same-Commit Comparison on GKE (`docs-eval-same-commit`)

On a live cluster, Comparison `docs-eval-same-commit` in namespace `eval-runner` evaluated two runs of the same commit `05ce4d8` (baseline `docs-eval-base-05ce4d8`, candidate `docs-eval-cand-05ce4d8`, 20 pairs per eval):

```text
eval                              base   this PR   Δ (95% CI)             label          runs   wins/losses/ties
docs/readme_comprehension         1.00   1.00      +0.00 [+0.00, +0.00]   unchanged      20     0/0/20
docs/readme_comprehension_blind   0.20   0.15      -0.05 [-0.15, +0.00]   inconclusive   20     0/1/19

Verdict: INCONCLUSIVE · P(improvement) = 0.26
Summary: INCONCLUSIVE: 0 task(s) improved, 1 task(s) unchanged, 1 task(s) inconclusive; net improvement unproven
```

In this real run:
1. `docs/readme_comprehension` had 20 identical pairs (all ties, `0/0/20`), reporting $P = 0.50$ matching the `unchanged` label.
2. `docs/readme_comprehension_blind` had 19 ties and 1 loss (`0/1/19`). With the Bayesian bootstrap regularised by a uniform prior ($+1, -1$ pseudo-observations), $P(\text{improvement}) = 0.26$ (near the theoretical Beta posterior $P(\text{Beta}(1, 2) > 0.5) = 0.25$ for 0 wins and 1 loss).
3. Because the run contains only `{unchanged, inconclusive}` evals, `AggregateVerdict` caps the arithmetic mean by $\min_k P(\text{not\_reg}_k)$: $\min(0.38, 0.26) = 0.26$. With $P(\text{not\_reg}) = P(\text{imp})$ for inconclusive evals (no floor), capping prevents the regression risk of the weak eval from being diluted by unchanged evals. At small $n$, the categorical label and verdict are authoritative and $P$ is a summary.
4. Surfacing `wins/losses/ties` (`0/1/19`) immediately explains to readers why the confidence interval $[-0.15, +0.00]$ is wide: 19 out of 20 evaluations were ties, so uncertainty stems from the high proportion of tied samples rather than extreme variance.

---

## 5. Adaptive Paired Batch Loop and Stopping Rule

Concept §4.2 and §4.5 dictate that evaluations should **bound the confidence interval, not the budget**. Rather than evaluating an arbitrary static number of samples up front, the `Comparison` controller extends evaluation in paired batches until each eval is either statistically decided or capped.

### 5.1 Configuration (`spec.sampling`)

Adaptive batch sampling is enabled by configuring `spec.sampling` on the `Comparison`:

```yaml
spec:
  baseline:
    run: base-run
  candidate:
    run: cand-run
  sampling:
    batchSize: 8          # Number of samples evaluated per subsequent batch (default: 8)
    maxSamplesPerEval: 64 # Maximum total samples evaluated per eval across all batches (default: 64)
  equivalenceMargin: 0.05
```

When `sampling` is omitted, the controller retains single-comparison behavior over the initial pair of referenced Runs without creating additional batches.

### 5.2 Multi-Batch Lifecycle

1. **Batch 1 (Initial Window)**: The referenced `candidate.run` and `baseline.run` serve as batch 1; their `sampleRange` (or `limit`) defines window 1.
2. **Score Concatenation & Pairing**: For each eval, sample scores from all completed batches are concatenated in order. Scores are paired by stable sample ID via `stats.ComparePaired`.
3. **Stopping Rule Evaluation**: The controller runs `stats.Decide(est, margin, samplesRun, maxSamples, 0, 0)` on the concatenated paired scores.
4. **Idempotent Batch Spawning**: If any eval's decision is `continue` and `samplesRun < maxSamplesPerEval` without dataset exhaustion, the controller creates ONE new Run pair:
   - Evaluates the next `batchSize` positions after the highest position evaluated so far (`[highestPosition + 1, nextEnd]`).
   - `evals` restricted to **only the undecided evals**; previously decided evals stop sampling and are excluded.
   - Owner reference set to the Comparison with deterministic names `<comparison>-b<k>-cand` and `-base` (looked up idempotently before creation).
   - Runs remain strictly immutable.
5. **Finalization**: When all evals have reached a stopping condition, the aggregate verdict is computed across all evals, results are stored in `status.evals` and `status.batches`, and GitHub reporting is triggered.

### 5.3 Per-Eval Stop Conditions

For each evaluated eval, sampling stops as soon as any of the following conditions is satisfied:

1. **Decided**: With at least 8 pairs (`MinPairsToDecide = 8`), the 95% bootstrap confidence interval resolves:
   - `CI.Lower > 0` $\implies$ `improved`
   - `CI.Upper < 0` $\implies$ `regressed`
   - `CI.Lower >= -margin && CI.Upper <= margin` $\implies$ `unchanged`
2. **Cap Reached**: `samplesRun >= maxSamplesPerEval` without resolving the interval $\implies$ `inconclusive`.
3. **Dataset Exhaustion**: A batch returns fewer samples than its requested window ($N_{\text{returned}} < \text{end} - \text{start} + 1$), or evaluated samples reach the total dataset size (`samplesRun >= possibleSamples`, cross-referenced from `status.evals[].possibleSamples` which records the full `eval.dataset.samples` count from the Inspect log even under `--limit a-b`). The dataset has no more samples; the eval is decided with what exists (`inconclusive` if still `continue`). The controller never issues a window entirely past the last observed sample.

### 5.4 Extra Samples (`spec.extraSamples`)

When a developer reviews an inconclusive comparison or wants higher precision on a decided outcome, they can ask the controller to evaluate more samples by setting `spec.extraSamples`:

```yaml
spec:
  extraSamples: 16 # Evaluate 16 more samples beyond stopping rule
```

- **Targeted Execution**: Extra samples run for **undecided evals** (`inconclusive`). If all evals are already decided, extra samples run across all evals.
- **Unclamped by Sample Cap**: Because `extraSamples` is an explicit user request for further evidence beyond the stopping rule, it is not clamped by `maxSamplesPerEval` (for example, with cap 8 and `extraSamples: 8`, the controller will evaluate samples 9–16).
- **Batching**: If `extraSamples > batchSize`, the controller schedules $\lceil \text{extraSamples} / \text{batchSize} \rceil$ sequential batches.
- **Progress Tracking**: The controller records `status.extraSamplesApplied` with the count of extra samples scheduled into extension batches (serving as a consumed-request marker). Bumping `spec.extraSamples` again triggers additional batches.
- **PR Comment Actions**: For inconclusive evals with remaining dataset samples, the PR comment suggests actionable next steps using `suggestedNext` from `stats.Decide` (e.g. `- run 16 more samples`). When the dataset is exhausted, `suggestedNext` is zeroed and omitted.

### 5.5 Baseline Reuse at Batch Granularity

To avoid redundant evaluation when multiple pull requests or extra sample requests compare against the same baseline commit:

- **Deterministic Batch Key**: Before creating a baseline batch Run, the controller computes a SHA-256 hash identifying the evaluation slice:
  $$\text{batchKey} = \text{SHA256}(\text{repoURL} \mathbin{\Vert} \text{commit} \mathbin{\Vert} \text{model} \mathbin{\Vert} \text{evals} \mathbin{\Vert} \text{start-end})[:32]$$
  Baseline batch Runs are labeled with `evalrunner.gke-labs.dev/batch-key: <hash>`.
- **Reuse Lookup**: The controller looks for an existing `Completed` Run in the namespace matching the batch key label. Because all baseline clones carry this label, subsequent comparisons with identical configuration and windows reuse the completed baseline evaluation without scanning every Run in the namespace.
- **Multiple Owner References**: Reused baseline Runs are updated to include owner references for each consuming Comparison (`controller: false`, `blockOwnerDeletion: true`), preventing garbage collection from deleting a shared baseline Run when an earlier Comparison is deleted.
- **Artifact Sink Matching**: Baseline reuse requires the matched evals' artifacts to be in the current sink (under the sink's commit prefix); Runs evaluated under a different sink are skipped and trigger creation of a fresh baseline Run.
- **Cache Invalidation**: Any change in commit, model, eval set, or sample range alters the batch key, automatically triggering creation of a fresh baseline Run.

### 5.6 Cost Accounting & Token Pricing

Per-eval sample counts (`samplesRun`), model token usage, and costs are tracked across all evaluation batches:

- **Token Extraction & Invariant**: When Inspect logs contain `stats.model_usage` or sample-level `model_usage` (`input_tokens`, `output_tokens`, `total_tokens`), token usage is extracted via `ExtractInspectTokens` as a structured `{input, output, total, reasoning, cacheRead, cacheWrite}` object. Inspect AI logs may include provider-specific token fields in `stats.model_usage` (such as `input_tokens_cache_read`, `input_tokens_cache_write`, `reasoning_tokens`, or provider-specific `total_tokens` calculations that include cached or unexposed fields). Eval-runner enforces the strict token accounting invariant:
  $$\text{total} = \text{input} + \text{output}$$
  Inspect's reported `total_tokens` is dropped in favor of this invariant, ensuring `total` is always reproducible from the parts. Reasoning tokens (`reasoning`) and cache counts (`cacheRead`, `cacheWrite`) are recorded as separate optional fields rather than folded into `total` because billing models differ across providers.
- **Model Pricing Table (`modelPrices`) & Built-in Defaults**: Eval-runner ships with built-in default pricing for Gemini 2.5/3/4 models documented or run by the project and `mockllm/model = 0`:
  ```json
  {
    "google/gemini-4-carbon": { "inputPer1M": 4.00, "outputPer1M": 20.00 },
    "google/gemini-4-argon": { "inputPer1M": 4.00, "outputPer1M": 20.00 },
    "google/gemini-4-neon": { "inputPer1M": 3.00, "outputPer1M": 15.00 },
    "google/gemini-4-hydrogen": { "inputPer1M": 1.50, "outputPer1M": 7.50 },
    "google/gemini-3.8-flash": { "inputPer1M": 0.75, "outputPer1M": 3.75 },
    "google/gemini-3.7-flash": { "inputPer1M": 0.75, "outputPer1M": 3.75 },
    "google/gemini-3.6-flash": { "inputPer1M": 0.75, "outputPer1M": 3.75 },
    "google/gemini-3.5-flash-lite": { "inputPer1M": 0.30, "outputPer1M": 2.50 },
    "google/gemini-3.1-pro-preview": { "inputPer1M": 2.00, "outputPer1M": 12.00 },
    "google/gemini-3.1-flash-lite": { "inputPer1M": 0.25, "outputPer1M": 1.50 },
    "google/gemini-3-flash-preview": { "inputPer1M": 0.50, "outputPer1M": 3.00 },
    "google/gemini-2.5-flash-lite": { "inputPer1M": 0.10, "outputPer1M": 0.40 },
    "google/gemini-2.5-flash": { "inputPer1M": 0.30, "outputPer1M": 2.50 },
    "google/gemini-2.5-pro": { "inputPer1M": 1.25, "outputPer1M": 10.00 },
    "mockllm/model": { "inputPer1M": 0.00, "outputPer1M": 0.00 }
  }
  ```
  ConfigMap key `modelPrices` in `eval-runner-config` extends or overrides these defaults (merge, not replace). The sentinel `"none"` disables defaults entirely. Pricing rules support exact, case-sensitive string matching on `Run.spec.model`, as well as explicit `"prefix:<model-prefix>"` keys (e.g. `"prefix:google/gemini-"`) for family-wide prices. ConfigMap entries (exact first, then longest `prefix:`) take precedence over built-in defaults; within a source, exact beats prefix. Unknown JSON fields and negative prices are rejected at startup and config reload.
- **Cost Calculation & Provenance**: When pricing is configured or resolved from defaults for a model, eval-runner computes per-eval cost:
  $$\text{costUSD} = \frac{\text{inputTokens} \times \text{inputPer1M} + \text{outputTokens} \times \text{outputPer1M}}{1{,}000{,}000}$$
  Cost provenance is tracked as `costSource` (`configmap` or `default`), recorded on `Run.status.evals[].costSource`, `Comparison.status.evals[].costSource`, and in `summary.json`. Provenance is surfaced as a tooltip on UI cost cells and as `(default prices)` in the PR comment footer so readers know how trustworthy the dollar figure is. Cost is omitted when no price is known for the model rather than reporting zero. Under this pricing model, `reasoning` tokens are not priced separately because Inspect's reported `output_tokens` already includes reasoning tokens for the major providers (e.g. Gemini and Anthropic), so the output price covers them. Prompt cache counts (`cacheRead`, `cacheWrite`) are tracked for operational visibility but not priced.
- **Aggregation**: Evaluated token counts and costs are accumulated across candidate and baseline runs for each eval, recorded in `Run.status.evals[]` (`tokens`, `costUSD`), `Comparison.status.evals[]` (`tokens`, `costUSD`), and written to `summary.json` alongside eval execution metadata. For Comparisons, eval costs are summed into `Comparison.status.costUSD` and the comparison artifact when all evals with tokens have known prices.

### 5.7 Latency Percentiles & Footer Reporting

Sample latency and dataset progress metrics provide operational observability across eval runs:

- **Latency Extraction**: Sample start and completion timestamps (`started_at`, `completed_at` RFC3339 timestamps) from Inspect evaluation logs are extracted to compute individual sample latencies in seconds ($\text{latency} = \text{completed\_at} - \text{started\_at}$).
- **Percentile Calculation**: Sample latencies for an eval are aggregated and sorted to compute $p50$ and $p95$ percentiles using standard linear interpolation (Type 7 quantile). Latency percentiles are recorded on `Run.status.evals[].latency`, `summary.json`, `Comparison.status.evals[].latency`, and in comparison artifacts.
- **Dataset Size & PR Comment Footer**: When Inspect logs declare total dataset size in `eval.dataset.samples`, it is recorded as `possibleSamples`. The GitHub PR comment footer and UI Comparison view report overall spend and progress:
  $$\text{"\$X.XX spent, } N \text{ of } M \text{ possible samples"}$$
  where $N$ is the count of evaluated pairs ($\sum \text{evals}[].\text{samplesRun}$) to align with the dataset unit $M$, $M$ is omitted when unknown from the log (falling back to "$N\text{ run} \cdot P\text{ paired}$"), and cost is omitted when no price is known.

### 5.8 Confidence Interval Width vs. n History (Budget Page Recomputation)

To give reviewers intuition into whether evaluating more samples would help resolve uncertainty (see `docs/concept/ui/budget.html` and `docs/concept/functionality.md` §4.2/§4.6), the web UI Comparison view renders a per-eval **CI width vs. $n$** chart and table without storing per-batch histories in Kubernetes CRD status:

- **Bounded Status Invariant**: `Comparison.status` stores only the latest estimate and batch metadata; per-batch history is deliberately omitted from status to prevent unbounded resource bloat.
- **Recomputation from Stored Pairs**: The complete comparison artifact (`comparisons/<name>.json`) persists the full `pairsTable` containing execution-ordered paired scores for each eval. The UI loads this artifact through `artifacts.Store.Load` and reconstructs the CI trajectory server-side on demand.
- **Batch Boundary Evaluation**: For each eval with $n \ge 2$ pairs:
  - Cumulative sample count boundaries $n$ are derived from `status.batches[].sampleRange` widths ($\sum (\text{end}_i - \text{start}_i + 1)$). When batches are absent, boundaries fall back to every 4 pairs ($n = 4, 8, 12, \dots$) plus the final total pair count.
  - At each boundary $n$, the prefix slice `pairsTable[:n]` is evaluated using `stats.ComparePairedWithSeed` with a fixed seed (`DefaultSeed = 42`) for deterministic bootstrap percentile intervals.
  - Stopping rule decisions at that $n$ are evaluated via `stats.Decide(est, margin, n, 0, 0, 0)`.
- **Bounded Series**: The series is capped at at most 50 points; if more batch boundaries exist, intermediate boundaries are uniformly subsampled.
- **Visual & Accessible Presentation**:
  - Static inline SVG chart with strictly numeric coordinate attributes plotting CI width ($\text{Upper} - \text{Lower}$) versus $n$.
  - Equivalence margin reference line rendered at $y = \text{margin}$ (e.g. `margin ±0.05`) to illustrate when interval width approaches decision thresholds.
  - Final point clearly labelled with sample count $n$ and interval width.
  - Accessible HTML table beneath the chart displaying $n$, $\Delta$, $95\%\text{ CI}$, and the categorical decision at each boundary for screen readers and automated testing.
- **Resilience**: If the comparison artifact is missing or exceeds the maximum artifact size cap, the view renders a graceful note ("history not available") without failing the HTTP request. If artifact storage is unreachable, "artifact storage unavailable" is displayed.

### 5.9 Stratified Subset Selection and Full-Suite Score Modeling

On large repositories (hundreds of evals), evaluating the entire suite for every candidate model or pull request is slow and costly. Simply prioritizing historically failing evals without accounting for selection bias underestimates the true full-suite score, while skipping consistently-passing evals creates a blind spot for regressions.

`eval-runner` addresses both with **stratified subset selection** (`pkg/pooling.SelectStratifiedEvals`, configured via `Run.spec.evalSubset`) and **unbiased finite-population full-suite estimation** (`pkg/stats.EstimateStratifiedSuite`):

- **Strata Partition**: Discovered evals are partitioned into mutually exclusive, exhaustive strata using historical Run observations (or baseline Run scores):
  - `failing`: historically observed with pass rate $< 50\%$.
  - `uncertain`: historically observed with $50\% \le \text{pass rate} < 100\%$.
  - `unseen`: no historical observations yet.
  - `passing`: consistently passing ($100\%$ historical pass rate).
- **Budgeted Allocation with Coverage Floor**:
  - High-signal strata (`failing`, `uncertain`, `unseen`) are prioritized first (becoming take-all certainty strata when budget exceeds high-signal count).
  - A configurable minimum share of the budget (`minPassingFraction`, default `0.20`) is reserved for the `passing` stratum (and at least one eval per non-empty stratum when budget permits) so regressions in consistently-passing evals remain detectable.
  - Within each partially-sampled stratum ($n_h < N_h$), evals are chosen via deterministic seeded Fisher-Yates sampling without replacement so every eval in the stratum has equal inclusion probability $n_h / N_h$, eliminating within-stratum selection bias.
- **Unbiased Full-Suite Point Estimators**:
  - Let stratum $h$ have population size $N_h$, weight $W_h = N_h / N$, and $n_h$ evaluated evals.
  - **Direct stratified score** (`Method: "stratified-wilson"`):
    $$\hat{\mu} = \sum_{h=1}^{H} W_h \bar{y}_h$$
  - **Stratified difference estimator** (`Method: "stratified-difference"`, used whenever full-stratum baseline means $\bar{B}_h$ and matching per-eval baseline scores $b_{h,i}$ are known from a full baseline Run or Run history):
    $$\hat{\mu} = \sum_{h=1}^{H} W_h \left(\bar{B}_h + \frac{1}{n_h}\sum_{i=1}^{n_h}(y_{h,i} - b_{h,i})\right)$$
    This estimator remains design-unbiased even when historical baseline scores are shifted, while substantially reducing variance whenever candidate and baseline scores correlate across evals.
  - **Stratified paired delta** (`Method: "stratified-paired"`):
    $$\hat{\Delta} = \sum_{h=1}^{H} W_h \bar{d}_h, \qquad d_{h,i} = y_{h,i} - b_{h,i}$$
- **Two-Stage Finite-Population Confidence Intervals**:
  - Each covered stratum combines between-eval finite-population uncertainty and within-eval sampling uncertainty via Cochran's two-stage identity with finite-population correction $f_h = 1 - n_h / N_h$:
    $$(\delta_h^\pm)^2 = f_h \cdot (\delta_{h,\text{between}}^\pm)^2 + (1 - f_h) \cdot (\delta_{h,\text{within}}^\pm)^2$$
  - Asymmetric Wilson / gain-loss MOVER half-widths ensure boundary strata (for example, `10/10` sampled passing evals out of `373`) never collapse to a degenerate zero-width CI, honestly reflecting unobserved regression risk on the lower side while narrowing smoothly as $n_h \to N_h$.
  - Uncovered strata ($n_h = 0, N_h > 0$) set `hasFullStrataCoverage: false` and contribute conservative linear Manski bounds so epistemic uncertainty is never understated.
- **Status and UI Surfacing**:
  - `Run.status.summary.suiteEstimate` and `Comparison.status.suiteEstimate` (plus `ComparisonArtifact.suiteEstimate`) persist the modeled full-suite score, baseline score, delta, 95% CIs, per-stratum breakdown, and coverage (`evaluatedEvals / totalEvals`).
  - The Web UI, GitHub PR comments / Check Runs, and `evalstats` CLI clearly flag subset-modeled scores alongside coverage (e.g., `48 / 433 evals evaluated`).






