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

package pooling

import (
	"hash/fnv"
	"math"
	"math/rand"
	"slices"
	"strings"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

const (
	// EvalStratumFailing classifies evals with historical pass rate strictly below 50%.
	EvalStratumFailing = "failing"

	// EvalStratumUncertain classifies historically flaky or partially passing evals (50% <= pass rate < 100%).
	EvalStratumUncertain = "uncertain"

	// EvalStratumUnseen classifies evals with no historical observations yet.
	EvalStratumUnseen = "unseen"

	// EvalStratumPassing classifies evals that consistently pass (100% historical pass rate).
	EvalStratumPassing = "passing"

	// DefaultStratifiedPassingFraction is the default minimum share of the subset budget
	// reserved for the consistently-passing stratum to maintain regression coverage.
	DefaultStratifiedPassingFraction = 0.20
)

var canonicalStratumOrder = []string{
	EvalStratumFailing,
	EvalStratumUncertain,
	EvalStratumUnseen,
	EvalStratumPassing,
}

// StratifiedSelectionOptions configures budgeted stratified subset selection across eval strata.
type StratifiedSelectionOptions struct {
	// TimeBudget optionally bounds the estimated execution duration of the selected subset.
	TimeBudget time.Duration

	// MaxEvals optionally caps the number of selected evals (0 = no count cap).
	MaxEvals int

	// MinPassingFraction is the minimum share of the eval budget reserved for the passing
	// stratum when passing evals exist. Defaults to DefaultStratifiedPassingFraction (0.20)
	// when <= 0; set ExplicitlyZeroPassingFraction to allow 0.
	MinPassingFraction *float64

	// Seed deterministically seeds within-stratum sampling without replacement so selection
	// is reproducible while remaining unbiased within each stratum.
	Seed int64
}

// SelectedStratum records the planned sampling allocation for one stratum.
type SelectedStratum struct {
	Name          string   `json:"name"`
	TotalEvals    int      `json:"totalEvals"`
	SelectedEvals []string `json:"selectedEvals,omitempty"`
	Weight        float64  `json:"weight"`
}

// StratifiedEvalSelection holds the selected subset of evals and stratum sampling metadata.
type StratifiedEvalSelection struct {
	Evals                    []string          `json:"evals,omitempty"`
	TotalEvals               int               `json:"totalEvals"`
	EstimatedDurationSeconds float64           `json:"estimatedDurationSeconds,omitempty"`
	Seed                     int64             `json:"seed,omitempty"`
	Strata                   []SelectedStratum `json:"strata,omitempty"`
}

// DeriveStratifiedSeed deterministically hashes identifying strings (such as namespace,
// resource name, and commit SHA) into a positive int64 seed for stratified sampling.
func DeriveStratifiedSeed(parts ...string) int64 {
	hasher := fnv.New64a()
	for i, part := range parts {
		if i > 0 {
			_, _ = hasher.Write([]byte{0})
		}
		_, _ = hasher.Write([]byte(part))
	}
	seed := int64(hasher.Sum64() & math.MaxInt64)
	if seed == 0 {
		return 1
	}
	return seed
}

// ClassifyEvalStratum assigns an eval to one of the canonical strata based on historical samples and failures.
func ClassifyEvalStratum(samples, failures int) string {
	if samples <= 0 {
		return EvalStratumUnseen
	}
	if failures <= 0 {
		return EvalStratumPassing
	}
	passRate := float64(samples-failures) / float64(samples)
	if passRate < 0.5 {
		return EvalStratumFailing
	}
	return EvalStratumUncertain
}

// ClassifyScoreStratum assigns an eval to a stratum from an observed score in [0, 1].
func ClassifyScoreStratum(score float64) string {
	if score >= 1.0-1e-9 {
		return EvalStratumPassing
	}
	if score < 0.5 {
		return EvalStratumFailing
	}
	return EvalStratumUncertain
}

// SelectStratifiedEvals selects a budgeted, high-signal subset of evals from manifest while
// preserving unbiased within-stratum random sampling and full-suite statistical coverage across
// strata (failing, uncertain, unseen, and passing).
//
// When neither MaxEvals nor TimeBudget is positive, an empty Evals slice is returned so callers
// fall back to running the full suite.
func SelectStratifiedEvals(manifest *v1alpha1.Manifest, history *HistoryEstimate, options StratifiedSelectionOptions) StratifiedEvalSelection {
	if manifest == nil || (options.MaxEvals <= 0 && options.TimeBudget <= 0) {
		return StratifiedEvalSelection{}
	}

	manifestEvals := collectManifestEvals(manifest)
	totalEvals := len(manifestEvals)
	if totalEvals == 0 {
		return StratifiedEvalSelection{}
	}

	historyByID := make(map[string]EvalEstimate)
	var evalSetByName map[string]EvalSetEstimate
	fallbackDuration := defaultTaskDurationSeconds
	if history != nil {
		for _, est := range history.Evals {
			historyByID[est.ID] = est
		}
		evalSetByName, fallbackDuration = indexEvalSetsAndFallbackDuration(history)
	} else {
		evalSetByName = make(map[string]EvalSetEstimate)
	}

	byStratum := make(map[string][]stratifiedEvalItem, len(canonicalStratumOrder))
	for _, entry := range manifestEvals {
		est, hasHistory := historyByID[entry.ID]
		stratum := EvalStratumUnseen
		duration := fallbackDuration
		if hasHistory {
			stratum = ClassifyEvalStratum(est.Samples, est.Failures)
			if est.ExpectedDurationSeconds > 0 {
				duration = est.ExpectedDurationSeconds
			}
		}
		byStratum[stratum] = append(byStratum[stratum], stratifiedEvalItem{
			id:              entry.ID,
			evalSet:         entry.EvalSet,
			durationSeconds: duration,
			stratum:         stratum,
		})
	}

	seed := options.Seed
	if seed == 0 {
		seed = stats.DefaultSeed
	}

	// Deterministically sort then Fisher-Yates shuffle each stratum independently so any
	// prefix of length n_h is a strictly uniform random sample without replacement.
	activeStrata := make([]string, 0, len(canonicalStratumOrder))
	for _, name := range canonicalStratumOrder {
		items := byStratum[name]
		if len(items) == 0 {
			continue
		}
		slices.SortFunc(items, func(a, b stratifiedEvalItem) int {
			return strings.Compare(a.id, b.id)
		})
		stratumRNG := rand.New(rand.NewSource(seed ^ DeriveStratifiedSeed(name)))
		stratumRNG.Shuffle(len(items), func(i, j int) {
			items[i], items[j] = items[j], items[i]
		})
		byStratum[name] = items
		activeStrata = append(activeStrata, name)
	}

	passingFraction := DefaultStratifiedPassingFraction
	if options.MinPassingFraction != nil {
		passingFraction = math.Max(0.0, math.Min(1.0, *options.MinPassingFraction))
	}

	maxEvals := totalEvals
	if options.MaxEvals > 0 && options.MaxEvals < maxEvals {
		maxEvals = options.MaxEvals
	}

	timeBudgetSeconds := 0.0
	if options.TimeBudget > 0 {
		timeBudgetSeconds = options.TimeBudget.Seconds()
	}

	selectedByStratum := make(map[string][]stratifiedEvalItem, len(activeStrata))
	var estimatedDuration float64

	if timeBudgetSeconds <= 0 {
		quotas := allocateStratifiedQuotas(activeStrata, func(name string) int { return len(byStratum[name]) }, maxEvals, passingFraction)
		openedSets := make(map[string]bool)
		for _, name := range activeStrata {
			q := quotas[name]
			if q > len(byStratum[name]) {
				q = len(byStratum[name])
			}
			chosen := byStratum[name][:q]
			selectedByStratum[name] = chosen
			for _, item := range chosen {
				estimatedDuration += evalIncrementalCost(item.evalSet, item.durationSeconds, openedSets, evalSetByName)
				if item.evalSet != "" {
					openedSets[item.evalSet] = true
				}
			}
		}
	} else {
		// Time-budgeted stratified selection: reserve passingFraction of time budget for the passing
		// stratum (when present alongside high-signal strata) while drawing strictly in shuffled
		// order within each stratum to preserve unbiasedness.
		selectedByStratum, estimatedDuration = selectStratifiedWithinTimeBudget(
			activeStrata,
			byStratum,
			maxEvals,
			timeBudgetSeconds,
			passingFraction,
			evalSetByName,
		)
	}

	// Build stratum summaries and interleave selected evals across strata so early completions
	// achieve full-strata coverage quickly and narrow the modeled CI smoothly.
	selectedStrata := make([]SelectedStratum, 0, len(activeStrata))
	selectedLists := make([][]string, 0, len(activeStrata))
	totalSelected := 0
	for _, name := range activeStrata {
		chosen := selectedByStratum[name]
		ids := make([]string, len(chosen))
		for i, item := range chosen {
			ids[i] = item.id
		}
		totalSelected += len(ids)
		selectedStrata = append(selectedStrata, SelectedStratum{
			Name:          name,
			TotalEvals:    len(byStratum[name]),
			SelectedEvals: ids,
			Weight:        float64(len(byStratum[name])) / float64(totalEvals),
		})
		if len(ids) > 0 {
			selectedLists = append(selectedLists, ids)
		}
	}

	orderedIDs := interleaveStratumIDs(selectedLists, totalSelected)

	return StratifiedEvalSelection{
		Evals:                    orderedIDs,
		TotalEvals:               totalEvals,
		EstimatedDurationSeconds: estimatedDuration,
		Seed:                     seed,
		Strata:                   selectedStrata,
	}
}

func allocateStratifiedQuotas(activeStrata []string, stratumSize func(string) int, budget int, passingFraction float64) map[string]int {
	quotas := make(map[string]int, len(activeStrata))
	if budget <= 0 || len(activeStrata) == 0 {
		return quotas
	}

	hasPassing := false
	highSignalStrata := make([]string, 0, len(activeStrata))
	totalHighSignal := 0
	for _, name := range activeStrata {
		if name == EvalStratumPassing {
			hasPassing = true
		} else {
			highSignalStrata = append(highSignalStrata, name)
			totalHighSignal += stratumSize(name)
		}
	}

	if !hasPassing || len(highSignalStrata) == 0 {
		// Single class of strata: distribute proportionally by stratum size with coverage floor >= 1.
		distributeProportional(activeStrata, stratumSize, budget, quotas)
		return quotas
	}

	passingSize := stratumSize(EvalStratumPassing)

	// Reserve passing floor so regressions in consistently-passing evals are always monitored.
	passingQuota := 0
	if passingFraction > 0 && budget >= 2 {
		passingQuota = int(math.Ceil(float64(budget) * passingFraction))
		if passingQuota < 1 {
			passingQuota = 1
		}
		// Leave at least 1 slot per non-empty high-signal stratum when budget allows full strata coverage.
		if budget >= len(activeStrata) && budget-passingQuota < len(highSignalStrata) {
			passingQuota = max(1, budget-len(highSignalStrata))
		}
		if passingQuota > passingSize {
			passingQuota = passingSize
		}
		if passingQuota >= budget {
			passingQuota = budget - 1
		}
	}

	highBudget := budget - passingQuota
	if highBudget > totalHighSignal {
		// Every high-signal eval fits (take-all certainty strata!); spend leftover slots on passing.
		for _, name := range highSignalStrata {
			quotas[name] = stratumSize(name)
		}
		extra := highBudget - totalHighSignal
		passingQuota = min(passingSize, passingQuota+extra)
		quotas[EvalStratumPassing] = passingQuota
		return quotas
	}

	quotas[EvalStratumPassing] = passingQuota
	distributeProportional(highSignalStrata, stratumSize, highBudget, quotas)
	return quotas
}

func distributeProportional(strata []string, stratumSize func(string) int, budget int, quotas map[string]int) {
	if budget <= 0 || len(strata) == 0 {
		return
	}

	remaining := budget
	// Guarantee at least 1 eval per non-empty stratum when budget permits.
	if remaining >= len(strata) {
		for _, name := range strata {
			if stratumSize(name) > 0 {
				quotas[name] = 1
				remaining--
			}
		}
	} else {
		for i := 0; i < remaining && i < len(strata); i++ {
			quotas[strata[i]] = 1
		}
		return
	}

	// Allocate remaining slots proportionally to residual stratum capacities using largest remainder.
	for remaining > 0 {
		residualTotal := 0
		for _, name := range strata {
			capLeft := stratumSize(name) - quotas[name]
			if capLeft > 0 {
				residualTotal += capLeft
			}
		}
		if residualTotal <= 0 {
			break
		}

		type remainderEntry struct {
			name string
			rem  float64
		}
		var remainders []remainderEntry
		allocatedThisPass := 0
		for _, name := range strata {
			capLeft := stratumSize(name) - quotas[name]
			if capLeft <= 0 {
				continue
			}
			exact := float64(remaining) * float64(capLeft) / float64(residualTotal)
			whole := int(math.Floor(exact))
			if whole > capLeft {
				whole = capLeft
			}
			quotas[name] += whole
			allocatedThisPass += whole
			if quotas[name] < stratumSize(name) {
				remainders = append(remainders, remainderEntry{name: name, rem: exact - float64(whole)})
			}
		}
		remaining -= allocatedThisPass
		if remaining <= 0 || len(remainders) == 0 {
			break
		}

		slices.SortFunc(remainders, func(a, b remainderEntry) int {
			if a.rem != b.rem {
				if a.rem > b.rem {
					return -1
				}
				return 1
			}
			return strings.Compare(a.name, b.name)
		})
		for _, entry := range remainders {
			if remaining <= 0 {
				break
			}
			if quotas[entry.name] < stratumSize(entry.name) {
				quotas[entry.name]++
				remaining--
			}
		}
	}
}

type stratifiedEvalItem struct {
	id              string
	evalSet         string
	durationSeconds float64
	stratum         string
}

func selectStratifiedWithinTimeBudget(
	activeStrata []string,
	itemsByStratum map[string][]stratifiedEvalItem,
	maxEvals int,
	timeBudgetSeconds float64,
	passingFraction float64,
	evalSetByName map[string]EvalSetEstimate,
) (map[string][]stratifiedEvalItem, float64) {
	selected := make(map[string][]stratifiedEvalItem, len(activeStrata))
	cursors := make(map[string]int, len(activeStrata))

	openedSets := make(map[string]bool)
	usedSeconds := 0.0
	selectedCount := 0

	hasPassing := false
	highStrata := make([]string, 0, len(activeStrata))
	for _, name := range activeStrata {
		if name == EvalStratumPassing {
			hasPassing = true
		} else {
			highStrata = append(highStrata, name)
		}
	}

	passingReservedBudget := 0.0
	if hasPassing && len(highStrata) > 0 && passingFraction > 0 {
		passingReservedBudget = timeBudgetSeconds * passingFraction
	}

	tryTakeNext := func(name string, limitSeconds float64, forceFirst bool) bool {
		if selectedCount >= maxEvals {
			return false
		}
		idx := cursors[name]
		items := itemsByStratum[name]
		if idx >= len(items) {
			return false
		}
		item := items[idx]
		cost := evalIncrementalCost(item.evalSet, item.durationSeconds, openedSets, evalSetByName)
		if !forceFirst && usedSeconds+cost > limitSeconds+1e-9 {
			return false
		}
		cursors[name] = idx + 1
		selected[name] = append(selected[name], item)
		usedSeconds += cost
		selectedCount++
		if item.evalSet != "" {
			openedSets[item.evalSet] = true
		}
		return true
	}

	// Phase 1: Ensure every non-empty stratum gets at least 1 eval when budget permits (guaranteeing
	// full-strata coverage before spending the remaining budget).
	for _, name := range activeStrata {
		tryTakeNext(name, timeBudgetSeconds, selectedCount == 0)
	}

	// Phase 2: Round-robin across high-signal strata up to (timeBudget - passingReservedBudget).
	highLimit := timeBudgetSeconds - passingReservedBudget
	for len(highStrata) > 0 && selectedCount < maxEvals {
		progressed := false
		for _, name := range highStrata {
			if tryTakeNext(name, highLimit, false) {
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}

	// Phase 3: Spend the reserved passing budget on the passing stratum.
	if hasPassing {
		for selectedCount < maxEvals {
			if !tryTakeNext(EvalStratumPassing, timeBudgetSeconds, false) {
				break
			}
		}
	}

	// Phase 4: If passing finished early or budget remains, fill remaining time across all strata.
	for selectedCount < maxEvals {
		progressed := false
		for _, name := range activeStrata {
			if tryTakeNext(name, timeBudgetSeconds, false) {
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}

	return selected, usedSeconds
}

func evalIncrementalCost(evalSet string, durationSeconds float64, openedSets map[string]bool, evalSetByName map[string]EvalSetEstimate) float64 {
	if evalSet == "" {
		return durationSeconds
	}
	setEst, ok := evalSetByName[evalSet]
	if !ok {
		return durationSeconds
	}
	if openedSets[evalSet] {
		return durationSeconds + setEst.ExpectedResetDurationSeconds
	}
	return durationSeconds + setEst.ExpectedSetupDurationSeconds + setEst.ExpectedTeardownDurationSeconds
}

func interleaveStratumIDs(lists [][]string, total int) []string {
	if total == 0 {
		return nil
	}
	result := make([]string, 0, total)
	offsets := make([]int, len(lists))
	// Emit one eval from each non-empty stratum first so early progress achieves full-strata coverage.
	for i, list := range lists {
		if len(list) > 0 {
			result = append(result, list[0])
			offsets[i] = 1
		}
	}
	// Emit remaining evals proportionally via round-robin.
	for len(result) < total {
		progressed := false
		for i, list := range lists {
			if offsets[i] < len(list) {
				result = append(result, list[offsets[i]])
				offsets[i]++
				progressed = true
			}
		}
		if !progressed {
			break
		}
	}
	return result
}

// EstimateRunSuiteScore computes an unbiased full-suite score estimate (and optional delta vs
// historical baseline) for a Run using stratified estimation across the full suite.
//
// Returns nil when no evals in the Run have an observed score yet or the suite universe is empty.
func EstimateRunSuiteScore(
	run *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	history *HistoryEstimate,
	confidence float64,
) *stats.StratifiedSuiteEstimate {
	if run == nil {
		return nil
	}

	universe := collectRunSuiteUniverse(run, manifest, history)
	if len(universe) == 0 {
		return nil
	}

	historyByID := indexHistoryByID(history)
	hasAnyHistory := len(historyByID) > 0

	evalByID := make(map[string]v1alpha1.EvalStatus, len(run.Status.Evals))
	for _, ev := range run.Status.Evals {
		evalByID[ev.ID] = ev
	}

	type stratumBuilder struct {
		name         string
		totalEvals   int
		historySum   float64
		historyCount int
		observations []stats.StratifiedEvalObservation
	}

	builders := make(map[string]*stratumBuilder)
	order := make([]string, 0, len(canonicalStratumOrder))
	getBuilder := func(name string) *stratumBuilder {
		b, ok := builders[name]
		if !ok {
			b = &stratumBuilder{name: name}
			builders[name] = b
			order = append(order, name)
		}
		return b
	}

	observedCount := 0
	for _, id := range universe {
		stratumName := "all"
		var histScore *float64
		if hasAnyHistory {
			if est, ok := historyByID[id]; ok && est.Samples > 0 {
				stratumName = ClassifyEvalStratum(est.Samples, est.Failures)
				rate := float64(est.Samples-est.Failures) / float64(est.Samples)
				histScore = &rate
			} else {
				stratumName = EvalStratumUnseen
			}
		}

		b := getBuilder(stratumName)
		b.totalEvals++
		if histScore != nil {
			b.historySum += *histScore
			b.historyCount++
		}

		ev, ok := evalByID[id]
		if !ok {
			continue
		}
		score := evalStatusScore(ev)
		if score == nil {
			continue
		}
		observedCount++
		obs := stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   *score,
			CandidateSamples: ev.Samples,
			BaselineScore:    histScore,
		}
		if ev.SuccessRateCI != nil {
			obs.CandidateCI = &stats.Interval{
				Lower: ev.SuccessRateCI.Lower,
				Upper: ev.SuccessRateCI.Upper,
			}
		}
		b.observations = append(b.observations, obs)
	}

	if observedCount == 0 {
		return nil
	}

	strataInputs := make([]stats.StratumInput, 0, len(order))
	for _, name := range canonicalOrderWithFallback(order) {
		b := builders[name]
		if b == nil || b.totalEvals == 0 {
			continue
		}
		in := stats.StratumInput{
			Name:         b.name,
			TotalEvals:   b.totalEvals,
			Observations: b.observations,
		}
		if b.historyCount == b.totalEvals && b.totalEvals > 0 {
			mean := b.historySum / float64(b.totalEvals)
			in.BaselineMean = &mean
		}
		strataInputs = append(strataInputs, in)
	}

	est := stats.EstimateStratifiedSuite(strataInputs, confidence)
	return &est
}

// EstimateComparisonSuiteScore computes an unbiased full-suite candidate score, baseline score,
// and delta with honest confidence intervals for a Comparison.
//
// It handles all Comparison topologies:
//   - Full baseline Run vs. subset candidate Run (uses exact full-suite baseline + stratified
//     paired differences for a minimum-variance unbiased difference estimate).
//   - Subset baseline Run vs. subset candidate Run with branch history (uses history as an
//     unbiased auxiliary variable for full-suite candidate/baseline scores while keeping paired
//     candidate - baseline differences unbiased).
//   - Subset baseline Run vs. subset candidate Run without history (direct stratified estimation).
//
// Returns nil when no compared evals have both baseline and candidate scores yet.
func EstimateComparisonSuiteScore(
	comp *v1alpha1.Comparison,
	baseRun, candRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	history *HistoryEstimate,
	confidence float64,
) *stats.StratifiedSuiteEstimate {
	universe := collectComparisonSuiteUniverse(comp, baseRun, candRun, manifest, history)
	if len(universe) == 0 {
		return nil
	}

	historyByID := indexHistoryByID(history)

	baseEvalByID := make(map[string]v1alpha1.EvalStatus)
	if baseRun != nil {
		for _, ev := range baseRun.Status.Evals {
			baseEvalByID[ev.ID] = ev
		}
	}
	candEvalByID := make(map[string]v1alpha1.EvalStatus)
	if candRun != nil {
		for _, ev := range candRun.Status.Evals {
			candEvalByID[ev.ID] = ev
		}
	}
	compEvalByID := make(map[string]v1alpha1.ComparisonEvalStatus)
	if comp != nil {
		for _, ev := range comp.Status.Evals {
			compEvalByID[ev.ID] = ev
		}
	}

	hasHistory := len(historyByID) > 0
	hasBaseScores := false
	for _, id := range universe {
		if ev, ok := baseEvalByID[id]; ok && evalStatusScore(ev) != nil {
			hasBaseScores = true
			break
		}
	}

	type stratumBuilder struct {
		name           string
		totalEvals     int
		baseRunSum     float64
		baseRunCount   int
		historySum     float64
		historyCount   int
		pairedObs      []stats.StratifiedEvalObservation
		candHistoryObs []stats.StratifiedEvalObservation
		baseHistoryObs []stats.StratifiedEvalObservation
	}

	builders := make(map[string]*stratumBuilder)
	order := make([]string, 0, len(canonicalStratumOrder))
	getBuilder := func(name string) *stratumBuilder {
		b, ok := builders[name]
		if !ok {
			b = &stratumBuilder{name: name}
			builders[name] = b
			order = append(order, name)
		}
		return b
	}

	pairedCount := 0
	for _, id := range universe {
		// Classify stratum from history first (pre-comparison design strata), falling back
		// to baseline Run scores when history is unavailable.
		stratumName := "all"
		var histScore *float64
		if hasHistory {
			if est, ok := historyByID[id]; ok && est.Samples > 0 {
				stratumName = ClassifyEvalStratum(est.Samples, est.Failures)
				rate := float64(est.Samples-est.Failures) / float64(est.Samples)
				histScore = &rate
			} else {
				stratumName = EvalStratumUnseen
			}
		} else if hasBaseScores {
			if baseEv, ok := baseEvalByID[id]; ok {
				if score := evalStatusScore(baseEv); score != nil {
					stratumName = ClassifyScoreStratum(*score)
				} else {
					stratumName = EvalStratumUnseen
				}
			} else {
				stratumName = EvalStratumUnseen
			}
		}

		b := getBuilder(stratumName)
		b.totalEvals++

		var baseRunScore *float64
		var baseRunSamples int
		var baseRunCI *stats.Interval
		if baseEv, ok := baseEvalByID[id]; ok {
			if score := evalStatusScore(baseEv); score != nil {
				baseRunScore = score
				baseRunSamples = baseEv.Samples
				if baseEv.SuccessRateCI != nil {
					baseRunCI = &stats.Interval{Lower: baseEv.SuccessRateCI.Lower, Upper: baseEv.SuccessRateCI.Upper}
				}
				b.baseRunSum += *score
				b.baseRunCount++
			}
		}
		if histScore != nil {
			b.historySum += *histScore
			b.historyCount++
		}

		// Extract paired observation for this eval from ComparisonStatus first, falling back to Runs.
		var candScore, baseScore *float64
		var candSamples, baseSamples int
		var candCI, baseCI, deltaCI *stats.Interval

		if ce, ok := compEvalByID[id]; ok && ce.CandidateRate != nil && ce.BaseRate != nil {
			c := *ce.CandidateRate
			bs := *ce.BaseRate
			candScore = &c
			baseScore = &bs
			candSamples = ce.Pairs
			baseSamples = ce.Pairs
			if ce.DeltaCI != nil {
				deltaCI = &stats.Interval{Lower: ce.DeltaCI.Lower, Upper: ce.DeltaCI.Upper}
			}
			if candEv, ok := candEvalByID[id]; ok {
				if candEv.Samples > 0 {
					candSamples = candEv.Samples
				}
				if candEv.SuccessRateCI != nil {
					candCI = &stats.Interval{Lower: candEv.SuccessRateCI.Lower, Upper: candEv.SuccessRateCI.Upper}
				}
			}
			if baseRunSamples > 0 {
				baseSamples = baseRunSamples
			}
			baseCI = baseRunCI
		} else if candEv, ok := candEvalByID[id]; ok {
			if cs := evalStatusScore(candEv); cs != nil && baseRunScore != nil {
				candScore = cs
				baseScore = baseRunScore
				candSamples = candEv.Samples
				baseSamples = baseRunSamples
				if candEv.SuccessRateCI != nil {
					candCI = &stats.Interval{Lower: candEv.SuccessRateCI.Lower, Upper: candEv.SuccessRateCI.Upper}
				}
				baseCI = baseRunCI
			}
		}

		if candScore == nil || baseScore == nil {
			continue
		}
		pairedCount++

		b.pairedObs = append(b.pairedObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   *candScore,
			CandidateSamples: candSamples,
			CandidateCI:      candCI,
			BaselineScore:    baseScore,
			BaselineSamples:  baseSamples,
			BaselineCI:       baseCI,
			DeltaCI:          deltaCI,
		})
		b.candHistoryObs = append(b.candHistoryObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   *candScore,
			CandidateSamples: candSamples,
			CandidateCI:      candCI,
			BaselineScore:    histScore,
		})
		b.baseHistoryObs = append(b.baseHistoryObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   *baseScore,
			CandidateSamples: baseSamples,
			CandidateCI:      baseCI,
			BaselineScore:    histScore,
		})
	}

	if pairedCount == 0 {
		return nil
	}

	orderedNames := canonicalOrderWithFallback(order)
	pairedInputs := make([]stats.StratumInput, 0, len(orderedNames))
	candAuxInputs := make([]stats.StratumInput, 0, len(orderedNames))
	baseAuxInputs := make([]stats.StratumInput, 0, len(orderedNames))
	needsAuxiliaryHistory := false

	for _, name := range orderedNames {
		b := builders[name]
		if b == nil || b.totalEvals == 0 {
			continue
		}

		pairedIn := stats.StratumInput{
			Name:         b.name,
			TotalEvals:   b.totalEvals,
			Observations: b.pairedObs,
		}
		candAuxIn := stats.StratumInput{
			Name:         b.name,
			TotalEvals:   b.totalEvals,
			Observations: b.pairedObs,
		}
		baseAuxIn := stats.StratumInput{
			Name:         b.name,
			TotalEvals:   b.totalEvals,
			Observations: b.baseHistoryObs,
		}

		if b.baseRunCount == b.totalEvals && b.totalEvals > 0 {
			// Full baseline Run covers every eval in this stratum: exact baseline mean!
			mean := b.baseRunSum / float64(b.totalEvals)
			pairedIn.BaselineMean = &mean
			candAuxIn.BaselineMean = &mean
			baseAuxIn.BaselineMean = &mean
		} else if b.historyCount == b.totalEvals && b.totalEvals > 0 {
			// Both baseline and candidate ran a subset, and history covers the full stratum:
			// use history as an unbiased auxiliary variable for full-suite score estimates while
			// keeping paired delta strictly against baseRun.
			needsAuxiliaryHistory = true
			histMean := b.historySum / float64(b.totalEvals)
			candAuxIn.Observations = b.candHistoryObs
			candAuxIn.BaselineMean = &histMean
			baseAuxIn.BaselineMean = &histMean
		}

		pairedInputs = append(pairedInputs, pairedIn)
		candAuxInputs = append(candAuxInputs, candAuxIn)
		baseAuxInputs = append(baseAuxInputs, baseAuxIn)
	}

	est := stats.EstimateStratifiedSuite(pairedInputs, confidence)
	if needsAuxiliaryHistory {
		candAuxEst := stats.EstimateStratifiedSuite(candAuxInputs, confidence)
		baseAuxEst := stats.EstimateStratifiedSuite(baseAuxInputs, confidence)
		est.Score = candAuxEst.Score
		baseScoreCopy := baseAuxEst.Score
		est.BaselineScore = &baseScoreCopy
		est.UsedBaselineHistory = candAuxEst.UsedBaselineHistory
	}

	return &est
}

// SuiteEstimateToStatus converts a stats.StratifiedSuiteEstimate into its Kubernetes API status form.
func SuiteEstimateToStatus(est *stats.StratifiedSuiteEstimate) *v1alpha1.SuiteEstimateStatus {
	if est == nil || est.TotalEvals <= 0 {
		return nil
	}

	status := &v1alpha1.SuiteEstimateStatus{
		Score: est.Score.Point,
		ScoreCI: v1alpha1.ConfidenceInterval{
			Lower:      est.Score.CI.Lower,
			Upper:      est.Score.CI.Upper,
			Confidence: est.Score.Confidence,
			Method:     est.Score.Method,
		},
		EvaluatedEvals:        est.EvaluatedEvals,
		TotalEvals:            est.TotalEvals,
		IsSubset:              est.IsSubset,
		HasFullStrataCoverage: est.HasFullStrataCoverage,
		UsedBaselineHistory:   est.UsedBaselineHistory,
	}

	if est.BaselineScore != nil {
		b := est.BaselineScore.Point
		status.BaselineScore = &b
		status.BaselineScoreCI = &v1alpha1.ConfidenceInterval{
			Lower:      est.BaselineScore.CI.Lower,
			Upper:      est.BaselineScore.CI.Upper,
			Confidence: est.BaselineScore.Confidence,
			Method:     est.BaselineScore.Method,
		}
	}

	if est.Delta != nil {
		d := est.Delta.Delta
		status.Delta = &d
		status.DeltaCI = &v1alpha1.DeltaConfidenceInterval{
			Lower: est.Delta.CI.Lower,
			Upper: est.Delta.CI.Upper,
		}
		status.DeltaMethod = est.Delta.Method
	}

	if len(est.Strata) > 0 {
		status.Strata = make([]v1alpha1.SuiteStratumStatus, 0, len(est.Strata))
		for _, s := range est.Strata {
			item := v1alpha1.SuiteStratumStatus{
				Name:           s.Name,
				TotalEvals:     s.TotalEvals,
				EvaluatedEvals: s.EvaluatedEvals,
				Weight:         s.Weight,
			}
			if s.CandidateMean != nil {
				v := *s.CandidateMean
				item.CandidateScore = &v
			}
			if s.BaselineMean != nil {
				v := *s.BaselineMean
				item.BaselineScore = &v
			}
			if s.DeltaMean != nil {
				v := *s.DeltaMean
				item.Delta = &v
			}
			status.Strata = append(status.Strata, item)
		}
	}

	return status
}

func indexHistoryByID(history *HistoryEstimate) map[string]EvalEstimate {
	out := make(map[string]EvalEstimate)
	if history == nil {
		return out
	}
	for _, est := range history.Evals {
		if est.ID != "" {
			out[est.ID] = est
		}
	}
	return out
}

func collectRunSuiteUniverse(run *v1alpha1.Run, manifest *v1alpha1.Manifest, history *HistoryEstimate) []string {
	seen := make(map[string]bool)
	var ids []string
	add := func(id string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
	}

	if manifest != nil {
		for _, entry := range collectManifestEvals(manifest) {
			add(entry.ID)
		}
	} else {
		if history != nil {
			for _, est := range history.Evals {
				add(est.ID)
			}
		}
		if run != nil && run.Status.Discovery != nil {
			for _, id := range run.Status.Discovery.EvalIDs {
				add(id)
			}
		}
	}
	if run != nil {
		for _, ev := range run.Status.Evals {
			add(ev.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

func collectComparisonSuiteUniverse(
	comp *v1alpha1.Comparison,
	baseRun, candRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	history *HistoryEstimate,
) []string {
	seen := make(map[string]bool)
	var ids []string
	add := func(id string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
	}

	if manifest != nil {
		for _, entry := range collectManifestEvals(manifest) {
			add(entry.ID)
		}
	} else {
		if history != nil {
			for _, est := range history.Evals {
				add(est.ID)
			}
		}
		if baseRun != nil && baseRun.Status.Discovery != nil {
			for _, id := range baseRun.Status.Discovery.EvalIDs {
				add(id)
			}
		}
		if candRun != nil && candRun.Status.Discovery != nil {
			for _, id := range candRun.Status.Discovery.EvalIDs {
				add(id)
			}
		}
	}
	if baseRun != nil {
		for _, ev := range baseRun.Status.Evals {
			add(ev.ID)
		}
	}
	if candRun != nil {
		for _, ev := range candRun.Status.Evals {
			add(ev.ID)
		}
	}
	if comp != nil {
		for _, ev := range comp.Status.Evals {
			add(ev.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

func evalStatusScore(ev v1alpha1.EvalStatus) *float64 {
	if ev.Phase != "" && ev.Phase != v1alpha1.EvalPhaseCompleted {
		return nil
	}
	if ev.SuccessRate != nil {
		v := *ev.SuccessRate
		return &v
	}
	if ev.MeanScore != nil {
		v := *ev.MeanScore
		return &v
	}
	return nil
}

func canonicalOrderWithFallback(present []string) []string {
	seen := make(map[string]bool, len(present))
	for _, name := range present {
		seen[name] = true
	}
	out := make([]string, 0, len(present))
	for _, name := range canonicalStratumOrder {
		if seen[name] {
			out = append(out, name)
			delete(seen, name)
		}
	}
	var extras []string
	for name := range seen {
		extras = append(extras, name)
	}
	slices.Sort(extras)
	out = append(out, extras...)
	return out
}

type manifestEvalEntry struct {
	ID      string
	EvalSet string
}

func collectManifestEvals(manifest *v1alpha1.Manifest) []manifestEvalEntry {
	if manifest == nil {
		return nil
	}
	seen := make(map[string]bool)
	var entries []manifestEvalEntry
	add := func(id, evalSet string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		entries = append(entries, manifestEvalEntry{ID: id, EvalSet: evalSet})
	}
	for _, ev := range manifest.Evals {
		add(ev.ID, ev.EvalSet)
	}
	for _, set := range manifest.EvalSets {
		for _, ev := range set.Evals {
			evalSet := ev.EvalSet
			if evalSet == "" {
				evalSet = set.Name
			}
			add(ev.ID, evalSet)
		}
	}
	return entries
}

func indexEvalSetsAndFallbackDuration(history *HistoryEstimate) (map[string]EvalSetEstimate, float64) {
	evalSets := make(map[string]EvalSetEstimate)
	if history == nil {
		return evalSets, defaultTaskDurationSeconds
	}
	for _, set := range history.EvalSets {
		evalSets[set.Name] = set
	}
	var durations []float64
	for _, ev := range history.Evals {
		if ev.ExpectedDurationSeconds > 0 {
			durations = append(durations, ev.ExpectedDurationSeconds)
		}
	}
	fallback := stats.Median(durations)
	if fallback <= 0 {
		fallback = defaultTaskDurationSeconds
	}
	return evalSets, fallback
}
