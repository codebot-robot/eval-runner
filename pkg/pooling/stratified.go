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

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

const (
	// EvalStratumDivergent classifies evals whose historical pass rate diverges meaningfully across tracked models.
	EvalStratumDivergent = "divergent"

	// EvalStratumFailing classifies evals with non-zero historical pass rate strictly below 50%.
	EvalStratumFailing = "failing"

	// EvalStratumUncertain classifies historically flaky or partially passing evals (50% <= pass rate < 100%).
	EvalStratumUncertain = "uncertain"

	// EvalStratumUnseen classifies evals with no historical observations yet.
	EvalStratumUnseen = "unseen"

	// EvalStratumPassing classifies evals that consistently pass (100% historical pass rate).
	EvalStratumPassing = "passing"

	// EvalStratumSaturatedFailing classifies evals that consistently fail (0% historical pass rate).
	EvalStratumSaturatedFailing = "saturated-failing"

	// DefaultStratifiedPassingFraction is the default minimum share of the subset budget
	// reserved for saturated strata (100%-pass and 0%-pass) to maintain full-suite coverage.
	DefaultStratifiedPassingFraction = 0.20

	// DefaultCrossModelDivergentSpread is the minimum pass-rate spread across models to
	// prioritize an eval in the cross-model divergent stratum.
	DefaultCrossModelDivergentSpread = 0.25
)

var canonicalStratumOrder = []string{
	EvalStratumDivergent,
	EvalStratumFailing,
	EvalStratumUncertain,
	EvalStratumUnseen,
	EvalStratumPassing,
	EvalStratumSaturatedFailing,
}

// StratifiedSelectionOptions configures budgeted stratified subset selection across eval strata
// using fixed-size simple random sampling without replacement within each stratum.
type StratifiedSelectionOptions struct {
	// MaxEvals caps the number of selected evals (0 = no subset configured; run full suite).
	MaxEvals int

	// MinPassingFraction is the minimum share of the eval budget reserved for the passing
	// stratum when passing evals exist. Defaults to DefaultStratifiedPassingFraction (0.20)
	// when nil.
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
	Evals      []string          `json:"evals,omitempty"`
	TotalEvals int               `json:"totalEvals"`
	Seed       int64             `json:"seed,omitempty"`
	Strata     []SelectedStratum `json:"strata,omitempty"`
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
	if failures >= samples {
		return EvalStratumSaturatedFailing
	}
	passRate := float64(samples-failures) / float64(samples)
	if passRate < 0.5 {
		return EvalStratumFailing
	}
	return EvalStratumUncertain
}

// ClassifyEvalEstimateStratum assigns an eval estimate to a canonical stratum, prioritizing
// cross-model divergent evals ahead of single-model saturated strata.
func ClassifyEvalEstimateStratum(evalEstimate EvalEstimate) string {
	if evalEstimate.Samples <= 0 {
		return EvalStratumUnseen
	}
	if evalEstimate.CrossModelSpread >= DefaultCrossModelDivergentSpread {
		return EvalStratumDivergent
	}
	return ClassifyEvalStratum(evalEstimate.Samples, evalEstimate.Failures)
}

// ClassifyScoreStratum assigns an eval to a stratum from an observed score in [0, 1].
func ClassifyScoreStratum(score float64) string {
	if score >= 1.0-1e-9 {
		return EvalStratumPassing
	}
	if score <= 1e-9 {
		return EvalStratumSaturatedFailing
	}
	if score < 0.5 {
		return EvalStratumFailing
	}
	return EvalStratumUncertain
}

// CountManifestEvals returns the number of unique eval IDs across manifest.Evals and manifest.EvalSets.
func CountManifestEvals(manifest *v1alpha1.Manifest) int {
	return len(collectManifestEvalIDs(manifest))
}

// SelectStratifiedEvals selects a budgeted, high-signal subset of evals from manifest while
// preserving unbiased fixed-n_h simple random sampling without replacement within each stratum
// (failing, uncertain, unseen, and passing).
//
// When options.MaxEvals <= 0, an empty Evals slice is returned so callers run the full suite.
func SelectStratifiedEvals(manifest *v1alpha1.Manifest, history *HistoryEstimate, options StratifiedSelectionOptions) StratifiedEvalSelection {
	if manifest == nil || options.MaxEvals <= 0 {
		return StratifiedEvalSelection{}
	}

	manifestEvalIDs := collectManifestEvalIDs(manifest)
	totalEvals := len(manifestEvalIDs)
	if totalEvals == 0 {
		return StratifiedEvalSelection{}
	}

	seed := options.Seed
	if seed == 0 {
		seed = stats.DefaultSeed
	}

	activeStrata, shuffledByStratum := groupAndShuffleManifestStrata(manifestEvalIDs, history, seed)

	passingFraction := DefaultStratifiedPassingFraction
	if options.MinPassingFraction != nil {
		passingFraction = math.Max(0.0, math.Min(1.0, *options.MinPassingFraction))
	}

	budget := min(options.MaxEvals, totalEvals)
	quotas := allocateStratifiedQuotas(activeStrata, func(name string) int { return len(shuffledByStratum[name]) }, budget, passingFraction)
	selectedStrata, selectedLists, totalSelected := buildSelectedStrata(activeStrata, shuffledByStratum, quotas, totalEvals)

	return StratifiedEvalSelection{
		Evals:      interleaveStratumIDs(selectedLists, totalSelected),
		TotalEvals: totalEvals,
		Seed:       seed,
		Strata:     selectedStrata,
	}
}

func groupAndShuffleManifestStrata(evalIDs []string, history *HistoryEstimate, seed int64) ([]string, map[string][]string) {
	historyByID := indexHistoryByID(history)
	grouped := make(map[string][]string, len(canonicalStratumOrder))
	for _, id := range evalIDs {
		stratum := EvalStratumUnseen
		if evalEstimate, ok := historyByID[id]; ok {
			stratum = ClassifyEvalEstimateStratum(evalEstimate)
		}
		grouped[stratum] = append(grouped[stratum], id)
	}

	// Sort then Fisher-Yates shuffle each stratum independently so any prefix of length n_h
	// is a strictly uniform random sample without replacement.
	activeStrata := make([]string, 0, len(canonicalStratumOrder))
	for _, name := range canonicalStratumOrder {
		ids := grouped[name]
		if len(ids) == 0 {
			continue
		}
		slices.Sort(ids)
		stratumRNG := rand.New(rand.NewSource(seed ^ DeriveStratifiedSeed(name)))
		stratumRNG.Shuffle(len(ids), func(i, j int) {
			ids[i], ids[j] = ids[j], ids[i]
		})
		grouped[name] = ids
		activeStrata = append(activeStrata, name)
	}
	return activeStrata, grouped
}

func buildSelectedStrata(
	activeStrata []string,
	shuffledByStratum map[string][]string,
	quotas map[string]int,
	totalEvals int,
) ([]SelectedStratum, [][]string, int) {
	selectedStrata := make([]SelectedStratum, 0, len(activeStrata))
	selectedLists := make([][]string, 0, len(activeStrata))
	totalSelected := 0

	for _, name := range activeStrata {
		members := shuffledByStratum[name]
		quota := min(quotas[name], len(members))
		chosen := slices.Clone(members[:quota])
		totalSelected += len(chosen)
		selectedStrata = append(selectedStrata, SelectedStratum{
			Name:          name,
			TotalEvals:    len(members),
			SelectedEvals: chosen,
			Weight:        float64(len(members)) / float64(totalEvals),
		})
		if len(chosen) > 0 {
			selectedLists = append(selectedLists, chosen)
		}
	}
	return selectedStrata, selectedLists, totalSelected
}

func isSaturatedStratum(name string) bool {
	return name == EvalStratumPassing || name == EvalStratumSaturatedFailing
}

func allocateStratifiedQuotas(activeStrata []string, stratumSize func(string) int, budget int, passingFraction float64) map[string]int {
	quotas := make(map[string]int, len(activeStrata))
	if budget <= 0 || len(activeStrata) == 0 {
		return quotas
	}

	saturatedStrata := make([]string, 0, 2)
	highSignalStrata := make([]string, 0, len(activeStrata))
	totalSaturated := 0
	totalHighSignal := 0
	for _, name := range activeStrata {
		if isSaturatedStratum(name) {
			saturatedStrata = append(saturatedStrata, name)
			totalSaturated += stratumSize(name)
		} else {
			highSignalStrata = append(highSignalStrata, name)
			totalHighSignal += stratumSize(name)
		}
	}

	if len(saturatedStrata) == 0 || len(highSignalStrata) == 0 {
		distributeProportional(activeStrata, stratumSize, budget, quotas)
		return quotas
	}

	saturatedQuota := computeSaturatedQuota(budget, len(activeStrata), len(highSignalStrata), len(saturatedStrata), totalSaturated, passingFraction)

	highBudget := budget - saturatedQuota
	if highBudget > totalHighSignal {
		// Every high-signal eval fits (take-all certainty strata); spend leftover slots on saturated strata.
		for _, name := range highSignalStrata {
			quotas[name] = stratumSize(name)
		}
		distributeProportional(saturatedStrata, stratumSize, min(totalSaturated, saturatedQuota+(highBudget-totalHighSignal)), quotas)
		return quotas
	}

	distributeProportional(saturatedStrata, stratumSize, saturatedQuota, quotas)
	distributeProportional(highSignalStrata, stratumSize, highBudget, quotas)
	return quotas
}

func computeSaturatedQuota(budget, activeStrataCount, highSignalStrataCount, saturatedStrataCount, totalSaturated int, passingFraction float64) int {
	if passingFraction <= 0 || budget < 2 {
		return 0
	}
	saturatedQuota := max(saturatedStrataCount, int(math.Ceil(float64(budget)*passingFraction)))
	if budget >= activeStrataCount && budget-saturatedQuota < highSignalStrataCount {
		saturatedQuota = max(1, budget-highSignalStrataCount)
	}
	if saturatedQuota > totalSaturated {
		saturatedQuota = totalSaturated
	}
	if saturatedQuota >= budget {
		saturatedQuota = budget - 1
	}
	return saturatedQuota
}

type quotaRemainder struct {
	name      string
	remainder float64
}

func distributeProportional(strata []string, stratumSize func(string) int, budget int, quotas map[string]int) {
	if budget <= 0 || len(strata) == 0 {
		return
	}

	remaining := allocateCoverageFloor(strata, stratumSize, budget, quotas)
	for remaining > 0 {
		allocated, remainders := allocateProportionalPass(strata, stratumSize, remaining, quotas)
		remaining -= allocated
		if remaining <= 0 || len(remainders) == 0 {
			break
		}
		remaining -= allocateLargestRemainders(remainders, stratumSize, remaining, quotas)
	}
}

func allocateCoverageFloor(strata []string, stratumSize func(string) int, budget int, quotas map[string]int) int {
	remaining := budget
	if remaining < len(strata) {
		for i := 0; i < remaining && i < len(strata); i++ {
			quotas[strata[i]] = 1
		}
		return 0
	}
	for _, name := range strata {
		if stratumSize(name) > 0 {
			quotas[name] = 1
			remaining--
		}
	}
	return remaining
}

func allocateProportionalPass(strata []string, stratumSize func(string) int, remaining int, quotas map[string]int) (int, []quotaRemainder) {
	residualTotal := 0
	for _, name := range strata {
		capacityLeft := stratumSize(name) - quotas[name]
		if capacityLeft > 0 {
			residualTotal += capacityLeft
		}
	}
	if residualTotal <= 0 {
		return 0, nil
	}

	var remainders []quotaRemainder
	allocated := 0
	for _, name := range strata {
		capacityLeft := stratumSize(name) - quotas[name]
		if capacityLeft <= 0 {
			continue
		}
		exact := float64(remaining) * float64(capacityLeft) / float64(residualTotal)
		whole := min(int(math.Floor(exact)), capacityLeft)
		quotas[name] += whole
		allocated += whole
		if quotas[name] < stratumSize(name) {
			remainders = append(remainders, quotaRemainder{name: name, remainder: exact - float64(whole)})
		}
	}
	return allocated, remainders
}

func allocateLargestRemainders(remainders []quotaRemainder, stratumSize func(string) int, remaining int, quotas map[string]int) int {
	slices.SortFunc(remainders, func(a, b quotaRemainder) int {
		if a.remainder != b.remainder {
			if a.remainder > b.remainder {
				return -1
			}
			return 1
		}
		return strings.Compare(a.name, b.name)
	})

	allocated := 0
	for _, entry := range remainders {
		if allocated >= remaining {
			break
		}
		if quotas[entry.name] < stratumSize(entry.name) {
			quotas[entry.name]++
			allocated++
		}
	}
	return allocated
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

	universe := collectSuiteUniverse(manifest, history, nil, run)
	if len(universe) == 0 {
		return nil
	}

	strataInputs, observedCount := buildRunStrataInputs(universe, run, history)
	if observedCount == 0 {
		return nil
	}

	estimate := stats.EstimateStratifiedSuite(strataInputs, confidence)
	return &estimate
}

func buildRunStrataInputs(universe []string, run *v1alpha1.Run, history *HistoryEstimate) ([]stats.StratumInput, int) {
	historyByID := indexHistoryByID(history)
	hasAnyHistory := len(historyByID) > 0
	evalByID := indexEvalStatuses(run)

	type runStratumBuilder struct {
		name         string
		totalEvals   int
		historySum   float64
		historyCount int
		observations []stats.StratifiedEvalObservation
	}

	builders := make(map[string]*runStratumBuilder)
	present := make([]string, 0, len(canonicalStratumOrder))
	getBuilder := func(name string) *runStratumBuilder {
		builder, ok := builders[name]
		if !ok {
			builder = &runStratumBuilder{name: name}
			builders[name] = builder
			present = append(present, name)
		}
		return builder
	}

	observedCount := 0
	for _, id := range universe {
		stratumName, historyScore := classifyFromHistory(id, historyByID, hasAnyHistory)
		builder := getBuilder(stratumName)
		builder.totalEvals++
		if historyScore != nil {
			builder.historySum += *historyScore
			builder.historyCount++
		}

		evalStatus, ok := evalByID[id]
		if !ok {
			continue
		}
		score := evalStatusScore(evalStatus)
		if score == nil {
			continue
		}
		observedCount++
		observation := stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   *score,
			CandidateSamples: evalStatus.Samples,
			BaselineScore:    historyScore,
		}
		if evalStatus.SuccessRateCI != nil {
			observation.CandidateCI = &stats.Interval{
				Lower: evalStatus.SuccessRateCI.Lower,
				Upper: evalStatus.SuccessRateCI.Upper,
			}
		}
		builder.observations = append(builder.observations, observation)
	}

	strataInputs := make([]stats.StratumInput, 0, len(present))
	for _, name := range canonicalOrderWithFallback(present) {
		builder := builders[name]
		if builder == nil || builder.totalEvals == 0 {
			continue
		}
		input := stats.StratumInput{
			Name:         builder.name,
			TotalEvals:   builder.totalEvals,
			Observations: builder.observations,
		}
		if builder.historyCount == builder.totalEvals && builder.totalEvals > 0 {
			mean := builder.historySum / float64(builder.totalEvals)
			input.BaselineMean = &mean
		}
		strataInputs = append(strataInputs, input)
	}
	return strataInputs, observedCount
}

type comparisonStratumBuilder struct {
	name                       string
	totalEvals                 int
	baselineRunSum             float64
	baselineRunCount           int
	historySum                 float64
	historyCount               int
	pairedBaselineMatchesRun   bool
	pairedObservations         []stats.StratifiedEvalObservation
	candidateBaselineRunAuxObs []stats.StratifiedEvalObservation
	baselineBaselineRunAuxObs  []stats.StratifiedEvalObservation
	candidateHistoryAuxObs     []stats.StratifiedEvalObservation
	baselineHistoryAuxObs      []stats.StratifiedEvalObservation
	candidateDirectObs         []stats.StratifiedEvalObservation
	baselineDirectObs          []stats.StratifiedEvalObservation
}

type comparisonPairedObservation struct {
	candidateScore   float64
	candidateSamples int
	candidateCI      *stats.Interval
	baselineScore    float64
	baselineSamples  int
	baselineCI       *stats.Interval
	deltaCI          *stats.Interval
}

// EstimateComparisonSuiteScore computes an unbiased full-suite candidate score, baseline score,
// and delta with honest confidence intervals for a Comparison.
//
// For each stratum independently, auxiliary BaselineMean and per-eval BaselineScore always come
// from the exact same baseline distribution (full baseline Run first, else full-stratum history,
// else direct stratified estimation) so mixed-coverage strata never introduce bias.
//
// Returns nil when no compared evals have both baseline and candidate scores yet.
func EstimateComparisonSuiteScore(
	comparison *v1alpha1.Comparison,
	baselineRun, candidateRun *v1alpha1.Run,
	manifest *v1alpha1.Manifest,
	history *HistoryEstimate,
	confidence float64,
) *stats.StratifiedSuiteEstimate {
	universe := collectSuiteUniverse(manifest, history, comparison, baselineRun, candidateRun)
	if len(universe) == 0 {
		return nil
	}

	builders, orderedNames, pairedCount := buildComparisonStrataBuilders(universe, comparison, baselineRun, candidateRun, history)
	if pairedCount == 0 {
		return nil
	}

	pairedInputs, candidateInputs, baselineInputs := buildComparisonStratumInputs(builders, orderedNames)

	pairedEstimate := stats.EstimateStratifiedSuite(pairedInputs, confidence)
	candidateEstimate := stats.EstimateStratifiedSuite(candidateInputs, confidence)
	baselineEstimate := stats.EstimateStratifiedSuite(baselineInputs, confidence)

	pairedEstimate.Score = candidateEstimate.Score
	baselineScoreCopy := baselineEstimate.Score
	pairedEstimate.BaselineScore = &baselineScoreCopy
	pairedEstimate.UsedBaselineHistory = candidateEstimate.UsedBaselineHistory

	return &pairedEstimate
}

func buildComparisonStrataBuilders(
	universe []string,
	comparison *v1alpha1.Comparison,
	baselineRun, candidateRun *v1alpha1.Run,
	history *HistoryEstimate,
) (map[string]*comparisonStratumBuilder, []string, int) {
	historyByID := indexHistoryByID(history)
	baselineEvalByID := indexEvalStatuses(baselineRun)
	candidateEvalByID := indexEvalStatuses(candidateRun)
	comparisonEvalByID := indexComparisonEvalStatuses(comparison)

	hasHistory := len(historyByID) > 0
	hasBaselineScores := hasAnyBaselineScore(universe, baselineEvalByID)

	builders := make(map[string]*comparisonStratumBuilder)
	present := make([]string, 0, len(canonicalStratumOrder))
	getBuilder := func(name string) *comparisonStratumBuilder {
		builder, ok := builders[name]
		if !ok {
			builder = &comparisonStratumBuilder{
				name:                     name,
				pairedBaselineMatchesRun: true,
			}
			builders[name] = builder
			present = append(present, name)
		}
		return builder
	}

	pairedCount := 0
	for _, id := range universe {
		stratumName, historyScore := classifyComparisonEval(id, historyByID, hasHistory, baselineEvalByID, hasBaselineScores)
		builder := getBuilder(stratumName)
		builder.totalEvals++

		baselineRunScore, baselineRunSamples, baselineRunCI := extractRunEvalMetrics(baselineEvalByID, id)
		if baselineRunScore != nil {
			builder.baselineRunSum += *baselineRunScore
			builder.baselineRunCount++
		}
		if historyScore != nil {
			builder.historySum += *historyScore
			builder.historyCount++
		}

		paired := extractComparisonObservation(id, comparisonEvalByID, candidateEvalByID, baselineRunScore, baselineRunSamples, baselineRunCI)
		if paired == nil {
			continue
		}
		pairedCount++

		if baselineRunScore == nil || math.Abs(paired.baselineScore-*baselineRunScore) > 1e-9 {
			builder.pairedBaselineMatchesRun = false
		}

		pairedBaseScore := paired.baselineScore
		builder.pairedObservations = append(builder.pairedObservations, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.candidateScore,
			CandidateSamples: paired.candidateSamples,
			CandidateCI:      paired.candidateCI,
			BaselineScore:    &pairedBaseScore,
			BaselineSamples:  paired.baselineSamples,
			BaselineCI:       paired.baselineCI,
			DeltaCI:          paired.deltaCI,
		})
		builder.candidateBaselineRunAuxObs = append(builder.candidateBaselineRunAuxObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.candidateScore,
			CandidateSamples: paired.candidateSamples,
			CandidateCI:      paired.candidateCI,
			BaselineScore:    baselineRunScore,
		})
		builder.baselineBaselineRunAuxObs = append(builder.baselineBaselineRunAuxObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.baselineScore,
			CandidateSamples: paired.baselineSamples,
			CandidateCI:      paired.baselineCI,
			BaselineScore:    baselineRunScore,
		})
		builder.candidateHistoryAuxObs = append(builder.candidateHistoryAuxObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.candidateScore,
			CandidateSamples: paired.candidateSamples,
			CandidateCI:      paired.candidateCI,
			BaselineScore:    historyScore,
		})
		builder.baselineHistoryAuxObs = append(builder.baselineHistoryAuxObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.baselineScore,
			CandidateSamples: paired.baselineSamples,
			CandidateCI:      paired.baselineCI,
			BaselineScore:    historyScore,
		})
		builder.candidateDirectObs = append(builder.candidateDirectObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.candidateScore,
			CandidateSamples: paired.candidateSamples,
			CandidateCI:      paired.candidateCI,
		})
		builder.baselineDirectObs = append(builder.baselineDirectObs, stats.StratifiedEvalObservation{
			ID:               id,
			CandidateScore:   paired.baselineScore,
			CandidateSamples: paired.baselineSamples,
			CandidateCI:      paired.baselineCI,
		})
	}

	return builders, canonicalOrderWithFallback(present), pairedCount
}

func buildComparisonStratumInputs(
	builders map[string]*comparisonStratumBuilder,
	orderedNames []string,
) ([]stats.StratumInput, []stats.StratumInput, []stats.StratumInput) {
	pairedInputs := make([]stats.StratumInput, 0, len(orderedNames))
	candidateInputs := make([]stats.StratumInput, 0, len(orderedNames))
	baselineInputs := make([]stats.StratumInput, 0, len(orderedNames))

	for _, name := range orderedNames {
		builder := builders[name]
		if builder == nil || builder.totalEvals == 0 {
			continue
		}

		pairedInput := stats.StratumInput{
			Name:         builder.name,
			TotalEvals:   builder.totalEvals,
			Observations: builder.pairedObservations,
		}
		candidateInput := stats.StratumInput{
			Name:         builder.name,
			TotalEvals:   builder.totalEvals,
			Observations: builder.candidateDirectObs,
		}
		baselineInput := stats.StratumInput{
			Name:         builder.name,
			TotalEvals:   builder.totalEvals,
			Observations: builder.baselineDirectObs,
		}

		switch {
		case builder.baselineRunCount == builder.totalEvals:
			// Full baseline Run covers every eval in this stratum: pair BaselineMean with
			// per-eval baselineRunScore from the exact same baseline Run distribution.
			baselineRunMean := builder.baselineRunSum / float64(builder.totalEvals)
			if builder.pairedBaselineMatchesRun {
				pairedMeanCopy := baselineRunMean
				pairedInput.BaselineMean = &pairedMeanCopy
			}
			candMeanCopy := baselineRunMean
			candidateInput.BaselineMean = &candMeanCopy
			candidateInput.Observations = builder.candidateBaselineRunAuxObs

			baseMeanCopy := baselineRunMean
			baselineInput.BaselineMean = &baseMeanCopy
			baselineInput.Observations = builder.baselineBaselineRunAuxObs

		case builder.historyCount == builder.totalEvals:
			// Both baseline and candidate ran a subset, and history covers the full stratum:
			// pair historyMean with per-eval historyScore from the exact same history distribution.
			historyMean := builder.historySum / float64(builder.totalEvals)
			candMeanCopy := historyMean
			candidateInput.BaselineMean = &candMeanCopy
			candidateInput.Observations = builder.candidateHistoryAuxObs

			baseMeanCopy := historyMean
			baselineInput.BaselineMean = &baseMeanCopy
			baselineInput.Observations = builder.baselineHistoryAuxObs
		}

		pairedInputs = append(pairedInputs, pairedInput)
		candidateInputs = append(candidateInputs, candidateInput)
		baselineInputs = append(baselineInputs, baselineInput)
	}

	return pairedInputs, candidateInputs, baselineInputs
}

func classifyFromHistory(id string, historyByID map[string]EvalEstimate, hasAnyHistory bool) (string, *float64) {
	if !hasAnyHistory {
		return "all", nil
	}
	evalEstimate, ok := historyByID[id]
	if !ok || evalEstimate.Samples <= 0 {
		return EvalStratumUnseen, nil
	}
	rate := float64(evalEstimate.Samples-evalEstimate.Failures) / float64(evalEstimate.Samples)
	return ClassifyEvalEstimateStratum(evalEstimate), &rate
}

func classifyComparisonEval(
	id string,
	historyByID map[string]EvalEstimate,
	hasHistory bool,
	baselineEvalByID map[string]v1alpha1.EvalStatus,
	hasBaselineScores bool,
) (string, *float64) {
	if hasHistory {
		return classifyFromHistory(id, historyByID, true)
	}
	if !hasBaselineScores {
		return "all", nil
	}
	if baselineEval, ok := baselineEvalByID[id]; ok {
		if score := evalStatusScore(baselineEval); score != nil {
			return ClassifyScoreStratum(*score), nil
		}
	}
	return EvalStratumUnseen, nil
}

func hasAnyBaselineScore(universe []string, baselineEvalByID map[string]v1alpha1.EvalStatus) bool {
	for _, id := range universe {
		if evalStatus, ok := baselineEvalByID[id]; ok && evalStatusScore(evalStatus) != nil {
			return true
		}
	}
	return false
}

func extractRunEvalMetrics(evalByID map[string]v1alpha1.EvalStatus, id string) (*float64, int, *stats.Interval) {
	evalStatus, ok := evalByID[id]
	if !ok {
		return nil, 0, nil
	}
	score := evalStatusScore(evalStatus)
	if score == nil {
		return nil, 0, nil
	}
	var interval *stats.Interval
	if evalStatus.SuccessRateCI != nil {
		interval = &stats.Interval{
			Lower: evalStatus.SuccessRateCI.Lower,
			Upper: evalStatus.SuccessRateCI.Upper,
		}
	}
	return score, evalStatus.Samples, interval
}

func extractComparisonObservation(
	id string,
	comparisonEvalByID map[string]v1alpha1.ComparisonEvalStatus,
	candidateEvalByID map[string]v1alpha1.EvalStatus,
	baselineRunScore *float64,
	baselineRunSamples int,
	baselineRunCI *stats.Interval,
) *comparisonPairedObservation {
	if comparisonEval, ok := comparisonEvalByID[id]; ok && comparisonEval.CandidateRate != nil && comparisonEval.BaseRate != nil {
		observation := &comparisonPairedObservation{
			candidateScore:   *comparisonEval.CandidateRate,
			candidateSamples: comparisonEval.Pairs,
			baselineScore:    *comparisonEval.BaseRate,
			baselineSamples:  comparisonEval.Pairs,
			baselineCI:       baselineRunCI,
		}
		if comparisonEval.DeltaCI != nil {
			observation.deltaCI = &stats.Interval{
				Lower: comparisonEval.DeltaCI.Lower,
				Upper: comparisonEval.DeltaCI.Upper,
			}
		}
		if candidateEval, ok := candidateEvalByID[id]; ok {
			if candidateEval.Samples > 0 {
				observation.candidateSamples = candidateEval.Samples
			}
			if candidateEval.SuccessRateCI != nil {
				observation.candidateCI = &stats.Interval{
					Lower: candidateEval.SuccessRateCI.Lower,
					Upper: candidateEval.SuccessRateCI.Upper,
				}
			}
		}
		if baselineRunSamples > 0 {
			observation.baselineSamples = baselineRunSamples
		}
		return observation
	}

	candidateScore, candidateSamples, candidateCI := extractRunEvalMetrics(candidateEvalByID, id)
	if candidateScore == nil || baselineRunScore == nil {
		return nil
	}
	return &comparisonPairedObservation{
		candidateScore:   *candidateScore,
		candidateSamples: candidateSamples,
		candidateCI:      candidateCI,
		baselineScore:    *baselineRunScore,
		baselineSamples:  baselineRunSamples,
		baselineCI:       baselineRunCI,
	}
}

// SuiteEstimateToStatus converts a stats.StratifiedSuiteEstimate into its Kubernetes API status form.
func SuiteEstimateToStatus(estimate *stats.StratifiedSuiteEstimate) *v1alpha1.SuiteEstimateStatus {
	if estimate == nil || estimate.TotalEvals <= 0 {
		return nil
	}

	status := &v1alpha1.SuiteEstimateStatus{
		Score: estimate.Score.Point,
		ScoreCI: v1alpha1.ConfidenceInterval{
			Lower:      estimate.Score.CI.Lower,
			Upper:      estimate.Score.CI.Upper,
			Confidence: estimate.Score.Confidence,
			Method:     estimate.Score.Method,
		},
		EvaluatedEvals:        estimate.EvaluatedEvals,
		TotalEvals:            estimate.TotalEvals,
		IsSubset:              estimate.IsSubset,
		HasFullStrataCoverage: estimate.HasFullStrataCoverage,
		UsedBaselineHistory:   estimate.UsedBaselineHistory,
	}

	if estimate.BaselineScore != nil {
		baselineScore := estimate.BaselineScore.Point
		status.BaselineScore = &baselineScore
	}

	if estimate.Delta != nil {
		delta := estimate.Delta.Delta
		status.Delta = &delta
		status.DeltaCI = &v1alpha1.DeltaConfidenceInterval{
			Lower: estimate.Delta.CI.Lower,
			Upper: estimate.Delta.CI.Upper,
		}
		status.DeltaMethod = estimate.Delta.Method
	}

	if len(estimate.Strata) > 0 {
		status.Strata = make([]v1alpha1.SuiteStratumStatus, 0, len(estimate.Strata))
		for _, stratum := range estimate.Strata {
			item := v1alpha1.SuiteStratumStatus{
				Name:           stratum.Name,
				TotalEvals:     stratum.TotalEvals,
				EvaluatedEvals: stratum.EvaluatedEvals,
				Weight:         stratum.Weight,
			}
			if stratum.CandidateMean != nil {
				value := *stratum.CandidateMean
				item.CandidateScore = &value
			}
			if stratum.BaselineMean != nil {
				value := *stratum.BaselineMean
				item.BaselineScore = &value
			}
			if stratum.DeltaMean != nil {
				value := *stratum.DeltaMean
				item.Delta = &value
			}
			status.Strata = append(status.Strata, item)
		}
	}

	return status
}

func indexHistoryByID(history *HistoryEstimate) map[string]EvalEstimate {
	indexed := make(map[string]EvalEstimate)
	if history == nil {
		return indexed
	}
	for _, evalEstimate := range history.Evals {
		if evalEstimate.ID != "" {
			indexed[evalEstimate.ID] = evalEstimate
		}
	}
	return indexed
}

func indexEvalStatuses(run *v1alpha1.Run) map[string]v1alpha1.EvalStatus {
	indexed := make(map[string]v1alpha1.EvalStatus)
	if run == nil {
		return indexed
	}
	for _, evalStatus := range run.Status.Evals {
		indexed[evalStatus.ID] = evalStatus
	}
	return indexed
}

func indexComparisonEvalStatuses(comparison *v1alpha1.Comparison) map[string]v1alpha1.ComparisonEvalStatus {
	indexed := make(map[string]v1alpha1.ComparisonEvalStatus)
	if comparison == nil {
		return indexed
	}
	for _, evalStatus := range comparison.Status.Evals {
		indexed[evalStatus.ID] = evalStatus
	}
	return indexed
}

func collectSuiteUniverse(
	manifest *v1alpha1.Manifest,
	history *HistoryEstimate,
	comparison *v1alpha1.Comparison,
	runs ...*v1alpha1.Run,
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
		for _, id := range collectManifestEvalIDs(manifest) {
			add(id)
		}
	} else {
		if history != nil {
			for _, evalEstimate := range history.Evals {
				add(evalEstimate.ID)
			}
		}
		for _, run := range runs {
			if run != nil && run.Status.Discovery != nil {
				for _, id := range run.Status.Discovery.EvalIDs {
					add(id)
				}
			}
		}
	}
	for _, run := range runs {
		if run != nil {
			for _, evalStatus := range run.Status.Evals {
				add(evalStatus.ID)
			}
		}
	}
	if comparison != nil {
		for _, evalStatus := range comparison.Status.Evals {
			add(evalStatus.ID)
		}
	}
	slices.Sort(ids)
	return ids
}

func collectManifestEvalIDs(manifest *v1alpha1.Manifest) []string {
	if manifest == nil {
		return nil
	}
	seen := make(map[string]bool)
	var ids []string
	add := func(id string) {
		if id == "" || seen[id] {
			return
		}
		seen[id] = true
		ids = append(ids, id)
	}
	for _, evalEntry := range manifest.Evals {
		add(evalEntry.ID)
	}
	for _, evalSet := range manifest.EvalSets {
		for _, evalEntry := range evalSet.Evals {
			add(evalEntry.ID)
		}
	}
	return ids
}

func evalStatusScore(evalStatus v1alpha1.EvalStatus) *float64 {
	if evalStatus.Phase != "" && evalStatus.Phase != v1alpha1.EvalPhaseCompleted {
		return nil
	}
	if evalStatus.SuccessRate != nil {
		value := *evalStatus.SuccessRate
		return &value
	}
	if evalStatus.MeanScore != nil {
		value := *evalStatus.MeanScore
		return &value
	}
	return nil
}

func canonicalOrderWithFallback(present []string) []string {
	seen := make(map[string]bool, len(present))
	for _, name := range present {
		seen[name] = true
	}
	ordered := make([]string, 0, len(present))
	for _, name := range canonicalStratumOrder {
		if seen[name] {
			ordered = append(ordered, name)
			delete(seen, name)
		}
	}
	var extras []string
	for name := range seen {
		extras = append(extras, name)
	}
	slices.Sort(extras)
	ordered = append(ordered, extras...)
	return ordered
}
