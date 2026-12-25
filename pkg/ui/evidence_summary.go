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
	"fmt"
	"slices"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

// ComparisonEvidenceEval spotlights one targeted, new, or changed eval in the PR Evidence Summary.
type ComparisonEvidenceEval struct {
	ComparisonEvalRow
	Reasons              []string `json:"reasons,omitempty"`
	Latency              string   `json:"latency,omitempty"`
	BaseRatePercent      string   `json:"-"`
	CandidateRatePercent string   `json:"-"`
}

// RegressionSweepSummary summarizes the regression sweep across paired evals in plain language.
type RegressionSweepSummary struct {
	Status            string `json:"status"`
	ChipClass         string `json:"-"`
	Summary           string `json:"summary"`
	PairedEvals       int    `json:"pairedEvals"`
	RegressedCount    int    `json:"regressedCount"`
	ImprovedCount     int    `json:"improvedCount"`
	UnchangedCount    int    `json:"unchangedCount"`
	InconclusiveCount int    `json:"inconclusiveCount"`
	RunningCount      int    `json:"runningCount,omitempty"`
}

// ComparisonEvidenceSummary distills a comparison around targeted/new/changed evals,
// regression sweep status, and overall quality/efficiency deltas.
type ComparisonEvidenceSummary struct {
	Headline           string                   `json:"headline"`
	HeadlineChip       string                   `json:"-"`
	TargetedEvals      []ComparisonEvidenceEval `json:"targetedEvals,omitempty"`
	RedToGreenCount    int                      `json:"redToGreenCount,omitempty"`
	NewEvalsCount      int                      `json:"newEvalsCount,omitempty"`
	NewEvalsPassed     int                      `json:"newEvalsPassed,omitempty"`
	UnrunNewEvalsCount int                      `json:"unrunNewEvalsCount,omitempty"`
	MatchedEvalsCount  int                      `json:"matchedEvalsCount,omitempty"`
	RegressionSweep    RegressionSweepSummary   `json:"regressionSweep"`
	Deltas             RunDeltas                `json:"deltas"`
}

func evidenceReasonChipClass(reason string) string {
	return cmp.Or(map[string]string{"regressed": "bad", "failed": "bad", "Red → Green": "good", "partial": "warn", "improved": "good", "new": "indigo"}[reason], "neutral")
}

func buildComparisonEvidenceSummary(view *ComparisonDetailView) *ComparisonEvidenceSummary {
	if view == nil || (len(view.Evals) == 0 && len(view.UnrunNewEvals) == 0) {
		return nil
	}

	var targeted []ComparisonEvidenceEval
	var sweep RegressionSweepSummary
	var redToGreenCount, newCount, newPassed, newFailed, newRunning, matchedCount int

	for _, row := range view.Evals {
		if row.CandidateOnly && !row.ZeroOverlap {
			newCount++
			switch {
			case row.StatusClass == "pending":
				newRunning++
			case row.CandidateOutcome == stats.CandidateOnlyOutcomeFailed || row.CandidateOutcome == stats.CandidateOnlyOutcomePartial || row.StatusClass == "bad":
				newFailed++
			case row.CandidateOutcome == stats.CandidateOnlyOutcomePassed:
				newPassed++
			case row.CandidateOutcome == stats.CandidateOnlyOutcomeNone && row.CandidateRateValue != nil:
				if *row.CandidateRateValue >= 1.0-1e-9 {
					newPassed++
				} else {
					newFailed++
				}
			}
		} else if !row.CandidateOnly && row.Label != string(v1alpha1.ComparisonEvalLabelSkipped) {
			sweep.PairedEvals++
			switch row.Label {
			case string(v1alpha1.ComparisonEvalLabelRegressed):
				sweep.RegressedCount++
			case string(v1alpha1.ComparisonEvalLabelImproved):
				sweep.ImprovedCount++
			case string(v1alpha1.ComparisonEvalLabelUnchanged):
				sweep.UnchangedCount++
			case string(v1alpha1.ComparisonEvalLabelInconclusive):
				sweep.InconclusiveCount++
			default:
				sweep.RunningCount++
			}
		}

		isRedToGreen := row.RedToGreen && !row.CandidateOnly &&
			row.Label != string(v1alpha1.ComparisonEvalLabelSkipped) &&
			row.Label != string(v1alpha1.ComparisonEvalLabelRunning) &&
			row.StatusClass != "pending"

		var reasons []string
		if row.Label == string(v1alpha1.ComparisonEvalLabelRegressed) {
			reasons = append(reasons, "regressed")
		}
		if row.CandidateOnly {
			if row.ZeroOverlap {
				switch row.CandidateOutcome {
				case stats.CandidateOnlyOutcomeFailed:
					reasons = append(reasons, "failed")
				case stats.CandidateOnlyOutcomePartial:
					reasons = append(reasons, "partial")
				}
			} else {
				reasons = append(reasons, "new")
			}
		}
		if isRedToGreen {
			redToGreenCount++
			reasons = append(reasons, "Red → Green")
		} else if row.Label == string(v1alpha1.ComparisonEvalLabelImproved) {
			reasons = append(reasons, "improved")
		}
		if row.Affinity == v1alpha1.ComparisonEvalAffinityMatched {
			matchedCount++
			reasons = append(reasons, "matched")
		}
		if len(reasons) > 0 {
			evidenceEval := ComparisonEvidenceEval{
				ComparisonEvalRow: row,
				Reasons:           reasons,
				Latency:           cmp.Or(row.CandLatencyStr, row.LatencyStr),
			}
			evidenceEval.RedToGreen = isRedToGreen
			if isRedToGreen {
				if row.BaseRateValue != nil {
					evidenceEval.BaseRatePercent = formatScorePercentWhole(*row.BaseRateValue)
				}
				if row.CandidateRateValue != nil {
					evidenceEval.CandidateRatePercent = formatScorePercentWhole(*row.CandidateRateValue)
				}
			}
			targeted = append(targeted, evidenceEval)
		}
	}

	sortEvidenceEvals(targeted)
	isRunning := sweep.RunningCount > 0 || newRunning > 0 ||
		view.Phase == v1alpha1.ComparisonPhaseRunning || view.Verdict == v1alpha1.ComparisonVerdictRunning
	populateRegressionSweep(&sweep, isRunning)
	effectiveVerdict := view.Verdict
	if view.SelectedEvalSet != "" && effectiveVerdict == v1alpha1.ComparisonVerdictImproved && sweep.ImprovedCount == 0 {
		effectiveVerdict = ""
	}
	headline, headlineChip := evidenceHeadline(effectiveVerdict, sweep, view.CandidateSummary, redToGreenCount, newCount, newPassed, newFailed, len(view.UnrunNewEvals), isRunning)

	return &ComparisonEvidenceSummary{
		Headline:           headline,
		HeadlineChip:       headlineChip,
		TargetedEvals:      targeted,
		RedToGreenCount:    redToGreenCount,
		NewEvalsCount:      newCount,
		NewEvalsPassed:     newPassed,
		UnrunNewEvalsCount: len(view.UnrunNewEvals),
		MatchedEvalsCount:  matchedCount,
		RegressionSweep:    sweep,
		Deltas:             view.Deltas,
	}
}

var evidenceBucketOrder = map[string]int{"regressed": 0, "failed": 0, "Red → Green": 1, "partial": 2, "new": 2, "improved": 3, "matched": 4}

func sortEvidenceEvals(evals []ComparisonEvidenceEval) {
	newRank := func(eval ComparisonEvidenceEval) int {
		switch {
		case eval.StatusClass == "bad":
			return 0
		case eval.CandidateRateValue != nil && *eval.CandidateRateValue < 1.0-1e-9:
			return 1
		case eval.StatusClass == "pending":
			return 2
		default:
			return 3
		}
	}
	slices.SortFunc(evals, func(left, right ComparisonEvidenceEval) int {
		bucketLeft, bucketRight := evidenceBucketOrder[left.Reasons[0]], evidenceBucketOrder[right.Reasons[0]]
		if order := cmp.Compare(bucketLeft, bucketRight); order != 0 {
			return order
		}
		switch bucketLeft {
		case 0:
			if left.DeltaValue != nil && right.DeltaValue != nil && *left.DeltaValue != *right.DeltaValue {
				return cmp.Compare(*left.DeltaValue, *right.DeltaValue)
			}
		case 1, 3:
			if left.DeltaValue != nil && right.DeltaValue != nil && *left.DeltaValue != *right.DeltaValue {
				return cmp.Compare(*right.DeltaValue, *left.DeltaValue)
			}
		case 2:
			if order := cmp.Compare(newRank(left), newRank(right)); order != 0 {
				return order
			}
		}
		return cmp.Compare(left.ID, right.ID)
	})
}

func populateRegressionSweep(sweep *RegressionSweepSummary, isRunning bool) {
	pairedText := pluralCount(sweep.PairedEvals, "paired eval", "paired evals")
	switch {
	case sweep.RegressedCount > 0:
		sweep.Status, sweep.ChipClass = "regressions_detected", "bad"
		sweep.Summary = fmt.Sprintf("%s detected across %s", pluralCount(sweep.RegressedCount, "regression", "regressions"), pairedText)
	case isRunning && sweep.PairedEvals == 0:
		sweep.Status, sweep.ChipClass, sweep.Summary = "running", "pending", "Comparison in progress; no paired eval results yet"
	case isRunning && sweep.RunningCount > 0:
		sweep.Status, sweep.ChipClass = "running", "pending"
		sweep.Summary = fmt.Sprintf("0 regressions so far across %s (%d still running)", pairedText, sweep.RunningCount)
	case isRunning:
		sweep.Status, sweep.ChipClass = "running", "pending"
		sweep.Summary = fmt.Sprintf("0 regressions so far across %s (comparison still running)", pairedText)
	case sweep.PairedEvals == 0:
		sweep.Status, sweep.ChipClass, sweep.Summary = "no_paired_evals", "neutral", "No paired baseline evals in this comparison"
	default:
		sweep.Status, sweep.ChipClass = "no_regressions", "neutral"
		if sweep.InconclusiveCount == 0 {
			sweep.ChipClass = "good"
		}
		suffix := ""
		if sweep.ImprovedCount > 0 {
			suffix = fmt.Sprintf(" (%d improved)", sweep.ImprovedCount)
		}
		switch {
		case sweep.UnchangedCount > 0 && sweep.InconclusiveCount > 0:
			sweep.Summary = fmt.Sprintf("0 regressions detected across %s%s", pluralCount(sweep.UnchangedCount+sweep.InconclusiveCount, "unchanged/inconclusive eval", "unchanged/inconclusive evals"), suffix)
		case sweep.InconclusiveCount > 0:
			sweep.Summary = fmt.Sprintf("0 regressions detected across %s%s", pluralCount(sweep.InconclusiveCount, "inconclusive eval", "inconclusive evals"), suffix)
		case sweep.UnchangedCount > 0:
			sweep.Summary = fmt.Sprintf("0 regressions across %s%s", pluralCount(sweep.UnchangedCount, "unchanged eval", "unchanged evals"), suffix)
		default:
			sweep.Summary = fmt.Sprintf("0 regressions across %s%s", pairedText, suffix)
		}
	}
}

func evidenceHeadline(verdict v1alpha1.ComparisonVerdict, sweep RegressionSweepSummary, candidateSummary *CandidateRunSummary, redToGreenCount, newCount, newPassed, newFailed, unrunNew int, isRunning bool) (string, string) {
	switch {
	case sweep.RegressedCount > 0:
		return fmt.Sprintf("%s detected", pluralCount(sweep.RegressedCount, "regression", "regressions")), "bad"
	case isRunning:
		return "In progress", "pending"
	case newFailed > 0:
		return "New eval failures", "bad"
	case candidateSummary != nil && (candidateSummary.Failed > 0 || candidateSummary.Partial > 0):
		return "Candidate eval failures", "bad"
	case redToGreenCount > 0 && sweep.PairedEvals > redToGreenCount:
		return fmt.Sprintf("%s · no regressions detected", pluralCount(redToGreenCount, "Red → Green win", "Red → Green wins")), "good"
	case redToGreenCount > 0:
		return pluralCount(redToGreenCount, "Red → Green win", "Red → Green wins"), "good"
	case verdict == v1alpha1.ComparisonVerdictImproved:
		return "Improved", "good"
	case newCount > 0 && newPassed == newCount && unrunNew == 0 && sweep.PairedEvals > 0:
		return "New evals passed · no regressions detected", "good"
	case newCount > 0 && newPassed == newCount && unrunNew == 0:
		return "New evals passed", "good"
	case candidateSummary != nil && candidateSummary.Passed == candidateSummary.Total && unrunNew == 0:
		return "Candidate evals passed", "good"
	case sweep.PairedEvals > 0 && sweep.InconclusiveCount == 0:
		return "No regressions", "good"
	case sweep.PairedEvals > 0:
		return "No regressions detected", "neutral"
	case newCount > 0:
		return "New evals recorded", "neutral"
	case candidateSummary != nil:
		return "Candidate results recorded", "neutral"
	default:
		return "Summary", "neutral"
	}
}

func pluralCount(count int, singular, plural string) string {
	if count == 1 {
		return "1 " + singular
	}
	return fmt.Sprintf("%d %s", count, plural)
}
