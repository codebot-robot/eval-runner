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

package scheduler

import (
	"cmp"
	"fmt"
	"math"
	"slices"

	"github.com/gke-labs/eval-runner/pkg/stats"
)

var wilsonZ = stats.NormalQuantile((1.0 + stats.DefaultConfidence) / 2.0)

// ActionKind identifies the type of candidate action to score.
type ActionKind string

const (
	ActionEval     ActionKind = "eval"
	ActionPrebuild ActionKind = "prebuild"
)

// WorkOrigin identifies why an action is requested and supplies its default
// soft urgency weight on the shared continuous ROI scale.
type WorkOrigin string

const (
	OriginPullRequestMatched   WorkOrigin = "pull-request-matched"
	OriginPullRequest          WorkOrigin = "pull-request"
	OriginPullRequestUnmatched WorkOrigin = "pull-request-unmatched"
	OriginBranchHead           WorkOrigin = "branch-head"
	OriginPullRequestBackfill  WorkOrigin = "pull-request-backfill"
	OriginBranchTopUp          WorkOrigin = "branch-top-up"
)

var originWeights = map[WorkOrigin]float64{
	OriginPullRequestMatched:   4.0,
	OriginPullRequest:          2.0,
	OriginPullRequestUnmatched: 1.2,
	OriginBranchHead:           1.0,
	OriginPullRequestBackfill:  0.6,
	OriginBranchTopUp:          0.5,
}

// Action describes a candidate unit of work evaluated by Score and Rank.
type Action struct {
	ID              string
	Kind            ActionKind
	Origin          WorkOrigin
	UrgencyWeight   float64
	ExistingSamples int
	// PriorSamples is the continuous effective prior count, not counted against SampleCap.
	PriorSamples      float64
	AdditionalSamples int
	SampleCap         int
	// ObservedRate is the observed rate in [0, 1]; pointer so 0.0 is distinct from unset.
	ObservedRate *float64
	// CurrentUncertainty is an explicit CI half-width overriding Wilson derivation from ObservedRate.
	CurrentUncertainty float64
	// TargetCIHalfWidth is the zero-ROI stopping threshold for current uncertainty.
	TargetCIHalfWidth float64
	ExecutionCost     float64
	SetupCost         float64
	WarmSandbox       bool
	Superseded        bool
	Decided           bool
	Unlocked          []Action
}

// ScoredAction pairs an Action with its value, marginal cost, ROI, and reason.
type ScoredAction struct {
	Action       Action
	Value        float64
	MarginalCost float64
	ROI          float64
	Reason       string
}

// Result separates positive-ROI ranked actions from zero-ROI or invalid actions.
type Result struct {
	Ranked  []ScoredAction
	Skipped []ScoredAction
}

// Rank scores actions and returns positive-ROI actions highest ROI first,
// alongside skipped non-positive or invalid actions with concise reasons.
func Rank(actions []Action) Result {
	var result Result
	for _, action := range actions {
		if scored := Score(action); scored.ROI > 0 {
			result.Ranked = append(result.Ranked, scored)
		} else {
			result.Skipped = append(result.Skipped, scored)
		}
	}
	slices.SortStableFunc(result.Ranked, func(left, right ScoredAction) int {
		if order := cmp.Compare(right.ROI, left.ROI); order != 0 {
			return order
		}
		if order := cmp.Compare(left.MarginalCost, right.MarginalCost); order != 0 {
			return order
		}
		return cmp.Compare(left.Action.ID, right.Action.ID)
	})
	slices.SortStableFunc(result.Skipped, func(left, right ScoredAction) int {
		return cmp.Compare(left.Action.ID, right.Action.ID)
	})
	return result
}

// Score computes expected value, marginal cost, and ROI for a single action.
func Score(action Action) ScoredAction {
	if action.Superseded {
		return ScoredAction{Action: action, Reason: "superseded"}
	}
	if action.Decided {
		return ScoredAction{Action: action, Reason: "already decided"}
	}
	if !isFinite(action.ExecutionCost) || action.ExecutionCost <= 0 {
		return ScoredAction{Action: action, Reason: "invalid execution cost"}
	}
	if !isFinite(action.SetupCost) || action.SetupCost < 0 {
		return ScoredAction{Action: action, Reason: "invalid setup cost"}
	}
	if !isFinite(action.UrgencyWeight) || action.UrgencyWeight < 0 {
		return ScoredAction{Action: action, Reason: "invalid urgency weight"}
	}

	marginalCost := action.ExecutionCost
	if !action.WarmSandbox {
		marginalCost += action.SetupCost
	}
	if !isFinite(marginalCost) || marginalCost <= 0 {
		return ScoredAction{Action: action, Reason: "invalid marginal cost"}
	}

	switch action.Kind {
	case "", ActionEval:
		return scoreEval(action, marginalCost)
	case ActionPrebuild:
		return scorePrebuild(action, marginalCost)
	default:
		return ScoredAction{Action: action, Reason: "unknown action kind"}
	}
}

func scoreEval(action Action, marginalCost float64) ScoredAction {
	if action.ExistingSamples < 0 || action.AdditionalSamples < 0 || action.SampleCap < 0 {
		return ScoredAction{Action: action, Reason: "invalid sample count"}
	}
	if !isFinite(action.PriorSamples) || action.PriorSamples < 0 {
		return ScoredAction{Action: action, Reason: "invalid prior sample count"}
	}
	if action.ObservedRate != nil && (!isFinite(*action.ObservedRate) || *action.ObservedRate < 0 || *action.ObservedRate > 1) {
		return ScoredAction{Action: action, Reason: "invalid observed rate"}
	}
	if !isFinite(action.CurrentUncertainty) || action.CurrentUncertainty < 0 || action.CurrentUncertainty > 1 {
		return ScoredAction{Action: action, Reason: "invalid current uncertainty"}
	}
	if !isFinite(action.TargetCIHalfWidth) || action.TargetCIHalfWidth < 0 || action.TargetCIHalfWidth > 1 {
		return ScoredAction{Action: action, Reason: "invalid target CI half-width"}
	}
	if action.SampleCap > 0 && action.ExistingSamples >= action.SampleCap {
		return ScoredAction{Action: action, Reason: "sample cap reached"}
	}

	origin := action.Origin
	if origin == "" {
		origin = OriginBranchHead
	}
	weight := action.UrgencyWeight
	if weight == 0 {
		var ok bool
		if weight, ok = originWeights[origin]; !ok {
			return ScoredAction{Action: action, Reason: "unknown work origin"}
		}
	}

	additional := max(action.AdditionalSamples, 1)
	if action.SampleCap > 0 {
		additional = min(additional, action.SampleCap-action.ExistingSamples)
	}

	effectiveSamples := float64(action.ExistingSamples) + action.PriorSamples
	maxUncertainty := wilsonHalfWidth(0.5, effectiveSamples)
	currentUncertainty := maxUncertainty
	hasUncertainty := false
	if action.CurrentUncertainty > 0 {
		currentUncertainty = action.CurrentUncertainty
		hasUncertainty = true
	} else if action.ObservedRate != nil {
		currentUncertainty = wilsonHalfWidth(*action.ObservedRate, effectiveSamples)
		hasUncertainty = true
	}

	if action.TargetCIHalfWidth > 0 && currentUncertainty <= action.TargetCIHalfWidth {
		return ScoredAction{
			Action: action,
			Reason: fmt.Sprintf("target CI half-width reached (%.3f <= %.3f)", currentUncertainty, action.TargetCIHalfWidth),
		}
	}

	// Diminishing uncertainty reduction consistent with 1/sqrt(n), scaled by
	// remaining uncertainty relative to worst-case p=0.5 Wilson uncertainty.
	gain := 1/math.Sqrt(effectiveSamples+1) - 1/math.Sqrt(effectiveSamples+float64(additional)+1)
	if hasUncertainty && maxUncertainty > 0 {
		gain *= currentUncertainty / maxUncertainty
	}
	value := weight * gain
	roi := value / marginalCost
	if !isFinite(value) || !isFinite(roi) || roi <= 0 {
		return ScoredAction{Action: action, Reason: "non-positive ROI"}
	}

	context := fmt.Sprintf("n=%d+%d", action.ExistingSamples, additional)
	if action.PriorSamples > 0 {
		context += fmt.Sprintf(", prior=%g", action.PriorSamples)
	}
	if hasUncertainty {
		context += fmt.Sprintf(", ci=%.3f", currentUncertainty)
	}
	if action.WarmSandbox {
		context = "warm, " + context
	} else if action.SetupCost > 0 {
		context = "cold, " + context
	}
	return ScoredAction{
		Action:       action,
		Value:        value,
		MarginalCost: marginalCost,
		ROI:          roi,
		Reason:       fmt.Sprintf("%s eval (%s): value=%.3f cost=%.2f roi=%.4f", origin, context, value, marginalCost, roi),
	}
}

func scorePrebuild(action Action, prebuildCost float64) ScoredAction {
	var eligible []ScoredAction
	for _, unlocked := range action.Unlocked {
		if scored := Score(unlocked); scored.ROI > 0 {
			eligible = append(eligible, scored)
		}
	}
	if len(eligible) == 0 {
		return ScoredAction{Action: action, Reason: "no positive-value work unlocked"}
	}
	slices.SortStableFunc(eligible, func(left, right ScoredAction) int {
		return cmp.Compare(right.ROI, left.ROI)
	})

	// Maximize unlocked value divided by prebuild plus unlocked cost over prefixes
	// ordered by individual ROI so low-value dependents never dilute high-value ones.
	bestValue, bestCost, bestROI, bestCount := 0.0, prebuildCost, 0.0, 0
	cumulativeValue, cumulativeCost := 0.0, prebuildCost
	for i, item := range eligible {
		cumulativeValue += item.Value
		cumulativeCost += item.MarginalCost
		if candidateROI := cumulativeValue / cumulativeCost; isFinite(candidateROI) && candidateROI > bestROI {
			bestValue, bestCost, bestROI, bestCount = cumulativeValue, cumulativeCost, candidateROI, i+1
		}
	}
	if bestROI <= 0 {
		return ScoredAction{Action: action, Reason: "no positive-value work unlocked"}
	}
	return ScoredAction{
		Action:       action,
		Value:        bestValue,
		MarginalCost: bestCost,
		ROI:          bestROI,
		Reason:       fmt.Sprintf("prebuild unlocking %d/%d actions: value=%.3f cost=%.2f roi=%.4f", bestCount, len(action.Unlocked), bestValue, bestCost, bestROI),
	}
}

func wilsonHalfWidth(rate, effectiveSamples float64) float64 {
	if effectiveSamples <= 0 {
		return 0.5
	}
	if rate > 0.5 {
		rate = 1.0 - rate
	}
	zSquared := wilsonZ * wilsonZ
	denominator := effectiveSamples + zSquared
	center := (effectiveSamples*rate + zSquared/2.0) / denominator
	margin := (wilsonZ / denominator) * math.Sqrt(effectiveSamples*rate*(1.0-rate)+zSquared/4.0)
	lower := math.Max(0.0, center-margin)
	upper := math.Min(1.0, center+margin)
	return (upper - lower) / 2.0
}

func isFinite(value float64) bool {
	return !math.IsNaN(value) && !math.IsInf(value, 0)
}
