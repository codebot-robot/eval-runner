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

package artifacts

import (
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

const (
	// DefaultHarborScorer is the default Inspect scorer name used for Harbor
	// reward.txt files and reward.json payloads using the "reward" key.
	DefaultHarborScorer = "reward"

	harborInspectLogVersion = 2
)

// HarborReward holds the parsed outcome of a Harbor verifier reward.json or reward.txt file.
type HarborReward struct {
	// PrimaryScorer is the metric name used as the primary scorer (typically "reward").
	PrimaryScorer string
	// Score is the primary reward value in [0, 1].
	Score float64
	// Metrics holds all finite numeric metrics recorded by the verifier,
	// including PrimaryScorer.
	Metrics map[string]float64
}

// ParseHarborRewardText parses a Harbor verifier reward.txt payload containing
// a single scalar score in [0, 1].
func ParseHarborRewardText(data []byte) (*HarborReward, error) {
	trimmed := strings.TrimSpace(string(data))
	if trimmed == "" {
		return nil, fmt.Errorf("empty reward.txt")
	}

	score, err := strconv.ParseFloat(trimmed, 64)
	if err != nil || math.IsNaN(score) || math.IsInf(score, 0) {
		return nil, fmt.Errorf("invalid numeric reward in reward.txt: %q", trimmed)
	}
	if err := validateHarborRewardRange(DefaultHarborScorer, score); err != nil {
		return nil, err
	}

	return &HarborReward{
		PrimaryScorer: DefaultHarborScorer,
		Score:         score,
		Metrics: map[string]float64{
			DefaultHarborScorer: score,
		},
	}, nil
}

// ParseHarborRewardJSON parses a Harbor verifier reward.json payload.
// It supports a JSON object mapping metric names to numeric values (preferring
// the "reward" key, then a single-key object, then "score", then the mean of
// all metrics when all are in [0, 1]) as well as a bare JSON number in [0, 1].
func ParseHarborRewardJSON(data []byte) (*HarborReward, error) {
	if len(strings.TrimSpace(string(data))) == 0 {
		return nil, fmt.Errorf("empty reward.json")
	}

	var raw any
	if err := json.Unmarshal(data, &raw); err != nil {
		return nil, fmt.Errorf("invalid reward.json: %w", err)
	}

	switch value := raw.(type) {
	case float64:
		if err := validateHarborRewardRange(DefaultHarborScorer, value); err != nil {
			return nil, err
		}
		return &HarborReward{
			PrimaryScorer: DefaultHarborScorer,
			Score:         value,
			Metrics: map[string]float64{
				DefaultHarborScorer: value,
			},
		}, nil

	case map[string]any:
		return parseHarborRewardObject(value)

	default:
		return nil, fmt.Errorf("reward.json must be a JSON object or number")
	}
}

func parseHarborRewardObject(object map[string]any) (*HarborReward, error) {
	if len(object) == 0 {
		return nil, fmt.Errorf("empty reward.json object")
	}

	metrics := make(map[string]float64, len(object))
	for key, rawValue := range object {
		if numericValue, ok := harborJSONFloat(rawValue); ok {
			metrics[key] = numericValue
		}
	}

	if rawReward, exists := object[DefaultHarborScorer]; exists {
		score, ok := harborJSONFloat(rawReward)
		if !ok {
			return nil, fmt.Errorf("reward.json %q field must be a finite number", DefaultHarborScorer)
		}
		if err := validateHarborRewardRange(DefaultHarborScorer, score); err != nil {
			return nil, err
		}
		return &HarborReward{
			PrimaryScorer: DefaultHarborScorer,
			Score:         score,
			Metrics:       metrics,
		}, nil
	}

	if len(object) == 1 {
		for key, rawValue := range object {
			score, ok := harborJSONFloat(rawValue)
			if !ok {
				return nil, fmt.Errorf("reward.json %q field must be a finite number", key)
			}
			if err := validateHarborRewardRange(key, score); err != nil {
				return nil, err
			}
			scorer := strings.TrimSpace(key)
			if scorer == "" {
				scorer = DefaultHarborScorer
			}
			return &HarborReward{
				PrimaryScorer: scorer,
				Score:         score,
				Metrics: map[string]float64{
					scorer: score,
				},
			}, nil
		}
	}

	if rawScore, exists := object["score"]; exists {
		score, ok := harborJSONFloat(rawScore)
		if !ok {
			return nil, fmt.Errorf("reward.json %q field must be a finite number", "score")
		}
		if err := validateHarborRewardRange("score", score); err != nil {
			return nil, err
		}
		return &HarborReward{
			PrimaryScorer: "score",
			Score:         score,
			Metrics:       metrics,
		}, nil
	}

	if len(metrics) == 0 {
		return nil, fmt.Errorf("reward.json contains no numeric reward")
	}

	if len(metrics) == 1 {
		for key, score := range metrics {
			if err := validateHarborRewardRange(key, score); err != nil {
				return nil, err
			}
			scorer := strings.TrimSpace(key)
			if scorer == "" {
				scorer = DefaultHarborScorer
			}
			return &HarborReward{
				PrimaryScorer: scorer,
				Score:         score,
				Metrics: map[string]float64{
					scorer: score,
				},
			}, nil
		}
	}

	keys := make([]string, 0, len(metrics))
	for key := range metrics {
		keys = append(keys, key)
	}
	sort.Strings(keys)

	var sum float64
	for _, key := range keys {
		score := metrics[key]
		if err := validateHarborRewardRange(key, score); err != nil {
			return nil, fmt.Errorf("reward.json has multiple metrics without a %q key and %w", DefaultHarborScorer, err)
		}
		sum += score
	}
	meanScore := sum / float64(len(keys))
	metrics[DefaultHarborScorer] = meanScore

	return &HarborReward{
		PrimaryScorer: DefaultHarborScorer,
		Score:         meanScore,
		Metrics:       metrics,
	}, nil
}

func harborJSONFloat(raw any) (float64, bool) {
	value, ok := raw.(float64)
	if !ok || math.IsNaN(value) || math.IsInf(value, 0) {
		return 0, false
	}
	return value, true
}

func validateHarborRewardRange(name string, score float64) error {
	if math.IsNaN(score) || math.IsInf(score, 0) {
		return fmt.Errorf("reward %q is not a finite number", name)
	}
	if score < 0.0 || score > 1.0 {
		return fmt.Errorf("reward %q score %g out of range [0, 1]", name, score)
	}
	return nil
}

// HarborRewardToInspectLog normalizes a parsed HarborReward into an Inspect AI
// JSON v2 document so downstream result aggregation, agent trajectory enrichment,
// comparisons, and UI views consume Harbor verifier outputs uniformly.
func HarborRewardToInspectLog(reward *HarborReward, evalID string, model string) ([]byte, error) {
	if reward == nil {
		return nil, fmt.Errorf("harbor reward is nil")
	}

	primaryScorer := strings.TrimSpace(reward.PrimaryScorer)
	if primaryScorer == "" {
		primaryScorer = DefaultHarborScorer
	}
	if err := validateHarborRewardRange(primaryScorer, reward.Score); err != nil {
		return nil, err
	}

	sampleID := strings.TrimSpace(evalID)
	if sampleID == "" {
		sampleID = DefaultHarborScorer
	}

	scores := make(map[string]InspectSampleScore, len(reward.Metrics)+1)
	extraKeys := make([]string, 0, len(reward.Metrics))
	for key, val := range reward.Metrics {
		trimmedKey := strings.TrimSpace(key)
		if trimmedKey == "" || math.IsNaN(val) || math.IsInf(val, 0) {
			continue
		}
		scores[trimmedKey] = InspectSampleScore{Value: val}
		if trimmedKey != primaryScorer {
			extraKeys = append(extraKeys, trimmedKey)
		}
	}
	scores[primaryScorer] = InspectSampleScore{Value: reward.Score}
	sort.Strings(extraKeys)

	evalScorers := make([]InspectScorer, 0, len(extraKeys)+1)
	evalScorers = append(evalScorers, InspectScorer{Name: primaryScorer})
	for _, key := range extraKeys {
		evalScorers = append(evalScorers, InspectScorer{Name: key})
	}

	inspectLog := InspectLog{
		Version: harborInspectLogVersion,
		Status:  "success",
		Eval: InspectEval{
			Task:    evalID,
			Model:   model,
			Scorers: evalScorers,
			Dataset: map[string]any{"samples": 1},
		},
		Samples: []InspectSample{
			{
				ID:     sampleID,
				Epoch:  1,
				Scores: scores,
			},
		},
		Results: &InspectResults{
			TotalSamples:     1,
			CompletedSamples: 1,
			Scores: []InspectScoreSummary{
				{
					Name:          primaryScorer,
					Scorer:        primaryScorer,
					ScoredSamples: 1,
					Metrics: map[string]InspectMetric{
						"accuracy": {
							Name:  "accuracy",
							Value: reward.Score,
						},
					},
				},
			},
		},
	}

	return json.Marshal(inspectLog)
}
