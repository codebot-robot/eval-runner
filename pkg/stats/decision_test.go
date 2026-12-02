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

package stats

import (
	"testing"
)

func TestDecideStoppingRuleTableDriven(t *testing.T) {
	tests := []struct {
		name          string
		est           PairedEstimate
		margin        float64
		samplesRun    int
		sampleCap     int
		spent         float64
		budget        float64
		expectedLabel TaskLabel
		expectedStop  bool
	}{
		{
			name: "improved - CI strictly above zero",
			est: PairedEstimate{
				NumPairs:  96,
				MeanDelta: 0.23,
				CI:        Interval{Lower: 0.15, Upper: 0.31},
			},
			margin:        0.05,
			samplesRun:    96,
			sampleCap:     100,
			spent:         4.10,
			budget:        10.0,
			expectedLabel: TaskLabelImproved,
			expectedStop:  true,
		},
		{
			name: "regressed - CI strictly below zero",
			est: PairedEstimate{
				NumPairs:  40,
				MeanDelta: -0.18,
				CI:        Interval{Lower: -0.28, Upper: -0.08},
			},
			margin:        0.05,
			samplesRun:    40,
			sampleCap:     100,
			spent:         2.00,
			budget:        10.0,
			expectedLabel: TaskLabelRegressed,
			expectedStop:  true,
		},
		{
			name: "unchanged - CI entirely within equivalence margin [-0.05, +0.05]",
			est: PairedEstimate{
				NumPairs:  48,
				MeanDelta: 0.01,
				CI:        Interval{Lower: -0.04, Upper: 0.04},
			},
			margin:        0.05,
			samplesRun:    48,
			sampleCap:     100,
			spent:         2.50,
			budget:        10.0,
			expectedLabel: TaskLabelUnchanged,
			expectedStop:  true,
		},
		{
			name: "inconclusive - sample cap reached",
			est: PairedEstimate{
				NumPairs:  50,
				MeanDelta: 0.03,
				CI:        Interval{Lower: -0.08, Upper: 0.14},
			},
			margin:        0.05,
			samplesRun:    50,
			sampleCap:     50,
			spent:         2.50,
			budget:        10.0,
			expectedLabel: TaskLabelInconclusive,
			expectedStop:  true,
		},
		{
			name: "inconclusive - budget reached",
			est: PairedEstimate{
				NumPairs:  40,
				MeanDelta: 0.04,
				CI:        Interval{Lower: -0.06, Upper: 0.14},
			},
			margin:        0.05,
			samplesRun:    40,
			sampleCap:     100,
			spent:         10.00,
			budget:        10.0,
			expectedLabel: TaskLabelInconclusive,
			expectedStop:  true,
		},
		{
			name: "continue - spans zero and outside margin, budget and cap remain",
			est: PairedEstimate{
				NumPairs:  16,
				MeanDelta: 0.12,
				CI:        Interval{Lower: -0.06, Upper: 0.48},
			},
			margin:        0.05,
			samplesRun:    16,
			sampleCap:     100,
			spent:         1.00,
			budget:        10.0,
			expectedLabel: TaskLabelContinue,
			expectedStop:  false,
		},
		{
			name: "continue - n < MinPairsToDecide even with zero-width interval",
			est: PairedEstimate{
				NumPairs:  3,
				MeanDelta: 1.0,
				CI:        Interval{Lower: 1.0, Upper: 1.0},
			},
			margin:        0.05,
			samplesRun:    3,
			sampleCap:     100,
			spent:         0.10,
			budget:        10.0,
			expectedLabel: TaskLabelContinue,
			expectedStop:  false,
		},
		{
			name: "inconclusive - n < MinPairsToDecide but sample cap reached",
			est: PairedEstimate{
				NumPairs:  3,
				MeanDelta: 1.0,
				CI:        Interval{Lower: 1.0, Upper: 1.0},
			},
			margin:        0.05,
			samplesRun:    3,
			sampleCap:     3,
			spent:         0.10,
			budget:        10.0,
			expectedLabel: TaskLabelInconclusive,
			expectedStop:  true,
		},
		{
			name: "continue - zero samples run",
			est: PairedEstimate{
				NumPairs: 0,
			},
			margin:        0.05,
			samplesRun:    0,
			sampleCap:     100,
			spent:         0.0,
			budget:        10.0,
			expectedLabel: TaskLabelContinue,
			expectedStop:  false,
		},
		{
			name: "explicit margin 0 - CI within default 0.05 margin but outside 0 margin reaches sample cap -> inconclusive",
			est: PairedEstimate{
				NumPairs:  20,
				MeanDelta: 0.0,
				CI:        Interval{Lower: -0.02, Upper: 0.02},
			},
			margin:        0.0,
			samplesRun:    20,
			sampleCap:     20,
			spent:         1.00,
			budget:        10.0,
			expectedLabel: TaskLabelInconclusive,
			expectedStop:  true,
		},
		{
			name: "explicit margin 0 - exact zero width CI [0, 0] is unchanged",
			est: PairedEstimate{
				NumPairs:  20,
				MeanDelta: 0.0,
				CI:        Interval{Lower: 0.0, Upper: 0.0},
			},
			margin:        0.0,
			samplesRun:    20,
			sampleCap:     20,
			spent:         1.00,
			budget:        10.0,
			expectedLabel: TaskLabelUnchanged,
			expectedStop:  true,
		},
		{
			name: "negative margin falls back to default margin 0.05 -> unchanged",
			est: PairedEstimate{
				NumPairs:  20,
				MeanDelta: 0.0,
				CI:        Interval{Lower: -0.02, Upper: 0.02},
			},
			margin:        -0.01,
			samplesRun:    20,
			sampleCap:     20,
			spent:         1.00,
			budget:        10.0,
			expectedLabel: TaskLabelUnchanged,
			expectedStop:  true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			dec := Decide(tc.est, tc.margin, tc.samplesRun, tc.sampleCap, tc.spent, tc.budget)
			if dec.Label != tc.expectedLabel {
				t.Errorf("Decide Label = %v, want %v", dec.Label, tc.expectedLabel)
			}
			if dec.Stop != tc.expectedStop {
				t.Errorf("Decide Stop = %v, want %v", dec.Stop, tc.expectedStop)
			}
			if !tc.expectedStop {
				if dec.NextBatchSize <= 0 {
					t.Errorf("Continue decision should suggest NextBatchSize > 0, got %d", dec.NextBatchSize)
				}
				if dec.EstimatedSamples <= 0 {
					t.Errorf("Continue decision should estimate samples needed > 0, got %d", dec.EstimatedSamples)
				}
			}
		})
	}
}

func TestDecide_ExcludesReplayedEstimates(t *testing.T) {
	// Even with an overwhelming positive delta and plenty of pairs, an estimate
	// containing replayed samples must NEVER yield improved/regressed/unchanged/continue.
	cand := make([]SampleScore, 16)
	base := make([]SampleScore, 16)
	for i := range cand {
		id := string(rune('a' + i))
		cand[i] = SampleScore{ID: id, Score: 1.0, Replayed: true}
		base[i] = SampleScore{ID: id, Score: 0.0}
	}

	est := ComparePaired(cand, base, 0.95)
	if !est.ContainsReplayed {
		t.Fatalf("expected ComparePaired to set ContainsReplayed=true when candidate samples are replayed")
	}

	dec := Decide(est, 0.05, 16, 64, 0.5, 10.0)
	if dec.Label != TaskLabelInconclusive || !dec.Stop {
		t.Fatalf("expected replayed estimate to be rejected as non-gating inconclusive stop, got label=%q stop=%v reason=%q",
			dec.Label, dec.Stop, dec.Reason)
	}

	// Same check when baseline samples are marked replayed (e.g. regression signal).
	candLive := make([]SampleScore, 16)
	baseReplay := make([]SampleScore, 16)
	for i := range candLive {
		id := string(rune('a' + i))
		candLive[i] = SampleScore{ID: id, Score: 0.0}
		baseReplay[i] = SampleScore{ID: id, Score: 1.0, Replayed: true}
	}
	estBaseReplay := ComparePaired(candLive, baseReplay, 0.95)
	if !estBaseReplay.ContainsReplayed {
		t.Fatalf("expected ComparePaired to set ContainsReplayed=true when baseline samples are replayed")
	}
	decBaseReplay := Decide(estBaseReplay, 0.05, 16, 64, 0.5, 10.0)
	if decBaseReplay.Label != TaskLabelInconclusive || !decBaseReplay.Stop {
		t.Fatalf("expected baseline-replayed estimate to be rejected as inconclusive stop, got %+v", decBaseReplay)
	}

	// FilterLiveSamples strips replayed samples while keeping live samples intact.
	mixed := []SampleScore{
		{ID: "1", Score: 1.0, Replayed: false},
		{ID: "2", Score: 0.0, Replayed: true},
		{ID: "3", Score: 1.0, Replayed: false},
	}
	liveOnly := FilterLiveSamples(mixed)
	if len(liveOnly) != 2 || liveOnly[0].ID != "1" || liveOnly[1].ID != "3" {
		t.Fatalf("unexpected FilterLiveSamples output: %+v", liveOnly)
	}
}
