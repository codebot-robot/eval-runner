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
	"math"
	"strings"
	"testing"
	"time"

	"github.com/gke-labs/eval-runner/api/v1alpha1"
	"github.com/gke-labs/eval-runner/pkg/stats"
)

func TestChartTimeScalingAndTooltips(t *testing.T) {
	t0 := time.Date(2026, 10, 20, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(10 * time.Minute)
	t2 := t0.Add(12 * time.Hour)

	commits := []CommitEntry{
		{SHA: "1111111aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", CommitTime: t0},
		{SHA: "2222222bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb", CommitTime: t1},
		{SHA: "3333333ccccccccccccccccccccccccccccccccc", CommitTime: t2},
	}

	obs := []EvalObservation{
		{CommitSHA: commits[0].SHA, CommitTime: t0, Model: "gemini-2.5-pro", Samples: 20, Successes: 12, Est: stats.PooledWilsonFromTotals(12, 20, 0.95)},
		{CommitSHA: commits[1].SHA, CommitTime: t1, Model: "gemini-2.5-pro", Samples: 20, Successes: 14, Est: stats.PooledWilsonFromTotals(14, 20, 0.95)},
		{CommitSHA: commits[2].SHA, CommitTime: t2, Model: "gemini-2.5-pro", Samples: 20, Successes: 18, Est: stats.PooledWilsonFromTotals(18, 20, 0.95)},
	}

	t.Run("UnequalCommitTimeSpacingAcrossBuilders", func(t *testing.T) {
		// 10m out of 12h (720m): 60 + (10/720)*520 = 67.2
		wantMidX := 67.2
		lines := LinesPerDimension(obs, DimensionModel, commits)
		suiteSVG := BuildRepoSuiteChartSVG(lines, obs, commits, DimensionModel)

		if len(suiteSVG.Circles) != 3 || len(suiteSVG.Ticks) != 3 {
			t.Fatalf("got %d circles and %d ticks, want 3 each", len(suiteSVG.Circles), len(suiteSVG.Ticks))
		}
		if suiteSVG.Circles[0].CX != 60.0 || suiteSVG.Circles[1].CX != wantMidX || suiteSVG.Circles[2].CX != 580.0 {
			t.Errorf("suite chart circle CX = [%v, %v, %v], want [60, %v, 580]",
				suiteSVG.Circles[0].CX, suiteSVG.Circles[1].CX, suiteSVG.Circles[2].CX, wantMidX)
		}
		if suiteSVG.Ticks[1].X1 != wantMidX {
			t.Errorf("suite chart middle tick X1 = %v, want %v", suiteSVG.Ticks[1].X1, wantMidX)
		}
		if len(suiteSVG.Polygons) != 1 || !strings.Contains(suiteSVG.Polygons[0], "67.2,") {
			t.Errorf("expected CI polygon to contain time-scaled vertex 67.2, got %v", suiteSVG.Polygons)
		}
		if len(suiteSVG.XAxisTicks) != 3 || suiteSVG.XAxisTicks[0].Text != "Oct 20 01:00 UTC" || suiteSVG.XAxisTicks[1].Text != "Oct 20 07:00 UTC" || suiteSVG.XAxisTicks[2].Text != "Oct 20 13:00 UTC" {
			t.Errorf("unexpected time XAxisTicks: %+v", suiteSVG.XAxisTicks)
		}

		// Series builder and sparkline builder agree on the same time axis.
		seriesSVG := BuildSeriesSVG(lines[0].Items)
		if seriesSVG.Circles[1].CX != wantMidX {
			t.Errorf("series chart middle CX = %v, want %v", seriesSVG.Circles[1].CX, wantMidX)
		}
		spark := BuildSparklineSVG(lines[0].Items)
		wantSparkMidX := roundCoord(4.0 + (10.0/720.0)*(116.0-4.0))
		if spark.Circles[1].CX != wantSparkMidX || spark.Ticks[1].X1 != wantSparkMidX {
			t.Errorf("sparkline middle CX=%v tick=%v, want %v", spark.Circles[1].CX, spark.Ticks[1].X1, wantSparkMidX)
		}

		// Tooltip includes short SHA, score/CI, n, and UTC timestamp; standalone sparkline renders <title>.
		title := suiteSVG.Circles[1].Title
		for _, want := range []string{"2222222", "0.70 [", "n=20", t1.Format(time.RFC3339)} {
			if !strings.Contains(title, want) {
				t.Errorf("circle title %q missing %q", title, want)
			}
		}
		standalone := string(RenderStandaloneSparklineSVG(spark, 120, 28, "trend"))
		if !strings.Contains(standalone, "<circle") || !strings.Contains(standalone, "<title>2222222") {
			t.Errorf("expected standalone sparkline circle tooltip, got:\n%s", standalone)
		}
		if strings.Contains(standalone, "<foreignObject") || strings.Contains(standalone, "<script") {
			t.Errorf("standalone sparkline must not contain foreignObject or script")
		}
	})

	t.Run("MultiLineTooltipIncludesDimensionName", func(t *testing.T) {
		multiObs := append(obs[:2],
			EvalObservation{CommitSHA: commits[0].SHA, CommitTime: t0, Model: "gemini-2.5-flash", Samples: 10, Successes: 5, Est: stats.PooledWilsonFromTotals(5, 10, 0.95)},
			EvalObservation{CommitSHA: commits[1].SHA, CommitTime: t1, Model: "gemini-2.5-flash", Samples: 10, Successes: 6, Est: stats.PooledWilsonFromTotals(6, 10, 0.95)},
		)
		lines := LinesPerDimension(multiObs, DimensionModel, commits[:2])
		svg := BuildRepoSuiteChartSVG(lines, multiObs, commits[:2], DimensionModel)
		if len(svg.Circles) != 4 {
			t.Fatalf("got %d circles, want 4", len(svg.Circles))
		}
		if !strings.HasPrefix(svg.Circles[0].Title, "gemini-2.5-flash · 1111111") {
			t.Errorf("expected model label in multi-line tooltip, got %q", svg.Circles[0].Title)
		}
		if !strings.HasPrefix(svg.Circles[2].Title, "gemini-2.5-pro · 1111111") {
			t.Errorf("expected model label in multi-line tooltip, got %q", svg.Circles[2].Title)
		}
	})

	t.Run("FallbackToUniformSpacingWhenTimestampsZeroOrIdentical", func(t *testing.T) {
		r1, r2, r3 := 0.4, 0.6, 0.8
		for _, tc := range []struct {
			name  string
			times []time.Time
		}{
			{name: "ZeroTimestamps", times: []time.Time{{}, {}, {}}},
			{name: "IdenticalTimestamps", times: []time.Time{t0, t0, t0}},
			{name: "PartialZeroTimestamp", times: []time.Time{t0, {}, t2}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				items := []SeriesItem{
					{CommitSHA: "aaaaaaa", CommitTime: tc.times[0], HasPoint: true, SuccessRate: &r1, CI: &v1alpha1.ConfidenceInterval{Lower: 0.2, Upper: 0.6}},
					{CommitSHA: "bbbbbbb", CommitTime: tc.times[1], HasPoint: true, SuccessRate: &r2, CI: &v1alpha1.ConfidenceInterval{Lower: 0.4, Upper: 0.8}},
					{CommitSHA: "ccccccc", CommitTime: tc.times[2], HasPoint: true, SuccessRate: &r3, CI: &v1alpha1.ConfidenceInterval{Lower: 0.6, Upper: 0.95}},
				}
				svg := BuildSeriesSVG(items)
				if len(svg.Circles) != 3 {
					t.Fatalf("got %d circles, want 3", len(svg.Circles))
				}
				for _, c := range svg.Circles {
					if math.IsNaN(c.CX) || math.IsNaN(c.CY) {
						t.Fatalf("unexpected NaN in circle %+v", c)
					}
				}
				if svg.Circles[0].CX != 60.0 || svg.Circles[1].CX != 320.0 || svg.Circles[2].CX != 580.0 {
					t.Errorf("fallback CX = [%v, %v, %v], want [60, 320, 580]",
						svg.Circles[0].CX, svg.Circles[1].CX, svg.Circles[2].CX)
				}
				if len(svg.XAxisTicks) != 3 || svg.XAxisTicks[0].Text != "aaaaaaa" || svg.XAxisTicks[2].Text != "ccccccc" {
					t.Errorf("expected SHA fallback XAxisTicks, got %+v", svg.XAxisTicks)
				}
			})
		}
	})

	t.Run("TimeAxisFormatAdaptsToSpan", func(t *testing.T) {
		multiDay := seriesTimeXTicks([]string{"a", "b"}, []time.Time{
			time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC),
			time.Date(2026, 10, 15, 0, 0, 0, 0, time.UTC),
		})
		if len(multiDay) != 3 || multiDay[0].Text != "Oct 1" || multiDay[1].Text != "Oct 8" || multiDay[2].Text != "Oct 15" {
			t.Errorf("multi-day ticks = %+v, want Oct 1 / Oct 8 / Oct 15", multiDay)
		}
		crossYear := seriesTimeXTicks([]string{"a", "b"}, []time.Time{
			time.Date(2025, 12, 20, 0, 0, 0, 0, time.UTC),
			time.Date(2026, 1, 10, 0, 0, 0, 0, time.UTC),
		})
		if len(crossYear) != 3 || crossYear[0].Text != "2025-12-20" || crossYear[2].Text != "2026-01-10" {
			t.Errorf("cross-year ticks = %+v, want 2025-12-20 .. 2026-01-10", crossYear)
		}
	})
}
