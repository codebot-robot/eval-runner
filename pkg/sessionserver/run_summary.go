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

package sessionserver

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	apiv1alpha1 "github.com/gke-labs/eval-runner/api/v1alpha1"
)

// RunStatsFilter filters materialized Run summaries queried from SQLite.
type RunStatsFilter struct {
	Namespace     string
	RepositoryURL string
	Model         string
	Commit        string
	Phase         string
}

// RunSummary represents a materialized summary row for a single Run.
type RunSummary struct {
	Namespace       string    `json:"namespace"`
	Name            string    `json:"name"`
	RepositoryURL   string    `json:"repositoryURL"`
	Commit          string    `json:"commit"`
	Model           string    `json:"model"`
	Phase           string    `json:"phase"`
	EvalsTotal      int       `json:"evalsTotal"`
	EvalsCompleted  int       `json:"evalsCompleted"`
	EvalsFailed     int       `json:"evalsFailed"`
	MeanSuccessRate *float64  `json:"meanSuccessRate,omitempty"`
	TotalCostUSD    *float64  `json:"totalCostUSD,omitempty"`
	CreatedAt       time.Time `json:"createdAt"`
	UpdatedAt       time.Time `json:"updatedAt"`
}

// RunStatsTotals holds aggregate totals across matching Run summaries.
type RunStatsTotals struct {
	RunCount         int      `json:"runCount"`
	TotalCostUSD     float64  `json:"totalCostUSD"`
	WeightedPassRate *float64 `json:"weightedPassRate,omitempty"`
}

// RunStatsResponse is the JSON payload returned by GET /stats/runs.
type RunStatsResponse struct {
	Runs   []RunSummary   `json:"runs"`
	Totals RunStatsTotals `json:"totals"`
}

func (a *runObjectAdapter) UpsertSummary(ctx context.Context, tx *sql.Tx, object Object, updatedAt time.Time) error {
	run, ok := asRun(object)
	if !ok {
		return fmt.Errorf("unexpected object type %T for kind %q", object, a.kind)
	}
	summary := extractRunSummary(run, updatedAt)
	if _, err := tx.ExecContext(ctx,
		`INSERT OR REPLACE INTO run_summaries (
			namespace, name, repository_url, commit_sha, model, phase,
			evals_total, evals_completed, evals_failed, mean_success_rate, total_cost_usd, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		summary.Namespace, summary.Name, summary.RepositoryURL, summary.Commit, summary.Model, summary.Phase,
		summary.EvalsTotal, summary.EvalsCompleted, summary.EvalsFailed,
		nullFloat64(summary.MeanSuccessRate), nullFloat64(summary.TotalCostUSD),
		summary.CreatedAt.Format(time.RFC3339), summary.UpdatedAt.Format(time.RFC3339),
	); err != nil {
		return fmt.Errorf("upserting run summary %s/%s: %w", summary.Namespace, summary.Name, err)
	}
	return nil
}

func (a *runObjectAdapter) DeleteSummary(ctx context.Context, tx *sql.Tx, namespace, name string) error {
	if _, err := tx.ExecContext(ctx, `DELETE FROM run_summaries WHERE namespace = ? AND name = ?`, namespace, name); err != nil {
		return fmt.Errorf("deleting run summary %s/%s: %w", namespace, name, err)
	}
	return nil
}

func nullFloat64(value *float64) sql.NullFloat64 {
	if value == nil {
		return sql.NullFloat64{}
	}
	return sql.NullFloat64{Float64: *value, Valid: true}
}

func extractRunSummary(run *apiv1alpha1.Run, updatedAt time.Time) RunSummary {
	createdAt := run.CreationTimestamp.Time.UTC()
	if createdAt.IsZero() {
		createdAt = updatedAt.UTC()
	}
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}
	summary := RunSummary{
		Namespace: run.Namespace, Name: run.Name,
		RepositoryURL: run.Spec.Repo.URL, Commit: run.Spec.Repo.Commit, Model: run.Spec.Model,
		Phase: string(run.Status.Phase), TotalCostUSD: run.Status.CostUSD,
		CreatedAt: createdAt, UpdatedAt: updatedAt.UTC(),
	}
	if run.Status.Summary != nil {
		summary.EvalsTotal = run.Status.Summary.EvalsTotal
		summary.EvalsCompleted = run.Status.Summary.EvalsCompleted
		summary.EvalsFailed = run.Status.Summary.EvalsFailed
		summary.MeanSuccessRate = run.Status.Summary.MeanSuccessRate
	}
	if len(run.Status.Evals) > 0 && (run.Status.Summary == nil || run.Status.CostUSD == nil) {
		applyEvalFallbacks(&summary, run.Status.Evals, run.Status.Summary == nil, run.Status.CostUSD == nil)
	}
	return summary
}

func applyEvalFallbacks(summary *RunSummary, evals []apiv1alpha1.EvalStatus, fillCounts, fillCost bool) {
	var rateSum, costSum float64
	rateCount, hasCost := 0, false
	if fillCounts {
		summary.EvalsTotal = len(evals)
	}
	for _, evalStatus := range evals {
		if fillCounts {
			switch evalStatus.Phase {
			case apiv1alpha1.EvalPhaseCompleted:
				summary.EvalsCompleted++
				if evalStatus.SuccessRate != nil {
					rateSum += *evalStatus.SuccessRate
					rateCount++
				}
			case apiv1alpha1.EvalPhaseFailed:
				summary.EvalsFailed++
			}
		}
		if fillCost && evalStatus.CostUSD != nil {
			costSum += *evalStatus.CostUSD
			hasCost = true
		}
	}
	if fillCounts && rateCount > 0 {
		mean := rateSum / float64(rateCount)
		summary.MeanSuccessRate = &mean
	}
	if fillCost && hasCost {
		summary.TotalCostUSD = &costSum
	}
}

func backfillRunSummaries(ctx context.Context, db *sql.DB, nowFunc func() time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning run summary backfill transaction: %w", err)
	}
	defer rollbackTx(tx)

	rows, err := tx.QueryContext(ctx,
		`SELECT o.data FROM objects o WHERE o.kind = ? AND NOT EXISTS (
			SELECT 1 FROM run_summaries rs WHERE rs.namespace = o.namespace AND rs.name = o.name
		)`, KindRun,
	)
	if err != nil {
		return fmt.Errorf("querying unindexed Run objects: %w", err)
	}
	var blobs [][]byte
	for rows.Next() {
		var data []byte
		if scanErr := rows.Scan(&data); scanErr != nil {
			closeRows(rows)
			return fmt.Errorf("scanning Run blob for backfill: %w", scanErr)
		}
		blobs = append(blobs, data)
	}
	rowsErr := rows.Err()
	closeRows(rows)
	if rowsErr != nil {
		return fmt.Errorf("iterating Run blobs for backfill: %w", rowsErr)
	}
	if len(blobs) == 0 {
		return nil
	}

	fallbackNow := time.Now().UTC().Truncate(time.Second)
	if nowFunc != nil {
		fallbackNow = nowFunc().UTC().Truncate(time.Second)
	}
	for _, data := range blobs {
		object, unmarshalErr := runAdapter.Unmarshal(data)
		if unmarshalErr != nil {
			return fmt.Errorf("unmarshaling Run for summary backfill: %w", unmarshalErr)
		}
		run, _ := asRun(object)
		updatedAt := run.CreationTimestamp.Time.UTC()
		if updatedAt.IsZero() {
			updatedAt = fallbackNow
		}
		if upsertErr := runAdapter.UpsertSummary(ctx, tx, run, updatedAt); upsertErr != nil {
			return upsertErr
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("committing run summary backfill: %w", err)
	}
	return nil
}

// QueryRunStats reads materialized Run summaries and aggregate totals directly from SQLite.
func (s *Store) QueryRunStats(ctx context.Context, filter RunStatsFilter) (*RunStatsResponse, error) {
	query, args := buildRunStatsQuery(filter)
	rows, err := s.readDB.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("querying run summaries: %w", err)
	}
	defer closeRows(rows)

	runs := make([]RunSummary, 0)
	var totalCostUSD, weightedRateSum, weightedRateMass float64
	for rows.Next() {
		summary, scanErr := scanRunSummary(rows)
		if scanErr != nil {
			return nil, scanErr
		}
		if summary.MeanSuccessRate != nil {
			weight := float64(max(summary.EvalsCompleted, 1))
			weightedRateSum += *summary.MeanSuccessRate * weight
			weightedRateMass += weight
		}
		if summary.TotalCostUSD != nil {
			totalCostUSD += *summary.TotalCostUSD
		}
		runs = append(runs, summary)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("iterating run summary rows: %w", err)
	}
	totals := RunStatsTotals{RunCount: len(runs), TotalCostUSD: totalCostUSD}
	if weightedRateMass > 0 {
		rate := weightedRateSum / weightedRateMass
		totals.WeightedPassRate = &rate
	}
	return &RunStatsResponse{Runs: runs, Totals: totals}, nil
}

func buildRunStatsQuery(filter RunStatsFilter) (string, []any) {
	var conditions []string
	var args []any
	for _, criterion := range [][2]string{
		{"namespace", filter.Namespace}, {"repository_url", filter.RepositoryURL},
		{"model", filter.Model}, {"commit_sha", filter.Commit}, {"phase", filter.Phase},
	} {
		if criterion[1] != "" {
			conditions = append(conditions, criterion[0]+` = ?`)
			args = append(args, criterion[1])
		}
	}
	query := `SELECT namespace, name, repository_url, commit_sha, model, phase,
		evals_total, evals_completed, evals_failed, mean_success_rate, total_cost_usd, created_at, updated_at
	FROM run_summaries`
	if len(conditions) > 0 {
		query += ` WHERE ` + strings.Join(conditions, ` AND `)
	}
	return query + ` ORDER BY created_at DESC, namespace ASC, name ASC`, args
}

func scanRunSummary(rows *sql.Rows) (RunSummary, error) {
	var (
		summary                     RunSummary
		meanSuccessRate, runCostUSD sql.NullFloat64
		rawCreatedAt, rawUpdatedAt  string
	)
	if err := rows.Scan(
		&summary.Namespace, &summary.Name, &summary.RepositoryURL, &summary.Commit, &summary.Model, &summary.Phase,
		&summary.EvalsTotal, &summary.EvalsCompleted, &summary.EvalsFailed,
		&meanSuccessRate, &runCostUSD, &rawCreatedAt, &rawUpdatedAt,
	); err != nil {
		return RunSummary{}, fmt.Errorf("scanning run summary row: %w", err)
	}
	var err error
	if summary.CreatedAt, err = time.Parse(time.RFC3339, rawCreatedAt); err != nil {
		return RunSummary{}, fmt.Errorf("parsing created_at %q for %s/%s: %w", rawCreatedAt, summary.Namespace, summary.Name, err)
	}
	if summary.UpdatedAt, err = time.Parse(time.RFC3339, rawUpdatedAt); err != nil {
		return RunSummary{}, fmt.Errorf("parsing updated_at %q for %s/%s: %w", rawUpdatedAt, summary.Namespace, summary.Name, err)
	}
	if meanSuccessRate.Valid {
		summary.MeanSuccessRate = &meanSuccessRate.Float64
	}
	if runCostUSD.Valid {
		summary.TotalCostUSD = &runCostUSD.Float64
	}
	return summary, nil
}
