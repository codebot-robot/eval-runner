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
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/gke-labs/eval-runner/pkg/artifacts"
	"github.com/gke-labs/eval-runner/pkg/scoped"
	protov1alpha1 "github.com/gke-labs/eval-runner/proto/v1alpha1"
)

const labelTargetRepo = GroupName + "/target-repo"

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
	TargetRepo      string    `json:"targetRepo,omitempty"`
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
	run, ok := a.asTyped(object)
	if !ok {
		return fmt.Errorf("unexpected object type %T for kind %q", object, a.kind)
	}
	summary := extractRunSummary(run, updatedAt)
	if _, err := tx.ExecContext(ctx,
		`INSERT OR REPLACE INTO run_summaries (
			namespace, name, repository_url, target_repo, commit_sha, model, phase,
			evals_total, evals_completed, evals_failed, mean_success_rate, total_cost_usd, created_at, updated_at
		) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
		summary.Namespace, summary.Name, summary.RepositoryURL, summary.TargetRepo, summary.Commit, summary.Model, summary.Phase,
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

func runCreationTime(run *protov1alpha1.Run) time.Time {
	if timestamp := run.GetMetadata().GetCreationTimestamp(); timestamp != nil {
		return timestamp.AsTime().UTC()
	}
	return time.Time{}
}

func runPhaseString(phase protov1alpha1.RunPhase) string {
	switch phase {
	case protov1alpha1.RunPhase_RUN_PHASE_PENDING:
		return "Pending"
	case protov1alpha1.RunPhase_RUN_PHASE_DISCOVERING:
		return "Discovering"
	case protov1alpha1.RunPhase_RUN_PHASE_DISCOVERED:
		return "Discovered"
	case protov1alpha1.RunPhase_RUN_PHASE_RUNNING:
		return "Running"
	case protov1alpha1.RunPhase_RUN_PHASE_COMPLETED:
		return "Completed"
	case protov1alpha1.RunPhase_RUN_PHASE_FAILED:
		return "Failed"
	default:
		return ""
	}
}

func extractRunSummary(run *protov1alpha1.Run, updatedAt time.Time) RunSummary {
	createdAt := runCreationTime(run)
	if createdAt.IsZero() {
		createdAt = updatedAt.UTC()
	}
	if updatedAt.IsZero() {
		updatedAt = createdAt
	}
	status := run.GetStatus()
	var totalCostUSD *float64
	if status != nil {
		totalCostUSD = status.CostUsd
	}
	summary := RunSummary{
		Namespace:     run.GetMetadata().GetNamespace(),
		Name:          run.GetMetadata().GetName(),
		RepositoryURL: run.GetSpec().GetRepo().GetUrl(),
		TargetRepo:    strings.TrimSpace(run.GetMetadata().GetLabels()[labelTargetRepo]),
		Commit:        run.GetSpec().GetRepo().GetCommit(),
		Model:         run.GetSpec().GetModel(),
		Phase:         runPhaseString(status.GetPhase()),
		TotalCostUSD:  totalCostUSD,
		CreatedAt:     createdAt,
		UpdatedAt:     updatedAt.UTC(),
	}
	runSummary := status.GetSummary()
	if runSummary != nil {
		summary.EvalsTotal = int(runSummary.EvalsTotal)
		summary.EvalsCompleted = int(runSummary.EvalsCompleted)
		summary.EvalsFailed = int(runSummary.EvalsFailed)
		summary.MeanSuccessRate = runSummary.MeanSuccessRate
	}
	if evals := status.GetEvals(); len(evals) > 0 && (runSummary == nil || totalCostUSD == nil) {
		applyEvalFallbacks(&summary, evals, runSummary == nil, totalCostUSD == nil)
	}
	return summary
}

func applyEvalFallbacks(summary *RunSummary, evals []*protov1alpha1.EvalStatus, fillCounts, fillCost bool) {
	var rateSum, costSum float64
	rateCount, hasCost := 0, false
	if fillCounts {
		summary.EvalsTotal = len(evals)
	}
	for _, evalStatus := range evals {
		if evalStatus == nil {
			continue
		}
		if fillCounts {
			switch evalStatus.GetPhase() {
			case protov1alpha1.EvalPhase_EVAL_PHASE_COMPLETED:
				summary.EvalsCompleted++
				if evalStatus.SuccessRate != nil {
					rateSum += *evalStatus.SuccessRate
					rateCount++
				}
			case protov1alpha1.EvalPhase_EVAL_PHASE_FAILED:
				summary.EvalsFailed++
			}
		}
		if fillCost && evalStatus.CostUsd != nil {
			costSum += *evalStatus.CostUsd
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

func ensureRunSummariesTargetRepoColumn(ctx context.Context, tx *sql.Tx) (bool, error) {
	var columnCount int
	if err := tx.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM pragma_table_info('run_summaries') WHERE name = 'target_repo'`,
	).Scan(&columnCount); err != nil {
		return false, fmt.Errorf("inspecting run_summaries schema: %w", err)
	}
	if columnCount > 0 {
		return false, nil
	}
	if _, err := tx.ExecContext(ctx, `ALTER TABLE run_summaries ADD COLUMN target_repo TEXT NOT NULL DEFAULT ''`); err != nil {
		return false, fmt.Errorf("adding target_repo column to run_summaries: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		`UPDATE run_summaries
		SET target_repo = TRIM(COALESCE((
			SELECT l.label_value FROM object_labels l
			WHERE l.kind = ? AND l.namespace = run_summaries.namespace
				AND l.name = run_summaries.name AND l.label_key = ?
		), ''))`,
		KindRun, labelTargetRepo,
	); err != nil {
		return false, fmt.Errorf("backfilling target_repo column in run_summaries: %w", err)
	}
	return true, nil
}

func backfillRunSummaries(ctx context.Context, db *sql.DB, nowFunc func() time.Time) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("beginning run summary backfill transaction: %w", err)
	}
	defer rollbackTx(tx)

	migrated, err := ensureRunSummariesTargetRepoColumn(ctx, tx)
	if err != nil {
		return err
	}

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
	if len(blobs) == 0 && !migrated {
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
		run, ok := runAdapter.asTyped(object)
		if !ok {
			return fmt.Errorf("unexpected object type %T for kind %q", object, KindRun)
		}
		updatedAt := runCreationTime(run)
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

// BackfillRunSummariesFromSink scans persisted run.json snapshots under runs/ in sink
// and upserts their summaries into SQLite's run_summaries table without inserting archived
// Run objects into the live objects table. Corrupt or unreadable individual snapshots are
// logged and skipped, while storage-level List errors and context cancellation are returned.
// Existing live Run objects and newer run_summaries rows are preserved so live state is never
// overwritten by an older snapshot.
func (s *Store) BackfillRunSummariesFromSink(ctx context.Context, sink artifacts.Store) (int, error) {
	if sink == nil {
		return 0, nil
	}

	logger := scoped.Log(ctx)
	snapshotSuffix := "/" + artifacts.RunSnapshotFilename
	fallbackNow := s.now().Truncate(time.Second)
	upserted := 0

	for path, err := range sink.List(ctx, "runs/") {
		if err != nil {
			return upserted, fmt.Errorf("listing run snapshots from artifact sink: %w", err)
		}
		if !strings.HasSuffix(filepath.ToSlash(path), snapshotSuffix) {
			continue
		}
		if err := ctx.Err(); err != nil {
			return upserted, err
		}
		data, loadErr := sink.Load(ctx, path)
		if loadErr != nil {
			if errors.Is(loadErr, context.Canceled) || errors.Is(loadErr, context.DeadlineExceeded) || ctx.Err() != nil {
				return upserted, loadErr
			}
			logger.Error(loadErr, "skipping unreadable run snapshot", "path", path)
			continue
		}
		var header struct {
			Kind string `json:"kind"`
		}
		if unmarshalErr := json.Unmarshal(data, &header); unmarshalErr != nil {
			logger.Error(unmarshalErr, "skipping invalid run snapshot", "path", path)
			continue
		}
		if header.Kind != "" && header.Kind != KindRun {
			logger.Info("skipping invalid run snapshot with unexpected kind", "path", path, "kind", header.Kind)
			continue
		}
		var run protov1alpha1.Run
		if unmarshalErr := json.Unmarshal(data, &run); unmarshalErr != nil {
			logger.Error(unmarshalErr, "skipping invalid run snapshot", "path", path)
			continue
		}
		if strings.TrimSpace(run.GetMetadata().GetName()) == "" {
			logger.Info("skipping invalid run snapshot with missing name", "path", path)
			continue
		}
		updatedAt, hasTimestamp := snapshotUpdatedAt(&run, fallbackNow)
		didUpsert, upsertErr := s.upsertArchivedRunSummary(ctx, &run, updatedAt, hasTimestamp)
		if upsertErr != nil {
			return upserted, upsertErr
		}
		if didUpsert {
			upserted++
		}
	}
	return upserted, nil
}

func (s *Store) upsertArchivedRunSummary(ctx context.Context, run *protov1alpha1.Run, updatedAt time.Time, hasTimestamp bool) (bool, error) {
	s.writeMutex.Lock()
	defer s.writeMutex.Unlock()

	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("beginning run summary backfill transaction: %w", err)
	}
	defer rollbackTx(tx)

	namespace := run.GetMetadata().GetNamespace()
	name := run.GetMetadata().GetName()

	var liveExists int
	err = tx.QueryRowContext(ctx,
		`SELECT 1 FROM objects WHERE kind = ? AND namespace = ? AND name = ?`,
		KindRun, namespace, name,
	).Scan(&liveExists)
	if err == nil {
		return false, nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("checking live Run %s/%s during summary backfill: %w", namespace, name, err)
	}

	var existingUpdatedAtRaw, existingTargetRepo string
	err = tx.QueryRowContext(ctx,
		`SELECT updated_at, target_repo FROM run_summaries WHERE namespace = ? AND name = ?`,
		namespace, name,
	).Scan(&existingUpdatedAtRaw, &existingTargetRepo)
	if err == nil {
		isNewer := false
		if hasTimestamp {
			existingUpdatedAt, parseErr := time.Parse(time.RFC3339, existingUpdatedAtRaw)
			if parseErr != nil {
				return false, fmt.Errorf("parsing existing updated_at %q for %s/%s: %w", existingUpdatedAtRaw, namespace, name, parseErr)
			}
			isNewer = updatedAt.After(existingUpdatedAt)
		}
		if !isNewer {
			targetRepo := strings.TrimSpace(run.GetMetadata().GetLabels()[labelTargetRepo])
			if existingTargetRepo != "" || targetRepo == "" {
				return false, nil
			}
			if _, err := tx.ExecContext(ctx,
				`UPDATE run_summaries SET target_repo = ? WHERE namespace = ? AND name = ?`,
				targetRepo, namespace, name,
			); err != nil {
				return false, fmt.Errorf("backfilling target_repo for archived run summary %s/%s: %w", namespace, name, err)
			}
			if err := tx.Commit(); err != nil {
				return false, fmt.Errorf("committing target_repo backfill for %s/%s: %w", namespace, name, err)
			}
			return true, nil
		}
	} else if !errors.Is(err, sql.ErrNoRows) {
		return false, fmt.Errorf("checking existing run summary %s/%s during backfill: %w", namespace, name, err)
	}

	if err := runAdapter.UpsertSummary(ctx, tx, run, updatedAt); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("committing run summary backfill for %s/%s: %w", namespace, name, err)
	}
	return true, nil
}

func snapshotUpdatedAt(run *protov1alpha1.Run, fallback time.Time) (time.Time, bool) {
	var latest time.Time
	consider := func(timestamp *timestamppb.Timestamp) {
		if timestamp == nil {
			return
		}
		candidate := timestamp.AsTime().UTC()
		if !candidate.IsZero() && candidate.After(latest) {
			latest = candidate
		}
	}
	consider(run.GetMetadata().GetCreationTimestamp())
	status := run.GetStatus()
	for _, condition := range status.GetConditions() {
		consider(condition.GetLastTransitionTime())
	}
	for _, evalStatus := range status.GetEvals() {
		consider(evalStatus.GetStartedAt())
		consider(evalStatus.GetFinishedAt())
	}
	for _, prebuildStatus := range status.GetPrebuilds() {
		consider(prebuildStatus.GetStartedAt())
		consider(prebuildStatus.GetFinishedAt())
	}
	if latest.IsZero() {
		return fallback.UTC().Truncate(time.Second), false
	}
	return latest.UTC().Truncate(time.Second), true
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
	query := `SELECT namespace, name, repository_url, target_repo, commit_sha, model, phase,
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
		&summary.Namespace, &summary.Name, &summary.RepositoryURL, &summary.TargetRepo, &summary.Commit, &summary.Model, &summary.Phase,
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
