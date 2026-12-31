// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"time"
)

// Schedule is one durable recurrence definition: it launches a flow (info,
// saga or timer) every every_ms milliseconds or on a 5-field cron expression.
// Schedules are claimed with FOR UPDATE SKIP LOCKED so several flow-engine
// replicas share them; each run is at-least-once (a crash after ingest but
// before AdvanceSchedule can trigger the same slot again).
type Schedule struct {
	ScheduleID     string          `json:"schedule_id"`
	Flow           string          `json:"flow"`
	Cron           string          `json:"cron,omitempty"`
	EveryMS        int             `json:"every_ms,omitempty"`
	Input          json.RawMessage `json:"input,omitempty"`
	Paused         bool            `json:"paused"`
	NextRunAt      time.Time       `json:"next_run_at"`
	LastRunAt      *time.Time      `json:"last_run_at,omitempty"`
	LastWorkflowID string          `json:"last_workflow_id,omitempty"`
	Runs           int             `json:"runs"`
	ClaimedBy      string          `json:"claimed_by,omitempty"`
	LastError      string          `json:"last_error,omitempty"`
	Timezone       string          `json:"timezone,omitempty"`
	OverlapPolicy  string          `json:"overlap_policy,omitempty"`
	CatchupMS      int             `json:"catchup_ms,omitempty"`
	TenantID       string          `json:"tenant_id,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
	UpdatedAt      time.Time       `json:"updated_at"`
}

const scheduleColumns = `schedule_id, flow, cron, every_ms, input, paused,
    next_run_at, last_run_at, last_workflow_id, runs, claimed_by, last_error,
    timezone, overlap_policy, catchup_ms, tenant_id, created_at, updated_at`

func scanSchedule(sc interface{ Scan(...any) error }) (*Schedule, error) {
	s := &Schedule{}
	var input []byte
	var lastRun sql.NullTime
	if err := sc.Scan(
		&s.ScheduleID, &s.Flow, &s.Cron, &s.EveryMS, &input, &s.Paused,
		&s.NextRunAt, &lastRun, &s.LastWorkflowID, &s.Runs, &s.ClaimedBy, &s.LastError,
		&s.Timezone, &s.OverlapPolicy, &s.CatchupMS, &s.TenantID,
		&s.CreatedAt, &s.UpdatedAt,
	); err != nil {
		return nil, err
	}
	if len(input) > 0 {
		s.Input = append(json.RawMessage(nil), input...)
	}
	if lastRun.Valid {
		t := lastRun.Time
		s.LastRunAt = &t
	}
	return s, nil
}

// CreateSchedule inserts a new schedule. Returns false when the id already
// exists so duplicate create calls cannot reset next_run_at.
func (s *Store) CreateSchedule(ctx context.Context, sc *Schedule) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if sc == nil || sc.ScheduleID == "" || sc.Flow == "" {
		return false, fmt.Errorf("pgstore: schedule_id and flow are required")
	}
	if sc.NextRunAt.IsZero() {
		sc.NextRunAt = time.Now().UTC()
	}
	if sc.Timezone == "" {
		sc.Timezone = "UTC"
	}
	if sc.OverlapPolicy == "" {
		sc.OverlapPolicy = "skip"
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO schedules
    (schedule_id, flow, cron, every_ms, input, paused, next_run_at, timezone, overlap_policy, catchup_ms, tenant_id)
VALUES ($1,$2,$3,$4,$5::jsonb,$6,$7,$8,$9,$10,$11)
ON CONFLICT (schedule_id) DO NOTHING`,
		sc.ScheduleID, sc.Flow, sc.Cron, sc.EveryMS, jsonOrEmpty(sc.Input), sc.Paused, sc.NextRunAt,
		sc.Timezone, sc.OverlapPolicy, sc.CatchupMS, sc.TenantID)
	if err != nil {
		return false, fmt.Errorf("pgstore: create schedule: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// GetSchedule returns one schedule or nil.
func (s *Store) GetSchedule(ctx context.Context, id string) (*Schedule, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	sc, err := scanSchedule(s.db.QueryRowContext(ctx, `SELECT `+scheduleColumns+`
FROM schedules WHERE schedule_id = $1`, id))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get schedule: %w", err)
	}
	return sc, nil
}

// ListSchedules returns every schedule ordered by id.
func (s *Store) ListSchedules(ctx context.Context) ([]*Schedule, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+scheduleColumns+` FROM schedules ORDER BY schedule_id`)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list schedules: %w", err)
	}
	defer rows.Close()
	out := []*Schedule{}
	for rows.Next() {
		sc, err := scanSchedule(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan schedule: %w", err)
		}
		out = append(out, sc)
	}
	return out, rows.Err()
}

// DeleteSchedule removes one schedule, reporting whether it existed.
func (s *Store) DeleteSchedule(ctx context.Context, id string) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx, `DELETE FROM schedules WHERE schedule_id = $1`, id)
	if err != nil {
		return false, fmt.Errorf("pgstore: delete schedule: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// SetSchedulePaused pauses or resumes one schedule. Resuming recomputes
// next_run_at to the next occurrence from now so missed slots do not burst.
func (s *Store) SetSchedulePaused(ctx context.Context, id string, paused bool, nextRunAt time.Time, lastError string) (*Schedule, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	var next *time.Time
	if !paused && !nextRunAt.IsZero() {
		next = &nextRunAt
	}
	sc, err := scanSchedule(s.db.QueryRowContext(ctx, `UPDATE schedules SET
    paused = $2,
    next_run_at = CASE WHEN $3::timestamptz IS NOT NULL THEN $3::timestamptz ELSE next_run_at END,
    claimed_by = '', claimed_at = NULL, last_error = $4, updated_at = now()
WHERE schedule_id = $1
RETURNING `+scheduleColumns, id, paused, next, lastError))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: pause schedule: %w", err)
	}
	return sc, nil
}

// ClaimDueSchedules atomically leases due schedules by pushing next_run_at
// one lease into the future. A crashed engine therefore retries after the
// lease instead of losing the slot.
func (s *Store) ClaimDueSchedules(ctx context.Context, owner string, lease time.Duration, limit int) ([]*Schedule, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if lease < time.Second {
		lease = 30 * time.Second
	}
	if limit <= 0 || limit > 100 {
		limit = 20
	}
	q := `UPDATE schedules SET
    claimed_by = $1, claimed_at = now(),
    next_run_at = now() + ($2 * interval '1 millisecond'), updated_at = now()
WHERE schedule_id IN (
    SELECT schedule_id FROM schedules
    WHERE paused = false AND next_run_at <= now()
    ORDER BY next_run_at LIMIT $3 FOR UPDATE SKIP LOCKED
)
RETURNING ` + scheduleColumns
	rows, err := s.db.QueryContext(ctx, q, owner, lease.Milliseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim due schedules: %w", err)
	}
	defer rows.Close()
	out := []*Schedule{}
	for rows.Next() {
		sc, err := scanSchedule(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan claimed schedule: %w", err)
		}
		out = append(out, sc)
	}
	return out, rows.Err()
}

// AdvanceSchedule records a completed trigger: sets the next occurrence,
// stamps last_run_at / last_workflow_id and clears the claim lease.
func (s *Store) AdvanceSchedule(ctx context.Context, id string, nextRun time.Time, workflowID, lastError string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if nextRun.IsZero() {
		return fmt.Errorf("pgstore: next_run is required")
	}
	_, err := s.db.ExecContext(ctx, `UPDATE schedules SET
    next_run_at = $2, last_run_at = now(), runs = runs + 1,
    last_workflow_id = $3, claimed_by = '', claimed_at = NULL,
    last_error = $4, updated_at = now()
WHERE schedule_id = $1`, id, nextRun, workflowID, lastError)
	if err != nil {
		return fmt.Errorf("pgstore: advance schedule: %w", err)
	}
	return nil
}

// ReleaseSchedule returns a claimed schedule to the queue after a failed
// trigger, scheduling the next attempt at retryAt.
func (s *Store) ReleaseSchedule(ctx context.Context, id string, retryAt time.Time, lastError string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if retryAt.IsZero() {
		retryAt = time.Now().Add(5 * time.Second)
	}
	_, err := s.db.ExecContext(ctx, `UPDATE schedules SET
    next_run_at = $2, claimed_by = '', claimed_at = NULL,
    last_error = $3, updated_at = now()
WHERE schedule_id = $1`, id, retryAt, lastError)
	if err != nil {
		return fmt.Errorf("pgstore: release schedule: %w", err)
	}
	return nil
}

// ScheduleRun is one durable trigger attempt of a schedule (automatic or manual).
type ScheduleRun struct {
	RunID       int64     `json:"run_id"`
	ScheduleID  string    `json:"schedule_id"`
	WorkflowID  string    `json:"workflow_id,omitempty"`
	ScheduledAt time.Time `json:"scheduled_at"`
	Status      string    `json:"status"`
	Reason      string    `json:"reason,omitempty"`
	CreatedAt   time.Time `json:"created_at"`
}

// RecordScheduleRun writes one trigger fact for a schedule's run history.
func (s *Store) RecordScheduleRun(ctx context.Context, scheduleID, workflowID, status, reason string, scheduledAt time.Time) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if scheduledAt.IsZero() {
		scheduledAt = time.Now().UTC()
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO schedule_runs (schedule_id, workflow_id, scheduled_at, status, reason)
VALUES ($1,$2,$3,$4,$5)`, scheduleID, workflowID, scheduledAt, status, reason)
	return err
}

// ListScheduleRuns returns the newest run facts for one schedule.
func (s *Store) ListScheduleRuns(ctx context.Context, scheduleID string, limit int) ([]*ScheduleRun, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT run_id, schedule_id, workflow_id, scheduled_at, status, reason, created_at
FROM schedule_runs WHERE schedule_id = $1 ORDER BY run_id DESC LIMIT $2`, scheduleID, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*ScheduleRun{}
	for rows.Next() {
		r := &ScheduleRun{}
		if err := rows.Scan(&r.RunID, &r.ScheduleID, &r.WorkflowID, &r.ScheduledAt, &r.Status, &r.Reason, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// NoteScheduleRun increments a schedule's run counters without moving its
// next_run_at (used by manual triggers).
func (s *Store) NoteScheduleRun(ctx context.Context, scheduleID, workflowID string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE schedules SET
    last_run_at = now(), runs = runs + 1, last_workflow_id = $2, updated_at = now()
WHERE schedule_id = $1`, scheduleID, workflowID)
	return err
}
