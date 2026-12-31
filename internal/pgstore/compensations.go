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

// CompensationStep is one reverse undo call of a Saga compensation. Steps are
// stored in execution order (coupon → payment → stock) and advanced one at a
// time so a failed step can be retried without losing the completed prefix.
type CompensationStep struct {
	Branch       string `json:"branch"`
	Tag          string `json:"tag"`
	Status       string `json:"status"` // pending | done | failed
	Attempts     int    `json:"attempts"`
	LastError    string `json:"last_error,omitempty"`
	CompensateOf string `json:"compensate_of,omitempty"`
	Span         string `json:"span,omitempty"`
}

// CompensationTask is one durable Saga compensation execution. The workflow
// writes it when trigger-compensation arrives; a scanner claims it with
// FOR UPDATE SKIP LOCKED, emits each undo tag through the /output, retries
// failed steps with backoff, and emits the terminal compensate-order tag only
// after every undo step has either succeeded or exhausted its retries.
type CompensationTask struct {
	CompensationID string             `json:"compensation_id"`
	TaskID         string             `json:"taskid"`
	TransactionID  string             `json:"transaction_id"`
	ParentSpanID   string             `json:"parent_spanid"`
	Status         string             `json:"status"` // pending | firing | completed | failed
	StepIndex      int                `json:"step_index"`
	Steps          []CompensationStep `json:"steps"`
	Attempts       int                `json:"attempts"`
	MaxAttempts    int                `json:"max_attempts"`
	DueAt          time.Time          `json:"due_at"`
	ClaimedBy      string             `json:"claimed_by,omitempty"`
	Body           string             `json:"body"`
	Headers        map[string]string  `json:"headers"`
	LastError      string             `json:"last_error,omitempty"`
	CreatedAt      time.Time          `json:"created_at"`
	UpdatedAt      time.Time          `json:"updated_at"`
	CompletedAt    *time.Time         `json:"completed_at,omitempty"`
}

// HasFailedStep reports whether any undo step exhausted its retries.
func (c *CompensationTask) HasFailedStep() bool {
	if c == nil {
		return false
	}
	for _, st := range c.Steps {
		if st.Status == "failed" {
			return true
		}
	}
	return false
}

const compensationColumns = `compensation_id, taskid, transaction_id, parent_spanid,
    status, step_index, steps, attempts, max_attempts, due_at, claimed_by,
    body, headers, last_error, created_at, updated_at, completed_at`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanCompensation(row rowScanner) (*CompensationTask, error) {
	c := &CompensationTask{}
	var steps, hdrs []byte
	var completed sql.NullTime
	if err := row.Scan(
		&c.CompensationID, &c.TaskID, &c.TransactionID, &c.ParentSpanID,
		&c.Status, &c.StepIndex, &steps, &c.Attempts, &c.MaxAttempts, &c.DueAt, &c.ClaimedBy,
		&c.Body, &hdrs, &c.LastError, &c.CreatedAt, &c.UpdatedAt, &completed,
	); err != nil {
		return nil, err
	}
	c.Steps = []CompensationStep{}
	if len(steps) > 0 {
		_ = json.Unmarshal(steps, &c.Steps)
	}
	c.Headers = map[string]string{}
	if len(hdrs) > 0 {
		_ = json.Unmarshal(hdrs, &c.Headers)
	}
	if completed.Valid {
		v := completed.Time
		c.CompletedAt = &v
	}
	return c, nil
}

// CreateCompensation persists one compensation idempotently. compensation_id
// is derived from the taskid so a duplicated trigger-compensation never
// schedules a second compensation for the same transaction.
func (s *Store) CreateCompensation(ctx context.Context, c *CompensationTask) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if c.CompensationID == "" || c.TaskID == "" {
		return false, fmt.Errorf("pgstore: compensation_id and taskid are required")
	}
	steps, err := json.Marshal(c.Steps)
	if err != nil {
		return false, fmt.Errorf("pgstore: marshal compensation steps: %w", err)
	}
	hdrs, err := json.Marshal(c.Headers)
	if err != nil {
		return false, fmt.Errorf("pgstore: marshal compensation headers: %w", err)
	}
	if c.MaxAttempts < 1 {
		c.MaxAttempts = 5
	}
	due := c.DueAt
	if due.IsZero() {
		due = time.Now().UTC()
	}
	q := `INSERT INTO compensation_tasks
    (compensation_id, taskid, transaction_id, parent_spanid, status, step_index,
     steps, max_attempts, due_at, body, headers)
VALUES ($1,$2,$3,$4,'pending',$5,$6::jsonb,$7,$8,$9,$10::jsonb)
ON CONFLICT (compensation_id) DO NOTHING`
	res, err := s.db.ExecContext(ctx, q,
		c.CompensationID, c.TaskID, c.TransactionID, c.ParentSpanID, c.StepIndex,
		steps, c.MaxAttempts, due, c.Body, hdrs,
	)
	if err != nil {
		return false, fmt.Errorf("pgstore: create compensation: %w", err)
	}
	n, err := res.RowsAffected()
	return n > 0, err
}

// ClaimDueCompensations atomically claims up to limit due compensations for
// owner. Pending rows are locked with FOR UPDATE SKIP LOCKED so concurrent
// flow-engine replicas never emit the same undo step twice.
func (s *Store) ClaimDueCompensations(ctx context.Context, owner string, limit int) ([]*CompensationTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := `UPDATE compensation_tasks SET
    status = 'firing', claimed_by = $1, claimed_at = now(),
    attempts = attempts + 1, updated_at = now()
WHERE compensation_id IN (
    SELECT compensation_id FROM compensation_tasks
    WHERE status = 'pending' AND due_at <= now()
    ORDER BY due_at LIMIT $2 FOR UPDATE SKIP LOCKED
)
RETURNING ` + compensationColumns
	rows, err := s.db.QueryContext(ctx, q, owner, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim due compensations: %w", err)
	}
	defer rows.Close()
	out := []*CompensationTask{}
	for rows.Next() {
		c, err := scanCompensation(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan compensation: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// AdvanceCompensation records a successful undo step and schedules the next
// step (or the terminal compensate-order emission when stepIndex reaches the
// end of steps). The claimed_by guard prevents a stale owner from advancing a
// row that was already recovered by another replica.
func (s *Store) AdvanceCompensation(ctx context.Context, id, owner string, steps []CompensationStep, stepIndex int) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	raw, err := json.Marshal(steps)
	if err != nil {
		return fmt.Errorf("pgstore: marshal compensation steps: %w", err)
	}
	q := `UPDATE compensation_tasks SET
    steps = $2::jsonb, step_index = $3, attempts = 0, status = 'pending',
    due_at = now(), claimed_by = '', last_error = '', updated_at = now()
WHERE compensation_id = $1 AND claimed_by = $4 AND status = 'firing'`
	res, err := s.db.ExecContext(ctx, q, id, raw, stepIndex, owner)
	if err != nil {
		return fmt.Errorf("pgstore: advance compensation: %w", err)
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return fmt.Errorf("pgstore: advance compensation %s: claim lost", id)
	}
	return nil
}

// RequeueCompensation releases a failed claim for retry with exponential
// backoff. The caller marks the failed step's status and attempts in steps so
// the engine can skip or report exhausted steps on the next scan.
func (s *Store) RequeueCompensation(ctx context.Context, id, owner string, steps []CompensationStep, retryAfter time.Duration, lastError string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if retryAfter < 100*time.Millisecond {
		retryAfter = time.Second
	}
	raw, err := json.Marshal(steps)
	if err != nil {
		return fmt.Errorf("pgstore: marshal compensation steps: %w", err)
	}
	q := `UPDATE compensation_tasks SET
    steps = $2::jsonb, status = 'pending',
    due_at = now() + ($3 * interval '1 millisecond'),
    claimed_by = '', last_error = $4, updated_at = now()
WHERE compensation_id = $1 AND claimed_by = $5 AND status = 'firing'`
	res, err := s.db.ExecContext(ctx, q, id, raw, retryAfter.Milliseconds(), lastError, owner)
	if err != nil {
		return fmt.Errorf("pgstore: requeue compensation: %w", err)
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return fmt.Errorf("pgstore: requeue compensation %s: claim lost", id)
	}
	return nil
}

// CompleteCompensation marks a compensation finished after its terminal tag
// has been emitted. status is "completed" when every undo step succeeded, or
// "failed" when at least one step exhausted its retries.
func (s *Store) CompleteCompensation(ctx context.Context, id, owner, status string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if status != "completed" {
		status = "failed"
	}
	res, err := s.db.ExecContext(ctx, `UPDATE compensation_tasks SET
    status = $3, claimed_by = '', completed_at = now(), updated_at = now()
WHERE compensation_id = $1 AND claimed_by = $2 AND status = 'firing'`,
		id, owner, status)
	if err != nil {
		return fmt.Errorf("pgstore: complete compensation: %w", err)
	}
	n, _ := res.RowsAffected()
	if n != 1 {
		return fmt.Errorf("pgstore: complete compensation %s: claim lost", id)
	}
	return nil
}

// ResetStaleCompensationClaims recovers tasks whose owner died between claim
// and emission, so a flow-engine Pod replacement never leaves a compensation stuck.
func (s *Store) ResetStaleCompensationClaims(ctx context.Context, olderThan time.Duration) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	if olderThan < time.Second {
		olderThan = time.Minute
	}
	res, err := s.db.ExecContext(ctx, `UPDATE compensation_tasks SET
    status = 'pending', claimed_by = '', updated_at = now()
WHERE status = 'firing' AND claimed_at < now() - ($1 * interval '1 millisecond')`,
		olderThan.Milliseconds())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ListCompensations returns the most recently created compensations for inspection.
func (s *Store) ListCompensations(ctx context.Context, limit int) ([]*CompensationTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+compensationColumns+`
FROM compensation_tasks ORDER BY created_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list compensations: %w", err)
	}
	defer rows.Close()
	out := []*CompensationTask{}
	for rows.Next() {
		c, err := scanCompensation(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan compensation: %w", err)
		}
		out = append(out, c)
	}
	return out, rows.Err()
}
