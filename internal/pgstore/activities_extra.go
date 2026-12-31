// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"database/sql"
	"fmt"
	"time"
)

// Wait activities are durable "waiting for an external actor" steps. They
// live in the same activity_tasks table as every other engine-owned step, but
// the generic claim loop skips kind='wait': the step only completes through
// the explicit completion API or expires when due_at passes.

// CompleteActivityWait marks one pending wait activity completed with the
// external result body. It returns nil when the wait is not pending (already
// completed, cancelled or timed out), so duplicate callbacks are harmless.
func (s *Store) CompleteActivityWait(ctx context.Context, workflowID, taskID, result string) (*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	q := `UPDATE activity_tasks SET
    status = 'completed', result = $3, claimed_by = '', completed_at = now(), updated_at = now()
WHERE workflow_id = $1 AND task_id = $2 AND kind = 'wait' AND status = 'pending'
RETURNING ` + activityColumns
	t, err := scanActivity(s.db.QueryRowContext(ctx, q, workflowID, taskID, result))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: complete wait: %w", err)
	}
	return t, nil
}

// FailActivityWait closes one pending wait activity as failed.
func (s *Store) FailActivityWait(ctx context.Context, workflowID, taskID, lastError string) (*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	q := `UPDATE activity_tasks SET
    status = 'failed', last_error = $3, claimed_by = '', completed_at = now(), updated_at = now()
WHERE workflow_id = $1 AND task_id = $2 AND kind = 'wait' AND status = 'pending'
RETURNING ` + activityColumns
	t, err := scanActivity(s.db.QueryRowContext(ctx, q, workflowID, taskID, lastError))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: fail wait: %w", err)
	}
	return t, nil
}

// HeartbeatActivityWait extends a pending wait's deadline by timeoutMS from
// now and records the heartbeat timestamp.
func (s *Store) HeartbeatActivityWait(ctx context.Context, workflowID, taskID string, timeoutMS int) (*ActivityTask, error) {
	return s.HeartbeatActivityWaitWithDetails(ctx, workflowID, taskID, timeoutMS, nil)
}

// HeartbeatActivityWaitWithDetails extends a pending wait's deadline and
// persists an arbitrary JSON checkpoint (heartbeat details). A heartbeat that
// arrives after the configured heartbeat_timeout_ms is rejected, so a stalled
// external actor cannot revive an expired wait.
func (s *Store) HeartbeatActivityWaitWithDetails(ctx context.Context, workflowID, taskID string, timeoutMS int, details []byte) (*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if timeoutMS < 1 {
		timeoutMS = 15000
	}
	q := `UPDATE activity_tasks SET
    due_at = now() + ($3 * interval '1 millisecond'),
    heartbeat_at = now(),
    heartbeat_details = CASE WHEN $4::jsonb <> '{}'::jsonb THEN $4::jsonb ELSE heartbeat_details END,
    updated_at = now()
WHERE workflow_id = $1 AND task_id = $2 AND kind = 'wait' AND status = 'pending'
  AND (heartbeat_timeout_ms = 0 OR heartbeat_at IS NULL OR heartbeat_at + (heartbeat_timeout_ms * interval '1 millisecond') >= now())
RETURNING ` + activityColumns
	t, err := scanActivity(s.db.QueryRowContext(ctx, q, workflowID, taskID, timeoutMS, jsonOrEmpty(details)))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: heartbeat wait: %w", err)
	}
	return t, nil
}

// SetWaitHeartbeatTimeout configures the maximum allowed gap between
// heartbeats on one pending wait. Zero disables the heartbeat timeout so only
// due_at governs expiry.
func (s *Store) SetWaitHeartbeatTimeout(ctx context.Context, workflowID, taskID string, timeoutMS int) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    heartbeat_timeout_ms = $3,
    due_at = CASE WHEN $3 > 0 THEN LEAST(due_at, now() + ($3 * interval '1 millisecond')) ELSE due_at END,
    updated_at = now()
WHERE workflow_id = $1 AND task_id = $2 AND kind = 'wait' AND status = 'pending'`,
		workflowID, taskID, timeoutMS)
	return err
}

// ExpireDueWaitActivities fails every pending wait activity whose deadline
// passed and returns the rows so the engine can record the timeout events.
func (s *Store) ExpireDueWaitActivities(ctx context.Context, limit int) ([]*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := `UPDATE activity_tasks SET
    status = 'failed', last_error = 'wait timed out',
    claimed_by = '', completed_at = now(), updated_at = now()
WHERE task_id IN (
    SELECT task_id FROM activity_tasks a
    WHERE a.kind = 'wait' AND a.status = 'pending'
      AND (a.due_at <= now()
           OR (a.heartbeat_timeout_ms > 0 AND a.heartbeat_at IS NOT NULL
               AND a.heartbeat_at + (a.heartbeat_timeout_ms * interval '1 millisecond') <= now()))
      AND NOT EXISTS (SELECT 1 FROM workflow_executions e
                      WHERE e.workflow_id = a.workflow_id AND e.status = 'paused')
    ORDER BY a.due_at LIMIT $1 FOR UPDATE SKIP LOCKED
)
RETURNING ` + activityColumns
	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: expire waits: %w", err)
	}
	defer rows.Close()
	out := []*ActivityTask{}
	for rows.Next() {
		t, err := scanActivity(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan expired wait: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// ListExpiredRunningExecutions returns running executions whose workflow
// deadline (from the flow's timeoutMs) has passed.
func (s *Store) ListExpiredRunningExecutions(ctx context.Context, limit int) ([]*WorkflowExecution, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+executionColumns+`
FROM workflow_executions
WHERE status = 'running' AND deadline_at IS NOT NULL AND deadline_at <= now()
ORDER BY deadline_at LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list expired executions: %w", err)
	}
	defer rows.Close()
	out := []*WorkflowExecution{}
	for rows.Next() {
		e, err := scanExecution(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan expired execution: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// DeleteFanoutForWorkflows removes fanout runs/items of the given workflows.
func (s *Store) DeleteFanoutForWorkflows(ctx context.Context, workflowIDs []string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if len(workflowIDs) == 0 {
		return nil
	}
	ph := placeholders(len(workflowIDs))
	args := make([]any, len(workflowIDs))
	for i, id := range workflowIDs {
		args[i] = id
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM fanout_items WHERE fanout_id IN
    (SELECT fanout_id FROM fanout_runs WHERE workflow_id IN (`+ph+`))`, args...); err != nil {
		return fmt.Errorf("pgstore: delete fanout items: %w", err)
	}
	if _, err := s.db.ExecContext(ctx, `DELETE FROM fanout_runs WHERE workflow_id IN (`+ph+`)`, args...); err != nil {
		return fmt.Errorf("pgstore: delete fanout runs: %w", err)
	}
	return nil
}

// PurgeWorkflowData deletes every durable row of the given closed workflows.
func (s *Store) PurgeWorkflowData(ctx context.Context, workflowIDs []string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if len(workflowIDs) == 0 {
		return nil
	}
	ph := placeholders(len(workflowIDs))
	args := make([]any, len(workflowIDs))
	for i, id := range workflowIDs {
		args[i] = id
	}
	for _, q := range []string{
		`DELETE FROM fanout_items WHERE fanout_id IN
    (SELECT fanout_id FROM fanout_runs WHERE workflow_id IN (` + ph + `))`,
		`DELETE FROM fanout_runs WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM compensation_tasks WHERE taskid IN (` + ph + `)`,
		`DELETE FROM dispatch_outbox WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM decision_inbox WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM activity_tasks WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_updates WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_audit WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_history WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_executions WHERE workflow_id IN (` + ph + `)`,
	} {
		if _, err := s.db.ExecContext(ctx, q, args...); err != nil {
			return fmt.Errorf("pgstore: purge workflows: %w", err)
		}
	}
	return nil
}

// ListClosedBefore returns terminal executions closed before cutoff, oldest
// first, for retention archiving and deletion.
func (s *Store) ListClosedBefore(ctx context.Context, cutoff time.Time, limit int) ([]*WorkflowExecution, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+executionColumns+`
FROM workflow_executions
WHERE status IN ('completed','failed','cancelled','timed_out','in_doubt')
  AND COALESCE(closed_at, updated_at) < $1
ORDER BY COALESCE(closed_at, updated_at) LIMIT $2`, cutoff, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list closed executions: %w", err)
	}
	defer rows.Close()
	out := []*WorkflowExecution{}
	for rows.Next() {
		e, err := scanExecution(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan closed execution: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// CountHistory returns the number of history events stored for one workflow.
func (s *Store) CountHistory(ctx context.Context, workflowID string) (int, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	var n int
	if err := s.db.QueryRowContext(ctx, `SELECT count(*) FROM workflow_history WHERE workflow_id = $1`, workflowID).Scan(&n); err != nil {
		return 0, fmt.Errorf("pgstore: count history: %w", err)
	}
	return n, nil
}

// TruncateHistory deletes all but the WorkflowExecutionStarted event and the
// most recent keepLast events. The caller has already appended a
// WorkflowExecutionContinuedAsNew snapshot event carrying execution state, so
// the visible history stays auditable while old per-hop noise is dropped.
func (s *Store) TruncateHistory(ctx context.Context, workflowID string, keepLast int) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	if keepLast < 2 {
		keepLast = 2
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, fmt.Errorf("pgstore: truncate history: %w", err)
	}
	defer tx.Rollback()
	var cutoff sql.NullInt64
	if err := tx.QueryRowContext(ctx, `SELECT MIN(seq) FROM (
    SELECT seq FROM workflow_history
    WHERE workflow_id = $1 AND event_type <> 'WorkflowExecutionStarted'
    ORDER BY occurred_at DESC, seq DESC LIMIT $2
) recent`, workflowID, keepLast).Scan(&cutoff); err != nil {
		return 0, fmt.Errorf("pgstore: truncate history cutoff: %w", err)
	}
	if !cutoff.Valid {
		return 0, nil
	}
	res, err := tx.ExecContext(ctx, `DELETE FROM workflow_history
WHERE workflow_id = $1 AND event_type <> 'WorkflowExecutionStarted' AND seq < $2`,
		workflowID, cutoff.Int64)
	if err != nil {
		return 0, fmt.Errorf("pgstore: truncate history delete: %w", err)
	}
	n, _ := res.RowsAffected()
	if err := tx.Commit(); err != nil {
		return 0, fmt.Errorf("pgstore: truncate history commit: %w", err)
	}
	return n, nil
}
