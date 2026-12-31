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

// DecisionFilter scopes durable decision inbox inspection.
type DecisionFilter struct {
	Status     string
	WorkflowID string
	TenantID   string
	Limit      int
}

// ListDecisions returns decisions ordered newest first, optionally scoped by
// status, workflow and tenant. Tenant scoping joins workflow_executions so
// dead-letter decisions stay visible to the tenant that owns the workflow.
func (s *Store) ListDecisions(ctx context.Context, f DecisionFilter) ([]*Decision, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	limit := f.Limit
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := `SELECT ` + decisionColumns + ` FROM decision_inbox d`
	where := []string{"TRUE"}
	args := []any{}
	if f.Status != "" {
		args = append(args, f.Status)
		where = append(where, fmt.Sprintf("d.status = $%d", len(args)))
	}
	if f.WorkflowID != "" {
		args = append(args, f.WorkflowID)
		where = append(where, fmt.Sprintf("d.workflow_id = $%d", len(args)))
	}
	if f.TenantID != "" {
		args = append(args, f.TenantID)
		where = append(where, fmt.Sprintf(`EXISTS (SELECT 1 FROM workflow_executions e
            WHERE e.workflow_id = d.workflow_id AND e.tenant_id = $%d)`, len(args)))
	}
	args = append(args, limit)
	q += ` WHERE ` + joinAnd(where) + fmt.Sprintf(` ORDER BY d.created_at DESC LIMIT $%d`, len(args))
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list decisions: %w", err)
	}
	defer rows.Close()
	out := []*Decision{}
	for rows.Next() {
		d, err := scanDecision(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// RedriveDecision returns one dead-lettered decision to pending with a fresh
// attempt budget. The status guard makes concurrent redrives idempotent.
func (s *Store) RedriveDecision(ctx context.Context, decisionID string) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE decision_inbox SET
    status = 'pending', attempts = 0, due_at = now(), claimed_by = '',
    claimed_at = NULL, last_error = '', updated_at = now()
WHERE decision_id = $1 AND status = 'dead_letter'`, decisionID)
	if err != nil {
		return false, fmt.Errorf("pgstore: redrive decision: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// NoteCancelRequested persists a durable cancellation signal so every engine
// replica can abort its own in-flight HTTP calls for the workflow.
func (s *Store) NoteCancelRequested(ctx context.Context, workflowID string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE workflow_executions
SET cancel_requested_at = now(), updated_at = now()
WHERE workflow_id = $1 AND cancel_requested_at IS NULL`, workflowID)
	return err
}

// ListRecentCancelSignals returns workflows with a recent cancellation signal
// so replicas can propagate cancellation to locally running HTTP calls.
func (s *Store) ListRecentCancelSignals(ctx context.Context, within time.Duration, limit int) ([]string, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if within <= 0 {
		within = 10 * time.Minute
	}
	if limit <= 0 || limit > 200 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT workflow_id FROM workflow_executions
WHERE cancel_requested_at IS NOT NULL
  AND cancel_requested_at >= now() - ($1 * interval '1 millisecond')
ORDER BY cancel_requested_at DESC LIMIT $2`, within.Milliseconds(), limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list cancel signals: %w", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// SetWorkflowPaused flips a non-terminal execution between paused and running.
// Paused executions are excluded from durable decision/dispatch/wait claims.
func (s *Store) SetWorkflowPaused(ctx context.Context, workflowID string, paused bool) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	status := "running"
	var at any = nil
	if paused {
		status = "paused"
		at = time.Now().UTC()
	}
	res, err := s.db.ExecContext(ctx, `UPDATE workflow_executions SET
    status = $2, paused_at = $3, updated_at = now()
WHERE workflow_id = $1 AND status IN ('running','paused')`, workflowID, status, at)
	if err != nil {
		return fmt.Errorf("pgstore: set workflow paused: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		var cur string
		err := s.db.QueryRowContext(ctx, `SELECT status FROM workflow_executions WHERE workflow_id = $1`, workflowID).Scan(&cur)
		if err == sql.ErrNoRows {
			return fmt.Errorf("pgstore: workflow %q not found", workflowID)
		}
		if err != nil {
			return err
		}
		return fmt.Errorf("pgstore: workflow %q is %s, cannot pause or resume", workflowID, cur)
	}
	return nil
}

// ResetWorkflowFromEvent truncates authoritative history after the specified
// event, drops activities/dispatches scheduled after that point, and requeues
// the matching decision so the engine replays from that durable fact.
func (s *Store) ResetWorkflowFromEvent(ctx context.Context, workflowID, eventID string) (map[string]any, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var seq int64
	var eventType, tag, node string
	var occurred time.Time
	err = tx.QueryRowContext(ctx, `SELECT seq, event_type, tag, node_id, occurred_at FROM workflow_history
WHERE workflow_id = $1 AND event_id = $2 ORDER BY seq ASC LIMIT 1`, workflowID, eventID).
		Scan(&seq, &eventType, &tag, &node, &occurred)
	if err == sql.ErrNoRows {
		return nil, fmt.Errorf("pgstore: history event %q not found for workflow %q", eventID, workflowID)
	}
	if err != nil {
		return nil, err
	}
	curStatus := ""
	if err := tx.QueryRowContext(ctx, `SELECT status FROM workflow_executions WHERE workflow_id = $1`, workflowID).Scan(&curStatus); err == sql.ErrNoRows {
		return nil, fmt.Errorf("pgstore: workflow %q not found", workflowID)
	} else if err != nil {
		return nil, err
	}
	histRes, err := tx.ExecContext(ctx, `DELETE FROM workflow_history WHERE workflow_id = $1 AND seq > $2`, workflowID, seq)
	if err != nil {
		return nil, fmt.Errorf("pgstore: truncate history: %w", err)
	}
	deletedHistory, _ := histRes.RowsAffected()
	actRes, err := tx.ExecContext(ctx, `DELETE FROM activity_tasks
WHERE workflow_id = $1
  AND (status IN ('pending','claimed') OR COALESCE(completed_at, created_at) >= $2)`,
		workflowID, occurred)
	if err != nil {
		return nil, fmt.Errorf("pgstore: truncate activities: %w", err)
	}
	deletedActivities, _ := actRes.RowsAffected()
	dispRes, err := tx.ExecContext(ctx, `DELETE FROM dispatch_outbox
WHERE workflow_id = $1
  AND (status IN ('pending','claimed') OR COALESCE(completed_at, created_at) >= $2)`,
		workflowID, occurred)
	if err != nil {
		return nil, fmt.Errorf("pgstore: truncate dispatches: %w", err)
	}
	deletedDispatches, _ := dispRes.RowsAffected()
	decRes, err := tx.ExecContext(ctx, `UPDATE decision_inbox SET
    status = 'pending', attempts = 0, due_at = now(), claimed_by = '',
    claimed_at = NULL, last_error = ''
WHERE workflow_id = $1 AND event_id = $2 AND status IN ('completed','dead_letter','pending','claimed')`,
		workflowID, eventID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: requeue decision: %w", err)
	}
	requeuedDecisions, _ := decRes.RowsAffected()
	if _, err := tx.ExecContext(ctx, `UPDATE workflow_executions SET
    status = 'running', current_tag = $2, current_node = $3,
    last_error = '', result = '{}'::jsonb, closed_at = NULL, paused_at = NULL,
    cancel_requested_at = NULL,
    updated_at = now()
WHERE workflow_id = $1`, workflowID, tag, node); err != nil {
		return nil, fmt.Errorf("pgstore: reopen execution: %w", err)
	}
	resetAttrs, _ := json.Marshal(map[string]any{
		"event_id":            eventID,
		"previous_status":     curStatus,
		"deleted_history":     deletedHistory,
		"deleted_activities":  deletedActivities,
		"deleted_dispatches":  deletedDispatches,
		"requeued_decisions":  requeuedDecisions,
	})
	if err := insertHistoryTx(ctx, tx, &HistoryEvent{
		WorkflowID: workflowID,
		EventID:    fmt.Sprintf("execution:reset:%d", time.Now().UnixNano()),
		EventType:  EventWorkflowReset,
		Tag:        tag,
		NodeID:     node,
		Attributes: resetAttrs,
	}); err != nil {
		return nil, fmt.Errorf("pgstore: append reset history: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	return map[string]any{
		"workflow_id":        workflowID,
		"event_id":           eventID,
		"deleted_history":    deletedHistory,
		"deleted_activities": deletedActivities,
		"deleted_dispatches": deletedDispatches,
		"requeued_decisions": requeuedDecisions,
	}, nil
}

// LaunchRequest records one client-supplied request_id so retries of a launch
// API call reuse the original task ids instead of starting duplicate flows.
type LaunchRequest struct {
	RequestID   string          `json:"request_id"`
	TenantID    string          `json:"tenant_id,omitempty"`
	Flow        string          `json:"flow"`
	Count       int             `json:"count"`
	Status      string          `json:"status"`
	TaskIDs     []string        `json:"task_ids"`
	CreatedAt   time.Time       `json:"created_at"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
	RawTasks    json.RawMessage `json:"-"`
}

// ReserveLaunchRequest atomically claims a request_id. Only the caller that
// gets created=true launches the batch; duplicates inspect the returned row.
// A failed request, or a pending one abandoned for longer than the launch
// lease, with identical parameters can be reclaimed so a retry can complete.
func (s *Store) ReserveLaunchRequest(ctx context.Context, requestID, tenantID, flow string, count int) (bool, *LaunchRequest, error) {
	if err := s.ensure(ctx); err != nil {
		return false, nil, err
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO launch_requests (request_id, tenant_id, flow, count)
VALUES ($1,$2,$3,$4)
ON CONFLICT (request_id) DO UPDATE SET
    status = 'pending',
    task_ids = '[]'::jsonb,
    completed_at = NULL,
    created_at = now()
WHERE launch_requests.tenant_id = EXCLUDED.tenant_id
  AND launch_requests.flow = EXCLUDED.flow
  AND launch_requests.count = EXCLUDED.count
  AND (launch_requests.status = 'failed'
       OR (launch_requests.status = 'pending' AND launch_requests.created_at < now() - interval '2 minutes'))`,
		requestID, tenantID, flow, count)
	if err != nil {
		return false, nil, fmt.Errorf("pgstore: reserve launch request: %w", err)
	}
	n, _ := res.RowsAffected()
	req, err := s.GetLaunchRequest(ctx, requestID)
	return n > 0, req, err
}

// GetLaunchRequest returns one durable launch request by id, or nil.
func (s *Store) GetLaunchRequest(ctx context.Context, requestID string) (*LaunchRequest, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	r := &LaunchRequest{}
	var tasks []byte
	var completed sql.NullTime
	err := s.db.QueryRowContext(ctx, `SELECT request_id, tenant_id, flow, count, status,
    task_ids, created_at, completed_at FROM launch_requests WHERE request_id = $1`, requestID).
		Scan(&r.RequestID, &r.TenantID, &r.Flow, &r.Count, &r.Status,
			&tasks, &r.CreatedAt, &completed)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get launch request: %w", err)
	}
	r.RawTasks = append(json.RawMessage(nil), tasks...)
	_ = json.Unmarshal(tasks, &r.TaskIDs)
	if r.TaskIDs == nil {
		r.TaskIDs = []string{}
	}
	if completed.Valid {
		t := completed.Time
		r.CompletedAt = &t
	}
	return r, nil
}

// FinishLaunchRequest records the task ids produced by one launch request.
func (s *Store) FinishLaunchRequest(ctx context.Context, requestID string, taskIDs []string, status string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if status == "" {
		status = "completed"
	}
	encoded, err := json.Marshal(taskIDs)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `UPDATE launch_requests SET
    status = $2, task_ids = $3::jsonb, completed_at = now()
WHERE request_id = $1`, requestID, status, string(encoded))
	return err
}
