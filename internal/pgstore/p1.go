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

// WorkflowUpdate is one idempotent, validated update applied to a running
// workflow instance's state. The same update_id always returns the same fact.
type WorkflowUpdate struct {
	UpdateID   string          `json:"update_id"`
	WorkflowID string          `json:"workflow_id"`
	Name       string          `json:"name,omitempty"`
	Data       json.RawMessage `json:"data"`
	Status     string          `json:"status"`
	CreatedAt  time.Time       `json:"created_at"`
}

// ApplyWorkflowUpdate commits one update in a single PostgreSQL transaction:
// the idempotent update row, the WorkflowUpdateApplied history event, and the
// JSONB merge into workflow_executions.state. It returns (true, mergedState)
// when newly applied, or (false, existingState) when update_id was already
// used. A closed execution is rejected so closed history stays immutable.
func (s *Store) ApplyWorkflowUpdate(ctx context.Context, workflowID, updateID, name string, data json.RawMessage) (bool, json.RawMessage, error) {
	if err := s.ensure(ctx); err != nil {
		return false, nil, err
	}
	if workflowID == "" || updateID == "" {
		return false, nil, fmt.Errorf("pgstore: workflow_id and update_id are required")
	}
	if len(data) == 0 {
		data = json.RawMessage("{}")
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return false, nil, fmt.Errorf("pgstore: update data must be a JSON object")
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, nil, err
	}
	defer tx.Rollback()
	var existing []byte
	err = tx.QueryRowContext(ctx, `SELECT data FROM workflow_updates WHERE workflow_id = $1 AND update_id = $2`, workflowID, updateID).Scan(&existing)
	if err == nil {
		var execState []byte
		_ = tx.QueryRowContext(ctx, `SELECT state FROM workflow_executions WHERE workflow_id = $1`, workflowID).Scan(&execState)
		return false, append(json.RawMessage(nil), execState...), nil
	}
	if err != sql.ErrNoRows {
		return false, nil, fmt.Errorf("pgstore: check update: %w", err)
	}
	var status string
	err = tx.QueryRowContext(ctx, `SELECT status FROM workflow_executions WHERE workflow_id = $1`, workflowID).Scan(&status)
	if err == sql.ErrNoRows {
		return false, nil, fmt.Errorf("pgstore: workflow %q not found", workflowID)
	}
	if err != nil {
		return false, nil, fmt.Errorf("pgstore: check workflow: %w", err)
	}
	if status != "running" {
		return false, nil, fmt.Errorf("pgstore: workflow %q is %s, cannot apply update", workflowID, status)
	}
	res, err := tx.ExecContext(ctx, `INSERT INTO workflow_updates (update_id, workflow_id, name, data)
VALUES ($1,$2,$3,$4::jsonb) ON CONFLICT (workflow_id, update_id) DO NOTHING`, updateID, workflowID, name, string(data))
	if err != nil {
		return false, nil, fmt.Errorf("pgstore: insert update: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		var execState []byte
		_ = tx.QueryRowContext(ctx, `SELECT state FROM workflow_executions WHERE workflow_id = $1`, workflowID).Scan(&execState)
		return false, append(json.RawMessage(nil), execState...), nil
	}
	attrs, _ := json.Marshal(map[string]any{"update_id": updateID, "name": name, "data": obj})
	if err := insertHistoryTx(ctx, tx, &HistoryEvent{
		WorkflowID: workflowID,
		EventID:    "update:" + updateID,
		EventType:  EventWorkflowUpdateApplied,
		Attributes: attrs,
	}); err != nil {
		return false, nil, fmt.Errorf("pgstore: append update history: %w", err)
	}
	// Update payloads may only merge state. Tenant, business key and region
	// are isolation metadata owned by the execution record; letting an update
	// body overwrite them would move a workflow across tenant boundaries.
	var merged []byte
	if err := tx.QueryRowContext(ctx, `UPDATE workflow_executions SET
    state = state || $2::jsonb,
    updated_at = now()
WHERE workflow_id = $1
RETURNING state`, workflowID, string(data)).Scan(&merged); err != nil {
		return false, nil, fmt.Errorf("pgstore: merge update state: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return false, nil, fmt.Errorf("pgstore: commit update: %w", err)
	}
	return true, append(json.RawMessage(nil), merged...), nil
}

// ListWorkflowUpdates returns all applied updates for one workflow in order.
func (s *Store) ListWorkflowUpdates(ctx context.Context, workflowID string) ([]*WorkflowUpdate, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT update_id, workflow_id, name, data, status, created_at
FROM workflow_updates WHERE workflow_id = $1 ORDER BY created_at, update_id`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list updates: %w", err)
	}
	defer rows.Close()
	out := []*WorkflowUpdate{}
	for rows.Next() {
		u := &WorkflowUpdate{}
		var data []byte
		if err := rows.Scan(&u.UpdateID, &u.WorkflowID, &u.Name, &data, &u.Status, &u.CreatedAt); err != nil {
			return nil, err
		}
		u.Data = append(json.RawMessage(nil), data...)
		out = append(out, u)
	}
	return out, rows.Err()
}

// AuditEntry is one operational action on a workflow or schedule.
type AuditEntry struct {
	ID         int64           `json:"id"`
	WorkflowID string          `json:"workflow_id,omitempty"`
	TenantID   string          `json:"tenant_id,omitempty"`
	Actor      string          `json:"actor,omitempty"`
	Action     string          `json:"action"`
	Detail     json.RawMessage `json:"detail,omitempty"`
	CreatedAt  time.Time       `json:"created_at"`
}

// RecordAudit appends one immutable audit fact. Errors are returned to callers
// which may ignore non-critical audit failures without failing the main action.
func (s *Store) RecordAudit(ctx context.Context, workflowID, tenantID, actor, action string, detail any) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `INSERT INTO workflow_audit (workflow_id, tenant_id, actor, action, detail)
VALUES ($1,$2,$3,$4,$5::jsonb)`, workflowID, tenantID, actor, action, jsonOrEmpty(mustJSON(detail)))
	if err != nil {
		return fmt.Errorf("pgstore: record audit: %w", err)
	}
	return nil
}

// AuditFilter scopes an audit log query.
type AuditFilter struct {
	WorkflowID string
	TenantID   string
	Action     string
	Limit      int
}

// ListAudit returns the newest audit facts matching the filter.
func (s *Store) ListAudit(ctx context.Context, f AuditFilter) ([]*AuditEntry, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	where := []string{"TRUE"}
	args := []any{}
	add := func(col, val string) {
		if val != "" {
			args = append(args, val)
			where = append(where, col+" = $"+fmt.Sprint(len(args)))
		}
	}
	add("workflow_id", f.WorkflowID)
	add("tenant_id", f.TenantID)
	add("action", f.Action)
	args = append(args, limit)
	q := `SELECT id, workflow_id, tenant_id, actor, action, detail, created_at
FROM workflow_audit WHERE ` + joinAnd(where) + ` ORDER BY id DESC LIMIT $` + fmt.Sprint(len(args))
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list audit: %w", err)
	}
	defer rows.Close()
	out := []*AuditEntry{}
	for rows.Next() {
		a := &AuditEntry{}
		var detail []byte
		if err := rows.Scan(&a.ID, &a.WorkflowID, &a.TenantID, &a.Actor, &a.Action, &detail, &a.CreatedAt); err != nil {
			return nil, err
		}
		a.Detail = append(json.RawMessage(nil), detail...)
		out = append(out, a)
	}
	return out, rows.Err()
}

func joinAnd(parts []string) string {
	out := ""
	for i, p := range parts {
		if i > 0 {
			out += " AND "
		}
		out += p
	}
	return out
}

// ListPendingSubflowTasks returns pending parent tasks waiting on a child
// workflow, ordered by their deadline so timed-out parents are handled first.
func (s *Store) ListPendingSubflowTasks(ctx context.Context, limit int) ([]*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+activityColumns+`
FROM activity_tasks WHERE kind = 'subflow' AND status = 'pending'
ORDER BY due_at LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list pending subflows: %w", err)
	}
	defer rows.Close()
	out := []*ActivityTask{}
	for rows.Next() {
		t, err := scanActivity(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// SettleSubflowTask marks one parent subflow task with a terminal status.
func (s *Store) SettleSubflowTask(ctx context.Context, taskID, status, lastError string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    status = $2, last_error = $3, claimed_by = '', completed_at = now(), updated_at = now()
WHERE task_id = $1 AND status = 'pending'`, taskID, status, lastError)
	return err
}

// ReliabilityCounts backs /metrics with authoritative queue depths and
// execution status counts.
type ReliabilityCounts struct {
	ExecutionsByStatus map[string]int
	ExecutionsByFlow   map[string]int
	DecisionsPending   int
	DecisionsDead      int
	DispatchesPending  int
	ActivitiesPending  int
	SchedulesPaused    int
}

// CountReliability returns current queue and execution gauges.
func (s *Store) CountReliability(ctx context.Context) (*ReliabilityCounts, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	c := &ReliabilityCounts{
		ExecutionsByStatus: map[string]int{},
		ExecutionsByFlow:   map[string]int{},
	}
	rows, err := s.db.QueryContext(ctx, `SELECT status, flow_type, count(*) FROM workflow_executions GROUP BY status, flow_type`)
	if err != nil {
		return nil, err
	}
	for rows.Next() {
		var status, flow string
		var n int
		if err := rows.Scan(&status, &flow, &n); err != nil {
			rows.Close()
			return nil, err
		}
		c.ExecutionsByStatus[status] += n
		c.ExecutionsByFlow[flow] += n
	}
	rows.Close()
	count := func(q string, dest *int) error {
		return s.db.QueryRowContext(ctx, q).Scan(dest)
	}
	if err := count(`SELECT count(*) FROM decision_inbox WHERE status IN ('pending','claimed')`, &c.DecisionsPending); err != nil {
		return nil, err
	}
	if err := count(`SELECT count(*) FROM decision_inbox WHERE status = 'dead_letter'`, &c.DecisionsDead); err != nil {
		return nil, err
	}
	if err := count(`SELECT count(*) FROM dispatch_outbox WHERE status IN ('pending','claimed')`, &c.DispatchesPending); err != nil {
		return nil, err
	}
	if err := count(`SELECT count(*) FROM activity_tasks WHERE status IN ('pending','claimed')`, &c.ActivitiesPending); err != nil {
		return nil, err
	}
	if err := count(`SELECT count(*) FROM schedules WHERE paused = true`, &c.SchedulesPaused); err != nil {
		return nil, err
	}
	return c, nil
}
