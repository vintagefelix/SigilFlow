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

	"github.com/lib/pq"
)

// Decision is one durable, idempotently recorded workflow decision input.
// Inbound trace events land here first (in PostgreSQL) before the consumer
// commits its Kafka offset; the engine's Scan loop turns them into history
// events and derived decisions with automatic retry on transient failures.
type Decision struct {
	DecisionID  string          `json:"decision_id"`
	WorkflowID  string          `json:"workflow_id"`
	EventID     string          `json:"event_id"`
	Payload     json.RawMessage `json:"payload"`
	Status      string          `json:"status"`
	Attempts    int             `json:"attempts"`
	MaxAttempts int             `json:"max_attempts"`
	DueAt       time.Time       `json:"due_at"`
	ClaimedBy   string          `json:"claimed_by,omitempty"`
	LastError   string          `json:"last_error,omitempty"`
	CreatedAt   time.Time       `json:"created_at"`
	CompletedAt *time.Time      `json:"completed_at,omitempty"`
}

const decisionColumns = `decision_id, workflow_id, event_id, payload, status, attempts,
    max_attempts, due_at, claimed_by, last_error, created_at, completed_at`

func scanDecision(sc interface{ Scan(...any) error }) (*Decision, error) {
	d := &Decision{}
	var payload []byte
	var completed sql.NullTime
	if err := sc.Scan(
		&d.DecisionID, &d.WorkflowID, &d.EventID, &payload, &d.Status,
		&d.Attempts, &d.MaxAttempts, &d.DueAt, &d.ClaimedBy, &d.LastError,
		&d.CreatedAt, &completed,
	); err != nil {
		return nil, err
	}
	if len(payload) > 0 {
		d.Payload = append(json.RawMessage(nil), payload...)
	}
	if completed.Valid {
		v := completed.Time
		d.CompletedAt = &v
	}
	return d, nil
}

// Dispatch is one durable intent to emit an activity through flow-agent
// /output/{tag}. It is written in the same PostgreSQL transaction as the
// activity task and its ActivityTaskScheduled history event, so the workflow
// history is authoritative before any external side effect is attempted.
type Dispatch struct {
	DispatchID   string            `json:"dispatch_id"`
	WorkflowID   string            `json:"workflow_id"`
	TaskID       string            `json:"task_id"`
	Tag          string            `json:"tag"`
	ParentSpanID string            `json:"parent_spanid,omitempty"`
	Body         string            `json:"body"`
	Headers      map[string]string `json:"headers"`
	TimeoutMS    int               `json:"timeout_ms"`
	Status       string            `json:"status"`
	Attempts     int               `json:"attempts"`
	MaxAttempts  int               `json:"max_attempts"`
	DueAt        time.Time         `json:"due_at"`
	ClaimedBy    string            `json:"claimed_by,omitempty"`
	LastError    string            `json:"last_error,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	CompletedAt  *time.Time        `json:"completed_at,omitempty"`
	Task         *ActivityTask     `json:"-"`
}

const dispatchColumns = `dispatch_id, workflow_id, task_id, tag, parent_spanid,
    body, headers, timeout_ms, status, attempts, max_attempts, due_at, claimed_by,
    last_error, created_at, completed_at`

func scanDispatch(sc interface{ Scan(...any) error }) (*Dispatch, error) {
	d := &Dispatch{}
	var hdrs []byte
	var completed sql.NullTime
	if err := sc.Scan(
		&d.DispatchID, &d.WorkflowID, &d.TaskID, &d.Tag, &d.ParentSpanID,
		&d.Body, &hdrs, &d.TimeoutMS, &d.Status, &d.Attempts, &d.MaxAttempts,
		&d.DueAt, &d.ClaimedBy, &d.LastError, &d.CreatedAt, &completed,
	); err != nil {
		return nil, err
	}
	d.Headers = map[string]string{}
	if len(hdrs) > 0 {
		_ = json.Unmarshal(hdrs, &d.Headers)
	}
	if completed.Valid {
		v := completed.Time
		d.CompletedAt = &v
	}
	return d, nil
}

// EnqueueDecision records one inbound trace event durably and idempotently.
// decisionID is workflow_id + ":" + event_id, so duplicate Kafka deliveries
// and retried HTTP posts collapse into one pending decision.
func (s *Store) EnqueueDecision(ctx context.Context, decisionID, workflowID, eventID string, payload []byte) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if decisionID == "" || workflowID == "" || eventID == "" {
		return false, fmt.Errorf("pgstore: decision id, workflow_id and event_id are required")
	}
	if len(payload) == 0 {
		payload = []byte("{}")
	}
	res, err := s.db.ExecContext(ctx, `INSERT INTO decision_inbox
    (decision_id, workflow_id, event_id, payload)
VALUES ($1, $2, $3, $4::jsonb)
ON CONFLICT (decision_id) DO NOTHING`, decisionID, workflowID, eventID, string(payload))
	if err != nil {
		return false, fmt.Errorf("pgstore: enqueue decision: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

// GetDecision returns one durable decision row by id, or nil when absent.
func (s *Store) GetDecision(ctx context.Context, decisionID string) (*Decision, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	d, err := scanDecision(s.db.QueryRowContext(ctx, `SELECT `+decisionColumns+`
FROM decision_inbox WHERE decision_id = $1`, decisionID))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get decision: %w", err)
	}
	return d, nil
}

// GetDispatch returns one durable dispatch intent by id, or nil when absent.
func (s *Store) GetDispatch(ctx context.Context, dispatchID string) (*Dispatch, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	d, err := scanDispatch(s.db.QueryRowContext(ctx, `SELECT `+dispatchColumns+`
FROM dispatch_outbox WHERE dispatch_id = $1`, dispatchID))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get dispatch: %w", err)
	}
	return d, nil
}

// ClaimDueDecisions atomically claims up to limit due decisions with
// FOR UPDATE SKIP LOCKED so several engine replicas share the inbox.
func (s *Store) ClaimDueDecisions(ctx context.Context, owner string, limit int) ([]*Decision, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := `UPDATE decision_inbox SET
    status = 'claimed', claimed_by = $1, claimed_at = now(),
    attempts = attempts + 1, updated_at = now()
WHERE decision_id IN (
    SELECT decision_id FROM decision_inbox d
    WHERE d.status = 'pending' AND d.due_at <= now()
      AND NOT EXISTS (SELECT 1 FROM workflow_executions e
                      WHERE e.workflow_id = d.workflow_id AND e.status = 'paused')
    ORDER BY d.due_at LIMIT $2 FOR UPDATE SKIP LOCKED
)
RETURNING ` + decisionColumns
	rows, err := s.db.QueryContext(ctx, q, owner, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim decisions: %w", err)
	}
	defer rows.Close()
	out := []*Decision{}
	for rows.Next() {
		d, err := scanDecision(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan decision: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}

// CompleteDecision closes one claimed decision after its history and derived
// state were persisted successfully.
func (s *Store) CompleteDecision(ctx context.Context, decisionID string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE decision_inbox SET
    status = 'completed', claimed_by = '', last_error = '',
    completed_at = now(), updated_at = now()
WHERE decision_id = $1 AND status = 'claimed'`, decisionID)
	return err
}

// ResetStaleDecisionClaims recovers claimed decisions whose owner died before
// completion, so a rolling upgrade or crash never strands a decision.
func (s *Store) ResetStaleDecisionClaims(ctx context.Context, olderThan time.Duration) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	if olderThan < time.Second {
		olderThan = 60 * time.Second
	}
	res, err := s.db.ExecContext(ctx, `UPDATE decision_inbox SET
    status = 'pending', claimed_by = '', updated_at = now()
WHERE status = 'claimed' AND claimed_at < now() - ($1 * interval '1 millisecond')`,
		olderThan.Milliseconds())
	if err != nil {
		return 0, fmt.Errorf("pgstore: reset stale decision claims: %w", err)
	}
	return res.RowsAffected()
}

// RequeueDecision releases a failed claim with capped exponential backoff, or
// moves it to dead_letter once max_attempts is exhausted. A dead-lettered
// decision remains queryable for diagnosis instead of vanishing.
func (s *Store) RequeueDecision(ctx context.Context, decisionID, lastError string, maxBackoffMS int) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if maxBackoffMS < 500 {
		maxBackoffMS = 8000
	}
	_, err := s.db.ExecContext(ctx, `UPDATE decision_inbox SET
    status = CASE WHEN attempts >= max_attempts THEN 'dead_letter' ELSE 'pending' END,
    due_at = now() + (LEAST($3::integer, GREATEST(250, 250) * POWER(2, LEAST(attempts - 1, 8))) * interval '1 millisecond'),
    claimed_by = '', last_error = $2, updated_at = now()
WHERE decision_id = $1 AND status = 'claimed'`, decisionID, lastError, maxBackoffMS)
	return err
}

// ClaimDueDispatches claims due outbox intents together with their activity
// tasks in one transaction. Both tables have their claim and attempt counter
// advanced atomically so a replica crash cannot desynchronize them.
func (s *Store) ClaimDueDispatches(ctx context.Context, owner string, limit int) ([]*Dispatch, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim dispatches: begin: %w", err)
	}
	defer tx.Rollback()
	dRows, err := tx.QueryContext(ctx, `UPDATE dispatch_outbox SET
    status = 'claimed', claimed_by = $1, claimed_at = now(),
    attempts = attempts + 1, updated_at = now()
WHERE dispatch_id IN (
    SELECT d.dispatch_id FROM dispatch_outbox d
    JOIN activity_tasks t ON t.task_id = d.task_id
    WHERE d.status = 'pending' AND d.due_at <= now()
      AND t.status = 'pending' AND t.due_at <= now()
      AND NOT EXISTS (SELECT 1 FROM workflow_executions e
                      WHERE e.workflow_id = d.workflow_id AND e.status = 'paused')
    ORDER BY d.due_at LIMIT $2 FOR UPDATE OF d, t SKIP LOCKED
)
RETURNING `+dispatchColumns, owner, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim dispatches: %w", err)
	}
	out := []*Dispatch{}
	taskIDs := make([]string, 0, limit)
	for dRows.Next() {
		d, err := scanDispatch(dRows)
		if err != nil {
			dRows.Close()
			return nil, fmt.Errorf("pgstore: scan dispatch: %w", err)
		}
		out = append(out, d)
		taskIDs = append(taskIDs, d.TaskID)
	}
	err = dRows.Err()
	dRows.Close()
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim dispatches rows: %w", err)
	}
	if len(out) == 0 {
		return out, tx.Commit()
	}
	tRows, err := tx.QueryContext(ctx, `UPDATE activity_tasks SET
    status = 'claimed', claimed_by = $1, claimed_at = now(),
    attempts = attempts + 1, updated_at = now()
WHERE task_id = ANY($2::text[])
RETURNING `+activityColumns, owner, pq.Array(taskIDs))
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim dispatch activities: %w", err)
	}
	tasks := map[string]*ActivityTask{}
	for tRows.Next() {
		t, err := scanActivity(tRows)
		if err != nil {
			tRows.Close()
			return nil, fmt.Errorf("pgstore: scan dispatch activity: %w", err)
		}
		tasks[t.TaskID] = t
	}
	err = tRows.Err()
	tRows.Close()
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim dispatch activity rows: %w", err)
	}
	for _, d := range out {
		d.Task = tasks[d.TaskID]
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("pgstore: claim dispatches commit: %w", err)
	}
	return out, nil
}

// CompleteDispatch settles an emitted activity in one transaction: the
// activity task, the outbox intent, and the completion history event (when
// provided) all become durable together. Every write is fenced on owner so a
// worker whose lease was already reclaimed cannot settle another worker's
// claim (the late result is dropped without appending history).
func (s *Store) CompleteDispatch(ctx context.Context, dispatchID, taskID, owner string, ev *HistoryEvent) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgstore: complete dispatch: begin: %w", err)
	}
	defer tx.Rollback()
	resAct, err := tx.ExecContext(ctx, `UPDATE activity_tasks SET
    status = 'completed', claimed_by = '', completed_at = now(), updated_at = now()
WHERE task_id = $1 AND status = 'claimed' AND claimed_by = $2`, taskID, owner)
	if err != nil {
		return fmt.Errorf("pgstore: complete dispatch activity: %w", err)
	}
	if n, _ := resAct.RowsAffected(); n == 0 {
		// Lease lost (reset and re-claimed elsewhere) or cancelled mid-flight.
		return nil
	}
	res, err := tx.ExecContext(ctx, `UPDATE dispatch_outbox SET
    status = 'completed', claimed_by = '', last_error = '',
    completed_at = now(), updated_at = now()
WHERE dispatch_id = $1 AND status = 'claimed' AND claimed_by = $2`, dispatchID, owner)
	if err != nil {
		return fmt.Errorf("pgstore: complete dispatch outbox: %w", err)
	}
	n, _ := res.RowsAffected()
	if n == 0 {
		// A Cancel (or a newer owner) settled this dispatch while the HTTP
		// call was in flight; drop the late result instead of appending a
		// completion event.
		return nil
	}
	if ev != nil {
		if err := insertHistoryTx(ctx, tx, ev); err != nil {
			return fmt.Errorf("pgstore: complete dispatch history: %w", err)
		}
	}
	return tx.Commit()
}

// RequeueDispatch releases a failed dispatch and its activity together, with
// the same backoff and final status ('pending' or 'failed'). Fenced on owner
// so a stale worker cannot reset a claim that a newer owner is now executing.
func (s *Store) RequeueDispatch(ctx context.Context, dispatchID, taskID, owner, lastError string, status string, dueAt time.Time) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgstore: requeue dispatch: begin: %w", err)
	}
	defer tx.Rollback()
	resAct, err := tx.ExecContext(ctx, `UPDATE activity_tasks SET
    status = $2, due_at = $3, claimed_by = '', last_error = $4, updated_at = now()
WHERE task_id = $1 AND status = 'claimed' AND claimed_by = $5`, taskID, status, dueAt, lastError, owner)
	if err != nil {
		return fmt.Errorf("pgstore: requeue dispatch activity: %w", err)
	}
	if n, _ := resAct.RowsAffected(); n == 0 {
		return nil
	}
	if _, err := tx.ExecContext(ctx, `UPDATE dispatch_outbox SET
    status = $2, due_at = $3, claimed_by = '', last_error = $4, updated_at = now()
WHERE dispatch_id = $1 AND status = 'claimed' AND claimed_by = $5`, dispatchID, status, dueAt, lastError, owner); err != nil {
		return fmt.Errorf("pgstore: requeue dispatch outbox: %w", err)
	}
	return tx.Commit()
}

// ResetStaleDispatchClaims recovers outbox intents whose owner died between
// claim and emission, matching ResetStaleActivityClaims. The lease is at
// least the task's own timeout plus a margin, so a legitimately slow call
// (timeout_ms > staleAfter) is never re-claimed while it is still running.
func (s *Store) ResetStaleDispatchClaims(ctx context.Context, olderThan time.Duration) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	if olderThan < time.Second {
		olderThan = 60 * time.Second
	}
	res, err := s.db.ExecContext(ctx, `UPDATE dispatch_outbox d SET
    status = 'pending', claimed_by = '', updated_at = now()
FROM activity_tasks t
WHERE t.task_id = d.task_id
  AND d.status = 'claimed'
  AND d.claimed_at < now() - (GREATEST($1::bigint, COALESCE(t.timeout_ms, 0)::bigint + 10000) * interval '1 millisecond')`,
		olderThan.Milliseconds())
	if err != nil {
		return 0, fmt.Errorf("pgstore: reset stale dispatch claims: %w", err)
	}
	return res.RowsAffected()
}

// CancelWorkflowDispatches cancels every unfinished dispatch intent of one
// workflow so a cancelled execution cannot emit further traffic.
func (s *Store) CancelWorkflowDispatches(ctx context.Context, workflowID string) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE dispatch_outbox SET
    status = 'cancelled', claimed_by = '', updated_at = now()
WHERE workflow_id = $1 AND status IN ('pending','claimed')`, workflowID)
	if err != nil {
		return 0, fmt.Errorf("pgstore: cancel workflow dispatches: %w", err)
	}
	return res.RowsAffected()
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("{}")
	}
	return b
}

// DispatchBackoff computes the capped exponential retry delay for a failed
// activity attempt, matching the SQL used previously by RequeueActivity.
func DispatchBackoff(attempts, backoffMS, maxBackoffMS int) time.Duration {
	if backoffMS < 500 {
		backoffMS = 500
	}
	if maxBackoffMS < 1 {
		maxBackoffMS = 8000
	}
	shift := attempts - 1
	if shift < 0 {
		shift = 0
	}
	if shift > 5 {
		shift = 5
	}
	delay := backoffMS
	for i := 0; i < shift; i++ {
		delay *= 2
	}
	if delay > maxBackoffMS {
		delay = maxBackoffMS
	}
	return time.Duration(delay) * time.Millisecond
}
