// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strconv"
	"strings"
	"time"
)

// WorkflowExecution is the authoritative per-instance state of one flow.
// workflow_id is the taskid propagated in every hop; run_id separates a
// single flow's replay attempts. A central workflow engine owns this row,
// derived from the append-only workflow_history and the catalog flowchart.
type WorkflowExecution struct {
	WorkflowID       string          `json:"workflow_id"`
	RunID            string          `json:"run_id"`
	FlowID           string          `json:"flow_id,omitempty"`
	FlowType         string          `json:"flow_type,omitempty"`
	Status           string          `json:"status"`
	CurrentTag       string          `json:"current_tag,omitempty"`
	CurrentNode      string          `json:"current_node,omitempty"`
	Input            json.RawMessage `json:"input,omitempty"`
	Result           json.RawMessage `json:"result,omitempty"`
	LastError        string          `json:"last_error,omitempty"`
	GraphVersion     int             `json:"graph_version,omitempty"`
	GraphSnapshot    json.RawMessage `json:"graph_snapshot,omitempty"`
	ParentWorkflowID string          `json:"parent_workflow_id,omitempty"`
	ParentNode       string          `json:"parent_node,omitempty"`
	ParentRunID      string          `json:"parent_run_id,omitempty"`
	State            json.RawMessage `json:"state,omitempty"`
	TenantID         string          `json:"tenant_id,omitempty"`
	BusinessKey      string          `json:"business_key,omitempty"`
	Region           string          `json:"region,omitempty"`
	DeadlineAt         *time.Time      `json:"deadline_at,omitempty"`
	CancelRequestedAt  *time.Time      `json:"cancel_requested_at,omitempty"`
	PausedAt           *time.Time      `json:"paused_at,omitempty"`
	StartedAt        time.Time       `json:"started_at"`
	UpdatedAt        time.Time       `json:"updated_at"`
	ClosedAt         *time.Time      `json:"closed_at,omitempty"`
}

// HistoryEvent is one immutable fact in a workflow's event history. event_id
// is deterministic (spanid:phase[:tag]) so duplicate Kafka deliveries and
// sidecar retries cannot append the same event twice. scheduled_event_id
// links a completion back to the scheduling event (Temporal-style linkage).
type HistoryEvent struct {
	Seq              int64           `json:"seq"`
	WorkflowID       string          `json:"workflow_id"`
	RunID            string          `json:"run_id"`
	EventID          string          `json:"event_id"`
	EventType        string          `json:"event_type"`
	Tag              string          `json:"tag,omitempty"`
	EdgeID           string          `json:"edge_id,omitempty"`
	NodeID           string          `json:"node_id,omitempty"`
	SpanID           string          `json:"span_id,omitempty"`
	ParentSpanID     string          `json:"parent_span_id,omitempty"`
	ScheduledEventID string          `json:"scheduled_event_id,omitempty"`
	Attributes       json.RawMessage `json:"attributes,omitempty"`
	CreatedAt        time.Time       `json:"created_at"`
	// OccurredAt is when the event actually happened (hop timestamp or engine
	// decision time), independent of when it was persisted. History is ordered
	// by OccurredAt so asynchronous trace delivery cannot reorder it.
	OccurredAt time.Time `json:"occurred_at"`
}

// Event type names mirror the Temporal vocabulary so the history can be
// replayed by any replica without consulting the ephemeral Kafka read model.
const (
	EventExecutionStarted      = "WorkflowExecutionStarted"
	EventActivityTaskScheduled = "ActivityTaskScheduled"
	EventActivityTaskStarted   = "ActivityTaskStarted"
	EventActivityTaskCompleted = "ActivityTaskCompleted"
	EventActivityTaskFailed    = "ActivityTaskFailed"
	EventTimerStarted          = "TimerStarted"
	EventTimerFired            = "TimerFired"
	EventTimerCancelled        = "TimerCancelled"
	EventSignalReceived        = "SignalReceived"
	EventWorkflowDecision      = "WorkflowDecisionRecorded"
	EventWorkflowCompleted     = "WorkflowExecutionCompleted"
	EventWorkflowFailed        = "WorkflowExecutionFailed"
	EventWorkflowCancelled     = "WorkflowExecutionCancelled"
	EventWorkflowReset         = "WorkflowExecutionReset"
	EventActivityTaskTimedOut  = "ActivityTaskTimedOut"
	EventWorkflowTimedOut      = "WorkflowExecutionTimedOut"
	EventHistoryContinued      = "WorkflowExecutionContinuedAsNew"
	EventWaitStarted           = "WaitStarted"
	EventWaitCompleted         = "WaitCompleted"
	EventWaitFailed            = "WaitFailed"
	EventWaitTimedOut          = "WaitTimedOut"
	EventFanoutStarted         = "FanoutStarted"
	EventFanoutCompleted       = "FanoutCompleted"
	EventFanoutFailed          = "FanoutFailed"
	EventWorkflowUpdateApplied = "WorkflowUpdateApplied"
	EventChildWorkflowStarted  = "ChildWorkflowStarted"
	EventChildWorkflowCompleted = "ChildWorkflowCompleted"
	EventChildWorkflowFailed   = "ChildWorkflowFailed"
	EventHeartbeatReceived     = "ActivityHeartbeatReceived"
)

// ActivityTask is one durable unit of work owned by the central workflow
// engine. Kind distinguishes forward retries, timers, compensation steps,
// graph-driven continuation and signals; one claim loop with
// FOR UPDATE SKIP LOCKED drives all of them through the /output/{tag}.
type ActivityTask struct {
	TaskID             string            `json:"task_id"`
	WorkflowID         string            `json:"workflow_id"`
	RunID              string            `json:"run_id"`
	Kind               string            `json:"kind"`
	Tag                string            `json:"tag"`
	EdgeID             string            `json:"edge_id,omitempty"`
	ToNode             string            `json:"to_node,omitempty"`
	Status             string            `json:"status"`
	Attempts           int               `json:"attempts"`
	MaxAttempts        int               `json:"max_attempts"`
	DueAt              time.Time         `json:"due_at"`
	BackoffMS          int               `json:"backoff_ms"`
	ClaimedBy          string            `json:"claimed_by,omitempty"`
	ParentSpanID       string            `json:"parent_spanid,omitempty"`
	Body               string            `json:"body"`
	Headers            map[string]string `json:"headers"`
	LastError          string            `json:"last_error,omitempty"`
	TimeoutMS          int               `json:"timeout_ms,omitempty"`
	MaxBackoffMS       int               `json:"max_backoff_ms,omitempty"`
	RetryableStatus    string            `json:"retryable_status,omitempty"`
	NonRetryableStatus string            `json:"non_retryable_status,omitempty"`
	Result             string            `json:"result,omitempty"`
	HeartbeatAt        *time.Time        `json:"heartbeat_at,omitempty"`
	HeartbeatDetails   json.RawMessage   `json:"heartbeat_details,omitempty"`
	HeartbeatTimeoutMS int               `json:"heartbeat_timeout_ms,omitempty"`
	CreatedAt          time.Time         `json:"created_at"`
	CompletedAt        *time.Time        `json:"completed_at,omitempty"`
}

const executionColumns = `workflow_id, run_id, flow_id, flow_type, status, current_tag,
    current_node, input, result, last_error, graph_version, graph_snapshot,
    parent_workflow_id, parent_node, parent_run_id, state, tenant_id, business_key, region,
    deadline_at, cancel_requested_at, paused_at, started_at, updated_at, closed_at`

func scanExecution(sc interface{ Scan(...any) error }) (*WorkflowExecution, error) {
	e := &WorkflowExecution{}
	var input, result, snapshot, state []byte
	var closed, deadline, cancelReq, paused sql.NullTime
	if err := sc.Scan(
		&e.WorkflowID, &e.RunID, &e.FlowID, &e.FlowType, &e.Status,
		&e.CurrentTag, &e.CurrentNode, &input, &result, &e.LastError,
		&e.GraphVersion, &snapshot, &e.ParentWorkflowID, &e.ParentNode, &e.ParentRunID,
		&state, &e.TenantID, &e.BusinessKey, &e.Region, &deadline,
		&cancelReq, &paused, &e.StartedAt, &e.UpdatedAt, &closed,
	); err != nil {
		return nil, err
	}
	if cancelReq.Valid {
		t := cancelReq.Time
		e.CancelRequestedAt = &t
	}
	if paused.Valid {
		t := paused.Time
		e.PausedAt = &t
	}
	if len(snapshot) > 0 {
		e.GraphSnapshot = append(json.RawMessage(nil), snapshot...)
	}
	if len(state) > 0 {
		e.State = append(json.RawMessage(nil), state...)
	}
	if deadline.Valid {
		t := deadline.Time
		e.DeadlineAt = &t
	}
	if len(input) > 0 {
		e.Input = append(json.RawMessage(nil), input...)
	}
	if len(result) > 0 {
		e.Result = append(json.RawMessage(nil), result...)
	}
	if closed.Valid {
		t := closed.Time
		e.ClosedAt = &t
	}
	return e, nil
}

const historyColumns = `seq, workflow_id, run_id, event_id, event_type, tag, edge_id,
    node_id, span_id, parent_span_id, scheduled_event_id, attributes, created_at, occurred_at`

// historyListSQL returns an execution's history in causal order: OccurredAt is
// the hop/decision time, so async Kafka delivery cannot reorder events.
const historyListSQL = `SELECT ` + historyColumns + `
FROM workflow_history WHERE workflow_id = $1
ORDER BY CASE WHEN event_type = 'WorkflowExecutionStarted' THEN 0 ELSE 1 END,
         occurred_at ASC, seq ASC LIMIT $2`

func scanHistory(sc interface{ Scan(...any) error }) (*HistoryEvent, error) {
	e := &HistoryEvent{}
	var attrs []byte
	if err := sc.Scan(
		&e.Seq, &e.WorkflowID, &e.RunID, &e.EventID, &e.EventType,
		&e.Tag, &e.EdgeID, &e.NodeID, &e.SpanID, &e.ParentSpanID,
		&e.ScheduledEventID, &attrs, &e.CreatedAt, &e.OccurredAt,
	); err != nil {
		return nil, err
	}
	if len(attrs) > 0 {
		e.Attributes = append(json.RawMessage(nil), attrs...)
	}
	return e, nil
}

const activityColumns = `task_id, workflow_id, run_id, kind, tag, edge_id, to_node,
    status, attempts, max_attempts, due_at, backoff_ms, claimed_by, parent_spanid,
    body, headers, last_error, timeout_ms, max_backoff_ms, retryable_status,
    non_retryable_status, result, heartbeat_at, heartbeat_details, heartbeat_timeout_ms,
    created_at, completed_at`

func scanActivity(sc interface{ Scan(...any) error }) (*ActivityTask, error) {
	t := &ActivityTask{}
	var hdrs, details []byte
	var completed, heartbeat sql.NullTime
	if err := sc.Scan(
		&t.TaskID, &t.WorkflowID, &t.RunID, &t.Kind, &t.Tag, &t.EdgeID, &t.ToNode,
		&t.Status, &t.Attempts, &t.MaxAttempts, &t.DueAt, &t.BackoffMS,
		&t.ClaimedBy, &t.ParentSpanID, &t.Body, &hdrs, &t.LastError,
		&t.TimeoutMS, &t.MaxBackoffMS, &t.RetryableStatus, &t.NonRetryableStatus,
		&t.Result, &heartbeat, &details, &t.HeartbeatTimeoutMS, &t.CreatedAt, &completed,
	); err != nil {
		return nil, err
	}
	t.Headers = map[string]string{}
	if len(hdrs) > 0 {
		_ = json.Unmarshal(hdrs, &t.Headers)
	}
	if len(details) > 0 {
		t.HeartbeatDetails = append(json.RawMessage(nil), details...)
	}
	if completed.Valid {
		v := completed.Time
		t.CompletedAt = &v
	}
	if heartbeat.Valid {
		v := heartbeat.Time
		t.HeartbeatAt = &v
	}
	return t, nil
}

func jsonOrEmpty(raw []byte) string {
	if len(raw) == 0 {
		return "{}"
	}
	return string(raw)
}

func nullableTime(t *time.Time) any {
	if t == nil {
		return nil
	}
	return *t
}

// StartWorkflow creates one authoritative execution row idempotently.
// workflow_id is the flow's taskid; a duplicate start returns false.
func (s *Store) StartWorkflow(ctx context.Context, e *WorkflowExecution) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if e.WorkflowID == "" {
		return false, fmt.Errorf("pgstore: workflow_id is required")
	}
	if e.RunID == "" {
		e.RunID = "1"
	}
	if e.Status == "" {
		e.Status = "running"
	}
	q := `INSERT INTO workflow_executions
    (workflow_id, run_id, flow_id, flow_type, status, current_tag, current_node,
     input, result, last_error, graph_version, graph_snapshot, parent_workflow_id, parent_node,
     parent_run_id, state, tenant_id, business_key, region, deadline_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9::jsonb,$10,$11,$12::jsonb,$13,$14,$15,
        $16::jsonb,$17,$18,$19,$20)
ON CONFLICT (workflow_id) DO NOTHING`
	res, err := s.db.ExecContext(ctx, q,
		e.WorkflowID, e.RunID, e.FlowID, e.FlowType, e.Status, e.CurrentTag, e.CurrentNode,
		jsonOrEmpty(e.Input), jsonOrEmpty(e.Result), e.LastError, e.GraphVersion,
		jsonOrEmpty(e.GraphSnapshot), e.ParentWorkflowID, e.ParentNode, e.ParentRunID,
		jsonOrEmpty(e.State), e.TenantID, e.BusinessKey, e.Region,
		nullableTime(e.DeadlineAt),
	)
	if err != nil {
		return false, fmt.Errorf("pgstore: start workflow: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, err
}

// AppendHistory appends one immutable history event idempotently.
// Returns true when the event was newly inserted.
func (s *Store) AppendHistory(ctx context.Context, e *HistoryEvent) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if err := normalizeHistoryEvent(e); err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx, historyInsertSQL, historyArgs(e)...)
	if err != nil {
		return false, fmt.Errorf("pgstore: append history: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}

const historyInsertSQL = `INSERT INTO workflow_history
    (workflow_id, run_id, event_id, event_type, tag, edge_id, node_id,
     span_id, parent_span_id, scheduled_event_id, attributes, occurred_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11::jsonb,$12)
ON CONFLICT (workflow_id, run_id, event_id) DO NOTHING`

func normalizeHistoryEvent(e *HistoryEvent) error {
	if e.WorkflowID == "" || e.EventID == "" || e.EventType == "" {
		return fmt.Errorf("pgstore: history workflow_id, event_id and event_type are required")
	}
	if e.RunID == "" {
		e.RunID = "1"
	}
	if e.OccurredAt.IsZero() {
		e.OccurredAt = time.Now()
	}
	return nil
}

func historyArgs(e *HistoryEvent) []any {
	return []any{
		e.WorkflowID, e.RunID, e.EventID, e.EventType, e.Tag, e.EdgeID, e.NodeID,
		e.SpanID, e.ParentSpanID, e.ScheduledEventID, jsonOrEmpty(e.Attributes), e.OccurredAt,
	}
}

func insertHistoryTx(ctx context.Context, tx *sql.Tx, e *HistoryEvent) error {
	if err := normalizeHistoryEvent(e); err != nil {
		return err
	}
	_, err := tx.ExecContext(ctx, historyInsertSQL, historyArgs(e)...)
	return err
}

// ListHistory returns one execution's history in append order.
func (s *Store) ListHistory(ctx context.Context, workflowID string, limit int) ([]*HistoryEvent, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 2000 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, historyListSQL, workflowID, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list history: %w", err)
	}
	defer rows.Close()
	out := []*HistoryEvent{}
	for rows.Next() {
		e, err := scanHistory(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan history: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListHistoryAll returns the complete history of one execution in causal
// order. Operator reset needs the full log because the target event may be
// older than the first page.
func (s *Store) ListHistoryAll(ctx context.Context, workflowID string) ([]*HistoryEvent, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+historyColumns+`
FROM workflow_history WHERE workflow_id = $1
ORDER BY CASE WHEN event_type = 'WorkflowExecutionStarted' THEN 0 ELSE 1 END,
         occurred_at ASC, seq ASC`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list history: %w", err)
	}
	defer rows.Close()
	out := []*HistoryEvent{}
	for rows.Next() {
		e, err := scanHistory(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan history: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// GetExecution returns one authoritative execution state, or nil.
func (s *Store) GetExecution(ctx context.Context, workflowID string) (*WorkflowExecution, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	e, err := scanExecution(s.db.QueryRowContext(ctx, `SELECT `+executionColumns+`
FROM workflow_executions WHERE workflow_id = $1`, workflowID))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get execution: %w", err)
	}
	return e, nil
}

// ListExecutions returns the most recently updated workflow executions.
func (s *Store) ListExecutions(ctx context.Context, limit int) ([]*WorkflowExecution, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+executionColumns+`
FROM workflow_executions ORDER BY updated_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list executions: %w", err)
	}
	defer rows.Close()
	out := []*WorkflowExecution{}
	for rows.Next() {
		e, err := scanExecution(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan execution: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ExecutionCursor is an opaque keyset paging position for the authoritative
// execution list. OFFSET becomes O(n) on deep pages; (updated_at, workflow_id)
// seeks through workflow_executions_updated_idx instead.
type ExecutionCursor struct {
	UpdatedAt  time.Time `json:"updated_at"`
	WorkflowID string    `json:"workflow_id"`
}

// EncodeExecutionCursor serializes a cursor for the next page of executions.
func EncodeExecutionCursor(c *ExecutionCursor) (string, error) {
	if c == nil || c.WorkflowID == "" || c.UpdatedAt.IsZero() {
		return "", nil
	}
	b, err := json.Marshal(c)
	if err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}

// DecodeExecutionCursor parses an opaque cursor from a visibility query.
func DecodeExecutionCursor(raw string) (*ExecutionCursor, error) {
	if raw == "" {
		return nil, nil
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return nil, fmt.Errorf("invalid cursor: %w", err)
	}
	var c ExecutionCursor
	if err := json.Unmarshal(b, &c); err != nil {
		return nil, fmt.Errorf("invalid cursor: %w", err)
	}
	if c.WorkflowID == "" || c.UpdatedAt.IsZero() {
		return nil, fmt.Errorf("invalid cursor: missing updated_at or workflow_id")
	}
	return &c, nil
}

// ExecutionFilter is the Visibility query for workflow executions. All fields
// are optional; empty values mean "any". Tenant scoping is applied whenever
// TenantID is set so one tenant never sees another tenant's executions.
type ExecutionFilter struct {
	Status           string
	FlowType         string
	FlowID           string
	TenantID         string
	BusinessKey      string
	Region           string
	ParentWorkflowID string
	Since            *time.Time
	Until            *time.Time
	Limit            int
	Offset           int
	Cursor           *ExecutionCursor
}

// ListExecutionsFiltered implements Visibility / search attributes over the
// authoritative execution table with SQL-side filtering and paging. When
// Cursor is set, keyset pagination replaces OFFSET so deep pages stay O(limit).
func (s *Store) ListExecutionsFiltered(ctx context.Context, f ExecutionFilter) ([]*WorkflowExecution, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	limit := f.Limit
	if limit <= 0 || limit > 501 {
		limit = 100
	}
	where := []string{"TRUE"}
	args := []any{}
	add := func(col string, val string) {
		if val != "" {
			args = append(args, val)
			where = append(where, col+" = $"+strconv.Itoa(len(args)))
		}
	}
	add("status", f.Status)
	add("flow_type", f.FlowType)
	add("flow_id", f.FlowID)
	add("tenant_id", f.TenantID)
	add("business_key", f.BusinessKey)
	add("region", f.Region)
	add("parent_workflow_id", f.ParentWorkflowID)
	if f.Since != nil {
		args = append(args, *f.Since)
		where = append(where, "started_at >= $"+strconv.Itoa(len(args)))
	}
	if f.Until != nil {
		args = append(args, *f.Until)
		where = append(where, "started_at <= $"+strconv.Itoa(len(args)))
	}
	if f.Cursor != nil && !f.Cursor.UpdatedAt.IsZero() && f.Cursor.WorkflowID != "" {
		args = append(args, f.Cursor.UpdatedAt, f.Cursor.WorkflowID)
		tsArg := "$" + strconv.Itoa(len(args)-1)
		idArg := "$" + strconv.Itoa(len(args))
		where = append(where, "(updated_at, workflow_id) < ("+tsArg+", "+idArg+")")
	}
	args = append(args, limit)
	limitArg := "$" + strconv.Itoa(len(args))
	q := `SELECT ` + executionColumns + ` FROM workflow_executions WHERE ` +
		strings.Join(where, " AND ") +
		` ORDER BY updated_at DESC, workflow_id DESC LIMIT ` + limitArg
	if f.Cursor == nil {
		args = append(args, f.Offset)
		q += ` OFFSET $` + strconv.Itoa(len(args))
	}
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list executions filtered: %w", err)
	}
	defer rows.Close()
	out := []*WorkflowExecution{}
	for rows.Next() {
		e, err := scanExecution(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan execution: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListExecutionsPage returns one page plus the opaque cursor for the next one.
// It fetches limit+1 rows to detect whether more data exists without a COUNT
// sweep over the whole table.
func (s *Store) ListExecutionsPage(ctx context.Context, f ExecutionFilter) ([]*WorkflowExecution, string, error) {
	limit := f.Limit
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	f.Limit = limit + 1
	rows, err := s.ListExecutionsFiltered(ctx, f)
	if err != nil {
		return nil, "", err
	}
	next := ""
	if len(rows) > limit {
		rows = rows[:limit]
		last := rows[len(rows)-1]
		next, err = EncodeExecutionCursor(&ExecutionCursor{
			UpdatedAt:  last.UpdatedAt,
			WorkflowID: last.WorkflowID,
		})
		if err != nil {
			return nil, "", err
		}
	}
	return rows, next, nil
}

// ListChildren returns direct child executions of one parent workflow.
func (s *Store) ListChildren(ctx context.Context, parentID string) ([]*WorkflowExecution, error) {
	return s.ListExecutionsFiltered(ctx, ExecutionFilter{ParentWorkflowID: parentID, Limit: 500})
}

// ListRunningExecutions returns non-terminal executions, optionally filtered
// by flow type. The workflow engine scans it for history-driven decisions.
func (s *Store) ListRunningExecutions(ctx context.Context, flowType string, limit int) ([]*WorkflowExecution, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+executionColumns+`
FROM workflow_executions
WHERE status = 'running' AND ($1 = '' OR flow_type = $1)
ORDER BY updated_at DESC LIMIT $2`, flowType, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list running executions: %w", err)
	}
	defer rows.Close()
	out := []*WorkflowExecution{}
	for rows.Next() {
		e, err := scanExecution(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan execution: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// ListTimerActivities returns unified timer activity rows, newest first. Timer
// state lives only in activity_tasks; there is no second timer table.
func (s *Store) ListTimerActivities(ctx context.Context, limit int) ([]*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+activityColumns+`
FROM activity_tasks WHERE kind = 'timer'
ORDER BY created_at DESC LIMIT $1`, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list timer activities: %w", err)
	}
	defer rows.Close()
	out := []*ActivityTask{}
	for rows.Next() {
		t, err := scanActivity(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan timer activity: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// UpdateExecution advances the authoritative execution state. A closed
// execution is never reopened by a stale event.
func (s *Store) UpdateExecution(ctx context.Context, e *WorkflowExecution) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	q := `UPDATE workflow_executions SET
    flow_id = CASE WHEN $2 <> '' THEN $2 ELSE flow_id END,
    flow_type = CASE WHEN $3 <> '' THEN $3 ELSE flow_type END,
    status = $4,
    current_tag = $5,
    current_node = $6,
    result = CASE WHEN $7::jsonb <> '{}'::jsonb THEN $7::jsonb ELSE result END,
    last_error = $8,
    graph_version = CASE WHEN $9 > 0 THEN $9 ELSE graph_version END,
    state = CASE WHEN $10::jsonb <> '{}'::jsonb THEN state || $10::jsonb ELSE state END,
    tenant_id = CASE WHEN $11 <> '' THEN $11 ELSE tenant_id END,
    business_key = CASE WHEN $12 <> '' THEN $12 ELSE business_key END,
    region = CASE WHEN $13 <> '' THEN $13 ELSE region END,
    cancel_requested_at = COALESCE($14::timestamptz, cancel_requested_at),
    paused_at = CASE WHEN $15::timestamptz IS NOT NULL THEN $15::timestamptz
                     WHEN $4 = 'paused' THEN COALESCE(paused_at, now()) ELSE NULL END,
    closed_at = CASE WHEN $4 IN ('completed','failed','cancelled','timed_out') THEN COALESCE(closed_at, now()) ELSE NULL END,
    updated_at = now()
WHERE workflow_id = $1 AND status NOT IN ('completed','failed','cancelled','in_doubt','timed_out')`
	if _, err := s.db.ExecContext(ctx, q,
		e.WorkflowID, e.FlowID, e.FlowType, e.Status, e.CurrentTag, e.CurrentNode,
		jsonOrEmpty(e.Result), e.LastError, e.GraphVersion,
		jsonOrEmpty(e.State), e.TenantID, e.BusinessKey, e.Region,
		nullableTime(e.CancelRequestedAt), nullableTime(e.PausedAt),
	); err != nil {
		return fmt.Errorf("pgstore: update execution: %w", err)
	}
	return nil
}

// EnqueueActivity creates one durable activity task idempotently.
func (s *Store) EnqueueActivity(ctx context.Context, t *ActivityTask) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if t.TaskID == "" || t.WorkflowID == "" || t.Kind == "" {
		return false, fmt.Errorf("pgstore: activity task_id, workflow_id and kind are required")
	}
	if t.RunID == "" {
		t.RunID = "1"
	}
	if t.Status == "" {
		t.Status = "pending"
	}
	if t.MaxAttempts < 1 {
		t.MaxAttempts = 5
	}
	if t.BackoffMS < 1 {
		t.BackoffMS = 500
	}
	if t.TimeoutMS < 1 {
		t.TimeoutMS = 15000
	}
	if t.MaxBackoffMS < 1 {
		t.MaxBackoffMS = 8000
	}
	if t.DueAt.IsZero() {
		t.DueAt = time.Now().UTC()
	}
	hdrs, err := json.Marshal(t.Headers)
	if err != nil {
		return false, fmt.Errorf("pgstore: marshal activity headers: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("pgstore: enqueue activity: begin: %w", err)
	}
	defer tx.Rollback()
	q := `INSERT INTO activity_tasks
    (task_id, workflow_id, run_id, kind, tag, edge_id, to_node, status,
     max_attempts, due_at, backoff_ms, parent_spanid, body, headers,
     timeout_ms, max_backoff_ms, retryable_status, non_retryable_status,
     heartbeat_details, heartbeat_timeout_ms)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,$15,$16,$17,$18,$19::jsonb,$20)
ON CONFLICT (task_id) DO NOTHING`
	res, err := tx.ExecContext(ctx, q,
		t.TaskID, t.WorkflowID, t.RunID, t.Kind, t.Tag, t.EdgeID, t.ToNode,
		t.Status, t.MaxAttempts, t.DueAt, t.BackoffMS, t.ParentSpanID,
		t.Body, string(hdrs), t.TimeoutMS, t.MaxBackoffMS,
		t.RetryableStatus, t.NonRetryableStatus,
		jsonOrEmpty(t.HeartbeatDetails), t.HeartbeatTimeoutMS,
	)
	if err != nil {
		return false, fmt.Errorf("pgstore: enqueue activity: %w", err)
	}
	n, _ := res.RowsAffected()
	if n > 0 {
		// Command-before-dispatch: the ActivityTaskScheduled history fact and
		// the dispatch intent are committed in the same transaction as the
		// activity task, so no external HTTP call can happen before the
		// workflow history knows the step exists.
		if t.Kind != "wait" && t.Kind != "subflow" && t.Tag != "" {
			if _, err := tx.ExecContext(ctx, `INSERT INTO dispatch_outbox
    (dispatch_id, workflow_id, task_id, tag, parent_spanid, body, headers, timeout_ms, due_at)
VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9)
ON CONFLICT (dispatch_id) DO NOTHING`,
				"dispatch:"+t.TaskID, t.WorkflowID, t.TaskID, t.Tag,
				t.ParentSpanID, t.Body, string(hdrs), t.TimeoutMS, t.DueAt,
			); err != nil {
				return false, fmt.Errorf("pgstore: enqueue dispatch: %w", err)
			}
		}
		ev := &HistoryEvent{
			WorkflowID:   t.WorkflowID,
			RunID:        t.RunID,
			EventID:      "activity:" + t.TaskID + ":scheduled",
			EventType:    EventActivityTaskScheduled,
			Tag:          t.Tag,
			EdgeID:       t.EdgeID,
			NodeID:       t.ToNode,
			ParentSpanID: t.ParentSpanID,
			Attributes:   mustJSON(map[string]any{"kind": t.Kind, "task_id": t.TaskID}),
			OccurredAt:   time.Now(),
		}
		if err := insertHistoryTx(ctx, tx, ev); err != nil {
			return false, fmt.Errorf("pgstore: enqueue activity scheduled history: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("pgstore: enqueue activity commit: %w", err)
	}
	return n > 0, nil
}

// ClaimDueActivities atomically claims up to limit due tasks with
// FOR UPDATE SKIP LOCKED so multiple engine replicas share one queue.
func (s *Store) ClaimDueActivities(ctx context.Context, owner string, limit int) ([]*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	q := `UPDATE activity_tasks SET
    status = 'claimed', claimed_by = $1, claimed_at = now(),
    attempts = attempts + 1, updated_at = now()
WHERE task_id IN (
    SELECT task_id FROM activity_tasks a
    WHERE a.status = 'pending' AND a.due_at <= now() AND a.kind <> 'wait'
      AND NOT EXISTS (SELECT 1 FROM workflow_executions e
                      WHERE e.workflow_id = a.workflow_id AND e.status = 'paused')
    ORDER BY a.due_at LIMIT $2 FOR UPDATE SKIP LOCKED
)
RETURNING ` + activityColumns
	rows, err := s.db.QueryContext(ctx, q, owner, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim due activities: %w", err)
	}
	defer rows.Close()
	out := []*ActivityTask{}
	for rows.Next() {
		t, err := scanActivity(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan activity: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}

// CompleteActivity marks one claimed task done.
func (s *Store) CompleteActivity(ctx context.Context, taskID string) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	_, err := s.db.ExecContext(ctx, `UPDATE activity_tasks
SET status = 'completed', claimed_by = '', completed_at = now(), updated_at = now()
WHERE task_id = $1`, taskID)
	return err
}

// RequeueActivity releases a failed claim for retry with exponential backoff
// capped at maxBackoffMS, or marks the task failed once max_attempts is
// exhausted or the failure is not retryable under the edge retry policy.
func (s *Store) RequeueActivity(ctx context.Context, taskID, lastError string, retryable bool, maxBackoffMS int) error {
	if err := s.ensure(ctx); err != nil {
		return err
	}
	if maxBackoffMS < 1 {
		maxBackoffMS = 8000
	}
	_, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    status = CASE WHEN NOT $3 OR attempts >= max_attempts THEN 'failed' ELSE 'pending' END,
    due_at = now() + (LEAST($4::integer, GREATEST(500, backoff_ms) * POWER(2, LEAST(attempts - 1, 5))) * interval '1 millisecond'),
    claimed_by = '', last_error = $2, updated_at = now()
WHERE task_id = $1`, taskID, lastError, retryable, maxBackoffMS)
	return err
}

// ResetStaleActivityClaims recovers tasks whose owner died between claim and
// emission so a rolling upgrade cannot leave work stuck. The lease honors the
// task's own timeout so a slow downstream call is not re-claimed and run a
// second time while the first attempt is still in flight.
func (s *Store) ResetStaleActivityClaims(ctx context.Context, olderThan time.Duration) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	if olderThan < time.Second {
		olderThan = 60 * time.Second
	}
	res, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    status = 'pending', claimed_by = '', updated_at = now()
WHERE status = 'claimed'
  AND claimed_at < now() - (GREATEST($1::bigint, COALESCE(timeout_ms, 0)::bigint + 10000) * interval '1 millisecond')`,
		olderThan.Milliseconds())
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// CancelWorkflowActivities cancels every unfinished activity of one workflow.
func (s *Store) CancelWorkflowActivities(ctx context.Context, workflowID string) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    status = 'cancelled', claimed_by = '', updated_at = now()
WHERE workflow_id = $1 AND status IN ('pending','claimed','failed')`, workflowID)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// CancelActivityTimer pulls a pending unified timer activity forward so the
// next claim emits timer-cancelled instead of timer-fired.
func (s *Store) CancelActivityTimer(ctx context.Context, timerID, taskID string) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    tag = 'timer-cancelled', due_at = now(), status = 'pending',
    claimed_by = '', updated_at = now()
WHERE kind = 'timer' AND status IN ('pending','claimed')
  AND (task_id = 'timer:' || $1 OR ($2 <> '' AND workflow_id = $2))`, timerID, taskID)
	if err != nil {
		return 0, err
	}
	return res.RowsAffected()
}

// ListActivities returns recent activity tasks for inspection.
func (s *Store) ListActivities(ctx context.Context, workflowID string, limit int) ([]*ActivityTask, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT ` + activityColumns + ` FROM activity_tasks
WHERE ($1 = '' OR workflow_id = $1)
ORDER BY created_at DESC LIMIT $2`
	rows, err := s.db.QueryContext(ctx, q, workflowID, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list activities: %w", err)
	}
	defer rows.Close()
	out := []*ActivityTask{}
	for rows.Next() {
		t, err := scanActivity(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan activity: %w", err)
		}
		out = append(out, t)
	}
	return out, rows.Err()
}
