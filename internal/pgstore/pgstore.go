// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0

// Package pgstore persists the full request/response trace of every hop in
// PostgreSQL. Unlike the Kafka trace copy (an in-memory emptyDir best-effort
// stream), this table is the durable work log: a service that was down can
// query its own unfinished calls after restart and continue them.
package pgstore

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

const schema = `
CREATE TABLE IF NOT EXISTS flow_calls (
    taskid          text        NOT NULL,
    spanid          text        NOT NULL,
    parent_spanid   text        NOT NULL DEFAULT '',
    source_service  text        NOT NULL DEFAULT '',
    target_service  text        NOT NULL DEFAULT '',
    tag             text        NOT NULL DEFAULT '',
    method          text        NOT NULL DEFAULT '',
    path            text        NOT NULL DEFAULT '',
    target_path     text        NOT NULL DEFAULT '',
    headers         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    body            text        NOT NULL DEFAULT '',
    body_truncated  boolean     NOT NULL DEFAULT false,
    phase           text        NOT NULL DEFAULT 'request',
    http_status     text        NOT NULL DEFAULT '',
    status          text        NOT NULL DEFAULT 'pending',
    attempts        integer     NOT NULL DEFAULT 0,
    leased_by       text        NOT NULL DEFAULT '',
    lease_until     timestamptz,
    last_error      text        NOT NULL DEFAULT '',
    priority        integer     NOT NULL DEFAULT 5,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    completed_at    timestamptz,
    PRIMARY KEY (taskid, spanid)
);
CREATE INDEX IF NOT EXISTS flow_calls_pending_idx
    ON flow_calls (target_service, status, created_at);
CREATE INDEX IF NOT EXISTS flow_calls_created_idx
    ON flow_calls (created_at DESC);
ALTER TABLE flow_calls ADD COLUMN IF NOT EXISTS priority integer NOT NULL DEFAULT 5;
CREATE TABLE IF NOT EXISTS flow_merges (
    merge_id        text        NOT NULL PRIMARY KEY,
    survivor_taskid text        NOT NULL,
    survivor_spanid text        NOT NULL DEFAULT '',
    flow_type       text        NOT NULL DEFAULT '',
    group_key       text        NOT NULL DEFAULT '',
    merge_point     text        NOT NULL DEFAULT '',
    merge_next_tag  text        NOT NULL DEFAULT '',
    decider         text        NOT NULL DEFAULT '',
    decider_rule    text        NOT NULL DEFAULT '',
    reason          text        NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS flow_merge_members (
    merge_id        text        NOT NULL,
    taskid          text        NOT NULL,
    spanid          text        NOT NULL DEFAULT '',
    member_index    integer     NOT NULL DEFAULT 0,
    PRIMARY KEY (merge_id, taskid)
);
CREATE INDEX IF NOT EXISTS flow_merge_member_task_idx
    ON flow_merge_members (taskid);
CREATE INDEX IF NOT EXISTS flow_merges_survivor_idx
    ON flow_merges (survivor_taskid);
CREATE TABLE IF NOT EXISTS compensation_tasks (
    compensation_id text        NOT NULL PRIMARY KEY,
    taskid          text        NOT NULL,
    transaction_id  text        NOT NULL DEFAULT '',
    parent_spanid   text        NOT NULL DEFAULT '',
    status          text        NOT NULL DEFAULT 'pending',
    step_index      integer     NOT NULL DEFAULT 0,
    steps           jsonb       NOT NULL DEFAULT '[]'::jsonb,
    attempts        integer     NOT NULL DEFAULT 0,
    max_attempts    integer     NOT NULL DEFAULT 5,
    due_at          timestamptz NOT NULL DEFAULT now(),
    claimed_by      text        NOT NULL DEFAULT '',
    claimed_at      timestamptz,
    body            text        NOT NULL DEFAULT '',
    headers         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    last_error      text        NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    completed_at    timestamptz
);
CREATE INDEX IF NOT EXISTS compensation_tasks_due_idx ON compensation_tasks (status, due_at);
CREATE INDEX IF NOT EXISTS compensation_tasks_task_idx ON compensation_tasks (taskid);
CREATE TABLE IF NOT EXISTS workflow_executions (
    workflow_id   text        NOT NULL PRIMARY KEY,
    run_id        text        NOT NULL DEFAULT '1',
    flow_id       text        NOT NULL DEFAULT '',
    flow_type     text        NOT NULL DEFAULT '',
    status        text        NOT NULL DEFAULT 'running',
    current_tag   text        NOT NULL DEFAULT '',
    current_node  text        NOT NULL DEFAULT '',
    input         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    result        jsonb       NOT NULL DEFAULT '{}'::jsonb,
    last_error    text        NOT NULL DEFAULT '',
    graph_version integer     NOT NULL DEFAULT 0,
    graph_snapshot jsonb      NOT NULL DEFAULT '{}'::jsonb,
    parent_workflow_id text   NOT NULL DEFAULT '',
    parent_node   text        NOT NULL DEFAULT '',
    parent_run_id text        NOT NULL DEFAULT '',
    state         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    tenant_id     text        NOT NULL DEFAULT '',
    business_key  text        NOT NULL DEFAULT '',
    region        text        NOT NULL DEFAULT '',
    deadline_at   timestamptz,
    started_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    closed_at     timestamptz
);
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS graph_snapshot jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS parent_workflow_id text NOT NULL DEFAULT '';
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS parent_node text NOT NULL DEFAULT '';
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS parent_run_id text NOT NULL DEFAULT '';
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS state jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS tenant_id text NOT NULL DEFAULT '';
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS business_key text NOT NULL DEFAULT '';
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS region text NOT NULL DEFAULT '';
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS deadline_at timestamptz;
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS cancel_requested_at timestamptz;
ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS paused_at timestamptz;
CREATE INDEX IF NOT EXISTS workflow_executions_cancel_idx
    ON workflow_executions (cancel_requested_at DESC);
CREATE INDEX IF NOT EXISTS workflow_executions_status_idx
    ON workflow_executions (status, updated_at DESC);
CREATE INDEX IF NOT EXISTS workflow_executions_parent_idx
    ON workflow_executions (parent_workflow_id);
CREATE INDEX IF NOT EXISTS workflow_executions_visibility_idx
    ON workflow_executions (tenant_id, status, flow_type, business_key, region, updated_at DESC);
-- Keyset pagination over the authoritative execution list. The workflow_id
-- tie-breaker makes ORDER BY ... LIMIT deterministic when two executions share
-- the same updated_at, so a cursor never skips or repeats a row.
CREATE INDEX IF NOT EXISTS workflow_executions_updated_idx
    ON workflow_executions (updated_at DESC, workflow_id DESC);
CREATE INDEX IF NOT EXISTS workflow_executions_tenant_updated_idx
    ON workflow_executions (tenant_id, updated_at DESC, workflow_id DESC);
CREATE TABLE IF NOT EXISTS workflow_updates (
    update_id   text        NOT NULL,
    workflow_id text        NOT NULL,
    name        text        NOT NULL DEFAULT '',
    data        jsonb       NOT NULL DEFAULT '{}'::jsonb,
    status      text        NOT NULL DEFAULT 'applied',
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (workflow_id, update_id)
);
DO $$
DECLARE pk_name text;
BEGIN
    SELECT conname INTO pk_name FROM pg_constraint
    WHERE conrelid = 'workflow_updates'::regclass AND contype = 'p'
      AND pg_get_constraintdef(oid) = 'PRIMARY KEY (update_id)';
    IF pk_name IS NOT NULL THEN
        EXECUTE format('ALTER TABLE workflow_updates DROP CONSTRAINT %I', pk_name);
        ALTER TABLE workflow_updates ADD PRIMARY KEY (workflow_id, update_id);
    END IF;
END
$$;
CREATE INDEX IF NOT EXISTS workflow_updates_workflow_idx ON workflow_updates (workflow_id, created_at);
CREATE TABLE IF NOT EXISTS launch_requests (
    request_id   text        NOT NULL PRIMARY KEY,
    tenant_id    text        NOT NULL DEFAULT '',
    flow         text        NOT NULL DEFAULT '',
    count        integer     NOT NULL DEFAULT 0,
    status       text        NOT NULL DEFAULT 'pending',
    task_ids     jsonb       NOT NULL DEFAULT '[]'::jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),
    completed_at timestamptz
);
CREATE TABLE IF NOT EXISTS workflow_audit (
    id          bigserial   PRIMARY KEY,
    workflow_id text        NOT NULL DEFAULT '',
    tenant_id   text        NOT NULL DEFAULT '',
    actor       text        NOT NULL DEFAULT '',
    action      text        NOT NULL,
    detail      jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS workflow_audit_workflow_idx ON workflow_audit (workflow_id, id DESC);
CREATE INDEX IF NOT EXISTS workflow_audit_created_idx ON workflow_audit (created_at DESC);
CREATE TABLE IF NOT EXISTS catalog_revisions (
    revision_id     bigserial   PRIMARY KEY,
    catalog_version bigint      NOT NULL DEFAULT 0,
    graph_version   bigint      NOT NULL DEFAULT 0,
    catalog         jsonb       NOT NULL,
    routes          jsonb       NOT NULL,
    note            text        NOT NULL DEFAULT '',
    actor           text        NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS catalog_revisions_created_idx ON catalog_revisions (created_at DESC);
CREATE TABLE IF NOT EXISTS workflow_history (
    seq               bigserial   PRIMARY KEY,
    workflow_id       text        NOT NULL,
    run_id            text        NOT NULL DEFAULT '1',
    event_id          text        NOT NULL,
    event_type        text        NOT NULL,
    tag               text        NOT NULL DEFAULT '',
    edge_id           text        NOT NULL DEFAULT '',
    node_id           text        NOT NULL DEFAULT '',
    span_id           text        NOT NULL DEFAULT '',
    parent_span_id    text        NOT NULL DEFAULT '',
    scheduled_event_id text       NOT NULL DEFAULT '',
    attributes        jsonb       NOT NULL DEFAULT '{}'::jsonb,
    created_at        timestamptz NOT NULL DEFAULT now(),
    occurred_at       timestamptz NOT NULL DEFAULT now(),
    UNIQUE (workflow_id, run_id, event_id)
);
CREATE INDEX IF NOT EXISTS workflow_history_task_idx
    ON workflow_history (workflow_id, run_id, seq);
ALTER TABLE workflow_history ADD COLUMN IF NOT EXISTS occurred_at timestamptz;
UPDATE workflow_history SET occurred_at = created_at WHERE occurred_at IS NULL;
ALTER TABLE workflow_history ALTER COLUMN occurred_at SET DEFAULT now();
ALTER TABLE workflow_history ALTER COLUMN occurred_at SET NOT NULL;
CREATE TABLE IF NOT EXISTS activity_tasks (
    task_id       text        NOT NULL PRIMARY KEY,
    workflow_id   text        NOT NULL,
    run_id        text        NOT NULL DEFAULT '1',
    kind          text        NOT NULL,
    tag           text        NOT NULL DEFAULT '',
    edge_id       text        NOT NULL DEFAULT '',
    to_node       text        NOT NULL DEFAULT '',
    status        text        NOT NULL DEFAULT 'pending',
    attempts      integer     NOT NULL DEFAULT 0,
    max_attempts  integer     NOT NULL DEFAULT 5,
    due_at        timestamptz NOT NULL DEFAULT now(),
    backoff_ms    integer     NOT NULL DEFAULT 500,
    claimed_by    text        NOT NULL DEFAULT '',
    claimed_at    timestamptz,
    parent_spanid text        NOT NULL DEFAULT '',
    body          text        NOT NULL DEFAULT '',
    headers       jsonb       NOT NULL DEFAULT '{}'::jsonb,
    last_error    text        NOT NULL DEFAULT '',
    timeout_ms    integer     NOT NULL DEFAULT 15000,
    max_backoff_ms integer    NOT NULL DEFAULT 8000,
    retryable_status text    NOT NULL DEFAULT '',
    non_retryable_status text NOT NULL DEFAULT '',
    result        text        NOT NULL DEFAULT '',
    heartbeat_at  timestamptz,
    heartbeat_details jsonb   NOT NULL DEFAULT '{}'::jsonb,
    heartbeat_timeout_ms integer NOT NULL DEFAULT 0,
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz
);
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS timeout_ms integer NOT NULL DEFAULT 15000;
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS max_backoff_ms integer NOT NULL DEFAULT 8000;
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS retryable_status text NOT NULL DEFAULT '';
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS non_retryable_status text NOT NULL DEFAULT '';
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS result text NOT NULL DEFAULT '';
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS heartbeat_at timestamptz;
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS heartbeat_details jsonb NOT NULL DEFAULT '{}'::jsonb;
ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS heartbeat_timeout_ms integer NOT NULL DEFAULT 0;
CREATE INDEX IF NOT EXISTS activity_tasks_due_idx ON activity_tasks (status, due_at);
CREATE INDEX IF NOT EXISTS activity_tasks_workflow_idx ON activity_tasks (workflow_id);
CREATE INDEX IF NOT EXISTS activity_tasks_kind_due_idx ON activity_tasks (kind, status, due_at);
CREATE TABLE IF NOT EXISTS fanout_runs (
    fanout_id       text        NOT NULL PRIMARY KEY,
    workflow_id     text        NOT NULL,
    run_id          text        NOT NULL DEFAULT '1',
    flow_id         text        NOT NULL DEFAULT '',
    node_id         text        NOT NULL DEFAULT '',
    each_edge_id    text        NOT NULL DEFAULT '',
    each_tag        text        NOT NULL DEFAULT '',
    after_edge_id   text        NOT NULL DEFAULT '',
    after_tag       text        NOT NULL DEFAULT '',
    join_mode       text        NOT NULL DEFAULT 'all',
    total           integer     NOT NULL DEFAULT 0,
    completed       integer     NOT NULL DEFAULT 0,
    failed          integer     NOT NULL DEFAULT 0,
    status          text        NOT NULL DEFAULT 'running',
    body            text        NOT NULL DEFAULT '',
    headers         jsonb       NOT NULL DEFAULT '{}'::jsonb,
    parent_spanid   text        NOT NULL DEFAULT '',
    result          text        NOT NULL DEFAULT '',
    last_error      text        NOT NULL DEFAULT '',
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    finalized_at    timestamptz
);
CREATE INDEX IF NOT EXISTS fanout_runs_workflow_idx ON fanout_runs (workflow_id);
CREATE TABLE IF NOT EXISTS fanout_items (
    fanout_id       text        NOT NULL,
    item_index      integer     NOT NULL,
    task_id         text        NOT NULL,
    status          text        NOT NULL DEFAULT 'pending',
    body            text        NOT NULL DEFAULT '',
    result          text        NOT NULL DEFAULT '',
    last_error      text        NOT NULL DEFAULT '',
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (fanout_id, item_index)
);
CREATE INDEX IF NOT EXISTS fanout_items_task_idx ON fanout_items (task_id);
CREATE TABLE IF NOT EXISTS schedules (
    schedule_id      text        NOT NULL PRIMARY KEY,
    flow             text        NOT NULL,
    cron             text        NOT NULL DEFAULT '',
    every_ms         integer     NOT NULL DEFAULT 0,
    input            jsonb       NOT NULL DEFAULT '{}'::jsonb,
    paused           boolean     NOT NULL DEFAULT false,
    next_run_at      timestamptz NOT NULL,
    last_run_at      timestamptz,
    last_workflow_id text        NOT NULL DEFAULT '',
    runs             integer     NOT NULL DEFAULT 0,
    claimed_by       text        NOT NULL DEFAULT '',
    claimed_at       timestamptz,
    last_error       text        NOT NULL DEFAULT '',
    timezone         text        NOT NULL DEFAULT 'UTC',
    overlap_policy   text        NOT NULL DEFAULT 'skip',
    catchup_ms       integer     NOT NULL DEFAULT 0,
    tenant_id        text        NOT NULL DEFAULT '',
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE schedules ADD COLUMN IF NOT EXISTS timezone text NOT NULL DEFAULT 'UTC';
ALTER TABLE schedules ADD COLUMN IF NOT EXISTS overlap_policy text NOT NULL DEFAULT 'skip';
ALTER TABLE schedules ADD COLUMN IF NOT EXISTS catchup_ms integer NOT NULL DEFAULT 0;
ALTER TABLE schedules ADD COLUMN IF NOT EXISTS tenant_id text NOT NULL DEFAULT '';
CREATE INDEX IF NOT EXISTS schedules_due_idx ON schedules (paused, next_run_at);
CREATE TABLE IF NOT EXISTS schedule_runs (
    run_id       bigserial   PRIMARY KEY,
    schedule_id  text        NOT NULL,
    workflow_id  text        NOT NULL DEFAULT '',
    scheduled_at timestamptz NOT NULL DEFAULT now(),
    status       text        NOT NULL DEFAULT 'triggered',
    reason       text        NOT NULL DEFAULT '',
    created_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS schedule_runs_schedule_idx ON schedule_runs (schedule_id, run_id DESC);
CREATE TABLE IF NOT EXISTS decision_inbox (
    decision_id   text        NOT NULL PRIMARY KEY,
    workflow_id   text        NOT NULL,
    event_id      text        NOT NULL,
    payload       jsonb       NOT NULL,
    status        text        NOT NULL DEFAULT 'pending',
    attempts      integer     NOT NULL DEFAULT 0,
    max_attempts  integer     NOT NULL DEFAULT 25,
    due_at        timestamptz NOT NULL DEFAULT now(),
    claimed_by    text        NOT NULL DEFAULT '',
    claimed_at    timestamptz,
    last_error    text        NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS decision_inbox_event_idx ON decision_inbox (workflow_id, event_id);
CREATE INDEX IF NOT EXISTS decision_inbox_due_idx ON decision_inbox (status, due_at);
CREATE TABLE IF NOT EXISTS dispatch_outbox (
    dispatch_id   text        NOT NULL PRIMARY KEY,
    workflow_id   text        NOT NULL,
    task_id       text        NOT NULL,
    tag           text        NOT NULL DEFAULT '',
    parent_spanid text        NOT NULL DEFAULT '',
    body          text        NOT NULL DEFAULT '',
    headers       jsonb       NOT NULL DEFAULT '{}'::jsonb,
    timeout_ms    integer     NOT NULL DEFAULT 15000,
    status        text        NOT NULL DEFAULT 'pending',
    attempts      integer     NOT NULL DEFAULT 0,
    max_attempts  integer     NOT NULL DEFAULT 5,
    due_at        timestamptz NOT NULL DEFAULT now(),
    claimed_by    text        NOT NULL DEFAULT '',
    claimed_at    timestamptz,
    last_error    text        NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    updated_at    timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz
);
CREATE INDEX IF NOT EXISTS dispatch_outbox_due_idx ON dispatch_outbox (status, due_at);
CREATE INDEX IF NOT EXISTS dispatch_outbox_workflow_idx ON dispatch_outbox (workflow_id);
`

// Row is a stored call, returned to services for replay.
type Row struct {
	TaskID        string            `json:"taskid"`
	SpanID        string            `json:"spanid"`
	ParentSpanID  string            `json:"parent_spanid"`
	SourceService string            `json:"source_service"`
	TargetService string            `json:"target_service"`
	Tag           string            `json:"tag"`
	Method        string            `json:"method"`
	Path          string            `json:"path"`
	TargetPath    string            `json:"target_path"`
	Headers       map[string]string `json:"headers"`
	Body          string            `json:"body"`
	BodyTruncated bool              `json:"body_truncated"`
	Phase         string            `json:"phase"`
	HTTPStatus    string            `json:"http_status"`
	Status        string            `json:"status"`
	Attempts      int               `json:"attempts"`
	LeasedBy      string            `json:"leased_by,omitempty"`
	LastError     string            `json:"last_error,omitempty"`
	Priority      int               `json:"priority"`
	CreatedAt     time.Time         `json:"created_at"`
	UpdatedAt     time.Time         `json:"updated_at"`
	CompletedAt   *time.Time        `json:"completed_at,omitempty"`
}

// MergeMember is one task absorbed by a merge. The survivor is included as a
// member too, so a merge fact is self-describing and the UI needs no special
// case when rendering the member list.
type MergeMember struct {
	TaskID string `json:"taskid"`
	SpanID string `json:"spanid"`
	Index  int    `json:"member_index"`
}

// MergeRecord is the durable fact that a set of tasks was merged into one
// downstream chain. It is written by the algorithm service before the single
// surviving infoInfo is emitted, and reloaded by the engine after a restart.
type MergeRecord struct {
	MergeID        string        `json:"merge_id"`
	SurvivorTaskID string        `json:"survivor_taskid"`
	SurvivorSpanID string        `json:"survivor_spanid,omitempty"`
	FlowType       string        `json:"flow_type,omitempty"`
	Group          string        `json:"group,omitempty"`
	MergePoint     string        `json:"merge_point,omitempty"`
	MergeNextTag   string        `json:"merge_next_tag,omitempty"`
	Decider        string        `json:"decider,omitempty"`
	DeciderRule    string        `json:"decider_rule,omitempty"`
	Reason         string        `json:"reason,omitempty"`
	CreatedAt      time.Time     `json:"created_at,omitempty"`
	Members        []MergeMember `json:"members,omitempty"`
}

// HasTask reports whether taskid took part in this merge.
func (r *MergeRecord) HasTask(taskID string) bool {
	if r == nil || taskID == "" {
		return false
	}
	if r.SurvivorTaskID == taskID {
		return true
	}
	for _, m := range r.Members {
		if m.TaskID == taskID {
			return true
		}
	}
	return false
}

// Stats summarises the durable work log.
type Stats struct {
	Total     int `json:"total"`
	Pending   int `json:"pending"`
	Failed    int `json:"failed"`
	Claimed   int `json:"claimed"`
	Completed int `json:"completed"`
	Cancelled int `json:"cancelled"`
}

// Store owns the PostgreSQL connection pool.
type Store struct {
	db    *sql.DB
	ready atomic.Bool
	mu    sync.Mutex
}

// Open connects without making the caller fail when PostgreSQL is briefly
// unreachable (Pod startup order, a VM hiccup, a rolling upgrade). sql.DB
// reconnects on its own, and ensureSchema is retried until it succeeds.
func Open(dsn string) (*Store, error) {
	if dsn == "" {
		return nil, fmt.Errorf("pgstore: empty DSN")
	}
	registerTimeoutDriver()
	db, err := sql.Open(timeoutDriverName, dsn)
	if err != nil {
		return nil, fmt.Errorf("pgstore: open: %w", err)
	}
	db.SetMaxOpenConns(10)
	db.SetMaxIdleConns(5)
	s := &Store{db: db}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := db.PingContext(ctx); err != nil {
		log.Printf("pgstore: initial ping failed (will retry in background): %v", err)
	}
	go s.ensureLoop()
	return s, nil
}

func (s *Store) ensureLoop() {
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		// Go through ensure() so the background loop and the first caller
		// never execute the DDL concurrently on a fresh database.
		err := s.ensure(ctx)
		cancel()
		if err == nil {
			return
		}
		log.Printf("pgstore: schema not ready, retrying: %v", err)
		time.Sleep(3 * time.Second)
	}
}

// ensure creates the table on first successful use, even if the background
// loop has not finished yet.
// QueryContext executes a read query after ensuring the schema is present.
func (s *Store) QueryContext(ctx context.Context, q string, args ...any) (*sql.Rows, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	return s.db.QueryContext(ctx, q, args...)
}

// QueryRowContext executes a single-row read query after ensuring the schema.
func (s *Store) QueryRowContext(ctx context.Context, q string, args ...any) *sql.Row {
	if err := s.ensure(ctx); err != nil {
		return nil
	}
	return s.db.QueryRowContext(ctx, q, args...)
}

func (s *Store) ensure(ctx context.Context) error {
	if s.ready.Load() {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ready.Load() {
		return nil
	}
	if _, err := s.db.ExecContext(ctx, schema); err != nil {
		return fmt.Errorf("pgstore: schema: %w", err)
	}
	s.ready.Store(true)
	return nil
}

// Ping reports whether the durable work log is reachable. Readiness probes use
// it to stop routing traffic to an engine whose PostgreSQL dependency is down.
func (s *Store) Ping(ctx context.Context) error { return s.db.PingContext(ctx) }

func (s *Store) Close() error { return s.db.Close() }

func statusFor(phase, httpStatus string) string {
	if phase == "response" {
		if len(httpStatus) > 0 && httpStatus[0] == '2' {
			return "completed"
		}
		return "failed"
	}
	return "pending"
}

// Record inserts or folds one trace event into the durable call log.
// Request events carry the replayable headers/body; response events only
// update the outcome so the original request stays intact.
const recordSQL = `
INSERT INTO flow_calls
    (taskid, spanid, parent_spanid, source_service, target_service, tag,
     method, path, target_path, headers, body, body_truncated, phase,
     http_status, status, priority, created_at, updated_at, completed_at)
VALUES
    ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17::timestamptz,$17::timestamptz,
     CASE WHEN $15 = 'completed' THEN $17::timestamptz ELSE NULL END)
ON CONFLICT (taskid, spanid) DO UPDATE SET
    parent_spanid  = CASE WHEN EXCLUDED.parent_spanid <> '' THEN EXCLUDED.parent_spanid ELSE flow_calls.parent_spanid END,
    source_service = CASE WHEN EXCLUDED.source_service <> '' THEN EXCLUDED.source_service ELSE flow_calls.source_service END,
    target_service = CASE WHEN EXCLUDED.target_service <> '' THEN EXCLUDED.target_service ELSE flow_calls.target_service END,
    tag            = CASE WHEN EXCLUDED.tag <> '' THEN EXCLUDED.tag ELSE flow_calls.tag END,
    method         = CASE WHEN EXCLUDED.method <> '' THEN EXCLUDED.method ELSE flow_calls.method END,
    path           = CASE WHEN EXCLUDED.path <> '' THEN EXCLUDED.path ELSE flow_calls.path END,
    target_path    = CASE WHEN EXCLUDED.target_path <> '' THEN EXCLUDED.target_path ELSE flow_calls.target_path END,
    headers        = CASE WHEN EXCLUDED.phase = 'request' THEN EXCLUDED.headers ELSE flow_calls.headers END,
    body           = CASE WHEN EXCLUDED.phase = 'request' THEN EXCLUDED.body ELSE flow_calls.body END,
    body_truncated = CASE WHEN EXCLUDED.phase = 'request' THEN EXCLUDED.body_truncated ELSE flow_calls.body_truncated END,
    phase          = EXCLUDED.phase,
    http_status    = CASE WHEN EXCLUDED.http_status <> '' THEN EXCLUDED.http_status ELSE flow_calls.http_status END,
    status         = CASE
        WHEN flow_calls.status = 'completed' AND EXCLUDED.status <> 'completed' THEN flow_calls.status
        WHEN flow_calls.status = 'claimed' AND EXCLUDED.status = 'pending' THEN flow_calls.status
        ELSE EXCLUDED.status END,
    priority       = CASE WHEN EXCLUDED.priority > 0 THEN EXCLUDED.priority ELSE flow_calls.priority END,
    completed_at   = CASE WHEN EXCLUDED.status = 'completed' THEN EXCLUDED.created_at ELSE flow_calls.completed_at END,
    updated_at     = now()`

func (s *Store) Record(ctx context.Context, e flowagent.TraceEvent) error {
	if e.TaskID == "" || e.SpanID == "" {
		return nil // untracked traffic (for example a health check) is not a task
	}
	if err := s.ensure(ctx); err != nil {
		return err
	}
	hdrs := e.Headers
	if hdrs == nil {
		hdrs = map[string]string{}
	}
	// Defense in depth: the flow-agent proxy and local collector already mask
	// configured fields, but direct Record callers must obey the same policy.
	e.Body, hdrs = flowagent.ApplyRedaction(e.Body, hdrs)
	h, err := json.Marshal(hdrs)
	if err != nil {
		return fmt.Errorf("pgstore: marshal headers: %w", err)
	}
	st := statusFor(e.Phase, e.Status)
	priority := 0
	if e.Body != "" {
		var meta struct {
			Priority int `json:"priority"`
		}
		if json.Unmarshal([]byte(e.Body), &meta) == nil {
			priority = meta.Priority
		}
	}
	ts := e.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	_, err = s.db.ExecContext(ctx, recordSQL,
		e.TaskID, e.SpanID, e.ParentSpanID, e.SourceService, e.TargetService, e.Tag,
		e.Method, e.Path, e.TargetPath, string(h), e.Body, e.BodyTruncated, e.Phase,
		e.Status, st, priority, ts)
	if err != nil {
		return fmt.Errorf("pgstore: record: %w", err)
	}
	return nil
}

const rowColumns = `taskid, spanid, parent_spanid, source_service, target_service, tag,
    method, path, target_path, headers, body, body_truncated, phase,
    http_status, status, attempts, leased_by, COALESCE(last_error,''),
    priority, created_at, updated_at, completed_at`

func scanRow(sc interface{ Scan(...any) error }) (*Row, error) {
	r := &Row{}
	var h []byte
	var completed sql.NullTime
	var errText string
	if err := sc.Scan(
		&r.TaskID, &r.SpanID, &r.ParentSpanID, &r.SourceService, &r.TargetService, &r.Tag,
		&r.Method, &r.Path, &r.TargetPath, &h, &r.Body, &r.BodyTruncated, &r.Phase,
		&r.HTTPStatus, &r.Status, &r.Attempts, &r.LeasedBy, &errText,
		&r.Priority, &r.CreatedAt, &r.UpdatedAt, &completed,
	); err != nil {
		return nil, err
	}
	r.Headers = map[string]string{}
	if len(h) > 0 {
		if err := json.Unmarshal(h, &r.Headers); err != nil {
			return nil, fmt.Errorf("pgstore: decode headers: %w", err)
		}
	}
	r.LastError = errText
	if completed.Valid {
		t := completed.Time
		r.CompletedAt = &t
	}
	return r, nil
}

const cancelTaskSQL = `UPDATE flow_calls SET status = 'cancelled',
	lease_until = NULL, updated_at = now()
	WHERE taskid = $1 AND status IN ('pending', 'failed', 'claimed')`

// CancelTask marks every unfinished call of one task as cancelled so resume
// workers can no longer pick it up. Completed rows stay untouched so the
// durable history still describes what actually ran.
func (s *Store) CancelTask(ctx context.Context, taskID string) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	res, err := s.db.ExecContext(ctx, cancelTaskSQL, taskID)
	if err != nil {
		return 0, fmt.Errorf("pgstore: cancel task: %w", err)
	}
	n, _ := res.RowsAffected()
	return n, nil
}

const listPendingSQL = `SELECT ` + rowColumns + ` FROM flow_calls
WHERE ($1 = '' OR target_service = $1)
  AND created_at >= $2 AND created_at <= $3
  AND (status IN ('pending','failed')
       OR (status = 'claimed' AND (lease_until IS NULL OR lease_until < now())))
ORDER BY priority ASC, created_at ASC LIMIT $4`

// ListPending returns unfinished calls for one service inside a time window.
// Expired claims are returned again so a crashed worker cannot lose a task.
func (s *Store) ListPending(ctx context.Context, service string, from, to time.Time, limit int) ([]*Row, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	const q = listPendingSQL
	rows, err := s.db.QueryContext(ctx, q, service, from, to, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list: %w", err)
	}
	defer rows.Close()
	out := []*Row{}
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Dump returns the most recent rows regardless of status, for the management page.
func (s *Store) Dump(ctx context.Context, service string, limit int) ([]*Row, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	const q = `SELECT ` + rowColumns + ` FROM flow_calls
WHERE ($1 = '' OR target_service = $1)
ORDER BY created_at DESC LIMIT $2`
	rows, err := s.db.QueryContext(ctx, q, service, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: dump: %w", err)
	}
	defer rows.Close()
	out := []*Row{}
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// ByTask returns every stored call for one task, oldest first. The flow-engine uses
// it after a Pod restart (Kafka and -state are on emptyDir) to rebuild a flow
// whose merge fact survived in PG but whose steps and events did not.
func (s *Store) ByTask(ctx context.Context, taskID string, limit int) ([]*Row, error) {
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return nil, nil
	}
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	const q = `SELECT ` + rowColumns + ` FROM flow_calls
WHERE taskid = $1
ORDER BY created_at ASC, spanid ASC LIMIT $2`
	rows, err := s.db.QueryContext(ctx, q, taskID, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: by task: %w", err)
	}
	defer rows.Close()
	out := []*Row{}
	for rows.Next() {
		r, err := scanRow(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// AllTaskIDs returns every taskid present in the durable call log, oldest
// first. The flow-engine uses it to restore the whole read model after an
// emptyDir reset, not just the tasks that took part in a merge.
func (s *Store) AllTaskIDs(ctx context.Context, limit int) ([]string, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 5000 {
		limit = 1000
	}
	const q = `SELECT taskid FROM flow_calls
GROUP BY taskid
ORDER BY min(created_at) ASC, taskid ASC LIMIT $1`
	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list task ids: %w", err)
	}
	defer rows.Close()
	out := []string{}
	for rows.Next() {
		var id string
		if err := rows.Scan(&id); err != nil {
			return nil, fmt.Errorf("pgstore: scan task id: %w", err)
		}
		out = append(out, id)
	}
	return out, rows.Err()
}

// clearStatements removes every durable trace of a task. Merge membership is
// deleted before its parent so the tables stay consistent even if a future
// schema adds foreign keys. The pending-task view is derived from flow_calls,
// so no separate cleanup is needed.
var clearStatements = []string{
	`DELETE FROM flow_merge_members`,
	`DELETE FROM flow_merges`,
	`DELETE FROM flow_calls`,
	`DELETE FROM compensation_tasks`,
	`DELETE FROM fanout_items`,
	`DELETE FROM fanout_runs`,
	`DELETE FROM dispatch_outbox`,
	`DELETE FROM decision_inbox`,
	`DELETE FROM activity_tasks`,
	`DELETE FROM workflow_updates`,
	`DELETE FROM launch_requests`,
	`DELETE FROM workflow_audit`,
	`DELETE FROM schedule_runs`,
	`DELETE FROM workflow_history`,
	`DELETE FROM workflow_executions`,
}

// ClearAll deletes all durable task data in one transaction. It is exposed
// only by the demo Test Launch page as an explicit operator action.
func (s *Store) ClearAll(ctx context.Context) (calls, merges, members int64, err error) {
	if err := s.ensure(ctx); err != nil {
		return 0, 0, 0, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, 0, 0, fmt.Errorf("pgstore: clear: begin: %w", err)
	}
	defer tx.Rollback()
	// counts must track clearStatements: the list grows whenever a durable
	// table is added, and a fixed-size array panicked with "index out of
	// range" (recovered by net/http, so the caller saw an empty response).
	counts := make([]int64, len(clearStatements))
	for i, q := range clearStatements {
		res, execErr := tx.ExecContext(ctx, q)
		if execErr != nil {
			return 0, 0, 0, fmt.Errorf("pgstore: clear: %w", execErr)
		}
		counts[i], _ = res.RowsAffected()
	}
	if err := tx.Commit(); err != nil {
		return 0, 0, 0, fmt.Errorf("pgstore: clear: commit: %w", err)
	}
	return counts[2], counts[1], counts[0], nil
}

// PurgeTaskIDs deletes every durable row belonging to the given task IDs in
// one transaction. It is used by the demo operator action that removes a
// bounded set of failed tasks without wiping the rest of the work log.
func (s *Store) PurgeTaskIDs(ctx context.Context, taskIDs []string) error {
	if len(taskIDs) == 0 {
		return nil
	}
	if err := s.ensure(ctx); err != nil {
		return err
	}
	ph := placeholders(len(taskIDs))
	args := make([]any, len(taskIDs))
	for i, id := range taskIDs {
		args[i] = id
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("pgstore: purge task ids: begin: %w", err)
	}
	defer tx.Rollback()
	for _, q := range []string{
		`DELETE FROM flow_merge_members WHERE taskid IN (` + ph + `)`,
		`DELETE FROM flow_merges WHERE survivor_taskid IN (` + ph + `)`,
		`DELETE FROM flow_calls WHERE taskid IN (` + ph + `)`,
		`DELETE FROM compensation_tasks WHERE taskid IN (` + ph + `)`,
		`DELETE FROM fanout_items WHERE fanout_id IN
    (SELECT fanout_id FROM fanout_runs WHERE workflow_id IN (` + ph + `))`,
		`DELETE FROM fanout_runs WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM dispatch_outbox WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM decision_inbox WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM activity_tasks WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_updates WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_audit WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_history WHERE workflow_id IN (` + ph + `)`,
		`DELETE FROM workflow_executions WHERE workflow_id IN (` + ph + `)`,
	} {
		if _, err := tx.ExecContext(ctx, q, args...); err != nil {
			return fmt.Errorf("pgstore: purge task ids: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("pgstore: purge task ids: commit: %w", err)
	}
	return nil
}

// Claim atomically leases a call for one worker. It fails when another worker
// already holds a live lease, which keeps replay idempotent across replicas.
func (s *Store) Claim(ctx context.Context, taskid, spanid, worker string, leaseSeconds int) (*Row, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if leaseSeconds <= 0 || leaseSeconds > 3600 {
		leaseSeconds = 60
	}
	const q = `UPDATE flow_calls
SET status = 'claimed', leased_by = $3,
    lease_until = now() + ($4 || ' seconds')::interval,
    attempts = attempts + 1, updated_at = now()
WHERE taskid = $1 AND spanid = $2
  AND (status IN ('pending','failed')
       OR (status = 'claimed' AND (lease_until IS NULL OR lease_until < now())))
RETURNING ` + rowColumns
	r, err := scanRow(s.db.QueryRowContext(ctx, q, taskid, spanid, worker, leaseSeconds))
	if err != nil {
		return nil, fmt.Errorf("pgstore: claim %s/%s: %w", taskid, spanid, err)
	}
	return r, nil
}

// Complete marks a leased call finished (or failed again) and releases the lease.
func (s *Store) Complete(ctx context.Context, taskid, spanid, worker, status, httpStatus, lastError string) (*Row, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if status != "completed" {
		status = "failed"
	}
	const q = `UPDATE flow_calls
SET status = $4, http_status = $5, last_error = $6,
    completed_at = CASE WHEN $4 = 'completed' THEN now() ELSE NULL END,
    leased_by = '', lease_until = NULL, updated_at = now()
WHERE taskid = $1 AND spanid = $2 AND leased_by = $3
RETURNING ` + rowColumns
	r, err := scanRow(s.db.QueryRowContext(ctx, q, taskid, spanid, worker, status, httpStatus, lastError))
	if err != nil {
		return nil, fmt.Errorf("pgstore: complete %s/%s: %w", taskid, spanid, err)
	}
	return r, nil
}

const statsSQL = `SELECT count(*),
    count(*) FILTER (WHERE status='pending'),
    count(*) FILTER (WHERE status='failed'),
    count(*) FILTER (WHERE status='claimed'),
    count(*) FILTER (WHERE status='completed'),
    count(*) FILTER (WHERE status='cancelled') FROM flow_calls`

// Stats counts rows by status.
func (s *Store) Stats(ctx context.Context) (Stats, error) {
	var st Stats
	if err := s.ensure(ctx); err != nil {
		return st, err
	}
	if err := s.db.QueryRowContext(ctx, statsSQL).Scan(&st.Total, &st.Pending, &st.Failed, &st.Claimed, &st.Completed, &st.Cancelled); err != nil {
		return st, fmt.Errorf("pgstore: stats: %w", err)
	}
	return st, nil
}

const insertMergeSQL = `
INSERT INTO flow_merges
    (merge_id, survivor_taskid, survivor_spanid, flow_type, group_key,
     merge_point, merge_next_tag, decider, decider_rule, reason, created_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
ON CONFLICT (merge_id) DO NOTHING`

const insertMergeMemberSQL = `
INSERT INTO flow_merge_members (merge_id, taskid, spanid, member_index)
VALUES ($1,$2,$3,$4)
ON CONFLICT (merge_id, taskid) DO NOTHING`

// RecordMerge persists one merge fact and all of its members. It is
// idempotent on merge_id: a retried HTTP call returns false without changing
// anything. The survivor is stored as a member as well, so one query returns
// the complete list.
func (s *Store) RecordMerge(ctx context.Context, rec MergeRecord) (bool, error) {
	if strings.TrimSpace(rec.MergeID) == "" || strings.TrimSpace(rec.SurvivorTaskID) == "" {
		return false, fmt.Errorf("pgstore: merge_id and survivor_taskid are required")
	}
	if len(rec.Members) == 0 {
		return false, fmt.Errorf("pgstore: merge has no members")
	}
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("pgstore: merge begin: %w", err)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, insertMergeSQL,
		rec.MergeID, rec.SurvivorTaskID, rec.SurvivorSpanID, rec.FlowType, rec.Group,
		rec.MergePoint, rec.MergeNextTag, rec.Decider, rec.DeciderRule, rec.Reason, time.Now())
	if err != nil {
		return false, fmt.Errorf("pgstore: record merge: %w", err)
	}
	inserted, err := res.RowsAffected()
	if err != nil {
		return false, fmt.Errorf("pgstore: merge rows affected: %w", err)
	}
	if inserted == 0 {
		return false, nil // already recorded; members are unchanged
	}
	for i, m := range rec.Members {
		idx := i
		if m.Index > 0 {
			idx = m.Index
		}
		if _, err := tx.ExecContext(ctx, insertMergeMemberSQL, rec.MergeID, m.TaskID, m.SpanID, idx); err != nil {
			return false, fmt.Errorf("pgstore: record merge member %s: %w", m.TaskID, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("pgstore: merge commit: %w", err)
	}
	return true, nil
}

const mergeColumns = `merge_id, survivor_taskid, survivor_spanid, flow_type, group_key,
    merge_point, merge_next_tag, decider, decider_rule, reason, created_at`

func scanMerge(sc interface{ Scan(...any) error }) (*MergeRecord, error) {
	r := &MergeRecord{}
	if err := sc.Scan(
		&r.MergeID, &r.SurvivorTaskID, &r.SurvivorSpanID, &r.FlowType, &r.Group,
		&r.MergePoint, &r.MergeNextTag, &r.Decider, &r.DeciderRule, &r.Reason, &r.CreatedAt,
	); err != nil {
		return nil, err
	}
	return r, nil
}

func (s *Store) loadMergeMembers(ctx context.Context, records []*MergeRecord) error {
	if len(records) == 0 {
		return nil
	}
	ids := make([]any, 0, len(records))
	byID := make(map[string]*MergeRecord, len(records))
	for _, r := range records {
		ids = append(ids, r.MergeID)
		byID[r.MergeID] = r
		r.Members = []MergeMember{}
	}
	q := `SELECT merge_id, taskid, spanid, member_index FROM flow_merge_members
WHERE merge_id IN (` + placeholders(len(ids)) + `) ORDER BY merge_id, member_index`
	rows, err := s.db.QueryContext(ctx, q, ids...)
	if err != nil {
		return fmt.Errorf("pgstore: merge members: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		var m MergeMember
		var id string
		if err := rows.Scan(&id, &m.TaskID, &m.SpanID, &m.Index); err != nil {
			return fmt.Errorf("pgstore: scan merge member: %w", err)
		}
		if r := byID[id]; r != nil {
			r.Members = append(r.Members, m)
		}
	}
	return rows.Err()
}

func placeholders(n int) string {
	if n <= 0 {
		return "''"
	}
	parts := make([]string, n)
	for i := range parts {
		parts[i] = fmt.Sprintf("$%d", i+1)
	}
	return strings.Join(parts, ",")
}

// AllMerges returns the most recent merge facts, used by the engine to
// rehydrate its read model after a restart.
func (s *Store) AllMerges(ctx context.Context, limit int) ([]*MergeRecord, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	q := `SELECT ` + mergeColumns + ` FROM flow_merges ORDER BY created_at DESC LIMIT $1`
	rows, err := s.db.QueryContext(ctx, q, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list merges: %w", err)
	}
	out := []*MergeRecord{}
	for rows.Next() {
		r, err := scanMerge(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("pgstore: scan merge: %w", err)
		}
		out = append(out, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if err := s.loadMergeMembers(ctx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// MergesSince returns merge facts created strictly after the (at, mergeID)
// keyset cursor in ascending order, capped at limit. It is the incremental
// replacement for AllMerges: the engine keeps its watermark and only asks for
// what changed, instead of re-reading the whole table every tick.
func (s *Store) MergesSince(ctx context.Context, at time.Time, mergeID string, limit int) ([]*MergeRecord, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 200
	}
	q := `SELECT ` + mergeColumns + ` FROM flow_merges
WHERE (created_at, merge_id) > ($1, $2)
ORDER BY created_at ASC, merge_id ASC LIMIT $3`
	rows, err := s.db.QueryContext(ctx, q, at, mergeID, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list merges since: %w", err)
	}
	out := []*MergeRecord{}
	for rows.Next() {
		r, err := scanMerge(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("pgstore: scan merge: %w", err)
		}
		out = append(out, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	if err := s.loadMergeMembers(ctx, out); err != nil {
		return nil, err
	}
	return out, nil
}

// TaskIDMark is one keyset position returned by TaskIDsSince: the newest
// flow_calls row timestamp for a task, used to resume the next page.
type TaskIDMark struct {
	TaskID string
	LastAt time.Time
}

// TaskIDsSince returns distinct task ids that have a flow_calls row created
// strictly after the (at, taskID) keyset cursor, oldest first, capped at
// limit. It lets the engine hydrate only tasks it has not seen yet instead of
// re-reading a fixed window on every tick. A task whose later hop arrives
// reappears in a later page because its max(created_at) advances.
func (s *Store) TaskIDsSince(ctx context.Context, at time.Time, taskID string, limit int) ([]TaskIDMark, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 1000 {
		limit = 500
	}
	const q = `SELECT taskid, max(created_at) AS last_at FROM flow_calls
GROUP BY taskid
HAVING (max(created_at), taskid) > ($1, $2)
ORDER BY last_at ASC, taskid ASC LIMIT $3`
	rows, err := s.db.QueryContext(ctx, q, at, taskID, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list task ids since: %w", err)
	}
	defer rows.Close()
	out := []TaskIDMark{}
	for rows.Next() {
		var m TaskIDMark
		if err := rows.Scan(&m.TaskID, &m.LastAt); err != nil {
			return nil, fmt.Errorf("pgstore: scan task id: %w", err)
		}
		out = append(out, m)
	}
	return out, rows.Err()
}

// ListMergesByTask returns every merge fact involving a task, as survivor or
// as a member.
func (s *Store) ListMergesByTask(ctx context.Context, taskID string, limit int) ([]*MergeRecord, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 500 {
		limit = 100
	}
	q := `SELECT ` + mergeColumns + ` FROM flow_merges m
WHERE m.survivor_taskid = $1
   OR EXISTS (SELECT 1 FROM flow_merge_members mm
              WHERE mm.merge_id = m.merge_id AND mm.taskid = $1)
ORDER BY m.created_at DESC LIMIT $2`
	rows, err := s.db.QueryContext(ctx, q, taskID, limit)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list merges for %s: %w", taskID, err)
	}
	out := []*MergeRecord{}
	for rows.Next() {
		r, err := scanMerge(rows)
		if err != nil {
			rows.Close()
			return nil, fmt.Errorf("pgstore: scan merge: %w", err)
		}
		out = append(out, r)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(out))
	for _, r := range out {
		ids = append(ids, r.MergeID)
	}
	if len(ids) > 0 {
		if err := s.loadMergeMembers(ctx, out); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// GetMerge returns one merge fact with its member list.
func (s *Store) GetMerge(ctx context.Context, mergeID string) (*MergeRecord, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	q := `SELECT ` + mergeColumns + ` FROM flow_merges WHERE merge_id = $1`
	r, err := scanMerge(s.db.QueryRowContext(ctx, q, mergeID))
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return nil, nil
		}
		return nil, fmt.Errorf("pgstore: get merge %s: %w", mergeID, err)
	}
	if err := s.loadMergeMembers(ctx, []*MergeRecord{r}); err != nil {
		return nil, err
	}
	return r, nil
}
