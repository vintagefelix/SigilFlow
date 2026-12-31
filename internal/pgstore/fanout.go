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

// FanoutRun is one dynamic fan-out (foreach) instance: it records the
// flowchart node, the per-item edge tag, the after-join edge tag, the runtime
// item count and the join counters. fanout_items holds each expanded call.
type FanoutRun struct {
	FanoutID     string            `json:"fanout_id"`
	WorkflowID   string            `json:"workflow_id"`
	RunID        string            `json:"run_id,omitempty"`
	FlowID       string            `json:"flow_id,omitempty"`
	NodeID       string            `json:"node_id"`
	EachEdgeID   string            `json:"each_edge_id,omitempty"`
	EachTag      string            `json:"each_tag"`
	AfterEdgeID  string            `json:"after_edge_id,omitempty"`
	AfterTag     string            `json:"after_tag"`
	JoinMode     string            `json:"join_mode"`
	Total        int               `json:"total"`
	Completed    int               `json:"completed"`
	Failed       int               `json:"failed"`
	Status       string            `json:"status"`
	Body         string            `json:"body,omitempty"`
	Headers      map[string]string `json:"headers,omitempty"`
	ParentSpanID string            `json:"parent_spanid,omitempty"`
	Result       string            `json:"result,omitempty"`
	LastError    string            `json:"last_error,omitempty"`
	CreatedAt    time.Time         `json:"created_at"`
	UpdatedAt    time.Time         `json:"updated_at"`
	FinalizedAt  *time.Time        `json:"finalized_at,omitempty"`
	Items        []FanoutItem      `json:"items,omitempty"`
}

// FanoutItem is one runtime-expanded item of a foreach node.
type FanoutItem struct {
	FanoutID  string `json:"-"`
	Index     int    `json:"index"`
	TaskID    string `json:"task_id"`
	Status    string `json:"status"`
	Body      string `json:"body,omitempty"`
	Result    string `json:"result,omitempty"`
	LastError string `json:"last_error,omitempty"`
}

const fanoutColumns = `fanout_id, workflow_id, run_id, flow_id, node_id,
    each_edge_id, each_tag, after_edge_id, after_tag, join_mode,
    total, completed, failed, status, body, headers, parent_spanid,
    result, last_error, created_at, updated_at, finalized_at`

func scanFanoutRun(sc interface{ Scan(...any) error }) (*FanoutRun, error) {
	r := &FanoutRun{}
	var hdrs []byte
	var finalized sql.NullTime
	if err := sc.Scan(
		&r.FanoutID, &r.WorkflowID, &r.RunID, &r.FlowID, &r.NodeID,
		&r.EachEdgeID, &r.EachTag, &r.AfterEdgeID, &r.AfterTag, &r.JoinMode,
		&r.Total, &r.Completed, &r.Failed, &r.Status, &r.Body, &hdrs, &r.ParentSpanID,
		&r.Result, &r.LastError, &r.CreatedAt, &r.UpdatedAt, &finalized,
	); err != nil {
		return nil, err
	}
	r.Headers = map[string]string{}
	if len(hdrs) > 0 {
		_ = json.Unmarshal(hdrs, &r.Headers)
	}
	if finalized.Valid {
		t := finalized.Time
		r.FinalizedAt = &t
	}
	return r, nil
}

// CreateFanoutRun inserts one foreach run and its expanded item index rows
// atomically. Idempotent on fanout_id so duplicate trigger requests never
// expand a second time.
func (s *Store) CreateFanoutRun(ctx context.Context, r *FanoutRun, items []FanoutItem) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	if r == nil || r.FanoutID == "" || r.WorkflowID == "" {
		return false, fmt.Errorf("pgstore: fanout_id and workflow_id are required")
	}
	if r.RunID == "" {
		r.RunID = "1"
	}
	if r.JoinMode == "" {
		r.JoinMode = "all"
	}
	if r.Status == "" {
		r.Status = "running"
	}
	hdrs, err := json.Marshal(r.Headers)
	if err != nil {
		return false, fmt.Errorf("pgstore: marshal fanout headers: %w", err)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("pgstore: create fanout: %w", err)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `INSERT INTO fanout_runs
    (fanout_id, workflow_id, run_id, flow_id, node_id, each_edge_id, each_tag,
     after_edge_id, after_tag, join_mode, total, status, body, headers, parent_spanid)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14::jsonb,$15)
ON CONFLICT (fanout_id) DO NOTHING`,
		r.FanoutID, r.WorkflowID, r.RunID, r.FlowID, r.NodeID, r.EachEdgeID, r.EachTag,
		r.AfterEdgeID, r.AfterTag, r.JoinMode, r.Total, r.Status, r.Body, string(hdrs), r.ParentSpanID)
	if err != nil {
		return false, fmt.Errorf("pgstore: insert fanout run: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return false, nil
	}
	for _, it := range items {
		if _, err := tx.ExecContext(ctx, `INSERT INTO fanout_items
    (fanout_id, item_index, task_id, status, body) VALUES ($1,$2,$3,'pending',$4)`,
			r.FanoutID, it.Index, it.TaskID, it.Body); err != nil {
			return false, fmt.Errorf("pgstore: insert fanout item: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return false, fmt.Errorf("pgstore: commit fanout: %w", err)
	}
	return true, nil
}

// GetFanoutRun loads one run with its items ordered by index.
func (s *Store) GetFanoutRun(ctx context.Context, fanoutID string) (*FanoutRun, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	r, err := scanFanoutRun(s.db.QueryRowContext(ctx, `SELECT `+fanoutColumns+`
FROM fanout_runs WHERE fanout_id = $1`, fanoutID))
	if err == sql.ErrNoRows {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("pgstore: get fanout run: %w", err)
	}
	items, err := s.listFanoutItems(ctx, fanoutID)
	if err != nil {
		return nil, err
	}
	r.Items = items
	return r, nil
}

func (s *Store) listFanoutItems(ctx context.Context, fanoutID string) ([]FanoutItem, error) {
	rows, err := s.db.QueryContext(ctx, `SELECT item_index, task_id, status, body, result, last_error
FROM fanout_items WHERE fanout_id = $1 ORDER BY item_index`, fanoutID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list fanout items: %w", err)
	}
	defer rows.Close()
	out := []FanoutItem{}
	for rows.Next() {
		var it FanoutItem
		it.FanoutID = fanoutID
		if err := rows.Scan(&it.Index, &it.TaskID, &it.Status, &it.Body, &it.Result, &it.LastError); err != nil {
			return nil, fmt.Errorf("pgstore: scan fanout item: %w", err)
		}
		out = append(out, it)
	}
	return out, rows.Err()
}

// ListFanoutRuns returns every foreach instance of one workflow.
func (s *Store) ListFanoutRuns(ctx context.Context, workflowID string) ([]*FanoutRun, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	rows, err := s.db.QueryContext(ctx, `SELECT `+fanoutColumns+`
FROM fanout_runs WHERE workflow_id = $1 ORDER BY created_at`, workflowID)
	if err != nil {
		return nil, fmt.Errorf("pgstore: list fanout runs: %w", err)
	}
	defer rows.Close()
	out := []*FanoutRun{}
	for rows.Next() {
		r, err := scanFanoutRun(rows)
		if err != nil {
			return nil, fmt.Errorf("pgstore: scan fanout run: %w", err)
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	for _, r := range out {
		items, err := s.listFanoutItems(ctx, r.FanoutID)
		if err != nil {
			return nil, err
		}
		r.Items = items
	}
	return out, nil
}

// RecordFanoutItem records the terminal result of one expanded item and
// updates the run's completed/failed counters atomically. A duplicate report
// (already terminal item) is a no-op that returns the current run.
func (s *Store) RecordFanoutItem(ctx context.Context, fanoutID string, index int, status, result, lastError string) (*FanoutRun, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("pgstore: record fanout item: %w", err)
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, `UPDATE fanout_items SET
    status = $3, result = $4, last_error = $5, updated_at = now()
WHERE fanout_id = $1 AND item_index = $2 AND status = 'pending'`,
		fanoutID, index, status, result, lastError)
	if err != nil {
		return nil, fmt.Errorf("pgstore: update fanout item: %w", err)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		if _, err := tx.ExecContext(ctx, `UPDATE fanout_runs SET
    completed = completed + CASE WHEN $2 = 'done' THEN 1 ELSE 0 END,
    failed = failed + CASE WHEN $2 = 'failed' THEN 1 ELSE 0 END,
    updated_at = now()
WHERE fanout_id = $1 AND status = 'running'`, fanoutID, status); err != nil {
			return nil, fmt.Errorf("pgstore: update fanout counters: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return nil, fmt.Errorf("pgstore: commit fanout item: %w", err)
	}
	return s.GetFanoutRun(ctx, fanoutID)
}

// FinalizeFanoutRun transitions a running fanout to its terminal status. Only
// the first caller wins (returns true), so the after-join tag is emitted once
// even when several items report concurrently.
func (s *Store) FinalizeFanoutRun(ctx context.Context, fanoutID, status, result, lastError string) (bool, error) {
	if err := s.ensure(ctx); err != nil {
		return false, err
	}
	res, err := s.db.ExecContext(ctx, `UPDATE fanout_runs SET
    status = $2, result = $3, last_error = $4, finalized_at = now(), updated_at = now()
WHERE fanout_id = $1 AND status = 'running'`, fanoutID, status, result, lastError)
	if err != nil {
		return false, fmt.Errorf("pgstore: finalize fanout: %w", err)
	}
	n, _ := res.RowsAffected()
	return n > 0, nil
}
