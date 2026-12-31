// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// TestAdaptivePollConfiguration pins the two idle-load levers: stale lease
// recovery is decoupled from the fast decision loop, and Wake() never blocks.
func TestAdaptivePollConfiguration(t *testing.T) {
	e := NewWorkflowEngine(nil, nil, nil, "", nil)
	if e.pollInterval != WorkflowPollInterval {
		t.Fatalf("pollInterval = %v, want %v", e.pollInterval, WorkflowPollInterval)
	}
	if e.idleInterval <= e.pollInterval {
		t.Fatalf("idleInterval %v must relax beyond pollInterval %v", e.idleInterval, e.pollInterval)
	}
	if e.staleCheckInterval < 5*time.Second {
		t.Fatalf("staleCheckInterval %v too frequent", e.staleCheckInterval)
	}
	if e.Scan(context.Background()) {
		t.Fatal("Scan on an unconfigured engine must report no work")
	}
	for i := 0; i < 20; i++ {
		e.Wake()
	}
}

// TestExecutionKeysetPagination exercises the (updated_at DESC, workflow_id)
// index ordering, opaque cursor encoding and the HTTP visibility endpoint,
// including legacy offset compatibility.
func TestExecutionKeysetPagination(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL pagination integration test")
	}
	ctx := context.Background()
	pg, err := pgstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	prefix := "page-it-" + time.Now().Format("20060102-150405.000000000")
	ids := []string{}
	defer func() { _ = pg.PurgeTaskIDs(ctx, ids) }()
	base := time.Now().UTC().Add(-time.Hour)
	for i := 0; i < 5; i++ {
		id := fmt.Sprintf("%s-%d", prefix, i)
		ids = append(ids, id)
		if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
			WorkflowID: id, Status: "running", FlowType: "info", TenantID: prefix,
		}); err != nil {
			t.Fatal(err)
		}
		if _, err := raw.ExecContext(ctx,
			`UPDATE workflow_executions SET updated_at = $1 WHERE workflow_id = $2`,
			base.Add(time.Duration(i)*time.Second), id); err != nil {
			t.Fatal(err)
		}
	}

	// Newest first: 4, 3, 2, 1, 0.
	want := []string{ids[4], ids[3], ids[2], ids[1], ids[0]}
	got := []string{}
	var cursor *pgstore.ExecutionCursor
	page := 0
	for {
		execs, next, err := pg.ListExecutionsPage(ctx, pgstore.ExecutionFilter{
			TenantID: prefix, Limit: 2, Cursor: cursor,
		})
		if err != nil {
			t.Fatal(err)
		}
		for _, ex := range execs {
			got = append(got, ex.WorkflowID)
		}
		page++
		if next == "" {
			break
		}
		if page >= 5 {
			t.Fatal("keyset pagination did not terminate")
		}
		cursor, err = pgstore.DecodeExecutionCursor(next)
		if err != nil {
			t.Fatal(err)
		}
	}
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("keyset pages = %v, want %v", got, want)
	}

	// HTTP API: cursor round-trip and legacy offset.
	server := NewHTTPServer(nil).WithPending(pg)
	e := NewWorkflowEngine(pg, server, nil, "", nil)
	server.WithWorkflow(e)
	call := func(rawURL string) map[string]any {
		t.Helper()
		req := httptest.NewRequest(http.MethodGet, rawURL, nil)
		req.Header.Set("X-SigilFlow-Tenant", prefix)
		w := httptest.NewRecorder()
		server.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d: %s", rawURL, w.Code, w.Body.String())
		}
		var out map[string]any
		if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	first := call("/api/v1/workflows?limit=2")
	nextCursor, _ := first["next_cursor"].(string)
	if nextCursor == "" {
		t.Fatal("first API page missing next_cursor")
	}
	second := call("/api/v1/workflows?limit=2&cursor=" + nextCursor)
	if second["next_cursor"] == "" {
		t.Fatal("second API page missing next_cursor")
	}
	legacy := call("/api/v1/workflows?limit=2&offset=2")
	if got := len(legacy["executions"].([]any)); got != 2 {
		t.Fatalf("legacy offset page length = %d, want 2", got)
	}
	bad := httptest.NewRecorder()
	server.Handler().ServeHTTP(bad, httptest.NewRequest(http.MethodGet, "/api/v1/workflows?cursor=not-base64", nil))
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("invalid cursor = %d, want 400", bad.Code)
	}
}

// TestScanActivityAndStaleRecovery verifies that the fast loop reports work
// honestly and that ResetStaleClaims still recovers abandoned leases.
func TestScanActivityAndStaleRecovery(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL scan integration test")
	}
	ctx := context.Background()
	pg, err := pgstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()

	prefix := "scan-it-" + time.Now().Format("20060102-150405.000000000")
	id := prefix + "-wf"
	defer func() { _ = pg.PurgeTaskIDs(ctx, []string{id}) }()
	if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: id, Status: "running", FlowType: "info", TenantID: prefix,
	}); err != nil {
		t.Fatal(err)
	}
	seed, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatal(err)
	}
	server := NewHTTPServer(testStore(t)).WithPending(pg)
	e := NewWorkflowEngine(pg, server, nil, "", seed)
	server.WithWorkflow(e)

	// A claimed activity older than the 60s lease must be recovered by the
	// slow recovery ticker, not by every 250ms scan.
	taskID := prefix + "-stale"
	if _, err := pg.EnqueueActivity(ctx, &pgstore.ActivityTask{
		TaskID: taskID, WorkflowID: id, Kind: "http", Tag: "info",
		TimeoutMS: 15000, Body: `{}`,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx,
		`UPDATE activity_tasks SET status = 'claimed', claimed_by = 'dead-pod', claimed_at = now() - interval '2 minutes' WHERE task_id = $1`,
		taskID); err != nil {
		t.Fatal(err)
	}
	e.ResetStaleClaims(ctx)
	var status string
	if err := raw.QueryRowContext(ctx, `SELECT status FROM activity_tasks WHERE task_id = $1`, taskID).Scan(&status); err != nil {
		t.Fatal(err)
	}
	if status != "pending" {
		t.Fatalf("stale claim status = %q, want pending", status)
	}

	he := flowagent.TraceEvent{TaskID: id, SpanID: "span-scan-1", Tag: "info", Phase: "request", Body: `{"flow":"info"}`, Timestamp: time.Now()}
	if err := e.EnqueueDecision(ctx, he); err != nil {
		t.Fatal(err)
	}
	if !e.Scan(ctx) {
		t.Fatal("Scan must report activity when a decision is queued")
	}
}
