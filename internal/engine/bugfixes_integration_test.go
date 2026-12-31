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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func openBugfixPG(t *testing.T) (*pgstore.Store, string, context.Context) {
	t.Helper()
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL bugfix integration tests")
	}
	ctx := context.Background()
	pg, err := pgstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = pg.Close() })
	return pg, dsn, ctx
}

// Bug 1 + 2: update_id is scoped per workflow and update payloads cannot
// overwrite tenant/business_key/region isolation metadata.
func TestWorkflowUpdateScopedAndCannotMoveTenant(t *testing.T) {
	pg, _, ctx := openBugfixPG(t)
	base := "updfix-" + time.Now().Format("20060102-150405.000000")
	idA, idB := base+"-a", base+"-b"
	t.Cleanup(func() { _ = pg.PurgeTaskIDs(ctx, []string{idA, idB}) })

	for _, id := range []string{idA, idB} {
		if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
			WorkflowID: id, Status: "running", FlowType: "info",
			TenantID: "acme", BusinessKey: "BK-" + id, Region: "cn-east-1",
		}); err != nil {
			t.Fatal(err)
		}
	}
	applied, _, err := pg.ApplyWorkflowUpdate(ctx, idA, "shared-id", "set", json.RawMessage(`{"k":"a"}`))
	if err != nil || !applied {
		t.Fatalf("apply A = %v %v", applied, err)
	}
	// Same update_id on a different workflow must still apply.
	applied, _, err = pg.ApplyWorkflowUpdate(ctx, idB, "shared-id", "set", json.RawMessage(`{"k":"b"}`))
	if err != nil || !applied {
		t.Fatalf("same update_id on another workflow was ignored: %v %v", applied, err)
	}
	// Duplicate on the same workflow stays idempotent.
	applied, state, err := pg.ApplyWorkflowUpdate(ctx, idA, "shared-id", "set", json.RawMessage(`{"k":"a"}`))
	if err != nil || applied || !strings.Contains(string(state), `"a"`) {
		t.Fatalf("duplicate apply A = %v state=%s err=%v", applied, state, err)
	}
	// An update body trying to change isolation metadata only merges state.
	applied, _, err = pg.ApplyWorkflowUpdate(ctx, idA, "evil", "x",
		json.RawMessage(`{"tenant_id":"other","business_key":"HACK","region":"mars","flag":true}`))
	if err != nil || !applied {
		t.Fatalf("apply evil = %v %v", applied, err)
	}
	exec, _ := pg.GetExecution(ctx, idA)
	if exec == nil || exec.TenantID != "acme" || exec.BusinessKey != "BK-"+idA || exec.Region != "cn-east-1" {
		t.Fatalf("update overwrote isolation metadata: %+v", exec)
	}
	if !strings.Contains(string(exec.State), `"flag": true`) && !strings.Contains(string(exec.State), `"flag":true`) {
		t.Fatalf("update state not merged: %s", string(exec.State))
	}
	updates, _ := pg.ListWorkflowUpdates(ctx, idA)
	if len(updates) != 2 {
		t.Fatalf("workflow A updates = %d, want 2", len(updates))
	}
}

// Bug 4 + 7: reset works past the 500th history event and clears the durable
// cancellation signal.
func TestResetFindsLateHistoryAndClearsCancelSignal(t *testing.T) {
	pg, dsn, ctx := openBugfixPG(t)
	base := "resetfix-" + time.Now().Format("20060102-150405.000000")
	t.Cleanup(func() { _ = pg.PurgeTaskIDs(ctx, []string{base}) })
	if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: base, Status: "running", FlowType: "info",
	}); err != nil {
		t.Fatal(err)
	}
	if err := pg.NoteCancelRequested(ctx, base); err != nil {
		t.Fatal(err)
	}
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.ExecContext(ctx, `INSERT INTO workflow_history
    (workflow_id, run_id, event_id, event_type, tag, attributes, occurred_at)
SELECT $1, '1', 'bulk-' || g, 'ActivityTaskScheduled', 'bulk', '{}'::jsonb,
       now() - interval '10 seconds'
FROM generate_series(1, 510) g`, base); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: base, EventID: "late-target", EventType: pgstore.EventActivityTaskScheduled,
		Tag: "info", OccurredAt: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	server := NewHTTPServer(testStore(t)).WithPending(pg)
	seed, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatal(err)
	}
	server.WithWorkflow(NewWorkflowEngine(pg, server, nil, "", seed))
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/workflows/"+base+"/reset",
		strings.NewReader(`{"event_id":"late-target"}`))
	server.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("reset beyond 500 events = %d: %s", w.Code, w.Body.String())
	}
	exec, _ := pg.GetExecution(ctx, base)
	if exec == nil || exec.Status != "running" || exec.CancelRequestedAt != nil {
		t.Fatalf("reset did not clear cancel signal/status: %+v", exec)
	}
}

// Bug 3: every schedule endpoint enforces the tenant boundary.
func TestScheduleEndpointsEnforceTenant(t *testing.T) {
	pg, dsn, ctx := openBugfixPG(t)
	base := "schedfix-" + time.Now().Format("20060102-150405.000000")
	id := base + "-a"
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	t.Cleanup(func() {
		_, _ = raw.ExecContext(ctx, `DELETE FROM schedule_runs WHERE schedule_id = $1`, id)
		_, _ = pg.DeleteSchedule(ctx, id)
	})
	sc := &pgstore.Schedule{
		ScheduleID: id, Flow: "batch", EveryMS: 3600000, TenantID: "acme",
		OverlapPolicy: "skip", NextRunAt: time.Now().UTC().Add(time.Hour),
	}
	if created, err := pg.CreateSchedule(ctx, sc); err != nil || !created {
		t.Fatalf("create schedule = %v %v", created, err)
	}
	server := NewHTTPServer(testStore(t)).WithPending(pg)
	cases := []struct{ method, path string }{
		{http.MethodGet, "/api/v1/schedules/" + id},
		{http.MethodDelete, "/api/v1/schedules/" + id},
		{http.MethodPost, "/api/v1/schedules/" + id + "/pause"},
		{http.MethodPost, "/api/v1/schedules/" + id + "/resume"},
		{http.MethodGet, "/api/v1/schedules/" + id + "/runs"},
		{http.MethodPost, "/api/v1/schedules/" + id + "/trigger"},
	}
	for _, tc := range cases {
		w := httptest.NewRecorder()
		req := httptest.NewRequest(tc.method, tc.path, nil)
		req.Header.Set("X-SigilFlow-Tenant", "other")
		server.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusForbidden {
			t.Errorf("%s %s cross-tenant = %d, want 403: %s", tc.method, tc.path, w.Code, w.Body.String())
		}
	}
	// Owner still reads it, and list filters it out for others.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/schedules/"+id, nil)
	req.Header.Set("X-SigilFlow-Tenant", "acme")
	server.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("owner GET = %d: %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/api/v1/schedules", nil)
	req.Header.Set("X-SigilFlow-Tenant", "other")
	server.Handler().ServeHTTP(w, req)
	if strings.Contains(w.Body.String(), id) {
		t.Errorf("list leaked another tenant's schedule: %s", w.Body.String())
	}
}

// Bug 5: skip drops the slot and advances to the next occurrence; buffer keeps
// the slot queued until the active run completes.
func TestScheduleOverlapSemantics(t *testing.T) {
	pg, dsn, ctx := openBugfixPG(t)
	base := "overlap-" + time.Now().Format("20060102-150405.000000")
	skipID, bufID := base+"-skip", base+"-buffer"
	skipActive, bufActive := base+"-run-skip", base+"-run-buf"
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	t.Cleanup(func() {
		_, _ = raw.ExecContext(ctx, `DELETE FROM schedule_runs WHERE schedule_id IN ($1,$2)`, skipID, bufID)
		_, _ = pg.DeleteSchedule(ctx, skipID)
		_, _ = pg.DeleteSchedule(ctx, bufID)
		_ = pg.PurgeTaskIDs(ctx, []string{skipActive, bufActive, base + "-task"})
	})

	var mu sync.Mutex
	hits := map[string]int{}
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		id, _ := body["schedule_id"].(string)
		mu.Lock()
		hits[id]++
		n := hits[id]
		mu.Unlock()
		taskID := fmt.Sprintf("%s-task-%d", base, n)
		_, _ = w.Write([]byte(`{"received":{"taskid":"` + taskID + `"}}`))
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	seed := func(scID, policy, activeID string) {
		if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
			WorkflowID: activeID, Status: "running", FlowType: "batch",
			BusinessKey: "schedule:" + scID,
		}); err != nil {
			t.Fatal(err)
		}
		sc := &pgstore.Schedule{
			ScheduleID: scID, Flow: "batch", EveryMS: 60000, TenantID: "acme",
			OverlapPolicy: policy, NextRunAt: time.Now().UTC().Add(-time.Second),
		}
		if created, err := pg.CreateSchedule(ctx, sc); err != nil || !created {
			t.Fatalf("create schedule %s = %v %v", scID, created, err)
		}
	}
	seed(skipID, "skip", skipActive)
	seed(bufID, "buffer", bufActive)

	seedJSON, _ := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	server := NewHTTPServer(testStore(t)).WithPending(pg)
	e := NewWorkflowEngine(pg, server, nil, sink.URL, seedJSON)
	server.WithWorkflow(e)
	// Shared test databases may hold other due schedules from earlier runs;
	// claim in small batches until our two schedules have been processed.
	for i := 0; i < 8; i++ {
		e.processSchedules(ctx)
	}

	mu.Lock()
	skipHits, bufHits := hits[skipID], hits[bufID]
	mu.Unlock()
	if skipHits != 0 || bufHits != 0 {
		t.Fatalf("overlap launched while active: skip=%d buffer=%d", skipHits, bufHits)
	}
	// skip: one skipped run, next_run_at jumps to the next 60s occurrence.
	skipRuns, _ := pg.ListScheduleRuns(ctx, skipID, 10)
	if len(skipRuns) != 1 || skipRuns[0].Status != "skipped" || !strings.Contains(skipRuns[0].Reason, "overlap:skip") {
		t.Fatalf("skip runs = %+v", skipRuns)
	}
	skipSc, _ := pg.GetSchedule(ctx, skipID)
	if skipSc == nil || skipSc.NextRunAt.Before(time.Now().UTC().Add(30*time.Second)) {
		t.Fatalf("skip next_run_at = %v, want next natural occurrence", skipSc)
	}
	// buffer: no skipped run recorded; retry is a few seconds away.
	bufRuns, _ := pg.ListScheduleRuns(ctx, bufID, 10)
	if len(bufRuns) != 0 {
		t.Fatalf("buffer recorded skipped runs: %+v", bufRuns)
	}
	bufSc, _ := pg.GetSchedule(ctx, bufID)
	if bufSc == nil || bufSc.NextRunAt.After(time.Now().UTC().Add(15*time.Second)) || !strings.Contains(bufSc.LastError, "overlap:buffer") {
		t.Fatalf("buffer schedule = %+v", bufSc)
	}
	// buffer launches once the active run finishes.
	if err := pg.UpdateExecution(ctx, &pgstore.WorkflowExecution{WorkflowID: bufActive, Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	if _, err := raw.ExecContext(ctx, `UPDATE schedules SET next_run_at = now() - interval '1 second' WHERE schedule_id = $1`, bufID); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 8; i++ {
		e.processSchedules(ctx)
	}
	mu.Lock()
	bufHitsAfter := hits[bufID]
	mu.Unlock()
	if bufHitsAfter != 1 {
		t.Fatalf("buffer launches after active finished = %d, want 1", bufHitsAfter)
	}
	bufRuns, _ = pg.ListScheduleRuns(ctx, bufID, 10)
	if len(bufRuns) != 1 || bufRuns[0].Status != "triggered" {
		t.Fatalf("buffer final runs = %+v", bufRuns)
	}
}

// Bug 6 + 8: a failing launch finalizes its request_id, retries reclaim it,
// and the stream idempotent path returns NDJSON.
func TestLaunchRequestRecoveryAndStreamDedupAgainstPostgres(t *testing.T) {
	pg, dsn, ctx := openBugfixPG(t)
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	reqFail := "reqfail-" + time.Now().Format("20060102-150405.000000")
	reqStream := reqFail + "-stream"
	t.Cleanup(func() {
		_, _ = raw.ExecContext(ctx, `DELETE FROM launch_requests WHERE request_id IN ($1,$2)`, reqFail, reqStream)
	})
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer failing.Close()
	var taskSeq atomic.Int64
	working := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := fmt.Sprintf("%s-task-%d", reqFail, taskSeq.Add(1))
		_, _ = w.Write([]byte(`{"received":{"taskid":"` + id + `"}}`))
	}))
	defer working.Close()
	server := NewHTTPServer(testStore(t)).WithPending(pg)

	// Failing launch must not leave the request pending.
	t.Setenv("SIGILFLOW_LISTEN_URL", failing.URL+"/ingest")
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1,"request_id":"`+reqFail+`"}`)))
	if w.Code != http.StatusBadGateway {
		t.Fatalf("failing launch = %d: %s", w.Code, w.Body.String())
	}
	req, _ := pg.GetLaunchRequest(ctx, reqFail)
	if req == nil || req.Status != "failed" {
		t.Fatalf("failed launch request not finalized: %+v", req)
	}
	// Retry with the same request_id reclaims it and succeeds.
	t.Setenv("SIGILFLOW_LISTEN_URL", working.URL+"/ingest")
	w = httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1,"request_id":"`+reqFail+`"}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("retry launch = %d: %s", w.Code, w.Body.String())
	}
	req, _ = pg.GetLaunchRequest(ctx, reqFail)
	if req == nil || req.Status != "completed" || len(req.TaskIDs) != 1 {
		t.Fatalf("retried launch request = %+v", req)
	}

	// Stream launch then stream retry: both responses are NDJSON.
	w = httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch/stream",
		strings.NewReader(`{"flow":"info","count":1,"request_id":"`+reqStream+`"}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("stream launch = %d: %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch/stream",
		strings.NewReader(`{"flow":"info","count":1,"request_id":"`+reqStream+`"}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("stream dedup = %d: %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "application/x-ndjson") {
		t.Errorf("stream dedup Content-Type = %q, want ndjson", ct)
	}
	lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("stream dedup lines = %d, want 1 done event: %s", len(lines), w.Body.String())
	}
	var ev struct {
		Type   string `json:"type"`
		Detail struct {
			Deduplicated bool     `json:"deduplicated"`
			TaskIDs      []string `json:"taskids"`
		} `json:"detail"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &ev); err != nil || ev.Type != "done" || !ev.Detail.Deduplicated || len(ev.Detail.TaskIDs) != 1 {
		t.Fatalf("stream dedup event = %+v err=%v raw=%s", ev, err, lines[0])
	}

	// A stale pending reservation is reclaimable.
	staleID := reqFail + "-stale"
	t.Cleanup(func() {
		_, _ = raw.ExecContext(ctx, `DELETE FROM launch_requests WHERE request_id = $1`, staleID)
	})
	created, _, err := pg.ReserveLaunchRequest(ctx, staleID, "", "batch", 1)
	if err != nil || !created {
		t.Fatalf("reserve stale = %v %v", created, err)
	}
	if _, err := raw.ExecContext(ctx, `UPDATE launch_requests SET created_at = now() - interval '3 minutes' WHERE request_id = $1`, staleID); err != nil {
		t.Fatal(err)
	}
	created, _, err = pg.ReserveLaunchRequest(ctx, staleID, "", "batch", 1)
	if err != nil || !created {
		t.Fatalf("stale pending reservation was not reclaimed: %v %v", created, err)
	}
}
