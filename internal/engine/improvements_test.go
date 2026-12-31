// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// TestDispatchesRunConcurrentlyWithoutBlockingScan proves that outbound
// activity calls are executed by a bounded worker pool: Scan returns as soon
// as the batch is handed off, and several calls can be in flight at once.
func TestDispatchesRunConcurrentlyWithoutBlockingScan(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL dispatch concurrency test")
	}
	ctx := context.Background()
	pg, err := pgstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	seed, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatal(err)
	}
	var active, maxActive int32
	release := make(chan struct{})
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&active, 1)
		for {
			m := atomic.LoadInt32(&maxActive)
			if n <= m || atomic.CompareAndSwapInt32(&maxActive, m, n) {
				break
			}
		}
		<-release
		atomic.AddInt32(&active, -1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	e := NewWorkflowEngine(pg, nil, nil, sink.URL, seed)
	base := "disp-conc-" + time.Now().Format("150405.000000000")
	t.Cleanup(func() {
		ids := make([]string, 0, 3)
		for i := 1; i <= 3; i++ {
			id := base + "-" + string(rune('0'+i))
			_, _ = pg.CancelWorkflowDispatches(context.Background(), id)
			_, _ = pg.CancelWorkflowActivities(context.Background(), id)
			ids = append(ids, "act:"+id)
		}
		_ = pg.PurgeTaskIDs(context.Background(), ids)
	})
	// due_at in the past so this test's three rows are claimed before any
	// older leftover row in a shared test database.
	past := time.Now().Add(-24 * time.Hour)
	for i := 1; i <= 3; i++ {
		wf := base + "-" + string(rune('0'+i))
		taskID := "act:" + wf
		if created, err := e.Enqueue(ctx, &pgstore.ActivityTask{
			TaskID: taskID, WorkflowID: wf, Kind: "forward", Tag: "infoInfo",
			Body: `{}`, DueAt: past,
		}); err != nil || !created {
			t.Fatalf("enqueue %s created=%v err=%v", taskID, created, err)
		}
	}

	start := time.Now()
	e.processDispatches(ctx)
	handOff := time.Since(start)
	if handOff > time.Second {
		t.Fatalf("processDispatches blocked for %s; it must only claim and hand off", handOff)
	}

	deadline := time.Now().Add(3 * time.Second)
	for atomic.LoadInt32(&maxActive) < 2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	got := atomic.LoadInt32(&maxActive)
	close(release)
	waitCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := e.WaitDispatches(waitCtx); err != nil {
		t.Fatalf("dispatches did not settle: %v", err)
	}
	if got < 2 {
		t.Fatalf("max concurrent outbound calls = %d, want >= 2 (dispatches ran serially)", got)
	}
	for i := 1; i <= 3; i++ {
		wf := base + "-" + string(rune('0'+i))
		disp, err := pg.GetDispatch(ctx, "dispatch:"+"act:"+wf)
		if err != nil || disp == nil || disp.Status != "completed" {
			t.Fatalf("dispatch for %s not completed: %+v err=%v", wf, disp, err)
		}
	}
}

// countingCallRows wraps fakeCallRows to count ByTask calls so the test can
// distinguish a full rescan from an incremental sync.
type countingCallRows struct {
	inner   fakeCallRows
	byTask  *int32
	rowsMux *int32
}

func (c countingCallRows) AllTaskIDs(_ context.Context, _ int) ([]string, error) {
	return c.inner.AllTaskIDs(context.Background(), 0)
}

func (c countingCallRows) TaskIDsSince(ctx context.Context, at time.Time, id string, limit int) ([]pgstore.TaskIDMark, error) {
	atomic.AddInt32(c.rowsMux, 1)
	return c.inner.TaskIDsSince(ctx, at, id, limit)
}

func (c countingCallRows) ByTask(ctx context.Context, taskID string, limit int) ([]*pgstore.Row, error) {
	atomic.AddInt32(c.byTask, 1)
	return c.inner.ByTask(ctx, taskID, limit)
}

// TestSyncMergesIsIncremental proves the periodic read-model sync only reads
// rows created since the last pass instead of re-scanning every task.
func TestSyncMergesIsIncremental(t *testing.T) {
	store, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	server := NewHTTPServer(store)
	now := time.Now().Add(-time.Hour)
	row := func(id, tag, span string, at time.Time) *pgstore.Row {
		done := at.Add(time.Second)
		return &pgstore.Row{
			TaskID: id, SpanID: span, Tag: tag, SourceService: "listen-service",
			TargetService: "algorithm-service", Method: "POST", Path: "/output/" + tag,
			Body: "", Status: "completed", HTTPStatus: "200",
			CreatedAt: at, UpdatedAt: done, CompletedAt: &done,
		}
	}
	rows := map[string][]*pgstore.Row{
		"sync-task-1": {row("sync-task-1", "info", "s11", now)},
		"sync-task-2": {row("sync-task-2", "infoInfo", "s21", now)},
	}
	var byTask, since int32
	server.calls = countingCallRows{
		inner:   fakeCallRows{rows: rows},
		byTask:  &byTask,
		rowsMux: &since,
	}
	server.merges = newFakeMergeStore()

	server.ReloadMerges()
	if got := atomic.LoadInt32(&byTask); got != 2 {
		t.Fatalf("startup reload hydrated %d tasks, want 2", got)
	}
	if store.Get("sync-task-1") == nil || store.Get("sync-task-2") == nil {
		t.Fatal("startup reload did not rebuild the read model")
	}

	// Nothing new: the periodic sync must not re-read any task rows.
	atomic.StoreInt32(&byTask, 0)
	atomic.StoreInt32(&since, 0)
	server.SyncMerges()
	if got := atomic.LoadInt32(&byTask); got != 0 {
		t.Fatalf("idle sync re-read %d tasks, want 0 (full rescan regression)", got)
	}

	// One new task appears; only that task is hydrated.
	rows["sync-task-3"] = []*pgstore.Row{row("sync-task-3", "info", "s31", now.Add(time.Minute))}
	server.SyncMerges()
	if got := atomic.LoadInt32(&byTask); got != 1 {
		t.Fatalf("incremental sync read %d tasks, want 1", got)
	}
	if store.Get("sync-task-3") == nil {
		t.Fatal("incremental sync did not hydrate the new task")
	}

	// A new hop for an existing task re-surfaces that task and fills the gap.
	rows["sync-task-2"] = append(rows["sync-task-2"], row("sync-task-2", "fusion-info", "s22", now.Add(2*time.Minute)))
	atomic.StoreInt32(&byTask, 0)
	server.SyncMerges()
	if got := atomic.LoadInt32(&byTask); got != 1 {
		t.Fatalf("hop sync read %d tasks, want 1", got)
	}
	if f := store.Get("sync-task-2"); f == nil || len(f.Steps) < 2 {
		t.Fatalf("new hop was not hydrated into existing flow: %+v", f)
	}
}

func TestSyncMergesWithoutPostgresDoesNotPanic(t *testing.T) {
	s := NewHTTPServer(testStore(t)).WithPending(nil)
	s.ReloadMerges()
	s.SyncMerges()
}
