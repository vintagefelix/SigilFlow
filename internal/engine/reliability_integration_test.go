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

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// TestP0ReliabilityAgainstPostgres exercises the durable decision inbox,
// the transactional dispatch outbox, and per-execution flowchart pinning.
// Set PG_DSN to enable it; it uses unique workflow ids and purges them.
func TestP0ReliabilityAgainstPostgres(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL reliability integration test")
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
	var emitted atomic.Int32
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		emitted.Add(1)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	e := NewWorkflowEngine(pg, nil, nil, sink.URL, seed)
	base := "p0-it-" + time.Now().Format("20060102-150405.000000000")
	defer func() {
		_ = pg.PurgeTaskIDs(ctx, []string{base, base + "-new", base + "-retry"})
	}()

	he := flowagent.TraceEvent{
		TaskID: base, SpanID: "span-inbox-1", Tag: "info", Phase: "request",
		Body: `{"flow":"info"}`, Timestamp: time.Now(),
	}
	if err := e.EnqueueDecision(ctx, he); err != nil {
		t.Fatalf("enqueue decision: %v", err)
	}
	// Duplicate Kafka delivery must collapse into one inbox row.
	if err := e.EnqueueDecision(ctx, he); err != nil {
		t.Fatalf("duplicate enqueue decision: %v", err)
	}
	d, err := pg.GetDecision(ctx, base+":"+decisionEventID(he))
	if err != nil || d == nil || d.Status != "pending" {
		t.Fatalf("decision inbox row = %+v err=%v", d, err)
	}
	e.processDecisions(ctx)
	exec, err := pg.GetExecution(ctx, base)
	if err != nil || exec == nil {
		t.Fatalf("execution = %+v err=%v", exec, err)
	}
	if exec.GraphVersion < 1 || len(exec.GraphSnapshot) == 0 {
		t.Fatalf("execution did not pin graph version/snapshot: version=%d snapshot=%d", exec.GraphVersion, len(exec.GraphSnapshot))
	}
	d, _ = pg.GetDecision(ctx, base+":"+decisionEventID(he))
	if d == nil || d.Status != "completed" {
		t.Fatalf("decision not completed: %+v", d)
	}
	hist, err := pg.ListHistory(ctx, base, 100)
	if err != nil || len(hist) == 0 {
		t.Fatalf("history = %v err=%v", hist, err)
	}
	found := false
	for _, ev := range hist {
		if ev.EventID == decisionEventID(he) {
			found = true
		}
	}
	if !found {
		t.Fatalf("history missing decision event %s", decisionEventID(he))
	}

	// Hot-reload to a different catalog: the existing execution keeps its
	// pinned snapshot, while a new execution gets the new version.
	changed, err := ParseCatalogGraphs(seedWithChangedCatalog(t, seed))
	if err != nil {
		t.Fatal(err)
	}
	e.graphs = changed
	if got := e.GraphForWorkflow(ctx, base); got.VersionID != exec.GraphVersion {
		t.Fatalf("pinned graph changed after hot reload: %d -> %d", exec.GraphVersion, got.VersionID)
	}
	he2 := flowagent.TraceEvent{
		TaskID: base + "-new", SpanID: "span-inbox-2", Tag: "info", Phase: "request",
		Body: `{"flow":"info"}`, Timestamp: time.Now(),
	}
	if err := e.EnqueueDecision(ctx, he2); err != nil {
		t.Fatal(err)
	}
	e.processDecisions(ctx)
	exec2, err := pg.GetExecution(ctx, base+"-new")
	if err != nil || exec2 == nil || exec2.GraphVersion != changed.VersionID {
		t.Fatalf("new execution version = %+v want %d err=%v", exec2, changed.VersionID, err)
	}

	// Enqueue writes activity + scheduled history + dispatch intent atomically.
	actID := "act:" + base + ":step1"
	created, err := e.Enqueue(ctx, &pgstore.ActivityTask{
		TaskID: actID, WorkflowID: base, Kind: "forward", Tag: "infoInfo", Body: `{}`,
	})
	if err != nil || !created {
		t.Fatalf("enqueue activity created=%v err=%v", created, err)
	}
	disp, err := pg.GetDispatch(ctx, "dispatch:"+actID)
	if err != nil || disp == nil || disp.Status != "pending" {
		t.Fatalf("dispatch outbox row = %+v err=%v", disp, err)
	}
	hist, _ = pg.ListHistory(ctx, base, 100)
	scheduled := false
	for _, ev := range hist {
		if ev.EventID == "activity:"+actID+":scheduled" {
			scheduled = true
		}
	}
	if !scheduled {
		t.Fatal("ActivityTaskScheduled history missing before dispatch")
	}
	e.processDispatches(ctx)
	if err := e.WaitDispatches(ctx); err != nil {
		t.Fatalf("wait dispatches: %v", err)
	}
	if emitted.Load() != 1 {
		t.Fatalf("emitted %d times, want 1", emitted.Load())
	}
	disp, _ = pg.GetDispatch(ctx, "dispatch:"+actID)
	if disp == nil || disp.Status != "completed" {
		t.Fatalf("dispatch not completed: %+v", disp)
	}
	// Re-enqueue is idempotent and does not re-emit.
	created, err = e.Enqueue(ctx, &pgstore.ActivityTask{
		TaskID: actID, WorkflowID: base, Kind: "forward", Tag: "infoInfo", Body: `{}`,
	})
	if err != nil || created || emitted.Load() != 1 {
		t.Fatalf("duplicate enqueue created=%v emitted=%d err=%v", created, emitted.Load(), err)
	}

	// Stale requeue must not reopen an already completed decision.
	if err := pg.RequeueDecision(ctx, d.DecisionID, "stale retry", 1000); err != nil {
		t.Fatal(err)
	}
	d, _ = pg.GetDecision(ctx, d.DecisionID)
	if d == nil || d.Status != "completed" {
		t.Fatalf("completed decision was reopened: %+v", d)
	}
	// A fresh decision can be claimed and requeued with backoff and an error.
	he3 := flowagent.TraceEvent{
		TaskID: base + "-retry", SpanID: "span-retry", Tag: "info", Phase: "request", Body: `{}`,
	}
	if err := e.EnqueueDecision(ctx, he3); err != nil {
		t.Fatal(err)
	}
	claimed, err := pg.ClaimDueDecisions(ctx, "test-owner", 50)
	if err != nil {
		t.Fatal(err)
	}
	if len(claimed) != 1 || claimed[0].DecisionID != base+"-retry:"+decisionEventID(he3) {
		t.Fatalf("unexpected claimed decisions: %+v", claimed)
	}
	if err := pg.RequeueDecision(ctx, claimed[0].DecisionID, "simulated transient failure", 1000); err != nil {
		t.Fatal(err)
	}
	d, _ = pg.GetDecision(ctx, claimed[0].DecisionID)
	if d == nil || d.Status != "pending" || d.Attempts != 1 || d.LastError != "simulated transient failure" {
		t.Fatalf("requeued decision = %+v", d)
	}
}
