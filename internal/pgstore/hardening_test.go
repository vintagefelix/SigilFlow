// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"
)

// openHardeningStore opens the integration database or skips.
func openHardeningStore(t *testing.T) (*Store, context.Context, string) {
	t.Helper()
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL hardening test")
	}
	ctx := context.Background()
	s, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = s.Close()
	})
	prefix := fmt.Sprintf("pg-hard-%.9d", time.Now().UnixNano())
	return s, ctx, prefix
}

// TestDispatchLeaseHonorsTaskTimeout pins the rule that a claimed dispatch is
// not treated as stale until max(staleAfter, timeout_ms+10s) has elapsed, so a
// slow downstream call is never re-claimed while it is still running.
func TestDispatchLeaseHonorsTaskTimeout(t *testing.T) {
	s, ctx, prefix := openHardeningStore(t)
	wf := prefix + "-wf"
	taskID := prefix + "-act"
	dispatchID := "dispatch:" + taskID

	if created, err := s.EnqueueActivity(ctx, &ActivityTask{
		TaskID: taskID, WorkflowID: wf, Kind: "forward", Tag: "infoInfo",
		Body: `{}`, TimeoutMS: 120000,
	}); err != nil || !created {
		t.Fatalf("enqueue activity created=%v err=%v", created, err)
	}
	t.Cleanup(func() {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM dispatch_outbox WHERE dispatch_id = $1`, dispatchID)
		_, _ = s.db.ExecContext(ctx, `DELETE FROM activity_tasks WHERE task_id = $1`, taskID)
		_, _ = s.db.ExecContext(ctx, `DELETE FROM workflow_history WHERE workflow_id = $1`, wf)
	})

	markClaimed := func(age string) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET
    status = 'claimed', claimed_by = 'owner-a', claimed_at = now() - $2::interval, attempts = attempts + 1
WHERE task_id = $1`, taskID, age); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE dispatch_outbox SET
    status = 'claimed', claimed_by = 'owner-a', claimed_at = now() - $2::interval, attempts = attempts + 1
WHERE dispatch_id = $1`, dispatchID, age); err != nil {
			t.Fatal(err)
		}
	}

	// 70s idle: past the default 60s stale threshold, but the task's own
	// timeout (120s) extends the lease to 130s, so the claim must survive.
	markClaimed("70 seconds")
	if _, err := s.ResetStaleDispatchClaims(ctx, 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResetStaleActivityClaims(ctx, 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if d, err := s.GetDispatch(ctx, dispatchID); err != nil || d == nil || d.Status != "claimed" {
		t.Fatalf("dispatch reset too early: %+v err=%v", d, err)
	}
	if tasks, err := s.ListActivities(ctx, wf, 10); err != nil || len(tasks) != 1 || tasks[0].Status != "claimed" {
		t.Fatalf("activity reset too early: %+v err=%v", tasks, err)
	}

	// 200s idle: beyond max(60s, 130s), the claim is genuinely stale.
	markClaimed("200 seconds")
	if _, err := s.ResetStaleDispatchClaims(ctx, 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if _, err := s.ResetStaleActivityClaims(ctx, 60*time.Second); err != nil {
		t.Fatal(err)
	}
	if d, err := s.GetDispatch(ctx, dispatchID); err != nil || d == nil || d.Status != "pending" {
		t.Fatalf("stale dispatch not reset: %+v err=%v", d, err)
	}
	if tasks, err := s.ListActivities(ctx, wf, 10); err != nil || len(tasks) != 1 || tasks[0].Status != "pending" {
		t.Fatalf("stale activity not reset: %+v err=%v", tasks, err)
	}
}

// TestDispatchSettlementIsFencedOnOwner proves a worker whose lease was lost
// cannot complete or requeue a claim now owned by someone else.
func TestDispatchSettlementIsFencedOnOwner(t *testing.T) {
	s, ctx, prefix := openHardeningStore(t)
	wf := prefix + "-wf"
	taskID := prefix + "-act"
	dispatchID := "dispatch:" + taskID

	if created, err := s.EnqueueActivity(ctx, &ActivityTask{
		TaskID: taskID, WorkflowID: wf, Kind: "forward", Tag: "infoInfo", Body: `{}`,
	}); err != nil || !created {
		t.Fatalf("enqueue activity created=%v err=%v", created, err)
	}
	t.Cleanup(func() {
		_, _ = s.db.ExecContext(ctx, `DELETE FROM dispatch_outbox WHERE dispatch_id = $1`, dispatchID)
		_, _ = s.db.ExecContext(ctx, `DELETE FROM activity_tasks WHERE task_id = $1`, taskID)
		_, _ = s.db.ExecContext(ctx, `DELETE FROM workflow_history WHERE workflow_id = $1`, wf)
	})
	claimBy := func(owner string) {
		t.Helper()
		if _, err := s.db.ExecContext(ctx, `UPDATE activity_tasks SET status='claimed', claimed_by=$2, claimed_at=now() WHERE task_id=$1`, taskID, owner); err != nil {
			t.Fatal(err)
		}
		if _, err := s.db.ExecContext(ctx, `UPDATE dispatch_outbox SET status='claimed', claimed_by=$2, claimed_at=now() WHERE dispatch_id=$1`, dispatchID, owner); err != nil {
			t.Fatal(err)
		}
	}
	claimBy("owner-b")

	// A stale owner's late completion must be dropped without touching rows.
	if err := s.CompleteDispatch(ctx, dispatchID, taskID, "owner-a", nil); err != nil {
		t.Fatalf("stale complete: %v", err)
	}
	if d, _ := s.GetDispatch(ctx, dispatchID); d == nil || d.Status != "claimed" || d.ClaimedBy != "owner-b" {
		t.Fatalf("stale complete mutated the claim: %+v", d)
	}
	// A stale owner's requeue must not release the newer owner's claim.
	if err := s.RequeueDispatch(ctx, dispatchID, taskID, "owner-a", "stale failure", "pending", time.Now()); err != nil {
		t.Fatalf("stale requeue: %v", err)
	}
	if d, _ := s.GetDispatch(ctx, dispatchID); d == nil || d.Status != "claimed" || d.ClaimedBy != "owner-b" {
		t.Fatalf("stale requeue mutated the claim: %+v", d)
	}
	// The real owner settles it as usual.
	if err := s.CompleteDispatch(ctx, dispatchID, taskID, "owner-b", nil); err != nil {
		t.Fatalf("owner complete: %v", err)
	}
	if d, _ := s.GetDispatch(ctx, dispatchID); d == nil || d.Status != "completed" {
		t.Fatalf("owner complete did not settle: %+v", d)
	}
	tasks, err := s.ListActivities(ctx, wf, 10)
	if err != nil || len(tasks) != 1 || tasks[0].Status != "completed" {
		t.Fatalf("activity not completed by owner: %+v err=%v", tasks, err)
	}
}

// TestQueryTimeoutBoundsStatements proves a stuck statement fails within
// QueryTimeout instead of hanging the caller (engine Scan / HTTP handler).
func TestQueryTimeoutBoundsStatements(t *testing.T) {
	s, ctx, _ := openHardeningStore(t)
	old := QueryTimeout
	QueryTimeout = 400 * time.Millisecond
	t.Cleanup(func() { QueryTimeout = old })

	start := time.Now()
	err := s.db.QueryRowContext(ctx, `SELECT pg_sleep(5)`).Scan(new(any))
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("pg_sleep(5) should have been cancelled by the query timeout")
	}
	if elapsed > 3*time.Second {
		t.Fatalf("query timeout not enforced: elapsed %s", elapsed)
	}

	// Normal queries (including multi-row reads through the wrapped rows
	// iterator) must still work after the timeout wrapper.
	rows, err := s.db.QueryContext(ctx, `SELECT generate_series(1, 5)`)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	n := 0
	for rows.Next() {
		n++
	}
	if err := rows.Err(); err != nil || n != 5 {
		t.Fatalf("rows n=%d err=%v", n, err)
	}
}

// TestClearAllClearsQueuesAndDoesNotPanic guards the operator "Clear all data"
// path: ClearAll used to size its counter array by hand, so adding durable
// tables made the loop panic with "index out of range" and net/http closed the
// connection (the UI showed an empty reply). It also left pending
// decision_inbox / dispatch_outbox rows behind.
func TestClearAllClearsQueuesAndDoesNotPanic(t *testing.T) {
	s, ctx, prefix := openHardeningStore(t)
	wf := prefix + "-clear"
	taskID := prefix + "-act"
	if _, err := s.EnqueueActivity(ctx, &ActivityTask{
		TaskID: taskID, WorkflowID: wf, Kind: "forward", Tag: "infoInfo",
		Body: `{}`, TimeoutMS: 5000,
	}); err != nil {
		t.Fatalf("enqueue activity: %v", err)
	}
	if _, err := s.EnqueueDecision(ctx, "dec:"+prefix, wf, "evt:"+prefix, []byte(`{"type":"x"}`)); err != nil {
		t.Fatalf("enqueue decision: %v", err)
	}

	if _, _, _, err := s.ClearAll(ctx); err != nil {
		t.Fatalf("clear all: %v", err)
	}

	for _, q := range []string{
		`SELECT count(*) FROM activity_tasks WHERE workflow_id = $1`,
		`SELECT count(*) FROM dispatch_outbox WHERE workflow_id = $1`,
		`SELECT count(*) FROM decision_inbox WHERE workflow_id = $1`,
	} {
		var n int
		if err := s.db.QueryRowContext(ctx, q, wf).Scan(&n); err != nil {
			t.Fatalf("count after clear: %v", err)
		}
		if n != 0 {
			t.Errorf("%s left %d rows after ClearAll", q, n)
		}
	}
}
