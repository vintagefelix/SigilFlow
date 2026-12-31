// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"strings"
	"testing"
)

// The timestamp parameter is used in three positions (created_at,
// updated_at, completed_at CASE). Without an explicit cast lib/pq asks
// PostgreSQL to infer one type for all three and the INSERT fails with
// "inconsistent types deduced for parameter $17".
func TestRecordSQLCastsTimestamp(t *testing.T) {
	if n := strings.Count(recordSQL, "$17::timestamptz"); n != 3 {
		t.Errorf("recordSQL has %d explicit timestamp casts, want 3", n)
	}
	for _, want := range []string{
		"ON CONFLICT (taskid, spanid) DO UPDATE SET",
		"CASE WHEN EXCLUDED.phase = 'request' THEN EXCLUDED.headers ELSE flow_calls.headers END",
		"CASE WHEN EXCLUDED.phase = 'request' THEN EXCLUDED.body ELSE flow_calls.body END",
	} {
		if !strings.Contains(recordSQL, want) {
			t.Errorf("recordSQL missing %q", want)
		}
	}
}

func TestStatusFor(t *testing.T) {
	cases := []struct {
		phase, http, want string
	}{
		{"request", "", "pending"},
		{"response", "200", "completed"},
		{"response", "201", "completed"},
		{"response", "503", "failed"},
		{"response", "", "failed"},
	}
	for _, c := range cases {
		if got := statusFor(c.phase, c.http); got != c.want {
			t.Errorf("statusFor(%q,%q) = %q, want %q", c.phase, c.http, got, c.want)
		}
	}
}

func TestSchemaIsDurable(t *testing.T) {
	for _, want := range []string{"CREATE TABLE IF NOT EXISTS flow_calls", "PRIMARY KEY (taskid, spanid)", "flow_calls_pending_idx"} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema missing %q", want)
		}
	}
}

func TestSchemaContainsMergeTables(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS flow_merges",
		"CREATE TABLE IF NOT EXISTS flow_merge_members",
		"merge_next_tag  text",
		"PRIMARY KEY (merge_id, taskid)",
		"flow_merge_member_task_idx",
		"flow_merges_survivor_idx",
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema missing %q", want)
		}
	}
}

func TestMergeWritesAreIdempotent(t *testing.T) {
	if !strings.Contains(insertMergeSQL, "ON CONFLICT (merge_id) DO NOTHING") {
		t.Error("merge insert must be idempotent on merge_id")
	}
	if !strings.Contains(insertMergeMemberSQL, "ON CONFLICT (merge_id, taskid) DO NOTHING") {
		t.Error("member insert must be idempotent on (merge_id, taskid)")
	}
}

func TestMergeRecordValidation(t *testing.T) {
	// Validation happens before any SQL is issued, so a Store with no DB is
	// enough to exercise the argument checks.
	s := &Store{}
	for name, rec := range map[string]MergeRecord{
		"missing id":       {SurvivorTaskID: "s", Members: []MergeMember{{TaskID: "s"}}},
		"missing survivor": {MergeID: "m", Members: []MergeMember{{TaskID: "s"}}},
		"missing members":  {MergeID: "m", SurvivorTaskID: "s"},
	} {
		if _, err := s.RecordMerge(context.Background(), rec); err == nil {
			t.Errorf("%s: expected validation error", name)
		}
	}
}

func TestMergeRecordHasTask(t *testing.T) {
	r := &MergeRecord{SurvivorTaskID: "survivor", Members: []MergeMember{
		{TaskID: "survivor"}, {TaskID: "member-1"},
	}}
	for _, id := range []string{"survivor", "member-1"} {
		if !r.HasTask(id) {
			t.Errorf("HasTask(%q) = false, want true", id)
		}
	}
	if r.HasTask("other") {
		t.Error("HasTask(other) = true, want false")
	}
}

func TestClearStatementsRemoveWholeTaskGraph(t *testing.T) {
	if len(clearStatements) != 15 {
		t.Fatalf("clearStatements = %d, want 15", len(clearStatements))
	}
	for i, want := range []string{
		"DELETE FROM flow_merge_members",
		"DELETE FROM flow_merges",
		"DELETE FROM flow_calls",
		"DELETE FROM compensation_tasks",
		"DELETE FROM fanout_items",
		"DELETE FROM fanout_runs",
		"DELETE FROM dispatch_outbox",
		"DELETE FROM decision_inbox",
		"DELETE FROM activity_tasks",
		"DELETE FROM workflow_updates",
		"DELETE FROM launch_requests",
		"DELETE FROM workflow_audit",
		"DELETE FROM schedule_runs",
		"DELETE FROM workflow_history",
		"DELETE FROM workflow_executions",
	} {
		if !strings.Contains(clearStatements[i], want) {
			t.Errorf("clearStatements[%d] = %q, want %q", i, clearStatements[i], want)
		}
	}
}

func TestPlaceholders(t *testing.T) {
	if got := placeholders(3); got != "$1,$2,$3" {
		t.Errorf("placeholders(3) = %q", got)
	}
	if got := placeholders(0); got != "''" {
		t.Errorf("placeholders(0) = %q", got)
	}
}

func TestPriorityIsPersistedAndOrderedFirst(t *testing.T) {
	if !strings.Contains(recordSQL, "priority") {
		t.Error("recordSQL does not persist priority")
	}
	if !strings.Contains(schema, "ADD COLUMN IF NOT EXISTS priority") {
		t.Error("schema does not upgrade existing flow_calls with a priority column")
	}
	if !strings.Contains(listPendingSQL, "ORDER BY priority ASC, created_at ASC") {
		t.Error("pending queue does not return high priority before low priority")
	}
}

func TestCancelTaskSQL(t *testing.T) {
	if !strings.Contains(cancelTaskSQL, "status = 'cancelled'") {
		t.Error("cancel does not mark rows cancelled")
	}
	for _, status := range []string{"pending", "failed", "claimed"} {
		if !strings.Contains(cancelTaskSQL, "'"+status+"'") {
			t.Errorf("cancel does not cover %s rows", status)
		}
	}
}

func TestStatsCountsCancelled(t *testing.T) {
	if !strings.Contains(statsSQL, "count(*) FILTER (WHERE status='cancelled')") {
		t.Error("statsSQL does not count cancelled rows")
	}
	for _, status := range []string{"pending", "failed", "claimed", "completed"} {
		if !strings.Contains(statsSQL, "status='"+status+"'") {
			t.Errorf("statsSQL does not count %s rows", status)
		}
	}
}

func TestWorkflowHistoryOrdersByOccurredAt(t *testing.T) {
	if !strings.Contains(schema, "occurred_at") {
		t.Fatal("schema missing workflow_history.occurred_at")
	}
	if !strings.Contains(schema, "ALTER TABLE workflow_history ADD COLUMN IF NOT EXISTS occurred_at") {
		t.Fatal("schema missing occurred_at migration for existing tables")
	}
	if !strings.Contains(historyListSQL, "occurred_at ASC, seq ASC") {
		t.Fatalf("historyListSQL must order by occurred_at: %s", historyListSQL)
	}
	if !strings.Contains(historyListSQL, "WorkflowExecutionStarted") {
		t.Fatalf("historyListSQL must pin the start event first: %s", historyListSQL)
	}
}
