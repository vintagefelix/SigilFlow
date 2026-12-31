// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"strings"
	"testing"
)

func TestSchemaSupportsEngineCapabilities(t *testing.T) {
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS fanout_runs",
		"CREATE TABLE IF NOT EXISTS fanout_items",
		"CREATE TABLE IF NOT EXISTS schedules",
		"timeout_ms    integer     NOT NULL DEFAULT 15000",
		"max_backoff_ms integer    NOT NULL DEFAULT 8000",
		"retryable_status text    NOT NULL DEFAULT ''",
		"non_retryable_status text NOT NULL DEFAULT ''",
		"heartbeat_at  timestamptz",
		"parent_workflow_id text   NOT NULL DEFAULT ''",
		"deadline_at   timestamptz",
		"ALTER TABLE activity_tasks ADD COLUMN IF NOT EXISTS timeout_ms",
		"ALTER TABLE workflow_executions ADD COLUMN IF NOT EXISTS deadline_at",
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema missing %q", want)
		}
	}
}

func TestClearStatementsIncludeFanoutTables(t *testing.T) {
	joined := strings.Join(clearStatements, "\n")
	for _, want := range []string{"DELETE FROM fanout_items", "DELETE FROM fanout_runs"} {
		if !strings.Contains(joined, want) {
			t.Errorf("clearStatements missing %q", want)
		}
	}
}
