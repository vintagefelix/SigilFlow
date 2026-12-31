// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"strings"
	"testing"
	"time"
)

func TestExecutionCursorRoundTrip(t *testing.T) {
	at := time.Date(2026, 12, 31, 8, 0, 0, 123456789, time.UTC)
	encoded, err := EncodeExecutionCursor(&ExecutionCursor{UpdatedAt: at, WorkflowID: "wf-1"})
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodeExecutionCursor(encoded)
	if err != nil {
		t.Fatal(err)
	}
	if !got.UpdatedAt.Equal(at) || got.WorkflowID != "wf-1" {
		t.Fatalf("cursor round trip = %+v, want updated_at=%s workflow_id=wf-1", got, at)
	}
	if c, err := DecodeExecutionCursor(""); err != nil || c != nil {
		t.Fatalf("empty cursor = %v, %v", c, err)
	}
	if _, err := DecodeExecutionCursor("!!!"); err == nil {
		t.Fatal("invalid base64 cursor must fail")
	}
	if s, err := EncodeExecutionCursor(nil); err != nil || s != "" {
		t.Fatalf("nil cursor = %q, %v", s, err)
	}
}

func TestExecutionListIndexes(t *testing.T) {
	for _, want := range []string{
		"CREATE INDEX IF NOT EXISTS workflow_executions_updated_idx",
		"ON workflow_executions (updated_at DESC, workflow_id DESC)",
		"CREATE INDEX IF NOT EXISTS workflow_executions_tenant_updated_idx",
		"ON workflow_executions (tenant_id, updated_at DESC, workflow_id DESC)",
	} {
		if !strings.Contains(schema, want) {
			t.Errorf("schema missing %q", want)
		}
	}
}
