// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func TestExtractItems(t *testing.T) {
	body := []byte(`{"order_id":"ORD-1","order":{"lines":[{"sku":"a"},{"sku":"b"}]},"items":[1,2,3]}`)
	items, err := extractItems(body, "$.items")
	if err != nil || len(items) != 3 {
		t.Fatalf("items = %v err=%v", items, err)
	}
	nested, err := extractItems(body, "$.order.lines")
	if err != nil || len(nested) != 2 {
		t.Fatalf("nested = %v err=%v", nested, err)
	}
	if _, err := extractItems(body, "$.missing"); err == nil {
		t.Error("missing path must fail")
	}
	if _, err := extractItems(body, "$.order_id"); err == nil {
		t.Error("non-array target must fail")
	}
}

func TestBuildFanoutItemBody(t *testing.T) {
	original := []byte(`{"order_id":"ORD-1","items":[{"sku":"a"},{"sku":"b"}],"flow":"batch"}`)
	body := buildFanoutItemBody(original, map[string]any{"sku": "b", "taskid": "evil"}, "fanout:t:n", 1, 2)
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if got["order_id"] != "ORD-1" || got["sku"] != "b" {
		t.Fatalf("merged body = %v", got)
	}
	if _, ok := got["items"]; ok {
		t.Error("items array must not be forwarded to item calls")
	}
	if got["taskid"] != nil {
		t.Error("item must not override taskid")
	}
	if got["fanout_index"].(float64) != 1 || got["fanout_total"].(float64) != 2 || got["fanout_id"] != "fanout:t:n" {
		t.Fatalf("fanout metadata = %v", got)
	}
	scalar := buildFanoutItemBody([]byte(`{"order_id":"O"}`), "x", "f", 0, 1)
	if !strings.Contains(string(scalar), `"item":"x"`) {
		t.Fatalf("scalar item body = %s", scalar)
	}
}

func TestParseFanoutTaskID(t *testing.T) {
	run, idx, ok := parseFanoutTaskID("fanout:task-1:node-foreach:3")
	if !ok || run != "fanout:task-1:node-foreach" || idx != 3 {
		t.Fatalf("parsed run=%q idx=%d ok=%v", run, idx, ok)
	}
	if _, _, ok := parseFanoutTaskID("saga:decision:x"); ok {
		t.Error("non-fanout task id must be rejected")
	}
	if _, _, ok := parseFanoutTaskID("fanout:x:y:z"); ok {
		t.Error("non-numeric index must be rejected")
	}
}

func TestAggregateFanoutKeepsResults(t *testing.T) {
	run := &pgstore.FanoutRun{
		FanoutID: "fanout:t:n", NodeID: "n", Total: 2, Completed: 2, JoinMode: "all",
		Items: []pgstore.FanoutItem{
			{Index: 0, Status: "done", Result: `{"ok":true}`},
			{Index: 1, Status: "done", Result: `plain-text`},
		},
	}
	var out struct {
		Total int `json:"total"`
		Items []struct {
			Index  int             `json:"index"`
			Status string          `json:"status"`
			Result json.RawMessage `json:"result"`
		} `json:"items"`
	}
	if err := json.Unmarshal(aggregateFanout(run), &out); err != nil {
		t.Fatal(err)
	}
	if out.Total != 2 || len(out.Items) != 2 || string(out.Items[0].Result) != `{"ok":true}` || string(out.Items[1].Result) != `"plain-text"` {
		t.Fatalf("aggregate = %+v", out)
	}
}

func TestBusinessHeadersDropLineage(t *testing.T) {
	in := map[string]string{
		"taskid": "t1", "spanid": "s1", "parent-spanid": "p1", "Content-Type": "application/json",
		"Idempotency-Key": "idem", "x-custom": "keep",
	}
	out := businessHeaders(in)
	if _, ok := out["taskid"]; ok {
		t.Error("taskid must be dropped")
	}
	if _, ok := out["spanid"]; ok {
		t.Error("spanid must be dropped")
	}
	if _, ok := out["Idempotency-Key"]; ok {
		t.Error("Idempotency-Key must be dropped so the new step gets its own key")
	}
	if out["x-custom"] != "keep" {
		t.Errorf("business header lost: %v", out)
	}
}
