// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func groupFilterStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{
			{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
			{"reserve-stock", "charge-payment", "redeem-coupon", "confirm-order"},
		},
		MaxEvents: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Minute)
	add := func(task, tag, body string, i int) {
		t.Helper()
		if err := s.Apply(flowagent.TraceEvent{
			Phase: "request", Tag: tag, TaskID: task, SpanID: task + "-" + tag,
			Method: "POST", Path: "/output/" + tag, Body: body,
			Timestamp: base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
	}
	add("task-el-1", "info", `{"flow":"info","group":"batch-A-1"}`, 0)
	add("task-el-2", "info", `{"flow":"info","group":"batch-A-2"}`, 1)
	add("task-alias-1", "info", `{"flow":"imaging","group_id":"batch-B-1"}`, 2)
	add("task-plain", "info", `{"source":"legacy"}`, 3)
	return s
}

func TestFlowTypeAndGroupPromotedFromBody(t *testing.T) {
	s := groupFilterStore(t)
	cases := map[string]struct{ flowType, group string }{
		"task-el-1":    {"info", "batch-A-1"},
		"task-el-2":    {"info", "batch-A-2"},
		"task-alias-1": {"info", "batch-B-1"},
		"task-plain":   {"", ""},
	}
	for task, want := range cases {
		f := s.Get(task)
		if f == nil {
			t.Fatalf("task %s missing", task)
		}
		if f.FlowType != want.flowType {
			t.Errorf("%s FlowType = %q, want %q", task, f.FlowType, want.flowType)
		}
		if f.Group != want.group {
			t.Errorf("%s Group = %q, want %q", task, f.Group, want.group)
		}
	}
}

func TestListFlowsFilters(t *testing.T) {
	h := NewHTTPServer(groupFilterStore(t)).Handler()
	cases := []struct {
		query string
		want  []string
	}{
		{"", []string{"task-plain", "task-alias-1", "task-el-2", "task-el-1"}},
		{"?type=info", []string{"task-alias-1", "task-el-2", "task-el-1"}},
		{"?type=imaging", []string{"task-alias-1", "task-el-2", "task-el-1"}},
		{"?type=optical", []string{}},
		{"?group=batch-A", []string{"task-el-2", "task-el-1"}},
		{"?group=B-1", []string{"task-alias-1"}},
		{"?type=info&group=2", []string{"task-el-2"}},
		{"?status=completed", []string{}},
		{"?group=does-not-exist", []string{}},
	}
	for _, tc := range cases {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/api/v1/flows"+tc.query, nil)
		h.ServeHTTP(w, r)
		if w.Code != http.StatusOK {
			t.Fatalf("%s: status %d: %s", tc.query, w.Code, w.Body.String())
		}
		var payload struct {
			Flows []*Flow `json:"flows"`
		}
		if err := json.Unmarshal(w.Body.Bytes(), &payload); err != nil {
			t.Fatal(err)
		}
		got := make([]string, 0, len(payload.Flows))
		for _, f := range payload.Flows {
			got = append(got, f.TaskID)
		}
		if len(got) != len(tc.want) {
			t.Errorf("%s: got %v, want %v", tc.query, got, tc.want)
			continue
		}
		for i := range got {
			if got[i] != tc.want[i] {
				t.Errorf("%s: got %v, want %v", tc.query, got, tc.want)
				break
			}
		}
	}
}
