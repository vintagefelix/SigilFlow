// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
)

func TestWorkflowEngineRoutesAndGracefulDisable(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	for _, tc := range []struct{ method, path string }{
		{http.MethodGet, "/api/v1/workflows"},
		{http.MethodGet, "/api/v1/workflows/task-1"},
		{http.MethodGet, "/api/v1/workflows/task-1/history"},
		{http.MethodGet, "/api/v1/workflows/task-1/activities"},
		{http.MethodPost, "/api/v1/workflows/task-1/signal"},
		{http.MethodPost, "/api/v1/workflows/task-1/cancel"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s = %d, want 503 when PG is not configured", tc.method, tc.path, w.Code)
		}
	}
}

func TestWorkflowEngineResolvesFlowchartFromSeed(t *testing.T) {
	seed, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatal(err)
	}
	e := NewWorkflowEngine(nil, nil, nil, "http://127.0.0.1:10000", seed)
	g := e.Graphs()
	if g == nil || len(g.Flows) != 5 {
		t.Fatalf("engine graphs = %v", g)
	}
	if got := flowIDFor(`{"flow":"saga"}`, "reserve-stock", g); got != "flow-order-saga" {
		t.Errorf("saga flow = %q", got)
	}
	if got := flowIDFor(`{"flow":"timer"}`, "timer-request", g); got != "flow-timer" {
		t.Errorf("timer flow = %q", got)
	}
	if got := flowIDFor(`{"flow":"info"}`, "fusion-suggestion", g); got != "flow-manual" {
		t.Errorf("manual flow = %q", got)
	}
	if got := flowIDFor(`{"flow":"batch"}`, "fanout-request", g); got != "flow-batch" {
		t.Errorf("batch flow = %q", got)
	}
	if got := flowIDFor(`{"flow":"resilience"}`, "resilience-request", g); got != "flow-resilience" {
		t.Errorf("resilience flow = %q", got)
	}
	if got := flowTypeName("flow-resilience"); got != "resilience" {
		t.Errorf("resilience flow type = %q", got)
	}
	if got := runIDFromBody(`{"replay_run":"run-7"}`); got != "run-7" {
		t.Errorf("run id = %q", got)
	}
	edge := g.EdgeForTag("fusion-info", "flow-manual", map[string]string{"x-fanout": "distribution"}, `{}`)
	if edge == nil || !isTerminalEdge(g, "flow-manual", edge) {
		t.Fatalf("terminal fanout edge = %+v", edge)
	}
}
