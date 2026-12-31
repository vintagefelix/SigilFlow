// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func TestCancelFlowIsTerminal(t *testing.T) {
	s := testStore(t)
	emit(t, s, "t-cancel", "info", "request", "", "sp-1", time.Now())
	emit(t, s, "t-cancel", "info", "response", "200", "sp-1", time.Now())

	w := httptest.NewRecorder()
	NewHTTPServer(s).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost,
		"/api/v1/flows/t-cancel/cancel", strings.NewReader(`{"reason":"operator stop"}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("cancel = %d: %s", w.Code, w.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "cancelled" || out["reason"] != "operator stop" {
		t.Errorf("cancel response = %+v", out)
	}
	f := s.Get("t-cancel")
	if f == nil || f.Status != StatusCancelled || f.CancelReason != "operator stop" || f.CanceledAt == nil {
		t.Fatalf("flow not cancelled: %+v", f)
	}
	// A late trace event must not revive the task.
	emit(t, s, "t-cancel", "infoInfo", "response", "200", "sp-2", time.Now())
	if got := s.Get("t-cancel").Status; got != StatusCancelled {
		t.Errorf("late event changed status to %q", got)
	}
	if retryableFlow(s.Get("t-cancel")) {
		t.Error("cancelled flow is still retryable")
	}
	if s.Stats().Cancelled != 1 {
		t.Errorf("cancelled stat = %d, want 1", s.Stats().Cancelled)
	}
}

func TestCancelUnknownTask(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost,
		"/api/v1/flows/missing/cancel", strings.NewReader(`{}`)))
	if w.Code != http.StatusNotFound {
		t.Fatalf("cancel missing = %d, want 404", w.Code)
	}
}

func TestCancelBlocksReplay(t *testing.T) {
	s := testStore(t)
	emit(t, s, "t-r", "info", "response", "200", "sp-1", time.Now())
	if !s.Cancel("t-r", "stop") {
		t.Fatal("cancel failed")
	}
	w := httptest.NewRecorder()
	NewHTTPServer(s).WithReplay(DefaultReplayConfig()).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodPost, "/api/v1/flows/t-r/replay", strings.NewReader(`{}`)))
	if w.Code != http.StatusConflict {
		t.Fatalf("replay cancelled = %d, want 409", w.Code)
	}
}

// A cancellation first recorded without a reason (engine outcome, parent
// propagation) still accepts the operator's reason on the unified cancel.
func TestCancelBackfillsMissingReason(t *testing.T) {
	s := testStore(t)
	emit(t, s, "t-b", "info", "response", "200", "sp-1", time.Now())
	s.MarkWorkflowOutcome("t-b", "cancelled")
	if !s.Cancel("t-b", "operator stop") {
		t.Fatal("cancel failed")
	}
	f := s.Get("t-b")
	if f == nil || f.CancelReason != "operator stop" || f.CanceledAt == nil {
		t.Fatalf("reason/timestamp not backfilled: %+v", f)
	}
}

// Both UI buttons must call the one unified cancel endpoint with a reason.
func TestBothCancelButtonsUseUnifiedEndpoint(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	for _, path := range []string{"/index.html", "/ops.html"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		body := w.Body.String()
		for _, want := range []string{`/api/v1/flows/`, `/cancel`, `Cancel this task? Enter a reason`} {
			if !strings.Contains(body, want) {
				t.Errorf("%s is missing %q", path, want)
			}
		}
		if strings.Contains(body, `control($('wfId').value.trim(), 'cancel')`) {
			t.Errorf("%s still calls the old workflow cancel control", path)
		}
	}
}

// The canonical /api/v1/flows/{taskid}/cancel and the /api/v1/workflows/{id}/cancel
// alias run one handler: tracker row, durable execution, children, audit and
// history all see the same cancellation and operator reason.
func TestUnifiedCancelAgainstPostgres(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL cancel integration test")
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
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	store := testStore(t)
	server := NewHTTPServer(store).WithPending(pg)
	e := NewWorkflowEngine(pg, server, nil, sink.URL, seed)
	server.WithWorkflow(e)
	base := "cancel-it-" + time.Now().Format("20060102-150405.000000000")
	childID := base + "-child"
	aliasID := base + "-alias"
	defer func() { _ = pg.PurgeTaskIDs(ctx, []string{base, childID, aliasID}) }()

	if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: base, Status: "running", FlowType: "info", TenantID: "acme",
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: childID, Status: "running", FlowType: "info", TenantID: "acme",
		ParentWorkflowID: base, ParentNode: "node-sub",
	}); err != nil {
		t.Fatal(err)
	}
	emit(t, store, base, "info", "request", "", "sp-c1", time.Now())

	// Cross-tenant cancellation is rejected before anything is mutated.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/flows/"+base+"/cancel", strings.NewReader(`{"reason":"nope"}`))
	req.Header.Set("X-SigilFlow-Tenant", "other")
	server.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusForbidden {
		t.Fatalf("cross-tenant cancel = %d, want 403", w.Code)
	}

	w = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodPost, "/api/v1/flows/"+base+"/cancel", strings.NewReader(`{"reason":"operator stop"}`))
	req.Header.Set("X-SigilFlow-Tenant", "acme")
	server.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("cancel = %d: %s", w.Code, w.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "cancelled" || out["reason"] != "operator stop" || out["durable"] != true {
		t.Errorf("cancel response = %+v", out)
	}
	exec, _ := pg.GetExecution(ctx, base)
	if exec == nil || exec.Status != "cancelled" || exec.LastError != "operator stop" {
		t.Fatalf("execution not cancelled durably: %+v", exec)
	}
	child, _ := pg.GetExecution(ctx, childID)
	if child == nil || child.Status != "cancelled" || child.LastError != "operator stop" {
		t.Fatalf("child not cancelled: %+v", child)
	}
	f := store.Get(base)
	if f == nil || f.Status != StatusCancelled || f.CancelReason != "operator stop" || f.CanceledAt == nil {
		t.Fatalf("tracker flow not cancelled: %+v", f)
	}
	audit, _ := pg.ListAudit(ctx, pgstore.AuditFilter{WorkflowID: base, Limit: 10})
	foundAudit := false
	for _, a := range audit {
		if a.Action == "workflow.cancel" {
			foundAudit = true
		}
	}
	if !foundAudit {
		t.Errorf("workflow.cancel audit missing: %+v", audit)
	}
	events, _ := pg.ListHistory(ctx, base, 50)
	foundEvent := false
	for _, ev := range events {
		if ev.EventType == pgstore.EventWorkflowCancelled {
			foundEvent = true
		}
	}
	if !foundEvent {
		t.Errorf("execution:cancelled history event missing: %+v", events)
	}

	// The workflow-scoped alias returns the same unified payload and cancels.
	if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: aliasID, Status: "running", FlowType: "info",
	}); err != nil {
		t.Fatal(err)
	}
	w = httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost,
		"/api/v1/workflows/"+aliasID+"/cancel", strings.NewReader(`{"reason":"ops page"}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("alias cancel = %d: %s", w.Code, w.Body.String())
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["status"] != "cancelled" || out["reason"] != "ops page" || out["taskid"] != aliasID {
		t.Errorf("alias cancel response = %+v", out)
	}
	exec, _ = pg.GetExecution(ctx, aliasID)
	if exec == nil || exec.Status != "cancelled" || exec.LastError != "ops page" {
		t.Fatalf("alias execution not cancelled: %+v", exec)
	}

	// Unknown ids are 404 on both routes.
	for _, path := range []string{"/api/v1/flows/missing-cancel-it/cancel", "/api/v1/workflows/missing-cancel-it/cancel"} {
		w = httptest.NewRecorder()
		server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{}`)))
		if w.Code != http.StatusNotFound {
			t.Errorf("%s missing id = %d, want 404", path, w.Code)
		}
	}
}
