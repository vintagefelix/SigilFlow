// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"database/sql"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	_ "github.com/lib/pq"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func TestLaunchRequestIDValidation(t *testing.T) {
	newReq := func(body string) *http.Request {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/json")
		return r
	}
	plan, code, msg := parseLaunchPlan(newReq(`{"flow":"batch","count":1,"request_id":"req-ok_1.2"}`))
	if code != http.StatusOK || plan.RequestID != "req-ok_1.2" {
		t.Fatalf("valid request_id rejected: code=%d msg=%s plan=%+v", code, msg, plan)
	}
	if _, code, _ := parseLaunchPlan(newReq(`{"flow":"batch","count":1,"request_id":"bad id!"}`)); code != http.StatusBadRequest {
		t.Errorf("invalid request_id accepted: code=%d", code)
	}
	if _, code, _ := parseLaunchPlan(newReq(`{"flow":"batch","count":1,"request_id":` + `"` + strings.Repeat("a", 200) + `"}`)); code != http.StatusBadRequest {
		t.Errorf("over-long request_id accepted: code=%d", code)
	}
}

func TestTenantTokenBinding(t *testing.T) {
	s := NewHTTPServer(testStore(t)).WithSecurity(SecurityOptions{
		TenantTokens:  map[string]string{"acme": "tok-acme", "other": "tok-other"},
		RequireTenant: true,
	})
	h := s.Handler()
	send := func(tenant, token string) int {
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodGet, "/api/v1/flows", nil)
		if tenant != "" {
			req.Header.Set("X-SigilFlow-Tenant", tenant)
		}
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		h.ServeHTTP(rec, req)
		return rec.Code
	}
	if got := send("acme", "tok-acme"); got != http.StatusOK {
		t.Errorf("matching tenant token = %d, want 200", got)
	}
	if got := send("acme", "tok-other"); got != http.StatusForbidden {
		t.Errorf("cross-tenant token = %d, want 403", got)
	}
	if got := send("", "tok-acme"); got != http.StatusUnauthorized {
		t.Errorf("missing tenant = %d, want 401", got)
	}
	if got := send("acme", "wrong"); got != http.StatusForbidden {
		t.Errorf("wrong token = %d, want 403", got)
	}
}

// TestOpsAgainstPostgres exercises dead-letter inspection/redrive, pause and
// resume, cross-replica cancel signals, authoritative history reset, launch
// request idempotency and tenant-scoped audit records.
func TestOpsAgainstPostgres(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL ops integration test")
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
	server := NewHTTPServer(nil).WithPending(pg)
	e := NewWorkflowEngine(pg, server, nil, sink.URL, seed)
	server.WithWorkflow(e)
	base := "ops-it-" + time.Now().Format("20060102-150405.000000000")
	defer func() { _ = pg.PurgeTaskIDs(ctx, []string{base}) }()

	if _, err := pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: base, Status: "running", FlowType: "info", TenantID: "acme",
	}); err != nil {
		t.Fatal(err)
	}

	he := flowagent.TraceEvent{
		TaskID: base, SpanID: "span-ops-1", Tag: "info", Phase: "request",
		Body: `{"flow":"info"}`, Timestamp: time.Now(),
	}
	if err := e.EnqueueDecision(ctx, he); err != nil {
		t.Fatal(err)
	}
	decisionID := base + ":" + decisionEventID(he)
	// Drive the decision to dead_letter: bump attempts close to the limit so a
	// single claim+requeue crosses max_attempts without waiting for backoff.
	raw, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	if _, err := raw.ExecContext(ctx, `UPDATE decision_inbox SET attempts = max_attempts - 1 WHERE decision_id = $1`, decisionID); err != nil {
		t.Fatal(err)
	}
	claimed, err := pg.ClaimDueDecisions(ctx, "it-owner", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range claimed {
		if c.DecisionID == decisionID {
			if err := pg.RequeueDecision(ctx, decisionID, "simulated failure", 250); err != nil {
				t.Fatal(err)
			}
		} else {
			_ = pg.RequeueDecision(ctx, c.DecisionID, "collateral", 1000)
		}
	}
	d, _ := pg.GetDecision(ctx, decisionID)
	if d == nil || d.Status != "dead_letter" {
		t.Fatalf("decision not dead-lettered: %+v", d)
	}
	dead, err := pg.ListDecisions(ctx, pgstore.DecisionFilter{Status: "dead_letter", WorkflowID: base, TenantID: "acme"})
	if err != nil || len(dead) != 1 || dead[0].DecisionID != decisionID {
		t.Fatalf("ListDecisions dead = %+v err=%v", dead, err)
	}
	if other, _ := pg.ListDecisions(ctx, pgstore.DecisionFilter{Status: "dead_letter", WorkflowID: base, TenantID: "other"}); len(other) != 0 {
		t.Fatalf("tenant filter leaked decisions: %+v", other)
	}
	if ok, err := pg.RedriveDecision(ctx, decisionID); err != nil || !ok {
		t.Fatalf("redrive = %v %v", ok, err)
	}
	if ok, _ := pg.RedriveDecision(ctx, decisionID); ok {
		t.Fatal("second redrive must be a no-op")
	}
	d, _ = pg.GetDecision(ctx, decisionID)
	if d == nil || d.Status != "pending" || d.Attempts != 0 {
		t.Fatalf("decision after redrive = %+v", d)
	}
	e.processDecisions(ctx)
	d, _ = pg.GetDecision(ctx, decisionID)
	if d == nil || d.Status != "completed" {
		t.Fatalf("redriven decision not completed: %+v", d)
	}
	// HTTP redrive endpoints.
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/decisions?status=completed&workflow_id="+base, nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), decisionID) {
		t.Fatalf("GET decisions = %d %s", rec.Code, rec.Body.String())
	}

	// Pause filters durable claims; resume restores them.
	if err := pg.SetWorkflowPaused(ctx, base, true); err != nil {
		t.Fatal(err)
	}
	exec, _ := pg.GetExecution(ctx, base)
	if exec == nil || exec.Status != "paused" || exec.PausedAt == nil {
		t.Fatalf("paused execution = %+v", exec)
	}
	he2 := flowagent.TraceEvent{
		TaskID: base, SpanID: "span-ops-2", Tag: "infoInfo", Phase: "request",
		Body: `{"flow":"info"}`, Timestamp: time.Now(),
	}
	_ = e.EnqueueDecision(ctx, he2)
	claimed, err = pg.ClaimDueDecisions(ctx, "it-owner", 50)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range claimed {
		if c.WorkflowID == base {
			t.Fatalf("paused workflow decision was claimed: %+v", c)
		}
	}
	if err := pg.SetWorkflowPaused(ctx, base, false); err != nil {
		t.Fatal(err)
	}
	exec, _ = pg.GetExecution(ctx, base)
	if exec == nil || exec.Status != "running" || exec.PausedAt != nil {
		t.Fatalf("resumed execution = %+v", exec)
	}
	if err := pg.SetWorkflowPaused(ctx, "missing-workflow", true); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Errorf("pause missing workflow error = %v", err)
	}

	// Cancel signal is durable and discoverable by other replicas.
	if err := pg.NoteCancelRequested(ctx, base); err != nil {
		t.Fatal(err)
	}
	signals, err := pg.ListRecentCancelSignals(ctx, 10*time.Minute, 100)
	if err != nil {
		t.Fatal(err)
	}
	foundSignal := false
	for _, id := range signals {
		if id == base {
			foundSignal = true
		}
	}
	if !foundSignal {
		t.Fatalf("cancel signal missing from %v", signals)
	}
	e.processCancelSignals(ctx)
	if got := e.metrics.snapshot().CancelSignalsSeen; got < 1 {
		t.Errorf("cancel signals seen = %d, want >= 1", got)
	}

	// Authoritative reset truncates later history and requeues the decision.
	if _, err := pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: base, EventID: "manual:after-1", EventType: pgstore.EventWorkflowDecision,
	}); err != nil {
		t.Fatal(err)
	}
	// A completed activity that finished after the reset point must also be
	// dropped, otherwise replay hits ON CONFLICT on its deterministic task id.
	if _, err := raw.ExecContext(ctx, `INSERT INTO activity_tasks
 (task_id, workflow_id, kind, status, created_at, completed_at)
 VALUES ('act-reset-regress', $1, 'timer', 'completed', now() - interval '1 hour', now())`, base); err != nil {
		t.Fatal(err)
	}
	detail, err := pg.ResetWorkflowFromEvent(ctx, base, decisionEventID(he))
	if err != nil {
		t.Fatal(err)
	}
	if detail["deleted_history"].(int64) < 1 {
		t.Fatalf("reset did not truncate history: %+v", detail)
	}
	if detail["deleted_activities"].(int64) < 1 {
		t.Fatalf("reset did not drop completed activity finished after the reset point: %+v", detail)
	}
	var stillThere int
	if err := raw.QueryRowContext(ctx, `SELECT count(*) FROM activity_tasks WHERE task_id = 'act-reset-regress'`).Scan(&stillThere); err != nil || stillThere != 0 {
		t.Fatalf("regression activity survived reset: count=%d err=%v", stillThere, err)
	}
	hist, _ := pg.ListHistory(ctx, base, 200)
	foundAfter, foundReset := false, false
	for _, ev := range hist {
		if ev.EventID == "manual:after-1" {
			foundAfter = true
		}
		if ev.EventType == pgstore.EventWorkflowReset {
			foundReset = true
		}
	}
	if foundAfter || !foundReset {
		t.Fatalf("reset history state wrong: after=%v reset=%v", foundAfter, foundReset)
	}
	d, _ = pg.GetDecision(ctx, decisionID)
	if d == nil || d.Status != "pending" {
		t.Fatalf("reset did not requeue decision: %+v", d)
	}

	// Launch request idempotency.
	reqID := "req-" + base
	created, req, err := pg.ReserveLaunchRequest(ctx, reqID, "acme", "batch", 2)
	if err != nil || !created || req == nil || req.Status != "pending" {
		t.Fatalf("reserve launch = %v %+v %v", created, req, err)
	}
	created2, req2, err := pg.ReserveLaunchRequest(ctx, reqID, "acme", "batch", 2)
	if err != nil || created2 || req2 == nil {
		t.Fatalf("duplicate reserve = %v %+v %v", created2, req2, err)
	}
	if err := pg.FinishLaunchRequest(ctx, reqID, []string{"w-1", "w-2"}, "completed"); err != nil {
		t.Fatal(err)
	}
	req, _ = pg.GetLaunchRequest(ctx, reqID)
	if req == nil || req.Status != "completed" || len(req.TaskIDs) != 2 {
		t.Fatalf("finished launch request = %+v", req)
	}

	// Cancel records an audit row with the workflow's tenant.
	if err := e.Cancel(ctx, base); err != nil {
		t.Fatal(err)
	}
	audit, _ := pg.ListAudit(ctx, pgstore.AuditFilter{WorkflowID: base, TenantID: "acme", Limit: 20})
	foundCancel := false
	for _, a := range audit {
		if a.Action == "workflow.cancel" {
			foundCancel = true
		}
	}
	if !foundCancel {
		t.Fatalf("tenant-scoped audit missing workflow.cancel: %+v", audit)
	}

	// Engine-created executions inherit visibility attributes from the first
	// body, and update audits fall back to the caller's tenant header.
	visID := base + "-vis"
	defer func() { _ = pg.PurgeTaskIDs(ctx, []string{visID}) }()
	e.recordDecisionEventAt(ctx, visID, "vis:started", pgstore.EventWaitStarted, "fusion-suggestion", "", "node-wait", "span-vis", "",
		`{"tenant_id":"acme","business_key":"SO-VIS","region":"cn-east-1"}`, nil, time.Now())
	ve, _ := pg.GetExecution(ctx, visID)
	if ve == nil || ve.TenantID != "acme" || ve.BusinessKey != "SO-VIS" || ve.Region != "cn-east-1" {
		t.Fatalf("execution visibility attributes not derived from body: %+v", ve)
	}
	if ok, _, err := e.ApplyUpdate(ctx, visID, "upd-vis", "x", json.RawMessage(`{"k":"v"}`), "acme"); err != nil || !ok {
		t.Fatalf("ApplyUpdate with tenant hint = %v %v", ok, err)
	}
	uaudit, _ := pg.ListAudit(ctx, pgstore.AuditFilter{WorkflowID: visID, TenantID: "acme", Limit: 10})
	foundUpd := false
	for _, a := range uaudit {
		if a.Action == "workflow.update" {
			foundUpd = true
		}
	}
	if !foundUpd {
		t.Fatalf("update audit missing tenant from hint: %+v", uaudit)
	}

	// Ops summary and extended Prometheus metrics.
	rec = httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/ops/metrics", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET ops metrics = %d %s", rec.Code, rec.Body.String())
	}
	var summary map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &summary); err != nil {
		t.Fatalf("ops summary JSON: %v", err)
	}
	if _, ok := summary["latency"]; !ok {
		t.Errorf("ops summary missing latency block: %v", summary)
	}
	rec = httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	body := rec.Body.String()
	for _, want := range []string{"sigilflow_decision_duration_seconds_bucket", "sigilflow_decision_redrives_total", "sigilflow_workflow_resets_total"} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics missing %q", want)
		}
	}
}
