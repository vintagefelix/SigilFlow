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

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func TestMergeInstanceState(t *testing.T) {
	body := `{"taskid":"t-1","output_tag":"info","priority":"normal","region":"cn-east-1"}`
	state := json.RawMessage(`{"priority":"urgent","taskid":"hijack","business_key":"SO-9"}`)
	got := mergeInstanceState(body, state)
	var m map[string]any
	if err := json.Unmarshal([]byte(got), &m); err != nil {
		t.Fatal(err)
	}
	if m["priority"] != "urgent" || m["business_key"] != "SO-9" {
		t.Errorf("update state not applied: %s", got)
	}
	if m["taskid"] != "t-1" || m["output_tag"] != "info" {
		t.Errorf("protected lineage fields overwritten: %s", got)
	}
	if mergeInstanceState(body, nil) != body {
		t.Error("empty state must not alter body")
	}
}

func TestApplyVisibilityAttributes(t *testing.T) {
	e := &pgstore.WorkflowExecution{}
	applyVisibilityAttributes(e, `{"order_id":"SO-123","region":"cn-south-1","tenant_id":"acme"}`)
	if e.BusinessKey != "SO-123" || e.Region != "cn-south-1" || e.TenantID != "acme" {
		t.Errorf("visibility attributes = %+v", e)
	}
}

func TestNextScheduleRunTimezone(t *testing.T) {
	sc := &pgstore.Schedule{Cron: "0 9 * * *", Timezone: "Asia/Shanghai"}
	after := time.Date(2026, 12, 29, 0, 30, 0, 0, time.UTC) // 08:30 Asia/Shanghai
	next, err := nextScheduleRun(sc, after)
	if err != nil {
		t.Fatal(err)
	}
	if next.Format(time.RFC3339) != "2026-12-29T01:00:00Z" {
		t.Errorf("next cron in Asia/Shanghai = %s, want 2026-12-29T01:00:00Z", next.Format(time.RFC3339))
	}
	scBad := &pgstore.Schedule{Cron: "0 9 * * *", Timezone: "Mars/Olympus"}
	if _, err := nextScheduleRun(scBad, after); err == nil {
		t.Error("invalid timezone must be rejected")
	}
}

func TestAPITokenAndTenantMiddleware(t *testing.T) {
	s := NewHTTPServer(nil).WithSecurity(SecurityOptions{APIToken: "top-secret", RequireTenant: true})
	h := s.Handler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/workflows", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Errorf("missing token = %d, want 401", rec.Code)
	}
	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workflows", nil)
	req.Header.Set("Authorization", "Bearer top-secret")
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusBadRequest {
		t.Errorf("missing tenant = %d, want 400", rec.Code)
	}
	rec = httptest.NewRecorder()
	req = httptest.NewRequest(http.MethodGet, "/metrics", nil)
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "sigilflow_up 1") {
		t.Errorf("metrics = %d %q", rec.Code, rec.Body.String())
	}
}

func TestExternalActorNotificationURL(t *testing.T) {
	if got := externalActorNotificationURL("http://localhost:30185/"); !strings.Contains(got, "info-assessment-service") {
		t.Errorf("NodePort URL not mapped to in-cluster service: %s", got)
	}
	if got := externalActorNotificationURL("http://other-host:8080/"); got != "http://other-host:8080/" {
		t.Errorf("external URL unexpectedly rewritten: %s", got)
	}
}

func TestWorkflowCancelContextPropagation(t *testing.T) {
	e := &WorkflowEngine{}
	parent := context.Background()
	ctx := e.workflowContext(parent, "cancel-test")
	child, cancel := context.WithCancel(ctx)
	e.registerWorkflowCancel("cancel-test", cancel)
	e.abortWorkflowCalls("cancel-test")
	select {
	case <-child.Done():
	default:
		t.Fatal("in-flight call context was not cancelled")
	}
	fresh := e.workflowContext(parent, "cancel-test")
	if fresh.Err() != nil {
		t.Fatal("fresh workflow context should not be cancelled")
	}
}

func TestSubflowHelpers(t *testing.T) {
	node := &GraphNode{Config: json.RawMessage(`{"subflowFlow":"info"}`)}
	if got := nodeSubflowFlow(node); got != "info" {
		t.Errorf("nodeSubflowFlow = %q, want info", got)
	}
	if got := subflowChildID("parent-1", "node-sub"); got != "parent-1-sub-node-sub" {
		t.Errorf("subflowChildID = %q", got)
	}
}

// TestP1AgainstPostgres exercises Update idempotency, Visibility filters,
// tenant isolation, heartbeat details/timeout, cancel propagation to children,
// subflow parent/child reconciliation, schedule run history and /metrics.
// Set PG_DSN to enable it.
func TestP1AgainstPostgres(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL P1 integration test")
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
	server := NewHTTPServer(nil).WithPending(pg).WithSecurity(SecurityOptions{APIToken: "it-token"})
	e := NewWorkflowEngine(pg, server, nil, sink.URL, seed)
	server.WithWorkflow(e)
	base := "p1-it-" + time.Now().Format("20060102-150405.000000000")
	childID := base + "-sub-node-test"
	defer func() {
		_ = pg.PurgeTaskIDs(ctx, []string{base, childID})
	}()

	// 1. Update + idempotency + audit.
	_, err = e.pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: base, Status: "running", FlowType: "info",
		TenantID: "acme", BusinessKey: "SO-100", Region: "cn-east-1",
		Input: json.RawMessage(`{"priority":"normal"}`),
	})
	if err != nil {
		t.Fatal(err)
	}
	applied, state, err := e.ApplyUpdate(ctx, base, "upd-1", "priority_change", json.RawMessage(`{"priority":"urgent"}`))
	if err != nil || !applied {
		t.Fatalf("ApplyUpdate = %v %v %v", applied, state, err)
	}
	var stateMap map[string]any
	if err := json.Unmarshal(state, &stateMap); err != nil || stateMap["priority"] != "urgent" {
		t.Fatalf("state not merged: %s err=%v", string(state), err)
	}
	applied2, _, err := e.ApplyUpdate(ctx, base, "upd-1", "priority_change", json.RawMessage(`{"priority":"urgent"}`))
	if err != nil || applied2 {
		t.Fatalf("duplicate update_id applied twice: %v %v", applied2, err)
	}
	updates, _ := pg.ListWorkflowUpdates(ctx, base)
	if len(updates) != 1 {
		t.Fatalf("updates = %d, want 1", len(updates))
	}
	audit, _ := pg.ListAudit(ctx, pgstore.AuditFilter{WorkflowID: base, Limit: 10})
	if len(audit) == 0 || audit[0].Action != "workflow.update" {
		t.Fatalf("audit = %+v", audit)
	}
	var eff map[string]any
	if err := json.Unmarshal([]byte(e.effectiveBody(ctx, base, `{"priority":"normal","taskid":"t"}`)), &eff); err != nil || eff["priority"] != "urgent" || eff["taskid"] != "t" {
		t.Fatalf("effectiveBody did not apply update: %v err=%v", eff, err)
	}

	// 2. Visibility filters + tenant isolation.
	visible, err := pg.ListExecutionsFiltered(ctx, pgstore.ExecutionFilter{
		Status: "running", FlowType: "info", TenantID: "acme", BusinessKey: "SO-100", Region: "cn-east-1",
	})
	if err != nil || len(visible) != 1 || visible[0].WorkflowID != base {
		t.Fatalf("visibility = %+v err=%v", visible, err)
	}
	otherTenant, _ := pg.ListExecutionsFiltered(ctx, pgstore.ExecutionFilter{TenantID: "other", BusinessKey: "SO-100"})
	if len(otherTenant) != 0 {
		t.Fatalf("tenant leak: %+v", otherTenant)
	}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/workflows/"+base, nil)
	req.Header.Set("Authorization", "Bearer it-token")
	req.Header.Set("X-SigilFlow-Tenant", "other")
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Errorf("cross-tenant GET = %d, want 403 (%s)", rec.Code, rec.Body.String())
	}

	// 3. Heartbeat details + timeout enforcement.
	waitID := "wait:" + base + ":node-info-assessment-wait"
	_, err = e.Enqueue(ctx, &pgstore.ActivityTask{
		TaskID: waitID, WorkflowID: base, Kind: "wait", Tag: "fusion-suggestion",
		ToNode: "node-info-assessment-wait", DueAt: time.Now().Add(time.Hour),
		HeartbeatTimeoutMS: 60000,
	})
	if err != nil {
		t.Fatal(err)
	}
	hb, err := pg.HeartbeatActivityWaitWithDetails(ctx, base, waitID, 60000, json.RawMessage(`{"processed":42}`))
	var details map[string]any
	if err != nil || hb == nil || json.Unmarshal(hb.HeartbeatDetails, &details) != nil || details["processed"] != float64(42) {
		t.Fatalf("heartbeat details = %+v err=%v", hb, err)
	}
	// Force heartbeat timeout and expiry.
	_ = pg.SetWaitHeartbeatTimeout(ctx, base, waitID, 1)
	time.Sleep(1100 * time.Millisecond)
	expired, err := pg.ExpireDueWaitActivities(ctx, 50)
	if err != nil {
		t.Fatal(err)
	}
	foundExpired := false
	for _, t := range expired {
		if t.TaskID == waitID {
			foundExpired = true
		}
	}
	if !foundExpired {
		t.Error("heartbeat timeout did not expire wait")
	}

	// 4. Cancel propagation to child + in-flight dispatch guard.
	_, _ = e.pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: childID, Status: "running", FlowID: "flow-batch", FlowType: "batch",
		ParentWorkflowID: base, ParentNode: "node-sub",
	})
	if err := e.Cancel(ctx, base); err != nil {
		t.Fatal(err)
	}
	child, _ := pg.GetExecution(ctx, childID)
	if child == nil || child.Status != "cancelled" {
		t.Fatalf("child not cancelled: %+v", child)
	}
	parent, _ := pg.GetExecution(ctx, base)
	if parent == nil || parent.Status != "cancelled" {
		t.Fatalf("parent not cancelled: %+v", parent)
	}

	// 5. Schedule enhancements: timezone, overlap, catchup and run history.
	sc := &pgstore.Schedule{
		ScheduleID: "sched-p1-" + base, Flow: "batch", Cron: "0 9 * * *",
		Timezone: "Asia/Shanghai", OverlapPolicy: "buffer", CatchupMS: 3600000,
		NextRunAt: time.Now().UTC().Add(time.Hour),
	}
	if created, err := pg.CreateSchedule(ctx, sc); err != nil || !created {
		t.Fatalf("create schedule = %v %v", created, err)
	}
	if err := pg.RecordScheduleRun(ctx, sc.ScheduleID, base, "manual", "", time.Now().UTC()); err != nil {
		t.Fatal(err)
	}
	runs, _ := pg.ListScheduleRuns(ctx, sc.ScheduleID, 10)
	if len(runs) != 1 || runs[0].Status != "manual" {
		t.Fatalf("schedule runs = %+v", runs)
	}
	rec = httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/metrics", nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "sigilflow_queue_depth") {
		t.Errorf("/metrics = %d %q", rec.Code, rec.Body.String())
	}
}

// TestP1SubflowReconciliationAgainstPostgres verifies parent/child linkage,
// independent child history, and continuation of the parent after completion.
func TestP1SubflowReconciliationAgainstPostgres(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL subflow integration test")
	}
	ctx := context.Background()
	pg, err := pgstore.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer pg.Close()
	seed := []byte(`{
		"graphVersion": 99,
		"tags": [{"id":"t1","name":"sub-entry"},{"id":"t2","name":"fanout-item"}],
		"_flows": [{
			"id":"flow-subflow-parent","name":"Subflow Parent","graph":{
				"nodes":[
					{"id":"n-start","label":"Start","type":"service","serviceId":"svc-fusion"},
					{"id":"n-call","label":"Child","type":"subflow","serviceId":"svc-workflow","config":{"subflowFlow":"batch"}},
					{"id":"n-end","label":"End","type":"service","serviceId":"svc-listen","end":true}
				],
				"edges":[
					{"id":"e1","from":"n-start","to":"n-call","tagId":"t1","interfaceId":"if-sub","enabled":true},
					{"id":"e2","from":"n-call","to":"n-end","tagId":"t2","interfaceId":"if-after","enabled":true}
				]
			}
		}]
	}`)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer sink.Close()
	server := NewHTTPServer(nil).WithPending(pg)
	e := NewWorkflowEngine(pg, server, nil, sink.URL, seed)
	server.WithWorkflow(e)
	if edge := e.Graphs().EdgeForTag("sub-entry", "", nil, `{"flow":"subflow"}`); edge == nil || edge.ToNode == nil || edge.ToNode.NodeType() != "subflow" {
		t.Fatalf("engine graph edge = %+v flows=%v", edge, e.Graphs().Flows)
	}
	parentID := "p1-sub-" + time.Now().Format("20060102-150405.000000000")
	defer func() { _ = pg.PurgeTaskIDs(ctx, []string{parentID, subflowChildID(parentID, "n-call")}) }()
	_, _ = pg.StartWorkflow(ctx, &pgstore.WorkflowExecution{
		WorkflowID: parentID, Status: "running", FlowID: "flow-subflow-parent", FlowType: "info",
	})
	req := httptest.NewRequest(http.MethodPost, "/api/v1/subflows/request", strings.NewReader(`{"flow":"subflow"}`))
	req.Header.Set("x-sigilflow-tag", "sub-entry")
	req.Header.Set(flowclient.HeaderTaskID, parentID)
	rec := httptest.NewRecorder()
	server.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("subflow request = %d %s", rec.Code, rec.Body.String())
	}
	childID := subflowChildID(parentID, "n-call")
	child, err := pg.GetExecution(ctx, childID)
	if err != nil || child == nil || child.ParentWorkflowID != parentID || child.FlowID != "flow-batch" {
		t.Fatalf("child execution = %+v err=%v", child, err)
	}
	// Complete the child independently; parent must reconcile and continue.
	if err := pg.UpdateExecution(ctx, &pgstore.WorkflowExecution{
		WorkflowID: childID, Status: "completed", Result: json.RawMessage(`{"ok":true}`),
		State: json.RawMessage(`{"priority":"urgent"}`),
	}); err != nil {
		t.Fatal(err)
	}
	e.processSubflows(ctx)
	hist, _ := pg.ListHistory(ctx, parentID, 100)
	completed := false
	for _, ev := range hist {
		if ev.EventType == pgstore.EventChildWorkflowCompleted {
			completed = true
		}
	}
	if !completed {
		t.Fatalf("parent history missing ChildWorkflowCompleted: %+v", hist)
	}
	tasks, _ := pg.ListActivities(ctx, parentID, 100)
	continued := false
	for _, task := range tasks {
		if task.Kind == "continuation" && task.Tag == "fanout-item" && strings.Contains(task.Body, `"priority":"urgent"`) {
			continued = true
		}
	}
	if !continued {
		t.Fatalf("parent did not continue with merged child state: %+v", tasks)
	}
}
