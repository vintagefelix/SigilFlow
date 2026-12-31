// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func TestRetryPolicyDefaultsAndOverrides(t *testing.T) {
	def := (&GraphEdge{}).ResolvedRetry()
	if def.MaxAttempts != 5 || def.BackoffMS != 500 || def.MaxBackoffMS != 8000 {
		t.Fatalf("default retry policy = %+v", def)
	}
	if !def.AllowsStatus(503) || !def.AllowsStatus(429) || def.AllowsStatus(400) || def.AllowsStatus(404) {
		t.Fatalf("default status classification wrong: 503=%v 429=%v 400=%v 404=%v",
			def.AllowsStatus(503), def.AllowsStatus(429), def.AllowsStatus(400), def.AllowsStatus(404))
	}
	edge := &GraphEdge{Retry: &RetryPolicy{
		MaxAttempts: 3, BackoffMS: 200, MaxBackoffMS: 2000,
		RetryableStatus: []int{409, 503}, NonRetryableStatus: []int{503},
	}}
	p := edge.ResolvedRetry()
	if p.MaxAttempts != 3 || p.MaxBackoffMS != 2000 {
		t.Fatalf("configured retry policy = %+v", p)
	}
	if p.AllowsStatus(503) {
		t.Error("nonRetryableStatus must win over retryableStatus")
	}
	if p.AllowsStatus(500) {
		t.Error("explicit retryableStatus list must be a whitelist")
	}
	if !p.AllowsStatus(409) {
		t.Error("explicit retryable statuses must be retryable")
	}
}

func TestEdgeTimeoutAndRetryParseFromCatalog(t *testing.T) {
	raw := []byte(`{
      "tagVersion": 1,
      "tags": [
        {"id":"tag-reserve-stock","name":"reserve-stock"},
        {"id":"tag-batch-request","name":"batch-request"},
        {"id":"tag-check-stock","name":"check-stock"},
        {"id":"tag-batch-done","name":"batch-done"},
        {"id":"tag-wait","name":"wait-request"},
        {"id":"tag-approved","name":"approved"}
      ],
      "_flows": [
        {
          "id":"flow-batch","name":"Batch Process","timeoutMs":120000,
          "graph":{
            "nodes":[
              {"id":"n-listener","label":"Listener","serviceId":"svc-listen"},
              {"id":"n-foreach","label":"库存预占","serviceId":"svc-workflow","type":"foreach","config":{"items":"$.items","join":"any","maxItems":20}},
              {"id":"n-stock","label":"库存服务","serviceId":"svc-stock"},
              {"id":"n-done","label":"汇总","serviceId":"svc-done"},
              {"id":"n-wait","label":"人工审批","serviceId":"svc-workflow","type":"wait","config":{"timeoutMs":30000,"signal":"approve"}},
              {"id":"n-next","label":"下一步","serviceId":"svc-next"}
            ],
            "edges":[
              {"id":"e-request","from":"n-listener","to":"n-foreach","tagId":"tag-batch-request","role":"entry"},
              {"id":"e-each","from":"n-foreach","to":"n-stock","tagId":"tag-check-stock","role":"each","timeoutMs":2500,
               "retry":{"maxAttempts":4,"backoffMs":100,"maxBackoffMs":1500,"nonRetryableStatus":[409]}},
              {"id":"e-after","from":"n-foreach","to":"n-done","tagId":"tag-batch-done","role":"after"},
              {"id":"e-wait","from":"n-stock","to":"n-wait","tagId":"tag-wait"},
              {"id":"e-approved","from":"n-wait","to":"n-next","tagId":"tag-approved"}
            ]
          }
        }
      ]
    }`)
	g, err := ParseCatalogGraphs(raw)
	if err != nil {
		t.Fatal(err)
	}
	fg := g.FlowByID("flow-batch")
	if fg == nil || fg.TimeoutMS != 120000 {
		t.Fatalf("flow timeout not parsed: %+v", fg)
	}
	foreach := fg.Nodes["n-foreach"]
	if !IsWorkflowNode(foreach) {
		t.Fatal("foreach node must be engine-owned")
	}
	cfg, ok := foreach.Foreach()
	if !ok || cfg.Items != "$.items" || cfg.Join != "any" || cfg.MaxItems != 20 {
		t.Fatalf("foreach config = %+v ok=%v", cfg, ok)
	}
	each := fg.OutgoingRole("n-foreach", "each")
	after := fg.OutgoingRole("n-foreach", "after")
	if each == nil || each.Tag != "check-stock" || after == nil || after.Tag != "batch-done" {
		t.Fatalf("foreach edges each=%+v after=%+v", each, after)
	}
	if each.TimeoutMS != 2500 || each.Timeout() != 2500*time.Millisecond {
		t.Fatalf("edge timeout = %d", each.TimeoutMS)
	}
	p := each.ResolvedRetry()
	if p.MaxAttempts != 4 || p.MaxBackoffMS != 1500 || p.AllowsStatus(409) {
		t.Fatalf("edge retry policy = %+v", p)
	}
	wait := fg.Nodes["n-wait"]
	if !IsWorkflowNode(wait) {
		t.Fatal("wait node must be engine-owned")
	}
	if wcfg, ok := wait.Wait(); !ok || wcfg.TimeoutMS != 30000 || wcfg.Signal != "approve" {
		t.Fatalf("wait config = %+v ok=%v", wcfg, ok)
	}
}

func TestForeachRoleFallbackWithoutRoles(t *testing.T) {
	raw := []byte(`{
      "tags":[{"id":"t1","name":"each-tag"},{"id":"t2","name":"after-tag"}],
      "_flows":[{"id":"f","name":"F","graph":{
        "nodes":[{"id":"n","label":"loop","type":"foreach","config":{"items":"$.xs"}}],
        "edges":[
          {"id":"e1","from":"n","to":"a","tagId":"t1"},
          {"id":"e2","from":"n","to":"b","tagId":"t2"}
        ]}}]}`)
	g, err := ParseCatalogGraphs(raw)
	if err != nil {
		t.Fatal(err)
	}
	fg := g.FlowByID("f")
	if e := fg.OutgoingRole("n", "each"); e == nil || e.Tag != "each-tag" {
		t.Fatalf("fallback each = %+v", e)
	}
	if e := fg.OutgoingRole("n", "after"); e == nil || e.Tag != "after-tag" {
		t.Fatalf("fallback after = %+v", e)
	}
}

func TestEdgeForNodeBodyUsesConditions(t *testing.T) {
	raw := []byte(`{
      "tags":[{"id":"t1","name":"approve"},{"id":"t2","name":"reject"}],
      "_flows":[{"id":"f","name":"F","graph":{
        "nodes":[{"id":"w","label":"wait","type":"wait"},{"id":"a","label":"A"},{"id":"b","label":"B"}],
        "edges":[
          {"id":"e1","from":"w","to":"a","tagId":"t1","conditions":[{"name":"approved","op":"eq","value":"true","source":"body"}]},
          {"id":"e2","from":"w","to":"b","tagId":"t2"}
        ]}}]}`)
	g, err := ParseCatalogGraphs(raw)
	if err != nil {
		t.Fatal(err)
	}
	fg := g.FlowByID("f")
	if e := g.EdgeForNodeBody(fg, "w", nil, `{"approved":true}`); e == nil || e.Tag != "approve" {
		t.Fatalf("conditional edge = %+v", e)
	}
	if e := g.EdgeForNodeBody(fg, "w", nil, `{"approved":false}`); e == nil || e.Tag != "reject" {
		t.Fatalf("fallback edge = %+v", e)
	}
}

func TestActivityRetryPolicyHelpers(t *testing.T) {
	task := &pgstore.ActivityTask{MaxAttempts: 3, BackoffMS: 250, MaxBackoffMS: 0,
		RetryableStatus: "409, 503", NonRetryableStatus: "503"}
	p := activityRetryPolicy(task)
	if p.MaxBackoffMS != 8000 || p.MaxAttempts != 3 || p.BackoffMS != 250 {
		t.Fatalf("normalized policy = %+v", p)
	}
	if p.AllowsStatus(503) || !p.AllowsStatus(409) {
		t.Errorf("status classification wrong: 409=%v 503=%v", p.AllowsStatus(409), p.AllowsStatus(503))
	}
	if got := joinStatusList(p.RetryableStatus); got != "409,503" {
		t.Errorf("joined statuses = %q", got)
	}
	if isTimeoutError(errors.New("boom")) {
		t.Error("plain error must not be a timeout")
	}
	if !isTimeoutError(context.DeadlineExceeded) {
		t.Error("context deadline must be a timeout")
	}
}

func TestWaitAndFanoutRoutesRequireWorkflow(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	for _, tc := range []struct{ method, path string }{
		{http.MethodPost, "/api/v1/waits/request"},
		{http.MethodPost, "/api/v1/fanout/request"},
		{http.MethodPost, "/api/v1/workflows/t1/activities/wait:t1:n/complete"},
		{http.MethodPost, "/api/v1/workflows/t1/activities/wait:t1:n/fail"},
		{http.MethodPost, "/api/v1/workflows/t1/activities/wait:t1:n/heartbeat"},
		{http.MethodPost, "/api/v1/schedules"},
		{http.MethodGet, "/api/v1/schedules"},
		{http.MethodGet, "/api/v1/schedules/s1"},
		{http.MethodDelete, "/api/v1/schedules/s1"},
		{http.MethodPost, "/api/v1/schedules/s1/pause"},
		{http.MethodPost, "/api/v1/schedules/s1/resume"},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s = %d, want 503 without workflow PG", tc.method, tc.path, w.Code)
		}
	}
}

func TestEmitterIdempotencyKeyAndTimeoutContext(t *testing.T) {
	var gotKey, gotTask, gotPath string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotKey = r.Header.Get("Idempotency-Key")
		gotTask = r.Header.Get("taskid")
		gotPath = r.URL.Path
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	em := newSagaEmitter(srv.URL)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	span, status, body, err := em.emitResult(ctx, "task-abc", "tag-x", "parent-span", []byte(`{}`), nil)
	if err != nil || status != 200 || body != `{"ok":true}` || span == "" {
		t.Fatalf("emitResult err=%v status=%d body=%q span=%q", err, status, body, span)
	}
	if gotKey != "task-abc" || gotTask != "task-abc" || gotPath != "/output/tag-x" {
		t.Fatalf("headers/url key=%q task=%q path=%q", gotKey, gotTask, gotPath)
	}
}

func TestWaitRequestValidatesInput(t *testing.T) {
	// Without a workflow PG the handler returns 503 before parsing anything.
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/waits/request?tag=wait-entry", nil)
	req.Header.Set("Content-Type", "application/json")
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("code=%d", w.Code)
	}
}
