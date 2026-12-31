// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

func TestTimerEngineParsesStartTimerCommand(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/timers/request",
		strings.NewReader(`{"flow":"timer","taskid":"task-1","timer_delay_ms":1500,"timer_cancel_ms":500}`))
	req.Header.Set(flowclient.HeaderTaskID, "task-1")
	req.Header.Set(flowclient.HeaderSpanID, "span-1")
	cmd, code, msg := parseTimerCommand(req, []byte(`{"flow":"timer","taskid":"task-1","timer_delay_ms":1500,"timer_cancel_ms":500}`))
	if code != http.StatusOK || msg != "" {
		t.Fatalf("parse code=%d msg=%q", code, msg)
	}
	if cmd.TaskID != "task-1" || cmd.SpanID != "span-1" || cmd.ParentSpanID != "span-1" {
		t.Fatalf("unexpected lineage: %+v", cmd)
	}
	if cmd.DelayMS != 1500 || cmd.CancelMS != 500 || cmd.EmitTag != TimerCancelledTag {
		t.Fatalf("unexpected timer schedule: %+v", cmd)
	}
	if !cmd.DueAt.Equal(*cmd.CancelAt) || cmd.DueAt.After(cmd.FireAt) {
		t.Fatalf("cancel due_at should be cancel_at and precede fire_at: %+v", cmd)
	}
	if cmd.TimerID != "tmr-task-1" || cmd.Headers[flowclient.HeaderTaskID] != "task-1" {
		t.Fatalf("unexpected timer id/headers: %+v", cmd)
	}

	req2 := httptest.NewRequest(http.MethodPost, "/api/v1/timers/request", nil)
	req2.Header.Set(flowclient.HeaderTaskID, "task-2")
	cmd2, code, msg := parseTimerCommand(req2, []byte(`{"flow":"timer"}`))
	if code != http.StatusOK || cmd2.DelayMS != TimerDefaultDelayMS || cmd2.EmitTag != TimerFiredTag {
		t.Fatalf("default timer command = %+v, code=%d msg=%q", cmd2, code, msg)
	}

	for _, bad := range []string{
		`{"taskid":"x","timer_delay_ms":100,"timer_cancel_ms":100}`,
		`{"taskid":"x","timer_delay_ms":10}`,
		`{"taskid":"x","timer_delay_ms":600001}`,
		`{"taskid":"x","timer_cancel_ms":-1}`,
	} {
		r := httptest.NewRequest(http.MethodPost, "/api/v1/timers/request", nil)
		if _, code, msg := parseTimerCommand(r, []byte(bad)); code != http.StatusBadRequest || msg == "" {
			t.Errorf("%s accepted or empty message: code=%d msg=%q", bad, code, msg)
		}
	}
}

func TestSeedTimerRoutesPointAtControlPlaneAndOrderService(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("..", "..", "demo", "configs", "k8s", "configcenter-seed.json"))
	if err != nil {
		t.Fatal(err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(b, &seed); err != nil {
		t.Fatal(err)
	}
	var routes []struct {
		Tag     string `json:"tag"`
		Targets []struct {
			Service string `json:"service"`
			Port    int    `json:"port"`
			Rewrite string `json:"rewrite"`
		} `json:"targets"`
	}
	if err := json.Unmarshal(seed["routes-k8s"], &routes); err != nil {
		t.Fatal(err)
	}
	byTag := map[string]string{}
	for _, r := range routes {
		if len(r.Targets) == 1 {
			byTag[r.Tag] = r.Targets[0].Service + ":" + r.Targets[0].Rewrite
		}
	}
	if got := byTag[TimerStartTag]; got != "flow-engine.default.svc.cluster.local:/api/v1/timers/request" {
		t.Errorf("timer-request route = %q", got)
	}
	if got := byTag[TimerFiredTag]; got != "listen-service.default.svc.cluster.local:/timer/due" {
		t.Errorf("timer-fired route = %q", got)
	}
	for _, old := range []string{"schedule-timer", "timer-fire", "timer-resume", "cancel-timer"} {
		if _, ok := byTag[old]; ok {
			t.Errorf("obsolete timer route %q still present", old)
		}
	}
}

func TestLaunchPageAndPlanSupportTimerFlow(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/launch", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /launch = %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`data-flow="timer"`, `Timer Process`,
		`id="timerDelayInput"`, `id="timerCancelInput"`, `id="timerFields"`,
		`timer_delay_ms: timerDelay`, `timer_cancel_ms: timerCancel`,
		`id="mergeCountField"`, `$("mergeCountField").hidden = !isInfo;`,
		`Workflow Engine · Durable Timer`, `timer-cancelled`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/launch missing timer support %q", want)
		}
	}
	plan, code, msg := parseLaunchPlan(newLaunchRequest(`{"flow":"timer","count":1,"timer_delay_ms":1500,"timer_cancel_ms":500}`))
	if code != http.StatusOK || plan.Flow != "timer" || plan.TimerDelayMS != 1500 || plan.TimerCancelMS != 500 {
		t.Fatalf("timer plan = %+v, code=%d msg=%q", plan, code, msg)
	}
	plan, code, msg = parseLaunchPlan(newLaunchRequest(`{"flow":"timer","count":1}`))
	if code != http.StatusOK || plan.TimerDelayMS != defaultTimerDelayMS || plan.TimerCancelMS != 0 {
		t.Fatalf("default timer plan = %+v, code=%d msg=%q", plan, code, msg)
	}
	if _, code, msg := parseLaunchPlan(newLaunchRequest(`{"flow":"timer","count":1,"timer_delay_ms":1000,"timer_cancel_ms":1000}`)); code != http.StatusBadRequest {
		t.Fatalf("timer cancel >= delay = %d %q, want 400", code, msg)
	}
}

func TestLaunchAPIForwardsTimerOptions(t *testing.T) {
	var got map[string]any
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_ = json.NewDecoder(r.Body).Decode(&got)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"received":{"taskid":"timer-api-1"}}`))
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"timer","count":1,"timer_delay_ms":3000,"timer_cancel_ms":1000}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("launch timer = %d: %s", w.Code, w.Body.String())
	}
	if got["flow"] != "timer" || got["timer_delay_ms"] != float64(3000) || got["timer_cancel_ms"] != float64(1000) {
		t.Fatalf("listener received %v", got)
	}
}

func TestTimerFlowCompletesOnFireAndCancel(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{
			{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
			{TimerStartTag, TimerFiredTag},
		},
		CompleteTags: []string{TimerCancelledTag},
	})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	apply := func(task, tag, span string, at time.Time) {
		t.Helper()
		for _, ev := range []struct{ phase, status string }{{"request", ""}, {"response", "200"}} {
			if err := s.Apply(flowagent.TraceEvent{
				Phase: ev.phase, Tag: tag, TaskID: task, SpanID: span, ParentSpanID: "root",
				Method: "POST", Path: "/output/" + tag, Status: ev.status,
				Body: `{"flow":"timer","order_id":"T-1"}`, Timestamp: at,
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	ok := "timer-ok-1"
	apply(ok, TimerStartTag, "s1", base)
	apply(ok, TimerFiredTag, "s2", base.Add(time.Second))
	f := s.Get(ok)
	if f.Status != StatusCompleted || f.Progress != 100 || f.FlowType != "timer" {
		t.Fatalf("timer fire flow = status=%s progress=%d type=%s", f.Status, f.Progress, f.FlowType)
	}
	cancel := "timer-cancel-1"
	apply(cancel, TimerStartTag, "c1", base)
	apply(cancel, TimerCancelledTag, "c2", base.Add(200*time.Millisecond))
	fc := s.Get(cancel)
	if fc.Status != StatusCompleted || fc.Progress != 100 {
		t.Fatalf("timer cancel flow = status=%s progress=%d", fc.Status, fc.Progress)
	}
}

func TestTrackingPageHasTimerTypeFilter(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/", nil))
	body := w.Body.String()
	for _, want := range []string{
		`<option value="timer">Timer Process</option>`,
		`t === "timer-request" || t === "timer-fired"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/ missing timer type filter support %q", want)
		}
	}
}

func TestTimerEmitHeadersDoNotDuplicateTaskLineage(t *testing.T) {
	h := timerStoredHeaders(map[string]string{
		"taskid": "task-1", "spanid": "span-1", "parent-spanid": "root",
		"content-type": "application/json", "x-transaction-id": "tx-1",
	}, "tmr-task-1")
	if _, ok := h["taskid"]; ok {
		t.Fatalf("emitter-owned taskid must not be copied: %v", h)
	}
	if _, ok := h["spanid"]; ok {
		t.Fatalf("emitter-owned spanid must not be copied: %v", h)
	}
	if _, ok := h["parent-spanid"]; ok {
		t.Fatalf("emitter-owned parent-spanid must not be copied: %v", h)
	}
	if _, ok := h["Content-Type"]; ok {
		t.Fatalf("emitter-owned content-type must not be copied: %v", h)
	}
	if headerValueFold(h, "x-transaction-id") != "tx-1" {
		t.Fatalf("business headers must be preserved: %v", h)
	}
	if h[TimerIDHeader] != "tmr-task-1" {
		t.Fatalf("timer id header missing: %v", h)
	}
}
