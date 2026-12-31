// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func retryTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
			{"reserve-stock", "charge-payment", "redeem-coupon", "confirm-order"}},
		MaxEvents: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func addRetryCall(t *testing.T, s *Store, task, tag, span, parent, body string, at time.Time, status string) {
	t.Helper()
	for _, e := range []flowagent.TraceEvent{
		{Phase: "request", Tag: tag, TaskID: task, SpanID: span, ParentSpanID: parent,
			Method: "POST", Path: "/output/" + tag, Body: body, Timestamp: at},
		{Phase: "response", Tag: tag, TaskID: task, SpanID: span, ParentSpanID: parent,
			Method: "POST", Path: "/output/" + tag, Status: status, Body: `{"ok":true}`,
			Timestamp: at.Add(100 * time.Millisecond)},
	} {
		if err := s.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
}

func testTagServices() map[string][]string {
	return map[string][]string{
		"info":           {"info-service"},
		"infoInfo":       {"fusion-service"},
		"rd-suggestion":  {"info-assessment-service"},
		"rd-decision":    {"fusion-service"},
		"rd-fusion-info": {"info-assessment-service", "branch-service"},
		"charge-payment": {"algorithm-service"},
		"reserve-stock":  {"info-service"},
		"redeem-coupon":  {"branch-service"},
		"restore-coupon": {"branch-service"},
		"refund-payment": {"algorithm-service"},
		"release-stock":  {"info-service"},
		"confirm-order":  {"listen-service"},
	}
}

func TestDefaultNodeModesAndServiceKey(t *testing.T) {
	m := DefaultNodeModes().normalized()
	if m.Default != NodeModeAuto || m.MaxRetries != 3 || m.TimeoutSeconds != 30 || m.IntervalSeconds != 30 {
		t.Fatalf("unexpected defaults: %+v", m)
	}
	if got := m.Mode("info-assessment-service.default.svc.cluster.local"); got != NodeModeManual {
		t.Errorf("assessment mode = %q, want manual", got)
	}
	if got := m.Mode("fusion-service"); got != NodeModeAuto {
		t.Errorf("fusion mode = %q, want auto", got)
	}
	if got := serviceKey("Info-Assessment-Service.default.svc.cluster.local:8080"); got != "info-assessment-service" {
		t.Errorf("serviceKey = %q", got)
	}
	if m.timeout() != 30*time.Second || m.interval() != 30*time.Second {
		t.Error("timeout/interval durations are wrong")
	}
}

func TestNodeModesNormalizedKeepsOverrides(t *testing.T) {
	raw := NodeModes{Default: "manual", Services: map[string]string{"Fusion-Service": "manual"}, MaxRetries: 99}
	m := raw.normalized()
	if m.Default != NodeModeManual {
		t.Errorf("default = %q", m.Default)
	}
	if m.Mode("fusion-service") != NodeModeManual || m.Mode("branch-service") != NodeModeManual {
		t.Errorf("overrides/default not applied: %+v", m.Services)
	}
	if m.Mode("info-assessment-service") != NodeModeManual {
		t.Error("shipped manual node was lost")
	}
	if m.MaxRetries != 3 {
		t.Errorf("MaxRetries = %d, want clamped to 3", m.MaxRetries)
	}
}

func TestParseTagServicesAndNodeModes(t *testing.T) {
	routes := `[{"tag":"charge-payment","targets":[{"service":"algorithm-service.default.svc.cluster.local"}]},` +
		`{"tag":"confirm-order","targets":[{"service":"info-assessment-service.default.svc.cluster.local"},{"service":"branch-service.default.svc.cluster.local"}]}]`
	tags := parseTagServices(&configcenter.Entry{Data: json.RawMessage(routes)})
	if len(tags["charge-payment"]) != 1 || tags["charge-payment"][0] != "algorithm-service" {
		t.Errorf("charge-payment targets = %v", tags["charge-payment"])
	}
	if len(tags["confirm-order"]) != 2 {
		t.Errorf("confirm-order targets = %v", tags["confirm-order"])
	}
	modes := parseNodeModes(&configcenter.Entry{Data: json.RawMessage(`{"default":"auto","services":{"branch-service":"manual"},"max_retries":2,"timeout_seconds":15,"interval_seconds":10}`)})
	if modes.Mode("branch-service") != NodeModeManual || modes.Mode("fusion-service") != NodeModeAuto {
		t.Errorf("parsed modes = %+v", modes.Services)
	}
	if modes.MaxRetries != 2 || modes.TimeoutSeconds != 15 || modes.IntervalSeconds != 10 {
		t.Errorf("parsed limits = %+v", modes)
	}
}

func TestOrchestrationPoliciesOverrideTimeoutAndMode(t *testing.T) {
	catalog := `{"services":[{"id":"svc-fusion","address":"fusion-service.default.svc.cluster.local:8080"},` +
		`{"id":"svc-branch","address":"branch-service.default.svc.cluster.local:8080"},` +
		`{"id":"svc-leaf","address":"listen-service.default.svc.cluster.local:8080"}],` +
		`"_flows":[{"id":"f1","graph":{"nodes":[` +
		`{"id":"n1","serviceId":"svc-fusion","mode":"auto","timeout_seconds":5},` +
		`{"id":"n2","serviceId":"svc-branch","mode":"manual","timeout_seconds":9},` +
		`{"id":"n3","serviceId":"svc-leaf","end":true,"mode":"auto","timeout_seconds":1}],` +
		`"edges":[{"from":"n1","to":"n2","tagId":"t1"},{"from":"n2","to":"n3","tagId":"t2"}]}}]}`
	policies := parseCatalogPolicies(&configcenter.Entry{Data: json.RawMessage(catalog)})
	if p := policies["fusion-service"]; p.Mode != NodeModeAuto || p.TimeoutSeconds != 5 {
		t.Errorf("fusion orchestration policy = %+v", p)
	}
	if p := policies["branch-service"]; p.Mode != NodeModeManual {
		t.Errorf("branch orchestration policy = %+v", p)
	}
	if _, ok := policies["listen-service"]; ok {
		t.Error("leaf node must not carry a retry policy")
	}
	m := DefaultNodeModes().normalized()
	if p := effectivePolicy(m, policies, []string{"fusion-service"}); p.Timeout != 5*time.Second {
		t.Errorf("effective fusion timeout = %s, want 5s", p.Timeout)
	}
	if p := effectivePolicy(m, policies, []string{"branch-service"}); p.Mode != NodeModeManual {
		t.Errorf("effective branch mode = %q, want manual", p.Mode)
	}
	// A non-2xx response on an AUTO node is retryable regardless of elapsed time.
	s := retryTestStore(t)
	tags := testTagServices()
	complete := func(tag string) bool { return false }
	addRetryCall(t, s, "t-policy", "rd-decision", "sp-p", "root", `{"flow":"info"}`, time.Now().Add(-10*time.Second), "503")
	if st, _ := failedStep(s.Get("t-policy"), m, tags, policies, complete); st == nil {
		t.Error("non-2xx AUTO call was not selected for retry")
	}
	policies["fusion-service"] = nodePolicy{Mode: NodeModeManual}
	if st, _ := failedStep(s.Get("t-policy"), m, tags, policies, complete); st != nil {
		t.Error("MANUAL node must never be retried")
	}
}

func TestFailedStepSkipsManualAndTerminalNodes(t *testing.T) {
	s := retryTestStore(t)
	m := DefaultNodeModes().normalized()
	tags := testTagServices()
	complete := func(tag string) bool { return false }
	addRetryCall(t, s, "t-manual", "rd-suggestion", "sp-a", "root", `{"flow":"info"}`, time.Now().Add(-5*time.Minute), "503")
	if st, _ := failedStep(s.Get("t-manual"), m, tags, nil, complete); st != nil {
		t.Errorf("manual node produced a retryable step: %+v", st)
	}
	addRetryCall(t, s, "t-terminal", "rd-fusion-info", "sp-b", "root", `{"flow":"info"}`, time.Now().Add(-5*time.Minute), "503")
	if st, _ := failedStep(s.Get("t-terminal"), m, tags, nil, complete); st != nil {
		t.Errorf("terminal tag produced a retryable step: %+v", st)
	}
	addRetryCall(t, s, "t-slow", "rd-decision", "sp-c", "root", `{"flow":"info"}`, time.Now().Add(-45*time.Second), "200")
	if st, _ := failedStep(s.Get("t-slow"), m, tags, nil, complete); st != nil {
		t.Errorf("successful slow call was retried: %+v", st)
	}
	// Overload shedding is not retried: retrying 429 would amplify traffic.
	addRetryCall(t, s, "t-429", "rd-decision", "sp-429", "root", `{"flow":"info"}`, time.Now(), "429")
	if st, _ := failedStep(s.Get("t-429"), m, tags, nil, complete); st != nil {
		t.Errorf("overload 429 was retried: %+v", st)
	}
	addRetryCall(t, s, "t-504", "infoInfo", "sp-e", "root", `{"flow":"info"}`, time.Now().Add(-2*time.Second), "504")
	st, reason := failedStep(s.Get("t-504"), m, tags, nil, complete)
	if st == nil || st.Tag != "infoInfo" || !strings.Contains(reason, "504") {
		t.Errorf("504 was not detected: %+v %q", st, reason)
	}
	// Every Saga tag is owned by the workflow engine (forward branch decisions
	// in SagaCoordinator, undo retries in CompensationEngine); generic node
	// replay must never re-run one of them.
	for _, tag := range []string{"reserve-stock", "charge-payment", "redeem-coupon", "restore-coupon", "refund-payment", "release-stock", SagaCommitTag, SagaTriggerTag, CompensatedTag} {
		addRetryCall(t, s, "t-workflow-"+tag, tag, "sp-w", "root", `{"flow":"saga"}`, time.Now(), "503")
		if st, _ := failedStep(s.Get("t-workflow-"+tag), m, tags, nil, complete); st != nil {
			t.Errorf("workflow-owned tag %s was selected for generic node retry", tag)
		}
	}
}

func TestRetryBodyFallsBackToUpstreamPayload(t *testing.T) {
	s := retryTestStore(t)
	base := time.Now().Add(-time.Minute)
	addRetryCall(t, s, "t-body", "infoInfo", "sp-1", "root", `{"flow":"info","group":"g1"}`, base, "200")
	addRetryCall(t, s, "t-body", "rd-decision", "sp-2", "sp-1", "upstream request timeout", base.Add(time.Second), "504")
	f := s.Get("t-body")
	body := retryBody(f, f.Steps[len(f.Steps)-1], map[string]any{RetryBodyFieldCount: 2})
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		t.Fatalf("retry body is not JSON: %s", body)
	}
	if obj["flow"] != "info" || obj["group"] != "g1" {
		t.Errorf("lost the upstream business payload: %v", obj)
	}
	if obj[RetryBodyFieldCount] != float64(2) {
		t.Errorf("retry count missing: %v", obj)
	}
	if _, ok := obj["upstream_body"]; ok {
		t.Error("used the broken response text as the payload")
	}
}

func TestStorePromotesRetryMarkersAndMarkRetry(t *testing.T) {
	s := retryTestStore(t)
	addRetryCall(t, s, "t-mark", "rd-decision", "sp-1", "root",
		`{"flow":"info","retry_of":"rd-decision","retry_count":2,"retry_max":3,"retry_reason":"no downstream call within 30s"}`,
		time.Now().Add(-time.Minute), "200")
	f := s.Get("t-mark")
	if f.RetryCount != 2 || f.RetryMax != 3 || f.RetryOf != "rd-decision" {
		t.Errorf("retry markers not promoted: %+v", f)
	}
	s.MarkRetry("t-mark", 3, 3, "rd-decision", "upstream error HTTP 504")
	f = s.Get("t-mark")
	if f.RetryCount != 3 || f.RetryLastAt == nil || f.RetryReason != "upstream error HTTP 504" {
		t.Errorf("MarkRetry failed: %+v", f)
	}
	// A later event can still carry an older retry marker (for example a
	// manual replay whose body was recorded before the last retry). The
	// displayed count must never go backwards.
	if err := s.Apply(flowagent.TraceEvent{
		Phase: "request", Tag: "rd-fusion-info", TaskID: "t-mark", SpanID: "sp-late", ParentSpanID: "sp-1",
		Method: "POST", Path: "/output/rd-fusion-info",
		Body: `{"retry_of":"rd-decision","retry_count":1,"retry_max":3}`, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	if got := s.Get("t-mark").RetryCount; got != 3 {
		t.Errorf("retry count went backwards to %d", got)
	}
}

func TestNodeModesAPIAndRetryAttempt(t *testing.T) {
	var cap capturedReplay
	upstream := httptest.NewServer(cap.handler(t))
	defer upstream.Close()

	s := retryTestStore(t)
	server := NewHTTPServer(s).WithReplay(ReplayConfig{
		OutputURL: upstream.URL, IngestURL: upstream.URL + "/ingest",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	}).WithNodeRetry(nil, nil)
	server.nodeRetry.tagServices.Store(testTagServices())
	modes := DefaultNodeModes().normalized()
	server.nodeRetry.modes.Store(modes)

	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/node-modes", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /api/v1/node-modes = %d", w.Code)
	}
	var cfg struct {
		Default        string            `json:"default"`
		Services       map[string]string `json:"services"`
		MaxRetries     int               `json:"max_retries"`
		TimeoutSeconds int               `json:"timeout_seconds"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &cfg); err != nil {
		t.Fatal(err)
	}
	if cfg.Default != NodeModeAuto || cfg.Services["info-assessment-service"] != NodeModeManual || cfg.MaxRetries != 3 || cfg.TimeoutSeconds != 30 {
		t.Errorf("node-modes API = %+v", cfg)
	}

	now := time.Now()
	addRetryCall(t, s, "t-retry", "rd-decision", "sp-1", "root",
		`{"flow":"info","stage":"decision"}`, now.Add(-45*time.Second), "200")
	f := s.Get("t-retry")
	if err := server.nodeRetry.attempt(context.Background(), f, f.Steps[len(f.Steps)-1], 1, modes, "no downstream call within 30s"); err != nil {
		t.Fatalf("attempt: %v", err)
	}
	method, path, headers, body := cap.snapshot()
	if method != http.MethodPost || path != "/output/rd-decision" {
		t.Errorf("attempt went to %s %s", method, path)
	}
	if headers.Get("taskid") != "t-retry" || headers.Get("parent-spanid") != "root" || headers.Get("spanid") == "" {
		t.Errorf("attempt headers = %v", headers)
	}
	var obj map[string]any
	if err := json.Unmarshal(body, &obj); err != nil {
		t.Fatalf("attempt body is not JSON: %s", body)
	}
	for _, k := range []string{RetryBodyFieldOf, RetryBodyFieldCount, RetryBodyFieldMax, RetryBodyFieldReason, "replay_run", "replay_from"} {
		if _, ok := obj[k]; !ok {
			t.Errorf("attempt body is missing %q: %v", k, obj)
		}
	}
	if obj[RetryBodyFieldOf] != "rd-decision" || obj[RetryBodyFieldCount] != float64(1) {
		t.Errorf("attempt body = %v", obj)
	}
	if _, ok := obj["replay_of"]; ok {
		t.Error("an automatic retry must not be labelled a manual re-run")
	}
}

func TestNodeRetryTickCountsAndCapsAtMax(t *testing.T) {
	var cap capturedReplay
	upstream := httptest.NewServer(cap.handler(t))
	defer upstream.Close()

	s := retryTestStore(t)
	server := NewHTTPServer(s).WithReplay(ReplayConfig{
		OutputURL: upstream.URL, IngestURL: upstream.URL + "/ingest",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	}).WithNodeRetry(nil, nil)
	server.nodeRetry.tagServices.Store(testTagServices())
	modes := DefaultNodeModes().normalized()
	server.nodeRetry.modes.Store(modes)

	addRetryCall(t, s, "t-cap", "rd-decision", "sp-1", "root",
		`{"flow":"info","stage":"decision"}`, time.Now().Add(-45*time.Second), "503")
	ctx := context.Background()
	for i := 1; i <= 4; i++ {
		server.nodeRetry.tick(ctx)
		f := s.Get("t-cap")
		want := i
		if want > modes.MaxRetries {
			want = modes.MaxRetries
		}
		if f.RetryCount != want {
			t.Fatalf("tick %d: retry_count = %d, want %d", i, f.RetryCount, want)
		}
		// Clear the periodic gate so the next tick is eligible immediately.
		server.nodeRetry.mu.Lock()
		for _, a := range server.nodeRetry.attempts {
			a.NextAt = time.Now().Add(-time.Second)
		}
		server.nodeRetry.mu.Unlock()
	}
	server.nodeRetry.waitAttempts()
	if got := len(server.nodeRetry.snapshot()); got != 1 {
		t.Errorf("retry states = %d, want 1", got)
	}
}
