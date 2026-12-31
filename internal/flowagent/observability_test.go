// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestProxyMetricsPrometheus(t *testing.T) {
	m := NewProxyMetrics()
	m.Observe("pay", "pay-svc:8080", 200, 20*time.Millisecond, false)
	m.Observe("pay", "pay-svc:8080", 503, 300*time.Millisecond, false)
	m.Observe("pay", "pay-svc:8080", 0, 50*time.Millisecond, true)
	m.IncRateLimited()
	m.IncRouteMiss()
	m.IncRetries()
	m.IncAllUnhealthy()
	m.IncCollectorErrors()
	m.IncSinkErrors()
	m.IncRecordErrors()
	out := m.Prometheus()
	for _, want := range []string{
		`sigilflow_proxy_requests_total{tag="pay",target="pay-svc:8080"} 3`,
		`sigilflow_proxy_ok_total{tag="pay",target="pay-svc:8080"} 1`,
		`sigilflow_proxy_server_errors_total{tag="pay",target="pay-svc:8080"} 1`,
		`sigilflow_proxy_transport_errors_total{tag="pay",target="pay-svc:8080"} 1`,
		`sigilflow_proxy_duration_seconds_bucket{tag="pay",target="pay-svc:8080",le="0.05"} 2`,
		`sigilflow_proxy_rate_limited_total 1`,
		`sigilflow_proxy_all_unhealthy_total 1`,
		`sigilflow_proxy_record_errors_total 1`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("metrics missing %q\n%s", want, out)
		}
	}
}

func TestTargetHealthQuarantineAndRecovery(t *testing.T) {
	h := NewTargetHealth(2, 60*time.Millisecond)
	now := time.Now()
	if !h.healthy("k", now) {
		t.Fatal("healthy target quarantined")
	}
	h.failure("k", now)
	if !h.healthy("k", now) {
		t.Fatal("quarantined after one failure")
	}
	h.failure("k", now)
	if h.healthy("k", now) {
		t.Fatal("should quarantine after threshold")
	}
	if h.healthy("k", now.Add(30*time.Millisecond)) {
		t.Fatal("should stay quarantined before cooldown expires")
	}
	if !h.healthy("k", now.Add(80*time.Millisecond)) {
		t.Fatal("should allow a probe after cooldown")
	}
	h.failure("k", now.Add(80*time.Millisecond))
	h.success("k")
	if !h.healthy("k", now.Add(80*time.Millisecond)) {
		t.Fatal("success should clear failure count")
	}
}

func TestPickTargetSkipsUnhealthy(t *testing.T) {
	route := &Route{Tag: "pay", Targets: []Target{
		{Service: "a", Port: 8080, Weight: 100, Rewrite: "/a"},
		{Service: "b", Port: 8080, Weight: 100, Rewrite: "/b"},
	}}
	keyA := targetHealthKey("pay", route.Targets[0])
	h := NewTargetHealth(2, time.Minute)
	now := time.Now()
	h.failure(keyA, now)
	h.failure(keyA, now)
	healthy := func(t Target) bool { return h.healthy(targetHealthKey("pay", t), now) }
	for i := 0; i < 10; i++ {
		got, err := pickTarget(route, nil, healthy)
		if err != nil || got.Service != "b" {
			t.Fatalf("attempt %d: got %+v err=%v, want b", i, got, err)
		}
	}
	h.failure(targetHealthKey("pay", route.Targets[1]), now)
	h.failure(targetHealthKey("pay", route.Targets[1]), now)
	if _, err := pickTarget(route, nil, healthy); err != errAllTargetsUnhealthy {
		t.Fatalf("want errAllTargetsUnhealthy, got %v", err)
	}
	fallback, err := pickTarget(route, nil, nil)
	if err != nil || fallback.Service == "" {
		t.Fatalf("fail-open failed: %+v %v", fallback, err)
	}
}

func TestOTelExporterSpanAndTraceparent(t *testing.T) {
	var body []byte
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/traces" {
			t.Errorf("path = %q, want /v1/traces", r.URL.Path)
		}
		if ct := r.Header.Get("Content-Type"); ct != "application/json" {
			t.Errorf("content-type = %q", ct)
		}
		body, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusOK)
	}))
	defer ts.Close()

	exp, err := NewOTelExporter(ts.URL, "listen-service")
	if err != nil {
		t.Fatal(err)
	}
	tp := exp.traceparent("task-1", "span-1")
	parts := strings.Split(tp, "-")
	if len(parts) != 4 || len(parts[1]) != 32 || len(parts[2]) != 16 || parts[0] != "00" {
		t.Fatalf("invalid traceparent %q", tp)
	}
	start := time.Now().Add(-30 * time.Millisecond)
	exp.ExportSpan(TraceEvent{
		Phase: "response", Tag: "info", TaskID: "task-1", SpanID: "span-1", ParentSpanID: "span-0",
		Status: "200", Method: "POST", Path: "/output/info", SourceService: "listen-service",
		TargetService: "info-service", Pod: "listen-service-1",
	}, start, time.Now())
	exp.Close()

	var doc struct {
		ResourceSpans []struct {
			Resource struct {
				Attributes []struct {
					Key   string `json:"key"`
					Value struct {
						StringValue string `json:"stringValue"`
					} `json:"value"`
				} `json:"attributes"`
			} `json:"resource"`
			ScopeSpans []struct {
				Spans []struct {
					TraceID      string `json:"traceId"`
					SpanID       string `json:"spanId"`
					ParentSpanID string `json:"parentSpanId"`
					Name         string `json:"name"`
					Status       struct {
						Code int `json:"code"`
					} `json:"status"`
				} `json:"spans"`
			} `json:"scopeSpans"`
		} `json:"resourceSpans"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("decode OTLP payload: %v (%s)", err, body)
	}
	if len(doc.ResourceSpans) != 1 || doc.ResourceSpans[0].Resource.Attributes[0].Value.StringValue != "listen-service" {
		t.Fatalf("unexpected resource: %s", body)
	}
	spans := doc.ResourceSpans[0].ScopeSpans[0].Spans
	if len(spans) != 1 || spans[0].Name != "/output/info" || spans[0].TraceID != parts[1] || spans[0].SpanID != parts[2] || spans[0].ParentSpanID == "" || spans[0].Status.Code != 1 {
		t.Fatalf("unexpected spans: %+v", spans)
	}
}
