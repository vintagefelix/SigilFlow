// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// OTelExporter exports hop spans to an OTLP/HTTP JSON endpoint (for example an
// OpenTelemetry Collector's otlphttp receiver at :4318). It maps SigilFlow's
// taskid / spanid / parent-spanid lineage into W3C trace/span IDs, so external
// traces join the same call chain without changing business services.
type OTelExporter struct {
	endpoint    string
	serviceName string
	client      *http.Client
	ch          chan map[string]any
	done        chan struct{}
	closeOnce   sync.Once
}

// NewOTelExporter creates an exporter for baseURL such as http://otel:4318.
func NewOTelExporter(baseURL, serviceName string) (*OTelExporter, error) {
	u, err := url.Parse(strings.TrimRight(baseURL, "/"))
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("invalid -otel URL %q", baseURL)
	}
	if serviceName == "" {
		serviceName = "sigilflow"
	}
	e := &OTelExporter{
		endpoint:    u.String() + "/v1/traces",
		serviceName: serviceName,
		client:      &http.Client{Timeout: 2 * time.Second},
		ch:          make(chan map[string]any, 256),
		done:        make(chan struct{}),
	}
	go e.run()
	return e, nil
}

func (e *OTelExporter) run() {
	defer close(e.done)
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	batch := make([]map[string]any, 0, 32)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		e.post(batch)
		batch = batch[:0]
	}
	for {
		select {
		case span, ok := <-e.ch:
			if !ok {
				flush()
				return
			}
			batch = append(batch, span)
			if len(batch) >= 32 {
				flush()
			}
		case <-ticker.C:
			flush()
		}
	}
}

func (e *OTelExporter) post(spans []map[string]any) {
	payload := map[string]any{
		"resourceSpans": []map[string]any{{
			"resource": map[string]any{
				"attributes": []map[string]any{{
					"key": "service.name", "value": map[string]any{"stringValue": e.serviceName},
				}},
			},
			"scopeSpans": []map[string]any{{
				"scope": map[string]any{"name": "sigilflow-flow-agent"},
				"spans": spans,
			}},
		}},
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return
	}
	resp, err := e.client.Post(e.endpoint, "application/json", bytes.NewReader(b))
	if err != nil {
		log.Printf("otlp export failed: %v", err)
		return
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		log.Printf("otlp export status %s", resp.Status)
	}
}

// Close drains queued spans before returning.
func (e *OTelExporter) Close() {
	if e == nil {
		return
	}
	e.closeOnce.Do(func() {
		close(e.ch)
		<-e.done
	})
}

func hexDigest(s string, n int) string {
	sum := sha256.Sum256([]byte(s))
	return hex.EncodeToString(sum[:n])
}

func randomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		return strings.Repeat("0", n*2)
	}
	return hex.EncodeToString(b)
}

func (e *OTelExporter) traceID(taskID string) string {
	if taskID == "" {
		return randomHex(16)
	}
	return hexDigest(taskID, 16)
}

func (e *OTelExporter) spanID(id string) string {
	if id == "" {
		return randomHex(8)
	}
	return hexDigest(id, 8)
}

// traceparent returns a W3C traceparent header derived from the flow lineage.
func (e *OTelExporter) traceparent(taskID, spanID string) string {
	if e == nil {
		return ""
	}
	return "00-" + e.traceID(taskID) + "-" + e.spanID(spanID) + "-01"
}

func (e *OTelExporter) inject(h http.Header, taskID, spanID string) {
	if e == nil || h.Get("traceparent") != "" {
		return
	}
	h.Set("traceparent", e.traceparent(taskID, spanID))
}

func attr(key, val string) map[string]any {
	return map[string]any{"key": key, "value": map[string]any{"stringValue": val}}
}

// ExportSpan converts one response-phase TraceEvent into an OTLP/HTTP span.
func (e *OTelExporter) ExportSpan(ev TraceEvent, start, end time.Time) {
	if e == nil {
		return
	}
	if start.IsZero() {
		start = end
	}
	status := 0
	if ev.Status != "" {
		fmt.Sscanf(ev.Status, "%d", &status)
	}
	code := 1 // STATUS_CODE_OK
	if status >= 400 || ev.Status == "0" {
		code = 2 // STATUS_CODE_ERROR
	}
	span := map[string]any{
		"traceId":           e.traceID(ev.TaskID),
		"spanId":            e.spanID(ev.SpanID),
		"name":              "/output/" + ev.Tag,
		"kind":              3, // SPAN_KIND_CLIENT
		"startTimeUnixNano": fmt.Sprintf("%d", start.UnixNano()),
		"endTimeUnixNano":   fmt.Sprintf("%d", end.UnixNano()),
		"attributes": []map[string]any{
			attr("sigilflow.tag", ev.Tag),
			attr("sigilflow.taskid", ev.TaskID),
			attr("sigilflow.source_service", ev.SourceService),
			attr("sigilflow.target_service", ev.TargetService),
			attr("sigilflow.pod", ev.Pod),
			attr("http.method", ev.Method),
			attr("http.target", ev.Path),
			attr("http.status_code", ev.Status),
		},
		"status": map[string]any{"code": code},
	}
	if ev.ParentSpanID != "" {
		span["parentSpanId"] = e.spanID(ev.ParentSpanID)
	}
	select {
	case e.ch <- span:
	default:
		log.Printf("otlp export queue full, dropping span taskid=%s spanid=%s", ev.TaskID, ev.SpanID)
	}
}
