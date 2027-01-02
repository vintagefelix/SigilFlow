// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// latencyBounds are the upper bounds (seconds) of the proxy latency histogram.
var latencyBounds = []float64{0.01, 0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10}

const maxMetricRoutes = 512

type routeMetric struct {
	total        uint64
	ok           uint64
	clientErr    uint64
	serverErr    uint64
	transportErr uint64
	latencySum   float64
	latencyCount uint64
	buckets      [9]uint64 // matches len(latencyBounds)
}

// ProxyMetrics holds the Prometheus counters and histogram of the pod-local
// /output/{tag} proxy. It complements the engine-level /metrics endpoint with
// per-Pod, per-tag/per-target network visibility.
type ProxyMetrics struct {
	mu              sync.Mutex
	routes          map[string]*routeMetric
	rateLimited     uint64
	routeMiss       uint64
	retries         uint64
	allUnhealthy    uint64
	collectorErrors uint64
	sinkErrors      uint64
	recordErrors    uint64
	decisions       map[string]uint64 // key: tag \x00 chosen \x00 source
	fallbacks       map[string]uint64 // key: tag
}

func NewProxyMetrics() *ProxyMetrics {
	return &ProxyMetrics{
		routes:    make(map[string]*routeMetric),
		decisions: make(map[string]uint64),
		fallbacks: make(map[string]uint64),
	}
}

// IncSelectorDecision records one accepted dispatch decision.
func (m *ProxyMetrics) IncSelectorDecision(tag, chosen, source string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.decisions == nil {
		m.decisions = map[string]uint64{}
	}
	m.decisions[tag+"\x00"+chosen+"\x00"+source]++
	m.mu.Unlock()
}

// IncSelectorFallback records a decision that was rejected or unavailable.
func (m *ProxyMetrics) IncSelectorFallback(tag string) {
	if m == nil {
		return
	}
	m.mu.Lock()
	if m.fallbacks == nil {
		m.fallbacks = map[string]uint64{}
	}
	m.fallbacks[tag]++
	m.mu.Unlock()
}

func (m *ProxyMetrics) route(tag, target string) *routeMetric {
	key := tag + "\x00" + target
	r := m.routes[key]
	if r == nil {
		if len(m.routes) >= maxMetricRoutes {
			return nil
		}
		r = &routeMetric{}
		m.routes[key] = r
	}
	return r
}

// Observe records one upstream attempt for tag/target.
func (m *ProxyMetrics) Observe(tag, target string, status int, dur time.Duration, transportErr bool) {
	if m == nil {
		return
	}
	secs := dur.Seconds()
	m.mu.Lock()
	defer m.mu.Unlock()
	r := m.route(tag, target)
	if r == nil {
		return
	}
	r.total++
	r.latencySum += secs
	r.latencyCount++
	for i, bound := range latencyBounds {
		if secs <= bound {
			r.buckets[i]++
		}
	}
	switch {
	case transportErr:
		r.transportErr++
	case status >= 500:
		r.serverErr++
	case status >= 400:
		r.clientErr++
	default:
		r.ok++
	}
}

func (m *ProxyMetrics) IncRateLimited()     { m.inc(&m.rateLimited) }
func (m *ProxyMetrics) IncRouteMiss()       { m.inc(&m.routeMiss) }
func (m *ProxyMetrics) IncRetries()         { m.inc(&m.retries) }
func (m *ProxyMetrics) IncAllUnhealthy()    { m.inc(&m.allUnhealthy) }
func (m *ProxyMetrics) IncCollectorErrors() { m.inc(&m.collectorErrors) }
func (m *ProxyMetrics) IncSinkErrors()      { m.inc(&m.sinkErrors) }
func (m *ProxyMetrics) IncRecordErrors()    { m.inc(&m.recordErrors) }

func (m *ProxyMetrics) inc(c *uint64) {
	if m == nil {
		return
	}
	m.mu.Lock()
	*c++
	m.mu.Unlock()
}

func promLabel(s string) string {
	s = strings.ReplaceAll(s, `\`, `\\`)
	s = strings.ReplaceAll(s, `"`, `\"`)
	return strings.ReplaceAll(s, "\n", `\n`)
}

// Prometheus renders the proxy metrics in Prometheus text exposition format.
func (m *ProxyMetrics) Prometheus() string {
	if m == nil {
		return ""
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	var b strings.Builder
	b.WriteString("# HELP sigilflow_proxy_requests_total Upstream /output attempts by tag and target.\n")
	b.WriteString("# TYPE sigilflow_proxy_requests_total counter\n")
	b.WriteString("# HELP sigilflow_proxy_ok_total Successful (<400) upstream responses.\n")
	b.WriteString("# TYPE sigilflow_proxy_ok_total counter\n")
	b.WriteString("# HELP sigilflow_proxy_client_errors_total 4xx upstream responses.\n")
	b.WriteString("# TYPE sigilflow_proxy_client_errors_total counter\n")
	b.WriteString("# HELP sigilflow_proxy_server_errors_total 5xx upstream responses.\n")
	b.WriteString("# TYPE sigilflow_proxy_server_errors_total counter\n")
	b.WriteString("# HELP sigilflow_proxy_transport_errors_total Upstream transport errors.\n")
	b.WriteString("# TYPE sigilflow_proxy_transport_errors_total counter\n")
	b.WriteString("# HELP sigilflow_proxy_duration_seconds Upstream attempt latency.\n")
	b.WriteString("# TYPE sigilflow_proxy_duration_seconds histogram\n")

	for key, r := range m.routes {
		tag, target, _ := strings.Cut(key, "\x00")
		labels := fmt.Sprintf(`tag="%s",target="%s"`, promLabel(tag), promLabel(target))
		fmt.Fprintf(&b, "sigilflow_proxy_requests_total{%s} %d\n", labels, r.total)
		fmt.Fprintf(&b, "sigilflow_proxy_ok_total{%s} %d\n", labels, r.ok)
		fmt.Fprintf(&b, "sigilflow_proxy_client_errors_total{%s} %d\n", labels, r.clientErr)
		fmt.Fprintf(&b, "sigilflow_proxy_server_errors_total{%s} %d\n", labels, r.serverErr)
		fmt.Fprintf(&b, "sigilflow_proxy_transport_errors_total{%s} %d\n", labels, r.transportErr)
		cum := uint64(0)
		for i, bound := range latencyBounds {
			cum += r.buckets[i]
			fmt.Fprintf(&b, "sigilflow_proxy_duration_seconds_bucket{%s,le=%q} %d\n", labels, strconv.FormatFloat(bound, 'g', -1, 64), cum)
		}
		fmt.Fprintf(&b, "sigilflow_proxy_duration_seconds_bucket{%s,le=\"+Inf\"} %d\n", labels, r.latencyCount)
		fmt.Fprintf(&b, "sigilflow_proxy_duration_seconds_sum{%s} %.6f\n", labels, r.latencySum)
		fmt.Fprintf(&b, "sigilflow_proxy_duration_seconds_count{%s} %d\n", labels, r.latencyCount)
	}

	counters := []struct {
		name, help string
		val        uint64
	}{
		{"sigilflow_proxy_rate_limited_total", "Requests shed by the per-Pod overload gate.", m.rateLimited},
		{"sigilflow_proxy_route_miss_total", "Unknown tags or unmatched route conditions.", m.routeMiss},
		{"sigilflow_proxy_retries_total", "Upstream retry attempts.", m.retries},
		{"sigilflow_proxy_all_unhealthy_total", "Requests served by fail-open backup when all targets were unhealthy.", m.allUnhealthy},
		{"sigilflow_proxy_trace_report_errors_total", "Failed localhost trace-event reports.", m.collectorErrors},
		{"sigilflow_proxy_sink_errors_total", "Failed Kafka/MQ trace publishes.", m.sinkErrors},
		{"sigilflow_proxy_record_errors_total", "Failed PostgreSQL durable work-log writes.", m.recordErrors},
	}
	for _, c := range counters {
		fmt.Fprintf(&b, "# HELP %s %s\n# TYPE %s counter\n%s %d\n", c.name, c.help, c.name, c.name, c.val)
	}
	b.WriteString("# HELP sigilflow_selector_decisions_total Analysis-driven dispatch decisions by tag, capability and source.\n")
	b.WriteString("# TYPE sigilflow_selector_decisions_total counter\n")
	decKeys := make([]string, 0, len(m.decisions))
	for k := range m.decisions {
		decKeys = append(decKeys, k)
	}
	sort.Strings(decKeys)
	for _, k := range decKeys {
		parts := strings.SplitN(k, "\x00", 3)
		if len(parts) != 3 {
			continue
		}
		fmt.Fprintf(&b, "sigilflow_selector_decisions_total{tag=%q,capability=%q,source=%q} %d\n",
			promLabel(parts[0]), promLabel(parts[1]), promLabel(parts[2]), m.decisions[k])
	}
	b.WriteString("# HELP sigilflow_selector_fallbacks_total Dispatch decisions rejected or unavailable, served by the deterministic selector.\n")
	b.WriteString("# TYPE sigilflow_selector_fallbacks_total counter\n")
	fbKeys := make([]string, 0, len(m.fallbacks))
	for k := range m.fallbacks {
		fbKeys = append(fbKeys, k)
	}
	sort.Strings(fbKeys)
	for _, k := range fbKeys {
		fmt.Fprintf(&b, "sigilflow_selector_fallbacks_total{tag=%q} %d\n", promLabel(k), m.fallbacks[k])
	}
	return b.String()
}
