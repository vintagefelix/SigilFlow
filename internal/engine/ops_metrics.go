// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

var metricBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10}

type durationHistogram struct {
	buckets []uint64
	count   uint64
	sum     float64
}

func newDurationHistogram() *durationHistogram {
	return &durationHistogram{buckets: make([]uint64, len(metricBuckets))}
}

func (h *durationHistogram) observe(d time.Duration) {
	secs := d.Seconds()
	if secs < 0 {
		secs = 0
	}
	h.count++
	h.sum += secs
	for i, bound := range metricBuckets {
		if secs <= bound {
			h.buckets[i]++
		}
	}
}

func (h *durationHistogram) snapshot() ([]uint64, uint64, float64) {
	b := make([]uint64, len(h.buckets))
	copy(b, h.buckets)
	return b, h.count, h.sum
}

func (h *durationHistogram) writePrometheus(b *strings.Builder, name, help string) {
	buckets, count, sum := h.snapshot()
	fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s histogram\n", name, help, name)
	for i, bound := range metricBuckets {
		fmt.Fprintf(b, "%s_bucket{le=%q} %d\n", name, fmt.Sprintf("%g", bound), buckets[i])
	}
	fmt.Fprintf(b, "%s_bucket{le=\"+Inf\"} %d\n", name, count)
	fmt.Fprintf(b, "%s_sum %.6f\n%s_count %d\n", name, sum, name, count)
}

func (h *durationHistogram) percentile(q float64) float64 {
	buckets, count, _ := h.snapshot()
	if count == 0 {
		return 0
	}
	target := uint64(float64(count) * q)
	if target < 1 {
		target = 1
	}
	var prev float64
	for i, bound := range metricBuckets {
		if buckets[i] >= target {
			if i == 0 {
				return bound
			}
			return (prev + bound) / 2
		}
		prev = bound
	}
	return metricBuckets[len(metricBuckets)-1]
}

// OpsMetrics holds process-local latency histograms and event counters that
// complement the PostgreSQL-backed gauges on /metrics.
type OpsMetrics struct {
	mu                 sync.Mutex
	decisionDuration   *durationHistogram
	dispatchDuration   *durationHistogram
	decisionFailures   uint64
	dispatchFailures   uint64
	decisionRedrives   uint64
	workflowResets     uint64
	cancelSignalsSeen  uint64
}

func newOpsMetrics() *OpsMetrics {
	return &OpsMetrics{
		decisionDuration: newDurationHistogram(),
		dispatchDuration: newDurationHistogram(),
	}
}

func (m *OpsMetrics) observeDecision(d time.Duration, failed bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.decisionDuration.observe(d)
	if failed {
		m.decisionFailures++
	}
}

func (m *OpsMetrics) observeDispatch(d time.Duration, failed bool) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.dispatchDuration.observe(d)
	if failed {
		m.dispatchFailures++
	}
}

func (m *OpsMetrics) incRedrive() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.decisionRedrives++
	m.mu.Unlock()
}

func (m *OpsMetrics) incReset() {
	if m == nil {
		return
	}
	m.mu.Lock()
	m.workflowResets++
	m.mu.Unlock()
}

func (m *OpsMetrics) addCancelSignals(n int) {
	if m == nil || n <= 0 {
		return
	}
	m.mu.Lock()
	m.cancelSignalsSeen += uint64(n)
	m.mu.Unlock()
}

type opsMetricsSnapshot struct {
	DecisionP50       float64 `json:"decision_p50_seconds"`
	DecisionP95       float64 `json:"decision_p95_seconds"`
	DecisionCount     uint64  `json:"decision_count"`
	DecisionFailures  uint64  `json:"decision_failures_total"`
	DispatchP50       float64 `json:"dispatch_p50_seconds"`
	DispatchP95       float64 `json:"dispatch_p95_seconds"`
	DispatchCount     uint64  `json:"dispatch_count"`
	DispatchFailures  uint64  `json:"dispatch_failures_total"`
	DecisionRedrives  uint64  `json:"decision_redrives_total"`
	WorkflowResets    uint64  `json:"workflow_resets_total"`
	CancelSignalsSeen uint64  `json:"cancel_signals_seen"`
}

func (m *OpsMetrics) snapshot() opsMetricsSnapshot {
	if m == nil {
		return opsMetricsSnapshot{}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	_, dc, _ := m.decisionDuration.snapshot()
	_, sc, _ := m.dispatchDuration.snapshot()
	return opsMetricsSnapshot{
		DecisionP50:       m.decisionDuration.percentile(0.5),
		DecisionP95:       m.decisionDuration.percentile(0.95),
		DecisionCount:     dc,
		DecisionFailures:  m.decisionFailures,
		DispatchP50:       m.dispatchDuration.percentile(0.5),
		DispatchP95:       m.dispatchDuration.percentile(0.95),
		DispatchCount:     sc,
		DispatchFailures:  m.dispatchFailures,
		DecisionRedrives:  m.decisionRedrives,
		WorkflowResets:    m.workflowResets,
		CancelSignalsSeen: m.cancelSignalsSeen,
	}
}

func (m *OpsMetrics) writePrometheus(b *strings.Builder) {
	if m == nil {
		return
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	m.decisionDuration.writePrometheus(b, "sigilflow_decision_duration_seconds", "Decision inbox processing latency.")
	m.dispatchDuration.writePrometheus(b, "sigilflow_dispatch_duration_seconds", "flow-agent dispatch attempt latency.")
	fmt.Fprintf(b, "# TYPE sigilflow_decision_failures_total counter\nsigilflow_decision_failures_total %d\n", m.decisionFailures)
	fmt.Fprintf(b, "# TYPE sigilflow_dispatch_failures_total counter\nsigilflow_dispatch_failures_total %d\n", m.dispatchFailures)
	fmt.Fprintf(b, "# TYPE sigilflow_decision_redrives_total counter\nsigilflow_decision_redrives_total %d\n", m.decisionRedrives)
	fmt.Fprintf(b, "# TYPE sigilflow_workflow_resets_total counter\nsigilflow_workflow_resets_total %d\n", m.workflowResets)
	fmt.Fprintf(b, "# TYPE sigilflow_cancel_signals_seen_total counter\nsigilflow_cancel_signals_seen_total %d\n", m.cancelSignalsSeen)
}

// promSummary compiles the PostgreSQL gauge block shared by /metrics and the
// ops JSON summary so both views stay in sync.
func promSummary(c *pgstore.ReliabilityCounts, uptime time.Duration) string {
	var b strings.Builder
	b.WriteString("# HELP sigilflow_up 1 when the engine is running.\n# TYPE sigilflow_up gauge\nsigilflow_up 1\n")
	b.WriteString("# HELP sigilflow_engine_uptime_seconds Seconds since engine start.\n# TYPE sigilflow_engine_uptime_seconds gauge\n")
	fmt.Fprintf(&b, "sigilflow_engine_uptime_seconds %.2f\n", uptime.Seconds())
	b.WriteString("# HELP sigilflow_workflow_executions Number of workflow executions by status and flow type.\n# TYPE sigilflow_workflow_executions gauge\n")
	for status, n := range c.ExecutionsByStatus {
		fmt.Fprintf(&b, "sigilflow_workflow_executions{status=%q} %d\n", status, n)
	}
	for flow, n := range c.ExecutionsByFlow {
		if flow != "" {
			fmt.Fprintf(&b, "sigilflow_executions_by_flow{flow_type=%q} %d\n", flow, n)
		}
	}
	b.WriteString("# HELP sigilflow_queue_depth Pending durable items by queue.\n# TYPE sigilflow_queue_depth gauge\n")
	fmt.Fprintf(&b, "sigilflow_queue_depth{queue=%q} %d\n", "decision_inbox", c.DecisionsPending)
	fmt.Fprintf(&b, "sigilflow_queue_depth{queue=%q} %d\n", "decision_dead_letter", c.DecisionsDead)
	fmt.Fprintf(&b, "sigilflow_queue_depth{queue=%q} %d\n", "dispatch_outbox", c.DispatchesPending)
	fmt.Fprintf(&b, "sigilflow_queue_depth{queue=%q} %d\n", "activity_tasks", c.ActivitiesPending)
	fmt.Fprintf(&b, "sigilflow_schedules_paused %d\n", c.SchedulesPaused)
	return b.String()
}
