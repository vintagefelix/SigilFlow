// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"encoding/json"
	"sort"
	"strings"
	"time"
)

// SLATarget defines the latency objective for one flow (or the default).
// A flow complies when its percentile latency is within TargetMS.
type SLATarget struct {
	TargetMS   float64 `json:"target_ms"`
	Percentile float64 `json:"percentile"`
}

// SLATargets holds the configured objectives loaded from config center key
// "sla-targets". Both {"default":...,"flows":{...}} and flat flow maps are
// accepted by ParseSLATargets.
type SLATargets struct {
	Default SLATarget            `json:"default"`
	Flows   map[string]SLATarget `json:"flows"`
}

// SLARow is the aggregated timeliness view for one flow.
type SLARow struct {
	FlowID      string  `json:"flow_id"`
	Total       int     `json:"total"`
	Completed   int     `json:"completed"`
	Failed      int     `json:"failed"`
	Cancelled   int     `json:"cancelled"`
	Running     int     `json:"running"`
	P50MS       float64 `json:"p50_ms"`
	P95MS       float64 `json:"p95_ms"`
	P99MS       float64 `json:"p99_ms"`
	MaxMS       float64 `json:"max_ms"`
	TargetMS    float64 `json:"target_ms"`
	Percentile  float64 `json:"percentile"`
	AttainedPct float64 `json:"attained_pct"`
	Compliant   bool    `json:"compliant"`
}

// SlowExecution is one closed execution in the slowest list.
type SlowExecution struct {
	WorkflowID string    `json:"workflow_id"`
	FlowID     string    `json:"flow_id"`
	Status     string    `json:"status"`
	DurationMS float64   `json:"duration_ms"`
	StartedAt  time.Time `json:"started_at"`
	ClosedAt   time.Time `json:"closed_at"`
}

// SLASummary is the response of the flow-level SLA endpoint.
type SLASummary struct {
	WindowHours int             `json:"window_hours"`
	Flows       []SLARow        `json:"flows"`
	Slow        []SlowExecution `json:"slow"`
	Targets     SLATargets      `json:"targets"`
}

const (
	DefaultSLATargetMS   = 5000
	DefaultSLAPercentile = 0.95
)

// ParseSLATargets decodes the sla-targets config center entry.
func ParseSLATargets(raw json.RawMessage) SLATargets {
	out := SLATargets{Flows: map[string]SLATarget{}}
	if len(raw) == 0 {
		return out
	}
	var structured struct {
		Default SLATarget            `json:"default"`
		Flows   map[string]SLATarget `json:"flows"`
	}
	if err := json.Unmarshal(raw, &structured); err == nil {
		out.Default = structured.Default
		for k, v := range structured.Flows {
			out.Flows[k] = v
		}
		if len(structured.Flows) > 0 {
			return out
		}
	}
	var flat map[string]SLATarget
	if err := json.Unmarshal(raw, &flat); err == nil {
		for k, v := range flat {
			if strings.EqualFold(k, "default") {
				if out.Default.TargetMS <= 0 {
					out.Default = v
				}
			} else {
				out.Flows[k] = v
			}
		}
	}
	return out
}

func (t SLATarget) normalized() (float64, float64) {
	ms := t.TargetMS
	if ms <= 0 {
		ms = DefaultSLATargetMS
	}
	p := t.Percentile
	if p <= 0 || p > 1 {
		p = DefaultSLAPercentile
	}
	return ms, p
}

// GetSLASummary aggregates end-to-end execution latency from the authoritative
// workflow_executions table (started_at -> closed_at), grouped by flow.
func (s *Store) GetSLASummary(ctx context.Context, window time.Duration, targets SLATargets, tenant string, slowLimit int) (*SLASummary, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if window <= 0 {
		window = 24 * time.Hour
	}
	if slowLimit <= 0 {
		slowLimit = 10
	}
	q := `SELECT workflow_id, COALESCE(NULLIF(flow_id,''), flow_type), status, started_at, closed_at
	      FROM workflow_executions WHERE started_at >= now() - ($1 * interval '1 second')`
	args := []any{window.Seconds()}
	if tenant != "" {
		q += ` AND tenant_id = $2`
		args = append(args, tenant)
	}
	q += ` ORDER BY started_at DESC LIMIT 50000`
	rows, err := s.db.QueryContext(ctx, q, args...)
	if err != nil {
		return nil, err
	}
	type flowAgg struct {
		row       SLARow
		durations []float64
	}
	agg := map[string]*flowAgg{}
	var slow []SlowExecution
	for rows.Next() {
		var id, flow, status string
		var started time.Time
		var closed *time.Time
		if err := rows.Scan(&id, &flow, &status, &started, &closed); err != nil {
			rows.Close()
			return nil, err
		}
		if flow == "" {
			flow = "(unknown)"
		}
		a := agg[flow]
		if a == nil {
			a = &flowAgg{}
			agg[flow] = a
		}
		a.row.FlowID = flow
		a.row.Total++
		switch status {
		case "completed":
			a.row.Completed++
		case "failed", "timed_out":
			a.row.Failed++
		case "cancelled":
			a.row.Cancelled++
		default:
			a.row.Running++
		}
		if closed == nil {
			continue
		}
		dur := closed.Sub(started).Seconds() * 1000
		if dur < 0 {
			dur = 0
		}
		a.durations = append(a.durations, dur)
		slow = append(slow, SlowExecution{
			WorkflowID: id, FlowID: flow, Status: status,
			DurationMS: dur, StartedAt: started, ClosedAt: *closed,
		})
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	rows.Close()

	summary := &SLASummary{
		WindowHours: int(window.Hours()),
		Flows:       make([]SLARow, 0, len(agg)),
		Targets:     targets,
	}
	for _, a := range agg {
		d := a.durations
		sort.Float64s(d)
		target, percentile := targets.Flows[a.row.FlowID].normalized()
		if t, ok := targets.Flows[a.row.FlowID]; !ok || t.TargetMS <= 0 {
			target, percentile = targets.Default.normalized()
		}
		a.row.TargetMS = target
		a.row.Percentile = percentile
		if len(d) > 0 {
			a.row.P50MS = percentileOf(d, 0.5)
			a.row.P95MS = percentileOf(d, 0.95)
			a.row.P99MS = percentileOf(d, 0.99)
			a.row.MaxMS = d[len(d)-1]
			attained := 0
			for _, v := range d {
				if v <= target {
					attained++
				}
			}
			a.row.AttainedPct = float64(attained) / float64(len(d)) * 100
			a.row.Compliant = percentileOf(d, percentile) <= target
		}
		summary.Flows = append(summary.Flows, a.row)
	}
	sort.Slice(summary.Flows, func(i, j int) bool {
		if summary.Flows[i].Total != summary.Flows[j].Total {
			return summary.Flows[i].Total > summary.Flows[j].Total
		}
		return summary.Flows[i].FlowID < summary.Flows[j].FlowID
	})
	sort.Slice(slow, func(i, j int) bool { return slow[i].DurationMS > slow[j].DurationMS })
	if len(slow) > slowLimit {
		slow = slow[:slowLimit]
	}
	summary.Slow = slow
	return summary, nil
}

func percentileOf(sorted []float64, q float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n == 1 {
		return sorted[0]
	}
	pos := q * float64(n-1)
	lo := int(pos)
	hi := lo + 1
	if hi >= n {
		return sorted[n-1]
	}
	frac := pos - float64(lo)
	return sorted[lo] + (sorted[hi]-sorted[lo])*frac
}
