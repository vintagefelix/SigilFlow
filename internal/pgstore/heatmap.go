// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"sort"
	"strings"
	"time"
)

// TagHeat is the observed execution heat for one output tag.
type TagHeat struct {
	Tag      string   `json:"tag"`
	Calls    int      `json:"calls"`
	Errors   int      `json:"errors"`
	ErrorPct float64  `json:"error_pct"`
	AvgMS    float64  `json:"avg_ms"`
	P95MS    float64  `json:"p95_ms"`
	Sources  []string `json:"sources,omitempty"`
	Targets  []string `json:"targets,omitempty"`
}

// DriftItem reports a mismatch between the declared catalog/routes and observed calls.
type DriftItem struct {
	Type     string `json:"type"`
	Tag      string `json:"tag"`
	Severity string `json:"severity"`
	Detail   string `json:"detail"`
}

// HeatmapSummary combines tag heat with catalog/route drift detection.
type HeatmapSummary struct {
	WindowHours int        `json:"window_hours"`
	Tags        []TagHeat  `json:"tags"`
	Drift       []DriftItem `json:"drift"`
	Declared    []string   `json:"declared"`
	Routed      []string   `json:"routed"`
}

type tagHeatAgg struct {
	heat      TagHeat
	durations []float64
	sources   map[string]bool
	targets   map[string]bool
}

// GetTagHeatmap aggregates per-tag call volume, latency and error rate from the
// durable flow_calls work log over the requested window.
func (s *Store) GetTagHeatmap(ctx context.Context, window time.Duration) ([]TagHeat, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if window <= 0 {
		window = 24 * time.Hour
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT tag, source_service, target_service, http_status, status, created_at, completed_at
		 FROM flow_calls WHERE created_at >= now() - ($1 * interval '1 second')
		 ORDER BY created_at DESC LIMIT 50000`, window.Seconds())
	if err != nil {
		return nil, err
	}
	agg := map[string]*tagHeatAgg{}
	for rows.Next() {
		var tag, source, target, httpStatus, status string
		var created time.Time
		var completed *time.Time
		if err := rows.Scan(&tag, &source, &target, &httpStatus, &status, &created, &completed); err != nil {
			rows.Close()
			return nil, err
		}
		if tag == "" {
			continue
		}
		a := agg[tag]
		if a == nil {
			a = &tagHeatAgg{
				heat:    TagHeat{Tag: tag},
				sources: map[string]bool{},
				targets: map[string]bool{},
			}
			agg[tag] = a
		}
		a.heat.Calls++
		if strings.HasPrefix(httpStatus, "4") || strings.HasPrefix(httpStatus, "5") || status == "failed" {
			a.heat.Errors++
		}
		if source != "" {
			a.sources[source] = true
		}
		if target != "" {
			a.targets[target] = true
		}
		if completed != nil {
			dur := completed.Sub(created).Seconds() * 1000
			if dur < 0 {
				dur = 0
			}
			a.durations = append(a.durations, dur)
		}
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return nil, err
	}
	rows.Close()

	out := make([]TagHeat, 0, len(agg))
	for _, a := range agg {
		a.heat.ErrorPct = float64(a.heat.Errors) / float64(a.heat.Calls) * 100
		if len(a.durations) > 0 {
			sort.Float64s(a.durations)
			sum := 0.0
			for _, d := range a.durations {
				sum += d
			}
			a.heat.AvgMS = sum / float64(len(a.durations))
			a.heat.P95MS = percentileOf(a.durations, 0.95)
		}
		for k := range a.sources {
			a.heat.Sources = append(a.heat.Sources, k)
		}
		sort.Strings(a.heat.Sources)
		for k := range a.targets {
			a.heat.Targets = append(a.heat.Targets, k)
		}
		sort.Strings(a.heat.Targets)
		out = append(out, a.heat)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Calls != out[j].Calls {
			return out[i].Calls > out[j].Calls
		}
		return out[i].Tag < out[j].Tag
	})
	return out, nil
}

// ComputeDrift compares declared catalog tags, active routes and observed tag heat.
func ComputeDrift(declared, routed []string, heat []TagHeat) []DriftItem {
	declaredSet := map[string]bool{}
	for _, t := range declared {
		declaredSet[t] = true
	}
	routedSet := map[string]bool{}
	for _, t := range routed {
		routedSet[t] = true
	}
	observed := map[string]bool{}
	for _, h := range heat {
		if h.Calls > 0 {
			observed[h.Tag] = true
		}
	}
	tags := make([]string, 0, len(declaredSet)+len(observed))
	seen := map[string]bool{}
	for t := range declaredSet {
		seen[t] = true
		tags = append(tags, t)
	}
	for t := range observed {
		if !seen[t] {
			seen[t] = true
			tags = append(tags, t)
		}
	}
	sort.Strings(tags)
	drift := []DriftItem{}
	for _, t := range tags {
		switch {
		case observed[t] && !declaredSet[t]:
			drift = append(drift, DriftItem{
				Type: "undeclared_tag", Tag: t, Severity: "warn",
				Detail: "observed in flow_calls but not declared in catalog-k8s",
			})
		case declaredSet[t] && !routedSet[t]:
			drift = append(drift, DriftItem{
				Type: "unrouted_tag", Tag: t, Severity: "warn",
				Detail: "declared in catalog-k8s but has no active route in routes-k8s",
			})
		case declaredSet[t] && !observed[t]:
			drift = append(drift, DriftItem{
				Type: "unused_edge", Tag: t, Severity: "info",
				Detail: "declared and routed but no calls in this window",
			})
		}
	}
	return drift
}
