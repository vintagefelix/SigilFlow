// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"encoding/json"
	"os"
	"testing"
	"time"
)

func TestParseSLATargets(t *testing.T) {
	structured := ParseSLATargets(json.RawMessage(`{"default":{"target_ms":4000,"percentile":0.9},"flows":{"flow-a":{"target_ms":8000}}}`))
	if structured.Default.TargetMS != 4000 || structured.Flows["flow-a"].TargetMS != 8000 {
		t.Fatalf("structured targets = %+v", structured)
	}
	flat := ParseSLATargets(json.RawMessage(`{"default":{"target_ms":3000},"flow-b":{"target_ms":7000,"percentile":0.99}}`))
	if flat.Default.TargetMS != 3000 || flat.Flows["flow-b"].Percentile != 0.99 {
		t.Fatalf("flat targets = %+v", flat)
	}
	if got := ParseSLATargets(nil); got.Default.TargetMS != 0 {
		t.Fatalf("nil targets = %+v", got)
	}
}

func TestPercentileOf(t *testing.T) {
	d := []float64{100, 200, 300, 400}
	if got := percentileOf(d, 0.5); got != 250 {
		t.Fatalf("p50 = %v, want 250", got)
	}
	if got := percentileOf(d, 0.95); got < 384 || got > 400 {
		t.Fatalf("p95 = %v, want near 400", got)
	}
	if got := percentileOf(nil, 0.95); got != 0 {
		t.Fatalf("empty percentile = %v", got)
	}
}

func TestGetSLASummary(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL SLA test")
	}
	st, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	now := time.Now().UTC()
	ids := []string{"sla-probe-1", "sla-probe-2", "sla-probe-3"}
	for i, id := range ids {
		_, err := st.db.ExecContext(ctx,
			`INSERT INTO workflow_executions (workflow_id, status, flow_type, flow_id, started_at, closed_at)
			 VALUES ($1,'completed','info','sla-probe', $2, $3)
			 ON CONFLICT (workflow_id) DO UPDATE SET status=EXCLUDED.status, flow_id=EXCLUDED.flow_id, started_at=EXCLUDED.started_at, closed_at=EXCLUDED.closed_at`,
			id, now.Add(-30*time.Minute), now.Add(-30*time.Minute+time.Duration(i+1)*2*time.Second))
		if err != nil {
			t.Fatal(err)
		}
	}
	defer func() {
		_, _ = st.db.ExecContext(ctx, `DELETE FROM workflow_executions WHERE workflow_id = ANY($1)`, ids)
	}()

	targets := SLATargets{Default: SLATarget{TargetMS: 5000, Percentile: 0.95}, Flows: map[string]SLATarget{}}
	sum, err := st.GetSLASummary(ctx, time.Hour, targets, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	var row *SLARow
	for i := range sum.Flows {
		if sum.Flows[i].FlowID == "sla-probe" {
			row = &sum.Flows[i]
		}
	}
	if row == nil || row.Total != 3 || row.Completed != 3 {
		t.Fatalf("SLA row not found: %+v", sum.Flows)
	}
	if row.P50MS != 4000 || row.P95MS != 5800 || row.P99MS != 5960 {
		t.Fatalf("unexpected percentiles: p50=%v p95=%v p99=%v", row.P50MS, row.P95MS, row.P99MS)
	}
	if row.Compliant || row.AttainedPct < 66 || row.AttainedPct > 67 {
		t.Fatalf("expected non-compliant row with 66.7%% attainment: %+v", row)
	}
	if len(sum.Slow) < 3 || sum.Slow[0].DurationMS != 6000 {
		t.Fatalf("unexpected slow list: %+v", sum.Slow)
	}
	// Relaxed target flips compliance; tight target keeps it non-compliant.
	for _, tc := range []struct {
		target    float64
		compliant bool
	}{
		{6000, true},
		{1000, false},
	} {
		targets.Flows["sla-probe"] = SLATarget{TargetMS: tc.target, Percentile: 0.95}
		sum, err = st.GetSLASummary(ctx, time.Hour, targets, "", 10)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range sum.Flows {
			if r.FlowID == "sla-probe" && r.Compliant != tc.compliant {
				t.Fatalf("target %v: compliant=%v, want %v", tc.target, r.Compliant, tc.compliant)
			}
		}
	}
}
