// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"os"
	"testing"
	"time"
)

func TestComputeDrift(t *testing.T) {
	declared := []string{"info", "timer-request", "unused"}
	routed := []string{"info", "timer-request", "unused"}
	heat := []TagHeat{{Tag: "info", Calls: 5}, {Tag: "ghost", Calls: 2}}
	drift := ComputeDrift(declared, routed, heat)
	byType := map[string]string{}
	for _, d := range drift {
		byType[d.Type] = d.Tag
	}
	if byType["undeclared_tag"] != "ghost" || byType["unused_edge"] != "unused" {
		t.Fatalf("unexpected drift: %+v", drift)
	}
	if _, ok := byType["unrouted_tag"]; ok {
		t.Fatalf("unexpected unrouted_tag: %+v", drift)
	}
	drift = ComputeDrift(declared, []string{"info"}, heat)
	found := false
	for _, d := range drift {
		if d.Type == "unrouted_tag" && d.Tag == "timer-request" {
			found = true
		}
	}
	if !found {
		t.Fatalf("expected unrouted_tag for timer-request: %+v", drift)
	}
}

func TestGetTagHeatmap(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL heatmap test")
	}
	st, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	task := "heat-probe-1"
	created := time.Now().UTC().Add(-10 * time.Minute)
	_, _ = st.db.ExecContext(ctx, `DELETE FROM flow_calls WHERE taskid = $1`, task)
	_, err = st.db.ExecContext(ctx,
		`INSERT INTO flow_calls (taskid, spanid, tag, source_service, target_service, http_status, status, phase, created_at, completed_at)
		 VALUES ($1,'heat-span-1','heat-probe-tag','svc-a','svc-b','200','completed','response',$2,$3)`,
		task, created, created.Add(1500*time.Millisecond))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = st.db.ExecContext(ctx, `DELETE FROM flow_calls WHERE taskid = $1`, task) }()
	heat, err := st.GetTagHeatmap(ctx, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	var found *TagHeat
	for i := range heat {
		if heat[i].Tag == "heat-probe-tag" {
			found = &heat[i]
		}
	}
	if found == nil || found.Calls < 1 || found.Errors != 0 || found.P95MS < 1400 || found.P95MS > 1600 {
		t.Fatalf("unexpected heat for probe tag: %+v", found)
	}
	if len(found.Sources) != 1 || found.Sources[0] != "svc-a" {
		t.Fatalf("unexpected sources: %+v", found.Sources)
	}
}
