// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func TestCronNextOccurrences(t *testing.T) {
	loc := time.UTC
	cases := []struct {
		name string
		cron string
		from time.Time
		want time.Time
	}{
		{
			name: "every five minutes",
			cron: "*/5 * * * *",
			from: time.Date(2026, 12, 27, 12, 2, 30, 0, loc),
			want: time.Date(2026, 12, 27, 12, 5, 0, 0, loc),
		},
		{
			name: "weekdays at nine skips weekend",
			cron: "0 9 * * mon-fri",
			from: time.Date(2026, 12, 25, 10, 0, 0, 0, loc), // Friday after 9am
			want: time.Date(2026, 12, 28, 9, 0, 0, 0, loc),  // Monday
		},
		{
			name: "monthly first at 08:30",
			cron: "30 8 1 * *",
			from: time.Date(2026, 12, 27, 9, 0, 0, 0, loc),
			want: time.Date(2027, 1, 1, 8, 30, 0, 0, loc),
		},
		{
			name: "sunday explicit",
			cron: "15 6 * * 7",
			from: time.Date(2026, 12, 27, 6, 16, 0, 0, loc),
			want: time.Date(2027, 1, 3, 6, 15, 0, 0, loc),
		},
	}
	for _, tc := range cases {
		got, err := parseCronNext(tc.cron, tc.from)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if !got.Equal(tc.want) {
			t.Errorf("%s: got %s want %s", tc.name, got, tc.want)
		}
	}
}

func TestCronRejectsInvalidExpressions(t *testing.T) {
	for _, expr := range []string{
		"", "* * * *", "* * * * * *", "60 * * * *", "* 24 * * *",
		"5-2 * * * *", "*/0 * * * *", "* * 0 * *", "* * * 13 *", "foo * * * *",
	} {
		if _, err := parseCron(expr); err == nil {
			t.Errorf("parseCron(%q) should fail", expr)
		}
	}
}

func TestNextScheduleRunEveryAndCron(t *testing.T) {
	now := time.Date(2026, 12, 27, 12, 0, 0, 0, time.UTC)
	every := &pgstore.Schedule{EveryMS: 15000}
	next, err := nextScheduleRun(every, now)
	if err != nil || !next.Equal(now.Add(15*time.Second)) {
		t.Fatalf("every next = %s err=%v", next, err)
	}
	cron := &pgstore.Schedule{Cron: "*/10 * * * *"}
	next, err = nextScheduleRun(cron, now.Add(30*time.Second))
	if err != nil || !next.Equal(now.Add(10*time.Minute)) {
		t.Fatalf("cron next = %s err=%v", next, err)
	}
}

func TestEnrichScheduledFlowBodyAddsSampleDefaults(t *testing.T) {
	body := map[string]any{"wait_timeout_ms": 5000}
	enrichScheduledFlowBody("info", body)
	if body["wait_timeout_ms"] != 5000 {
		t.Fatalf("manual schedule body = %v", body)
	}

	body = map[string]any{}
	enrichScheduledFlowBody("batch", body)
	if body["fanout_tag"] != "fanout-request" {
		t.Fatalf("batch schedule body = %v", body)
	}
	if items, _ := body["items"].([]map[string]any); len(items) != defaultBatchSize {
		t.Fatalf("batch default items = %v, want %d", body["items"], defaultBatchSize)
	}
	custom := []any{map[string]any{"sku": "ONLY"}}
	body = map[string]any{"items": custom}
	enrichScheduledFlowBody("batch", body)
	if len(body["items"].([]any)) != 1 {
		t.Fatalf("batch explicit items overwritten: %v", body)
	}
	body = map[string]any{"batch_size": float64(5)}
	enrichScheduledFlowBody("batch", body)
	if items, _ := body["items"].([]map[string]any); len(items) != 5 {
		t.Fatalf("batch batch_size=5 items = %v, want 5", body["items"])
	}

	body = map[string]any{}
	enrichScheduledFlowBody("resilience", body)
	if body["fanout_tag"] != "resilience-request" || body["retry_mode"] != "recover" {
		t.Fatalf("resilience schedule body = %v", body)
	}
	if items, _ := body["items"].([]map[string]any); len(items) != 3 {
		t.Fatalf("resilience recover items = %v, want 3", body["items"])
	}
	body = map[string]any{"retry_mode": "reject"}
	enrichScheduledFlowBody("resilience", body)
	if items, _ := body["items"].([]map[string]any); len(items) != 2 {
		t.Fatalf("resilience reject items = %v, want 2", body["items"])
	}

	body = map[string]any{}
	enrichScheduledFlowBody("timer", body)
	if body["timer_delay_ms"] != defaultTimerDelayMS {
		t.Fatalf("timer schedule body = %v", body)
	}
}
