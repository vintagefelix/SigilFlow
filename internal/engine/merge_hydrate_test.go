// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"sort"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

type fakeCallRows struct {
	rows map[string][]*pgstore.Row
}

func (f fakeCallRows) AllTaskIDs(_ context.Context, _ int) ([]string, error) {
	out := make([]string, 0, len(f.rows))
	for id := range f.rows {
		out = append(out, id)
	}
	sort.Strings(out)
	return out, nil
}

// TaskIDsSince mirrors the PostgreSQL keyset query: distinct task ids whose
// newest row is strictly after (at, id), ascending by (last_at, taskid).
func (f fakeCallRows) TaskIDsSince(_ context.Context, at time.Time, id string, limit int) ([]pgstore.TaskIDMark, error) {
	marks := make([]pgstore.TaskIDMark, 0, len(f.rows))
	for taskID, rows := range f.rows {
		var last time.Time
		for _, r := range rows {
			if r != nil && r.CreatedAt.After(last) {
				last = r.CreatedAt
			}
		}
		if !afterMergeCursor(last, taskID, at, id) {
			continue
		}
		marks = append(marks, pgstore.TaskIDMark{TaskID: taskID, LastAt: last})
	}
	sort.Slice(marks, func(i, j int) bool {
		if !marks[i].LastAt.Equal(marks[j].LastAt) {
			return marks[i].LastAt.Before(marks[j].LastAt)
		}
		return marks[i].TaskID < marks[j].TaskID
	})
	if limit > 0 && len(marks) > limit {
		marks = marks[:limit]
	}
	return marks, nil
}

func (f fakeCallRows) ByTask(_ context.Context, taskID string, _ int) ([]*pgstore.Row, error) {
	return f.rows[taskID], nil
}

func TestHydrateMergedFlowFromPG(t *testing.T) {
	store, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"reserve-stock", "charge-payment", "redeem-coupon", "confirm-order"},
		{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	server := NewHTTPServer(store)

	t0 := time.Date(2026, 12, 17, 12, 20, 6, 0, time.UTC)
	tags := []string{"reserve-stock", "charge-payment", "redeem-coupon", "confirm-order"}
	survivorRows := make([]*pgstore.Row, 0, len(tags))
	for i, tag := range tags {
		created := t0.Add(time.Duration(i) * time.Second)
		done := created.Add(100 * time.Millisecond)
		status := "completed"
		survivorRows = append(survivorRows, &pgstore.Row{
			TaskID:        "task-saga-survivor",
			SpanID:        "span-" + string(rune('a'+i)),
			Tag:           tag,
			SourceService: "listen-service",
			TargetService: "fusion-service",
			Method:        "POST",
			Path:          "/output/" + tag,
			Status:        status,
			HTTPStatus:    "200",
			CreatedAt:     created,
			UpdatedAt:     done,
			CompletedAt:   &done,
		})
	}
	memberDone := t0.Add(200 * time.Millisecond)
	memberRows := []*pgstore.Row{{
		TaskID:        "task-saga-member",
		SpanID:        "span-member",
		Tag:           "reserve-stock",
		TargetService: "algorithm-service",
		Status:        "completed",
		HTTPStatus:    "200",
		CreatedAt:     t0,
		UpdatedAt:     memberDone,
		CompletedAt:   &memberDone,
	}}
	server.calls = fakeCallRows{rows: map[string][]*pgstore.Row{
		"task-saga-survivor": survivorRows,
		"task-saga-member":   memberRows,
	}}

	fact := MergeFact{
		MergeID:        "m-saga-1",
		SurvivorTaskID: "task-saga-survivor",
		SurvivorSpanID: "span-a",
		FlowType:       "saga",
		MergePoint:     "saga:/saga/branch",
		MergeNextTag:   "charge-payment",
		Members: []MergeMemberRef{
			{TaskID: "task-saga-survivor", SpanID: "span-a"},
			{TaskID: "task-saga-member", SpanID: "span-member"},
		},
	}
	store.ApplyMerge(fact)

	// The PG-only read model starts with no steps at all, just like a flow-engine
	// Pod restored after losing its emptyDir Kafka/state.
	if got := len(store.Get("task-saga-survivor").Steps); got != 0 {
		t.Fatalf("unexpected initial survivor steps: %d", got)
	}
	server.hydrateFromPG("task-saga-survivor", "task-saga-member")

	survivor := store.Get("task-saga-survivor")
	if survivor.Status != StatusCompleted {
		t.Fatalf("survivor status = %s, want completed", survivor.Status)
	}
	if len(survivor.Steps) != len(tags) {
		t.Fatalf("survivor steps = %d, want %d", len(survivor.Steps), len(tags))
	}
	if survivor.Progress != 100 || survivor.StepIndex != 4 {
		t.Fatalf("survivor progress = %d/%d, want 4/100", survivor.StepIndex, survivor.Progress)
	}
	// Request events must keep the emitting Pod so the UI can colour the
	// upstream node (Ingestion for the first hop).
	if survivor.Steps[0].Pod != "listen-service" {
		t.Fatalf("first step pod = %q, want listen-service", survivor.Steps[0].Pod)
	}
	member := store.Get("task-saga-member")
	if member.Status != StatusMerged || len(member.Steps) != 1 {
		t.Fatalf("member = %+v, want merged with one saga step", member)
	}

	// The periodic reload must not duplicate steps or events.
	server.hydrateFromPG("task-saga-survivor", "task-saga-member")
	if got := len(store.Get("task-saga-survivor").Steps); got != len(tags) {
		t.Fatalf("hydration duplicated steps: %d", got)
	}
}

func TestHydrateAllTasksFromPG(t *testing.T) {
	store, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	server := NewHTTPServer(store)
	now := time.Now().Add(-time.Hour)
	row := func(id, tag, span, body string) *pgstore.Row {
		done := now.Add(time.Second)
		return &pgstore.Row{
			TaskID: id, SpanID: span, Tag: tag, SourceService: "listen-service",
			TargetService: "algorithm-service", Method: "POST", Path: "/output/" + tag,
			Body: body, Status: "completed", HTTPStatus: "200",
			CreatedAt: now, UpdatedAt: done, CompletedAt: &done,
		}
	}
	server.calls = fakeCallRows{rows: map[string][]*pgstore.Row{
		"task-old-full": {row("task-old-full", "rd-fusion-info", "s1", "")},
		"task-old-replay": {row("task-old-replay", "rd-decision", "s2",
			`{"replay_of":"task-old-replay","replay_from":"rd-decision"}`)},
	}}

	server.ReloadMerges()
	full := store.Get("task-old-full")
	if full == nil || len(full.Steps) != 1 || full.Status != StatusCompleted {
		t.Fatalf("old full task not restored: %+v", full)
	}
	replay := store.Get("task-old-replay")
	if replay == nil || len(replay.Steps) != 1 {
		t.Fatalf("old replay task not restored: %+v", replay)
	}
	if replay.ReplayFrom != "rd-decision" || replay.ReplayOf != "task-old-replay" {
		t.Fatalf("replay markers lost: %+v", replay)
	}

	server.ReloadMerges()
	if got := len(store.Get("task-old-full").Steps); got != 1 {
		t.Fatalf("full hydration duplicated steps: %d", got)
	}
}

// TestHydrateDoesNotResurrectOldReplayRun locks in the rule that the periodic
// PG reconciliation must not roll a task's read model back to an earlier replay
// execution. Otherwise an old row's replay_run resets ReplayRun/ReplayFrom and
// trims away the upstream calls of the latest partial replay, turning already
// executed nodes white on the diagram.
func TestHydrateDoesNotResurrectOldReplayRun(t *testing.T) {
	store, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	const taskID = "task-replay-hydrate"
	now := time.Now().Add(-time.Minute)
	row := func(span, tag, body string, offset time.Duration) *pgstore.Row {
		created := now.Add(offset)
		done := created.Add(100 * time.Millisecond)
		return &pgstore.Row{
			TaskID: taskID, SpanID: span, Tag: tag, SourceService: "fusion-service",
			TargetService: "info-assessment-service", Method: "POST", Path: "/output/" + tag,
			Body: body, Status: "completed", HTTPStatus: "200",
			CreatedAt: created, UpdatedAt: done, CompletedAt: &done,
		}
	}
	oldRun := `{"replay_of":"` + taskID + `","replay_from":"infoInfo","replay_mode":"same","replay_run":"run-old"}`
	newRun := `{"replay_of":"` + taskID + `","replay_from":"fusion-info","replay_mode":"same","replay_run":"run-new","fanout_target":"distribution"}`
	rows := []*pgstore.Row{
		row("sp-info", "info", `{}`, 0),
		row("sp-infoInfo", "infoInfo", `{}`, time.Second),
		row("sp-suggestion", "fusion-suggestion", `{}`, 2*time.Second),
		row("sp-decision", "decision", oldRun, 3*time.Second),
		row("sp-old-assess", "fusion-info", `{"fanout_target":"assessment","replay_run":"run-old"}`, 4*time.Second),
		row("sp-old-dist", "fusion-info", `{"fanout_target":"distribution","replay_run":"run-old"}`, 5*time.Second),
		row("sp-new-dist", "fusion-info", newRun, 6*time.Second),
	}
	// Fold the live events up to the latest replay (from the distribution line).
	for _, r := range rows {
		if r.SpanID == "sp-old-dist" {
			continue // not observed live, only still present in PG
		}
		applyCallRow(store, r)
	}
	// Live Kafka delivers the newest run explicitly, which trims the tail.
	if err := store.Apply(flowagent.TraceEvent{
		TaskID: taskID, SpanID: "sp-new-dist", Tag: "fusion-info", Phase: "request",
		Body: newRun, Timestamp: now.Add(6 * time.Second),
	}); err != nil {
		t.Fatal(err)
	}
	before := store.Get(taskID)
	if before.ReplayRun != "run-new" || before.ReplayFrom != "fusion-info" {
		t.Fatalf("before hydration = run %q from %q, want run-new/fusion-info", before.ReplayRun, before.ReplayFrom)
	}
	wantTags := map[string]bool{"info": true, "infoInfo": true, "fusion-suggestion": true, "decision": true, "fusion-info": true}
	for _, st := range before.Steps {
		if !wantTags[st.Tag] {
			t.Fatalf("unexpected step before hydration: %s", st.Tag)
		}
	}
	for _, tag := range []string{"infoInfo", "fusion-suggestion", "decision"} {
		found := false
		for _, st := range before.Steps {
			if st.Tag == tag {
				found = true
			}
		}
		if !found {
			t.Fatalf("latest replay lost upstream step %s before hydration", tag)
		}
	}

	hydrateMissingRows(store, rows)
	after := store.Get(taskID)
	if after.ReplayRun != "run-new" || after.ReplayFrom != "fusion-info" {
		t.Fatalf("hydration rolled back replay markers: run %q from %q", after.ReplayRun, after.ReplayFrom)
	}
	for _, st := range after.Steps {
		if st.SpanID == "sp-old-dist" {
			t.Fatal("hydration resurrected a discarded execution's step")
		}
	}
	for _, tag := range []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"} {
		found := false
		for _, st := range after.Steps {
			if st.Tag == tag {
				found = true
			}
		}
		if !found {
			t.Fatalf("hydration erased upstream step %s", tag)
		}
	}
	// Repeating reconciliation must stay idempotent.
	hydrateMissingRows(store, rows)
	if got := len(store.Get(taskID).Steps); got != len(after.Steps) {
		t.Fatalf("hydration duplicated steps: %d -> %d", len(after.Steps), got)
	}
}
