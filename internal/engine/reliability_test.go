// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func TestDecisionEventIDIsStablePerPhase(t *testing.T) {
	he := flowagent.TraceEvent{TaskID: "task-1", SpanID: "span-1", Tag: "infoInfo", Phase: "request"}
	if got := decisionEventID(he); got != "span-1:request:infoInfo" {
		t.Fatalf("request decision id = %q", got)
	}
	he.Phase = "response"
	he.Status = "503"
	if got := decisionEventID(he); got != "span-1:response:infoInfo" {
		t.Fatalf("response decision id = %q", got)
	}
}

func TestAwaitDecisionHooksRetriesTransientFailures(t *testing.T) {
	calls := 0
	hooks := []func(flowagent.TraceEvent) error{
		func(flowagent.TraceEvent) error {
			calls++
			if calls < 3 {
				return errors.New("pg unavailable")
			}
			return nil
		},
	}
	if !awaitDecisionHooks(context.Background(), hooks, flowagent.TraceEvent{TaskID: "t"}) {
		t.Fatal("awaitDecisionHooks returned false after eventual success")
	}
	if calls != 3 {
		t.Fatalf("hook calls = %d, want 3", calls)
	}
}

func TestAwaitDecisionHooksSkipsInvalidEvent(t *testing.T) {
	calls := 0
	hooks := []func(flowagent.TraceEvent) error{
		func(flowagent.TraceEvent) error {
			calls++
			return fmt.Errorf("%w", ErrInvalidTraceEvent)
		},
	}
	if !awaitDecisionHooks(context.Background(), hooks, flowagent.TraceEvent{}) {
		t.Fatal("awaitDecisionHooks did not acknowledge a permanently invalid event")
	}
	if calls != 1 {
		t.Fatalf("hook calls = %d, want 1 (no infinite retry)", calls)
	}
}

func TestAwaitDecisionHooksStopsOnShutdown(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Millisecond)
	defer cancel()
	calls := 0
	hooks := []func(flowagent.TraceEvent) error{
		func(flowagent.TraceEvent) error {
			calls++
			return errors.New("pg unavailable")
		},
	}
	if awaitDecisionHooks(ctx, hooks, flowagent.TraceEvent{TaskID: "t"}) {
		t.Fatal("awaitDecisionHooks acknowledged during shutdown")
	}
	if calls < 1 {
		t.Fatal("hook was not called")
	}
}

func TestCatalogVersionIDTracksContentChanges(t *testing.T) {
	seed, err := readSeedForReliabilityTest()
	if err != nil {
		t.Fatal(err)
	}
	a, err := ParseCatalogGraphs(seed)
	if err != nil {
		t.Fatal(err)
	}
	b, err := ParseCatalogGraphs(seed)
	if err != nil {
		t.Fatal(err)
	}
	if a.VersionID != b.VersionID || a.VersionID < 1 {
		t.Fatalf("identical catalogs produced different version ids: %d vs %d", a.VersionID, b.VersionID)
	}
	modified := seedWithChangedCatalog(t, seed)
	c, err := ParseCatalogGraphs(modified)
	if err != nil {
		t.Fatal(err)
	}
	if c.VersionID == a.VersionID {
		t.Fatalf("changed catalog kept version id %d", a.VersionID)
	}
}

func TestGraphFromSnapshotPinsHistoricalVersion(t *testing.T) {
	seed, err := readSeedForReliabilityTest()
	if err != nil {
		t.Fatal(err)
	}
	oldGraph, err := ParseCatalogGraphs(seed)
	if err != nil {
		t.Fatal(err)
	}
	newGraph, err := ParseCatalogGraphs(seedWithChangedCatalog(t, seed))
	if err != nil {
		t.Fatal(err)
	}
	e := NewWorkflowEngine(nil, nil, nil, "", seed)
	e.graphs = newGraph
	got := e.graphFromSnapshot(oldGraph.VersionID, oldGraph.Snapshot)
	if got.VersionID != oldGraph.VersionID {
		t.Fatalf("pinned graph version = %d, want %d", got.VersionID, oldGraph.VersionID)
	}
	if got := e.GraphForWorkflow(context.Background(), "legacy-workflow"); got.VersionID != newGraph.VersionID {
		t.Fatalf("current graph version = %d, want %d", got.VersionID, newGraph.VersionID)
	}
}

func seedWithChangedCatalog(t *testing.T, seed []byte) []byte {
	t.Helper()
	var m map[string]json.RawMessage
	if err := json.Unmarshal(seed, &m); err != nil {
		t.Fatal(err)
	}
	c := m["catalog-k8s"]
	m["catalog-k8s"] = append(append([]byte(nil), c...), []byte(" \n")...)
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func readSeedForReliabilityTest() ([]byte, error) {
	return os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
}

func TestDecisionPayloadRoundTrip(t *testing.T) {
	he := flowagent.TraceEvent{TaskID: "task-1", SpanID: "span-1", Tag: "fusion-info", Phase: "response", Status: "200", Body: `{"ok":true}`}
	b, err := json.Marshal(he)
	if err != nil {
		t.Fatal(err)
	}
	var back flowagent.TraceEvent
	if err := json.Unmarshal(b, &back); err != nil {
		t.Fatal(err)
	}
	if back.TaskID != he.TaskID || back.SpanID != he.SpanID || back.Tag != he.Tag || back.Body != he.Body {
		t.Fatalf("trace event lost fields: %+v", back)
	}
}
