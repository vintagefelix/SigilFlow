// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"os"
	"testing"
)

func TestParseCatalogGraphsFromSeed(t *testing.T) {
	raw, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatalf("read seed: %v", err)
	}
	// Seed contains all dataIds; extract catalog-k8s.
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(raw, &seed); err != nil {
		t.Fatal(err)
	}
	g, err := ParseCatalogGraphs(seed["catalog-k8s"])
	if err != nil {
		t.Fatalf("parse catalog: %v", err)
	}
	if len(g.Flows) != 5 {
		t.Fatalf("flows = %d, want 5", len(g.Flows))
	}
	info := g.FlowByID("flow-manual")
	if info == nil || len(info.Edges) != 6 {
		t.Fatalf("flow-info edges = %v", info)
	}
	edge := g.EdgeForTag("fusion-info", "flow-manual", map[string]string{"x-fanout": "distribution"}, `{}`)
	if edge == nil || edge.To != "node-info-distribution" {
		t.Fatalf("fanout distribution edge = %+v", edge)
	}
	edge = g.EdgeForTag("fusion-info", "flow-manual", map[string]string{"x-fanout": "assessment"}, `{}`)
	if edge == nil || edge.To != "node-info-assessment-online" {
		t.Fatalf("fanout assessment edge = %+v", edge)
	}
	saga := g.FlowByID("flow-order-saga")
	if saga == nil || !IsWorkflowNode(saga.Nodes["node-order-comp"]) {
		t.Fatalf("saga coordinator must be a workflow-owned node")
	}
	if IsWorkflowNode(saga.Nodes["node-order"]) {
		t.Fatalf("Order Service must be a business node")
	}
	next := g.NextEdges("info", "flow-manual")
	if len(next) != 1 || next[0].Tag != "infoInfo" {
		t.Fatalf("info outgoing edges = %+v, want infoInfo", next)
	}
	if !IsWorkflowNode(g.FlowByID("flow-timer").Nodes["node-timer-engine"]) {
		t.Fatalf("timer engine node must be a workflow-owned node")
	}
	if edge := g.EdgeForTag("timer-request", "flow-timer", nil, `{}`); edge == nil || edge.To != "node-timer-engine" {
		t.Fatalf("timer-request edge = %+v", edge)
	}
	manual := g.FlowByID("flow-manual")
	if manual == nil {
		t.Fatal("seed must include flow-manual")
	}
	waitNode := manual.Nodes["node-info-assessment-wait"]
	if waitNode == nil || waitNode.NodeType() != "wait" || !IsWorkflowNode(waitNode) {
		t.Fatalf("wait node = %+v", waitNode)
	}
	if cfg, ok := waitNode.Wait(); !ok || cfg.TimeoutMS != 120000 || cfg.Signal != "manual-decision" {
		t.Fatalf("wait config = %+v ok=%v", cfg, ok)
	}
	if edge := g.EdgeForTag("fusion-suggestion", "flow-manual", nil, `{}`); edge == nil || edge.ToNode != waitNode {
		t.Fatalf("fusion-suggestion edge = %+v", edge)
	}
	batch := g.FlowByID("flow-batch")
	if batch == nil {
		t.Fatal("seed must include flow-batch")
	}
	foreach := batch.Nodes["node-batch-fanout"]
	if foreach == nil || foreach.NodeType() != "foreach" || !IsWorkflowNode(foreach) {
		t.Fatalf("foreach node = %+v", foreach)
	}
	if cfg, ok := foreach.Foreach(); !ok || cfg.Items != "$.items" || cfg.Join != "all" || cfg.MaxItems != 50 {
		t.Fatalf("foreach config = %+v ok=%v", cfg, ok)
	}
	each := batch.OutgoingRole(foreach.ID, "each")
	after := batch.OutgoingRole(foreach.ID, "after")
	if each == nil || each.Tag != "fanout-item" || after == nil || after.Tag != "fanout-done" {
		t.Fatalf("foreach edges each=%+v after=%+v", each, after)
	}
	resilience := g.FlowByID("flow-resilience")
	if resilience == nil {
		t.Fatal("seed must include flow-resilience")
	}
	rEach := resilience.OutgoingRole("node-resilience-fanout", "each")
	rAfter := resilience.OutgoingRole("node-resilience-fanout", "after")
	if rEach == nil || rEach.Tag != "resilience-item" || rAfter == nil || rAfter.Tag != "resilience-done" {
		t.Fatalf("resilience edges each=%+v after=%+v", rEach, rAfter)
	}
	if rEach.TimeoutMS != 1500 || rEach.Retry == nil || rEach.Retry.MaxAttempts != 4 || rEach.Retry.BackoffMS != 200 {
		t.Fatalf("resilience each edge policy = timeout %d retry %+v", rEach.TimeoutMS, rEach.Retry)
	}
	if rEach.Retry.AllowsStatus(503) != true || rEach.Retry.AllowsStatus(409) != false {
		t.Fatalf("resilience each retry classification: 503=%v 409=%v",
			rEach.Retry.AllowsStatus(503), rEach.Retry.AllowsStatus(409))
	}
}

func TestEngineOwnedTagsAreExcludedFromLegacyNodeRetry(t *testing.T) {
	raw, err := os.ReadFile("../../demo/configs/k8s/configcenter-seed.json")
	if err != nil {
		t.Fatalf("read seed: %v", err)
	}
	var seed map[string]json.RawMessage
	if err := json.Unmarshal(raw, &seed); err != nil {
		t.Fatal(err)
	}
	g, err := ParseCatalogGraphs(seed["catalog-k8s"])
	if err != nil {
		t.Fatalf("parse catalog: %v", err)
	}
	for _, tag := range []string{"resilience-request", "resilience-item", "resilience-done", "fanout-request", "fanout-item", "fanout-done", "fusion-suggestion", "timer-request"} {
		if !g.EngineOwnedTag(tag) {
			t.Fatalf("tag %q must be engine-owned", tag)
		}
	}
	for _, tag := range []string{"info", "fusion-info", "reserve-stock"} {
		if g.EngineOwnedTag(tag) {
			t.Fatalf("tag %q must stay retryable by the node retry loop", tag)
		}
	}
}
