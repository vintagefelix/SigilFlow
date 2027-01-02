// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"strings"
	"testing"
)

func testSelectorRoute() *Route {
	return &Route{
		Tag: "info",
		Targets: []Target{
			{Service: "info-service.default.svc.cluster.local", Port: 8080, Weight: 100, Rewrite: "/processInfo", Capability: "baseline"},
			{Service: "info-ml-service.default.svc.cluster.local", Port: 8080, Weight: 100, Rewrite: "/processInfo", Capability: "precision"},
			{Service: "info-rules-service.default.svc.cluster.local", Port: 8080, Weight: 100, Rewrite: "/processInfo", Capability: "realtime"},
		},
		Selector: &SelectorPolicy{
			Contract:      "info.raw.v1",
			MinConfidence: 0.55,
			Fallback:      "weight",
			Capabilities: []Capability{
				{ID: "baseline", Label: "Baseline", Strengths: []string{"balanced"}, Quality: 0.80, LatencyMS: 40, Cost: 1},
				{ID: "precision", Label: "Precision", Strengths: []string{"precision"}, Quality: 0.92, LatencyMS: 120, Cost: 2.5},
				{ID: "realtime", Label: "Realtime", Strengths: []string{"realtime", "low-latency", "bulk"}, Quality: 0.72, LatencyMS: 15, Cost: 0.4},
			},
		},
	}
}

func TestAnalysisSelectorProfiles(t *testing.T) {
	cases := []struct{ profile, want string }{
		{"balanced", "baseline"},
		{"precision", "precision"},
		{"realtime", "realtime"},
		{"low-latency", "realtime"},
		{"bulk", "realtime"},
		{"", "baseline"},
	}
	for _, tc := range cases {
		in := SelectionInput{
			Tag: "info", Contract: "info.raw.v1", TaskID: "task-1",
			Features:      map[string]string{"data_profile": tc.profile, "flow": "info"},
			Candidates:    selectionCandidates(testSelectorRoute()),
			MinConfidence: 0.55,
		}
		d, err := DefaultSelector.Select(in)
		if err != nil {
			t.Fatalf("profile %q: %v", tc.profile, err)
		}
		if d.Chosen != tc.want {
			t.Errorf("profile %q chose %q, want %q (scores=%v)", tc.profile, d.Chosen, tc.want, d.Scores)
		}
		if d.DecisionID != "" {
			t.Errorf("decision id is filled by selectTarget, not Select")
		}
		if len(d.Scores) != 3 {
			t.Errorf("profile %q scored %d candidates", tc.profile, len(d.Scores))
		}
	}
}

func TestAnalysisSelectorHintAndDecisionID(t *testing.T) {
	route := testSelectorRoute()
	in := SelectionInput{
		Tag: "info", Contract: "info.raw.v1", TaskID: "task-1",
		Features:   map[string]string{"data_profile": "balanced", "selector_hint": "precision"},
		Candidates: selectionCandidates(route),
	}
	d, err := DefaultSelector.Select(in)
	if err != nil || d.Chosen != "precision" || d.Source != "hint" {
		t.Fatalf("hint decision = %+v, %v", d, err)
	}
	id1 := decisionID(in, d)
	in2 := SelectionInput{
		Tag: "info", Contract: "info.raw.v1", TaskID: "task-1",
		Features:   map[string]string{"selector_hint": "precision", "data_profile": "balanced"},
		Candidates: selectionCandidates(route),
	}
	d2, _ := DefaultSelector.Select(in2)
	if id2 := decisionID(in2, d2); id2 != id1 {
		t.Fatalf("decision id unstable across feature ordering: %s vs %s", id1, id2)
	}
	in2.TaskID = "task-2"
	if decisionID(in2, d2) == id1 {
		t.Fatal("different task must produce a different decision id")
	}
	// An unknown (untrusted) hint is ignored, not applied.
	in.Features["selector_hint"] = "not-a-capability"
	in.Hint = "not-a-capability"
	d3, err := DefaultSelector.Select(in)
	if err != nil || d3.Chosen != "baseline" || d3.Source != "analysis" {
		t.Fatalf("unknown hint should fall back to local analysis, got %+v, %v", d3, err)
	}
}

func TestSelectionFeaturesAndSanitize(t *testing.T) {
	headers := map[string]string{
		"taskid":                 "task-9",
		"x-flow-body-priority":   "2",
		"x-flow-decision-chosen": "forged",
		"x-flow-selector-hint":   "precision",
	}
	body := []byte(`{"flow":"info","data_profile":"precision","priority":9,"nested":{"x":1},"big":"` + strings.Repeat("x", 200) + `"}`)
	f := selectionFeatures(headers, body)
	if f["taskid"] != "task-9" || f["priority"] != "2" || f["data_profile"] != "precision" {
		t.Fatalf("features = %v", f)
	}
	if f["nested"] != "" || f["big"] != "" {
		t.Fatalf("non-scalar or oversized fields must be ignored: %v", f)
	}
	if f["selector_hint"] != "precision" {
		t.Fatalf("analysis hint not promoted: %v", f)
	}
	sanitizeDecisionHeaders(headers)
	if _, ok := headers["x-flow-decision-chosen"]; ok {
		t.Fatal("client-supplied decision header not removed")
	}
}

func TestValidateSelectorPolicy(t *testing.T) {
	r := testSelectorRoute()
	if err := Validate(r); err != nil {
		t.Fatalf("valid selector route rejected: %v", err)
	}
	r.Targets[0].Capability = "unknown"
	if err := Validate(r); err == nil {
		t.Fatal("unknown capability must be rejected")
	}
	r = testSelectorRoute()
	r.Selector.MinConfidence = 1.5
	if err := Validate(r); err == nil {
		t.Fatal("out-of-range min_confidence must be rejected")
	}
	r = testSelectorRoute()
	r.Selector.Fallback = "chaos"
	if err := Validate(r); err == nil {
		t.Fatal("invalid fallback must be rejected")
	}
	r = testSelectorRoute()
	r.Selector.Capabilities = append(r.Selector.Capabilities, Capability{ID: "precision"})
	if err := Validate(r); err == nil {
		t.Fatal("duplicate capability must be rejected")
	}
}

func TestSelectTargetAdjudicationAndFallback(t *testing.T) {
	a := &LocalAgent{cfg: LocalAgentConfig{CollectorAddr: "127.0.0.1:1"}}
	route := testSelectorRoute()
	body := []byte(`{"flow":"info","data_profile":"precision","priority":5}`)
	headers := map[string]string{"taskid": "task-42", "spanid": "sp-1"}

	target, d, err := a.selectTarget(route, headers, body, nil)
	if err != nil || d == nil {
		t.Fatalf("selectTarget = %+v, %+v, %v", target, d, err)
	}
	if target.Capability != "precision" || d.Chosen != "precision" || d.DecisionID == "" {
		t.Fatalf("wrong decision: target=%+v decision=%+v", target, d)
	}
	if got := decisionHeaders(*d)[DecisionChosenHeader]; got != "precision" {
		t.Fatalf("decision header = %q", got)
	}

	// Unhealthy chosen capability must fall back to the deterministic selector.
	_, d2, err := a.selectTarget(route, headers, body, func(t Target) bool { return t.Capability != "precision" })
	if err != nil || d2 != nil {
		t.Fatalf("unhealthy capability should fall back, got %+v, %v", d2, err)
	}

	// A too-high confidence threshold forces the fallback too.
	route.Selector.MinConfidence = 0.999
	_, d3, err := a.selectTarget(route, headers, body, nil)
	if err != nil || d3 != nil {
		t.Fatalf("low confidence should fall back, got %+v, %v", d3, err)
	}

	// Shadow mode records the decision but keeps the ordinary route selection.
	route = testSelectorRoute()
	route.Selector.Shadow = true
	route.Selector.Fallback = "first"
	shadowTarget, d4, err := a.selectTarget(route, headers, body, nil)
	if err != nil || d4 == nil || d4.Source != "shadow" {
		t.Fatalf("shadow decision = %+v, %v", d4, err)
	}
	if shadowTarget.Capability != "baseline" {
		t.Fatalf("shadow must not change routing, got %+v", shadowTarget)
	}
	out := a.proxyMetrics().Prometheus()
	if !strings.Contains(out, "sigilflow_selector_decisions_total") || !strings.Contains(out, "sigilflow_selector_fallbacks_total") {
		t.Fatalf("selector metrics missing:\n%s", out)
	}
}

// The collector re-derives the target service from the trace event; it must
// honour the dispatch decision instead of pointing every event at the first
// candidate in the route table.
func TestResolveTargetHonoursDecision(t *testing.T) {
	route := testSelectorRoute()
	route.Enabled = true
	a := &LocalAgent{routes: []*Route{route}}
	e := TraceEvent{Tag: "info", Headers: map[string]string{DecisionChosenHeader: "precision"}}
	if svc, path := a.resolveTarget(e); svc != "info-ml-service" || path != "/processInfo" {
		t.Fatalf("resolveTarget with decision = (%q,%q)", svc, path)
	}
	e.Headers = map[string]string{}
	if svc, _ := a.resolveTarget(e); svc != "info-service" {
		t.Fatalf("resolveTarget without decision = %q, want first candidate", svc)
	}
	e.Headers = map[string]string{DecisionChosenHeader: "forged"}
	if svc, _ := a.resolveTarget(e); svc != "info-service" {
		t.Fatalf("unknown capability must fall through to the default target, got %q", svc)
	}
}
