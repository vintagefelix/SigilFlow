// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import "testing"

// resolveTarget decides which service owns an unfinished call. Fan-out tags
// route to two different services, so the x-fanout header must be honoured.
func TestResolveTarget(t *testing.T) {
	a := &LocalAgent{routes: []*Route{
		{Tag: "rd-suggestion", Enabled: true, Targets: []Target{
			{Service: "info-assessment-service.default.svc.cluster.local", Rewrite: "/assessSuggestion"},
		}},
		{Tag: "rd-fusion-info", Enabled: true, Targets: []Target{
			{Service: "info-assessment-service.default.svc.cluster.local", Rewrite: "/publishInfo",
				Match: []MatchCondition{{Source: "header", Name: "x-fanout", Op: "eq", Value: "assessment"}}},
			{Service: "branch-service.default.svc.cluster.local", Rewrite: "/distributeInfo",
				Match: []MatchCondition{{Source: "header", Name: "x-fanout", Op: "eq", Value: "distribution"}}},
		}},
	}}
	cases := []struct {
		name, tag, fanout, service, path string
	}{
		{"simple hop", "rd-suggestion", "", "info-assessment-service", "/assessSuggestion"},
		{"fan-out assessment", "rd-fusion-info", "assessment", "info-assessment-service", "/publishInfo"},
		{"fan-out distribution", "rd-fusion-info", "distribution", "branch-service", "/distributeInfo"},
		{"unknown tag", "nope", "", "", ""},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := TraceEvent{Tag: c.tag, Headers: map[string]string{}}
			if c.fanout != "" {
				e.Headers["x-fanout"] = c.fanout
			}
			svc, path := a.resolveTarget(e)
			if svc != c.service || path != c.path {
				t.Errorf("resolveTarget(%s, fanout=%s) = (%q, %q), want (%q, %q)",
					c.tag, c.fanout, svc, path, c.service, c.path)
			}
		})
	}
}

func TestShortService(t *testing.T) {
	for in, want := range map[string]string{
		"branch-service.default.svc.cluster.local": "branch-service",
		"fusion-service":         "fusion-service",
		"  listen-service:8080 ": "listen-service",
	} {
		if got := shortService(in); got != want {
			t.Errorf("shortService(%q) = %q, want %q", in, got, want)
		}
	}
}
