// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"regexp"
	"strings"
)

// shortService turns a fully qualified in-cluster host into the Kubernetes
// service name that a restarting instance uses to look up its own work.
func shortService(host string) string {
	host = strings.TrimSpace(host)
	if i := strings.IndexByte(host, ':'); i >= 0 {
		host = host[:i]
	}
	if i := strings.IndexByte(host, '.'); i >= 0 {
		host = host[:i]
	}
	return host
}

func lookupHeader(h map[string]string, key string) string {
	if h == nil {
		return ""
	}
	if v, ok := h[strings.ToLower(key)]; ok {
		return v
	}
	for k, v := range h {
		if strings.EqualFold(k, key) {
			return v
		}
	}
	return ""
}

// matchOne evaluates the header/body conditions from the route table so the
// collector can decide which downstream service a trace event was sent to.
func matchOne(c MatchCondition, h map[string]string) bool {
	key := c.Name
	if strings.EqualFold(c.Source, "body") {
		key = "x-flow-body-" + c.Name
	}
	v := lookupHeader(h, key)
	op := strings.ToLower(c.Op)
	switch op {
	case "", "eq":
		return v == c.Value
	case "ne":
		return v != c.Value
	case "contains":
		return strings.Contains(v, c.Value)
	case "prefix":
		return strings.HasPrefix(v, c.Value)
	case "suffix":
		return strings.HasSuffix(v, c.Value)
	case "exists":
		return v != ""
	case "not_exists":
		return v == ""
	case "in":
		for _, want := range c.Values {
			if v == want {
				return true
			}
		}
		return false
	case "not_in":
		for _, want := range c.Values {
			if v == want {
				return false
			}
		}
		return true
	case "regex":
		ok, err := regexp.MatchString(c.Value, v)
		return err == nil && ok
	default:
		return true
	}
}

func matchesAll(conds []MatchCondition, h map[string]string) bool {
	for _, c := range conds {
		if !matchOne(c, h) {
			return false
		}
	}
	return true
}

// resolveTarget returns the downstream service and the rewritten inbound path
// for one trace event. The route table is the same one served to this Pod's
// by the flow-agent proxy, so the answer matches the actual call.
func (a *LocalAgent) resolveTarget(e TraceEvent) (string, string) {
	a.mu.Lock()
	routes := a.routes
	a.mu.Unlock()
	for _, r := range routes {
		if r == nil || r.Tag != e.Tag || !r.Enabled {
			continue
		}
		// A dispatch decision already fixed the capability for this event.
		// Honour it so the trace names the service that actually handled the
		// call instead of the first candidate in the route table.
		if chosen := lookupHeader(e.Headers, DecisionChosenHeader); chosen != "" {
			for _, t := range r.Targets {
				if t.Capability == chosen {
					return shortService(t.Service), t.Rewrite
				}
			}
		}
		for _, t := range r.Targets {
			if matchesAll(t.Match, e.Headers) {
				return shortService(t.Service), t.Rewrite
			}
		}
	}
	return "", ""
}
