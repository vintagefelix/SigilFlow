// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

// MatchCondition is a routing condition that supports reading a header or a field extracted from body JSON.
// Multiple conditions on the same target are combined with AND; different targets are matched in config order, and the first hit wins.
type MatchCondition struct {
	// Source is "header" (default) or "body". body fields are extracted to internal headers by the Go proxy before matching.
	Source string `json:"source,omitempty"`
	// Name is the header name (case-insensitive) or a top-level field name in the body JSON.
	Name string `json:"name"`
	// Op supports eq/ne/contains/prefix/suffix/regex/in/not_in/exists/not_exists.
	Op string `json:"op"`
	// Value is for single-value operations; Values is for in/not_in.
	Value  string   `json:"value,omitempty"`
	Values []string `json:"values,omitempty"`
}

// Target describes a downstream target that a tag can route to.
// Multiple targets with weight enable canary/AB rollouts; with Match configured, routing branches by condition.
type Target struct {
	Service string `json:"service"`
	Port    uint32 `json:"port"`
	Weight  uint32 `json:"weight"`
	// Capability binds this physical target to a logical capability declared in
	// the route's SelectorPolicy. A selector only ever picks capability IDs;
	// the service:port binding stays deterministic and follows Kubernetes
	// Service/EndpointSlice churn.
	Capability string `json:"capability,omitempty"`
	// When Rewrite is non-empty it is used as prefix_rewrite; for example "/" rewrites
	// /output/order-created to /order-created.
	Rewrite string           `json:"rewrite,omitempty"`
	Match   []MatchCondition `json:"match,omitempty"`
}

// Capability is the metadata an analysis-driven selector scores. It describes
// what a candidate can handle, not where it runs: the address lives in Target.
type Capability struct {
	ID        string   `json:"id"`
	Label     string   `json:"label,omitempty"`
	Strengths []string `json:"strengths,omitempty"`
	Quality   float64  `json:"quality,omitempty"`
	LatencyMS uint32   `json:"latency_ms,omitempty"`
	Cost      float64  `json:"cost,omitempty"`
}

// SelectorPolicy turns a tag into a capability contract with a candidate set
// that is chosen at runtime. Only the decision point is non-deterministic;
// the physical binding below it remains the deterministic route table.
type SelectorPolicy struct {
	Contract      string       `json:"contract"`
	Capabilities  []Capability `json:"capabilities"`
	MinConfidence float64      `json:"min_confidence,omitempty"`
	// Fallback is "weight" (default) or "first" and is used whenever the
	// analysis output is missing, untrusted or below the confidence threshold.
	Fallback string `json:"fallback,omitempty"`
	// Shadow scores candidates and records the decision but still routes via
	// the deterministic selector, so a new policy can be evaluated safely.
	Shadow bool `json:"shadow,omitempty"`
}

// Route describes the mapping from a tag to downstream services.
type Route struct {
	Tag       string          `json:"tag"`
	Targets   []Target        `json:"targets"`
	Selector  *SelectorPolicy `json:"selector,omitempty"`
	TimeoutMS uint32          `json:"timeout_ms,omitempty"`
	Retries   uint32          `json:"retries,omitempty"`
	Enabled   bool            `json:"enabled"`
}

const (
	defaultTimeoutMS = 5000
	// An explicit retries:0 means no proxy retries. Retries duplicate whole
	// synchronous chains and therefore duplicate trace events, so keep the
	// default at zero too.
	defaultRetries = 0
)
