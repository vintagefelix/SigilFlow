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
	// When Rewrite is non-empty it is used as prefix_rewrite; for example "/" rewrites
	// /output/order-created to /order-created.
	Rewrite string           `json:"rewrite,omitempty"`
	Match   []MatchCondition `json:"match,omitempty"`
}

// Route describes the mapping from a tag to downstream services.
type Route struct {
	Tag       string   `json:"tag"`
	Targets   []Target `json:"targets"`
	TimeoutMS uint32   `json:"timeout_ms,omitempty"`
	Retries   uint32   `json:"retries,omitempty"`
	Enabled   bool     `json:"enabled"`
}

const (
	defaultTimeoutMS = 5000
	// An explicit retries:0 means no proxy retries. Retries duplicate whole
	// synchronous chains and therefore duplicate trace events, so keep the
	// default at zero too.
	defaultRetries = 0
)
