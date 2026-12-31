// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

// GraphNode is one service/workflow box in the Visual Orchestration canvas.
// The catalog flowchart is the single authority for which node owns a step:
// serviceId "svc-workflow" nodes (legacy "svc-timer-engine" is also accepted) are driven by the
// central workflow engine, while all other nodes are ordinary HTTP services.
type GraphNode struct {
	ID        string          `json:"id"`
	Label     string          `json:"label"`
	ServiceID string          `json:"serviceId"`
	End       bool            `json:"end"`
	Mode      string          `json:"mode"`
	Type      string          `json:"type,omitempty"`
	Config    json.RawMessage `json:"config,omitempty"`
}

// RetryPolicy is the per-edge retry configuration in catalog-k8s. Zero values
// use the engine defaults (5 attempts, 500ms base, 8s cap, retry 5xx/408/425/429).
type RetryPolicy struct {
	MaxAttempts        int   `json:"maxAttempts,omitempty"`
	BackoffMS          int   `json:"backoffMs,omitempty"`
	MaxBackoffMS       int   `json:"maxBackoffMs,omitempty"`
	RetryableStatus    []int `json:"retryableStatus,omitempty"`
	NonRetryableStatus []int `json:"nonRetryableStatus,omitempty"`
}

// ForeachConfig configures a dynamic fan-out node (type: "foreach").
type ForeachConfig struct {
	Items    string `json:"items"`
	Join     string `json:"join,omitempty"`
	MaxItems int    `json:"maxItems,omitempty"`
}

// WaitConfig configures an external-completion node (type: "wait").
type WaitConfig struct {
	TimeoutMS int    `json:"timeoutMs,omitempty"`
	Signal    string `json:"signal,omitempty"`
}

// GraphEdge is one directed line on the flowchart. Tag is the resolved tag
// name (from catalog.tags via tagId), and InterfaceID is the target REST
// endpoint used when the engine drives the edge itself.
type GraphEdge struct {
	ID          string                     `json:"id"`
	From        string                     `json:"from"`
	To          string                     `json:"to"`
	TagID       string                     `json:"tagId"`
	Tag         string                     `json:"-"`
	InterfaceID string                     `json:"interfaceId"`
	Weight      int                        `json:"weight"`
	Enabled     bool                       `json:"enabled"`
	Conditions  []flowagent.MatchCondition `json:"conditions"`
	// Role distinguishes the two outgoing edges of a foreach node:
	// "each" is the per-item call, "after" is emitted once after join.
	Role      string       `json:"role,omitempty"`
	TimeoutMS int          `json:"timeoutMs,omitempty"`
	Retry     *RetryPolicy `json:"retry,omitempty"`
	FromNode  *GraphNode   `json:"-"`
	ToNode    *GraphNode   `json:"-"`
}

// FlowGraph is one canvas in catalog-k8s._flows.
type FlowGraph struct {
	ID        string                  `json:"id"`
	Name      string                  `json:"name"`
	TimeoutMS int                     `json:"timeoutMs,omitempty"`
	Nodes     map[string]*GraphNode   `json:"-"`
	Edges     []*GraphEdge            `json:"-"`
	ByTag     map[string][]*GraphEdge `json:"-"`
	ByFrom    map[string][]*GraphEdge `json:"-"`
}

// CatalogGraphs is the parsed, hot-reloadable flowchart model.
// Version tracks the config-center revision; VersionID is a stable content
// hash pinned onto each workflow execution together with Snapshot so that
// hot-reloading catalog-k8s never changes the flowchart of an in-flight run.
type CatalogGraphs struct {
	Version   uint64                  `json:"-"`
	VersionID int                     `json:"-"`
	Snapshot  json.RawMessage         `json:"-"`
	Flows     map[string]*FlowGraph   `json:"-"`
	ByTag     map[string][]*GraphEdge `json:"-"`
}

func catalogVersionID(raw []byte) int {
	h := fnv.New32a()
	_, _ = h.Write(raw)
	id := int(h.Sum32() & 0x7fffffff)
	if id < 1 {
		id = 1
	}
	return id
}

type catalogTag struct {
	ID   string `json:"id"`
	Name string `json:"name"`
}

type catalogRaw struct {
	Version      int          `json:"version"`
	GraphVersion int          `json:"graphVersion"`
	Tags         []catalogTag `json:"tags"`
	Flows        []struct {
		ID        string `json:"id"`
		Name      string `json:"name"`
		TimeoutMS int    `json:"timeoutMs"`
		Graph     struct {
			Nodes []GraphNode       `json:"nodes"`
			Edges []json.RawMessage `json:"edges"`
		} `json:"graph"`
	} `json:"_flows"`
	// Legacy single-canvas catalog.
	Graph *struct {
		Nodes []GraphNode       `json:"nodes"`
		Edges []json.RawMessage `json:"edges"`
	} `json:"_graph"`
}

type rawEdge struct {
	ID          string                     `json:"id"`
	From        string                     `json:"from"`
	To          string                     `json:"to"`
	TagID       string                     `json:"tagId"`
	Tag         string                     `json:"tag"`
	InterfaceID string                     `json:"interfaceId"`
	Weight      int                        `json:"weight"`
	Enabled     *bool                      `json:"enabled"`
	Conditions  []flowagent.MatchCondition `json:"conditions"`
	Role        string                     `json:"role"`
	TimeoutMS   int                        `json:"timeoutMs"`
	Retry       *RetryPolicy               `json:"retry"`
}

// ParseCatalogGraphs parses catalog-k8s into a lookupable flowchart model.
// Both the raw catalog and the {"version":N,"data":{...}} wrapper are accepted.
func ParseCatalogGraphs(raw []byte) (*CatalogGraphs, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return &CatalogGraphs{Flows: map[string]*FlowGraph{}, ByTag: map[string][]*GraphEdge{}}, nil
	}
	var wrapper struct {
		Data       json.RawMessage `json:"data"`
		CatalogK8s json.RawMessage `json:"catalog-k8s"`
	}
	if err := json.Unmarshal(raw, &wrapper); err == nil {
		if len(wrapper.CatalogK8s) > 0 {
			raw = wrapper.CatalogK8s
		} else if len(wrapper.Data) > 0 {
			raw = wrapper.Data
		}
	}
	var cat catalogRaw
	if err := json.Unmarshal(raw, &cat); err != nil {
		return nil, fmt.Errorf("parse catalog graphs: %w", err)
	}
	tagNames := make(map[string]string, len(cat.Tags))
	for _, t := range cat.Tags {
		if t.ID != "" && t.Name != "" {
			tagNames[t.ID] = t.Name
		}
	}
	out := &CatalogGraphs{
		Version:   uint64(cat.GraphVersion),
		VersionID: catalogVersionID(raw),
		Snapshot:  append(json.RawMessage(nil), raw...),
		Flows:     make(map[string]*FlowGraph),
		ByTag:     make(map[string][]*GraphEdge),
	}
	addFlow := func(id, name string, timeoutMS int, nodes []GraphNode, rawEdges []json.RawMessage) {
		fg := &FlowGraph{
			ID:        id,
			Name:      name,
			TimeoutMS: timeoutMS,
			Nodes:     make(map[string]*GraphNode, len(nodes)),
			ByTag:     make(map[string][]*GraphEdge),
			ByFrom:    make(map[string][]*GraphEdge),
		}
		for i := range nodes {
			n := nodes[i]
			fg.Nodes[n.ID] = &n
		}
		for _, re := range rawEdges {
			var e rawEdge
			if err := json.Unmarshal(re, &e); err != nil {
				continue
			}
			tag := e.Tag
			if tag == "" {
				tag = tagNames[e.TagID]
			}
			if tag == "" {
				tag = strings.TrimPrefix(e.TagID, "tag-")
			}
			enabled := true
			if e.Enabled != nil {
				enabled = *e.Enabled
			}
			edge := &GraphEdge{
				ID:          e.ID,
				From:        e.From,
				To:          e.To,
				TagID:       e.TagID,
				Tag:         tag,
				InterfaceID: e.InterfaceID,
				Weight:      e.Weight,
				Enabled:     enabled,
				Conditions:  e.Conditions,
				Role:        strings.ToLower(strings.TrimSpace(e.Role)),
				TimeoutMS:   e.TimeoutMS,
				Retry:       e.Retry,
				FromNode:    fg.Nodes[e.From],
				ToNode:      fg.Nodes[e.To],
			}
			if edge.Tag == "" || edge.From == "" || edge.To == "" {
				continue
			}
			fg.Edges = append(fg.Edges, edge)
			fg.ByTag[edge.Tag] = append(fg.ByTag[edge.Tag], edge)
			fg.ByFrom[edge.From] = append(fg.ByFrom[edge.From], edge)
			out.ByTag[edge.Tag] = append(out.ByTag[edge.Tag], edge)
		}
		if len(fg.Edges) > 0 {
			out.Flows[fg.ID] = fg
		}
	}
	for _, f := range cat.Flows {
		addFlow(f.ID, f.Name, f.TimeoutMS, f.Graph.Nodes, f.Graph.Edges)
	}
	if cat.Graph != nil && len(out.Flows) == 0 {
		addFlow("_graph", "Flow", 0, cat.Graph.Nodes, cat.Graph.Edges)
	}
	return out, nil
}

// IsWorkflowNode reports whether a flowchart node is owned by the central
// workflow engine (Saga coordinator, compensation, timer) rather than a
// business service. These nodes are driven directly from the flowchart;
// business services never need an SDK or workflow code.
func IsWorkflowNode(n *GraphNode) bool {
	if n == nil {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(n.Type)) {
	case "foreach", "wait", "subflow":
		return true
	}
	switch n.ServiceID {
	case "svc-workflow", "svc-timer-engine":
		return true
	}
	return false
}

// EngineOwnedTag reports whether a tag names an edge the central workflow
// engine drives itself through its durable activity queue: foreach each/after
// edges, wait entry/continuation edges and edges touching any other
// workflow-owned node. Those steps carry their own per-edge timeout/retry
// policy in processActivities, so the legacy node-retry loop must not replay
// them (a replay would bypass the queue, drop the activity's Idempotency-Key
// and re-run every fan-out item against the wrong body).
func (g *CatalogGraphs) EngineOwnedTag(tag string) bool {
	if g == nil || tag == "" {
		return false
	}
	for _, e := range g.ByTag[tag] {
		if e == nil {
			continue
		}
		if e.Role == "each" || e.Role == "after" {
			return true
		}
		if IsWorkflowNode(e.FromNode) || IsWorkflowNode(e.ToNode) {
			return true
		}
	}
	return false
}

// NodeType returns the lowercased node type ("", "foreach", "wait", ...).
func (n *GraphNode) NodeType() string {
	if n == nil {
		return ""
	}
	return strings.ToLower(strings.TrimSpace(n.Type))
}

// Foreach reads the foreach node configuration with defaults.
func (n *GraphNode) Foreach() (ForeachConfig, bool) {
	if n == nil || n.NodeType() != "foreach" {
		return ForeachConfig{}, false
	}
	cfg := ForeachConfig{Items: "$.items", Join: "all", MaxItems: 100}
	if len(n.Config) > 0 {
		_ = json.Unmarshal(n.Config, &cfg)
	}
	if strings.TrimSpace(cfg.Items) == "" {
		cfg.Items = "$.items"
	}
	cfg.Join = strings.ToLower(strings.TrimSpace(cfg.Join))
	if cfg.Join != "any" {
		cfg.Join = "all"
	}
	if cfg.MaxItems < 1 {
		cfg.MaxItems = 100
	}
	return cfg, true
}

// WaitConfig reads the wait node configuration with defaults (60s timeout).
func (n *GraphNode) Wait() (WaitConfig, bool) {
	if n == nil || n.NodeType() != "wait" {
		return WaitConfig{}, false
	}
	cfg := WaitConfig{TimeoutMS: 60000}
	if len(n.Config) > 0 {
		_ = json.Unmarshal(n.Config, &cfg)
	}
	if cfg.TimeoutMS < 1 {
		cfg.TimeoutMS = 60000
	}
	return cfg, true
}

// RetryPolicy returns the normalized retry policy of one edge.
func (e *GraphEdge) ResolvedRetry() RetryPolicy {
	p := RetryPolicy{MaxAttempts: 5, BackoffMS: 500, MaxBackoffMS: 8000}
	if e == nil || e.Retry == nil {
		return p
	}
	if e.Retry.MaxAttempts > 0 {
		p.MaxAttempts = e.Retry.MaxAttempts
	}
	if e.Retry.BackoffMS > 0 {
		p.BackoffMS = e.Retry.BackoffMS
	}
	if e.Retry.MaxBackoffMS > 0 {
		p.MaxBackoffMS = e.Retry.MaxBackoffMS
	}
	p.RetryableStatus = e.Retry.RetryableStatus
	p.NonRetryableStatus = e.Retry.NonRetryableStatus
	return p
}

// Timeout returns the per-step HTTP timeout for this edge (default 15s).
func (e *GraphEdge) Timeout() time.Duration {
	if e != nil && e.TimeoutMS > 0 {
		return time.Duration(e.TimeoutMS) * time.Millisecond
	}
	return 15 * time.Second
}

// RetryableStatus reports whether an HTTP status may be retried under this
// policy. Transport errors and timeouts are always retryable. By default 5xx,
// 408, 425 and 429 retry while other 4xx are terminal business rejections.
func (p RetryPolicy) AllowsStatus(status int) bool {
	for _, s := range p.NonRetryableStatus {
		if s == status {
			return false
		}
	}
	if len(p.RetryableStatus) > 0 {
		for _, s := range p.RetryableStatus {
			if s == status {
				return true
			}
		}
		return false
	}
	if status == 408 || status == 425 || status == 429 {
		return true
	}
	return status >= 500 && status <= 599
}

// OutgoingRole returns outgoing edges of a foreach node matching a role. When
// no edge carries an explicit role, the first enabled edge is "each" and the
// second is "after".
func (fg *FlowGraph) OutgoingRole(nodeID, role string) *GraphEdge {
	if fg == nil {
		return nil
	}
	var enabled []*GraphEdge
	for _, e := range fg.ByFrom[nodeID] {
		if e.Enabled {
			enabled = append(enabled, e)
		}
	}
	for _, e := range enabled {
		if e.Role == role {
			return e
		}
	}
	if role == "each" && len(enabled) > 0 && enabled[0].Role == "" {
		return enabled[0]
	}
	if role == "after" && len(enabled) > 1 && enabled[1].Role == "" {
		return enabled[1]
	}
	return nil
}

// EdgeForNodeBody picks the outgoing edge of a wait node whose conditions
// match the completion body, falling back to the first enabled edge.
func (g *CatalogGraphs) EdgeForNodeBody(fg *FlowGraph, nodeID string, headers map[string]string, body string) *GraphEdge {
	if g == nil || fg == nil {
		return nil
	}
	ctx := conditionContext(headers, body)
	for _, e := range fg.ByFrom[nodeID] {
		if !e.Enabled {
			continue
		}
		if matchConditions(e.Conditions, ctx) {
			return e
		}
	}
	return nil
}

// FlowForTag returns the first flowchart containing a tag.
func (g *CatalogGraphs) FlowForTag(tag string) *FlowGraph {
	if g == nil {
		return nil
	}
	for _, fg := range g.Flows {
		if len(fg.ByTag[tag]) > 0 {
			return fg
		}
	}
	return nil
}

// FlowByID returns one flowchart by id (flow-manual, flow-order-saga, flow-timer, ...).
func (g *CatalogGraphs) FlowByID(id string) *FlowGraph {
	if g == nil {
		return nil
	}
	return g.Flows[id]
}

// EdgeForTag resolves one flowchart edge for a tag, evaluating header/body
// conditions (for example x-fanout: assessment | distribution). Returns nil
// when no enabled edge matches.
func (g *CatalogGraphs) EdgeForTag(tag, flowID string, headers map[string]string, body string) *GraphEdge {
	if g == nil {
		return nil
	}
	var candidates []*GraphEdge
	if fg := g.FlowByID(flowID); fg != nil {
		candidates = fg.ByTag[tag]
	}
	if len(candidates) == 0 {
		candidates = g.ByTag[tag]
	}
	ctx := conditionContext(headers, body)
	for _, e := range candidates {
		if e.Enabled && matchConditions(e.Conditions, ctx) {
			return e
		}
	}
	return nil
}

// NextEdges returns the outgoing edges of every edge carrying tag. It tells
// the engine which tags the flowchart expects after tag succeeds.
func (g *CatalogGraphs) NextEdges(tag, flowID string) []*GraphEdge {
	if g == nil {
		return nil
	}
	var base []*GraphEdge
	if fg := g.FlowByID(flowID); fg != nil {
		base = fg.ByTag[tag]
	}
	if len(base) == 0 {
		base = g.ByTag[tag]
	}
	fg := g.FlowByID(flowID)
	if fg == nil {
		fg = g.FlowForTag(tag)
	}
	if fg == nil {
		return nil
	}
	seen := map[string]bool{}
	out := []*GraphEdge{}
	for _, e := range base {
		for _, next := range fg.ByFrom[e.To] {
			if !next.Enabled || seen[next.ID] {
				continue
			}
			seen[next.ID] = true
			out = append(out, next)
		}
	}
	return out
}

func conditionContext(headers map[string]string, body string) map[string]string {
	ctx := make(map[string]string, len(headers)+8)
	for k, v := range headers {
		ctx[strings.ToLower(k)] = v
	}
	var obj map[string]any
	if json.Unmarshal([]byte(body), &obj) == nil {
		for k, v := range obj {
			switch val := v.(type) {
			case string:
				ctx[k] = val
			case float64:
				ctx[k] = strconv.FormatFloat(val, 'f', -1, 64)
			case bool:
				ctx[k] = strconv.FormatBool(val)
			case nil:
				ctx[k] = ""
			default:
				b, _ := json.Marshal(val)
				ctx[k] = string(b)
			}
		}
	}
	return ctx
}

func matchConditions(conds []flowagent.MatchCondition, ctx map[string]string) bool {
	for _, c := range conds {
		name := c.Name
		if c.Source != "body" {
			name = strings.ToLower(name)
		}
		actual, ok := ctx[name]
		if !ok {
			actual = ""
		}
		switch c.Op {
		case "", "eq":
			if actual != c.Value {
				return false
			}
		case "ne":
			if actual == c.Value {
				return false
			}
		case "contains":
			if !strings.Contains(actual, c.Value) {
				return false
			}
		case "prefix":
			if !strings.HasPrefix(actual, c.Value) {
				return false
			}
		case "suffix":
			if !strings.HasSuffix(actual, c.Value) {
				return false
			}
		case "exists":
			if !ok {
				return false
			}
		case "not_exists":
			if ok {
				return false
			}
		case "in":
			if !containsString(c.Values, actual) {
				return false
			}
		case "not_in":
			if containsString(c.Values, actual) {
				return false
			}
		default:
			// Regex and other advanced operators are handled by the proxy route table;
			// the engine does not reject a tag on unsupported conditions.
		}
	}
	return true
}

func containsString(vals []string, want string) bool {
	for _, v := range vals {
		if v == want {
			return true
		}
	}
	return false
}
