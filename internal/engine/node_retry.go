// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

// Node modes and automatic retry.
//
// Every node in the orchestration graph is either AUTO or MANUAL. An AUTO
// node is expected to call its downstream service by itself; only when that
// call returns a non-2xx status (for example the downstream is down) does the
// tracking service re-issue the recorded call through an the /output
// listener on behalf of the upstream node. A slow but successful call is left
// alone, and a MANUAL node waits for a human decision and is never retried.
//
// Retry is deliberately a management action over the existing replay
// transport, not a synthetic trace event: re-issuing through /output/{tag} is
// the only way to produce real trace events for the new attempt.

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

const (
	NodeModeAuto   = "auto"
	NodeModeManual = "manual"

	// DataIds in the config center. routes-k8s is already watched by every
	// flow-agent; the engine reads the same routing table to attribute a tag
	// to the node it enters.
	NodeModesKey = "node-modes"
	RoutesKey    = "routes-k8s"
	CatalogKey   = "catalog-k8s"

	// RetryBodyField* ride in the business body. Services merge JSON objects at
	// every hop, so the retry count survives to the terminal call even when the
	// first event the engine sees is a response event.
	RetryBodyFieldOf     = "retry_of"
	RetryBodyFieldCount  = "retry_count"
	RetryBodyFieldMax    = "retry_max"
	RetryBodyFieldReason = "retry_reason"
)

// NodeModes is the node-modes dataId. Services is keyed by the Kubernetes
// service name (the first label of the cluster address), e.g.
// "info-assessment-service". Unlisted services use Default.
type NodeModes struct {
	Default         string            `json:"default"`
	Services        map[string]string `json:"services"`
	Timeouts        map[string]int    `json:"timeouts"`
	MaxRetries      int               `json:"max_retries"`
	TimeoutSeconds  int               `json:"timeout_seconds"`
	IntervalSeconds int               `json:"interval_seconds"`
}

// DefaultNodeModes is the shipped policy: Info Assessment is the only
// MANUAL node, every other node is AUTO, and an AUTO node that returns a
// non-2xx status may be retried three times, spaced by the retry interval.
func DefaultNodeModes() NodeModes {
	return NodeModes{
		Default:         NodeModeAuto,
		Services:        map[string]string{"info-assessment-service": NodeModeManual},
		MaxRetries:      3,
		TimeoutSeconds:  30,
		IntervalSeconds: 30,
	}
}

func (m NodeModes) normalized() NodeModes {
	d := DefaultNodeModes()
	if strings.EqualFold(strings.TrimSpace(m.Default), NodeModeManual) {
		m.Default = NodeModeManual
	} else {
		m.Default = NodeModeAuto
	}
	if m.Services == nil {
		m.Services = map[string]string{}
	}
	services := map[string]string{}
	for k, v := range d.Services {
		services[serviceKey(k)] = v
	}
	for k, v := range m.Services {
		mode := strings.ToLower(strings.TrimSpace(v))
		if mode != NodeModeManual && mode != NodeModeAuto {
			continue
		}
		services[serviceKey(k)] = mode
	}
	m.Services = services
	timeouts := map[string]int{}
	for k, v := range m.Timeouts {
		if v > 0 {
			timeouts[serviceKey(k)] = v
		}
	}
	m.Timeouts = timeouts
	if m.MaxRetries <= 0 || m.MaxRetries > 10 {
		m.MaxRetries = d.MaxRetries
	}
	if m.TimeoutSeconds <= 0 {
		m.TimeoutSeconds = d.TimeoutSeconds
	}
	if m.IntervalSeconds <= 0 {
		m.IntervalSeconds = d.IntervalSeconds
	}
	return m
}

func (m NodeModes) timeout() time.Duration  { return time.Duration(m.TimeoutSeconds) * time.Second }
func (m NodeModes) interval() time.Duration { return time.Duration(m.IntervalSeconds) * time.Second }

// timeoutFor returns the configured downstream timeout for a service. The
// per-service value comes from the registry's node-modes dataId; the
// orchestration graph can override it on the individual flow node.
func (m NodeModes) timeoutFor(service string) time.Duration {
	if v, ok := m.Timeouts[serviceKey(service)]; ok && v > 0 {
		return time.Duration(v) * time.Second
	}
	return m.timeout()
}

// nodePolicy is the execution policy set during visual orchestration. It is
// stored on the graph node, so it travels with the flow rather than living in
// a separate global config.
type nodePolicy struct {
	Mode           string        `json:"mode"`
	TimeoutSeconds int           `json:"timeout_seconds"`
	Timeout        time.Duration `json:"-"`
}

// parseCatalogPolicies reads mode and timeout from every non-leaf node of the
// saved catalog graph. Leaf nodes are notification-only and never carry a
// retry policy. A service used by several flows keeps the first explicit
// policy found; unlisted services fall back to the registry node-modes key.
func parseCatalogPolicies(e *configcenter.Entry) map[string]nodePolicy {
	out := map[string]nodePolicy{}
	if e == nil || len(e.Data) == 0 {
		return out
	}
	type catalogNode struct {
		ID             string `json:"id"`
		ServiceID      string `json:"serviceId"`
		End            bool   `json:"end"`
		Mode           string `json:"mode"`
		TimeoutSeconds int    `json:"timeout_seconds"`
	}
	type catalogEdge struct {
		From   string `json:"from"`
		To     string `json:"to"`
		Hidden bool   `json:"hidden"`
	}
	type catalogGraph struct {
		Nodes []catalogNode `json:"nodes"`
		Edges []catalogEdge `json:"edges"`
	}
	type catalogFlow struct {
		Graph catalogGraph `json:"graph"`
	}
	var data struct {
		Services []struct {
			ID      string `json:"id"`
			Address string `json:"address"`
		} `json:"services"`
		Flows []catalogFlow `json:"_flows"`
		Graph catalogGraph  `json:"_graph"`
	}
	if json.Unmarshal(e.Data, &data) != nil {
		return out
	}
	addressByID := map[string]string{}
	for _, svc := range data.Services {
		addressByID[svc.ID] = svc.Address
	}
	graphs := []catalogGraph{data.Graph}
	for _, f := range data.Flows {
		graphs = append(graphs, f.Graph)
	}
	for _, g := range graphs {
		outgoing := map[string]bool{}
		for _, edge := range g.Edges {
			if !edge.Hidden {
				outgoing[edge.From] = true
			}
		}
		for _, n := range g.Nodes {
			if n.End || !outgoing[n.ID] || n.ServiceID == "" {
				continue
			}
			key := serviceKey(addressByID[n.ServiceID])
			if key == "" {
				key = serviceKey(n.ServiceID)
			}
			if key == "" {
				continue
			}
			mode := strings.ToLower(strings.TrimSpace(n.Mode))
			if mode != NodeModeAuto && mode != NodeModeManual {
				continue
			}
			p := out[key]
			p.Mode = mode
			if n.TimeoutSeconds > 0 {
				p.TimeoutSeconds = n.TimeoutSeconds
			}
			out[key] = p
		}
	}
	return out
}

// effectivePolicy merges the registry policy with the orchestration policy.
// The graph node wins; a service with several downstream targets uses the
// longest timeout and is disqualified if any target is MANUAL.
func effectivePolicy(m NodeModes, catalog map[string]nodePolicy, keys []string) nodePolicy {
	var out nodePolicy
	for _, k := range keys {
		mode := m.Mode(k)
		timeout := m.timeoutFor(k)
		if p, ok := catalog[k]; ok {
			if p.Mode != "" {
				mode = p.Mode
			}
			if p.TimeoutSeconds > 0 {
				timeout = time.Duration(p.TimeoutSeconds) * time.Second
			}
		}
		if isManualMode(mode) {
			return nodePolicy{Mode: mode}
		}
		if out.Mode == "" {
			out.Mode = mode
		}
		if timeout > out.Timeout {
			out.Timeout = timeout
		}
	}
	return out
}

// Mode resolves the mode of the node that a call entered.
func (m NodeModes) Mode(service string) string {
	if v, ok := m.Services[serviceKey(service)]; ok {
		return v
	}
	return m.Default
}

func isManualMode(v string) bool { return strings.EqualFold(strings.TrimSpace(v), NodeModeManual) }

// serviceKey maps a cluster address or a plain service name to the canonical
// key used in the node-modes config and in the UI catalog.
func serviceKey(address string) string {
	s := strings.ToLower(strings.TrimSpace(address))
	if i := strings.IndexByte(s, '.'); i >= 0 {
		s = s[:i]
	}
	return s
}

func parseNodeModes(e *configcenter.Entry) NodeModes {
	m := DefaultNodeModes().normalized()
	if e != nil && len(e.Data) > 0 {
		var raw NodeModes
		if json.Unmarshal(e.Data, &raw) == nil {
			m = raw.normalized()
		}
	}
	return m
}

type routeTarget struct {
	Service string `json:"service"`
}

type routeItem struct {
	Tag     string        `json:"tag"`
	Targets []routeTarget `json:"targets"`
}

// parseTagServices builds tag -> node service keys from routes-k8s. The dataId
// is normally a bare array; accept an object with a "routes" array too.
func parseTagServices(e *configcenter.Entry) map[string][]string {
	out := map[string][]string{}
	if e == nil || len(e.Data) == 0 {
		return out
	}
	var routes []routeItem
	if json.Unmarshal(e.Data, &routes) != nil {
		var wrapper struct {
			Routes []routeItem `json:"routes"`
		}
		if json.Unmarshal(e.Data, &wrapper) == nil {
			routes = wrapper.Routes
		}
	}
	for _, r := range routes {
		if r.Tag == "" {
			continue
		}
		for _, t := range r.Targets {
			key := serviceKey(t.Service)
			if key == "" {
				continue
			}
			found := false
			for _, existing := range out[r.Tag] {
				if existing == key {
					found = true
					break
				}
			}
			if !found {
				out[r.Tag] = append(out[r.Tag], key)
			}
		}
	}
	return out
}

type retryAttempt struct {
	Count  int       `json:"count"`
	Max    int       `json:"max"`
	Tag    string    `json:"tag"`
	Reason string    `json:"reason"`
	NextAt time.Time `json:"next_at"`
}

// NodeRetryManager watches the node policy and periodically re-issues calls
// that entered an AUTO node and returned a non-2xx status.
type NodeRetryManager struct {
	server        *HTTPServer
	modesClient   *configcenter.Client
	routesClient  *configcenter.Client
	catalogClient *configcenter.Client
	modes         atomic.Value // NodeModes
	tagServices   atomic.Value // map[string][]string
	policies      atomic.Value // map[string]nodePolicy
	mu            sync.Mutex
	attempts      map[string]*retryAttempt
	wg            sync.WaitGroup
}

func NewNodeRetryManager(s *HTTPServer, modesClient, routesClient *configcenter.Client, catalogClient ...*configcenter.Client) *NodeRetryManager {
	m := &NodeRetryManager{
		server:       s,
		modesClient:  modesClient,
		routesClient: routesClient,
		attempts:     map[string]*retryAttempt{},
	}
	if len(catalogClient) > 0 {
		m.catalogClient = catalogClient[0]
	}
	m.modes.Store(DefaultNodeModes().normalized())
	m.tagServices.Store(parseTagServices(nil))
	m.policies.Store(map[string]nodePolicy{})
	m.refreshConfig()
	return m
}

// WithNodeRetry enables automatic retry. The clients are owned by main, which
// also starts their Watch goroutines. An optional catalog client supplies the
// per-node mode and timeout configured in the visual orchestration page.
func (s *HTTPServer) WithNodeRetry(modesClient, routesClient *configcenter.Client, catalogClient ...*configcenter.Client) *HTTPServer {
	s.nodeRetry = NewNodeRetryManager(s, modesClient, routesClient, catalogClient...)
	return s
}

func (m *NodeRetryManager) currentModes() NodeModes {
	if v, ok := m.modes.Load().(NodeModes); ok {
		return v
	}
	return DefaultNodeModes().normalized()
}

func (m *NodeRetryManager) currentTagServices() map[string][]string {
	if v, ok := m.tagServices.Load().(map[string][]string); ok {
		return v
	}
	return map[string][]string{}
}

func (m *NodeRetryManager) currentPolicies() map[string]nodePolicy {
	if v, ok := m.policies.Load().(map[string]nodePolicy); ok {
		return v
	}
	return map[string]nodePolicy{}
}

func (m *NodeRetryManager) refreshConfig() {
	if m.modesClient != nil {
		m.modes.Store(parseNodeModes(m.modesClient.Entry()))
	}
	if m.routesClient != nil {
		m.tagServices.Store(parseTagServices(m.routesClient.Entry()))
	}
	if m.catalogClient != nil {
		m.policies.Store(parseCatalogPolicies(m.catalogClient.Entry()))
	}
}

// Run is the periodic retry loop. The ticker is finer than the retry interval
// so a timeout is noticed promptly; the per-attempt NextAt keeps the retries
// periodic at the configured interval.
func (m *NodeRetryManager) Run(ctx context.Context) {
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.tick(ctx)
		}
	}
}

func (m *NodeRetryManager) tick(ctx context.Context) {
	m.refreshConfig()
	modes := m.currentModes()
	tagServices := m.currentTagServices()
	policies := m.currentPolicies()
	now := time.Now()
	for _, f := range m.server.store.List(-1) {
		if !retryableFlow(f) {
			continue
		}
		st, reason := failedStep(f, modes, tagServices, policies, m.server.store.IsCompleteTag)
		if st == nil {
			continue
		}
		// Flowchart edges owned by the durable activity queue (foreach items,
		// wait continuations, engine-driven nodes) are retried by the engine
		// with the edge's own policy and idempotency key. Replaying them here
		// would bypass that queue and turn a non-retryable rejection into a
		// stream of raw calls without fan-out metadata.
		if m.engineOwnedTag(st.Tag) {
			continue
		}
		key := f.TaskID + "|" + st.Tag
		m.mu.Lock()
		a := m.attempts[key]
		if a == nil {
			a = &retryAttempt{}
			m.attempts[key] = a
		}
		if a.Count >= modes.MaxRetries || now.Before(a.NextAt) {
			m.mu.Unlock()
			continue
		}
		count := a.Count + 1
		a.Count, a.Max, a.Tag, a.Reason = count, modes.MaxRetries, st.Tag, reason
		a.NextAt = now.Add(modes.interval())
		m.mu.Unlock()

		m.server.store.MarkRetry(f.TaskID, count, modes.MaxRetries, st.Tag, reason)
		log.Printf("auto retry %d/%d taskid=%s tag=%s reason=%s", count, modes.MaxRetries, f.TaskID, st.Tag, reason)
		flow, step, n, why := f, st, count, reason
		m.wg.Add(1)
		go func() {
			defer m.wg.Done()
			if err := m.attempt(ctx, flow, step, n, modes, why); err != nil {
				log.Printf("auto retry %d/%d taskid=%s tag=%s failed: %v", n, modes.MaxRetries, flow.TaskID, step.Tag, err)
			}
		}()
	}
}

// engineOwnedTag reports whether the workflow graph assigns the tag's retry
// policy to the durable activity queue rather than the legacy node retry.
func (m *NodeRetryManager) engineOwnedTag(tag string) bool {
	if m == nil || m.server == nil || m.server.workflow == nil {
		return false
	}
	return m.server.workflow.Graphs().EngineOwnedTag(tag)
}

// retryableFlow keeps terminal and merged-out tasks out of the retry loop.
// Failed tasks are included: a failed AUTO node is precisely what retry fixes.
func retryableFlow(f *Flow) bool {
	switch f.Status {
	case StatusCompleted, StatusTerminated, StatusMerged, StatusCancelled, StatusCompensated:
		return false
	}
	return f.MergeRole != MergeRoleMember
}

// failedStep returns the tail call whose AUTO node returned a non-2xx status.
// A successful call is never retried just because it was slow: a MANUAL node
// is allowed to wait indefinitely, and terminal tags are expected to stop the
// chain, so both are excluded.
func failedStep(f *Flow, m NodeModes, tagServices map[string][]string, policies map[string]nodePolicy, complete func(string) bool) (*Step, string) {
	if len(f.Steps) == 0 {
		return nil, ""
	}
	st := f.Steps[len(f.Steps)-1]
	if st.Tag == "" || st.Tag == TerminatedTag || complete(st.Tag) {
		return nil, ""
	}
	// Every Saga tag is owned by the workflow engine: forward branches are
	// evaluated by SagaCoordinator, and undo/commit/trigger tags are driven by
	// CompensationEngine and the unified activity queue. Generic node replay
	// here would re-run a failed branch after compensation was already decided
	// and create a second forward call inside the same transaction.
	if txRoleForTag(st.Tag) != "" {
		return nil, ""
	}
	keys := tagServices[st.Tag]
	if len(keys) == 0 {
		return nil, "" // unknown tag: cannot attribute the call to a node
	}
	policy := effectivePolicy(m, policies, keys)
	if isManualMode(policy.Mode) {
		return nil, ""
	}
	if st.State != StepError {
		return nil, ""
	}
	// 429 is overload shedding, not a failure of the business call. Retrying it
	// would amplify traffic exactly when the system is already saturated.
	if strings.TrimSpace(st.Status) == "429" {
		return nil, ""
	}
	return st, "downstream returned HTTP " + st.Status
}

// retryBody prefers the failed call's own payload, but falls back to the
// closest upstream business payload when the recorded request body was lost
// (for example a 504 response that arrived without its request-phase event).
func retryBody(f *Flow, st *Step, fields map[string]any) []byte {
	idx := len(f.Steps) - 1
	for i, s := range f.Steps {
		if s.SpanID == st.SpanID {
			idx = i
			break
		}
	}
	for i := idx; i >= 0; i-- {
		b := []byte(f.Steps[i].RequestBody)
		var obj map[string]any
		if len(b) > 0 && json.Unmarshal(b, &obj) == nil && obj != nil {
			return flowclient.WithJSONFields(b, fields)
		}
	}
	return flowclient.WithJSONFields(nil, fields)
}

func (m *NodeRetryManager) attempt(ctx context.Context, f *Flow, st *Step, count int, modes NodeModes, reason string) error {
	fields := map[string]any{
		RetryBodyFieldOf:     st.Tag,
		RetryBodyFieldCount:  count,
		RetryBodyFieldMax:    modes.MaxRetries,
		RetryBodyFieldReason: reason,
		// A fresh run id makes the read model replace the stale tail from this
		// node onward with the newly traced attempt.
		ReplayBodyFieldRun:  flowclient.NewID(),
		ReplayBodyFieldFrom: st.Tag,
		ReplayBodyFieldMode: "retry",
	}
	body := retryBody(f, st, fields)
	target := strings.TrimRight(m.server.replay.OutputURL, "/") + "/output/" + st.Tag
	reqCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("build retry request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(flowclient.HeaderTaskID, f.TaskID)
	req.Header.Set(flowclient.HeaderSpanID, flowclient.NewID())
	req.Header.Set(flowclient.HeaderParentSpanID, st.ParentSpanID)
	if fanout := jsonStringField(body, "fanout_target"); fanout != "" {
		req.Header.Set(HeaderFanoutTarget, fanout)
	}
	resp, err := m.server.replay.HTTPClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
	log.Printf("auto retry delivered taskid=%s tag=%s count=%d/%d downstream=%d", f.TaskID, st.Tag, count, modes.MaxRetries, resp.StatusCode)
	if resp.StatusCode >= 400 {
		return fmt.Errorf("downstream %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	return nil
}

// waitAttempts is used by tests to drain in-flight retry goroutines.
func (m *NodeRetryManager) waitAttempts() { m.wg.Wait() }

// RunNodeRetry starts the automatic retry loop when the feature is enabled.
func (s *HTTPServer) RunNodeRetry(ctx context.Context) {
	if s.nodeRetry != nil {
		s.nodeRetry.Run(ctx)
	}
}

func (m *NodeRetryManager) snapshot() []retryAttempt {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]retryAttempt, 0, len(m.attempts))
	for _, a := range m.attempts {
		out = append(out, *a)
	}
	return out
}

// nodeModesConfig serves the effective policy so the tracking and registry
// pages annotate the same nodes the retry loop protects.
func (s *HTTPServer) nodeModesConfig(w http.ResponseWriter, _ *http.Request) {
	modes := DefaultNodeModes().normalized()
	tags := map[string][]string{}
	if s.nodeRetry != nil {
		modes = s.nodeRetry.currentModes()
		tags = s.nodeRetry.currentTagServices()
	}
	policies := map[string]nodePolicy{}
	if s.nodeRetry != nil {
		policies = s.nodeRetry.currentPolicies()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"default":          modes.Default,
		"services":         modes.Services,
		"timeouts":         modes.Timeouts,
		"max_retries":      modes.MaxRetries,
		"timeout_seconds":  modes.TimeoutSeconds,
		"interval_seconds": modes.IntervalSeconds,
		"tag_services":     tags,
		"node_policies":    policies,
	})
}

func (s *HTTPServer) nodeRetryStatus(w http.ResponseWriter, _ *http.Request) {
	retries := []retryAttempt{}
	if s.nodeRetry != nil {
		retries = s.nodeRetry.snapshot()
	}
	writeJSON(w, http.StatusOK, map[string]any{"retries": retries})
}
