// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// MergeConfig is the algorithm-side policy for cross-task fan-in. It only
// supplies bounds: the decision whether a set of tasks really is one business
// target is made by the decider function, not by this configuration.
type MergeConfig struct {
	Enabled      bool   `json:"enabled"`
	MatchKey     string `json:"match_key"`
	MaxMembers   int    `json:"max_members"`
	MaxWaitMs    int    `json:"max_wait_ms"`
	Decider      string `json:"decider"`
	SurvivorRule string `json:"survivor_rule"`
	EngineURL    string `json:"engine_url"`
}

func defaultMergeConfig() MergeConfig {
	return MergeConfig{
		Enabled:      false,
		MatchKey:     "group",
		MaxMembers:   8,
		MaxWaitMs:    250,
		Decider:      "same-target",
		SurvivorRule: "smallest-taskid",
		EngineURL:    "http://flow-engine.default.svc.cluster.local",
	}
}

// parseMergeConfig reads the "merge" block of the algorithm service's own
// Nacos dataId. Defaults are applied field by field so a partial config is
// safe, and a missing block disables merging entirely.
func parseMergeConfig(e *configcenter.Entry) MergeConfig {
	cfg := defaultMergeConfig()
	if e == nil || len(e.Data) == 0 || e.Deleted {
		return cfg
	}
	var raw struct {
		Merge *MergeConfig `json:"merge"`
	}
	if json.Unmarshal(e.Data, &raw) != nil || raw.Merge == nil {
		return cfg
	}
	merged := *raw.Merge
	if merged.MatchKey == "" {
		merged.MatchKey = cfg.MatchKey
	}
	if merged.MaxMembers <= 0 {
		merged.MaxMembers = cfg.MaxMembers
	}
	if merged.MaxWaitMs < 0 {
		merged.MaxWaitMs = cfg.MaxWaitMs
	}
	if merged.Decider == "" {
		merged.Decider = cfg.Decider
	}
	if merged.SurvivorRule == "" {
		merged.SurvivorRule = cfg.SurvivorRule
	}
	if merged.EngineURL == "" {
		merged.EngineURL = cfg.EngineURL
	}
	return merged
}

type mergeGroup struct {
	Indices  []int
	Survivor int
	Reason   string
}

type mergeCandidate struct {
	ctx    flowclient.Context
	body   []byte
	extra  http.Header
	path   string // algorithm entry endpoint that received this candidate
	result chan mergeDecision
}

type mergeDecision struct {
	Merged         bool
	Survivor       bool
	MergeID        string
	SurvivorTaskID string
	Emitted        bool
	Tag            string
	Downstream     int
}

type mergeBucket struct {
	items []*mergeCandidate
	first time.Time
	limit int           // effective member cap; set from the first candidate's marker
	wait  time.Duration // effective coalescing window
}

type mergeOutcome struct {
	item  *mergeCandidate
	group int
	ok    bool
	id    string
}

// merger is a Pod-local coalescer at the algorithm entry point. Requests for
// the same match key wait briefly for siblings, then the decider decides which
// ones (if any) represent one target. A bucket is Pod-local by design: v1 runs
// one algorithm replica. Buffered requests are lost on a restart, which has
// the same failure class as the in-memory manual assessment gate.
type merger struct {
	mu      sync.Mutex
	cfg     MergeConfig
	engine  string
	service *Service
	client  *http.Client
	log     *log.Logger
	buckets map[string]*mergeBucket
	decide  func([]*mergeCandidate, MergeConfig) []mergeGroup
}

func newMerger(s *Service, cfg MergeConfig) *merger {
	return &merger{
		cfg:     cfg,
		engine:  strings.TrimRight(cfg.EngineURL, "/"),
		service: s,
		client:  &http.Client{Timeout: 10 * time.Second},
		log:     s.log,
		buckets: map[string]*mergeBucket{},
		decide:  decideSameTarget,
	}
}

// Configure applies a hot-reloaded Nacos policy without dropping buffered
// requests. The change takes effect for buckets flushed after this call.
func (m *merger) Configure(cfg MergeConfig) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.cfg = cfg
	if cfg.EngineURL != "" {
		m.engine = strings.TrimRight(cfg.EngineURL, "/")
	}
}

func (m *merger) config() MergeConfig {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.cfg
}

// Run polls for expired buckets until the service shuts down.
func (m *merger) Run(ctx context.Context) {
	tick := 50 * time.Millisecond
	if cfg := m.config(); cfg.MaxWaitMs > 0 && time.Duration(cfg.MaxWaitMs)*time.Millisecond < tick {
		tick = time.Duration(cfg.MaxWaitMs) * time.Millisecond
	}
	ticker := time.NewTicker(tick)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			m.flushExpired()
		}
	}
}

// Add buffers one candidate and blocks until its bucket is flushed. A
// candidate with no match key (or with a merged chain already) is returned
// immediately as "no merge", which keeps the original behaviour byte-for-byte.
func (m *merger) Add(c *mergeCandidate) mergeDecision {
	cfg := m.config()
	// A caller that explicitly opts out of merging skips the coalescer, so
	// unselected tasks of a random-merge batch emit immediately.
	if mergeSoloFlag(c.body) {
		return mergeDecision{}
	}
	key := mergeKey(c.body, cfg.MatchKey)
	if key == "" {
		return mergeDecision{}
	}
	c.result = make(chan mergeDecision, 1)
	m.mu.Lock()
	b := m.buckets[key]
	if b == nil {
		b = &mergeBucket{first: time.Now(), limit: mergeMemberLimit(c.body, cfg), wait: mergeWait(c.body, cfg)}
		m.buckets[key] = b
	}
	b.items = append(b.items, c)
	full := len(b.items) >= b.limit
	if full {
		delete(m.buckets, key)
	}
	m.mu.Unlock()
	if full {
		m.flush(key, b.items)
	}

	// A safety net: a stuck downstream must not hang the caller forever.
	timer := time.NewTimer(20 * time.Second)
	defer timer.Stop()
	select {
	case d := <-c.result:
		return d
	case <-timer.C:
		return mergeDecision{}
	}
}

func (m *merger) flushExpired() {
	m.mu.Lock()
	now := time.Now()
	type due struct {
		key   string
		items []*mergeCandidate
	}
	var expired []due
	for key, b := range m.buckets {
		if now.Sub(b.first) >= b.wait {
			expired = append(expired, due{key, b.items})
			delete(m.buckets, key)
		}
	}
	m.mu.Unlock()
	for _, d := range expired {
		m.flush(d.key, d.items)
	}
}

// flush asks the decider for merge groups, records every accepted group, and
// only then emits the single surviving infoInfo. If recording fails the group falls
// back to ordinary single-task emission, so a flow-engine outage never invents a
// merge that cannot be displayed.
func (m *merger) flush(key string, items []*mergeCandidate) {
	if len(items) == 0 {
		return
	}
	cfg := m.config()
	groups := m.decide(items, cfg)
	groupOf := map[int]int{}
	for gi, g := range groups {
		for _, idx := range g.Indices {
			if idx >= 0 && idx < len(items) {
				groupOf[idx] = gi
			}
		}
	}

	outcomes := make([]mergeOutcome, len(items))
	for i, item := range items {
		gi, grouped := groupOf[i]
		outcomes[i] = mergeOutcome{item: item, group: gi, ok: grouped}
	}
	// Record all groups before emitting anything: one decision either applies
	// to every member or to none.
	for gi, g := range groups {
		if len(g.Indices) < 2 {
			continue
		}
		id := newMergeID()
		rec := m.mergeRecord(items, g, id, cfg)
		body, _ := json.Marshal(rec)
		req, err := http.NewRequest(http.MethodPost, m.engine+"/api/v1/flows/merge", bytes.NewReader(body))
		if err != nil {
			m.fallback(outcomes, gi)
			continue
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := m.client.Do(req)
		if err != nil {
			m.log.Printf("merge %s: flow-engine record failed: %v", id, err)
			m.fallback(outcomes, gi)
			continue
		}
		code := resp.StatusCode
		resp.Body.Close()
		if code < 200 || code >= 300 {
			m.log.Printf("merge %s: flow-engine returned %d", id, code)
			m.fallback(outcomes, gi)
			continue
		}
		for i := range outcomes {
			if outcomes[i].group == gi {
				outcomes[i].ok, outcomes[i].id = true, id
			}
		}
	}

	for _, o := range outcomes {
		if !o.ok {
			o.item.result <- mergeDecision{}
			continue
		}
	}
	// Emit one downstream call per accepted group, from its survivor only.
	for gi, g := range groups {
		id := ""
		for _, o := range outcomes {
			if o.group == gi && o.ok {
				id = o.id
				break
			}
		}
		if id == "" {
			continue
		}
		survivor := items[g.Survivor]
		tag := m.service.outputTagFromCatalog(entryPath(items[g.Survivor]), survivor.body)
		mergeBody := m.mergeBody(survivor.body, items, g, id, tag, cfg)
		_, status, err := m.service.callDownstream(survivor.ctx, tag, mergeBody, survivor.extra)
		if err != nil {
			m.log.Printf("merge %s: survivor emit failed: %v", id, err)
		}
		for i, o := range outcomes {
			if o.group != gi || !o.ok {
				continue
			}
			o.item.result <- mergeDecision{
				Merged: true, Survivor: i == g.Survivor, MergeID: id,
				SurvivorTaskID: items[g.Survivor].ctx.TaskID,
				Emitted:        i == g.Survivor, Tag: tag, Downstream: status,
			}
		}
	}
}

func (m *merger) fallback(outcomes []mergeOutcome, gi int) {
	for i := range outcomes {
		if outcomes[i].group == gi {
			outcomes[i].ok = false
		}
	}
}

// mergeBody adds the markers that travel with the surviving infoInfo. WithJSONFields
// is applied again by every downstream hop, so the markers reach Fusion,
// Assessment and Distribution without those services knowing about merges.
func (m *merger) mergeBody(survivorBody []byte, items []*mergeCandidate, g mergeGroup, id, tag string, cfg MergeConfig) []byte {
	members := make([]map[string]string, 0, len(g.Indices))
	for _, idx := range g.Indices {
		members = append(members, map[string]string{
			"taskid": items[idx].ctx.TaskID,
			"spanid": items[idx].ctx.SpanID,
		})
	}
	return flowclient.WithJSONFields(survivorBody, map[string]any{
		"merge_id":       id,
		"merge_point":    flowFromBody(survivorBody) + ":" + entryPath(items[g.Survivor]),
		"merge_next_tag": tag,
		"merge_survivor": items[g.Survivor].ctx.TaskID,
		"merge_members":  members,
		"merge_reason":   g.Reason,
		"merge_rule":     cfg.SurvivorRule,
	})
}

func (m *merger) mergeRecord(items []*mergeCandidate, g mergeGroup, id string, cfg MergeConfig) map[string]any {
	members := make([]map[string]string, 0, len(g.Indices))
	for _, idx := range g.Indices {
		members = append(members, map[string]string{
			"taskid": items[idx].ctx.TaskID,
			"spanid": items[idx].ctx.SpanID,
		})
	}
	tag := m.service.outputTagFromCatalog(entryPath(items[g.Survivor]), items[g.Survivor].body)
	return map[string]any{
		"merge_id":        id,
		"survivor_taskid": items[g.Survivor].ctx.TaskID,
		"survivor_spanid": items[g.Survivor].ctx.SpanID,
		"flow_type":       flowFromBody(items[g.Survivor].body),
		"group":           jsonField(items[g.Survivor].body, cfg.MatchKey),
		"merge_point":     flowFromBody(items[g.Survivor].body) + ":" + entryPath(items[g.Survivor]),
		"merge_next_tag":  tag,
		"decider":         cfg.Decider,
		"decider_rule":    cfg.SurvivorRule,
		"reason":          g.Reason,
		"members":         members,
	}
}

func newMergeID() string {
	return "m-" + time.Now().Format("20060102-150405") + "-" + flowclient.NewID()[:8]
}

// entryPath is the algorithm endpoint a candidate arrived on. Older callers
// that do not carry the path still map to the original info endpoint.
func entryPath(c *mergeCandidate) string {
	if c == nil || c.path == "" {
		return "/processInfo"
	}
	return c.path
}

// mergeKey is the bucket key. An empty key means "no grouping metadata", so
// unrelated tasks are never merged by accident. A caller (the Test Launch
// page) may supply an explicit merge_key to choose exactly which tasks share
// a bucket: selected tasks share the batch label while unselected tasks carry
// merge_solo = true and skip the coalescer entirely. When merge_key is absent
// the configured match_key still applies for other callers.
func mergeKey(body []byte, matchKey string) string {
	flow := flowFromBody(body)
	group := jsonField(body, "merge_key")
	if group == "" {
		group = jsonField(body, matchKey)
	}
	if group == "" {
		group = jsonField(body, "group")
	}
	if group == "" {
		group = jsonField(body, "group_id")
	}
	if group == "" {
		return ""
	}
	return flow + "|" + group
}

// mergeSoloFlag reports the caller's explicit "do not merge" marker. It is
// set on the tasks that are not part of a Test Launch random merge subset.
func mergeSoloFlag(body []byte) bool {
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil {
		return false
	}
	raw, ok := obj["merge_solo"]
	if !ok {
		return false
	}
	var b bool
	if json.Unmarshal(raw, &b) == nil {
		return b
	}
	return jsonIntField(body, "merge_solo") == 1
}

// jsonIntField reads a top-level numeric field from a JSON body. Unlike
// jsonField it accepts both a JSON number and a quoted number, so a caller
// can send merge_max_members as either form.
func jsonIntField(body []byte, key string) int {
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil {
		return 0
	}
	raw, ok := obj[key]
	if !ok {
		return 0
	}
	var n int
	if json.Unmarshal(raw, &n) == nil {
		return n
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if parsed, err := strconv.Atoi(s); err == nil {
			return parsed
		}
	}
	return 0
}

// mergeMemberLimit reads the optional per-batch cap from the launch marker.
// A marker can raise the cap above the Nacos default so the Test Launch page
// can request a large random merge group, but it can never exceed 100 and
// never drops below two (a one-member group is not a merge).
func mergeMemberLimit(body []byte, cfg MergeConfig) int {
	limit := jsonIntField(body, "merge_max_members")
	if limit <= 0 {
		limit = cfg.MaxMembers
	}
	if limit < 2 {
		limit = 2
	}
	if limit > maxLaunchMergeMembers {
		limit = maxLaunchMergeMembers
	}
	return limit
}

const maxLaunchMergeMembers = 100

// mergeWait reads the optional per-batch coalescing window from the launch
// marker, clamped to 10 seconds so a stuck batch cannot occupy a bucket.
func mergeWait(body []byte, cfg MergeConfig) time.Duration {
	wait := time.Duration(cfg.MaxWaitMs) * time.Millisecond
	if raw := jsonIntField(body, "merge_max_wait_ms"); raw > 0 {
		wait = time.Duration(raw) * time.Millisecond
	}
	if wait < time.Millisecond {
		wait = time.Millisecond
	}
	if wait > 10*time.Second {
		wait = 10 * time.Second
	}
	return wait
}

func flowFromBody(body []byte) string {
	f := stringField(body)
	if f == "" {
		return "info"
	}
	return strings.ToLower(f)
}

// decideSameTarget is the demo decider. The bucket already groups tasks by
// group id; this function makes the business decision: within one group,
// tasks with different target ids are NOT one target and must stay separate.
// A real deployment replaces only this function.
func decideSameTarget(items []*mergeCandidate, cfg MergeConfig) []mergeGroup {
	byTarget := map[string][]int{}
	for i, c := range items {
		target := jsonField(c.body, "target_id")
		if target == "" {
			target = jsonField(c.body, "target")
		}
		if target == "" {
			target = "*" // no target id: the whole group is one candidate target
		}
		byTarget[target] = append(byTarget[target], i)
	}
	targets := make([]string, 0, len(byTarget))
	for t := range byTarget {
		targets = append(targets, t)
	}
	sort.Strings(targets)
	var out []mergeGroup
	for _, target := range targets {
		indices := byTarget[target]
		if len(indices) < 2 {
			continue
		}
		survivor := 0
		switch cfg.SurvivorRule {
		case "largest-taskid":
			for _, idx := range indices {
				if items[idx].ctx.TaskID > items[survivor].ctx.TaskID {
					survivor = idx
				}
			}
		default:
			for _, idx := range indices {
				if items[idx].ctx.TaskID < items[survivor].ctx.TaskID {
					survivor = idx
				}
			}
		}
		reason := fmt.Sprintf("algorithm grouped %d info calls as target %s", len(indices), target)
		if target == "*" {
			reason = fmt.Sprintf("algorithm grouped %d info calls by group", len(indices))
		}
		out = append(out, mergeGroup{Indices: indices, Survivor: survivor, Reason: reason})
	}
	return out
}
