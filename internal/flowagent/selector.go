// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
)

// Decision headers carry one dispatch decision through the traced chain. They
// are structured identifiers, never free-form addresses: the physical target
// is always taken from the route table.
const (
	DecisionIDHeader         = "x-flow-decision-id"
	DecisionChosenHeader     = "x-flow-decision-chosen"
	DecisionSourceHeader     = "x-flow-decision-source"
	DecisionConfidenceHeader = "x-flow-decision-confidence"
	DecisionReasonHeader     = "x-flow-decision-reason"
	SelectorHintHeader       = "x-flow-selector-hint"
	decisionHeaderPrefix     = "x-flow-decision-"
)

// SelectionCandidate is one logical capability plus the deterministic target
// that implements it. A selector only ranks Capability; Target is resolved by
// the route table, so Service recreation and IP churn stay out of the decision.
type SelectionCandidate struct {
	Capability string
	Target     Target
	Meta       Capability
}

// SelectionInput is everything an analysis step is allowed to see. Note there
// are no IP addresses, ports or free-form downstream URLs here.
type SelectionInput struct {
	Tag           string
	Contract      string
	TaskID        string
	Features      map[string]string
	Candidates    []SelectionCandidate
	Hint          string
	MinConfidence float64
}

// Decision is the structured output of a selector. DecisionID is derived
// deterministically so retries, compensation and replay reuse the same choice.
type Decision struct {
	Chosen     string             `json:"chosen"`
	Source     string             `json:"source"`
	Confidence float64            `json:"confidence"`
	Reason     string             `json:"reason"`
	DecisionID string             `json:"decision_id"`
	Scores     map[string]float64 `json:"scores,omitempty"`
}

// Selector is the pluggable decision point. The default implementation is a
// local structured analysis; a real LLM-backed selector can replace it as long
// as it returns a capability ID from the supplied candidate whitelist.
type Selector interface {
	Select(SelectionInput) (Decision, error)
}

// AnalysisSelector stands in for an LLM analysis step: it combines payload
// features with declared capability metadata into a structured score. It is
// deterministic, cheap and always offline-capable, which makes it a safe
// default and a safe fallback for a remote model.
type AnalysisSelector struct{}

// DefaultSelector can be swapped for an LLM-backed implementation without
// touching the proxy path.
var DefaultSelector Selector = AnalysisSelector{}

var errNoCandidates = errors.New("no selectable candidates")

// Select scores every candidate and returns the best one. Hint is an optional
// external analysis result (for example an LLM's chosen capability ID); it is
// validated against the candidate whitelist by the adjudication layer.
func (AnalysisSelector) Select(in SelectionInput) (Decision, error) {
	if len(in.Candidates) == 0 {
		return Decision{}, errNoCandidates
	}
	for _, hint := range []string{strings.TrimSpace(in.Hint), strings.TrimSpace(in.Features["selector_hint"])} {
		if hint == "" {
			continue
		}
		for _, c := range in.Candidates {
			if strings.EqualFold(c.Capability, hint) {
				scores := map[string]float64{c.Capability: 1}
				return Decision{
					Chosen:     c.Capability,
					Source:     "hint",
					Confidence: 0.95,
					Reason:     "external analysis selected " + c.Capability,
					Scores:     scores,
				}, nil
			}
		}
		// An unknown hint is untrusted: ignore it and let the local analysis
		// decide instead of failing the request.
	}
	scores := make(map[string]float64, len(in.Candidates))
	reasons := make(map[string]string, len(in.Candidates))
	first, second, chosen, why := 0.0, 0.0, "", ""
	for _, c := range in.Candidates {
		s, reason := scoreCandidate(c, in.Features)
		scores[c.Capability] = s
		reasons[c.Capability] = reason
		if s > first {
			second, first, chosen, why = first, s, c.Capability, reason
		} else if s > second {
			second = s
		}
	}
	confidence := math.Min(0.99, 0.6+(first-second)*0.6)
	return Decision{
		Chosen:     chosen,
		Source:     "analysis",
		Confidence: confidence,
		Reason:     why,
		Scores:     scores,
	}, nil
}

func scoreCandidate(c SelectionCandidate, f map[string]string) (float64, string) {
	profile := strings.ToLower(strings.TrimSpace(f["data_profile"]))
	if profile == "" {
		profile = f["profile"]
	}
	if profile == "" {
		profile = "balanced"
	}
	quality := c.Meta.Quality
	if quality <= 0 {
		quality = 0.7
	}
	score := quality
	parts := []string{"quality " + strconv.FormatFloat(quality, 'f', 2, 64)}
	for _, s := range c.Meta.Strengths {
		if strings.EqualFold(strings.TrimSpace(s), profile) {
			score += 0.30
			parts = append(parts, "profile "+profile)
			break
		}
	}
	if p, err := strconv.Atoi(strings.TrimSpace(f["priority"])); err == nil {
		switch {
		case p <= 3:
			score += quality * 0.15
			parts = append(parts, "high priority")
		case p >= 8:
			score -= c.Meta.Cost * 0.08
		}
	}
	if (profile == "realtime" || profile == "low-latency") && c.Meta.LatencyMS > 0 {
		score += 0.2 * (1 - math.Min(float64(c.Meta.LatencyMS)/500, 1))
		parts = append(parts, "latency "+strconv.Itoa(int(c.Meta.LatencyMS))+"ms")
	}
	if c.Meta.Cost > 0 {
		score -= c.Meta.Cost * 0.02
	}
	return score, strings.Join(parts, ", ")
}

// decisionID hashes only deterministic inputs, so the same task, features and
// candidate set always yield the same decision and id.
func decisionID(in SelectionInput, d Decision) string {
	keys := make([]string, 0, len(in.Features))
	for k := range in.Features {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	caps := make([]string, 0, len(in.Candidates))
	for _, c := range in.Candidates {
		caps = append(caps, c.Capability)
	}
	sort.Strings(caps)
	var b strings.Builder
	b.WriteString(in.Tag)
	b.WriteByte('|')
	b.WriteString(in.Contract)
	b.WriteByte('|')
	b.WriteString(in.TaskID)
	b.WriteByte('|')
	for _, k := range keys {
		b.WriteString(k + "=" + in.Features[k] + ";")
	}
	b.WriteByte('|')
	b.WriteString(strings.Join(caps, ","))
	b.WriteByte('|')
	b.WriteString(d.Chosen)
	sum := sha256.Sum256([]byte(b.String()))
	return hex.EncodeToString(sum[:8])
}

func decisionHeaders(d Decision) map[string]string {
	return map[string]string{
		DecisionIDHeader:         d.DecisionID,
		DecisionChosenHeader:     d.Chosen,
		DecisionSourceHeader:     d.Source,
		DecisionConfidenceHeader: strconv.FormatFloat(d.Confidence, 'f', 3, 64),
		DecisionReasonHeader:     d.Reason,
	}
}

func capabilityByID(pol *SelectorPolicy, id string) (Capability, bool) {
	for _, c := range pol.Capabilities {
		if c.ID == id {
			return c, true
		}
	}
	return Capability{}, false
}

func selectionCandidates(route *Route) []SelectionCandidate {
	pol := route.Selector
	if pol == nil {
		return nil
	}
	out := make([]SelectionCandidate, 0, len(route.Targets))
	for _, t := range route.Targets {
		if t.Capability == "" {
			continue
		}
		meta, ok := capabilityByID(pol, t.Capability)
		if !ok {
			continue
		}
		out = append(out, SelectionCandidate{Capability: t.Capability, Target: t, Meta: meta})
	}
	return out
}

// selectionFeatures promotes a small, bounded set of top-level body fields and
// explicit analysis headers into the selector's feature map.
func selectionFeatures(headers map[string]string, body []byte) map[string]string {
	f := map[string]string{}
	if len(body) > 0 && len(body) <= MaxCapturedBodyBytes {
		var raw map[string]json.RawMessage
		if err := json.Unmarshal(body, &raw); err == nil {
			keys := make([]string, 0, len(raw))
			for k := range raw {
				keys = append(keys, k)
			}
			sort.Strings(keys)
			for _, k := range keys {
				if len(keys) > 64 || len(k) > 64 || len(f) >= 64 {
					break
				}
				var v any
				if err := json.Unmarshal(raw[k], &v); err != nil {
					continue
				}
				switch x := v.(type) {
				case string:
					if len(x) <= 128 {
						f[k] = x
					}
				case float64:
					f[k] = strconv.FormatFloat(x, 'f', -1, 64)
				case bool:
					f[k] = strconv.FormatBool(x)
				}
			}
		}
	}
	for k, v := range headers {
		lower := strings.ToLower(k)
		if strings.HasPrefix(lower, BodyHeaderPrefix) {
			lower = strings.TrimPrefix(lower, BodyHeaderPrefix)
		}
		switch lower {
		case "taskid", "data_profile", "profile", "priority", "selector_hint", "tenant_id", "flow":
			if len(v) <= 128 {
				f[lower] = v
			}
		}
	}
	if h := strings.TrimSpace(f["selector_hint"]); h == "" {
		if v := lookupHeader(headers, SelectorHintHeader); v != "" {
			f["selector_hint"] = v
		}
	}
	return f
}

// selectTarget applies the analysis-driven decision point before the existing
// deterministic weight/match selection. Every analysis result passes an
// adjudication layer: capability whitelist, confidence threshold and target
// health. Anything questionable falls back to the ordinary selector, so the
// decision can never break the chain or invent a destination.
func (a *LocalAgent) selectTarget(route *Route, headers map[string]string, body []byte, healthy func(Target) bool) (Target, *Decision, error) {
	pol := route.Selector
	if pol == nil || len(pol.Capabilities) == 0 {
		return a.defaultTarget(route, headers, healthy)
	}
	candidates := selectionCandidates(route)
	if len(candidates) == 0 {
		a.proxyMetrics().IncSelectorFallback(route.Tag)
		return a.fallbackTarget(route, headers, healthy)
	}
	features := selectionFeatures(headers, body)
	minConf := pol.MinConfidence
	if minConf <= 0 {
		minConf = 0.5
	}
	in := SelectionInput{
		Tag:           route.Tag,
		Contract:      pol.Contract,
		TaskID:        lookupHeader(headers, "taskid"),
		Features:      features,
		Candidates:    candidates,
		Hint:          features["selector_hint"],
		MinConfidence: minConf,
	}
	d, err := DefaultSelector.Select(in)
	if err == nil {
		d.DecisionID = decisionID(in, d)
		if chosen, ok := adjudicate(in, d, minConf, healthy); ok && !pol.Shadow {
			a.proxyMetrics().IncSelectorDecision(route.Tag, d.Chosen, d.Source)
			return chosen, &d, nil
		}
		if pol.Shadow {
			// Score and record, but keep the routing decision deterministic.
			d.Source = "shadow"
			a.proxyMetrics().IncSelectorDecision(route.Tag, d.Chosen, d.Source)
			t, _, err2 := a.fallbackTarget(route, headers, healthy)
			return t, &d, err2
		}
	}
	a.proxyMetrics().IncSelectorFallback(route.Tag)
	return a.fallbackTarget(route, headers, healthy)
}

// fallbackTarget honours the policy's deterministic fallback strategy.
func (a *LocalAgent) fallbackTarget(route *Route, headers map[string]string, healthy func(Target) bool) (Target, *Decision, error) {
	if pol := route.Selector; pol != nil && pol.Fallback == "first" {
		for _, t := range route.Targets {
			if healthy == nil || healthy(t) {
				return t, nil, nil
			}
		}
	}
	return a.defaultTarget(route, headers, healthy)
}

func adjudicate(in SelectionInput, d Decision, minConf float64, healthy func(Target) bool) (Target, bool) {
	if d.Chosen == "" || d.Confidence < minConf {
		return Target{}, false
	}
	for _, c := range in.Candidates {
		if c.Capability != d.Chosen {
			continue
		}
		if c.Target.Service == "" || c.Target.Port == 0 {
			return Target{}, false
		}
		if healthy != nil && !healthy(c.Target) {
			return Target{}, false
		}
		return c.Target, true
	}
	return Target{}, false
}

// defaultTarget preserves the original weight/match selector plus its
// fail-open behaviour when every target is temporarily quarantined.
func (a *LocalAgent) defaultTarget(route *Route, headers map[string]string, healthy func(Target) bool) (Target, *Decision, error) {
	t, err := pickTarget(route, headers, healthy)
	if errors.Is(err, errAllTargetsUnhealthy) {
		a.proxyMetrics().IncAllUnhealthy()
		t, err = pickTarget(route, headers, nil)
	}
	return t, nil, err
}

// sanitizeDecisionHeaders removes client-supplied decision headers so a caller
// cannot forge a decision. It is applied to the incoming header map before the
// proxy's own decision is written.
func sanitizeDecisionHeaders(headers map[string]string) {
	for k := range headers {
		if strings.HasPrefix(strings.ToLower(k), decisionHeaderPrefix) {
			delete(headers, k)
		}
	}
}

func formatDecision(d *Decision) string {
	if d == nil {
		return ""
	}
	return fmt.Sprintf("chosen=%s source=%s confidence=%.3f decision_id=%s reason=%q",
		d.Chosen, d.Source, d.Confidence, d.DecisionID, d.Reason)
}
