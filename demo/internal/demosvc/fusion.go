// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// NewFusion creates the fusion service. It has two stages:
//   - /processInfo is the Manual Process entry point; it emits
//     fusion-suggestion with candidateInfo to the engine's wait node and then
//     registers the pending decision to-do in Info Assessment;
//   - /fuseDecision receives the selected decision and emits fusion-info in
//     parallel to Info Assessment (online publishing) and Distribution
//     (end of flow); both calls share one tag and are separated by an
//     x-fanout header condition on the two connections.
func NewFusion(cfg Config) (*Service, error) {
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "fusion"
	}
	return newService(cfg, "Fusion", func(s *Service) error {
		for _, path := range FusionEntryPaths {
			s.mux.HandleFunc("POST "+path, s.fusion)
		}
		s.mux.HandleFunc("POST /fuseDecision", s.fuseDecision)
		if cfg.AssessmentURL != "" {
			s.afterEmit = s.createManualTodo
		}
		return nil
	})
}

// createManualTodo runs after the engine has persisted the wait activity.
// It synchronously registers the human decision in Info Assessment using the
// engine's deterministic wait ID ("wait:<taskid>:<node>"), so the operator
// console knows about the task immediately and can drive /confirm.
func (s *Service) createManualTodo(ctx flowclient.Context, tag string, body []byte) error {
	if tag != "fusion-suggestion" {
		return nil
	}
	var meta struct {
		WaitTimeoutMS int `json:"wait_timeout_ms"`
	}
	_ = json.Unmarshal(body, &meta)
	timeoutMS := DefaultManualTimeoutMS
	if meta.WaitTimeoutMS >= 50 && meta.WaitTimeoutMS <= 600000 {
		timeoutMS = meta.WaitTimeoutMS
	}
	payload, err := json.Marshal(map[string]any{
		"taskid":   ctx.TaskID,
		"wait_id":  "wait:" + ctx.TaskID + ":" + ManualWaitNode,
		"node":     ManualWaitNode,
		"signal":   "manual-decision",
		"deadline": time.Now().UTC().Add(time.Duration(timeoutMS) * time.Millisecond).Format(time.RFC3339Nano),
		"body":     json.RawMessage(body),
	})
	if err != nil {
		return err
	}
	endpoint := strings.TrimRight(s.cfg.AssessmentURL, "/") + "/assessments"
	resp, err := (&http.Client{Timeout: 5 * time.Second}).Post(endpoint, "application/json", bytes.NewReader(payload))
	if err != nil {
		return fmt.Errorf("create manual todo: %w", err)
	}
	defer resp.Body.Close()
	data, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("create manual todo: assessment service returned %d: %s", resp.StatusCode, strings.TrimSpace(string(data)))
	}
	s.log.Printf("manual todo registered taskid=%s wait_id=wait:%s:%s", ctx.TaskID, ctx.TaskID, ManualWaitNode)
	return nil
}

// FusionEntryPaths are the entry interfaces of Fusion's first stage.
var FusionEntryPaths = []string{"/processInfo"}

// fusion handles one of the flow-specific Fusion entry endpoints.
// The first fusion pass does not decide anything: it publishes candidateInfo
// for Info Assessment to pick.
func (s *Service) fusion(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	flow := stringField(body)
	tag := s.outputTagFromCatalog(r.URL.Path, body)
	candidateInfo := []map[string]any{
		{"id": "S1", "score": 0.92, "title": "Primary match", "reason": "consistent with the historical profile"},
		{"id": "S2", "score": 0.74, "title": "Secondary match", "reason": "partial sensor agreement"},
		{"id": "S3", "score": 0.61, "title": "Alternative match", "reason": "needs manual confirmation"},
	}
	body = flowclient.WithJSONFields(body, map[string]any{
		"stage":         "candidateInfo",
		"flow":          flow,
		"candidateInfo": candidateInfo,
	})
	s.emit(w, r, flowclientFromRequest(r), tag, body, nil)
}

// FanoutTargetHeader is the header condition placed on each connection that
// carries the fused intelligence tag. The orchestration graph has two edges
// with the same tag (fusion-info); this header decides
// which downstream REST interface the local agent invokes.
const FanoutTargetHeader = "x-fanout"

// fanoutTargets are the two consumers of fusionInfo: Info Assessment
// publishes the fused intelligence online, Distribution dispatches it and ends
// the flow. Both calls are issued concurrently from the same parent span.
var fanoutTargets = []string{"assessment", "distribution"}

// fusionDecision receives the decision selected by Info Assessment and
// emits fusionInfo to BOTH terminal consumers in parallel. A single output tag
// is used for both calls so the tag registry stays compact; the header
// condition on each connection selects the downstream service.
func (s *Service) fuseDecision(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	flow := stringField(payload["flow"])
	decision := payload["decision"]
	if decision == nil {
		decision = map[string]any{"id": "S1", "score": 0.92, "title": "Primary match", "selected_by_default": true}
	}
	body = flowclient.WithJSONFields(body, map[string]any{
		"stage": "fusionInfo",
		"flow":  flow,
		"fusionInfo": map[string]any{
			"selected_decision": decision,
			"source":            "candidateInfo-and-decision",
			"summary":           "fusionInfo ready for online publishing and distribution",
		},
	})
	tag := s.outputTagFromCatalog("/fuseDecision", body)
	ctx := flowclientFromRequest(r)
	// The fan-out below calls the transport directly, so the stop check has to
	// happen here as well as in emit().
	if s.stopAt(r, body) != "" {
		s.emit(w, r, ctx, tag, body, nil)
		return
	}

	type callResult struct {
		target string
		span   string
		status int
		err    error
	}
	results := make(chan callResult, len(fanoutTargets))
	for _, target := range fanoutTargets {
		go func(target string) {
			callBody := flowclient.WithJSONFields(body, map[string]any{"fanout_target": target})
			h := make(http.Header)
			h.Set(FanoutTargetHeader, target)
			span, status, err := s.callDownstream(ctx, tag, callBody, h)
			results <- callResult{target: target, span: span, status: status, err: err}
		}(target)
	}
	byTarget := make(map[string]callResult, len(fanoutTargets))
	for range fanoutTargets {
		res := <-results
		byTarget[res.target] = res
	}

	calls := make([]map[string]any, 0, len(fanoutTargets))
	code := http.StatusOK
	for _, target := range fanoutTargets {
		res := byTarget[target]
		entry := map[string]any{"target": target}
		if res.err != nil {
			s.log.Printf("fusion fanout %s -> %s failed: %v", tag, target, res.err)
			entry["error"] = res.err.Error()
			code = http.StatusBadGateway
		} else {
			entry["spanid"] = res.span
			entry["status"] = res.status
			if res.status < 200 || res.status >= 300 {
				code = http.StatusBadGateway
			}
		}
		calls = append(calls, entry)
	}
	writeJSON(w, code, map[string]any{
		"service": s.name,
		"received": map[string]string{
			"taskid":        ctx.TaskID,
			"spanid":        ctx.SpanID,
			"parent_spanid": r.Header.Get(flowclient.HeaderParentSpanID),
		},
		"emitted": map[string]any{
			"tag":           tag,
			"taskid":        ctx.TaskID,
			"parent_spanid": ctx.SpanID,
			"fanout":        calls,
		},
		"downstream_status": code,
	})
}
