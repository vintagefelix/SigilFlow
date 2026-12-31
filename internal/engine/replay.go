// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

// Manual replay re-issues one recorded business call so an operator can run
// the flow again starting at any node. The flow-engine is a read model of Kafka
// events; a replay is deliberately a *management action*, not a synthetic
// trace event. The request is sent back through an the /output listener,
// which is the only place trace events are produced, so the re-run is traced
// exactly like a real execution instead of being faked in the read model.

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

const (
	// HeaderFanoutTarget is the conditional header used by the fused
	// intelligence tag to select one of its two parallel consumers.
	HeaderFanoutTarget = "x-fanout"
	// ReplayBodyField* are business-body markers added to a replay. They are
	// merged (not replaced) by every downstream hop, so the engine can label
	// a re-run even when the first observed event is a response event.
	ReplayBodyFieldOf   = "replay_of"
	ReplayBodyFieldFrom = "replay_from"
	ReplayBodyFieldMode = "replay_mode"
	// ReplayBodyFieldRun carries a unique id for one re-run. The flow-engine uses
	// it to keep only the most recent execution in the read model.
	ReplayBodyFieldRun = "replay_run"
	// ReplayBodyFieldSkipManual is set only on a replay of the MANUAL node's
	// outbound call, whose human decision was already made, so that line
	// continues downstream without buffering a duplicate confirmation.
	ReplayBodyFieldSkipManual = flowclient.ReplaySkipManualField
)

// ReplayConfig describes where a replay request is delivered.
type ReplayConfig struct {
	// OutputURL is the base URL of an flow-agent proxy serving /output/{tag},
	// for example http://flow-replay-gateway:10000.
	OutputURL string
	// IngestURL is the full URL of the flow entry, for example
	// http://flow-replay-gateway:8080/ingest. It is used only when replaying
	// from the first (Ingestion) node, which has no inbound /output call.
	IngestURL string
	// HTTPClient bounds a synchronous replay. Nil uses a 30s default client.
	HTTPClient *http.Client
}

// DefaultReplayConfig fills in local-demo defaults.
func DefaultReplayConfig() ReplayConfig {
	return ReplayConfig{
		OutputURL:  "http://127.0.0.1:10000",
		IngestURL:  "http://127.0.0.1:8080/ingest",
		HTTPClient: &http.Client{Timeout: 30 * time.Second},
	}
}

func (c ReplayConfig) normalized() ReplayConfig {
	if strings.TrimSpace(c.OutputURL) == "" {
		c.OutputURL = DefaultReplayConfig().OutputURL
	}
	if strings.TrimSpace(c.IngestURL) == "" {
		c.IngestURL = DefaultReplayConfig().IngestURL
	}
	c.OutputURL = strings.TrimRight(c.OutputURL, "/")
	if c.HTTPClient == nil {
		c.HTTPClient = DefaultReplayConfig().HTTPClient
	}
	return c
}

type replayRequest struct {
	// SpanID identifies the exact recorded step. It matters for the terminal
	// tag, which fans out into two steps that share one tag.
	SpanID string `json:"spanid"`
	// Tag is a fallback when a client only knows the connection tag.
	Tag string `json:"tag"`
	// Entry replays from the Ingestion node through the /ingest endpoint.
	Entry bool `json:"entry"`
	// NewTask is kept for API compatibility but ignored: a re-run always
	// reuses the original taskid and replaces the stored result with the
	// latest execution.
	NewTask *bool `json:"new_task,omitempty"`
}

type replayResponse struct {
	Status           string `json:"status"`
	TaskID           string `json:"taskid"`
	ReplayOf         string `json:"replay_of"`
	From             string `json:"from"`
	Tag              string `json:"tag"`
	SpanID           string `json:"spanid"`
	Mode             string `json:"mode"`
	RunID            string `json:"run_id"`
	DownstreamStatus int    `json:"downstream_status"`
	DownstreamBody   string `json:"downstream_body,omitempty"`
}

// WithReplay enables the manual replay endpoint. It is separate from
// NewHTTPServer so local demos and tests keep the one-argument form.
func (s *HTTPServer) WithReplay(cfg ReplayConfig) *HTTPServer {
	s.replay = cfg.normalized()
	return s
}

// replayConfig is exposed so the UI can show where a re-run is delivered.
func (s *HTTPServer) replayConfig(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{
		"output_url": s.replay.OutputURL,
		"ingest_url": s.replay.IngestURL,
	})
}

// replayFlow re-issues one recorded call and lets flow-agent trace the rest of the
// chain. The call is synchronous so the operator sees the downstream result.
func (s *HTTPServer) replayFlow(w http.ResponseWriter, r *http.Request) {
	taskID := r.PathValue("taskid")
	var req replayRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid replay request: " + err.Error()})
		return
	}
	flow := s.store.Get(taskID)
	if flow == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}
	if flow.Status == StatusCancelled {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "task is cancelled and cannot be replayed"})
		return
	}
	if len(flow.Steps) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "task has no recorded calls to replay"})
		return
	}

	step := pickReplayStep(flow, req)
	if step == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "no matching step for this node"})
		return
	}
	// Merge rules are enforced here, not only in the UI: a crafted POST must
	// not be able to fork a chain that bypasses the recorded merge.
	if reason := s.replayBlockReason(flow, step, req); reason != "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": reason})
		return
	}
	// A re-run never creates a separate flow: the taskid is preserved. A
	// unique run id lets the engine drop the previous execution's steps when
	// the first freshly traced event arrives.
	mode := "same"
	replayTaskID := flow.TaskID
	runID := flowclient.NewID()

	tag := step.Tag
	if tag == "" || strings.ContainsAny(tag, "/?#") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "step has an invalid output tag"})
		return
	}
	from := tag
	if req.Entry {
		from = "ingest"
	}

	// Keep the original business payload. Every service merges the upstream
	// JSON object, so replay markers survive all remaining hops. Only a replay
	// starting at the MANUAL node's outbound call (already confirmed) skips
	// human confirmation; any other line must stop at the MANUAL node and
	// buffer a fresh assessment.
	skipManual := s.replaySkipsManual(flow, step, req)
	base := []byte(step.RequestBody)
	if !skipManual {
		base = stripJSONField(base, ReplayBodyFieldSkipManual)
	}
	fields := map[string]any{
		ReplayBodyFieldOf:   flow.TaskID,
		ReplayBodyFieldFrom: from,
		ReplayBodyFieldMode: mode,
		ReplayBodyFieldRun:  runID,
	}
	if skipManual {
		fields[ReplayBodyFieldSkipManual] = "true"
	}
	body := flowclient.WithJSONFields(base, fields)

	target := s.replay.OutputURL + "/output/" + tag
	if req.Entry {
		target = s.replay.IngestURL
	}
	newSpan := flowclient.NewID()
	httpReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, target, bytes.NewReader(body))
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "build replay request: " + err.Error()})
		return
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(flowclient.HeaderTaskID, replayTaskID)
	httpReq.Header.Set(flowclient.HeaderSpanID, newSpan)
	if !req.Entry {
		// Preserve the original parent link; the downstream service uses this
		// spanid as the parent of its own next emission.
		httpReq.Header.Set(flowclient.HeaderParentSpanID, step.ParentSpanID)
	}
	// A replayed transaction call keeps its transaction identity; the ledger
	// counts the replay as an extra attempt of the same logical call.
	if flow.TransactionID != "" {
		httpReq.Header.Set(flowclient.HeaderTransactionID, flow.TransactionID)
		if role := txRoleForTag(tag); role != "" {
			httpReq.Header.Set(flowclient.HeaderTransactionRole, role)
		}
		if branch := txBranchForTag(tag); branch != "" {
			httpReq.Header.Set(flowclient.HeaderTransactionBranch, branch)
		}
	}
	// The fused intelligence tag has two conditional routes. The recorded body
	// names the consumer, so forward it again or the replay would 404.
	fanout := jsonStringField(body, "fanout_target")
	if fanout == "" && strings.HasSuffix(tag, "fusion-info") {
		fanout = "distribution"
	}
	if fanout != "" {
		httpReq.Header.Set(HeaderFanoutTarget, fanout)
	}

	resp, err := s.replay.HTTPClient.Do(httpReq)
	if err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{
			"error": fmt.Sprintf("replay %s from %s failed: %v", tag, from, err),
		})
		return
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	log.Printf("manual replay taskid=%s -> %s from=%s tag=%s spanid=%s downstream=%d",
		flow.TaskID, replayTaskID, from, tag, newSpan, resp.StatusCode)

	writeJSON(w, http.StatusOK, replayResponse{
		Status:           "accepted",
		TaskID:           replayTaskID,
		ReplayOf:         flow.TaskID,
		From:             from,
		Tag:              tag,
		SpanID:           newSpan,
		Mode:             mode,
		RunID:            runID,
		DownstreamStatus: resp.StatusCode,
		DownstreamBody:   strings.TrimSpace(string(respBody)),
	})
}

// replayBlockReason applies the binding merge replay rules. An empty string
// means the re-run is allowed. The UI performs the same checks for convenience
// only; this function is the authoritative gate.
func (s *HTTPServer) replayBlockReason(f *Flow, step *Step, req replayRequest) string {
	if f.MergeRole == MergeRoleMember || f.Status == StatusMerged {
		survivor := f.MergeSurvivor
		if survivor == "" {
			survivor = f.MergedInto
		}
		if survivor != "" {
			return "merged tasks cannot be re-run; re-run the survivor " + survivor + " instead"
		}
		return "merged tasks cannot be re-run; re-run the survivor instead"
	}
	// A MANUAL node that owns the current call is waiting for a human
	// decision. Re-issuing its inbound call would buffer a duplicate pending
	// review; re-issuing its outbound call (a previously confirmed decision)
	// would skip the decision altogether. Both are blocked until confirmed.
	if s.nodeRetry != nil && f.Status == StatusRunning && f.Current != "" {
		modes := s.nodeRetry.currentModes()
		policies := s.nodeRetry.currentPolicies()
		manual := false
		for _, key := range s.nodeRetry.currentTagServices()[f.Current] {
			if isManualMode(policies[key].Mode) || isManualMode(modes.Mode(key)) {
				manual = true
				break
			}
		}
		if manual {
			waitingSpan := ""
			for _, st := range f.Steps {
				if st.Tag == f.Current {
					waitingSpan = st.SpanID
					break
				}
			}
			if step.Tag == f.Current || (waitingSpan != "" && step.ParentSpanID == waitingSpan) {
				return "task is awaiting a human decision at a MANUAL node; confirm the pending assessment before re-running"
			}
		}
	}
	if f.MergeRole != MergeRoleSurvivor && f.MergeID == "" {
		return ""
	}
	if f.MergeNextTag == "" {
		return "merged survivor has no merge_next_tag; the merge point cannot be replayed"
	}
	if req.Entry {
		return "full-flow replay is not allowed for a merged task; start at " + f.MergeNextTag + " instead"
	}
	if step == nil || !s.store.TagAtOrAfter(step.Tag, f.MergeNextTag) {
		return "replay of a merged task must start at " + f.MergeNextTag + " or later"
	}
	return ""
}

// replaySkipsManual reports whether the replayed call is the outbound call of
// a MANUAL node — i.e. the confirmed decision emitted after a human approved
// the assessment. Only that line carries replay_skip_manual so it continues
// straight to Fusion without asking for confirmation again. A re-run entering
// the MANUAL node (e.g. fusion-suggestion) must buffer a fresh pending assessment.
func (s *HTTPServer) replaySkipsManual(f *Flow, step *Step, req replayRequest) bool {
	if req.Entry || s.nodeRetry == nil || step == nil {
		return false
	}
	tagServices := s.nodeRetry.currentTagServices()
	policies := s.nodeRetry.currentPolicies()
	modes := s.nodeRetry.currentModes()
	isManualTag := func(tag string) bool {
		for _, key := range tagServices[tag] {
			if isManualMode(policies[key].Mode) || isManualMode(modes.Mode(key)) {
				return true
			}
		}
		return false
	}
	// The decision call's parent span is the MANUAL node's inbound call.
	if step.ParentSpanID != "" {
		for _, st := range f.Steps {
			if st.SpanID == step.ParentSpanID {
				return isManualTag(st.Tag)
			}
		}
	}
	// Fallback for recorded steps without a parent span: the immediately
	// preceding call in the same run entered the MANUAL node.
	for i, st := range f.Steps {
		if st.SpanID == step.SpanID && i > 0 {
			return isManualTag(f.Steps[i-1].Tag)
		}
	}
	return false
}

// stripJSONField removes a stale replay marker from a recorded body so a
// previous replay cannot leak replay_skip_manual into a new replay that must
// stop at the MANUAL node.
func stripJSONField(body []byte, key string) []byte {
	var obj map[string]any
	if json.Unmarshal(body, &obj) != nil || obj == nil {
		return body
	}
	if _, ok := obj[key]; !ok {
		return body
	}
	delete(obj, key)
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}

// pickReplayStep resolves a node to the call that entered it. A spanid is
// authoritative; a tag is a fallback; the first step is used for /ingest.
func pickReplayStep(f *Flow, req replayRequest) *Step {
	if req.SpanID != "" {
		for _, st := range f.Steps {
			if st.SpanID == req.SpanID {
				return st
			}
		}
	}
	if req.Tag != "" {
		for _, st := range f.Steps {
			if st.Tag == req.Tag {
				return st
			}
		}
	}
	if len(f.Steps) > 0 {
		return f.Steps[0]
	}
	return nil
}

func jsonStringField(body []byte, key string) string {
	var obj map[string]any
	if json.Unmarshal(body, &obj) != nil {
		return ""
	}
	if v, ok := obj[key].(string); ok {
		return v
	}
	return ""
}

type cancelRequest struct {
	Reason string `json:"reason"`
}

// cancelFlow is the canonical cancellation entry
// (POST /api/v1/flows/{taskid}/cancel). POST /api/v1/workflows/{id}/cancel
// routes to the same core, so the tracking page button and the ops page
// button share one behavior.
func (s *HTTPServer) cancelFlow(w http.ResponseWriter, r *http.Request) {
	s.cancelExecution(w, r)
}

// cancelExecution stops one task by operator action. It is the single code
// path behind both cancel routes:
//
//   - the tracker read model is marked cancelled with the operator's reason;
//   - unfinished flow_calls rows can no longer be claimed;
//   - when the durable workflow engine is configured and the execution exists,
//     the execution, its activities, dispatches, timers and child workflows
//     are cancelled and an audit row is recorded.
//
// Cancelling is terminal — no retry, resume or replay can revive the task.
func (s *HTTPServer) cancelExecution(w http.ResponseWriter, r *http.Request) {
	id := strings.TrimSpace(r.PathValue("taskid"))
	if id == "" {
		id = strings.TrimSpace(r.PathValue("id"))
	}
	if id == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "task id is required"})
		return
	}
	var req cancelRequest
	if r.Body != nil {
		_ = json.NewDecoder(r.Body).Decode(&req)
	}
	reason := strings.TrimSpace(req.Reason)

	pg := s.pg
	durable := s.workflow != nil && s.workflow.pg != nil
	if pg == nil && durable {
		pg = s.workflow.pg
	}

	// Resolve existence and enforce tenant isolation on durable executions.
	execFound := false
	if durable && pg != nil {
		exec, err := pg.GetExecution(r.Context(), id)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if exec != nil {
			execFound = true
			if tenant := s.tenantFromRequest(r); tenant != "" && exec.TenantID != "" && exec.TenantID != tenant {
				writeJSON(w, http.StatusForbidden, map[string]string{"error": "workflow belongs to another tenant"})
				return
			}
		}
	}
	flowFound := s.store != nil && s.store.Get(id) != nil
	if !flowFound && !execFound {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "task not found"})
		return
	}

	rows := 0
	if pg != nil {
		n, err := pg.CancelTask(r.Context(), id)
		if err != nil {
			log.Printf("cancel taskid=%s: durable work log update failed: %v", id, err)
		} else {
			rows = int(n)
		}
	}
	if durable && execFound {
		if err := s.workflow.CancelWithReason(r.Context(), id, reason); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
	}
	if flowFound {
		s.store.Cancel(id, reason)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "cancelled", "taskid": id, "reason": reason,
		"pending_rows_cancelled": rows,
		"durable":                durable && execFound,
	})
}
