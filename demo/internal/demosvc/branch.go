// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

const (
	// ManualWaitNode is the wait node of flow-manual. The engine's wait task ID
	// is deterministic: "wait:<taskid>:<node>".
	ManualWaitNode = "node-info-assessment-wait"
	// DefaultManualTimeoutMS matches node-info-assessment-wait's config.timeoutMs.
	DefaultManualTimeoutMS = 120000
)

// NewBranch creates the Info Assessment / Distribution service:
//   - /assessSuggestion receives candidateInfo. By default it stores a pending
//     decision and returns immediately, so the flow stays at the assessment
//     node until an operator calls /confirm. AutoAssess restores the old
//     highest-score selection for automated tests and load tests.
//   - /assessments lists pending decisions, / serves the operator
//     confirmation page, and /confirm emits the shared decision tag
//     (resolved from the Registry) using the buffered tracing context.
//   - /publishInfo is the online-publishing consumer: Info Assessment
//     receives the fused intelligence and publishes it;
//   - /distributeInfo is the Distribution consumer that ends the flow.
//
// Both terminal handlers acknowledge without emitting another tag: the 2xx
// responses for the shared fusion-info fan-out complete the flow.
func NewBranch(cfg Config) (*Service, error) {
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "branch"
	}
	return newService(cfg, "Parallel Branch", func(s *Service) error {
		store, err := newReviewStore(cfg.AssessmentStorePath)
		if err != nil {
			return err
		}
		s.assessments = store
		s.hasRoot = true
		s.mux.HandleFunc("GET /", s.assessmentPage)
		s.mux.HandleFunc("GET /assessments", s.listAssessments)
		s.mux.HandleFunc("POST /assessments", s.createAssessmentTodo)
		s.mux.HandleFunc("POST /updates", s.applyAssessmentUpdate)
		s.mux.HandleFunc("POST /clear-assessments", s.clearAssessments)
		s.mux.HandleFunc("POST /confirm", s.confirmAssessment)
		s.mux.HandleFunc("POST /assessSuggestion", s.assessSuggestion)
		s.mux.HandleFunc("POST /publishInfo", s.publishInfo)
		s.mux.HandleFunc("POST /distributeInfo", s.distributeInfo)
		return nil
	})
}

// assessSuggestion receives candidateInfo produced by Fusion. In the default manual
// mode it persists the request and returns 200 without emitting a downstream
// tag, so the flow remains at the assessment stage until /confirm is called.
// A replay of the already-confirmed decision line carries replay_skip_manual and
// proceeds straight to Fusion instead of buffering another confirmation.
func (s *Service) assessSuggestion(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	ctx := flowclientFromRequest(r)
	// Stopping at the assessment node must not leave a pending confirmation:
	// emit the terminal tag immediately instead of buffering the task.
	if s.stopAt(r, body) != "" {
		s.emit(w, r, ctx, s.outputTagFromCatalog("/assessSuggestion", body), body, nil)
		return
	}
	// A re-run of an already-confirmed task must continue downstream (to
	// Fusion /fuseDecision) without buffering a new pending confirmation.
	if s.cfg.AutoAssess || jsonField(body, flowclient.ReplaySkipManualField) == "true" {
		s.autoAssessment(w, r, ctx, body)
		return
	}
	item := pendingReview{
		TaskID:       ctx.TaskID,
		Ctx:          ctx,
		Body:         body,
		ParentSpanID: strings.TrimSpace(r.Header.Get(flowclient.HeaderParentSpanID)),
		CreatedAt:    time.Now(),
	}
	if err := s.assessments.put(item); err != nil {
		s.log.Printf("save assessment failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.log.Printf("assessment pending taskid=%s spanid=%s parent_spanid=%s",
		ctx.TaskID, ctx.SpanID, item.ParentSpanID)
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "pending",
		"taskid":  ctx.TaskID,
		"spanid":  ctx.SpanID,
		"message": "assessment created, waiting for operator confirmation",
	})
}

// autoAssessment keeps the former highest-score behavior for automated tests
// and load tests. It is opt-in via -auto-assess; the deployed default is manual.
func (s *Service) autoAssessment(w http.ResponseWriter, r *http.Request, ctx flowclient.Context, body []byte) {
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	tag := s.outputTagFromCatalog("/assessSuggestion", body)
	selected, count := selectSuggestion(payload["candidateInfo"])
	body = flowclient.WithJSONFields(body, map[string]any{
		"stage":          "decision",
		"flow":           stringField(payload["flow"]),
		"decision":       selected,
		"candidates":     count,
		"selection_note": "Info Assessment selected one candidateInfo entry",
	})
	s.emit(w, r, ctx, tag, body, nil)
}

// selectSuggestion picks the highest-scoring candidate so the decision is
// deterministic in tests while still demonstrating a multiple-choice payload.
func selectSuggestion(v any) (map[string]any, int) {
	items, ok := v.([]any)
	if !ok || len(items) == 0 {
		return map[string]any{"id": "S1", "score": 0.92, "selected_by_default": true}, 0
	}
	best, _ := items[0].(map[string]any)
	bestScore := scoreOf(best)
	for _, raw := range items[1:] {
		candidate, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		if score := scoreOf(candidate); score > bestScore {
			best, bestScore = candidate, score
		}
	}
	return best, len(items)
}

func scoreOf(m map[string]any) float64 {
	if m == nil {
		return 0
	}
	if f, ok := m["score"].(float64); ok {
		return f
	}
	return 0
}

// assessmentView is the browser-facing shape of a buffered assessment. Body is
// kept as raw JSON so the page can show the exact candidateInfo payload.
type assessmentView struct {
	TaskID        string           `json:"taskid"`
	WaitID        string           `json:"wait_id,omitempty"`
	Node          string           `json:"node,omitempty"`
	Deadline      time.Time        `json:"deadline,omitempty"`
	SpanID        string           `json:"spanid"`
	ParentSpanID  string           `json:"parent_spanid"`
	CreatedAt     time.Time        `json:"created_at"`
	Status        string           `json:"status"`
	Decision      *manualDecision  `json:"decision,omitempty"`
	Flow          string           `json:"flow"`
	CandidateInfo []map[string]any `json:"candidateInfo"`
	Body          json.RawMessage  `json:"body"`
}

func assessmentViewOf(item pendingReview) assessmentView {
	var payload map[string]any
	if err := json.Unmarshal(item.Body, &payload); err != nil || payload == nil {
		payload = map[string]any{}
	}
	candidates := make([]map[string]any, 0)
	if raw, ok := payload["candidateInfo"].([]any); ok {
		for _, entry := range raw {
			if m, ok := entry.(map[string]any); ok {
				candidates = append(candidates, m)
			}
		}
	}
	body := item.Body
	if len(body) == 0 {
		body = []byte("{}")
	}
	return assessmentView{
		TaskID:        item.TaskID,
		WaitID:        item.WaitID,
		Node:          item.Node,
		Deadline:      item.Deadline,
		SpanID:        item.Ctx.SpanID,
		ParentSpanID:  item.ParentSpanID,
		CreatedAt:     item.CreatedAt,
		Status:        item.status(),
		Decision:      item.Decision,
		Flow:          stringField(payload["flow"]),
		CandidateInfo: candidates,
		Body:          json.RawMessage(body),
	}
}

func (s *Service) listAssessments(w http.ResponseWriter, r *http.Request) {
	s.reconcileExpired(r)
	views := make([]assessmentView, 0)
	for _, item := range s.assessments.list() {
		views = append(views, assessmentViewOf(item))
	}
	sort.Slice(views, func(i, j int) bool {
		return views[i].CreatedAt.After(views[j].CreatedAt)
	})
	writeJSON(w, http.StatusOK, map[string]any{"pending": views})
}

type assessmentCreateRequest struct {
	TaskID   string          `json:"taskid"`
	WaitID   string          `json:"wait_id"`
	Node     string          `json:"node"`
	Signal   string          `json:"signal"`
	Deadline time.Time       `json:"deadline"`
	Body     json.RawMessage `json:"body"`
}

// createAssessmentTodo registers a manual-decision to-do after the engine has
// persisted the wait activity. Fusion calls it synchronously right after it
// emits fusion-suggestion, so the operator console knows about the task without
// polling or knowing the wait ID naming rule.
func (s *Service) createAssessmentTodo(w http.ResponseWriter, r *http.Request) {
	var req assessmentCreateRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid assessment request: " + err.Error()})
		return
	}
	req.TaskID = strings.TrimSpace(req.TaskID)
	req.WaitID = strings.TrimSpace(req.WaitID)
	if req.TaskID == "" || req.WaitID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid and wait_id are required"})
		return
	}
	now := time.Now().UTC()
	if req.Deadline.IsZero() {
		req.Deadline = now.Add(DefaultManualTimeoutMS * time.Millisecond)
	}
	body := req.Body
	if len(body) == 0 {
		body = json.RawMessage(`{}`)
	}
	item := pendingReview{
		TaskID:       req.TaskID,
		WaitID:       req.WaitID,
		Node:         req.Node,
		Signal:       req.Signal,
		Deadline:     req.Deadline,
		Ctx:          flowclient.FromRequest(r),
		Body:         body,
		ParentSpanID: strings.TrimSpace(r.Header.Get(flowclient.HeaderParentSpanID)),
		CreatedAt:    now,
		Status:       "pending",
	}
	if err := s.assessments.put(item); err != nil {
		s.log.Printf("save assessment todo failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.log.Printf("manual todo created taskid=%s wait_id=%s deadline=%s", item.TaskID, item.WaitID, item.Deadline.Format(time.RFC3339Nano))
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "pending", "taskid": item.TaskID, "wait_id": item.WaitID,
		"deadline": item.Deadline.Format(time.RFC3339Nano),
	})
}

// applyAssessmentUpdate receives best-effort workflow Update notifications
// for pending to-dos so the external actor's view reflects the latest state.
func (s *Service) applyAssessmentUpdate(w http.ResponseWriter, r *http.Request) {
	var req struct {
		WorkflowID string          `json:"workflow_id"`
		UpdateID   string          `json:"update_id"`
		WaitID     string          `json:"wait_id"`
		State      json.RawMessage `json:"state"`
	}
	data, _ := io.ReadAll(io.LimitReader(r.Body, 128*1024))
	if err := json.Unmarshal(data, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON"})
		return
	}
	updated := false
	for _, item := range s.assessments.list() {
		if item.status() != "pending" || item.TaskID != req.WorkflowID || (req.WaitID != "" && item.WaitID != req.WaitID) {
			continue
		}
		merged := flowclient.WithJSONFields(item.Body, map[string]any{
			"workflow_state": req.State,
			"last_update_id": req.UpdateID,
		})
		item.Body = merged
		if err := s.assessments.put(item); err == nil {
			updated = true
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "updated", "matched": updated})
}

// reconcileExpired checks pending to-dos against the engine's wait activities
// and closes waits that have timed out, been cancelled, or completed elsewhere.
// It checks every pending item (not only past-deadline ones) so a workflow
// Cancel propagates to the 30185 console promptly, not at deadline.
func (s *Service) reconcileExpired(r *http.Request) {
	if s.cfg.EngineURL == "" {
		return
	}
	for _, item := range s.assessments.list() {
		if item.WaitID == "" || item.status() != "pending" {
			continue
		}
		endpoint := strings.TrimRight(s.cfg.EngineURL, "/") + "/api/v1/workflows/" +
			url.PathEscape(item.TaskID) + "/activities"
		status, resp, err := s.getEngine(r, endpoint)
		if err != nil || status != http.StatusOK {
			continue
		}
		var payload struct {
			Activities []struct {
				TaskID string `json:"task_id"`
				Status string `json:"status"`
			} `json:"activities"`
		}
		if err := json.Unmarshal(resp, &payload); err != nil {
			continue
		}
		waitStatus := ""
		for _, a := range payload.Activities {
			if a.TaskID == item.WaitID {
				waitStatus = a.Status
				break
			}
		}
		if waitStatus == "pending" || waitStatus == "claimed" {
			continue
		}
		reason := "engine wait expired or closed"
		if waitStatus != "" {
			reason = "engine wait " + waitStatus
		}
		if _, _, err := s.assessments.expire(item.TaskID, reason); err != nil {
			s.log.Printf("persist expired assessment failed: %v", err)
		} else {
			s.log.Printf("manual todo expired taskid=%s reason=%s", item.TaskID, reason)
		}
	}
}

func (s *Service) getEngine(r *http.Request, endpoint string) (int, []byte, error) {
	timeout := s.cfg.ClientTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	ctx, cancel := context.WithTimeout(r.Context(), timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return 0, nil, err
	}
	resp, err := (&http.Client{Timeout: timeout}).Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 256*1024))
	return resp.StatusCode, data, err
}

func (s *Service) postEngine(endpoint string, body []byte) (int, []byte, error) {
	timeout := s.cfg.ClientTimeout
	if timeout <= 0 {
		timeout = 5 * time.Second
	}
	resp, err := (&http.Client{Timeout: timeout}).Post(endpoint, "application/json", bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, 64*1024))
	return resp.StatusCode, data, err
}

// clearAssessments supports the Test Launch "Clear all data" reset: dropping
// buffered decisions prevents stale assessments from resuming later with only
// the downstream half of their chain recorded.
func (s *Service) clearAssessments(w http.ResponseWriter, _ *http.Request) {
	n, err := s.assessments.clear()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"cleared": n})
}

type confirmRequest struct {
	TaskID      string `json:"taskid"`
	CandidateID string `json:"candidate_id"`
}

func decodeConfirm(r *http.Request) confirmRequest {
	var req confirmRequest
	b := readBody(r)
	if len(b) > 0 {
		_ = json.Unmarshal(b, &req)
	}
	if req.TaskID == "" {
		req.TaskID = r.URL.Query().Get("taskid")
	}
	if req.CandidateID == "" {
		req.CandidateID = r.URL.Query().Get("candidate_id")
	}
	return req
}

// selectCandidate returns the operator-selected candidate by id. An empty id
// means "accept the default", which is handled by selectSuggestion.
func selectCandidate(v any, id string) (map[string]any, int, bool) {
	items, ok := v.([]any)
	if !ok {
		return nil, 0, false
	}
	for _, raw := range items {
		m, ok := raw.(map[string]any)
		if !ok {
			continue
		}
		candidateID, _ := m["id"].(string)
		if candidateID == id {
			return m, len(items), true
		}
	}
	return nil, len(items), false
}

// confirmAssessment resumes a pending manual decision. For Manual Process
// wait-node to-dos it calls the engine's wait complete API with the full merged
// business body; the engine then emits the wait node's outgoing "decision" tag.
// Legacy buffered assessments (no WaitID) still emit through callDownstream.
func (s *Service) confirmAssessment(w http.ResponseWriter, r *http.Request) {
	req := decodeConfirm(r)
	if req.TaskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid required"})
		return
	}
	item, ok := s.assessments.get(req.TaskID)
	if !ok || item.status() != "pending" {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending assessment for taskid"})
		return
	}
	var payload map[string]any
	_ = json.Unmarshal(item.Body, &payload)
	if payload == nil {
		payload = map[string]any{}
	}

	var selected map[string]any
	var count int
	if req.CandidateID == "" {
		selected, count = selectSuggestion(payload["candidateInfo"])
	} else {
		var found bool
		selected, count, found = selectCandidate(payload["candidateInfo"], req.CandidateID)
		if !found {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "candidate_id not found in candidateInfo"})
			return
		}
	}

	tag := s.outputTagFromCatalog("/assessSuggestion", item.Body)
	body := flowclient.WithJSONFields(item.Body, map[string]any{
		"stage":          "decision",
		"flow":           stringField(payload["flow"]),
		"decision":       selected,
		"candidates":     count,
		"selection_note": "operator confirmed one candidateInfo entry",
	})
	if item.WaitID != "" {
		s.confirmWait(w, item, body, tag, selected)
		return
	}
	// Legacy path: take the buffered item so a duplicate confirm cannot emit twice.
	item, _ = s.assessments.take(req.TaskID)
	newSpan, status, err := s.callDownstream(item.Ctx, tag, body, nil)
	if err != nil {
		// Restore the pending item so the operator can retry after a transient
		// failure; no downstream call was completed.
		_ = s.assessments.put(item)
		s.log.Printf("confirm %s failed: %v", req.TaskID, err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	code := http.StatusOK
	if status < 200 || status >= 300 {
		code = http.StatusBadGateway
	}
	s.log.Printf("assessment confirmed taskid=%s buffered_spanid=%s tag=%s new_spanid=%s downstream=%d",
		item.Ctx.TaskID, item.Ctx.SpanID, tag, newSpan, status)
	writeJSON(w, code, map[string]any{
		"service":            s.name,
		"status":             "confirmed",
		"taskid":             item.Ctx.TaskID,
		"buffered_spanid":    item.Ctx.SpanID,
		"selected_candidate": selected,
		"emitted": map[string]any{
			"tag":               tag,
			"spanid":            newSpan,
			"parent_spanid":     item.Ctx.SpanID,
			"downstream_status": status,
		},
	})
}

// confirmWait completes the engine's durable wait activity. The completion body
// carries all fields downstream needs, because the engine uses it verbatim as
// the body of the outgoing "decision" tag continuation.
func (s *Service) confirmWait(w http.ResponseWriter, item pendingReview, body []byte, tag string, selected map[string]any) {
	if s.cfg.EngineURL == "" {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "engine URL is not configured"})
		return
	}
	endpoint := strings.TrimRight(s.cfg.EngineURL, "/") + "/api/v1/workflows/" +
		url.PathEscape(item.TaskID) + "/activities/" + url.PathEscape(item.WaitID) + "/complete"
	status, resp, err := s.postEngine(endpoint, body)
	if err != nil {
		s.log.Printf("engine complete failed taskid=%s: %v", item.TaskID, err)
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "engine call failed: " + err.Error()})
		return
	}
	if status == http.StatusNotFound {
		if _, _, err := s.assessments.expire(item.TaskID, "engine wait is no longer pending"); err != nil {
			s.log.Printf("persist expired assessment failed: %v", err)
		}
		s.log.Printf("manual todo expired taskid=%s engine=404", item.TaskID)
		writeJSON(w, http.StatusConflict, map[string]any{
			"error": "manual decision expired: engine wait is no longer pending", "taskid": item.TaskID,
		})
		return
	}
	if status < 200 || status >= 300 {
		s.log.Printf("engine complete rejected taskid=%s status=%d body=%s", item.TaskID, status, strings.TrimSpace(string(resp)))
		writeJSON(w, http.StatusBadGateway, map[string]any{
			"error": "engine rejected decision", "engine_status": status, "engine_body": string(resp),
		})
		return
	}
	if _, _, err := s.assessments.decide(item.TaskID, "confirmed", "operator", ""); err != nil {
		s.log.Printf("assessment decision persisted but store save failed: %v", err)
	}
	s.log.Printf("manual wait completed taskid=%s wait_id=%s next_tag=%s spanid=%s",
		item.TaskID, item.WaitID, tag, item.Ctx.SpanID)
	writeJSON(w, http.StatusOK, map[string]any{
		"service":            s.name,
		"status":             "confirmed",
		"taskid":             item.TaskID,
		"wait_id":            item.WaitID,
		"selected_candidate": selected,
		"engine":             json.RawMessage(resp),
	})
}

// publishInfo is one of the two parallel consumers of fusion-info:
// Info Assessment publishes the fused intelligence online. It
// deliberately does NOT emit a further tag; Distribution is the branch that
// ends the flow.
func (s *Service) publishInfo(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	if s.stopAt(r, body) != "" {
		s.emit(w, r, flowclientFromRequest(r), TerminatedTag, body, nil)
		return
	}
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	writeJSON(w, http.StatusOK, map[string]any{
		"service":       s.name,
		"stage":         "online",
		"flow":          stringField(payload["flow"]),
		"fanout_target": payload["fanout_target"],
		"output_tag":    payload["output_tag"],
		"fusionInfo":    payload["fusionInfo"],
		"received": map[string]string{
			"taskid":        r.Header.Get(flowclient.HeaderTaskID),
			"spanid":        r.Header.Get(flowclient.HeaderSpanID),
			"parent_spanid": r.Header.Get(flowclient.HeaderParentSpanID),
		},
	})
}

// distributeInfo is the Distribution action for fusion-info and the
// branch that ends the flow. It distributes the fused intelligence without
// emitting another tag; the 2xx response event for the shared fusion-info
// tag is what lets the engine mark the flow completed.
func (s *Service) distributeInfo(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	if s.stopAt(r, body) != "" {
		s.emit(w, r, flowclientFromRequest(r), TerminatedTag, body, nil)
		return
	}
	var payload map[string]any
	_ = json.Unmarshal(body, &payload)
	writeJSON(w, http.StatusOK, map[string]any{
		"service":       s.name,
		"stage":         "distributed",
		"flow":          stringField(payload["flow"]),
		"fanout_target": payload["fanout_target"],
		"output_tag":    payload["output_tag"],
		"fusionInfo":    payload["fusionInfo"],
		"received": map[string]string{
			"taskid":        r.Header.Get(flowclient.HeaderTaskID),
			"spanid":        r.Header.Get(flowclient.HeaderSpanID),
			"parent_spanid": r.Header.Get(flowclient.HeaderParentSpanID),
		},
	})
}

const assessmentPageHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1"><title>Info Assessment</title>
<style>
 :root{--bg:#f4f6fa;--panel:#fff;--text:#1f2937;--muted:#6b7280;--border:#e5e7eb;--soft:#f9fafb;--primary:#2563eb;--shadow:0 1px 2px rgba(16,24,40,.04),0 4px 14px rgba(16,24,40,.04)}
 *{box-sizing:border-box}
 body{margin:0;padding:22px;background:var(--bg);color:var(--text);font:14px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI","PingFang SC",sans-serif}
 .wrap{max-width:1060px;margin:0 auto}
 .card{background:var(--panel);border:1px solid var(--border);border-radius:12px;box-shadow:var(--shadow);padding:18px 20px;margin-bottom:14px}
 .card h2{margin:0;font-size:17px}
 .desc{margin:6px 0 0;color:var(--muted);font-size:12.5px}
 .msg{margin:10px 0 0;font-size:12.5px;font-weight:600;color:var(--primary)}
 .msg:empty{display:none}
 .empty{color:var(--muted);text-align:center;padding:28px 0;font-size:13px}
 .item-head{display:flex;align-items:flex-start;gap:10px;flex-wrap:wrap;padding-bottom:12px;border-bottom:1px solid var(--border)}
 .taskid{font:600 13.5px/1.4 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
 .pill{font-size:10px;font-weight:700;padding:2px 8px;border-radius:20px;color:#92400e;background:#fef3c7;border:1px solid #fcd34d}
 .spacer{margin-left:auto}
 .meta{display:flex;gap:18px;flex-wrap:wrap;margin:10px 0 0;font-size:11.5px;color:var(--muted)}
 .meta b{font-weight:600;color:#4b5563}
 .mono{font-family:ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
 .section-title{font-size:11px;font-weight:700;letter-spacing:.5px;text-transform:uppercase;color:var(--muted);margin:14px 0 8px}
 .choices{display:grid;grid-template-columns:repeat(auto-fill,minmax(260px,1fr));gap:8px}
 .choice{display:flex;align-items:flex-start;gap:8px;padding:9px 11px;border:1px solid var(--border);border-radius:9px;background:var(--soft);cursor:pointer;font-size:12.5px}
 .choice:hover{border-color:#93c5fd;background:#eff6ff}
 .choice:has(input:checked){border-color:var(--primary);background:#eff6ff}
 .choice input{margin:3px 0 0;flex:none}
 .choice .cid{font-weight:600}
 .choice .score{color:var(--muted);white-space:nowrap}
 details{margin-top:12px}
 summary{cursor:pointer;font-size:12px;color:var(--muted);user-select:none}
 summary:hover{color:var(--primary)}
 pre{white-space:pre-wrap;word-break:break-word;max-height:220px;overflow:auto;margin:8px 0 0;padding:10px 12px;background:var(--soft);border:1px solid var(--border);border-radius:8px;font:11.5px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
 .actions{display:flex;justify-content:flex-end;margin-top:12px}
 button{cursor:pointer;padding:7px 16px;border:1px solid var(--primary);border-radius:8px;background:var(--primary);color:#fff;font:inherit;font-size:12.5px;font-weight:600}
 button:hover{background:#1d4ed8}
 .none{color:var(--muted);font-size:12.5px}
 .expired{opacity:.75;border-style:dashed}
 .done{opacity:.7}
 .focus{outline:2px solid #d97706;outline-offset:-2px}
</style></head>
<body><div class="wrap">
 <section class="card">
  <h2>Manual Process - Info Assessment</h2>
  <p class="desc">The workflow engine parks the flow on a durable wait node until an operator selects a candidate and clicks Confirm. No login is required.</p>
  <p class="msg" id="msg"></p>
 </section>
 <div id="rows"></div>
</div>
<script>
const focusTask=new URLSearchParams(location.search).get('taskid')||'';
function el(tag, cls, text){const n=document.createElement(tag);if(cls)n.className=cls;if(text!=null)n.textContent=String(text);return n;}
async function load(){
 const d=await (await fetch('/assessments')).json();
 const host=document.getElementById('rows');
 host.innerHTML='';
 const pending=d.pending||[];
 if(!pending.length){host.appendChild(el('div','card empty','No pending assessments'));return;}
 let focusEl=null;
 for(const p of pending){
  const status=p.status||'pending';
  const isPending=status==='pending';
  const focused=focusTask&&p.taskid===focusTask;
  const card=el('section','card'+(status==='expired'?' expired':(isPending?'':' done'))+(focused?' focus':''));
  if(focused){card.id='focus-row';focusEl=card;document.getElementById('msg').textContent='Focused on task '+p.taskid+' · status: '+status;}
  const head=el('div','item-head');
  head.appendChild(el('span','taskid',p.taskid));
  head.appendChild(el('span','pill',p.flow||'info'));
  head.appendChild(el('span','spacer'));
  head.appendChild(el('span','meta','Created '+String(p.created_at||'')));
  card.appendChild(head);
  const meta=el('div','meta');
  for(const [label,value] of [['status',status],['wait_id',p.wait_id],['deadline',p.deadline],['buffered spanid',p.spanid],['parent spanid',p.parent_spanid]]){
   if(!value&&label!=='status')continue;
   const item=el('span');
   item.appendChild(document.createTextNode(label+': '));
   item.appendChild(el('b','mono',value||''));
   meta.appendChild(item);
  }
  if(p.decision&&p.decision.comment)meta.appendChild(el('span','',p.decision.comment));
  card.appendChild(meta);
  card.appendChild(el('div','section-title','Candidates'));
  const choices=el('div','choices');
  const list=p.candidateInfo||[];
  if(!list.length){choices.appendChild(el('div','none','No candidateInfo'));}
  for(let i=0;i<list.length;i++){
   const c=list[i];
   const label=el('label','choice');
   const input=el('input');
   input.type='radio'; input.name='candidate-'+p.taskid; input.value=String(c.id||''); input.checked=(i===0);
   label.appendChild(input);
   const text=el('span');
   text.appendChild(el('span','cid',String(c.id||'')));
   text.appendChild(document.createTextNode(' - '+String(c.title||'')+' '));
   text.appendChild(el('span','score','(score '+(c.score==null?'':String(c.score))+')'));
   label.appendChild(text);
   choices.appendChild(label);
  }
  card.appendChild(choices);
  const det=el('details');
  det.appendChild(el('summary','','Request body (JSON)'));
  det.appendChild(el('pre','',JSON.stringify(p.body,null,2)));
  card.appendChild(det);
  const actions=el('div','actions');
  if(isPending){const btn=el('button','','Confirm');btn.onclick=function(){confirmTask(p.taskid);};actions.appendChild(btn);}
  card.appendChild(actions);
  host.appendChild(card);
 }
 if(focusEl)focusEl.scrollIntoView({block:'center'});
}
async function confirmTask(taskid){
 const selected=document.querySelector('input[name="candidate-'+CSS.escape(taskid)+'"]:checked');
 const candidate_id=selected?selected.value:'';
 const r=await fetch('/confirm',{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({taskid:taskid,candidate_id:candidate_id})});
 let text='confirm -> '+r.status;
 try{const out=await r.json();if(out.error){text+=' '+out.error;}else if(out.engine){text+=' next_tag='+(out.engine.next_tag||'');}else if(out.emitted){text+=' tag='+out.emitted.tag+' span='+out.emitted.spanid;}}catch(e){}
 document.getElementById('msg').textContent=text;
 load();
}
load();setInterval(load,3000);
</script></body></html>`

func (s *Service) assessmentPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(assessmentPageHTML))
}
