// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// listDecisions exposes the durable decision inbox for operations, including
// dead-letter diagnosis and tenant-scoped inspection.
func (s *HTTPServer) listDecisions(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	items, err := s.pg.ListDecisions(r.Context(), pgstore.DecisionFilter{
		Status:     q.Get("status"),
		WorkflowID: q.Get("workflow_id"),
		TenantID:   s.tenantFromRequest(r),
		Limit:      limit,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"decisions": items})
}

// redriveDecision returns one dead-lettered decision to the pending queue.
func (s *HTTPServer) redriveDecision(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id := r.PathValue("id")
	d, err := s.pg.GetDecision(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if d == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "decision not found"})
		return
	}
	tenant := s.tenantFromRequest(r)
	if tenant != "" && !s.requireWorkflowTenant(w, r, d.WorkflowID) {
		return
	}
	redriven, err := s.pg.RedriveDecision(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !redriven {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "decision is not dead_letter"})
		return
	}
	if s.workflow != nil {
		s.workflow.metrics.incRedrive()
	}
	_ = s.pg.RecordAudit(r.Context(), d.WorkflowID, tenant, "api", "decision.redrive", map[string]any{
		"decision_id": id, "attempts_before": d.Attempts, "last_error": d.LastError,
	})
	writeJSON(w, http.StatusOK, map[string]any{"status": "redriven", "decision_id": id})
}

// pauseWorkflow parks a running execution without cancelling its durable work.
func (s *HTTPServer) pauseWorkflow(w http.ResponseWriter, r *http.Request) {
	s.setWorkflowPause(w, r, true)
}

// resumeWorkflow releases a paused execution so queued decisions resume.
func (s *HTTPServer) resumeWorkflow(w http.ResponseWriter, r *http.Request) {
	s.setWorkflowPause(w, r, false)
}

func (s *HTTPServer) setWorkflowPause(w http.ResponseWriter, r *http.Request, paused bool) {
	if !s.requirePG(w) {
		return
	}
	id := r.PathValue("id")
	if !s.requireWorkflowTenant(w, r, id) {
		return
	}
	if err := s.pg.SetWorkflowPaused(r.Context(), id, paused); err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		} else if strings.Contains(err.Error(), "cannot pause or resume") {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	action := "workflow.resume"
	if paused {
		action = "workflow.pause"
	}
	_ = s.pg.RecordAudit(r.Context(), id, s.tenantFromRequest(r), "api", action, map[string]any{})
	status := "running"
	if paused {
		status = "paused"
	}
	writeJSON(w, http.StatusOK, map[string]any{"workflow_id": id, "status": status})
}

// resetWorkflow truncates authoritative history after a chosen event and
// replays the corresponding decision.
func (s *HTTPServer) resetWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) || !s.requireWorkflow(w) {
		return
	}
	id := r.PathValue("id")
	if !s.requireWorkflowTenant(w, r, id) {
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	var req struct {
		EventID string `json:"event_id"`
	}
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	req.EventID = strings.TrimSpace(req.EventID)
	if req.EventID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "event_id is required"})
		return
	}
	events, err := s.pg.ListHistoryAll(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	target := resetTargetEvent(events, req.EventID)
	if target == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "history event not found: " + req.EventID})
		return
	}
	replayInput := resetReplayInput(events, target)
	summary, err := s.pg.ResetWorkflowFromEvent(r.Context(), id, req.EventID)
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	tenant := s.tenantFromRequest(r)
	if tenant == "" {
		if exec, err := s.pg.GetExecution(r.Context(), id); err == nil && exec != nil {
			tenant = exec.TenantID
		}
	}
	replay, replayErr := s.reissueResetTarget(r.Context(), id, target, replayInput)
	if replayErr != nil {
		summary["replay_error"] = replayErr.Error()
	} else {
		for k, v := range replay {
			summary["replay_"+k] = v
		}
	}
	s.workflow.metrics.incReset()
	_ = s.pg.RecordAudit(r.Context(), id, tenant, "api", "workflow.reset", summary)
	writeJSON(w, http.StatusOK, map[string]any{"status": "reset", "detail": summary})
}

// opsMetricsSummary returns the JSON view of Prometheus gauges and process
// latency histograms used by the operations page.
func (s *HTTPServer) opsMetricsSummary(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	c, err := s.pg.CountReliability(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	uptime := 0.0
	if !s.startedAt.IsZero() {
		uptime = time.Since(s.startedAt).Seconds()
	}
	var m opsMetricsSnapshot
	if s.workflow != nil {
		m = s.workflow.metrics.snapshot()
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"uptime_seconds":     uptime,
		"executions_by_status": c.ExecutionsByStatus,
		"executions_by_flow":   c.ExecutionsByFlow,
		"decisions_pending":    c.DecisionsPending,
		"decisions_dead":       c.DecisionsDead,
		"dispatches_pending":   c.DispatchesPending,
		"activities_pending":   c.ActivitiesPending,
		"schedules_paused":     c.SchedulesPaused,
		"latency":              m,
	})
}
