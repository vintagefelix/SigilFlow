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

func (s *HTTPServer) requireWorkflowPG(w http.ResponseWriter) bool {
	if !s.requirePG(w) {
		return false
	}
	if s.workflow == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "workflow engine not configured"})
		return false
	}
	return true
}

// requireWorkflowTenant enforces row-level tenant isolation when a tenant is
// supplied (or required). An empty execution tenant is shared and accessible.
func (s *HTTPServer) requireWorkflowTenant(w http.ResponseWriter, r *http.Request, workflowID string) bool {
	tenant := s.tenantFromRequest(r)
	if tenant == "" || s.pg == nil {
		return true
	}
	exec, err := s.pg.GetExecution(r.Context(), workflowID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return false
	}
	if exec == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "workflow not found"})
		return false
	}
	if exec.TenantID != "" && exec.TenantID != tenant {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "workflow belongs to another tenant"})
		return false
	}
	return true
}

func (s *HTTPServer) updateWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflowPG(w) {
		return
	}
	workflowID := r.PathValue("id")
	if !s.requireWorkflowTenant(w, r, workflowID) {
		return
	}
	var req struct {
		UpdateID string          `json:"update_id"`
		Name     string          `json:"name"`
		Data     json.RawMessage `json:"data"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 128*1024))
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	req.UpdateID = strings.TrimSpace(req.UpdateID)
	if req.UpdateID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "update_id is required"})
		return
	}
	if len(req.Data) == 0 {
		req.Data = json.RawMessage("{}")
	}
	applied, state, err := s.workflow.ApplyUpdate(r.Context(), workflowID, req.UpdateID, req.Name, req.Data, s.tenantFromRequest(r))
	if err != nil {
		status := http.StatusInternalServerError
		if strings.Contains(err.Error(), "not found") {
			status = http.StatusNotFound
		} else if strings.Contains(err.Error(), "cannot apply update") || strings.Contains(err.Error(), "does not match") || strings.Contains(err.Error(), "must be a JSON object") {
			status = http.StatusConflict
		}
		writeJSON(w, status, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":     "applied",
		"applied":    applied,
		"update_id":  req.UpdateID,
		"workflow_id": workflowID,
		"state":      state,
	})
}

func (s *HTTPServer) listWorkflowUpdates(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	workflowID := r.PathValue("id")
	if !s.requireWorkflowTenant(w, r, workflowID) {
		return
	}
	items, err := s.pg.ListWorkflowUpdates(r.Context(), workflowID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"updates": items})
}

func (s *HTTPServer) listAudit(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	q := r.URL.Query()
	limit, _ := strconv.Atoi(q.Get("limit"))
	items, err := s.pg.ListAudit(r.Context(), pgstore.AuditFilter{
		WorkflowID: q.Get("workflow_id"),
		TenantID:   s.tenantFromRequest(r),
		Action:     q.Get("action"),
		Limit:      limit,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"audit": items})
}

// metrics exposes Prometheus text-format gauges computed from PostgreSQL.
// /metrics is intentionally exempt from the API token so Prometheus can scrape
// it without embedding credentials; deploy it on a restricted network when
// token auth is enabled.
func (s *HTTPServer) metrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	if s.pg == nil {
		_, _ = w.Write([]byte("# HELP sigilflow_up 1 when the engine is running.\n# TYPE sigilflow_up gauge\nsigilflow_up 1\n"))
		return
	}
	c, err := s.pg.CountReliability(r.Context())
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	var uptime time.Duration
	if !s.startedAt.IsZero() {
		uptime = time.Since(s.startedAt)
	}
	output := promSummary(c, uptime)
	if s.workflow != nil && s.workflow.metrics != nil {
		var b strings.Builder
		s.workflow.metrics.writePrometheus(&b)
		output += b.String()
	}
	_, _ = w.Write([]byte(output))
}

func (s *HTTPServer) triggerSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id := r.PathValue("id")
	sc, ok := s.requireScheduleTenant(w, r, id)
	if !ok {
		return
	}
	tenant := s.tenantFromRequest(r)
	taskID, err := triggerScheduledFlow(r.Context(), &http.Client{Timeout: ScheduleLaunchTimeout}, sc)
	if err != nil {
		_ = s.pg.RecordScheduleRun(r.Context(), id, "", "failed", err.Error(), time.Now().UTC())
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	_ = s.pg.RecordScheduleRun(r.Context(), id, taskID, "manual", "", time.Now().UTC())
	_ = s.pg.NoteScheduleRun(r.Context(), id, taskID)
	_ = s.pg.RecordAudit(r.Context(), taskID, tenant, "api", "schedule.trigger", map[string]any{"schedule_id": id})
	writeJSON(w, http.StatusOK, map[string]any{"status": "triggered", "schedule_id": id, "workflow_id": taskID})
}

func (s *HTTPServer) listScheduleRuns(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	if _, ok := s.requireScheduleTenant(w, r, r.PathValue("id")); !ok {
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	runs, err := s.pg.ListScheduleRuns(r.Context(), r.PathValue("id"), limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"runs": runs})
}
