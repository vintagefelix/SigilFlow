// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"net/http"
	"strconv"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func (s *HTTPServer) requireWorkflow(w http.ResponseWriter) bool {
	if s.workflow == nil || s.workflow.pg == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "workflow engine not enabled (PostgreSQL durable work log required)",
		})
		return false
	}
	return true
}

// listWorkflows serves the authoritative execution states.
func (s *HTTPServer) listWorkflows(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	q := r.URL.Query()
	limit := 100
	if raw := q.Get("limit"); raw == "all" {
		limit = 500
	} else if n, err := strconv.Atoi(raw); err == nil && n > 0 {
		limit = n
		if limit > 500 {
			limit = 500
		}
	}
	offset, _ := strconv.Atoi(q.Get("offset"))
	if offset < 0 {
		offset = 0
	}
	cursor, err := pgstore.DecodeExecutionCursor(q.Get("cursor"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if cursor != nil {
		offset = 0
	}
	f := pgstore.ExecutionFilter{
		Status:           q.Get("status"),
		FlowType:         q.Get("flow_type"),
		FlowID:           q.Get("flow_id"),
		TenantID:         s.tenantFromRequest(r),
		BusinessKey:      q.Get("business_key"),
		Region:           q.Get("region"),
		ParentWorkflowID: q.Get("parent_workflow_id"),
		Limit:            limit,
		Offset:           offset,
		Cursor:           cursor,
	}
	if raw := q.Get("since"); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			f.Since = &t
		}
	}
	if raw := q.Get("until"); raw != "" {
		if t, err := time.Parse(time.RFC3339, raw); err == nil {
			f.Until = &t
		}
	}
	execs, nextCursor, err := s.workflow.pg.ListExecutionsPage(r.Context(), f)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	resp := map[string]any{"executions": execs}
	if nextCursor != "" {
		resp["next_cursor"] = nextCursor
	}
	writeJSON(w, http.StatusOK, resp)
}

// getWorkflow is the authoritative query endpoint: execution state, ordered
// history, pending activities and flowchart-derived next tags.
func (s *HTTPServer) getWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	res, err := s.workflow.Describe(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, res)
}

func (s *HTTPServer) getWorkflowHistory(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	limit := 200
	if n, err := strconv.Atoi(r.URL.Query().Get("limit")); err == nil && n > 0 {
		limit = n
	}
	events, err := s.workflow.pg.ListHistory(r.Context(), r.PathValue("id"), limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"history": events})
}

func (s *HTTPServer) getWorkflowActivities(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	tasks, err := s.workflow.pg.ListActivities(r.Context(), r.PathValue("id"), 200)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"activities": tasks})
}

// signalWorkflow records a SignalReceived history event before applying it.
func (s *HTTPServer) signalWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	var body struct {
		Signal string          `json:"signal"`
		Data   json.RawMessage `json:"data"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if body.Signal == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "signal is required"})
		return
	}
	if err := s.workflow.Signal(r.Context(), r.PathValue("id"), body.Signal, body.Data); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "signalled", "signal": body.Signal})
}

// cancelWorkflow is the workflow-scoped alias of the unified cancel handler.
// It keeps the 503 contract when the durable engine is disabled, then runs
// the exact same cancellation path as POST /api/v1/flows/{taskid}/cancel.
func (s *HTTPServer) cancelWorkflow(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	s.cancelExecution(w, r)
}
