// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"database/sql"
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// WithPending attaches the durable work log. Without it the resume endpoints
// report 503 so callers can tell "no database" apart from "no pending tasks".
func (s *HTTPServer) WithPending(st *pgstore.Store) *HTTPServer {
	if st == nil {
		// Keep the interfaces nil; storing a typed nil would defeat the
		// "durable features disabled" checks and panic when merged at startup.
		return s
	}
	s.pg = st
	s.merges = st
	s.calls = st
	s.compensations = st
	return s
}

func (s *HTTPServer) requirePG(w http.ResponseWriter) bool {
	if s.pg == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "durable work log is not configured (start flow-engine with -pg-dsn)",
		})
		return false
	}
	return true
}

func parseTimeParam(raw string, fallback time.Time) time.Time {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return fallback
	}
	if t, err := time.Parse(time.RFC3339Nano, raw); err == nil {
		return t
	}
	if d, err := time.ParseDuration(raw); err == nil {
		return time.Now().Add(-d)
	}
	return fallback
}

// GET /api/v1/pending-tasks?service=B&from=24h&to=&limit=100
// Returns unfinished calls for one service inside a time window. A service
// calls this on startup (or on a timer) after a crash to find its own work.
func (s *HTTPServer) listPendingTasks(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	q := r.URL.Query()
	service := q.Get("service")
	now := time.Now()
	from := parseTimeParam(q.Get("from"), now.Add(-24*time.Hour))
	to := parseTimeParam(q.Get("to"), now)
	if !to.After(from) {
		to = from.Add(24 * time.Hour)
	}
	limit, _ := strconv.Atoi(q.Get("limit"))
	rows, err := s.pg.ListPending(r.Context(), service, from, to, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service": service, "from": from, "to": to, "count": len(rows), "tasks": rows,
	})
}

// GET /api/v1/pg/rows?service=&limit=100
// Dumps the durable work log for the management page, independent of status.
func (s *HTTPServer) pgRows(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	service := r.URL.Query().Get("service")
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	rows, err := s.pg.Dump(r.Context(), service, limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	stats, err := s.pg.Stats(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"rows": rows, "stats": stats, "count": len(rows)})
}

// GET /api/v1/pg/stats
func (s *HTTPServer) pgStats(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	stats, err := s.pg.Stats(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

type claimRequest struct {
	TaskID       string `json:"taskid"`
	SpanID       string `json:"spanid"`
	Worker       string `json:"worker"`
	LeaseSeconds int    `json:"lease_seconds"`
}

// POST /api/v1/pending-tasks/claim
// Atomically leases a call. Two replicas cannot replay the same task.
func (s *HTTPServer) claimPendingTask(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	var req claimRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.TaskID == "" || req.SpanID == "" || req.Worker == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid, spanid and worker are required"})
		return
	}
	row, err := s.pg.Claim(r.Context(), req.TaskID, req.SpanID, req.Worker, req.LeaseSeconds)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "task is already claimed or no longer pending"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, row)
}

type completeRequest struct {
	TaskID     string `json:"taskid"`
	SpanID     string `json:"spanid"`
	Worker     string `json:"worker"`
	Status     string `json:"status"`
	HTTPStatus string `json:"http_status"`
	LastError  string `json:"last_error"`
}

// POST /api/v1/pending-tasks/complete
// Marks a leased call finished. A successful resume also injects a synthetic
// 200 response event into the read model so Task Tracking turns the step green.
func (s *HTTPServer) completePendingTask(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	var req completeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if req.TaskID == "" || req.SpanID == "" || req.Worker == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid, spanid and worker are required"})
		return
	}
	if req.Status == "" {
		req.Status = "completed"
	}
	if req.HTTPStatus == "" {
		if req.Status == "completed" {
			req.HTTPStatus = "200"
		} else {
			req.HTTPStatus = "503"
		}
	}
	row, err := s.pg.Complete(r.Context(), req.TaskID, req.SpanID, req.Worker, req.Status, req.HTTPStatus, req.LastError)
	if err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "lease no longer held by this worker"})
			return
		}
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if req.Status == "completed" {
		s.injectResumeResponse(row)
		s.store.MarkRecovered(row.TaskID)
	}
	writeJSON(w, http.StatusOK, row)
}

func (s *HTTPServer) injectResumeResponse(row *pgstore.Row) {
	if row == nil || row.TaskID == "" || row.SpanID == "" {
		return
	}
	path := row.Path
	if path == "" {
		path = "/output/" + row.Tag
	}
	e := flowagent.TraceEvent{
		Phase:         "response",
		Tag:           row.Tag,
		TaskID:        row.TaskID,
		SpanID:        row.SpanID,
		ParentSpanID:  row.ParentSpanID,
		Method:        "POST",
		Path:          path,
		Status:        "200",
		Body:          `{"resumed":true,"source":"durable-work-log"}`,
		Pod:           row.TargetService,
		Timestamp:     time.Now(),
		SourceService: row.SourceService,
	}
	if err := s.store.Apply(e); err != nil {
		log.Printf("resume: inject completion event failed taskid=%s spanid=%s: %v", row.TaskID, row.SpanID, err)
	}
}
