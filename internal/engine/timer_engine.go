// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// Workflow-owned durable timer.
//
// A business service emits timer-request through its pod-local proxy /output
// listener. The routes-k8s entry for that tag points at flow-engine's
// /api/v1/timers/request, so the control plane intercepts the command instead
// of a standalone timer service handling it. The timer becomes one row in the
// unified activity_tasks queue (kind=timer) together with its due time and
// resume tag; the single workflow engine scan loop claims and emits timer-fired
// (or timer-cancelled) through the replay gateway's flow-agent. There is no second
// timer table and no separate timer scanner to keep in sync.
const (
	TimerStartTag     = "timer-request"
	TimerFiredTag     = "timer-fired"
	TimerCancelledTag = "timer-cancelled"

	TimerDefaultDelayMS = 2000
	TimerMinDelayMS     = 50
	TimerMaxDelayMS     = 600000
	TimerMaxAttempts    = 5

	TimerIDHeader = "x-sigilflow-timer-id"
)

var safeTimerID = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

type timerRequestPayload struct {
	TaskID       string `json:"taskid"`
	TimerID      string `json:"timer_id"`
	DelayMS      int    `json:"timer_delay_ms"`
	CancelMS     int    `json:"timer_cancel_ms"`
	Flow         string `json:"flow"`
	ParentSpanID string `json:"parent_spanid"`
}

// timerCommand is the validated input of one StartTimer command.
type timerCommand struct {
	TaskID       string
	SpanID       string
	ParentSpanID string
	TimerID      string
	DelayMS      int
	CancelMS     int
	FireAt       time.Time
	CancelAt     *time.Time
	DueAt        time.Time
	EmitTag      string
	Body         []byte
	Headers      map[string]string
	ScheduledAt  time.Time
}

// parseTimerCommand validates an intercepted timer-request and computes its
// durable schedule. Validation is pure so it can be tested without PostgreSQL.
func parseTimerCommand(r *http.Request, data []byte) (timerCommand, int, string) {
	var req timerRequestPayload
	if len(data) > 0 {
		if err := json.Unmarshal(data, &req); err != nil {
			return timerCommand{}, http.StatusBadRequest, "invalid JSON: " + err.Error()
		}
	}
	taskID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	if taskID == "" {
		taskID = strings.TrimSpace(req.TaskID)
	}
	if taskID == "" {
		return timerCommand{}, http.StatusBadRequest, "taskid is required"
	}
	spanID := strings.TrimSpace(r.Header.Get(flowclient.HeaderSpanID))
	if spanID == "" {
		spanID = strings.TrimSpace(req.ParentSpanID)
	}
	parentSpanID := strings.TrimSpace(r.Header.Get(flowclient.HeaderParentSpanID))
	if parentSpanID == "" {
		parentSpanID = spanID
	}
	delayMS := req.DelayMS
	if delayMS == 0 {
		delayMS = TimerDefaultDelayMS
	}
	if delayMS < TimerMinDelayMS || delayMS > TimerMaxDelayMS {
		return timerCommand{}, http.StatusBadRequest, fmt.Sprintf("timer_delay_ms must be between %d and %d", TimerMinDelayMS, TimerMaxDelayMS)
	}
	cancelMS := req.CancelMS
	if cancelMS < 0 || cancelMS > TimerMaxDelayMS {
		return timerCommand{}, http.StatusBadRequest, fmt.Sprintf("timer_cancel_ms must be 0 or between %d and %d", TimerMinDelayMS, TimerMaxDelayMS)
	}
	if cancelMS > 0 && cancelMS >= delayMS {
		return timerCommand{}, http.StatusBadRequest, "timer_cancel_ms must be less than timer_delay_ms"
	}
	timerID := safeTimerID.ReplaceAllString(strings.TrimSpace(req.TimerID), "-")
	if timerID == "" {
		timerID = "tmr-" + safeTimerID.ReplaceAllString(taskID, "-")
	}
	now := time.Now().UTC()
	fireAt := now.Add(time.Duration(delayMS) * time.Millisecond)
	dueAt := fireAt
	emitTag := TimerFiredTag
	var cancelAt *time.Time
	if cancelMS > 0 {
		at := now.Add(time.Duration(cancelMS) * time.Millisecond)
		cancelAt = &at
		dueAt = at
		emitTag = TimerCancelledTag
	}
	headers := make(map[string]string, len(r.Header))
	for k, vals := range r.Header {
		if len(vals) > 0 {
			headers[k] = vals[0]
		}
	}
	if _, ok := headers[flowclient.HeaderTaskID]; !ok {
		headers[flowclient.HeaderTaskID] = taskID
	}
	return timerCommand{
		TaskID: taskID, SpanID: spanID, ParentSpanID: parentSpanID, TimerID: timerID,
		DelayMS: delayMS, CancelMS: cancelMS, FireAt: fireAt, CancelAt: cancelAt,
		DueAt: dueAt, EmitTag: emitTag, Body: data, Headers: headers, ScheduledAt: now,
	}, http.StatusOK, ""
}

// timerEmitBody builds the resume payload stored in the unified activity task.
func timerEmitBody(cmd timerCommand) []byte {
	now := time.Now().Format(time.RFC3339Nano)
	status := "fired"
	if cmd.EmitTag == TimerCancelledTag {
		status = "cancelled"
	}
	scheduledAt := cmd.ScheduledAt
	if scheduledAt.IsZero() {
		scheduledAt = time.Now().UTC()
	}
	return flowclient.WithJSONFields(cmd.Body, map[string]any{
		"flow":            "timer",
		"timer_id":        cmd.TimerID,
		"timer_status":    status,
		"timer_delay_ms":  cmd.DelayMS,
		"timer_cancel_ms": cmd.CancelMS,
		"scheduled_at":    scheduledAt.Format(time.RFC3339Nano),
		"fire_at":         cmd.FireAt.Format(time.RFC3339Nano),
		"cancel_at":       formatOptionalTime(cmd.CancelAt),
		"fired_at":        now,
	})
}

// timerStoredHeaders drops the lineage headers the emitter sets itself (flow-agent
// joins repeated values with a comma, creating a bogus taskid) and records the
// timer id used to correlate this activity with the history events.
func timerStoredHeaders(headers map[string]string, timerID string) map[string]string {
	out := make(map[string]string, len(headers)+1)
	for k, vals := range traceHeaders(headers) {
		if len(vals) > 0 {
			out[k] = vals[0]
		}
	}
	out[TimerIDHeader] = timerID
	return out
}

// timerRequest handles POST /api/v1/timers/request, called by flow-agent when a
// business service emits the timer-request tag. It schedules one idempotent
// unified activity task and returns immediately; the engine scan loop emits
// timer-fired / timer-cancelled when it becomes due.
func (s *HTTPServer) timerRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	if s.workflow == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "workflow engine not configured"})
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body: " + err.Error()})
		return
	}
	cmd, code, msg := parseTimerCommand(r, data)
	if code != http.StatusOK {
		writeJSON(w, code, map[string]string{"error": msg})
		return
	}
	task := &pgstore.ActivityTask{
		TaskID:       "timer:" + cmd.TimerID,
		WorkflowID:   cmd.TaskID,
		Kind:         "timer",
		Tag:          cmd.EmitTag,
		DueAt:        cmd.DueAt,
		ParentSpanID: cmd.SpanID,
		Body:         string(timerEmitBody(cmd)),
		Headers:      timerStoredHeaders(cmd.Headers, cmd.TimerID),
		MaxAttempts:  TimerMaxAttempts,
		BackoffMS:    500,
	}
	created, err := s.workflow.Enqueue(r.Context(), task)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist timer: " + err.Error()})
		return
	}
	if created {
		s.workflow.RecordDecisionAt(r.Context(), cmd.TaskID, pgstore.EventTimerStarted,
			TimerStartTag, "", "", cmd.SpanID, cmd.ParentSpanID, string(cmd.Body), cmd.Headers, cmd.ScheduledAt)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":   "Workflow Engine · Durable Timer",
		"status":    "timer_scheduled",
		"created":   created,
		"taskid":    cmd.TaskID,
		"timer_id":  cmd.TimerID,
		"delay_ms":  cmd.DelayMS,
		"cancel_ms": cmd.CancelMS,
		"fire_at":   cmd.FireAt.Format(time.RFC3339Nano),
		"cancel_at": formatOptionalTime(cmd.CancelAt),
		"emit_tag":  cmd.EmitTag,
	})
}

// timerCancel handles POST /api/v1/timers/cancel for manual cancellation. It
// atomically pulls the unified timer activity forward and flips its tag to
// timer-cancelled; the engine scan loop records TimerCancelled when it emits.
func (s *HTTPServer) timerCancel(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	data, _ := io.ReadAll(io.LimitReader(r.Body, 64*1024))
	var req struct {
		TimerID string `json:"timer_id"`
		TaskID  string `json:"taskid"`
	}
	_ = json.Unmarshal(data, &req)
	if req.TimerID == "" {
		req.TimerID = strings.TrimSpace(r.Header.Get("x-timer-id"))
	}
	if req.TaskID == "" {
		req.TaskID = strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	}
	if req.TimerID == "" && req.TaskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "timer_id or taskid is required"})
		return
	}
	n, err := s.pg.CancelActivityTimer(r.Context(), req.TimerID, req.TaskID)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "cancel timer: " + err.Error()})
		return
	}
	if n == 0 {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending timer", "timer_id": req.TimerID, "taskid": req.TaskID})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "timer_cancelling", "timer_id": req.TimerID, "taskid": req.TaskID})
}

// timerView is the inspection projection of one unified timer activity.
type timerView struct {
	TimerID      string            `json:"timer_id"`
	TaskID       string            `json:"taskid"`
	SpanID       string            `json:"spanid,omitempty"`
	ParentSpanID string            `json:"parent_spanid,omitempty"`
	Flow         string            `json:"flow"`
	DelayMS      int               `json:"delay_ms"`
	CancelMS     int               `json:"cancel_ms"`
	FireAt       string            `json:"fire_at,omitempty"`
	CancelAt     string            `json:"cancel_at,omitempty"`
	DueAt        time.Time         `json:"due_at"`
	EmitTag      string            `json:"emit_tag"`
	Status       string            `json:"status"`
	Attempts     int               `json:"attempts"`
	Body         string            `json:"body"`
	Headers      map[string]string `json:"headers"`
	CreatedAt    time.Time         `json:"created_at"`
	FiredAt      *time.Time        `json:"fired_at,omitempty"`
}

func timerViewFromActivity(a *pgstore.ActivityTask) timerView {
	v := timerView{
		TimerID:      strings.TrimPrefix(a.TaskID, "timer:"),
		TaskID:       a.WorkflowID,
		ParentSpanID: a.ParentSpanID,
		Flow:         "timer",
		DueAt:        a.DueAt,
		EmitTag:      a.Tag,
		Status:       a.Status,
		Attempts:     a.Attempts,
		Body:         a.Body,
		Headers:      a.Headers,
		CreatedAt:    a.CreatedAt,
	}
	if v.Status == "claimed" {
		v.Status = "firing"
	}
	if a.Status == "completed" {
		if a.Tag == TimerCancelledTag {
			v.Status = "cancelled"
		} else {
			v.Status = "fired"
		}
		v.FiredAt = a.CompletedAt
	}
	var body struct {
		TimerID  string `json:"timer_id"`
		DelayMS  int    `json:"timer_delay_ms"`
		CancelMS int    `json:"timer_cancel_ms"`
		FireAt   string `json:"fire_at"`
		CancelAt string `json:"cancel_at"`
		SpanID   string `json:"spanid"`
	}
	_ = json.Unmarshal([]byte(a.Body), &body)
	if body.TimerID != "" {
		v.TimerID = body.TimerID
	}
	v.DelayMS = body.DelayMS
	v.CancelMS = body.CancelMS
	v.FireAt = body.FireAt
	v.CancelAt = body.CancelAt
	v.SpanID = body.SpanID
	return v
}

// listTimers exposes the durable timer queue for inspection.
func (s *HTTPServer) listTimers(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	acts, err := s.pg.ListTimerActivities(r.Context(), 100)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "list timers: " + err.Error()})
		return
	}
	timers := make([]timerView, 0, len(acts))
	for _, a := range acts {
		timers = append(timers, timerViewFromActivity(a))
	}
	writeJSON(w, http.StatusOK, map[string]any{"timers": timers})
}

func formatOptionalTime(t *time.Time) string {
	if t == nil {
		return ""
	}
	return t.Format(time.RFC3339Nano)
}
