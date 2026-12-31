// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// Durable schedules: a schedule launches a flow every every_ms milliseconds
// or on a 5-field cron expression. Schedules live in PostgreSQL and are
// claimed with FOR UPDATE SKIP LOCKED by the flow-engine scan loop, so they
// survive restarts and are shared by multiple engine replicas. Each trigger
// calls the same /ingest listener as Test Launch, so scheduled runs go through
// exactly the same data plane and history as manual ones.

type cronSpec struct {
	minute, hour, dom, month, dow [64]bool
	domAny, dowAny                bool
}

var cronMonths = map[string]int{
	"jan": 1, "feb": 2, "mar": 3, "apr": 4, "may": 5, "jun": 6,
	"jul": 7, "aug": 8, "sep": 9, "oct": 10, "nov": 11, "dec": 12,
}

var cronDows = map[string]int{
	"sun": 0, "mon": 1, "tue": 2, "wed": 3, "thu": 4, "fri": 5, "sat": 6,
}

// parseCron parses a standard 5-field cron expression
// (minute hour day-of-month month day-of-week) with *, lists, ranges, steps
// and JAN-DEC / SUN-SAT names.
func parseCron(expr string) (*cronSpec, error) {
	fields := strings.Fields(strings.TrimSpace(expr))
	if len(fields) != 5 {
		return nil, fmt.Errorf("cron must have 5 fields (minute hour day-of-month month day-of-week)")
	}
	spec := &cronSpec{}
	type fieldDef struct {
		name  string
		min   int
		max   int
		names map[string]int
		out   *[64]bool
	}
	defs := []fieldDef{
		{"minute", 0, 59, nil, &spec.minute},
		{"hour", 0, 23, nil, &spec.hour},
		{"day-of-month", 1, 31, nil, &spec.dom},
		{"month", 1, 12, cronMonths, &spec.month},
		{"day-of-week", 0, 7, cronDows, &spec.dow},
	}
	for i, def := range defs {
		if err := parseCronField(fields[i], def.min, def.max, def.names, def.out); err != nil {
			return nil, fmt.Errorf("cron %s: %w", def.name, err)
		}
	}
	spec.domAny = strings.TrimSpace(fields[2]) == "*"
	spec.dowAny = strings.TrimSpace(fields[4]) == "*"
	// 7 is a synonym for Sunday.
	if spec.dow[7] {
		spec.dow[0] = true
	}
	return spec, nil
}

func parseCronField(raw string, min, max int, names map[string]int, out *[64]bool) error {
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			return fmt.Errorf("empty value")
		}
		rangePart := part
		step := 1
		if idx := strings.Index(part, "/"); idx >= 0 {
			rangePart = part[:idx]
			n, err := strconv.Atoi(part[idx+1:])
			if err != nil || n < 1 || n > 60 {
				return fmt.Errorf("invalid step %q", part[idx+1:])
			}
			step = n
		}
		var lo, hi int
		if rangePart == "*" {
			lo, hi = min, max
		} else if idx := strings.Index(rangePart, "-"); idx >= 0 {
			a, err1 := cronValue(rangePart[:idx], names)
			b, err2 := cronValue(rangePart[idx+1:], names)
			if err1 != nil || err2 != nil || a < min || b > max || a > b {
				return fmt.Errorf("invalid range %q", rangePart)
			}
			lo, hi = a, b
		} else {
			v, err := cronValue(rangePart, names)
			if err != nil || v < min || v > max {
				return fmt.Errorf("invalid value %q", rangePart)
			}
			lo, hi = v, v
		}
		for v := lo; v <= hi; v += step {
			out[v] = true
		}
	}
	return nil
}

func cronValue(s string, names map[string]int) (int, error) {
	s = strings.ToLower(strings.TrimSpace(s))
	if names != nil {
		if v, ok := names[s]; ok {
			return v, nil
		}
	}
	n, err := strconv.Atoi(s)
	if err != nil {
		return 0, fmt.Errorf("invalid number %q", s)
	}
	return n, nil
}

func (s *cronSpec) dayMatches(t time.Time) bool {
	dom := s.dom[t.Day()]
	dow := s.dow[int(t.Weekday())]
	switch {
	case s.domAny && s.dowAny:
		return true
	case s.domAny:
		return dow
	case s.dowAny:
		return dom
	default:
		return dom || dow
	}
}

// Next returns the first matching time strictly after after.
func (s *cronSpec) Next(after time.Time) time.Time {
	start := after.Truncate(time.Minute).Add(time.Minute)
	limit := start.AddDate(5, 0, 0)
	day := time.Date(start.Year(), start.Month(), start.Day(), 0, 0, 0, 0, start.Location())
	for day.Before(limit) {
		if s.month[int(day.Month())] && s.dayMatches(day) {
			for h := 0; h < 24; h++ {
				if !s.hour[h] {
					continue
				}
				for m := 0; m < 60; m++ {
					if !s.minute[m] {
						continue
					}
					cand := time.Date(day.Year(), day.Month(), day.Day(), h, m, 0, 0, start.Location())
					if !cand.Before(start) {
						return cand
					}
				}
			}
		}
		day = day.AddDate(0, 0, 1)
	}
	return time.Time{}
}

func parseCronNext(cron string, after time.Time) (time.Time, error) {
	spec, err := parseCron(cron)
	if err != nil {
		return time.Time{}, err
	}
	next := spec.Next(after)
	if next.IsZero() {
		return time.Time{}, fmt.Errorf("cron %q has no occurrence in the next 5 years", cron)
	}
	return next, nil
}

// scheduleLocation resolves the schedule's IANA timezone (UTC by default).
func scheduleLocation(sc *pgstore.Schedule) (*time.Location, error) {
	if sc == nil || sc.Timezone == "" || sc.Timezone == "UTC" {
		return time.UTC, nil
	}
	return time.LoadLocation(sc.Timezone)
}

// nextScheduleRun computes the next occurrence after the trigger time in the
// schedule's timezone. Cron expressions are evaluated against local wall time;
// every_ms intervals are absolute durations.
func nextScheduleRun(sc *pgstore.Schedule, after time.Time) (time.Time, error) {
	if sc.EveryMS > 0 {
		return after.Add(time.Duration(sc.EveryMS) * time.Millisecond).UTC(), nil
	}
	loc, err := scheduleLocation(sc)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timezone %q: %w", sc.Timezone, err)
	}
	local := after.In(loc)
	next, err := parseCronNext(sc.Cron, local)
	if err != nil {
		return time.Time{}, err
	}
	return next.In(loc).UTC(), nil
}

func scheduleNextFrom(sc *pgstore.Schedule, from time.Time) (time.Time, error) {
	return nextScheduleRun(sc, from)
}

// scheduleInterval estimates the nominal gap between consecutive runs for
// catchup window calculations.
func scheduleInterval(sc *pgstore.Schedule) time.Duration {
	if sc == nil {
		return 0
	}
	if sc.EveryMS > 0 {
		return time.Duration(sc.EveryMS) * time.Millisecond
	}
	first, err := nextScheduleRun(sc, time.Now().UTC())
	if err != nil {
		return 0
	}
	second, err := nextScheduleRun(sc, first)
	if err != nil {
		return 0
	}
	return second.Sub(first)
}

// processSchedules claims due schedules and launches each through the
// listener. A failed launch releases the schedule with a short retry delay.
func (e *WorkflowEngine) processSchedules(ctx context.Context) bool {
	if e == nil || e.pg == nil {
		return false
	}
	claimed, err := e.pg.ClaimDueSchedules(ctx, e.owner, ScheduleLease, 10)
	if err != nil {
		log.Printf("workflow engine: claim schedules: %v", err)
		return false
	}
	if len(claimed) == 0 {
		return false
	}
	client := &http.Client{Timeout: ScheduleLaunchTimeout}
	for _, sc := range claimed {
		now := time.Now().UTC()
		slot := sc.NextRunAt
		// Overlap policy: skip or buffer a new trigger while a previous run of
		// this schedule is still active. "allow" always launches.
		if sc.OverlapPolicy != "allow" {
			active, aerr := e.pg.ListExecutionsFiltered(ctx, pgstore.ExecutionFilter{
				Status:      "running",
				BusinessKey: "schedule:" + sc.ScheduleID,
				Limit:       1,
			})
			if aerr == nil && len(active) > 0 {
				if sc.OverlapPolicy == "buffer" {
					// Keep this slot queued: retry shortly without recording a
					// skipped run, so it launches once the active run ends.
					_ = e.pg.ReleaseSchedule(ctx, sc.ScheduleID, now.Add(5*time.Second),
						"overlap:buffer waiting for "+active[0].WorkflowID)
				} else {
					// skip drops the slot and jumps straight to the next
					// natural occurrence instead of retrying the same slot.
					_ = e.pg.RecordScheduleRun(ctx, sc.ScheduleID, active[0].WorkflowID, "skipped", "overlap:skip", slot)
					next, nerr := nextScheduleRun(sc, now)
					if nerr != nil {
						_ = e.pg.ReleaseSchedule(ctx, sc.ScheduleID, now.Add(time.Hour), nerr.Error())
					} else {
						_ = e.pg.AdvanceSchedule(ctx, sc.ScheduleID, next, active[0].WorkflowID, "")
					}
				}
				continue
			}
		}
		taskID, err := triggerScheduledFlow(ctx, client, sc)
		_ = e.pg.RecordScheduleRun(ctx, sc.ScheduleID, taskID, "triggered", "", slot)
		if err != nil {
			log.Printf("workflow engine: schedule %s trigger failed: %v", sc.ScheduleID, err)
			_ = e.pg.ReleaseSchedule(ctx, sc.ScheduleID, now.Add(5*time.Second), err.Error())
			continue
		}
		// Catchup/backfill: when the engine was down and the missed window is
		// within catchup_ms, replay up to 3 missed slots (still subject to the
		// overlap policy) before jumping to the future occurrence.
		if sc.CatchupMS > 0 {
			interval := scheduleInterval(sc)
			if interval > 0 {
				missed := int(now.Sub(slot) / interval)
				window := int((time.Duration(sc.CatchupMS) * time.Millisecond) / interval)
				if missed > window {
					missed = window
				}
				if missed > 3 {
					missed = 3
				}
				for i := 1; i <= missed; i++ {
					backfill, berr := triggerScheduledFlow(ctx, client, sc)
					status := "catchup"
					reason := ""
					if berr != nil {
						status = "catchup_failed"
						reason = berr.Error()
					}
					_ = e.pg.RecordScheduleRun(ctx, sc.ScheduleID, backfill, status, reason, slot.Add(time.Duration(i)*interval))
				}
			}
		}
		next, nerr := nextScheduleRun(sc, now)
		if nerr != nil {
			log.Printf("workflow engine: schedule %s next run: %v", sc.ScheduleID, nerr)
			_ = e.pg.ReleaseSchedule(ctx, sc.ScheduleID, now.Add(time.Hour), nerr.Error())
			continue
		}
		if err := e.pg.AdvanceSchedule(ctx, sc.ScheduleID, next, taskID, ""); err != nil {
			log.Printf("workflow engine: schedule %s advance: %v", sc.ScheduleID, err)
		}
		log.Printf("workflow engine: schedule %s launched flow=%s taskid=%s next=%s",
			sc.ScheduleID, sc.Flow, taskID, next.Format(time.RFC3339))
	}
	return true
}

func triggerScheduledFlow(ctx context.Context, client *http.Client, sc *pgstore.Schedule) (string, error) {
	body := map[string]any{}
	if len(sc.Input) > 0 {
		_ = json.Unmarshal(sc.Input, &body)
	}
	if body == nil {
		body = map[string]any{}
	}
	body["flow"] = sc.Flow
	body["source"] = "schedule:" + sc.ScheduleID
	body["schedule_id"] = sc.ScheduleID
	body["business_key"] = "schedule:" + sc.ScheduleID
	body["order_id"] = fmt.Sprintf("schedule-%s-%d", sc.ScheduleID, time.Now().Unix())
	if sc.TenantID != "" {
		body["tenant_id"] = sc.TenantID
	}
	if sc.Flow == "info" {
		if _, ok := body["merge_solo"]; !ok {
			body["merge_solo"] = true
			body["merge_selected"] = false
		}
	}
	enrichScheduledFlowBody(sc.Flow, body)
	payload, err := json.Marshal(body)
	if err != nil {
		return "", err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, listenEndpoint(), bytes.NewReader(payload))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 32*1024))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("listener HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(respBody)))
	}
	var out struct {
		TaskID   string `json:"taskid"`
		Received struct {
			TaskID string `json:"taskid"`
		} `json:"received"`
		Emitted struct {
			TaskID string `json:"taskid"`
		} `json:"emitted"`
	}
	_ = json.Unmarshal(respBody, &out)
	taskID := out.Received.TaskID
	if taskID == "" {
		taskID = out.Emitted.TaskID
	}
	if taskID == "" {
		taskID = out.TaskID
	}
	return taskID, nil
}

// ---- Schedule API ----

type scheduleRequest struct {
	ScheduleID    string          `json:"schedule_id"`
	Flow          string          `json:"flow"`
	EveryMS       int             `json:"every_ms"`
	Cron          string          `json:"cron"`
	Input         json.RawMessage `json:"input"`
	Paused        bool            `json:"paused"`
	StartAt       string          `json:"start_at"`
	Timezone      string          `json:"timezone"`
	OverlapPolicy string          `json:"overlap_policy"`
	CatchupMS     int             `json:"catchup_ms"`
	TenantID      string          `json:"tenant_id"`
}

func (s *HTTPServer) createSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	var req scheduleRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 64*1024)).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	flow := strings.ToLower(strings.TrimSpace(req.Flow))
	valid := false
	for _, f := range LaunchFlows {
		if flow == f {
			valid = true
			break
		}
	}
	if !valid {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "flow must be one of " + strings.Join(LaunchFlows, ", ")})
		return
	}
	req.Cron = strings.TrimSpace(req.Cron)
	if (req.EveryMS > 0) == (req.Cron != "") {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "exactly one of every_ms or cron is required"})
		return
	}
	if req.EveryMS > 0 && (req.EveryMS < 1000 || req.EveryMS > 30*24*3600*1000) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "every_ms must be between 1000 and 2592000000"})
		return
	}
	now := time.Now().UTC()
	sc := &pgstore.Schedule{
		ScheduleID:    strings.TrimSpace(req.ScheduleID),
		Flow:          flow,
		EveryMS:       req.EveryMS,
		Cron:          req.Cron,
		Input:         req.Input,
		Paused:        req.Paused,
		Timezone:      strings.TrimSpace(req.Timezone),
		OverlapPolicy: strings.TrimSpace(req.OverlapPolicy),
		CatchupMS:     req.CatchupMS,
		TenantID:      strings.TrimSpace(req.TenantID),
	}
	if sc.Timezone == "" {
		sc.Timezone = "UTC"
	}
	if _, err := time.LoadLocation(sc.Timezone); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid timezone: " + sc.Timezone})
		return
	}
	if sc.OverlapPolicy == "" {
		sc.OverlapPolicy = "skip"
	}
	switch sc.OverlapPolicy {
	case "skip", "allow", "buffer":
	default:
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "overlap_policy must be skip, allow or buffer"})
		return
	}
	if sc.CatchupMS < 0 || sc.CatchupMS > 24*3600*1000 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "catchup_ms must be between 0 and 86400000"})
		return
	}
	if tenant := s.tenantFromRequest(r); tenant != "" {
		if sc.TenantID != "" && sc.TenantID != tenant {
			writeJSON(w, http.StatusForbidden, map[string]string{"error": "tenant mismatch"})
			return
		}
		sc.TenantID = tenant
	}
	if sc.ScheduleID == "" {
		sc.ScheduleID = "sched-" + flowclient.NewID()
	}
	if len(sc.Input) == 0 {
		sc.Input = json.RawMessage("{}")
	}
	if !json.Valid(sc.Input) {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "input must be valid JSON"})
		return
	}
	base := now
	if raw := strings.TrimSpace(req.StartAt); raw != "" {
		t, err := time.Parse(time.RFC3339, raw)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "start_at must be RFC3339"})
			return
		}
		if t.After(now) {
			base = t
		}
	}
	next, err := nextScheduleRun(sc, base.Add(-time.Second))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if sc.EveryMS > 0 && base.After(now) {
		next = base.UTC()
	}
	sc.NextRunAt = next
	created, err := s.pg.CreateSchedule(r.Context(), sc)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !created {
		writeJSON(w, http.StatusConflict, map[string]string{"error": "schedule already exists: " + sc.ScheduleID})
		return
	}
	if s.workflow != nil {
		s.workflow.Wake()
	}
	saved, _ := s.pg.GetSchedule(r.Context(), sc.ScheduleID)
	writeJSON(w, http.StatusCreated, map[string]any{"schedule": saved})
}

func (s *HTTPServer) requireScheduleTenant(w http.ResponseWriter, r *http.Request, id string) (*pgstore.Schedule, bool) {
	sc, err := s.pg.GetSchedule(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return nil, false
	}
	if sc == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "schedule not found"})
		return nil, false
	}
	if tenant := s.tenantFromRequest(r); tenant != "" && sc.TenantID != "" && sc.TenantID != tenant {
		writeJSON(w, http.StatusForbidden, map[string]string{"error": "schedule belongs to another tenant"})
		return nil, false
	}
	return sc, true
}

func (s *HTTPServer) listSchedules(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	items, err := s.pg.ListSchedules(r.Context())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	tenant := s.tenantFromRequest(r)
	if tenant != "" {
		filtered := make([]*pgstore.Schedule, 0, len(items))
		for _, sc := range items {
			if sc.TenantID == "" || sc.TenantID == tenant {
				filtered = append(filtered, sc)
			}
		}
		items = filtered
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedules": items})
}

func (s *HTTPServer) getSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	sc, ok := s.requireScheduleTenant(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedule": sc})
}

func (s *HTTPServer) deleteSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	if _, ok := s.requireScheduleTenant(w, r, r.PathValue("id")); !ok {
		return
	}
	ok, err := s.pg.DeleteSchedule(r.Context(), r.PathValue("id"))
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "schedule not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "deleted"})
}

func (s *HTTPServer) pauseSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	if _, ok := s.requireScheduleTenant(w, r, r.PathValue("id")); !ok {
		return
	}
	sc, err := s.pg.SetSchedulePaused(r.Context(), r.PathValue("id"), true, time.Time{}, "")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if sc == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "schedule not found"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedule": sc})
}

func (s *HTTPServer) resumeSchedule(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	sc, ok := s.requireScheduleTenant(w, r, r.PathValue("id"))
	if !ok {
		return
	}
	next, err := scheduleNextFrom(sc, time.Now().UTC())
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	updated, err := s.pg.SetSchedulePaused(r.Context(), sc.ScheduleID, false, next, "")
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"schedule": updated})
}
