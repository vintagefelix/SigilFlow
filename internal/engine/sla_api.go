// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

const SLATargetsKey = "sla-targets"

// slaSummary returns per-flow end-to-end latency percentiles, SLA compliance
// and the slowest executions. Targets come from config center "sla-targets".
func (s *HTTPServer) slaSummary(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	window, err := parseOpsWindow(r.URL.Query().Get("window"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	slow := 10
	if raw := r.URL.Query().Get("slow"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 100 {
			slow = n
		}
	}
	targets := s.loadSLATargets(r)
	summary, err := s.pg.GetSLASummary(r.Context(), window, targets, s.tenantFromRequest(r), slow)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, summary)
}

func (s *HTTPServer) loadSLATargets(r *http.Request) pgstore.SLATargets {
	if s.nacosAPI == nil {
		return pgstore.SLATargets{Flows: map[string]pgstore.SLATarget{}}
	}
	entry, err := s.nacosAPI.GetConfig(r.Context(), SLATargetsKey)
	if err != nil || entry == nil || len(entry.Data) == 0 || entry.Deleted {
		return pgstore.SLATargets{Flows: map[string]pgstore.SLATarget{}}
	}
	return pgstore.ParseSLATargets(entry.Data)
}

func parseOpsWindow(raw string) (time.Duration, error) {
	raw = strings.TrimSpace(strings.ToLower(raw))
	if raw == "" {
		return 24 * time.Hour, nil
	}
	var d time.Duration
	switch {
	case strings.HasSuffix(raw, "d"):
		n, err := strconv.Atoi(strings.TrimSuffix(raw, "d"))
		if err != nil {
			return 0, errors.New("invalid window")
		}
		d = time.Duration(n) * 24 * time.Hour
	case strings.HasSuffix(raw, "h"):
		n, err := strconv.Atoi(strings.TrimSuffix(raw, "h"))
		if err != nil {
			return 0, errors.New("invalid window")
		}
		d = time.Duration(n) * time.Hour
	case strings.HasSuffix(raw, "m"):
		n, err := strconv.Atoi(strings.TrimSuffix(raw, "m"))
		if err != nil {
			return 0, errors.New("invalid window")
		}
		d = time.Duration(n) * time.Minute
	default:
		return 0, errors.New("invalid window (use 1h, 24h, 7d)")
	}
	if d < time.Minute || d > 30*24*time.Hour {
		return 0, errors.New("window must be between 1m and 30d")
	}
	return d, nil
}
