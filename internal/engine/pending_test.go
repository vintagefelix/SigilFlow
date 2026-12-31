// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// Without a configured durable work log the resume API must fail loudly (503)
// rather than silently returning an empty task list, which a restarting
// service could mistake for "nothing to do".
func TestResumeAPIRequiresWorkLog(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	cases := []struct {
		method, path string
	}{
		{http.MethodGet, "/api/v1/pending-tasks?service=branch-service&from=24h"},
		{http.MethodGet, "/api/v1/pg/rows"},
		{http.MethodGet, "/api/v1/pg/stats"},
		{http.MethodPost, "/api/v1/pending-tasks/claim"},
		{http.MethodPost, "/api/v1/pending-tasks/complete"},
	}
	for _, c := range cases {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(c.method, c.path, nil))
		if w.Code != http.StatusServiceUnavailable {
			t.Errorf("%s %s = %d, want 503", c.method, c.path, w.Code)
		}
	}
}

// The management page is served even when PostgreSQL is not configured; its
// own fetch calls will surface the 503 in the UI.
func TestResumePageIsServed(t *testing.T) {
	h := NewHTTPServer(testStore(t)).Handler()
	for _, path := range []string{"/resume", "/resume.html"} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		if w.Code != http.StatusOK {
			t.Fatalf("GET %s = %d, want 200", path, w.Code)
		}
		if got := w.Body.String(); !containsAll(got, []string{"flow_calls", "Per-service replay policy", "/api/v1/pending-tasks"}) {
			t.Errorf("GET %s is missing the durable work log content", path)
		}
	}
}

func containsAll(s string, parts []string) bool {
	for _, p := range parts {
		if !strings.Contains(s, p) {
			return false
		}
	}
	return true
}

// A resumed flow keeps the original upstream 502 visible in its steps, but
// the flow as a whole must report completed once the terminal stage succeeds.
func TestMarkRecoveredCompletesFlow(t *testing.T) {
	s := testStore(t)
	now := time.Now()
	emit(t, s, "t-rec", "info", "request", "", "s1", now)
	emit(t, s, "t-rec", "info", "response", "502", "s1", now.Add(time.Second))
	emit(t, s, "t-rec", "complete", "request", "", "s2", now.Add(2*time.Second))
	emit(t, s, "t-rec", "complete", "response", "200", "s2", now.Add(3*time.Second))
	f := s.flows["t-rec"]
	if f == nil || f.Status != StatusFailed {
		t.Fatalf("before recovery status = %v, want failed", f)
	}
	s.MarkRecovered("t-rec")
	if !f.Recovered {
		t.Error("Recovered flag was not set")
	}
	if f.Status != StatusCompleted {
		t.Errorf("after recovery status = %q, want completed", f.Status)
	}
	if f.Steps[0].State != StepError {
		t.Error("the original upstream 502 must remain visible in Call Details")
	}
	// Unknown tasks are a no-op.
	s.MarkRecovered("does-not-exist")
}
