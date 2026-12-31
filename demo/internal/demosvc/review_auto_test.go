// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

type envoyCapture struct {
	mu     sync.Mutex
	path   string
	header http.Header
	body   string
	calls  int
}

func (c *envoyCapture) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.path = r.URL.Path
		c.header = r.Header.Clone()
		c.body = string(b)
		c.calls++
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}
}

func newReviewRequest() *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/review", strings.NewReader(`{"source":"load"}`))
	req.Header.Set("taskid", "t-1")
	req.Header.Set("spanid", "s-infoInfo")
	req.Header.Set("parent-spanid", "s-info")
	return req
}

func pendingCount(t *testing.T, h http.Handler) int {
	t.Helper()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/reviews", nil))
	var out struct {
		Pending []pendingReview `json:"pending"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode /reviews: %v (%s)", err, rec.Body.String())
	}
	return len(out.Pending)
}

func TestReviewAutoApproveEmitsE3PlusWithoutPending(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	svc, err := NewReview(Config{ProxyEndpoint: envoy.URL, AutoApprove: true})
	if err != nil {
		t.Fatal(err)
	}
	h := svc.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newReviewRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}

	cap.mu.Lock()
	defer cap.mu.Unlock()
	if cap.calls != 1 {
		t.Fatalf("envoy calls = %d, want 1", cap.calls)
	}
	if cap.path != "/output/r3plus" {
		t.Errorf("path = %s, want /output/r3plus", cap.path)
	}
	if got := cap.header.Get("taskid"); got != "t-1" {
		t.Errorf("taskid = %q, want t-1", got)
	}
	if got := cap.header.Get("parent-spanid"); got != "s-infoInfo" {
		t.Errorf("parent-spanid = %q, want s-infoInfo (upstream spanid becomes the parent span)", got)
	}
	if got := cap.header.Get("spanid"); got == "" || got == "s-infoInfo" {
		t.Errorf("spanid = %q, want a fresh id", got)
	}
	if got := cap.header.Get("decision"); got != "approve" {
		t.Errorf("decision = %q, want approve", got)
	}
	var gotBody map[string]any
	if err := json.Unmarshal([]byte(cap.body), &gotBody); err != nil {
		t.Fatalf("body is not JSON: %v (%s)", err, cap.body)
	}
	if gotBody["source"] != "load" {
		t.Errorf("body lost original payload: %s", cap.body)
	}
	if gotBody["service"] != "Review" || gotBody["output_tag"] != "r3plus" {
		t.Errorf("body missing simulated hop fields: %s", cap.body)
	}
	mock, ok := gotBody["mock"].(map[string]any)
	if !ok || mock["case_no"] != "SIM-t-1" {
		t.Errorf("body missing simulated JSON payload: %s", cap.body)
	}
	if n := pendingCount(t, h); n != 0 {
		t.Errorf("pending reviews = %d, want 0 (auto mode must not persist tasks)", n)
	}
}

func TestReviewDefaultStillWaitsForHuman(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	svc, err := NewReview(Config{ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	h := svc.Handler()

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, newReviewRequest())
	if rec.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", rec.Code)
	}
	cap.mu.Lock()
	calls := cap.calls
	cap.mu.Unlock()
	if calls != 0 {
		t.Errorf("envoy calls = %d, want 0 (by default it must stop at manual review)", calls)
	}
	if n := pendingCount(t, h); n != 1 {
		t.Errorf("pending reviews = %d, want 1", n)
	}
}
