// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

type manualCapture struct {
	mu    sync.Mutex
	path  string
	body  string
	calls int
}

func (c *manualCapture) handler(status int, response string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.path = r.URL.Path
		c.body = string(b)
		c.calls++
		c.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(response))
	}
}

func (c *manualCapture) snapshot() (string, string, int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.path, c.body, c.calls
}

func manualTestCatalog() RegistryCatalog {
	return RegistryCatalog{
		Services: []RegistryService{{ID: "svc-fusion", Name: "Fusion", Address: "fusion-service.default.svc.cluster.local"}},
		Tags: []RegistryTag{
			{Name: "fusion-suggestion", Producer: "svc-fusion", Slot: "suggestion", Flow: "*"},
			{Name: "decision", Producer: "svc-info-assessment", Slot: "decision", Flow: "*"},
		},
	}
}

func TestFusionCreatesManualTodoAfterWait(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var envoy, assessment manualCapture
	envoyServer := httptest.NewServer(envoy.handler(http.StatusOK, `{"status":"waiting"}`))
	defer envoyServer.Close()
	assessmentServer := httptest.NewServer(assessment.handler(http.StatusOK, `{"status":"pending"}`))
	defer assessmentServer.Close()

	fusion, err := NewFusion(Config{ProxyEndpoint: envoyServer.URL, AssessmentURL: assessmentServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	fusion.registryTags.Store(manualTestCatalog())
	rec := httptest.NewRecorder()
	fusion.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/processInfo",
		strings.NewReader(`{"flow":"info","wait_timeout_ms":60000}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /processInfo = %d, want 200; body=%s", rec.Code, rec.Body.String())
	}
	path, body, calls := assessment.snapshot()
	if calls != 1 || path != "/assessments" {
		t.Fatalf("assessment calls=%d path=%q, want 1 /assessments", calls, path)
	}
	var req assessmentCreateRequest
	if err := json.Unmarshal([]byte(body), &req); err != nil {
		t.Fatalf("decode assessment create: %v (%s)", err, body)
	}
	wantWaitID := "wait:" + req.TaskID + ":" + ManualWaitNode
	if req.WaitID != wantWaitID {
		t.Fatalf("wait_id = %q, want %q", req.WaitID, wantWaitID)
	}
	if !strings.Contains(string(req.Body), `"candidateInfo"`) {
		t.Fatalf("todo body missing candidateInfo: %s", req.Body)
	}
	if time.Until(req.Deadline) > 61*time.Second || time.Until(req.Deadline) < 50*time.Second {
		t.Fatalf("deadline = %s, want ~60s ahead", req.Deadline)
	}
	if envPath, _, envCalls := envoy.snapshot(); envCalls != 1 || !strings.HasSuffix(envPath, "/output/fusion-suggestion") {
		t.Fatalf("envoy calls=%d path=%q, want /output/fusion-suggestion", envCalls, envPath)
	}
}

func TestFusionReportsManualTodoFailure(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var envoy manualCapture
	envoyServer := httptest.NewServer(envoy.handler(http.StatusOK, `{"status":"waiting"}`))
	defer envoyServer.Close()
	var assessment manualCapture
	assessmentServer := httptest.NewServer(assessment.handler(http.StatusServiceUnavailable, `{"error":"down"}`))
	defer assessmentServer.Close()

	fusion, err := NewFusion(Config{ProxyEndpoint: envoyServer.URL, AssessmentURL: assessmentServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	fusion.registryTags.Store(manualTestCatalog())
	rec := httptest.NewRecorder()
	fusion.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/processInfo", strings.NewReader(`{"flow":"info"}`)))
	if rec.Code != http.StatusBadGateway || !strings.Contains(rec.Body.String(), "assessment service returned 503") {
		t.Fatalf("status = %d body = %s, want 502 with assessment error", rec.Code, rec.Body.String())
	}
}

func TestManualConfirmCompletesEngineWait(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var engine manualCapture
	engineServer := httptest.NewServer(engine.handler(http.StatusOK, `{"status":"wait_completed","next_tag":"decision"}`))
	defer engineServer.Close()
	store := filepath.Join(t.TempDir(), "tasks.json")
	svc, err := NewBranch(Config{EngineURL: engineServer.URL, AssessmentStorePath: store})
	if err != nil {
		t.Fatal(err)
	}
	h := svc.Handler()
	create := httptest.NewRequest(http.MethodPost, "/assessments", strings.NewReader(`{
		"taskid":"t-1","wait_id":"wait:t-1:node-info-assessment-wait","deadline":"2026-12-29T00:00:00Z",
		"body":{"flow":"info","stage":"candidateInfo","candidateInfo":[{"id":"S1","score":0.92},{"id":"S2","score":0.74}]}}`))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, create)
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /assessments = %d: %s", rec.Code, rec.Body.String())
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/confirm", strings.NewReader(`{"taskid":"t-1","candidate_id":"S2"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /confirm = %d: %s", rec.Code, rec.Body.String())
	}
	path, body, calls := engine.snapshot()
	if calls != 1 || path != "/api/v1/workflows/t-1/activities/wait:t-1:node-info-assessment-wait/complete" {
		t.Fatalf("engine calls=%d path=%q", calls, path)
	}
	var sent map[string]any
	if err := json.Unmarshal([]byte(body), &sent); err != nil {
		t.Fatal(err)
	}
	selected, _ := sent["decision"].(map[string]any)
	if sent["stage"] != "decision" || sent["flow"] != "info" || selected["id"] != "S2" {
		t.Fatalf("engine complete body = %s", body)
	}
	item, ok := svc.assessments.get("t-1")
	if !ok || item.status() != "confirmed" {
		t.Fatalf("todo status = %+v, want confirmed", item)
	}
	// Duplicate confirmation must not call the engine again.
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/confirm", strings.NewReader(`{"taskid":"t-1"}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("duplicate /confirm = %d, want 404", rec.Code)
	}
	if _, _, calls := engine.snapshot(); calls != 1 {
		t.Fatalf("engine calls = %d, want 1", calls)
	}
	reloaded, err := NewBranch(Config{EngineURL: engineServer.URL, AssessmentStorePath: store})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := reloaded.assessments.get("t-1"); !ok || got.status() != "confirmed" {
		t.Fatalf("reloaded todo = %+v", got)
	}
}

func TestManualConfirmExpiresOnEngine404(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	engineServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"no pending wait"}`))
	}))
	defer engineServer.Close()
	svc, err := NewBranch(Config{EngineURL: engineServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	h := svc.Handler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/assessments",
		strings.NewReader(`{"taskid":"t-404","wait_id":"wait:t-404:node-info-assessment-wait"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /assessments = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/confirm", strings.NewReader(`{"taskid":"t-404"}`)))
	if rec.Code != http.StatusConflict || !strings.Contains(rec.Body.String(), "manual decision expired") {
		t.Fatalf("POST /confirm = %d: %s, want 409 expired", rec.Code, rec.Body.String())
	}
	if got, _ := svc.assessments.get("t-404"); got.status() != "expired" {
		t.Fatalf("todo status = %q, want expired", got.status())
	}
}

func TestManualEngineFailureKeepsTodoPending(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	engineServer := httptest.NewServer(engineFailureHandler())
	defer engineServer.Close()
	svc, err := NewBranch(Config{EngineURL: engineServer.URL})
	if err != nil {
		t.Fatal(err)
	}
	h := svc.Handler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/assessments",
		strings.NewReader(`{"taskid":"t-3","wait_id":"wait:t-3:node-info-assessment-wait"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /assessments = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/confirm", strings.NewReader(`{"taskid":"t-3"}`)))
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("POST /confirm = %d, want 502", rec.Code)
	}
	if got, _ := svc.assessments.get("t-3"); got.status() != "pending" {
		t.Fatalf("todo status = %q, want pending for retry", got.status())
	}
}

func engineFailureHandler() http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`{"error":"engine down"}`))
	}
}

func TestListAssessmentsReconcilesTimedOutWait(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var calls int
	engineServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls++
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/workflows/t-exp/activities" {
			t.Errorf("unexpected engine request: %s %s", r.Method, r.URL.Path)
		}
		_, _ = w.Write([]byte(`{"activities":[{"task_id":"wait:t-exp:node-info-assessment-wait","status":"failed","last_error":"wait timed out"}]}`))
	}))
	defer engineServer.Close()
	store := filepath.Join(t.TempDir(), "tasks.json")
	svc, err := NewBranch(Config{EngineURL: engineServer.URL, AssessmentStorePath: store})
	if err != nil {
		t.Fatal(err)
	}
	h := svc.Handler()
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/assessments",
		strings.NewReader(`{"taskid":"t-exp","wait_id":"wait:t-exp:node-info-assessment-wait","deadline":"2020-01-01T00:00:00Z"}`)))
	if rec.Code != http.StatusOK {
		t.Fatalf("POST /assessments = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/assessments", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /assessments = %d", rec.Code)
	}
	var list struct {
		Pending []assessmentView `json:"pending"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &list); err != nil {
		t.Fatal(err)
	}
	if len(list.Pending) != 1 || list.Pending[0].Status != "expired" {
		t.Fatalf("reconciled items = %+v, want expired", list.Pending)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/assessments", nil))
	if calls != 1 {
		t.Fatalf("engine GET calls = %d, want 1", calls)
	}
}

func TestAssessmentPageSupportsTaskFocus(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	svc, err := NewBranch(Config{})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/?taskid=20261228-123456-abcdef", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("GET /?taskid=... = %d", rec.Code)
	}
	body := rec.Body.String()
	for _, want := range []string{"new URLSearchParams(location.search).get('taskid')", "Focused on task", "focus-row", "status: ", "expired", "wait_id"} {
		if !strings.Contains(body, want) {
			t.Errorf("assessment page is missing %q", want)
		}
	}
}
