// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// memCompensationStore mirrors the PostgreSQL claim/requeue/advance lifecycle
// so retry semantics can be tested deterministically without a live database.
type memCompensationStore struct {
	mu    sync.Mutex
	tasks map[string]*pgstore.CompensationTask
	order []string
}

func newMemCompensationStore() *memCompensationStore {
	return &memCompensationStore{tasks: map[string]*pgstore.CompensationTask{}}
}

func cloneCompensation(c *pgstore.CompensationTask) *pgstore.CompensationTask {
	cp := *c
	cp.Steps = append([]pgstore.CompensationStep(nil), c.Steps...)
	cp.Headers = map[string]string{}
	for k, v := range c.Headers {
		cp.Headers[k] = v
	}
	if c.CompletedAt != nil {
		v := *c.CompletedAt
		cp.CompletedAt = &v
	}
	return &cp
}

func (m *memCompensationStore) CreateCompensation(_ context.Context, c *pgstore.CompensationTask) (bool, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.tasks[c.CompensationID]; ok {
		return false, nil
	}
	cp := cloneCompensation(c)
	if cp.Status == "" {
		cp.Status = "pending"
	}
	if cp.DueAt.IsZero() {
		cp.DueAt = time.Now()
	}
	if cp.MaxAttempts < 1 {
		cp.MaxAttempts = CompensationMaxAttempts
	}
	m.tasks[cp.CompensationID] = cp
	m.order = append(m.order, cp.CompensationID)
	return true, nil
}

func (m *memCompensationStore) ClaimDueCompensations(_ context.Context, owner string, limit int) ([]*pgstore.CompensationTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := time.Now()
	out := []*pgstore.CompensationTask{}
	for _, id := range m.order {
		c := m.tasks[id]
		if c.Status != "pending" || c.DueAt.After(now) {
			continue
		}
		c.Status = "firing"
		c.ClaimedBy = owner
		c.Attempts++
		out = append(out, cloneCompensation(c))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

func (m *memCompensationStore) AdvanceCompensation(_ context.Context, id, owner string, steps []pgstore.CompensationStep, stepIndex int) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.tasks[id]
	if c == nil || c.Status != "firing" || c.ClaimedBy != owner {
		return io.EOF
	}
	c.Steps = append([]pgstore.CompensationStep(nil), steps...)
	c.StepIndex = stepIndex
	c.Attempts = 0
	c.Status = "pending"
	c.ClaimedBy = ""
	c.DueAt = time.Now()
	c.LastError = ""
	return nil
}

func (m *memCompensationStore) RequeueCompensation(_ context.Context, id, owner string, steps []pgstore.CompensationStep, retryAfter time.Duration, lastError string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.tasks[id]
	if c == nil || c.Status != "firing" || c.ClaimedBy != owner {
		return io.EOF
	}
	c.Steps = append([]pgstore.CompensationStep(nil), steps...)
	c.Status = "pending"
	c.DueAt = time.Now().Add(retryAfter)
	c.ClaimedBy = ""
	c.LastError = lastError
	return nil
}

func (m *memCompensationStore) CompleteCompensation(_ context.Context, id, owner, status string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	c := m.tasks[id]
	if c == nil || c.Status != "firing" || c.ClaimedBy != owner {
		return io.EOF
	}
	c.Status = status
	c.ClaimedBy = ""
	now := time.Now()
	c.CompletedAt = &now
	return nil
}

func (m *memCompensationStore) ResetStaleCompensationClaims(_ context.Context, olderThan time.Duration) (int64, error) {
	return 0, nil
}

func (m *memCompensationStore) ListCompensations(_ context.Context, limit int) ([]*pgstore.CompensationTask, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := []*pgstore.CompensationTask{}
	for i := len(m.order) - 1; i >= 0; i-- {
		out = append(out, cloneCompensation(m.tasks[m.order[i]]))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out, nil
}

type capturedUndo struct {
	Tag    string
	Header http.Header
	Body   string
}

func compensationProxy(t *testing.T, fail func(tag string, attempt int) bool) (*httptest.Server, *[]capturedUndo, *sync.Mutex) {
	t.Helper()
	var mu sync.Mutex
	var got []capturedUndo
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		buf, _ := io.ReadAll(r.Body)
		tag := strings.TrimPrefix(r.URL.Path, "/output/")
		attempt, _ := strconv.Atoi(r.Header.Get(SagaUndoAttemptHeader))
		if attempt == 0 {
			attempt = 1
		}
		mu.Lock()
		got = append(got, capturedUndo{Tag: tag, Header: r.Header.Clone(), Body: string(buf)})
		mu.Unlock()
		if fail != nil && fail(tag, attempt) {
			writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "compensation_unavailable"})
			return
		}
		if tag == CompensatedTag && strings.Contains(string(buf), `"saga_result":"compensation_failed"`) {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"status": "compensation_failed"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}))
	return srv, &got, &mu
}

func compensationTriggerBody() string {
	return `{"flow":"saga","order_id":"ORD-2","saga_branch_results":{` +
		`"stock":{"status":200,"span":"sp-stock"},` +
		`"payment":{"status":500,"span":"sp-payment","failed":true},` +
		`"coupon":{"status":200,"span":"sp-coupon"}}}`
}

func callSagaCompensate(t *testing.T, server *HTTPServer, taskID, txID, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, "/api/v1/saga/compensate", strings.NewReader(body))
	req.Header.Set(flowclient.HeaderTaskID, taskID)
	req.Header.Set(flowclient.HeaderParentSpanID, "sp-trigger")
	req.Header.Set(flowclient.HeaderTransactionID, txID)
	req.Header.Set(flowclient.HeaderTransactionRole, flowclient.TxRoleTrigger)
	w := httptest.NewRecorder()
	server.Handler().ServeHTTP(w, req)
	return w
}

func TestSagaCompensateSchedulesReverseUndoAndTerminal(t *testing.T) {
	store := newMemCompensationStore()
	srv, got, mu := compensationProxy(t, nil)
	defer srv.Close()
	server := NewHTTPServer(sagaTestStore(t)).WithReplay(ReplayConfig{OutputURL: srv.URL})
	server.compensations = store
	w := callSagaCompensate(t, server, "t-saga-fail", "tx-1", compensationTriggerBody())
	if w.Code != http.StatusOK {
		t.Fatalf("compensate handler = %d: %s", w.Code, w.Body.String())
	}
	var scheduled map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &scheduled); err != nil {
		t.Fatal(err)
	}
	if scheduled["status"] != "compensation_scheduled" {
		t.Fatalf("status = %v", scheduled["status"])
	}
	if len(scheduled["undo_steps"].([]any)) != 2 {
		t.Fatalf("scheduled = %v", scheduled)
	}
	engine := newCompensationEngine(store, srv.URL)
	engine.retryBase = 10 * time.Millisecond
	// Three scans: two undo steps, then the terminal compensate-order tag.
	for i := 0; i < 4; i++ {
		engine.Scan(context.Background())
	}
	mu.Lock()
	list := append([]capturedUndo(nil), (*got)...)
	mu.Unlock()
	tags := make([]string, 0, len(list))
	for _, c := range list {
		tags = append(tags, c.Tag)
	}
	want := "restore-coupon,release-stock," + CompensatedTag
	if strings.Join(tags, ",") != want {
		t.Fatalf("compensation emitted %v, want %s", tags, want)
	}
	if !strings.Contains(list[0].Body, `"compensate_of":"sp-coupon"`) {
		t.Fatalf("first undo missing compensate_of: %s", list[0].Body)
	}
	if got := list[0].Header.Get(SagaUndoAttemptHeader); got != "1" {
		t.Errorf("undo attempt header = %q, want 1", got)
	}
	if got := list[0].Header.Get(flowclient.HeaderTransactionID); got != "tx-1" {
		t.Errorf("undo x-transaction-id = %q", got)
	}
	if got := list[0].Header.Get(flowclient.HeaderTransactionBranch); got != "coupon" {
		t.Errorf("undo branch = %q, want coupon", got)
	}
	if got := list[2].Header.Get(flowclient.HeaderTransactionRole); got != flowclient.TxRoleRollback {
		t.Errorf("terminal role = %q, want rollback", got)
	}
	if !strings.Contains(list[2].Body, `"saga_result":"order_compensated"`) {
		t.Errorf("terminal missing order_compensated: %s", list[2].Body)
	}
	tasks, _ := store.ListCompensations(context.Background(), 10)
	if len(tasks) != 1 || tasks[0].Status != "completed" {
		t.Fatalf("compensation task status = %+v, want completed", tasks)
	}
	// A duplicated trigger never schedules a second compensation.
	w = callSagaCompensate(t, server, "t-saga-fail", "tx-1", compensationTriggerBody())
	if !strings.Contains(w.Body.String(), `"created":false`) {
		t.Errorf("duplicate trigger was not idempotent: %s", w.Body.String())
	}
}

func TestCompensationEngineRetriesFailedUndoStep(t *testing.T) {
	store := newMemCompensationStore()
	srv, got, mu := compensationProxy(t, func(tag string, attempt int) bool {
		return tag == "restore-coupon" && attempt <= 2
	})
	defer srv.Close()
	server := NewHTTPServer(sagaTestStore(t)).WithReplay(ReplayConfig{OutputURL: srv.URL})
	server.compensations = store
	if w := callSagaCompensate(t, server, "t-saga-retry", "tx-2", compensationTriggerBody()); w.Code != http.StatusOK {
		t.Fatalf("compensate handler = %d: %s", w.Code, w.Body.String())
	}
	engine := newCompensationEngine(store, srv.URL)
	engine.retryBase = 10 * time.Millisecond
	for i := 0; i < 10; i++ {
		engine.Scan(context.Background())
		time.Sleep(12 * time.Millisecond)
	}
	mu.Lock()
	list := append([]capturedUndo(nil), (*got)...)
	mu.Unlock()
	var tags []string
	var attempts []string
	for _, c := range list {
		tags = append(tags, c.Tag)
		attempts = append(attempts, c.Header.Get(SagaUndoAttemptHeader))
	}
	wantTags := "restore-coupon,restore-coupon,restore-coupon,release-stock," + CompensatedTag
	if strings.Join(tags, ",") != wantTags {
		t.Fatalf("emitted %v, want %s", tags, wantTags)
	}
	if strings.Join(attempts, ",") != "1,2,3,1," {
		t.Fatalf("undo attempts = %v, want 1,2,3,1", attempts)
	}
	tasks, _ := store.ListCompensations(context.Background(), 10)
	if len(tasks) != 1 || tasks[0].Status != "completed" {
		t.Fatalf("expected completed compensation, got %+v", tasks)
	}
	if !strings.Contains(list[len(list)-1].Body, `"saga_result":"order_compensated"`) {
		t.Errorf("terminal should report success after retries: %s", list[len(list)-1].Body)
	}
}

func TestCompensationEngineExhaustsRetriesAndReportsFailure(t *testing.T) {
	store := newMemCompensationStore()
	srv, got, mu := compensationProxy(t, func(tag string, _ int) bool {
		return tag == "restore-coupon"
	})
	defer srv.Close()
	server := NewHTTPServer(sagaTestStore(t)).WithReplay(ReplayConfig{OutputURL: srv.URL})
	server.compensations = store
	if w := callSagaCompensate(t, server, "t-saga-exhaust", "tx-3", compensationTriggerBody()); w.Code != http.StatusOK {
		t.Fatalf("compensate handler = %d: %s", w.Code, w.Body.String())
	}
	engine := newCompensationEngine(store, srv.URL)
	engine.retryBase = 10 * time.Millisecond
	for i := 0; i < 12; i++ {
		engine.Scan(context.Background())
		time.Sleep(50 * time.Millisecond)
	}
	mu.Lock()
	list := append([]capturedUndo(nil), (*got)...)
	mu.Unlock()
	var tags []string
	for _, c := range list {
		tags = append(tags, c.Tag)
	}
	want := strings.Repeat("restore-coupon,", CompensationMaxAttempts) + "release-stock," + CompensatedTag
	if strings.Join(tags, ",") != want {
		t.Fatalf("emitted %v, want %s", tags, want)
	}
	if !strings.Contains(list[len(list)-1].Body, `"saga_result":"compensation_failed"`) {
		t.Errorf("terminal should report compensation_failed: %s", list[len(list)-1].Body)
	}
	if !strings.Contains(list[len(list)-1].Body, `"restore-coupon"`) {
		t.Errorf("terminal should list failed steps: %s", list[len(list)-1].Body)
	}
	tasks, _ := store.ListCompensations(context.Background(), 10)
	if len(tasks) != 1 || tasks[0].Status != "failed" {
		t.Fatalf("expected failed compensation, got %+v", tasks)
	}
}

func TestCompensationHeadersNeverDuplicateTaskID(t *testing.T) {
	store := newMemCompensationStore()
	srv, got, mu := compensationProxy(t, nil)
	defer srv.Close()
	server := NewHTTPServer(sagaTestStore(t)).WithReplay(ReplayConfig{OutputURL: srv.URL})
	server.compensations = store
	if w := callSagaCompensate(t, server, "t-no-dup", "tx-4", compensationTriggerBody()); w.Code != http.StatusOK {
		t.Fatalf("compensate handler = %d: %s", w.Code, w.Body.String())
	}
	engine := newCompensationEngine(store, srv.URL)
	engine.retryBase = 10 * time.Millisecond
	for i := 0; i < 4; i++ {
		engine.Scan(context.Background())
	}
	mu.Lock()
	list := append([]capturedUndo(nil), (*got)...)
	mu.Unlock()
	for _, c := range list {
		if vals := c.Header.Values(flowclient.HeaderTaskID); len(vals) != 1 || vals[0] != "t-no-dup" {
			t.Errorf("%s duplicated taskid: %v", c.Tag, vals)
		}
	}
}

func TestCompensationEngineRetryDelayIsExponentialAndCapped(t *testing.T) {
	e := newCompensationEngine(newMemCompensationStore(), "")
	if got := e.retryDelay(1); got != 500*time.Millisecond {
		t.Errorf("retryDelay(1) = %s", got)
	}
	if got := e.retryDelay(2); got != time.Second {
		t.Errorf("retryDelay(2) = %s", got)
	}
	if got := e.retryDelay(3); got != 2*time.Second {
		t.Errorf("retryDelay(3) = %s", got)
	}
	if got := e.retryDelay(10); got != CompensationRetryMaxDelay {
		t.Errorf("retryDelay(10) = %s, want %s", got, CompensationRetryMaxDelay)
	}
}
