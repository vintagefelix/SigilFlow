// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

func TestSagaBranchAndUndoAreIdempotent(t *testing.T) {
	svc, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	branch := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/saga/branch", strings.NewReader(body))
		req.Header.Set(flowclient.HeaderTaskID, "t-order-1")
		req.Header.Set(SagaBranchHeader, "stock")
		w := httptest.NewRecorder()
		svc.Handler().ServeHTTP(w, req)
		return w
	}
	undo := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/saga/undo", strings.NewReader(`{}`))
		req.Header.Set(flowclient.HeaderTaskID, "t-order-1")
		req.Header.Set(SagaBranchHeader, "stock")
		w := httptest.NewRecorder()
		svc.Handler().ServeHTTP(w, req)
		return w
	}
	if w := branch(`{"flow":"saga","order_id":"ORD-1"}`); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"action":"reserve_stock"`) {
		t.Fatalf("reserve stock = %d: %s", w.Code, w.Body.String())
	}
	if w := branch(`{"flow":"saga","saga_fail_branch":"stock"}`); w.Code != http.StatusInternalServerError || !strings.Contains(w.Body.String(), `"status":"insufficient_stock"`) {
		t.Fatalf("injected stock failure = %d: %s", w.Code, w.Body.String())
	}
	if w := undo(); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"was_applied":true`) || !strings.Contains(w.Body.String(), `"action":"release_stock"`) {
		t.Fatalf("first release stock = %d: %s", w.Code, w.Body.String())
	}
	if w := undo(); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"was_applied":false`) {
		t.Fatalf("second release stock = %d, want idempotent 200: %s", w.Code, w.Body.String())
	}
}

// Injected compensation failures must return a retryable status and must not
// erase the applied side effect until a subsequent undo attempt succeeds.
func TestSagaUndoFailureInjectionAndRetry(t *testing.T) {
	svc, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	apply := func() {
		req := httptest.NewRequest(http.MethodPost, "/saga/branch", strings.NewReader(`{"flow":"saga"}`))
		req.Header.Set(flowclient.HeaderTaskID, "t-order-undo")
		req.Header.Set(SagaBranchHeader, "coupon")
		w := httptest.NewRecorder()
		svc.Handler().ServeHTTP(w, req)
		if w.Code != http.StatusOK {
			t.Fatalf("apply coupon = %d: %s", w.Code, w.Body.String())
		}
	}
	undo := func(attempt int) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/saga/undo", strings.NewReader(
			`{"saga_undo_fail_branch":"coupon","saga_undo_fail_times":2}`))
		req.Header.Set(flowclient.HeaderTaskID, "t-order-undo")
		req.Header.Set(SagaBranchHeader, "coupon")
		req.Header.Set(SagaUndoAttemptHeader, strconv.Itoa(attempt))
		w := httptest.NewRecorder()
		svc.Handler().ServeHTTP(w, req)
		return w
	}
	apply()
	for _, attempt := range []int{1, 2} {
		if w := undo(attempt); w.Code != http.StatusServiceUnavailable || !strings.Contains(w.Body.String(), `"status":"compensation_unavailable"`) {
			t.Fatalf("injected undo failure attempt %d = %d: %s", attempt, w.Code, w.Body.String())
		}
	}
	if w := undo(3); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"was_applied":true`) {
		t.Fatalf("undo after retries = %d: %s", w.Code, w.Body.String())
	}
	if w := undo(4); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"was_applied":false`) {
		t.Fatalf("duplicate undo = %d: %s", w.Code, w.Body.String())
	}
	// Numeric failure counts (as sent by Test Launch) must be honoured.
	svc2, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/saga/undo", strings.NewReader(
		`{"saga_undo_fail_branch":"coupon","saga_undo_fail_times":5}`))
	req.Header.Set(flowclient.HeaderTaskID, "t-order-undo-2")
	req.Header.Set(SagaBranchHeader, "coupon")
	req.Header.Set(SagaUndoAttemptHeader, "3")
	w := httptest.NewRecorder()
	svc2.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("numeric saga_undo_fail_times=5 at attempt 3 = %d, want 503: %s", w.Code, w.Body.String())
	}
}

func TestSagaTerminalReportsCompensationFailure(t *testing.T) {
	svc, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		body string
		code int
	}{
		{`{"flow":"saga","saga_result":"compensation_failed"}`, http.StatusInternalServerError},
		{`{"flow":"saga","saga_result":"order_compensated"}`, http.StatusOK},
	} {
		req := httptest.NewRequest(http.MethodPost, "/sagaRolledBack", strings.NewReader(tc.body))
		w := httptest.NewRecorder()
		svc.Handler().ServeHTTP(w, req)
		if w.Code != tc.code {
			t.Errorf("terminal %s = %d, want %d", tc.body, w.Code, tc.code)
		}
	}
}

// The Order Service only starts the transaction: it emits the three forward
// tag routes and never emits commit, trigger or compensation tags itself.
func TestSagaTransactionOnlyStartsForwardSteps(t *testing.T) {
	for _, fail := range []string{"", "payment"} {
		t.Run("fail="+fail, func(t *testing.T) {
			var mu sync.Mutex
			var emitted []string
			envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				tag := strings.TrimPrefix(r.URL.Path, "/output/")
				mu.Lock()
				emitted = append(emitted, tag)
				mu.Unlock()
				if tag == "charge-payment" && fail == "payment" {
					writeJSON(w, http.StatusInternalServerError, map[string]any{"status": "payment_declined"})
					return
				}
				writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
			}))
			defer envoy.Close()
			svc, err := NewListen(Config{ProxyEndpoint: envoy.URL})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"flow":"saga","order_id":"ORD-2","saga_fail_branch":"`+fail+`"}`))
			w := httptest.NewRecorder()
			svc.Handler().ServeHTTP(w, req)
			if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"status":"transaction_started"`) {
				t.Fatalf("/ingest saga = %d: %s", w.Code, w.Body.String())
			}
			mu.Lock()
			got := append([]string(nil), emitted...)
			mu.Unlock()
			sort.Strings(got)
			want := "charge-payment,redeem-coupon,reserve-stock"
			if strings.Join(got, ",") != want {
				t.Fatalf("Order Service emitted %v, want only %s", got, want)
			}
		})
	}
}

func TestSagaIngestCreatesTransactionHeaderOnEveryBranch(t *testing.T) {
	var mu sync.Mutex
	headers := map[string]http.Header{}
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		headers[strings.TrimPrefix(r.URL.Path, "/output/")] = r.Header.Clone()
		mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer envoy.Close()
	svc, err := NewListen(Config{ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"flow":"saga","order_id":"ORD-3"}`))
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("/ingest saga = %d: %s", w.Code, w.Body.String())
	}
	var resp struct {
		TransactionID string `json:"transaction_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil || !strings.HasPrefix(resp.TransactionID, "tx-") {
		t.Fatalf("response missing generated transaction id: %s", w.Body.String())
	}
	branches := map[string]string{
		"reserve-stock": "stock", "charge-payment": "payment", "redeem-coupon": "coupon",
	}
	mu.Lock()
	defer mu.Unlock()
	for tag, branch := range branches {
		h, ok := headers[tag]
		if !ok {
			t.Fatalf("branch %s was not called", tag)
		}
		if got := h.Get(flowclient.HeaderTransactionID); got != resp.TransactionID {
			t.Errorf("%s x-transaction-id = %q, want %q", tag, got, resp.TransactionID)
		}
		if got := h.Get(flowclient.HeaderTransactionRole); got != flowclient.TxRoleForward {
			t.Errorf("%s x-transaction-role = %q", tag, got)
		}
		if got := h.Get(flowclient.HeaderTransactionBranch); got != branch {
			t.Errorf("%s x-transaction-branch = %q, want %s", tag, got, branch)
		}
		if got := h.Get(SagaBranchHeader); got != branch {
			t.Errorf("%s x-saga-branch = %q, want %s", tag, got, branch)
		}
	}
}

func TestSagaIngestHonoursProvidedTransactionID(t *testing.T) {
	var mu sync.Mutex
	seen := map[string]string{}
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		seen[strings.TrimPrefix(r.URL.Path, "/output/")] = r.Header.Get(flowclient.HeaderTransactionID)
		mu.Unlock()
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok"})
	}))
	defer envoy.Close()
	svc, err := NewListen(Config{ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/ingest", strings.NewReader(`{"flow":"saga","order_id":"ORD-4"}`))
	req.Header.Set(flowclient.HeaderTransactionID, "tx-external-1")
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `"transaction_id":"tx-external-1"`) {
		t.Fatalf("/ingest = %d: %s", w.Code, w.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	for tag, got := range seen {
		if got != "tx-external-1" {
			t.Errorf("%s x-transaction-id = %q, want tx-external-1", tag, got)
		}
	}
}
