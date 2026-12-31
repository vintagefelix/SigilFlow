// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

func txStore(t *testing.T, cfg StoreConfig) *Store {
	t.Helper()
	if len(cfg.Pipelines) == 0 && len(cfg.Pipeline) == 0 {
		cfg.Pipelines = [][]string{
			{"reserve-stock", "charge-payment", "redeem-coupon", SagaCommitTag},
			{SagaTriggerTag, "restore-coupon", "refund-payment", "release-stock", CompensatedTag},
		}
	}
	s, err := NewStore(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func txEvent(taskID, tag, span, phase, status, txID, role, branch string, at time.Time) flowagent.TraceEvent {
	h := map[string]string{
		flowclient.HeaderTaskID:       taskID,
		flowclient.HeaderSpanID:       span,
		flowclient.HeaderParentSpanID: "root",
	}
	if txID != "" {
		h[flowclient.HeaderTransactionID] = txID
	}
	if role != "" {
		h[flowclient.HeaderTransactionRole] = role
	}
	if branch != "" {
		h[flowclient.HeaderTransactionBranch] = branch
	}
	return flowagent.TraceEvent{
		Phase: phase, Tag: tag, TaskID: taskID, SpanID: span, ParentSpanID: "root",
		Method: "POST", Path: "/output/" + tag, Status: status,
		Body: `{"flow":"saga"}`, Headers: h, Timestamp: at,
	}
}

func applyAll(t *testing.T, s *Store, events ...flowagent.TraceEvent) {
	t.Helper()
	for _, e := range events {
		if err := s.Apply(e); err != nil {
			t.Fatal(err)
		}
	}
}

func TestTransactionCountsLogicalCallsAndAttempts(t *testing.T) {
	s := txStore(t, StoreConfig{})
	base := time.Now()
	const task, tx = "t-tx-1", "tx-1"
	forward := []struct{ tag, branch, status string }{
		{"reserve-stock", "stock", "200"},
		{"charge-payment", "payment", "200"},
		{"redeem-coupon", "coupon", "200"},
	}
	for i, f := range forward {
		span := "sp-" + f.branch
		at := base.Add(time.Duration(i) * 100 * time.Millisecond)
		applyAll(t, s,
			txEvent(task, f.tag, span, "request", "", tx, flowclient.TxRoleForward, f.branch, at),
			txEvent(task, f.tag, span, "response", f.status, tx, flowclient.TxRoleForward, f.branch, at.Add(20*time.Millisecond)),
		)
	}
	// A retry of reserve-stock uses a new span: it must add an attempt, not a logical call.
	retryAt := base.Add(400 * time.Millisecond)
	applyAll(t, s,
		txEvent(task, "reserve-stock", "sp-stock-retry", "request", "", tx, flowclient.TxRoleForward, "stock", retryAt),
		txEvent(task, "reserve-stock", "sp-stock-retry", "response", "200", tx, flowclient.TxRoleForward, "stock", retryAt.Add(10*time.Millisecond)),
	)

	got := s.Transaction(tx)
	if got == nil {
		t.Fatal("transaction not recorded")
	}
	if got.Type != TxTypeSaga || got.DeclaredCalls != 4 {
		t.Fatalf("type/declared = %q/%d, want saga/4", got.Type, got.DeclaredCalls)
	}
	if got.ObservedLogicalCalls != 3 || got.ForwardCalls != 3 {
		t.Fatalf("logical calls = %d (forward %d), want 3/3", got.ObservedLogicalCalls, got.ForwardCalls)
	}
	if got.PhysicalAttempts != 4 {
		t.Fatalf("physical attempts = %d, want 4", got.PhysicalAttempts)
	}
	if got.Status != TxStatusRunning {
		t.Fatalf("status = %q, want running", got.Status)
	}
	var stock *TransactionCall
	for _, c := range got.Calls {
		if c.Tag == "reserve-stock" {
			stock = c
		}
	}
	if stock == nil || stock.Attempts != 2 || stock.State != StepOK {
		t.Fatalf("reserve-stock call = %+v, want 2 attempts ok", stock)
	}

	// confirm-order completes the transaction and is the declared fourth call.
	commitAt := base.Add(500 * time.Millisecond)
	applyAll(t, s,
		txEvent(task, SagaCommitTag, "sp-commit", "request", "", tx, flowclient.TxRoleCommit, "", commitAt),
		txEvent(task, SagaCommitTag, "sp-commit", "response", "200", tx, flowclient.TxRoleCommit, "", commitAt.Add(10*time.Millisecond)),
	)
	got = s.Transaction(tx)
	if got.Status != TxStatusCommitted || got.Outcome != "order_confirmed" || got.EndedAt == nil {
		t.Fatalf("status/outcome = %q/%q ended=%v, want committed", got.Status, got.Outcome, got.EndedAt)
	}
	if got.ObservedLogicalCalls != 4 || got.CommitCalls != 1 || got.PhysicalAttempts != 5 {
		t.Fatalf("after commit calls=%d commit=%d attempts=%d", got.ObservedLogicalCalls, got.CommitCalls, got.PhysicalAttempts)
	}
	if s.Get(task).TransactionID != tx {
		t.Fatalf("flow transaction id = %q, want %q", s.Get(task).TransactionID, tx)
	}
}

func TestTransactionCompensationCounts(t *testing.T) {
	s := txStore(t, StoreConfig{})
	base := time.Now()
	const task, tx = "t-tx-2", "tx-2"
	for i, f := range []struct{ tag, branch, status string }{
		{"reserve-stock", "stock", "200"},
		{"charge-payment", "payment", "500"},
		{"redeem-coupon", "coupon", "200"},
	} {
		span := "sp-" + f.branch
		at := base.Add(time.Duration(i) * 100 * time.Millisecond)
		applyAll(t, s,
			txEvent(task, f.tag, span, "request", "", tx, flowclient.TxRoleForward, f.branch, at),
			txEvent(task, f.tag, span, "response", f.status, tx, flowclient.TxRoleForward, f.branch, at.Add(20*time.Millisecond)),
		)
	}
	// trigger-compensation moves the ledger into compensating; it is neither a forward nor an undo call.
	applyAll(t, s, txEvent(task, SagaTriggerTag, "sp-trigger", "request", "", tx, flowclient.TxRoleTrigger, "", base.Add(300*time.Millisecond)))
	if got := s.Transaction(tx); got.Status != TxStatusCompensating {
		t.Fatalf("status = %q, want compensating", got.Status)
	}
	// Only the two succeeded branches are undone.
	for i, u := range []struct{ tag, branch string }{
		{"restore-coupon", "coupon"},
		{"release-stock", "stock"},
	} {
		span := "sp-undo-" + u.branch
		at := base.Add(400*time.Millisecond + time.Duration(i)*100*time.Millisecond)
		applyAll(t, s,
			txEvent(task, u.tag, span, "request", "", tx, flowclient.TxRoleCompensate, u.branch, at),
			txEvent(task, u.tag, span, "response", "200", tx, flowclient.TxRoleCompensate, u.branch, at.Add(10*time.Millisecond)),
		)
	}
	applyAll(t, s,
		txEvent(task, CompensatedTag, "sp-rollback", "request", "", tx, flowclient.TxRoleRollback, "", base.Add(700*time.Millisecond)),
		txEvent(task, CompensatedTag, "sp-rollback", "response", "200", tx, flowclient.TxRoleRollback, "", base.Add(710*time.Millisecond)),
	)
	got := s.Transaction(tx)
	if got.Status != TxStatusCompensated || got.Outcome != "order_compensated" {
		t.Fatalf("status/outcome = %q/%q, want compensated", got.Status, got.Outcome)
	}
	if got.CompensationCalls != 2 || got.RollbackCalls != 1 {
		t.Fatalf("compensation=%d rollback=%d, want 2/1", got.CompensationCalls, got.RollbackCalls)
	}
	// 3 forward + trigger + 2 undo + rollback
	if got.ObservedLogicalCalls != 7 || got.ForwardCalls != 3 {
		t.Fatalf("logical=%d forward=%d, want 7/3", got.ObservedLogicalCalls, got.ForwardCalls)
	}
}

func TestTransactionRoleAndBranchFallbackFromTag(t *testing.T) {
	s := txStore(t, StoreConfig{})
	base := time.Now()
	const task, tx = "t-tx-3", "tx-fallback"
	// Sender omitted role/branch headers; the ledger infers them from the tag.
	applyAll(t, s,
		txEvent(task, "reserve-stock", "sp-a", "request", "", tx, "", "", base),
		txEvent(task, "reserve-stock", "sp-a", "response", "200", tx, "", "", base.Add(5*time.Millisecond)),
		txEvent(task, "restore-coupon", "sp-b", "request", "", tx, "", "", base.Add(10*time.Millisecond)),
	)
	got := s.Transaction(tx)
	if got == nil || got.ForwardCalls != 1 || got.CompensationCalls != 1 {
		t.Fatalf("fallback roles not inferred: %+v", got)
	}
	for _, c := range got.Calls {
		if c.Tag == "restore-coupon" && (c.Role != flowclient.TxRoleCompensate || c.Branch != "coupon") {
			t.Fatalf("undo call = %+v, want compensate/coupon", c)
		}
	}
}

func TestTransactionInDoubtAndEventsWithoutTransactionID(t *testing.T) {
	s := txStore(t, StoreConfig{InDoubtAfter: 20 * time.Millisecond})
	base := time.Now()
	// Events without x-transaction-id never create a ledger entry.
	applyAll(t, s, txEvent("t-plain", "info", "sp-0", "response", "200", "", "", "", base))
	if list := s.ListTransactions(10); len(list) != 0 {
		t.Fatalf("non-transactional events created ledger entries: %+v", list)
	}
	applyAll(t, s,
		txEvent("t-tx-4", "reserve-stock", "sp-1", "request", "", "tx-4", flowclient.TxRoleForward, "stock", base),
		txEvent("t-tx-4", "reserve-stock", "sp-1", "response", "200", "tx-4", flowclient.TxRoleForward, "stock", base.Add(time.Millisecond)),
	)
	if got := s.Transaction("tx-4"); got == nil || got.Status != TxStatusRunning {
		t.Fatalf("fresh transaction status = %+v, want running", got)
	}
	time.Sleep(30 * time.Millisecond)
	got := s.Transaction("tx-4")
	if got == nil || got.Status != TxStatusInDoubt {
		t.Fatalf("stale running transaction = %+v, want in_doubt", got)
	}
	if got.ObservedLogicalCalls != 1 || got.DeclaredCalls != 4 {
		t.Fatalf("counts lost: logical=%d declared=%d", got.ObservedLogicalCalls, got.DeclaredCalls)
	}
}

func TestTransactionLedgerSurvivesRestartFromFlowEvents(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "state.json")
	s := txStore(t, StoreConfig{StatePath: path})
	base := time.Now()
	applyAll(t, s,
		txEvent("t-tx-5", "reserve-stock", "sp-1", "request", "", "tx-5", flowclient.TxRoleForward, "stock", base),
		txEvent("t-tx-5", "reserve-stock", "sp-1", "response", "200", "tx-5", flowclient.TxRoleForward, "stock", base.Add(10*time.Millisecond)),
		txEvent("t-tx-5", "charge-payment", "sp-2", "request", "", "tx-5", flowclient.TxRoleForward, "payment", base.Add(20*time.Millisecond)),
		txEvent("t-tx-5", "charge-payment", "sp-2", "response", "200", "tx-5", flowclient.TxRoleForward, "payment", base.Add(30*time.Millisecond)),
	)
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	restarted := txStore(t, StoreConfig{StatePath: path})
	got := restarted.Transaction("tx-5")
	if got == nil {
		t.Fatal("transaction ledger not rebuilt from persisted flow events")
	}
	if got.ObservedLogicalCalls != 2 || got.PhysicalAttempts != 2 || got.DeclaredCalls != 4 {
		t.Fatalf("rebuilt counts: logical=%d attempts=%d declared=%d", got.ObservedLogicalCalls, got.PhysicalAttempts, got.DeclaredCalls)
	}
}

func TestTransactionAPI(t *testing.T) {
	s := txStore(t, StoreConfig{InDoubtAfter: time.Hour})
	base := time.Now()
	applyAll(t, s,
		txEvent("t-tx-6", "reserve-stock", "sp-1", "request", "", "tx-6", flowclient.TxRoleForward, "stock", base),
		txEvent("t-tx-6", "reserve-stock", "sp-1", "response", "200", "tx-6", flowclient.TxRoleForward, "stock", base.Add(5*time.Millisecond)),
	)
	srv := httptest.NewServer(NewHTTPServer(s, "").Handler())
	defer srv.Close()

	res, err := http.Get(srv.URL + "/api/v1/transactions")
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	var list []*Transaction
	if err := json.NewDecoder(res.Body).Decode(&list); err != nil {
		t.Fatalf("decode list: %v", err)
	}
	if len(list) != 1 || list[0].ID != "tx-6" || list[0].ObservedLogicalCalls != 1 {
		t.Fatalf("list = %+v", list)
	}

	res2, err := http.Get(srv.URL + "/api/v1/transactions/tx-6")
	if err != nil {
		t.Fatal(err)
	}
	defer res2.Body.Close()
	var one Transaction
	if err := json.NewDecoder(res2.Body).Decode(&one); err != nil {
		t.Fatalf("decode one: %v", err)
	}
	if one.ID != "tx-6" || one.DeclaredCalls != 4 {
		t.Fatalf("one = %+v", one)
	}

	res3, err := http.Get(srv.URL + "/api/v1/transactions/missing")
	if err != nil {
		t.Fatal(err)
	}
	defer res3.Body.Close()
	if res3.StatusCode != http.StatusNotFound {
		t.Fatalf("missing transaction status = %d, want 404", res3.StatusCode)
	}
}

func TestSagaCoordinatorAndCompensationEmitTransactionHeaders(t *testing.T) {
	s := txStore(t, StoreConfig{})
	base := time.Now()
	const task, tx = "t-tx-7", "tx-7"
	// payment fails: the coordinator must emit trigger-compensation, then the
	// compensation handler emits undo calls and compensate-order.
	for i, f := range []struct{ tag, branch, status string }{
		{"reserve-stock", "stock", "200"},
		{"charge-payment", "payment", "500"},
		{"redeem-coupon", "coupon", "200"},
	} {
		span := "sp-" + f.branch
		at := base.Add(time.Duration(i) * 100 * time.Millisecond)
		applyAll(t, s,
			txEvent(task, f.tag, span, "request", "", tx, flowclient.TxRoleForward, f.branch, at),
			txEvent(task, f.tag, span, "response", f.status, tx, flowclient.TxRoleForward, f.branch, at.Add(20*time.Millisecond)),
		)
	}

	type emitted struct {
		tag string
		h   http.Header
	}
	var mu sync.Mutex
	var got []emitted
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		got = append(got, emitted{tag: strings.TrimPrefix(r.URL.Path, "/output/"), h: r.Header.Clone()})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	plan, ok := planSagaDecision(sagaForwardHistory(task, tx, map[string]string{
		"reserve-stock": "200", "charge-payment": "500", "redeem-coupon": "200",
	}))
	if !ok || plan.Tag != SagaTriggerTag {
		t.Fatalf("saga decision = %+v, ok=%v", plan, ok)
	}
	if got := headerValueFold(plan.Headers, flowclient.HeaderTransactionID); got != tx {
		t.Errorf("decision x-transaction-id = %q, want %q", got, tx)
	}
	if got := headerValueFold(plan.Headers, flowclient.HeaderTransactionRole); got != flowclient.TxRoleTrigger {
		t.Errorf("decision role = %q, want trigger", got)
	}
	if _, err := newSagaEmitter(envoy.URL).emit(context.Background(), task, plan.Tag, plan.ParentSpanID, plan.Body, headerFromMap(plan.Headers)); err != nil {
		t.Fatalf("emit trigger: %v", err)
	}

	// The compensation handler receives trigger-compensation with the same
	// transaction id and emits undo calls plus compensate-order.
	body := string(plan.Body)
	store := newMemCompensationStore()
	server := &HTTPServer{store: s, replay: ReplayConfig{OutputURL: envoy.URL}, compensations: store}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/saga/compensate", strings.NewReader(body))
	req.Header.Set(flowclient.HeaderTaskID, task)
	req.Header.Set(flowclient.HeaderParentSpanID, "sp-trigger")
	req.Header.Set(flowclient.HeaderTransactionID, tx)
	req.Header.Set(flowclient.HeaderTransactionRole, flowclient.TxRoleTrigger)
	w := httptest.NewRecorder()
	server.sagaCompensate(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("sagaCompensate = %d: %s", w.Code, w.Body.String())
	}
	engine := newCompensationEngine(store, envoy.URL)
	engine.retryBase = 10 * time.Millisecond
	for i := 0; i < 4; i++ {
		engine.Scan(context.Background())
	}

	mu.Lock()
	list := append([]emitted(nil), got...)
	mu.Unlock()
	byTag := map[string]http.Header{}
	for _, e := range list {
		byTag[e.tag] = e.h
	}
	for _, tag := range []string{SagaTriggerTag, "restore-coupon", "release-stock", CompensatedTag} {
		h, ok := byTag[tag]
		if !ok {
			t.Fatalf("emitted tags %v missing %s", list, tag)
		}
		if h.Get(flowclient.HeaderTransactionID) != tx {
			t.Errorf("%s x-transaction-id = %q, want %q", tag, h.Get(flowclient.HeaderTransactionID), tx)
		}
	}
	if r := byTag[SagaTriggerTag].Get(flowclient.HeaderTransactionRole); r != flowclient.TxRoleTrigger {
		t.Errorf("trigger role = %q", r)
	}
	for _, tag := range []string{"restore-coupon", "release-stock"} {
		if r := byTag[tag].Get(flowclient.HeaderTransactionRole); r != flowclient.TxRoleCompensate {
			t.Errorf("%s role = %q, want compensate", tag, r)
		}
	}
	if b := byTag["restore-coupon"].Get(flowclient.HeaderTransactionBranch); b != "coupon" {
		t.Errorf("restore-coupon branch = %q", b)
	}
	if b := byTag["release-stock"].Get(flowclient.HeaderTransactionBranch); b != "stock" {
		t.Errorf("release-stock branch = %q", b)
	}
	if r := byTag[CompensatedTag].Get(flowclient.HeaderTransactionRole); r != flowclient.TxRoleRollback {
		t.Errorf("rollback role = %q", r)
	}
}
