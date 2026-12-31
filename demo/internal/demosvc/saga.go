// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// Order-creation Saga demonstration.
//
// The Order Service (A, this listener) ONLY starts the transaction: it emits
// three tag routes in parallel through flow-agent and returns transaction_started.
//
//	reserve-stock  → Inventory Service
//	charge-payment → Payment Service
//	redeem-coupon  → Coupon Service
//
// It never decides commit vs rollback and never emits a compensation tag.
// The workflow layer (flow-engine's Saga decision step) watches the traced
// responses for those three steps. Once every forward step has responded it
// automatically emits either confirm-order (all 2xx) or trigger-compensation
// (partial success), which drives reverse compensation:
//
//	restore-coupon → refund-payment → release-stock → compensate-order
//
// All decisions and compensations therefore come from the workflow layer,
// while the Order Service and branch services only do their own business work.
const (
	SagaFlow                = "saga"
	SagaBranchHeader        = "x-saga-branch"
	SagaFailBranchField     = "saga_fail_branch"
	SagaUndoFailBranchField = "saga_undo_fail_branch"
	SagaUndoFailTimesField  = "saga_undo_fail_times"
	SagaUndoAttemptHeader   = "x-saga-undo-attempt"
)

type sagaStep struct {
	Branch     string // internal id used by the branch header and failure selector
	Tag        string // forward tag route
	UndoTag    string // compensation tag route (reverse order)
	Action     string // business action recorded by the branch service
	UndoAction string // compensation action recorded by the branch service
	Failure    string // injected business failure code
	FailDetail string // human-readable reason shown in Call Details
}

// Declaration order is also the compensation reverse order: coupon → payment → stock.
var sagaSteps = []sagaStep{
	{
		Branch: "stock", Tag: "reserve-stock", UndoTag: "release-stock",
		Action: "reserve_stock", UndoAction: "release_stock",
		Failure: "insufficient_stock", FailDetail: "SKU-9001 stock available 1, requested 2",
	},
	{
		Branch: "payment", Tag: "charge-payment", UndoTag: "refund-payment",
		Action: "charge_payment", UndoAction: "refund_payment",
		Failure: "payment_declined", FailDetail: "payment pre-authorization declined: insufficient balance",
	},
	{
		Branch: "coupon", Tag: "redeem-coupon", UndoTag: "restore-coupon",
		Action: "redeem_coupon", UndoAction: "restore_coupon",
		Failure: "coupon_expired", FailDetail: "coupon CPN-2026-50 expired or already used",
	},
}

func sagaStepFor(branch string) (sagaStep, bool) {
	for _, st := range sagaSteps {
		if st.Branch == branch {
			return st, true
		}
	}
	return sagaStep{}, false
}

// sagaRole gives the business service name shown in Call Details even though
// the demo reuses existing Pods for the three branch services.
func sagaRole(branch string) string {
	switch branch {
	case "stock":
		return "Inventory Service"
	case "payment":
		return "Payment Service"
	case "coupon":
		return "Coupon Service"
	default:
		return "Order Service"
	}
}

// sagaEffects records the side effects applied by the branch services, keyed by
// taskid + "/" + branch. Undo handlers remove the key and report whether it was
// present, so repeated compensation calls are idempotent.
type sagaEffects struct {
	mu      sync.Mutex
	applied map[string]bool
}

func newSagaEffects() *sagaEffects {
	return &sagaEffects{applied: make(map[string]bool)}
}

// sagaWithOrderDefaults fills realistic business fields on the order payload so
// Call Details show an actual order rather than an abstract transaction id.
func sagaWithOrderDefaults(body []byte) []byte {
	obj := map[string]any{}
	if len(body) > 0 {
		if err := json.Unmarshal(body, &obj); err != nil || obj == nil {
			obj = map[string]any{}
		}
	}
	for k, v := range map[string]any{
		"customer_id":    "C-10086",
		"sku":            "SKU-9001",
		"qty":            2,
		"amount_cny":     399.00,
		"coupon_id":      "CPN-2026-50",
		"payment_method": "wechat_pay",
		"order_id":       fmt.Sprintf("ORD-%d", time.Now().UnixNano()),
	} {
		if cur, ok := obj[k]; !ok || cur == nil || cur == "" {
			obj[k] = v
		}
	}
	obj["flow"] = SagaFlow
	out, err := json.Marshal(obj)
	if err != nil {
		return body
	}
	return out
}

// sagaTransaction is the Order Service (A) of the demo. It starts the
// transaction by emitting the three forward tag routes through this Pod's
// the /output listener, where the flow-agent traces every call. The workflow
// coordinator observes the traced responses and decides commit or reverse
// compensation; this handler does neither.
func (s *Service) sagaTransaction(w http.ResponseWriter, r *http.Request, ctx flowclient.Context, body []byte) {
	body = sagaWithOrderDefaults(body)

	type branchResult struct {
		step   sagaStep
		status int
		err    error
	}
	results := make(chan branchResult, len(sagaSteps))
	for _, st := range sagaSteps {
		go func(st sagaStep) {
			h := make(http.Header)
			h.Set(SagaBranchHeader, st.Branch)
			branchCtx := ctx
			branchCtx.TransactionRole = flowclient.TxRoleForward
			branchCtx.TransactionBranch = st.Branch
			_, status, err := s.callDownstream(branchCtx, st.Tag, body, h)
			results <- branchResult{step: st, status: status, err: err}
		}(st)
	}
	for range sagaSteps {
		res := <-results
		if res.err != nil || res.status < 200 || res.status >= 300 {
			s.log.Printf("order saga branch %s (%s) reported status=%d err=%v; awaiting workflow decision",
				res.step.Branch, res.step.Tag, res.status, res.err)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service": "Order Service", "status": "transaction_started",
		"message":        "forward steps started; workflow engine decides commit or compensation",
		"received":       map[string]string{"taskid": ctx.TaskID},
		"taskid":         ctx.TaskID,
		"transaction_id": ctx.TransactionID,
	})
}

// sagaBranch applies one business step (inventory / payment / coupon). The
// optional failure injection field lets the Test Launch page demonstrate a
// realistic business failure and workflow-driven reverse compensation.
func (s *Service) sagaBranch(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	branch := strings.ToLower(strings.TrimSpace(r.Header.Get(SagaBranchHeader)))
	if branch == "" {
		branch = strings.ToLower(strings.TrimSpace(r.Header.Get(flowclient.HeaderTransactionBranch)))
	}
	if branch == "" {
		branch = strings.ToLower(strings.TrimSpace(jsonField(body, "saga_branch")))
	}
	st, ok := sagaStepFor(branch)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"status": "unknown_saga_step", "saga_branch": branch,
		})
		return
	}
	taskID := r.Header.Get(flowclient.HeaderTaskID)
	if fail := strings.ToLower(strings.TrimSpace(jsonField(body, SagaFailBranchField))); fail != "" && fail == branch {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"service": sagaRole(branch), "status": st.Failure, "error": st.FailDetail,
			"action": st.Action, "saga_branch": branch, "taskid": taskID,
		})
		return
	}
	key := taskID + "/" + branch
	s.sagaEffects.mu.Lock()
	s.sagaEffects.applied[key] = true
	s.sagaEffects.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"service": sagaRole(branch), "status": "applied", "action": st.Action,
		"saga_branch": branch, "order_id": jsonField(body, "order_id"), "taskid": taskID,
	})
}

// sagaUndo reverses one business step. It is intentionally idempotent: undoing
// a step that was never applied (or was already undone) still succeeds, so
// retries and duplicate compensation cannot corrupt the state. An optional
// saga_undo_fail_branch / saga_undo_fail_times injection lets the demo simulate
// a transient compensation outage without deleting the side effect on failure.
func (s *Service) sagaUndo(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	branch := strings.ToLower(strings.TrimSpace(r.Header.Get(SagaBranchHeader)))
	if branch == "" {
		branch = strings.ToLower(strings.TrimSpace(r.Header.Get(flowclient.HeaderTransactionBranch)))
	}
	if branch == "" {
		branch = strings.ToLower(strings.TrimSpace(jsonField(body, "saga_branch")))
	}
	st, ok := sagaStepFor(branch)
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"status": "unknown_saga_step", "saga_branch": branch,
		})
		return
	}
	taskID := r.Header.Get(flowclient.HeaderTaskID)
	attempt := 1
	if n, err := strconv.Atoi(strings.TrimSpace(r.Header.Get(SagaUndoAttemptHeader))); err == nil && n > 0 {
		attempt = n
	}
	failTimes := 2
	if n, ok := jsonIntFieldPresent(body, SagaUndoFailTimesField); ok && n >= 0 {
		failTimes = n
	}
	if strings.EqualFold(strings.TrimSpace(jsonField(body, SagaUndoFailBranchField)), branch) && attempt <= failTimes {
		writeJSON(w, http.StatusServiceUnavailable, map[string]any{
			"service": sagaRole(branch), "status": "compensation_unavailable",
			"error":   "temporary compensation outage; workflow will retry",
			"attempt": attempt, "saga_branch": branch, "taskid": taskID,
		})
		return
	}
	key := taskID + "/" + branch
	s.sagaEffects.mu.Lock()
	wasApplied := s.sagaEffects.applied[key]
	delete(s.sagaEffects.applied, key)
	s.sagaEffects.mu.Unlock()
	writeJSON(w, http.StatusOK, map[string]any{
		"service": sagaRole(branch), "status": "compensated", "action": st.UndoAction,
		"was_applied": wasApplied, "saga_branch": branch,
		"order_id": jsonField(body, "order_id"), "taskid": taskID,
	})
}

// jsonIntFieldPresent reports whether a numeric (or numeric-string) field is
// present in a JSON body, so an explicit 0 is distinguishable from a default.
func jsonIntFieldPresent(body []byte, key string) (int, bool) {
	var obj map[string]json.RawMessage
	if json.Unmarshal(body, &obj) != nil {
		return 0, false
	}
	raw, ok := obj[key]
	if !ok {
		return 0, false
	}
	var n int
	if json.Unmarshal(raw, &n) == nil {
		return n, true
	}
	var s string
	if json.Unmarshal(raw, &s) == nil {
		if parsed, err := strconv.Atoi(strings.TrimSpace(s)); err == nil {
			return parsed, true
		}
	}
	return 0, false
}

// sagaTerminal is the sink for the two order outcome tags emitted by the
// workflow layer. A compensation_failed terminal is reported as HTTP 500 so
// Task Tracking shows the unrecovered transaction rather than a false success.
func (s *Service) sagaTerminal(outcome string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body := readBody(r)
		result := jsonField(body, "saga_result")
		code := http.StatusOK
		if result == "compensation_failed" {
			code = http.StatusInternalServerError
		}
		writeJSON(w, code, map[string]any{
			"service": "Order Service", "status": outcome,
			"order_id": jsonField(body, "order_id"),
			"taskid":   r.Header.Get(flowclient.HeaderTaskID),
			"result":   result,
		})
	}
}
