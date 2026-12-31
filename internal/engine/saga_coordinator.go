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

// Workflow-driven Saga coordination.
//
// The Order Service only starts the transaction by emitting the three forward
// tag routes. This decision step lives in the workflow engine (flow-engine): it
// reads the authoritative workflow history, and once all three forward
// activities have responded it records either confirm-order (all 2xx) or
// trigger-compensation (partial success) and enqueues the emission as one
// durable activity task in the unified queue. The compensation engine then
// persists the reverse undo steps and retries failed calls with backoff through
// the same the /output listener, so every workflow decision and retry is
// itself traced and visible in Task Tracking.
const (
	SagaCommitTag        = "confirm-order"
	SagaTriggerTag       = "trigger-compensation"
	SagaResultsField     = "saga_branch_results"
	SagaFailBranchField  = "saga_fail_branch"
	SagaResultField      = "saga_result"
	SagaCompensatedField = "saga_compensated_steps"
	SagaBranchHeader     = "x-saga-branch"
)

type sagaStepDef struct {
	Branch  string
	Tag     string
	UndoTag string
}

// Declaration order is also the compensation reverse order: coupon → payment → stock.
var sagaCoordinatorSteps = []sagaStepDef{
	{Branch: "stock", Tag: "reserve-stock", UndoTag: "release-stock"},
	{Branch: "payment", Tag: "charge-payment", UndoTag: "refund-payment"},
	{Branch: "coupon", Tag: "redeem-coupon", UndoTag: "restore-coupon"},
}

type sagaBranchResult struct {
	Status int    `json:"status"`
	Span   string `json:"span"`
	Failed bool   `json:"failed"`
}

// sagaEmitter sends tag routes through an the /output listener so the
// workflow's own decisions are traced like any other service call.
type sagaEmitter struct {
	outputURL string
	client    *http.Client
}

// DefaultEmitTimeout applies when a caller context carries no deadline.
const DefaultEmitTimeout = 15 * time.Second

func newSagaEmitter(outputURL string) *sagaEmitter {
	return &sagaEmitter{
		outputURL: strings.TrimRight(outputURL, "/"),
		client:    &http.Client{},
	}
}

// emitHTTPError carries the downstream HTTP status so the engine can classify
// the failure with the edge retry policy (4xx business rejection vs retryable).
type emitHTTPError struct {
	Tag    string
	Status int
	Body   string
}

func (e *emitHTTPError) Error() string {
	return fmt.Sprintf("tag %s downstream=%d: %s", e.Tag, e.Status, e.Body)
}

func (e *sagaEmitter) emit(ctx context.Context, taskID, tag, parentSpan string, body []byte, extra http.Header) (string, error) {
	span, _, err := e.emitStatus(ctx, taskID, tag, parentSpan, body, extra)
	return span, err
}

// emitStatus is like emit but also returns the downstream HTTP status, so a
// workflow decision that intentionally reports failure (compensation_failed)
// is not mistaken for a transport-level emission error.
func (e *sagaEmitter) emitStatus(ctx context.Context, taskID, tag, parentSpan string, body []byte, extra http.Header) (string, int, error) {
	span, status, _, err := e.emitResult(ctx, taskID, tag, parentSpan, body, extra)
	return span, status, err
}

// emitResult is the full form: it also returns the downstream response body
// (capped) so dynamic fan-out items can feed their results into the join.
func (e *sagaEmitter) emitResult(ctx context.Context, taskID, tag, parentSpan string, body []byte, extra http.Header) (string, int, string, error) {
	if e.outputURL == "" {
		return "", 0, "", fmt.Errorf("saga emitter has no output URL")
	}
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, DefaultEmitTimeout)
		defer cancel()
	}
	span := flowclient.NewID()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, e.outputURL+"/output/"+tag, bytes.NewReader(body))
	if err != nil {
		return "", 0, "", err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(flowclient.HeaderTaskID, taskID)
	req.Header.Set(flowclient.HeaderSpanID, span)
	if parentSpan != "" {
		req.Header.Set(flowclient.HeaderParentSpanID, parentSpan)
	}
	for k, vals := range extra {
		for _, v := range vals {
			req.Header.Add(k, v)
		}
	}
	// Idempotency-Key lets business endpoints dedupe attempts of the same
	// engine-owned step (retries and stale-claim recovery reuse it).
	if req.Header.Get("Idempotency-Key") == "" && taskID != "" {
		req.Header.Set("Idempotency-Key", taskID)
	}
	resp, err := e.client.Do(req)
	if err != nil {
		return span, 0, "", err
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 8192))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return span, resp.StatusCode, strings.TrimSpace(string(respBody)),
			&emitHTTPError{Tag: tag, Status: resp.StatusCode, Body: strings.TrimSpace(string(respBody))}
	}
	return span, resp.StatusCode, string(respBody), nil
}

// sagaDecisionStore is the slice of the durable store the coordinator needs.
// pgstore.Store implements it; tests use an in-memory equivalent.
type sagaDecisionStore interface {
	ListRunningExecutions(ctx context.Context, flowType string, limit int) ([]*pgstore.WorkflowExecution, error)
	ListHistory(ctx context.Context, workflowID string, limit int) ([]*pgstore.HistoryEvent, error)
	EnqueueActivity(ctx context.Context, task *pgstore.ActivityTask) (bool, error)
}

// SagaCoordinator evaluates workflow history and schedules one durable Saga
// decision activity per workflow. It owns no in-memory decision map: the
// deterministic activity id "saga:decision:<workflow-id>" in PostgreSQL is the
// idempotency guard, so restarts and duplicate scans cannot emit twice.
type SagaCoordinator struct {
	store    sagaDecisionStore
	workflow *WorkflowEngine
}

func newSagaCoordinator(store sagaDecisionStore, workflow *WorkflowEngine) *SagaCoordinator {
	return &SagaCoordinator{store: store, workflow: workflow}
}

// sagaDecisionPlan is the derived decision ready to be persisted as an
// activity task and a workflow history event.
type sagaDecisionPlan struct {
	Tag          string
	Body         []byte
	Headers      map[string]string
	ParentSpanID string
	DecidedAt    time.Time
}

// Scan derives decisions for running Saga executions from their append-only
// history. All three forward branch responses are required; the emitted
// confirm/trigger call becomes a retryable item in the unified activity queue.
func (c *SagaCoordinator) Scan(ctx context.Context) bool {
	if c == nil || c.store == nil {
		return false
	}
	execs, err := c.store.ListRunningExecutions(ctx, "saga", 200)
	if err != nil {
		log.Printf("workflow saga decision: list executions: %v", err)
		return false
	}
	active := false
	for _, ex := range execs {
		active = true
		events, err := c.store.ListHistory(ctx, ex.WorkflowID, 1000)
		if err != nil {
			log.Printf("workflow saga decision: history %s: %v", ex.WorkflowID, err)
			continue
		}
		plan, ok := planSagaDecision(events)
		if !ok {
			continue
		}
		task := &pgstore.ActivityTask{
			TaskID:       "saga:decision:" + ex.WorkflowID,
			WorkflowID:   ex.WorkflowID,
			RunID:        ex.RunID,
			Kind:         "saga",
			Tag:          plan.Tag,
			ParentSpanID: plan.ParentSpanID,
			Body:         string(plan.Body),
			Headers:      plan.Headers,
			MaxAttempts:  5,
			BackoffMS:    500,
		}
		if c.workflow != nil {
			created, err := c.workflow.Enqueue(ctx, task)
			if err != nil {
				log.Printf("workflow saga decision: enqueue %s: %v", ex.WorkflowID, err)
				continue
			}
			if !created {
				continue
			}
			c.workflow.recordDecisionEventAt(ctx, ex.WorkflowID, task.TaskID,
				pgstore.EventWorkflowDecision, plan.Tag, task.EdgeID, task.ToNode,
				"", plan.ParentSpanID, string(plan.Body), plan.Headers, plan.DecidedAt)
			continue
		}
		if _, err := c.store.EnqueueActivity(ctx, task); err != nil {
			log.Printf("workflow saga decision: enqueue %s: %v", ex.WorkflowID, err)
		}
	}
	return active
}

type sagaHistoryAttrs struct {
	HTTPStatus string            `json:"http_status"`
	Headers    map[string]string `json:"headers"`
	Body       string            `json:"body"`
}

type sagaBranchEvidence struct {
	responded   bool
	failed      bool
	status      int
	span        string
	parentSpan  string
	body        []byte
	respondedAt time.Time
}

// planSagaDecision folds one execution's history into a commit/compensate
// decision. It is pure so the decision table can be unit tested without a DB.
func planSagaDecision(events []*pgstore.HistoryEvent) (sagaDecisionPlan, bool) {
	byTag := make(map[string]int, len(sagaCoordinatorSteps))
	for i, def := range sagaCoordinatorSteps {
		byTag[def.Tag] = i
	}
	evidence := make([]sagaBranchEvidence, len(sagaCoordinatorSteps))
	var transactionID string
	for _, ev := range events {
		if ev == nil {
			continue
		}
		var attrs sagaHistoryAttrs
		if len(ev.Attributes) > 0 {
			_ = json.Unmarshal(ev.Attributes, &attrs)
		}
		if transactionID == "" {
			transactionID = headerValueFold(attrs.Headers, flowclient.HeaderTransactionID)
		}
		idx, ok := byTag[ev.Tag]
		if !ok {
			continue
		}
		evd := &evidence[idx]
		if len(evd.body) == 0 && attrs.Body != "" {
			evd.body = []byte(attrs.Body)
		}
		if evd.parentSpan == "" && ev.ParentSpanID != "" {
			evd.parentSpan = ev.ParentSpanID
		}
		if ev.EventType != pgstore.EventActivityTaskCompleted && ev.EventType != pgstore.EventActivityTaskFailed {
			continue
		}
		status, _ := strconv.Atoi(strings.TrimSpace(attrs.HTTPStatus))
		evd.responded = true
		evd.status = status
		evd.span = ev.SpanID
		evd.failed = ev.EventType == pgstore.EventActivityTaskFailed || status < 200 || status >= 300
		evd.respondedAt = ev.OccurredAt
	}

	results := make(map[string]sagaBranchResult, len(sagaCoordinatorSteps))
	allOK := true
	var baseBody []byte
	var parentSpan string
	var decidedAt time.Time
	for i, def := range sagaCoordinatorSteps {
		evd := evidence[i]
		if !evd.responded {
			return sagaDecisionPlan{}, false
		}
		if baseBody == nil && len(evd.body) > 0 {
			baseBody = evd.body
		}
		if parentSpan == "" {
			parentSpan = evd.parentSpan
		}
		if evd.respondedAt.After(decidedAt) {
			decidedAt = evd.respondedAt
		}
		results[def.Branch] = sagaBranchResult{Status: evd.status, Span: evd.span, Failed: evd.failed}
		if evd.failed {
			allOK = false
		}
	}
	if baseBody == nil {
		baseBody = []byte(`{}`)
	}
	if decidedAt.IsZero() {
		decidedAt = time.Now()
	}
	if allOK {
		body := flowclient.WithJSONFields(baseBody, map[string]any{
			SagaResultField: "order_confirmed",
			"message":       "order confirmed: stock reserved, payment authorized, coupon redeemed",
		})
		return sagaDecisionPlan{
			Tag:          SagaCommitTag,
			Body:         body,
			Headers:      headerMap(sagaTxHeaders(transactionID, flowclient.TxRoleCommit, "")),
			ParentSpanID: parentSpan,
			DecidedAt:    decidedAt,
		}, true
	}
	body := flowclient.WithJSONFields(baseBody, map[string]any{
		SagaResultField:  "compensation_triggered",
		SagaResultsField: results,
	})
	return sagaDecisionPlan{
		Tag:          SagaTriggerTag,
		Body:         body,
		Headers:      headerMap(sagaTxHeaders(transactionID, flowclient.TxRoleTrigger, "")),
		ParentSpanID: parentSpan,
		DecidedAt:    decidedAt,
	}, true
}

func headerValueFold(headers map[string]string, name string) string {
	for k, v := range headers {
		if strings.EqualFold(k, name) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

// sagaCompensate (POST /api/v1/saga/compensate) is implemented in
// compensation_engine.go: it persists the reverse undo steps, and the
// CompensationEngine drives retries and the terminal compensate-order tag.
