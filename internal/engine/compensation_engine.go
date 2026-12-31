// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"io"
	"log"
	"net/http"
	"os"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// Durable Saga compensation with retries.
//
// Once trigger-compensation arrives through flow-agent, the workflow persists one
// compensation_tasks row containing the undo steps in reverse order
// (coupon → payment → stock). A background scanner claims due rows with
// FOR UPDATE SKIP LOCKED, emits one undo tag per step via the /output, and
// retries a failed step with exponential backoff up to CompensationMaxAttempts.
// Only after every undo step has either succeeded or exhausted its retries does
// the scanner emit the terminal compensate-order tag. A flow-engine Pod restart
// therefore never silently drops a compensation, and Call Details show each
// failed attempt as its own traced span.
const (
	CompensationMaxAttempts    = 5
	CompensationRetryBaseDelay = 500 * time.Millisecond
	CompensationRetryMaxDelay  = 8 * time.Second
	CompensationPollInterval   = 250 * time.Millisecond
	CompensationStaleAfter     = 60 * time.Second

	SagaUndoAttemptHeader     = "x-saga-undo-attempt"
	SagaUndoMaxAttemptsHeader = "x-saga-undo-max-attempts"
)

var safeCompensationID = regexp.MustCompile(`[^A-Za-z0-9._-]+`)

// compensationStore is the durable queue used by the compensation engine.
// pgstore.Store implements it; tests use an in-memory equivalent.
type compensationStore interface {
	CreateCompensation(ctx context.Context, c *pgstore.CompensationTask) (bool, error)
	ClaimDueCompensations(ctx context.Context, owner string, limit int) ([]*pgstore.CompensationTask, error)
	AdvanceCompensation(ctx context.Context, id, owner string, steps []pgstore.CompensationStep, stepIndex int) error
	RequeueCompensation(ctx context.Context, id, owner string, steps []pgstore.CompensationStep, retryAfter time.Duration, lastError string) error
	CompleteCompensation(ctx context.Context, id, owner, status string) error
	ResetStaleCompensationClaims(ctx context.Context, olderThan time.Duration) (int64, error)
	ListCompensations(ctx context.Context, limit int) ([]*pgstore.CompensationTask, error)
}

// CompensationEngine drives durable undo retries and terminal emission.
type CompensationEngine struct {
	store        compensationStore
	workflow     *WorkflowEngine
	emitter      *sagaEmitter
	owner        string
	pollInterval time.Duration
	staleAfter   time.Duration
	retryBase    time.Duration
	retryMax     time.Duration
	maxAttempts  int
}

func newCompensationEngine(store compensationStore, outputURL string) *CompensationEngine {
	owner, err := os.Hostname()
	if err != nil || owner == "" {
		owner = flowclient.NewID()
	}
	return &CompensationEngine{
		store:        store,
		emitter:      newSagaEmitter(outputURL),
		owner:        owner,
		pollInterval: CompensationPollInterval,
		staleAfter:   CompensationStaleAfter,
		retryBase:    CompensationRetryBaseDelay,
		retryMax:     CompensationRetryMaxDelay,
		maxAttempts:  CompensationMaxAttempts,
	}
}

// RunCompensationEngine scans persisted compensation tasks until ctx is cancelled.
func (s *HTTPServer) RunCompensationEngine(ctx context.Context) {
	if s.compensations == nil {
		log.Printf("compensation engine disabled: durable work log is not configured")
		return
	}
	engine := newCompensationEngine(s.compensations, s.replay.OutputURL)
	ticker := time.NewTicker(engine.pollInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			engine.Scan(ctx)
		}
	}
}

// ResetStaleClaims recovers compensation tasks whose owner died between claim
// and settlement. Leases are 60s, so the unified engine calls this on its slow
// recovery ticker rather than on every 250ms decision tick.
func (e *CompensationEngine) ResetStaleClaims(ctx context.Context) {
	if e == nil || e.store == nil {
		return
	}
	if _, err := e.store.ResetStaleCompensationClaims(ctx, e.staleAfter); err != nil {
		log.Printf("compensation engine: reset stale claims: %v", err)
	}
}

// Scan recovers stale claims and processes every due compensation.
func (e *CompensationEngine) Scan(ctx context.Context) bool {
	e.ResetStaleClaims(ctx)
	return e.scanDue(ctx)
}

// scanDue claims and executes due compensations without touching stale leases.
func (e *CompensationEngine) scanDue(ctx context.Context) bool {
	if e == nil || e.store == nil {
		return false
	}
	tasks, err := e.store.ClaimDueCompensations(ctx, e.owner, 50)
	if err != nil {
		log.Printf("compensation engine: claim due compensations: %v", err)
		return false
	}
	for _, task := range tasks {
		if err := e.process(ctx, task); err != nil {
			log.Printf("compensation engine: %s failed: %v", task.CompensationID, err)
		}
	}
	return len(tasks) > 0
}

func (e *CompensationEngine) retryDelay(attempt int) time.Duration {
	if attempt < 1 {
		attempt = 1
	}
	d := e.retryBase
	for i := 1; i < attempt; i++ {
		d *= 2
		if d >= e.retryMax {
			return e.retryMax
		}
	}
	if d > e.retryMax {
		return e.retryMax
	}
	return d
}

func (e *CompensationEngine) process(ctx context.Context, task *pgstore.CompensationTask) error {
	steps := append([]pgstore.CompensationStep(nil), task.Steps...)
	if task.StepIndex < 0 || task.StepIndex > len(steps) {
		return e.store.CompleteCompensation(ctx, task.CompensationID, e.owner, "failed")
	}
	if task.StepIndex < len(steps) {
		// An exhausted undo step is never re-emitted: skip it so the remaining
		// independent undo steps still run and the terminal tag reports the
		// unrecovered step.
		if steps[task.StepIndex].Status == "failed" {
			return e.store.AdvanceCompensation(ctx, task.CompensationID, e.owner, steps, task.StepIndex+1)
		}
		return e.emitUndo(ctx, task, steps)
	}
	return e.emitTerminal(ctx, task, steps)
}

func (e *CompensationEngine) emitUndo(ctx context.Context, task *pgstore.CompensationTask, steps []pgstore.CompensationStep) error {
	step := steps[task.StepIndex]
	attempt := step.Attempts + 1
	maxAttempts := task.MaxAttempts
	if maxAttempts < 1 {
		maxAttempts = CompensationMaxAttempts
	}
	body := flowclient.WithJSONFields([]byte(task.Body), map[string]any{
		SagaResultField:             "compensating",
		"compensate_of":             step.CompensateOf,
		"saga_undo_step":            step.Branch,
		"workflow_action":           "reverse_compensation",
		"saga_compensation_attempt": attempt,
		"saga_compensation_max":     maxAttempts,
	})
	ch := compensationHeaders(task, step, attempt, maxAttempts)
	// The undo hop itself is recorded by the sidecar trace (one Scheduled /
	// Completed-or-Failed event pair per attempt). Recording a Scheduled event
	// here too would duplicate every compensation step in history.
	_, err := e.emitter.emit(ctx, task.TaskID, step.Tag, task.ParentSpanID, body, ch)
	if err != nil {
		step.Attempts = attempt
		step.LastError = err.Error()
		exhausted := step.Attempts >= maxAttempts
		if exhausted {
			step.Status = "failed"
		}
		steps[task.StepIndex] = step
		delay := e.retryDelay(attempt)
		if exhausted {
			// Release immediately so the next scan skips this step and emits
			// the terminal compensation_failed tag.
			delay = 100 * time.Millisecond
		}
		if rerr := e.store.RequeueCompensation(ctx, task.CompensationID, e.owner, steps, delay, err.Error()); rerr != nil {
			return rerr
		}
		if exhausted {
			log.Printf("workflow compensation %s (%s) exhausted %d attempts: %v",
				step.Branch, step.Tag, maxAttempts, err)
		} else {
			log.Printf("workflow compensation %s (%s) attempt %d/%d failed: %v (retry in %s)",
				step.Branch, step.Tag, attempt, maxAttempts, err, delay)
		}
		return nil
	}
	step.Status = "done"
	step.LastError = ""
	steps[task.StepIndex] = step
	return e.store.AdvanceCompensation(ctx, task.CompensationID, e.owner, steps, task.StepIndex+1)
}

func (e *CompensationEngine) emitTerminal(ctx context.Context, task *pgstore.CompensationTask, steps []pgstore.CompensationStep) error {
	compensated := make([]string, 0, len(steps))
	failed := make([]string, 0, len(steps))
	for _, st := range steps {
		switch st.Status {
		case "done":
			compensated = append(compensated, st.Tag)
		case "failed":
			compensated = append(compensated, st.Tag+"(failed)")
			failed = append(failed, st.Tag)
		}
	}
	status := "completed"
	sagaResult := "order_compensated"
	message := "order cancelled; workflow compensated succeeded steps in reverse order"
	if len(failed) > 0 {
		status = "failed"
		sagaResult = "compensation_failed"
		message = "order cancelled; workflow exhausted compensation retries for " + strings.Join(failed, ", ")
	}
	body := flowclient.WithJSONFields([]byte(task.Body), map[string]any{
		SagaResultField:      sagaResult,
		SagaCompensatedField: compensated,
		"saga_failed_steps":  failed,
		"message":            message,
	})
	h := sagaTxHeaders(task.TransactionID, flowclient.TxRoleRollback, "")
	if len(failed) > 0 {
		h.Set("x-saga-compensation-failed", "true")
	}
	if e.workflow != nil {
		e.workflow.RecordDecision(ctx, task.TaskID, pgstore.EventSignalReceived,
			CompensatedTag, "", "", "", task.ParentSpanID, string(body), headerMap(h))
	}
	_, httpStatus, err := e.emitter.emitStatus(ctx, task.TaskID, CompensatedTag, task.ParentSpanID, body, h)
	// When an undo step exhausted its retries, the terminal sink intentionally
	// returns 500 to mark the order as requiring manual intervention. Treat that
	// as a delivered terminal decision, not as a failed emission.
	if err != nil && (httpStatus == 0 || len(failed) == 0) {
		if rerr := e.store.RequeueCompensation(ctx, task.CompensationID, e.owner, steps, e.retryDelay(1), err.Error()); rerr != nil {
			return rerr
		}
		log.Printf("workflow saga terminal %s failed: %v (retrying)", task.TaskID, err)
		return nil
	}
	return e.store.CompleteCompensation(ctx, task.CompensationID, e.owner, status)
}

func compensationHeaders(task *pgstore.CompensationTask, step pgstore.CompensationStep, attempt, maxAttempts int) http.Header {
	h := traceHeaders(task.Headers)
	for k, vals := range sagaTxHeaders(task.TransactionID, flowclient.TxRoleCompensate, step.Branch) {
		h[k] = vals
	}
	h.Set(SagaBranchHeader, step.Branch)
	h.Set(SagaUndoAttemptHeader, strconv.Itoa(attempt))
	h.Set(SagaUndoMaxAttemptsHeader, strconv.Itoa(maxAttempts))
	return h
}

// traceHeaders forwards trace-relevant headers without duplicating the ones the
// emitter sets itself. the collector joins repeated header values with a comma, which
// would turn a duplicated taskid into a brand-new flow.
func traceHeaders(headers map[string]string) http.Header {
	out := make(http.Header, len(headers)+4)
	for k, v := range headers {
		if strings.EqualFold(k, flowclient.HeaderTaskID) ||
			strings.EqualFold(k, flowclient.HeaderSpanID) ||
			strings.EqualFold(k, flowclient.HeaderParentSpanID) ||
			strings.EqualFold(k, "Content-Type") {
			continue
		}
		out.Set(k, v)
	}
	return out
}

// sagaCompensate persists one durable compensation when trigger-compensation
// arrives through flow-agent. The undo tags and terminal tag are emitted by the
// CompensationEngine so a failed compensation call can be retried safely.
func (s *HTTPServer) sagaCompensate(w http.ResponseWriter, r *http.Request) {
	if s.compensations == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "durable compensation store is not configured",
		})
		return
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 1<<20))
	taskID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	parentSpan := r.Header.Get(flowclient.HeaderParentSpanID)
	txID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTransactionID))

	var envelope map[string]json.RawMessage
	if json.Unmarshal(body, &envelope) == nil {
		if v := strings.TrimSpace(string(envelope["taskid"])); taskID == "" {
			taskID = strings.Trim(v, `"`)
		}
		if v := strings.TrimSpace(string(envelope["transaction_id"])); txID == "" {
			txID = strings.Trim(v, `"`)
		}
	}
	if taskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid is required"})
		return
	}
	var results map[string]parsedSagaBranch
	if json.Unmarshal(body, &envelope) == nil {
		_ = json.Unmarshal(envelope[SagaResultsField], &results)
	}

	steps := make([]pgstore.CompensationStep, 0, len(sagaCoordinatorSteps))
	for i := len(sagaCoordinatorSteps) - 1; i >= 0; i-- {
		def := sagaCoordinatorSteps[i]
		res, ok := results[def.Branch]
		if !ok || res.Failed || res.Status < 200 || res.Status >= 300 {
			continue
		}
		steps = append(steps, pgstore.CompensationStep{
			Branch:       def.Branch,
			Tag:          def.UndoTag,
			Status:       "pending",
			CompensateOf: res.Span,
		})
	}
	headers := make(map[string]string, len(r.Header))
	for k, vals := range r.Header {
		if len(vals) > 0 {
			headers[k] = vals[0]
		}
	}
	compID := "cmp-" + safeCompensationID.ReplaceAllString(taskID, "-")
	created, err := s.compensations.CreateCompensation(r.Context(), &pgstore.CompensationTask{
		CompensationID: compID,
		TaskID:         taskID,
		TransactionID:  txID,
		ParentSpanID:   parentSpan,
		Steps:          steps,
		MaxAttempts:    CompensationMaxAttempts,
		Body:           string(body),
		Headers:        headers,
	})
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist compensation: " + err.Error()})
		return
	}
	tags := make([]string, 0, len(steps))
	for _, st := range steps {
		tags = append(tags, st.Tag)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":         "Workflow Engine",
		"status":          "compensation_scheduled",
		"taskid":          taskID,
		"transaction_id":  txID,
		"compensation_id": compID,
		"created":         created,
		"undo_steps":      tags,
		"max_attempts":    CompensationMaxAttempts,
	})
}

type parsedSagaBranch struct {
	Status int    `json:"status"`
	Span   string `json:"span"`
	Failed bool   `json:"failed"`
}

// listCompensations exposes the durable compensation queue for inspection.
func (s *HTTPServer) listCompensations(w http.ResponseWriter, r *http.Request) {
	if s.compensations == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": "durable compensation store is not configured"})
		return
	}
	tasks, err := s.compensations.ListCompensations(r.Context(), 100)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "list compensations: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"compensations": tasks})
}
