// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// decisionEventID is the deterministic history id of one inbound hop. It
// matches the event id used when the decision is applied, so a retried inbox
// item that already appended its history event cannot append it twice.
func decisionEventID(he flowagent.TraceEvent) string {
	if he.Phase == "response" {
		return he.SpanID + ":response:" + he.Tag
	}
	return he.SpanID + ":" + he.Phase + ":" + he.Tag
}

// ErrInvalidTraceEvent marks a malformed event that can never produce a valid
// workflow decision. The Kafka consumer must skip such a message instead of
// stalling the partition on a permanent validation failure.
var ErrInvalidTraceEvent = errors.New("trace event requires taskid, spanid and tag")

// EnqueueDecision durably records one inbound trace event in decision_inbox
// before the caller is allowed to acknowledge its Kafka offset or HTTP post.
// PG outages therefore delay acknowledgement rather than losing decisions.
func (e *WorkflowEngine) EnqueueDecision(ctx context.Context, he flowagent.TraceEvent) error {
	if e == nil || e.pg == nil {
		return fmt.Errorf("workflow engine not configured")
	}
	if he.TaskID == "" || he.SpanID == "" || he.Tag == "" {
		return fmt.Errorf("%w", ErrInvalidTraceEvent)
	}
	eventID := decisionEventID(he)
	payload, err := json.Marshal(he)
	if err != nil {
		return fmt.Errorf("marshal decision: %w", err)
	}
	_, err = e.pg.EnqueueDecision(ctx, he.TaskID+":"+eventID, he.TaskID, eventID, payload)
	if err == nil {
		e.Wake()
	}
	return err
}

// processDecisions applies durably queued trace events. Every failed decision
// stays in the inbox with capped exponential backoff until it succeeds or is
// dead-lettered, which is the Workflow Task retry guarantee of this engine.
func (e *WorkflowEngine) processDecisions(ctx context.Context) bool {
	decisions, err := e.pg.ClaimDueDecisions(ctx, e.owner, 50)
	if err != nil {
		log.Printf("workflow engine: claim decisions: %v", err)
		return false
	}
	for _, d := range decisions {
		started := time.Now()
		var he flowagent.TraceEvent
		if err := json.Unmarshal(d.Payload, &he); err != nil {
			log.Printf("workflow engine: malformed decision %s: %v", d.DecisionID, err)
			e.metrics.observeDecision(time.Since(started), false)
			_ = e.pg.CompleteDecision(ctx, d.DecisionID)
			continue
		}
		if err := e.applyTraceDecision(ctx, he); err != nil {
			log.Printf("workflow engine: decision %s failed (attempt %d): %v", d.DecisionID, d.Attempts, err)
			e.metrics.observeDecision(time.Since(started), true)
			if rerr := e.pg.RequeueDecision(ctx, d.DecisionID, err.Error(), 8000); rerr != nil {
				log.Printf("workflow engine: requeue decision %s: %v", d.DecisionID, rerr)
			}
			continue
		}
		if err := e.pg.CompleteDecision(ctx, d.DecisionID); err != nil {
			log.Printf("workflow engine: complete decision %s: %v", d.DecisionID, err)
		}
		e.metrics.observeDecision(time.Since(started), false)
	}
	return len(decisions) > 0
}

// GraphForWorkflow returns the flowchart pinned to one execution. Running
// workflows keep their startup catalog snapshot even after catalog-k8s is
// hot-reloaded, so a topology change cannot redirect or stall in-flight runs.
// Legacy executions without a snapshot fall back to the current catalog.
func (e *WorkflowEngine) GraphForWorkflow(ctx context.Context, workflowID string) *CatalogGraphs {
	if e == nil || e.pg == nil || workflowID == "" {
		return e.Graphs()
	}
	exec, err := e.pg.GetExecution(ctx, workflowID)
	if err != nil || exec == nil || len(exec.GraphSnapshot) <= 2 || string(exec.GraphSnapshot) == "{}" {
		return e.Graphs()
	}
	return e.graphFromSnapshot(exec.GraphVersion, exec.GraphSnapshot)
}

func (e *WorkflowEngine) graphFromSnapshot(version int, snapshot json.RawMessage) *CatalogGraphs {
	if len(snapshot) == 0 {
		return e.Graphs()
	}
	key := string(snapshot)
	e.mu.RLock()
	cached := e.snapshotCache[key]
	e.mu.RUnlock()
	if cached != nil {
		return cached
	}
	parsed, err := ParseCatalogGraphs(snapshot)
	if err != nil || len(parsed.Flows) == 0 {
		log.Printf("workflow engine: parse pinned graph snapshot: %v", err)
		return e.Graphs()
	}
	if version > 0 {
		parsed.VersionID = version
	}
	parsed.Version = uint64(version)
	e.mu.Lock()
	if e.snapshotCache == nil {
		e.snapshotCache = map[string]*CatalogGraphs{}
	}
	// Bound the cache to the active working set; snapshots are re-parsed from
	// PostgreSQL on eviction, so no state is lost.
	if len(e.snapshotCache) >= 64 {
		e.snapshotCache = map[string]*CatalogGraphs{}
	}
	e.snapshotCache[key] = parsed
	e.mu.Unlock()
	return parsed
}

// processDispatches claims due outbox intents up to the replica's free worker
// slots and hands each one to its own goroutine, so a slow downstream never
// blocks Scan (decisions, timers, waits and cancel signals keep flowing) and
// up to DispatchConcurrency calls can be in flight at once. Completion writes
// are fenced on e.owner, so a lease reclaimed by another replica cannot be
// settled twice.
func (e *WorkflowEngine) processDispatches(ctx context.Context) bool {
	if e == nil || e.pg == nil {
		return false
	}
	free := cap(e.dispatchSlots) - len(e.dispatchSlots)
	if free <= 0 {
		return false
	}
	limit := free
	if limit > DispatchClaimBatch {
		limit = DispatchClaimBatch
	}
	dispatches, err := e.pg.ClaimDueDispatches(ctx, e.owner, limit)
	if err != nil {
		log.Printf("workflow engine: claim dispatches: %v", err)
		return false
	}
	for _, d := range dispatches {
		select {
		case e.dispatchSlots <- struct{}{}:
		case <-ctx.Done():
			return false
		}
		e.dispatchWG.Add(1)
		go func(d *pgstore.Dispatch) {
			defer e.dispatchWG.Done()
			defer func() {
				if r := recover(); r != nil {
					log.Printf("workflow engine: dispatch %s panic: %v", d.DispatchID, r)
				}
				<-e.dispatchSlots
			}()
			e.executeDispatch(ctx, d)
		}(d)
	}
	return len(dispatches) > 0
}

// WaitDispatches blocks until every in-flight dispatch of this replica has
// settled or ctx expires. Used by graceful shutdown and tests.
func (e *WorkflowEngine) WaitDispatches(ctx context.Context) error {
	if e == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		e.dispatchWG.Wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// executeDispatch performs one claimed dispatch: the single outbound
// /output/{tag} call plus the durable settlement (complete or requeue).
func (e *WorkflowEngine) executeDispatch(ctx context.Context, d *pgstore.Dispatch) {
	t := d.Task
	if t == nil {
		log.Printf("workflow engine: dispatch %s has no activity task %s", d.DispatchID, d.TaskID)
		_ = e.pg.CompleteDispatch(ctx, d.DispatchID, d.TaskID, e.owner, nil)
		return
	}
	decidedAt := time.Now()
	timeout := time.Duration(t.TimeoutMS) * time.Millisecond
	if timeout <= 0 {
		timeout = DefaultEmitTimeout
	}
	callHeaders := headerFromMap(t.Headers)
	// One business idempotency key per engine activity: retries of the same
	// step reuse it, while sibling fan-out items and consecutive steps do
	// not collapse into one business effect. The taskid lineage header
	// stays the workflow id passed below.
	if callHeaders.Get("Idempotency-Key") == "" && t.TaskID != "" {
		callHeaders.Set("Idempotency-Key", t.TaskID)
	}
	callCtx, cancel := context.WithTimeout(e.workflowContext(ctx, t.WorkflowID), timeout)
	e.registerWorkflowCancel(t.WorkflowID, cancel)
	effectiveBody := e.effectiveBody(ctx, t.WorkflowID, t.Body)
	callStarted := time.Now()
	span, httpStatus, respBody, err := e.emitter.emitResult(callCtx, t.WorkflowID, t.Tag, t.ParentSpanID,
		[]byte(effectiveBody), callHeaders)
	callElapsed := time.Since(callStarted)
	cancel()
	e.unregisterWorkflowCancel(t.WorkflowID, cancel)
	_ = httpStatus
	e.metrics.observeDispatch(callElapsed, err != nil)
	if err != nil {
		retryable := true
		if isTimeoutError(err) {
			e.recordActivityTimeout(ctx, t, timeout, err, decidedAt)
		} else {
			var he *emitHTTPError
			if errors.As(err, &he) {
				retryable = activityRetryPolicy(t).AllowsStatus(he.Status)
			}
		}
		log.Printf("workflow engine: activity %s (%s) attempt %d/%d failed (retryable=%v): %v",
			t.TaskID, t.Tag, t.Attempts, t.MaxAttempts, retryable, err)
		exhausted := !retryable || t.Attempts >= t.MaxAttempts
		status := "pending"
		if exhausted {
			status = "failed"
		}
		dueAt := time.Now().Add(pgstore.DispatchBackoff(t.Attempts, t.BackoffMS, t.MaxBackoffMS))
		if rerr := e.pg.RequeueDispatch(ctx, d.DispatchID, t.TaskID, e.owner, err.Error(), status, dueAt); rerr != nil {
			log.Printf("workflow engine: requeue dispatch %s: %v", d.DispatchID, rerr)
		}
		if exhausted {
			e.recordDecisionEventAt(ctx, t.WorkflowID, "activity:"+t.TaskID+":exhausted",
				pgstore.EventActivityTaskFailed, t.Tag, t.EdgeID, t.ToNode, span, t.ParentSpanID,
				effectiveBody, t.Headers, decidedAt)
			if t.Kind == "fanout" {
				e.recordFanoutItem(ctx, t, "failed", respBody, err.Error())
			}
		}
		return
	}
	var ev *pgstore.HistoryEvent
	if t.Kind != "saga" {
		// The saga decision itself is written when it is decided; the
		// emitted confirm/trigger hop is reported by the sidecar trace.
		eventType := pgstore.EventActivityTaskCompleted
		if t.Kind == "timer" {
			if t.Tag == TimerCancelledTag {
				eventType = pgstore.EventTimerCancelled
			} else {
				eventType = pgstore.EventTimerFired
			}
		}
		eventID := span + ":" + eventType + ":" + t.Tag
		if span == "" {
			eventID = fmt.Sprintf("%s:%s:%d", eventType, t.Tag, time.Now().UnixNano())
		}
		ev = &pgstore.HistoryEvent{
			WorkflowID:   t.WorkflowID,
			RunID:        t.RunID,
			EventID:      eventID,
			EventType:    eventType,
			Tag:          t.Tag,
			EdgeID:       t.EdgeID,
			NodeID:       t.ToNode,
			SpanID:       span,
			ParentSpanID: t.ParentSpanID,
			Attributes:   mustJSON(map[string]any{"headers": t.Headers, "body": effectiveBody}),
			OccurredAt:   decidedAt,
		}
	}
	if err := e.pg.CompleteDispatch(ctx, d.DispatchID, t.TaskID, e.owner, ev); err != nil {
		log.Printf("workflow engine: complete dispatch %s: %v", d.DispatchID, err)
		return
	}
	if t.Kind == "fanout" {
		e.recordFanoutItem(ctx, t, "done", respBody, "")
	}
}
