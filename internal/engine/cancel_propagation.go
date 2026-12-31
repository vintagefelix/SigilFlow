// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"log"
	"reflect"
	"time"
)

// workflowContext returns a context that is cancelled immediately when
// Cancel() is called for workflowID, and derives from the engine's root ctx.
// Every in-flight /output/{tag} HTTP call uses it so cancellation propagates
// down to the flow-agent proxy and through context-aware business services.
func (e *WorkflowEngine) workflowContext(ctx context.Context, workflowID string) context.Context {
	if e == nil || workflowID == "" || ctx == nil {
		return ctx
	}
	e.cancelMu.Lock()
	defer e.cancelMu.Unlock()
	if e.cancelRoots == nil {
		e.cancelRoots = map[string]context.Context{}
	}
	if e.cancelActives == nil {
		e.cancelActives = map[string]context.CancelFunc{}
	}
	root, ok := e.cancelRoots[workflowID]
	if !ok {
		var cancel context.CancelFunc
		root, cancel = context.WithCancel(ctx)
		e.cancelRoots[workflowID] = root
		e.cancelActives[workflowID] = cancel
	}
	return root
}

// registerWorkflowCancel associates one in-flight HTTP call's cancel func with
// its workflow so Cancel can abort the request immediately.
func (e *WorkflowEngine) registerWorkflowCancel(workflowID string, cancel context.CancelFunc) {
	if e == nil || cancel == nil || workflowID == "" {
		return
	}
	e.cancelMu.Lock()
	defer e.cancelMu.Unlock()
	if e.cancelCalls == nil {
		e.cancelCalls = map[string]map[uintptr]context.CancelFunc{}
	}
	if e.cancelCalls[workflowID] == nil {
		e.cancelCalls[workflowID] = map[uintptr]context.CancelFunc{}
	}
	e.cancelCalls[workflowID][reflect.ValueOf(cancel).Pointer()] = cancel
}

func (e *WorkflowEngine) unregisterWorkflowCancel(workflowID string, cancel context.CancelFunc) {
	if e == nil || cancel == nil {
		return
	}
	e.cancelMu.Lock()
	defer e.cancelMu.Unlock()
	if calls := e.cancelCalls[workflowID]; calls != nil {
		delete(calls, reflect.ValueOf(cancel).Pointer())
		if len(calls) == 0 {
			delete(e.cancelCalls, workflowID)
		}
	}
}

// abortWorkflowCalls cancels every in-flight HTTP call for one workflow and
// releases its root context so a later re-run gets a fresh one.
func (e *WorkflowEngine) abortWorkflowCalls(workflowID string) {
	if e == nil {
		return
	}
	e.cancelMu.Lock()
	calls := e.cancelCalls[workflowID]
	delete(e.cancelCalls, workflowID)
	rootCancel := e.cancelActives[workflowID]
	delete(e.cancelActives, workflowID)
	delete(e.cancelRoots, workflowID)
	e.cancelMu.Unlock()
	for _, cancel := range calls {
		cancel()
	}
	if rootCancel != nil {
		rootCancel()
	}
}

// processCancelSignals propagates cancellations issued by another engine
// replica. The durable cancel_requested_at timestamp is the cross-replica
// signal; each replica aborts its own in-flight HTTP calls on its next scan.
func (e *WorkflowEngine) processCancelSignals(ctx context.Context) bool {
	if e == nil || e.pg == nil {
		return false
	}
	ids, err := e.pg.ListRecentCancelSignals(ctx, 10*time.Minute, 100)
	if err != nil {
		log.Printf("workflow engine: list cancel signals: %v", err)
		return false
	}
	e.cancelMu.Lock()
	if e.cancelSeen == nil {
		e.cancelSeen = map[string]time.Time{}
	}
	cutoff := time.Now().Add(-10 * time.Minute)
	for id, seen := range e.cancelSeen {
		if seen.Before(cutoff) {
			delete(e.cancelSeen, id)
		}
	}
	fresh := 0
	for _, id := range ids {
		if _, ok := e.cancelSeen[id]; !ok {
			e.cancelSeen[id] = time.Now()
			fresh++
		}
	}
	e.cancelMu.Unlock()
	e.metrics.addCancelSignals(fresh)
	for _, id := range ids {
		e.abortWorkflowCalls(id)
	}
	return fresh > 0
}
