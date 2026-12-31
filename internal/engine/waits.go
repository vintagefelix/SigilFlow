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
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// Wait nodes (type: "wait") model a step whose completion comes from outside
// the request/response chain: an operator approval, a third-party webhook or a
// batch job. The step is persisted as activity_tasks kind='wait' with a
// deadline (and optional heartbeats). It is never emitted through flow-agent: the
// external actor completes or fails it through the completion API, and the
// engine then emits the wait node's outgoing edge tag through the same unified
// activity queue as every other transition. Expiry writes WaitTimedOut and
// fails the execution.
const (
	WaitRequestTag   = "wait-request"
	WaitHeaderTaskID = flowclient.HeaderTaskID
)

type waitRequestBody struct {
	TaskID             string `json:"taskid"`
	Tag                string `json:"tag"`
	WaitTag            string `json:"wait_tag"`
	OutputTag          string `json:"output_tag"`
	Flow               string `json:"flow"`
	WaitTimeoutMS      int    `json:"wait_timeout_ms"`
	HeartbeatTimeoutMS int    `json:"heartbeat_timeout_ms"`
}

// waitRequest handles POST /api/v1/waits/request. The incoming tag (from the
// x-sigilflow-tag header, the ?tag= query, or wait_tag / tag / output_tag in
// the body) resolves to the wait node through the catalog flowchart.
func (s *HTTPServer) waitRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body: " + err.Error()})
		return
	}
	var req waitRequestBody
	_ = json.Unmarshal(data, &req)
	taskID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	if taskID == "" {
		taskID = strings.TrimSpace(req.TaskID)
	}
	if taskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid is required"})
		return
	}
	tag := resolveWaitTag(r, req)
	g := s.workflow.Graphs()
	if tag == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "incoming tag is required (x-sigilflow-tag, ?tag=, wait_tag or output_tag)"})
		return
	}
	headers := firstHeaders(r.Header)
	flowID := flowIDFor(string(data), tag, g)
	edge := g.EdgeForTag(tag, flowID, headers, string(data))
	if edge == nil {
		edge = g.EdgeForTag(tag, "", headers, string(data))
	}
	if edge == nil || edge.ToNode == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no flowchart edge for tag " + tag})
		return
	}
	node := edge.ToNode
	if node.NodeType() != "wait" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tag " + tag + " does not enter a wait node"})
		return
	}
	cfg, _ := node.Wait()
	timeoutMS := cfg.TimeoutMS
	if edge.TimeoutMS > 0 {
		timeoutMS = edge.TimeoutMS
	}
	// An explicit per-run wait_timeout_ms lets a caller (for example Test
	// Launch) demo expiry without editing the flowchart node.
	if req.WaitTimeoutMS != 0 {
		if req.WaitTimeoutMS < 50 || req.WaitTimeoutMS > 600000 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "wait_timeout_ms must be between 50 and 600000"})
			return
		}
		timeoutMS = req.WaitTimeoutMS
	}
	spanID := strings.TrimSpace(r.Header.Get(flowclient.HeaderSpanID))
	parentSpan := strings.TrimSpace(r.Header.Get(flowclient.HeaderParentSpanID))
	if parentSpan == "" {
		parentSpan = spanID
	}
	waitTaskID := "wait:" + taskID + ":" + node.ID
	now := time.Now().UTC()
	task := &pgstore.ActivityTask{
		TaskID:       waitTaskID,
		WorkflowID:   taskID,
		RunID:        "1",
		Kind:         "wait",
		Tag:          tag,
		EdgeID:       edge.ID,
		ToNode:       node.ID,
		DueAt:        now.Add(time.Duration(timeoutMS) * time.Millisecond),
		ParentSpanID: parentSpan,
		Body:         string(data),
		Headers:      businessHeaders(headers),
		MaxAttempts:  1,
		TimeoutMS:    timeoutMS,
	}
	created, err := s.workflow.Enqueue(r.Context(), task)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist wait: " + err.Error()})
		return
	}
	if created {
		s.workflow.recordDecisionEventAt(r.Context(), taskID, waitTaskID+":started",
			pgstore.EventWaitStarted, tag, edge.ID, node.ID, spanID, parentSpan,
			string(data), headers, now)
		if req.HeartbeatTimeoutMS > 0 {
			_ = s.workflow.pg.SetWaitHeartbeatTimeout(r.Context(), taskID, waitTaskID, req.HeartbeatTimeoutMS)
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status":     "waiting",
		"wait_id":    waitTaskID,
		"taskid":     taskID,
		"node":       node.ID,
		"tag":        tag,
		"signal":     cfg.Signal,
		"timeout_ms": timeoutMS,
		"created":    created,
		"deadline":   now.Add(time.Duration(timeoutMS) * time.Millisecond).Format(time.RFC3339Nano),
	})
}

// resolveWaitTag finds the incoming tag that identifies the wait node. Demo
// services stamp the emitted tag into output_tag on every hop, so it is the
// last-resort fallback for flows that do not add a dedicated wait marker.
func resolveWaitTag(r *http.Request, req waitRequestBody) string {
	for _, tag := range []string{
		r.Header.Get("x-sigilflow-tag"),
		r.URL.Query().Get("tag"),
		req.WaitTag,
		req.Tag,
		req.OutputTag,
	} {
		if tag = strings.TrimSpace(tag); tag != "" {
			return tag
		}
	}
	return ""
}

// waitComplete handles POST /api/v1/workflows/{id}/activities/{taskId}/complete.
// It completes the pending wait and emits the wait node's outgoing edge with
// the completion body, which can also select among conditional outgoing edges.
func (s *HTTPServer) waitComplete(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	workflowID := r.PathValue("id")
	taskID := r.PathValue("taskId")
	data, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body: " + err.Error()})
		return
	}
	result := strings.TrimSpace(string(data))
	if result == "" {
		result = "{}"
	}
	if !json.Valid([]byte(result)) {
		result = string(mustJSON(map[string]any{"result": result}))
	}
	task, err := s.workflow.pg.CompleteActivityWait(r.Context(), workflowID, taskID, result)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if task == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending wait " + taskID + " for workflow " + workflowID})
		return
	}
	now := time.Now()
	_, _ = s.workflow.pg.AppendHistory(r.Context(), &pgstore.HistoryEvent{
		WorkflowID:   workflowID,
		RunID:        task.RunID,
		EventID:      task.TaskID + ":completed",
		EventType:    pgstore.EventWaitCompleted,
		Tag:          task.Tag,
		EdgeID:       task.EdgeID,
		NodeID:       task.ToNode,
		ParentSpanID: task.ParentSpanID,
		Attributes:   mustJSON(map[string]any{"wait_id": task.TaskID, "body": result}),
		OccurredAt:   now,
	})
	g := s.workflow.Graphs()
	var fg *FlowGraph
	if exec, _ := s.workflow.pg.GetExecution(r.Context(), workflowID); exec != nil {
		fg = g.FlowByID(exec.FlowID)
	}
	if fg == nil {
		fg = g.FlowForTag(task.Tag)
	}
	waitHeaders := headerFromMap(task.Headers)
	var next *GraphEdge
	if fg != nil {
		next = g.EdgeForNodeBody(fg, task.ToNode, task.Headers, result)
	}
	if next == nil {
		// No outgoing edge: the wait node is a terminal step.
		_, _ = s.workflow.pg.AppendHistory(r.Context(), &pgstore.HistoryEvent{
			WorkflowID: workflowID, RunID: task.RunID, EventID: "execution:completed",
			EventType: pgstore.EventWorkflowCompleted, Tag: task.Tag,
			NodeID: task.ToNode, OccurredAt: now,
		})
		if exec, _ := s.workflow.pg.GetExecution(r.Context(), workflowID); exec != nil {
			exec.Status = "completed"
			exec.Result = json.RawMessage(result)
			_ = s.workflow.pg.UpdateExecution(r.Context(), exec)
		}
		s.workflow.noteWorkflowOutcome(workflowID, "completed")
		writeJSON(w, http.StatusOK, map[string]any{"status": "wait_completed", "next_tag": "", "terminal": true})
		return
	}
	cont := &pgstore.ActivityTask{
		TaskID:       "wait-after:" + workflowID + ":" + task.ToNode,
		WorkflowID:   workflowID,
		RunID:        task.RunID,
		Kind:         "continuation",
		Tag:          next.Tag,
		EdgeID:       next.ID,
		ToNode:       next.To,
		DueAt:        now,
		ParentSpanID: task.ParentSpanID,
		Body:         result,
		Headers:      task.Headers,
		MaxAttempts:  5,
		BackoffMS:    500,
	}
	// Pass the original business headers to the emitted call; keep lineage
	// headers engine-owned.
	if len(waitHeaders) > 0 {
		cont.Headers = headerToMap(waitHeaders)
	}
	if _, err := s.workflow.Enqueue(r.Context(), cont); err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "enqueue continuation: " + err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"status": "wait_completed", "next_tag": next.Tag})
}

// waitFail handles POST /api/v1/workflows/{id}/activities/{taskId}/fail.
func (s *HTTPServer) waitFail(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	workflowID := r.PathValue("id")
	taskID := r.PathValue("taskId")
	var body struct {
		Error string `json:"error"`
	}
	data, _ := io.ReadAll(io.LimitReader(r.Body, 32*1024))
	_ = json.Unmarshal(data, &body)
	if strings.TrimSpace(body.Error) == "" {
		body.Error = "external wait failed"
	}
	task, err := s.workflow.pg.FailActivityWait(r.Context(), workflowID, taskID, body.Error)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if task == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending wait " + taskID + " for workflow " + workflowID})
		return
	}
	_, _ = s.workflow.pg.AppendHistory(r.Context(), &pgstore.HistoryEvent{
		WorkflowID: workflowID, RunID: task.RunID, EventID: task.TaskID + ":failed",
		EventType: pgstore.EventWaitFailed, Tag: task.Tag, EdgeID: task.EdgeID,
		NodeID: task.ToNode, ParentSpanID: task.ParentSpanID,
		Attributes: mustJSON(map[string]any{"wait_id": task.TaskID, "error": body.Error}),
		OccurredAt: time.Now(),
	})
	s.workflow.failExecution(r.Context(), workflowID, "wait failed: "+body.Error)
	writeJSON(w, http.StatusOK, map[string]any{"status": "wait_failed", "error": body.Error})
}

// waitHeartbeat handles POST /api/v1/workflows/{id}/activities/{taskId}/heartbeat.
func (s *HTTPServer) waitHeartbeat(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	if !s.requireWorkflowTenant(w, r, r.PathValue("id")) {
		return
	}
	workflowID := r.PathValue("id")
	taskID := r.PathValue("taskId")
	var body struct {
		TimeoutMS int             `json:"timeout_ms"`
		Details   json.RawMessage `json:"details"`
	}
	data, _ := io.ReadAll(io.LimitReader(r.Body, 16*1024))
	_ = json.Unmarshal(data, &body)
	if body.TimeoutMS <= 0 {
		body.TimeoutMS = 60000
	}
	task, err := s.workflow.pg.HeartbeatActivityWaitWithDetails(r.Context(), workflowID, taskID, body.TimeoutMS, body.Details)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if task == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending wait " + taskID + " for workflow " + workflowID})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "heartbeat", "wait_id": task.TaskID,
		"deadline": task.DueAt.Format(time.RFC3339Nano),
		"details":  task.HeartbeatDetails,
	})
}

// processWaits expires waits whose deadline passed (and no heartbeat extended
// them), recording WaitTimedOut and failing the execution.
func (e *WorkflowEngine) processWaits(ctx context.Context) bool {
	tasks, err := e.pg.ExpireDueWaitActivities(ctx, 50)
	if err != nil {
		log.Printf("workflow engine: expire waits: %v", err)
		return false
	}
	for _, t := range tasks {
		_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
			WorkflowID: t.WorkflowID, RunID: t.RunID, EventID: t.TaskID + ":timedout",
			EventType: pgstore.EventWaitTimedOut, Tag: t.Tag, EdgeID: t.EdgeID,
			NodeID: t.ToNode, ParentSpanID: t.ParentSpanID,
			Attributes: mustJSON(map[string]any{
				"wait_id": t.TaskID, "timeout_ms": t.TimeoutMS, "error": "wait timed out",
			}),
			OccurredAt: time.Now(),
		})
		e.failExecution(ctx, t.WorkflowID, "wait timed out: "+t.ToNode)
	}
	return len(tasks) > 0
}

// processWorkflowTimeouts enforces the flow-level timeoutMs from the
// flowchart: expired running executions get WorkflowExecutionTimedOut history
// and terminal status timed_out.
func (e *WorkflowEngine) processWorkflowTimeouts(ctx context.Context) bool {
	execs, err := e.pg.ListExpiredRunningExecutions(ctx, 50)
	if err != nil {
		log.Printf("workflow engine: list expired executions: %v", err)
		return false
	}
	for _, ex := range execs {
		now := time.Now()
		_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
			WorkflowID: ex.WorkflowID, RunID: ex.RunID, EventID: "execution:timed_out",
			EventType: pgstore.EventWorkflowTimedOut, Tag: ex.CurrentTag,
			NodeID: ex.CurrentNode, OccurredAt: now,
			Attributes: mustJSON(map[string]any{
				"flow_id": ex.FlowID, "deadline_at": ex.DeadlineAt, "reason": "workflow timeout exceeded",
			}),
		})
		_, _ = e.pg.CancelWorkflowActivities(ctx, ex.WorkflowID)
		_, _ = e.pg.CancelActivityTimer(ctx, "", ex.WorkflowID)
		ex.Status = "timed_out"
		ex.LastError = "workflow timeout exceeded"
		_ = e.pg.UpdateExecution(ctx, ex)
		e.noteWorkflowOutcome(ex.WorkflowID, "timed_out", "workflow timeout exceeded")
	}
	return len(execs) > 0
}

// failExecution moves a running execution to terminal failed.
func (e *WorkflowEngine) failExecution(ctx context.Context, workflowID, reason string) {
	exec, err := e.pg.GetExecution(ctx, workflowID)
	if err != nil || exec == nil {
		return
	}
	switch exec.Status {
	case "completed", "failed", "cancelled", "timed_out", "in_doubt":
		return
	}
	exec.Status = "failed"
	exec.LastError = reason
	if err := e.pg.UpdateExecution(ctx, exec); err != nil {
		log.Printf("workflow engine: fail execution %s: %v", workflowID, err)
	}
	e.noteWorkflowOutcome(workflowID, "failed", reason)
	_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: workflowID,
		RunID:      exec.RunID,
		EventID:    "execution:failed",
		EventType:  pgstore.EventWorkflowFailed,
		Tag:        exec.CurrentTag,
		NodeID:     exec.CurrentNode,
		Attributes: mustJSON(map[string]any{"error": reason}),
		OccurredAt: time.Now(),
	})
}

func firstHeaders(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vals := range h {
		if len(vals) > 0 {
			out[k] = vals[0]
		}
	}
	return out
}

// businessHeaders keeps business headers but drops lineage owned by the
// engine/flow-agent so emitting a continuation never injects a stale taskid.
func businessHeaders(headers map[string]string) map[string]string {
	out := make(map[string]string, len(headers))
	for k, v := range headers {
		if strings.EqualFold(k, flowclient.HeaderTaskID) ||
			strings.EqualFold(k, flowclient.HeaderSpanID) ||
			strings.EqualFold(k, flowclient.HeaderParentSpanID) ||
			strings.EqualFold(k, "Content-Type") ||
			strings.EqualFold(k, "Content-Length") ||
			strings.EqualFold(k, "Idempotency-Key") {
			continue
		}
		out[k] = v
	}
	return out
}

func headerToMap(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vals := range h {
		if len(vals) > 0 {
			out[k] = vals[0]
		}
	}
	return out
}
