// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// subflowRequestBody mirrors the engine-owned /api/v1/*/request endpoints.
type subflowRequestBody struct {
	TaskID      string `json:"taskid"`
	Tag         string `json:"tag"`
	SubflowTag  string `json:"subflow_tag"`
	OutputTag   string `json:"output_tag"`
	Flow        string `json:"flow"`
	SubflowFlow string `json:"subflow_flow"`
	TimeoutMS   int    `json:"timeout_ms"`
}

// subflowRequest handles POST /api/v1/subflows/request. It starts an
// independent child workflow with its own history and activity queue, while
// the parent parks on a kind='subflow' activity task until the child closes.
func (s *HTTPServer) subflowRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, 256*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body: " + err.Error()})
		return
	}
	var req subflowRequestBody
	_ = json.Unmarshal(data, &req)
	parentID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	if parentID == "" {
		parentID = strings.TrimSpace(req.TaskID)
	}
	if parentID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid is required"})
		return
	}
	tag := ""
	for _, candidate := range []string{
		r.Header.Get("x-sigilflow-tag"), r.URL.Query().Get("tag"),
		req.SubflowTag, req.Tag, req.OutputTag,
	} {
		if candidate = strings.TrimSpace(candidate); candidate != "" {
			tag = candidate
			break
		}
	}
	if tag == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "incoming tag is required"})
		return
	}
	g := s.workflow.GraphForWorkflow(r.Context(), parentID)
	headers := firstHeaders(r.Header)
	flowID := flowIDFor(string(data), tag, g)
	edge := g.EdgeForTag(tag, flowID, headers, string(data))
	if edge == nil {
		edge = g.EdgeForTag(tag, "", headers, string(data))
	}
	if edge == nil || edge.ToNode == nil || edge.ToNode.NodeType() != "subflow" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tag " + tag + " does not enter a subflow node"})
		return
	}
	node := edge.ToNode
	childFlow := strings.TrimSpace(req.SubflowFlow)
	if childFlow == "" {
		childFlow = nodeSubflowFlow(node)
	}
	if childFlow == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "subflow node must declare subflowFlow in config"})
		return
	}
	parentExec, _ := s.workflow.pg.GetExecution(r.Context(), parentID)
	payload := s.workflow.effectiveBody(r.Context(), parentID, string(data))
	childFlowID := resolveFlowID(childFlow, g)
	childID := subflowChildID(parentID, node.ID)
	now := time.Now().UTC()
	child := &pgstore.WorkflowExecution{
		WorkflowID:       childID,
		RunID:            "1",
		FlowID:           childFlowID,
		FlowType:         flowTypeName(childFlowID),
		Status:           "running",
		CurrentTag:       childFlow,
		Input:            json.RawMessage(payload),
		Result:           json.RawMessage("{}"),
		State:            json.RawMessage(payload),
		ParentWorkflowID: parentID,
		ParentNode:       node.ID,
		ParentRunID:      "1",
	}
	if parentExec != nil {
		child.TenantID = parentExec.TenantID
		child.BusinessKey = parentExec.BusinessKey
		child.Region = parentExec.Region
	}
	applyVisibilityAttributes(child, payload)
	s.workflow.ensureExecution(r.Context(), child)
	_, _ = s.workflow.pg.AppendHistory(r.Context(), &pgstore.HistoryEvent{
		WorkflowID: parentID,
		EventID:    "subflow:" + node.ID + ":started",
		EventType:  pgstore.EventChildWorkflowStarted,
		Tag:        tag,
		EdgeID:     edge.ID,
		NodeID:     node.ID,
		Attributes: mustJSON(map[string]any{"child_workflow_id": childID, "flow_id": childFlow}),
		OccurredAt: now,
	})
	timeoutMS := edge.TimeoutMS
	if req.TimeoutMS > 0 {
		timeoutMS = req.TimeoutMS
	}
	if timeoutMS <= 0 {
		timeoutMS = 120000
	}
	subflowTaskID := "subflow:" + parentID + ":" + node.ID
	created, err := s.workflow.Enqueue(r.Context(), &pgstore.ActivityTask{
		TaskID:       subflowTaskID,
		WorkflowID:   parentID,
		RunID:        "1",
		Kind:         "subflow",
		Tag:          tag,
		EdgeID:       edge.ID,
		ToNode:       node.ID,
		DueAt:        now.Add(time.Duration(timeoutMS) * time.Millisecond),
		TimeoutMS:    timeoutMS,
		MaxAttempts:  1,
		Body:         payload,
		Headers:      map[string]string{"x-sigilflow-child-id": childID},
		ParentSpanID: r.Header.Get(flowclient.HeaderSpanID),
	})
	if err != nil {
		_ = s.workflow.Cancel(r.Context(), childID)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist subflow: " + err.Error()})
		return
	}
	_ = s.workflow.pg.RecordAudit(r.Context(), childID, child.TenantID, "engine", "child.started", map[string]any{
		"parent_workflow_id": parentID, "node": node.ID, "flow": childFlow, "created": created,
	})
	writeJSON(w, http.StatusOK, map[string]any{
		"status":             "started",
		"parent_workflow_id": parentID,
		"child_workflow_id":  childID,
		"subflow_task_id":    subflowTaskID,
		"flow":               childFlow,
		"node":               node.ID,
		"timeout_ms":         timeoutMS,
	})
}

// resolveFlowID maps a short flow name (info/saga/timer/batch/resilience) or
// an explicit catalog flow id onto the catalog's flow id.
func resolveFlowID(name string, g *CatalogGraphs) string {
	switch name {
	case "info":
		return "flow-manual"
	case "saga":
		return "flow-order-saga"
	case "timer":
		return "flow-timer"
	case "batch":
		return "flow-batch"
	case "resilience":
		return "flow-resilience"
	}
	if g != nil && g.FlowByID(name) != nil {
		return name
	}
	return name
}

func nodeSubflowFlow(node *GraphNode) string {
	if node == nil || len(node.Config) == 0 {
		return ""
	}
	var cfg struct {
		SubflowFlow string `json:"subflowFlow"`
		Flow        string `json:"flow"`
	}
	if err := json.Unmarshal(node.Config, &cfg); err != nil {
		return ""
	}
	if cfg.SubflowFlow != "" {
		return cfg.SubflowFlow
	}
	return cfg.Flow
}

func subflowChildID(parentID, nodeID string) string {
	safe := strings.Map(func(r rune) rune {
		if r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z' || r >= '0' && r <= '9' || r == '-' || r == '_' {
			return r
		}
		return '-'
	}, nodeID)
	return parentID + "-sub-" + safe
}

// processSubflows reconciles parent subflow tasks with their child executions.
// A child's independent history/retries stay entirely inside the child; only
// its terminal outcome propagates back to the parent.
func (e *WorkflowEngine) processSubflows(ctx context.Context) bool {
	if e == nil || e.pg == nil {
		return false
	}
	tasks, err := e.pg.ListPendingSubflowTasks(ctx, 50)
	if err != nil {
		log.Printf("workflow engine: list subflow tasks: %v", err)
		return false
	}
	for _, t := range tasks {
		childID := t.Headers["x-sigilflow-child-id"]
		if childID == "" {
			childID = subflowChildID(t.WorkflowID, t.ToNode)
		}
		child, err := e.pg.GetExecution(ctx, childID)
		if err != nil || child == nil {
			continue
		}
		switch child.Status {
		case "running":
			if time.Now().After(t.DueAt) {
				_ = e.Cancel(ctx, childID)
				_ = e.pg.SettleSubflowTask(ctx, t.TaskID, "failed", "child workflow timed out")
				_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
					WorkflowID: t.WorkflowID,
					EventID:    "subflow:" + t.TaskID + ":timed_out",
					EventType:  pgstore.EventChildWorkflowFailed,
					Tag:        t.Tag,
					NodeID:     t.ToNode,
					Attributes: mustJSON(map[string]any{"child_workflow_id": childID, "reason": "timeout"}),
				})
				e.failParentForChild(ctx, t.WorkflowID, "child workflow timed out: "+childID)
			}
		case "completed":
			if err := e.pg.SettleSubflowTask(ctx, t.TaskID, "completed", ""); err != nil {
				log.Printf("workflow engine: settle subflow %s: %v", t.TaskID, err)
				continue
			}
			_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
				WorkflowID: t.WorkflowID,
				EventID:    "subflow:" + t.TaskID + ":completed",
				EventType:  pgstore.EventChildWorkflowCompleted,
				Tag:        t.Tag,
				EdgeID:     t.EdgeID,
				NodeID:     t.ToNode,
				Attributes: mustJSON(map[string]any{"child_workflow_id": childID, "result": child.Result}),
			})
			parent := &pgstore.WorkflowExecution{
				WorkflowID: t.WorkflowID,
				Status:     "running",
				Result:     child.Result,
				State:      child.State,
			}
			if child.BusinessKey != "" {
				parent.BusinessKey = child.BusinessKey
			}
			if child.Region != "" {
				parent.Region = child.Region
			}
			_ = e.pg.UpdateExecution(ctx, parent)
			e.continueParentAfterSubflow(ctx, t, child)
			_ = e.pg.RecordAudit(ctx, childID, child.TenantID, "engine", "child.completed", map[string]any{
				"parent_workflow_id": t.WorkflowID,
			})
		default:
			reason := fmt.Sprintf("child workflow %s %s", childID, child.Status)
			if why := strings.TrimSpace(child.LastError); why != "" {
				reason += ": " + why
			}
			_ = e.pg.SettleSubflowTask(ctx, t.TaskID, "failed", reason)
			_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
				WorkflowID: t.WorkflowID,
				EventID:    "subflow:" + t.TaskID + ":" + child.Status,
				EventType:  pgstore.EventChildWorkflowFailed,
				Tag:        t.Tag,
				NodeID:     t.ToNode,
				Attributes: mustJSON(map[string]any{"child_workflow_id": childID, "status": child.Status}),
			})
			e.failParentForChild(ctx, t.WorkflowID, reason)
		}
	}
	return len(tasks) > 0
}

func (e *WorkflowEngine) failParentForChild(ctx context.Context, parentID, reason string) {
	_ = e.pg.UpdateExecution(ctx, &pgstore.WorkflowExecution{
		WorkflowID: parentID, Status: "failed", LastError: reason,
	})
	e.noteWorkflowOutcome(parentID, "failed", reason)
}

// continueParentAfterSubflow resolves the parent's outgoing edges from the
// subflow node and enqueues their next steps against the parent's pinned graph.
func (e *WorkflowEngine) continueParentAfterSubflow(ctx context.Context, t *pgstore.ActivityTask, child *pgstore.WorkflowExecution) {
	g := e.GraphForWorkflow(ctx, t.WorkflowID)
	if g == nil {
		return
	}
	fg := g.FlowForTag(t.Tag)
	if fg == nil {
		fg = g.FlowByID(child.FlowID)
	}
	if fg == nil || fg.ByFrom[t.ToNode] == nil {
		return
	}
	body := t.Body
	if len(child.State) > 0 && string(child.State) != "{}" {
		body = mergeInstanceState(t.Body, child.State)
	}
	for _, edge := range fg.ByFrom[t.ToNode] {
		if !edge.Enabled {
			continue
		}
		taskID := "subflow-next:" + t.WorkflowID + ":" + t.ToNode + ":" + edge.Tag
		headers := businessHeaders(t.Headers)
		_, _ = e.Enqueue(ctx, &pgstore.ActivityTask{
			TaskID:       taskID,
			WorkflowID:   t.WorkflowID,
			RunID:        "1",
			Kind:         "continuation",
			Tag:          edge.Tag,
			EdgeID:       edge.ID,
			ToNode:       edge.To,
			Body:         body,
			Headers:      headers,
			ParentSpanID: t.ParentSpanID,
		})
	}
}
