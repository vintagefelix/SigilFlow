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
	"strconv"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// Dynamic fan-out (foreach) is a flowchart node type: an incoming edge tag
// enters the foreach node, the node's config extracts an array from the
// request body, and the engine expands it at runtime into N durable activity
// tasks (kind='fanout'), one per item, each emitted on the node's "each" edge.
// When every item reaches a terminal result the engine joins them: if the
// join policy allows it, the node's "after" edge is emitted once with the
// aggregated results; otherwise the execution fails. N is never drawn on the
// canvas: the node is a template, the run rows are the runtime instances.
const (
	FanoutRequestTag = "fanout-request"
	// ResilienceRequestTag is the entry tag of the Resilience Process; its
	// foreach node is entered with this tag instead of the Batch flow's
	// fanout-request, so the incoming tag resolves to the resilience graph.
	ResilienceRequestTag = "resilience-request"
)

type fanoutRequestBody struct {
	TaskID    string `json:"taskid"`
	Tag       string `json:"tag"`
	FanoutTag string `json:"fanout_tag"`
	Flow      string `json:"flow"`
}

// fanoutRequest handles POST /api/v1/fanout/request.
func (s *HTTPServer) fanoutRequest(w http.ResponseWriter, r *http.Request) {
	if !s.requireWorkflow(w) {
		return
	}
	data, err := io.ReadAll(io.LimitReader(r.Body, 512*1024))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "read body: " + err.Error()})
		return
	}
	var req fanoutRequestBody
	_ = json.Unmarshal(data, &req)
	taskID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	if taskID == "" {
		taskID = strings.TrimSpace(req.TaskID)
	}
	if taskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid is required"})
		return
	}
	tag := strings.TrimSpace(r.Header.Get("x-sigilflow-tag"))
	if tag == "" {
		tag = strings.TrimSpace(r.URL.Query().Get("tag"))
	}
	if tag == "" {
		tag = strings.TrimSpace(req.FanoutTag)
	}
	if tag == "" {
		tag = strings.TrimSpace(req.Tag)
	}
	if tag == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "incoming tag is required (x-sigilflow-tag, ?tag= or fanout_tag)"})
		return
	}
	headers := firstHeaders(r.Header)
	g := s.workflow.Graphs()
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
	cfg, ok := node.Foreach()
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "tag " + tag + " does not enter a foreach node"})
		return
	}
	fg := g.FlowByID(flowID)
	if fg == nil || fg.Nodes[node.ID] == nil {
		fg = g.FlowForTag(tag)
	}
	if fg == nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "flowchart not found for tag " + tag})
		return
	}
	eachEdge := fg.OutgoingRole(node.ID, "each")
	afterEdge := fg.OutgoingRole(node.ID, "after")
	if eachEdge == nil || afterEdge == nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "foreach node needs an 'each' edge and an 'after' edge",
		})
		return
	}
	items, err := extractItems(data, cfg.Items)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(items) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "foreach items is empty"})
		return
	}
	if len(items) > cfg.MaxItems {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": fmt.Sprintf("foreach has %d items, exceeds maxItems %d", len(items), cfg.MaxItems),
		})
		return
	}
	spanID := strings.TrimSpace(r.Header.Get(flowclient.HeaderSpanID))
	parentSpan := strings.TrimSpace(r.Header.Get(flowclient.HeaderParentSpanID))
	if parentSpan == "" {
		parentSpan = spanID
	}
	now := time.Now().UTC()
	fanoutID := "fanout:" + taskID + ":" + node.ID
	business := businessHeaders(headers)
	run := &pgstore.FanoutRun{
		FanoutID: fanoutID, WorkflowID: taskID, RunID: "1", FlowID: fg.ID,
		NodeID: node.ID, EachEdgeID: eachEdge.ID, EachTag: eachEdge.Tag,
		AfterEdgeID: afterEdge.ID, AfterTag: afterEdge.Tag, JoinMode: cfg.Join,
		Total: len(items), Body: string(data), Headers: business,
		ParentSpanID: parentSpan,
	}
	itemsRows := make([]pgstore.FanoutItem, 0, len(items))
	bodies := make([]string, 0, len(items))
	taskIDs := make([]string, 0, len(items))
	for i, item := range items {
		body := buildFanoutItemBody(data, item, fanoutID, i, len(items))
		itemTaskID := fmt.Sprintf("%s:%d", fanoutID, i)
		itemsRows = append(itemsRows, pgstore.FanoutItem{Index: i, TaskID: itemTaskID, Body: string(body)})
		bodies = append(bodies, string(body))
		taskIDs = append(taskIDs, itemTaskID)
	}
	created, err := s.workflow.pg.CreateFanoutRun(r.Context(), run, itemsRows)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "persist fanout: " + err.Error()})
		return
	}
	if !created {
		existing, _ := s.workflow.pg.GetFanoutRun(r.Context(), fanoutID)
		writeJSON(w, http.StatusOK, map[string]any{
			"status": "fanout_exists", "created": false, "fanout_id": fanoutID,
			"total": run.Total, "run": existing,
		})
		return
	}
	for i := range items {
		task := &pgstore.ActivityTask{
			TaskID:       taskIDs[i],
			WorkflowID:   taskID,
			RunID:        "1",
			Kind:         "fanout",
			Tag:          eachEdge.Tag,
			EdgeID:       eachEdge.ID,
			ToNode:       eachEdge.To,
			DueAt:        now,
			ParentSpanID: parentSpan,
			Body:         bodies[i],
			Headers:      business,
			MaxAttempts:  5,
			BackoffMS:    500,
		}
		applyEdgePolicy(task, eachEdge)
		if _, err := s.workflow.Enqueue(r.Context(), task); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "enqueue fanout item: " + err.Error()})
			return
		}
	}
	s.workflow.recordDecisionEventAt(r.Context(), taskID, fanoutID+":started",
		pgstore.EventFanoutStarted, tag, edge.ID, node.ID, spanID, parentSpan,
		string(data), headers, now)
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "fanout_started", "created": true, "fanout_id": fanoutID,
		"taskid": taskID, "node": node.ID, "total": len(items),
		"each_tag": eachEdge.Tag, "after_tag": afterEdge.Tag, "join": cfg.Join,
	})
}

// buildFanoutItemBody merges one runtime item into the original request body
// so downstream business services receive their usual fields plus the item
// payload and fanout metadata (fanout_id, fanout_index, fanout_total).
func buildFanoutItemBody(original []byte, item any, fanoutID string, index, total int) []byte {
	base := map[string]any{}
	if json.Unmarshal(original, &base) != nil {
		base = map[string]any{}
	}
	delete(base, "items")
	if obj, ok := item.(map[string]any); ok {
		for k, v := range obj {
			if k == "taskid" || k == "spanid" || k == "parent_spanid" {
				continue
			}
			base[k] = v
		}
	} else {
		base["item"] = item
	}
	base["fanout_id"] = fanoutID
	base["fanout_index"] = index
	base["fanout_total"] = total
	b, err := json.Marshal(base)
	if err != nil {
		return []byte("{}")
	}
	return b
}

// extractItems resolves a simple JSON path ("$.items", "items", "$.order.lines")
// against a JSON body and returns the array found there.
func extractItems(body []byte, path string) ([]any, error) {
	var root any
	if err := json.Unmarshal(body, &root); err != nil {
		return nil, fmt.Errorf("invalid JSON body: %w", err)
	}
	p := strings.TrimSpace(path)
	p = strings.TrimPrefix(p, "$")
	p = strings.TrimPrefix(p, ".")
	if p == "" {
		return nil, fmt.Errorf("foreach items path is empty")
	}
	cur := root
	for _, seg := range strings.Split(p, ".") {
		if seg == "" {
			continue
		}
		switch v := cur.(type) {
		case map[string]any:
			next, ok := v[seg]
			if !ok {
				return nil, fmt.Errorf("foreach items path %q: field %q not found", path, seg)
			}
			cur = next
		case []any:
			idx, err := strconv.Atoi(seg)
			if err != nil || idx < 0 || idx >= len(v) {
				return nil, fmt.Errorf("foreach items path %q: invalid index %q", path, seg)
			}
			cur = v[idx]
		default:
			return nil, fmt.Errorf("foreach items path %q: cannot descend into %q", path, seg)
		}
	}
	arr, ok := cur.([]any)
	if !ok {
		return nil, fmt.Errorf("foreach items path %q is not an array", path)
	}
	return arr, nil
}

// parseFanoutTaskID splits "fanout:<workflow>:<node>:<index>" into the run id
// and item index.
func parseFanoutTaskID(taskID string) (string, int, bool) {
	if !strings.HasPrefix(taskID, "fanout:") {
		return "", 0, false
	}
	idx := strings.LastIndex(taskID, ":")
	if idx <= len("fanout:") {
		return "", 0, false
	}
	n, err := strconv.Atoi(taskID[idx+1:])
	if err != nil || n < 0 {
		return "", 0, false
	}
	return taskID[:idx], n, true
}

// recordFanoutItem records one item's terminal outcome and, once every item is
// terminal, finalizes the run and emits either the after-join tag or fails the
// workflow. Recording is idempotent; FinalizeFanoutRun picks a single winner
// so the continuation is enqueued exactly once.
func (e *WorkflowEngine) recordFanoutItem(ctx context.Context, t *pgstore.ActivityTask, status, result, lastError string) {
	fanoutID, index, ok := parseFanoutTaskID(t.TaskID)
	if !ok {
		return
	}
	run, err := e.pg.RecordFanoutItem(ctx, fanoutID, index, status, truncateText(result, 4096), truncateText(lastError, 512))
	if err != nil {
		log.Printf("workflow engine: record fanout item %s: %v", t.TaskID, err)
		return
	}
	if run == nil || run.Status != "running" {
		return
	}
	if run.Completed+run.Failed < run.Total {
		return
	}
	succeeded := run.Failed == 0 || (run.JoinMode == "any" && run.Completed > 0)
	now := time.Now()
	if !succeeded {
		reason := fmt.Sprintf("fanout %s failed: %d/%d items failed", run.NodeID, run.Failed, run.Total)
		won, err := e.pg.FinalizeFanoutRun(ctx, fanoutID, "failed", "", reason)
		if err != nil || !won {
			return
		}
		_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
			WorkflowID: run.WorkflowID, RunID: run.RunID, EventID: fanoutID + ":failed",
			EventType: pgstore.EventFanoutFailed, Tag: run.EachTag, NodeID: run.NodeID,
			ParentSpanID: run.ParentSpanID,
			Attributes:   mustJSON(map[string]any{"fanout_id": fanoutID, "failed": run.Failed, "total": run.Total, "error": reason}),
			OccurredAt:   now,
		})
		e.failExecution(ctx, run.WorkflowID, reason)
		return
	}
	aggregated := aggregateFanout(run)
	won, err := e.pg.FinalizeFanoutRun(ctx, fanoutID, "completed", string(aggregated), "")
	if err != nil || !won {
		return
	}
	_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: run.WorkflowID, RunID: run.RunID, EventID: fanoutID + ":completed",
		EventType: pgstore.EventFanoutCompleted, Tag: run.AfterTag, EdgeID: run.AfterEdgeID,
		NodeID: run.NodeID, ParentSpanID: run.ParentSpanID,
		Attributes: mustJSON(map[string]any{
			"fanout_id": fanoutID, "completed": run.Completed, "failed": run.Failed,
			"total": run.Total, "join": run.JoinMode, "result": string(aggregated),
		}),
		OccurredAt: now,
	})
	if strings.TrimSpace(run.AfterTag) == "" {
		return
	}
	after := &pgstore.ActivityTask{
		TaskID:       "fanout-after:" + fanoutID,
		WorkflowID:   run.WorkflowID,
		RunID:        run.RunID,
		Kind:         "continuation",
		Tag:          run.AfterTag,
		EdgeID:       run.AfterEdgeID,
		DueAt:        now,
		ParentSpanID: run.ParentSpanID,
		Body:         string(aggregated),
		Headers:      run.Headers,
		MaxAttempts:  5,
		BackoffMS:    500,
	}
	if _, err := e.Enqueue(ctx, after); err != nil {
		log.Printf("workflow engine: enqueue fanout after %s: %v", fanoutID, err)
	}
}

// aggregateFanout builds the body emitted on the after edge: the runtime item
// count plus each item's status and response body.
func aggregateFanout(run *pgstore.FanoutRun) []byte {
	items := make([]map[string]any, 0, len(run.Items))
	for _, it := range run.Items {
		entry := map[string]any{
			"index":  it.Index,
			"status": it.Status,
		}
		if it.Result != "" {
			if json.Valid([]byte(it.Result)) {
				entry["result"] = json.RawMessage(it.Result)
			} else {
				entry["result"] = it.Result
			}
		}
		if it.LastError != "" {
			entry["error"] = it.LastError
		}
		items = append(items, entry)
	}
	out := map[string]any{
		"fanout_id": run.FanoutID,
		"node_id":   run.NodeID,
		"total":     run.Total,
		"completed": run.Completed,
		"failed":    run.Failed,
		"join":      run.JoinMode,
		"items":     items,
	}
	b, err := json.Marshal(out)
	if err != nil {
		return []byte("{}")
	}
	return b
}

func truncateText(s string, max int) string {
	if len(s) <= max {
		return s
	}
	return s[:max]
}
