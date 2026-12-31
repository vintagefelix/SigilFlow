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
	"net"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// WorkflowEngine is the authoritative runtime (semantic alignment
// with Temporal while keeping SigilFlow's zero-intrusion HTTP contract).
//
// Business services never import an SDK and never write workflow/activity
// code: they keep exposing HTTP endpoints and calling /output/{tag}. The
// flow-agent proxy reports every hop to this engine, which appends it to the
// PostgreSQL event history, resolves the catalog flowchart edge, and drives
// every engine-owned decision (retries, timers, Saga/compensation, signals)
// through one unified activity-task queue and the /output/{tag}.
const (
	WorkflowPollInterval = 250 * time.Millisecond
	// When the authoritative queues are empty for WorkflowIdleAfterScans
	// consecutive ticks, the loop relaxes to this cadence. Incoming trace
	// events, launches and cancels call Wake() to go back to 250ms at once;
	// only due timers, waits and schedules inherit the slightly coarser idle
	// latency.
	WorkflowIdlePollInterval   = 1500 * time.Millisecond
	WorkflowIdleAfterScans     = 4
	WorkflowStaleCheckInterval = 5 * time.Second
	WorkflowStaleAfter         = 60 * time.Second

	// HistoryRetention is how long closed executions stay queryable before
	// the maintenance sweep archives (optional) and deletes them.
	HistoryRetention = 7 * 24 * time.Hour
	// MaxHistoryEvents is the threshold that triggers history continuation
	// (snapshot + truncation of old hop events) for long-running flows.
	MaxHistoryEvents      = 2000
	MaintenanceInterval   = time.Minute
	ScheduleLease         = 30 * time.Second
	ScheduleLaunchTimeout = 10 * time.Second

	// DispatchConcurrency bounds how many outbound /output/{tag} calls one
	// engine replica keeps in flight at the same time. Scan no longer blocks
	// on a slow downstream, so a single stalling service cannot stall
	// decisions, timers or cancel propagation for every other workflow.
	DispatchConcurrency = 8
	// DispatchClaimBatch caps how many dispatches one claim round asks for.
	DispatchClaimBatch = 50
)

type WorkflowEngine struct {
	pg            *pgstore.Store
	server        *HTTPServer
	catalogClient *configcenter.Client
	emitter       *sagaEmitter
	sagaCoord     *SagaCoordinator
	compEngine    *CompensationEngine
	owner              string
	pollInterval       time.Duration
	idleInterval       time.Duration
	staleCheckInterval time.Duration
	staleAfter         time.Duration
	retention          time.Duration
	archiveDir    string
	maxHistory    int
	metrics       *OpsMetrics

	mu            sync.RWMutex
	graphs        *CatalogGraphs
	snapshotCache map[string]*CatalogGraphs

	cancelMu      sync.Mutex
	cancelRoots   map[string]context.Context
	cancelActives map[string]context.CancelFunc
	cancelCalls   map[string]map[uintptr]context.CancelFunc
	cancelSeen    map[string]time.Time

	dispatchSlots chan struct{}
	dispatchWG    sync.WaitGroup
	wakeCh        chan struct{}
}

// Wake nudges the unified engine back onto its fast 250ms polling cadence.
// Calls are non-blocking and coalesced so hot paths never wait on the loop.
func (e *WorkflowEngine) Wake() {
	if e == nil || e.wakeCh == nil {
		return
	}
	select {
	case e.wakeCh <- struct{}{}:
	default:
	}
}

// NewWorkflowEngine builds the central workflow engine. When catalogClient is
// set, the flowchart is hot-reloaded from Nacos catalog-k8s; otherwise it is
// parsed from the seed passed in (used by tests).
func NewWorkflowEngine(pg *pgstore.Store, server *HTTPServer, catalogClient *configcenter.Client, outputURL string, seed []byte) *WorkflowEngine {
	owner, err := os.Hostname()
	if err != nil || owner == "" {
		owner = flowclient.NewID()
	}
	e := &WorkflowEngine{
		pg:            pg,
		server:        server,
		catalogClient: catalogClient,
		emitter:       newSagaEmitter(outputURL),
		owner:              owner,
		pollInterval:       WorkflowPollInterval,
		idleInterval:       WorkflowIdlePollInterval,
		staleCheckInterval: WorkflowStaleCheckInterval,
		staleAfter:         WorkflowStaleAfter,
		retention:          HistoryRetention,
		maxHistory:         MaxHistoryEvents,
		metrics:            newOpsMetrics(),
		dispatchSlots:      make(chan struct{}, DispatchConcurrency),
		wakeCh:             make(chan struct{}, 1),
	}
	if server != nil {
		if server.pg != nil {
			e.sagaCoord = newSagaCoordinator(pg, e)
			if server.compensations != nil {
				e.compEngine = newCompensationEngine(server.compensations, outputURL)
				e.compEngine.workflow = e
			}
		}
	}
	if len(seed) > 0 {
		if g, err := ParseCatalogGraphs(seed); err == nil {
			e.graphs = g
		}
	}
	return e
}

// ConfigureMaintenance sets the history retention policy: closed workflows
// older than retention are archived (when archiveDir is non-empty) and
// deleted; running histories larger than maxEvents are continued-as-new.
func (e *WorkflowEngine) ConfigureMaintenance(retention time.Duration, archiveDir string, maxEvents int) {
	if e == nil {
		return
	}
	if retention > 0 {
		e.retention = retention
	}
	e.archiveDir = strings.TrimSpace(archiveDir)
	if maxEvents > 0 {
		e.maxHistory = maxEvents
	}
}

// Graphs returns the current flowchart model, hot-reloading when catalog-k8s
// changes. New executions pin this catalog snapshot; in-flight executions
// continue against the snapshot recorded on workflow_executions.graph_snapshot.
func (e *WorkflowEngine) Graphs() *CatalogGraphs {
	if e == nil {
		return nil
	}
	e.mu.RLock()
	g := e.graphs
	c := e.catalogClient
	e.mu.RUnlock()
	if c != nil {
		entry := c.Entry()
		if entry != nil && len(entry.Data) > 0 {
			if g == nil || g.Version != entry.Version {
				if parsed, err := ParseCatalogGraphs(entry.Data); err == nil {
					parsed.Version = entry.Version
					e.mu.Lock()
					e.graphs = parsed
					e.mu.Unlock()
					return parsed
				}
			}
		}
	}
	return g
}

func flowIDFor(body, tag string, g *CatalogGraphs) string {
	var meta struct {
		Flow string `json:"flow"`
	}
	_ = json.Unmarshal([]byte(body), &meta)
	switch strings.ToLower(strings.TrimSpace(meta.Flow)) {
	case "saga", "order":
		return "flow-order-saga"
	case "timer":
		return "flow-timer"
	case "info", "":
		if g != nil {
			if fg := g.FlowForTag(tag); fg != nil {
				return fg.ID
			}
		}
		return "flow-manual"
	default:
		if g != nil {
			if fg := g.FlowForTag(tag); fg != nil {
				return fg.ID
			}
		}
		return "flow-manual"
	}
}

func runIDFromBody(body string) string {
	var meta struct {
		ReplayRun string `json:"replay_run"`
	}
	_ = json.Unmarshal([]byte(body), &meta)
	if meta.ReplayRun != "" {
		return meta.ReplayRun
	}
	return "1"
}

func (e *WorkflowEngine) ensureExecution(ctx context.Context, eid *pgstore.WorkflowExecution) {
	e.ensureExecutionAt(ctx, eid, time.Time{})
}

// ensureExecutionAt records the WorkflowExecutionStarted event stamped with
// the time the triggering hop/decision actually happened, so history sorted by
// occurred_at always opens with the start event. It pins the active catalog
// snapshot on new executions so later flowchart edits cannot alter them.
func (e *WorkflowEngine) ensureExecutionAt(ctx context.Context, eid *pgstore.WorkflowExecution, occurredAt time.Time) {
	if e == nil || e.pg == nil || eid == nil || eid.WorkflowID == "" {
		return
	}
	g := e.GraphForWorkflow(ctx, eid.WorkflowID)
	if eid.GraphVersion == 0 && len(eid.GraphSnapshot) == 0 && g != nil {
		eid.GraphVersion = g.VersionID
		eid.GraphSnapshot = g.Snapshot
	}
	if eid.DeadlineAt == nil {
		if g != nil {
			if fg := g.FlowByID(eid.FlowID); fg != nil && fg.TimeoutMS > 0 {
				deadline := time.Now().Add(time.Duration(fg.TimeoutMS) * time.Millisecond)
				eid.DeadlineAt = &deadline
			}
		}
	}
	if len(eid.State) == 0 {
		eid.State = json.RawMessage("{}")
	}
	if _, err := e.pg.StartWorkflow(ctx, eid); err != nil {
		log.Printf("workflow engine: start execution %s: %v", eid.WorkflowID, err)
	}
	e.noteWorkflowRunning(eid.WorkflowID)
	if _, err := e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: eid.WorkflowID,
		RunID:      eid.RunID,
		EventID:    "execution:started",
		EventType:  pgstore.EventExecutionStarted,
		Tag:        eid.CurrentTag,
		Attributes: mustJSON(map[string]any{"flow_id": eid.FlowID, "flow_type": eid.FlowType}),
		OccurredAt: occurredAt,
	}); err != nil {
		log.Printf("workflow engine: append start event %s: %v", eid.WorkflowID, err)
	}
}

// OnTraceEvent durably enqueues one inbound sidecar hop report. Callers must
// only acknowledge their Kafka offset or HTTP request after this returns nil.
func (e *WorkflowEngine) OnTraceEvent(ctx context.Context, he flowagent.TraceEvent) error {
	return e.EnqueueDecision(ctx, he)
}

// applyTraceDecision turns one persisted hop report into an immutable history
// event and the derived execution state. Every error is returned to the inbox
// loop so the decision is retried instead of silently dropped.
func (e *WorkflowEngine) applyTraceDecision(ctx context.Context, he flowagent.TraceEvent) error {
	if e == nil || e.pg == nil || he.TaskID == "" || he.SpanID == "" {
		return fmt.Errorf("trace event requires taskid and spanid")
	}
	g := e.GraphForWorkflow(ctx, he.TaskID)
	decisionBody := e.effectiveBody(ctx, he.TaskID, he.Body)
	flowID := flowIDFor(decisionBody, he.Tag, g)
	runID := runIDFromBody(decisionBody)
	edge := g.EdgeForTag(he.Tag, flowID, he.Headers, decisionBody)
	if edge == nil {
		edge = g.EdgeForTag(he.Tag, "", he.Headers, decisionBody)
	}
	nodeID := ""
	if edge != nil {
		nodeID = edge.To
	}
	eventID := decisionEventID(he)
	eventType := pgstore.EventActivityTaskScheduled
	if he.Phase == "response" {
		eventType = pgstore.EventActivityTaskCompleted
		if len(he.Status) == 0 || he.Status[0] != '2' {
			eventType = pgstore.EventActivityTaskFailed
		}
	}
	attrs := map[string]any{
		"phase":          he.Phase,
		"http_status":    he.Status,
		"method":         he.Method,
		"path":           he.Path,
		"target_path":    he.TargetPath,
		"source_service": he.SourceService,
		"target_service": he.TargetService,
		"pod":            he.Pod,
		"headers":        he.Headers,
	}
	if he.Body != "" {
		attrs["body"] = he.Body
	}
	ev := &pgstore.HistoryEvent{
		WorkflowID:   he.TaskID,
		RunID:        runID,
		EventID:      eventID,
		EventType:    eventType,
		Tag:          he.Tag,
		NodeID:       nodeID,
		SpanID:       he.SpanID,
		ParentSpanID: he.ParentSpanID,
		Attributes:   mustJSON(attrs),
	}
	if edge != nil {
		ev.EdgeID = edge.ID
	}
	if he.Phase == "response" {
		ev.ScheduledEventID = he.SpanID + ":request:" + he.Tag
	}
	occurred := he.Timestamp
	if occurred.IsZero() {
		occurred = time.Now()
	}
	ev.OccurredAt = occurred
	// Record the execution start before any hop event so that history always
	// opens with WorkflowExecutionStarted.
	exec := &pgstore.WorkflowExecution{
		WorkflowID:    he.TaskID,
		RunID:         runID,
		FlowID:        flowID,
		FlowType:      flowTypeName(flowID),
		Status:        "running",
		CurrentTag:    he.Tag,
		CurrentNode:   nodeID,
		Input:         json.RawMessage("{}"),
		Result:        e.nextResult(g, he.Tag, flowID, edge, decisionBody),
		GraphVersion:  g.VersionID,
		GraphSnapshot: g.Snapshot,
	}
	if he.Phase == "request" {
		exec.Input = json.RawMessage(decisionBody)
		applyVisibilityAttributes(exec, decisionBody)
	}
	e.ensureExecutionAt(ctx, exec, occurred)

	if _, err := e.pg.AppendHistory(ctx, ev); err != nil {
		return fmt.Errorf("append history %s: %w", eventID, err)
	}

	if he.Phase == "response" {
		ok := len(he.Status) > 0 && he.Status[0] == '2'
		if ok && edge != nil && isTerminalEdge(g, flowID, edge) {
			exec.Status = "completed"
			_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
				WorkflowID:   he.TaskID,
				RunID:        runID,
				EventID:      "execution:completed",
				EventType:    pgstore.EventWorkflowCompleted,
				Tag:          he.Tag,
				EdgeID:       edge.ID,
				NodeID:       edge.To,
				SpanID:       he.SpanID,
				ParentSpanID: he.ParentSpanID,
				OccurredAt:   occurred,
			})
		} else if !ok {
			var meta struct {
				SagaResult string `json:"saga_result"`
			}
			_ = json.Unmarshal([]byte(he.Body), &meta)
			if meta.SagaResult == "compensation_failed" {
				exec.Status = "in_doubt"
				exec.LastError = "saga compensation exhausted"
			}
		}
	}
	if err := e.pg.UpdateExecution(ctx, exec); err != nil {
		return fmt.Errorf("update execution %s: %w", he.TaskID, err)
	}
	if exec.Status != "" && exec.Status != "running" {
		e.noteWorkflowOutcome(he.TaskID, exec.Status, exec.LastError)
	}
	return nil
}

func flowTypeName(flowID string) string {
	switch flowID {
	case "flow-order-saga":
		return "saga"
	case "flow-timer":
		return "timer"
	case "flow-manual":
		return "info"
	case "flow-batch":
		return "batch"
	case "flow-resilience":
		return "resilience"
	default:
		return "info"
	}
}

func isTerminalEdge(g *CatalogGraphs, flowID string, edge *GraphEdge) bool {
	if edge == nil || edge.ToNode == nil || g == nil {
		return false
	}
	// A workflow-owned node with no drawn outgoing edge is not a terminal:
	// the engine itself decides the next timer/compensation tag from history.
	if IsWorkflowNode(edge.ToNode) {
		return false
	}
	if edge.ToNode.End {
		return true
	}
	// Only an explicit END node closes a workflow. A parallel forward branch
	// (for example reserve-stock) is a leaf without being the flow's end.
	return false
}

// nextResult publishes the graph-derived next expected tags so a query to
// the workflow center can answer "what does the flowchart say happens next".
func (e *WorkflowEngine) nextResult(g *CatalogGraphs, tag, flowID string, edge *GraphEdge, body string) json.RawMessage {
	out := map[string]any{"last_tag": tag}
	if edge != nil {
		out["last_edge"] = edge.ID
		out["last_node"] = edge.To
	}
	if g != nil {
		fg := g.FlowByID(flowID)
		if fg != nil {
			out["flow_graph"] = fg.ID
			if edge != nil {
				next := []string{}
				for _, ne := range fg.ByFrom[edge.To] {
					if ne.Enabled {
						next = append(next, ne.Tag)
					}
				}
				if len(next) > 0 {
					out["next_tags"] = next
				}
			}
		}
	}
	var meta struct {
		SagaResult string `json:"saga_result"`
	}
	_ = json.Unmarshal([]byte(body), &meta)
	if meta.SagaResult != "" {
		out["saga_result"] = meta.SagaResult
	}
	return mustJSON(out)
}

// RecordDecision appends one engine-owned decision (timer fired, Saga commit,
// compensation undo, signal, retry) to the authoritative history and schedules
// a unified activity task when emitTag is non-empty.
func (e *WorkflowEngine) RecordDecision(ctx context.Context, workflowID, eventType, tag, edgeID, nodeID, spanID, parentSpan, body string, headers map[string]string) {
	e.RecordDecisionAt(ctx, workflowID, eventType, tag, edgeID, nodeID, spanID, parentSpan, body, headers, time.Time{})
}

// RecordDecisionAt is RecordDecision with an explicit occurrence time, used
// when the decision is taken before a blocking emit call so the history keeps
// the decision ahead of the hop it triggers.
func (e *WorkflowEngine) RecordDecisionAt(ctx context.Context, workflowID, eventType, tag, edgeID, nodeID, spanID, parentSpan, body string, headers map[string]string, at time.Time) {
	if e == nil || e.pg == nil || workflowID == "" {
		return
	}
	eventID := spanID + ":" + eventType + ":" + tag
	if spanID == "" {
		eventID = fmt.Sprintf("%s:%s:%d", eventType, tag, time.Now().UnixNano())
	}
	e.recordDecisionEventAt(ctx, workflowID, eventID, eventType, tag, edgeID, nodeID, spanID, parentSpan, body, headers, at)
}

// recordDecisionEventAt appends one deterministic engine event. Callers that
// need idempotency (Saga decisions, timer starts) pass a stable eventID so a
// retried scan or duplicate Kafka event cannot append the fact twice.
func (e *WorkflowEngine) recordDecisionEventAt(ctx context.Context, workflowID, eventID, eventType, tag, edgeID, nodeID, spanID, parentSpan, body string, headers map[string]string, at time.Time) {
	if e == nil || e.pg == nil || workflowID == "" {
		return
	}
	g := e.GraphForWorkflow(ctx, workflowID)
	fg := g.FlowForTag(tag)
	if edge := g.EdgeForTag(tag, "", headers, body); edge != nil {
		edgeID = edge.ID
		nodeID = edge.To
		fg = g.FlowByID(flowIDFor(body, tag, g))
	}
	// Engine-initiated workflows (timer request, Saga decision) record their
	// first decision before any sidecar hop exists, so make sure the
	// WorkflowExecutionStarted event lands ahead of that decision.
	flowID := flowIDFor(body, tag, g)
	if fg != nil {
		flowID = fg.ID
	}
	now := at
	if now.IsZero() {
		now = time.Now()
	}
	exec := &pgstore.WorkflowExecution{
		WorkflowID:  workflowID,
		RunID:       "1",
		FlowID:      flowID,
		FlowType:    flowTypeName(flowID),
		Status:      "running",
		CurrentTag:  tag,
		CurrentNode: nodeID,
		Input:       json.RawMessage("{}"),
	}
	if strings.TrimSpace(body) != "" {
		exec.Input = json.RawMessage(body)
		applyVisibilityAttributes(exec, body)
	}
	e.ensureExecutionAt(ctx, exec, now)
	_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID:   workflowID,
		RunID:        "1",
		EventID:      eventID,
		EventType:    eventType,
		Tag:          tag,
		EdgeID:       edgeID,
		NodeID:       nodeID,
		SpanID:       spanID,
		ParentSpanID: parentSpan,
		Attributes:   mustJSON(map[string]any{"headers": headers, "body": body}),
		OccurredAt:   now,
	})
}

// Enqueue schedules one workflow-level activity in the unified queue. The
// task_id is deterministic so retries and duplicate Kafka deliveries never
// schedule two emissions. It reports whether a new row was inserted.
func (e *WorkflowEngine) Enqueue(ctx context.Context, task *pgstore.ActivityTask) (bool, error) {
	if e == nil || e.pg == nil || task == nil {
		return false, nil
	}
	if g := e.GraphForWorkflow(ctx, task.WorkflowID); g != nil {
		if edge := g.EdgeForTag(task.Tag, "", task.Headers, task.Body); edge != nil {
			if task.EdgeID == "" {
				task.EdgeID = edge.ID
			}
			if task.ToNode == "" {
				task.ToNode = edge.To
			}
			// The flowchart edge owns timeout/retry for this step. Explicit
			// values already set by a caller (for example timers) win when
			// the edge carries no policy.
			if task.TimeoutMS == 0 && edge.TimeoutMS > 0 {
				task.TimeoutMS = edge.TimeoutMS
			}
			if edge.Retry != nil {
				p := edge.ResolvedRetry()
				task.MaxAttempts = p.MaxAttempts
				task.BackoffMS = p.BackoffMS
				task.MaxBackoffMS = p.MaxBackoffMS
				task.RetryableStatus = joinStatusList(p.RetryableStatus)
				task.NonRetryableStatus = joinStatusList(p.NonRetryableStatus)
			}
		}
	}
	if task.TimeoutMS == 0 {
		task.TimeoutMS = 15000
	}
	created, err := e.pg.EnqueueActivity(ctx, task)
	if err != nil {
		log.Printf("workflow engine: enqueue %s: %v", task.TaskID, err)
	}
	if created {
		e.Wake()
	}
	return created, err
}

// Run is the single polling loop for the central workflow engine. It replaces
// the four independent tickers (node retry, saga coordinator, timer engine,
// compensation engine) with one authoritative engine that shares the PG
// history, flowchart and unified activity-task queue.
func (s *HTTPServer) RunWorkflowEngine(ctx context.Context) {
	if s.workflow == nil {
		log.Printf("workflow engine disabled: durable work log is not configured")
		return
	}
	e := s.workflow
	if e.pollInterval <= 0 {
		e.pollInterval = WorkflowPollInterval
	}
	if e.idleInterval <= e.pollInterval {
		e.idleInterval = WorkflowIdlePollInterval
	}
	if e.staleCheckInterval <= 0 {
		e.staleCheckInterval = WorkflowStaleCheckInterval
	}
	e.hydrateTrackerOutcomes(ctx)
	ticker := time.NewTicker(e.pollInterval)
	defer ticker.Stop()
	staleTicker := time.NewTicker(e.staleCheckInterval)
	defer staleTicker.Stop()
	// Retention, history continuation and archival walk many rows and write
	// archives to disk; keep them off the 250ms scan loop so a slow sweep can
	// never delay decisions, dispatches or timers.
	go func() {
		maintTicker := time.NewTicker(MaintenanceInterval)
		defer maintTicker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-maintTicker.C:
				e.maintenance(ctx)
			}
		}
	}()
	log.Printf("workflow engine started (flowchart-driven, unified activity queue, owner=%s)", e.owner)
	idle := false
	idleScans := 0
	for {
		select {
		case <-ctx.Done():
			return
		case <-e.wakeCh:
			if idle {
				idle = false
				ticker.Reset(e.pollInterval)
			}
			idleScans = 0
		case <-staleTicker.C:
			e.ResetStaleClaims(ctx)
		case <-ticker.C:
			if e.Scan(ctx) {
				if idle {
					idle = false
					ticker.Reset(e.pollInterval)
				}
				idleScans = 0
			} else if !idle {
				idleScans++
				if idleScans >= WorkflowIdleAfterScans {
					idle = true
					ticker.Reset(e.idleInterval)
				}
			}
		}
	}
}

// hydrateTrackerOutcomes mirrors terminal workflow executions into the
// tracker read model after a restart, so flows restored from the state
// snapshot report the durable outcome (retried edges completed, timed-out
// waits failed) instead of being re-derived from the raw trace alone.
func (e *WorkflowEngine) hydrateTrackerOutcomes(ctx context.Context) {
	if e == nil || e.pg == nil || e.server == nil || e.server.store == nil {
		return
	}
	execs, err := e.pg.ListExecutions(ctx, 500)
	if err != nil {
		log.Printf("workflow engine: hydrate tracker outcomes: %v", err)
		return
	}
	for _, ex := range execs {
		if ex == nil {
			continue
		}
		switch ex.Status {
		case "completed", "failed", "cancelled", "timed_out", "in_doubt":
			e.server.store.MarkWorkflowOutcome(ex.WorkflowID, ex.Status, ex.LastError)
		case "running":
			e.server.store.MarkWorkflowRunning(ex.WorkflowID)
		}
	}
}

// ResetStaleClaims recovers leases abandoned by dead workers on the slower
// recovery cadence. A 60s lease cannot become stale between two 250ms scans,
// so running these UPDATEs on every tick only burns idle PostgreSQL TPS.
func (e *WorkflowEngine) ResetStaleClaims(ctx context.Context) {
	if e == nil || e.pg == nil {
		return
	}
	if _, err := e.pg.ResetStaleActivityClaims(ctx, e.staleAfter); err != nil {
		log.Printf("workflow engine: reset stale activity claims: %v", err)
	}
	if _, err := e.pg.ResetStaleDispatchClaims(ctx, e.staleAfter); err != nil {
		log.Printf("workflow engine: reset stale dispatch claims: %v", err)
	}
	if _, err := e.pg.ResetStaleDecisionClaims(ctx, e.staleAfter); err != nil {
		log.Printf("workflow engine: reset stale decision claims: %v", err)
	}
	if e.compEngine != nil {
		e.compEngine.ResetStaleClaims(ctx)
	}
}

// Scan runs one tick of the unified engine. Every domain handler keeps its
// specialized state machine while scheduling and history stay centralized.
// It reports whether any authoritative queue had work, which lets the loop
// relax its cadence while idle without ever skipping a due item.
func (e *WorkflowEngine) Scan(ctx context.Context) bool {
	if e == nil || e.pg == nil {
		return false
	}
	_ = e.Graphs()
	active := false
	if e.processCancelSignals(ctx) {
		active = true
	}
	if e.processDecisions(ctx) {
		active = true
	}
	if e.processDispatches(ctx) {
		active = true
	}
	if e.processWaits(ctx) {
		active = true
	}
	if e.processSubflows(ctx) {
		active = true
	}
	if e.processWorkflowTimeouts(ctx) {
		active = true
	}
	if e.processSchedules(ctx) {
		active = true
	}
	if s := e.server; s != nil && s.nodeRetry != nil {
		s.nodeRetry.tick(ctx)
	}
	if e.sagaCoord != nil && e.sagaCoord.Scan(ctx) {
		active = true
	}
	if e.compEngine != nil && e.compEngine.scanDue(ctx) {
		active = true
	}
	return active
}

// recordActivityTimeout appends one deterministic ActivityTaskTimedOut event
// per failed attempt so a timeout is a first-class history fact, not just an
// error string.
func (e *WorkflowEngine) recordActivityTimeout(ctx context.Context, t *pgstore.ActivityTask, timeout time.Duration, err error, at time.Time) {
	eventID := fmt.Sprintf("activity:%s:timeout:%d", t.TaskID, t.Attempts)
	_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID:   t.WorkflowID,
		RunID:        t.RunID,
		EventID:      eventID,
		EventType:    pgstore.EventActivityTaskTimedOut,
		Tag:          t.Tag,
		EdgeID:       t.EdgeID,
		NodeID:       t.ToNode,
		ParentSpanID: t.ParentSpanID,
		Attributes: mustJSON(map[string]any{
			"task_id":    t.TaskID,
			"kind":       t.Kind,
			"attempt":    t.Attempts,
			"timeout_ms": timeout.Milliseconds(),
			"error":      err.Error(),
			// A timed-out attempt may have reached the downstream service;
			// retry reuses the same Idempotency-Key so business endpoints can
			// dedupe.
			"in_doubt": true,
		}),
		OccurredAt: at,
	})
}

func isTimeoutError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var ne net.Error
	return errors.As(err, &ne) && ne.Timeout()
}

// activityRetryPolicy reconstructs the edge retry policy stored on a task.
func activityRetryPolicy(t *pgstore.ActivityTask) RetryPolicy {
	p := RetryPolicy{MaxAttempts: t.MaxAttempts, BackoffMS: t.BackoffMS, MaxBackoffMS: t.MaxBackoffMS}
	if p.MaxBackoffMS < 1 {
		p.MaxBackoffMS = 8000
	}
	p.RetryableStatus = parseStatusList(t.RetryableStatus)
	p.NonRetryableStatus = parseStatusList(t.NonRetryableStatus)
	return p
}

func parseStatusList(raw string) []int {
	var out []int
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		var n int
		if _, err := fmt.Sscanf(part, "%d", &n); err == nil && n > 0 {
			out = append(out, n)
		}
	}
	return out
}

func joinStatusList(nums []int) string {
	if len(nums) == 0 {
		return ""
	}
	parts := make([]string, 0, len(nums))
	for _, n := range nums {
		parts = append(parts, fmt.Sprintf("%d", n))
	}
	return strings.Join(parts, ",")
}

// applyEdgePolicy copies timeout and retry configuration from the flowchart
// edge onto an outgoing activity task.
func applyEdgePolicy(task *pgstore.ActivityTask, edge *GraphEdge) {
	if task == nil || edge == nil {
		return
	}
	if edge.TimeoutMS > 0 {
		task.TimeoutMS = edge.TimeoutMS
	}
	p := edge.ResolvedRetry()
	if edge.Retry != nil {
		task.MaxAttempts = p.MaxAttempts
		task.BackoffMS = p.BackoffMS
		task.MaxBackoffMS = p.MaxBackoffMS
	}
	task.RetryableStatus = joinStatusList(p.RetryableStatus)
	task.NonRetryableStatus = joinStatusList(p.NonRetryableStatus)
}

func headerMap(h http.Header) map[string]string {
	out := make(map[string]string, len(h))
	for k, vals := range h {
		if len(vals) > 0 {
			out[k] = vals[0]
		}
	}
	return out
}

func headerFromMap(m map[string]string) http.Header {
	h := make(http.Header, len(m))
	for k, v := range m {
		if strings.EqualFold(k, flowclient.HeaderTaskID) ||
			strings.EqualFold(k, flowclient.HeaderSpanID) ||
			strings.EqualFold(k, flowclient.HeaderParentSpanID) ||
			strings.EqualFold(k, "Content-Type") {
			continue
		}
		h.Set(k, v)
	}
	return h
}

// Signal is the unified control entry for human approval, timer cancellation
// and manual retries. It appends a SignalReceived event to the history before
// taking action, so a signal can always be replayed from the event log.
func (e *WorkflowEngine) Signal(ctx context.Context, workflowID, name string, body []byte) error {
	if e == nil || e.pg == nil || workflowID == "" {
		return fmt.Errorf("workflow engine not configured")
	}
	eventID := fmt.Sprintf("signal:%s:%d", name, time.Now().UnixNano())
	_, err := e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: workflowID,
		EventType:  pgstore.EventSignalReceived,
		EventID:    eventID,
		Attributes: mustJSON(map[string]any{"signal": name, "body": string(body)}),
	})
	if err != nil {
		return err
	}
	switch name {
	case "cancel":
		return e.Cancel(ctx, workflowID)
	case "timer-cancel":
		_, _ = e.pg.CancelActivityTimer(ctx, "", workflowID)
		exec := &pgstore.WorkflowExecution{WorkflowID: workflowID, Status: "running"}
		return e.pg.UpdateExecution(ctx, exec)
	default:
		exec := &pgstore.WorkflowExecution{WorkflowID: workflowID, Status: "running"}
		return e.pg.UpdateExecution(ctx, exec)
	}
}

// Cancel marks one workflow execution cancelled and cancels every pending
// unified activity task, durable timer and unfinished call.
func (e *WorkflowEngine) Cancel(ctx context.Context, workflowID string) error {
	return e.CancelWithReason(ctx, workflowID, "")
}

// CancelWithReason is the single durable cancellation path shared by
// POST /api/v1/flows/{taskid}/cancel and POST /api/v1/workflows/{id}/cancel.
// The operator's reason is stored as workflow_executions.last_error and
// mirrored into the tracker read model so both pages show why it stopped.
func (e *WorkflowEngine) CancelWithReason(ctx context.Context, workflowID, reason string) error {
	if e == nil || e.pg == nil || workflowID == "" {
		return fmt.Errorf("workflow engine not configured")
	}
	reason = strings.TrimSpace(reason)
	if reason == "" {
		reason = "cancelled by request"
	}
	exec, _ := e.pg.GetExecution(ctx, workflowID)
	tenantID := ""
	if exec != nil {
		tenantID = exec.TenantID
	}
	_, _ = e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
		WorkflowID: workflowID,
		EventID:    "execution:cancelled",
		EventType:  pgstore.EventWorkflowCancelled,
	})
	_ = e.pg.NoteCancelRequested(ctx, workflowID)
	e.Wake()
	e.abortWorkflowCalls(workflowID)
	_, _ = e.pg.CancelWorkflowActivities(ctx, workflowID)
	_, _ = e.pg.CancelWorkflowDispatches(ctx, workflowID)
	_, _ = e.pg.CancelTask(ctx, workflowID)
	_, _ = e.pg.CancelActivityTimer(ctx, "", workflowID)
	if err := e.pg.UpdateExecution(ctx, &pgstore.WorkflowExecution{
		WorkflowID: workflowID, Status: "cancelled", LastError: reason,
	}); err != nil {
		return err
	}
	// Cancel propagation: child workflows own independent histories and
	// activities, so an explicit cancellation must reach every descendant.
	children, _ := e.pg.ListChildren(ctx, workflowID)
	for _, child := range children {
		if child != nil && child.Status == "running" {
			_ = e.CancelWithReason(ctx, child.WorkflowID, reason)
		}
	}
	_ = e.pg.RecordAudit(ctx, workflowID, tenantID, "api", "workflow.cancel", map[string]any{
		"children": len(children), "reason": reason,
	})
	e.noteWorkflowOutcome(workflowID, "cancelled", reason)
	return nil
}

// noteWorkflowOutcome mirrors a terminal execution status into the tracker
// read model so the tracking page reports the durable outcome instead of
// re-deriving it from the raw hop trace (retried edges and timed-out waits
// would otherwise look failed or stale).
func (e *WorkflowEngine) noteWorkflowOutcome(workflowID, status string, reason ...string) {
	if e == nil || e.server == nil || e.server.store == nil || workflowID == "" {
		return
	}
	e.server.store.MarkWorkflowOutcome(workflowID, status, reason...)
}

// noteWorkflowRunning marks an active durable execution so the tracker does
// not treat intermediate retry attempts as a failed task.
func (e *WorkflowEngine) noteWorkflowRunning(workflowID string) {
	if e == nil || e.server == nil || e.server.store == nil || workflowID == "" {
		return
	}
	e.server.store.MarkWorkflowRunning(workflowID)
}

// Describe is the authoritative query answer: execution state, ordered
// history, pending activities and the flowchart-derived next tags.
func (e *WorkflowEngine) Describe(ctx context.Context, workflowID string) (map[string]any, error) {
	if e == nil || e.pg == nil {
		return nil, fmt.Errorf("workflow engine not configured")
	}
	exec, err := e.pg.GetExecution(ctx, workflowID)
	if err != nil {
		return nil, err
	}
	if exec == nil {
		return nil, fmt.Errorf("workflow %q not found", workflowID)
	}
	hist, err := e.pg.ListHistory(ctx, workflowID, 200)
	if err != nil {
		return nil, err
	}
	acts, err := e.pg.ListActivities(ctx, workflowID, 100)
	if err != nil {
		return nil, err
	}
	next := []string{}
	if g := e.graphFromSnapshot(exec.GraphVersion, exec.GraphSnapshot); g != nil {
		if fg := g.FlowByID(exec.FlowID); fg != nil {
			for _, edge := range fg.ByTag[exec.CurrentTag] {
				for _, ne := range fg.ByFrom[edge.To] {
					if ne.Enabled {
						next = append(next, ne.Tag)
					}
				}
			}
		}
	}
	fanouts, _ := e.pg.ListFanoutRuns(ctx, workflowID)
	if fanouts == nil {
		fanouts = []*pgstore.FanoutRun{}
	}
	return map[string]any{
		"execution":       exec,
		"history":         hist,
		"activities":      acts,
		"fanouts":         fanouts,
		"next_graph_tags": next,
		"flowchart":       exec.FlowID,
	}, nil
}

func mustJSON(v any) json.RawMessage {
	b, err := json.Marshal(v)
	if err != nil {
		return json.RawMessage("{}")
	}
	return b
}
