// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

// LaunchFlows are the demo chains the listener can start. The Info
// Process uses info → infoInfo → fusion-suggestion → (wait for manual decision) →
// decision → fusion-info; the Saga Process runs the Saga transaction; the Timer
// Process schedules a delayed timer owned by the workflow engine
// and resumes at the downstream service when it fires. Only the Manual
// Process supports merging; Saga and Timer tasks always run solo.
var LaunchFlows = []string{"info", "saga", "timer", "batch", "resilience"}

// StopNode is one selectable early-stop point of the Test Launch page. Tag is
// the incoming tag that makes the target service terminate the task.
type StopNode struct {
	Tag   string `json:"tag"`
	Label string `json:"label"`
}

// FlowStopNodes lists the chain-specific stop points in emission order. The
// page fetches this map so the UI and launch validation cannot drift apart.
// LaunchDataProfiles are the allowed data_profile values on a launch request.
var LaunchDataProfiles = []string{"balanced", "precision", "realtime", "low-latency", "bulk"}

var FlowStopNodes = map[string][]StopNode{
	"info": {
		{Tag: "info", Label: "Info algorithm (/processInfo)"},
		{Tag: "infoInfo", Label: "Fusion (/processInfo)"},
		{Tag: "fusion-suggestion", Label: "Workflow Engine wait (manual decision)"},
		{Tag: "decision", Label: "Fusion decision (/fuseDecision)"},
		{Tag: "fusion-info", Label: "Fusion info fan-out (/publishInfo and /distributeInfo)"},
	},
	// The Saga demo has no manual stop points; branch failure is selected
	// with saga_fail_branch on the Test Launch page instead.
	"saga": {},
	// The Timer Process demonstrates delayed delivery and optional
	// cancellation; it has no manual stop points.
	"timer": {},
	// The Batch Process expands runtime items into a dynamic fan-out; it has
	// no manual stop points.
	"batch": {},
	// The Resilience Process fans out items whose steps exercise per-edge
	// timeout and retry policy; failure is selected with retry_mode instead.
	"resilience": {},
}

type launchRequest struct {
	RequestID      string `json:"request_id"`
	Flow           string `json:"flow"`
	Count          int    `json:"count"`
	StopTag        string `json:"stop_tag"`
	MergeCount     int    `json:"merge_count"`
	Priority       int    `json:"priority"`
	FailBranch     string `json:"saga_fail_branch"`
	UndoFailBranch string `json:"saga_undo_fail_branch"`
	UndoFailTimes  int    `json:"saga_undo_fail_times"`
	TimerDelayMS   int    `json:"timer_delay_ms"`
	TimerCancelMS  int    `json:"timer_cancel_ms"`
	WaitTimeoutMS  int    `json:"wait_timeout_ms"`
	BatchSize      int    `json:"batch_size"`
	RetryMode      string `json:"retry_mode"`
	DataProfile    string `json:"data_profile"`
	SelectorHint   string `json:"selector_hint"`
}

type launchResult struct {
	Index  int
	TaskID string
	Status int
	Error  string
}

const (
	// maxLaunchCount keeps a single test-launch request from exhausting the
	// listener or the engine. The UI validates the same limit.
	maxLaunchCount = 100
	// Task priority is carried in the business body so every hop and the
	// durable work log can see it. Lower number means higher priority.
	minTaskPriority     = 1
	maxTaskPriority     = 10
	defaultTaskPriority = 5
	// Timer defaults and bounds; the UI exposes the same limits.
	defaultTimerDelayMS = 2000
	minTimerDelayMS     = 50
	maxTimerDelayMS     = 600000
	// Manual wait timeout bounds (0 uses the flowchart node's timeoutMs).
	minWaitTimeoutMS = 50
	maxWaitTimeoutMS = 600000
	// Batch sample item bounds; the UI exposes the same limit.
	defaultBatchSize = 3
	maxBatchSize     = 20
	// Resilience sample failure scenarios.
	retryModeRecover = "recover"
	retryModeReject  = "reject"
	// Data profiles are the structured "analysis result" a Test Launch can
	// attach to the info raw data. The route's capability selector scores its
	// candidates against this feature; an empty profile means balanced.
	maxSelectorHintLen = 64
	// launchConcurrency bounds in-flight POSTs while still starting the whole
	// batch from one request. Each ingest fans out to 5-6 downstream calls,
	// each sync-persisting to PostgreSQL and Kafka; on a 4-CPU single-node demo
	// VM, 4 concurrent ingests (~24 in-flight calls) keeps kube-apiserver and
	// the engine responsive even for a 100-task batch.
	launchConcurrency = 4
)

// listenEndpoint is overridable so the same page works in a local process
// setup and in the Kubernetes demo.
func listenEndpoint() string {
	if v := strings.TrimSpace(os.Getenv("SIGILFLOW_LISTEN_URL")); v != "" {
		return v
	}
	return "http://listen-service.default.svc.cluster.local:8080/ingest"
}

type launchPlan struct {
	RequestID      string
	Flow           string
	Count          int
	StopTag        string
	StopReason     string
	Priority       int
	MergeCount     int
	MergeSet       map[int]bool
	Batch          string
	MergeKey       string
	FailBranch     string
	UndoFailBranch string
	UndoFailTimes  int
	TimerDelayMS   int
	TimerCancelMS  int
	WaitTimeoutMS  int
	BatchSize      int
	RetryMode      string
	DataProfile    string
	SelectorHint   string
	TenantID       string
}

// parseLaunchPlan validates one launch request and prepares its internal batch
// metadata. The batch key is generated here and is never exposed as a
// user-editable group.
func parseLaunchPlan(r *http.Request) (launchPlan, int, string) {
	var req launchRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		return launchPlan{}, http.StatusBadRequest, "invalid JSON body"
	}
	flow := strings.ToLower(strings.TrimSpace(req.Flow))
	valid := false
	for _, f := range LaunchFlows {
		if flow == f {
			valid = true
			break
		}
	}
	if !valid {
		return launchPlan{}, http.StatusBadRequest, "unsupported flow: " + req.Flow
	}
	stopTag := strings.TrimSpace(req.StopTag)
	stopReason := ""
	if stopTag != "" {
		allowed := false
		for _, node := range FlowStopNodes[flow] {
			if node.Tag == stopTag {
				allowed = true
				stopReason = node.Label
				break
			}
		}
		if !allowed {
			return launchPlan{}, http.StatusBadRequest, "unsupported stop tag for " + flow + ": " + stopTag
		}
	}
	count := req.Count
	if count < 1 || count > maxLaunchCount {
		return launchPlan{}, http.StatusBadRequest, fmt.Sprintf("count must be between 1 and %d", maxLaunchCount)
	}
	priority := req.Priority
	if priority == 0 {
		priority = defaultTaskPriority
	}
	if priority < minTaskPriority || priority > maxTaskPriority {
		return launchPlan{}, http.StatusBadRequest, fmt.Sprintf("priority must be between %d and %d", minTaskPriority, maxTaskPriority)
	}
	// merge_count decides how many tasks of this batch are randomly selected
	// to merge. 0 turns merging off: every task carries merge_solo=true and
	// skips the coalescer entirely. A value between 2 and count marks only
	// that many tasks with a shared merge key; the rest are marked solo so they
	// run as independent chains.
	mergeCount := req.MergeCount
	if mergeCount < 0 || mergeCount > count || mergeCount == 1 {
		return launchPlan{}, http.StatusBadRequest, "merge_count must be 0 or between 2 and count"
	}
	if mergeCount > 0 && flow != "info" {
		return launchPlan{}, http.StatusBadRequest, "merge_count is only supported for the info flow"
	}
	mergeSet := map[int]bool{}
	if mergeCount > 0 {
		indices := make([]int, count)
		for i := range indices {
			indices[i] = i
		}
		rand.New(rand.NewSource(time.Now().UnixNano())).Shuffle(len(indices), func(i, j int) {
			indices[i], indices[j] = indices[j], indices[i]
		})
		for _, idx := range indices[:mergeCount] {
			mergeSet[idx] = true
		}
	}
	failBranch := strings.ToLower(strings.TrimSpace(req.FailBranch))
	if failBranch != "" {
		if flow != "saga" {
			return launchPlan{}, http.StatusBadRequest, "saga_fail_branch is only valid for the saga flow"
		}
		switch failBranch {
		case "stock", "payment", "coupon":
		default:
			return launchPlan{}, http.StatusBadRequest, "saga_fail_branch must be stock, payment or coupon"
		}
	}
	undoFailBranch := strings.ToLower(strings.TrimSpace(req.UndoFailBranch))
	undoFailTimes := req.UndoFailTimes
	if undoFailBranch != "" {
		if flow != "saga" {
			return launchPlan{}, http.StatusBadRequest, "saga_undo_fail_branch is only valid for the saga flow"
		}
		switch undoFailBranch {
		case "stock", "payment", "coupon":
		default:
			return launchPlan{}, http.StatusBadRequest, "saga_undo_fail_branch must be stock, payment or coupon"
		}
	}
	if undoFailTimes < 0 || undoFailTimes > 20 {
		return launchPlan{}, http.StatusBadRequest, "saga_undo_fail_times must be between 0 and 20"
	}
	if undoFailTimes > 0 && flow != "saga" {
		return launchPlan{}, http.StatusBadRequest, "saga_undo_fail_times is only valid for the saga flow"
	}
	timerDelayMS := req.TimerDelayMS
	timerCancelMS := req.TimerCancelMS
	if flow == "timer" {
		if timerDelayMS == 0 {
			timerDelayMS = defaultTimerDelayMS
		}
		if timerDelayMS < minTimerDelayMS || timerDelayMS > maxTimerDelayMS {
			return launchPlan{}, http.StatusBadRequest, fmt.Sprintf("timer_delay_ms must be between %d and %d", minTimerDelayMS, maxTimerDelayMS)
		}
		if timerCancelMS < 0 {
			return launchPlan{}, http.StatusBadRequest, "timer_cancel_ms must be 0 or positive"
		}
		if timerCancelMS > 0 && timerCancelMS >= timerDelayMS {
			return launchPlan{}, http.StatusBadRequest, "timer_cancel_ms must be less than timer_delay_ms"
		}
	} else if timerDelayMS != 0 || timerCancelMS != 0 {
		return launchPlan{}, http.StatusBadRequest, "timer fields are only valid for the timer flow"
	}
	waitTimeoutMS := req.WaitTimeoutMS
	if flow == "info" {
		if waitTimeoutMS < 0 || (waitTimeoutMS > 0 && (waitTimeoutMS < minWaitTimeoutMS || waitTimeoutMS > maxWaitTimeoutMS)) {
			return launchPlan{}, http.StatusBadRequest, fmt.Sprintf("wait_timeout_ms must be 0 or between %d and %d", minWaitTimeoutMS, maxWaitTimeoutMS)
		}
	} else if waitTimeoutMS != 0 {
		return launchPlan{}, http.StatusBadRequest, "wait_timeout_ms is only valid for the manual flow"
	}
	batchSize := req.BatchSize
	if flow == "batch" {
		if batchSize == 0 {
			batchSize = defaultBatchSize
		}
		if batchSize < 1 || batchSize > maxBatchSize {
			return launchPlan{}, http.StatusBadRequest, fmt.Sprintf("batch_size must be between 1 and %d", maxBatchSize)
		}
	} else if batchSize != 0 {
		return launchPlan{}, http.StatusBadRequest, "batch_size is only valid for the batch flow"
	}
	retryMode := strings.ToLower(strings.TrimSpace(req.RetryMode))
	if flow == "resilience" {
		if retryMode == "" {
			retryMode = retryModeRecover
		}
		if retryMode != retryModeRecover && retryMode != retryModeReject {
			return launchPlan{}, http.StatusBadRequest, "retry_mode must be recover or reject"
		}
	} else if retryMode != "" {
		return launchPlan{}, http.StatusBadRequest, "retry_mode is only valid for the resilience flow"
	}
	// data_profile / selector_hint are the input to the capability selector on
	// the info route. They are carried in the business body so every hop and
	// the trace can see why one processor was chosen.
	dataProfile := strings.ToLower(strings.TrimSpace(req.DataProfile))
	if dataProfile != "" {
		valid := false
		for _, p := range LaunchDataProfiles {
			if dataProfile == p {
				valid = true
				break
			}
		}
		if !valid {
			return launchPlan{}, http.StatusBadRequest, "data_profile must be one of: " + strings.Join(LaunchDataProfiles, ", ")
		}
		if flow != "info" {
			return launchPlan{}, http.StatusBadRequest, "data_profile is only valid for the info flow"
		}
	}
	selectorHint := strings.TrimSpace(req.SelectorHint)
	if selectorHint != "" {
		if flow != "info" {
			return launchPlan{}, http.StatusBadRequest, "selector_hint is only valid for the info flow"
		}
		if len(selectorHint) > maxSelectorHintLen {
			return launchPlan{}, http.StatusBadRequest, "selector_hint is too long"
		}
		for _, ch := range selectorHint {
			if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.') {
				return launchPlan{}, http.StatusBadRequest, "selector_hint contains unsupported characters"
			}
		}
	}
	requestID := strings.TrimSpace(req.RequestID)
	if requestID != "" {
		if len(requestID) > 128 {
			return launchPlan{}, http.StatusBadRequest, "request_id must be at most 128 characters"
		}
		for _, ch := range requestID {
			if !((ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '-' || ch == '_' || ch == '.' || ch == ':') {
				return launchPlan{}, http.StatusBadRequest, "request_id contains unsupported characters"
			}
		}
	}
	batch := fmt.Sprintf("launch-%s-%s", time.Now().Format("150405"), flowclientShortID())
	return launchPlan{
		RequestID:      requestID,
		Flow:           flow,
		Count:          count,
		StopTag:        stopTag,
		StopReason:     stopReason,
		Priority:       priority,
		MergeCount:     mergeCount,
		MergeSet:       mergeSet,
		Batch:          batch,
		MergeKey:       batch + "-merge",
		FailBranch:     failBranch,
		UndoFailBranch: undoFailBranch,
		UndoFailTimes:  undoFailTimes,
		TimerDelayMS:   timerDelayMS,
		TimerCancelMS:  timerCancelMS,
		WaitTimeoutMS:  waitTimeoutMS,
		BatchSize:      batchSize,
		RetryMode:      retryMode,
		DataProfile:    dataProfile,
		SelectorHint:   selectorHint,
		TenantID:       strings.TrimSpace(r.Header.Get("X-SigilFlow-Tenant")),
	}, http.StatusOK, ""
}

// startLaunchBatch issues every ingest POST with bounded concurrency and sends
// each result as soon as it is available, so the streaming endpoint can report
// progress before the whole batch finishes.
func startLaunchBatch(plan launchPlan) <-chan launchResult {
	client := &http.Client{Timeout: 30 * time.Second}
	endpoint := listenEndpoint()
	results := make(chan launchResult, plan.Count)
	sem := make(chan struct{}, launchConcurrency)
	for i := 0; i < plan.Count; i++ {
		go func(i int) {
			sem <- struct{}{}
			defer func() { <-sem }()
			body := map[string]any{
				"flow":     plan.Flow,
				"order_id": fmt.Sprintf("%s-%d", plan.Batch, i+1),
				"source":   "test-launch-page",
				"priority": plan.Priority,
			}
			if plan.TenantID != "" {
				body["tenant_id"] = plan.TenantID
			}
			if plan.MergeCount == 0 {
				// Explicit opt-out: no merge key at all, so the algorithm
				// coalescer is bypassed and every chain runs independently.
				body["merge_solo"] = true
				body["merge_selected"] = false
			} else if plan.MergeSet[i] {
				// Selected tasks share one merge key so the algorithm
				// coalesces exactly these into one survivor.
				body["merge_key"] = plan.MergeKey
				body["merge_max_members"] = plan.MergeCount
				body["merge_max_wait_ms"] = 2000
				body["merge_selected"] = true
			} else {
				// Everyone else opts out and runs the normal chain at
				// once, without waiting in the coalescer.
				body["merge_solo"] = true
				body["merge_selected"] = false
			}
			if plan.StopTag != "" {
				body["stop_at"] = plan.StopTag
				body["stop_reason"] = plan.StopReason
			}
			if plan.FailBranch != "" {
				body["saga_fail_branch"] = plan.FailBranch
			}
			if plan.UndoFailBranch != "" {
				body["saga_undo_fail_branch"] = plan.UndoFailBranch
				body["saga_undo_fail_times"] = plan.UndoFailTimes
			}
			if plan.TimerDelayMS > 0 {
				body["timer_delay_ms"] = plan.TimerDelayMS
				body["timer_cancel_ms"] = plan.TimerCancelMS
			}
			if plan.DataProfile != "" {
				body["data_profile"] = plan.DataProfile
			}
			if plan.SelectorHint != "" {
				body["selector_hint"] = plan.SelectorHint
			}
			applySampleFlowBody(body, plan, i)
			payload, _ := json.Marshal(body)
			req, err := http.NewRequestWithContext(context.Background(), http.MethodPost,
				endpoint, bytes.NewReader(payload))
			if err != nil {
				results <- launchResult{Index: i, Error: err.Error()}
				return
			}
			req.Header.Set("Content-Type", "application/json")
			resp, err := client.Do(req)
			if err != nil {
				results <- launchResult{Index: i, Error: err.Error()}
				return
			}
			defer resp.Body.Close()
			var out struct {
				Received struct {
					TaskID string `json:"taskid"`
				} `json:"received"`
				Emitted struct {
					TaskID string `json:"taskid"`
				} `json:"emitted"`
			}
			_ = json.NewDecoder(resp.Body).Decode(&out)
			taskID := out.Received.TaskID
			if taskID == "" {
				taskID = out.Emitted.TaskID
			}
			results <- launchResult{Index: i, TaskID: taskID, Status: resp.StatusCode}
		}(i)
	}
	return results
}

// launchSummary turns collected ingest results into the Task Launch response.
func launchSummary(plan launchPlan, collected []launchResult) map[string]any {
	sort.Slice(collected, func(i, j int) bool { return collected[i].Index < collected[j].Index })
	taskIDs := make([]string, 0, plan.Count)
	failures := make([]string, 0)
	for _, res := range collected {
		if res.TaskID != "" && res.Status >= 200 && res.Status < 300 {
			taskIDs = append(taskIDs, res.TaskID)
			continue
		}
		msg := res.Error
		if msg == "" {
			msg = fmt.Sprintf("HTTP %d returned by listener", res.Status)
		}
		failures = append(failures, fmt.Sprintf("task %d: %s", res.Index+1, msg))
	}
	// Report which launched task ids belong to the random merge subset. The
	// listener echoes the body markers in its task id response only through
	// the result channel, so pair them back by index here.
	mergeTaskIDs := make([]string, 0)
	if plan.MergeCount > 0 {
		for _, res := range collected {
			if res.TaskID != "" && res.Status >= 200 && res.Status < 300 && plan.MergeSet[res.Index] {
				mergeTaskIDs = append(mergeTaskIDs, res.TaskID)
			}
		}
	}
	return map[string]any{
		"flow":             plan.Flow,
		"batch":            plan.Batch,
		"count":            len(taskIDs),
		"taskids":          taskIDs,
		"failures":         failures,
		"stop_tag":         plan.StopTag,
		"stop_reason":      plan.StopReason,
		"merge_count":      plan.MergeCount,
		"merge_taskids":    mergeTaskIDs,
		"priority":         plan.Priority,
		"fail_branch":      plan.FailBranch,
		"undo_fail_branch": plan.UndoFailBranch,
		"undo_fail_times":  plan.UndoFailTimes,
		"timer_delay_ms":   plan.TimerDelayMS,
		"timer_cancel_ms":  plan.TimerCancelMS,
		"wait_timeout_ms":  plan.WaitTimeoutMS,
		"batch_size":       plan.BatchSize,
		"retry_mode":       plan.RetryMode,
		"data_profile":     plan.DataProfile,
		"selector_hint":    plan.SelectorHint,
	}
}

// resolveLaunchIdempotency reserves an optional client-supplied request_id.
// The first caller wins the right to start the batch; concurrent or retried
// callers wait briefly and reuse the original task ids.
// Returns (taskIDs, deduplicated, statusCode, errorMessage).
func (s *HTTPServer) resolveLaunchIdempotency(ctx context.Context, plan launchPlan) ([]string, bool, int, string) {
	if plan.RequestID == "" || s.pg == nil {
		return nil, false, 0, ""
	}
	created, req, err := s.pg.ReserveLaunchRequest(ctx, plan.RequestID, plan.TenantID, plan.Flow, plan.Count)
	if err != nil || req == nil {
		return nil, false, http.StatusServiceUnavailable, "reserve launch request: " + fmt.Sprint(err)
	}
	if req.Flow != plan.Flow || req.Count != plan.Count || (plan.TenantID != "" && req.TenantID != plan.TenantID) {
		return nil, false, http.StatusConflict, "request_id already used with different launch parameters"
	}
	if created {
		return nil, false, 0, ""
	}
	deadline := time.Now().Add(15 * time.Second)
	for req.Status == "pending" && time.Now().Before(deadline) {
		select {
		case <-ctx.Done():
			return nil, false, http.StatusRequestTimeout, "launch request cancelled while waiting"
		case <-time.After(200 * time.Millisecond):
		}
		req, err = s.pg.GetLaunchRequest(ctx, plan.RequestID)
		if err != nil || req == nil {
			return nil, false, http.StatusServiceUnavailable, "read launch request: " + fmt.Sprint(err)
		}
	}
	if req.Status != "completed" {
		return nil, false, http.StatusConflict, "launch request is already in progress"
	}
	return req.TaskIDs, true, 0, ""
}

func deduplicatedLaunchSummary(plan launchPlan, taskIDs []string) map[string]any {
	return map[string]any{
		"flow":             plan.Flow,
		"batch":            plan.Batch,
		"count":            len(taskIDs),
		"taskids":          taskIDs,
		"failures":         []string{},
		"deduplicated":     true,
		"request_id":       plan.RequestID,
		"stop_tag":         plan.StopTag,
		"stop_reason":      plan.StopReason,
		"merge_count":      plan.MergeCount,
		"merge_taskids":    []string{},
		"priority":         plan.Priority,
		"fail_branch":      plan.FailBranch,
		"undo_fail_branch": plan.UndoFailBranch,
		"undo_fail_times":  plan.UndoFailTimes,
		"timer_delay_ms":   plan.TimerDelayMS,
		"timer_cancel_ms":  plan.TimerCancelMS,
		"wait_timeout_ms":  plan.WaitTimeoutMS,
		"batch_size":       plan.BatchSize,
		"retry_mode":       plan.RetryMode,
		"data_profile":     plan.DataProfile,
		"selector_hint":    plan.SelectorHint,
	}
}

// launchTasks is the same-origin backend for the Test Launch page. It starts
// one or several tasks in one internal batch so the engine can show either a
// normal chain or their merge relationship without the page needing direct
// access to the listener's NodePort.
func (s *HTTPServer) launchTasks(w http.ResponseWriter, r *http.Request) {
	plan, code, errMsg := parseLaunchPlan(r)
	if code != http.StatusOK {
		writeJSON(w, code, map[string]any{"error": errMsg})
		return
	}
	if taskIDs, dedup, code, msg := s.resolveLaunchIdempotency(r.Context(), plan); dedup {
		writeJSON(w, http.StatusOK, deduplicatedLaunchSummary(plan, taskIDs))
		return
	} else if code != 0 {
		writeJSON(w, code, map[string]string{"error": msg})
		return
	}
	requestID := ""
	if plan.RequestID != "" && s.pg != nil {
		requestID = plan.RequestID
	}
	finished := false
	finish := func(taskIDs []string, status string) {
		if requestID == "" || finished {
			return
		}
		finished = true
		s.finishLaunchRequest(requestID, taskIDs, status)
	}
	// Any early return or panic after reserving must not leave the request
	// stuck pending, otherwise retries with the same request_id block forever.
	defer func() {
		if requestID != "" && !finished {
			s.finishLaunchRequest(requestID, nil, "failed")
		}
	}()
	results := startLaunchBatch(plan)
	collected := make([]launchResult, 0, plan.Count)
	for i := 0; i < plan.Count; i++ {
		collected = append(collected, <-results)
	}
	summary := launchSummary(plan, collected)
	taskIDs := summary["taskids"].([]string)
	if summary["count"].(int) > 0 {
		finish(taskIDs, "completed")
	} else {
		finish(taskIDs, "failed")
	}
	status := http.StatusOK
	if summary["count"].(int) == 0 {
		status = http.StatusBadGateway
	}
	writeJSON(w, status, summary)
}

// finishLaunchRequest persists the terminal state of a reserved request_id.
// It uses its own context so a client disconnect cannot leave the request
// pending and block every retry.
func (s *HTTPServer) finishLaunchRequest(requestID string, taskIDs []string, status string) {
	if requestID == "" || s.pg == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := s.pg.FinishLaunchRequest(ctx, requestID, taskIDs, status); err != nil {
		log.Printf("launch request %s: finish %s: %v", requestID, status, err)
	}
}

// writeStreamDone terminates a launch NDJSON stream with one done event. It
// is also the idempotent replay response so streaming clients keep parsing
// line-delimited JSON instead of receiving a bare JSON object.
func writeStreamDone(w http.ResponseWriter, summary map[string]any) {
	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	detail, _ := json.Marshal(summary)
	_, _ = fmt.Fprintf(w, `{"type":"done","detail":%s}`+"\n", detail)
	if flusher, ok := w.(http.Flusher); ok {
		flusher.Flush()
	}
}

// launchTasksStream emits one NDJSON progress event as each ingest completes,
// followed by a final "done" event carrying the same summary as launchTasks.
// The Test Launch page uses it so task ids appear immediately instead of
// waiting for a slow or partially failing batch to finish.
func (s *HTTPServer) launchTasksStream(w http.ResponseWriter, r *http.Request) {
	plan, code, errMsg := parseLaunchPlan(r)
	if code != http.StatusOK {
		writeJSON(w, code, map[string]any{"error": errMsg})
		return
	}
	if taskIDs, dedup, code, msg := s.resolveLaunchIdempotency(r.Context(), plan); dedup {
		writeStreamDone(w, deduplicatedLaunchSummary(plan, taskIDs))
		return
	} else if code != 0 {
		writeJSON(w, code, map[string]string{"error": msg})
		return
	}
	requestID := ""
	if plan.RequestID != "" && s.pg != nil {
		requestID = plan.RequestID
	}
	finished := false
	finish := func(taskIDs []string, status string) {
		if requestID == "" || finished {
			return
		}
		finished = true
		s.finishLaunchRequest(requestID, taskIDs, status)
	}
	defer func() {
		if requestID != "" && !finished {
			s.finishLaunchRequest(requestID, nil, "failed")
		}
	}()
	flusher, _ := w.(http.Flusher)
	w.Header().Set("Content-Type", "application/x-ndjson; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}

	results := startLaunchBatch(plan)
	collected := make([]launchResult, 0, plan.Count)
	for i := 0; i < plan.Count; i++ {
		res := <-results
		collected = append(collected, res)
		line, _ := json.Marshal(map[string]any{
			"type":   "progress",
			"index":  res.Index,
			"done":   i + 1,
			"total":  plan.Count,
			"taskid": res.TaskID,
			"status": res.Status,
			"error":  res.Error,
			"batch":  plan.Batch,
		})
		_, _ = fmt.Fprintf(w, "%s\n", line)
		if flusher != nil {
			flusher.Flush()
		}
	}
	summary := launchSummary(plan, collected)
	taskIDs := summary["taskids"].([]string)
	if summary["count"].(int) > 0 {
		finish(taskIDs, "completed")
	} else {
		finish(taskIDs, "failed")
	}
	done, _ := json.Marshal(summary)
	_, _ = fmt.Fprintf(w, `{"type":"done","detail":%s}`+"\n", done)
	if flusher != nil {
		flusher.Flush()
	}
}

// stopTagOptions serves the selectable stop points of the Test Launch page.
// The UI reads this map instead of maintaining a second copy of the tag table.
func (s *HTTPServer) stopTagOptions(w http.ResponseWriter, r *http.Request) {
	flow := strings.ToLower(strings.TrimSpace(r.URL.Query().Get("flow")))
	if flow == "" {
		writeJSON(w, http.StatusOK, map[string]any{"flows": FlowStopNodes})
		return
	}
	nodes, ok := FlowStopNodes[flow]
	if !ok {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "unsupported flow: " + flow})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"flow": flow, "nodes": nodes, "flows": FlowStopNodes})
}

// assessmentClearEndpoint locates the Info Assessment service's pending
// decision store so "Clear all data" can drop stale assessments. In local test
// setups (SIGILFLOW_LISTEN_URL overridden) clearing is opt-in via the explicit
// env override, so unit tests never dial the cluster.
func assessmentClearEndpoint() string {
	if v := strings.TrimSpace(os.Getenv("SIGILFLOW_ASSESSMENT_CLEAR_URL")); v != "" {
		return v
	}
	if strings.TrimSpace(os.Getenv("SIGILFLOW_LISTEN_URL")) != "" {
		return ""
	}
	return "http://info-assessment-service.default.svc.cluster.local:8080/clear-assessments"
}

func clearPendingAssessments(ctx context.Context) (int, string) {
	endpoint := assessmentClearEndpoint()
	if endpoint == "" {
		return 0, ""
	}
	client := &http.Client{Timeout: 5 * time.Second}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, nil)
	if err != nil {
		return 0, err.Error()
	}
	resp, err := client.Do(req)
	if err != nil {
		return 0, err.Error()
	}
	defer resp.Body.Close()
	var out struct {
		Cleared int    `json:"cleared"`
		Error   string `json:"error"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return 0, out.Error + fmt.Sprintf(" (HTTP %d)", resp.StatusCode)
	}
	return out.Cleared, ""
}

// clearAllTasks is the destructive counterpart of launchTasks. It is only
// called from the Test Launch page after an explicit confirmation. PG is
// cleared first so the 30-second hydrator cannot resurrect deleted flows from
// a stale snapshot, then the in-memory read model and its state file are reset,
// and finally the Info Assessment service drops its pending decisions
// so old tasks cannot resume with only the downstream half of their chain.
func (s *HTTPServer) clearAllTasks(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Confirm bool `json:"confirm"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.Confirm {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "clear requires {\"confirm\":true}",
		})
		return
	}
	var calls, merges, members int64
	durable := s.pg != nil
	if durable {
		var err error
		calls, merges, members, err = s.pg.ClearAll(r.Context())
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"error": "failed to clear durable task log: " + err.Error(),
			})
			return
		}
	}
	flows, err := s.store.Reset()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "durable log cleared but flow-engine snapshot reset failed: " + err.Error(),
		})
		return
	}
	assessments, assessWarn := clearPendingAssessments(r.Context())
	writeJSON(w, http.StatusOK, map[string]any{
		"cleared":     true,
		"durable":     durable,
		"calls":       calls,
		"merges":      merges,
		"members":     members,
		"flows":       flows,
		"assessments": assessments,
		"assess_warn": assessWarn,
	})
}

// deleteTasks removes a bounded set of task IDs from both the durable work log
// and the in-memory tracker read model. It backs the operator cleanup of a
// failed incident batch without wiping unrelated successful tasks.
func (s *HTTPServer) deleteTasks(w http.ResponseWriter, r *http.Request) {
	var req struct {
		Confirm bool     `json:"confirm"`
		TaskIDs []string `json:"taskids"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || !req.Confirm {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "delete-tasks requires {\"confirm\":true,\"taskids\":[...]}",
		})
		return
	}
	if len(req.TaskIDs) == 0 || len(req.TaskIDs) > 500 {
		writeJSON(w, http.StatusBadRequest, map[string]any{
			"error": "taskids must contain 1 to 500 entries",
		})
		return
	}
	seen := make(map[string]bool, len(req.TaskIDs))
	ids := make([]string, 0, len(req.TaskIDs))
	for _, id := range req.TaskIDs {
		id = strings.TrimSpace(id)
		if id == "" || seen[id] {
			continue
		}
		seen[id] = true
		ids = append(ids, id)
	}
	if len(ids) == 0 {
		writeJSON(w, http.StatusBadRequest, map[string]any{"error": "no valid taskids"})
		return
	}
	if s.pg != nil {
		if err := s.pg.PurgeTaskIDs(r.Context(), ids); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]any{
				"error": "failed to purge durable task log: " + err.Error(),
			})
			return
		}
	}
	deleted, err := s.store.DeleteFlows(ids)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]any{
			"error": "durable log purged but tracker snapshot failed: " + err.Error(),
		})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"deleted": deleted,
		"durable": s.pg != nil,
		"taskids": ids,
	})
}

// sampleBatchItems builds the deterministic items payload used by the Batch
// Process sample flow. Each launched task gets its own item_ref prefix so
// downstream calls remain distinguishable in history.
func sampleBatchItems(runTag string, taskIndex, n int) []map[string]any {
	items := make([]map[string]any, 0, n)
	for i := 0; i < n; i++ {
		items = append(items, map[string]any{
			"sku":      fmt.Sprintf("SKU-%d", i+1),
			"qty":      i + 1,
			"item_ref": fmt.Sprintf("%s-%d-%d", runTag, taskIndex+1, i+1),
		})
	}
	return items
}

// sampleResilienceItems builds the sample payload for the Resilience Process:
// recover exercises a healthy step, a transient 503 retried with backoff and a
// slow call that exceeds the edge timeout and is retried with the same
// Idempotency-Key; reject exercises a non-retryable 409 business rejection.
func sampleResilienceItems(mode, runTag string, taskIndex int) []map[string]any {
	prefix := fmt.Sprintf("%s-%d", runTag, taskIndex+1)
	if mode == retryModeReject {
		return []map[string]any{
			{"sku": "SKU-FAST", "qty": 1, "item_ref": prefix + "-fast"},
			{"sku": "SKU-REJECTED", "qty": 1, "item_ref": prefix + "-rejected", "fail_times": 1, "fail_status": 409},
		}
	}
	return []map[string]any{
		{"sku": "SKU-FAST", "qty": 1, "item_ref": prefix + "-fast"},
		{"sku": "SKU-FLAKY", "qty": 2, "item_ref": prefix + "-flaky", "fail_times": 2, "fail_status": 503},
		{"sku": "SKU-SLOW", "qty": 3, "item_ref": prefix + "-slow", "slow_ms": 2500, "slow_times": 1},
	}
}

// applySampleFlowBody fills the flow-specific markers and demo payload that
// the listener forwards to the engine-owned entry tag.
func applySampleFlowBody(body map[string]any, plan launchPlan, taskIndex int) {
	switch plan.Flow {
	case "info":
		if plan.WaitTimeoutMS > 0 {
			body["wait_timeout_ms"] = plan.WaitTimeoutMS
		}
	case "batch":
		body["fanout_tag"] = FanoutRequestTag
		body["items"] = sampleBatchItems(plan.Batch, taskIndex, plan.BatchSize)
	case "resilience":
		body["fanout_tag"] = ResilienceRequestTag
		body["retry_mode"] = plan.RetryMode
		body["items"] = sampleResilienceItems(plan.RetryMode, plan.Batch, taskIndex)
	}
}

// enrichScheduledFlowBody fills defaults for a schedule input that omitted
// flow-specific markers or samples, so scheduled runs behave like Test Launch.
func enrichScheduledFlowBody(flow string, body map[string]any) {
	str := func(key string) string {
		v, _ := body[key].(string)
		return strings.TrimSpace(v)
	}
	switch flow {
	case "batch":
		if str("fanout_tag") == "" {
			body["fanout_tag"] = FanoutRequestTag
		}
		if _, ok := body["items"]; !ok {
			size := defaultBatchSize
			if v, ok := body["batch_size"].(float64); ok && int(v) >= 1 && int(v) <= maxBatchSize {
				size = int(v)
			}
			body["items"] = sampleBatchItems("schedule", 0, size)
		}
	case "resilience":
		if str("fanout_tag") == "" {
			body["fanout_tag"] = ResilienceRequestTag
		}
		mode := strings.ToLower(str("retry_mode"))
		if mode != retryModeReject {
			mode = retryModeRecover
		}
		body["retry_mode"] = mode
		if _, ok := body["items"]; !ok {
			body["items"] = sampleResilienceItems(mode, "schedule", 0)
		}
	case "timer":
		if _, ok := body["timer_delay_ms"]; !ok {
			body["timer_delay_ms"] = defaultTimerDelayMS
		}
	}
}

func flowclientShortID() string {
	return fmt.Sprintf("%x", time.Now().UnixNano())[:8]
}
