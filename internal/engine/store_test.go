package engine

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(StoreConfig{
		Pipeline:  []string{"info", "infoInfo", "rhqb", "complete"},
		MaxEvents: 10,
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func emit(t *testing.T, s *Store, task, tag, phase, status, span string, at time.Time) {
	t.Helper()
	if err := s.Apply(flowagent.TraceEvent{
		Phase: phase, Tag: tag, TaskID: task, SpanID: span,
		ParentSpanID: "root", Method: "POST", Path: "/output/" + tag,
		Status: status, Body: `{"ok":true}`, Timestamp: at,
	}); err != nil {
		t.Fatal(err)
	}
}

// A slow response from an earlier hop can arrive after a later call (merge
// fan-outs do this routinely). The current tag must follow chain position,
// otherwise the diagram thinks the flow is back at ingestion and the MANUAL
// node never turns amber.
func TestCurrentTagUsesChainOrderNotArrivalOrder(t *testing.T) {
	s, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now()
	emit(t, s, "late-info", "infoInfo", "request", "", "sp2", base)
	emit(t, s, "late-info", "fusion-suggestion", "response", "200", "sp3", base.Add(time.Second))
	// This response has the newest timestamp but belongs to the first hop.
	emit(t, s, "late-info", "info", "response", "200", "sp1", base.Add(2*time.Second))
	if got := s.Get("late-info").Current; got != "fusion-suggestion" {
		t.Fatalf("current = %q, want fusion-suggestion", got)
	}
}

// TestTerminatedFlowCountsTheStopNotification verifies that the reserved
// terminated call is reported as a real step. A task stopped at infoInfo ran info, infoInfo
// and the terminated notification to Fusion's sink, so the UI must show 3/5
// and 60% rather than 2/5 and 40%. Chains other than the primary one (the
// Saga Process) already count the notification through the observed-call
// fallback; their percentage must agree with the displayed step count.
func TestTerminatedFlowCountsTheStopNotification(t *testing.T) {
	chains := [][]string{
		{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
		{"reserve-stock", "charge-payment", "redeem-coupon", "confirm-order"},
	}
	s, err := NewStore(StoreConfig{Pipelines: chains})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct {
		name  string
		tags  []string
		want  int
		wantP int
	}{
		{"stop-at-infoInfo", []string{"info", "infoInfo"}, 3, 60},
		{"stop-at-info", []string{"info"}, 2, 40},
		{"stop-order-at-first-step", []string{"reserve-stock"}, 2, 40},
	}
	for ci, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			task := fmt.Sprintf("terminated-%d", ci)
			base := time.Now().Add(-time.Minute)
			for i, tag := range tc.tags {
				span := fmt.Sprintf("%s-%d", task, i)
				emit(t, s, task, tag, "request", "", span, base.Add(time.Duration(i)*time.Second))
				emit(t, s, task, tag, "response", "200", span, base.Add(time.Duration(i)*time.Second+100*time.Millisecond))
			}
			emit(t, s, task, TerminatedTag, "request", "", task+"-stop", base.Add(5*time.Second))
			emit(t, s, task, TerminatedTag, "response", "200", task+"-stop", base.Add(5*time.Second+100*time.Millisecond))
			f := s.Get(task)
			if f.Status != StatusTerminated {
				t.Fatalf("status = %s, want terminated", f.Status)
			}
			if f.StepIndex != tc.want || f.Progress != tc.wantP {
				t.Fatalf("progress = %d/%d%%, want %d/%d%%", f.StepIndex, f.Progress, tc.want, tc.wantP)
			}
		})
	}
}

func TestNonInfoFlowStepIndexIsNotCappedAtPipelineLength(t *testing.T) {
	s := testStore(t) // primary pipeline has 4 stages
	s.completeTags = map[string]bool{"compensate-order": true}
	base := time.Now().Add(-time.Minute)
	tags := []string{"reserve-stock", "charge-payment", "redeem-coupon", "trigger-compensation",
		"restore-coupon", "release-stock", "compensate-order"}
	for i, tag := range tags {
		span := fmt.Sprintf("s-%d", i)
		at := base.Add(time.Duration(i) * time.Second)
		emit(t, s, "t-saga", tag, "request", "", span, at)
		emit(t, s, "t-saga", tag, "response", "200", span, at.Add(100*time.Millisecond))
	}
	f := s.Get("t-saga")
	if f.StepIndex != len(tags) || f.Progress != 100 {
		t.Fatalf("saga step_index/progress = %d/%d, want %d/100", f.StepIndex, f.Progress, len(tags))
	}
}

func TestFlowAggregationAndProgress(t *testing.T) {
	s := testStore(t)
	base := time.Now().Add(-time.Minute)

	emit(t, s, "t-1", "info", "request", "", "s1", base)
	if f := s.Get("t-1"); f.Status != StatusRunning || f.StepIndex != 1 || f.Progress != 25 {
		t.Fatalf("after info request: %+v", f)
	}
	emit(t, s, "t-1", "info", "response", "200", "s1", base.Add(100*time.Millisecond))
	emit(t, s, "t-1", "infoInfo", "request", "", "s2", base.Add(time.Second))
	emit(t, s, "t-1", "infoInfo", "response", "200", "s2", base.Add(2*time.Second))
	emit(t, s, "t-1", "rhqb", "request", "", "s3", base.Add(3*time.Second))
	emit(t, s, "t-1", "rhqb", "response", "200", "s3", base.Add(4*time.Second))
	emit(t, s, "t-1", "complete", "request", "", "s4", base.Add(5*time.Second))
	emit(t, s, "t-1", "complete", "response", "200", "s4", base.Add(6*time.Second))

	f := s.Get("t-1")
	if f.Status != StatusCompleted {
		t.Fatalf("expected completed, got %s", f.Status)
	}
	if f.StepIndex != 4 || f.Progress != 100 {
		t.Fatalf("expected full progress, got %d/%d%%", f.StepIndex, f.Progress)
	}
	if len(f.Steps) != 4 || len(f.Events) != 8 {
		t.Fatalf("expected 4 steps and 8 events, got %d/%d", len(f.Steps), len(f.Events))
	}
	if f.Steps[0].DurationMS != 100 || f.Steps[0].State != StepOK {
		t.Fatalf("unexpected first step: %+v", f.Steps[0])
	}
	if st := s.Stats(); st.Total != 1 || st.Completed != 1 {
		t.Fatalf("unexpected stats: %+v", st)
	}
}

func TestFailureAndTagFromPath(t *testing.T) {
	s := testStore(t)
	base := time.Now()
	emit(t, s, "t-2", "infoInfo", "request", "", "s1", base)
	emit(t, s, "t-2", "infoInfo", "response", "503", "s1", base.Add(time.Second))
	f := s.Get("t-2")
	if f.Status != StatusFailed {
		t.Fatalf("expected failed, got %s", f.Status)
	}
	if f.EndedAt == nil {
		t.Fatal("expected ended_at to be set on failure")
	}
	if got := tagFromPath("/output/order-created?a=1"); got != "order-created" {
		t.Fatalf("tagFromPath = %q", got)
	}
}

func TestSameTagMultipleSpansNotMerged(t *testing.T) {
	s := testStore(t)
	base := time.Now()
	emit(t, s, "t-3", "info", "request", "", "s1", base)
	emit(t, s, "t-3", "info", "request", "", "s2", base.Add(time.Second))
	if got := len(s.Get("t-3").Steps); got != 2 {
		t.Fatalf("expected 2 steps for distinct spans, got %d", got)
	}
}

func TestAwaitTagNotStale(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipeline:   []string{"info", "infoInfo", "r3plus", "rhqb", "complete"},
		AwaitTags:  []string{"infoInfo"},
		StaleAfter: time.Minute,
	})
	if err != nil {
		t.Fatal(err)
	}
	old := time.Now().Add(-2 * time.Hour)
	emit(t, s, "waiting-human", "infoInfo", "request", "", "s1", old)
	emit(t, s, "really-stuck", "info", "request", "", "s2", old)
	if f := s.Get("waiting-human"); f.Stale {
		t.Fatalf("human wait must not be stale: %+v", f)
	}
	if f := s.Get("really-stuck"); !f.Stale {
		t.Fatalf("stuck flow must be stale: %+v", f)
	}
}

func TestPersistence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	s, err := NewStore(StoreConfig{
		Pipeline:  []string{"info", "infoInfo", "rhqb", "complete"},
		StatePath: path,
	})
	if err != nil {
		t.Fatal(err)
	}
	emit(t, s, "t-4", "info", "request", "", "s1", time.Now())
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}
	restored, err := NewStore(StoreConfig{StatePath: path})
	if err != nil {
		t.Fatal(err)
	}
	if f := restored.Get("t-4"); f == nil || f.Current != "info" {
		t.Fatalf("restored flow missing: %+v", f)
	}
}

func TestTerminalFailureTag(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipeline:    []string{"split", "b1", "rhqb", "complete"},
		FailureTags: []string{"join-failed", "join-timeout"},
	})
	if err != nil {
		t.Fatal(err)
	}
	emit(t, s, "failed-flow", "join-failed", "response", "200", "s9", time.Now())
	if f := s.Get("failed-flow"); f.Status != StatusFailed {
		t.Fatalf("status = %s, want failed", f.Status)
	}
}

// TestMultipleChainsCompleteByTheirOwnTerminalTag verifies that each of the two
// independent five-tag chains completes on its own terminal tag and reports
// 100% progress, even though only the first chain is exposed as the UI pipeline.
func TestMultipleChainsCompleteByTheirOwnTerminalTag(t *testing.T) {
	chains := [][]string{
		{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
		{"image", "imageInfo", "img-suggestion", "img-decision", "img-fusion-info"},
	}
	s, err := NewStore(StoreConfig{Pipelines: chains})
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Pipeline(); len(got) != 5 || got[0] != "info" {
		t.Fatalf("primary pipeline = %v, want the info chain", got)
	}
	for ci, chain := range chains {
		task := fmt.Sprintf("chain-%d", ci)
		base := time.Now().Add(-time.Minute)
		for i, tag := range chain {
			span := fmt.Sprintf("%s-%d", task, i)
			emit(t, s, task, tag, "request", "", span, base.Add(time.Duration(i)*time.Second))
			emit(t, s, task, tag, "response", "200", span, base.Add(time.Duration(i)*time.Second+100*time.Millisecond))
		}
		f := s.Get(task)
		if f.Status != StatusCompleted {
			t.Fatalf("chain %d status = %s, want completed", ci, f.Status)
		}
		if f.Progress != 100 || f.StepIndex != 5 {
			t.Fatalf("chain %d progress = %d/%d%%, want 5/100%%", ci, f.StepIndex, f.Progress)
		}
	}
	if st := s.Stats(); st.Total != 2 || st.Completed != 2 {
		t.Fatalf("stats = %+v, want 2 completed", st)
	}
}

// TestConfiguredCustomChainTerminalTagCompletes guards the engine flag/config
// regression: a task whose chain is configured through -pipeline must complete
// on its own final tag rather than staying RUNNING forever.
func TestConfiguredCustomChainTerminalTagCompletes(t *testing.T) {
	chains := [][]string{
		{"order-created", "order-paid", "order-shipped", "order-complete"},
	}
	s, err := NewStore(StoreConfig{Pipelines: chains})
	if err != nil {
		t.Fatal(err)
	}
	for ci, chain := range chains {
		task := fmt.Sprintf("new-chain-%d", ci)
		base := time.Now().Add(-time.Minute)
		for i, tag := range chain {
			span := fmt.Sprintf("%s-%d", task, i)
			emit(t, s, task, tag, "request", "", span, base.Add(time.Duration(i)*time.Second))
			emit(t, s, task, tag, "response", "200", span, base.Add(time.Duration(i)*time.Second+100*time.Millisecond))
		}
		f := s.Get(task)
		if f.Status != StatusCompleted {
			t.Fatalf("chain %d status = %s, want completed", ci, f.Status)
		}
		if f.Progress != 100 || f.StepIndex != 4 {
			t.Fatalf("chain %d progress = %d/%d%%, want 4/100%%", ci, f.StepIndex, f.Progress)
		}
	}
}

// TestFanoutTerminalTagKeepsBothParallelCalls verifies that the two fusionInfo
// fan-out calls (same tag, distinct spans) are recorded as separate steps,
// while progress still reports stage 5/5 and 100% rather than "6/5".
func TestFanoutTerminalTagKeepsBothParallelCalls(t *testing.T) {
	chain := []string{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"}
	s, err := NewStore(StoreConfig{Pipelines: [][]string{chain}})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Minute)
	for i, tag := range chain[:4] {
		span := fmt.Sprintf("linear-%d", i)
		emit(t, s, "fanout", tag, "request", "", span, base.Add(time.Duration(i)*time.Second))
		emit(t, s, "fanout", tag, "response", "200", span, base.Add(time.Duration(i)*time.Second+100*time.Millisecond))
	}
	for j := 0; j < 2; j++ {
		span := fmt.Sprintf("fanout-%d", j)
		emit(t, s, "fanout", "rd-fusion-info", "request", "", span, base.Add(4*time.Second))
		emit(t, s, "fanout", "rd-fusion-info", "response", "200", span, base.Add(4*time.Second+100*time.Millisecond))
	}
	f := s.Get("fanout")
	if f.Status != StatusCompleted {
		t.Fatalf("status = %s, want completed", f.Status)
	}
	if f.Progress != 100 || f.StepIndex != 5 {
		t.Fatalf("progress = %d/%d%%, want 5/100%%", f.StepIndex, f.Progress)
	}
	terminal := 0
	for _, st := range f.Steps {
		if st.Tag == "rd-fusion-info" {
			terminal++
			if st.SpanID == "" {
				t.Error("fan-out step has no spanid")
			}
		}
	}
	if terminal != 2 {
		t.Fatalf("terminal fan-out steps = %d, want 2", terminal)
	}
	if len(f.Steps) != 6 {
		t.Fatalf("steps = %d, want 6 (4 linear + 2 parallel)", len(f.Steps))
	}
}

// A flow restored from a merge fact has no events. The API must still emit an
// empty JSON array (not null), otherwise the UI's `.events.length` throws and
// the whole detail pane — including the flow diagram — fails to render.
func TestCloneEmptyEventsSerializeAsArray(t *testing.T) {
	s := testStore(t)
	// A merge fact creates a survivor flow with no recorded events at all.
	s.ApplyMerge(MergeFact{MergeID: "m-empty", SurvivorTaskID: "merged-empty"})
	f := s.Get("merged-empty")
	if f == nil {
		t.Fatal("Get did not return the merged flow")
	}
	if len(f.Events) != 0 {
		t.Fatalf("expected zero events, got %d", len(f.Events))
	}
	// Get returns a clone; marshal exactly what the HTTP handler writes.
	b, err := json.Marshal(f)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]json.RawMessage
	if err := json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	got := string(out["events"])
	if got != "[]" {
		t.Fatalf("events serialized as %s, want []", got)
	}
	if got := string(out["steps"]); got != "[]" {
		t.Fatalf("steps serialized as %s, want []", got)
	}
}

// A configured early-stop node emits the reserved terminal tag instead of the
// next hop. Such a task is terminated, not completed or failed.
func TestTerminatedFlowStatusAndStats(t *testing.T) {
	s := testStore(t)
	base := time.Now().Add(-time.Minute)
	emit(t, s, "stop-1", "info", "request", "", "s1", base)
	emit(t, s, "stop-1", "info", "response", "200", "s1", base.Add(100*time.Millisecond))
	emit(t, s, "stop-1", "terminated", "request", "", "s2", base.Add(200*time.Millisecond))
	emit(t, s, "stop-1", "terminated", "response", "200", "s2", base.Add(300*time.Millisecond))

	f := s.Get("stop-1")
	if f == nil || f.Status != StatusTerminated {
		t.Fatalf("stopped flow = %+v, want status %s", f, StatusTerminated)
	}
	if got := s.Stats().Terminated; got != 1 {
		t.Errorf("terminated stat = %d, want 1", got)
	}
	if got := s.Stats().Completed; got != 0 {
		t.Errorf("completed stat = %d, want 0", got)
	}
}

func TestTerminatedFlowCapturesServiceAndReason(t *testing.T) {
	s := testStore(t)
	base := time.Now().Add(-time.Minute)
	body := `{"service":"Fusion","stop_tag":"infoInfo","stop_reason":"Fusion (/processInfo)"}`
	stop := flowagent.TraceEvent{
		Phase: "response", Tag: "terminated", TaskID: "stop-2", SpanID: "s2",
		Status: "200", Body: body, Timestamp: base.Add(300 * time.Millisecond),
	}
	if err := s.Apply(stop); err != nil {
		t.Fatal(err)
	}
	f := s.Get("stop-2")
	if f == nil || f.Status != StatusTerminated {
		t.Fatalf("stopped flow = %+v", f)
	}
	if f.StopTag != "infoInfo" || f.StopService != "Fusion" || f.StopReason != "Fusion (/processInfo)" {
		t.Fatalf("stop metadata = %q/%q/%q", f.StopTag, f.StopService, f.StopReason)
	}
}

// An edge retried by the durable workflow engine leaves the failed attempts in
// the trace; the engine's terminal outcome is what decides the tracker status,
// so a recovered run reports completed (not failed) and reaches 100% progress
// without any -pipeline flag.
func TestEngineFlowOutcomeCompletesRetriedFlow(t *testing.T) {
	s, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	emit(t, s, "t-res", "resilience-request", "response", "200", "s1", now)
	emit(t, s, "t-res", "resilience-item", "response", "503", "s2", now.Add(time.Second))
	emit(t, s, "t-res", "resilience-item", "response", "200", "s3", now.Add(2*time.Second))
	emit(t, s, "t-res", "resilience-done", "response", "200", "s4", now.Add(3*time.Second))
	// Before the engine reports back, the injected 503 still reads as a failed hop.
	if got := s.Get("t-res").Status; got != StatusFailed {
		t.Fatalf("trace-only status = %s, want failed", got)
	}
	s.MarkWorkflowOutcome("t-res", "completed")
	f := s.Get("t-res")
	if f.Status != StatusCompleted || f.Stale || f.Progress != 100 || f.Current != "resilience-done" {
		t.Fatalf("recovered flow = status %s stale %v progress %d current %q",
			f.Status, f.Stale, f.Progress, f.Current)
	}
	if f.Steps[1].State != StepError || f.Steps[1].Status != "503" {
		t.Fatalf("failed attempt must stay visible in Call Details: %+v", f.Steps[1])
	}

	// A non-retryable 409 fails the execution: the failed outcome sticks even
	// when another item of the same fan-out tag succeeded afterwards.
	emit(t, s, "t-rej", "resilience-request", "response", "200", "r1", now)
	emit(t, s, "t-rej", "resilience-item", "response", "409", "r2", now.Add(time.Second))
	emit(t, s, "t-rej", "resilience-item", "response", "200", "r3", now.Add(2*time.Second))
	s.MarkWorkflowOutcome("t-rej", "failed")
	if got := s.Get("t-rej").Status; got != StatusFailed {
		t.Fatalf("rejected flow status = %s, want failed", got)
	}
	s.MarkWorkflowOutcome("t-rej", "completed")
	if got := s.Get("t-rej").Status; got != StatusFailed {
		t.Fatalf("failed outcome was not sticky: %s", got)
	}
}

func TestEngineFlowTerminalTagsCompleteTrackerFlows(t *testing.T) {
	s, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"fusion-info", "fanout-done", "resilience-done"} {
		if !s.IsCompleteTag(tag) {
			t.Fatalf("%q must be a terminal tag", tag)
		}
	}
	now := time.Now()
	emit(t, s, "t-batch", "fanout-request", "response", "200", "b1", now)
	emit(t, s, "t-batch", "fanout-item", "response", "200", "b2", now.Add(time.Second))
	emit(t, s, "t-batch", "fanout-item", "response", "200", "b3", now.Add(2*time.Second))
	emit(t, s, "t-batch", "fanout-done", "response", "200", "b4", now.Add(3*time.Second))
	f := s.Get("t-batch")
	if f.Status != StatusCompleted || f.Progress != 100 || f.Stale {
		t.Fatalf("batch flow = status %s progress %d stale %v", f.Status, f.Progress, f.Stale)
	}

	emit(t, s, "t-wait", "fusion-suggestion", "response", "200", "w1", now)
	if got := s.Get("t-wait").Status; got != StatusRunning {
		t.Fatalf("pending manual status = %s, want running", got)
	}
	emit(t, s, "t-wait", "decision", "response", "200", "w2", now.Add(time.Second))
	if got := s.Get("t-wait").Status; got != StatusRunning {
		t.Fatalf("decision-only manual flow status = %s, want running", got)
	}
	emit(t, s, "t-wait", "fusion-info", "response", "200", "w3", now.Add(2*time.Second))
	if got := s.Get("t-wait").Status; got != StatusCompleted {
		t.Fatalf("confirmed manual flow status = %s, want completed", got)
	}
}

// The workflow engine's terminal outcome is authoritative over trace-derived
// status: a wait that times out has no HTTP error hop at all, and a wait that
// completes must not stay running until it turns stale.
func TestMarkWorkflowOutcomeOverridesTrackerStatus(t *testing.T) {
	s, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	emit(t, s, "t-wt", "fusion-suggestion", "response", "200", "w1", now)
	s.MarkWorkflowOutcome("t-wt", "failed")
	f := s.Get("t-wt")
	if f.Status != StatusFailed || f.Stale || f.EndedAt == nil {
		t.Fatalf("timed-out wait = status %s stale %v ended %v", f.Status, f.Stale, f.EndedAt)
	}
	// Terminal outcomes are sticky: a late trace event cannot reopen the flow.
	s.MarkWorkflowOutcome("t-wt", "completed")
	if got := s.Get("t-wt").Status; got != StatusFailed {
		t.Fatalf("outcome was not sticky: status = %s", got)
	}

	emit(t, s, "t-wc", "fusion-suggestion", "response", "200", "w2", now)
	s.MarkWorkflowOutcome("t-wc", "completed")
	if got := s.Get("t-wc"); got.Status != StatusCompleted || got.Progress != 100 {
		t.Fatalf("completed wait = status %s progress %d", got.Status, got.Progress)
	}
	s.MarkWorkflowOutcome("t-wc", "bogus")

	// After a Pod restart the workflow engine hydrates outcomes before the
	// tracker flows are re-created from the PG call log: the outcome must be
	// applied when the flow appears.
	s.MarkWorkflowOutcome("t-late", "completed")
	emit(t, s, "t-late", "fusion-suggestion", "response", "200", "l1", now)
	if got := s.Get("t-late"); got.Status != StatusCompleted || got.WorkflowStatus != "completed" {
		t.Fatalf("late-hydrated flow = status %s workflow_status %q", got.Status, got.WorkflowStatus)
	}
	s.MarkWorkflowOutcome("t-late", "failed")
	if got := s.Get("t-late").Status; got != StatusCompleted {
		t.Fatalf("pending outcome was not sticky: %s", got)
	}
}

func TestNoteWorkflowOutcomeMirrorsIntoStore(t *testing.T) {
	var nilEngine *WorkflowEngine
	nilEngine.noteWorkflowOutcome("t-x", "failed")
	(&WorkflowEngine{}).noteWorkflowOutcome("t-x", "failed")

	store := testStore(t)
	emit(t, store, "t-wait", "fusion-suggestion", "response", "200", "w1", time.Now())
	e := &WorkflowEngine{server: &HTTPServer{store: store}}
	e.noteWorkflowOutcome("t-wait", "timed_out")
	if f := store.Get("t-wait"); f.Status != StatusFailed || f.WorkflowStatus != "timed_out" || f.Stale {
		t.Fatalf("tracker flow = status %s workflow_status %q stale %v", f.Status, f.WorkflowStatus, f.Stale)
	}
}

// Targeted cleanup must remove only the selected tasks from the in-memory
// model and the persisted snapshot, leaving unrelated flows intact.
func TestDeleteFlowsRemovesOnlySelection(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	s, err := NewStore(StoreConfig{Pipeline: []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"}, StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	emit(t, s, "t-keep", "info", "response", "200", "k1", now)
	emit(t, s, "t-drop", "fusion-suggestion", "response", "503", "d1", now)
	s.MarkWorkflowOutcome("t-drop", "failed")

	deleted, err := s.DeleteFlows([]string{"t-drop", "missing"})
	if err != nil {
		t.Fatalf("DeleteFlows: %v", err)
	}
	if deleted != 1 {
		t.Fatalf("deleted = %d, want 1", deleted)
	}
	if f := s.Get("t-drop"); f != nil {
		t.Fatalf("deleted flow still present: %+v", f)
	}
	if f := s.Get("t-keep"); f == nil {
		t.Fatal("unrelated flow was removed")
	}
	// A restart must not resurrect the deleted task from the snapshot.
	reloaded, err := NewStore(StoreConfig{Pipeline: []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"}, StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	if f := reloaded.Get("t-drop"); f != nil {
		t.Fatalf("deleted flow resurrected from snapshot: %+v", f)
	}
	if f := reloaded.Get("t-keep"); f == nil {
		t.Fatal("surviving flow missing from snapshot")
	}
}

// A retried resilience item is an expected intermediate 503 inside a running
// durable workflow: the tracker must keep reporting "running" until the engine
// publishes a terminal outcome, then mirror that outcome.
func TestActiveWorkflowHidesIntermediateRetryFailure(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{
			{"resilience-request", "resilience-item", "resilience-done"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	s.MarkWorkflowRunning("t-res")
	emit(t, s, "t-res", "resilience-request", "response", "200", "r1", now)
	emit(t, s, "t-res", "resilience-item", "response", "503", "r2", now.Add(time.Second))
	if f := s.Get("t-res"); f.Status != StatusRunning || f.WorkflowStatus != "running" {
		t.Fatalf("mid-retry flow = status %s workflow_status %q, want running", f.Status, f.WorkflowStatus)
	}
	s.MarkWorkflowOutcome("t-res", "completed")
	if f := s.Get("t-res"); f.Status != StatusCompleted || f.WorkflowStatus != "completed" {
		t.Fatalf("terminal flow = status %s workflow_status %q, want completed", f.Status, f.WorkflowStatus)
	}

	// Without an active/workflow outcome a 503 hop still fails the task (route
	// regressions and other pre-workflow failures must stay visible).
	emit(t, s, "t-plain", "resilience-request", "response", "503", "p1", now)
	if f := s.Get("t-plain"); f.Status != StatusFailed {
		t.Fatalf("plain 503 flow = status %s, want failed", f.Status)
	}
}

// A failed execution's last_error (wait timeout, workflow deadline, child
// workflow failure, ...) must travel with the terminal outcome so the UI can
// explain the failure instead of showing a bare "failed".
func TestMarkWorkflowOutcomeCarriesFailureReason(t *testing.T) {
	s, err := NewStore(StoreConfig{})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	emit(t, s, "t-why", "fusion-suggestion", "response", "200", "w1", now)
	s.MarkWorkflowOutcome("t-why", "failed", "wait timed out: node-info-assessment-wait")
	if got := s.Get("t-why").Error; got != "wait timed out: node-info-assessment-wait" {
		t.Fatalf("error = %q", got)
	}

	// A later sync fills in the reason when the first terminal transition
	// arrived without one (live event beat the last_error UPDATE).
	emit(t, s, "t-why2", "fusion-suggestion", "response", "200", "w2", now)
	s.MarkWorkflowOutcome("t-why2", "failed")
	s.MarkWorkflowOutcome("t-why2", "failed", "child workflow c1 failed: wait timed out")
	if got := s.Get("t-why2").Error; got != "child workflow c1 failed: wait timed out" {
		t.Fatalf("late error = %q", got)
	}

	// Outcome + reason recorded before the flow exists (restart hydration).
	s.MarkWorkflowOutcome("t-why3", "timed_out", "workflow timeout exceeded")
	emit(t, s, "t-why3", "fusion-suggestion", "response", "200", "w3", now)
	if got := s.Get("t-why3"); got.WorkflowStatus != "timed_out" || got.Error != "workflow timeout exceeded" {
		t.Fatalf("late-hydrated outcome = %q / %q", got.WorkflowStatus, got.Error)
	}
}

func TestTerminalFlowTTLEviction(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipeline:    []string{"info", "complete"},
		TerminalTTL: 10 * time.Minute,
		MaxFlows:    10,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	emit(t, s, "old-done", "complete", "response", "200", "o1", now.Add(-30*time.Minute))
	emit(t, s, "recent-done", "complete", "response", "200", "r1", now)
	emit(t, s, "old-running", "info", "request", "", "u1", now.Add(-30*time.Minute))
	// A new event triggers eviction of terminal flows past TTL while keeping
	// older running flows and recent terminal flows.
	emit(t, s, "trigger", "info", "request", "", "t1", now)
	s.EvictTerminal()
	if s.Get("old-done") != nil {
		t.Fatal("old terminal flow was not evicted")
	}
	if s.Get("recent-done") == nil || s.Get("old-running") == nil {
		t.Fatal("recent terminal or old running flow was evicted unexpectedly")
	}
}

func TestMaxFlowsCap(t *testing.T) {
	s, err := NewStore(StoreConfig{
		Pipeline:    []string{"info", "complete"},
		TerminalTTL: 24 * time.Hour,
		MaxFlows:    3,
	})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	for i := 0; i < 5; i++ {
		emit(t, s, fmt.Sprintf("cap-%d", i), "complete", "response", "200", fmt.Sprintf("s%d", i), now.Add(time.Duration(i)*time.Second))
	}
	if got := len(s.order); got != 3 {
		t.Fatalf("flows = %d, want 3", got)
	}
	if s.Get("cap-0") != nil || s.Get("cap-1") != nil || s.Get("cap-4") == nil {
		t.Fatalf("unexpected eviction: order=%v", s.order)
	}
}
