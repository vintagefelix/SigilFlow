package engine

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

func sagaTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{
			{"reserve-stock", "charge-payment", "redeem-coupon", SagaCommitTag},
			{SagaTriggerTag, "restore-coupon", "refund-payment", "release-stock", CompensatedTag},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

type fakeSagaDecisionStore struct {
	executions []*pgstore.WorkflowExecution
	history    map[string][]*pgstore.HistoryEvent
	tasks      []*pgstore.ActivityTask
	seen       map[string]bool
}

func newFakeSagaDecisionStore() *fakeSagaDecisionStore {
	return &fakeSagaDecisionStore{
		history: map[string][]*pgstore.HistoryEvent{},
		seen:    map[string]bool{},
	}
}

func (f *fakeSagaDecisionStore) ListRunningExecutions(_ context.Context, flowType string, _ int) ([]*pgstore.WorkflowExecution, error) {
	var out []*pgstore.WorkflowExecution
	for _, ex := range f.executions {
		if flowType == "" || ex.FlowType == flowType {
			out = append(out, ex)
		}
	}
	return out, nil
}

func (f *fakeSagaDecisionStore) ListHistory(_ context.Context, workflowID string, _ int) ([]*pgstore.HistoryEvent, error) {
	return f.history[workflowID], nil
}

func (f *fakeSagaDecisionStore) EnqueueActivity(_ context.Context, t *pgstore.ActivityTask) (bool, error) {
	if f.seen[t.TaskID] {
		return false, nil
	}
	f.seen[t.TaskID] = true
	f.tasks = append(f.tasks, t)
	return true, nil
}

func sagaForwardHistory(taskID, txID string, statuses map[string]string) []*pgstore.HistoryEvent {
	base := time.Date(2026, 12, 27, 10, 0, 0, 0, time.UTC)
	body := `{"flow":"saga","order_id":"ORD-1","saga_fail_branch":"payment"}`
	var events []*pgstore.HistoryEvent
	for i, def := range sagaCoordinatorSteps {
		status := statuses[def.Tag]
		span := "sp-" + def.Branch
		at := base.Add(time.Duration(i) * 100 * time.Millisecond)
		reqAttrs, _ := json.Marshal(map[string]any{
			"headers": map[string]string{flowclient.HeaderTransactionID: txID},
			"body":    body,
		})
		respAttrs, _ := json.Marshal(map[string]any{
			"http_status": status,
			"headers":     map[string]string{flowclient.HeaderTransactionID: txID},
			"body":        body,
		})
		events = append(events,
			&pgstore.HistoryEvent{
				WorkflowID: taskID, RunID: "1", EventID: span + ":request:" + def.Tag,
				EventType: pgstore.EventActivityTaskScheduled, Tag: def.Tag,
				SpanID: span, ParentSpanID: "root", Attributes: reqAttrs, OccurredAt: at,
			},
			&pgstore.HistoryEvent{
				WorkflowID: taskID, RunID: "1", EventID: span + ":response:" + def.Tag,
				EventType: statusEventType(status), Tag: def.Tag,
				SpanID: span, ParentSpanID: "root", Attributes: respAttrs, OccurredAt: at.Add(50 * time.Millisecond),
			},
		)
	}
	return events
}

func statusEventType(status string) string {
	if len(status) == 0 || status[0] != '2' {
		return pgstore.EventActivityTaskFailed
	}
	return pgstore.EventActivityTaskCompleted
}

func TestSagaCoordinatorSchedulesCommitWhenAllForwardStepsSucceed(t *testing.T) {
	store := newFakeSagaDecisionStore()
	const taskID = "t-saga-ok"
	store.executions = []*pgstore.WorkflowExecution{{WorkflowID: taskID, RunID: "1", FlowType: "saga", Status: "running"}}
	store.history[taskID] = sagaForwardHistory(taskID, "tx-saga-1", map[string]string{
		"reserve-stock": "200", "charge-payment": "200", "redeem-coupon": "200",
	})
	coord := newSagaCoordinator(store, nil)
	coord.Scan(context.Background())
	if len(store.tasks) != 1 {
		t.Fatalf("scheduled %d activities, want 1", len(store.tasks))
	}
	task := store.tasks[0]
	if task.TaskID != "saga:decision:"+taskID || task.Kind != "saga" || task.Tag != SagaCommitTag {
		t.Fatalf("unexpected saga decision task: %+v", task)
	}
	if got := headerValueFold(task.Headers, flowclient.HeaderTransactionID); got != "tx-saga-1" {
		t.Errorf("decision transaction id = %q, want tx-saga-1", got)
	}
	var body map[string]any
	if err := json.Unmarshal([]byte(task.Body), &body); err != nil {
		t.Fatal(err)
	}
	if body[SagaResultField] != "order_confirmed" || body["order_id"] != "ORD-1" {
		t.Fatalf("decision body = %s", task.Body)
	}
	// The deterministic task id makes a second scan a no-op.
	coord.Scan(context.Background())
	if len(store.tasks) != 1 {
		t.Fatalf("duplicate decision scheduled %d activities, want 1", len(store.tasks))
	}
}

func TestSagaCoordinatorSchedulesTriggerOnPartialFailure(t *testing.T) {
	store := newFakeSagaDecisionStore()
	const taskID = "t-saga-fail"
	store.executions = []*pgstore.WorkflowExecution{{WorkflowID: taskID, RunID: "1", FlowType: "saga", Status: "running"}}
	store.history[taskID] = sagaForwardHistory(taskID, "tx-saga-1", map[string]string{
		"reserve-stock": "200", "charge-payment": "500", "redeem-coupon": "200",
	})
	coord := newSagaCoordinator(store, nil)
	coord.Scan(context.Background())
	if len(store.tasks) != 1 || store.tasks[0].Tag != SagaTriggerTag {
		t.Fatalf("scheduled tasks = %+v, want one %s", store.tasks, SagaTriggerTag)
	}
	var parsed map[string]any
	if err := json.Unmarshal([]byte(store.tasks[0].Body), &parsed); err != nil {
		t.Fatal(err)
	}
	results, ok := parsed[SagaResultsField].(map[string]any)
	if !ok || len(results) != 3 {
		t.Fatalf("missing %s in trigger payload: %s", SagaResultsField, store.tasks[0].Body)
	}
	pay, _ := results["payment"].(map[string]any)
	stock, _ := results["stock"].(map[string]any)
	if pay["failed"] != true || stock["failed"] != false {
		t.Fatalf("branch results incorrect: %s", store.tasks[0].Body)
	}
}

func TestSagaCoordinatorWaitsForAllForwardBranches(t *testing.T) {
	events := sagaForwardHistory("t-partial", "tx-partial", map[string]string{
		"reserve-stock": "200", "charge-payment": "200", "redeem-coupon": "200",
	})
	// Drop the coupon response: the decision must wait.
	var cut []*pgstore.HistoryEvent
	for _, ev := range events {
		if ev.Tag == "redeem-coupon" && ev.EventType != pgstore.EventActivityTaskScheduled {
			continue
		}
		cut = append(cut, ev)
	}
	if _, ok := planSagaDecision(cut); ok {
		t.Fatal("decision must wait until all three forward branches respond")
	}
}
