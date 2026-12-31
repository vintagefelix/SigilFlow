package joinagent

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

type captureEmitter struct {
	mu      sync.Mutex
	actions []Action
}

func (e *captureEmitter) Emit(a Action) error {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.actions = append(e.actions, a)
	return nil
}

func (e *captureEmitter) snapshot() []Action {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]Action(nil), e.actions...)
}

func TestFanoutDispatchesBranchesWithTraceHeaders(t *testing.T) {
	var mu sync.Mutex
	type call struct {
		path, task, span, parent string
	}
	var calls []call
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, call{
			path:   r.URL.Path,
			task:   r.Header.Get(flowclient.HeaderTaskID),
			span:   r.Header.Get(flowclient.HeaderSpanID),
			parent: r.Header.Get(flowclient.HeaderParentSpanID),
		})
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	store := testStore(t, StoreConfig{})
	emitter := &captureEmitter{}
	agent := NewAgent(store, emitter, envoy.URL)

	req := httptest.NewRequest(http.MethodPost, "/fanout",
		bytes.NewBufferString(`{"source":"sensor"}`))
	req.Header.Set(flowclient.HeaderTaskID, "task-1")
	req.Header.Set(flowclient.HeaderSpanID, "split-span")
	req.Header.Set(BranchesHeader, "b1,b2,b3")
	rec := httptest.NewRecorder()
	agent.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("fanout status %d: %s", rec.Code, rec.Body.String())
	}

	mu.Lock()
	defer mu.Unlock()
	if len(calls) != 3 {
		t.Fatalf("got %d branch calls, want 3", len(calls))
	}
	seen := make(map[string]bool)
	for _, c := range calls {
		if !strings.HasPrefix(c.path, "/output/b") {
			t.Errorf("unexpected path %q", c.path)
		}
		seen[c.path] = true
		if c.task != "task-1" || c.parent != "split-span" {
			t.Errorf("bad trace headers on %s: task=%s parent=%s", c.path, c.task, c.parent)
		}
		if c.span == "" || c.span == "split-span" {
			t.Errorf("branch span not regenerated on %s: %q", c.path, c.span)
		}
	}
	if len(seen) != 3 {
		t.Fatalf("branches dispatched: %v", seen)
	}
	if j := store.Get("task-1"); j == nil || j.Status != StatusWaiting || len(j.Expected) != 3 {
		t.Fatalf("join not registered before fanout: %+v", j)
	}
	if len(emitter.snapshot()) != 0 {
		t.Fatal("fanout itself must not emit the next tag")
	}
}
