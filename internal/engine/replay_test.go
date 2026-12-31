// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

type capturedReplay struct {
	mu      sync.Mutex
	method  string
	path    string
	headers http.Header
	body    []byte
}

func (c *capturedReplay) handler(t *testing.T) http.HandlerFunc {
	t.Helper()
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.method, c.path, c.headers, c.body = r.Method, r.URL.Path, r.Header.Clone(), b
		c.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	}
}

func (c *capturedReplay) snapshot() (string, string, http.Header, []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.method, c.path, c.headers, c.body
}

func replayStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(StoreConfig{
		Pipelines: [][]string{
			{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
			{"image", "imageInfo", "img-suggestion", "img-decision", "img-fusion-info"},
		},
		MaxEvents: 50,
	})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Minute)
	add := func(task, tag, span, parent, body string, i int) {
		if err := s.Apply(flowagent.TraceEvent{
			Phase: "request", Tag: tag, TaskID: task, SpanID: span, ParentSpanID: parent,
			Method: "POST", Path: "/output/" + tag, Body: body, Timestamp: base.Add(time.Duration(i) * time.Second),
		}); err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(flowagent.TraceEvent{
			Phase: "response", Tag: tag, TaskID: task, SpanID: span, ParentSpanID: parent,
			Method: "POST", Path: "/output/" + tag, Status: "200", Body: `{"ok":true}`,
			Timestamp: base.Add(time.Duration(i)*time.Second + 100*time.Millisecond),
		}); err != nil {
			t.Fatal(err)
		}
	}
	add("task-original", "info", "sp-1", "root", `{"flow":"info","source":"ingest"}`, 0)
	add("task-original", "infoInfo", "sp-2", "sp-1", `{"flow":"info","stage":"algorithm"}`, 1)
	add("task-original", "rd-suggestion", "sp-3", "sp-2", `{"flow":"info","stage":"candidateInfo"}`, 2)
	add("task-original", "rd-decision", "sp-4", "sp-3", `{"flow":"info","stage":"decision"}`, 3)
	add("task-original", "rd-fusion-info", "sp-5", "sp-4", `{"flow":"info","stage":"fusionInfo","fanout_target":"assessment"}`, 4)
	add("task-original", "rd-fusion-info", "sp-6", "sp-4", `{"flow":"info","stage":"fusionInfo","fanout_target":"distribution"}`, 5)
	return s
}

func replayServer(t *testing.T, store *Store, cap *capturedReplay) http.Handler {
	t.Helper()
	upstream := httptest.NewServer(cap.handler(t))
	t.Cleanup(upstream.Close)
	return NewHTTPServer(store).WithReplay(ReplayConfig{
		OutputURL:  upstream.URL,
		IngestURL:  upstream.URL + "/ingest",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	}).Handler()
}

func postReplay(t *testing.T, h http.Handler, task, body string) (int, replayResponse) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/flows/"+task+"/replay", strings.NewReader(body)))
	var out replayResponse
	_ = json.Unmarshal(w.Body.Bytes(), &out)
	return w.Code, out
}

func TestReplayFromAnyNodeReissuesTheRecordedCall(t *testing.T) {
	store := replayStore(t)
	cap := &capturedReplay{}
	h := replayServer(t, store, cap)

	// new_task:true is kept in the API for compatibility but must be ignored.
	code, out := postReplay(t, h, "task-original", `{"spanid":"sp-3","new_task":true}`)
	if code != http.StatusOK {
		t.Fatalf("status = %d, body = %+v", code, out)
	}
	if out.TaskID != "task-original" {
		t.Errorf("replay must keep the original taskid, got %q", out.TaskID)
	}
	if out.ReplayOf != "task-original" || out.From != "rd-suggestion" || out.Tag != "rd-suggestion" || out.Mode != "same" {
		t.Errorf("unexpected replay result: %+v", out)
	}
	if out.RunID == "" {
		t.Errorf("replay response missing run id: %+v", out)
	}
	if out.DownstreamStatus != 200 {
		t.Errorf("downstream status = %d", out.DownstreamStatus)
	}
	method, path, headers, body := cap.snapshot()
	if method != http.MethodPost || path != "/output/rd-suggestion" {
		t.Errorf("replayed request = %s %s", method, path)
	}
	if headers.Get("taskid") != out.TaskID || headers.Get("spanid") != out.SpanID {
		t.Errorf("flow headers not forwarded: %v", headers)
	}
	if headers.Get("parent-spanid") != "sp-2" {
		t.Errorf("parent spanid = %q, want sp-2", headers.Get("parent-spanid"))
	}
	if !strings.Contains(string(body), `"replay_of":"task-original"`) ||
		!strings.Contains(string(body), `"replay_from":"rd-suggestion"`) ||
		!strings.Contains(string(body), `"replay_run":"`+out.RunID+`"`) ||
		!strings.Contains(string(body), `"stage":"candidateInfo"`) {
		t.Errorf("replay body lost metadata or original payload: %s", body)
	}
}

func TestReplayFromFirstNodeUsesIngest(t *testing.T) {
	store := replayStore(t)
	cap := &capturedReplay{}
	h := replayServer(t, store, cap)

	code, out := postReplay(t, h, "task-original", `{"entry":true,"spanid":"sp-1","new_task":true}`)
	if code != http.StatusOK || out.From != "ingest" || out.TaskID != "task-original" {
		t.Fatalf("status = %d, out = %+v", code, out)
	}
	_, path, headers, body := cap.snapshot()
	if path != "/ingest" {
		t.Errorf("entry replay path = %q, want /ingest", path)
	}
	if headers.Get("parent-spanid") != "" {
		t.Errorf("entry replay must not carry a parent span: %q", headers.Get("parent-spanid"))
	}
	if !strings.Contains(string(body), `"flow":"info"`) {
		t.Errorf("entry replay lost the flow marker: %s", body)
	}
}

func TestReplayForwardsFanoutCondition(t *testing.T) {
	store := replayStore(t)
	cap := &capturedReplay{}
	h := replayServer(t, store, cap)

	if code, out := postReplay(t, h, "task-original", `{"spanid":"sp-5"}`); code != http.StatusOK {
		t.Fatalf("status = %d, out = %+v", code, out)
	}
	_, _, headers, _ := cap.snapshot()
	if headers.Get("x-fanout") != "assessment" {
		t.Errorf("x-fanout = %q, want assessment", headers.Get("x-fanout"))
	}

	if code, out := postReplay(t, h, "task-original", `{"spanid":"sp-6"}`); code != http.StatusOK {
		t.Fatalf("status = %d, out = %+v", code, out)
	}
	_, _, headers, _ = cap.snapshot()
	if headers.Get("x-fanout") != "distribution" {
		t.Errorf("x-fanout = %q, want distribution", headers.Get("x-fanout"))
	}
}

func TestReplayIgnoresExplicitNewTaskRequest(t *testing.T) {
	store := replayStore(t)
	cap := &capturedReplay{}
	h := replayServer(t, store, cap)

	code, out := postReplay(t, h, "task-original", `{"spanid":"sp-2","new_task":true}`)
	if code != http.StatusOK || out.TaskID != "task-original" || out.Mode != "same" {
		t.Fatalf("status = %d, out = %+v", code, out)
	}
	_, _, headers, body := cap.snapshot()
	if headers.Get("taskid") != "task-original" || !strings.Contains(string(body), `"replay_mode":"same"`) {
		t.Errorf("same-task replay not marked: headers=%v body=%s", headers, body)
	}
}

func TestReplayRejectsUnknownTask(t *testing.T) {
	h := replayServer(t, replayStore(t), &capturedReplay{})
	code, _ := postReplay(t, h, "does-not-exist", `{"spanid":"sp-2"}`)
	if code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", code)
	}
}

func TestReplayConfigIsExposed(t *testing.T) {
	h := replayServer(t, replayStore(t), &capturedReplay{})
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/replay/config", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "output_url") {
		t.Fatalf("status = %d, body = %s", w.Code, w.Body.String())
	}
}

func TestStoreReplayReplacesOnlyTheTail(t *testing.T) {
	s, err := NewStore(StoreConfig{Pipeline: []string{
		"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info",
	}})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Minute)
	apply := func(task, tag, span, body string, at time.Time) {
		t.Helper()
		for _, ev := range []flowagent.TraceEvent{
			{Phase: "request", Tag: tag, TaskID: task, SpanID: span, Method: "POST",
				Path: "/output/" + tag, Body: body, Timestamp: at},
			{Phase: "response", Tag: tag, TaskID: task, SpanID: span, Method: "POST",
				Path: "/output/" + tag, Status: "200", Body: `{"ok":true}`, Timestamp: at.Add(100 * time.Millisecond)},
		} {
			if err := s.Apply(ev); err != nil {
				t.Fatal(err)
			}
		}
	}
	spans := func(f *Flow) []string {
		out := make([]string, 0, len(f.Steps))
		for _, st := range f.Steps {
			out = append(out, st.SpanID)
		}
		return out
	}
	body := func(from, run string) string {
		b, _ := json.Marshal(map[string]any{
			"flow": "info", "replay_of": "task-original", "replay_from": from,
			"replay_mode": "same", "replay_run": run,
		})
		return string(b)
	}

	tags := []string{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"}
	originalSpans := []string{"sp-1", "sp-2", "sp-3", "sp-4", "sp-5"}
	for i, tag := range tags {
		apply("task-original", tag, originalSpans[i], `{"flow":"info"}`, base.Add(time.Duration(i)*time.Second))
	}
	if got := len(s.Get("task-original").Steps); got != 5 {
		t.Fatalf("original steps = %d, want 5", got)
	}

	// Re-run from infoInfo: info must survive; infoInfo and everything after it is rebuilt.
	apply("task-original", "infoInfo", "sp-run-1a", body("infoInfo", "run-1"), base.Add(10*time.Second))
	apply("task-original", "rd-suggestion", "sp-run-1b", body("infoInfo", "run-1"), base.Add(11*time.Second))
	f := s.Get("task-original")
	want := []string{"sp-1", "sp-run-1a", "sp-run-1b"}
	if got := spans(f); len(got) != len(want) || got[0] != want[0] || got[1] != want[1] || got[2] != want[2] {
		t.Fatalf("after run-1 spans = %v, want %v", got, want)
	}
	if f.ReplayRun != "run-1" || f.ReplayFrom != "infoInfo" || f.ReplayMode != "same" {
		t.Fatalf("replay markers lost: %+v", f)
	}
	for _, ev := range f.Events {
		if ev.SpanID != "sp-1" && ev.SpanID != "sp-run-1a" && ev.SpanID != "sp-run-1b" {
			t.Fatalf("stale event from span %s survived run-1", ev.SpanID)
		}
	}
	if !hasEventSpan(f, "sp-1") {
		t.Fatal("upstream info events were dropped by the partial re-run")
	}

	// Re-run further downstream: the whole latest prefix (including run-1's
	// infoInfo/rd-suggestion) is kept; only rd-decision onward is replaced.
	apply("task-original", "rd-decision", "sp-run-2a", body("rd-decision", "run-2"), base.Add(20*time.Second))
	apply("task-original", "rd-fusion-info", "sp-run-2b", body("rd-decision", "run-2"), base.Add(21*time.Second))
	f = s.Get("task-original")
	want = []string{"sp-1", "sp-run-1a", "sp-run-1b", "sp-run-2a", "sp-run-2b"}
	if got := spans(f); len(got) != len(want) {
		t.Fatalf("after run-2 spans = %v, want %v", got, want)
	}
	for i := range want {
		if f.Steps[i].SpanID != want[i] {
			t.Fatalf("after run-2 spans = %v, want %v", spans(f), want)
		}
	}
	if f.ReplayRun != "run-2" || f.ReplayFrom != "rd-decision" {
		t.Fatalf("second replay markers lost: %+v", f)
	}

	// A full re-run from Ingestion is the only case that clears everything.
	apply("task-original", "info", "sp-run-3", body("ingest", "run-3"), base.Add(30*time.Second))
	f = s.Get("task-original")
	if len(f.Steps) != 1 || f.Steps[0].SpanID != "sp-run-3" {
		t.Fatalf("after full re-run spans = %v, want [sp-run-3]", spans(f))
	}
}

func TestStoreReplayKeepsUntouchedFanoutBranch(t *testing.T) {
	s, err := NewStore(StoreConfig{Pipeline: []string{
		"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info",
	}})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Minute)
	apply := func(tag, span, body string, at time.Time) {
		t.Helper()
		for _, ev := range []flowagent.TraceEvent{
			{Phase: "request", Tag: tag, TaskID: "task-fanout", SpanID: span, Method: "POST",
				Path: "/output/" + tag, Body: body, Timestamp: at},
			{Phase: "response", Tag: tag, TaskID: "task-fanout", SpanID: span, Method: "POST",
				Path: "/output/" + tag, Status: "200", Body: `{"ok":true}`, Timestamp: at.Add(100 * time.Millisecond)},
		} {
			if err := s.Apply(ev); err != nil {
				t.Fatal(err)
			}
		}
	}
	orig := `{"flow":"info"}`
	for i, tag := range []string{"info", "infoInfo", "rd-suggestion", "rd-decision"} {
		apply(tag, "sp-"+string(rune('1'+i)), orig, base.Add(time.Duration(i)*time.Second))
	}
	apply("rd-fusion-info", "sp-assess", `{"flow":"info","fanout_target":"assessment"}`, base.Add(4*time.Second))
	apply("rd-fusion-info", "sp-dist", `{"flow":"info","fanout_target":"distribution"}`, base.Add(5*time.Second))
	if got := len(s.Get("task-fanout").Steps); got != 6 {
		t.Fatalf("original steps = %d, want 6", got)
	}

	replay := `{"flow":"info","replay_of":"task-fanout","replay_from":"rd-fusion-info",` +
		`"replay_mode":"same","replay_run":"run-fanout","fanout_target":"assessment"}`
	apply("rd-fusion-info", "sp-new-assess", replay, base.Add(10*time.Second))

	f := s.Get("task-fanout")
	spans := make(map[string]bool, len(f.Steps))
	for _, st := range f.Steps {
		spans[st.SpanID] = true
	}
	for _, want := range []string{"sp-1", "sp-2", "sp-3", "sp-4", "sp-dist", "sp-new-assess"} {
		if !spans[want] {
			t.Errorf("span %s missing after assessment replay; got %v", want, spans)
		}
	}
	if spans["sp-assess"] {
		t.Error("old assessment call survived its own replay")
	}
	if len(f.Steps) != 6 {
		t.Errorf("steps = %d, want 6 (4 upstream + sibling branch + replayed branch)", len(f.Steps))
	}
	if !hasEventSpan(f, "sp-dist") {
		t.Error("untouched distribution branch events were dropped")
	}
	if hasEventSpan(f, "sp-assess") {
		t.Error("old assessment branch events survived")
	}
}

func hasEventSpan(f *Flow, span string) bool {
	for _, ev := range f.Events {
		if ev.SpanID == span {
			return true
		}
	}
	return false
}

// A replay from a mid-chain tag must keep the task's entry hops, otherwise
// the read model looks like a full restart from the first node.
func TestTrimForReplayKeepsUpstreamHops(t *testing.T) {
	s, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	base := time.Now().Add(-time.Minute)
	apply := func(tag, span, body string, at time.Time) {
		t.Helper()
		for _, ev := range []flowagent.TraceEvent{
			{Phase: "request", Tag: tag, TaskID: "task-info", SpanID: span, Method: "POST",
				Path: "/output/" + tag, Body: body, Timestamp: at},
			{Phase: "response", Tag: tag, TaskID: "task-info", SpanID: span, Method: "POST",
				Path: "/output/" + tag, Status: "200", Body: `{"ok":true}`, Timestamp: at.Add(100 * time.Millisecond)},
		} {
			if err := s.Apply(ev); err != nil {
				t.Fatal(err)
			}
		}
	}
	original := []struct{ tag, span string }{
		{"info", "sp-1"}, {"infoInfo", "sp-2"}, {"fusion-suggestion", "sp-3"},
		{"decision", "sp-4"}, {"fusion-info", "sp-5"},
	}
	for i, st := range original {
		apply(st.tag, st.span, `{"flow":"info"}`, base.Add(time.Duration(i)*time.Second))
	}
	replayBody := `{"flow":"info","replay_of":"task-info","replay_from":"fusion-suggestion","replay_mode":"same","replay_run":"run-1"}`
	apply("fusion-suggestion", "sp-run", replayBody, base.Add(10*time.Second))
	f := s.Get("task-info")
	want := []string{"sp-1", "sp-2", "sp-run"}
	got := make([]string, 0, len(f.Steps))
	for _, st := range f.Steps {
		got = append(got, st.SpanID)
	}
	if len(got) != len(want) {
		t.Fatalf("steps after convergent replay = %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("steps after convergent replay = %v, want %v", got, want)
		}
	}
}

func TestReplayBlocksManualWaitingNode(t *testing.T) {
	store := replayStore(t)
	store.mu.Lock()
	f := store.flows["task-original"]
	f.Status = StatusRunning
	f.Current = "rd-suggestion"
	store.mu.Unlock()

	cap := &capturedReplay{}
	upstream := httptest.NewServer(cap.handler(t))
	t.Cleanup(upstream.Close)
	srv := NewHTTPServer(store).WithReplay(ReplayConfig{
		OutputURL:  upstream.URL,
		IngestURL:  upstream.URL + "/ingest",
		HTTPClient: &http.Client{Timeout: 5 * time.Second},
	})
	m := &NodeRetryManager{}
	m.modes.Store(DefaultNodeModes().normalized())
	m.tagServices.Store(map[string][]string{
		"rd-suggestion": {"info-assessment-service"},
		"infoInfo":      {"fusion-service"},
	})
	m.policies.Store(map[string]nodePolicy{
		"info-assessment-service": {Mode: NodeModeManual},
	})
	srv.nodeRetry = m

	w := httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/flows/task-original/replay", strings.NewReader(`{"spanid":"sp-3"}`)))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "awaiting a human decision") {
		t.Fatalf("replay of MANUAL waiting step = %d %s, want 400 with human-decision message", w.Code, w.Body.String())
	}
	// The MANUAL node's downstream call is also blocked while the decision is
	// pending, so a replay cannot skip human confirmation.
	w = httptest.NewRecorder()
	srv.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/flows/task-original/replay", strings.NewReader(`{"spanid":"sp-4"}`)))
	if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "awaiting a human decision") {
		t.Fatalf("replay of MANUAL downstream call while waiting = %d %s, want 400", w.Code, w.Body.String())
	}
	// An AUTO step of the same waiting task is still replayable.
	if code, _ := postReplay(t, srv.Handler(), "task-original", `{"spanid":"sp-2"}`); code != http.StatusOK {
		t.Fatalf("replay of AUTO step = %d, want 200", code)
	}
	// After the human confirms, the flow moves past the MANUAL node and both
	// its inbound call and its confirmed decision call become replayable.
	store.mu.Lock()
	store.flows["task-original"].Current = "rd-decision"
	store.mu.Unlock()
	if code, _ := postReplay(t, srv.Handler(), "task-original", `{"spanid":"sp-4"}`); code != http.StatusOK {
		t.Fatalf("replay of MANUAL node after confirmation = %d, want 200", code)
	}
	_, path, _, body := cap.snapshot()
	if path != "/output/rd-decision" {
		t.Fatalf("replay target = %s, want /output/rd-decision", path)
	}
	if !strings.Contains(string(body), `"replay_skip_manual":"true"`) {
		t.Fatalf("replay body missing replay_skip_manual: %s", body)
	}
	if code, _ := postReplay(t, srv.Handler(), "task-original", `{"spanid":"sp-3"}`); code != http.StatusOK {
		t.Fatalf("replay of MANUAL inbound call after confirmation = %d, want 200", code)
	}
	_, path, _, body = cap.snapshot()
	if path != "/output/rd-suggestion" {
		t.Fatalf("replay target = %s, want /output/rd-suggestion", path)
	}
	// Entering the MANUAL node must NOT skip human confirmation: the operator
	// has to confirm the new assessment before the flow can continue.
	if strings.Contains(string(body), `"replay_skip_manual"`) {
		t.Fatalf("replay into MANUAL node must not carry replay_skip_manual: %s", body)
	}
	// A stale marker in the recorded body is stripped rather than propagated.
	store.mu.Lock()
	for i := range store.flows["task-original"].Steps {
		if store.flows["task-original"].Steps[i].SpanID == "sp-3" {
			store.flows["task-original"].Steps[i].RequestBody = `{"flow":"info","replay_skip_manual":"true"}`
		}
	}
	store.mu.Unlock()
	if code, _ := postReplay(t, srv.Handler(), "task-original", `{"spanid":"sp-3"}`); code != http.StatusOK {
		t.Fatalf("replay of MANUAL inbound call with stale marker = %d, want 200", code)
	}
	_, _, _, body = cap.snapshot()
	if strings.Contains(string(body), `"replay_skip_manual"`) {
		t.Fatalf("stale replay_skip_manual leaked into replay body: %s", body)
	}
}

func TestStoreLabelsReplayedFlows(t *testing.T) {
	s, err := NewStore(StoreConfig{Pipeline: []string{"info", "rd-fusion-info"}})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"flow":"info","replay_of":"task-original","replay_from":"infoInfo","replay_mode":"new"}`
	if err := s.Apply(flowagent.TraceEvent{
		Phase: "request", Tag: "infoInfo", TaskID: "task-replay", SpanID: "sp-new",
		Method: "POST", Path: "/output/infoInfo", Body: body, Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	f := s.Get("task-replay")
	if f.ReplayOf != "task-original" || f.ReplayFrom != "infoInfo" || f.ReplayMode != "new" {
		t.Fatalf("replay markers not applied: %+v", f)
	}
	// The marker must survive a restart of the read model.
	b, _ := json.Marshal(f)
	var roundTrip Flow
	if err := json.Unmarshal(b, &roundTrip); err != nil || roundTrip.ReplayOf != "task-original" {
		t.Fatalf("replay markers lost in JSON: %v %+v", err, roundTrip)
	}
}
