// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLaunchPageAndFlowButtons(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/launch", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("GET /launch = %d", w.Code)
	}
	body := w.Body.String()
	for _, want := range []string{
		`data-flow="info"`, `data-flow="saga"`,
		`id="countInput"`, `type="number"`, `min="1"`, `max="100"`, `value="3"`,
		`id="mergeCountInput"`, `id="priorityInput"`, `merge_count: mergeCount`, `Tasks allowed to merge`, `(0 = none, or 2 to task count)`,
		`/api/v1/demo/launch/stream`, `r.body.getReader()`, `ev.type === "progress"`,
		`index.html?task=`, `id="resultLine"`,
		`id="resetFormBtn"`, `id="clearAllBtn"`, `/api/v1/demo/clear`,
		`id="stopTagInput"`, `Stop at node`, `/api/v1/demo/stop-tags`,
		`stop_tag: $("stopTagInput").value`,
		`window.confirm(`, `Clear all data permanently deletes every task from PostgreSQL and`,
		`pending assessments`, `d.assessments`,
		`Launch stream interrupted after`, `doneReceived = true;`,
		`data-flow="info">Manual Process`, `data-flow="saga">Saga Process`, `data-flow="batch"`, `data-flow="resilience"`,
		`id="autoConfirmInput"`, `id="manualTimeoutInput"`, `id="batchSizeInput"`, `id="retryModeInput"`,
		`autoConfirmTasks`,
		`id="scheduleBtn"`, `id="scheduleList"`, `id="scheduleEveryInput"`, `/api/v1/schedules`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/launch is missing %q", want)
		}
	}
	for _, gone := range []string{
		`id="groupInput"`, `id="genGroupBtn"`, `id="groupFilter"`, `group:`, `Group label`,
	} {
		if strings.Contains(body, gone) {
			t.Errorf("/launch still exposes group support %q", gone)
		}
	}
}

func TestLaunchAPIStartsBatchWithoutGroup(t *testing.T) {
	var seq atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("listener body: %v", err)
		}
		if _, ok := body["group"]; ok {
			t.Errorf("listener received a group field: %v", body)
		}
		if body["flow"] != "info" || body["merge_solo"] != true {
			t.Errorf("listener received %v, want merge_solo=true", body)
		}
		if _, ok := body["merge_key"]; ok {
			t.Errorf("solo task carries merge_key: %v", body)
		}
		id := fmt.Sprintf("t-%d", seq.Add(1))
		fmt.Fprintf(w, `{"received":{"taskid":%q},"emitted":{"taskid":%q}}`, id, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":3}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("launch API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Flow    string   `json:"flow"`
		Batch   string   `json:"batch"`
		Group   string   `json:"group"`
		Count   int      `json:"count"`
		TaskIDs []string `json:"taskids"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Flow != "info" || out.Batch == "" || out.Group != "" || out.Count != 3 || len(out.TaskIDs) != 3 {
		t.Fatalf("unexpected launch result %+v", out)
	}
}

func TestLaunchAPIStartsLargeBatch(t *testing.T) {
	var seq atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("listener body: %v", err)
		}
		if body["flow"] != "info" || body["merge_solo"] != true {
			t.Errorf("listener received %v, want merge_solo=true", body)
		}
		if _, ok := body["merge_key"]; ok {
			t.Errorf("solo task carries merge_key: %v", body)
		}
		id := fmt.Sprintf("info-%d", seq.Add(1))
		fmt.Fprintf(w, `{"received":{"taskid":%q}}`, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":100}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("launch API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Count   int      `json:"count"`
		TaskIDs []string `json:"taskids"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if seq.Load() != 100 {
		t.Fatalf("listener calls = %d, want 100", seq.Load())
	}
	if out.Count != 100 || len(out.TaskIDs) != 100 {
		t.Fatalf("launch result count = %d, taskids = %d, want 100/100", out.Count, len(out.TaskIDs))
	}
}

func TestLaunchAPIRandomMergeSubset(t *testing.T) {
	var mu sync.Mutex
	bodies := make([]map[string]any, 0, 12)
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		id := fmt.Sprintf("merge-%d", len(bodies))
		fmt.Fprintf(w, `{"received":{"taskid":%q}}`, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":12,"merge_count":5}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("launch API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		MergeCount   int      `json:"merge_count"`
		MergeTaskIDs []string `json:"merge_taskids"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.MergeCount != 5 || len(out.MergeTaskIDs) != 5 {
		t.Fatalf("merge response = %+d / %d ids, want 5/5", out.MergeCount, len(out.MergeTaskIDs))
	}

	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 12 {
		t.Fatalf("listener calls = %d, want 12", len(bodies))
	}
	selected, solo := 0, 0
	keys := map[string]bool{}
	for _, body := range bodies {
		if _, ok := body["group"]; ok {
			t.Errorf("listener received a group field: %v", body)
		}
		switch body["merge_solo"] {
		case true:
			solo++
			if _, ok := body["merge_key"]; ok {
				t.Errorf("solo task carries merge_key: %v", body)
			}
		default:
			selected++
			if body["merge_key"] == "" || !strings.HasSuffix(fmt.Sprint(body["merge_key"]), "-merge") {
				t.Errorf("selected task merge_key = %v", body["merge_key"])
			}
			keys[fmt.Sprint(body["merge_key"])] = true
		}
	}
	if selected != 5 || solo != 7 {
		t.Fatalf("selected/solo = %d/%d, want 5/7", selected, solo)
	}
	if len(keys) != 1 {
		t.Fatalf("selected tasks use %d distinct keys, want 1", len(keys))
	}
}

func TestLaunchAPIRejectsInvalidMergeCount(t *testing.T) {
	for _, tc := range []struct {
		count, merge int
	}{
		{10, 1}, {10, 11}, {10, -1},
	} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
			strings.NewReader(fmt.Sprintf(`{"flow":"info","count":%d,"merge_count":%d}`,
				tc.count, tc.merge)))
		w := httptest.NewRecorder()
		NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("count=%d merge=%d status = %d, want 400: %s", tc.count, tc.merge, w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), "merge_count must be 0 or between 2 and count") {
			t.Errorf("count=%d merge=%d error = %s", tc.count, tc.merge, w.Body.String())
		}
	}
}

// TestLaunchPageEveryJSIDExists guards the flow-option rendering against a
// stale JS reference to a removed element. A single null dereference in
// renderFlowOptions would abort before showing Timer's delay/cancel fields.
func TestLaunchPageEveryJSIDExists(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/launch", nil))
	body := w.Body.String()
	ids := map[string]bool{}
	for _, m := range regexp.MustCompile(`id="([A-Za-z0-9_]+)"`).FindAllStringSubmatch(body, -1) {
		ids[m[1]] = true
	}
	for _, m := range regexp.MustCompile(`\$\("([A-Za-z0-9_]+)"\)`).FindAllStringSubmatch(body, -1) {
		if !ids[m[1]] {
			t.Errorf("/launch JS references missing element id %q", m[1])
		}
	}
}

func TestLaunchAPIRejectsMergeForSagaAndTimer(t *testing.T) {
	for _, flow := range []string{"saga", "timer"} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
			strings.NewReader(fmt.Sprintf(`{"flow":%q,"count":3,"merge_count":2}`, flow)))
		w := httptest.NewRecorder()
		NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest || !strings.Contains(w.Body.String(), "merge_count is only supported for the info flow") {
			t.Errorf("flow=%s merge_count=2 = %d %s, want 400 info-only", flow, w.Code, w.Body.String())
		}
	}
}

func TestLaunchAPIRejectsOutOfRangeCount(t *testing.T) {
	for _, count := range []int{0, 101} {
		req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
			strings.NewReader(fmt.Sprintf(`{"flow":"info","count":%d}`, count)))
		w := httptest.NewRecorder()
		NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
		if w.Code != http.StatusBadRequest {
			t.Errorf("count=%d status = %d, want 400: %s", count, w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), "count must be between 1 and 100") {
			t.Errorf("count=%d error = %s", count, w.Body.String())
		}
	}
	// 100 is the new upper bound and must be accepted by the planner.
	plan, code, msg := parseLaunchPlan(httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":100}`)))
	if code != http.StatusOK || plan.Count != 100 {
		t.Errorf("count=100 plan = %+v, code = %d, msg = %q; want 100 / 200", plan, code, msg)
	}
}

func TestStopTagOptionsAPI(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/api/v1/demo/stop-tags?flow=saga", nil))
	if w.Code != http.StatusOK {
		t.Fatalf("stop-tags API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Flow  string                `json:"flow"`
		Nodes []StopNode            `json:"nodes"`
		Flows map[string][]StopNode `json:"flows"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Flow != "saga" || len(out.Nodes) != 0 {
		t.Fatalf("unexpected stop nodes %+v", out)
	}
	if len(out.Flows) != len(LaunchFlows) {
		t.Fatalf("flows map = %d, want %d", len(out.Flows), len(LaunchFlows))
	}

	w = httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/api/v1/demo/stop-tags?flow=info", nil))
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	wantTags := []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"}
	if len(out.Nodes) != len(wantTags) {
		t.Fatalf("info stop nodes = %d, want %d: %+v", len(out.Nodes), len(wantTags), out.Nodes)
	}
	for i, want := range wantTags {
		if out.Nodes[i].Tag != want {
			t.Errorf("info stop node %d = %q, want %q", i, out.Nodes[i].Tag, want)
		}
	}
	if !strings.Contains(out.Nodes[1].Label, "/processInfo") {
		t.Errorf("info fusion stop label = %q, want /processInfo", out.Nodes[1].Label)
	}

	w = httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/api/v1/demo/stop-tags?flow=unknown", nil))
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unknown flow options = %d, want 400", w.Code)
	}
}

func TestLaunchAPIForwardsStopTag(t *testing.T) {
	var got, gotReason string
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		got, _ = body["stop_at"].(string)
		gotReason, _ = body["stop_reason"].(string)
		fmt.Fprint(w, `{"received":{"taskid":"stop-task"},"emitted":{"taskid":"stop-task"}}`)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1,"stop_tag":"info"}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("launch with stop tag = %d: %s", w.Code, w.Body.String())
	}
	if got != "info" {
		t.Fatalf("listener stop_at = %q, want info", got)
	}
	if gotReason != "Info algorithm (/processInfo)" {
		t.Fatalf("listener stop_reason = %q", gotReason)
	}
	var out struct {
		StopTag    string `json:"stop_tag"`
		StopReason string `json:"stop_reason"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.StopTag != "info" || out.StopReason != "Info algorithm (/processInfo)" {
		t.Fatalf("response stop metadata = %q / %q", out.StopTag, out.StopReason)
	}
}

func TestLaunchAPIRejectsUnknownStopTag(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1,"stop_tag":"not-a-node"}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unknown stop tag = %d, want 400", w.Code)
	}
}

func TestLaunchAPIAcceptsSingleTask(t *testing.T) {
	var calls atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("listener body: %v", err)
		}
		if _, ok := body["group"]; ok {
			t.Errorf("listener received a group field: %v", body)
		}
		if body["flow"] != "info" || body["merge_solo"] != true {
			t.Errorf("listener received %v, want merge_solo=true", body)
		}
		if _, ok := body["merge_key"]; ok {
			t.Errorf("solo task carries merge_key: %v", body)
		}
		fmt.Fprint(w, `{"received":{"taskid":"solo-task-1"},"emitted":{"taskid":"solo-task-1"}}`)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("single-task launch API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Flow    string   `json:"flow"`
		Group   string   `json:"group"`
		Count   int      `json:"count"`
		TaskIDs []string `json:"taskids"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if calls.Load() != 1 {
		t.Fatalf("listener calls = %d, want 1 (count=1 must not be coerced to 3)", calls.Load())
	}
	if out.Flow != "info" || out.Group != "" || out.Count != 1 ||
		len(out.TaskIDs) != 1 || out.TaskIDs[0] != "solo-task-1" {
		t.Fatalf("unexpected single-task launch result %+v", out)
	}
}

func TestLaunchAPIRejectsUnknownFlow(t *testing.T) {
	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"unknown","count":1}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unknown flow = %d, want 400", w.Code)
	}
}

func TestClearAPIEmptiesEngineReadModel(t *testing.T) {
	st := testStore(t)
	emit(t, st, "clear-me", "info", "request", "", "span-1", time.Now())
	if got := len(st.List(10)); got != 1 {
		t.Fatalf("seeded flows = %d, want 1", got)
	}
	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/clear",
		strings.NewReader(`{"confirm":true}`))
	w := httptest.NewRecorder()
	NewHTTPServer(st).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("clear API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Cleared bool `json:"cleared"`
		Durable bool `json:"durable"`
		Flows   int  `json:"flows"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if !out.Cleared || out.Durable {
		t.Fatalf("unexpected clear result %+v", out)
	}
	if out.Flows != 1 || len(st.List(10)) != 0 || st.Get("clear-me") != nil {
		t.Fatalf("flow-engine read model was not cleared: %+v", out)
	}
}

func TestDeleteTasksAPIRemovesSelectedOnly(t *testing.T) {
	st := testStore(t)
	now := time.Now()
	emit(t, st, "keep-me", "info", "response", "200", "span-1", now)
	emit(t, st, "drop-me", "fusion-suggestion", "response", "503", "span-2", now)

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/delete-tasks",
		strings.NewReader(`{"confirm":true,"taskids":["drop-me","drop-me",""]}`))
	w := httptest.NewRecorder()
	NewHTTPServer(st).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("delete-tasks API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Deleted int      `json:"deleted"`
		TaskIDs []string `json:"taskids"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out.Deleted != 1 || len(out.TaskIDs) != 1 {
		t.Fatalf("unexpected delete result %+v", out)
	}
	if st.Get("drop-me") != nil || st.Get("keep-me") == nil {
		t.Fatalf("wrong flows removed: drop=%v keep=%v", st.Get("drop-me") != nil, st.Get("keep-me") != nil)
	}

	bad := httptest.NewRecorder()
	NewHTTPServer(st).Handler().ServeHTTP(bad, httptest.NewRequest(http.MethodPost, "/api/v1/demo/delete-tasks",
		strings.NewReader(`{"taskids":["keep-me"]}`)))
	if bad.Code != http.StatusBadRequest {
		t.Fatalf("delete-tasks without confirm = %d, want 400", bad.Code)
	}
	if st.Get("keep-me") == nil {
		t.Fatal("unconfirmed delete removed a flow")
	}
}

func TestClearAPIAlsoClearsPendingAssessments(t *testing.T) {
	var called atomic.Int64
	assessments := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPost && r.URL.Path == "/clear-assessments" {
			called.Add(1)
			fmt.Fprint(w, `{"cleared":7}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer assessments.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", "http://listener.invalid/ingest")
	t.Setenv("SIGILFLOW_ASSESSMENT_CLEAR_URL", assessments.URL+"/clear-assessments")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/clear", strings.NewReader(`{"confirm":true}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("clear API = %d: %s", w.Code, w.Body.String())
	}
	var out struct {
		Assessments int    `json:"assessments"`
		AssessWarn  string `json:"assess_warn"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if called.Load() != 1 || out.Assessments != 7 || out.AssessWarn != "" {
		t.Fatalf("assessment clear = called %d, result %+v", called.Load(), out)
	}
}

func TestClearAPIRequiresExplicitConfirm(t *testing.T) {
	st := testStore(t)
	emit(t, st, "keep-me", "info", "request", "", "span-1", time.Now())
	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/clear", strings.NewReader(`{}`))
	w := httptest.NewRecorder()
	NewHTTPServer(st).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusBadRequest {
		t.Fatalf("unconfirmed clear = %d, want 400", w.Code)
	}
	if st.Get("keep-me") == nil {
		t.Fatal("unconfirmed clear removed a task")
	}
}

func TestLaunchAPICarriesPriority(t *testing.T) {
	var got atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("listener body: %v", err)
		}
		if n, _ := body["priority"].(float64); n != 2 {
			t.Errorf("listener priority = %v, want 2", body["priority"])
		}
		id := fmt.Sprintf("p-%d", got.Add(1))
		fmt.Fprintf(w, `{"received":{"taskid":%q}}`, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	req := httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1,"priority":2}`))
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("launch = %d: %s", w.Code, w.Body.String())
	}
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["priority"] != float64(2) {
		t.Errorf("response priority = %v, want 2", out["priority"])
	}
}

func TestLaunchAPIRejectsInvalidPriority(t *testing.T) {
	for _, body := range []string{
		`{"flow":"info","count":1,"priority":-1}`,
		`{"flow":"info","count":1,"priority":11}`,
	} {
		w := httptest.NewRecorder()
		NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
			httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch", strings.NewReader(body)))
		if w.Code != http.StatusBadRequest {
			t.Errorf("%s = %d, want 400", body, w.Code)
		}
	}
}

func TestLaunchAPIMergeCountZeroDisablesMerge(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("listener body: %v", err)
		}
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		fmt.Fprint(w, `{"received":{"taskid":"solo"},"emitted":{"taskid":"solo"}}`)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
			strings.NewReader(`{"flow":"info","count":6,"merge_count":0}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("launch = %d: %s", w.Code, w.Body.String())
	}
	mu.Lock()
	defer mu.Unlock()
	if len(bodies) != 6 {
		t.Fatalf("listener calls = %d, want 6", len(bodies))
	}
	for _, body := range bodies {
		if body["merge_solo"] != true {
			t.Errorf("task did not opt out of merging: %v", body)
		}
		if _, ok := body["merge_key"]; ok {
			t.Errorf("task carries merge_key while merging is disabled: %v", body)
		}
	}
}

func TestLaunchStreamEmitsProgressAndDone(t *testing.T) {
	var seq atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := fmt.Sprintf("stream-%d", seq.Add(1))
		fmt.Fprintf(w, `{"received":{"taskid":%q}}`, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch/stream",
			strings.NewReader(`{"flow":"info","count":5,"merge_count":0}`)))
	if w.Code != http.StatusOK {
		t.Fatalf("stream launch = %d: %s", w.Code, w.Body.String())
	}
	if ct := w.Header().Get("Content-Type"); !strings.Contains(ct, "application/x-ndjson") {
		t.Errorf("Content-Type = %q, want ndjson", ct)
	}
	lines := strings.Split(strings.TrimSpace(w.Body.String()), "\n")
	if len(lines) != 6 {
		t.Fatalf("stream lines = %d, want 5 progress + 1 done", len(lines))
	}
	for i, line := range lines[:5] {
		var ev struct {
			Type   string `json:"type"`
			Done   int    `json:"done"`
			Total  int    `json:"total"`
			TaskID string `json:"taskid"`
			Batch  string `json:"batch"`
		}
		if err := json.Unmarshal([]byte(line), &ev); err != nil {
			t.Fatalf("progress line %d: %v", i, err)
		}
		if ev.Type != "progress" || ev.Done != i+1 || ev.Total != 5 || ev.TaskID == "" || ev.Batch == "" {
			t.Errorf("progress line %d = %+v", i, ev)
		}
	}
	var done struct {
		Type   string `json:"type"`
		Detail struct {
			Count   int      `json:"count"`
			TaskIDs []string `json:"taskids"`
		} `json:"detail"`
	}
	if err := json.Unmarshal([]byte(lines[5]), &done); err != nil {
		t.Fatalf("done line: %v", err)
	}
	if done.Type != "done" || done.Detail.Count != 5 || len(done.Detail.TaskIDs) != 5 {
		t.Fatalf("done event = %+v", done)
	}
}

func TestLaunchStreamFlushesBeforeBatchFinishes(t *testing.T) {
	release := make(chan struct{})
	first := make(chan struct{})
	var once sync.Once
	var seq atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := fmt.Sprintf("slow-%d", seq.Add(1))
		if seq.Load() == 1 {
			once.Do(func() { close(first) })
			<-release
		}
		fmt.Fprintf(w, `{"received":{"taskid":%q}}`, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")

	srv := httptest.NewServer(NewHTTPServer(testStore(t)).Handler())
	defer srv.Close()
	resp, err := http.Post(srv.URL+"/api/v1/demo/launch/stream", "application/json",
		strings.NewReader(`{"flow":"info","count":2,"merge_count":0}`))
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	<-first
	buf := make([]byte, 256)
	n, err := resp.Body.Read(buf)
	if err != nil {
		t.Fatalf("read first progress event while batch is blocked: %v", err)
	}
	if !strings.Contains(string(buf[:n]), `"type":"progress"`) {
		t.Errorf("first flushed chunk = %q, want a progress event", string(buf[:n]))
	}
	close(release)
	_, _ = io.ReadAll(resp.Body)
}

func TestLaunchAPIForwardsSampleFlowPayloads(t *testing.T) {
	var mu sync.Mutex
	var bodies []map[string]any
	var seq atomic.Int64
	listener := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()
		id := fmt.Sprintf("sample-%d", seq.Add(1))
		fmt.Fprintf(w, `{"received":{"taskid":%q}}`, id)
	}))
	defer listener.Close()
	t.Setenv("SIGILFLOW_LISTEN_URL", listener.URL+"/ingest")
	srv := httptest.NewServer(NewHTTPServer(testStore(t)).Handler())
	defer srv.Close()

	launch := func(payload string) map[string]any {
		t.Helper()
		resp, err := http.Post(srv.URL+"/api/v1/demo/launch", "application/json", strings.NewReader(payload))
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			raw, _ := io.ReadAll(resp.Body)
			t.Fatalf("launch %s status=%d body=%s", payload, resp.StatusCode, raw)
		}
		var out map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}
	takeBodies := func() []map[string]any {
		mu.Lock()
		defer mu.Unlock()
		out := bodies
		bodies = nil
		return out
	}

	// Manual Process: explicit wait timeout forwarded to the wait node.
	out := launch(`{"flow":"info","count":1,"wait_timeout_ms":5000,"priority":3}`)
	if out["flow"] != "info" || out["wait_timeout_ms"] != float64(5000) || out["count"] != float64(1) {
		t.Fatalf("manual summary = %v", out)
	}
	got := takeBodies()
	if len(got) != 1 {
		t.Fatalf("manual listener bodies = %d, want 1", len(got))
	}
	if got[0]["flow"] != "info" || got[0]["wait_timeout_ms"] != float64(5000) || got[0]["priority"] != float64(3) {
		t.Fatalf("manual listener body = %v", got[0])
	}

	// Batch Process: generated items payload with the requested batch size.
	out = launch(`{"flow":"batch","count":2,"batch_size":2}`)
	if out["flow"] != "batch" || out["batch_size"] != float64(2) || out["count"] != float64(2) {
		t.Fatalf("batch summary = %v", out)
	}
	got = takeBodies()
	if len(got) != 2 {
		t.Fatalf("batch listener bodies = %d, want 2", len(got))
	}
	refs := map[string]bool{}
	for _, body := range got {
		if body["flow"] != "batch" || body["fanout_tag"] != "fanout-request" {
			t.Fatalf("batch body markers = %v", body)
		}
		items, _ := body["items"].([]any)
		if len(items) != 2 {
			t.Fatalf("batch items = %v, want 2", body["items"])
		}
		first, _ := items[0].(map[string]any)
		if first["sku"] != "SKU-1" || first["qty"] != float64(1) {
			t.Fatalf("batch item[0] = %v", first)
		}
		ref, _ := first["item_ref"].(string)
		if ref == "" || refs[ref] {
			t.Fatalf("batch item_ref = %q, want unique per task", ref)
		}
		refs[ref] = true
	}

	// Resilience Process, recover: 503 retries + slow timeout retry items.
	out = launch(`{"flow":"resilience","count":1}`)
	if out["flow"] != "resilience" || out["retry_mode"] != "recover" {
		t.Fatalf("resilience summary = %v", out)
	}
	got = takeBodies()
	if len(got) != 1 {
		t.Fatalf("resilience listener bodies = %d, want 1", len(got))
	}
	if got[0]["fanout_tag"] != "resilience-request" || got[0]["retry_mode"] != "recover" {
		t.Fatalf("resilience body markers = %v", got[0])
	}
	items, _ := got[0]["items"].([]any)
	if len(items) != 3 {
		t.Fatalf("resilience items = %v, want 3", got[0]["items"])
	}
	var flaky, slow map[string]any
	for _, raw := range items {
		item, _ := raw.(map[string]any)
		if item["fail_status"] == float64(503) {
			flaky = item
		}
		if item["slow_ms"] == float64(2500) {
			slow = item
		}
	}
	if flaky == nil || flaky["fail_times"] != float64(2) || slow == nil || slow["slow_times"] != float64(1) {
		t.Fatalf("resilience recover items = %v", items)
	}

	// Resilience Process, reject: non-retryable 409 business rejection.
	out = launch(`{"flow":"resilience","count":1,"retry_mode":"reject"}`)
	if out["retry_mode"] != "reject" {
		t.Fatalf("resilience reject summary = %v", out)
	}
	got = takeBodies()
	if len(got) != 1 {
		t.Fatalf("resilience reject bodies = %d, want 1", len(got))
	}
	items, _ = got[0]["items"].([]any)
	if len(items) != 2 {
		t.Fatalf("resilience reject items = %v, want 2", got[0]["items"])
	}
	rejected, _ := items[1].(map[string]any)
	if rejected["fail_status"] != float64(409) || rejected["fail_times"] != float64(1) {
		t.Fatalf("resilience reject item = %v", rejected)
	}
}

func TestLaunchAPIRejectsInvalidSampleFlowFields(t *testing.T) {
	for _, tc := range []struct {
		payload string
		want    string
	}{
		{`{"flow":"saga","count":1,"wait_timeout_ms":1000}`, "wait_timeout_ms is only valid for the manual flow"},
		{`{"flow":"info","count":1,"wait_timeout_ms":10}`, "wait_timeout_ms must be 0 or between 50 and 600000"},
		{`{"flow":"batch","count":1,"batch_size":21}`, "batch_size must be between 1 and 20"},
		{`{"flow":"info","count":1,"batch_size":2}`, "batch_size is only valid for the batch flow"},
		{`{"flow":"resilience","count":1,"retry_mode":"boom"}`, "retry_mode must be recover or reject"},
		{`{"flow":"batch","count":1,"retry_mode":"recover"}`, "retry_mode is only valid for the resilience flow"},
	} {
		_, code, msg := parseLaunchPlan(httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch", strings.NewReader(tc.payload)))
		if code != http.StatusBadRequest || !strings.Contains(msg, tc.want) {
			t.Errorf("payload %s -> code=%d msg=%q, want 400 containing %q", tc.payload, code, msg, tc.want)
		}
	}
}

func TestLaunchDataProfileAndSelectorHint(t *testing.T) {
	plan, code, msg := parseLaunchPlan(httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch",
		strings.NewReader(`{"flow":"info","count":1,"data_profile":"PRECISION","selector_hint":"realtime"}`)))
	if code != http.StatusOK {
		t.Fatalf("valid profile/hint rejected: code=%d msg=%q", code, msg)
	}
	if plan.DataProfile != "precision" || plan.SelectorHint != "realtime" {
		t.Fatalf("plan = %+v, want precision/realtime", plan)
	}
	summary := launchSummary(plan, []launchResult{{Index: 0, TaskID: "task-1", Status: 200}})
	if summary["data_profile"] != "precision" || summary["selector_hint"] != "realtime" {
		t.Fatalf("summary missing dispatch fields: %+v", summary)
	}
	for _, tc := range []struct{ payload, want string }{
		{`{"flow":"info","count":1,"data_profile":"chaos"}`, "data_profile must be one of"},
		{`{"flow":"saga","count":1,"data_profile":"precision"}`, "data_profile is only valid for the info flow"},
		{`{"flow":"info","count":1,"selector_hint":"bad hint!"}`, "selector_hint contains unsupported characters"},
		{`{"flow":"timer","count":1,"selector_hint":"precision"}`, "selector_hint is only valid for the info flow"},
	} {
		_, code, msg := parseLaunchPlan(httptest.NewRequest(http.MethodPost, "/api/v1/demo/launch", strings.NewReader(tc.payload)))
		if code != http.StatusBadRequest || !strings.Contains(msg, tc.want) {
			t.Errorf("payload %s -> code=%d msg=%q, want 400 containing %q", tc.payload, code, msg, tc.want)
		}
	}
}
