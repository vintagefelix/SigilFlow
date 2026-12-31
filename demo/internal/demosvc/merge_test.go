// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

func TestParseMergeConfigDefaultsAndOverride(t *testing.T) {
	cfg := parseMergeConfig(nil)
	if cfg.Enabled || cfg.MatchKey != "group" || cfg.MaxMembers != 8 || cfg.MaxWaitMs != 250 {
		t.Fatalf("defaults = %+v", cfg)
	}
	entry := &configcenter.Entry{Data: []byte(`{"merge":{"enabled":true,"max_wait_ms":800}}`)}
	cfg = parseMergeConfig(entry)
	if !cfg.Enabled || cfg.MaxWaitMs != 800 || cfg.MatchKey != "group" {
		t.Fatalf("override = %+v", cfg)
	}
	// An unrelated dataId must not inherit a stale merge policy.
	if got := parseMergeConfig(&configcenter.Entry{Data: []byte(`{"mode":"fast"}`)}); got.Enabled {
		t.Fatalf("missing merge block enabled the feature: %+v", got)
	}
}

func TestMergeKeyNeedsGroupForEveryFlow(t *testing.T) {
	for flow, want := range map[string]string{
		"info": "info|batch-1",
	} {
		body := []byte(`{"flow":"` + flow + `","group":"batch-1"}`)
		if k := mergeKey(body, "group"); k != want {
			t.Errorf("%s merge key = %q, want %q", flow, k, want)
		}
	}
	for _, body := range []string{
		`{"flow":"info"}`,
		`{"flow":"info","target_id":"T-1"}`,
	} {
		if k := mergeKey([]byte(body), "group"); k != "" {
			t.Errorf("unexpected merge key %q for %s", k, body)
		}
	}
}

func TestMergeKeyPrefersExplicitMarker(t *testing.T) {
	body := []byte(`{"flow":"info","group":"batch-9","merge_key":"batch-9-merge"}`)
	if got := mergeKey(body, "group"); got != "info|batch-9-merge" {
		t.Fatalf("explicit merge_key = %q, want info|batch-9-merge", got)
	}
	// Without the marker the configured match key is still used.
	plain := []byte(`{"flow":"info","group":"batch-9"}`)
	if got := mergeKey(plain, "group"); got != "info|batch-9" {
		t.Fatalf("fallback merge key = %q, want info|batch-9", got)
	}
}

func TestMergeSoloAndMemberLimits(t *testing.T) {
	if !mergeSoloFlag([]byte(`{"flow":"info","merge_solo":true}`)) {
		t.Fatal("merge_solo=true must opt out of the coalescer")
	}
	if mergeSoloFlag([]byte(`{"flow":"info","merge_solo":false}`)) {
		t.Fatal("merge_solo=false must not opt out")
	}
	if mergeSoloFlag([]byte(`{"flow":"info"}`)) {
		t.Fatal("missing merge_solo must not opt out")
	}
	cfg := MergeConfig{MaxMembers: 8, MaxWaitMs: 250}
	if got := mergeMemberLimit([]byte(`{"merge_max_members":5}`), cfg); got != 5 {
		t.Errorf("member limit = %d, want 5", got)
	}
	if got := mergeMemberLimit([]byte(`{"merge_max_members":5000}`), cfg); got != maxLaunchMergeMembers {
		t.Errorf("member limit ceiling = %d, want %d", got, maxLaunchMergeMembers)
	}
	if got := mergeMemberLimit([]byte(`{}`), cfg); got != 8 {
		t.Errorf("member limit fallback = %d, want 8", got)
	}
	if got := mergeWait([]byte(`{"merge_max_wait_ms":2000}`), cfg); got != 2*time.Second {
		t.Errorf("wait = %v, want 2s", got)
	}
	if got := mergeWait([]byte(`{}`), cfg); got != 250*time.Millisecond {
		t.Errorf("wait fallback = %v, want 250ms", got)
	}
}

func TestMergerSkipsSoloCandidates(t *testing.T) {
	h := newMergeHarness(t, http.StatusOK)
	h.m.Configure(MergeConfig{Enabled: true, MatchKey: "group", MaxMembers: 8, MaxWaitMs: 250,
		SurvivorRule: "smallest-taskid", EngineURL: "http://flow-engine"})
	plain := h.candidate("solo-task", "sp-solo", `{"flow":"info","group":"g","merge_solo":true}`)
	plain.result = make(chan mergeDecision, 1)
	if d := h.m.Add(plain); d.Merged {
		t.Fatalf("merge_solo task was merged: %+v", d)
	}
	if records, emits := h.snapshot(); records != 0 || emits != 0 {
		t.Fatalf("solo task recorded/emitted through coalescer: %d/%d", records, emits)
	}
}

func TestMergerCoalescesOnlyRandomMergeSubset(t *testing.T) {
	h := newMergeHarness(t, http.StatusOK)
	h.m.Configure(MergeConfig{Enabled: true, MatchKey: "group", MaxMembers: 8, MaxWaitMs: 250,
		SurvivorRule: "smallest-taskid", EngineURL: h.engine.URL})

	// Three tasks share the group label, but only two carry the selected
	// merge key. The third opts out like a real Test Launch batch.
	items := []*mergeCandidate{
		h.candidate("a", "sp-a", `{"flow":"info","group":"g","merge_key":"g-merge","merge_max_members":2}`),
		h.candidate("solo", "sp-solo", `{"flow":"info","group":"g","merge_solo":true}`),
		h.candidate("b", "sp-b", `{"flow":"info","group":"g","merge_key":"g-merge","merge_max_members":2}`),
	}
	for _, c := range items {
		c.result = make(chan mergeDecision, 1)
	}
	// Add blocks until its bucket flushes, so drive the candidates
	// concurrently: the two selected ones share a bucket and its limit of two
	// fires, while the solo one returns immediately.
	decisions := make([]mergeDecision, len(items))
	var wg sync.WaitGroup
	for i, c := range items {
		wg.Add(1)
		go func(i int, c *mergeCandidate) {
			defer wg.Done()
			decisions[i] = h.m.Add(c)
		}(i, c)
	}
	wg.Wait()
	merged := 0
	for _, d := range decisions {
		if d.Merged {
			merged++
		}
	}
	if merged != 2 {
		t.Fatalf("merged decisions = %d, want 2 (one group of two)", merged)
	}
	if records, emits := h.snapshot(); records != 1 || emits != 1 {
		t.Fatalf("merge records/emits = %d/%d, want 1/1", records, emits)
	}
}

func TestDecideSameTargetSplitsDifferentTargets(t *testing.T) {
	cands := []*mergeCandidate{
		{ctx: flowclient.Context{TaskID: "task-b"}, body: []byte(`{"target_id":"T-2"}`)},
		{ctx: flowclient.Context{TaskID: "task-a"}, body: []byte(`{"target_id":"T-1"}`)},
		{ctx: flowclient.Context{TaskID: "task-c"}, body: []byte(`{"target_id":"T-1"}`)},
	}
	groups := decideSameTarget(cands, defaultMergeConfig())
	if len(groups) != 1 || len(groups[0].Indices) != 2 {
		t.Fatalf("groups = %+v, want one group of two", groups)
	}
	if cands[groups[0].Survivor].ctx.TaskID != "task-a" {
		t.Errorf("survivor = %s, want smallest taskid", cands[groups[0].Survivor].ctx.TaskID)
	}
	if !strings.Contains(groups[0].Reason, "T-1") {
		t.Errorf("reason = %q", groups[0].Reason)
	}
}

type mergeHarness struct {
	mu          sync.Mutex
	mergeBodies [][]byte
	emitBodies  [][]byte
	engine      *httptest.Server
	envoy       *httptest.Server
	svc         *Service
	m           *merger
}

func newMergeHarness(t *testing.T, engineCode int) *mergeHarness {
	t.Helper()
	h := &mergeHarness{}
	h.engine = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.mergeBodies = append(h.mergeBodies, b)
		h.mu.Unlock()
		w.WriteHeader(engineCode)
	}))
	t.Cleanup(h.engine.Close)
	h.envoy = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		h.mu.Lock()
		h.emitBodies = append(h.emitBodies, b)
		h.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	t.Cleanup(h.envoy.Close)

	h.svc = &Service{
		cfg:    Config{ConfigKey: "info", ServiceName: "info-service", Name: "Info Algorithm"},
		name:   "Info Algorithm",
		client: flowclient.New(h.envoy.URL),
		log:    log.New(io.Discard, "", 0),
		mux:    http.NewServeMux(),
	}
	h.svc.registryTags.Store(RegistryCatalog{})
	cfg := defaultMergeConfig()
	cfg.Enabled = true
	cfg.MaxWaitMs = 1000
	cfg.EngineURL = h.engine.URL
	h.m = newMerger(h.svc, cfg)
	return h
}

func (h *mergeHarness) candidate(taskID, spanID, body string) *mergeCandidate {
	return &mergeCandidate{
		ctx:   flowclient.Context{TaskID: taskID, SpanID: spanID},
		body:  []byte(body),
		extra: make(http.Header),
	}
}

func (h *mergeHarness) snapshot() (int, int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.mergeBodies), len(h.emitBodies)
}

func TestMergerRecordsThenEmitsOnce(t *testing.T) {
	h := newMergeHarness(t, http.StatusOK)
	items := []*mergeCandidate{
		h.candidate("task-c", "sp-c", `{"flow":"info","group":"batch-1","target_id":"T-1"}`),
		h.candidate("task-b", "sp-b", `{"flow":"info","group":"batch-1","target_id":"T-1"}`),
		h.candidate("task-a", "sp-a", `{"flow":"info","group":"batch-1","target_id":"T-1"}`),
	}
	for _, c := range items {
		c.result = make(chan mergeDecision, 1)
	}
	h.m.flush("info|batch-1", items)

	var decisions []mergeDecision
	for _, c := range items {
		select {
		case d := <-c.result:
			decisions = append(decisions, d)
		default:
			t.Fatal("candidate got no decision")
		}
	}
	records, emits := h.snapshot()
	if records != 1 || emits != 1 {
		t.Fatalf("merge records = %d, infoInfo emits = %d, want 1/1", records, emits)
	}
	survivors := 0
	for _, d := range decisions {
		if !d.Merged {
			t.Fatalf("candidate was not merged: %+v", d)
		}
		if d.Survivor {
			survivors++
			if !d.Emitted || d.Tag != "infoInfo" {
				t.Errorf("survivor decision = %+v", d)
			}
		} else if d.Emitted {
			t.Error("member emitted a duplicate infoInfo")
		}
		if d.SurvivorTaskID != "task-a" {
			t.Errorf("survivor taskid = %q, want task-a", d.SurvivorTaskID)
		}
	}
	if survivors != 1 {
		t.Errorf("survivors = %d, want 1", survivors)
	}

	h.mu.Lock()
	body := string(h.mergeBodies[0])
	emit := string(h.emitBodies[0])
	h.mu.Unlock()
	for _, want := range []string{`"survivor_taskid":"task-a"`, `"merge_next_tag":"infoInfo"`, `"taskid":"task-c"`} {
		if !strings.Contains(body, want) {
			t.Errorf("merge record missing %s: %s", want, body)
		}
	}
	for _, want := range []string{`"merge_id"`, `"merge_survivor":"task-a"`, `"merge_members"`} {
		if !strings.Contains(emit, want) {
			t.Errorf("infoInfo body missing %s: %s", want, emit)
		}
	}
	var rec map[string]any
	if err := json.Unmarshal(h.mergeBodies[0], &rec); err != nil {
		t.Fatal(err)
	}
	if rec["decider_rule"] != "smallest-taskid" {
		t.Errorf("decider_rule = %v", rec["decider_rule"])
	}
}

func TestMergerFallsBackWhenEngineFails(t *testing.T) {
	h := newMergeHarness(t, http.StatusInternalServerError)
	items := []*mergeCandidate{
		h.candidate("task-a", "sp-a", `{"flow":"info","group":"batch-1"}`),
		h.candidate("task-b", "sp-b", `{"flow":"info","group":"batch-1"}`),
	}
	for _, c := range items {
		c.result = make(chan mergeDecision, 1)
	}
	h.m.flush("info|batch-1", items)
	for _, c := range items {
		d := <-c.result
		if d.Merged {
			t.Errorf("flow-engine failure must fall back to no merge: %+v", d)
		}
	}
	if records, emits := h.snapshot(); records != 1 || emits != 0 {
		t.Fatalf("fallback records/emits = %d/%d, want 1/0", records, emits)
	}
}

func TestMergerAddWaitsForBucketAndNoMergeForUngrouped(t *testing.T) {
	h := newMergeHarness(t, http.StatusOK)
	h.m.Configure(MergeConfig{
		Enabled: true, MatchKey: "group", MaxMembers: 8, MaxWaitMs: 0,
		Decider: "same-target", SurvivorRule: "smallest-taskid", EngineURL: h.engine.URL,
	})
	grouped := h.candidate("task-a", "sp-a", `{"flow":"info","group":"batch-1"}`)
	sibling := h.candidate("task-b", "sp-b", `{"flow":"info","group":"batch-1"}`)
	plain := h.candidate("task-z", "sp-z", `{"flow":"info"}`)

	result := make(chan mergeDecision, 2)
	go func() { result <- h.m.Add(grouped) }()
	go func() { result <- h.m.Add(sibling) }()
	time.Sleep(5 * time.Millisecond)
	if d := h.m.Add(plain); d.Merged {
		t.Fatalf("ungrouped candidate was merged: %+v", d)
	}
	h.m.flushExpired()
	survivors := 0
	for i := 0; i < 2; i++ {
		select {
		case d := <-result:
			if !d.Merged {
				t.Fatalf("bucketed candidate decision = %+v", d)
			}
			if d.Survivor {
				survivors++
			}
		case <-time.After(2 * time.Second):
			t.Fatal("bucketed candidate never got a decision")
		}
	}
	if survivors != 1 {
		t.Errorf("survivors = %d, want 1", survivors)
	}
}

func TestAlgorithmRegistersFlowSpecificEntryPaths(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var mu sync.Mutex
	emitted := []string{}
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		emitted = append(emitted, r.URL.Path)
		mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	svc, err := NewAlgorithm(Config{ProxyEndpoint: envoy.URL, ConfigKey: "info"})
	if err != nil {
		t.Fatal(err)
	}
	cases := []struct{ path, flow string }{
		{"/processInfo", "info"},
	}
	for _, tc := range cases {
		req := httptest.NewRequest(http.MethodPost, tc.path,
			strings.NewReader(`{"flow":"`+tc.flow+`","order_id":"test"}`))
		rec := httptest.NewRecorder()
		svc.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("POST %s = %d: %s", tc.path, rec.Code, rec.Body.String())
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if len(emitted) != len(cases) {
		t.Fatalf("emitted calls = %d, want %d", len(emitted), len(cases))
	}
	for _, p := range emitted {
		if !strings.HasPrefix(p, "/output/") {
			t.Errorf("emitted path %q is not an /output tag", p)
		}
	}
}

func TestMergeBodyUsesActualAlgorithmEntryPath(t *testing.T) {
	items := []*mergeCandidate{
		{ctx: flowclient.Context{TaskID: "task-a", SpanID: "sp-a"}, body: []byte(`{"flow":"info"}`), path: "/processInfo"},
		{ctx: flowclient.Context{TaskID: "task-b", SpanID: "sp-b"}, body: []byte(`{"flow":"info"}`), path: "/processInfo"},
	}
	m := &merger{}
	out := m.mergeBody(items[0].body, items, mergeGroup{Indices: []int{0, 1}, Survivor: 0},
		"m-test", "infoInfo", defaultMergeConfig())
	var got struct {
		MergePoint string `json:"merge_point"`
	}
	if err := json.Unmarshal(out, &got); err != nil {
		t.Fatal(err)
	}
	if got.MergePoint != "info:/processInfo" {
		t.Fatalf("merge_point = %q, want info:/processInfo", got.MergePoint)
	}
}
