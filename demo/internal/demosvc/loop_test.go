// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
)

// TestInfoAssessmentRenameIsComplete guards against the old service
// name creeping back into the demo manifest, source or documentation.
func TestInfoAssessmentRenameIsComplete(t *testing.T) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("cannot resolve source path")
	}
	root := filepath.Join(filepath.Dir(file), "..", "..", "..")
	for _, rel := range []string{
		"demo/k8s/info.yaml",
		"README.md",
		"docs/architecture.md",
		"demo/internal/demosvc/branch.go",
		"demo/internal/demosvc/fusion.go",
	} {
		b, err := os.ReadFile(filepath.Join(root, rel))
		if err != nil {
			t.Errorf("read %s: %v", rel, err)
			continue
		}
		s := string(b)
		if strings.Contains(s, "Info Management") || strings.Contains(s, "info-management-service") {
			t.Errorf("%s still contains the old service name", rel)
		}
		if !strings.Contains(s, "Info Assessment") && !strings.Contains(s, "info-assessment") {
			t.Errorf("%s is missing the new service name", rel)
		}
	}
}

// TestSuggestionDecisionFusedLoop verifies the semantic loop in auto-assess
// mode: pre-fusion publishes candidateInfo, Info Assessment selects one
// and returns decision, and fusion emits fusionInfo on the terminal tag.
func TestSuggestionDecisionFusedLoop(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	for _, tc := range []struct {
		flow       string
		entry      string
		suggestion string
		decision   string
		fusion     string
	}{
		{flow: "info", entry: "/processInfo", suggestion: "fusion-suggestion", decision: "decision", fusion: "fusion-info"},
	} {
		t.Run(tc.flow, func(t *testing.T) {
			var cap envoyCapture
			envoy := httptest.NewServer(cap.handler())
			defer envoy.Close()

			fusion, err := NewFusion(Config{ProxyEndpoint: envoy.URL})
			if err != nil {
				t.Fatal(err)
			}
			branch, err := NewBranch(Config{ProxyEndpoint: envoy.URL, AutoAssess: true})
			if err != nil {
				t.Fatal(err)
			}

			post := func(h http.Handler, path, body string) {
				t.Helper()
				req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
				req.Header.Set("taskid", "t-loop")
				req.Header.Set("spanid", "s-loop")
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, req)
				if rec.Code != http.StatusOK {
					t.Fatalf("%s status = %d; body=%s", path, rec.Code, rec.Body.String())
				}
			}
			decode := func() map[string]any {
				t.Helper()
				cap.mu.Lock()
				defer cap.mu.Unlock()
				var out map[string]any
				if err := json.Unmarshal([]byte(cap.body), &out); err != nil {
					t.Fatalf("decode emitted body: %v (%s)", err, cap.body)
				}
				return out
			}
			path := func() string {
				t.Helper()
				cap.mu.Lock()
				defer cap.mu.Unlock()
				return cap.path
			}

			// 1. Fusion publishes candidateInfo for Info Assessment.
			post(fusion.Handler(), tc.entry, `{"flow":"`+tc.flow+`","order_id":"OPT-LOOP"}`)
			if got := path(); got != "/output/"+tc.suggestion {
				t.Fatalf("candidateInfo tag path = %s, want /output/%s", got, tc.suggestion)
			}
			first := decode()
			cap.mu.Lock()
			suggestionBody := cap.body
			cap.mu.Unlock()
			if first["stage"] != "candidateInfo" || first["flow"] != tc.flow {
				t.Fatalf("candidateInfo payload = %+v", first)
			}
			candidateInfo, ok := first["candidateInfo"].([]any)
			if !ok || len(candidateInfo) != 3 {
				t.Fatalf("candidateInfo = %+v", first["candidateInfo"])
			}

			// 2. Info Assessment picks one and returns a decision.
			post(branch.Handler(), "/assessSuggestion", suggestionBody)
			if got := path(); got != "/output/"+tc.decision {
				t.Fatalf("decision tag path = %s, want /output/%s", got, tc.decision)
			}
			second := decode()
			cap.mu.Lock()
			decisionBody := cap.body
			cap.mu.Unlock()
			candidates, _ := second["candidates"].(float64)
			if second["stage"] != "decision" || candidates != 3 {
				t.Fatalf("decision payload = %+v", second)
			}
			note, _ := second["selection_note"].(string)
			if !strings.Contains(note, "Info Assessment") || strings.Contains(note, "Info Management") {
				t.Fatalf("selection_note must use the renamed service: %q", note)
			}
			decision, ok := second["decision"].(map[string]any)
			if !ok || decision["id"] != "S1" {
				t.Fatalf("selected decision = %+v", second["decision"])
			}

			// 3. Fusion fuses the decision and emits fusionInfo on the terminal tag.
			post(fusion.Handler(), "/fuseDecision", decisionBody)
			if got := path(); got != "/output/"+tc.fusion {
				t.Fatalf("fusionInfo tag path = %s, want /output/%s", got, tc.fusion)
			}
			third := decode()
			if third["stage"] != "fusionInfo" {
				t.Fatalf("fusionInfo payload = %+v", third)
			}
			fusionInfo, ok := third["fusionInfo"].(map[string]any)
			if !ok || fusionInfo["selected_decision"] == nil {
				t.Fatalf("fusionInfo content = %+v", third["fusionInfo"])
			}
		})
	}
}

// TestTerminalDistributionDoesNotEmitATag makes sure the last hop acknowledges
// the fused intelligence without introducing an extra tag.
func TestTerminalDistributionDoesNotEmitATag(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	branch, err := NewBranch(Config{ProxyEndpoint: envoy.URL, Name: "Distribution", AutoAssess: true})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/distributeInfo",
		strings.NewReader(`{"flow":"info","output_tag":"fusion-info","fusionInfo":{"summary":"ready"}}`))
	req.Header.Set("taskid", "t-final")
	req.Header.Set("spanid", "s-final")
	rec := httptest.NewRecorder()
	branch.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/distributeInfo status = %d: %s", rec.Code, rec.Body.String())
	}
	cap.mu.Lock()
	defer cap.mu.Unlock()
	if cap.calls != 0 {
		t.Fatalf("Distribution emitted %d extra tag(s); the chain must end here", cap.calls)
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode /distributeInfo response: %v", err)
	}
	if out["stage"] != "distributed" || out["flow"] != "info" {
		t.Fatalf("/distributeInfo response = %+v", out)
	}
}

// fanoutCapture records every emission so concurrent calls can be asserted.
// envoyCapture (used by the other loop tests) keeps only the latest call.
type fanoutCapture struct {
	mu    sync.Mutex
	calls []fanoutCall
}

type fanoutCall struct {
	path   string
	header http.Header
	body   []byte
}

func (c *fanoutCapture) handler() http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		c.mu.Lock()
		c.calls = append(c.calls, fanoutCall{path: r.URL.Path, header: r.Header.Clone(), body: b})
		c.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	}
}

// TestFusionDecisionFansOutToBothTerminalConsumers verifies that fusionInfo
// reaches Info Assessment (online publishing) and Distribution (end of
// flow) in parallel. Both calls share one tag, are separated by the x-fanout
// header condition, carry distinct spans under the same parent, and mark the
// target in the body so the tracking page can resolve the exact service.
func TestFusionDecisionFansOutToBothTerminalConsumers(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	for _, tc := range []struct{ flow, tag string }{
		{flow: "info", tag: "fusion-info"},
	} {
		t.Run(tc.flow, func(t *testing.T) {
			var cap fanoutCapture
			envoy := httptest.NewServer(cap.handler())
			defer envoy.Close()
			fusion, err := NewFusion(Config{ProxyEndpoint: envoy.URL})
			if err != nil {
				t.Fatal(err)
			}
			req := httptest.NewRequest(http.MethodPost, "/fuseDecision",
				strings.NewReader(`{"flow":"`+tc.flow+`","stage":"decision","decision":{"id":"S1","score":0.92}}`))
			req.Header.Set("taskid", "t-fanout")
			req.Header.Set("spanid", "s-parent")
			req.Header.Set("parent-spanid", "s-root")
			rec := httptest.NewRecorder()
			fusion.Handler().ServeHTTP(rec, req)
			if rec.Code != http.StatusOK {
				t.Fatalf("/fuseDecision status = %d: %s", rec.Code, rec.Body.String())
			}

			cap.mu.Lock()
			calls := append([]fanoutCall(nil), cap.calls...)
			cap.mu.Unlock()
			if len(calls) != 2 {
				t.Fatalf("emissions = %d, want 2 parallel calls", len(calls))
			}
			seen := map[string]bool{}
			spans := map[string]bool{}
			for _, c := range calls {
				if c.path != "/output/"+tc.tag {
					t.Fatalf("path = %s, want /output/%s", c.path, tc.tag)
				}
				target := c.header.Get(FanoutTargetHeader)
				if target != "assessment" && target != "distribution" {
					t.Fatalf("x-fanout = %q", target)
				}
				seen[target] = true
				var body map[string]any
				if err := json.Unmarshal(c.body, &body); err != nil {
					t.Fatalf("decode emitted body: %v", err)
				}
				if body["fanout_target"] != target {
					t.Fatalf("fanout_target = %v, want %q", body["fanout_target"], target)
				}
				if body["stage"] != "fusionInfo" || body["flow"] != tc.flow {
					t.Fatalf("emitted body = %+v", body)
				}
				if c.header.Get("taskid") != "t-fanout" || c.header.Get("parent-spanid") != "s-parent" {
					t.Fatalf("tracing headers not propagated: %+v", c.header)
				}
				spans[c.header.Get("spanid")] = true
			}
			if !seen["assessment"] || !seen["distribution"] {
				t.Fatalf("missing a fan-out branch: %+v", seen)
			}
			if len(spans) != 2 {
				t.Fatalf("parallel calls must use distinct span ids: %+v", spans)
			}
			var out map[string]any
			if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
				t.Fatal(err)
			}
			emitted, _ := out["emitted"].(map[string]any)
			fanned, _ := emitted["fanout"].([]any)
			if len(fanned) != 2 {
				t.Fatalf("response fanout = %+v, want 2 entries", emitted["fanout"])
			}
		})
	}
}

// TestOnlinePublishingDoesNotEmitATag guards the Info Assessment side
// of the fan-out: publishing fusionInfo online must not introduce an extra tag.
func TestOnlinePublishingDoesNotEmitATag(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()
	branch, err := NewBranch(Config{ProxyEndpoint: envoy.URL, Name: "Info Assessment", AutoAssess: true})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/publishInfo",
		strings.NewReader(`{"flow":"info","output_tag":"fusion-info","fanout_target":"assessment","fusionInfo":{"summary":"ready"}}`))
	req.Header.Set("taskid", "t-online")
	req.Header.Set("spanid", "s-online")
	rec := httptest.NewRecorder()
	branch.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/publishInfo status = %d: %s", rec.Code, rec.Body.String())
	}
	cap.mu.Lock()
	defer cap.mu.Unlock()
	if cap.calls != 0 {
		t.Fatalf("online publishing emitted %d extra tag(s)", cap.calls)
	}
	var out map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if out["stage"] != "online" || out["service"] != "Info Assessment" {
		t.Fatalf("/publishInfo response = %+v", out)
	}
}

// TestAssessmentWaitsForManualConfirm verifies the default Info
// Assessment behavior: /assessSuggestion buffers the task and returns without
// emitting, the pending decision survives a service restart from the store
// file, and /confirm resumes the flow with the buffered span as parent.
func TestAssessmentWaitsForManualConfirm(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	storePath := filepath.Join(t.TempDir(), "assessments.json")
	newBranch := func() *Service {
		t.Helper()
		svc, err := NewBranch(Config{ProxyEndpoint: envoy.URL, AssessmentStorePath: storePath})
		if err != nil {
			t.Fatal(err)
		}
		return svc
	}
	branch := newBranch()

	suggestionBody := `{"flow":"info","stage":"candidateInfo","candidateInfo":` +
		`[{"id":"S1","score":0.92,"title":"Primary match"},` +
		`{"id":"S2","score":0.74,"title":"Secondary match"},` +
		`{"id":"S3","score":0.61,"title":"Alternative match"}]}`
	req := httptest.NewRequest(http.MethodPost, "/assessSuggestion", strings.NewReader(suggestionBody))
	req.Header.Set("taskid", "t-manual")
	req.Header.Set("spanid", "s-suggestion")
	req.Header.Set("parent-spanid", "s-infoInfo")
	rec := httptest.NewRecorder()
	branch.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/assessSuggestion status = %d: %s", rec.Code, rec.Body.String())
	}
	var created map[string]any
	if err := json.Unmarshal(rec.Body.Bytes(), &created); err != nil {
		t.Fatal(err)
	}
	if created["status"] != "pending" || created["taskid"] != "t-manual" || created["spanid"] != "s-suggestion" {
		t.Fatalf("/assessSuggestion response = %+v", created)
	}
	cap.mu.Lock()
	calls := cap.calls
	cap.mu.Unlock()
	if calls != 0 {
		t.Fatalf("pending assessment emitted %d downstream tag(s)", calls)
	}

	// A new service instance reading the same store still sees the pending task.
	restarted := newBranch()
	assertPending := func(h http.Handler, want int) {
		t.Helper()
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest(http.MethodGet, "/assessments", nil))
		if r.Code != http.StatusOK {
			t.Fatalf("/assessments status = %d: %s", r.Code, r.Body.String())
		}
		var out struct {
			Pending []assessmentView `json:"pending"`
		}
		if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil {
			t.Fatal(err)
		}
		if len(out.Pending) != want {
			t.Fatalf("pending assessments = %d, want %d", len(out.Pending), want)
		}
		if want > 0 {
			p := out.Pending[0]
			if p.TaskID != "t-manual" || p.SpanID != "s-suggestion" || p.ParentSpanID != "s-infoInfo" || p.Flow != "info" {
				t.Fatalf("pending view = %+v", p)
			}
			if len(p.CandidateInfo) != 3 {
				t.Fatalf("candidateInfo = %+v", p.CandidateInfo)
			}
		}
	}
	assertPending(branch.Handler(), 1)
	assertPending(restarted.Handler(), 1)

	confirmReq := httptest.NewRequest(http.MethodPost, "/confirm",
		strings.NewReader(`{"taskid":"t-manual","candidate_id":"S2"}`))
	confirmRec := httptest.NewRecorder()
	restarted.Handler().ServeHTTP(confirmRec, confirmReq)
	if confirmRec.Code != http.StatusOK {
		t.Fatalf("/confirm status = %d: %s", confirmRec.Code, confirmRec.Body.String())
	}
	var confirmed map[string]any
	if err := json.Unmarshal(confirmRec.Body.Bytes(), &confirmed); err != nil {
		t.Fatal(err)
	}
	emitted, ok := confirmed["emitted"].(map[string]any)
	if !ok {
		t.Fatalf("/confirm response = %+v", confirmed)
	}
	if emitted["tag"] != "decision" || emitted["parent_spanid"] != "s-suggestion" {
		t.Fatalf("emitted = %+v", emitted)
	}
	newSpan, _ := emitted["spanid"].(string)
	if newSpan == "" || newSpan == "s-suggestion" {
		t.Fatalf("confirm did not generate a new spanid: %+v", emitted)
	}

	cap.mu.Lock()
	defer cap.mu.Unlock()
	if cap.calls != 1 || cap.path != "/output/decision" {
		t.Fatalf("downstream calls = %d, path = %q", cap.calls, cap.path)
	}
	if got := cap.header.Get("parent-spanid"); got != "s-suggestion" {
		t.Fatalf("downstream parent-spanid = %q, want s-suggestion", got)
	}
	if got := cap.header.Get("taskid"); got != "t-manual" {
		t.Fatalf("downstream taskid = %q, want t-manual", got)
	}
	var out map[string]any
	if err := json.Unmarshal([]byte(cap.body), &out); err != nil {
		t.Fatalf("decode emitted body: %v (%s)", err, cap.body)
	}
	if out["stage"] != "decision" || out["candidates"] != float64(3) {
		t.Fatalf("emitted payload = %+v", out)
	}
	decision, ok := out["decision"].(map[string]any)
	if !ok || decision["id"] != "S2" {
		t.Fatalf("operator-selected decision = %+v", out["decision"])
	}
	note, _ := out["selection_note"].(string)
	if !strings.Contains(note, "operator confirmed") {
		t.Fatalf("selection_note = %q", note)
	}
}

// TestAssessmentReplaySkipsManualConfirmation verifies that a re-run entering
// the MANUAL node carries replay_skip_manual and proceeds straight to the
// decision tag (and therefore Fusion /fuseDecision) without buffering a new
// pending human confirmation.
func TestAssessmentReplaySkipsManualConfirmation(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	branch, err := NewBranch(Config{
		ProxyEndpoint:       envoy.URL,
		AssessmentStorePath: filepath.Join(t.TempDir(), "assessments.json"),
	})
	if err != nil {
		t.Fatal(err)
	}
	body := `{"flow":"info","stage":"candidateInfo","candidateInfo":` +
		`[{"id":"S1","score":0.92,"title":"Primary match"}],` +
		`"replay_of":"t-replay","replay_from":"fusion-suggestion","replay_run":"run-1","replay_skip_manual":"true"}`
	req := httptest.NewRequest(http.MethodPost, "/assessSuggestion", strings.NewReader(body))
	req.Header.Set("taskid", "t-replay")
	req.Header.Set("spanid", "s-suggestion")
	req.Header.Set("parent-spanid", "s-infoInfo")
	rec := httptest.NewRecorder()
	branch.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/assessSuggestion status = %d: %s", rec.Code, rec.Body.String())
	}
	cap.mu.Lock()
	calls, path := cap.calls, cap.path
	cap.mu.Unlock()
	if calls != 1 || path != "/output/decision" {
		t.Fatalf("downstream calls = %d, path = %q, want 1 /output/decision", calls, path)
	}
	listRec := httptest.NewRecorder()
	branch.Handler().ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/assessments", nil))
	var pending struct {
		Pending []assessmentView `json:"pending"`
	}
	_ = json.Unmarshal(listRec.Body.Bytes(), &pending)
	if len(pending.Pending) != 0 {
		t.Fatalf("replay buffered %d pending assessment(s), want 0", len(pending.Pending))
	}
}

func TestClearAssessmentsDropsPendingDecisions(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	storePath := filepath.Join(t.TempDir(), "assessments.json")
	svc, err := NewBranch(Config{ProxyEndpoint: envoy.URL, AssessmentStorePath: storePath})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/assessSuggestion",
		strings.NewReader(`{"flow":"info","stage":"candidateInfo","candidateInfo":[{"id":"S1","score":0.92}]}`))
	req.Header.Set("taskid", "stale-task")
	req.Header.Set("spanid", "s-suggestion")
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("/assessSuggestion = %d: %s", rec.Code, rec.Body.String())
	}
	clearRec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(clearRec, httptest.NewRequest(http.MethodPost, "/clear-assessments", nil))
	if clearRec.Code != http.StatusOK {
		t.Fatalf("/clear-assessments = %d: %s", clearRec.Code, clearRec.Body.String())
	}
	var cleared struct {
		Cleared int `json:"cleared"`
	}
	if err := json.Unmarshal(clearRec.Body.Bytes(), &cleared); err != nil || cleared.Cleared != 1 {
		t.Fatalf("/clear-assessments response = %s (%v)", clearRec.Body.String(), err)
	}
	// A fresh instance loading the same store must not resurrect the old task.
	restarted, err := NewBranch(Config{ProxyEndpoint: envoy.URL, AssessmentStorePath: storePath})
	if err != nil {
		t.Fatal(err)
	}
	listRec := httptest.NewRecorder()
	restarted.Handler().ServeHTTP(listRec, httptest.NewRequest(http.MethodGet, "/assessments", nil))
	var pending struct {
		Pending []assessmentView `json:"pending"`
	}
	if err := json.Unmarshal(listRec.Body.Bytes(), &pending); err != nil {
		t.Fatal(err)
	}
	if len(pending.Pending) != 0 {
		t.Fatalf("pending after clear = %+v, want empty", pending.Pending)
	}
	confirmRec := httptest.NewRecorder()
	restarted.Handler().ServeHTTP(confirmRec, httptest.NewRequest(http.MethodPost, "/confirm",
		strings.NewReader(`{"taskid":"stale-task"}`)))
	if confirmRec.Code != http.StatusNotFound {
		t.Fatalf("/confirm after clear = %d, want 404: %s", confirmRec.Code, confirmRec.Body.String())
	}
}
