package joinagent

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func testStore(t *testing.T, cfg StoreConfig) *Store {
	t.Helper()
	if cfg.NextTag == "" {
		cfg.NextTag = "next"
	}
	s, err := NewStore(cfg)
	if err != nil {
		t.Fatalf("NewStore: %v", err)
	}
	return s
}

func response(taskID, tag, spanID, status string) flowagent.TraceEvent {
	return flowagent.TraceEvent{
		Phase: "response", Tag: tag, TaskID: taskID, SpanID: spanID,
		Status: status, Timestamp: time.Now(),
	}
}

func TestTerminalBranchEndsJoinEarly(t *testing.T) {
	s := testStore(t, StoreConfig{TerminalSuffix: "-dist-final"})
	if err := s.Register("term", "s0", []string{"el-info-final", "el-dist-final"}); err != nil {
		t.Fatal(err)
	}
	if actions, _ := s.Apply(response("term", "el-info-final-done", "s1", "200")); len(actions) != 0 {
		t.Fatalf("non-terminal branch emitted: %+v", actions)
	}
	actions, err := s.Apply(response("term", "el-dist-final-done", "s2", "200"))
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].Tag != "next" || actions[0].SpanID != "s2" {
		t.Fatalf("terminal branch did not end flow: %+v", actions)
	}
	if again, _ := s.Apply(response("term", "el-info-final-done", "s3", "200")); len(again) != 0 {
		t.Fatalf("late peer emitted after terminal join: %+v", again)
	}
}

func TestJoinWaitsForAllBranches(t *testing.T) {
	s := testStore(t, StoreConfig{})
	if err := s.Register("t1", "s0", []string{"b1", "b2", "b3"}); err != nil {
		t.Fatal(err)
	}
	if actions, _ := s.Apply(response("t1", "b1-done", "s1", "200")); len(actions) != 0 {
		t.Fatalf("early emit after first branch: %+v", actions)
	}
	if actions, _ := s.Apply(response("t1", "b2-done", "s2", "204")); len(actions) != 0 {
		t.Fatalf("early emit after second branch: %+v", actions)
	}
	actions, err := s.Apply(response("t1", "b3-done", "s3", "200"))
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 {
		t.Fatalf("got %d actions, want 1", len(actions))
	}
	a := actions[0]
	if a.Tag != "next" || a.TaskID != "t1" || a.SpanID != "s3" {
		t.Fatalf("unexpected action: %+v", a)
	}
	var payload struct {
		Branches map[string]map[string]string `json:"branches"`
	}
	if err := json.Unmarshal(a.Body, &payload); err != nil {
		t.Fatal(err)
	}
	if len(payload.Branches) != 3 || payload.Branches["b1"]["spanid"] != "s1" {
		t.Fatalf("unexpected branch summary: %+v", payload.Branches)
	}
	if j := s.Get("t1"); j.Status != StatusDone || j.ResolvedAt == nil {
		t.Fatalf("join not resolved: %+v", j)
	}

	// Duplicate delivery must not emit a second time.
	again, _ := s.Apply(response("t1", "b3-done", "s3", "200"))
	if len(again) != 0 {
		t.Fatalf("duplicate event emitted again: %+v", again)
	}
}

func TestBranchFailureEmitsFailureTag(t *testing.T) {
	s := testStore(t, StoreConfig{FailureTag: "failed-now"})
	_ = s.Register("t2", "s0", []string{"b1", "b2"})
	actions, err := s.Apply(response("t2", "b1-done", "s1", "503"))
	if err != nil {
		t.Fatal(err)
	}
	if len(actions) != 1 || actions[0].Tag != "failed-now" {
		t.Fatalf("want one failure action, got %+v", actions)
	}
	if !strings.Contains(string(actions[0].Body), `"failed":"b1"`) {
		t.Fatalf("failure body missing branch: %s", actions[0].Body)
	}
	if j := s.Get("t2"); j.Status != StatusFailed {
		t.Fatalf("status = %s", j.Status)
	}
	more, _ := s.Apply(response("t2", "b2-done", "s2", "200"))
	if len(more) != 0 {
		t.Fatalf("resolved join emitted again: %+v", more)
	}
}

func TestTimeoutEmitsMissingBranches(t *testing.T) {
	s := testStore(t, StoreConfig{JoinTimeout: 20 * time.Millisecond, TimeoutTag: "timed-out"})
	_ = s.Register("t3", "s0", []string{"b1", "b2"})
	_, _ = s.Apply(response("t3", "b1-done", "s1", "200"))
	time.Sleep(30 * time.Millisecond)

	actions := s.Advance(time.Now())
	if len(actions) != 1 {
		t.Fatalf("got %d timeout actions, want 1", len(actions))
	}
	if actions[0].Tag != "timed-out" || actions[0].SpanID != "s1" {
		t.Fatalf("unexpected timeout action: %+v", actions[0])
	}
	if !strings.Contains(string(actions[0].Body), `"b2"`) {
		t.Fatalf("missing branch not reported: %s", actions[0].Body)
	}
	if again := s.Advance(time.Now()); len(again) != 0 {
		t.Fatalf("timeout emitted twice: %+v", again)
	}
}

func TestPersistenceRoundTrip(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "joins.json")
	s := testStore(t, StoreConfig{StatePath: path})
	_ = s.Register("t4", "s0", []string{"b1", "b2"})
	_, _ = s.Apply(response("t4", "b1-done", "s1", "200"))
	if err := s.Flush(); err != nil {
		t.Fatal(err)
	}

	restored := testStore(t, StoreConfig{StatePath: path})
	if j := restored.Get("t4"); j == nil || j.Status != StatusWaiting || len(j.Branches) != 1 {
		t.Fatalf("restore failed: %+v", j)
	}
	actions, err := restored.Apply(response("t4", "b2-done", "s2", "200"))
	if err != nil || len(actions) != 1 || actions[0].Tag != "next" {
		t.Fatalf("post-restore apply: actions=%+v err=%v", actions, err)
	}
}

func TestParseBranches(t *testing.T) {
	got, err := parseBranches("b1, b2,b1", nil, 8)
	if err != nil || len(got) != 2 || got[0] != "b1" || got[1] != "b2" {
		t.Fatalf("header parse: %v %v", got, err)
	}
	got, err = parseBranches("", []byte(`{"branches":["c1","c2"]}`), 8)
	if err != nil || len(got) != 2 || got[0] != "c1" {
		t.Fatalf("body parse: %v %v", got, err)
	}
	if _, err := parseBranches("Bad_Tag!", nil, 8); err == nil {
		t.Fatal("invalid branch tag accepted")
	}
	if _, err := parseBranches("b1,b2", nil, 1); err == nil {
		t.Fatal("too many branches accepted")
	}
	if _, err := parseBranches("", nil, 8); err == nil {
		t.Fatal("empty branches accepted")
	}
}

func TestResolveBranchesByFlow(t *testing.T) {
	flows := map[string][]string{
		"info":  {"el-info-final", "el-distribution-final"},
		"order": {"ord-info-final", "ord-distribution-final"},
	}
	got, err := resolveBranches("", []byte(`{"flow":"info","amount":12}`), flows, 8)
	if err != nil || len(got) != 2 || got[0] != "el-info-final" || got[1] != "el-distribution-final" {
		t.Fatalf("info branches: %v %v", got, err)
	}
	got, err = resolveBranches("", []byte(`{"flow":"order"}`), flows, 8)
	if err != nil || len(got) != 2 || got[0] != "ord-info-final" {
		t.Fatalf("order branches: %v %v", got, err)
	}
	got, err = resolveBranches("b1,b2", []byte(`{"flow":"info"}`), flows, 8)
	if err != nil || len(got) != 2 || got[0] != "b1" {
		t.Fatalf("header must take precedence: %v %v", got, err)
	}
	body, err := resolveBranches("", []byte(`{"flow":"order","branches":["c1"]}`), flows, 8)
	if err != nil || len(body) != 1 || body[0] != "c1" {
		t.Fatalf("explicit branches must take precedence: %v %v", body, err)
	}
	if _, err := resolveBranches("", []byte(`{"flow":"unknown"}`), flows, 8); err == nil {
		t.Fatal("unknown flow accepted")
	}
}
