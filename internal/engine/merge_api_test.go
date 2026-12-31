// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

type fakeMergeStore struct {
	mu      sync.Mutex
	records map[string]*pgstore.MergeRecord
}

func newFakeMergeStore() *fakeMergeStore {
	return &fakeMergeStore{records: map[string]*pgstore.MergeRecord{}}
}

func (f *fakeMergeStore) RecordMerge(_ context.Context, rec pgstore.MergeRecord) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.records[rec.MergeID]; ok {
		return false, nil
	}
	cp := rec
	cp.Members = append([]pgstore.MergeMember(nil), rec.Members...)
	f.records[rec.MergeID] = &cp
	return true, nil
}

func (f *fakeMergeStore) AllMerges(_ context.Context, _ int) ([]*pgstore.MergeRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*pgstore.MergeRecord, 0, len(f.records))
	for _, r := range f.records {
		cp := *r
		cp.Members = append([]pgstore.MergeMember(nil), r.Members...)
		out = append(out, &cp)
	}
	return out, nil
}

// MergesSince mirrors the PostgreSQL keyset query: records strictly after
// (at, id) in ascending (created_at, merge_id) order, capped at limit.
func (f *fakeMergeStore) MergesSince(_ context.Context, at time.Time, id string, limit int) ([]*pgstore.MergeRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]*pgstore.MergeRecord, 0, len(f.records))
	for _, r := range f.records {
		if !afterMergeCursor(r.CreatedAt, r.MergeID, at, id) {
			continue
		}
		cp := *r
		cp.Members = append([]pgstore.MergeMember(nil), r.Members...)
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].CreatedAt.Equal(out[j].CreatedAt) {
			return out[i].CreatedAt.Before(out[j].CreatedAt)
		}
		return out[i].MergeID < out[j].MergeID
	})
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func afterMergeCursor(createdAt time.Time, id string, at time.Time, curID string) bool {
	if !createdAt.Equal(at) {
		return createdAt.After(at)
	}
	return id > curID
}

func (f *fakeMergeStore) GetMerge(_ context.Context, id string) (*pgstore.MergeRecord, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	r, ok := f.records[id]
	if !ok {
		return nil, nil
	}
	cp := *r
	cp.Members = append([]pgstore.MergeMember(nil), r.Members...)
	return &cp, nil
}

const mergeAPIBody = `{
  "merge_id":"m-api-1", "survivor_taskid":"task-original", "survivor_spanid":"sp-1",
  "flow_type":"info", "group":"batch-1", "merge_point":"info:/processInfo",
  "merge_next_tag":"infoInfo", "decider":"same-target", "decider_rule":"smallest-taskid",
  "reason":"algorithm grouped 2 info calls as target T-7",
  "members":[{"taskid":"task-original","spanid":"sp-1"},{"taskid":"task-member","spanid":"sp-member-1"}]
}`

func mergeAPIHandler(t *testing.T, store *Store, db *fakeMergeStore, cap *capturedReplay) http.Handler {
	t.Helper()
	h := NewHTTPServer(store).WithMergeStore(db)
	if cap != nil {
		upstream := httptest.NewServer(cap.handler(t))
		t.Cleanup(upstream.Close)
		h = h.WithReplay(ReplayConfig{
			OutputURL: upstream.URL, IngestURL: upstream.URL + "/ingest",
			HTTPClient: &http.Client{Timeout: 5 * time.Second},
		})
	}
	return h.Handler()
}

func postMerge(t *testing.T, h http.Handler, body string) (int, string) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodPost, "/api/v1/flows/merge", strings.NewReader(body)))
	return w.Code, w.Body.String()
}

func TestRecordMergeWritesFactAndLabelsFlows(t *testing.T) {
	store := replayStore(t)
	db := newFakeMergeStore()
	h := mergeAPIHandler(t, store, db, nil)

	code, body := postMerge(t, h, mergeAPIBody)
	if code != http.StatusOK || !strings.Contains(body, `"status":"recorded"`) {
		t.Fatalf("record merge = %d %s", code, body)
	}
	code, body = postMerge(t, h, mergeAPIBody)
	if code != http.StatusOK || !strings.Contains(body, `"status":"duplicate"`) {
		t.Fatalf("repeat merge = %d %s", code, body)
	}
	if len(db.records) != 1 {
		t.Fatalf("duplicate wrote %d records, want 1", len(db.records))
	}

	survivor := store.Get("task-original")
	if survivor.MergeRole != MergeRoleSurvivor || survivor.MergeNextTag != "infoInfo" ||
		len(survivor.MergeMembers) != 2 {
		t.Fatalf("survivor not labelled: %+v", survivor)
	}
	member := store.Get("task-member")
	if member == nil || member.Status != StatusMerged || member.MergeRole != MergeRoleMember ||
		member.MergedInto != "task-original" {
		t.Fatalf("member not terminal: %+v", member)
	}

	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/merges?taskid=task-member", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "m-api-1") {
		t.Fatalf("list merges = %d %s", w.Code, w.Body.String())
	}
	w = httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/api/v1/merges/m-api-1", nil))
	if w.Code != http.StatusOK || !strings.Contains(w.Body.String(), "task-member") {
		t.Fatalf("get merge = %d %s", w.Code, w.Body.String())
	}
}

func TestRecordMergeRejectsIncompleteBodies(t *testing.T) {
	h := mergeAPIHandler(t, replayStore(t), newFakeMergeStore(), nil)
	for _, body := range []string{
		`{}`,
		`{"merge_id":"m","survivor_taskid":"s","merge_next_tag":"infoInfo","members":[{"taskid":"s"}]}`,
		`not json`,
	} {
		if code, _ := postMerge(t, h, body); code != http.StatusBadRequest {
			t.Errorf("merge body %q returned %d, want 400", body, code)
		}
	}
}

func TestReplayGateRejectsMemberEverywhere(t *testing.T) {
	store := replayStore(t)
	h := mergeAPIHandler(t, store, newFakeMergeStore(), nil)
	if code, body := postMerge(t, h, mergeAPIBody); code != http.StatusOK {
		t.Fatalf("setup merge = %d %s", code, body)
	}
	for _, body := range []string{
		`{"spanid":"sp-member-1"}`,
		`{"tag":"info"}`,
		`{"entry":true}`,
	} {
		code, _ := postReplay(t, h, "task-member", body)
		if code != http.StatusBadRequest {
			t.Errorf("member replay %s = %d, want 400", body, code)
		}
	}
}

func TestReplayGateAllowsSurvivorOnlyFromMergeNextTag(t *testing.T) {
	store := replayStore(t)
	cap := &capturedReplay{}
	db := newFakeMergeStore()
	h := mergeAPIHandler(t, store, db, cap)
	if code, body := postMerge(t, h, mergeAPIBody); code != http.StatusOK {
		t.Fatalf("setup merge = %d %s", code, body)
	}
	// In a real merge the surviving infoInfo body carries the markers. Simulate that
	// recorded call so we can verify replay preserves them downstream.
	postMergeBody := `{"flow":"info","stage":"algorithm",` +
		`"merge_id":"m-api-1","merge_next_tag":"infoInfo","merge_survivor":"task-original",` +
		`"merge_members":[{"taskid":"task-original","spanid":"sp-1"},{"taskid":"task-member","spanid":"sp-member-1"}]}`
	if err := store.Apply(flowagent.TraceEvent{
		Phase: "request", Tag: "infoInfo", TaskID: "task-original", SpanID: "sp-2",
		Method: "POST", Path: "/output/infoInfo", Body: postMergeBody, Timestamp: time.Now().Add(-time.Second),
	}); err != nil {
		t.Fatal(err)
	}

	for _, body := range []string{`{"entry":true}`, `{"spanid":"sp-1"}`, `{"tag":"info"}`} {
		if code, _ := postReplay(t, h, "task-original", body); code != http.StatusBadRequest {
			t.Errorf("survivor replay %s = %d, want 400", body, code)
		}
	}

	code, out := postReplay(t, h, "task-original", `{"spanid":"sp-2"}`)
	if code != http.StatusOK || out.From != "infoInfo" || out.Tag != "infoInfo" {
		t.Fatalf("survivor replay from infoInfo = %d %+v", code, out)
	}
	_, _, _, body := cap.snapshot()
	for _, want := range []string{
		`"merge_id":"m-api-1"`, `"merge_next_tag":"infoInfo"`, `"merge_survivor":"task-original"`,
		`"replay_run":"`, `"taskid":"task-member"`,
	} {
		if !strings.Contains(string(body), want) {
			t.Errorf("replay body lost %s: %s", want, body)
		}
	}
	member := store.Get("task-member")
	if member.Status != StatusMerged {
		t.Fatalf("survivor replay changed member status to %q", member.Status)
	}
}

func TestReloadMergesRehydratesReadModel(t *testing.T) {
	store := replayStore(t)
	db := newFakeMergeStore()
	h := NewHTTPServer(store).WithMergeStore(db)
	if code, body := postMerge(t, h.Handler(), mergeAPIBody); code != http.StatusOK {
		t.Fatalf("setup merge = %d %s", code, body)
	}
	// Simulate a Pod replacement: a fresh read model with no flows at all.
	fresh, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	NewHTTPServer(fresh).WithMergeStore(db).ReloadMerges()
	if got := fresh.Get("task-member"); got == nil || got.Status != StatusMerged {
		t.Fatalf("merge fact not rehydrated: %+v", got)
	}
	if got := fresh.Get("task-original"); got == nil || got.MergeID != "m-api-1" {
		t.Fatalf("survivor fact not rehydrated: %+v", got)
	}
}

func TestHydrateMissingRowsAddsTerminatedStep(t *testing.T) {
	s := testStore(t)
	base := time.Now().Add(-time.Minute)
	emit(t, s, "gap-1", "info", "request", "", "sp-info", base)
	emit(t, s, "gap-1", "info", "response", "200", "sp-info", base.Add(100*time.Millisecond))
	done := base.Add(200 * time.Millisecond)
	hydrateMissingRows(s, []*pgstore.Row{{
		TaskID: "gap-1", SpanID: "sp-term", Tag: "terminated", Status: "completed",
		HTTPStatus: "200", SourceService: "fusion-service", TargetService: "review-service",
		Body:      `{"service":"Fusion","stop_tag":"infoInfo","stop_reason":"Fusion (/processInfo)"}`,
		CreatedAt: base.Add(150 * time.Millisecond), CompletedAt: &done,
	}})
	f := s.Get("gap-1")
	if f == nil || f.Status != StatusTerminated {
		t.Fatalf("hydrated flow = %+v, want terminated", f)
	}
	if f.StopTag != "infoInfo" || f.StopService != "Fusion" || f.StopReason != "Fusion (/processInfo)" {
		t.Fatalf("hydrated stop metadata = %q/%q/%q", f.StopTag, f.StopService, f.StopReason)
	}
	if len(f.Steps) != 2 {
		t.Fatalf("steps = %d, want 2", len(f.Steps))
	}
}

func TestMergeAPIFactsAreJSONSerializable(t *testing.T) {
	f := MergeFact{MergeID: "m", SurvivorTaskID: "s", Members: []MergeMemberRef{{TaskID: "s"}}}
	b, err := json.Marshal(f)
	if err != nil || !strings.Contains(string(b), `"survivor_taskid":"s"`) {
		t.Fatalf("merge fact JSON = %s, err = %v", b, err)
	}
}
