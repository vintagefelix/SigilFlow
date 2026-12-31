// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

func mergeTestStore(t *testing.T) *Store {
	t.Helper()
	s, err := NewStore(StoreConfig{Pipelines: [][]string{
		{"info", "infoInfo", "rd-suggestion", "rd-decision", "rd-fusion-info"},
		{"image", "imageInfo", "img-suggestion", "img-decision", "img-fusion-info"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func sampleMergeFact() MergeFact {
	return MergeFact{
		MergeID:        "m-1",
		SurvivorTaskID: "task-a",
		SurvivorSpanID: "sp-a1",
		FlowType:       "info",
		Group:          "batch-1",
		MergePoint:     "info:/processInfo",
		MergeNextTag:   "infoInfo",
		Decider:        "same-target",
		DeciderRule:    "smallest-taskid",
		Reason:         "algorithm grouped 3 info calls as target T-17",
		Members: []MergeMemberRef{
			{TaskID: "task-a", SpanID: "sp-a1"},
			{TaskID: "task-b", SpanID: "sp-b1"},
			{TaskID: "task-c", SpanID: "sp-c1"},
		},
	}
}

func TestApplyMergeLabelsBothSides(t *testing.T) {
	s := mergeTestStore(t)
	fact := sampleMergeFact()

	// Give the survivor a recorded info so we can verify upstream steps survive.
	if err := s.Apply(flowagent.TraceEvent{
		Phase: "request", Tag: "info", TaskID: "task-a", SpanID: "sp-a1",
		Method: "POST", Path: "/output/info", Timestamp: time.Now().Add(-time.Minute),
	}); err != nil {
		t.Fatal(err)
	}
	if !s.ApplyMerge(fact) {
		t.Fatal("first ApplyMerge reported no change")
	}
	if s.ApplyMerge(fact) {
		t.Fatal("second ApplyMerge should be a no-op")
	}

	survivor := s.Get("task-a")
	if survivor.MergeRole != MergeRoleSurvivor || survivor.MergeID != "m-1" ||
		survivor.MergeNextTag != "infoInfo" || len(survivor.MergeMembers) != 3 {
		t.Fatalf("survivor labels missing: %+v", survivor)
	}
	if len(survivor.Steps) != 1 {
		t.Fatalf("survivor upstream steps were lost: %d", len(survivor.Steps))
	}
	for _, id := range []string{"task-b", "task-c"} {
		m := s.Get(id)
		if m == nil || m.Status != StatusMerged || m.MergeRole != MergeRoleMember ||
			m.MergedInto != "task-a" || m.Stale {
			t.Fatalf("member %s not terminal: %+v", id, m)
		}
		if m.StepIndex != 1 || m.Progress != 20 {
			t.Fatalf("member %s progress = %d/%d, want 1/20", id, m.StepIndex, m.Progress)
		}
	}

	st := s.Stats()
	if st.Merged != 2 || st.Running != 1 {
		t.Fatalf("stats = %+v, want merged=2 running=1", st)
	}
}

func TestRestoredMergeFactsCarryRealTimeAndProgress(t *testing.T) {
	s := mergeTestStore(t)
	fact := MergeFact{
		MergeID:        "m-restored",
		SurvivorTaskID: "20261217-191832-05e50515",
		FlowType:       "info",
		Group:          "row-demo3",
		MergePoint:     "info:/processInfo",
		MergeNextTag:   "infoInfo",
		Members: []MergeMemberRef{
			{TaskID: "20261217-191832-05e50515"},
			{TaskID: "20261217-191832-3fa274fe"},
		},
	}
	s.ApplyMerge(fact)

	want, ok := taskIDTime(fact.SurvivorTaskID)
	if !ok {
		t.Fatal("taskid time should parse")
	}
	survivor := s.Get(fact.SurvivorTaskID)
	if !survivor.StartedAt.Equal(want) || !survivor.UpdatedAt.Equal(want) {
		t.Fatalf("restored survivor time = %s/%s, want %s", survivor.StartedAt, survivor.UpdatedAt, want)
	}
	if survivor.Current != "infoInfo" || survivor.StepIndex != 1 || survivor.Progress != 20 {
		t.Fatalf("restored survivor progress = %q %d/%d, want infoInfo 1/20",
			survivor.Current, survivor.StepIndex, survivor.Progress)
	}
	member := s.Get("20261217-191832-3fa274fe")
	if member.Status != StatusMerged || member.Current != "info" || member.StepIndex != 1 || member.Progress != 20 {
		t.Fatalf("restored member = %q %s %d/%d, want info merged 1/20",
			member.Current, member.Status, member.StepIndex, member.Progress)
	}

}

func TestMemberStatusSurvivesLateE1Response(t *testing.T) {
	s := mergeTestStore(t)
	s.ApplyMerge(sampleMergeFact())
	// The inbound info response from flow-agent can arrive just after the merge
	// record. It must improve the step without reviving the member flow.
	if err := s.Apply(flowagent.TraceEvent{
		Phase: "response", Tag: "info", TaskID: "task-b", SpanID: "sp-b1",
		Method: "POST", Path: "/output/info", Status: "200", Timestamp: time.Now(),
	}); err != nil {
		t.Fatal(err)
	}
	m := s.Get("task-b")
	if m.Status != StatusMerged {
		t.Fatalf("late response changed member status to %q", m.Status)
	}
	if len(m.Steps) != 1 || m.Steps[0].State != StepOK {
		t.Fatalf("late info response was not recorded: %+v", m.Steps)
	}
}

func TestTagAtOrAfter(t *testing.T) {
	s := mergeTestStore(t)
	cases := []struct {
		tag, from string
		want      bool
	}{
		{"infoInfo", "infoInfo", true},
		{"rd-suggestion", "infoInfo", true},
		{"info", "infoInfo", false},
		{"imageInfo", "infoInfo", false},
		{"infoInfo", "", true},
		{"infoInfo", "not-configured", false},
	}
	for _, c := range cases {
		if got := s.TagAtOrAfter(c.tag, c.from); got != c.want {
			t.Errorf("TagAtOrAfter(%q,%q) = %v, want %v", c.tag, c.from, got, c.want)
		}
	}
}

func TestMergeFieldsSurviveJSONRoundTrip(t *testing.T) {
	s := mergeTestStore(t)
	s.ApplyMerge(sampleMergeFact())
	b, err := json.Marshal(s.Get("task-a"))
	if err != nil {
		t.Fatal(err)
	}
	var got Flow
	if err := json.Unmarshal(b, &got); err != nil {
		t.Fatal(err)
	}
	if got.MergeID != "m-1" || got.MergeRole != MergeRoleSurvivor || len(got.MergeMembers) != 3 {
		t.Fatalf("merge labels lost in JSON round trip: %+v", got)
	}
	if !containsTask(got.MergeMembers, "task-c") {
		t.Fatal("member list lost task-c")
	}
}

func containsTask(list []MergeMemberRef, taskID string) bool {
	for _, m := range list {
		if m.TaskID == taskID {
			return true
		}
	}
	return false
}
