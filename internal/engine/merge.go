// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"fmt"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

// MergeFact is the read-model representation of one recorded merge. It is
// deliberately independent of the PostgreSQL row type so the store can be
// exercised in unit tests without a database.
type MergeFact struct {
	MergeID        string           `json:"merge_id"`
	SurvivorTaskID string           `json:"survivor_taskid"`
	SurvivorSpanID string           `json:"survivor_spanid,omitempty"`
	FlowType       string           `json:"flow_type,omitempty"`
	Group          string           `json:"group,omitempty"`
	MergePoint     string           `json:"merge_point,omitempty"`
	MergeNextTag   string           `json:"merge_next_tag,omitempty"`
	Decider        string           `json:"decider,omitempty"`
	DeciderRule    string           `json:"decider_rule,omitempty"`
	Reason         string           `json:"reason,omitempty"`
	Members        []MergeMemberRef `json:"members,omitempty"`
}

// ApplyMerge folds a durable merge fact into the in-memory read model. It is
// idempotent on merge_id, which lets the engine reload all facts from PG on
// startup and on every Kafka rebuild without duplicating notifications.
//
// The survivor keeps its own status and steps: only the labels are added.
// Every other member becomes terminal (merged), keeps whatever info steps were
// already recorded, and is pinned at the algorithm stage of its chain.
func (s *Store) ApplyMerge(f MergeFact) bool {
	if f.MergeID == "" || f.SurvivorTaskID == "" {
		return false
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	survivor := s.flow(f.SurvivorTaskID)
	if survivor.MergeID == f.MergeID {
		return false // same fact replayed by a reload; nothing to change
	}
	now := time.Now()
	members := append([]MergeMemberRef(nil), f.Members...)
	if len(members) == 0 {
		members = []MergeMemberRef{{TaskID: f.SurvivorTaskID, SpanID: f.SurvivorSpanID}}
	}

	survivor.MergeID = f.MergeID
	survivor.MergeRole = MergeRoleSurvivor
	survivor.MergeSurvivor = f.SurvivorTaskID
	survivor.MergeMembers = append([]MergeMemberRef(nil), members...)
	survivor.MergePoint = f.MergePoint
	survivor.MergeNextTag = f.MergeNextTag
	survivor.MergeReason = f.Reason
	survivor.MergeRule = f.DeciderRule
	if survivor.FlowType == "" {
		survivor.FlowType = normalizeFlowType(f.FlowType)
	}
	if survivor.Group == "" {
		survivor.Group = f.Group
	}
	// A merge fact restored without Kafka events still proves the first hop
	// ran. Label the survivor with the next tag so node filtering and the
	// diagram can place it, and give it the first stage's progress.
	survivorChain := chainForMerge(survivor.FlowType, f.MergeNextTag, s.pipelines)
	if survivor.Current == "" && len(survivorChain) > 0 {
		survivor.Current = f.MergeNextTag
		if survivor.Current == "" {
			survivor.Current = survivorChain[0]
		}
	}
	survivor.StepIndex, survivor.Progress = s.progress(survivor)

	affected := []string{f.SurvivorTaskID}
	for _, m := range members {
		if m.TaskID == "" || m.TaskID == f.SurvivorTaskID {
			continue
		}
		member := s.flow(m.TaskID)
		member.MergeID = f.MergeID
		member.MergeRole = MergeRoleMember
		member.MergeSurvivor = f.SurvivorTaskID
		member.MergedInto = f.SurvivorTaskID
		member.MergeMembers = append([]MergeMemberRef(nil), members...)
		member.MergePoint = f.MergePoint
		member.MergeNextTag = f.MergeNextTag
		member.MergeReason = f.Reason
		member.MergeRule = f.DeciderRule
		if member.FlowType == "" {
			member.FlowType = normalizeFlowType(f.FlowType)
		}
		if member.Group == "" {
			member.Group = f.Group
		}
		member.Status = StatusMerged
		member.Stale = false
		member.Recovered = false
		ended := now
		if t, ok := taskIDTime(m.TaskID); ok {
			ended = t
		}
		if member.EndedAt == nil {
			member.EndedAt = &ended
		}
		if member.Current == "" {
			if chain := chainForMerge(member.FlowType, f.MergeNextTag, s.pipelines); len(chain) > 0 {
				member.Current = chain[0]
			}
		}
		member.StepIndex, member.Progress = s.progress(member)
		affected = append(affected, m.TaskID)
	}

	// The read model is only persisted when -state is set; a merge changes
	// memory either way, so mark dirty unconditionally and let Flush decide.
	s.dirty = s.dirty || s.statePath != ""
	for _, id := range affected {
		s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, id)))
	}
	return true
}

// flow returns an existing flow or creates an empty one. The caller holds s.mu.
func (s *Store) flow(taskID string) *Flow {
	if f, ok := s.flows[taskID]; ok {
		return f
	}
	started := time.Now()
	if t, ok := taskIDTime(taskID); ok {
		started = t
	}
	f := &Flow{
		TaskID:    taskID,
		Status:    StatusRunning,
		StartedAt: started,
		UpdatedAt: started,
		Steps:     make([]*Step, 0, len(s.pipeline)),
		Events:    make([]flowagent.TraceEvent, 0, 8),
	}
	s.flows[taskID] = f
	s.order = append([]string{taskID}, s.order...)
	return f
}

// TagAtOrAfter reports whether tag is at or downstream of `from` in the same
// orchestration chain. It backs the survivor replay gate: the merge point and
// everything above it must not be re-run. A `from` tag that is not configured
// in any chain only allows an exact match, so an operator cannot widen the
// gate by renaming the merge_next_tag in a crafted request.
func (s *Store) TagAtOrAfter(tag, from string) bool {
	if from == "" {
		return true
	}
	if tag == from {
		return true
	}
	for _, chain := range s.pipelines {
		start := indexOf(chain, from)
		if start < 0 {
			continue
		}
		i := indexOf(chain, tag)
		return i >= start && i >= 0
	}
	return false
}
