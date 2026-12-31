// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"log"
	"net/http"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// mergeStore is the durable side of the merge feature. It is a narrow
// interface so the record API can be unit-tested without PostgreSQL.
type mergeStore interface {
	RecordMerge(context.Context, pgstore.MergeRecord) (bool, error)
	AllMerges(context.Context, int) ([]*pgstore.MergeRecord, error)
	MergesSince(context.Context, time.Time, string, int) ([]*pgstore.MergeRecord, error)
	GetMerge(context.Context, string) (*pgstore.MergeRecord, error)
}

// WithMergeStore attaches a merge store. WithPending sets the real PG store
// automatically; this is used by local demos and tests.
func (s *HTTPServer) WithMergeStore(st mergeStore) *HTTPServer {
	s.merges = st
	return s
}

func (s *HTTPServer) requireMergeStore(w http.ResponseWriter) bool {
	if s.merges == nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{
			"error": "durable merge store is not configured (start flow-engine with -pg-dsn)",
		})
		return false
	}
	return true
}

// mergeRequest is written by the algorithm service immediately before it
// emits the single surviving infoInfo. merge_id is the idempotency key, so a retry
// after a network error is harmless.
type mergeRequest struct {
	MergeID        string           `json:"merge_id"`
	SurvivorTaskID string           `json:"survivor_taskid"`
	SurvivorSpanID string           `json:"survivor_spanid"`
	FlowType       string           `json:"flow_type"`
	Group          string           `json:"group"`
	MergePoint     string           `json:"merge_point"`
	MergeNextTag   string           `json:"merge_next_tag"`
	Decider        string           `json:"decider"`
	DeciderRule    string           `json:"decider_rule"`
	Reason         string           `json:"reason"`
	Members        []MergeMemberRef `json:"members"`
}

func (r mergeRequest) fact() MergeFact {
	return MergeFact{
		MergeID:        r.MergeID,
		SurvivorTaskID: r.SurvivorTaskID,
		SurvivorSpanID: r.SurvivorSpanID,
		FlowType:       r.FlowType,
		Group:          r.Group,
		MergePoint:     r.MergePoint,
		MergeNextTag:   r.MergeNextTag,
		Decider:        r.Decider,
		DeciderRule:    r.DeciderRule,
		Reason:         r.Reason,
		Members:        r.Members,
	}
}

func (r mergeRequest) record() pgstore.MergeRecord {
	rec := pgstore.MergeRecord{
		MergeID:        r.MergeID,
		SurvivorTaskID: r.SurvivorTaskID,
		SurvivorSpanID: r.SurvivorSpanID,
		FlowType:       normalizeFlowType(r.FlowType),
		Group:          r.Group,
		MergePoint:     r.MergePoint,
		MergeNextTag:   r.MergeNextTag,
		Decider:        r.Decider,
		DeciderRule:    r.DeciderRule,
		Reason:         r.Reason,
	}
	seen := map[string]bool{}
	for _, m := range r.Members {
		if m.TaskID == "" || seen[m.TaskID] {
			continue
		}
		seen[m.TaskID] = true
		rec.Members = append(rec.Members, pgstore.MergeMember{TaskID: m.TaskID, SpanID: m.SpanID})
	}
	// The survivor is always a member, even when the caller omitted it. One
	// list then serves both the survivor and every absorbed task.
	if !seen[r.SurvivorTaskID] {
		rec.Members = append(rec.Members, pgstore.MergeMember{TaskID: r.SurvivorTaskID, SpanID: r.SurvivorSpanID})
	}
	return rec
}

// recordMerge writes the durable fact first and only then updates the read
// model. The algorithm service emits infoInfo after a successful response, so a
// lost record can never leave members marked as running forever.
func (s *HTTPServer) recordMerge(w http.ResponseWriter, r *http.Request) {
	if !s.requireMergeStore(w) {
		return
	}
	var req mergeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid merge request: " + err.Error()})
		return
	}
	if strings.TrimSpace(req.MergeID) == "" || strings.TrimSpace(req.SurvivorTaskID) == "" ||
		strings.TrimSpace(req.MergeNextTag) == "" || len(req.Members) < 2 {
		writeJSON(w, http.StatusBadRequest, map[string]string{
			"error": "merge_id, survivor_taskid, merge_next_tag and at least two members are required",
		})
		return
	}
	rec := req.record()
	inserted, err := s.merges.RecordMerge(r.Context(), rec)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if !inserted {
		writeJSON(w, http.StatusOK, map[string]any{"status": "duplicate", "merge_id": req.MergeID})
		return
	}
	fact := req.fact()
	// Use the normalized member list (survivor included) for the read model too.
	fact.Members = make([]MergeMemberRef, 0, len(rec.Members))
	for _, m := range rec.Members {
		fact.Members = append(fact.Members, MergeMemberRef{TaskID: m.TaskID, SpanID: m.SpanID})
	}
	s.store.ApplyMerge(fact)
	writeJSON(w, http.StatusOK, map[string]any{
		"status": "recorded", "merge_id": req.MergeID, "survivor": req.SurvivorTaskID,
	})
}

// inMemoryMergeFacts reconstructs merge labels from the read model. It is the
// fallback when the engine runs without PostgreSQL (local demos and tests).
func (s *HTTPServer) inMemoryMergeFacts() []MergeFact {
	seen := map[string]MergeFact{}
	for _, f := range s.store.List(5000) {
		if f.MergeID == "" {
			continue
		}
		if _, ok := seen[f.MergeID]; ok {
			continue
		}
		seen[f.MergeID] = MergeFact{
			MergeID:        f.MergeID,
			SurvivorTaskID: f.MergeSurvivor,
			FlowType:       f.FlowType,
			Group:          f.Group,
			MergePoint:     f.MergePoint,
			MergeNextTag:   f.MergeNextTag,
			DeciderRule:    f.MergeRule,
			Reason:         f.MergeReason,
			Members:        f.MergeMembers,
		}
	}
	out := make([]MergeFact, 0, len(seen))
	for _, f := range seen {
		out = append(out, f)
	}
	return out
}

// listMerges serves GET /api/v1/merges?taskid=<id>. Without taskid it lists
// all known merge facts, which is useful for the Resume Control page.
func (s *HTTPServer) listMerges(w http.ResponseWriter, r *http.Request) {
	taskID := r.URL.Query().Get("taskid")
	var facts []MergeFact
	if s.merges != nil {
		records, err := s.merges.AllMerges(r.Context(), 500)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		for _, rec := range records {
			if taskID != "" && !rec.HasTask(taskID) {
				continue
			}
			f := MergeFact{
				MergeID:        rec.MergeID,
				SurvivorTaskID: rec.SurvivorTaskID,
				SurvivorSpanID: rec.SurvivorSpanID,
				FlowType:       rec.FlowType,
				Group:          rec.Group,
				MergePoint:     rec.MergePoint,
				MergeNextTag:   rec.MergeNextTag,
				Decider:        rec.Decider,
				DeciderRule:    rec.DeciderRule,
				Reason:         rec.Reason,
			}
			for _, m := range rec.Members {
				f.Members = append(f.Members, MergeMemberRef{TaskID: m.TaskID, SpanID: m.SpanID})
			}
			facts = append(facts, f)
		}
	} else {
		for _, f := range s.inMemoryMergeFacts() {
			if taskID == "" || hasMergeTask(f, taskID) {
				facts = append(facts, f)
			}
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"count": len(facts), "merges": facts})
}

func hasMergeTask(f MergeFact, taskID string) bool {
	if f.SurvivorTaskID == taskID {
		return true
	}
	for _, m := range f.Members {
		if m.TaskID == taskID {
			return true
		}
	}
	return false
}

// getMerge serves GET /api/v1/merges/{merge_id}.
func (s *HTTPServer) getMerge(w http.ResponseWriter, r *http.Request) {
	id := r.PathValue("merge_id")
	if s.merges != nil {
		rec, err := s.merges.GetMerge(r.Context(), id)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if rec == nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "merge not found"})
			return
		}
		writeJSON(w, http.StatusOK, rec)
		return
	}
	for _, f := range s.inMemoryMergeFacts() {
		if f.MergeID == id {
			writeJSON(w, http.StatusOK, f)
			return
		}
	}
	writeJSON(w, http.StatusNotFound, map[string]string{"error": "merge not found"})
}

// ReloadMerges rebuilds the read model from scratch: every PG merge fact is
// re-applied and every task in the durable call log is folded back. Kafka and
// -state are emptyDir in the cluster, so this is what keeps both merge labels
// and historical flows correct after a flow-engine Pod replacement. Called
// once at startup; the periodic loop uses SyncMerges so a running engine does
// not re-read the whole table every 30 seconds.
func (s *HTTPServer) ReloadMerges() {
	s.mergeMu.Lock()
	s.mergeCur = mergeCursor{}
	s.taskCur = mergeCursor{}
	s.mergeMu.Unlock()
	s.syncMerges(context.Background(), reloadSyncPages)
}

// SyncMerges incrementally folds in merge facts and call-log tasks created
// since the last successful pass, so steady-state cost is proportional to new
// rows instead of a full table scan every tick.
func (s *HTTPServer) SyncMerges() {
	s.syncMerges(context.Background(), incrementalSyncPages)
}

const (
	mergeSyncPageSize    = 200
	taskSyncPageSize     = 500
	reloadSyncPages      = 100
	incrementalSyncPages = 5
	mergeSyncBudget      = 30 * time.Second
)

// mergeCursor is a (timestamp, id) keyset position shared by the merge and
// task sync loops. Zero value means "from the beginning".
type mergeCursor struct {
	at time.Time
	id string
}

func (s *HTTPServer) syncMerges(ctx context.Context, maxPages int) {
	s.mergeMu.Lock()
	defer s.mergeMu.Unlock()
	syncCtx, cancel := context.WithTimeout(ctx, mergeSyncBudget)
	defer cancel()
	if s.merges != nil {
		s.syncMergeFactsLocked(syncCtx, maxPages)
	}
	if s.calls != nil {
		s.syncTaskIDsLocked(syncCtx, maxPages)
	}
}

func (s *HTTPServer) syncMergeFactsLocked(ctx context.Context, maxPages int) {
	for page := 0; page < maxPages; page++ {
		records, err := s.merges.MergesSince(ctx, s.mergeCur.at, s.mergeCur.id, mergeSyncPageSize)
		if err != nil {
			// A later tick resumes from the same cursor; flow events are unaffected.
			log.Printf("workflow engine: merge sync: %v", err)
			return
		}
		for _, rec := range records {
			s.applyMergeRecordLocked(rec)
			s.mergeCur = mergeCursor{at: rec.CreatedAt, id: rec.MergeID}
		}
		if len(records) < mergeSyncPageSize {
			return
		}
	}
}

func (s *HTTPServer) applyMergeRecordLocked(rec *pgstore.MergeRecord) {
	f := MergeFact{
		MergeID:        rec.MergeID,
		SurvivorTaskID: rec.SurvivorTaskID,
		SurvivorSpanID: rec.SurvivorSpanID,
		FlowType:       rec.FlowType,
		Group:          rec.Group,
		MergePoint:     rec.MergePoint,
		MergeNextTag:   rec.MergeNextTag,
		Decider:        rec.Decider,
		DeciderRule:    rec.DeciderRule,
		Reason:         rec.Reason,
	}
	for _, m := range rec.Members {
		f.Members = append(f.Members, MergeMemberRef{TaskID: m.TaskID, SpanID: m.SpanID})
	}
	s.store.ApplyMerge(f)
	ids := []string{rec.SurvivorTaskID}
	for _, m := range rec.Members {
		ids = append(ids, m.TaskID)
	}
	s.hydrateFromPG(ids...)
}

func (s *HTTPServer) syncTaskIDsLocked(ctx context.Context, maxPages int) {
	for page := 0; page < maxPages; page++ {
		marks, err := s.calls.TaskIDsSince(ctx, s.taskCur.at, s.taskCur.id, taskSyncPageSize)
		if err != nil {
			log.Printf("workflow engine: task sync: %v", err)
			return
		}
		for _, m := range marks {
			rows, err := s.calls.ByTask(ctx, m.TaskID, 500)
			if err != nil {
				// Keep the cursor on this mark so the next pass retries it
				// instead of silently skipping the task.
				log.Printf("workflow engine: task sync %s: %v", m.TaskID, err)
				return
			}
			if len(rows) > 0 {
				hydrateMissingRows(s.store, rows)
			}
			s.taskCur = mergeCursor{at: m.LastAt, id: m.TaskID}
		}
		if len(marks) < taskSyncPageSize {
			return
		}
	}
}

// hydrateMissingRows fills gaps in an existing read model. Kafka can lose a
// fast terminal call (the reserved terminated tag is one example) while PG
// still has the durable row, so a flow that already has steps must not be
// skipped. Store.Apply deduplicates by spanid, which makes this safe to repeat.
func hydrateMissingRows(store *Store, rows []*pgstore.Row) {
	if len(rows) == 0 || store == nil {
		return
	}
	known := map[string]bool{}
	currentRun, currentFrom := "", ""
	if f := store.Get(rows[0].TaskID); f != nil {
		currentRun, currentFrom = f.ReplayRun, f.ReplayFrom
		for _, st := range f.Steps {
			known[st.SpanID] = true
		}
	}
	upstream := map[string]bool{}
	if currentRun != "" && currentFrom != "" && currentFrom != "ingest" {
		upstream = store.beforeReplayTags(currentFrom)
	}
	for _, r := range rows {
		if r == nil || r.SpanID == "" || known[r.SpanID] {
			continue
		}
		run := jsonStringField([]byte(r.Body), ReplayBodyFieldRun)
		// PG keeps every historical execution of a replayed task. Only the
		// current run's calls and the upstream hops preserved by its partial
		// replay may be folded back; older runs were deliberately trimmed.
		if run != "" && currentRun != "" && run != currentRun {
			continue
		}
		if run == "" && currentRun != "" && len(upstream) > 0 && !upstream[r.Tag] {
			continue
		}
		applyCallRow(store, r)
		known[r.SpanID] = true
		if currentRun == "" {
			if f := store.Get(r.TaskID); f != nil {
				currentRun, currentFrom = f.ReplayRun, f.ReplayFrom
				if currentRun != "" && currentFrom != "" && currentFrom != "ingest" {
					upstream = store.beforeReplayTags(currentFrom)
				}
			}
		}
	}
}

// hydrateFromPG folds the durable call log into flows that were recreated from
// a merge fact. The Kafka read model and -state file live on emptyDir, so a
// flow-engine Pod replacement otherwise leaves a fully executed chain looking
// stuck at merge_next_tag with an empty diagram. It is idempotent: flows that
// already have recorded steps are left alone.
func (s *HTTPServer) hydrateFromPG(taskIDs ...string) {
	if s.calls == nil {
		return
	}
	ctx := context.Background()
	for _, id := range taskIDs {
		if id == "" {
			continue
		}
		rows, err := s.calls.ByTask(ctx, id, 500)
		if err != nil || len(rows) == 0 {
			continue
		}
		hydrateMissingRows(s.store, rows)
	}
}

// applyCallRow rebuilds the request/response trace events for one stored hop.
// PG folds both phases into one row: the request time is created_at and the
// response time is completed_at. Keeping the original spanid lets Store.Apply
// merge the two phases into a single Step.
func applyCallRow(store *Store, r *pgstore.Row) {
	if r == nil || store == nil || r.Tag == "" || r.TaskID == "" {
		return
	}
	base := flowagent.TraceEvent{
		Tag:           r.Tag,
		TaskID:        r.TaskID,
		SpanID:        r.SpanID,
		ParentSpanID:  r.ParentSpanID,
		Method:        r.Method,
		Path:          r.Path,
		Headers:       r.Headers,
		Body:          r.Body,
		BodyTruncated: r.BodyTruncated,
		SourceService: r.SourceService,
		TargetService: r.TargetService,
		TargetPath:    r.TargetPath,
	}
	req := base
	req.Phase = "request"
	// The request is emitted by the upstream Pod, which the UI colours from
	// this event; the response belongs to the target Pod.
	req.Pod = r.SourceService
	req.Timestamp = r.CreatedAt
	if req.Timestamp.IsZero() {
		req.Timestamp = r.UpdatedAt
	}
	if req.Timestamp.IsZero() {
		req.Timestamp = time.Now()
	}
	_ = store.ApplyHydrated(req)

	responded := r.Status == "completed" || r.HTTPStatus != ""
	if !responded {
		return
	}
	resp := base
	resp.Phase = "response"
	resp.Pod = r.TargetService
	resp.Body = ""
	resp.BodyTruncated = false
	resp.Status = r.HTTPStatus
	if r.Status == "failed" && resp.Status == "" {
		resp.Status = "500"
	}
	resp.Timestamp = r.UpdatedAt
	if r.CompletedAt != nil && !r.CompletedAt.IsZero() {
		resp.Timestamp = *r.CompletedAt
	}
	if resp.Timestamp.IsZero() {
		resp.Timestamp = req.Timestamp
	}
	_ = store.ApplyHydrated(resp)
}
