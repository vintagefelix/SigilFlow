// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// manualDecision is recorded once the external actor has decided a manual wait.
type manualDecision struct {
	Decision string    `json:"decision"`
	Approver string    `json:"approver,omitempty"`
	Comment  string    `json:"comment,omitempty"`
	At       time.Time `json:"at"`
}

// pendingReview holds the context required for manual review.
// Ctx.SpanID is the spanid of /output/infoInfo; after a human submits a decision it becomes the parent-spanid of r3plus.
// WaitID/Deadline/Status are set for Manual Process wait-node to-dos; the exported
// zero values keep the legacy /assessSuggestion buffering path compatible.
type pendingReview struct {
	TaskID       string             `json:"taskid"`
	WaitID       string             `json:"wait_id,omitempty"`
	Node         string             `json:"node,omitempty"`
	Signal       string             `json:"signal,omitempty"`
	Deadline     time.Time          `json:"deadline,omitempty"`
	Ctx          flowclient.Context `json:"ctx"`
	Body         []byte             `json:"body"`
	ParentSpanID string             `json:"parent_spanid,omitempty"`
	CreatedAt    time.Time          `json:"created_at"`
	Status       string             `json:"status,omitempty"`
	Decision     *manualDecision    `json:"decision,omitempty"`
}

type reviewSnapshot struct {
	Items []pendingReview `json:"items"`
}

type reviewStore struct {
	mu    sync.Mutex
	path  string
	items map[string]pendingReview
}

func newReviewStore(path string) (*reviewStore, error) {
	s := &reviewStore{path: path, items: make(map[string]pendingReview)}
	if path == "" {
		return s, nil
	}
	b, err := os.ReadFile(path)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read review store: %w", err)
	}
	if len(b) == 0 {
		return s, nil
	}
	var snap reviewSnapshot
	if err := json.Unmarshal(b, &snap); err != nil {
		return nil, fmt.Errorf("parse review store: %w", err)
	}
	for _, item := range snap.Items {
		s.items[item.TaskID] = item
	}
	return s, nil
}

func (s *reviewStore) put(item pendingReview) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.items[item.TaskID] = item
	return s.saveLocked()
}

func (s *reviewStore) get(taskID string) (pendingReview, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[taskID]
	return item, ok
}

// decide closes a pending manual to-do after the engine accepted the decision.
func (s *reviewStore) decide(taskID, decision, approver, comment string) (pendingReview, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[taskID]
	if !ok || item.status() != "pending" {
		return pendingReview{}, false, nil
	}
	item.Status = decision
	item.Decision = &manualDecision{
		Decision: decision, Approver: approver, Comment: comment, At: time.Now().UTC(),
	}
	s.items[taskID] = item
	return item, true, s.saveLocked()
}

// expire closes a pending to-do whose engine wait is no longer completable
// (timed out, cancelled, or completed elsewhere).
func (s *reviewStore) expire(taskID, reason string) (pendingReview, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[taskID]
	if !ok || item.status() != "pending" {
		return pendingReview{}, false, nil
	}
	item.Status = "expired"
	item.Decision = &manualDecision{Decision: "expired", Comment: reason, At: time.Now().UTC()}
	s.items[taskID] = item
	return item, true, s.saveLocked()
}

func (item pendingReview) status() string {
	if item.Status == "" {
		return "pending"
	}
	return item.Status
}

func (s *reviewStore) take(taskID string) (pendingReview, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	item, ok := s.items[taskID]
	if !ok {
		return pendingReview{}, false
	}
	delete(s.items, taskID)
	if err := s.saveLocked(); err != nil {
		// If the event was already emitted but persistence failed, only restart recovery is affected; it does not block the approval.
		fmt.Fprintf(os.Stderr, "[review] persist after take failed: %v\n", err)
	}
	return item, true
}

func (s *reviewStore) list() []pendingReview {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]pendingReview, 0, len(s.items))
	for _, item := range s.items {
		out = append(out, item)
	}
	return out
}

// clear drops every buffered assessment and persists the empty snapshot so a
// "Clear all data" reset cannot resurrect half-finished tasks later.
func (s *reviewStore) clear() (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	n := len(s.items)
	s.items = make(map[string]pendingReview)
	return n, s.saveLocked()
}

func (s *reviewStore) saveLocked() error {
	if s.path == "" {
		return nil
	}
	snap := reviewSnapshot{Items: s.listLocked()}
	b, err := json.MarshalIndent(snap, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func (s *reviewStore) listLocked() []pendingReview {
	out := make([]pendingReview, 0, len(s.items))
	for _, item := range s.items {
		out = append(out, item)
	}
	return out
}

// NewReview creates the review service: it stores manual pending tasks and emits r3plus or complete after a decision.
func NewReview(cfg Config) (*Service, error) {
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "review"
	}
	return newService(cfg, "Review", func(s *Service) error {
		store, err := newReviewStore(cfg.ReviewStorePath)
		if err != nil {
			return err
		}
		s.reviews = store
		s.mux.HandleFunc("POST /review", s.createReview)
		s.mux.HandleFunc("POST /approve", s.approve)
		s.mux.HandleFunc("POST /reject", s.reject)
		s.mux.HandleFunc("GET /reviews", s.listReviews)
		s.hasRoot = true
		s.mux.HandleFunc("GET /", s.reviewPage)
		return nil
	})
}

// createReview handles /review (rewritten from /output/infoInfo): it creates a pending task and returns 200 immediately.
// No next tag is emitted before a human decision.
//
// In load-testing mode (AutoApprove), r3plus is emitted directly so the whole chain runs automatically:
// this both avoids stalling the flow at the human step and prevents persisting every pending task from becoming a bottleneck under high-frequency injection.
// The semantics match a human approval: reuse the ctx of this /output/infoInfo call, whose SpanID becomes the
// parent-spanid of r3plus, while the taskid stays unchanged.
func (s *Service) createReview(w http.ResponseWriter, r *http.Request) {
	ctx := flowclient.FromRequest(r)
	if s.cfg.AutoApprove {
		body := readBody(r)
		extra := make(http.Header)
		extra.Set("decision", "approve")
		extra.Set("review-mode", "auto")
		s.emit(w, r, ctx, s.outputTagFromCatalog("/approve", body), body, extra)
		return
	}
	item := pendingReview{
		TaskID:       ctx.TaskID,
		Ctx:          ctx,
		Body:         readBody(r),
		ParentSpanID: r.Header.Get(flowclient.HeaderParentSpanID),
		CreatedAt:    time.Now(),
	}
	if err := s.reviews.put(item); err != nil {
		s.log.Printf("save review failed: %v", err)
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	s.log.Printf("review created taskid=%s spanid=%s parent_spanid=%s",
		ctx.TaskID, ctx.SpanID, r.Header.Get(flowclient.HeaderParentSpanID))
	writeJSON(w, http.StatusOK, map[string]any{
		"status":  "pending",
		"taskid":  ctx.TaskID,
		"spanid":  ctx.SpanID,
		"message": "review created, waiting for human decision",
	})
}

// decisionRequest supports both query parameters and a JSON body.
type decisionRequest struct {
	TaskID   string `json:"taskid"`
	Decision string `json:"decision"`
	Comment  string `json:"comment"`
}

func decodeDecision(r *http.Request) decisionRequest {
	var req decisionRequest
	b := readBody(r)
	if len(b) > 0 {
		_ = json.Unmarshal(b, &req)
	}
	if req.TaskID == "" {
		req.TaskID = r.URL.Query().Get("taskid")
	}
	if req.Decision == "" {
		req.Decision = r.URL.Query().Get("decision")
	}
	if req.Comment == "" {
		req.Comment = r.URL.Query().Get("comment")
	}
	return req
}

func (s *Service) decide(w http.ResponseWriter, r *http.Request, slot, decision string) {
	req := decodeDecision(r)
	if req.TaskID == "" {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "taskid required"})
		return
	}
	item, ok := s.reviews.take(req.TaskID)
	if !ok {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "no pending review for taskid"})
		return
	}
	extra := make(http.Header)
	extra.Set("decision", decision)
	if req.Comment != "" {
		extra.Set("review-comment", req.Comment)
	}
	// Key point: reuse the ctx from /output/infoInfo, whose SpanID becomes the parent-spanid of the next tag.
	tag := s.outputTagFromCatalog("/"+slot, item.Body)
	s.emit(w, r, item.Ctx, tag, item.Body, extra)
}

func (s *Service) approve(w http.ResponseWriter, r *http.Request) {
	s.decide(w, r, "approve", "approve")
}

func (s *Service) reject(w http.ResponseWriter, r *http.Request) {
	// A rejection goes straight to the end of the flow, skipping fusion/dispatch.
	s.decide(w, r, "reject", "reject")
}

func (s *Service) listReviews(w http.ResponseWriter, _ *http.Request) {
	items := s.reviews.list()
	writeJSON(w, http.StatusOK, map[string]any{"pending": items})
}

const reviewPageHTML = `<!doctype html>
<html lang="en"><head><meta charset="utf-8"><title>Review</title>
<style>body{font-family:system-ui;margin:32px;max-width:860px}table{border-collapse:collapse;width:100%}td,th{border:1px solid #ddd;padding:8px;text-align:left}pre{white-space:pre-wrap;word-break:break-all;font-size:12px}button{cursor:pointer;padding:4px 12px}</style></head>
<body><h2>Manual Review Tasks</h2><p id="msg"></p><table><thead><tr><th>taskid</th><th>infoInfo spanid</th><th>Created At</th><th>Content</th><th>Actions</th></tr></thead><tbody id="rows"></tbody></table>
<script>
async function load(){const d=await (await fetch('/reviews')).json();document.getElementById('rows').innerHTML=(d.pending||[]).map(p=>{
 const body=new TextDecoder().decode(new Uint8Array(p.body||[]));
 return '<tr><td>'+p.taskid+'</td><td>'+p.ctx.spanid+'</td><td>'+p.created_at+'</td><td><pre>'+body.replace(/</g,'&lt;')+'</pre></td><td><button onclick="decide(\''+p.taskid+'\',\'approve\')">Approve</button> <button onclick="decide(\''+p.taskid+'\',\'reject\')">Reject</button></td></tr>'}).join('')||'<tr><td colspan="5">No pending reviews</td></tr>'}
async function decide(taskid,decision){const r=await fetch('/'+decision,{method:'POST',headers:{'content-type':'application/json'},body:JSON.stringify({taskid:taskid,decision:decision})});document.getElementById('msg').textContent=decision+' -> '+r.status;load()}
load();setInterval(load,3000);
</script></body></html>`

func (s *Service) reviewPage(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		http.NotFound(w, r)
		return
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(reviewPageHTML))
}
