// Package joinagent implements a small, reusable fan-in point for the
// tag-based orchestration model. Business services still only emit tags;
// the join agent emits the next tag once every expected branch has replied.
//
// The agent keeps per-taskid state. It is deliberately much smaller than a
// workflow engine: it only understands "wait for N branches, then continue".
package joinagent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

const (
	StatusWaiting  = "waiting"
	StatusDone     = "done"
	StatusFailed   = "failed"
	StatusTimedOut = "timed_out"
)

// Branch is one received branch result.
type Branch struct {
	Tag    string    `json:"tag"`
	SpanID string    `json:"spanid"`
	Status string    `json:"status"`
	Body   string    `json:"body,omitempty"`
	At     time.Time `json:"at"`
}

// Join is the state of one fan-out/fan-in round.
type Join struct {
	TaskID        string             `json:"taskid"`
	FanoutSpanID  string             `json:"fanout_spanid"`
	Expected      []string           `json:"expected"`
	Branches      map[string]*Branch `json:"branches"`
	Seen          map[string]bool    `json:"seen"`
	Status        string             `json:"status"`
	CreatedAt     time.Time          `json:"created_at"`
	ResolvedAt    *time.Time         `json:"resolved_at,omitempty"`
	TriggerSpanID string             `json:"trigger_spanid,omitempty"`
}

// Action is a tag that the caller must emit through the pod-local proxy.
// SpanID is the parent span for that emission; the flowclient generates
// the new span itself.
type Action struct {
	TaskID string
	SpanID string
	Tag    string
	Body   []byte
}

type StoreConfig struct {
	NextTag        string              // tag emitted when all branches arrived
	FailureTag     string              // tag emitted when a branch fails
	TimeoutTag     string              // tag emitted when the join times out
	DoneSuffix     string              // branch "b1" completes as "b1-done"
	TerminalSuffix string              // branch suffix whose response ends the join without waiting for peers
	FlowBranches   map[string][]string // branch tags selected by a body "flow" field
	JoinTimeout    time.Duration       // wait for all branches
	MaxBodyBytes   int                 // clip captured branch bodies
	MaxJoins       int
	StatePath      string
}

type Store struct {
	mu    sync.Mutex
	joins map[string]*Join
	order []string
	cfg   StoreConfig
	dirty bool
}

func NewStore(cfg StoreConfig) (*Store, error) {
	if cfg.NextTag == "" {
		cfg.NextTag = "r3plus"
	}
	if cfg.FailureTag == "" {
		cfg.FailureTag = "join-failed"
	}
	if cfg.TimeoutTag == "" {
		cfg.TimeoutTag = "join-timeout"
	}
	if cfg.DoneSuffix == "" {
		cfg.DoneSuffix = "-done"
	}
	if cfg.JoinTimeout <= 0 {
		cfg.JoinTimeout = 2 * time.Minute
	}
	if cfg.MaxBodyBytes <= 0 {
		cfg.MaxBodyBytes = 4096
	}
	if cfg.MaxJoins <= 0 {
		cfg.MaxJoins = 10000
	}
	s := &Store{
		joins: make(map[string]*Join),
		cfg:   cfg,
	}
	if cfg.StatePath != "" {
		if err := s.load(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

// Register creates (or resets) the join state for a task before branches are
// dispatched. Creating it first avoids a race where a fast branch replies
// before the agent knows what to wait for.
func (s *Store) Register(taskID, fanoutSpanID string, branches []string) error {
	taskID = strings.TrimSpace(taskID)
	if taskID == "" {
		return fmt.Errorf("empty taskid")
	}
	if len(branches) == 0 {
		return fmt.Errorf("no branches to wait for")
	}
	expected := make([]string, 0, len(branches))
	seenBranch := make(map[string]bool, len(branches))
	for _, b := range branches {
		b = strings.TrimSpace(b)
		if b == "" || seenBranch[b] {
			continue
		}
		seenBranch[b] = true
		expected = append(expected, b)
	}
	if len(expected) == 0 {
		return fmt.Errorf("no valid branches to wait for")
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if existing, ok := s.joins[taskID]; ok && existing.Status == StatusWaiting {
		// Duplicate fan-out of the same task: merge newly listed branches.
		for _, b := range expected {
			if _, found := existing.Branches[b]; found || contains(existing.Expected, b) {
				continue
			}
			existing.Expected = append(existing.Expected, b)
		}
		s.markDirtyLocked()
		return nil
	}

	s.joins[taskID] = &Join{
		TaskID:        taskID,
		FanoutSpanID:  fanoutSpanID,
		Expected:      expected,
		Branches:      make(map[string]*Branch),
		Seen:          make(map[string]bool),
		Status:        StatusWaiting,
		CreatedAt:     time.Now(),
		TriggerSpanID: fanoutSpanID, // timeout with no branch uses the fanout span
	}
	if i := indexOf(s.order, taskID); i >= 0 {
		s.order = append(s.order[:i], s.order[i+1:]...)
	}
	s.order = append([]string{taskID}, s.order...)
	s.trimLocked()
	s.markDirtyLocked()
	return nil
}

// Apply folds one trace event into a waiting join. Only response events
// matter: a request alone does not mean the branch finished.
func (s *Store) Apply(e flowagent.TraceEvent) ([]Action, error) {
	if strings.TrimSpace(e.TaskID) == "" {
		return nil, fmt.Errorf("trace event without taskid")
	}
	if e.Tag == "" || !strings.EqualFold(e.Phase, "response") {
		return nil, nil
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	join := s.findWaitingLocked(e.TaskID, e.Tag)
	if join == nil {
		return nil, nil
	}

	key := e.SpanID + "|" + strings.ToLower(e.Phase) + "|" + e.Tag
	if join.Seen[key] {
		return nil, nil // Kafka at-least-once / duplicate HTTP delivery
	}
	join.Seen[key] = true

	branch := s.branchTag(e.Tag)
	if _, already := join.Branches[branch]; already {
		return nil, nil
	}
	ts := e.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}
	join.Branches[branch] = &Branch{
		Tag:    branch,
		SpanID: e.SpanID,
		Status: e.Status,
		Body:   clip(e.Body, s.cfg.MaxBodyBytes),
		At:     ts,
	}
	join.TriggerSpanID = e.SpanID
	s.markDirtyLocked()

	if !successStatus(e.Status) {
		return []Action{s.resolveLocked(join, StatusFailed, s.cfg.FailureTag, map[string]any{
			"taskid":   join.TaskID,
			"failed":   branch,
			"status":   e.Status,
			"branches": s.branchSummaryLocked(join),
		})}, nil
	}

	if s.cfg.TerminalSuffix != "" && strings.HasSuffix(branch, s.cfg.TerminalSuffix) {
		return []Action{s.resolveLocked(join, StatusDone, s.cfg.NextTag, map[string]any{
			"taskid":   join.TaskID,
			"terminal": branch,
			"branches": s.branchSummaryLocked(join),
		})}, nil
	}
	if len(join.Branches) < len(join.Expected) {
		return nil, nil
	}
	return []Action{s.resolveLocked(join, StatusDone, s.cfg.NextTag, map[string]any{
		"taskid":   join.TaskID,
		"branches": s.branchSummaryLocked(join),
	})}, nil
}

// Advance resolves joins whose deadline has passed.
func (s *Store) Advance(now time.Time) []Action {
	s.mu.Lock()
	defer s.mu.Unlock()
	actions := make([]Action, 0)
	for _, id := range s.order {
		join := s.joins[id]
		if join == nil || join.Status != StatusWaiting {
			continue
		}
		if now.Before(join.CreatedAt.Add(s.cfg.JoinTimeout)) {
			continue
		}
		missing := make([]string, 0)
		for _, b := range join.Expected {
			if _, ok := join.Branches[b]; !ok {
				missing = append(missing, b)
			}
		}
		actions = append(actions, s.resolveLocked(join, StatusTimedOut, s.cfg.TimeoutTag, map[string]any{
			"taskid":   join.TaskID,
			"missing":  missing,
			"branches": s.branchSummaryLocked(join),
		}))
	}
	return actions
}

// List returns a snapshot of all joins, most recently created first.
func (s *Store) List() []*Join {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]*Join, 0, len(s.order))
	for _, id := range s.order {
		if j := s.joins[id]; j != nil {
			out = append(out, cloneJoin(j))
		}
	}
	return out
}

func (s *Store) Get(taskID string) *Join {
	s.mu.Lock()
	defer s.mu.Unlock()
	return cloneJoin(s.joins[taskID])
}

func (s *Store) Config() StoreConfig { return s.cfg }

// Flush writes the snapshot if anything changed.
func (s *Store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty || s.cfg.StatePath == "" {
		return nil
	}
	joins := make([]*Join, 0, len(s.order))
	for _, id := range s.order {
		if j := s.joins[id]; j != nil {
			joins = append(joins, cloneJoin(j))
		}
	}
	b, err := json.MarshalIndent(persisted{Joins: joins}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.cfg.StatePath), 0o755); err != nil {
		return err
	}
	tmp := s.cfg.StatePath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.cfg.StatePath); err != nil {
		return err
	}
	s.dirty = false
	return nil
}

type persisted struct {
	Joins []*Join `json:"joins"`
}

func (s *Store) load() error {
	b, err := os.ReadFile(s.cfg.StatePath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read state %s: %w", s.cfg.StatePath, err)
	}
	var p persisted
	if err := json.Unmarshal(b, &p); err != nil {
		return fmt.Errorf("decode state %s: %w", s.cfg.StatePath, err)
	}
	for _, j := range p.Joins {
		if j == nil || j.TaskID == "" {
			continue
		}
		if j.Branches == nil {
			j.Branches = make(map[string]*Branch)
		}
		if j.Seen == nil {
			j.Seen = make(map[string]bool)
		}
		s.joins[j.TaskID] = j
		s.order = append(s.order, j.TaskID)
	}
	return nil
}

func (s *Store) findWaitingLocked(taskID, eventTag string) *Join {
	join := s.joins[taskID]
	if join == nil || join.Status != StatusWaiting {
		return nil
	}
	branch := s.branchTag(eventTag)
	for _, expected := range join.Expected {
		if branch == expected {
			return join
		}
	}
	return nil
}

// branchTag strips the completion suffix. Both "b1-done" and "b1" are accepted
// so the agent also works with services that emit the bare branch tag.
func (s *Store) branchTag(eventTag string) string {
	if s.cfg.DoneSuffix != "" && strings.HasSuffix(eventTag, s.cfg.DoneSuffix) {
		return strings.TrimSuffix(eventTag, s.cfg.DoneSuffix)
	}
	return eventTag
}

func (s *Store) resolveLocked(join *Join, status, tag string, payload map[string]any) Action {
	now := time.Now()
	join.Status = status
	join.ResolvedAt = &now
	b, err := json.Marshal(payload)
	if err != nil {
		b = []byte(`{}`)
	}
	s.markDirtyLocked()
	return Action{
		TaskID: join.TaskID,
		SpanID: join.TriggerSpanID,
		Tag:    tag,
		Body:   b,
	}
}

func (s *Store) branchSummaryLocked(join *Join) map[string]map[string]string {
	out := make(map[string]map[string]string)
	for _, b := range join.Expected {
		if br := join.Branches[b]; br != nil {
			out[b] = map[string]string{"status": br.Status, "spanid": br.SpanID}
		}
	}
	return out
}

func (s *Store) markDirtyLocked() {
	if s.cfg.StatePath != "" {
		s.dirty = true
	}
}

func (s *Store) trimLocked() {
	for len(s.order) > s.cfg.MaxJoins {
		id := s.order[len(s.order)-1]
		delete(s.joins, id)
		s.order = s.order[:len(s.order)-1]
	}
}

func cloneJoin(j *Join) *Join {
	if j == nil {
		return nil
	}
	c := *j
	c.Expected = append([]string(nil), j.Expected...)
	c.Branches = make(map[string]*Branch, len(j.Branches))
	for k, b := range j.Branches {
		copyBranch := *b
		c.Branches[k] = &copyBranch
	}
	c.Seen = make(map[string]bool, len(j.Seen))
	for k, v := range j.Seen {
		c.Seen[k] = v
	}
	if j.ResolvedAt != nil {
		at := *j.ResolvedAt
		c.ResolvedAt = &at
	}
	return &c
}

func successStatus(status string) bool {
	status = strings.TrimSpace(status)
	if status == "" {
		return true
	}
	code, err := strconv.Atoi(status)
	if err != nil {
		return false
	}
	return code >= 200 && code < 300
}

func clip(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func contains(list []string, v string) bool {
	for _, x := range list {
		if x == v {
			return true
		}
	}
	return false
}

func indexOf(list []string, v string) int {
	for i, x := range list {
		if x == v {
			return i
		}
	}
	return -1
}

// sortedTags is used by the status endpoint to keep output deterministic.
func sortedTags(m map[string]*Branch) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
