// Package engine consumes trace events from MQ and aggregates them into
// per-task flows that can be displayed by the flow tracking UI.
package engine

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
)

const (
	StatusRunning   = "running"
	StatusCompleted = "completed"
	StatusFailed    = "failed"
	// StatusTerminated marks a flow that stopped at a configured node. The
	// business service emits the reserved TerminatedTag instead of the next
	// hop, so the task is neither failed nor fully completed.
	StatusTerminated = "terminated"
	TerminatedTag    = "terminated"
	// StatusCancelled marks a task stopped by an operator before it finished.
	// It is terminal: no retry, no resume, no replay.
	StatusCancelled = "cancelled"
	// StatusMerged is a terminal state for a task whose info was absorbed by
	// another task at the algorithm merge point. It is set by the management
	// API, never inferred from Kafka: a member emits no post-merge call.
	StatusMerged = "merged"
	// StatusCompensated marks a Saga transaction whose branch failed but whose
	// succeeded branches were all rolled back in reverse order. The failing
	// step stays visible in Call Details, while the task is no longer failed.
	StatusCompensated = "compensated"
	CompensatedTag    = "compensate-order"

	MergeRoleSurvivor = "survivor"
	MergeRoleMember   = "member"

	StepCalling = "calling"
	StepOK      = "ok"
	StepError   = "error"
)

// Step is one logical /output/{tag} call. flow-agent reports a request and a
// response event for each call; both are folded into the same Step.
type Step struct {
	Seq          int        `json:"seq"`
	Tag          string     `json:"tag"`
	SpanID       string     `json:"spanid"`
	ParentSpanID string     `json:"parent_spanid"`
	Method       string     `json:"method"`
	Path         string     `json:"path"`
	Pod          string     `json:"pod"`
	State        string     `json:"state"`
	Status       string     `json:"status,omitempty"`
	RequestAt    *time.Time `json:"request_at,omitempty"`
	ResponseAt   *time.Time `json:"response_at,omitempty"`
	DurationMS   int64      `json:"duration_ms"`
	RequestBody  string     `json:"request_body,omitempty"`
	ResponseBody string     `json:"response_body,omitempty"`
}

// MergeMemberRef is one participant of a cross-task merge. The survivor is
// included too, so the UI renders one list without a special case.
type MergeMemberRef struct {
	TaskID string `json:"taskid"`
	SpanID string `json:"spanid"`
}

// Flow is the aggregated state of one task.
type Flow struct {
	TaskID string `json:"taskid"`
	// FlowType and Group are promoted from the business body so the list API
	// and UI can filter without parsing every event payload again. Both are
	// optional: tasks ingested before this field existed simply have "".
	FlowType string `json:"flow_type,omitempty"`
	// TransactionID is promoted from the x-transaction-id header of the first
	// event that carries it. Empty for non-transactional flows.
	TransactionID string                 `json:"transaction_id,omitempty"`
	Group         string                 `json:"group,omitempty"`
	Priority      int                    `json:"priority,omitempty"`
	Status        string                 `json:"status"`
	Current       string                 `json:"current"`
	StepIndex     int                    `json:"step_index"`
	Progress      int                    `json:"progress"`
	StartedAt     time.Time              `json:"started_at"`
	UpdatedAt     time.Time              `json:"updated_at"`
	EndedAt       *time.Time             `json:"ended_at,omitempty"`
	Stale         bool                   `json:"stale"`
	Steps         []*Step                `json:"steps"`
	Events        []flowagent.TraceEvent `json:"events"`
	// Replay* are set when this flow was started by a manual re-run. The
	// markers live in the business body, so they reach every downstream hop
	// and the first observed event is enough to label the whole flow.
	ReplayOf   string `json:"replay_of,omitempty"`
	ReplayFrom string `json:"replay_from,omitempty"`
	ReplayMode string `json:"replay_mode,omitempty"`
	// ReplayRun identifies the most recent re-run. Steps and events from an
	// older execution are dropped when a new run id is first observed.
	ReplayRun string `json:"replay_run,omitempty"`
	// Recovered is set when an unfinished call was resumed from the durable
	// work log. An earlier hop may still carry a propagated 502, but the tail
	// of the flow did finish, so the flow as a whole is complete.
	Recovered bool `json:"recovered,omitempty"`
	// WorkflowStatus is the terminal status reported by the durable workflow
	// engine (completed / failed / cancelled / timed_out / in_doubt). Edge
	// retries leave intermediate non-2xx hops in the trace and a wait node can
	// fail without any HTTP error hop, so the engine outcome wins over the
	// step-derived status. Empty for tracker-only legacy flows.
	WorkflowStatus string `json:"workflow_status,omitempty"`
	// Error carries why the durable workflow ended in a non-success terminal
	// state (for example "wait timed out: node-info-assessment-wait",
	// "workflow timeout exceeded", "saga compensation exhausted" or
	// "child workflow ... failed"). Shown in the tracking page so an operator
	// can tell a manual-gate timeout from a downstream outage.
	Error string `json:"error,omitempty"`
	// Retry* describe the automatic retry of an AUTO node performed by the
	// tracking service. They are promoted from the business body so a fresh
	// event or a PostgreSQL hydration can rebuild the same view.
	RetryCount  int        `json:"retry_count,omitempty"`
	RetryMax    int        `json:"retry_max,omitempty"`
	RetryOf     string     `json:"retry_of,omitempty"`
	RetryReason string     `json:"retry_reason,omitempty"`
	RetryLastAt *time.Time `json:"retry_last_at,omitempty"`

	// Merge* describe a cross-task fan-in at the algorithm step. MergeRole is
	// the replay gate: a member is terminal and can never be re-executed, a
	// survivor may only be re-run from MergeNextTag onward. MergedInto is set
	// on members and points at the survivor whose downstream chain they used.
	MergeID       string           `json:"merge_id,omitempty"`
	MergeRole     string           `json:"merge_role,omitempty"`
	MergeSurvivor string           `json:"merge_survivor,omitempty"`
	MergedInto    string           `json:"merged_into,omitempty"`
	MergeMembers  []MergeMemberRef `json:"merge_members,omitempty"`
	MergePoint    string           `json:"merge_point,omitempty"`
	MergeNextTag  string           `json:"merge_next_tag,omitempty"`
	MergeReason   string           `json:"merge_reason,omitempty"`
	MergeRule     string           `json:"merge_rule,omitempty"`

	// Stop* describe an early termination. StopTag is the incoming tag that
	// triggered it, StopService is the business service that emitted the
	// reserved tag, and StopReason is the human-readable cause from the launch
	// page (or a generated fallback for Nacos stop_tags policies).
	StopTag     string `json:"stop_tag,omitempty"`
	StopService string `json:"stop_service,omitempty"`
	StopReason  string `json:"stop_reason,omitempty"`
	// CancelReason is set by the operator cancel API; CancelledAt is the
	// moment the task was stopped. Both are terminal.
	CancelReason string     `json:"cancel_reason,omitempty"`
	CanceledAt   *time.Time `json:"canceled_at,omitempty"`
}

// Stats is the summary shown at the top of the UI.
type Stats struct {
	Total       int `json:"total"`
	Running     int `json:"running"`
	Completed   int `json:"completed"`
	Failed      int `json:"failed"`
	Merged      int `json:"merged"`
	Terminated  int `json:"terminated"`
	Cancelled   int `json:"cancelled"`
	Compensated int `json:"compensated"`
}

// Hub broadcasts lightweight change notifications to SSE clients.
type Hub struct {
	mu     sync.Mutex
	nextID int
	subs   map[int]chan []byte
}

func NewHub() *Hub {
	return &Hub{subs: make(map[int]chan []byte)}
}

func (h *Hub) Subscribe() (int, chan []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.nextID++
	ch := make(chan []byte, 16)
	h.subs[h.nextID] = ch
	return h.nextID, ch
}

func (h *Hub) Unsubscribe(id int) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if ch, ok := h.subs[id]; ok {
		delete(h.subs, id)
		close(ch)
	}
}

func (h *Hub) Publish(b []byte) {
	h.mu.Lock()
	defer h.mu.Unlock()
	for _, ch := range h.subs {
		select {
		case ch <- b:
		default: // slow client: drop the notification, client can refetch
		}
	}
}

// Store keeps aggregated flows in memory. It is the read model of the
// tracking service; Kafka remains the source of truth.
type Store struct {
	mu           sync.RWMutex
	flows        map[string]*Flow
	order        []string // task ids, most recently updated first
	pipeline     []string // primary chain; exposed to the UI for step counting
	pipelines    [][]string
	completeTags map[string]bool // terminal tag of each chain completes its flow
	tagProgress  map[string]int  // per-tag progress percentage across all chains
	awaitTags    map[string]bool
	failureTags  map[string]bool
	staleAfter   time.Duration
	terminalTTL  time.Duration
	maxEvents    int
	maxFlows     int
	hub          *Hub
	statePath    string
	dirty        bool

	// Transaction ledger, keyed by x-transaction-id. Guarded by mu.
	transactions map[string]*transactionState
	txOrder      []string
	inDoubtAfter time.Duration
	// outcomes holds terminal workflow outcomes that arrived before the tracker
	// flow existed (a fresh Pod hydrates flows from the PG call log after the
	// workflow engine has already started). Applied when the flow is created.
	outcomes map[string]string
	// outcomeErrors keeps the terminal failure reason alongside outcomes that
	// arrived before the flow existed, for the same reason.
	outcomeErrors map[string]string
	// activeWorkflows marks task IDs with a running durable execution whose
	// intermediate retry attempts must not be reported as a failed flow.
	activeWorkflows map[string]bool
}

type StoreConfig struct {
	Pipeline     []string   // primary ordered chain (kept for single-chain callers)
	Pipelines    [][]string // optional: several independent ordered chains
	CompleteTags []string   // extra terminal tags added to each chain's last tag
	AwaitTags    []string   // tags that represent human waits; flows on these tags are never stale
	FailureTags  []string   // terminal tags that mark a flow as failed even on a 2xx response
	StaleAfter   time.Duration
	TerminalTTL  time.Duration
	MaxEvents    int
	MaxFlows     int
	StatePath    string
	// InDoubtAfter marks a running/compensating transaction without any event
	// for this long as in_doubt. 0 uses the 30s default.
	InDoubtAfter time.Duration
}

func NewStore(cfg StoreConfig) (*Store, error) {
	if len(cfg.Pipeline) == 0 && len(cfg.Pipelines) == 0 {
		cfg.Pipeline = []string{"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"}
	}
	// Normalize the configured chains. Pipelines takes precedence when present;
	// otherwise the legacy single Pipeline field is treated as one chain.
	chains := make([][]string, 0, len(cfg.Pipelines)+1)
	for _, ch := range cfg.Pipelines {
		var clean []string
		for _, t := range ch {
			if t = strings.TrimSpace(t); t != "" {
				clean = append(clean, t)
			}
		}
		if len(clean) > 0 {
			chains = append(chains, clean)
		}
	}
	if len(chains) == 0 {
		var clean []string
		for _, t := range cfg.Pipeline {
			if t = strings.TrimSpace(t); t != "" {
				clean = append(clean, t)
			}
		}
		chains = append(chains, clean)
	}
	// Engine-owned sample flows (Manual / Batch / Resilience) are not passed
	// through the legacy -pipeline flag; keep their chains built in so their
	// terminal tags complete the tracker flow and progress reaches 100%.
	for _, ch := range builtinEngineChains {
		last := ch[len(ch)-1]
		dup := false
		for _, existing := range chains {
			if len(existing) > 0 && existing[len(existing)-1] == last {
				dup = true
				break
			}
		}
		if !dup {
			chains = append(chains, ch)
		}
	}
	if cfg.StaleAfter <= 0 {
		cfg.StaleAfter = 10 * time.Minute
	}
	if cfg.MaxEvents <= 0 {
		cfg.MaxEvents = 200
	}
	if cfg.MaxFlows <= 0 {
		cfg.MaxFlows = 1500
	}
	if cfg.TerminalTTL <= 0 {
		cfg.TerminalTTL = 2 * time.Hour
	}
	inDoubtAfter := cfg.InDoubtAfter
	if inDoubtAfter <= 0 {
		inDoubtAfter = defaultInDoubtAfter
	}
	completeTags := make(map[string]bool, len(cfg.CompleteTags)+len(chains))
	for _, ch := range chains {
		completeTags[ch[len(ch)-1]] = true
	}
	for _, tag := range cfg.CompleteTags {
		if tag = strings.TrimSpace(tag); tag != "" {
			completeTags[tag] = true
		}
	}
	tagProgress := make(map[string]int)
	for _, ch := range chains {
		for i, tag := range ch {
			p := (i + 1) * 100 / len(ch)
			if p > tagProgress[tag] {
				tagProgress[tag] = p
			}
		}
	}
	awaitTags := make(map[string]bool, len(cfg.AwaitTags))
	for _, tag := range cfg.AwaitTags {
		if tag = strings.TrimSpace(tag); tag != "" {
			awaitTags[tag] = true
		}
	}
	failureTags := make(map[string]bool, len(cfg.FailureTags))
	for _, tag := range cfg.FailureTags {
		if tag = strings.TrimSpace(tag); tag != "" {
			failureTags[tag] = true
		}
	}
	s := &Store{
		flows:           make(map[string]*Flow),
		pipeline:        chains[0],
		pipelines:       chains,
		completeTags:    completeTags,
		tagProgress:     tagProgress,
		awaitTags:       awaitTags,
		failureTags:     failureTags,
		staleAfter:      cfg.StaleAfter,
		terminalTTL:     cfg.TerminalTTL,
		maxEvents:       cfg.MaxEvents,
		maxFlows:        cfg.MaxFlows,
		hub:             NewHub(),
		statePath:       cfg.StatePath,
		transactions:    make(map[string]*transactionState),
		inDoubtAfter:    inDoubtAfter,
		outcomes:        make(map[string]string),
		outcomeErrors:   make(map[string]string),
		activeWorkflows: make(map[string]bool),
	}
	if s.statePath != "" {
		if err := s.load(); err != nil {
			return nil, err
		}
	}
	return s, nil
}

func (s *Store) Hub() *Hub { return s.hub }
func (s *Store) Pipeline() []string {
	out := make([]string, len(s.pipeline))
	copy(out, s.pipeline)
	return out
}

// bodyFanout reads the conditional branch marker carried by a demo call body.
func bodyFanout(raw string) string {
	if raw == "" {
		return ""
	}
	var m struct {
		Fanout string `json:"fanout_target"`
	}
	if json.Unmarshal([]byte(raw), &m) != nil {
		return ""
	}
	return m.Fanout
}

// trimForReplay removes the calls that the new run actually re-executes.
// Earlier stages always stay. At and after the start stage a re-run replaces
// only its own fan-out branch: re-running one fusion-info call must not
// delete the sibling distribution/assessment call that was never touched.
// A full re-run from Ingestion (or an unknown start tag) rebuilds everything.
func (s *Store) trimForReplay(flow *Flow, from, fanout string) {
	clearAll := func() {
		flow.Steps = make([]*Step, 0, len(s.pipeline))
		flow.Events = make([]flowagent.TraceEvent, 0, 8)
		flow.StartedAt = flow.UpdatedAt
	}
	if from == "" || from == "ingest" {
		clearAll()
		return
	}
	before := s.beforeReplayTags(from)
	if len(before) == 0 {
		clearAll()
		return
	}
	// keep decides whether one recorded call belongs to the fresh run.
	keep := func(tag, rawBody string) bool {
		if before[tag] {
			return true
		}
		if fanout == "" {
			return false
		}
		other := bodyFanout(rawBody)
		return other != "" && other != fanout
	}
	kept := make([]*Step, 0, len(flow.Steps))
	for _, st := range flow.Steps {
		if keep(st.Tag, st.RequestBody) {
			kept = append(kept, st)
		}
	}
	flow.Steps = kept
	for i, st := range flow.Steps {
		st.Seq = i + 1
	}
	events := make([]flowagent.TraceEvent, 0, len(flow.Events))
	for _, ev := range flow.Events {
		if keep(ev.Tag, ev.Body) {
			events = append(events, ev)
		}
	}
	flow.Events = events
}

// beforeReplayTags returns every tag that precedes `from` in ANY pipeline.
// Shared tags such as fusion-suggestion can appear in several convergent pipelines,
// so a partial replay keeps this task's own entry hops instead of erasing them
// and looking like a full restart from the first node.
func (s *Store) beforeReplayTags(from string) map[string]bool {
	before := map[string]bool{}
	for _, ch := range s.pipelines {
		start := indexOf(ch, from)
		if start < 0 {
			continue
		}
		for _, tag := range ch[:start] {
			before[tag] = true
		}
	}
	return before
}

// Apply folds one raw trace event into the flow for its taskid.
func (s *Store) Apply(e flowagent.TraceEvent) error {
	return s.apply(e, true)
}

// ApplyHydrated folds one trace event reconstructed from the durable PG call
// log. Unlike live Kafka events, a hydrated row must never replace the current
// replay run or trim the read model: the 30s reconciliation tick can otherwise
// resurrect a discarded execution and erase the upstream steps of the latest
// partial replay (making already-executed nodes turn white).
func (s *Store) ApplyHydrated(e flowagent.TraceEvent) error {
	return s.apply(e, false)
}

func (s *Store) apply(e flowagent.TraceEvent, live bool) error {
	if e.TaskID == "" {
		return fmt.Errorf("trace event without taskid")
	}
	if e.Timestamp.IsZero() {
		e.Timestamp = time.Now()
	}
	if e.Tag == "" {
		e.Tag = tagFromPath(e.Path)
	}
	if e.Tag == "" {
		return fmt.Errorf("trace event without tag")
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	flow, exists := s.flows[e.TaskID]
	if !exists {
		flow = &Flow{
			TaskID:    e.TaskID,
			Status:    StatusRunning,
			StartedAt: e.Timestamp,
			Steps:     make([]*Step, 0, len(s.pipeline)),
			Events:    make([]flowagent.TraceEvent, 0, 8),
		}
		s.flows[e.TaskID] = flow
		if pending, ok := s.outcomes[e.TaskID]; ok {
			flow.WorkflowStatus = pending
			if msg, ok := s.outcomeErrors[e.TaskID]; ok {
				flow.Error = msg
				delete(s.outcomeErrors, e.TaskID)
			}
			delete(s.outcomes, e.TaskID)
		} else if s.activeWorkflows[e.TaskID] {
			flow.WorkflowStatus = "running"
		}
	}
	flow.UpdatedAt = e.Timestamp
	if e.Timestamp.Before(flow.StartedAt) {
		flow.StartedAt = e.Timestamp
	}
	if flow.TransactionID == "" {
		if txID := eventTransactionID(e); txID != "" {
			flow.TransactionID = txID
		}
	}
	// Business markers (type, group, replay origin) live in the body. Any hop
	// can be the first event the consumer observes, so read them on every
	// event until each field is set. A new replay_run starts a fresh execution
	// of the same task: replace the tail from its start node onward, while
	// keeping the upstream steps that this run did not touch.
	if e.Body != "" {
		var meta struct {
			Of          string `json:"replay_of"`
			From        string `json:"replay_from"`
			Mode        string `json:"replay_mode"`
			Run         string `json:"replay_run"`
			Fanout      string `json:"fanout_target"`
			Flow        string `json:"flow"`
			Group       string `json:"group"`
			GroupID     string `json:"group_id"`
			MergeID     string `json:"merge_id"`
			Point       string `json:"merge_point"`
			NextTag     string `json:"merge_next_tag"`
			Survivor    string `json:"merge_survivor"`
			Reason      string `json:"merge_reason"`
			Rule        string `json:"merge_rule"`
			StopTag     string `json:"stop_tag"`
			StopReason  string `json:"stop_reason"`
			Service     string `json:"service"`
			Priority    int    `json:"priority"`
			RetryOf     string `json:"retry_of"`
			RetryCount  int    `json:"retry_count"`
			RetryMax    int    `json:"retry_max"`
			RetryReason string `json:"retry_reason"`
			Members     []struct {
				TaskID string `json:"taskid"`
				SpanID string `json:"spanid"`
			} `json:"merge_members"`
		}
		if json.Unmarshal([]byte(e.Body), &meta) == nil {
			// Merge markers ride in the survivor's post-merge body. The merge
			// record API is authoritative and normally sets these first; this
			// promotion covers a flow-engine that observed only Kafka events.
			if meta.MergeID != "" && flow.MergeID == "" {
				flow.MergeID = meta.MergeID
				flow.MergePoint = meta.Point
				flow.MergeNextTag = meta.NextTag
				flow.MergeReason = meta.Reason
				flow.MergeRule = meta.Rule
				if meta.Survivor != "" {
					flow.MergeSurvivor = meta.Survivor
				} else {
					flow.MergeSurvivor = e.TaskID
				}
				flow.MergeRole = MergeRoleSurvivor
				for _, m := range meta.Members {
					flow.MergeMembers = append(flow.MergeMembers, MergeMemberRef{TaskID: m.TaskID, SpanID: m.SpanID})
				}
			}
			// The reserved terminated call carries the service that stopped the
			// flow and why. Older events have no such fields; the UI falls back
			// to the terminated edge when these are empty.
			// Only the request body carries the stop metadata. The terminal
			// sink's response has its own "service" field and must not replace
			// the service that actually stopped the flow.
			if e.Tag == TerminatedTag && meta.StopTag != "" {
				if flow.StopTag == "" {
					flow.StopTag = meta.StopTag
				}
				if flow.StopService == "" {
					flow.StopService = meta.Service
				}
				if flow.StopReason == "" {
					flow.StopReason = meta.StopReason
				}
			}
			if meta.Run != "" {
				if live {
					if flow.ReplayRun != meta.Run {
						flow.ReplayRun = meta.Run
						s.trimForReplay(flow, meta.From, meta.Fanout)
						flow.Status = StatusRunning
						flow.Current = ""
						flow.EndedAt = nil
						flow.Recovered = false
						flow.StopTag, flow.StopService, flow.StopReason = "", "", ""
						flow.ReplayOf, flow.ReplayFrom, flow.ReplayMode = "", "", ""
					}
				} else if flow.ReplayRun == "" {
					// A fresh or recreated read model adopts the first run it
					// observes; there is nothing to trim yet.
					flow.ReplayRun = meta.Run
				}
			}
			if meta.Of != "" && (live || flow.ReplayRun == "" || meta.Run == flow.ReplayRun) {
				flow.ReplayOf = meta.Of
				flow.ReplayFrom = meta.From
				flow.ReplayMode = meta.Mode
			}
			// Automatic retry markers ride in the body of every downstream
			// hop, so the latest count wins even if the first event observed
			// belongs to the tail of the retried chain.
			if meta.RetryCount > 0 && meta.RetryOf != "" && meta.RetryCount >= flow.RetryCount {
				flow.RetryCount = meta.RetryCount
				flow.RetryMax = meta.RetryMax
				flow.RetryOf = meta.RetryOf
				flow.RetryReason = meta.RetryReason
				if flow.RetryLastAt == nil || e.Timestamp.After(*flow.RetryLastAt) {
					ts := e.Timestamp
					flow.RetryLastAt = &ts
				}
			}
			if flow.FlowType == "" && meta.Flow != "" {
				flow.FlowType = normalizeFlowType(meta.Flow)
			}
			if flow.Group == "" {
				if meta.Group != "" {
					flow.Group = meta.Group
				} else {
					flow.Group = meta.GroupID
				}
			}
			if flow.Priority == 0 && meta.Priority > 0 {
				flow.Priority = meta.Priority
			}
		}
	}

	step := s.findStep(flow, e)
	if step == nil {
		step = &Step{
			Seq:          len(flow.Steps) + 1,
			Tag:          e.Tag,
			SpanID:       e.SpanID,
			ParentSpanID: e.ParentSpanID,
			State:        StepCalling,
		}
		flow.Steps = append(flow.Steps, step)
	}
	if step.SpanID == "" {
		step.SpanID = e.SpanID
	}
	if step.ParentSpanID == "" {
		step.ParentSpanID = e.ParentSpanID
	}
	if step.Method == "" {
		step.Method = e.Method
	}
	if step.Path == "" {
		step.Path = e.Path
	}
	if step.Pod == "" {
		step.Pod = e.Pod
	}

	ts := e.Timestamp
	switch strings.ToLower(e.Phase) {
	case "response":
		step.ResponseAt = &ts
		step.Status = e.Status
		step.ResponseBody = clip(e.Body, s.maxEvents*20)
		if isFailure(e.Status) {
			step.State = StepError
		} else {
			step.State = StepOK
		}
		if step.RequestAt != nil && !ts.Before(*step.RequestAt) {
			step.DurationMS = ts.Sub(*step.RequestAt).Milliseconds()
		}
	default:
		step.RequestAt = &ts
		step.RequestBody = clip(e.Body, s.maxEvents*20)
		if step.State == "" {
			step.State = StepCalling
		}
	}

	// The last event to arrive is not necessarily the furthest stage: a slow
	// response from an earlier hop can land after a later call (a merge fan-out
	// does this routinely). Derive the current tag from chain position so the
	// diagram, node filter and MANUAL wait detection stay on the real stage.
	flow.Current = s.currentTag(flow)
	// A member's info response may arrive just after the merge was recorded.
	// Keep the step accurate but never let it revive the terminal merged state.
	if flow.MergeRole == MergeRoleMember {
		flow.Status = StatusMerged
	} else {
		flow.Status = s.computeStatus(flow)
	}
	flow.StepIndex, flow.Progress = s.progress(flow)
	switch flow.Status {
	case StatusCompleted, StatusFailed, StatusMerged:
		if flow.EndedAt == nil {
			flow.EndedAt = &ts
		}
	default:
		flow.EndedAt = nil
	}

	flow.Events = append(flow.Events, e)
	if len(flow.Events) > s.maxEvents {
		extra := len(flow.Events) - s.maxEvents
		flow.Events = append([]flowagent.TraceEvent(nil), flow.Events[extra:]...)
	}

	// keep the list ordered by last update, and bound memory usage
	if i := indexOf(s.order, e.TaskID); i >= 0 {
		s.order = append(s.order[:i], s.order[i+1:]...)
	}
	s.order = append([]string{e.TaskID}, s.order...)
	s.evictLocked()

	s.applyTransactionEvent(e)
	s.dirty = s.statePath != ""
	s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, e.TaskID)))
	return nil
}

func isTerminalFlowStatus(status string) bool {
	switch status {
	case StatusCompleted, StatusFailed, StatusTerminated, StatusCancelled, StatusMerged, StatusCompensated:
		return true
	default:
		return false
	}
}

// evictLocked bounds the in-memory read model by flow count. Caller must hold
// s.mu. Age-based eviction of terminal flows runs separately via EvictTerminal
// so replaying historical events never drops just-ingested flows.
func (s *Store) evictLocked() {
	for len(s.order) > s.maxFlows {
		s.dropOldestLocked()
	}
}

// EvictTerminal drops terminal flows older than terminalTTL from the in-memory
// read model so long-running trackers never retain full request/response bodies
// indefinitely; the durable PostgreSQL work log remains the source of truth.
func (s *Store) EvictTerminal() {
	s.mu.Lock()
	defer s.mu.Unlock()
	now := time.Now()
	evicted := 0
	for len(s.order) > 0 {
		oldest := s.order[len(s.order)-1]
		f := s.flows[oldest]
		if f == nil || !isTerminalFlowStatus(f.Status) || now.Sub(f.UpdatedAt) < s.terminalTTL {
			break
		}
		s.dropOldestLocked()
		evicted++
	}
	if evicted > 0 {
		s.dirty = s.statePath != ""
		debug.FreeOSMemory()
	}
}

func (s *Store) dropOldestLocked() {
	id := s.order[len(s.order)-1]
	delete(s.flows, id)
	delete(s.outcomes, id)
	delete(s.outcomeErrors, id)
	delete(s.activeWorkflows, id)
	delete(s.transactions, id)
	s.order = s.order[:len(s.order)-1]
}

// MarkRecovered labels a flow whose unfinished tail was resumed from the
// durable work log. It recomputes status and notifies SSE clients.
func (s *Store) MarkRecovered(taskid string) {
	s.mu.Lock()
	flow := s.flows[taskid]
	if flow == nil {
		s.mu.Unlock()
		return
	}
	flow.Recovered = true
	flow.Status = s.computeStatus(flow)
	flow.UpdatedAt = time.Now()
	s.dirty = s.statePath != ""
	s.mu.Unlock()
	s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, taskid)))
}

// MarkWorkflowOutcome mirrors the terminal status of a durable workflow
// execution onto its tracking flow. The first terminal outcome is sticky:
// executions are never reopened, so a late trace event cannot flip a failed
// flow back to running or completed.
// MarkWorkflowRunning records that a durable execution is active for taskid.
// While active, intermediate non-2xx hops (retried items, compensated
// branches) must render as running rather than failed.
func (s *Store) MarkWorkflowRunning(taskid string) {
	if taskid == "" {
		return
	}
	s.mu.Lock()
	flow := s.flows[taskid]
	if flow == nil {
		if _, terminal := s.outcomes[taskid]; !terminal {
			if len(s.activeWorkflows) >= s.maxFlows {
				s.activeWorkflows = make(map[string]bool)
			}
			s.activeWorkflows[taskid] = true
		}
		s.mu.Unlock()
		return
	}
	if flow.WorkflowStatus != "" {
		s.mu.Unlock()
		return
	}
	flow.WorkflowStatus = "running"
	flow.Status = s.computeStatus(flow)
	flow.UpdatedAt = time.Now()
	flow.StepIndex, flow.Progress = s.progress(flow)
	s.dirty = s.statePath != ""
	s.mu.Unlock()
	if s.hub != nil {
		s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, taskid)))
	}
}

// MarkWorkflowOutcome mirrors the terminal status of a durable workflow
// execution into the tracker read model, together with the optional failure
// reason stored on workflow_executions.last_error, so the tracking page can
// show why a flow failed (wait timeout, workflow timeout, compensation, ...).
func (s *Store) MarkWorkflowOutcome(taskid, status string, reason ...string) {
	if taskid == "" || workflowOutcomeStatus(status) == "" {
		return
	}
	errText := ""
	if len(reason) > 0 {
		errText = strings.TrimSpace(reason[0])
	}
	s.mu.Lock()
	delete(s.activeWorkflows, taskid)
	flow := s.flows[taskid]
	if flow == nil {
		// The flow may be hydrated from PG a moment later; remember the
		// outcome and its reason, and apply both when the flow is created.
		// First outcome wins.
		if _, exists := s.outcomes[taskid]; !exists {
			if len(s.outcomes) >= s.maxFlows {
				s.outcomes = make(map[string]string)
				s.outcomeErrors = make(map[string]string)
			}
			s.outcomes[taskid] = strings.ToLower(strings.TrimSpace(status))
			if errText != "" {
				s.outcomeErrors[taskid] = errText
			}
		}
		s.mu.Unlock()
		return
	}
	if workflowOutcomeStatus(flow.WorkflowStatus) != "" {
		// A later sync may carry the reason the first transition lacked.
		if flow.Error == "" && errText != "" {
			flow.Error = errText
			s.dirty = s.statePath != ""
		}
		s.mu.Unlock()
		return
	}
	flow.WorkflowStatus = strings.ToLower(strings.TrimSpace(status))
	if errText != "" {
		flow.Error = errText
	}
	flow.Status = s.computeStatus(flow)
	now := time.Now()
	flow.UpdatedAt = now
	if flow.Status != StatusRunning && flow.EndedAt == nil {
		flow.EndedAt = &now
	}
	flow.StepIndex, flow.Progress = s.progress(flow)
	if flow.Status == StatusCompleted {
		flow.Progress = 100
	}
	s.dirty = s.statePath != ""
	s.mu.Unlock()
	if s.hub != nil {
		s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, taskid)))
	}
}

// IsCompleteTag reports whether a tag is the terminal call of a chain. The
// automatic retry loop uses it because a terminal node is expected to have no
// downstream call at all and must never be treated as timed out.
func (s *Store) IsCompleteTag(tag string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.completeTags[tag]
}

// MarkRetry records one automatic retry attempt of an AUTO node and notifies
// SSE clients so the retry count appears without a manual refresh.
func (s *Store) MarkRetry(taskid string, count, max int, tag, reason string) {
	s.mu.Lock()
	flow := s.flows[taskid]
	if flow == nil {
		s.mu.Unlock()
		return
	}
	now := time.Now()
	flow.RetryCount = count
	flow.RetryMax = max
	flow.RetryOf = tag
	flow.RetryReason = reason
	flow.RetryLastAt = &now
	flow.UpdatedAt = now
	s.dirty = s.statePath != ""
	s.mu.Unlock()
	s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, taskid)))
}

func (s *Store) findStep(flow *Flow, e flowagent.TraceEvent) *Step {
	// A spanid identifies one call unambiguously; never merge two different
	// spans even when they carry the same tag.
	if e.SpanID != "" {
		for _, st := range flow.Steps {
			if st.SpanID == e.SpanID {
				return st
			}
		}
		return nil
	}
	// Only when the event has no spanid, fall back to the most recent
	// unfinished step with the same tag.
	for i := len(flow.Steps) - 1; i >= 0; i-- {
		st := flow.Steps[i]
		if st.Tag == e.Tag && st.ResponseAt == nil {
			return st
		}
	}
	return nil
}

func (s *Store) computeStatus(flow *Flow) string {
	if flow.Status == StatusCancelled {
		return StatusCancelled
	}
	if flow.MergeRole == MergeRoleMember {
		return StatusMerged
	}
	// A successfully resumed flow reached its terminal stage even though an
	// upstream hop may still show the propagated 502 from the original outage.
	// Keep those step errors visible in Call Details, but report the flow as
	// completed rather than leaving the whole task stuck on "failed".
	if flow.Recovered {
		for _, st := range flow.Steps {
			if s.completeTags[st.Tag] && st.ResponseAt != nil && st.State == StepOK {
				return StatusCompleted
			}
		}
	}
	// A Saga transaction that reached its rollback sink after compensating the
	// succeeded branches is terminal with a distinct compensated status, even
	// though the injected branch failure remains in the step history.
	for _, st := range flow.Steps {
		if st.Tag == CompensatedTag && st.ResponseAt != nil && st.State == StepOK {
			return StatusCompensated
		}
	}
	// The durable workflow engine is authoritative for its executions: an
	// edge retry legitimately leaves failed attempts in the trace and a wait
	// node can fail on timeout without any HTTP error hop at all.
	if st := workflowOutcomeStatus(flow.WorkflowStatus); st != "" {
		return st
	}
	// While a durable workflow is still executing, intermediate retry attempts
	// (e.g. a 503 resilience item waiting for its next attempt) are not task
	// failures; the engine decides whether to retry, compensate or fail. A
	// terminal tag already observed in the trace still wins immediately.
	if strings.EqualFold(flow.WorkflowStatus, "running") {
		for _, st := range flow.Steps {
			if st.Tag == TerminatedTag && st.ResponseAt != nil && st.State == StepOK {
				return StatusTerminated
			}
			if s.completeTags[st.Tag] && st.ResponseAt != nil && st.State == StepOK {
				return StatusCompleted
			}
		}
		return StatusRunning
	}
	for _, st := range flow.Steps {
		if st.State == StepError {
			return StatusFailed
		}
		// Join agents emit a terminal tag on a success status so that
		// proxy retries do not kick in; the tag itself means failure.
		if s.failureTags[st.Tag] && st.ResponseAt != nil {
			return StatusFailed
		}
	}
	for _, st := range flow.Steps {
		if st.Tag == TerminatedTag && st.ResponseAt != nil && st.State == StepOK {
			return StatusTerminated
		}
	}
	for _, st := range flow.Steps {
		if s.completeTags[st.Tag] && st.ResponseAt != nil && st.State == StepOK {
			return StatusCompleted
		}
	}
	return StatusRunning
}

// currentTag returns the tag of the furthest step actually observed. Event
// arrival order is unreliable when a chain fans out or a slow response from
// an earlier hop arrives last, so the canonical chain position wins over the
// event timestamp. Tags outside a known chain fall back to the latest step.
func (s *Store) currentTag(flow *Flow) string {
	if flow == nil || len(flow.Steps) == 0 {
		if flow == nil {
			return ""
		}
		return flow.Current
	}
	chain := canonicalChains[normalizeFlowType(flow.FlowType)]
	if len(chain) == 0 {
		// A flow restored from an event with no business body has no stored
		// type; infer the chain from its tags, as the UI does.
		for _, st := range flow.Steps {
			if st == nil {
				continue
			}
			if c := chainForMerge("", st.Tag, s.pipelines); len(c) > 0 {
				chain = c
				break
			}
		}
	}
	best := -1
	tag := ""
	latest := time.Time{}
	latestTag := ""
	for _, st := range flow.Steps {
		if st == nil {
			continue
		}
		ts := st.RequestAt
		if st.ResponseAt != nil && (ts == nil || st.ResponseAt.After(*ts)) {
			ts = st.ResponseAt
		}
		if ts != nil && (latest.IsZero() || ts.After(latest)) {
			latest, latestTag = *ts, st.Tag
		}
		idx := -1
		if st.Tag == TerminatedTag || s.completeTags[st.Tag] {
			idx = len(chain) + 1
		} else if len(chain) > 0 {
			idx = indexOf(chain, st.Tag)
		}
		if idx < 0 {
			idx = indexOf(s.pipeline, st.Tag)
		}
		if idx > best {
			best, tag = idx, st.Tag
		}
	}
	if best >= 0 {
		return tag
	}
	return latestTag
}

func (s *Store) progress(flow *Flow) (int, int) {
	// A merged member stops at the algorithm node of its chain. The same
	// applies to a survivor restored only from PG: the merge itself proves the
	// first hop ran, even though no Kafka step survived the Pod restart.
	if flow.MergeID != "" && len(flow.Steps) == 0 {
		if chain := chainForMerge(flow.FlowType, flow.MergeNextTag, s.pipelines); len(chain) > 0 {
			return 1, 100 / len(chain)
		}
	}
	if flow.MergeRole == MergeRoleMember {
		if chain := chainForMerge(flow.FlowType, flow.MergeNextTag, s.pipelines); len(chain) > 0 {
			return 1, 100 / len(chain)
		}
		if len(s.pipelines) > 0 && len(s.pipelines[0]) > 0 {
			return 1, s.tagProgress[s.pipelines[0][0]]
		}
	}
	// Progress is computed from whichever chain the task's tags belong to, so
	// each flow reaches 100% after its own stages. For tags outside the primary
	// Info pipeline (Saga Process, Timer Process), StepIndex is the number of
	// observed calls, including retries and parallel branches — never capped
	// at the Info pipeline length.
	idx := -1
	pct := 0
	stopped := false
	for _, st := range flow.Steps {
		if st.Tag == TerminatedTag {
			stopped = true
		}
		if i := indexOf(s.pipeline, st.Tag); i > idx {
			idx = i
		}
		if p := s.tagProgress[st.Tag]; p > pct {
			pct = p
		}
		if s.completeTags[st.Tag] && st.ResponseAt != nil && st.State == StepOK {
			pct = 100
		}
	}
	step := idx + 1
	if step < 1 {
		step = len(flow.Steps)
		if flow.Status == StatusTerminated && len(s.pipeline) > 0 {
			pct = step * 100 / len(s.pipeline)
		}
		return step, pct
	}
	if stopped {
		// The reserved terminated call is a real step: the stopping service
		// emitted it to the sink after the last normal tag. A task stopped at
		// infoInfo therefore ran info, infoInfo and terminated, i.e. step 3/5.
		step++
	}
	// One tag can fan out into several parallel calls, so the observed step
	// count may exceed the number of pipeline stages. Progress is measured in
	// stages, never in raw calls, so the UI never shows "6/5".
	if step > len(s.pipeline) {
		step = len(s.pipeline)
	}
	if flow.Status == StatusTerminated && len(s.pipeline) > 0 {
		pct = step * 100 / len(s.pipeline)
	}
	return step, pct
}

// Cancel marks one task as cancelled by an operator. It is idempotent and
// terminal: once set, later trace events cannot move the task back to running.
func (s *Store) Cancel(taskID, reason string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, ok := s.flows[taskID]
	if !ok {
		return false
	}
	reason = strings.TrimSpace(reason)
	now := time.Now()
	if f.Status == StatusCancelled {
		// Cancellation may arrive first through the durable engine or a parent
		// workflow; backfill the operator reason/timestamp when still empty.
		changed := false
		if f.CancelReason == "" && reason != "" {
			f.CancelReason = reason
			changed = true
		}
		if f.CanceledAt == nil {
			f.CanceledAt = &now
			changed = true
		}
		if changed {
			s.dirty = s.statePath != ""
		}
		return true
	}
	f.Status = StatusCancelled
	f.CancelReason = reason
	f.CanceledAt = &now
	f.EndedAt = &now
	f.UpdatedAt = now
	if s.hub != nil {
		s.hub.Publish([]byte(fmt.Sprintf(`{"type":"flow","taskid":%q}`, taskID)))
	}
	return true
}

// List returns flow summaries, most recently updated first.
func (s *Store) List(limit int) []*Flow {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if limit <= 0 || limit > len(s.order) {
		limit = len(s.order)
	}
	out := make([]*Flow, 0, limit)
	for _, id := range s.order[:limit] {
		out = append(out, s.clone(s.flows[id]))
	}
	return out
}

// Get returns one flow by taskid, or nil.
func (s *Store) Get(taskID string) *Flow {
	s.mu.RLock()
	defer s.mu.RUnlock()
	f, ok := s.flows[taskID]
	if !ok {
		return nil
	}
	return s.clone(f)
}

func (s *Store) Stats() Stats {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := Stats{Total: len(s.flows)}
	for _, f := range s.flows {
		switch f.Status {
		case StatusCompleted:
			out.Completed++
		case StatusFailed:
			out.Failed++
		case StatusMerged:
			// Members are terminal but are not counted as completed work.
			out.Merged++
		case StatusTerminated:
			out.Terminated++
		case StatusCancelled:
			out.Cancelled++
		case StatusCompensated:
			out.Compensated++
		default:
			out.Running++
		}
	}
	return out
}

func (s *Store) clone(f *Flow) *Flow {
	if f == nil {
		return nil
	}
	c := *f
	c.Steps = make([]*Step, 0, len(f.Steps))
	for _, st := range f.Steps {
		step := *st
		c.Steps = append(c.Steps, &step)
	}
	// Emit an empty JSON array, never null: the UI reads `.length` on this
	// field, and a flow restored from a merge fact has no recorded events.
	c.Events = make([]flowagent.TraceEvent, 0, len(f.Events))
	c.Events = append(c.Events, f.Events...)
	if len(f.MergeMembers) > 0 {
		c.MergeMembers = append([]MergeMemberRef(nil), f.MergeMembers...)
	}
	c.Stale = f.Status == StatusRunning && time.Since(f.UpdatedAt) > s.staleAfter && !s.awaitTags[f.Current]
	return &c
}

type persisted struct {
	Flows []*Flow `json:"flows"`
}

func (s *Store) load() error {
	b, err := os.ReadFile(s.statePath)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read state %s: %w", s.statePath, err)
	}
	var p persisted
	if err := json.Unmarshal(b, &p); err != nil {
		return fmt.Errorf("decode state %s: %w", s.statePath, err)
	}
	for _, f := range p.Flows {
		// Recompute the derived fields: the pipeline and terminal-tag
		// configuration may have changed since the snapshot was written.
		// A merged member is terminal by management decision, not by its
		// recorded steps, so its status must survive the recomputation.
		if f.MergeRole != MergeRoleMember {
			f.Status = s.computeStatus(f)
		}
		f.StepIndex, f.Progress = s.progress(f)
		s.flows[f.TaskID] = f
		s.order = append(s.order, f.TaskID)
	}
	sort.SliceStable(s.order, func(i, j int) bool {
		return s.flows[s.order[i]].UpdatedAt.After(s.flows[s.order[j]].UpdatedAt)
	})
	s.rebuildTransactions(p.Flows)
	log.Printf("flow-engine restored %d flows and %d transactions from %s", len(s.order), len(s.transactions), s.statePath)
	return nil
}

// Flush persists the current read model. Called periodically by main.
func (s *Store) Flush() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.dirty || s.statePath == "" {
		return nil
	}
	flows := make([]*Flow, 0, len(s.order))
	for _, id := range s.order {
		flows = append(flows, s.flows[id])
	}
	b, err := json.Marshal(persisted{Flows: flows})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.statePath), 0o755); err != nil {
		return err
	}
	tmp := s.statePath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.statePath); err != nil {
		return err
	}
	s.dirty = false
	return nil
}

// Reset clears the in-memory read model and its snapshot file. The demo clear
// endpoint calls this after deleting the PG work log so a flow-engine restart
// cannot restore tasks that the operator just removed.
func (s *Store) Reset() (int, error) {
	s.mu.Lock()
	n := len(s.flows)
	s.flows = make(map[string]*Flow)
	s.order = nil
	s.transactions = make(map[string]*transactionState)
	s.txOrder = nil
	s.outcomes = make(map[string]string)
	s.outcomeErrors = make(map[string]string)
	s.activeWorkflows = make(map[string]bool)
	s.dirty = true
	err := s.writeSnapshotLocked(nil)
	s.mu.Unlock()
	if s.hub != nil {
		// The tracking page listens for "flow" events to refresh; an empty
		// taskid tells it to drop the old list now.
		s.hub.Publish([]byte(`{"type":"flow","taskid":""}`))
	}
	return n, err
}

// DeleteFlows removes only the selected task IDs from the read model, its
// snapshot file and buffered workflow outcomes. PG rows are purged first by
// the caller so a hydrator cannot resurrect them from the durable log.
func (s *Store) DeleteFlows(taskIDs []string) (int, error) {
	if len(taskIDs) == 0 {
		return 0, nil
	}
	targets := make(map[string]bool, len(taskIDs))
	for _, id := range taskIDs {
		if id != "" {
			targets[id] = true
		}
	}
	if len(targets) == 0 {
		return 0, nil
	}
	s.mu.Lock()
	var deleted int
	for id := range targets {
		if _, ok := s.flows[id]; ok {
			delete(s.flows, id)
			deleted++
		}
		delete(s.outcomes, id)
		delete(s.outcomeErrors, id)
		delete(s.activeWorkflows, id)
		delete(s.transactions, id)
	}
	order := s.order[:0]
	for _, id := range s.order {
		if !targets[id] {
			order = append(order, id)
		}
	}
	s.order = order
	txOrder := s.txOrder[:0]
	for _, id := range s.txOrder {
		if !targets[id] {
			txOrder = append(txOrder, id)
		}
	}
	s.txOrder = txOrder
	var err error
	if deleted > 0 {
		s.dirty = true
		remaining := make([]*Flow, 0, len(s.order))
		for _, id := range s.order {
			if f := s.flows[id]; f != nil {
				remaining = append(remaining, f)
			}
		}
		err = s.writeSnapshotLocked(remaining)
	}
	s.mu.Unlock()
	if deleted > 0 && s.hub != nil {
		s.hub.Publish([]byte(`{"type":"flow","taskid":""}`))
	}
	return deleted, err
}

// writeSnapshotLocked persists the flow snapshot. Caller holds s.mu.
func (s *Store) writeSnapshotLocked(flows []*Flow) error {
	if s.statePath == "" {
		return nil
	}
	b, err := json.Marshal(persisted{Flows: flows})
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.statePath), 0o755); err != nil {
		return err
	}
	tmp := s.statePath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.statePath); err != nil {
		return err
	}
	s.dirty = false
	return nil
}

// taskIDTime recovers the real start time encoded in a taskid. Merge facts
// reloaded from PostgreSQL create synthetic flow rows after a flow-engine Pod
// restart; without this they would all appear to start at reload time and
// never match the time or stalled filters.
func taskIDTime(id string) (time.Time, bool) {
	if len(id) < 15 {
		return time.Time{}, false
	}
	t, err := time.ParseInLocation("20060102-150405", id[:15], time.FixedZone("CST", 8*60*60))
	return t, err == nil
}

// canonicalChains mirrors the UI catalog. It keeps progress and merge-node
// inference correct even when the engine -pipeline flag still uses legacy
// aliases or omits the Manual Process chain.
var canonicalChains = map[string][]string{
	"info":       {"info", "infoInfo", "fusion-suggestion", "decision", "fusion-info"},
	"timer":      {"timer-request", "timer-fired"},
	"batch":      {"fanout-request", "fanout-item", "fanout-done"},
	"resilience": {"resilience-request", "resilience-item", "resilience-done"},
}

// builtinEngineChains are the tag chains of the engine-owned sample flows.
// Their last tag is a terminal tag: reaching it completes the tracker flow.
var builtinEngineChains = [][]string{
	{"fanout-request", "fanout-item", "fanout-done"},
	{"resilience-request", "resilience-item", "resilience-done"},
}

// workflowOutcomeStatus maps the workflow engine's execution status onto the
// tracker status vocabulary. Unknown or empty values defer to the step trace.
func workflowOutcomeStatus(v string) string {
	switch strings.ToLower(strings.TrimSpace(v)) {
	case "completed":
		return StatusCompleted
	case "failed", "timed_out", "in_doubt":
		return StatusFailed
	case "cancelled":
		return StatusCancelled
	default:
		return ""
	}
}

func chainForMerge(flowType, nextTag string, fallback [][]string) []string {
	if ch, ok := canonicalChains[normalizeFlowType(flowType)]; ok && indexOf(ch, nextTag) >= 0 {
		return ch
	}
	for _, ch := range canonicalChains {
		if indexOf(ch, nextTag) >= 0 {
			return ch
		}
	}
	for _, ch := range fallback {
		if indexOf(ch, nextTag) >= 0 {
			return ch
		}
	}
	return nil
}

// normalizeFlowType canonicalizes the small set of flow types used by the
// demo so filters do not have to know every spelling. Unknown values are kept
// lower-case and can still be filtered by their exact name.
func normalizeFlowType(v string) string {
	v = strings.ToLower(strings.TrimSpace(v))
	switch v {
	case "electronic", "el", "info-info", "image", "imaging":
		return "info"
	default:
		return v
	}
}

func tagFromPath(path string) string {
	const prefix = "/output/"
	path = strings.SplitN(path, "?", 2)[0]
	if !strings.HasPrefix(path, prefix) {
		return ""
	}
	return strings.SplitN(strings.TrimPrefix(path, prefix), "/", 2)[0]
}

func isFailure(status string) bool {
	if status == "" {
		return false
	}
	var code int
	if _, err := fmt.Sscanf(status, "%d", &code); err != nil {
		return false
	}
	return code < 200 || code >= 300
}

func clip(s string, n int) string {
	if n <= 0 || len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

func indexOf(list []string, v string) int {
	for i, x := range list {
		if x == v {
			return i
		}
	}
	return -1
}
