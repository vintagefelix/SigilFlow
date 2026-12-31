// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"net/http"
	"sort"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowagent"
	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// Transaction ledger.
//
// A transaction id (x-transaction-id header) identifies a business transaction
// that spans several calls; it is independent of taskid. The flow-engine folds
// every call that carries the header into one ledger entry and keeps four
// distinct counts:
//
//	declared_calls          logical calls the workflow definition expects
//	                        (Order Saga: 3 forward branches + 1 commit = 4)
//	observed_logical_calls  distinct (tag, branch) calls actually seen
//	physical_attempts       distinct span ids; retries add attempts, not calls
//	compensation_calls      undo calls emitted by the workflow engine
//
// Completion is decided by the terminal tag (confirm-order / compensate-order),
// never by a count. Counts only expose a half-open transaction: still running
// after the in-doubt window is reported as status "in_doubt".
const (
	TxStatusRunning      = "running"
	TxStatusCompensating = "compensating"
	TxStatusCommitted    = "committed"
	TxStatusCompensated  = "compensated"
	TxStatusInDoubt      = "in_doubt"

	TxTypeSaga = "saga"

	defaultInDoubtAfter = 30 * time.Second
)

// TransactionCall is one logical call of a transaction (attempts are folded).
type TransactionCall struct {
	Tag        string    `json:"tag"`
	Branch     string    `json:"branch,omitempty"`
	Role       string    `json:"role"`
	State      string    `json:"state"`
	Attempts   int       `json:"attempts"`
	LastStatus string    `json:"last_status,omitempty"`
	DurationMS int64     `json:"duration_ms,omitempty"`
	Service    string    `json:"service,omitempty"`
	FirstAt    time.Time `json:"first_at"`
	LastAt     time.Time `json:"last_at"`
}

// Transaction is the aggregated ledger entry of one transaction id.
type Transaction struct {
	ID                   string             `json:"transaction_id"`
	Type                 string             `json:"type,omitempty"`
	Status               string             `json:"status"`
	Outcome              string             `json:"outcome,omitempty"`
	TaskID               string             `json:"taskid,omitempty"`
	DeclaredCalls        int                `json:"declared_calls"`
	ObservedLogicalCalls int                `json:"observed_logical_calls"`
	PhysicalAttempts     int                `json:"physical_attempts"`
	ForwardCalls         int                `json:"forward_calls"`
	CommitCalls          int                `json:"commit_calls"`
	CompensationCalls    int                `json:"compensation_calls"`
	RollbackCalls        int                `json:"rollback_calls"`
	StartedAt            time.Time          `json:"started_at"`
	UpdatedAt            time.Time          `json:"updated_at"`
	EndedAt              *time.Time         `json:"ended_at,omitempty"`
	Calls                []*TransactionCall `json:"calls"`
}

type transactionState struct {
	tx      *Transaction
	logical map[string]*TransactionCall // tag|branch -> call
	spans   map[string]string           // spanid -> logical key
	spanReq map[string]time.Time        // spanid -> request timestamp
}

func eventHeader(e flowagent.TraceEvent, key string) string {
	if len(e.Headers) == 0 {
		return ""
	}
	lower := strings.ToLower(key)
	if v, ok := e.Headers[lower]; ok {
		return strings.TrimSpace(v)
	}
	for k, v := range e.Headers {
		if strings.EqualFold(k, key) {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func eventTransactionID(e flowagent.TraceEvent) string {
	return eventHeader(e, flowclient.HeaderTransactionID)
}

// txRoleForTag infers the role of a Saga call from its tag, so the ledger
// still classifies events whose sender did not set x-transaction-role.
func txRoleForTag(tag string) string {
	switch tag {
	case SagaCommitTag:
		return flowclient.TxRoleCommit
	case SagaTriggerTag:
		return flowclient.TxRoleTrigger
	case CompensatedTag:
		return flowclient.TxRoleRollback
	}
	for _, def := range sagaCoordinatorSteps {
		if tag == def.Tag {
			return flowclient.TxRoleForward
		}
		if tag == def.UndoTag {
			return flowclient.TxRoleCompensate
		}
	}
	return ""
}

func txBranchForTag(tag string) string {
	for _, def := range sagaCoordinatorSteps {
		if tag == def.Tag || tag == def.UndoTag {
			return def.Branch
		}
	}
	return ""
}

// sagaTxHeaders builds the transaction headers attached to workflow emissions.
func sagaTxHeaders(txID, role, branch string) http.Header {
	h := make(http.Header)
	if txID != "" {
		h.Set(flowclient.HeaderTransactionID, txID)
	}
	if role != "" {
		h.Set(flowclient.HeaderTransactionRole, role)
	}
	if branch != "" {
		h.Set(flowclient.HeaderTransactionBranch, branch)
	}
	return h
}

// applyTransactionEvent folds one trace event into its transaction ledger. The
// caller holds Store.mu. Events without x-transaction-id are ignored.
func (s *Store) applyTransactionEvent(e flowagent.TraceEvent) {
	txID := eventTransactionID(e)
	if txID == "" {
		return
	}
	ts := e.Timestamp
	if ts.IsZero() {
		ts = time.Now()
	}

	st := s.transactions[txID]
	if st == nil {
		st = &transactionState{
			tx: &Transaction{
				ID:        txID,
				Status:    TxStatusRunning,
				StartedAt: ts,
				UpdatedAt: ts,
				Calls:     make([]*TransactionCall, 0, 4),
			},
			logical: make(map[string]*TransactionCall),
			spans:   make(map[string]string),
			spanReq: make(map[string]time.Time),
		}
		s.transactions[txID] = st
		s.txOrder = append([]string{txID}, s.txOrder...)
		for len(s.txOrder) > s.maxFlows {
			oldest := s.txOrder[len(s.txOrder)-1]
			delete(s.transactions, oldest)
			s.txOrder = s.txOrder[:len(s.txOrder)-1]
		}
	} else if len(s.txOrder) > 0 && s.txOrder[0] != txID {
		if i := indexOf(s.txOrder, txID); i >= 0 {
			s.txOrder = append(s.txOrder[:i], s.txOrder[i+1:]...)
		}
		s.txOrder = append([]string{txID}, s.txOrder...)
	}

	tx := st.tx
	tx.UpdatedAt = ts
	if tx.UpdatedAt.Before(tx.StartedAt) {
		tx.StartedAt = ts
	}
	if tx.StartedAt.IsZero() || ts.Before(tx.StartedAt) {
		tx.StartedAt = ts
	}
	if tx.TaskID == "" && e.TaskID != "" {
		tx.TaskID = e.TaskID
	}

	role := strings.ToLower(eventHeader(e, flowclient.HeaderTransactionRole))
	if role == "" {
		role = txRoleForTag(e.Tag)
	}
	if role == "" {
		role = "unknown"
	}
	branch := strings.ToLower(eventHeader(e, flowclient.HeaderTransactionBranch))
	if branch == "" {
		branch = txBranchForTag(e.Tag)
	}
	// Recognising any Saga tag fixes the transaction type and its declared
	// call budget. Unknown/custom tags leave declared_calls at 0.
	if txRoleForTag(e.Tag) != "" {
		if tx.Type == "" {
			tx.Type = TxTypeSaga
			tx.DeclaredCalls = len(sagaCoordinatorSteps) + 1
		}
	}

	key := e.Tag + "|" + branch
	call := st.logical[key]
	if call == nil {
		call = &TransactionCall{
			Tag:     e.Tag,
			Branch:  branch,
			Role:    role,
			State:   StepCalling,
			FirstAt: ts,
			LastAt:  ts,
			Service: firstNonEmpty(e.TargetService, e.Pod),
		}
		st.logical[key] = call
		tx.Calls = append(tx.Calls, call)
		tx.ObservedLogicalCalls = len(tx.Calls)
		switch role {
		case flowclient.TxRoleForward:
			tx.ForwardCalls++
		case flowclient.TxRoleCommit:
			tx.CommitCalls++
		case flowclient.TxRoleCompensate:
			tx.CompensationCalls++
		case flowclient.TxRoleRollback:
			tx.RollbackCalls++
		}
	} else {
		if ts.After(call.LastAt) {
			call.LastAt = ts
		}
		if call.Service == "" {
			call.Service = firstNonEmpty(e.TargetService, e.Pod)
		}
		if call.Role == "unknown" && role != "unknown" {
			call.Role = role
		}
	}

	span := strings.TrimSpace(e.SpanID)
	if span != "" {
		if _, seen := st.spans[span]; !seen {
			st.spans[span] = key
			tx.PhysicalAttempts++
			call.Attempts++
		}
	} else if call.Attempts == 0 {
		call.Attempts = 1
	}

	if strings.EqualFold(e.Phase, "response") {
		call.LastStatus = e.Status
		if isFailure(e.Status) {
			call.State = StepError
		} else {
			call.State = StepOK
		}
		if reqAt, ok := st.spanReq[span]; ok && span != "" && !ts.Before(reqAt) {
			call.DurationMS = ts.Sub(reqAt).Milliseconds()
		}
		if !isFailure(e.Status) {
			switch e.Tag {
			case SagaCommitTag:
				tx.Status = TxStatusCommitted
				tx.Outcome = "order_confirmed"
				ended := ts
				tx.EndedAt = &ended
			case CompensatedTag:
				tx.Status = TxStatusCompensated
				tx.Outcome = "order_compensated"
				ended := ts
				tx.EndedAt = &ended
			}
		}
	} else {
		if span != "" {
			st.spanReq[span] = ts
		}
		call.State = StepCalling
		if e.Tag == SagaTriggerTag && tx.Status == TxStatusRunning {
			tx.Status = TxStatusCompensating
		}
	}
}

func cloneTransaction(tx *Transaction, status string) *Transaction {
	cp := *tx
	cp.Status = status
	cp.Calls = make([]*TransactionCall, len(tx.Calls))
	for i, c := range tx.Calls {
		cc := *c
		cp.Calls[i] = &cc
	}
	if tx.EndedAt != nil {
		ended := *tx.EndedAt
		cp.EndedAt = &ended
	} else {
		cp.EndedAt = nil
	}
	return &cp
}

func (s *Store) transactionStatusLocked(tx *Transaction, now time.Time) string {
	if (tx.Status == TxStatusRunning || tx.Status == TxStatusCompensating) &&
		s.inDoubtAfter > 0 && now.Sub(tx.UpdatedAt) > s.inDoubtAfter {
		return TxStatusInDoubt
	}
	return tx.Status
}

// Transaction returns the ledger entry of one transaction id, with the
// effective status (a stale running transaction is reported as in_doubt).
func (s *Store) Transaction(id string) *Transaction {
	s.mu.RLock()
	defer s.mu.RUnlock()
	st := s.transactions[id]
	if st == nil {
		return nil
	}
	return cloneTransaction(st.tx, s.transactionStatusLocked(st.tx, time.Now()))
}

// ListTransactions returns the most recently updated transactions first.
// limit <= 0 returns all of them.
func (s *Store) ListTransactions(limit int) []*Transaction {
	s.mu.RLock()
	defer s.mu.RUnlock()
	now := time.Now()
	out := make([]*Transaction, 0, len(s.txOrder))
	for _, id := range s.txOrder {
		st := s.transactions[id]
		if st == nil {
			continue
		}
		out = append(out, cloneTransaction(st.tx, s.transactionStatusLocked(st.tx, now)))
		if limit > 0 && len(out) >= limit {
			break
		}
	}
	return out
}

// rebuildTransactions replays persisted flow events through the ledger after a
// flow-engine restart. Events already contain the captured headers.
func (s *Store) rebuildTransactions(flows []*Flow) {
	sorted := append([]*Flow(nil), flows...)
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].StartedAt.Before(sorted[j].StartedAt) })
	for _, f := range sorted {
		for _, e := range f.Events {
			if e.TaskID == "" {
				e.TaskID = f.TaskID
			}
			if e.Timestamp.IsZero() {
				e.Timestamp = f.StartedAt
			}
			s.applyTransactionEvent(e)
		}
	}
}
