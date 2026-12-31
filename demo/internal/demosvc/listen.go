// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"net/http"
	"strings"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// NewListen creates the listener service: POST /ingest creates the flow entry point and emits the first tag.
func NewListen(cfg Config) (*Service, error) {
	if cfg.ConfigKey == "" {
		cfg.ConfigKey = "listen"
	}
	return newService(cfg, "Listener", func(s *Service) error {
		s.mux.HandleFunc("POST /ingest", s.withAdmission(s.ingest))
		s.mux.HandleFunc("POST /resilience/flaky", s.withAdmission(s.resilienceFlaky))
		return nil
	})
}

// ingest is the flow entry point: it generates a taskid and root spanid, completes persistence synchronously,
// then emits the first tag of the chain selected by the body's "flow" field.
// info -> info, saga -> order transaction.
func (s *Service) ingest(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	if len(bytes.TrimSpace(body)) == 0 {
		body = []byte(`{"source":"demo-listener","data":"sample"}`)
	}
	taskID := r.Header.Get(flowclient.HeaderTaskID)
	if taskID == "" {
		taskID = flowclient.NewTaskID()
	}
	root := flowclient.Context{TaskID: taskID, SpanID: flowclient.NewID()}

	// Data persistence is a synchronous storage operation and is not part of the flow orchestration (in this demo it only logs).
	s.log.Printf("sync persist taskid=%s spanid=%s bytes=%d", taskID, root.SpanID, len(body))

	// The flow marker comes from the request body (for example {"flow":"info"}).
	// Normalize it once at the entry point so downstream payloads and the
	// tracking UI can always identify which chain a task belongs to.
	flow := stringField(body)
	if flow == "" {
		flow = "info"
		body = flowclient.WithJSONFields(body, map[string]any{"flow": flow})
	}
	// The order Saga is a multi-branch transaction: A (this listener) reserves
	// stock, charges payment and redeems a coupon via tag routes, then compensates
	// succeeded steps in reverse order on failure. A transaction id is generated
	// once here (or taken from x-transaction-id) and carried in the header of
	// every call of the transaction, so the engine can build one ledger per
	// transaction regardless of how many calls, retries or compensations happen.
	if flow == SagaFlow {
		txID := strings.TrimSpace(r.Header.Get(flowclient.HeaderTransactionID))
		if txID == "" {
			txID = flowclient.NewTransactionID()
		}
		root.TransactionID = txID
		s.sagaTransaction(w, r, root, body)
		return
	}
	// An optional group label lets the caller batch many independent tasks
	// (for example several info arrivals from the same track) into one logical
	// set. It is merged into the body exactly like "flow", so every hop and
	// every trace event carries it and the engine can filter by group.
	// The header takes precedence over the body; callers with a fixed payload
	// can set x-group-id without changing it.
	group := r.Header.Get("x-group-id")
	if group == "" {
		group = r.Header.Get("x-group")
	}
	if group == "" {
		group = jsonField(body, "group")
	}
	if group == "" {
		group = jsonField(body, "group_id")
	}
	if group != "" {
		body = flowclient.WithJSONFields(body, map[string]any{"group": group})
	}
	// The markers are preserved in every downstream body, so each hop can pick
	// its own chain-specific tag without any extra headers.
	extra := make(http.Header)
	if level := r.Header.Get("level"); level != "" {
		extra.Set("level", level)
	}
	// The output tag comes from the Registry (catalog-k8s), keyed by this
	// service, the /ingest endpoint and the flow in the request body.
	tag := s.outputTagFromCatalog("/ingest", body)
	s.emit(w, r, root, tag, body, extra)
}
