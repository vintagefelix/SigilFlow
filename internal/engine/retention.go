// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// maintenance runs once per MaintenanceInterval:
//  1. History continuation: a running execution whose append-only history
//     grows past maxHistory gets a WorkflowExecutionContinuedAsNew snapshot
//     event (carrying the authoritative execution state) and all but the most
//     recent events are truncated, so long-lived flows never bloat storage or
//     slow queries.
//  2. Retention: terminal executions closed longer than retention are archived
//     as JSON (when archiveDir is set) and then deleted with their history,
//     activities, compensation rows and fanout rows.
func (e *WorkflowEngine) maintenance(ctx context.Context) {
	if e == nil || e.pg == nil {
		return
	}
	e.continueLongHistories(ctx)
	e.purgeExpiredWorkflows(ctx)
}

func (e *WorkflowEngine) continueLongHistories(ctx context.Context) {
	if e.maxHistory <= 0 {
		return
	}
	running, err := e.pg.ListRunningExecutions(ctx, "", 100)
	if err != nil {
		log.Printf("workflow engine: maintenance list running: %v", err)
		return
	}
	for _, ex := range running {
		count, err := e.pg.CountHistory(ctx, ex.WorkflowID)
		if err != nil || count <= e.maxHistory {
			continue
		}
		snapshot := map[string]any{
			"continuation": true,
			"reason":       fmt.Sprintf("history exceeded %d events", e.maxHistory),
			"truncated_at": time.Now().UTC().Format(time.RFC3339Nano),
			"execution":    ex,
		}
		eventID := fmt.Sprintf("history:continued:%d", time.Now().UnixNano())
		if _, err := e.pg.AppendHistory(ctx, &pgstore.HistoryEvent{
			WorkflowID: ex.WorkflowID,
			RunID:      ex.RunID,
			EventID:    eventID,
			EventType:  pgstore.EventHistoryContinued,
			Tag:        ex.CurrentTag,
			NodeID:     ex.CurrentNode,
			Attributes: mustJSON(snapshot),
			OccurredAt: time.Now(),
		}); err != nil {
			log.Printf("workflow engine: continue history %s: %v", ex.WorkflowID, err)
			continue
		}
		keep := e.maxHistory / 2
		if keep < 20 {
			keep = 20
		}
		removed, err := e.pg.TruncateHistory(ctx, ex.WorkflowID, keep)
		if err != nil {
			log.Printf("workflow engine: truncate history %s: %v", ex.WorkflowID, err)
			continue
		}
		log.Printf("workflow engine: continued %s (%d events) - truncated %d old events", ex.WorkflowID, count, removed)
	}
}

func (e *WorkflowEngine) purgeExpiredWorkflows(ctx context.Context) {
	if e.retention <= 0 {
		return
	}
	cutoff := time.Now().Add(-e.retention)
	closed, err := e.pg.ListClosedBefore(ctx, cutoff, 100)
	if err != nil {
		log.Printf("workflow engine: maintenance list closed: %v", err)
		return
	}
	if len(closed) == 0 {
		return
	}
	ids := make([]string, 0, len(closed))
	for _, ex := range closed {
		if e.archiveDir != "" {
			if err := e.archiveWorkflow(ctx, ex); err != nil {
				log.Printf("workflow engine: archive %s failed, keeping rows: %v", ex.WorkflowID, err)
				continue
			}
		}
		ids = append(ids, ex.WorkflowID)
	}
	if len(ids) == 0 {
		return
	}
	if err := e.pg.PurgeWorkflowData(ctx, ids); err != nil {
		log.Printf("workflow engine: purge expired workflows: %v", err)
		return
	}
	log.Printf("workflow engine: retention purged %d closed workflows older than %s", len(ids), e.retention)
}

func (e *WorkflowEngine) archiveWorkflow(ctx context.Context, ex *pgstore.WorkflowExecution) error {
	hist, err := e.pg.ListHistory(ctx, ex.WorkflowID, 2000)
	if err != nil {
		return err
	}
	acts, _ := e.pg.ListActivities(ctx, ex.WorkflowID, 500)
	doc := map[string]any{
		"archived_at": time.Now().UTC().Format(time.RFC3339Nano),
		"execution":   ex,
		"history":     hist,
		"activities":  acts,
	}
	b, err := json.MarshalIndent(doc, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(e.archiveDir, 0o755); err != nil {
		return err
	}
	path := filepath.Join(e.archiveDir, ex.WorkflowID+".json")
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
