// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

type historyEventAttrs struct {
	Phase   string            `json:"phase"`
	Body    string            `json:"body"`
	Headers map[string]string `json:"headers"`
}

func decodeHistoryAttrs(ev *pgstore.HistoryEvent) historyEventAttrs {
	var a historyEventAttrs
	if ev != nil && len(ev.Attributes) > 0 {
		_ = json.Unmarshal(ev.Attributes, &a)
	}
	return a
}

// resetTargetEvent returns the first history event matching eventID, which is
// the one ResetWorkflowFromEvent truncates at.
func resetTargetEvent(events []*pgstore.HistoryEvent, eventID string) *pgstore.HistoryEvent {
	var target *pgstore.HistoryEvent
	for _, ev := range events {
		if ev.EventID != eventID {
			continue
		}
		if target == nil || ev.Seq < target.Seq {
			target = ev
		}
	}
	return target
}

// resetReplayInput picks the payload to re-issue for the target tag: the
// latest request-phase body at or before the reset event, so a reset on a
// response event replays the original business input rather than the response
// envelope. When no request body exists the target event itself is used.
func resetReplayInput(events []*pgstore.HistoryEvent, target *pgstore.HistoryEvent) string {
	if target == nil {
		return ""
	}
	bestSeq := int64(-1)
	bestBody := ""
	for _, ev := range events {
		if ev.Seq > target.Seq || ev.Tag != target.Tag {
			continue
		}
		attrs := decodeHistoryAttrs(ev)
		body := strings.TrimSpace(attrs.Body)
		if body == "" {
			continue
		}
		if attrs.Phase == "request" {
			if ev.Seq > bestSeq {
				bestSeq, bestBody = ev.Seq, body
			}
			continue
		}
		// Engine-generated events (WaitStarted, TimerStarted, ...) have no
		// phase field; keep them as a fallback only when no request exists.
		if bestSeq < 0 {
			bestSeq, bestBody = ev.Seq, body
		}
	}
	if bestBody != "" {
		return bestBody
	}
	if attrs := decodeHistoryAttrs(target); strings.TrimSpace(attrs.Body) != "" {
		return strings.TrimSpace(attrs.Body)
	}
	return "{}"
}

// reissueResetTarget re-issues the downstream call identified by the reset
// event through the same flow-agent replay gateway used by manual replay. Without
// this, a reset only truncates authoritative state and requeues a decision;
// flows whose continuation is engine-armed (timers, waits) or service-driven
// would never resume.
func (s *HTTPServer) reissueResetTarget(ctx context.Context, workflowID string, target *pgstore.HistoryEvent, bodyBase string) (map[string]any, error) {
	tag := strings.TrimSpace(target.Tag)
	if tag == "" || strings.ContainsAny(tag, "/?#") {
		return map[string]any{"replayed": false, "reason": "reset event has no routable tag"}, nil
	}
	outputURL := strings.TrimRight(s.replay.OutputURL, "/")
	if outputURL == "" {
		return map[string]any{"replayed": false, "reason": "replay output URL not configured"}, nil
	}
	if strings.TrimSpace(bodyBase) == "" {
		bodyBase = "{}"
	}
	fields := map[string]any{
		ReplayBodyFieldOf:   workflowID,
		ReplayBodyFieldFrom: tag,
		ReplayBodyFieldMode: "same",
		ReplayBodyFieldRun:  flowclient.NewID(),
	}
	body := flowclient.WithJSONFields([]byte(bodyBase), fields)
	newSpan := flowclient.NewID()
	callCtx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	httpReq, err := http.NewRequestWithContext(callCtx, http.MethodPost, outputURL+"/output/"+url.PathEscape(tag), bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("build reset replay request: %w", err)
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set(flowclient.HeaderTaskID, workflowID)
	httpReq.Header.Set(flowclient.HeaderSpanID, newSpan)
	parent := strings.TrimSpace(target.SpanID)
	if parent == "" {
		parent = newSpan
	}
	httpReq.Header.Set(flowclient.HeaderParentSpanID, parent)
	if fanout := jsonStringField(body, "fanout_target"); fanout != "" {
		httpReq.Header.Set(HeaderFanoutTarget, fanout)
	} else if strings.HasSuffix(tag, "fusion-info") {
		httpReq.Header.Set(HeaderFanoutTarget, "distribution")
	}
	client := s.replay.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 20 * time.Second}
	}
	resp, err := client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("replay %s after reset: %w", tag, err)
	}
	defer resp.Body.Close()
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return map[string]any{
		"replayed":          true,
		"tag":               tag,
		"span_id":           newSpan,
		"downstream_status": resp.StatusCode,
		"downstream_body":   strings.TrimSpace(string(respBody)),
	}, nil
}
