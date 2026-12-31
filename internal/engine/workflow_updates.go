// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// instanceStateProtectedFields are infrastructure lineage fields that an
// Update must never overwrite on an in-flight activity payload.
var instanceStateProtectedFields = map[string]bool{
	"taskid":         true,
	"spanid":         true,
	"parent_spanid":  true,
	"trace_id":       true,
	"output_tag":     true,
	"x-sigilflow-tag": true,
}

// mergeInstanceState merges a workflow instance's applied Update state into a
// JSON activity body. Update values win over the original payload so unexecuted
// steps see the latest state, while lineage fields stay intact.
func mergeInstanceState(body string, state json.RawMessage) string {
	if len(state) == 0 || string(state) == "{}" || string(state) == "null" {
		return body
	}
	var fields map[string]any
	if err := json.Unmarshal(state, &fields); err != nil || len(fields) == 0 {
		return body
	}
	base := map[string]any{}
	if len(body) > 0 {
		if err := json.Unmarshal([]byte(body), &base); err != nil || base == nil {
			base = map[string]any{"upstream_body": body}
		}
	}
	for k, v := range fields {
		if instanceStateProtectedFields[k] {
			continue
		}
		base[k] = v
	}
	out, err := json.Marshal(base)
	if err != nil {
		return body
	}
	return string(out)
}

// applyVisibilityAttributes extracts searchable business attributes from an
// execution's input JSON so Visibility queries can filter by order/business key,
// region and tenant.
func applyVisibilityAttributes(exec *pgstore.WorkflowExecution, body string) {
	if exec == nil {
		return
	}
	var attrs map[string]any
	if err := json.Unmarshal([]byte(body), &attrs); err != nil {
		return
	}
	pick := func(keys ...string) string {
		for _, k := range keys {
			if v, ok := attrs[k].(string); ok && v != "" {
				return v
			}
		}
		return ""
	}
	if v := pick("business_key", "order_id", "orderId", "candidate_id"); v != "" {
		exec.BusinessKey = v
	}
	if v := pick("region", "zone"); v != "" {
		exec.Region = v
	}
	if v := pick("tenant_id", "tenant"); v != "" {
		exec.TenantID = v
	}
}

// effectiveBody returns the payload an activity should be dispatched with,
// taking the execution's applied Updates into account.
func (e *WorkflowEngine) effectiveBody(ctx context.Context, workflowID, body string) string {
	if e == nil || e.pg == nil || workflowID == "" {
		return body
	}
	exec, err := e.pg.GetExecution(ctx, workflowID)
	if err != nil || exec == nil || len(exec.State) == 0 {
		return body
	}
	return mergeInstanceState(body, exec.State)
}

// ApplyUpdate validates and durably applies one workflow Update. The same
// update_id is idempotent: re-posting it returns the original applied state
// instead of applying the change twice.
func (e *WorkflowEngine) ApplyUpdate(ctx context.Context, workflowID, updateID, name string, data json.RawMessage, tenantHint ...string) (bool, json.RawMessage, error) {
	if e == nil || e.pg == nil {
		return false, nil, fmt.Errorf("workflow engine not configured")
	}
	if workflowID == "" || updateID == "" {
		return false, nil, fmt.Errorf("update_id is required")
	}
	var obj map[string]any
	if err := json.Unmarshal(data, &obj); err != nil || obj == nil {
		return false, nil, fmt.Errorf("data must be a JSON object")
	}
	if other, ok := obj["workflow_id"].(string); ok && other != "" && other != workflowID {
		return false, nil, fmt.Errorf("data.workflow_id %q does not match %q", other, workflowID)
	}
	applied, state, err := e.pg.ApplyWorkflowUpdate(ctx, workflowID, updateID, name, data)
	if err != nil {
		return false, nil, err
	}
	if applied {
		tenantID := ""
		if exec, err := e.pg.GetExecution(ctx, workflowID); err == nil && exec != nil {
			tenantID = exec.TenantID
		}
		if tenantID == "" && len(tenantHint) > 0 {
			tenantID = strings.TrimSpace(tenantHint[0])
		}
		_ = e.pg.RecordAudit(ctx, workflowID, tenantID, "api", "workflow.update", map[string]any{
			"update_id": updateID, "name": name, "data": obj,
		})
		e.notifyExternalActor(ctx, workflowID, updateID, state)
	}
	return applied, state, nil
}

// externalActorNotificationURL resolves a browser-facing NodePort URL (for
// example http://localhost:30185/) to the in-cluster service address when the
// engine itself is the caller. It leaves all other URLs untouched.
func externalActorNotificationURL(raw string) string {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil {
		return raw
	}
	host := strings.ToLower(u.Hostname())
	if host != "localhost" && host != "127.0.0.1" || u.Port() != "30185" {
		return raw
	}
	if override := strings.TrimSpace(os.Getenv("SIGILFLOW_EXTERNAL_ACTOR_URL")); override != "" {
		return strings.TrimRight(override, "/") + "/"
	}
	return "http://info-assessment-service.default.svc.cluster.local:8080/"
}

// notifyExternalActor is an optional best-effort push for external actors that
// hold long-lived state (for example the 30185 manual assessment console).
// Ordinary stateless HTTP services need no notification: they receive the
// updated state on their next dispatch via effectiveBody.
func (e *WorkflowEngine) notifyExternalActor(ctx context.Context, workflowID, updateID string, state json.RawMessage) {
	if e == nil || e.pg == nil {
		return
	}
	g := e.GraphForWorkflow(ctx, workflowID)
	tasks, err := e.pg.ListActivities(ctx, workflowID, 100)
	if err != nil {
		return
	}
	for _, t := range tasks {
		if t.Kind != "wait" || t.Status != "pending" || t.ToNode == "" {
			continue
		}
		var fg *FlowGraph
		if g != nil {
			fg = g.FlowForTag(t.Tag)
		}
		if fg == nil || fg.Nodes == nil {
			continue
		}
		node := fg.Nodes[t.ToNode]
		if node == nil || len(node.Config) == 0 {
			continue
		}
		var cfg struct {
			ExternalActor struct {
				URL string `json:"url"`
			} `json:"externalActor"`
		}
		if err := json.Unmarshal(node.Config, &cfg); err != nil || cfg.ExternalActor.URL == "" {
			continue
		}
		payload, _ := json.Marshal(map[string]any{
			"workflow_id": workflowID,
			"update_id":   updateID,
			"wait_id":     t.TaskID,
			"state":       state,
		})
		target := strings.TrimRight(externalActorNotificationURL(cfg.ExternalActor.URL), "/") + "/updates"
		callCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		req, err := http.NewRequestWithContext(callCtx, http.MethodPost, target, bytes.NewReader(payload))
		if err == nil {
			req.Header.Set("Content-Type", "application/json")
			resp, derr := (&http.Client{Timeout: 2 * time.Second}).Do(req)
			if derr == nil {
				_ = resp.Body.Close()
			} else {
				log.Printf("workflow engine: external actor update notification %s: %v", target, derr)
			}
		}
		cancel()
	}
}
