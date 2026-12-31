// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"net/http/httptest"
	"testing"
)

// Demo services stamp the emitted tag in output_tag on every hop. A wait node
// must accept that field so Manual Process's fusion-suggestion enters the engine
// wait without a special launch marker or a rewritten query string.
func TestWaitRequestResolvesOutputTag(t *testing.T) {
	body := []byte(`{"flow":"info","output_tag":"fusion-suggestion","wait_timeout_ms":120000,"candidateInfo":[]}`)
	var req waitRequestBody
	if err := json.Unmarshal(body, &req); err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("POST", "/api/v1/waits/request", nil)
	r.Header.Set("taskid", "t-manual-1")
	if got := resolveWaitTag(r, req); got != "fusion-suggestion" {
		t.Fatalf("resolved tag = %q, want fusion-suggestion", got)
	}
	// Explicit header and dedicated wait_tag still win over output_tag.
	r.Header.Set("x-sigilflow-tag", "wait-request")
	if got := resolveWaitTag(r, req); got != "wait-request" {
		t.Fatalf("header tag = %q, want wait-request", got)
	}
	r.Header.Del("x-sigilflow-tag")
	req.WaitTag = "wait-request"
	if got := resolveWaitTag(r, req); got != "wait-request" {
		t.Fatalf("wait_tag = %q, want wait-request", got)
	}
	req.WaitTag = ""
	req.OutputTag = ""
	if got := resolveWaitTag(r, req); got != "" {
		t.Fatalf("missing tag = %q, want empty", got)
	}
}
