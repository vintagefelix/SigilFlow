// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func newResilienceTestServer(t *testing.T) *httptest.Server {
	t.Helper()
	svc, err := NewListen(Config{Name: "Resilience Test", ProxyEndpoint: "http://127.0.0.1:1"})
	if err != nil {
		t.Fatalf("NewListen: %v", err)
	}
	srv := httptest.NewServer(svc.Handler())
	t.Cleanup(srv.Close)
	return srv
}

func postResilience(t *testing.T, ctx context.Context, url, key string, body map[string]any) (*http.Response, map[string]any, error) {
	t.Helper()
	raw, _ := json.Marshal(body)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url+"/resilience/flaky", bytes.NewReader(raw))
	if err != nil {
		return nil, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("taskid", "task-resilience")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, nil, err
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp, out, nil
}

func TestResilienceFlakyRetriesThenSucceeds(t *testing.T) {
	srv := newResilienceTestServer(t)
	body := map[string]any{"fail_times": 2, "fail_status": 503, "sku": "SKU-FLAKY"}
	for i := 1; i <= 3; i++ {
		resp, out, err := postResilience(t, context.Background(), srv.URL, "idem-flaky", body)
		if err != nil {
			t.Fatalf("attempt %d: %v", i, err)
		}
		if i <= 2 {
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("attempt %d status = %d, want 503", i, resp.StatusCode)
			}
			continue
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("attempt 3 status = %d, want 200", resp.StatusCode)
		}
		if out["status"] != "applied" || out["deduplicated"] != false || out["attempt"] != float64(3) {
			t.Fatalf("attempt 3 body = %v", out)
		}
	}
	// A further retry with the same Idempotency-Key is deduplicated.
	resp, out, err := postResilience(t, context.Background(), srv.URL, "idem-flaky", body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("dedupe attempt status=%v err=%v", resp, err)
	}
	if out["deduplicated"] != true {
		t.Fatalf("expected deduplicated=true, got %v", out)
	}
}

func TestResilienceFlakyBusinessRejection(t *testing.T) {
	srv := newResilienceTestServer(t)
	body := map[string]any{"fail_times": 1, "fail_status": 409}
	resp, out, err := postResilience(t, context.Background(), srv.URL, "idem-reject", body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusConflict || out["retryable"] != false {
		t.Fatalf("409 body = %v status=%d", out, resp.StatusCode)
	}
	// The handler itself does not block a retry; the edge policy decides 409
	// is not retryable. A second call succeeds because fail_times is spent.
	resp, _, err = postResilience(t, context.Background(), srv.URL, "idem-reject", body)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("second call status=%v err=%v", resp, err)
	}
}

func TestResilienceFlakySlowAttemptDedupesRetry(t *testing.T) {
	srv := newResilienceTestServer(t)
	body := map[string]any{"slow_ms": 400, "slow_times": 1}
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	if _, _, err := postResilience(t, ctx, srv.URL, "idem-slow", body); err == nil {
		t.Fatal("expected the slow attempt to exceed the caller deadline")
	}
	start := time.Now()
	resp, out, err := postResilience(t, context.Background(), srv.URL, "idem-slow", body)
	if err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || out["deduplicated"] != true {
		t.Fatalf("retry after slow timeout: status=%d body=%v", resp.StatusCode, out)
	}
	if time.Since(start) > 250*time.Millisecond {
		t.Fatalf("deduplicated retry took %v, want an immediate reply", time.Since(start))
	}
}
