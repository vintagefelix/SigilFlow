// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/vintagefelix/sigilflow/internal/flowclient"
)

// Resilience Process demo endpoint. It simulates a downstream service with
// transient failures, slow work and business rejections so the workflow
// engine's per-edge timeout / retry policy can be observed end to end:
//
//   - fail_times / fail_status: the first N attempts answer with that HTTP
//     status before succeeding. The default 503 is retried by the engine, while
//     409 is a non-retryable business rejection and fails fast.
//   - slow_ms / slow_times: the first M successful attempts take slow_ms
//     before answering. When it exceeds the edge's timeoutMs the engine records
//     ActivityTaskTimedOut (in_doubt), retries with the same Idempotency-Key,
//     and the replay is deduplicated by this handler.
//
// State is keyed by the Idempotency-Key header (one deterministic key per
// engine activity, so retries of one step share it while sibling fan-out items
// do not). Keys carry the unique workflow task id, so Test Launch runs never
// collide; the maps are demo-only in-memory state on the single listener Pod.
type resilienceTracker struct {
	mu       sync.Mutex
	attempts map[string]int
	applied  map[string]bool
	maxKeys  int
}

func newResilienceTracker() *resilienceTracker {
	return &resilienceTracker{
		attempts: make(map[string]int),
		applied:  make(map[string]bool),
		maxKeys:  4096,
	}
}

// nextAttempt counts every call for one idempotency key and returns its
// 1-based attempt number.
func (t *resilienceTracker) nextAttempt(key string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.attempts) > t.maxKeys {
		t.attempts = make(map[string]int)
	}
	t.attempts[key]++
	return t.attempts[key]
}

// markApplied records the business side effect once per idempotency key and
// reports whether this call is the first one (false means a deduplicated retry
// of work that already started).
func (t *resilienceTracker) markApplied(key string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.applied) > t.maxKeys {
		t.applied = make(map[string]bool)
	}
	if t.applied[key] {
		return false
	}
	t.applied[key] = true
	return true
}

// resilienceKey identifies one engine activity attempt stream. The engine
// sets Idempotency-Key per activity task; fall back to taskid+fanout_index for
// manual calls.
func resilienceKey(r *http.Request, body []byte) string {
	if key := strings.TrimSpace(r.Header.Get("Idempotency-Key")); key != "" {
		return key
	}
	key := strings.TrimSpace(r.Header.Get(flowclient.HeaderTaskID))
	if idx := strings.TrimSpace(jsonField(body, "fanout_index")); idx != "" {
		key += "#" + idx
	}
	if key == "" {
		key = "anon"
	}
	return key
}

func (s *Service) resilienceFlaky(w http.ResponseWriter, r *http.Request) {
	body := readBody(r)
	key := resilienceKey(r, body)
	attempt := s.resilience.nextAttempt(key)

	failTimes, _ := jsonIntFieldPresent(body, "fail_times")
	failStatus, ok := jsonIntFieldPresent(body, "fail_status")
	if !ok || failStatus <= 0 {
		failStatus = http.StatusServiceUnavailable
	}
	slowMS, _ := jsonIntFieldPresent(body, "slow_ms")
	slowTimes, ok := jsonIntFieldPresent(body, "slow_times")
	if !ok {
		slowTimes = 1
	}

	if attempt <= failTimes {
		if failStatus == http.StatusServiceUnavailable || failStatus == http.StatusTooManyRequests {
			w.Header().Set("Retry-After", "1")
		}
		writeJSON(w, failStatus, map[string]any{
			"service":         "Order Service",
			"status":          "simulated_failure",
			"step":            "resilience",
			"http_status":     failStatus,
			"retryable":       failStatus >= 500 || failStatus == http.StatusTooManyRequests || failStatus == http.StatusRequestTimeout,
			"attempt":         attempt,
			"fanout_index":    jsonField(body, "fanout_index"),
			"sku":             jsonField(body, "sku"),
			"taskid":          r.Header.Get(flowclient.HeaderTaskID),
			"idempotency_key": key,
			"error":           "simulated downstream failure; workflow edge policy decides whether to retry",
		})
		return
	}

	// First successful execution records the side effect. A retried call that
	// reused the same Idempotency-Key is answered without repeating the work.
	deduplicated := !s.resilience.markApplied(key)
	slow := slowMS > 0 && attempt <= failTimes+slowTimes && !deduplicated
	if slow {
		timer := time.NewTimer(time.Duration(slowMS) * time.Millisecond)
		defer timer.Stop()
		select {
		case <-r.Context().Done():
			// The caller (engine attempt timeout) stopped waiting. The side
			// effect is already recorded, so the retry will dedupe to it.
			return
		case <-timer.C:
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"service":         "Order Service",
		"status":          "applied",
		"step":            "resilience",
		"attempt":         attempt,
		"deduplicated":    deduplicated,
		"slow_ms":         slowMS,
		"slow_this_call":  slow,
		"fanout_index":    jsonField(body, "fanout_index"),
		"sku":             jsonField(body, "sku"),
		"qty":             jsonField(body, "qty"),
		"taskid":          r.Header.Get(flowclient.HeaderTaskID),
		"idempotency_key": key,
	})
}
