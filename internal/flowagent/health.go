// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"strconv"
	"sync"
	"time"
)

// TargetHealth implements a minimal passive circuit breaker per tag/target.
// It replaces Envoy's outlier detection without adding health checks or xDS:
// consecutive 5xx/transport failures temporarily remove a target from
// selection, and a cooldown restores it automatically.
type TargetHealth struct {
	mu        sync.Mutex
	threshold int
	cooldown  time.Duration
	failures  map[string]int
	until     map[string]time.Time
}

const (
	DefaultHealthThreshold = 3
	DefaultHealthCooldown  = 15 * time.Second
)

var (
	healthThreshold = DefaultHealthThreshold
	healthCooldown  = DefaultHealthCooldown
)

// SetTargetHealth tunes the passive circuit breaker before NewLocalAgent runs.
// threshold <= 0 disables health-based target exclusion.
func SetTargetHealth(threshold int, cooldown time.Duration) {
	healthThreshold = threshold
	healthCooldown = cooldown
}

func targetHealthKey(tag string, t Target) string {
	return tag + "|" + t.Service + ":" + strconv.Itoa(int(t.Port))
}

func NewTargetHealth(threshold int, cooldown time.Duration) *TargetHealth {
	return &TargetHealth{
		threshold: threshold,
		cooldown:  cooldown,
		failures:  make(map[string]int),
		until:     make(map[string]time.Time),
	}
}

func (h *TargetHealth) healthy(key string, now time.Time) bool {
	if h == nil || h.threshold <= 0 {
		return true
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	until, ok := h.until[key]
	if !ok {
		return true
	}
	if now.Before(until) {
		return false
	}
	// Cooldown expired: allow one probe and reset the failure count.
	delete(h.until, key)
	h.failures[key] = 0
	return true
}

func (h *TargetHealth) success(key string) {
	if h == nil || h.threshold <= 0 {
		return
	}
	h.mu.Lock()
	delete(h.failures, key)
	delete(h.until, key)
	h.mu.Unlock()
}

func (h *TargetHealth) failure(key string, now time.Time) {
	if h == nil || h.threshold <= 0 {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if until, ok := h.until[key]; ok && now.Before(until) {
		return
	}
	h.failures[key]++
	if h.failures[key] >= h.threshold {
		h.until[key] = now.Add(h.cooldown)
	}
}

func (a *LocalAgent) isTargetHealthy(key string) bool {
	return a.health.healthy(key, time.Now())
}

func (a *LocalAgent) recordTargetSuccess(key string) {
	a.health.success(key)
}

func (a *LocalAgent) recordTargetFailure(key string) {
	a.health.failure(key, time.Now())
}
