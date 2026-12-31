// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"testing"
	"time"
)

func TestParseOpsWindow(t *testing.T) {
	for raw, want := range map[string]time.Duration{
		"":   24 * time.Hour,
		"1h": time.Hour,
		"7d": 7 * 24 * time.Hour,
		"30m": 30 * time.Minute,
	} {
		got, err := parseOpsWindow(raw)
		if err != nil || got != want {
			t.Fatalf("parseOpsWindow(%q) = %v, %v; want %v", raw, got, err, want)
		}
	}
	for _, bad := range []string{"0h", "31d", "abc", "-2h", "10s"} {
		if _, err := parseOpsWindow(bad); err == nil {
			t.Fatalf("parseOpsWindow(%q) should fail", bad)
		}
	}
}
