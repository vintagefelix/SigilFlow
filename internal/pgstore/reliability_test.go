// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"testing"
	"time"
)

func TestDispatchBackoffIsCapped(t *testing.T) {
	if got := DispatchBackoff(1, 500, 8000); got != 500*time.Millisecond {
		t.Errorf("attempt 1 backoff = %s, want 500ms", got)
	}
	if got := DispatchBackoff(3, 500, 8000); got != 2000*time.Millisecond {
		t.Errorf("attempt 3 backoff = %s, want 2s", got)
	}
	if got := DispatchBackoff(20, 500, 8000); got != 8000*time.Millisecond {
		t.Errorf("attempt 20 backoff = %s, want 8s cap", got)
	}
	if got := DispatchBackoff(1, 100, 0); got != 500*time.Millisecond {
		t.Errorf("default floor = %s, want 500ms", got)
	}
}
