// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build linux

package flowagent

import (
	"testing"
	"time"
)

// A lookup created before flow-bpf pins its maps must stay usable and simply
// report "no original destination" instead of being a nil interface. The real
// reload is verified by the live DaemonSet; this covers the startup-order path.
func TestBpfOrigDstLateStart(t *testing.T) {
	r := openOrigDstLookup("/nonexistent/bpffs/orig_dst", "/nonexistent/bpffs/orig_dst6")
	if r == nil {
		t.Fatal("openOrigDstLookup should stay usable when maps are not pinned yet")
	}
	if _, _, ok := r.LookupOrigDst(12345); ok {
		t.Fatal("expected no original destination before maps are pinned")
	}
	b, ok := r.(*bpfOrigDst)
	if !ok {
		t.Fatalf("unexpected lookup type %T", r)
	}
	b.mu.Lock()
	b.checkedAt = time.Time{}
	b.reload(time.Now().Add(origDstReloadInterval))
	if b.checkedAt.IsZero() {
		t.Fatal("reload should record its check time")
	}
	b.mu.Unlock()
	if err := b.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}
