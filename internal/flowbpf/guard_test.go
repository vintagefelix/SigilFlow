// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"testing"

	"github.com/cilium/ebpf"
)

func TestNetworkPort(t *testing.T) {
	if got := NetworkPort(8080); got != 0x901F {
		t.Fatalf("NetworkPort(8080) = %#x, want 0x901f", got)
	}
	if got := NetworkPort(10000); got != 0x1027 {
		t.Fatalf("NetworkPort(10000) = %#x, want 0x1027", got)
	}
}

func TestGuardSpec(t *testing.T) {
	for _, enforce := range []bool{false, true} {
		spec, err := GuardSpec(enforce)
		if err != nil {
			t.Fatalf("GuardSpec(enforce=%v): %v", enforce, err)
		}
		prog := spec.Programs["flow_guard"]
		if prog == nil {
			t.Fatal("missing flow_guard program")
		}
		if prog.Type != ebpf.CGroupSockAddr || prog.AttachType != ebpf.AttachCGroupInet4Connect {
			t.Fatalf("unexpected program type/attach: %v/%v", prog.Type, prog.AttachType)
		}
		if prog.License != "Apache-2.0" {
			t.Fatalf("unexpected license: %q", prog.License)
		}
		m := spec.Maps["flow_policy"]
		if m == nil || m.Type != ebpf.Hash || m.KeySize != 8 || m.ValueSize != 4 {
			t.Fatalf("unexpected policy map: %+v", m)
		}
		stats := spec.Maps["flow_stats"]
		if stats == nil || stats.Type != ebpf.PerCPUArray || stats.KeySize != 4 || stats.ValueSize != 8 || stats.MaxEntries != 2 {
			t.Fatalf("unexpected stats map: %+v", stats)
		}
		if _, err := prog.Instructions.SymbolOffsets(); err != nil {
			t.Fatalf("invalid BPF jump labels: %v", err)
		}
		refs := prog.Instructions.ReferenceOffsets()
		if len(refs["flow_policy"]) != 2 {
			t.Fatalf("flow_policy map references = %d, want 2", len(refs["flow_policy"]))
		}
		if len(refs["flow_stats"]) != 3 {
			t.Fatalf("flow_stats map references = %d, want 3", len(refs["flow_stats"]))
		}
		want := int32(1)
		if enforce {
			want = 0
		}
		found := false
		for _, ins := range prog.Instructions {
			if ins.Symbol() == "miss_done" {
				found = true
				if ins.Constant != int64(want) {
					t.Fatalf("allowOnMiss = %d, want %d", ins.Constant, want)
				}
			}
		}
		if !found {
			t.Fatal("missing miss_done label")
		}
	}
}
