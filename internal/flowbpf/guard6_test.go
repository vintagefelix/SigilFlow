// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"testing"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

func TestIPv6(t *testing.T) {
	got, err := IPv6("::1")
	if err != nil {
		t.Fatalf("IPv6(::1): %v", err)
	}
	if got[15] != 1 {
		t.Fatalf("IPv6(::1) = %v, want last byte 1", got)
	}
	for i := 0; i < 15; i++ {
		if got[i] != 0 {
			t.Fatalf("IPv6(::1) = %v, want zeros before the last byte", got)
		}
	}
	fd, err := IPv6("fd00::abcd")
	if err != nil || fd[0] != 0xfd || fd[14] != 0xab || fd[15] != 0xcd {
		t.Fatalf("IPv6(fd00::abcd) = %v, %v", fd, err)
	}
	if _, err := IPv6("10.107.206.135"); err == nil {
		t.Fatal("IPv4-mapped / IPv4 addresses must not enter an IPv6 policy map")
	}
	if _, err := IPv6("not-an-ip"); err == nil {
		t.Fatal("expected error for invalid IPv6")
	}
}

func TestGuard6Spec(t *testing.T) {
	opts := Options{Redirect: true, Selective: true}
	spec, err := GuardSpec(opts)
	if err != nil {
		t.Fatalf("GuardSpec: %v", err)
	}
	prog := spec.Programs["flow_guard6"]
	if prog == nil || prog.AttachType != ebpf.AttachCGroupInet6Connect {
		t.Fatalf("missing cgroup/connect6 program: %+v", prog)
	}
	refs := prog.Instructions.ReferenceOffsets()
	for _, name := range []string{
		"flow_policy6", "flow_app_policy6", "flow_trace_policy6", "flow_orig_dst6",
		"flow_app_cgroup", "flow_app_comm", "flow_stats", "flow_events",
	} {
		if len(refs[name]) == 0 {
			t.Fatalf("connect6 program has no reference to %s", name)
		}
	}
	for _, name := range []string{"flow_policy", "flow_trace_policy", "flow_orig_dst"} {
		if len(refs[name]) != 0 {
			t.Fatalf("connect6 program must not reference IPv4 map %s", name)
		}
	}
	syms, err := prog.Instructions.SymbolOffsets()
	if err != nil {
		t.Fatalf("SymbolOffsets: %v", err)
	}
	for _, label := range []string{"decision_allowed", "decision_missed", "decision_direct", "decision_bypass", "rewrite_proxy"} {
		if _, ok := syms[label]; !ok {
			t.Fatalf("connect6 program missing label %s", label)
		}
	}
}

// Regression: connect6 must not zero the offIP6 stack slot before copying it
// into the bypass event and the original-destination map. loadDest6() put the
// real user_ip6 there; zeroing it yields "::" in /events and a broken v6
// passthrough. connect4 has no IPv6 address and must zero the slot.
func TestEmitBypassEventPreservesIP6(t *testing.T) {
	zeroStores := func(insns asm.Instructions) int {
		n := 0
		for _, ins := range insns {
			if ins.Dst == asm.R10 && ins.Src == asm.R3 &&
				(ins.Offset == offIP6 || ins.Offset == offIP6+8) &&
				ins.OpCode == asm.StoreMem(asm.R10, 0, asm.R3, asm.DWord).OpCode {
				n++
			}
		}
		return n
	}
	ip6Loads := func(insns asm.Instructions) int {
		n := 0
		for _, ins := range insns {
			if ins.Dst == asm.R3 && ins.Src == asm.R10 &&
				(ins.Offset == offIP6 || ins.Offset == offIP6+8) &&
				ins.OpCode == asm.LoadMem(asm.R3, asm.R10, 0, asm.DWord).OpCode {
				n++
			}
		}
		return n
	}
	v4 := emitBypassEvent("done", Family4, false)
	v6 := emitBypassEvent("done", Family6, true)
	if got := zeroStores(v6); got != 0 {
		t.Fatalf("connect6 event emission zeroes the IPv6 destination %d times", got)
	}
	if got := ip6Loads(v6); got != 2 {
		t.Fatalf("connect6 event emission loaded %d IPv6 words, want 2", got)
	}
	if got := zeroStores(v4); got != 2 {
		t.Fatalf("connect4 event emission should zero both IPv6 words, got %d", got)
	}
	if got := ip6Loads(v4); got != 0 {
		t.Fatalf("connect4 event emission must not load an IPv6 destination, got %d", got)
	}
}
