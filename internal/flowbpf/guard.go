// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package flowbpf builds the cgroup/connect4 eBPF policy program attached to
// container cgroups on a Linux node. It needs no clang or BTF CO-RE: the BPF
// bytecode is assembled directly with cilium/ebpf/asm and uses only stable
// bpf_sock_addr field offsets and the map-lookup helper.
//
// Linux requirements: kernel >= 5.10, cgroup v2, bpffs mounted at /sys/fs/bpf,
// and CAP_BPF (or CAP_SYS_ADMIN) in the node agent. On systems without eBPF
// support the guard is optional: the Go flow-agent proxy still provides the
// complete /output/{tag} data plane.
package flowbpf

import (
	"fmt"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
	"github.com/cilium/ebpf/link"
)

// PolicyKey is a destination IPv4 address and TCP port pair, both in network
// byte order as they appear in struct bpf_sock_addr. IP == 0 is a wildcard that
// matches any destination address for that port.
type PolicyKey struct {
	IP   uint32
	Port uint32
}

// NetworkPort converts a host-byte-order TCP port to the uint32 value stored
// in bpf_sock_addr.user_port (network byte order in the low 16 bits).
func NetworkPort(port uint16) uint32 {
	return uint32(port&0xff)<<8 | uint32(port>>8)
}

const (
	// StatAllowed counts TCP connects permitted by the policy map.
	StatAllowed uint32 = 0
	// StatMissed counts TCP connects that did not match the policy map.
	StatMissed uint32 = 1
)

// PolicyMapSpec is the per-cgroup allowlist consumed by the BPF program.
func PolicyMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name:       "flow_policy",
		Type:       ebpf.Hash,
		KeySize:    8,
		ValueSize:  4,
		MaxEntries: 64,
	}
}

// StatsMapSpec is the per-CPU counter array for allowed and missed connects.
func StatsMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name:       "flow_stats",
		Type:       ebpf.PerCPUArray,
		KeySize:    4,
		ValueSize:  8,
		MaxEntries: 2,
	}
}

// incStat increments one per-CPU counter without clobbering r6 (ctx), r7 (ip)
// or r8 (port). The map lookup key is a constant stored on the stack so the
// verifier can prove it is in bounds.
func incStat(index uint32, skip, symbol string) asm.Instructions {
	first := asm.Mov.Imm(asm.R3, int32(index))
	if symbol != "" {
		first = first.WithSymbol(symbol)
	}
	return append(asm.Instructions{first},
		asm.StoreMem(asm.R10, -20, asm.R3, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_stats"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, -20),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, skip),
		asm.LoadMem(asm.R3, asm.R0, 0, asm.DWord),
		asm.Add.Imm(asm.R3, 1),
		asm.StoreMem(asm.R0, 0, asm.R3, asm.DWord),
	)
}

// GuardSpec returns a CollectionSpec for the cgroup/connect4 eBPF guard.
// Program returns 1 to permit a connect() and 0 to reject it with EPERM.
// In observe mode the return value is 1 on a policy miss; in enforce mode it is 0.
// Jump targets use symbols so cilium/ebpf resolves raw offsets correctly even
// though LoadMapPtr expands into a double-wide lddw instruction.
func GuardSpec(enforce bool) (*ebpf.CollectionSpec, error) {
	allowOnMiss := int32(1)
	if enforce {
		allowOnMiss = 0
	}
	insns := asm.Instructions{
		// r6 = ctx (struct bpf_sock_addr)
		asm.Mov.Reg(asm.R6, asm.R1),
		// Only TCP connect() is subject to the policy (SOCK_STREAM == 1).
		asm.LoadMem(asm.R9, asm.R6, 32, asm.Word), // ctx->type
		asm.JEq.Imm(asm.R9, 1, "check_exact"),
		asm.Mov.Imm(asm.R0, 1),
		asm.Return(),

		// r7 = ctx->user_ip4 (offset 4, network byte order)
		asm.LoadMem(asm.R7, asm.R6, 4, asm.Word).WithSymbol("check_exact"),
		// r8 = ctx->user_port (offset 24, network byte order in low 16 bits)
		asm.LoadMem(asm.R8, asm.R6, 24, asm.Word),
		// stack key at [fp-8]: {ip, port}
		asm.StoreMem(asm.R10, -8, asm.R7, asm.Word),
		asm.StoreMem(asm.R10, -4, asm.R8, asm.Word),
		// r1 = policy map, r2 = key
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_policy"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, -8),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "check_wildcard"),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, "check_wildcard"),
	}
	insns = append(insns, incStat(StatAllowed, "allow_exact_done", "")...)
	insns = append(insns,
		asm.Mov.Imm(asm.R0, 1).WithSymbol("allow_exact_done"),
		asm.Return(),

		// wildcard key at [fp-16]: {0, port}
		asm.Mov.Imm(asm.R9, 0).WithSymbol("check_wildcard"),
		asm.StoreMem(asm.R10, -16, asm.R9, asm.Word),
		asm.StoreMem(asm.R10, -12, asm.R8, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_policy"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, -16),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "miss"),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, "miss"),
	)
	insns = append(insns, incStat(StatAllowed, "allow_wildcard_done", "")...)
	insns = append(insns,
		asm.Mov.Imm(asm.R0, 1).WithSymbol("allow_wildcard_done"),
		asm.Return(),
	)
	insns = append(insns, incStat(StatMissed, "miss_done", "miss")...)
	insns = append(insns,
		asm.Mov.Imm(asm.R0, allowOnMiss).WithSymbol("miss_done"),
		asm.Return(),
	)

	return &ebpf.CollectionSpec{
		Maps: map[string]*ebpf.MapSpec{
			"flow_policy": PolicyMapSpec(),
			"flow_stats":  StatsMapSpec(),
		},
		Programs: map[string]*ebpf.ProgramSpec{
			"flow_guard": {
				Name:         "flow_guard",
				Type:         ebpf.CGroupSockAddr,
				AttachType:   ebpf.AttachCGroupInet4Connect,
				Instructions: insns,
				License:      "Apache-2.0",
			},
		},
	}, nil
}

// Stats holds cumulative per-CPU sums of TCP connect policy decisions.
type Stats struct {
	Allowed uint64
	Missed  uint64
}

// Guard holds one loaded cgroup/connect4 program and its maps.
type Guard struct {
	prog   *ebpf.Program
	policy *ebpf.Map
	stats  *ebpf.Map
	link   link.Link
}

// Attach loads the guard with the given allowlist and attaches it to cgroupPath.
// The caller must call Close when the container cgroup disappears.
func Attach(cgroupPath string, enforce bool, allowed []PolicyKey) (*Guard, error) {
	spec, err := GuardSpec(enforce)
	if err != nil {
		return nil, err
	}
	coll, err := ebpf.NewCollection(spec)
	if err != nil {
		return nil, fmt.Errorf("load eBPF guard: %w", err)
	}
	prog := coll.Programs["flow_guard"]
	policy := coll.Maps["flow_policy"]
	stats := coll.Maps["flow_stats"]
	if prog == nil || policy == nil || stats == nil {
		coll.Close()
		return nil, fmt.Errorf("eBPF collection missing guard program or maps")
	}
	value := uint32(1)
	for _, k := range allowed {
		if err := policy.Put(k, value); err != nil {
			coll.Close()
			return nil, fmt.Errorf("put policy %+v: %w", k, err)
		}
	}
	l, err := link.AttachCgroup(link.CgroupOptions{
		Path:    cgroupPath,
		Attach:  ebpf.AttachCGroupInet4Connect,
		Program: prog,
	})
	if err != nil {
		coll.Close()
		return nil, fmt.Errorf("attach cgroup/connect4 to %s: %w", cgroupPath, err)
	}
	return &Guard{prog: prog, policy: policy, stats: stats, link: l}, nil
}

// Stats reads and sums the per-CPU allow/miss counters.
func (g *Guard) Stats() (Stats, error) {
	if g.stats == nil {
		return Stats{}, fmt.Errorf("eBPF stats map is not loaded")
	}
	allowed, err := g.readStat(StatAllowed)
	if err != nil {
		return Stats{}, err
	}
	missed, err := g.readStat(StatMissed)
	if err != nil {
		return Stats{}, err
	}
	return Stats{Allowed: allowed, Missed: missed}, nil
}

func (g *Guard) readStat(index uint32) (uint64, error) {
	var perCPU []uint64
	if err := g.stats.Lookup(index, &perCPU); err != nil {
		return 0, fmt.Errorf("lookup eBPF stat %d: %w", index, err)
	}
	var total uint64
	for _, v := range perCPU {
		total += v
	}
	return total, nil
}

func (g *Guard) Close() error {
	if g.link != nil {
		_ = g.link.Close()
	}
	if g.policy != nil {
		_ = g.policy.Close()
	}
	if g.stats != nil {
		_ = g.stats.Close()
	}
	if g.prog != nil {
		_ = g.prog.Close()
	}
	return nil
}
