// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package flowbpf builds the cgroup/connect4 eBPF policy program attached to
// container cgroups on a Linux node. It needs no clang or BTF CO-RE: the BPF
// bytecode is assembled directly with cilium/ebpf/asm and uses only stable
// bpf_sock_addr field offsets and helper calls.
//
// The guard is cgroup-aware: connects from Pod containers that run next to a
// flow-agent sidecar ("managed app cgroups") are checked against a stricter
// app policy (local proxy + infrastructure only). In selective mode only the
// destinations that actually need flow tracing (derived from routes-k8s and
// loaded into flow_trace_policy) are redirected to the sidecar; every other
// connect goes out directly. Without selective mode any attempt to reach
// another service directly is counted as a bypass, emitted as a ringbuf event
// and, in enforce mode, rejected with EPERM. In redirect mode the original
// destination is recorded by socket cookie and the connect is rewritten to the
// pod-local proxy address, allowing business code to call downstream services
// without hardcoding the sidecar address.
//
// Container identity uses bpf_get_current_cgroup_id() when the node exposes
// distinct cgroup v2 IDs; on runtimes with cgroup namespaces that remap all IDs
// to 1 (such as Docker Desktop's Linux VM) the program falls back to
// bpf_get_current_comm(), which user space resolves to namespace/pod/container
// by walking cgroupfs and reading /proc/<pid>/comm.
//
// Linux requirements: kernel >= 5.10, cgroup v2, bpffs mounted at /sys/fs/bpf,
// and CAP_BPF (or CAP_SYS_ADMIN) in the node agent. On systems without eBPF
// support the guard is optional: the Go flow-agent proxy still provides the
// complete /output/{tag} data plane.
package flowbpf

import (
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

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

// IPv4 converts a dotted-quad IPv4 address to the uint32 layout used by
// bpf_sock_addr.user_ip4 (network byte order in memory on the target CPU).
func IPv4(s string) (uint32, error) {
	ip := net.ParseIP(strings.TrimSpace(s)).To4()
	if ip == nil {
		return 0, fmt.Errorf("invalid IPv4 %q", s)
	}
	return binary.LittleEndian.Uint32(ip), nil
}

// NetworkPort converts a host-byte-order TCP port to the uint32 value stored
// in bpf_sock_addr.user_port (network byte order in the low 16 bits).
func NetworkPort(port uint16) uint32 {
	return uint32(port&0xff)<<8 | uint32(port>>8)
}

const (
	StatAllowed uint32 = 0
	StatMissed  uint32 = 1
	StatBypass  uint32 = 2
	// StatDirect counts managed-app connects that need no flow tracing and are
	// therefore allowed to reach their destination without the sidecar.
	StatDirect uint32 = 3

	// ProxyIP4 is 127.0.0.1 in bpf_sock_addr.user_ip4 layout.
	ProxyIP4 uint32 = 0x0100007f
	// ProxyPort is 10000 in bpf_sock_addr.user_port layout.
	ProxyPort uint32 = 0x1027

	CommSize          = 16
	CgroupStatKeySize = 16 // {cgroup_id u64, result u32, pad u32}
	CommStatKeySize   = 24 // {comm [16]u8, result u32, pad u32}
	EventSize         = 40 // {cgroup_id u64, ip u32, port u32, result u32, comm [16]u8, pad u32}
	OrigDstValueSize  = 8  // {ip u32, port u32}

	// BPF stack frame offsets (all relative to R10).
	offPolicyExact = -8
	offPolicyWild  = -16
	offCgroupID    = -24
	offComm        = -40 // 16 bytes: -40..-25
	offCgStatKey   = -56 // 16 bytes: -56..-41
	offCommStatKey = -88 // 24 bytes: -88..-65
	offCookieKey   = -96
	offOrigDstVal  = -104
	offSubjectKind = -116 // u32: 0 = cgroup ID, 1 = comm
	offInitOne     = -112 // u64: 8-byte aligned initial counter value
)

// CgroupStatKey identifies a per-cgroup decision counter.
type CgroupStatKey struct {
	CgroupID uint64
	Result   uint32
	Pad      uint32
}

// CommStatKey identifies a per-comm decision counter (cgroup-namespace fallback).
type CommStatKey struct {
	Comm   [CommSize]byte
	Result uint32
	Pad    uint32
}

// SubjectKey is a unified key for per-container decision counters.
type SubjectKey struct {
	CgroupID uint64
	Comm     string
	Result   uint32
}

// BypassEvent is emitted on the ringbuf when a managed app cgroup attempts to
// bypass the pod-local proxy.
type BypassEvent struct {
	CgroupID uint64
	IP       uint32
	Port     uint32
	Result   uint32
	Comm     string
}

// OrigDst records the destination a connect() originally targeted before the
// eBPF guard rewrote it to the local proxy. Keyed by the socket cookie.
type OrigDst struct {
	IP   uint32
	Port uint32
}

// Options configures the cgroup/connect4 guard.
type Options struct {
	Enforce  bool
	Redirect bool
	// Selective redirects only destinations present in flow_trace_policy
	// (derived from routes-k8s); other managed-app connects go out directly.
	Selective bool
	// TraceTargets seeds flow_trace_policy before the program is attached,
	// avoiding a startup window where traced calls bypass the sidecar.
	TraceTargets []PolicyKey
	MaxCgroups   uint32
	MaxComm      uint32
	MaxOrigDst   uint32
}

func (o Options) withDefaults() Options {
	if o.MaxCgroups == 0 {
		o.MaxCgroups = 512
	}
	if o.MaxComm == 0 {
		o.MaxComm = 512
	}
	if o.MaxOrigDst == 0 {
		o.MaxOrigDst = 4096
	}
	return o
}

func PolicyMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_policy", Type: ebpf.Hash,
		KeySize: 8, ValueSize: 4, MaxEntries: 64,
	}
}

func AppPolicyMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_app_policy", Type: ebpf.Hash,
		KeySize: 8, ValueSize: 4, MaxEntries: 64,
	}
}

// TracePolicyMapSpec holds the L4 destinations that need flow tracing. The key
// is {dest IPv4, dest port} in bpf_sock_addr layout; IP == 0 is a wildcard.
// It is populated from routes-k8s by the node agent, not from a static flag.
func TracePolicyMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_trace_policy", Type: ebpf.Hash,
		KeySize: 8, ValueSize: 4, MaxEntries: 1024,
	}
}

func AppCgroupMapSpec(max uint32) *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_app_cgroup", Type: ebpf.Hash,
		KeySize: 8, ValueSize: 4, MaxEntries: max,
	}
}

func AppCommMapSpec(max uint32) *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_app_comm", Type: ebpf.Hash,
		KeySize: CommSize, ValueSize: 4, MaxEntries: max,
	}
}

func StatsMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_stats", Type: ebpf.PerCPUArray,
		KeySize: 4, ValueSize: 8, MaxEntries: 4,
	}
}

func CgroupStatsMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_cgroup_stats", Type: ebpf.PerCPUHash,
		KeySize: CgroupStatKeySize, ValueSize: 8, MaxEntries: 4096,
	}
}

func CommStatsMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_comm_stats", Type: ebpf.PerCPUHash,
		KeySize: CommStatKeySize, ValueSize: 8, MaxEntries: 4096,
	}
}

func EventsMapSpec() *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_events", Type: ebpf.RingBuf,
		MaxEntries: 64 * 1024,
	}
}

func OrigDstMapSpec(max uint32) *ebpf.MapSpec {
	return &ebpf.MapSpec{
		Name: "flow_orig_dst", Type: ebpf.Hash,
		KeySize: 8, ValueSize: OrigDstValueSize, MaxEntries: max,
		Pinning: ebpf.PinByName,
	}
}

func imm32(v uint32) int32 { return int32(v) }

// incStat increments a global per-CPU decision counter.
func incStat(index uint32, skip, symbol string) asm.Instructions {
	first := asm.Mov.Imm(asm.R3, imm32(index))
	if symbol != "" {
		first = first.WithSymbol(symbol)
	}
	return append(asm.Instructions{first},
		asm.StoreMem(asm.R10, -4, asm.R3, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_stats"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, -4),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, skip),
		asm.LoadMem(asm.R3, asm.R0, 0, asm.DWord),
		asm.Add.Imm(asm.R3, 1),
		asm.StoreMem(asm.R0, 0, asm.R3, asm.DWord),
	)
}

// incSubjectStats inserts or increments the per-container decision counter
// using either the cgroup ID or the process comm depending on [fp-108].
func incSubjectStats(result uint32, label string) asm.Instructions {
	commLabel := "sub_comm_" + label
	cgInsert := "cg_insert_" + label
	commInsert := "comm_insert_" + label
	done := "sub_done_" + label

	return asm.Instructions{
		asm.Mov.Imm(asm.R3, imm32(result)).WithSymbol(label),
		asm.LoadMem(asm.R2, asm.R10, offSubjectKind, asm.Word),
		asm.JEq.Imm(asm.R2, 1, commLabel),
		// cgroup-ID subject
		asm.LoadMem(asm.R2, asm.R10, offCgroupID, asm.DWord),
		asm.StoreMem(asm.R10, offCgStatKey, asm.R2, asm.DWord),
		asm.StoreMem(asm.R10, offCgStatKey+8, asm.R3, asm.Word),
		asm.Mov.Imm(asm.R3, 0),
		asm.StoreMem(asm.R10, offCgStatKey+12, asm.R3, asm.Word),
		asm.Mov.Imm(asm.R3, 1),
		asm.StoreMem(asm.R10, offInitOne, asm.R3, asm.DWord),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_cgroup_stats"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offCgStatKey),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, cgInsert),
		asm.LoadMem(asm.R3, asm.R0, 0, asm.DWord),
		asm.Add.Imm(asm.R3, 1),
		asm.StoreMem(asm.R0, 0, asm.R3, asm.DWord),
		asm.Ja.Imm(asm.R0, 0, done),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_cgroup_stats").WithSymbol(cgInsert),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offCgStatKey),
		asm.Mov.Reg(asm.R3, asm.R10),
		asm.Add.Imm(asm.R3, offInitOne),
		asm.Mov.Imm(asm.R4, 0),
		asm.FnMapUpdateElem.Call(),
		asm.Ja.Imm(asm.R0, 0, done),

		// comm subject
		asm.LoadMem(asm.R2, asm.R10, offComm, asm.DWord).WithSymbol(commLabel),
		asm.StoreMem(asm.R10, offCommStatKey, asm.R2, asm.DWord),
		asm.LoadMem(asm.R2, asm.R10, offComm+8, asm.DWord),
		asm.StoreMem(asm.R10, offCommStatKey+8, asm.R2, asm.DWord),
		asm.Mov.Imm(asm.R3, imm32(result)),
		asm.StoreMem(asm.R10, offCommStatKey+16, asm.R3, asm.Word),
		asm.Mov.Imm(asm.R3, 0),
		asm.StoreMem(asm.R10, offCommStatKey+20, asm.R3, asm.Word),
		asm.Mov.Imm(asm.R3, 1),
		asm.StoreMem(asm.R10, offInitOne, asm.R3, asm.DWord),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_comm_stats"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offCommStatKey),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, commInsert),
		asm.LoadMem(asm.R3, asm.R0, 0, asm.DWord),
		asm.Add.Imm(asm.R3, 1),
		asm.StoreMem(asm.R0, 0, asm.R3, asm.DWord),
		asm.Ja.Imm(asm.R0, 0, done),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_comm_stats").WithSymbol(commInsert),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offCommStatKey),
		asm.Mov.Reg(asm.R3, asm.R10),
		asm.Add.Imm(asm.R3, offInitOne),
		asm.Mov.Imm(asm.R4, 0),
		asm.FnMapUpdateElem.Call(),
		asm.Mov.Imm(asm.R0, 0).WithSymbol(done),
	}
}

// emitBypassEvent reserves and submits a ringbuf event for a managed-app bypass.
func emitBypassEvent(skip string) asm.Instructions {
	return asm.Instructions{
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_events"),
		asm.Mov.Imm(asm.R2, EventSize),
		asm.Mov.Imm(asm.R3, 0),
		asm.FnRingbufReserve.Call(),
		asm.JEq.Imm(asm.R0, 0, skip),
		asm.LoadMem(asm.R3, asm.R10, offCgroupID, asm.DWord),
		asm.StoreMem(asm.R0, 0, asm.R3, asm.DWord),
		asm.StoreMem(asm.R0, 8, asm.R7, asm.Word),
		asm.StoreMem(asm.R0, 12, asm.R8, asm.Word),
		asm.Mov.Imm(asm.R3, imm32(StatBypass)),
		asm.StoreMem(asm.R0, 16, asm.R3, asm.Word),
		asm.LoadMem(asm.R3, asm.R10, offComm, asm.DWord),
		asm.StoreMem(asm.R0, 20, asm.R3, asm.DWord),
		asm.LoadMem(asm.R3, asm.R10, offComm+8, asm.DWord),
		asm.StoreMem(asm.R0, 28, asm.R3, asm.DWord),
		asm.Mov.Imm(asm.R3, 0),
		asm.StoreMem(asm.R0, 36, asm.R3, asm.Word),
		asm.Mov.Reg(asm.R1, asm.R0),
		asm.Mov.Imm(asm.R2, 0),
		asm.FnRingbufSubmit.Call(),
	}
}

// checkPolicy emits exact-then-wildcard lookups against the named policy map.
func checkPolicy(mapName, hitLabel, missLabel string) asm.Instructions {
	wild := "wildcard_" + mapName
	return asm.Instructions{
		asm.StoreMem(asm.R10, offPolicyExact, asm.R7, asm.Word),
		asm.StoreMem(asm.R10, offPolicyExact+4, asm.R8, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(mapName),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offPolicyExact),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, wild),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, wild),
		asm.Ja.Imm(asm.R0, 0, hitLabel),

		asm.Mov.Imm(asm.R9, 0).WithSymbol(wild),
		asm.StoreMem(asm.R10, offPolicyWild, asm.R9, asm.Word),
		asm.StoreMem(asm.R10, offPolicyWild+4, asm.R8, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(mapName),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offPolicyWild),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, missLabel),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, missLabel),
		asm.Ja.Imm(asm.R0, 0, hitLabel),
	}
}

func loadDest() asm.Instructions {
	return asm.Instructions{
		asm.LoadMem(asm.R7, asm.R6, 4, asm.Word),  // user_ip4
		asm.LoadMem(asm.R8, asm.R6, 24, asm.Word), // user_port
	}
}

// GuardSpec returns a CollectionSpec for the cgroup/connect4 guard.
func GuardSpec(opts Options) (*ebpf.CollectionSpec, error) {
	opts = opts.withDefaults()
	allowOnMiss := int32(1)
	if opts.Enforce {
		allowOnMiss = 0
	}
	allowOnBypass := int32(1)
	if opts.Enforce {
		allowOnBypass = 0
	}
	if opts.Redirect {
		allowOnBypass = 1
	}
	allowOnDirect := int32(1)
	if opts.Enforce {
		// Strict mode keeps its "nothing unclassified leaves the container"
		// meaning: untargeted connects are denied instead of going direct.
		allowOnDirect = 0
	}

	insns := asm.Instructions{
		asm.Mov.Reg(asm.R6, asm.R1),
		asm.LoadMem(asm.R9, asm.R6, 32, asm.Word), // ctx->type
		asm.JEq.Imm(asm.R9, 1, "check_class"),
		asm.Mov.Imm(asm.R0, 1),
		asm.Return(),

		asm.FnGetCurrentCgroupId.Call().WithSymbol("check_class"),
		asm.StoreMem(asm.R10, offCgroupID, asm.R9, asm.DWord),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_app_cgroup"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offCgroupID),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "check_comm"),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, "check_comm"),
		asm.Mov.Imm(asm.R9, 0),
		asm.StoreMem(asm.R10, offSubjectKind, asm.R9, asm.Word),
	}
	insns = append(insns, loadDest()...)
	insns = append(insns, asm.Ja.Imm(asm.R0, 0, "app_policy"))

	insns = append(insns,
		asm.Mov.Reg(asm.R1, asm.R10).WithSymbol("check_comm"),
		asm.Add.Imm(asm.R1, offComm),
		asm.Mov.Imm(asm.R2, CommSize),
		asm.FnGetCurrentComm.Call(),
		asm.LoadMapPtr(asm.R1, 0).WithReference("flow_app_comm"),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offComm),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, "check_global"),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, "check_global"),
		asm.Mov.Imm(asm.R9, 1),
		asm.StoreMem(asm.R10, offSubjectKind, asm.R9, asm.Word),
	)
	insns = append(insns, loadDest()...)
	insns = append(insns, asm.Ja.Imm(asm.R0, 0, "app_policy"))

	insns = append(insns, asm.LoadMem(asm.R9, asm.R10, offCgroupID, asm.DWord).WithSymbol("check_global"))
	insns = append(insns, loadDest()...)
	insns = append(insns,
		asm.JGT.Imm(asm.R9, 1, "global_by_cgroup"),
		asm.Mov.Imm(asm.R9, 1),
		asm.StoreMem(asm.R10, offSubjectKind, asm.R9, asm.Word),
		asm.Ja.Imm(asm.R0, 0, "global_ready"),
		asm.Mov.Imm(asm.R9, 0).WithSymbol("global_by_cgroup"),
		asm.StoreMem(asm.R10, offSubjectKind, asm.R9, asm.Word),
	)
	insns = append(insns, asm.Ja.Imm(asm.R0, 0, "global_policy").WithSymbol("global_ready"))
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("app_policy"))
	appMiss := "decision_bypass"
	if opts.Selective {
		appMiss = "trace_check"
	}
	insns = append(insns, checkPolicy("flow_app_policy", "decision_allowed", appMiss)...)
	if opts.Selective {
		insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("trace_check"))
		insns = append(insns, checkPolicy("flow_trace_policy", "decision_bypass", "decision_direct")...)
	}
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("global_policy"))
	insns = append(insns, checkPolicy("flow_policy", "decision_allowed", "decision_missed")...)

	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("decision_allowed"))
	insns = append(insns, incStat(StatAllowed, "subj_allowed", "")...)
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("subj_allowed"))
	insns = append(insns, incSubjectStats(StatAllowed, "allowed")...)
	insns = append(insns,
		asm.Mov.Imm(asm.R0, 1),
		asm.Return(),
	)

	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("decision_missed"))
	insns = append(insns, incStat(StatMissed, "subj_missed", "")...)
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("subj_missed"))
	insns = append(insns, incSubjectStats(StatMissed, "missed")...)
	insns = append(insns,
		asm.Mov.Imm(asm.R0, allowOnMiss).WithSymbol("miss_global_done"),
		asm.Return(),
	)

	if opts.Selective {
		insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("decision_direct"))
		insns = append(insns, incStat(StatDirect, "subj_direct", "")...)
		insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("subj_direct"))
		insns = append(insns, incSubjectStats(StatDirect, "direct")...)
		insns = append(insns,
			asm.Mov.Imm(asm.R0, allowOnDirect),
			asm.Return(),
		)
	}

	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("decision_bypass"))
	insns = append(insns, incStat(StatBypass, "subj_bypass", "")...)
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("subj_bypass"))
	insns = append(insns, incSubjectStats(StatBypass, "bypass")...)
	insns = append(insns, emitBypassEvent("event_done")...)
	if opts.Redirect {
		insns = append(insns,
			asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("event_done"),
			asm.FnGetSocketCookie.Call(),
			asm.JEq.Imm(asm.R0, 0, "rewrite_proxy"),
			asm.StoreMem(asm.R10, offCookieKey, asm.R0, asm.DWord),
			asm.StoreMem(asm.R10, offOrigDstVal, asm.R7, asm.Word),
			asm.StoreMem(asm.R10, offOrigDstVal+4, asm.R8, asm.Word),
			asm.LoadMapPtr(asm.R1, 0).WithReference("flow_orig_dst"),
			asm.Mov.Reg(asm.R2, asm.R10),
			asm.Add.Imm(asm.R2, offCookieKey),
			asm.Mov.Reg(asm.R3, asm.R10),
			asm.Add.Imm(asm.R3, offOrigDstVal),
			asm.Mov.Imm(asm.R4, 0),
			asm.FnMapUpdateElem.Call(),

			asm.Mov.Imm(asm.R9, imm32(ProxyIP4)).WithSymbol("rewrite_proxy"),
			asm.StoreMem(asm.R6, 4, asm.R9, asm.Word),
			asm.Mov.Imm(asm.R9, imm32(ProxyPort)),
			asm.StoreMem(asm.R6, 24, asm.R9, asm.Word),
			asm.Mov.Imm(asm.R0, 1),
			asm.Return(),
		)
	} else {
		insns = append(insns,
			asm.Mov.Imm(asm.R0, allowOnBypass).WithSymbol("event_done"),
			asm.Return(),
		)
	}

	maps := map[string]*ebpf.MapSpec{
		"flow_policy":       PolicyMapSpec(),
		"flow_app_policy":   AppPolicyMapSpec(),
		"flow_app_cgroup":   AppCgroupMapSpec(opts.MaxCgroups),
		"flow_app_comm":     AppCommMapSpec(opts.MaxComm),
		"flow_stats":        StatsMapSpec(),
		"flow_cgroup_stats": CgroupStatsMapSpec(),
		"flow_comm_stats":   CommStatsMapSpec(),
		"flow_events":       EventsMapSpec(),
	}
	if opts.Redirect {
		maps["flow_orig_dst"] = OrigDstMapSpec(opts.MaxOrigDst)
	}
	if opts.Selective {
		maps["flow_trace_policy"] = TracePolicyMapSpec()
	}
	return &ebpf.CollectionSpec{
		Maps: maps,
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
	Bypass  uint64
	Direct  uint64
}

// eventReader abstracts the platform-specific ringbuf reader.
type eventReader interface {
	ReadRaw() ([]byte, error)
	SetDeadline(time.Time)
	Close() error
}

// Guard holds one loaded cgroup/connect4 program and its maps.
type Guard struct {
	prog        *ebpf.Program
	policy      *ebpf.Map
	appPolicy   *ebpf.Map
	tracePolicy *ebpf.Map
	appCgroup   *ebpf.Map
	appComm     *ebpf.Map
	stats       *ebpf.Map
	cgroupStats *ebpf.Map
	commStats   *ebpf.Map
	events      *ebpf.Map
	origDst     *ebpf.Map
	link        link.Link
	reader      eventReader
	numCPU      int
	pinDir      string
}

func Attach(cgroupPath string, enforce bool, allowed []PolicyKey) (*Guard, error) {
	return AttachWithOptions(cgroupPath, Options{Enforce: enforce}, allowed, nil, nil, nil)
}

// AttachWithOptions loads the cgroup-aware guard. appAllowed applies only to
// managed app cgroups, identified by managedCgroups and/or managedComms.
func AttachWithOptions(cgroupPath string, opts Options, allowed, appAllowed []PolicyKey, managedCgroups []uint64, managedComms [][]byte) (*Guard, error) {
	opts = opts.withDefaults()
	spec, err := GuardSpec(opts)
	if err != nil {
		return nil, err
	}
	if opts.Redirect {
		spec.Maps["flow_orig_dst"].Pinning = ebpf.PinNone
	}
	coll, err := ebpf.NewCollection(spec)
	if err != nil {
		return nil, fmt.Errorf("load eBPF guard: %w", err)
	}
	g := &Guard{
		prog:        coll.Programs["flow_guard"],
		policy:      coll.Maps["flow_policy"],
		appPolicy:   coll.Maps["flow_app_policy"],
		tracePolicy: coll.Maps["flow_trace_policy"],
		appCgroup:   coll.Maps["flow_app_cgroup"],
		appComm:     coll.Maps["flow_app_comm"],
		stats:       coll.Maps["flow_stats"],
		cgroupStats: coll.Maps["flow_cgroup_stats"],
		commStats:   coll.Maps["flow_comm_stats"],
		events:      coll.Maps["flow_events"],
		origDst:     coll.Maps["flow_orig_dst"],
	}
	if n, err := ebpf.PossibleCPU(); err == nil && n > 0 {
		g.numCPU = n
	} else {
		g.numCPU = 1
	}
	if g.prog == nil || g.policy == nil || g.appPolicy == nil || g.appCgroup == nil ||
		g.appComm == nil || g.stats == nil || g.cgroupStats == nil || g.commStats == nil || g.events == nil ||
		(opts.Selective && g.tracePolicy == nil) {
		coll.Close()
		return nil, fmt.Errorf("eBPF collection missing guard program or maps")
	}
	value := uint32(1)
	for _, k := range allowed {
		if err := g.policy.Put(k, value); err != nil {
			coll.Close()
			return nil, fmt.Errorf("put policy %+v: %w", k, err)
		}
	}
	for _, k := range appAllowed {
		if err := g.appPolicy.Put(k, value); err != nil {
			coll.Close()
			return nil, fmt.Errorf("put app policy %+v: %w", k, err)
		}
	}
	if err := g.SetManagedCgroups(managedCgroups); err != nil {
		coll.Close()
		return nil, err
	}
	if err := g.SetManagedComms(managedComms); err != nil {
		coll.Close()
		return nil, err
	}
	if err := g.SetTraceTargets(opts.TraceTargets); err != nil {
		coll.Close()
		return nil, err
	}
	reader, err := newEventReader(g.events)
	if err != nil {
		coll.Close()
		return nil, fmt.Errorf("open bypass ringbuf: %w", err)
	}
	g.reader = reader
	l, err := link.AttachCgroup(link.CgroupOptions{
		Path:    cgroupPath,
		Attach:  ebpf.AttachCGroupInet4Connect,
		Program: g.prog,
	})
	if err != nil {
		coll.Close()
		return nil, fmt.Errorf("attach cgroup/connect4 to %s: %w", cgroupPath, err)
	}
	g.link = l
	return g, nil
}

// SetManagedCgroups replaces the set of cgroup IDs subject to the app policy.
func (g *Guard) SetManagedCgroups(ids []uint64) error {
	if g.appCgroup == nil {
		return nil
	}
	existing := map[uint64]bool{}
	iter := g.appCgroup.Iterate()
	var id uint64
	var val uint32
	for iter.Next(&id, &val) {
		existing[id] = true
	}
	want := make(map[uint64]bool, len(ids))
	for _, v := range ids {
		want[v] = true
	}
	for old := range existing {
		if !want[old] {
			_ = g.appCgroup.Delete(old)
		}
	}
	for _, v := range ids {
		if !existing[v] {
			if err := g.appCgroup.Put(v, uint32(1)); err != nil {
				return fmt.Errorf("put managed cgroup %d: %w", v, err)
			}
		}
	}
	return nil
}

// SetManagedComms replaces the set of process comms subject to the app policy.
func (g *Guard) SetManagedComms(comms [][]byte) error {
	if g.appComm == nil {
		return nil
	}
	key := func(b []byte) [CommSize]byte {
		var k [CommSize]byte
		copy(k[:], b)
		return k
	}
	existing := map[[CommSize]byte]bool{}
	iter := g.appComm.Iterate()
	var k [CommSize]byte
	var val uint32
	for iter.Next(&k, &val) {
		existing[k] = true
	}
	want := make(map[[CommSize]byte]bool, len(comms))
	for _, c := range comms {
		want[key(c)] = true
	}
	for old := range existing {
		if !want[old] {
			_ = g.appComm.Delete(old)
		}
	}
	for _, c := range comms {
		kk := key(c)
		if !existing[kk] {
			if err := g.appComm.Put(kk, uint32(1)); err != nil {
				return fmt.Errorf("put managed comm %q: %w", kk, err)
			}
		}
	}
	return nil
}

// SetTraceTargets replaces the set of L4 destinations that must be redirected
// to the pod-local proxy for flow tracing. Everything else from managed app
// containers is allowed to connect directly.
func (g *Guard) SetTraceTargets(keys []PolicyKey) error {
	if g.tracePolicy == nil {
		return nil
	}
	existing := map[PolicyKey]bool{}
	iter := g.tracePolicy.Iterate()
	var k PolicyKey
	var val uint32
	for iter.Next(&k, &val) {
		existing[k] = true
	}
	want := make(map[PolicyKey]bool, len(keys))
	for _, v := range keys {
		want[v] = true
	}
	for old := range existing {
		if !want[old] {
			_ = g.tracePolicy.Delete(old)
		}
	}
	for _, v := range keys {
		if !existing[v] {
			if err := g.tracePolicy.Put(v, uint32(1)); err != nil {
				return fmt.Errorf("put trace target %+v: %w", v, err)
			}
		}
	}
	return nil
}

// ManagedComms returns the process comms currently subject to the app policy.
func (g *Guard) ManagedComms() ([]string, error) {
	if g.appComm == nil {
		return nil, nil
	}
	var out []string
	iter := g.appComm.Iterate()
	var k [CommSize]byte
	var val uint32
	for iter.Next(&k, &val) {
		out = append(out, cstring(k[:]))
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("iterate managed comms: %w", err)
	}
	return out, nil
}

// TraceTargets returns the destinations currently marked for flow tracing.
func (g *Guard) TraceTargets() ([]PolicyKey, error) {
	if g.tracePolicy == nil {
		return nil, nil
	}
	var out []PolicyKey
	iter := g.tracePolicy.Iterate()
	var k PolicyKey
	var val uint32
	for iter.Next(&k, &val) {
		out = append(out, k)
	}
	if err := iter.Err(); err != nil {
		return nil, fmt.Errorf("iterate trace targets: %w", err)
	}
	return out, nil
}

// PinOrigDst pins the original-destination map to a bpffs path so flow-agent
// sidecars can look up socket cookies to resolve transparently redirected calls.
func (g *Guard) PinOrigDst(path string) error {
	if g.origDst == nil {
		return fmt.Errorf("redirect mode is disabled")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return fmt.Errorf("create bpffs directory for %s: %w", path, err)
	}
	_ = os.Remove(path)
	if err := g.origDst.Pin(path); err != nil {
		return fmt.Errorf("pin orig_dst map to %s: %w", path, err)
	}
	g.pinDir = path
	return nil
}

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
	bypass, err := g.readStat(StatBypass)
	if err != nil {
		return Stats{}, err
	}
	direct, err := g.readStat(StatDirect)
	if err != nil {
		return Stats{}, err
	}
	return Stats{Allowed: allowed, Missed: missed, Bypass: bypass, Direct: direct}, nil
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

// SubjectStats returns the deduplicated per-container decision counters,
// preferring cgroup-ID keys and using comm keys for cgroup-namespace hosts.
func (g *Guard) SubjectStats() (map[SubjectKey]uint64, error) {
	out := make(map[SubjectKey]uint64)
	perCPU := make([]uint64, g.numCPU)
	sum := func(vals []uint64) uint64 {
		var t uint64
		for _, v := range vals {
			t += v
		}
		return t
	}
	if g.commStats != nil {
		iter := g.commStats.Iterate()
		var key CommStatKey
		for iter.Next(&key, &perCPU) {
			out[SubjectKey{Comm: cstring(key.Comm[:]), Result: key.Result}] = sum(perCPU)
		}
		if err := iter.Err(); err != nil {
			return nil, fmt.Errorf("iterate eBPF comm stats: %w", err)
		}
	}
	if g.cgroupStats != nil {
		iter := g.cgroupStats.Iterate()
		var key CgroupStatKey
		for iter.Next(&key, &perCPU) {
			// On namespace-remapped hosts cgroup_id is 1 for every container;
			// those counts are represented by comm keys above.
			if key.CgroupID <= 1 {
				continue
			}
			out[SubjectKey{CgroupID: key.CgroupID, Result: key.Result}] = sum(perCPU)
		}
		if err := iter.Err(); err != nil {
			return nil, fmt.Errorf("iterate eBPF cgroup stats: %w", err)
		}
	}
	return out, nil
}

func cstring(b []byte) string {
	if i := strings.IndexByte(string(b), 0); i >= 0 {
		return string(b[:i])
	}
	return string(b)
}

// ReadBypassEvents drains up to max events from the bypass ringbuf.
func (g *Guard) ReadBypassEvents(max int) ([]BypassEvent, error) {
	if g.reader == nil {
		return nil, nil
	}
	var out []BypassEvent
	g.reader.SetDeadline(time.Now())
	for len(out) < max {
		raw, err := g.reader.ReadRaw()
		if errors.Is(err, os.ErrDeadlineExceeded) {
			return out, nil
		}
		if err != nil {
			return out, err
		}
		if len(raw) < EventSize {
			continue
		}
		out = append(out, BypassEvent{
			CgroupID: binary.LittleEndian.Uint64(raw[0:8]),
			IP:       binary.LittleEndian.Uint32(raw[8:12]),
			Port:     binary.LittleEndian.Uint32(raw[12:16]),
			Result:   binary.LittleEndian.Uint32(raw[16:20]),
			Comm:     cstring(raw[20:36]),
		})
	}
	return out, nil
}

func (g *Guard) Close() error {
	if g.reader != nil {
		_ = g.reader.Close()
	}
	if g.pinDir != "" {
		_ = os.Remove(g.pinDir)
	}
	if g.link != nil {
		_ = g.link.Close()
	}
	for _, m := range []*ebpf.Map{g.policy, g.appPolicy, g.tracePolicy, g.appCgroup, g.appComm, g.stats, g.cgroupStats, g.commStats, g.events, g.origDst} {
		if m != nil {
			_ = m.Close()
		}
	}
	if g.prog != nil {
		_ = g.prog.Close()
	}
	return nil
}
