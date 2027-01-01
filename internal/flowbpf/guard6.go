// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import "github.com/cilium/ebpf/asm"

// loadDest6 copies bpf_sock_addr.user_ip6 (offset 8, 4 words) into the stack
// slot used for IPv6 policy keys, events and the original-destination map.
// R8 holds user_port and R7 is zeroed: there is no IPv4 part in connect6.
func loadDest6() asm.Instructions {
	return asm.Instructions{
		asm.LoadMem(asm.R9, asm.R6, 8, asm.DWord), // user_ip6[0..1]
		asm.StoreMem(asm.R10, offIP6, asm.R9, asm.DWord),
		asm.LoadMem(asm.R9, asm.R6, 16, asm.DWord), // user_ip6[2..3]
		asm.StoreMem(asm.R10, offIP6+8, asm.R9, asm.DWord),
		asm.LoadMem(asm.R8, asm.R6, 24, asm.Word), // user_port
		asm.Mov.Imm(asm.R7, 0),
	}
}

// checkPolicy6 emits exact-then-wildcard lookups against a 20-byte IPv6
// policy map. The wildcard key has an all-zero ip6 and the real port.
func checkPolicy6(mapName, hitLabel, missLabel string) asm.Instructions {
	wild := "wildcard_" + mapName
	return asm.Instructions{
		asm.LoadMem(asm.R9, asm.R10, offIP6, asm.DWord),
		asm.StoreMem(asm.R10, offPolicy6Exact, asm.R9, asm.DWord),
		asm.LoadMem(asm.R9, asm.R10, offIP6+8, asm.DWord),
		asm.StoreMem(asm.R10, offPolicy6Exact+8, asm.R9, asm.DWord),
		asm.StoreMem(asm.R10, offPolicy6Exact+16, asm.R8, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(mapName),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offPolicy6Exact),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, wild),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, wild),
		asm.Ja.Imm(asm.R0, 0, hitLabel),

		asm.Mov.Imm(asm.R9, 0).WithSymbol(wild),
		asm.StoreMem(asm.R10, offPolicy6Wild, asm.R9, asm.DWord),
		asm.StoreMem(asm.R10, offPolicy6Wild+8, asm.R9, asm.DWord),
		asm.StoreMem(asm.R10, offPolicy6Wild+16, asm.R8, asm.Word),
		asm.LoadMapPtr(asm.R1, 0).WithReference(mapName),
		asm.Mov.Reg(asm.R2, asm.R10),
		asm.Add.Imm(asm.R2, offPolicy6Wild),
		asm.FnMapLookupElem.Call(),
		asm.JEq.Imm(asm.R0, 0, missLabel),
		asm.LoadMem(asm.R0, asm.R0, 0, asm.Word),
		asm.JEq.Imm(asm.R0, 0, missLabel),
		asm.Ja.Imm(asm.R0, 0, hitLabel),
	}
}

// storeOrigDst6 builds the 20-byte {ip6[16], port} value for the pinned
// socket-cookie original-destination map used by cgroup/connect6.
func storeOrigDst6() asm.Instructions {
	return asm.Instructions{
		asm.LoadMem(asm.R9, asm.R10, offIP6, asm.DWord),
		asm.StoreMem(asm.R10, offOrigDstVal6, asm.R9, asm.DWord),
		asm.LoadMem(asm.R9, asm.R10, offIP6+8, asm.DWord),
		asm.StoreMem(asm.R10, offOrigDstVal6+8, asm.R9, asm.DWord),
		asm.StoreMem(asm.R10, offOrigDstVal6+16, asm.R8, asm.Word),
	}
}

// guard6Instructions builds the cgroup/connect6 companion program. It mirrors
// the connect4 decision tree (managed-app classification, allowlist, selective
// trace set, per-subject stats, bypass events, transparent redirect) but uses
// 20-byte IPv6 policy keys and rewrites user_ip6 to the local proxy.
func guard6Instructions(opts Options) asm.Instructions {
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
	insns = append(insns, loadDest6()...)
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
	insns = append(insns, loadDest6()...)
	insns = append(insns, asm.Ja.Imm(asm.R0, 0, "app_policy"))

	insns = append(insns, asm.LoadMem(asm.R9, asm.R10, offCgroupID, asm.DWord).WithSymbol("check_global"))
	insns = append(insns, loadDest6()...)
	insns = append(insns,
		asm.JGT.Imm(asm.R9, 1, "global_by_cgroup"),
		asm.Mov.Imm(asm.R9, 1),
		asm.StoreMem(asm.R10, offSubjectKind, asm.R9, asm.Word),
		asm.Ja.Imm(asm.R0, 0, "global_ready"),
		asm.Mov.Imm(asm.R9, 0).WithSymbol("global_by_cgroup"),
		asm.StoreMem(asm.R10, offSubjectKind, asm.R9, asm.Word),
	)
	insns = append(insns, asm.Ja.Imm(asm.R0, 0, "global_policy").WithSymbol("global_ready"))
	appMiss := "decision_bypass"
	if opts.Selective {
		appMiss = "trace_check"
	}
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("app_policy"))
	insns = append(insns, checkPolicy6("flow_app_policy6", "decision_allowed", appMiss)...)
	if opts.Selective {
		insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("trace_check"))
		insns = append(insns, checkPolicy6("flow_trace_policy6", "decision_bypass", "decision_direct")...)
	}
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("global_policy"))
	insns = append(insns, checkPolicy6("flow_policy6", "decision_allowed", "decision_missed")...)

	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("decision_allowed"))
	insns = append(insns, incStat(StatAllowed, "subj_allowed", "")...)
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("subj_allowed"))
	insns = append(insns, incSubjectStats(StatAllowed, "allowed")...)
	insns = append(insns, asm.Mov.Imm(asm.R0, 1), asm.Return())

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
		insns = append(insns, asm.Mov.Imm(asm.R0, allowOnDirect), asm.Return())
	}

	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("decision_bypass"))
	insns = append(insns, incStat(StatBypass, "subj_bypass", "")...)
	insns = append(insns, asm.Mov.Imm(asm.R0, 0).WithSymbol("subj_bypass"))
	insns = append(insns, incSubjectStats(StatBypass, "bypass")...)
	insns = append(insns, emitBypassEvent("event_done", Family6, true)...)
	if opts.Redirect {
		insns = append(insns,
			asm.Mov.Reg(asm.R1, asm.R6).WithSymbol("event_done"),
			asm.FnGetSocketCookie.Call(),
			asm.JEq.Imm(asm.R0, 0, "rewrite_proxy"),
			asm.StoreMem(asm.R10, offCookieKey, asm.R0, asm.DWord),
		)
		insns = append(insns, storeOrigDst6()...)
		insns = append(insns,
			asm.LoadMapPtr(asm.R1, 0).WithReference("flow_orig_dst6"),
			asm.Mov.Reg(asm.R2, asm.R10),
			asm.Add.Imm(asm.R2, offCookieKey),
			asm.Mov.Reg(asm.R3, asm.R10),
			asm.Add.Imm(asm.R3, offOrigDstVal6),
			asm.Mov.Imm(asm.R4, 0),
			asm.FnMapUpdateElem.Call(),
		)
		insns = append(insns,
			// Point the redirected IPv6 connect at [::1]:10000. Go's
			// net.Listen("tcp", ":10000") is dual-stack, so this reaches the
			// same flow-agent listener used by the IPv4 redirect.
			asm.Mov.Imm(asm.R9, 0),
			asm.StoreMem(asm.R6, 8, asm.R9, asm.DWord),  // user_ip6[0..1]
			asm.StoreMem(asm.R6, 16, asm.R9, asm.DWord), // user_ip6[2..3]
			asm.Mov.Imm(asm.R9, imm32(ProxyIP6Last)).WithSymbol("rewrite_proxy"),
			asm.StoreMem(asm.R6, 20, asm.R9, asm.Word),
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
	return insns
}
