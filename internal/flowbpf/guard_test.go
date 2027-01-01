// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/asm"
)

func TestNetworkPort(t *testing.T) {
	if got := NetworkPort(8080); got != 0x901F {
		t.Fatalf("NetworkPort(8080) = %#x, want 0x901f", got)
	}
	if got := NetworkPort(10000); got != 0x1027 {
		t.Fatalf("NetworkPort(10000) = %#x, want 0x1027", got)
	}
}

func TestIPv4(t *testing.T) {
	cases := map[string]uint32{
		"127.0.0.1": ProxyIP4,
		"10.0.0.5":  0x0500000a,
		"1.2.3.4":   0x04030201,
	}
	for s, want := range cases {
		got, err := IPv4(s)
		if err != nil || got != want {
			t.Fatalf("IPv4(%q) = %#x, %v; want %#x", s, got, err, want)
		}
	}
	if _, err := IPv4("not-an-ip"); err == nil {
		t.Fatal("expected error for invalid IPv4")
	}
}

func guardOptionMatrix() []Options {
	return []Options{
		{Enforce: false, Redirect: false},
		{Enforce: true, Redirect: false},
		{Enforce: false, Redirect: true},
		{Enforce: true, Redirect: true},
		{Enforce: false, Redirect: true, Selective: true},
		{Enforce: true, Redirect: true, Selective: true},
		{Enforce: false, Redirect: false, Selective: true},
	}
}

func TestGuardSpec(t *testing.T) {
	for _, opts := range guardOptionMatrix() {
		spec, err := GuardSpec(opts)
		if err != nil {
			t.Fatalf("GuardSpec(%+v): %v", opts, err)
		}
		wantMaps := map[string]func(*ebpf.MapSpec) bool{
			"flow_policy":     func(m *ebpf.MapSpec) bool { return m.Type == ebpf.Hash && m.KeySize == 8 && m.ValueSize == 4 },
			"flow_app_policy": func(m *ebpf.MapSpec) bool { return m.Type == ebpf.Hash && m.KeySize == 8 && m.ValueSize == 4 },
			"flow_policy6": func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.Hash && m.KeySize == Policy6KeySize && m.ValueSize == 4
			},
			"flow_app_policy6": func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.Hash && m.KeySize == Policy6KeySize && m.ValueSize == 4
			},
			"flow_app_cgroup": func(m *ebpf.MapSpec) bool { return m.Type == ebpf.Hash && m.KeySize == 8 && m.ValueSize == 4 },
			"flow_app_comm":   func(m *ebpf.MapSpec) bool { return m.Type == ebpf.Hash && m.KeySize == CommSize && m.ValueSize == 4 },
			"flow_comm_stats": func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.PerCPUHash && m.KeySize == CommStatKeySize && m.ValueSize == 8
			},
			"flow_events": func(m *ebpf.MapSpec) bool { return m.Type == ebpf.RingBuf && m.MaxEntries >= EventSize },
			"flow_cgroup_stats": func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.PerCPUHash && m.KeySize == CgroupStatKeySize && m.ValueSize == 8
			},
			"flow_stats": func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.PerCPUArray && m.KeySize == 4 && m.ValueSize == 8 && m.MaxEntries == 4
			},
		}
		if opts.Selective {
			wantMaps["flow_trace_policy"] = func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.Hash && m.KeySize == 8 && m.ValueSize == 4 && m.MaxEntries >= 256
			}
			wantMaps["flow_trace_policy6"] = func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.Hash && m.KeySize == Policy6KeySize && m.ValueSize == 4 && m.MaxEntries >= 256
			}
		}
		if opts.Redirect {
			wantMaps["flow_orig_dst"] = func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.Hash && m.KeySize == 8 && m.ValueSize == OrigDstValueSize
			}
			wantMaps["flow_orig_dst6"] = func(m *ebpf.MapSpec) bool {
				return m.Type == ebpf.Hash && m.KeySize == 8 && m.ValueSize == OrigDst6ValueSize
			}
		}
		for name, check := range wantMaps {
			m := spec.Maps[name]
			if m == nil || !check(m) {
				t.Fatalf("unexpected map %s: %+v", name, m)
			}
		}
		if len(spec.Maps) != len(wantMaps) {
			t.Fatalf("map count = %d, want %d", len(spec.Maps), len(wantMaps))
		}

		for _, progName := range []string{"flow_guard", "flow_guard6"} {
			prog := spec.Programs[progName]
			if prog == nil {
				t.Fatalf("missing %s program", progName)
			}
			wantAttach := ebpf.AttachCGroupInet4Connect
			suffix := ""
			if progName == "flow_guard6" {
				wantAttach = ebpf.AttachCGroupInet6Connect
				suffix = "6"
			}
			if prog.Type != ebpf.CGroupSockAddr || prog.AttachType != wantAttach {
				t.Fatalf("%s: unexpected program type/attach: %v/%v", progName, prog.Type, prog.AttachType)
			}
			if prog.License != "Apache-2.0" {
				t.Fatalf("%s: unexpected license: %q", progName, prog.License)
			}
			symbols, err := prog.Instructions.SymbolOffsets()
			if err != nil {
				t.Fatalf("SymbolOffsets(%+v, %s): %v", opts, progName, err)
			}
			for ref := range prog.Instructions.ReferenceOffsets() {
				if _, isMap := spec.Maps[ref]; isMap {
					continue
				}
				if _, ok := symbols[ref]; !ok {
					t.Fatalf("GuardSpec(%+v, %s): unresolved jump label %q", opts, progName, ref)
				}
			}
			refs := prog.Instructions.ReferenceOffsets()
			if opts.Selective {
				if len(refs["flow_trace_policy"+suffix]) == 0 {
					t.Fatalf("%s: missing flow_trace_policy%s reference in selective mode", progName, suffix)
				}
				if _, ok := symbols["decision_direct"]; !ok {
					t.Fatalf("%s: missing decision_direct label in selective mode", progName)
				}
			}
			for _, name := range []string{
				"flow_policy" + suffix, "flow_app_policy" + suffix, "flow_app_cgroup", "flow_app_comm",
				"flow_stats", "flow_cgroup_stats", "flow_comm_stats", "flow_events",
			} {
				if len(refs[name]) == 0 {
					t.Fatalf("%s: missing map reference to %s", progName, name)
				}
			}
			if opts.Redirect && len(refs["flow_orig_dst"+suffix]) == 0 {
				t.Fatalf("%s: missing flow_orig_dst%s reference in redirect mode", progName, suffix)
			}
			labels := make(map[string]int64)
			for _, ins := range prog.Instructions {
				if sym := ins.Symbol(); sym != "" {
					labels[sym] = ins.Constant
				}
			}
			wantMiss := int64(1)
			if opts.Enforce {
				wantMiss = 0
			}
			if labels["miss_global_done"] != wantMiss {
				t.Fatalf("%s: allowOnMiss = %d, want %d", progName, labels["miss_global_done"], wantMiss)
			}
			if !opts.Redirect {
				wantBypass := int64(1)
				if opts.Enforce {
					wantBypass = 0
				}
				if labels["event_done"] != wantBypass {
					t.Fatalf("%s: allowOnBypass = %d, want %d", progName, labels["event_done"], wantBypass)
				}
			} else {
				wantProxy := uint32(ProxyIP4)
				if progName == "flow_guard6" {
					wantProxy = ProxyIP6Last
				}
				if uint32(labels["rewrite_proxy"]) != wantProxy {
					t.Fatalf("%s: redirect proxy = %#x, want %#x", progName, labels["rewrite_proxy"], wantProxy)
				}
				if _, ok := labels["event_done"]; !ok {
					t.Fatalf("%s: missing event_done label in redirect mode", progName)
				}
			}
		}
	}
}

// TestGuardSpecReachable verifies that every real BPF instruction is reachable
// from entry, catching control-flow mistakes that the kernel verifier rejects
// with "unreachable insn" before they ever reach a node.
func TestGuardSpecReachable(t *testing.T) {
	for _, opts := range guardOptionMatrix() {
		spec, err := GuardSpec(opts)
		if err != nil {
			t.Fatalf("GuardSpec(%+v): %v", opts, err)
		}
		for _, progName := range []string{"flow_guard", "flow_guard6"} {
			insns := spec.Programs[progName].Instructions
			syms, err := insns.SymbolOffsets()
			if err != nil {
				t.Fatalf("SymbolOffsets(%+v): %v", opts, err)
			}
			raw := make([]int, len(insns)+1)
			total := 0
			for i, ins := range insns {
				raw[i] = total
				total += int(ins.Size() / 8)
			}
			raw[len(insns)] = total
			seen := map[int]bool{0: true}
			queue := []int{0}
			for len(queue) > 0 {
				idx := queue[0]
				queue = queue[1:]
				ai := -1
				for i := range insns {
					if raw[i] == idx {
						ai = i
						break
					}
				}
				if ai < 0 {
					continue
				}
				ins := insns[ai]
				next := raw[ai+1]
				add := func(target int) {
					if target >= 0 && target < total && !seen[target] {
						seen[target] = true
						queue = append(queue, target)
					}
				}
				if ins.OpCode.Class().IsJump() {
					switch ins.OpCode.JumpOp() {
					case asm.Exit:
						continue
					case asm.Call:
						add(next)
						continue
					case asm.Ja:
					default:
						add(next)
					}
					if ref := ins.Reference(); ref != "" {
						if off, ok := syms[ref]; ok {
							add(raw[off])
						}
					} else {
						add(next + int(ins.Offset))
					}
				} else {
					add(next)
				}
			}
			for i := 0; i < total; i++ {
				if seen[i] {
					continue
				}
				// LoadMapPtr expands to two raw instructions; the second is a
				// pseudo-instruction filler and is never a branch target.
				isFiller := false
				for j, ins := range insns {
					if raw[j] == i-1 && ins.Size()/8 == 2 {
						isFiller = true
						break
					}
				}
				if !isFiller {
					t.Fatalf("GuardSpec(%+v, %s): unreachable BPF instruction at raw index %d", opts, progName, i)
				}
			}
		}
	}
}

func TestCgroupResolver(t *testing.T) {
	const podUID = "87494d2d-e6a1-4571-9a49-975dc92dd500"
	appID := "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	sidecarID := "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	root := t.TempDir()
	leaf := filepath.Join(root, "kubepods", "burstable", "pod"+podUID)
	if err := os.MkdirAll(filepath.Join(leaf, appID), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(leaf, sidecarID), 0o755); err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/pods" {
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{
			"items": []map[string]any{{
				"metadata": map[string]any{"uid": podUID, "namespace": "default", "name": "listen-service"},
				"spec": map[string]any{"containers": []map[string]any{
					{"name": "app", "image": "sigilflow:1.5.0", "command": []string{"/listen"}},
					{"name": "flow-agent", "image": "sigilflow:1.5.0", "command": []string{"/flow-agent"}},
				}},
				"status": map[string]any{"containerStatuses": []map[string]any{
					{"name": "app", "containerID": "containerd://" + appID},
					{"name": "flow-agent", "containerID": "containerd://" + sidecarID},
				}},
			}},
		})
	}))
	defer srv.Close()

	resolver, err := NewCgroupResolver(root, false)
	if err != nil {
		t.Fatal(err)
	}
	resolver.SetAPI(srv.URL, "test-token", srv.Client())
	if err := resolver.Refresh(); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	appIno, _ := inodeOf(filepath.Join(leaf, appID))
	sidecarIno, _ := inodeOf(filepath.Join(leaf, sidecarID))
	info, ok := resolver.Lookup(appIno)
	if !ok || info.Namespace != "default" || info.Pod != "listen-service" || info.Container != "app" || !info.HasSidecar || info.IsSidecar {
		t.Fatalf("app cgroup = %+v, ok=%v", info, ok)
	}
	sidecar, ok := resolver.Lookup(sidecarIno)
	if !ok || !sidecar.IsSidecar {
		t.Fatalf("sidecar cgroup = %+v, ok=%v", sidecar, ok)
	}
	ids := resolver.ManagedCgroupIDs()
	if len(ids) != 1 || ids[0] != appIno {
		t.Fatalf("managed cgroups = %v, want [%d]", ids, appIno)
	}
	if got := info.Label(); got != "default/listen-service/app" {
		t.Fatalf("Label = %q", got)
	}
	if resolver.LastRefresh().IsZero() {
		t.Fatal("LastRefresh should be set")
	}
	comms := resolver.ManagedComms()
	if len(comms) != 1 || string(comms[0]) != "listen" {
		t.Fatalf("managed comms = %q, want [listen]", comms)
	}
	if cinfo, ok := resolver.LookupByComm("listen"); !ok || cinfo.Pod != "listen-service" || cinfo.Container != "app" {
		t.Fatalf("LookupByComm(listen) = %+v, ok=%v", cinfo, ok)
	}
}
