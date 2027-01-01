// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"strings"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/flowbpf"
)

func TestParsePorts(t *testing.T) {
	got, err := parsePorts("53, 10000, 10.0.0.5:8080, 127.0.0.1:10000")
	if err != nil {
		t.Fatalf("parsePorts: %v", err)
	}
	want := []flowbpf.PolicyKey{
		{Port: flowbpf.NetworkPort(53)},
		{Port: flowbpf.NetworkPort(10000)},
		{IP: 0x0500000a, Port: flowbpf.NetworkPort(8080)},
		{IP: flowbpf.ProxyIP4, Port: flowbpf.ProxyPort},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d keys, want %d", len(got), want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("key %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if _, err := parsePorts("bad"); err == nil {
		t.Fatal("expected error for malformed port")
	}
	if _, err := parsePorts("999.0.0.1:80"); err == nil {
		t.Fatal("expected error for malformed IPv4")
	}
}

func TestRenderPrometheus(t *testing.T) {
	stats := flowbpf.Stats{Allowed: 12, Missed: 3, Bypass: 2, Direct: 7}
	subjects := map[flowbpf.SubjectKey]uint64{
		{Comm: "listen", Result: flowbpf.StatAllowed}: 10,
		{Comm: "listen", Result: flowbpf.StatBypass}:  2,
		{CgroupID: 99, Result: flowbpf.StatMissed}:    3,
	}
	got := renderPrometheus(stats, subjects, nil)
	for _, want := range []string{
		"sigilflow_bpf_connects_total{result=\"allowed\"} 12\n",
		"sigilflow_bpf_connects_total{result=\"missed\"} 3\n",
		"sigilflow_bpf_connects_total{result=\"bypass\"} 2\n",
		"sigilflow_bpf_connects_total{result=\"direct\"} 7\n",
		"sigilflow_bpf_pod_connects_total{namespace=\"unknown\",pod=\"unknown\",container=\"\",result=\"allowed\",comm=\"listen\"} 10\n",
		"sigilflow_bpf_pod_connects_total{namespace=\"unknown\",pod=\"unknown\",container=\"\",result=\"bypass\",comm=\"listen\"} 2\n",
		"sigilflow_bpf_pod_connects_total{namespace=\"unknown\",pod=\"unknown\",container=\"\",result=\"missed\",cgroup_id=\"99\"} 3\n",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("renderPrometheus missing %q in:\n%s", want, got)
		}
	}
}

func TestFormatDest(t *testing.T) {
	if got := formatDestIP(flowbpf.ProxyIP4); got != "127.0.0.1" {
		t.Fatalf("formatDestIP = %q", got)
	}
	if got := formatDestPort(flowbpf.NetworkPort(8080)); got != 8080 {
		t.Fatalf("formatDestPort = %d", got)
	}
}

func TestParseStaticTraceTargets(t *testing.T) {
	got, err := parseStaticTraceTargets("10.1.2.3:8080, [fd00:10:244::5]:18080, [::1]:10000, 10.1.2.3:8080")
	if err != nil {
		t.Fatalf("parseStaticTraceTargets: %v", err)
	}
	if got.empty() {
		t.Fatal("expected targets")
	}
	if len(got.v4) != 1 || len(got.v6) != 2 {
		t.Fatalf("V4=%+v V6=%+v, want 1 and 2", got.v4, got.v6)
	}
	v4, _ := flowbpf.IPv4("10.1.2.3")
	if got.v4[0] != (flowbpf.PolicyKey{IP: v4, Port: flowbpf.NetworkPort(8080)}) {
		t.Fatalf("V4 target = %+v", got.v4[0])
	}
	v6a, _ := flowbpf.IPv6("fd00:10:244::5")
	for _, k := range got.v6 {
		if k.IP6 == v6a && k.Port != flowbpf.NetworkPort(18080) {
			t.Fatalf("IPv6 target port = %d", k.Port)
		}
	}
	for _, bad := range []string{"fd00::1:8080", "[fd00::1]:notaport", "[not-an-ip]:80", "10.1.2.3:0"} {
		if _, err := parseStaticTraceTargets(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
	merged := mergeStaticTargets(flowbpf.TraceDestinations{
		V4: []flowbpf.PolicyKey{{IP: v4, Port: flowbpf.NetworkPort(8080)}},
		V6: []flowbpf.PolicyKey6{{IP6: v6a, Port: flowbpf.NetworkPort(18080)}},
	}, got)
	if len(merged.V4) != 1 || len(merged.V6) != 2 {
		t.Fatalf("mergeStaticTargets duplicated entries: %+v", merged)
	}
}

func TestRenderChurnMetrics(t *testing.T) {
	if got := renderChurnMetrics(nil, nil); got != "" {
		t.Fatalf("expected empty output without resolvers, got %q", got)
	}
	kube, err := flowbpf.NewKubeServiceResolver(false)
	if err != nil {
		t.Fatalf("NewKubeServiceResolver: %v", err)
	}
	kube.Invalidate()
	got := renderChurnMetrics(nil, kube)
	for _, want := range []string{
		"sigilflow_bpf_kube_watch_events_total 0\n",
		"# TYPE sigilflow_bpf_kube_watch_events_total counter\n",
		"sigilflow_bpf_kube_snapshot_age_seconds ",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("renderChurnMetrics missing %q in:\n%s", want, got)
		}
	}
}
