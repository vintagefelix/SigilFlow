// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package main

import (
	"testing"

	"github.com/vintagefelix/sigilflow/internal/flowbpf"
)

func TestParsePorts(t *testing.T) {
	got, err := parsePorts("53, 10000, 10.0.0.5:8080")
	if err != nil {
		t.Fatalf("parsePorts: %v", err)
	}
	want := []flowbpf.PolicyKey{
		{Port: flowbpf.NetworkPort(53)},
		{Port: flowbpf.NetworkPort(10000)},
		{IP: 0x0a000005, Port: flowbpf.NetworkPort(8080)},
	}
	if len(got) != len(want) {
		t.Fatalf("got %d keys, want %d", len(got), len(want))
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("key %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if _, err := parsePorts("bad"); err == nil {
		t.Fatal("expected error for malformed port")
	}
}

func TestRenderPrometheus(t *testing.T) {
	got := renderPrometheus(flowbpf.Stats{Allowed: 12, Missed: 3})
	want := "# HELP sigilflow_bpf_connects_total TCP connect() decisions by the cgroup/connect4 guard.\n" +
		"# TYPE sigilflow_bpf_connects_total counter\n" +
		"sigilflow_bpf_connects_total{result=\"allowed\"} 12\n" +
		"sigilflow_bpf_connects_total{result=\"missed\"} 3\n"
	if got != want {
		t.Fatalf("renderPrometheus =\n%s\nwant\n%s", got, want)
	}
}
