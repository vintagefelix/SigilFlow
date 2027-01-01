// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build integration_bpf && linux

package flowbpf

import (
	"testing"
)

// TestAttachOnNode is an integration check intended to be executed inside the
// privileged flow-bpf container on a Linux node:
//
//	GOOS=linux GOARCH=amd64 go test -tags integration_bpf -c ./internal/flowbpf -o /tmp/flowbpf.test
//	kubectl cp /tmp/flowbpf.test default/flow-bpf-XXXX:/tmp/flowbpf.test
//	kubectl exec default/flow-bpf-XXXX -- /tmp/flowbpf.test -test.run TestAttachOnNode -test.v
func TestAttachOnNode(t *testing.T) {
	global := []PolicyKey{{Port: NetworkPort(53)}, {Port: NetworkPort(8080)}, {Port: NetworkPort(10000)}}
	app := []PolicyKey{{Port: NetworkPort(53)}, {IP: ProxyIP4, Port: ProxyPort}}
	for _, opts := range []Options{
		{Enforce: false, Redirect: false},
		{Enforce: true, Redirect: false},
		{Enforce: false, Redirect: true},
	} {
		g, err := AttachWithOptions("/sys/fs/cgroup/kubepods", opts, global, app, nil, nil)
		if err != nil {
			t.Fatalf("AttachWithOptions(%+v): %v", opts, err)
		}
		stats, err := g.Stats()
		if err != nil {
			g.Close()
			t.Fatalf("Stats(%+v): %v", opts, err)
		}
		if _, err := g.SubjectStats(); err != nil {
			g.Close()
			t.Fatalf("SubjectStats(%+v): %v", opts, err)
		}
		t.Logf("opts=%+v stats=%+v", opts, stats)
		if err := g.Close(); err != nil {
			t.Fatal(err)
		}
	}
}
