// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build linux

package flowagent

import (
	"log"
	"net"

	"github.com/cilium/ebpf"
	"golang.org/x/sys/unix"
)

func socketCookie(fd int) (uint64, error) {
	return unix.GetsockoptUint64(fd, unix.SOL_SOCKET, unix.SO_COOKIE)
}

type bpfOrigDst struct{ m *ebpf.Map }

// openOrigDstLookup opens the bpffs-pinned original-destination map published
// by the node-level flow-bpf DaemonSet when -redirect is enabled.
func openOrigDstLookup(path string) OrigDstLookup {
	if path == "" {
		return nil
	}
	m, err := ebpf.LoadPinnedMap(path, nil)
	if err != nil {
		log.Printf("transparent proxy: original-destination map %s unavailable: %v", path, err)
		return nil
	}
	log.Printf("transparent proxy: using original-destination map %s", path)
	return &bpfOrigDst{m: m}
}

func (b *bpfOrigDst) LookupOrigDst(cookie uint64) (net.IP, uint16, bool) {
	var val [8]byte
	if err := b.m.Lookup(cookie, &val); err != nil {
		return nil, 0, false
	}
	return decodeOrigDstValue(val[:])
}

func (b *bpfOrigDst) Close() error { return b.m.Close() }
