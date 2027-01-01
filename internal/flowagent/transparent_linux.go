// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build linux

package flowagent

import (
	"log"
	"net"
	"sync"
	"time"

	"github.com/cilium/ebpf"
	"golang.org/x/sys/unix"
)

const origDstReloadInterval = 2 * time.Second

func socketCookie(fd int) (uint64, error) {
	return unix.GetsockoptUint64(fd, unix.SOL_SOCKET, unix.SO_COOKIE)
}

// bpfOrigDst reads the pinned original-destination maps published by the
// flow-bpf DaemonSet: IPv4 (8-byte value) and IPv6 (20-byte value). The pinned
// paths are re-opened lazily: flow-bpf may start after this sidecar, or restart
// and pin a fresh map, and either way the cookie lookup must follow the new map.
type bpfOrigDst struct {
	mu        sync.Mutex
	path      string
	path6     string
	m         *ebpf.Map
	m6        *ebpf.Map
	mID       ebpf.MapID
	m6ID      ebpf.MapID
	checkedAt time.Time
}

// openOrigDstLookup prepares a lookup for the bpffs-pinned maps published by
// the node-level flow-bpf DaemonSet when -redirect is enabled. Either map may
// be absent (for example on a single-stack node, or before flow-bpf has
// started); it is picked up on a later lookup.
func openOrigDstLookup(path, path6 string) OrigDstLookup {
	r := &bpfOrigDst{path: path, path6: path6}
	r.mu.Lock()
	r.reload(time.Now())
	r.mu.Unlock()
	return r
}

func (b *bpfOrigDst) reload(now time.Time) {
	if !b.checkedAt.IsZero() && now.Sub(b.checkedAt) < origDstReloadInterval {
		return
	}
	b.checkedAt = now
	b.reloadOne(&b.m, &b.mID, b.path)
	b.reloadOne(&b.m6, &b.m6ID, b.path6)
}

func (b *bpfOrigDst) reloadOne(cur **ebpf.Map, id *ebpf.MapID, path string) {
	if path == "" {
		return
	}
	m, err := ebpf.LoadPinnedMap(path, nil)
	if err != nil {
		return // not pinned yet, or flow-bpf is restarting
	}
	info, err := m.Info()
	if err != nil {
		_ = m.Close()
		return
	}
	newID, ok := info.ID()
	if !ok {
		_ = m.Close()
		return
	}
	if *cur != nil && *id == newID {
		_ = m.Close()
		return
	}
	if *cur != nil {
		_ = (*cur).Close()
		log.Printf("transparent proxy: original-destination map %s was replaced, reloaded", path)
	} else {
		log.Printf("transparent proxy: using original-destination map %s (id %d)", path, newID)
	}
	*cur, *id = m, newID
}

func (b *bpfOrigDst) LookupOrigDst(cookie uint64) (net.IP, uint16, bool) {
	b.mu.Lock()
	b.reload(time.Now())
	m, m6 := b.m, b.m6
	b.mu.Unlock()
	if m != nil {
		var val [8]byte
		if err := m.Lookup(cookie, &val); err == nil {
			return decodeOrigDstValue(val[:])
		}
	}
	if m6 != nil {
		var val [20]byte
		if err := m6.Lookup(cookie, &val); err == nil {
			return decodeOrigDstValue6(val[:])
		}
	}
	return nil, 0, false
}

func (b *bpfOrigDst) Close() error {
	var first error
	if b.m != nil {
		first = b.m.Close()
	}
	if b.m6 != nil {
		if err := b.m6.Close(); first == nil {
			first = err
		}
	}
	return first
}
