// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build linux

package flowbpf

import (
	"time"

	"github.com/cilium/ebpf"
	"github.com/cilium/ebpf/ringbuf"
)

type linuxEventReader struct{ r *ringbuf.Reader }

func (l *linuxEventReader) ReadRaw() ([]byte, error) {
	rec, err := l.r.Read()
	if err != nil {
		return nil, err
	}
	return rec.RawSample, nil
}

func (l *linuxEventReader) SetDeadline(t time.Time) { l.r.SetDeadline(t) }

func (l *linuxEventReader) Close() error { return l.r.Close() }

func newEventReader(m *ebpf.Map) (eventReader, error) {
	r, err := ringbuf.NewReader(m)
	if err != nil {
		return nil, err
	}
	return &linuxEventReader{r: r}, nil
}
