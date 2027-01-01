// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build !linux

package flowbpf

import "github.com/cilium/ebpf"

func newEventReader(*ebpf.Map) (eventReader, error) { return nil, nil }
