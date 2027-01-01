// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build !linux

package flowbpf

import (
	"hash/fnv"
	"os"
)

// On non-Linux hosts there are no real cgroup inodes; a stable hash of the path
// keeps the resolver logic testable everywhere.
func inodeOf(path string) (uint64, error) {
	if _, err := os.Stat(path); err != nil {
		return 0, err
	}
	h := fnv.New64a()
	_, _ = h.Write([]byte(path))
	return h.Sum64(), nil
}
