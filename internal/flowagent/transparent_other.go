// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
//go:build !linux

package flowagent

import "fmt"

func socketCookie(int) (uint64, error) { return 0, fmt.Errorf("SO_COOKIE requires Linux") }

func openOrigDstLookup(string, string) OrigDstLookup { return nil }
