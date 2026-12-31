// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package main

import "testing"

func TestParseFlowBranches(t *testing.T) {
	got, err := parseFlowBranches("info:el-info-final,el-dist-final; order:ord-info-final,ord-dist-final")
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if len(got) != 2 || len(got["info"]) != 2 || len(got["order"]) != 2 {
		t.Fatalf("unexpected map: %+v", got)
	}
	if got["info"][0] != "el-info-final" || got["order"][1] != "ord-dist-final" {
		t.Fatalf("unexpected branches: %+v", got)
	}
	if _, err := parseFlowBranches("bad-entry"); err == nil {
		t.Fatal("invalid entry accepted")
	}
}
