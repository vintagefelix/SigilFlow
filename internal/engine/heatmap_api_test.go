// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"testing"
)

func TestDeclaredCatalogTags(t *testing.T) {
	raw := []byte(`{"tags":[{"id":"tag-1","name":"alpha"},{"id":"tag-2","name":"beta"}],"_flows":[{"graph":{"edges":[{"tagId":"tag-1"},{"tagId":"tag-2"},{"tagId":"tag-3"}]}}]}`)
	got := declaredCatalogTags(raw)
	if len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
		t.Fatalf("declared tags = %v", got)
	}
	if len(declaredCatalogTags(nil)) != 0 {
		t.Fatal("nil catalog should have no declared tags")
	}
}

func TestActiveRouteTags(t *testing.T) {
	raw := []byte(`[{"tag":"alpha","targets":[{"service":"s"}]},{"tag":"beta","enabled":false,"targets":[{"service":"s"}]},{"tag":"gamma","targets":[]}]`)
	got := activeRouteTags(raw)
	if len(got) != 1 || got[0] != "alpha" {
		t.Fatalf("active route tags = %v", got)
	}
}
