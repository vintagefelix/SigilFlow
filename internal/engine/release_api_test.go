// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

const testCatalogV1 = `{"version":2,"graphVersion":5,"tags":[{"id":"t1","name":"alpha"},{"id":"t2","name":"beta"}],"services":[{"id":"s1","name":"A","address":"a","port":8080,"interfaces":[{"id":"i1","name":"/a","path":"/a","method":"POST"}]}],"_flows":[{"id":"flow-default","graph":{"nodes":[{"id":"n1","type":"service","serviceId":"s1"},{"id":"n2","type":"service","serviceId":"s1"}],"edges":[{"id":"e1","from":"n1","to":"n2","tagId":"t1","interfaceId":"i1"}]}}]}`
const testRoutesV1 = `[{"tag":"alpha","targets":[{"service":"a","port":8080,"rewrite":"/a","weight":100}],"timeout_ms":15000,"retries":0}]`
const testRoutesV2 = `[{"tag":"alpha","targets":[{"service":"b","port":8080,"rewrite":"/a","weight":100}],"timeout_ms":15000,"retries":0}]`

func TestCanaryRoutes(t *testing.T) {
	routes, changed, err := canaryRoutes([]byte(testRoutesV1), []byte(testRoutesV2), 20)
	if err != nil {
		t.Fatal(err)
	}
	if len(changed) != 1 || changed[0] != "alpha" || len(routes) != 1 || len(routes[0].Targets) != 2 {
		t.Fatalf("canary result = %v, changed=%v", routes, changed)
	}
	w1, _ := toInt(routes[0].Targets[0]["weight"])
	w2, _ := toInt(routes[0].Targets[1]["weight"])
	if w1+w2 != 100 || w2 < 20 {
		t.Fatalf("unexpected split weights: %d/%d", w1, w2)
	}
	if _, _, err := canaryRoutes([]byte(testRoutesV1), []byte(testRoutesV1), 20); err == nil {
		t.Fatal("identical routes should not produce a canary")
	}
}

func TestShadowValidate(t *testing.T) {
	v := shadowValidate([]byte(testCatalogV1), []byte(testRoutesV1))
	if !v.Valid || v.Flows != 1 || v.Edges != 1 || v.Tags != 2 || v.Routes != 1 || len(v.Errors) != 0 {
		t.Fatalf("expected valid shadow release: %+v", v)
	}
	if len(v.Warnings) == 0 || !strings.Contains(strings.Join(v.Warnings, ";"), "beta") {
		t.Fatalf("expected warning for unrouted tag beta: %+v", v.Warnings)
	}
	broken := strings.Replace(testCatalogV1, `"tagId":"t1"`, `"tagId":"missing"`, 1)
	v = shadowValidate([]byte(broken), []byte(testRoutesV1))
	if v.Valid || len(v.Errors) == 0 {
		t.Fatalf("broken tag reference should fail validation: %+v", v)
	}
}

func TestComputeReleaseDiff(t *testing.T) {
	from := &pgstore.CatalogRevision{RevisionID: 1, CatalogVersion: 2, Catalog: json.RawMessage(testCatalogV1), Routes: json.RawMessage(testRoutesV1)}
	to := &pgstore.CatalogRevision{RevisionID: 2, CatalogVersion: 3, Catalog: json.RawMessage(testCatalogV1), Routes: json.RawMessage(testRoutesV2)}
	d, err := computeReleaseDiff(from, to)
	if err != nil {
		t.Fatal(err)
	}
	if len(d.ChangedRoutes) != 1 || d.ChangedRoutes[0] != "alpha" {
		t.Fatalf("expected changed route alpha: %+v", d)
	}
	if len(d.ChangedFlows) != 0 || len(d.AddedFlows) != 0 {
		t.Fatalf("unexpected flow diff: %+v", d)
	}
}
