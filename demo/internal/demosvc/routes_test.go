// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"testing"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

func TestDirectRoutesApply(t *testing.T) {
	r := newDirectRoutes()
	if _, ok := r.Resolve("info"); ok {
		t.Fatal("empty route table resolved a tag")
	}
	entry := &configcenter.Entry{Data: []byte(`[
		{"tag":"info","enabled":true,"targets":[{"service":"info-service.default.svc.cluster.local","port":8080,"rewrite":"/processInfo","weight":100}]},
		{"tag":"disabled","enabled":false,"targets":[{"service":"other","port":8080}]},
		{"tag":"timer-request","enabled":true,"targets":[{"service":"flow-engine.default.svc.cluster.local","port":80,"rewrite":"/api/v1/timers/request"}]}
	]`)}
	if err := r.apply(entry); err != nil {
		t.Fatalf("apply: %v", err)
	}
	cases := map[string]string{
		"info":          "http://info-service.default.svc.cluster.local:8080/processInfo",
		"timer-request": "http://flow-engine.default.svc.cluster.local:80/api/v1/timers/request",
	}
	for tag, want := range cases {
		got, ok := r.Resolve(tag)
		if !ok || got != want {
			t.Fatalf("Resolve(%q) = %q, %v; want %q", tag, got, ok, want)
		}
	}
	if _, ok := r.Resolve("disabled"); ok {
		t.Fatal("disabled route resolved")
	}
	if err := r.apply(nil); err != nil {
		t.Fatalf("apply(nil): %v", err)
	}
	if _, ok := r.Resolve("info"); ok {
		t.Fatal("route table not cleared on nil entry")
	}
	if err := r.apply(&configcenter.Entry{Data: []byte(`not json`)}); err == nil {
		t.Fatal("expected parse error")
	}
}
