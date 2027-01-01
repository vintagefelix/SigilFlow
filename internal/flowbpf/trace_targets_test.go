// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowbpf

import (
	"context"
	"net"
	"testing"
)

func TestParseTraceServices(t *testing.T) {
	data := []byte(`[
	  {"tag":"info","enabled":true,"targets":[{"service":"info-service.default.svc.cluster.local","port":8080,"weight":100,"rewrite":"/processInfo"}]},
	  {"tag":"dup","enabled":true,"targets":[{"service":"info-service.default.svc.cluster.local","port":8080}]},
	  {"tag":"fusion-info","enabled":true,"targets":[{"service":"fusion-service:8080","port":0},{"service":"branch-service","port":8080}]},
	  {"tag":"off","enabled":false,"targets":[{"service":"should-not-appear","port":1234}]}
	]`)
	got, err := ParseTraceServices(data)
	if err != nil {
		t.Fatalf("ParseTraceServices: %v", err)
	}
	want := []TraceService{
		{Service: "branch-service", Port: 8080},
		{Service: "fusion-service:8080", Port: 80},
		{Service: "info-service.default.svc.cluster.local", Port: 8080},
	}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("service %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	if _, err := ParseTraceServices([]byte(`{"not":"an array"}`)); err == nil {
		t.Fatal("expected error for non-array route config")
	}
	if got, err := ParseTraceServices(nil); err != nil || len(got) != 0 {
		t.Fatalf("empty config = %v, %v", got, err)
	}
}

func TestTraceResolverTargets(t *testing.T) {
	r := &TraceResolver{lookup: defaultLookupIP, cache: map[string][]ServiceTarget{}}
	r.lookup = func(_ context.Context, host string) ([]net.IP, error) {
		switch host {
		case "info-service":
			return []net.IP{net.ParseIP("10.107.206.135")}, nil
		case "fusion-service":
			return []net.IP{net.ParseIP("10.109.193.125")}, nil
		default:
			return nil, &net.DNSError{Err: "no such host", Name: host, IsNotFound: true}
		}
	}
	r.applyEntry(nil) // no services -> empty set
	r.mu.Lock()
	r.services = []TraceService{
		{Service: "info-service", Port: 8080},
		{Service: "fusion-service", Port: 8080},
		{Service: "unknown-service", Port: 8080},
	}
	r.mu.Unlock()
	// Avoid a real config-center fetch when the service list is non-empty.
	got, err := r.Targets(context.Background())
	if err != nil {
		t.Fatalf("Targets: %v", err)
	}
	fusionIP, _ := IPv4("10.109.193.125")
	infoIP, _ := IPv4("10.107.206.135")
	want := []PolicyKey{
		{IP: fusionIP, Port: NetworkPort(8080)},
		{IP: infoIP, Port: NetworkPort(8080)},
	}
	if len(got) != len(want) {
		t.Fatalf("got %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("target %d = %+v, want %+v", i, got[i], want[i])
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.cache) != 2 {
		t.Fatalf("cache = %v, want 2 cached resolutions", r.cache)
	}
}
