// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func newTestAgent(t *testing.T, routes []*Route) *LocalAgent {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "routes.json")
	b, err := json.Marshal(routes)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, b, 0o644); err != nil {
		t.Fatal(err)
	}
	a, err := NewLocalAgent(LocalAgentConfig{
		RoutesPath:  path,
		PodName:     "test-pod",
		ServiceName: "test-service",
		Transparent: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func TestDecodeOrigDstValue(t *testing.T) {
	// 10.1.2.3 -> network-order bytes 0a 01 02 03 stored little-endian as 0x0302010a
	val := []byte{0x0a, 0x01, 0x02, 0x03, 0x1f, 0x90, 0x00, 0x00}
	ip, port, ok := decodeOrigDstValue(val)
	if !ok || ip.String() != "10.1.2.3" || port != 8080 {
		t.Fatalf("decodeOrigDstValue = %v:%d ok=%v", ip, port, ok)
	}
	if _, _, ok := decodeOrigDstValue(nil); ok {
		t.Fatal("expected false for short value")
	}
}

func TestResolveTransparent(t *testing.T) {
	a := newTestAgent(t, []*Route{{
		Tag: "info",
		Targets: []Target{{
			Service: "info-service.default.svc.cluster.local",
			Port:    8080,
			Weight:  100,
			Rewrite: "/processInfo",
		}},
		TimeoutMS: 15000,
		Enabled:   true,
	}})
	p := newProxyRuntime(a)

	r := httptest.NewRequest(http.MethodPost, "http://info-service.default.svc.cluster.local:8080/processInfo", strings.NewReader(`{}`))
	r.Header.Set("taskid", "task-1")
	r.Header.Set("spanid", "span-1")
	tag, suffix, ok := p.resolveTransparent(r)
	if !ok || tag != "info" || suffix != "" {
		t.Fatalf("resolveTransparent(host) = %q, %q, %v", tag, suffix, ok)
	}

	// A direct internal call without flow tracing headers must pass through,
	// even if its destination happens to match a configured route.
	r = httptest.NewRequest(http.MethodPost, "http://info-service.default.svc.cluster.local:8080/processInfo", strings.NewReader(`{}`))
	tag, _, ok = p.resolveTransparent(r)
	if !ok || tag != "passthrough" {
		t.Fatalf("resolveTransparent(direct) = %q, %v; want passthrough", tag, ok)
	}

	r = httptest.NewRequest(http.MethodPost, "http://unknown-svc:8080/other", strings.NewReader(`{}`))
	r.Header.Set("x-flow-tag", "info")
	tag, suffix, ok = p.resolveTransparent(r)
	if !ok || tag != "info" || suffix != "" {
		t.Fatalf("resolveTransparent(header) = %q, %q, %v", tag, suffix, ok)
	}

	r = httptest.NewRequest(http.MethodPost, "http://info-service.default.svc.cluster.local:8080/processInfo/extra", strings.NewReader(`{}`))
	r.Header.Set("x-flow-tag", "info")
	tag, suffix, ok = p.resolveTransparent(r)
	if !ok || tag != "info" || suffix != "/extra" {
		t.Fatalf("resolveTransparent(header suffix) = %q, %q, %v", tag, suffix, ok)
	}

	r = httptest.NewRequest(http.MethodPost, "http://unknown-svc:8080/other", strings.NewReader(`{}`))
	tag, _, ok = p.resolveTransparent(r)
	if !ok || tag != "passthrough" {
		t.Fatalf("resolveTransparent(unmapped) = %q, %v", tag, ok)
	}
}

func TestServeTransparentForwardsAndRoutes(t *testing.T) {
	var gotTag, gotPath, gotBody string
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotTag = r.Header.Get("x-flow-tag")
		gotPath = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		gotBody = string(b)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer upstream.Close()

	upAddr := strings.TrimPrefix(upstream.URL, "http://")
	host, port, _ := strings.Cut(upAddr, ":")
	a := newTestAgent(t, []*Route{{
		Tag: "info",
		Targets: []Target{{
			Service: host,
			Port:    uint32(mustPort(t, port)),
			Weight:  100,
			Rewrite: "/processInfo",
		}},
		TimeoutMS: 15000,
		Enabled:   true,
	}})
	p := newProxyRuntime(a)
	// Explicit mode still rejects destination-addressed paths.
	a.cfg.Transparent = false
	rec := httptest.NewRecorder()
	p.serve(rec, httptest.NewRequest(http.MethodPost, "http://"+upAddr+"/processInfo", strings.NewReader(`{"x":1}`)))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("explicit mode status = %d, want 404", rec.Code)
	}
	a.cfg.Transparent = true

	rec = httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "http://"+upAddr+"/processInfo", strings.NewReader(`{"x":1}`))
	req.Header.Set("taskid", "t-1")
	req.Header.Set("spanid", "s-1")
	p.serve(rec, req)
	if rec.Code != http.StatusOK || rec.Body.String() != `{"ok":true}` {
		t.Fatalf("transparent status = %d body=%q", rec.Code, rec.Body.String())
	}
	if gotTag != "info" || gotPath != "/processInfo" || gotBody != `{"x":1}` {
		t.Fatalf("upstream got tag=%q path=%q body=%q", gotTag, gotPath, gotBody)
	}
}

func mustPort(t *testing.T, s string) int {
	t.Helper()
	var p int
	if _, err := fmt.Sscanf(s, "%d", &p); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestDecodeOrigDstValue6(t *testing.T) {
	// fd00::1 + port 8080 (0x1f90 in bpf_sock_addr.user_port layout).
	val := make([]byte, 20)
	val[0], val[15] = 0xfd, 0x01
	val[16], val[17] = 0x1f, 0x90
	ip, port, ok := decodeOrigDstValue6(val)
	if !ok || ip.String() != "fd00::1" || port != 8080 {
		t.Fatalf("decodeOrigDstValue6 = %v:%d ok=%v", ip, port, ok)
	}
	if _, _, ok := decodeOrigDstValue6(make([]byte, 8)); ok {
		t.Fatal("expected false for short IPv6 value")
	}
}
