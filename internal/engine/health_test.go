// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func getHealth(t *testing.T, h http.Handler, path string) (int, string) {
	t.Helper()
	w := httptest.NewRecorder()
	h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	return w.Code, w.Body.String()
}

func TestLivezAndReadyzSplit(t *testing.T) {
	pgOK := true
	s := NewHTTPServer(testStore(t)).WithHealthChecks(
		HealthCheck{Name: "postgres", Check: func(context.Context) error {
			if !pgOK {
				return errors.New("connection refused")
			}
			return nil
		}},
	)
	h := s.Handler()
	for _, path := range []string{"/healthz", "/livez", "/readyz"} {
		code, body := getHealth(t, h, path)
		if code != http.StatusOK || !strings.Contains(body, `"status":"ok"`) {
			t.Fatalf("%s = %d %s, want 200 ok", path, code, body)
		}
	}

	// Dependency failure must remove traffic (/readyz 503) without restarting
	// the process (/livez and /healthz remain 200).
	pgOK = false
	if code, body := getHealth(t, h, "/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, `"postgres":"connection refused"`) {
		t.Fatalf("readyz with bad dependency = %d %s, want 503 with postgres detail", code, body)
	}
	for _, path := range []string{"/healthz", "/livez"} {
		if code, _ := getHealth(t, h, path); code != http.StatusOK {
			t.Fatalf("%s during dependency outage = %d, want 200", path, code)
		}
	}

	pgOK = true
	if code, _ := getHealth(t, h, "/readyz"); code != http.StatusOK {
		t.Fatalf("readyz after recovery = %d, want 200", code)
	}

	// Draining: readiness fails immediately, liveness stays healthy.
	s.beginDrain()
	if code, body := getHealth(t, h, "/readyz"); code != http.StatusServiceUnavailable || !strings.Contains(body, `"status":"draining"`) {
		t.Fatalf("readyz while draining = %d %s, want 503 draining", code, body)
	}
	if code, _ := getHealth(t, h, "/livez"); code != http.StatusOK {
		t.Fatalf("livez while draining = %d, want 200", code)
	}
}

// Probes and static UI assets must stay reachable when -api-token is enabled:
// Kubernetes probes send no Bearer header, and the HTML shell is what prompts
// the operator for credentials.
func TestProbesAndUIOpenWithAPITokenEnabled(t *testing.T) {
	s := NewHTTPServer(testStore(t)).WithSecurity(SecurityOptions{APIToken: "secret"})
	h := s.Handler()
	for _, path := range []string{"/healthz", "/livez", "/readyz", "/", "/common.js", "/common.css"} {
		code, _ := getHealth(t, h, path)
		if code != http.StatusOK {
			t.Errorf("%s with API token enabled = %d, want 200", path, code)
		}
	}
	code, _ := getHealth(t, h, "/api/v1/stats")
	if code != http.StatusUnauthorized {
		t.Fatalf("/api/v1/stats without token = %d, want 401", code)
	}
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/v1/stats", nil)
	req.Header.Set("Authorization", "Bearer secret")
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("/api/v1/stats with token = %d, want 200", w.Code)
	}
}

func TestGracefulShutdownDrainsAndStopsSSE(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()

	s := NewHTTPServer(testStore(t)).WithShutdownPolicy(250*time.Millisecond, 3*time.Second)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- s.ListenAndServe(ctx, addr) }()
	// DisableKeepAlives avoids idle/speculative connections from the test client
	// that Go's http.Server.Shutdown treats as active for up to 5 seconds.
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	base := "http://" + addr

	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Get(base + "/readyz")
		if err == nil && resp.StatusCode == http.StatusOK {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
			break
		}
		if err == nil {
			_ = resp.Body.Close()
		}
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("server did not become ready")
		}
		time.Sleep(25 * time.Millisecond)
	}

	// Hold an SSE stream open: graceful shutdown must close it rather than
	// waiting for the full drain timeout.
	sseDone := make(chan struct{})
	sseConnected := make(chan struct{})
	go func() {
		defer close(sseDone)
		resp, err := client.Get(base + "/api/v1/stream")
		if err != nil {
			return
		}
		close(sseConnected)
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
	}()
	select {
	case <-sseConnected:
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatal("SSE stream did not connect")
	}

	cancel()
	select {
	case <-s.drainCh:
	case <-time.After(time.Second):
		t.Fatal("drain was not initiated")
	}
	// During the pre-drain delay, readiness is already false while the server
	// still accepts existing connections.
	resp, err := client.Get(base + "/readyz")
	if err != nil {
		t.Fatalf("readyz during pre-drain delay: %v", err)
	}
	var payload map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&payload)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusServiceUnavailable || payload["status"] != "draining" {
		t.Fatalf("readyz during drain = %d %v, want 503 draining", resp.StatusCode, payload)
	}

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("ListenAndServe returned error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("ListenAndServe did not finish draining")
	}
	select {
	case <-sseDone:
	case <-time.After(2 * time.Second):
		t.Fatal("SSE stream was not closed on drain")
	}
	if !s.ShuttingDown() {
		t.Fatal("ShuttingDown() should be true after drain")
	}
}
