// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestIngestFailsFastWhenSaturated(t *testing.T) {
	t.Setenv(MaxInFlightEnv, "1")
	svc, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	entered := make(chan struct{})
	release := make(chan struct{})
	srv := httptest.NewServer(svc.withAdmission(func(w http.ResponseWriter, _ *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
	}))
	defer srv.Close()

	firstDone := make(chan struct{})
	go func() {
		defer close(firstDone)
		resp, err := http.Post(srv.URL+"/ingest", "application/json", strings.NewReader(`{}`))
		if err != nil {
			t.Errorf("first request: %v", err)
			return
		}
		resp.Body.Close()
	}()

	select {
	case <-entered:
	case <-time.After(2 * time.Second):
		t.Fatal("first request never entered the handler")
	}

	client := http.Client{Timeout: 2 * time.Second}
	resp, err := client.Post(srv.URL+"/ingest", "application/json", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("overload request: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusTooManyRequests {
		t.Errorf("overload status = %d, want 429", resp.StatusCode)
	}
	if got := resp.Header.Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}

	close(release)
	<-firstDone
}

func TestDownstream429IsNotConvertedTo502(t *testing.T) {
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer envoy.Close()
	svc, err := NewListen(Config{ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/ingest",
		strings.NewReader(`{"flow":"info"}`)))
	if rec.Code != http.StatusTooManyRequests {
		t.Fatalf("ingest status = %d, want 429; body=%s", rec.Code, rec.Body.String())
	}
	if got := rec.Header().Get("Retry-After"); got != "1" {
		t.Errorf("Retry-After = %q, want 1", got)
	}
}
