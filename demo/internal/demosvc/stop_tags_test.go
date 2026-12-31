// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

func TestParseStopTags(t *testing.T) {
	entry := &configcenter.Entry{Data: []byte(`{"stop_tags":[" info ","infoInfo",""]}`)}
	cfg := parseStopTags(entry)
	if !cfg["info"] || !cfg["infoInfo"] || cfg[""] {
		t.Fatalf("stop tags = %+v", cfg)
	}
	if got := parseStopTags(&configcenter.Entry{Data: []byte(`{"mode":"fast"}`)}); len(got) != 0 {
		t.Fatalf("unrelated config produced stop tags %+v", got)
	}
}

// A stop marker carried by the task terminates only that task; it is not a
// service-wide Nacos policy and survives into the emitted payload.
func TestPerTaskStopTagFromBody(t *testing.T) {
	var path, body string
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	svc, err := NewAlgorithm(Config{ConfigKey: "info", ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/processInfo",
		strings.NewReader(`{"flow":"info","stop_at":"info","stop_reason":"Info algorithm (/processInfo)"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Flow-Tag", "info")
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /processInfo = %d: %s", w.Code, w.Body.String())
	}
	if path != "/output/terminated" {
		t.Errorf("emitted path = %q, want /output/terminated", path)
	}
	for _, want := range []string{
		`"stop_at":"info"`,
		`"stop_tag":"info"`,
		`"stop_reason":"Info algorithm (/processInfo)"`,
		`"service":"Algorithm"`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("emitted body missing %s: %s", want, body)
		}
	}
}

// The header form is promoted into the body, so later hops still know where
// this particular task must stop.
func TestPerTaskStopHeaderIsPromoted(t *testing.T) {
	var body string
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	svc, err := NewAlgorithm(Config{ConfigKey: "info", ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/processInfo", strings.NewReader(`{"flow":"info"}`))
	req.Header.Set("X-Flow-Tag", "info")
	req.Header.Set("X-Stop-At", "infoInfo") // not this node: marker must survive for Fusion
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /processInfo = %d: %s", w.Code, w.Body.String())
	}
	if !strings.Contains(body, `"stop_at":"infoInfo"`) {
		t.Errorf("header marker was not promoted into the body: %s", body)
	}
}

// Merge buffering must not bypass the requested stop point.
func TestPerTaskStopBypassesMerge(t *testing.T) {
	var path string
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	svc, err := NewAlgorithm(Config{ConfigKey: "info", ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	svc.mergeCfg.Store(MergeConfig{
		Enabled: true, MatchKey: "group", MaxMembers: 2, MaxWaitMs: 50,
		EngineURL: "http://127.0.0.1:1",
	})
	req := httptest.NewRequest(http.MethodPost, "/processInfo",
		strings.NewReader(`{"flow":"info","group":"stop-1","stop_at":"info"}`))
	req.Header.Set("X-Flow-Tag", "info")
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /processInfo = %d: %s", w.Code, w.Body.String())
	}
	if path != "/output/terminated" {
		t.Errorf("emitted path = %q, want /output/terminated (merge must be skipped)", path)
	}
}

// Terminal consumers normally emit nothing; a per-task stop still records a
// terminated call so the engine can distinguish it from a completed flow.
func TestPerTaskStopAtTerminalBranch(t *testing.T) {
	var path string
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	svc, err := NewBranch(Config{ConfigKey: "branch", ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodPost, "/distributeInfo",
		strings.NewReader(`{"flow":"info","stop_at":"rd-fusion-info"}`))
	req.Header.Set("X-Flow-Tag", "rd-fusion-info")
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /distributeInfo = %d: %s", w.Code, w.Body.String())
	}
	if path != "/output/terminated" {
		t.Errorf("emitted path = %q, want /output/terminated", path)
	}
}

func TestIncomingTag(t *testing.T) {
	r := httptest.NewRequest(http.MethodPost, "/processInfo", strings.NewReader("{}"))
	r.Header.Set("X-Flow-Tag", "info")
	if got := incomingTag(r); got != "info" {
		t.Fatalf("header tag = %q, want info", got)
	}
	r = httptest.NewRequest(http.MethodPost, "/output/rd-decision", strings.NewReader("{}"))
	if got := incomingTag(r); got != "rd-decision" {
		t.Fatalf("path tag = %q, want rd-decision", got)
	}
}

// A configured stop tag makes the current node emit only the reserved
// terminal tag; no downstream business tag is produced.
func TestStopTagEmitsTerminatedOnly(t *testing.T) {
	var path, stopAt, body string
	envoy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path = r.URL.Path
		stopAt = r.Header.Get("stop-at")
		b, _ := io.ReadAll(r.Body)
		body = string(b)
		w.WriteHeader(http.StatusOK)
	}))
	defer envoy.Close()

	svc, err := NewAlgorithm(Config{ConfigKey: "info", ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	svc.stopTags.Store(StopTags{"info": true})

	req := httptest.NewRequest(http.MethodPost, "/processInfo", strings.NewReader(`{"flow":"info"}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Flow-Tag", "info")
	w := httptest.NewRecorder()
	svc.Handler().ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /processInfo = %d: %s", w.Code, w.Body.String())
	}
	if path != "/output/terminated" {
		t.Errorf("emitted path = %q, want /output/terminated", path)
	}
	if stopAt != "info" {
		t.Errorf("stop-at = %q, want info", stopAt)
	}
	if !strings.Contains(body, `"stop_tag":"info"`) ||
		!strings.Contains(body, `"stop_reason":"service stop policy matched info"`) {
		t.Errorf("config stop reason missing from body: %s", body)
	}

	// The terminal sink never emits another tag.
	term := httptest.NewRecorder()
	svc.Handler().ServeHTTP(term, httptest.NewRequest(http.MethodPost, "/terminated", strings.NewReader("{}")))
	if term.Code != http.StatusOK || !strings.Contains(term.Body.String(), `"status":"terminated"`) {
		t.Errorf("terminated sink = %d %s", term.Code, term.Body.String())
	}
}
