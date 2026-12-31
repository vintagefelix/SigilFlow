// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
)

func TestApplyRedaction(t *testing.T) {
	origFields, origHeaders, origCapture := RedactionConfig()
	defer SetRedaction(origFields, origHeaders, origCapture)

	SetRedaction([]string{"amount", "case_no", "id_card"}, []string{"authorization", "cookie"}, true)
	body := `{"amount":128.5,"case_no":"SIM-123","id_card":"110101199001011234","note":"ok"}`
	hdrs := map[string]string{
		"Authorization": "Bearer secret",
		"cookie":        "session=abc",
		"X-Trace-Keep":  "public",
	}
	got, gotHdrs := ApplyRedaction(body, hdrs)
	for _, want := range []string{`"amount":"***"`, `"case_no":"***"`, `"id_card":"***"`, `"note":"ok"`} {
		if !strings.Contains(got, want) {
			t.Fatalf("redacted body %q missing %s", got, want)
		}
	}
	if gotHdrs["Authorization"] != RedactedHeaderValue || gotHdrs["cookie"] != RedactedHeaderValue {
		t.Fatalf("sensitive headers not masked: %v", gotHdrs)
	}
	if gotHdrs["X-Trace-Keep"] != "public" {
		t.Fatalf("non-sensitive header altered: %v", gotHdrs)
	}
	again, _ := ApplyRedaction(got, gotHdrs)
	if again != got {
		t.Fatalf("redaction is not idempotent: %q vs %q", again, got)
	}
}

func TestApplyRedactionCaptureBodyOff(t *testing.T) {
	origFields, origHeaders, origCapture := RedactionConfig()
	defer SetRedaction(origFields, origHeaders, origCapture)

	SetRedaction(nil, DefaultSensitiveHeaders, false)
	body, hdrs := ApplyRedaction(`{"note":"secret"}`, map[string]string{"authorization": "Bearer x", "taskid": "t1"})
	if body != "" {
		t.Fatalf("body should be suppressed, got %q", body)
	}
	if hdrs["authorization"] != RedactedHeaderValue || hdrs["taskid"] != "t1" {
		t.Fatalf("unexpected headers: %v", hdrs)
	}
}

func TestProxyCaptureHonorsRedaction(t *testing.T) {
	origFields, origHeaders, origCapture := RedactionConfig()
	defer SetRedaction(origFields, origHeaders, origCapture)

	var captured []TraceEvent
	var forwarded string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var e TraceEvent
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			t.Errorf("decode trace event: %v", err)
		}
		captured = append(captured, e)
		w.WriteHeader(http.StatusNoContent)
	}))
	defer collector.Close()
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		forwarded = string(b)
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer downstream.Close()

	SetRedaction([]string{"amount"}, []string{"authorization"}, true)
	host, port, _ := net.SplitHostPort(strings.TrimPrefix(downstream.URL, "http://"))
	p, _ := strconv.Atoi(port)
	routes := []*Route{{
		Tag: "pay", Enabled: true,
		Targets: []Target{{Service: host, Port: uint32(p), Weight: 100, Rewrite: "/charge"}},
	}}
	a := &LocalAgent{cfg: LocalAgentConfig{CollectorAddr: collector.URL}, routes: routes}
	pr := newProxyRuntime(a)
	pr.trace = collector.Client()

	body := `{"amount":128.5,"note":"ok"}`
	req := httptest.NewRequest(http.MethodPost, "/output/pay", strings.NewReader(body))
	req.Header.Set("taskid", "t1")
	req.Header.Set("authorization", "Bearer secret")
	rec := httptest.NewRecorder()
	pr.serve(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("proxy status=%d body=%s", rec.Code, rec.Body.String())
	}
	if forwarded != body {
		t.Fatalf("forwarded body altered: %q vs %q", forwarded, body)
	}
	if len(captured) != 2 || captured[0].Phase != "request" || captured[1].Phase != "response" {
		t.Fatalf("expected request/response events, got %+v", captured)
	}
	if !strings.Contains(captured[0].Body, `"amount":"***"`) || strings.Contains(captured[0].Body, "128.5") {
		t.Fatalf("captured body not redacted: %q", captured[0].Body)
	}
	if captured[0].Headers["authorization"] != RedactedHeaderValue {
		t.Fatalf("captured headers not redacted: %v", captured[0].Headers)
	}
}

func TestProxyBodyConditionAndHeaderSpoofing(t *testing.T) {
	var paths []string
	var seenSpoof string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer collector.Close()
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths = append(paths, r.URL.Path)
		seenSpoof = r.Header.Get("x-flow-body-role")
		w.WriteHeader(http.StatusOK)
	}))
	defer downstream.Close()

	host, port, _ := net.SplitHostPort(strings.TrimPrefix(downstream.URL, "http://"))
	p, _ := strconv.Atoi(port)
	routes := []*Route{{
		Tag: "route", Enabled: true,
		Targets: []Target{
			{Service: host, Port: uint32(p), Weight: 100, Rewrite: "/admin",
				Match: []MatchCondition{{Source: "body", Name: "role", Op: "eq", Value: "admin"}}},
			{Service: host, Port: uint32(p), Weight: 100, Rewrite: "/public"},
		},
	}}
	a := &LocalAgent{cfg: LocalAgentConfig{CollectorAddr: collector.URL}, routes: routes, bodyFields: []string{"role"}}
	pr := newProxyRuntime(a)
	pr.trace = collector.Client()

	// A client-forged x-flow-body-role header must be ignored; the body says user.
	req := httptest.NewRequest(http.MethodPost, "/output/route", strings.NewReader(`{"role":"user"}`))
	req.Header.Set("x-flow-body-role", "admin")
	rec := httptest.NewRecorder()
	pr.serve(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("proxy status=%d body=%s", rec.Code, rec.Body.String())
	}
	if len(paths) != 1 || paths[0] != "/public" || seenSpoof != "user" {
		t.Fatalf("condition/spoofing check failed: paths=%v seenSpoof=%q", paths, seenSpoof)
	}
}

func TestProxyInjectsFlowTagAndBlocksSpoofing(t *testing.T) {
	var seenTag string
	collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNoContent)
	}))
	defer collector.Close()
	downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seenTag = r.Header.Get("x-flow-tag")
		w.WriteHeader(http.StatusOK)
	}))
	defer downstream.Close()

	host, port, _ := net.SplitHostPort(strings.TrimPrefix(downstream.URL, "http://"))
	p, _ := strconv.Atoi(port)
	routes := []*Route{{
		Tag: "info", Enabled: true,
		Targets: []Target{{Service: host, Port: uint32(p), Weight: 100, Rewrite: "/processInfo"}},
	}}
	a := &LocalAgent{cfg: LocalAgentConfig{CollectorAddr: collector.URL}, routes: routes}
	pr := newProxyRuntime(a)
	pr.trace = collector.Client()

	req := httptest.NewRequest(http.MethodPost, "/output/info", strings.NewReader(`{}`))
	req.Header.Set("x-flow-tag", "forged")
	rec := httptest.NewRecorder()
	pr.serve(rec, req)
	if rec.Code != http.StatusOK || seenTag != "info" {
		t.Fatalf("x-flow-tag=%q status=%d, want info/200", seenTag, rec.Code)
	}
}

func TestProxyForwardsUpstream5xxAndReportsResponse(t *testing.T) {
	for _, retries := range []uint32{0, 1} {
		var captured []TraceEvent
		var attempts int
		collector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			var e TraceEvent
			if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
				t.Errorf("decode trace event: %v", err)
			}
			captured = append(captured, e)
			w.WriteHeader(http.StatusNoContent)
		}))
		downstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			attempts++
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"status":"payment_declined"}`))
		}))
		host, port, _ := net.SplitHostPort(strings.TrimPrefix(downstream.URL, "http://"))
		p, _ := strconv.Atoi(port)
		routes := []*Route{{
			Tag: "charge-payment", Enabled: true, Retries: retries,
			Targets: []Target{{Service: host, Port: uint32(p), Weight: 100, Rewrite: "/saga/branch"}},
		}}
		a := &LocalAgent{cfg: LocalAgentConfig{CollectorAddr: collector.URL}, routes: routes}
		pr := newProxyRuntime(a)
		pr.trace = collector.Client()

		req := httptest.NewRequest(http.MethodPost, "/output/charge-payment", strings.NewReader(`{"taskid":"t500"}`))
		req.Header.Set("taskid", "t500")
		rec := httptest.NewRecorder()
		pr.serve(rec, req)

		if rec.Code != http.StatusInternalServerError || !strings.Contains(rec.Body.String(), "payment_declined") {
			t.Fatalf("retries=%d: status=%d body=%q", retries, rec.Code, rec.Body.String())
		}
		wantAttempts := int(retries) + 1
		if attempts != wantAttempts {
			t.Fatalf("retries=%d: downstream attempts=%d, want %d", retries, attempts, wantAttempts)
		}
		gotResponses := 0
		for _, e := range captured {
			if e.Phase == "response" && e.Status == "500" {
				gotResponses++
			}
		}
		if gotResponses != 1 {
			t.Fatalf("retries=%d: response events=%d, want 1 (all=%+v)", retries, gotResponses, captured)
		}
		collector.Close()
		downstream.Close()
	}
}
