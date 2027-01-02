// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package demosvc

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
	"github.com/vintagefelix/sigilflow/internal/tagpolicy"
)

const testRegistryCatalog = `{
  "services": [
    {"id":"svc-ingestion","name":"Ingestion","address":"listen-service.default.svc.cluster.local"},
    {"id":"svc-info-algorithm","name":"Info Algorithm","address":"info-service.default.svc.cluster.local"},
    {"id":"svc-fusion","name":"Fusion","address":"fusion-service.default.svc.cluster.local"},
    {"id":"svc-info-assessment","name":"Info Assessment","address":"info-assessment-service.default.svc.cluster.local"},
    {"id":"svc-distribution","name":"Distribution","address":"branch-service.default.svc.cluster.local"}
  ],
  "tags": [
    {"id":"tag-info","name":"info","producer":"svc-ingestion","slot":"ingest","flow":"info"},
    {"id":"tag-infoInfo","name":"infoInfo","producer":"svc-info-algorithm","slot":"process"},
    {"id":"tag-fusion-suggestion","name":"fusion-suggestion","producer":"svc-fusion","slot":"suggestion"},
    {"id":"tag-decision","name":"decision","producer":"svc-info-assessment","slot":"decision"},
    {"id":"tag-fusion-info","name":"fusion-info","producer":"svc-fusion","slot":"info"}
  ]
}`

func registryEntry(jsonBody string) *configcenter.Entry {
	return &configcenter.Entry{Key: "catalog-k8s", Data: json.RawMessage(jsonBody), Version: 1}
}

func TestNormalizeRegistryTag(t *testing.T) {
	for _, tc := range []struct {
		in, want string
	}{
		{"info", "info"},
		{"/output/info", "info"},
		{" /output/fusion-suggestion ", "fusion-suggestion"},
		{"join-{branch}-done", ""},
		{"", ""},
		{"/", ""},
		{"a/b", ""},
		{"a?b", ""},
		{"a#b", ""},
		{"../info", ""},
	} {
		if got := normalizeRegistryTag(tc.in); got != tc.want {
			t.Errorf("normalizeRegistryTag(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestParseRegistryCatalogNilAndDeleted(t *testing.T) {
	for _, e := range []*configcenter.Entry{nil, {Deleted: true}, {Data: json.RawMessage(`not-json`)}} {
		if got := parseRegistryCatalog(e); len(got.Tags) != 0 {
			t.Errorf("parseRegistryCatalog(%+v) = %+v, want empty", e, got)
		}
	}
}

func TestRegistryCatalogResolveTag(t *testing.T) {
	cat := parseRegistryCatalog(registryEntry(testRegistryCatalog))
	cases := []struct {
		service, endpoint, flow, want string
	}{
		{"listen-service", "/ingest", "info", "info"},
		{"info-service", "/processInfo", "info", "infoInfo"},
		{"fusion-service", "/processInfo", "info", "fusion-suggestion"},
		{"info-assessment-service", "/assessSuggestion", "info", "decision"},
		{"fusion-service", "/fuseDecision", "info", "fusion-info"},
		{"branch-service", "/assessSuggestion", "info", ""},
	}
	for _, tc := range cases {
		if got := cat.resolveTag(tc.service, tc.endpoint, tc.flow); got != tc.want {
			t.Errorf("resolveTag(%s,%s,%s) = %q, want %q", tc.service, tc.endpoint, tc.flow, got, tc.want)
		}
	}
}

func TestOutputTagFallsBackToBuiltinDefaults(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	svc, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	if got := svc.outputTagFromCatalog("/ingest", []byte(`{"flow":"info"}`)); got != "info" {
		t.Errorf("built-in info = %q, want info", got)
	}
	if got := svc.outputTagFromCatalog("/ingest", []byte(`{}`)); got != "info" {
		t.Errorf("default flow tag = %q, want info", got)
	}
}

// TestRegistryTagsAreConfigDrivenEndToEnd verifies that the Listener emits a
// tag registered in catalog-k8s, hot-reloads Registry edits without a restart,
// and falls back to built-in defaults when the Registry is unavailable.
func TestRegistryTagsAreConfigDrivenEndToEnd(t *testing.T) {
	srv, err := configcenter.NewServer(configcenter.ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Seed(map[string]json.RawMessage{
		"catalog-k8s": json.RawMessage(testRegistryCatalog),
	}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	var cap envoyCapture
	envoy := httptest.NewServer(cap.handler())
	defer envoy.Close()

	svc, err := NewListen(Config{ConfigURL: ts.URL, ConfigKey: "listen", ProxyEndpoint: envoy.URL})
	if err != nil {
		t.Fatal(err)
	}
	postIngest := func(flow string) string {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/ingest",
			strings.NewReader(`{"flow":"`+flow+`","order_id":"CFG-1"}`))
		rec := httptest.NewRecorder()
		svc.Handler().ServeHTTP(rec, req)
		if rec.Code != http.StatusOK {
			t.Fatalf("ingest status = %d; body=%s", rec.Code, rec.Body.String())
		}
		cap.mu.Lock()
		defer cap.mu.Unlock()
		return cap.path
	}

	if got := postIngest("info"); got != "/output/info" {
		t.Errorf("configured info tag = %s, want /output/info", got)
	}

	// Hot reload: editing the Registry tag takes effect without a restart.
	updated := strings.Replace(testRegistryCatalog, `"name":"info"`, `"name":"/output/info-reloaded"`, 1)
	req, _ := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/configs/catalog-k8s", strings.NewReader(updated))
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if err := svc.registry.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if got := postIngest("info"); got != "/output/info-reloaded" {
		t.Errorf("reloaded tag = %s, want /output/info-reloaded", got)
	}
}

func TestConfigEndpointExposesEffectiveOutputTags(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	svc, err := NewListen(Config{})
	if err != nil {
		t.Fatal(err)
	}
	rec := httptest.NewRecorder()
	svc.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/config", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("/config = %d", rec.Code)
	}
	var shown struct {
		Effective map[string]map[string]string `json:"effective_output_tags"`
	}
	if err := json.NewDecoder(rec.Body).Decode(&shown); err != nil {
		t.Fatal(err)
	}
	if got := shown.Effective["/ingest"]["info"]; got != "info" {
		t.Errorf("effective info = %q, want info", got)
	}
	if got := shown.Effective["/ingest"]["saga"]; got != "info" {
		t.Errorf("effective saga = %q, want info", got)
	}
	if got := shown.Effective["/ingest"]["timer"]; got != "timer-request" {
		t.Errorf("effective timer = %q, want timer-request", got)
	}
}

// TestCatalogMatchesBuiltinDefaults guards against the Registry defaults
// drifting away from what the services emit when catalog-k8s is unavailable.
func TestCatalogMatchesBuiltinDefaults(t *testing.T) {
	t.Setenv("CONFIG_CENTER_URL", "")
	want := map[string]map[string]string{
		"listen":          {"/ingest": "info"},
		"info":            {"/processInfo": "infoInfo"},
		"info-ml":         {"/processInfo": "infoInfo"},
		"info-rules":      {"/processInfo": "infoInfo"},
		"fusion":          {"/processInfo": "fusion-suggestion", "/fuseDecision": "fusion-info"},
		"info-assessment": {"/assessSuggestion": "decision"},
		"branch":          {"/assessSuggestion": "decision"},
		"review":          {"/approve": "r3plus", "/reject": "complete"},
		"dispatch":        {"/sendQB": "complete"},
	}
	for _, svc := range tagpolicy.Catalog() {
		if _, ok := want[svc.Key]; !ok {
			t.Errorf("catalog has unexpected key %q", svc.Key)
			continue
		}
		for endpoint, tag := range want[svc.Key] {
			if got := svc.FallbackTag(endpoint, "info"); got != tag {
				t.Errorf("%s %s fallback = %q, want %q", svc.Key, endpoint, got, tag)
			}
		}
		delete(want, svc.Key)
	}
	for k := range want {
		t.Errorf("catalog is missing key %q", k)
	}
}
