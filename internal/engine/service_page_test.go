// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/vintagefelix/sigilflow/internal/configcenter"
)

func TestParseCatalogServices(t *testing.T) {
	e := &configcenter.Entry{Data: json.RawMessage(`{
		"services":[
			{"id":"svc-a","name":"A","address":"a-service.default.svc.cluster.local","port":8080},
			{"id":"svc-b","name":"B","address":"b-service.default.svc.cluster.local"}
		]}`)}
	got := parseCatalogServices(e)
	if len(got) != 2 {
		t.Fatalf("services = %d, want 2 (%+v)", len(got), got)
	}
	if got[0].Address != "a-service.default.svc.cluster.local" || got[0].Port != 8080 {
		t.Errorf("service A = %+v", got[0])
	}
	if got[1].Port != 8080 {
		t.Errorf("default port = %d, want 8080", got[1].Port)
	}
	if parseCatalogServices(nil) != nil {
		t.Error("nil catalog should yield no services")
	}
}

func TestServiceModeUsesRegistryFallback(t *testing.T) {
	s := NewHTTPServer(testStore(t))
	if got := s.serviceMode("info-assessment-service.default.svc.cluster.local"); got != NodeModeManual {
		t.Errorf("assessment mode = %q, want manual", got)
	}
	if got := s.serviceMode("fusion-service.default.svc.cluster.local"); got != NodeModeAuto {
		t.Errorf("fusion mode = %q, want auto", got)
	}
}

func TestServicePageWithoutCatalogReturns404(t *testing.T) {
	w := httptest.NewRecorder()
	NewHTTPServer(testStore(t)).Handler().ServeHTTP(w,
		httptest.NewRequest(http.MethodGet, "/api/v1/service-page/svc-unknown/", nil))
	if w.Code != http.StatusNotFound {
		t.Fatalf("GET service page = %d, want 404", w.Code)
	}
	if !strings.Contains(w.Body.String(), "not registered") {
		t.Errorf("body = %q", w.Body.String())
	}
}
