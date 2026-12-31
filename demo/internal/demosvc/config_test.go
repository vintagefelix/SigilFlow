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
)

type configView struct {
	Enabled bool            `json:"enabled"`
	Key     string          `json:"key"`
	Version uint64          `json:"version"`
	Data    json.RawMessage `json:"data"`
}

// TestConfigCenterHotReload verifies that a service connected to the config
// center reports the live version on /config and applies a new service-level
// policy (stop_tags) after Refresh. Registry tag resolution is covered in
// registry_tags_test.go.
func TestConfigCenterHotReload(t *testing.T) {
	srv, err := configcenter.NewServer(configcenter.ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Seed(map[string]json.RawMessage{
		"listen":      json.RawMessage(`{"stop_tags":["info"]}`),
		"catalog-k8s": json.RawMessage(testRegistryCatalog),
	}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	svc, err := NewListen(Config{ConfigURL: ts.URL, ConfigKey: "listen"})
	if err != nil {
		t.Fatal(err)
	}
	configSrv := httptest.NewServer(svc.Handler())
	defer configSrv.Close()

	read := func() configView {
		t.Helper()
		resp, err := http.Get(configSrv.URL + "/config")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var shown configView
		if err := json.NewDecoder(resp.Body).Decode(&shown); err != nil {
			t.Fatal(err)
		}
		return shown
	}

	first := read()
	if !first.Enabled || first.Key != "listen" || first.Version != 1 {
		t.Fatalf("/config = %+v", first)
	}
	if got := svc.outputTagFromCatalog("/ingest", []byte(`{"flow":"info"}`)); got != "info" {
		t.Fatalf("initial effective tag = %q, want info", got)
	}

	req, err := http.NewRequest(http.MethodPut, ts.URL+"/api/v1/configs/listen",
		strings.NewReader(`{"stop_tags":["info","infoInfo"]}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if err := svc.config.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}

	second := read()
	if second.Version != 2 {
		t.Fatalf("version after refresh = %d, want 2", second.Version)
	}
	if got := svc.stopTags.Load().(StopTags); len(got) != 2 {
		t.Fatalf("stop_tags after refresh = %+v, want 2 tags", got)
	}
}
