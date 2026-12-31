// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"
)

func TestClientFetchAndCacheFallback(t *testing.T) {
	srv, err := NewServer(ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Seed(map[string]json.RawMessage{"listen": json.RawMessage(`{"mode":"split"}`)}); err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	cacheDir := t.TempDir()

	client := New(ClientConfig{URL: ts.URL, Key: "listen", CacheDir: cacheDir, Wait: timeSecond()})
	if !client.Enabled() {
		t.Fatal("client disabled")
	}
	e := client.Entry()
	if e == nil || e.Version != 1 {
		t.Fatalf("initial entry = %+v", e)
	}
	var cfg struct {
		Mode string `json:"mode"`
	}
	if err := client.JSON(&cfg); err != nil || cfg.Mode != "split" {
		t.Fatalf("JSON() = %v, %+v", err, cfg)
	}

	if _, err := srv.Set("listen", json.RawMessage(`{"mode":"infoInfo"}`)); err != nil {
		t.Fatal(err)
	}
	changed := 0
	client.cfg.OnChange = func(*Entry) { changed++ }
	if err := client.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if changed != 1 {
		t.Fatalf("OnChange called %d times, want 1", changed)
	}
	if client.Entry().Version != 2 {
		t.Fatalf("version after refresh = %d", client.Entry().Version)
	}

	// When the backend is unavailable, recover version 2 from the cache.
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	defer dead.Close()
	fallback := New(ClientConfig{URL: dead.URL, Key: "listen", CacheDir: cacheDir, Wait: timeSecond()})
	if got := fallback.Entry(); got == nil || got.Version != 2 {
		t.Fatalf("cache fallback entry = %+v", got)
	}
	if fallback.LastError() == nil {
		t.Fatal("expected last error after failed backend fetch")
	}
}

func TestNacosBackendFetchAndWatch(t *testing.T) {
	version := 7
	changed := true
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case r.Method == http.MethodGet && r.URL.Path == "/nacos/v1/cs/configs":
			if r.URL.Query().Get("dataId") != "listen" || r.URL.Query().Get("group") != "DEFAULT_GROUP" {
				t.Errorf("unexpected query: %s", r.URL.RawQuery)
			}
			body := `{"version":` + strconv.Itoa(version) + `,"data":{"mode":"split"}}`
			_, _ = w.Write([]byte(body))
		case r.Method == http.MethodPost && r.URL.Path == "/nacos/v1/cs/configs/listener":
			if err := r.ParseForm(); err != nil {
				t.Errorf("parse listener form: %v", err)
			}
			listening := r.Form.Get("Listening-Configs")
			prefix := "listen\x02DEFAULT_GROUP\x02"
			if !strings.HasPrefix(listening, prefix) || len(listening) == len(prefix) || !strings.HasSuffix(listening, "\x01") {
				t.Errorf("unexpected Listening-Configs: %q", listening)
			}
			if changed {
				_, _ = w.Write([]byte(`listen\x02DEFAULT_GROUP`))
			} else {
				_, _ = w.Write([]byte(""))
			}
			changed = false
		default:
			http.NotFound(w, r)
		}
	}))
	defer ts.Close()

	backend := &NacosBackend{BaseURL: ts.URL}
	e, err := backend.Fetch(context.Background(), "listen", "")
	if err != nil {
		t.Fatal(err)
	}
	if e.Version != 7 || string(e.Data) != `{"mode":"split"}` || e.Checksum == "" {
		t.Fatalf("unexpected nacos entry: %+v", e)
	}
	client := New(ClientConfig{Backend: backend, Key: "listen"})
	if !client.Enabled() || client.Entry().Version != 7 {
		t.Fatalf("client with nacos backend: %+v", client.Entry())
	}

	next, err := backend.Watch(context.Background(), "listen", e, timeSecond())
	if err != nil {
		t.Fatal(err)
	}
	if next == nil || next.Version != 7 {
		t.Fatalf("watch after change = %+v", next)
	}
	noChange, err := backend.Watch(context.Background(), "listen", e, timeSecond())
	if err != nil {
		t.Fatal(err)
	}
	if noChange != nil {
		t.Fatalf("watch without change = %+v", noChange)
	}
}

func TestNacosPlainJSONGetsHashVersion(t *testing.T) {
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"mode":"info"}`))
	}))
	defer ts.Close()
	backend := &NacosBackend{BaseURL: ts.URL}
	e, err := backend.Fetch(context.Background(), "listen", "")
	if err != nil {
		t.Fatal(err)
	}
	if e.Version == 0 || string(e.Data) != `{"mode":"info"}` {
		t.Fatalf("unexpected entry: %+v", e)
	}
}

func timeSecond() time.Duration { return 200 * time.Millisecond }
