// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestServerSetGetLongPollAndDelete(t *testing.T) {
	statePath := filepath.Join(t.TempDir(), "state.json")
	srv, err := NewServer(ServerConfig{StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	put := func(body string) map[string]any {
		t.Helper()
		req, err := http.NewRequest(http.MethodPut, ts.URL+itemPrefix+"listen", strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			b, _ := io.ReadAll(resp.Body)
			t.Fatalf("PUT status %d: %s", resp.StatusCode, b)
		}
		var out map[string]any
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
		return out
	}

	first := put(`{"mode":"info"}`)
	if first["version"] != float64(1) {
		t.Fatalf("first version = %v, want 1", first["version"])
	}
	second := put(`{"mode":"split"}`)
	if second["version"] != float64(2) {
		t.Fatalf("second version = %v, want 2", second["version"])
	}

	resp, err := http.Get(ts.URL + itemPrefix + "listen")
	if err != nil {
		t.Fatal(err)
	}
	var got Entry
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if got.Version != 2 || string(got.Data) != `{"mode":"split"}` {
		t.Fatalf("unexpected entry: %+v", got)
	}

	// Long polling: blocks while the version is unchanged, returns the new version immediately after a PUT.
	done := make(chan uint64, 1)
	go func() {
		r, err := http.Get(ts.URL + itemPrefix + "listen?version=2&wait=2s")
		if err != nil {
			done <- 0
			return
		}
		defer r.Body.Close()
		if r.StatusCode != http.StatusOK {
			done <- 0
			return
		}
		var e Entry
		if err := json.NewDecoder(r.Body).Decode(&e); err != nil {
			done <- 0
			return
		}
		done <- e.Version
	}()
	time.Sleep(30 * time.Millisecond)
	third := put(`{"mode":"infoInfo"}`)
	if third["version"] != float64(3) {
		t.Fatalf("third version = %v, want 3", third["version"])
	}
	select {
	case v := <-done:
		if v != 3 {
			t.Fatalf("long-poll version = %d, want 3", v)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("long-poll did not wake up")
	}

	req, _ := http.NewRequest(http.MethodDelete, ts.URL+itemPrefix+"listen", nil)
	resp, err = http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("DELETE status = %d", resp.StatusCode)
	}
	resp, err = http.Get(ts.URL + itemPrefix + "listen")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("GET after delete status = %d, want 404", resp.StatusCode)
	}

	// Rebuild the service after persistence; the config should still be there.
	reloaded, err := NewServer(ServerConfig{StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := reloaded.Get("listen"); ok {
		t.Fatal("deleted key should not be visible after reload")
	}
	reloaded2, err := NewServer(ServerConfig{StatePath: statePath})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := reloaded2.Set("other", json.RawMessage(`{}`)); err != nil {
		t.Fatal(err)
	}
	if e, ok := reloaded2.Get("other"); !ok || e.Version != 1 {
		t.Fatalf("reloaded state missing other: %+v", e)
	}
}

func TestSeedDoesNotOverwrite(t *testing.T) {
	srv, err := NewServer(ServerConfig{})
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Seed(map[string]json.RawMessage{"listen": json.RawMessage(`{"mode":"info"}`)}); err != nil {
		t.Fatal(err)
	}
	if _, err := srv.Set("listen", json.RawMessage(`{"mode":"split"}`)); err != nil {
		t.Fatal(err)
	}
	if err := srv.Seed(map[string]json.RawMessage{"listen": json.RawMessage(`{"mode":"info"}`)}); err != nil {
		t.Fatal(err)
	}
	e, _ := srv.Get("listen")
	if e.Version != 2 || string(e.Data) != `{"mode":"split"}` {
		t.Fatalf("seed overwrote config: %+v", e)
	}
}
