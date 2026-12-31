// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
)

type fakeNacos struct {
	mu      sync.Mutex
	configs map[string][]byte
}

func (f *fakeNacos) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/nacos/v1/cs/configs" {
		http.NotFound(w, r)
		return
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	switch r.Method {
	case http.MethodGet:
		id := r.URL.Query().Get("dataId")
		if id == "" {
			items := make([]map[string]string, 0, len(f.configs))
			for key := range f.configs {
				items = append(items, map[string]string{"dataId": key, "group": "DEFAULT_GROUP"})
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"totalCount": len(items),
				"pageItems":  items,
			})
			return
		}
		content, ok := f.configs[id]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		_, _ = w.Write(content)
	case http.MethodPost:
		_ = r.ParseForm()
		f.configs[r.Form.Get("dataId")] = []byte(r.Form.Get("content"))
		_, _ = w.Write([]byte("true"))
	case http.MethodDelete:
		delete(f.configs, r.URL.Query().Get("dataId"))
		_, _ = w.Write([]byte("true"))
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func TestNacosAPIGetPutDelete(t *testing.T) {
	fake := &fakeNacos{configs: make(map[string][]byte)}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	api := NewNacosAPI(srv.URL, "", "").Handler()

	do := func(method, path, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		rec := httptest.NewRecorder()
		api.ServeHTTP(rec, req)
		return rec
	}

	if rec := do(http.MethodGet, itemPrefix+"routes-k8s", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("missing config: got %d, want 404", rec.Code)
	}

	first := `{"tag":"info"}`
	rec := do(http.MethodPut, itemPrefix+"routes-k8s", first)
	if rec.Code != http.StatusOK {
		t.Fatalf("put: got %d %s", rec.Code, rec.Body.String())
	}
	var entry Entry
	if err := json.Unmarshal(rec.Body.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Version != 1 || !bytes.Equal(entry.Data, []byte(first)) {
		t.Fatalf("unexpected entry: %+v", entry)
	}

	rec = do(http.MethodGet, itemPrefix+"routes-k8s", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("get: got %d %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Version != 1 {
		t.Fatalf("version after read = %d, want 1", entry.Version)
	}

	rec = do(http.MethodPut, itemPrefix+"routes-k8s", `{"tag":"e2"}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("second put: got %d %s", rec.Code, rec.Body.String())
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	if entry.Version != 2 {
		t.Fatalf("version after second put = %d, want 2", entry.Version)
	}

	rec = do(http.MethodDelete, itemPrefix+"routes-k8s", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("delete: got %d %s", rec.Code, rec.Body.String())
	}
	if rec := do(http.MethodGet, itemPrefix+"routes-k8s", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("get after delete: got %d, want 404", rec.Code)
	}
}

func TestNacosAPIList(t *testing.T) {
	fake := &fakeNacos{configs: map[string][]byte{
		"b": []byte(`{"version":3,"data":{"tag":"b"}}`),
		"a": []byte(`{"version":2,"data":{"tag":"a"}}`),
	}}
	srv := httptest.NewServer(fake)
	defer srv.Close()
	api := NewNacosAPI(srv.URL, "", "").Handler()

	req := httptest.NewRequest(http.MethodGet, listPath, nil)
	rec := httptest.NewRecorder()
	api.ServeHTTP(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("list: got %d %s", rec.Code, rec.Body.String())
	}
	var out struct {
		Keys []struct {
			Key     string `json:"key"`
			Version uint64 `json:"version"`
		} `json:"keys"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &out); err != nil {
		t.Fatal(err)
	}
	if len(out.Keys) != 2 || out.Keys[0].Key != "a" || out.Keys[0].Version != 2 || out.Keys[1].Key != "b" || out.Keys[1].Version != 3 {
		t.Fatalf("unexpected list: %+v", out.Keys)
	}
}

func TestSeedNacosMissingOnlyFillsAbsentKeys(t *testing.T) {
	fake := &fakeNacos{configs: map[string][]byte{
		"listen": []byte(`{"version":7,"data":{"source":"custom"}}`),
	}}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	seed := map[string]json.RawMessage{
		"listen":     json.RawMessage(`{"source":"seed"}`),
		"routes-k8s": json.RawMessage(`[{"tag":"info"}]`),
	}
	n, err := SeedNacosMissing(context.Background(), srv.URL, "", "", seed)
	if err != nil {
		t.Fatalf("seed: %v", err)
	}
	if n != 1 {
		t.Fatalf("seeded = %d, want 1", n)
	}
	if got := string(fake.configs["listen"]); got != `{"version":7,"data":{"source":"custom"}}` {
		t.Fatalf("existing key was overwritten: %s", got)
	}
	var wrapper struct {
		Version uint64          `json:"version"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(fake.configs["routes-k8s"], &wrapper); err != nil {
		t.Fatalf("seeded content: %v", err)
	}
	if wrapper.Version != 1 || string(wrapper.Data) != `[{"tag":"info"}]` {
		t.Fatalf("seeded wrapper = %+v", wrapper)
	}
	// Second run is a no-op.
	if n, err := SeedNacosMissing(context.Background(), srv.URL, "", "", seed); err != nil || n != 0 {
		t.Fatalf("second seed = %d, %v; want 0, nil", n, err)
	}
}

func TestSeedNacosMissingReportsServerErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Error(w, "starting", http.StatusServiceUnavailable)
	}))
	defer srv.Close()
	_, err := SeedNacosMissing(context.Background(), srv.URL, "", "", map[string]json.RawMessage{"a": json.RawMessage(`{}`)})
	if err == nil {
		t.Fatal("want error while Nacos is unavailable")
	}
}
