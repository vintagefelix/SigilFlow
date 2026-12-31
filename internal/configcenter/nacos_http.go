// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"time"
)

// NacosAPI exposes the built-in /api/v1/configs REST shape on top of Nacos.
// It lets the engine configuration UI keep using the same endpoints while
// reads, writes and deletes are translated to the Nacos Open API.
type NacosAPI struct {
	BaseURL    string
	Group      string
	Tenant     string
	HTTPClient *http.Client
}

// NewNacosAPI creates a Nacos-backed implementation of the config API.
func NewNacosAPI(baseURL, group, tenant string) *NacosAPI {
	return &NacosAPI{BaseURL: baseURL, Group: group, Tenant: tenant}
}

// Handler returns the same /api/v1/configs routes as the built-in server.
func (n *NacosAPI) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET "+listPath, n.list)
	mux.HandleFunc(itemPrefix, n.item)
	return mux
}

func (n *NacosAPI) list(w http.ResponseWriter, r *http.Request) {
	endpoint, err := n.endpoint("")
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	values := n.commonValues("")
	values.Set("pageNo", "1")
	values.Set("pageSize", "100")
	values.Set("search", "accurate")
	resp, err := n.client().Get(endpoint + "?" + values.Encode())
	if err != nil {
		http.Error(w, "nacos list: "+err.Error(), http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		http.Error(w, fmt.Sprintf("nacos list returned %s: %s", resp.Status, strings.TrimSpace(string(body))), http.StatusBadGateway)
		return
	}
	var result struct {
		TotalCount int `json:"totalCount"`
		PageItems  []struct {
			DataID string `json:"dataId"`
		} `json:"pageItems"`
	}
	if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodySize)).Decode(&result); err != nil {
		http.Error(w, "decode nacos list: "+err.Error(), http.StatusBadGateway)
		return
	}
	type summary struct {
		Key       string    `json:"key"`
		Version   uint64    `json:"version"`
		UpdatedAt time.Time `json:"updated_at"`
	}
	items := make([]summary, 0, len(result.PageItems))
	for _, item := range result.PageItems {
		e, err := n.fetch(r.Context(), item.DataID)
		if err != nil || e == nil {
			continue
		}
		items = append(items, summary{Key: e.Key, Version: e.Version, UpdatedAt: e.UpdatedAt})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	writeJSON(w, http.StatusOK, map[string]any{"keys": items})
}

func (n *NacosAPI) item(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, itemPrefix)
	if err := validateKey(key); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		e, err := n.fetch(r.Context(), key)
		if err != nil {
			http.Error(w, "nacos get: "+err.Error(), http.StatusBadGateway)
			return
		}
		if e == nil {
			http.Error(w, "config not found", http.StatusNotFound)
			return
		}
		w.Header().Set("X-Config-Version", strconv.FormatUint(e.Version, 10))
		writeJSON(w, http.StatusOK, e)
	case http.MethodPut:
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBodySize))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if !json.Valid(body) {
			http.Error(w, "config data must be valid JSON", http.StatusBadRequest)
			return
		}
		current, err := n.fetch(r.Context(), key)
		if err != nil {
			http.Error(w, "nacos get current: "+err.Error(), http.StatusBadGateway)
			return
		}
		version := uint64(1)
		if current != nil {
			version = current.Version + 1
		}
		wrapper := struct {
			Version uint64          `json:"version"`
			Data    json.RawMessage `json:"data"`
		}{Version: version, Data: body}
		content, err := json.Marshal(wrapper)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		if err := n.publish(r.Context(), key, content); err != nil {
			http.Error(w, "nacos publish: "+err.Error(), http.StatusBadGateway)
			return
		}
		// Nacos can briefly serve the previous content after a successful publish.
		// Poll until the new wrapper version is visible so the UI reports the version it saved.
		var e *Entry
		for i := 0; i < 20; i++ {
			e, err = n.fetch(r.Context(), key)
			if err == nil && e != nil && e.Version >= version {
				break
			}
			time.Sleep(100 * time.Millisecond)
		}
		if err != nil || e == nil || e.Version < version {
			if err == nil {
				err = fmt.Errorf("published config is not readable yet")
			}
			http.Error(w, "nacos read after publish: "+err.Error(), http.StatusBadGateway)
			return
		}
		w.Header().Set("X-Config-Version", strconv.FormatUint(e.Version, 10))
		writeJSON(w, http.StatusOK, e)
	case http.MethodDelete:
		if err := n.delete(r.Context(), key); err != nil {
			http.Error(w, "nacos delete: "+err.Error(), http.StatusBadGateway)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "key": key})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

// GetConfig returns one config center entry for server-side consumers.
func (n *NacosAPI) GetConfig(ctx context.Context, key string) (*Entry, error) {
	return n.fetch(ctx, key)
}

func (n *NacosAPI) fetch(ctx context.Context, key string) (*Entry, error) {
	backend := &NacosBackend{
		BaseURL:    n.BaseURL,
		Group:      n.Group,
		Tenant:     n.Tenant,
		HTTPClient: n.client(),
		Wait:       10 * time.Second,
	}
	return backend.Fetch(ctx, key, "")
}

// PublishConfig writes one config center entry for server-side release operations.
func (n *NacosAPI) PublishConfig(ctx context.Context, key string, content []byte) error {
	return n.publish(ctx, key, content)
}

func (n *NacosAPI) publish(ctx context.Context, key string, content []byte) error {
	endpoint, err := n.endpoint("")
	if err != nil {
		return err
	}
	values := n.commonValues(key)
	values.Set("type", "json")
	values.Set("content", string(content))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, strings.NewReader(values.Encode()))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := n.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

func (n *NacosAPI) delete(ctx context.Context, key string) error {
	endpoint, err := n.endpoint("")
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint+"?"+n.commonValues(key).Encode(), nil)
	if err != nil {
		return err
	}
	resp, err := n.client().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	return nil
}

func (n *NacosAPI) endpoint(suffix string) (string, error) {
	return (&NacosBackend{BaseURL: n.BaseURL}).endpoint(suffix)
}

func (n *NacosAPI) commonValues(key string) url.Values {
	return (&NacosBackend{Group: n.Group, Tenant: n.Tenant}).commonValues(key)
}

func (n *NacosAPI) client() *http.Client {
	if n.HTTPClient != nil {
		return n.HTTPClient
	}
	return &http.Client{Timeout: 10 * time.Second}
}
