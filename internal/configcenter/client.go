// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"
)

// ClientConfig holds the parameters for business services to connect to the config center.
type ClientConfig struct {
	URL         string        // config center URL; when empty, read the CONFIG_CENTER_URL env var
	Backend     Backend       // optional custom backend; when empty, created automatically from BackendKind
	BackendKind string        // builtin (default) or nacos; can also be set via CONFIG_CENTER_BACKEND
	NacosGroup  string        // Nacos group, defaults to DEFAULT_GROUP; can also be set via NACOS_GROUP
	NacosTenant string        // Nacos tenant/namespace; can also be set via NACOS_TENANT
	Key         string        // key read by this service (maps to dataId under Nacos)
	CacheDir    string        // local cache directory; start from cache when the center is unavailable
	HTTPClient  *http.Client  // optional custom HTTP client
	Wait        time.Duration // long-poll timeout, default 30s
	OnChange    func(*Entry)  // config change callback; the argument is nil on deletion
	Log         *log.Logger
}

// Client is a config center client with a local cache. Business services depend only on it; the backend can be swapped for Nacos.
type Client struct {
	cfg     ClientConfig
	backend Backend
	mu      sync.RWMutex
	entry   *Entry
	lastErr error
}

var unsafeKeyChars = regexp.MustCompile(`[^A-Za-z0-9_.-]+`)

// New creates the client, reads the local cache first, then tries one fetch from the backend.
// An unavailable backend is only logged as an error and does not fail business process startup.
func New(cfg ClientConfig) *Client {
	if cfg.Wait <= 0 {
		cfg.Wait = 30 * time.Second
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: cfg.Wait + 5*time.Second}
	}
	if cfg.Log == nil {
		cfg.Log = log.Default()
	}
	backend := cfg.Backend
	if backend == nil {
		backend = newDefaultBackend(cfg)
	}
	c := &Client{cfg: cfg, backend: backend}
	c.loadCache()
	if backend != nil && cfg.Key != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := c.Refresh(ctx); err != nil {
			c.setError(err)
			cfg.Log.Printf("config backend initial fetch failed for %q: %v (using cache)", cfg.Key, err)
		}
	} else if cfg.Key == "" {
		c.setError(fmt.Errorf("config key is empty"))
	}
	return c
}

func newDefaultBackend(cfg ClientConfig) Backend {
	rawURL := cfg.URL
	if rawURL == "" {
		rawURL = os.Getenv("CONFIG_CENTER_URL")
	}
	if rawURL == "" {
		return nil
	}
	kind := cfg.BackendKind
	if kind == "" {
		kind = os.Getenv("CONFIG_CENTER_BACKEND")
	}
	if kind == "" {
		kind = "builtin"
	}
	switch strings.ToLower(kind) {
	case "builtin", "http":
		return &HTTPBackend{URL: rawURL, HTTPClient: cfg.HTTPClient, Wait: cfg.Wait}
	case "nacos":
		group := cfg.NacosGroup
		if group == "" {
			group = os.Getenv("NACOS_GROUP")
		}
		tenant := cfg.NacosTenant
		if tenant == "" {
			tenant = os.Getenv("NACOS_TENANT")
		}
		return &NacosBackend{
			BaseURL:    rawURL,
			Group:      group,
			Tenant:     tenant,
			HTTPClient: cfg.HTTPClient,
			Wait:       cfg.Wait,
		}
	default:
		cfg.Log.Printf("unknown config backend %q; config center disabled", kind)
		return nil
	}
}

// Enabled reports whether a usable config backend is configured.
func (c *Client) Enabled() bool { return c.backend != nil }

func (c *Client) Key() string { return c.cfg.Key }

func (c *Client) Entry() *Entry {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return cloneEntry(c.entry)
}

func (c *Client) LastError() error {
	c.mu.RLock()
	defer c.mu.RUnlock()
	return c.lastErr
}

// JSON decodes the current config data into the target structure.
func (c *Client) JSON(v any) error {
	e := c.Entry()
	if e == nil {
		return fmt.Errorf("no config for key %q", c.cfg.Key)
	}
	return json.Unmarshal(e.Data, v)
}

// Check probes the configured backend without mutating the cached entry.
// Readiness probes use it to detect an unreachable config center.
func (c *Client) Check(ctx context.Context) error {
	if !c.Enabled() {
		return fmt.Errorf("config center disabled for key %q", c.cfg.Key)
	}
	_, err := c.backend.Fetch(ctx, c.cfg.Key, "")
	return err
}

// Refresh fetches the current version from the backend.
func (c *Client) Refresh(ctx context.Context) error {
	e, err := c.backend.Fetch(ctx, c.cfg.Key, "")
	if err != nil {
		return err
	}
	c.apply(e)
	c.setError(nil)
	return nil
}

// Watch continuously long-polls for config changes until ctx is done.
func (c *Client) Watch(ctx context.Context) {
	if !c.Enabled() || c.cfg.Key == "" {
		return
	}
	for {
		e, err := c.backend.Watch(ctx, c.cfg.Key, c.Entry(), c.cfg.Wait)
		if err == nil {
			c.setError(nil)
			if e != nil {
				c.apply(e)
			}
			continue
		}
		c.setError(err)
		c.cfg.Log.Printf("config backend watch %q failed: %v", c.cfg.Key, err)
		select {
		case <-ctx.Done():
			return
		case <-time.After(3 * time.Second):
		}
	}
}

// apply updates the local cache and fires the change callback; called only when the version really changes.
func (c *Client) apply(e *Entry) {
	c.mu.Lock()
	changed := false
	if e == nil {
		changed = c.entry != nil
		c.entry = nil
	} else if c.entry == nil || e.Version != c.entry.Version || !bytes.Equal(e.Data, c.entry.Data) {
		c.entry = cloneEntry(e)
		changed = true
	}
	onChange := c.cfg.OnChange
	c.mu.Unlock()
	if changed {
		c.saveCache(e)
		if onChange != nil {
			onChange(e)
		}
	}
}

func (c *Client) setError(err error) {
	c.mu.Lock()
	c.lastErr = err
	c.mu.Unlock()
}

func (c *Client) cachePath() string {
	if c.cfg.CacheDir == "" || c.cfg.Key == "" {
		return ""
	}
	name := unsafeKeyChars.ReplaceAllString(c.cfg.Key, "_")
	return filepath.Join(c.cfg.CacheDir, name+".json")
}

func (c *Client) loadCache() {
	path := c.cachePath()
	if path == "" {
		return
	}
	b, err := os.ReadFile(path)
	if err != nil {
		return
	}
	var e Entry
	if err := json.Unmarshal(b, &e); err != nil {
		c.cfg.Log.Printf("ignore invalid config cache %s: %v", path, err)
		return
	}
	if e.Key != c.cfg.Key {
		return
	}
	c.mu.Lock()
	c.entry = &e
	c.mu.Unlock()
}

func (c *Client) saveCache(e *Entry) {
	path := c.cachePath()
	if path == "" {
		return
	}
	if e == nil {
		_ = os.Remove(path)
		return
	}
	b, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return
	}
	_ = os.Rename(tmp, path)
}
