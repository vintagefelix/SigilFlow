// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package configcenter

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Backend abstracts how configuration is read. Both the built-in HTTP service and Nacos implement this interface;
// business services depend only on Client and do not care which backend is used.
type Backend interface {
	// Fetch retrieves the current config. A non-empty version lets the backend long-poll; returning nil means no change or not found.
	Fetch(ctx context.Context, key, version string) (*Entry, error)
	// Watch waits for one change; returning nil means a timeout with no change.
	Watch(ctx context.Context, key string, current *Entry, wait time.Duration) (*Entry, error)
}

// HTTPBackend talks to the project's built-in zero-dependency configserver.
type HTTPBackend struct {
	URL        string
	HTTPClient *http.Client
	Wait       time.Duration
}

func (b *HTTPBackend) Fetch(ctx context.Context, key, version string) (*Entry, error) {
	base := strings.TrimRight(b.URL, "/")
	if base == "" {
		return nil, fmt.Errorf("config center URL is empty")
	}
	reqURL := base + itemPrefix + url.PathEscape(key)
	values := url.Values{}
	if version != "" {
		values.Set("version", version)
		values.Set("wait", b.Wait.String())
		reqURL += "?" + values.Encode()
	}
	reqCtx, cancel := context.WithTimeout(ctx, b.Wait+5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusNotModified, http.StatusNotFound:
		return nil, nil
	case http.StatusOK:
		var e Entry
		if err := json.NewDecoder(io.LimitReader(resp.Body, maxBodySize)).Decode(&e); err != nil {
			return nil, fmt.Errorf("decode config response: %w", err)
		}
		if e.Key != key {
			return nil, fmt.Errorf("config key mismatch: got %q, want %q", e.Key, key)
		}
		return &e, nil
	default:
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("config center returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
}

func (b *HTTPBackend) Watch(ctx context.Context, key string, current *Entry, wait time.Duration) (*Entry, error) {
	version := "0"
	if current != nil {
		version = strconv.FormatUint(current.Version, 10)
	}
	copyBackend := *b
	copyBackend.Wait = wait
	return copyBackend.Fetch(ctx, key, version)
}

func (b *HTTPBackend) httpClient() *http.Client {
	if b.HTTPClient != nil {
		return b.HTTPClient
	}
	return &http.Client{Timeout: b.Wait + 5*time.Second}
}

// NacosBackend uses the Nacos Open API and does not depend on the Go SDK.
// key maps to the Nacos dataId; group/tenant correspond to the Nacos group/tenant respectively.
type NacosBackend struct {
	BaseURL    string // for example http://127.0.0.1:8848/nacos
	Group      string
	Tenant     string
	HTTPClient *http.Client
	Wait       time.Duration
}

func (b *NacosBackend) Fetch(ctx context.Context, key, _ string) (*Entry, error) {
	endpoint, err := b.endpoint("")
	if err != nil {
		return nil, err
	}
	values := b.commonValues(key)
	reqURL := endpoint + "?" + values.Encode()
	reqCtx, cancel := context.WithTimeout(ctx, b.wait()+5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodGet, reqURL, nil)
	if err != nil {
		return nil, err
	}
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return nil, nil
	}
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("nacos returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	content, err := io.ReadAll(io.LimitReader(resp.Body, maxBodySize))
	if err != nil {
		return nil, err
	}
	return parseNacosContent(key, content)
}

func (b *NacosBackend) Watch(ctx context.Context, key string, current *Entry, wait time.Duration) (*Entry, error) {
	endpoint, err := b.endpoint("listener")
	if err != nil {
		return nil, err
	}
	group := b.Group
	if group == "" {
		group = "DEFAULT_GROUP"
	}
	checksum := ""
	if current != nil {
		checksum = current.Checksum
	}
	// Nacos' v1 listener protocol expects a single Listening-Configs form field:
	// dataId \x02 group \x02 contentMD5 [\x02 tenant]. url.Values.Encode escapes
	// the control characters for form transport; Nacos decodes them server-side.
	listening := key + "\x02" + group + "\x02" + checksum
	if b.Tenant != "" {
		listening += "\x02" + b.Tenant
	}
	// The v1 protocol terminates every config line with \x01. Without it Nacos
	// accepts the request but never registers the probe, so changes are not pushed.
	listening += "\x01"
	values := url.Values{}
	values.Set("Listening-Configs", listening)
	values.Set("longPullingTimeout", strconv.FormatInt(wait.Milliseconds(), 10))
	reqCtx, cancel := context.WithTimeout(ctx, wait+5*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, endpoint, strings.NewReader(values.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	req.Header.Set("Long-Pulling-Timeout", strconv.FormatInt(wait.Milliseconds(), 10))
	resp, err := b.httpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("nacos listener returned %s: %s", resp.Status, strings.TrimSpace(string(body)))
	}
	changed, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if len(strings.TrimSpace(string(changed))) == 0 {
		return nil, nil
	}
	return b.Fetch(ctx, key, "")
}

func (b *NacosBackend) endpoint(suffix string) (string, error) {
	base := strings.TrimRight(b.BaseURL, "/")
	if base == "" {
		return "", fmt.Errorf("nacos URL is empty")
	}
	if !strings.HasSuffix(base, "/nacos") {
		base += "/nacos"
	}
	base += "/v1/cs/configs"
	if suffix != "" {
		base += "/" + suffix
	}
	return base, nil
}

func (b *NacosBackend) commonValues(key string) url.Values {
	values := url.Values{}
	values.Set("dataId", key)
	group := b.Group
	if group == "" {
		group = "DEFAULT_GROUP"
	}
	values.Set("group", group)
	if b.Tenant != "" {
		values.Set("tenant", b.Tenant)
	}
	return values
}

func (b *NacosBackend) wait() time.Duration {
	if b.Wait > 0 {
		return b.Wait
	}
	return 30 * time.Second
}

func (b *NacosBackend) httpClient() *http.Client {
	if b.HTTPClient != nil {
		return b.HTTPClient
	}
	return &http.Client{Timeout: b.wait() + 5*time.Second}
}

// parseNacosContent supports two formats:
// 1) {"version":3,"data":{...}}  explicit version, convenient for auditing;
// 2) storing the business config JSON directly, in which case the version is generated from a content hash.
func parseNacosContent(key string, content []byte) (*Entry, error) {
	if !json.Valid(content) {
		return nil, fmt.Errorf("nacos config %q is not valid JSON", key)
	}
	sum := md5.Sum(content)
	checksum := hex.EncodeToString(sum[:])
	var wrapper struct {
		Version uint64          `json:"version"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(content, &wrapper); err == nil && wrapper.Version > 0 && len(wrapper.Data) > 0 {
		return &Entry{
			Key:       key,
			Data:      wrapper.Data,
			Version:   wrapper.Version,
			UpdatedAt: time.Now(),
			Checksum:  checksum,
		}, nil
	}
	h := fnv.New64a()
	_, _ = h.Write(content)
	return &Entry{
		Key:       key,
		Data:      append(json.RawMessage(nil), content...),
		Version:   h.Sum64(),
		UpdatedAt: time.Now(),
		Checksum:  checksum,
	}, nil
}
