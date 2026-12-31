// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
// Package configcenter provides a lightweight config management service: it stores arbitrary JSON by key,
// increments the version on every change, and supports long polling; clients have a local cache, so an unavailable config center does not affect business processes.
package configcenter

import (
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

const (
	maxBodySize = 1 << 20
	listPath    = "/api/v1/configs"
	itemPrefix  = "/api/v1/configs/"
)

// Entry is the current version of a config item.
type Entry struct {
	Key       string          `json:"key"`
	Data      json.RawMessage `json:"data"`
	Version   uint64          `json:"version"`
	UpdatedAt time.Time       `json:"updated_at"`
	Deleted   bool            `json:"deleted,omitempty"`
	Checksum  string          `json:"checksum,omitempty"` // used for Nacos long polling, ignored by the built-in backend
}

type stateFile struct {
	Entries map[string]*Entry `json:"entries"`
}

// ServerConfig is the config center server-side configuration.
type ServerConfig struct {
	StatePath   string        // JSON persistence path; empty means no persistence to disk
	WaitTimeout time.Duration // default long-poll timeout
	Log         *log.Logger
}

// Server holds all config items and wakes long-poll requests on changes.
type Server struct {
	mu        sync.RWMutex
	entries   map[string]*Entry
	statePath string
	wait      time.Duration
	log       *log.Logger
	notify    chan struct{}
}

func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.WaitTimeout <= 0 {
		cfg.WaitTimeout = 30 * time.Second
	}
	if cfg.Log == nil {
		cfg.Log = log.Default()
	}
	s := &Server{
		entries:   make(map[string]*Entry),
		statePath: cfg.StatePath,
		wait:      cfg.WaitTimeout,
		log:       cfg.Log,
		notify:    make(chan struct{}),
	}
	if cfg.StatePath == "" {
		return s, nil
	}
	b, err := os.ReadFile(cfg.StatePath)
	if os.IsNotExist(err) {
		return s, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read config state: %w", err)
	}
	if len(b) == 0 {
		return s, nil
	}
	var state stateFile
	if err := json.Unmarshal(b, &state); err != nil {
		return nil, fmt.Errorf("parse config state: %w", err)
	}
	for key, e := range state.Entries {
		if e == nil || e.Key != key {
			continue
		}
		s.entries[key] = e
	}
	return s, nil
}

// Seed writes initial config only when the key does not exist; it does not overwrite persisted changes.
func (s *Server) Seed(seed map[string]json.RawMessage) error {
	for key, data := range seed {
		if _, ok := s.Get(key); ok {
			continue
		}
		if _, err := s.Set(key, data); err != nil {
			return fmt.Errorf("seed %q: %w", key, err)
		}
	}
	return nil
}

func (s *Server) Get(key string) (*Entry, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	e, ok := s.entries[key]
	if !ok || e.Deleted {
		return nil, false
	}
	return cloneEntry(e), true
}

// Set writes config and returns the new version.
func (s *Server) Set(key string, data json.RawMessage) (*Entry, error) {
	if err := validateKey(key); err != nil {
		return nil, err
	}
	if len(data) == 0 || !json.Valid(data) {
		return nil, fmt.Errorf("config data for %q must be valid JSON", key)
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	prev := s.entries[key]
	version := uint64(1)
	if prev != nil {
		version = prev.Version + 1
	}
	e := &Entry{
		Key:       key,
		Data:      append(json.RawMessage(nil), data...),
		Version:   version,
		UpdatedAt: time.Now(),
	}
	s.entries[key] = e
	if err := s.saveLocked(); err != nil {
		if prev == nil {
			delete(s.entries, key)
		} else {
			s.entries[key] = prev
		}
		return nil, err
	}
	s.broadcastLocked()
	s.log.Printf("config set %s version=%d bytes=%d", key, version, len(data))
	return cloneEntry(e), nil
}

// Delete writes a deletion marker so long-poll clients can also observe deletions.
func (s *Server) Delete(key string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	prev, ok := s.entries[key]
	if !ok || prev.Deleted {
		return fmt.Errorf("config %q not found", key)
	}
	e := &Entry{Key: key, Version: prev.Version + 1, UpdatedAt: time.Now(), Deleted: true}
	s.entries[key] = e
	if err := s.saveLocked(); err != nil {
		s.entries[key] = prev
		return err
	}
	s.broadcastLocked()
	return nil
}

func (s *Server) saveLocked() error {
	if s.statePath == "" {
		return nil
	}
	b, err := json.MarshalIndent(stateFile{Entries: s.entries}, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.statePath), 0o755); err != nil {
		return err
	}
	tmp := s.statePath + ".tmp"
	if err := os.WriteFile(tmp, b, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.statePath)
}

func (s *Server) broadcastLocked() {
	close(s.notify)
	s.notify = make(chan struct{})
}

func cloneEntry(e *Entry) *Entry {
	if e == nil {
		return nil
	}
	c := *e
	c.Data = append(json.RawMessage(nil), e.Data...)
	return &c
}

func validateKey(key string) error {
	if key == "" || len(key) > 256 {
		return fmt.Errorf("invalid config key %q", key)
	}
	for _, part := range strings.Split(key, "/") {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("invalid config key %q", key)
		}
		for _, c := range part {
			if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || strings.ContainsRune("_.-:", c)) {
				return fmt.Errorf("invalid config key %q", key)
			}
		}
	}
	return nil
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET "+listPath, s.list)
	mux.HandleFunc(itemPrefix, s.item)
	return mux
}

func (s *Server) list(w http.ResponseWriter, _ *http.Request) {
	type summary struct {
		Key       string    `json:"key"`
		Version   uint64    `json:"version"`
		UpdatedAt time.Time `json:"updated_at"`
	}
	s.mu.RLock()
	items := make([]summary, 0, len(s.entries))
	for key, e := range s.entries {
		if e.Deleted {
			continue
		}
		items = append(items, summary{Key: key, Version: e.Version, UpdatedAt: e.UpdatedAt})
	}
	s.mu.RUnlock()
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	writeJSON(w, http.StatusOK, map[string]any{"keys": items})
}

func (s *Server) item(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, itemPrefix)
	if err := validateKey(key); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch r.Method {
	case http.MethodGet:
		s.getItem(w, r, key)
	case http.MethodPut:
		b, err := io.ReadAll(io.LimitReader(r.Body, maxBodySize))
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		e, err := s.Set(key, b)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		writeJSON(w, http.StatusOK, e)
	case http.MethodDelete:
		if err := s.Delete(key); err != nil {
			http.Error(w, err.Error(), http.StatusNotFound)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"deleted": true, "key": key})
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
	}
}

func (s *Server) getItem(w http.ResponseWriter, r *http.Request, key string) {
	query := r.URL.Query()
	wait := s.wait
	if raw := query.Get("wait"); raw != "" {
		d, err := time.ParseDuration(raw)
		if err != nil || d <= 0 {
			http.Error(w, "invalid wait duration", http.StatusBadRequest)
			return
		}
		wait = d
	}
	if wait > 2*time.Minute {
		wait = 2 * time.Minute
	}
	var version uint64
	if raw := query.Get("version"); raw != "" {
		v, err := strconv.ParseUint(raw, 10, 64)
		if err != nil {
			http.Error(w, "invalid version", http.StatusBadRequest)
			return
		}
		version = v
	}

	timer := time.NewTimer(wait)
	defer timer.Stop()
	for {
		s.mu.RLock()
		e, ok := s.entries[key]
		notify := s.notify
		s.mu.RUnlock()
		if !ok || e.Deleted {
			http.Error(w, "config not found", http.StatusNotFound)
			return
		}
		if e.Version != version {
			w.Header().Set("X-Config-Version", strconv.FormatUint(e.Version, 10))
			writeJSON(w, http.StatusOK, cloneEntry(e))
			return
		}
		// When version is not specified this is a normal read and does not block.
		if query.Get("version") == "" {
			w.Header().Set("X-Config-Version", strconv.FormatUint(e.Version, 10))
			writeJSON(w, http.StatusOK, cloneEntry(e))
			return
		}
		select {
		case <-notify:
		case <-timer.C:
			w.WriteHeader(http.StatusNotModified)
			return
		case <-r.Context().Done():
			return
		}
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
