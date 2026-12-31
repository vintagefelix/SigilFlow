// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"sync"
)

// Config configures the standalone REST route registry.
type Config struct {
	RESTAddr        string
	PersistencePath string
}

// Server exposes the tag route table over REST for local development.
// Clusters use the config center directly; each Pod's flow-agent polls the same keys.
type Server struct {
	cfg     Config
	store   *Store
	mu      sync.Mutex
	version uint64
}

func New(cfg Config) (*Server, error) {
	store, err := NewStore(cfg.PersistencePath)
	if err != nil {
		return nil, err
	}
	s := &Server{cfg: cfg, store: store}
	if err := s.Publish(); err != nil {
		return nil, err
	}
	return s, nil
}

// Publish persists the route table and bumps the version.
func (s *Server) Publish() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.version++
	if err := s.store.Save(); err != nil {
		return fmt.Errorf("persist routes: %w", err)
	}
	return nil
}

func (s *Server) Version() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return "v" + strconv.FormatUint(s.version, 10)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, err error) {
	writeJSON(w, code, map[string]string{"error": err.Error()})
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok", "version": s.Version()})
	})

	mux.HandleFunc("GET /api/v1/version", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"version": s.Version()})
	})

	mux.HandleFunc("GET /api/v1/tags", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, s.store.List())
	})

	mux.HandleFunc("GET /api/v1/tags/{tag}", func(w http.ResponseWriter, r *http.Request) {
		route, ok := s.store.Get(r.PathValue("tag"))
		if !ok {
			writeError(w, http.StatusNotFound, fmt.Errorf("tag %q not found", r.PathValue("tag")))
			return
		}
		writeJSON(w, http.StatusOK, route)
	})

	mux.HandleFunc("PUT /api/v1/tags/{tag}", func(w http.ResponseWriter, r *http.Request) {
		tag := r.PathValue("tag")
		var route Route
		if err := json.NewDecoder(r.Body).Decode(&route); err != nil {
			writeError(w, http.StatusBadRequest, fmt.Errorf("decode body: %w", err))
			return
		}
		route.Tag = tag
		if err := s.store.Set(&route); err != nil {
			writeError(w, http.StatusBadRequest, err)
			return
		}
		if err := s.Publish(); err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"route": route, "version": s.Version()})
	})

	mux.HandleFunc("DELETE /api/v1/tags/{tag}", func(w http.ResponseWriter, r *http.Request) {
		tag := r.PathValue("tag")
		_, ok := s.store.Get(tag)
		if !ok {
			writeError(w, http.StatusNotFound, fmt.Errorf("tag %q not found", tag))
			return
		}
		s.store.Delete(tag)
		if err := s.Publish(); err != nil {
			writeError(w, http.StatusInternalServerError, err)
			return
		}
		writeJSON(w, http.StatusOK, map[string]string{"deleted": tag, "version": s.Version()})
	})

	return mux
}

func (s *Server) RunREST(ctx context.Context) error {
	httpSrv := &http.Server{Addr: s.cfg.RESTAddr, Handler: s.Handler()}
	go func() {
		<-ctx.Done()
		_ = httpSrv.Shutdown(context.Background())
	}()
	log.Printf("REST API listening on %s", s.cfg.RESTAddr)
	if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		return fmt.Errorf("serve rest: %w", err)
	}
	return nil
}
