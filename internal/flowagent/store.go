// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package flowagent

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"sync"
)

var (
	// Tags may contain mixed-case letters (for example "infoInfo"),
	// digits and '-'. Underscores/dots are intentionally excluded.
	tagPattern       = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]{0,63}$`)
	bodyFieldPattern = regexp.MustCompile(`^[A-Za-z][A-Za-z0-9_]*$`)
	validOps         = map[string]bool{
		"eq": true, "ne": true, "contains": true, "prefix": true, "suffix": true,
		"regex": true, "in": true, "not_in": true, "exists": true, "not_exists": true,
	}
)

// Store holds the tag -> Route mapping. All writes go through Apply,
// ensuring "modify state -> build snapshot -> push" runs serially in the caller.
type Store struct {
	mu     sync.RWMutex
	routes map[string]*Route
	path   string // optional: JSON persistence path
}

func NewStore(persistencePath string) (*Store, error) {
	s := &Store{routes: make(map[string]*Route), path: persistencePath}
	if persistencePath != "" {
		if err := s.load(); err != nil && !os.IsNotExist(err) {
			return nil, fmt.Errorf("load routes: %w", err)
		}
	}
	return s, nil
}

func (s *Store) load() error {
	b, err := os.ReadFile(s.path)
	if err != nil {
		return err
	}
	var routes []*Route
	if err := json.Unmarshal(b, &routes); err != nil {
		return fmt.Errorf("decode routes: %w", err)
	}
	for _, r := range routes {
		if r == nil || r.Tag == "" {
			continue
		}
		applyRouteDefaults(r)
		s.routes[r.Tag] = r
	}
	return nil
}

func (s *Store) Save() error {
	if s.path == "" {
		return nil
	}
	s.mu.RLock()
	routes := make([]*Route, 0, len(s.routes))
	for _, r := range s.routes {
		routes = append(routes, r)
	}
	s.mu.RUnlock()
	sort.Slice(routes, func(i, j int) bool { return routes[i].Tag < routes[j].Tag })

	b, err := json.MarshalIndent(routes, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}

func applyRouteDefaults(r *Route) {
	if r.TimeoutMS == 0 {
		r.TimeoutMS = defaultTimeoutMS
	}
	if r.Retries == 0 {
		r.Retries = defaultRetries
	}
}

// Validate checks the tag and target configuration.
func Validate(r *Route) error {
	if r == nil {
		return fmt.Errorf("route is nil")
	}
	if !tagPattern.MatchString(r.Tag) {
		return fmt.Errorf("invalid tag %q: use letters, digits and '-' (max 64 chars)", r.Tag)
	}
	if len(r.Targets) == 0 {
		return fmt.Errorf("tag %q has no targets", r.Tag)
	}
	var total uint32
	for i, t := range r.Targets {
		if t.Service == "" {
			return fmt.Errorf("target[%d] has empty service", i)
		}
		if t.Port == 0 || t.Port > 65535 {
			return fmt.Errorf("target[%d] has invalid port %d", i, t.Port)
		}
		if t.Weight == 0 {
			return fmt.Errorf("target[%d] has zero weight", i)
		}
		total += t.Weight
		for j, c := range t.Match {
			if err := validateCondition(c); err != nil {
				return fmt.Errorf("target[%d].match[%d]: %w", i, j, err)
			}
		}
	}
	if total == 0 {
		return fmt.Errorf("tag %q total weight is zero", r.Tag)
	}
	if pol := r.Selector; pol != nil {
		if pol.MinConfidence < 0 || pol.MinConfidence > 1 {
			return fmt.Errorf("tag %q selector min_confidence must be between 0 and 1", r.Tag)
		}
		switch pol.Fallback {
		case "", "weight", "first":
		default:
			return fmt.Errorf("tag %q selector fallback must be weight or first", r.Tag)
		}
		ids := make(map[string]bool, len(pol.Capabilities))
		for _, c := range pol.Capabilities {
			if c.ID == "" {
				return fmt.Errorf("tag %q selector has a capability with an empty id", r.Tag)
			}
			if ids[c.ID] {
				return fmt.Errorf("tag %q selector has duplicate capability %q", r.Tag, c.ID)
			}
			ids[c.ID] = true
		}
		for i, t := range r.Targets {
			if t.Capability != "" && !ids[t.Capability] {
				return fmt.Errorf("target[%d] references unknown capability %q", i, t.Capability)
			}
		}
	}
	return nil
}

func validateCondition(c MatchCondition) error {
	switch c.Source {
	case "", "header", "body":
	default:
		return fmt.Errorf("invalid source %q: use header or body", c.Source)
	}
	if c.Name == "" {
		return fmt.Errorf("empty match name")
	}
	if c.Source == "body" && !bodyFieldPattern.MatchString(c.Name) {
		return fmt.Errorf("invalid body field %q: use a top-level JSON field name", c.Name)
	}
	if !validOps[c.Op] {
		return fmt.Errorf("invalid op %q", c.Op)
	}
	switch c.Op {
	case "eq", "ne", "contains", "prefix", "suffix", "regex":
		if c.Value == "" {
			return fmt.Errorf("op %q requires value", c.Op)
		}
		if c.Op == "regex" {
			if _, err := regexp.Compile(c.Value); err != nil {
				return fmt.Errorf("invalid regex: %w", err)
			}
		}
	case "in", "not_in":
		if len(c.Values) == 0 {
			return fmt.Errorf("op %q requires values", c.Op)
		}
	}
	return nil
}

func (s *Store) Get(tag string) (*Route, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.routes[tag]
	return r, ok
}

// List returns a copy sorted by tag.
func (s *Store) List() []*Route {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]*Route, 0, len(s.routes))
	for _, r := range s.routes {
		copyRoute := *r
		copyRoute.Targets = append([]Target(nil), r.Targets...)
		out = append(out, &copyRoute)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag < out[j].Tag })
	return out
}

func (s *Store) Set(r *Route) error {
	if err := Validate(r); err != nil {
		return err
	}
	applyRouteDefaults(r)
	s.mu.Lock()
	s.routes[r.Tag] = r
	s.mu.Unlock()
	return nil
}

func (s *Store) Delete(tag string) {
	s.mu.Lock()
	delete(s.routes, tag)
	s.mu.Unlock()
}
