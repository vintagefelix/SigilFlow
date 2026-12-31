// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

// heatmapSummary exposes observed tag latency/errors and catalog/route drift.
func (s *HTTPServer) heatmapSummary(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	window, err := parseOpsWindow(r.URL.Query().Get("window"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	heat, err := s.pg.GetTagHeatmap(r.Context(), window)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	declared := declaredCatalogTags(s.configRaw(r, CatalogKey))
	routed := activeRouteTags(s.configRaw(r, RoutesKey))
	writeJSON(w, http.StatusOK, pgstore.HeatmapSummary{
		WindowHours: int(window.Hours()),
		Tags:        heat,
		Drift:       pgstore.ComputeDrift(declared, routed, heat),
		Declared:    declared,
		Routed:      routed,
	})
}

// configRaw reads one config center entry whether the backend is Nacos or the
// generic HTTP proxy / built-in config server.
func (s *HTTPServer) configRaw(r *http.Request, key string) []byte {
	if s.nacosAPI != nil {
		if entry, err := s.nacosAPI.GetConfig(r.Context(), key); err == nil && entry != nil && !entry.Deleted {
			return entry.Data
		}
		return nil
	}
	if s.configAPI == nil {
		return nil
	}
	rec := httptest.NewRecorder()
	s.configAPI.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/v1/configs/"+key, nil))
	if rec.Code != http.StatusOK {
		return nil
	}
	var entry struct {
		Data json.RawMessage `json:"data"`
	}
	if json.Unmarshal(rec.Body.Bytes(), &entry) != nil {
		return nil
	}
	return entry.Data
}

func declaredCatalogTags(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	var cat struct {
		Tags  []struct{ Name string `json:"name"` } `json:"tags"`
		Flows []struct {
			Graph struct {
				Edges []struct{ TagID string `json:"tagId"` } `json:"edges"`
			} `json:"graph"`
		} `json:"_flows"`
	}
	if json.Unmarshal(raw, &cat) != nil {
		return nil
	}
	byID := map[string]string{}
	set := map[string]bool{}
	for _, t := range cat.Tags {
		if t.Name != "" {
			set[t.Name] = true
		}
	}
	var catWithIDs struct {
		Tags []struct {
			ID   string `json:"id"`
			Name string `json:"name"`
		} `json:"tags"`
	}
	if json.Unmarshal(raw, &catWithIDs) == nil {
		for _, t := range catWithIDs.Tags {
			if t.ID != "" && t.Name != "" {
				byID[t.ID] = t.Name
			}
		}
	}
	for _, f := range cat.Flows {
		for _, e := range f.Graph.Edges {
			if name := byID[e.TagID]; name != "" {
				set[name] = true
			}
		}
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}

func activeRouteTags(raw []byte) []string {
	if len(raw) == 0 {
		return nil
	}
	var routes []struct {
		Tag     string `json:"tag"`
		Enabled *bool  `json:"enabled"`
		Targets []any  `json:"targets"`
	}
	if json.Unmarshal(raw, &routes) != nil {
		return nil
	}
	set := map[string]bool{}
	for _, rt := range routes {
		if rt.Tag == "" || (rt.Enabled != nil && !*rt.Enabled) || len(rt.Targets) == 0 {
			continue
		}
		set[strings.TrimSpace(rt.Tag)] = true
	}
	out := make([]string, 0, len(set))
	for t := range set {
		out = append(out, t)
	}
	sort.Strings(out)
	return out
}
