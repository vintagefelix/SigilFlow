// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httptest"
	"sort"
	"strconv"
	"strings"

	"github.com/vintagefelix/sigilflow/internal/pgstore"
)

type releaseTag struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Producer string `json:"producer"`
	Slot     string `json:"slot"`
}

type releaseInterface struct {
	ID     string `json:"id"`
	Name   string `json:"name"`
	Path   string `json:"path"`
	Method string `json:"method"`
}

type releaseService struct {
	ID         string             `json:"id"`
	Name       string             `json:"name"`
	Address    string             `json:"address"`
	Port       int                `json:"port"`
	Interfaces []releaseInterface `json:"interfaces"`
}

type releaseNode struct {
	ID        string `json:"id"`
	Type      string `json:"type"`
	ServiceID string `json:"serviceId"`
	Label     string `json:"label"`
}

type releaseEdge struct {
	ID          string `json:"id"`
	Type        string `json:"type"`
	From        string `json:"from"`
	To          string `json:"to"`
	TagID       string `json:"tagId"`
	InterfaceID string `json:"interfaceId"`
	Weight      int    `json:"weight"`
	Enabled     *bool  `json:"enabled"`
	Conditions  []any  `json:"conditions"`
}

type releaseFlow struct {
	ID   string `json:"id"`
	Name string `json:"name"`
	Graph struct {
		Nodes []releaseNode `json:"nodes"`
		Edges []releaseEdge `json:"edges"`
	} `json:"graph"`
}

type releaseCatalog struct {
	Version      int              `json:"version"`
	GraphVersion int              `json:"graphVersion"`
	Tags         []releaseTag     `json:"tags"`
	Services     []releaseService `json:"services"`
	Flows        []releaseFlow    `json:"_flows"`
}

type releaseRoute struct {
	Tag       string           `json:"tag"`
	Targets   []map[string]any `json:"targets"`
	TimeoutMS int              `json:"timeout_ms"`
	Retries   int              `json:"retries"`
	Enabled   *bool            `json:"enabled"`
}

// ReleaseDiff summarizes the differences between two catalog/route snapshots.
type ReleaseDiff struct {
	FromID          int64    `json:"from_id"`
	ToID            int64    `json:"to_id"`
	FromVersion     uint64   `json:"from_version"`
	ToVersion       uint64   `json:"to_version"`
	AddedFlows      []string `json:"added_flows"`
	RemovedFlows    []string `json:"removed_flows"`
	ChangedFlows    []string `json:"changed_flows"`
	AddedTags       []string `json:"added_tags"`
	RemovedTags     []string `json:"removed_tags"`
	AddedRoutes     []string `json:"added_routes"`
	RemovedRoutes   []string `json:"removed_routes"`
	ChangedRoutes   []string `json:"changed_routes"`
	InFlightRunning int      `json:"in_flight_running"`
	Summary         []string `json:"summary"`
}

// ShadowValidation is the dry-run result of a proposed release.
type ShadowValidation struct {
	Valid           bool              `json:"valid"`
	Errors          []string          `json:"errors"`
	Warnings        []string          `json:"warnings"`
	Flows           int               `json:"flows"`
	Edges           int               `json:"edges"`
	Tags            int               `json:"tags"`
	Routes          int               `json:"routes"`
	RecentByFlow    map[string]int    `json:"recent_by_flow"`
	RecentTotal     int               `json:"recent_total"`
	AffectedRecent  int               `json:"affected_recent"`
	ChangedFlows    []string          `json:"changed_flows"`
	ChangedRoutes   []string          `json:"changed_routes"`
}

type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

// withReleaseRecording snapshots every successful routes-k8s PUT together with
// the current catalog-k8s entry, so every /design deployment becomes a revision.
func (s *HTTPServer) withReleaseRecording(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/api/v1/configs/"+RoutesKey || s.pg == nil {
			next.ServeHTTP(w, r)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 4<<20))
		if err != nil {
			http.Error(w, "read routes: "+err.Error(), http.StatusBadRequest)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		next.ServeHTTP(rec, r)
		if rec.status < 200 || rec.status >= 300 {
			return
		}
		catalog := s.configRaw(r, CatalogKey)
		if len(catalog) == 0 {
			return
		}
		var catMeta struct {
			Version      int `json:"version"`
			GraphVersion int `json:"graphVersion"`
		}
		_ = json.Unmarshal(catalog, &catMeta)
		var routeMeta struct {
			Version int `json:"version"`
		}
		_ = json.Unmarshal(body, &routeMeta)
		note := r.Header.Get("X-SigilFlow-Release-Note")
		if note == "" {
			note = "deploy"
		}
		if _, err := s.pg.SaveCatalogRevision(r.Context(), uint64(catMeta.Version), uint64(catMeta.GraphVersion), catalog, body, note, s.tenantFromRequest(r)); err != nil {
			log.Printf("release snapshot failed: %v", err)
		}
	})
}

func (s *HTTPServer) publishConfig(ctx context.Context, key string, data []byte) error {
	if s.nacosAPI != nil {
		return s.nacosAPI.PublishConfig(ctx, key, data)
	}
	if s.configAPI == nil {
		return fmt.Errorf("config center not configured")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, "/api/v1/configs/"+key, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	s.configAPI.ServeHTTP(rec, req)
	if rec.Code < 200 || rec.Code >= 300 {
		return fmt.Errorf("publish %s: HTTP %d %s", key, rec.Code, strings.TrimSpace(rec.Body.String()))
	}
	return nil
}

func (s *HTTPServer) listReleases(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	limit, _ := strconv.Atoi(r.URL.Query().Get("limit"))
	revs, err := s.pg.ListCatalogRevisions(r.Context(), limit)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	type revSummary struct {
		RevisionID     int64    `json:"revision_id"`
		CatalogVersion uint64   `json:"catalog_version"`
		GraphVersion   uint64   `json:"graph_version"`
		Note           string   `json:"note"`
		Actor          string   `json:"actor"`
		CreatedAt      string   `json:"created_at"`
		Flows          []string `json:"flows"`
		TagCount       int      `json:"tag_count"`
		RouteCount     int      `json:"route_count"`
	}
	out := make([]revSummary, 0, len(revs))
	for _, rev := range revs {
		cat, _ := parseReleaseCatalog(rev.Catalog)
		routes, _ := parseReleaseRoutes(rev.Routes)
		flows := make([]string, 0, len(cat.Flows))
		for _, f := range cat.Flows {
			flows = append(flows, f.ID)
		}
		out = append(out, revSummary{
			RevisionID: rev.RevisionID, CatalogVersion: rev.CatalogVersion,
			GraphVersion: rev.GraphVersion, Note: rev.Note, Actor: rev.Actor,
			CreatedAt: rev.CreatedAt.Format("2006-01-02T15:04:05Z07:00"),
			Flows: flows, TagCount: len(cat.Tags), RouteCount: len(routes),
		})
	}
	writeJSON(w, http.StatusOK, map[string]any{"revisions": out})
}

func (s *HTTPServer) releaseDiff(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	from, err := s.resolveReleaseRef(r.Context(), r.URL.Query().Get("from"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	to, err := s.resolveReleaseRef(r.Context(), r.URL.Query().Get("to"))
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	diff, err := computeReleaseDiff(from, to)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if s.pg != nil {
		var running int
		if row := s.pg.QueryRowContext(r.Context(),
			`SELECT count(*) FROM workflow_executions WHERE status = 'running'`); row != nil {
			if err := row.Scan(&running); err == nil {
				diff.InFlightRunning = running
			}
		}
	}
	writeJSON(w, http.StatusOK, diff)
}

// resolveReleaseRef accepts a revision id or "current" (live config center).
func (s *HTTPServer) resolveReleaseRef(ctx context.Context, raw string) (*pgstore.CatalogRevision, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" || strings.EqualFold(raw, "current") {
		catalog := s.configRaw(mustRequest(ctx), CatalogKey)
		routes := s.configRaw(mustRequest(ctx), RoutesKey)
		if len(catalog) == 0 || len(routes) == 0 {
			return nil, fmt.Errorf("current catalog/routes unavailable")
		}
		var cat struct {
			Version      int `json:"version"`
			GraphVersion int `json:"graphVersion"`
		}
		_ = json.Unmarshal(catalog, &cat)
		return &pgstore.CatalogRevision{
			RevisionID: -1, CatalogVersion: uint64(cat.Version), GraphVersion: uint64(cat.GraphVersion),
			Catalog: catalog, Routes: routes,
		}, nil
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid revision id %q", raw)
	}
	return s.pg.GetCatalogRevision(ctx, id)
}

func mustRequest(ctx context.Context) *http.Request {
	return httptest.NewRequest(http.MethodGet, "/api/v1/ops/releases", nil).WithContext(ctx)
}

// rollbackRelease restores both catalog-k8s and routes-k8s from one revision.
func (s *HTTPServer) rollbackRelease(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid revision id"})
		return
	}
	rev, err := s.pg.GetCatalogRevision(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "revision not found"})
		return
	}
	if err := s.publishConfig(r.Context(), CatalogKey, rev.Catalog); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	if err := s.publishConfig(r.Context(), RoutesKey, rev.Routes); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	_ = s.pg.RecordAudit(r.Context(), "", s.tenantFromRequest(r), "api", "release.rollback", map[string]any{
		"revision_id": id, "catalog_version": rev.CatalogVersion,
	})
	writeJSON(w, http.StatusOK, map[string]any{"status": "rolled_back", "revision_id": id})
}

// canaryRelease splits only the route targets that differ from the current
// release by the requested weight percentage, leaving the flowchart unchanged.
func (s *HTTPServer) canaryRelease(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid revision id"})
		return
	}
	weight := 10
	if raw := r.URL.Query().Get("weight"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n >= 1 && n <= 99 {
			weight = n
		} else {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "weight must be 1..99"})
			return
		}
	}
	rev, err := s.pg.GetCatalogRevision(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "revision not found"})
		return
	}
	current := s.configRaw(r, RoutesKey)
	if len(current) == 0 {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": "current routes unavailable"})
		return
	}
	routes, changed, err := canaryRoutes(current, rev.Routes, weight)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	data, err := json.Marshal(routes)
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	if err := s.publishConfig(r.Context(), RoutesKey, data); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	_ = s.pg.RecordAudit(r.Context(), "", s.tenantFromRequest(r), "api", "release.canary", map[string]any{
		"revision_id": id, "weight": weight, "tags": changed,
	})
	writeJSON(w, http.StatusOK, map[string]any{"status": "canary", "revision_id": id, "weight": weight, "tags": changed})
}

func (s *HTTPServer) promoteRelease(w http.ResponseWriter, r *http.Request) {
	if !s.requirePG(w) {
		return
	}
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid revision id"})
		return
	}
	rev, err := s.pg.GetCatalogRevision(r.Context(), id)
	if err != nil {
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "revision not found"})
		return
	}
	if err := s.publishConfig(r.Context(), CatalogKey, rev.Catalog); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	if err := s.publishConfig(r.Context(), RoutesKey, rev.Routes); err != nil {
		writeJSON(w, http.StatusBadGateway, map[string]string{"error": err.Error()})
		return
	}
	_ = s.pg.RecordAudit(r.Context(), "", s.tenantFromRequest(r), "api", "release.promote", map[string]any{
		"revision_id": id, "catalog_version": rev.CatalogVersion,
	})
	writeJSON(w, http.StatusOK, map[string]any{"status": "promoted", "revision_id": id})
}

// validateRelease is a shadow dry-run: validates a proposed release and
// estimates its blast radius without publishing anything.
func (s *HTTPServer) validateRelease(w http.ResponseWriter, r *http.Request) {
	var req struct {
		RevisionID int64           `json:"revision_id"`
		Catalog    json.RawMessage `json:"catalog"`
		Routes     json.RawMessage `json:"routes"`
	}
	body, _ := io.ReadAll(io.LimitReader(r.Body, 4<<20))
	if err := json.Unmarshal(body, &req); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid JSON body"})
		return
	}
	var catalogRaw, routesRaw []byte
	if req.RevisionID > 0 {
		if !s.requirePG(w) {
			return
		}
		rev, err := s.pg.GetCatalogRevision(r.Context(), req.RevisionID)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "revision not found"})
			return
		}
		catalogRaw, routesRaw = rev.Catalog, rev.Routes
	} else {
		catalogRaw, routesRaw = req.Catalog, req.Routes
		if len(routesRaw) == 0 {
			routesRaw = s.configRaw(r, RoutesKey)
		}
	}
	currentRaw := s.configRaw(r, CatalogKey)
	currentRoutesRaw := s.configRaw(r, RoutesKey)
	result := shadowValidate(catalogRaw, routesRaw)
	if len(currentRaw) > 0 && len(catalogRaw) > 0 {
		cur, _ := parseReleaseCatalog(currentRaw)
		proposed, _ := parseReleaseCatalog(catalogRaw)
		result.ChangedFlows = diffFlowIDs(cur, proposed)
		result.ChangedRoutes = diffRouteTags(currentRoutesRaw, routesRaw)
	}
	if s.pg != nil {
		rows, err := s.pg.QueryContext(r.Context(),
			`SELECT COALESCE(NULLIF(flow_id,''), flow_type), count(*) FROM workflow_executions
			 WHERE started_at >= now() - interval '24 hours' GROUP BY 1`)
		if err == nil {
			result.RecentByFlow = map[string]int{}
			for rows.Next() {
				var flow string
				var n int
				if rows.Scan(&flow, &n) == nil {
					result.RecentByFlow[flow] = n
					result.RecentTotal += n
				}
			}
			rows.Close()
			for _, f := range result.ChangedFlows {
				result.AffectedRecent += result.RecentByFlow[f]
			}
		}
	}
	writeJSON(w, http.StatusOK, result)
}

func parseReleaseCatalog(raw []byte) (*releaseCatalog, error) {
	var c releaseCatalog
	if err := json.Unmarshal(raw, &c); err != nil {
		return nil, err
	}
	return &c, nil
}

func parseReleaseRoutes(raw []byte) ([]releaseRoute, error) {
	var routes []releaseRoute
	if err := json.Unmarshal(raw, &routes); err != nil {
		return nil, err
	}
	return routes, nil
}

func canonicalJSON(v any) string {
	b, _ := json.Marshal(v)
	return string(b)
}

func computeReleaseDiff(from, to *pgstore.CatalogRevision) (*ReleaseDiff, error) {
	fc, err := parseReleaseCatalog(from.Catalog)
	if err != nil {
		return nil, fmt.Errorf("parse from catalog: %w", err)
	}
	tc, err := parseReleaseCatalog(to.Catalog)
	if err != nil {
		return nil, fmt.Errorf("parse to catalog: %w", err)
	}
	fr, _ := parseReleaseRoutes(from.Routes)
	tr, _ := parseReleaseRoutes(to.Routes)
	d := &ReleaseDiff{
		FromID: from.RevisionID, ToID: to.RevisionID,
		FromVersion: from.CatalogVersion, ToVersion: to.CatalogVersion,
		AddedFlows: []string{}, RemovedFlows: []string{}, ChangedFlows: []string{},
		AddedTags: []string{}, RemovedTags: []string{},
		AddedRoutes: []string{}, RemovedRoutes: []string{}, ChangedRoutes: []string{},
		Summary: []string{},
	}
	fromFlows := map[string]releaseFlow{}
	for _, f := range fc.Flows {
		fromFlows[f.ID] = f
	}
	toFlows := map[string]releaseFlow{}
	for _, f := range tc.Flows {
		toFlows[f.ID] = f
	}
	for id, f := range toFlows {
		old, ok := fromFlows[id]
		if !ok {
			d.AddedFlows = append(d.AddedFlows, id)
		} else if canonicalJSON(f.Graph) != canonicalJSON(old.Graph) {
			d.ChangedFlows = append(d.ChangedFlows, id)
		}
	}
	for id := range fromFlows {
		if _, ok := toFlows[id]; !ok {
			d.RemovedFlows = append(d.RemovedFlows, id)
		}
	}
	fromTags := map[string]bool{}
	for _, t := range fc.Tags {
		fromTags[t.Name] = true
	}
	toTags := map[string]bool{}
	for _, t := range tc.Tags {
		toTags[t.Name] = true
	}
	for t := range toTags {
		if !fromTags[t] {
			d.AddedTags = append(d.AddedTags, t)
		}
	}
	for t := range fromTags {
		if !toTags[t] {
			d.RemovedTags = append(d.RemovedTags, t)
		}
	}
	d.AddedRoutes, d.RemovedRoutes, d.ChangedRoutes = diffRoutes(fr, tr)
	sort.Strings(d.AddedFlows)
	sort.Strings(d.RemovedFlows)
	sort.Strings(d.ChangedFlows)
	sort.Strings(d.AddedTags)
	sort.Strings(d.RemovedTags)
	if len(d.AddedFlows) > 0 {
		d.Summary = append(d.Summary, fmt.Sprintf("flows added: %s", strings.Join(d.AddedFlows, ", ")))
	}
	if len(d.RemovedFlows) > 0 {
		d.Summary = append(d.Summary, fmt.Sprintf("flows removed: %s", strings.Join(d.RemovedFlows, ", ")))
	}
	if len(d.ChangedFlows) > 0 {
		d.Summary = append(d.Summary, fmt.Sprintf("flows changed: %s", strings.Join(d.ChangedFlows, ", ")))
	}
	if len(d.ChangedRoutes) > 0 {
		d.Summary = append(d.Summary, fmt.Sprintf("route targets changed: %s", strings.Join(d.ChangedRoutes, ", ")))
	}
	if len(d.Summary) == 0 {
		d.Summary = append(d.Summary, "no flow or route differences")
	}
	return d, nil
}

func diffFlowIDs(from, to *releaseCatalog) []string {
	a := map[string]string{}
	for _, f := range from.Flows {
		a[f.ID] = canonicalJSON(f.Graph)
	}
	out := []string{}
	for _, f := range to.Flows {
		if v, ok := a[f.ID]; !ok || v != canonicalJSON(f.Graph) {
			out = append(out, f.ID)
		}
	}
	sort.Strings(out)
	return out
}

func diffRoutes(from, to []releaseRoute) (added, removed, changed []string) {
	added, removed, changed = []string{}, []string{}, []string{}
	a := map[string]string{}
	for _, r := range from {
		a[r.Tag] = canonicalJSON(r.Targets)
	}
	b := map[string]string{}
	for _, r := range to {
		b[r.Tag] = canonicalJSON(r.Targets)
	}
	for t, v := range b {
		old, ok := a[t]
		if !ok {
			added = append(added, t)
		} else if old != v {
			changed = append(changed, t)
		}
	}
	for t := range a {
		if _, ok := b[t]; !ok {
			removed = append(removed, t)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	sort.Strings(changed)
	return
}

func diffRouteTags(fromRaw, toRaw []byte) []string {
	from, _ := parseReleaseRoutes(fromRaw)
	to, _ := parseReleaseRoutes(toRaw)
	_, _, changed := diffRoutes(from, to)
	return changed
}

func targetKey(t map[string]any) string {
	return canonicalJSON([]any{t["service"], t["port"], t["rewrite"], t["match"]})
}

// canaryRoutes blends old and new route targets by weight for every changed tag.
func canaryRoutes(currentRaw, targetRaw []byte, weight int) ([]releaseRoute, []string, error) {
	current, err := parseReleaseRoutes(currentRaw)
	if err != nil {
		return nil, nil, fmt.Errorf("parse current routes: %w", err)
	}
	target, err := parseReleaseRoutes(targetRaw)
	if err != nil {
		return nil, nil, fmt.Errorf("parse target routes: %w", err)
	}
	byCurrent := map[string]releaseRoute{}
	for _, r := range current {
		byCurrent[r.Tag] = r
	}
	byTarget := map[string]releaseRoute{}
	for _, r := range target {
		byTarget[r.Tag] = r
	}
	weightScale := func(t []map[string]any, pct int) []map[string]any {
		out := make([]map[string]any, 0, len(t))
		for _, raw := range t {
			m := make(map[string]any, len(raw))
			for k, v := range raw {
				m[k] = v
			}
			w := 100
			if n, ok := toInt(raw["weight"]); ok {
				w = n
			}
			scaled := w * pct / 100
			if scaled < 1 {
				scaled = 1
			}
			m["weight"] = scaled
			out = append(out, m)
		}
		return out
	}
	merged := make([]releaseRoute, 0, len(current))
	changed := []string{}
	seen := map[string]bool{}
	for _, r := range current {
		seen[r.Tag] = true
		tr, ok := byTarget[r.Tag]
		if !ok || canonicalJSON(tr.Targets) == canonicalJSON(r.Targets) {
			merged = append(merged, r)
			continue
		}
		combined := append(weightScale(r.Targets, 100-weight), weightScale(tr.Targets, weight)...)
		dedup := []map[string]any{}
		index := map[string]int{}
		for _, t := range combined {
			k := targetKey(t)
			if i, ok := index[k]; ok {
				oldW, _ := toInt(dedup[i]["weight"])
				newW, _ := toInt(t["weight"])
				dedup[i]["weight"] = oldW + newW
			} else {
				index[k] = len(dedup)
				dedup = append(dedup, t)
			}
		}
		out := r
		out.Targets = dedup
		merged = append(merged, out)
		changed = append(changed, r.Tag)
	}
	for _, r := range target {
		if !seen[r.Tag] {
			merged = append(merged, r)
			changed = append(changed, r.Tag)
		}
	}
	if len(changed) == 0 {
		return nil, nil, fmt.Errorf("no route target changes between current and target revision")
	}
	sort.Strings(changed)
	return merged, changed, nil
}

func toInt(v any) (int, bool) {
	switch n := v.(type) {
	case float64:
		return int(n), true
	case int:
		return n, true
	case int64:
		return int(n), true
	case json.Number:
		i, err := n.Int64()
		return int(i), err == nil
	}
	return 0, false
}

func shadowValidate(catalogRaw, routesRaw []byte) ShadowValidation {
	v := ShadowValidation{
		Valid:        true,
		Errors:       []string{},
		Warnings:     []string{},
		RecentByFlow: map[string]int{},
	}
	cat, err := parseReleaseCatalog(catalogRaw)
	if err != nil {
		v.Valid = false
		v.Errors = append(v.Errors, "invalid catalog JSON: "+err.Error())
		return v
	}
	routes, err := parseReleaseRoutes(routesRaw)
	if err != nil {
		v.Valid = false
		v.Errors = append(v.Errors, "invalid routes JSON: "+err.Error())
		return v
	}
	v.Flows, v.Tags, v.Routes = len(cat.Flows), len(cat.Tags), len(routes)
	if len(cat.Flows) == 0 {
		v.Errors = append(v.Errors, "catalog has no _flows")
	}
	if len(routes) == 0 {
		v.Errors = append(v.Errors, "routes is empty")
	}
	tagIDs := map[string]string{}
	for _, t := range cat.Tags {
		tagIDs[t.ID] = t.Name
	}
	services := map[string]releaseService{}
	for _, s := range cat.Services {
		services[s.ID] = s
	}
	routeTags := map[string]bool{}
	for _, r := range routes {
		if r.Tag == "" {
			v.Errors = append(v.Errors, "route with empty tag")
		}
		if len(r.Targets) == 0 {
			v.Warnings = append(v.Warnings, "route "+r.Tag+" has no targets")
		}
		routeTags[r.Tag] = true
	}
	for _, t := range cat.Tags {
		if !routeTags[t.Name] {
			v.Warnings = append(v.Warnings, "tag "+t.Name+" has no active route")
		}
	}
	for _, r := range routes {
		if r.Tag != "" && len(tagIDs) > 0 {
			found := false
			for _, name := range tagIDs {
				if name == r.Tag {
					found = true
					break
				}
			}
			if !found {
				v.Warnings = append(v.Warnings, "route tag "+r.Tag+" is not declared in catalog")
			}
		}
	}
	for _, f := range cat.Flows {
		nodes := map[string]releaseNode{}
		for _, n := range f.Graph.Nodes {
			nodes[n.ID] = n
		}
		v.Edges += len(f.Graph.Edges)
		for _, e := range f.Graph.Edges {
			if _, ok := nodes[e.From]; !ok {
				v.Errors = append(v.Errors, fmt.Sprintf("flow %s edge %s: unknown from node %s", f.ID, e.ID, e.From))
			}
			to, ok := nodes[e.To]
			if !ok {
				v.Errors = append(v.Errors, fmt.Sprintf("flow %s edge %s: unknown to node %s", f.ID, e.ID, e.To))
				continue
			}
			if e.TagID != "" {
				if _, ok := tagIDs[e.TagID]; !ok {
					v.Errors = append(v.Errors, fmt.Sprintf("flow %s edge %s: unknown tagId %s", f.ID, e.ID, e.TagID))
				}
			} else {
				v.Errors = append(v.Errors, fmt.Sprintf("flow %s edge %s: missing tagId", f.ID, e.ID))
			}
			if svc, ok := services[to.ServiceID]; ok && to.Type != "foreach" && to.Type != "wait" {
				found := false
				for _, i := range svc.Interfaces {
					if i.ID == e.InterfaceID {
						found = true
					}
				}
				if !found {
					v.Errors = append(v.Errors, fmt.Sprintf("flow %s edge %s: interface %s not owned by %s", f.ID, e.ID, e.InterfaceID, to.ServiceID))
				}
			}
		}
	}
	v.Valid = len(v.Errors) == 0
	return v
}
