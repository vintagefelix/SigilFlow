// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// CatalogRevision is one immutable (catalog-k8s, routes-k8s) pair captured on
// release, supporting diff, canary, rollback and shadow validation.
type CatalogRevision struct {
	RevisionID     int64           `json:"revision_id"`
	CatalogVersion uint64          `json:"catalog_version"`
	GraphVersion   uint64          `json:"graph_version"`
	Catalog        json.RawMessage `json:"catalog"`
	Routes         json.RawMessage `json:"routes"`
	Note           string          `json:"note"`
	Actor          string          `json:"actor"`
	CreatedAt      time.Time       `json:"created_at"`
}

// SaveCatalogRevision stores a new release snapshot.
func (s *Store) SaveCatalogRevision(ctx context.Context, catalogVersion, graphVersion uint64, catalog, routes []byte, note, actor string) (int64, error) {
	if err := s.ensure(ctx); err != nil {
		return 0, err
	}
	if len(catalog) == 0 || len(routes) == 0 {
		return 0, fmt.Errorf("pgstore: empty catalog or routes snapshot")
	}
	var id int64
	err := s.db.QueryRowContext(ctx,
		`INSERT INTO catalog_revisions (catalog_version, graph_version, catalog, routes, note, actor)
		 VALUES ($1,$2,$3::jsonb,$4::jsonb,$5,$6) RETURNING revision_id`,
		int64(catalogVersion), int64(graphVersion), string(catalog), string(routes), note, actor).Scan(&id)
	return id, err
}

// GetCatalogRevision loads one snapshot by id.
func (s *Store) GetCatalogRevision(ctx context.Context, id int64) (*CatalogRevision, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	r := &CatalogRevision{}
	err := s.db.QueryRowContext(ctx,
		`SELECT revision_id, catalog_version, graph_version, catalog, routes, note, actor, created_at
		 FROM catalog_revisions WHERE revision_id = $1`, id).
		Scan(&r.RevisionID, &r.CatalogVersion, &r.GraphVersion, &r.Catalog, &r.Routes, &r.Note, &r.Actor, &r.CreatedAt)
	if err != nil {
		return nil, err
	}
	return r, nil
}

// ListCatalogRevisions returns the newest release snapshots.
func (s *Store) ListCatalogRevisions(ctx context.Context, limit int) ([]*CatalogRevision, error) {
	if err := s.ensure(ctx); err != nil {
		return nil, err
	}
	if limit <= 0 || limit > 100 {
		limit = 30
	}
	rows, err := s.db.QueryContext(ctx,
		`SELECT revision_id, catalog_version, graph_version, catalog, routes, note, actor, created_at
		 FROM catalog_revisions ORDER BY revision_id DESC LIMIT $1`, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []*CatalogRevision{}
	for rows.Next() {
		r := &CatalogRevision{}
		if err := rows.Scan(&r.RevisionID, &r.CatalogVersion, &r.GraphVersion, &r.Catalog, &r.Routes, &r.Note, &r.Actor, &r.CreatedAt); err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	return out, rows.Err()
}
