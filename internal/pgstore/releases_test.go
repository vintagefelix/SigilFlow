// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"os"
	"testing"
)

func TestCatalogRevisionsRoundTrip(t *testing.T) {
	dsn := os.Getenv("PG_DSN")
	if dsn == "" {
		t.Skip("set PG_DSN to run the PostgreSQL release test")
	}
	st, err := Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	ctx := context.Background()
	id, err := st.SaveCatalogRevision(ctx, 7, 5, []byte(`{"version":7}`), []byte(`[{"tag":"t"}]`), "unit-test", "tester")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = st.db.ExecContext(ctx, `DELETE FROM catalog_revisions WHERE revision_id = $1`, id) }()
	got, err := st.GetCatalogRevision(ctx, id)
	if err != nil {
		t.Fatal(err)
	}
	if got.CatalogVersion != 7 || got.GraphVersion != 5 || got.Note != "unit-test" || string(got.Catalog) != `{"version": 7}` {
		t.Fatalf("unexpected revision: %+v", got)
	}
	list, err := st.ListCatalogRevisions(ctx, 10)
	if err != nil || len(list) == 0 {
		t.Fatalf("list revisions = %v, %v", list, err)
	}
}
