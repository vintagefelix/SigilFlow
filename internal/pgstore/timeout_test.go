// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"database/sql/driver"
	"io"
	"testing"
)

type fakeCtxDriverConn struct {
	qctx context.Context
}

func (c *fakeCtxDriverConn) Prepare(string) (driver.Stmt, error) { return nil, io.EOF }
func (c *fakeCtxDriverConn) Close() error                        { return nil }
func (c *fakeCtxDriverConn) Begin() (driver.Tx, error)           { return nil, io.EOF }

func (c *fakeCtxDriverConn) QueryContext(ctx context.Context, _ string, _ []driver.NamedValue) (driver.Rows, error) {
	c.qctx = ctx
	return &fakeEOF, nil
}

type fakeDriverRows struct{}

func (*fakeDriverRows) Columns() []string         { return []string{"x"} }
func (*fakeDriverRows) Close() error              { return nil }
func (*fakeDriverRows) Next([]driver.Value) error { return io.EOF }

var fakeEOF = fakeDriverRows{}

// TestTimeoutRowsCancelOnlyOnClose pins the contract the wrapper relies on:
// lib/pq keeps its cancel watchdog armed until rows.Close, so cancelling the
// query context when Next reports EOF marks a healthy connection as bad
// ("driver: bad connection").
func TestTimeoutRowsCancelOnlyOnClose(t *testing.T) {
	conn := &fakeCtxDriverConn{}
	wrapped := &timeoutConn{Conn: conn}
	rows, err := wrapped.QueryContext(context.Background(), "select 1", nil)
	if err != nil {
		t.Fatalf("query: %v", err)
	}
	if err := rows.Next(nil); err != io.EOF {
		t.Fatalf("next = %v, want io.EOF", err)
	}
	if conn.qctx.Err() != nil {
		t.Fatalf("query context canceled before rows.Close: %v", conn.qctx.Err())
	}
	if err := rows.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if conn.qctx.Err() == nil {
		t.Fatal("query context not canceled after rows.Close")
	}
}
