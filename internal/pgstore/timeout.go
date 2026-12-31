// Author: Felix Wu
// Copyright 2026 Felix Wu
// SPDX-License-Identifier: Apache-2.0
package pgstore

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"sync"
	"time"

	"github.com/lib/pq"
)

// QueryTimeout bounds every statement issued through Store. A stuck query
// (lock wait, missing index, network black hole) must fail after a few seconds
// instead of stalling whichever engine loop called it.
var QueryTimeout = 3 * time.Second

const timeoutDriverName = "sigilflow-postgres-timeout"

var registerTimeoutDriverOnce sync.Once

// timeoutDriver wraps lib/pq so every QueryContext/ExecContext gets a context
// deadline of QueryTimeout (or the caller's own deadline, whichever is sooner).
// database/sql cancels the in-flight statement through the driver's context
// path, which lib/pq turns into a query cancel on the wire.
type timeoutDriver struct {
	inner driver.Driver
}

func (d *timeoutDriver) Open(name string) (driver.Conn, error) {
	c, err := d.inner.Open(name)
	if err != nil {
		return nil, err
	}
	return &timeoutConn{Conn: c}, nil
}

func registerTimeoutDriver() {
	registerTimeoutDriverOnce.Do(func() {
		sql.Register(timeoutDriverName, &timeoutDriver{inner: &pq.Driver{}})
	})
}

type timeoutConn struct {
	driver.Conn
}

func (c *timeoutConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	q, ok := c.Conn.(driver.QueryerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	qctx, cancel := context.WithTimeout(ctx, QueryTimeout)
	rows, err := q.QueryContext(qctx, query, args)
	if err != nil {
		cancel()
		return nil, err
	}
	return &timeoutRows{Rows: rows, cancel: cancel}, nil
}

func (c *timeoutConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	x, ok := c.Conn.(driver.ExecerContext)
	if !ok {
		return nil, driver.ErrSkip
	}
	ectx, cancel := context.WithTimeout(ctx, QueryTimeout)
	defer cancel()
	return x.ExecContext(ectx, query, args)
}

// Ping keeps database/sql's liveness check working; without it the wrapper
// would hide the driver's Pinger and the startup ping would always succeed.
func (c *timeoutConn) Ping(ctx context.Context) error {
	p, ok := c.Conn.(driver.Pinger)
	if !ok {
		return nil
	}
	pctx, cancel := context.WithTimeout(ctx, QueryTimeout)
	defer cancel()
	return p.Ping(pctx)
}

// timeoutRows releases the statement context when the result set is closed
// (or exhausted). The context must stay alive while rows are being read.
type timeoutRows struct {
	driver.Rows
	cancel context.CancelFunc
	once   sync.Once
}

// Next deliberately does NOT cancel the statement context when the rows are
// drained: lib/pq arms its watchdog goroutine until rows.Close() runs, so
// cancelling here marks the connection bad ("driver: bad connection") even
// though the query completed. database/sql always calls Close after EOF or an
// error, so the cancel is still released promptly.
func (r *timeoutRows) Next(dest []driver.Value) error {
	return r.Rows.Next(dest)
}

func (r *timeoutRows) Close() error {
	err := r.Rows.Close()
	r.finish()
	return err
}

func (r *timeoutRows) finish() {
	r.once.Do(r.cancel)
}
