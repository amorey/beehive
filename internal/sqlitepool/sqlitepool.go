// Copyright 2026 Andres Morey
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Package sqlitepool is a database/sql pool whose Close returns once every
// connection it opened has closed. sql.DB.Close closes only idle connections: one
// still in use, as a cancelled transaction's rollback on database/sql's own
// goroutine, closes when it is let go, and SQLite checkpoints and deletes the WAL
// beside the file then.
package sqlitepool

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"sync"
	"time"

	"modernc.org/sqlite"
)

// closeBudget is how long Close waits for a connection still in use.
const closeBudget = 5 * time.Second

// ErrStillOpen is what Close wraps when a connection was still open as its wait
// ended.
var ErrStillOpen = errors.New("sqlitepool: connections still open")

var errClosed = errors.New("sqlitepool: pool closed")

// Pool is database/sql's pool over a connector that counts its connections. Never
// close DB itself: that skips the wait.
type Pool struct {
	*sql.DB
	c *connector
}

// Open opens a pool on dsn through modernc's driver. Like sql.Open, it opens no
// connection.
func Open(dsn string) *Pool {
	c := &connector{d: &sqlite.Driver{}, dsn: dsn, budget: closeBudget}
	return &Pool{DB: sql.OpenDB(c), c: c}
}

// Close closes the pool and returns once every connection it opened has closed,
// or wraps ErrStillOpen when one outlives the budget.
func (p *Pool) Close() error {
	return errors.Join(p.DB.Close(), p.c.wait())
}

type connector struct {
	d      *sqlite.Driver
	dsn    string
	budget time.Duration

	mu     sync.Mutex
	closed bool
	open   int
	idle   chan struct{} // closed when open falls to zero, made anew when it leaves zero
}

func (c *connector) Connect(ctx context.Context) (driver.Conn, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	// Counted before the open, so a Close racing an open in flight waits for it too.
	if err := c.acquire(); err != nil {
		return nil, err
	}
	dc, err := c.d.Open(c.dsn)
	if err != nil {
		c.release()
		return nil, err
	}
	// Every modernc connection is a sqliteConn; this package's tests open one.
	return &countedConn{sqliteConn: dc.(sqliteConn), c: c}, nil
}

func (c *connector) Driver() driver.Driver { return c.d }

// Close marks the connector closed, so an open is refused from here on:
// database/sql's opener may be between its own closed check and Connect, and would
// otherwise open the file after Pool.Close returned. sql.DB.Close calls it.
func (c *connector) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closed = true
	return nil
}

// wait returns once every connection the connector opened has closed, or errors
// when the budget runs out first.
func (c *connector) wait() error {
	c.mu.Lock()
	open, idle := c.open, c.idle
	c.mu.Unlock()
	if open == 0 {
		return nil
	}
	timer := time.NewTimer(c.budget)
	defer timer.Stop()
	select {
	case <-idle:
	case <-timer.C:
	}
	// Read again either way: the last connection may close as the budget runs out.
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.open > 0 {
		return fmt.Errorf("%w: %d after %v", ErrStillOpen, c.open, c.budget)
	}
	return nil
}

func (c *connector) acquire() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return errClosed
	}
	if c.open == 0 {
		c.idle = make(chan struct{})
	}
	c.open++
	return nil
}

func (c *connector) release() {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.open--
	if c.open == 0 {
		close(c.idle)
	}
}

// sqliteConn is every interface database/sql looks for that a modernc connection
// implements. database/sql finds them by type assertion, so one the wrapper hid
// would be lost without an error: BeginTx with options refused, a lock wait
// ignoring its context, a cancelled transaction discarding its connection.
type sqliteConn interface {
	driver.Conn
	driver.ConnBeginTx
	driver.ConnPrepareContext
	driver.ExecerContext
	driver.QueryerContext
	driver.Pinger
	driver.SessionResetter
	driver.Validator
}

// countedConn is the driver's connection with a Close that releases its count. The
// driver's other methods sit behind Unwrap.
type countedConn struct {
	sqliteConn
	c *connector
	// released guards the count: a second close, as of the driver's connection
	// inside a Conn.Raw callback, must not count it down again.
	released sync.Once
}

func (cc *countedConn) Unwrap() driver.Conn { return cc.sqliteConn }

func (cc *countedConn) Close() error {
	err := cc.sqliteConn.Close()
	cc.released.Do(cc.c.release)
	return err
}
