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

package sqlitepool

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// testTimeout is a failsafe only: a select that waits this long has hung.
const testTimeout = 10 * time.Second

func openTestPool(t *testing.T) (*Pool, string) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "test.db")
	return Open("file:" + path + "?_pragma=journal_mode(WAL)"), path
}

// waitClosing returns once c's Close has marked it closed.
func waitClosing(t *testing.T, c *connector) {
	t.Helper()
	require.Eventually(t, func() bool {
		c.mu.Lock()
		defer c.mu.Unlock()
		return c.closed
	}, testTimeout, time.Millisecond, "the connector to be marked closed")
}

// A connection in use when the pool closes, as one a cancelled transaction's
// rollback still holds on database/sql's goroutine, has closed by the time Close
// returns, and SQLite has deleted the WAL with it.
func TestCloseWaitsForAConnectionInUse(t *testing.T) {
	db, path := openTestPool(t)
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	_, err = conn.ExecContext(context.Background(), `CREATE TABLE a(id INTEGER PRIMARY KEY)`)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- db.Close() }()
	// Once the connector is marked closed, the wait has the connection counted and
	// can end only when it is let go.
	waitClosing(t, db.c)
	select {
	case err := <-done:
		t.Fatalf("close returned with a connection in use: %v", err)
	default:
	}
	require.NoError(t, conn.Close())

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(testTimeout):
		t.Fatal("close never returned")
	}
	_, err = os.Stat(path + "-wal")
	assert.ErrorIs(t, err, os.ErrNotExist, "the last connection's close deletes the WAL")
}

func TestCloseGivesUpOnAConnectionHeldPastTheBudget(t *testing.T) {
	db, _ := openTestPool(t)
	db.c.budget = 0
	conn, err := db.Conn(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	require.ErrorIs(t, db.Close(), ErrStillOpen)
}

// database/sql's opener checks the pool's closed flag before it calls Connect, so
// an opener paused between the two would otherwise open the file after Close
// returned.
func TestConnectIsRefusedOnceClosed(t *testing.T) {
	db, _ := openTestPool(t)
	require.NoError(t, db.Close())

	_, err := db.c.Connect(context.Background())

	require.ErrorIs(t, err, errClosed)
}

// An open that fails leaves nothing counted, so Close does not wait on it.
func TestAFailedOpenIsNotCounted(t *testing.T) {
	db := Open("file:" + filepath.Join(t.TempDir(), "missing.db") + "?mode=ro")
	db.c.budget = 0

	_, err := db.c.Connect(context.Background())

	require.Error(t, err)
	require.NoError(t, db.Close())
}

func TestConnectRefusesAContextAlreadyDone(t *testing.T) {
	db, _ := openTestPool(t)
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	_, err := db.c.Connect(ctx)

	require.ErrorIs(t, err, context.Canceled)
}

// database/sql refuses a read-only transaction on a connection without
// ConnBeginTx, so this goes red the moment the wrapper hides it.
func TestAReadOnlyTransactionReachesTheDriver(t *testing.T) {
	db, _ := openTestPool(t)
	t.Cleanup(func() { db.Close() })

	tx, err := db.BeginTx(context.Background(), &sql.TxOptions{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, tx.Rollback())
}

// A connection closed twice, as the driver's own inside a Conn.Raw callback and
// then by database/sql, is counted down once.
func TestASecondCloseIsNotCounted(t *testing.T) {
	db, _ := openTestPool(t)
	dc, err := db.c.Connect(context.Background())
	require.NoError(t, err)
	other, err := db.c.Connect(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { other.Close() })

	require.NoError(t, dc.Close())
	_ = dc.Close()

	db.c.mu.Lock()
	defer db.c.mu.Unlock()
	assert.Equal(t, 1, db.c.open)
}

func TestUnwrapIsTheDriversConnection(t *testing.T) {
	db, _ := openTestPool(t)
	t.Cleanup(func() { db.Close() })
	dc, err := db.c.Connect(context.Background())
	require.NoError(t, err)
	t.Cleanup(func() { dc.Close() })

	cc := dc.(*countedConn)
	assert.Same(t, cc.sqliteConn, cc.Unwrap())
	assert.Same(t, db.c.d, db.c.Driver())
}
