package sqlite

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"testing/synctest"
)

func cachedDB(t *testing.T) *sql.DB {
	t.Helper()
	db, cache, err := open(Memory)
	if err != nil {
		t.Fatal(err)
	}
	cache.on.Store(true)
	t.Cleanup(func() { _ = db.Close() })
	if _, err := db.Exec(`CREATE TABLE t (x INTEGER); INSERT INTO t VALUES (1), (2), (3)`); err != nil {
		t.Fatal(err)
	}
	return db
}

func TestTheSameStatementRunsAgainWhileItsRowsAreOpen(t *testing.T) {
	t.Parallel()
	db := cachedDB(t)
	tx, err := db.BeginTx(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	const q = `SELECT x FROM t ORDER BY x`
	outer, err := tx.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer outer.Close()
	var got []int
	for outer.Next() {
		var x int
		if err := outer.Scan(&x); err != nil {
			t.Fatal(err)
		}
		var first int
		if err := tx.QueryRow(q).Scan(&first); err != nil || first != 1 {
			t.Fatalf("the inner query gave %d, %v while the outer rows were open, want 1", first, err)
		}
		got = append(got, x)
	}
	if !slices.Equal(got, []int{1, 2, 3}) {
		t.Errorf("the outer rows gave %v, want 1 2 3: an inner run of the same statement must not move them", got)
	}
}

func TestACachedStatementSeesAColumnThatAMigrationAddsLater(t *testing.T) {
	t.Parallel()
	db := cachedDB(t)
	columns := func() int {
		rows, err := db.Query(`SELECT * FROM t LIMIT 1`)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			t.Fatal(err)
		}
		return len(cols)
	}
	if n := columns(); n != 1 {
		t.Fatalf("columns = %d, want 1", n)
	}
	if _, err := db.Exec(`ALTER TABLE t ADD COLUMN y INTEGER`); err != nil {
		t.Fatal(err)
	}
	if n := columns(); n != 2 {
		t.Errorf("columns after the new column = %d, want 2", n)
	}
}

func TestClosingTheDatabaseFinalizesTheCachedStatements(t *testing.T) {
	t.Parallel()
	db, cache, err := open(Memory)
	if err != nil {
		t.Fatal(err)
	}
	cache.on.Store(true)
	for range 3 {
		if _, err := db.Exec(`CREATE TABLE IF NOT EXISTS c (x INTEGER)`); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Errorf("close = %v, want nil", err)
	}
}

func TestCloseWaitsForAConnectionThatIsInUse(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "meta.db")
		s, err := Open(context.Background(), path)
		if err != nil {
			t.Fatal(err)
		}
		tx, err := s.db.BeginTx(context.Background(), nil)
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan struct{})
		go func() {
			_ = s.Close()
			close(done)
		}()
		synctest.Wait()
		select {
		case <-done:
			t.Fatal("Close returned while a connection was in use")
		default:
		}
		_ = tx.Rollback()
		<-done
		if _, err := os.Stat(path + "-wal"); !os.IsNotExist(err) {
			t.Fatalf("the write-ahead log is left after Close: %v", err)
		}
	})
}
