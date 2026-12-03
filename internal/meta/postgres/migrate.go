package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.up.sql
var migrations embed.FS

const migrateLock = 7403317

// noTransaction is the first line of a migration that runs outside a transaction, as CREATE INDEX CONCURRENTLY
// needs, so that the build does not block writes. Such a migration holds one statement, which the server runs on its own.
const noTransaction = "-- motte:no-transaction"

// invalidIndex starts a line of such a migration that names an index to drop when a failed build left it invalid.
const invalidIndex = "-- motte:invalid-index "

// Migrate applies the embedded migrations that the database lacks, in name
// order. A lock serializes replicas that start together.
func Migrate(ctx context.Context, pool *pgxpool.Pool) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("postgres: migrate: %w", err)
	}
	defer conn.Release()
	if err := lockMigrations(ctx, conn); err != nil {
		return fmt.Errorf("postgres: migrate lock: %w", err)
	}
	defer func() { _, _ = conn.Exec(context.WithoutCancel(ctx), `SELECT pg_advisory_unlock($1)`, migrateLock) }()
	if _, err := conn.Exec(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY)`); err != nil {
		return fmt.Errorf("postgres: migrate: %w", err)
	}
	names, err := fs.Glob(migrations, "migrations/*.up.sql")
	if err != nil {
		return err
	}
	sort.Strings(names)
	for _, name := range names {
		version := strings.TrimSuffix(strings.TrimPrefix(name, "migrations/"), ".up.sql")
		var done bool
		if err := conn.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = $1)`, version).Scan(&done); err != nil {
			return fmt.Errorf("postgres: migrate %s: %w", version, err)
		}
		if done {
			continue
		}
		sql, err := migrations.ReadFile(name)
		if err != nil {
			return err
		}
		if strings.HasPrefix(string(sql), noTransaction) {
			if err := migrateOutsideTransaction(ctx, conn, version, string(sql)); err != nil {
				return fmt.Errorf("postgres: migrate %s: %w", version, err)
			}
			continue
		}
		tx, err := conn.Begin(ctx)
		if err != nil {
			return fmt.Errorf("postgres: migrate %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, string(sql)); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("postgres: migrate %s: %w", version, err)
		}
		if _, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version); err != nil {
			_ = tx.Rollback(ctx)
			return fmt.Errorf("postgres: migrate %s: %w", version, err)
		}
		if err := tx.Commit(ctx); err != nil {
			return fmt.Errorf("postgres: migrate %s: %w", version, err)
		}
	}
	return nil
}

// migrateOutsideTransaction runs a migration that needs no transaction, and then records it. A failed concurrent build
// leaves an invalid index with its name, which `IF NOT EXISTS` would skip for ever, so a line
// `-- motte:invalid-index NAME TABLE` makes the runner drop that one index first when it is invalid, and only then. The
// table is resolved on the search path as the statement resolves it.
func migrateOutsideTransaction(ctx context.Context, conn *pgxpool.Conn, version, sql string) error {
	for _, line := range strings.Split(sql, "\n") {
		rest, ok := strings.CutPrefix(line, invalidIndex)
		if !ok {
			continue
		}
		f := strings.Fields(rest)
		if len(f) != 2 {
			return fmt.Errorf("the line %q wants an index and a table", line)
		}
		var drop *string
		err := conn.QueryRow(ctx, `SELECT quote_ident(n.nspname) || '.' || quote_ident(c.relname) FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid JOIN pg_namespace n ON n.oid = c.relnamespace WHERE NOT i.indisvalid AND c.relname = $1 AND i.indrelid = to_regclass($2)`, f[0], f[1]).Scan(&drop)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if drop != nil {
			if _, err := conn.Exec(ctx, `DROP INDEX CONCURRENTLY IF EXISTS `+*drop); err != nil {
				return err
			}
		}
	}
	if _, err := conn.Exec(ctx, sql); err != nil {
		return err
	}
	_, err := conn.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version)
	return err
}

// lockMigrations takes the migration lock by polling. A blocking pg_advisory_lock keeps a statement open, and a
// CREATE INDEX CONCURRENTLY of the replica that holds the lock waits for every older statement of the database to end,
// so two replicas that start together would wait for each other and the server would end one with a deadlock.
func lockMigrations(ctx context.Context, conn *pgxpool.Conn) error {
	for {
		var got bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, migrateLock).Scan(&got); err != nil || got {
			return err
		}
		t := time.NewTimer(lockPoll)
		select {
		case <-t.C:
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		}
	}
}

// lockPoll is the wait between two tries of the migration lock.
const lockPoll = 100 * time.Millisecond
