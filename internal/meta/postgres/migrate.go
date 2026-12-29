package postgres

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"sort"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.up.sql
var migrations embed.FS

const migrateLock = 7403317

// noTransaction is the first line of a migration that runs outside a transaction, as CREATE INDEX CONCURRENTLY
// needs, so that the build does not block writes. Its own wait for a lock conflicts with no read and no write, so it has
// no limit. Such a migration holds one statement, which the server runs on its own.
const noTransaction = "-- motte:no-transaction"

// invalidIndex starts a line of such a migration that names an index to drop when a failed build left it invalid.
const invalidIndex = "-- motte:invalid-index "

// Migrate applies the embedded migrations that the database lacks, in name
// order. A lock serializes replicas that start together.
func Migrate(ctx context.Context, pool *pgxpool.Pool, log *slog.Logger) error {
	conn, err := pool.Acquire(ctx)
	if err != nil {
		return fmt.Errorf("postgres: migrate: %w", err)
	}
	defer conn.Release()
	if err := lockMigrations(ctx, conn, log); err != nil {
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
		if err := migrateWhenFree(ctx, conn, version, string(sql), log); err != nil {
			return fmt.Errorf("postgres: migrate %s: %w", version, err)
		}
	}
	return nil
}

// migrateWhenFree runs a migration in a transaction, and again after a pause when another transaction keeps a lock that it
// needs. A statement that waits for the lock of an ALTER TABLE keeps every later statement on the table waiting behind it.
func migrateWhenFree(ctx context.Context, conn *pgxpool.Conn, version, sql string, log *slog.Logger) error {
	for tries := 1; ; tries++ {
		err := migrateInTransaction(ctx, conn, version, sql, tries%2 == 0)
		var pgErr *pgconn.PgError
		if !errors.As(err, &pgErr) || pgErr.Code != lockNotAvailable && pgErr.Code != deadlockDetected {
			return err
		}
		log.WarnContext(ctx, "a migration waits for a lock that another transaction holds", "migration", version, "tries", tries, "code", pgErr.Code)
		if err := pause(ctx, lockPause); err != nil {
			return err
		}
	}
}

// migrateInTransaction waits at most 500 ms for each lock. With outlast it waits longer than deadlock_timeout, because the
// server cancels an autovacuum that keeps the lock only when a statement has waited for that time. 5 s bound that wait.
func migrateInTransaction(ctx context.Context, conn *pgxpool.Conn, version, sql string, outlast bool) error {
	return pgx.BeginFunc(ctx, conn, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', (CASE WHEN $1 THEN least(setting::bigint + 500, 5000) ELSE 500 END)::text, true) FROM pg_settings WHERE name = 'deadlock_timeout'`, outlast); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, sql); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `INSERT INTO schema_migrations (version) VALUES ($1)`, version)
		return err
	})
}

const (
	lockNotAvailable = "55P03"
	deadlockDetected = "40P01"
	// lockPause is the time that a migration that got no lock leaves to the statements that waited behind it.
	lockPause = 2 * time.Second
)

func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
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
func lockMigrations(ctx context.Context, conn *pgxpool.Conn, log *slog.Logger) error {
	for first := true; ; first = false {
		var got bool
		if err := conn.QueryRow(ctx, `SELECT pg_try_advisory_lock($1)`, migrateLock).Scan(&got); err != nil || got {
			return err
		}
		if first {
			log.InfoContext(ctx, "another process runs the migrations")
		}
		if err := pause(ctx, lockPoll); err != nil {
			return err
		}
	}
}

// lockPoll is the wait between two tries of the migration lock.
const lockPoll = 100 * time.Millisecond
