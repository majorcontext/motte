package sqlite

import (
	"context"
	"database/sql"
	"fmt"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
)

// migrate applies the migrations that the database lacks, in name order, each with its record in one transaction.
func migrate(ctx context.Context, db *sql.DB) error {
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY)`); err != nil {
		return fmt.Errorf("sqlite: migrate: %w", err)
	}
	migrations, err := sqlcore.Migrations()
	if err != nil {
		return err
	}
	for _, m := range migrations {
		if err := inTx(ctx, db, func(tx *sql.Tx) error {
			var done bool
			if err := tx.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM schema_migrations WHERE version = ?)`, m.Version).Scan(&done); err != nil || done {
				return err
			}
			if _, err := tx.ExecContext(ctx, m.Script); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, `INSERT INTO schema_migrations (version) VALUES (?)`, m.Version)
			return err
		}); err != nil {
			return fmt.Errorf("sqlite: migrate %s: %w", m.Version, err)
		}
	}
	return nil
}
