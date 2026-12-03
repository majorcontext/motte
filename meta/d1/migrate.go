package d1

import (
	"context"
	"embed"
	"io/fs"
	"sort"
	"strings"

	"github.com/majorcontext/motte/internal/meta/sqlcore"
)

//go:embed migrations/*.up.sql
var d1Migrations embed.FS

// migrations are the shared migrations, then those of D1 alone, which carry the prefix "d1_" in their version. A D1
// migration holds a table that only this backend has, so the SQLite backends keep their schema.
func migrations() ([]sqlcore.Migration, error) {
	out, err := sqlcore.Migrations()
	if err != nil {
		return nil, err
	}
	names, err := fs.Glob(d1Migrations, "migrations/*.up.sql")
	if err != nil {
		return nil, err
	}
	sort.Strings(names)
	for _, name := range names {
		script, err := d1Migrations.ReadFile(name)
		if err != nil {
			return nil, err
		}
		out = append(out, sqlcore.Migration{Version: "d1_" + strings.TrimSuffix(strings.TrimPrefix(name, "migrations/"), ".up.sql"), Script: string(script)})
	}
	return out, nil
}

// migrate applies the migrations that the database lacks, in name order. D1 has no advisory lock, so the record of a
// migration is the fence. The first statement of its batch inserts the version, which the primary key refuses for a
// version that another starter recorded, and a refused statement rolls back the whole batch. The script and its record
// therefore apply together, once.
func (s *Store) migrate(ctx context.Context) error {
	if _, err := s.write(ctx, "migrate", Q(`CREATE TABLE IF NOT EXISTS schema_migrations (version TEXT PRIMARY KEY)`)); err != nil {
		return err
	}
	migrations, err := migrations()
	if err != nil {
		return err
	}
	for _, m := range migrations {
		rows, err := s.read(ctx, "migrate", `SELECT 1 FROM schema_migrations WHERE version = ?`, m.Version)
		if err != nil {
			return err
		}
		if len(rows) > 0 {
			continue
		}
		stmts := []Stmt{Q(`INSERT INTO schema_migrations (version) VALUES (?)`, m.Version)}
		for _, text := range SplitScript(m.Script) {
			stmts = append(stmts, Q(text))
		}
		if _, err := s.write(ctx, "migrate "+m.Version, stmts...); err != nil && !uniqueViolation(err) {
			return err
		}
	}
	return nil
}

// SplitScript splits a script of plain statements at each semicolon outside a string, a quoted name and a comment. It
// does not read a trigger body, which holds semicolons; no migration has one.
func SplitScript(script string) []string {
	var out []string
	var cur strings.Builder
	flush := func() {
		if text := strings.TrimSpace(cur.String()); text != "" {
			out = append(out, text)
		}
		cur.Reset()
	}
	for i := 0; i < len(script); i++ {
		c := script[i]
		switch {
		case c == '-' && strings.HasPrefix(script[i:], "--"):
			end := strings.IndexByte(script[i:], '\n')
			if end < 0 {
				end = len(script) - i
			}
			i += end
		case c == '\'' || c == '"':
			end := strings.IndexByte(script[i+1:], c)
			if end < 0 {
				return append(out, strings.TrimSpace(cur.String()+script[i:]))
			}
			cur.WriteString(script[i : i+end+2])
			i += end + 1
		case c == ';':
			flush()
		default:
			cur.WriteByte(c)
		}
	}
	flush()
	return out
}
