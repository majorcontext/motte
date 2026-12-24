package metatest

import (
	"slices"
	"testing"

	"go.majorcontext.com/motte/meta"
)

// MigrateKeys checks that the migration which adds the class server keeps the table keys, and that a failure of its last
// statement leaves the old one. run returns the first column of each row, and open migrates the database that run reaches.
func MigrateKeys(t *testing.T, run func(sql string) ([]string, error), open func() (meta.Store, error)) {
	t.Helper()
	must := func(q string) []string {
		t.Helper()
		out, err := run(q)
		ok(t, err)
		return out
	}
	const shape = `SELECT name || type || "notnull" || pk FROM pragma_table_info('keys') UNION ALL SELECT type || name FROM sqlite_master WHERE name LIKE '%keys%' OR tbl_name = 'audit' ORDER BY 1`
	const rows = `SELECT kid || principal || hex(public) || class || scopes || repos || created_at || COALESCE(revoked_at, 'live') FROM keys UNION ALL SELECT id || device FROM audit ORDER BY 1`
	const server = `INSERT INTO keys VALUES ('sk_1', 'west', x'02', 'server', '["read"]', '["native:r"]', 8, NULL)`
	want := must(shape)
	for _, q := range []string{
		`DELETE FROM schema_migrations WHERE version = '0025_server_keys'`,
		`DROP TABLE keys`,
		`CREATE TABLE keys (kid TEXT PRIMARY KEY, principal TEXT NOT NULL, public BLOB NOT NULL, class TEXT NOT NULL CHECK (class IN ('enclave', 'file', 'agent')), scopes TEXT NOT NULL, repos TEXT NOT NULL, created_at INTEGER NOT NULL, revoked_at INTEGER) WITHOUT ROWID`,
		`INSERT INTO keys VALUES ('dk_1', 'a@b', x'01', 'enclave', '["read"]', '["native:r"]', 5, NULL), ('ak_1', '', x'', 'agent', '[]', '[]', 6, 7)`,
		`INSERT INTO audit VALUES ('au_1', 5, 'ref', 'native:r', 'main', 'created', 'a@b', 'dk_1', 'ak_1', '', 'enclave', '')`,
		`CREATE VIEW broken AS SELECT missing FROM keys`,
	} {
		must(q)
	}
	before := must(rows)
	_, failed := open()
	if _, refused := run(server); failed == nil || refused == nil || len(before) != 3 || !slices.Equal(must(rows), before) {
		t.Fatalf("a migration that fails at its end = %v, with the rows %v; want the old table with %v", failed, must(rows), before)
	}
	must(`DROP VIEW broken`)
	_, err := open()
	ok(t, err)
	if got := must(rows); !slices.Equal(got, before) || !slices.Equal(must(shape), want) {
		t.Errorf("rows = %v, want %v; shape = %v, want %v", got, before, must(shape), want)
	}
	must(server)
	for _, q := range []string{server, `UPDATE keys SET class = 'other'`} {
		if _, err := run(q); err == nil {
			t.Errorf("the new table accepts %s", q)
		}
	}
}
