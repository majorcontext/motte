CREATE TABLE keys_next (
    kid TEXT PRIMARY KEY,
    principal TEXT NOT NULL,
    public BLOB NOT NULL,
    class TEXT NOT NULL CHECK (class IN ('enclave', 'file', 'agent', 'server')),
    scopes TEXT NOT NULL,
    repos TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
) WITHOUT ROWID;
INSERT INTO keys_next (kid, principal, public, class, scopes, repos, created_at, revoked_at)
SELECT kid, principal, public, class, scopes, repos, created_at, revoked_at FROM keys;
DROP TABLE keys;
ALTER TABLE keys_next RENAME TO keys;
