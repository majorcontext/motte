CREATE TABLE keys (
    kid TEXT PRIMARY KEY,
    principal TEXT NOT NULL,
    public BLOB NOT NULL,
    class TEXT NOT NULL CHECK (class IN ('enclave', 'file', 'agent')),
    scopes TEXT NOT NULL,
    repos TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
) WITHOUT ROWID;
CREATE TABLE audit (
    id TEXT PRIMARY KEY,
    at INTEGER NOT NULL,
    route TEXT NOT NULL,
    repo TEXT NOT NULL,
    ref TEXT NOT NULL,
    result TEXT NOT NULL,
    principal TEXT NOT NULL,
    device TEXT NOT NULL,
    agent TEXT NOT NULL,
    label TEXT NOT NULL,
    class TEXT NOT NULL,
    request_id TEXT NOT NULL
) WITHOUT ROWID;
CREATE INDEX audit_at ON audit (at DESC, id DESC);
