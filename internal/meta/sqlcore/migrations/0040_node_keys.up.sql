CREATE TABLE node_keys (
    kid TEXT PRIMARY KEY,
    node TEXT NOT NULL,
    public BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    revoked_at INTEGER
) WITHOUT ROWID;
CREATE INDEX node_keys_node ON node_keys (node);
