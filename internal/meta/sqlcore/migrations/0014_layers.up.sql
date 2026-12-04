CREATE TABLE layers (
    repo TEXT NOT NULL,
    key TEXT NOT NULL,
    tree TEXT NOT NULL,
    files INTEGER NOT NULL,
    bytes INTEGER NOT NULL,
    created_at INTEGER NOT NULL,
    last_used_at INTEGER NOT NULL,
    PRIMARY KEY (repo, key)
) WITHOUT ROWID;
