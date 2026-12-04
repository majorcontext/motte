CREATE TABLE repo_deletions (
    repo TEXT PRIMARY KEY,
    deleted_at INTEGER NOT NULL,
    finished_at INTEGER,
    cursor TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;
