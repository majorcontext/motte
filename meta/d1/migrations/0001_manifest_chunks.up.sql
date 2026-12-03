CREATE TABLE pack_manifest_chunks (
    repo TEXT NOT NULL,
    stage TEXT NOT NULL,
    n INTEGER NOT NULL,
    body BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (repo, stage, n)
);

CREATE TABLE pack_manifest_heads (
    repo TEXT PRIMARY KEY,
    stage TEXT NOT NULL
) WITHOUT ROWID;
