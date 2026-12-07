CREATE TABLE search_manifests (
    repo TEXT NOT NULL,
    ref TEXT NOT NULL,
    generation INTEGER NOT NULL,
    body BLOB NOT NULL,
    updated_at INTEGER NOT NULL,
    attempt INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (repo, ref)
) WITHOUT ROWID;
