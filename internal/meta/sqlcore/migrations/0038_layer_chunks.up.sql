ALTER TABLE layers ADD COLUMN chunk_holder TEXT NOT NULL DEFAULT '';
ALTER TABLE layers ADD COLUMN chunk_until INTEGER NOT NULL DEFAULT 0;
ALTER TABLE layers ADD COLUMN chunked INTEGER NOT NULL DEFAULT 0;
CREATE TABLE layer_chunks (
    repo TEXT NOT NULL,
    name TEXT NOT NULL,
    object TEXT NOT NULL,
    digest TEXT NOT NULL,
    stored INTEGER NOT NULL,
    plain INTEGER NOT NULL,
    blobs INTEGER NOT NULL,
    named_at INTEGER NOT NULL,
    PRIMARY KEY (repo, name)
);
CREATE TABLE layer_chunk_lists (
    repo TEXT NOT NULL,
    key TEXT NOT NULL,
    place INTEGER NOT NULL,
    name TEXT NOT NULL,
    PRIMARY KEY (repo, key, place),
    FOREIGN KEY (repo, key) REFERENCES layers (repo, key) ON DELETE CASCADE,
    FOREIGN KEY (repo, name) REFERENCES layer_chunks (repo, name)
);
CREATE INDEX layer_chunk_lists_name ON layer_chunk_lists (repo, name);
