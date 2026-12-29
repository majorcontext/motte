ALTER TABLE layers ADD COLUMN chunk_holder text NOT NULL DEFAULT '', ADD COLUMN chunk_until timestamp with time zone, ADD COLUMN chunked boolean NOT NULL DEFAULT false;
CREATE TABLE layer_chunks (
    repo text NOT NULL,
    name text NOT NULL,
    object text NOT NULL,
    digest text NOT NULL,
    stored bigint NOT NULL,
    plain bigint NOT NULL,
    blobs bigint NOT NULL,
    named_at timestamp with time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (repo, name)
);
-- The key to layer_chunks makes the store of a list and the removal of a chunk that no list names exclude each other.
CREATE TABLE layer_chunk_lists (
    repo text NOT NULL,
    key text NOT NULL,
    place integer NOT NULL,
    name text NOT NULL,
    PRIMARY KEY (repo, key, place),
    FOREIGN KEY (repo, key) REFERENCES layers (repo, key) ON DELETE CASCADE,
    FOREIGN KEY (repo, name) REFERENCES layer_chunks (repo, name)
);
CREATE INDEX layer_chunk_lists_name ON layer_chunk_lists (repo, name);
