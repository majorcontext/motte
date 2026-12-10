CREATE TABLE small_bodies_seq (
    seq INTEGER PRIMARY KEY AUTOINCREMENT,
    workspace_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    repo TEXT NOT NULL,
    digest TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    body BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (workspace_id, generation)
);
INSERT INTO small_bodies_seq (workspace_id, generation, repo, digest, bytes, body, created_at)
    SELECT workspace_id, generation, repo, digest, bytes, body, created_at FROM small_bodies ORDER BY created_at, workspace_id, generation;
DROP TABLE small_bodies;
ALTER TABLE small_bodies_seq RENAME TO small_bodies;
CREATE INDEX small_bodies_repo_seq ON small_bodies (repo, seq);
