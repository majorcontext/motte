CREATE TABLE small_bodies_guard (empty INTEGER NOT NULL CHECK (empty = 0));
INSERT INTO small_bodies_guard SELECT 1 FROM small_bodies LIMIT 1;
DROP TABLE small_bodies_guard;
DROP TABLE small_bodies;
CREATE TABLE small_bodies (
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
CREATE INDEX small_bodies_repo_seq ON small_bodies (repo, seq);
