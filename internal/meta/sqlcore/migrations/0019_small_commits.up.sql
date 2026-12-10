CREATE TABLE small_bodies (
    workspace_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    repo TEXT NOT NULL,
    digest TEXT NOT NULL,
    bytes INTEGER NOT NULL,
    body BLOB NOT NULL,
    created_at INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, generation)
) WITHOUT ROWID;
CREATE INDEX small_bodies_repo ON small_bodies (repo, created_at);
CREATE TABLE small_locators (
    scope TEXT NOT NULL,
    kind TEXT NOT NULL,
    object_id TEXT NOT NULL,
    workspace_id TEXT NOT NULL,
    generation INTEGER NOT NULL,
    off INTEGER NOT NULL,
    len INTEGER NOT NULL,
    PRIMARY KEY (scope, kind, object_id, workspace_id, generation)
) WITHOUT ROWID;
CREATE INDEX small_locators_body ON small_locators (workspace_id, generation);
CREATE TABLE small_usage (
    scope TEXT PRIMARY KEY,
    bodies INTEGER NOT NULL,
    bytes INTEGER NOT NULL
) WITHOUT ROWID;
CREATE TABLE write_decisions (
    workspace_id TEXT NOT NULL,
    id TEXT NOT NULL,
    digest TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    generation INTEGER NOT NULL,
    heads TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    expires_at INTEGER NOT NULL,
    PRIMARY KEY (workspace_id, id)
) WITHOUT ROWID;
CREATE INDEX write_decisions_expiry ON write_decisions (expires_at);
