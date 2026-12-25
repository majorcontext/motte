ALTER TABLE workspaces ADD COLUMN creator TEXT NOT NULL DEFAULT '';
CREATE TABLE home_actors (
    id TEXT PRIMARY KEY,
    home TEXT NOT NULL,
    creator TEXT NOT NULL,
    workspace TEXT NOT NULL,
    created_at INTEGER NOT NULL,
    UNIQUE (home, creator, workspace)
) WITHOUT ROWID;
