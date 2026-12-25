CREATE TABLE repo_moves (
    repo TEXT PRIMARY KEY,
    home TEXT NOT NULL,
    hold_token TEXT,
    hold_until INTEGER,
    started_at INTEGER NOT NULL
) WITHOUT ROWID;
