CREATE TABLE history_marks (
    repo TEXT PRIMARY KEY,
    commit_sha TEXT NOT NULL,
    epoch INTEGER NOT NULL,
    updated_at INTEGER NOT NULL
) WITHOUT ROWID;
