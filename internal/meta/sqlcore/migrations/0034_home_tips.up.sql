CREATE TABLE home_tips (
    repo TEXT NOT NULL,
    name TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    generation INTEGER NOT NULL,
    seen_at INTEGER NOT NULL,
    gone_at INTEGER,
    PRIMARY KEY (repo, name)
) WITHOUT ROWID;
