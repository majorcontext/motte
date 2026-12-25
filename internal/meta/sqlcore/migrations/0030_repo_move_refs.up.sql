CREATE TABLE repo_move_refs (
    repo TEXT NOT NULL,
    name TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    next_sha TEXT,
    PRIMARY KEY (repo, name)
) WITHOUT ROWID;

ALTER TABLE repo_moves ADD COLUMN step TEXT;
ALTER TABLE repo_moves ADD COLUMN step_until INTEGER;
