CREATE TABLE repo_move_refs (
    repo text NOT NULL,
    name text NOT NULL,
    commit_sha text NOT NULL,
    next_sha text,
    PRIMARY KEY (repo, name)
);

ALTER TABLE repo_moves ADD COLUMN step text, ADD COLUMN step_until timestamptz;
