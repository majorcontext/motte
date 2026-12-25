CREATE TABLE proven_commits (
    repo TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    PRIMARY KEY (repo, commit_sha)
) WITHOUT ROWID;
