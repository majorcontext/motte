CREATE TABLE proven_commits (
    repo text NOT NULL,
    commit_sha text NOT NULL,
    PRIMARY KEY (repo, commit_sha)
);
