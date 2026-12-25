CREATE TABLE replaced_refs (
    repo TEXT NOT NULL,
    kind TEXT NOT NULL,
    name TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    at INTEGER NOT NULL,
    PRIMARY KEY (repo, kind, name)
);
CREATE TABLE home_marks (
    repo TEXT PRIMARY KEY,
    mark TEXT NOT NULL
);
