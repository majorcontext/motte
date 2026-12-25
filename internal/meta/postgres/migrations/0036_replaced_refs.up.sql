CREATE TABLE replaced_refs (
    repo text NOT NULL,
    kind text NOT NULL,
    name text NOT NULL,
    commit_sha text NOT NULL,
    at timestamptz NOT NULL,
    PRIMARY KEY (repo, kind, name)
);
CREATE TABLE home_marks (
    repo text PRIMARY KEY,
    mark text NOT NULL
);
