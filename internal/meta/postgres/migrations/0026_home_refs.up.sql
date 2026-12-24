ALTER TABLE repos ADD COLUMN home_guards text;
CREATE TABLE home_refs (
    repo text NOT NULL,
    name text NOT NULL,
    commit_sha text NOT NULL,
    PRIMARY KEY (repo, name)
);
