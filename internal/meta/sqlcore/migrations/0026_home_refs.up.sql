ALTER TABLE repos ADD COLUMN home_guards TEXT;
CREATE TABLE home_refs (
    repo TEXT NOT NULL,
    name TEXT NOT NULL,
    commit_sha TEXT NOT NULL,
    PRIMARY KEY (repo, name)
) WITHOUT ROWID;
