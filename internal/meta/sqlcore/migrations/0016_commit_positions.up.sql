CREATE TABLE commit_positions (
    repo TEXT NOT NULL,
    ref TEXT NOT NULL,
    n INTEGER NOT NULL,
    sha TEXT NOT NULL,
    PRIMARY KEY (repo, ref, n),
    UNIQUE (repo, ref, sha)
) WITHOUT ROWID;

CREATE TABLE commit_positions_stage (
    repo TEXT NOT NULL,
    ref TEXT NOT NULL,
    stage TEXT NOT NULL,
    i INTEGER NOT NULL,
    sha TEXT NOT NULL,
    staged_at INTEGER NOT NULL,
    PRIMARY KEY (repo, ref, stage, i)
) WITHOUT ROWID;

CREATE INDEX commit_positions_stage_at ON commit_positions_stage (staged_at);

CREATE TABLE position_branches (
    repo TEXT NOT NULL,
    ref TEXT NOT NULL,
    from_ref TEXT NOT NULL,
    from_n INTEGER NOT NULL,
    PRIMARY KEY (repo, ref)
) WITHOUT ROWID;

ALTER TABLE events ADD COLUMN position INTEGER NOT NULL DEFAULT 0;
