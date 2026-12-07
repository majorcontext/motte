CREATE TABLE commit_positions (
    repo text NOT NULL,
    ref text NOT NULL,
    n bigint NOT NULL,
    sha text NOT NULL,
    PRIMARY KEY (repo, ref, n),
    UNIQUE (repo, ref, sha)
);

CREATE TABLE commit_positions_stage (
    repo text NOT NULL,
    ref text NOT NULL,
    stage text NOT NULL,
    i bigint NOT NULL,
    sha text NOT NULL,
    staged_at timestamp with time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (repo, ref, stage, i)
);

CREATE INDEX commit_positions_stage_at ON commit_positions_stage (staged_at);

CREATE TABLE position_branches (
    repo text NOT NULL,
    ref text NOT NULL,
    from_ref text NOT NULL,
    from_n bigint NOT NULL,
    PRIMARY KEY (repo, ref)
);

ALTER TABLE events ADD COLUMN position bigint NOT NULL DEFAULT 0;
