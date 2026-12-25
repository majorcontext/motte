CREATE TABLE home_tips (
    repo text NOT NULL,
    name text NOT NULL,
    commit_sha text NOT NULL,
    generation bigint NOT NULL,
    seen_at timestamptz NOT NULL DEFAULT now(),
    gone_at timestamptz,
    PRIMARY KEY (repo, name)
);
