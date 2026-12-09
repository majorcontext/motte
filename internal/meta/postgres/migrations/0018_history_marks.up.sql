CREATE TABLE history_marks (
    repo text PRIMARY KEY,
    commit_sha text NOT NULL,
    epoch bigint NOT NULL,
    updated_at timestamp with time zone NOT NULL DEFAULT now()
);
