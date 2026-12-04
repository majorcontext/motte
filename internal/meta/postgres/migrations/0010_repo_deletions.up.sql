CREATE TABLE repo_deletions (
    repo text PRIMARY KEY,
    deleted_at timestamp with time zone NOT NULL,
    finished_at timestamp with time zone,
    cursor text NOT NULL DEFAULT ''
);
