ALTER TABLE repos ADD COLUMN reopen_until timestamptz;
ALTER TABLE repos ADD COLUMN home_opening text CONSTRAINT opening_without_guards CHECK (home_opening IS NULL OR home_guards IS NULL);
ALTER TABLE repo_moves ADD COLUMN closed_id text;
