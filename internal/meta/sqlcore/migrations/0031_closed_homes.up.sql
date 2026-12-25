ALTER TABLE repo_moves ADD COLUMN kid TEXT;
ALTER TABLE repos ADD COLUMN home_kid TEXT CONSTRAINT closed_without_guards CHECK (home_kid IS NULL OR home_guards IS NULL);
