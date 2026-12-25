ALTER TABLE repo_moves ADD COLUMN kid text;
ALTER TABLE repos ADD COLUMN home_kid text CONSTRAINT closed_without_guards CHECK (home_kid IS NULL OR home_guards IS NULL);
