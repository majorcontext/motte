ALTER TABLE repos ADD COLUMN home TEXT CHECK (home <> '');
