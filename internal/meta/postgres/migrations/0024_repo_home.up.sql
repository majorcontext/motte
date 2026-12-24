ALTER TABLE repos ADD COLUMN home text CHECK (home <> '');
