ALTER TABLE layers ADD COLUMN base_key text NOT NULL DEFAULT '';
CREATE INDEX layers_base ON layers (repo, base_key, last_used_at DESC) WHERE base_key <> '';
