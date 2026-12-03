CREATE INDEX pack_retired_due ON pack_retired (repo, retired_at, key COLLATE "C");
