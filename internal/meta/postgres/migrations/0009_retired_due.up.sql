-- motte:no-transaction
-- motte:invalid-index pack_retired_due pack_retired
-- One statement. The build must not block the writes to pack_retired, so it runs outside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS pack_retired_due ON pack_retired (repo, retired_at, key COLLATE "C");
