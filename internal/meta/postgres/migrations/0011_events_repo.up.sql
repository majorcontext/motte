-- motte:no-transaction
-- motte:invalid-index events_repo events
-- One statement. The build must not block the writes to events, so it runs outside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS events_repo ON events (repo, partition, seq);
