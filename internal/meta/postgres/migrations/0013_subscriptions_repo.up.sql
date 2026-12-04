-- motte:no-transaction
-- motte:invalid-index subscriptions_repo subscriptions
-- One statement. The build must not block the writes to subscriptions, so it runs outside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS subscriptions_repo ON subscriptions (repo, id);
