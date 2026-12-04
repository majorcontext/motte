-- motte:no-transaction
-- motte:invalid-index workspaces_repo workspaces
-- One statement. The build must not block the writes to workspaces, so it runs outside a transaction.
CREATE INDEX CONCURRENTLY IF NOT EXISTS workspaces_repo ON workspaces (repo COLLATE "C", id COLLATE "C");
