CREATE TABLE node_keys (
    kid text PRIMARY KEY,
    node text NOT NULL,
    public bytea NOT NULL,
    created_at timestamptz NOT NULL,
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz
);
CREATE INDEX node_keys_node ON node_keys (node);
