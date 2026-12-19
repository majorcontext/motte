CREATE TABLE keys (
    kid text PRIMARY KEY,
    principal text NOT NULL,
    public bytea NOT NULL,
    class text NOT NULL CHECK (class IN ('enclave', 'file', 'agent')),
    scopes text[] NOT NULL,
    repos text[] NOT NULL,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    revoked_at timestamp with time zone
);
CREATE TABLE audit (
    id text PRIMARY KEY,
    at timestamp with time zone NOT NULL DEFAULT now(),
    route text NOT NULL,
    repo text NOT NULL,
    ref text NOT NULL,
    result text NOT NULL,
    principal text NOT NULL,
    device text NOT NULL,
    agent text NOT NULL,
    label text NOT NULL,
    class text NOT NULL,
    request_id text NOT NULL
);
CREATE INDEX audit_at ON audit (at DESC, id COLLATE "C" DESC);
