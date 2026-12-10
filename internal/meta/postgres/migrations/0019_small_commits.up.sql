CREATE TABLE small_bodies (
    workspace_id text NOT NULL,
    generation bigint NOT NULL,
    repo text NOT NULL,
    digest text NOT NULL,
    bytes integer NOT NULL,
    body bytea NOT NULL,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (workspace_id, generation)
);
CREATE INDEX small_bodies_repo ON small_bodies (repo, created_at);
CREATE TABLE small_locators (
    scope text NOT NULL,
    kind text NOT NULL,
    object_id text NOT NULL,
    workspace_id text NOT NULL,
    generation bigint NOT NULL,
    off integer NOT NULL,
    len integer NOT NULL,
    PRIMARY KEY (scope, kind, object_id, workspace_id, generation)
);
CREATE INDEX small_locators_body ON small_locators (workspace_id, generation);
CREATE TABLE small_usage (
    scope text PRIMARY KEY,
    bodies bigint NOT NULL,
    bytes bigint NOT NULL
);
CREATE TABLE write_decisions (
    workspace_id text NOT NULL,
    id text NOT NULL,
    digest text NOT NULL,
    epoch bigint NOT NULL,
    generation bigint NOT NULL,
    heads text[] NOT NULL,
    created_at timestamp with time zone NOT NULL,
    expires_at timestamp with time zone NOT NULL,
    PRIMARY KEY (workspace_id, id)
);
CREATE INDEX write_decisions_expiry ON write_decisions (expires_at);
