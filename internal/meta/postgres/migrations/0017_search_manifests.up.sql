CREATE TABLE search_manifests (
    repo text NOT NULL,
    ref text NOT NULL,
    generation bigint NOT NULL,
    body bytea NOT NULL,
    updated_at timestamp with time zone NOT NULL DEFAULT now(),
    attempt bigint NOT NULL DEFAULT 0,
    PRIMARY KEY (repo, ref)
);
