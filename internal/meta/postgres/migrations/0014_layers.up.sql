CREATE TABLE layers (
    repo text NOT NULL,
    key text NOT NULL,
    tree text NOT NULL,
    files bigint NOT NULL,
    bytes bigint NOT NULL,
    created_at timestamp with time zone NOT NULL DEFAULT now(),
    last_used_at timestamp with time zone NOT NULL DEFAULT now(),
    PRIMARY KEY (repo, key)
);
