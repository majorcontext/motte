CREATE TABLE repo_moves (
    repo text PRIMARY KEY,
    home text NOT NULL,
    hold_token text,
    hold_until timestamptz,
    started_at timestamptz NOT NULL DEFAULT now()
);
